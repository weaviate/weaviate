//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package rbac

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/casbin/casbin/v2/persist/cache"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
)

// parkingCache holds its first Set until released. That parks a permission check
// after casbin evaluated it and before the decision is cached.
type parkingCache struct {
	cache.Cache
	once    sync.Once
	parked  chan struct{}
	release chan struct{}
}

func (c *parkingCache) Set(key string, value bool, extra ...interface{}) error {
	c.once.Do(func() {
		close(c.parked)
		<-c.release
	})
	return c.Cache.Set(key, value, extra...)
}

// TestRoleWriteDuringPermissionCheck pins that a check in flight while a role write
// runs does not leave its pre-write decision in the cache.
func TestRoleWriteDuringPermissionCheck(t *testing.T) {
	const role = "editor"
	perm := authorization.Policy{Resource: authorization.CollectionsMetadata("Payroll")[0], Verb: authorization.READ, Domain: authorization.SchemaDomain}
	withPerm := map[string][]authorization.Policy{role: {perm}}
	withoutPerm := map[string][]authorization.Policy{role: {}}
	alice := conv.UserNameWithTypeFromId("alice", authentication.AuthTypeDb)
	staff := conv.PrefixGroupName("staff")

	// What a restore of a backup taken before the assignment holds.
	unassigned, err := json.Marshal(snapshot{
		Policy:  [][]string{{conv.PrefixRoleName(role), perm.Resource, perm.Verb, perm.Domain}},
		Version: SnapshotVersionLatest,
	})
	require.NoError(t, err)

	tests := []struct {
		name   string
		role   map[string][]authorization.Policy
		holder string
		write  func(*Manager) error
		// before is the decision the check in flight reaches, after the one the
		// write leaves.
		before, after bool
	}{
		{
			name: "RevokeRolesForUser", role: withPerm, holder: alice, before: true, after: false,
			write: func(m *Manager) error { return m.RevokeRolesForUser(alice, role) },
		},
		{
			name: "RevokeRolesForUser from a group", role: withPerm, holder: staff, before: true, after: false,
			write: func(m *Manager) error { return m.RevokeRolesForUser(staff, role) },
		},
		{
			name: "RemovePermissions", role: withPerm, holder: alice, before: true, after: false,
			write: func(m *Manager) error { return m.RemovePermissions(role, []*authorization.Policy{&perm}) },
		},
		{
			name: "DeleteRoles", role: withPerm, holder: alice, before: true, after: false,
			write: func(m *Manager) error { return m.DeleteRoles(role) },
		},
		{
			name: "AddRolesForUser", role: withPerm, before: false, after: true,
			write: func(m *Manager) error { return m.AddRolesForUser(alice, []string{role}) },
		},
		{
			name: "CreateRolesPermissions", role: withoutPerm, holder: alice, before: false, after: true,
			write: func(m *Manager) error { return m.CreateRolesPermissions(withPerm) },
		},
		{
			name: "UpdateRolesPermissions", role: withoutPerm, holder: alice, before: false, after: true,
			write: func(m *Manager) error { return m.UpdateRolesPermissions(withPerm) },
		},
		{
			name: "Restore", role: withPerm, holder: alice, before: true, after: false,
			write: func(m *Manager) error { return m.Restore(unassigned, false) },
		},
		{
			name: "RestoreRaftSnapshot", role: withPerm, holder: alice, before: true, after: false,
			write: func(m *Manager) error { return m.RestoreRaftSnapshot(unassigned) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			m, err := setupTestManager(t, logger)
			require.NoError(t, err)
			require.NoError(t, m.CreateRolesPermissions(tt.role))
			if tt.holder != "" {
				require.NoError(t, m.AddRolesForUser(tt.holder, []string{role}))
			}

			inner, err := cache.NewSyncCache()
			require.NoError(t, err)
			parking := &parkingCache{Cache: inner, parked: make(chan struct{}), release: make(chan struct{})}
			m.casbin.SetCache(parking)
			release := sync.OnceFunc(func() { close(parking.release) })
			t.Cleanup(release)

			principal := &models.Principal{
				Username: "alice",
				UserType: models.UserTypeInput(authentication.AuthTypeDb),
			}
			if tt.holder == staff {
				principal.Groups = []string{"staff"}
			}

			type decision struct {
				allowed bool
				err     error
			}
			checked := make(chan decision, 1)
			go func() {
				allowed, err := m.checkPermissions(principal, perm.Resource, perm.Verb)
				checked <- decision{allowed, err}
			}()
			select {
			case <-parking.parked:
			case <-time.After(10 * time.Second):
				t.Fatal("the check never reached the cache write")
			}

			written := make(chan error, 1)
			go func() { written <- tt.write(m) }()

			// Release the check once the write has either finished or queued behind it.
			// A queued write makes TryRLock fail.
			var writeErr error
			finished := false
			require.Eventually(t, func() bool {
				select {
				case writeErr = <-written:
					finished = true
					return true
				default:
				}
				if m.restoreLock.TryRLock() {
					m.restoreLock.RUnlock()
					return false
				}
				return true
			}, 10*time.Second, time.Millisecond)
			release()

			got := <-checked
			require.NoError(t, got.err)
			require.Equal(t, tt.before, got.allowed, "the check in flight must predate the write")
			if !finished {
				writeErr = <-written
			}
			require.NoError(t, writeErr)

			allowed, err := m.checkPermissions(principal, perm.Resource, perm.Verb)
			require.NoError(t, err)
			assert.Equal(t, tt.after, allowed, "a check after the write was answered from before it")
		})
	}
}

// TestReadDuringRoleWrite pins that a read of the policies returns a role with all
// of its rows or not at all while the role is created and deleted.
func TestReadDuringRoleWrite(t *testing.T) {
	const (
		role   = "editor"
		nPerms = 20
		rounds = 200
	)
	perms := make([]authorization.Policy, nPerms)
	for i := range perms {
		perms[i] = authorization.Policy{Resource: authorization.CollectionsMetadata(fmt.Sprintf("C%d", i))[0], Verb: authorization.READ, Domain: authorization.SchemaDomain}
	}

	// Both helpers return how many permission and assignment rows the role was read with.
	fromSnapshot := func(t *testing.T, m *Manager, selected ...string) (p, g int) {
		blob, err := m.Snapshot(selected...)
		if err != nil {
			// A selected role that does not exist right now is refused.
			require.ErrorContains(t, err, "not found in snapshot source")
			return 0, 0
		}
		var s snapshot
		require.NoError(t, json.Unmarshal(blob, &s))
		for _, row := range s.Policy {
			if row[0] == conv.PrefixRoleName(role) {
				p++
			}
		}
		for _, row := range s.GroupingPolicy {
			if row[1] == conv.PrefixRoleName(role) {
				g++
			}
		}
		return p, g
	}
	fromGetRoles := func(t *testing.T, m *Manager, names ...string) (p, g int) {
		roles, err := m.GetRoles(names...)
		require.NoError(t, err)
		policies, ok := roles[role]
		if !ok {
			return 0, 0
		}
		// GetRoles does not return the assignment rows.
		return len(policies), 1
	}

	tests := []struct {
		name string
		read func(*testing.T, *Manager) (p, g int)
	}{
		{name: "Snapshot of every role", read: func(t *testing.T, m *Manager) (int, int) { return fromSnapshot(t, m) }},
		{name: "Snapshot of the role", read: func(t *testing.T, m *Manager) (int, int) { return fromSnapshot(t, m, role) }},
		{name: "GetRoles of every role", read: func(t *testing.T, m *Manager) (int, int) { return fromGetRoles(t, m) }},
		{name: "GetRoles of the role", read: func(t *testing.T, m *Manager) (int, int) { return fromGetRoles(t, m, role) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			m, err := setupTestManager(t, logger)
			require.NoError(t, err)

			written := make(chan error, 1)
			go func() {
				for range rounds {
					if err := m.CreateRolesPermissions(map[string][]authorization.Policy{role: perms}); err != nil {
						written <- err
						return
					}
					if err := m.DeleteRoles(role); err != nil {
						written <- err
						return
					}
				}
				written <- nil
			}()

			whole := 0
			for {
				if p, g := tt.read(t, m); p != 0 || g != 0 {
					require.Equal(t, nPerms, p, "permission rows read beside %d assignment rows", g)
					require.Equal(t, 1, g, "assignment rows read beside %d permission rows", p)
					whole++
				}
				select {
				case err := <-written:
					require.NoError(t, err)
					require.Positive(t, whole, "no read saw the role")
					return
				default:
				}
			}
		})
	}
}
