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
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/build"
	"github.com/weaviate/weaviate/usecases/config"
)

// TestRestartsWithRBACDisabled restarts one data directory with RBAC on, off and
// on again.
func TestRestartsWithRBACDisabled(t *testing.T) {
	// Init writes this version next to the policy file and parses it on restart.
	oldVersion := build.Version
	build.Version = "1.40.0"
	t.Cleanup(func() { build.Version = oldVersion })

	dir := t.TempDir()
	logger, _ := test.NewNullLogger()
	authN := config.Authentication{APIKey: config.StaticAPIKey{
		Enabled: true, Users: []string{"root-user", "admin-user", "late-admin", "static"},
	}}
	start := func(conf rbacconf.Config) *Manager {
		m, err := New(dir, conf, authN, false, nil, logger)
		require.NoError(t, err)
		return m
	}
	requireRoles := func(m *Manager, want map[string][]string) {
		t.Helper()
		for user, wantRoles := range want {
			roles, err := m.GetRolesForUserOrGroup(user, authentication.AuthTypeDb, false)
			require.NoError(t, err)
			got := []string{}
			for name := range roles {
				got = append(got, name)
			}
			require.ElementsMatch(t, wantRoles, got, user)
		}
	}
	enabled := rbacconf.Config{Enabled: true, RootUsers: []string{"root-user"}, AdminUsers: []string{"admin-user"}}

	on := start(enabled)
	require.NoError(t, on.CreateRolesPermissions(map[string][]authorization.Policy{
		"custom": {{Resource: authorization.Cluster(), Verb: authorization.READ, Domain: authorization.ClusterDomain}},
	}))
	for _, user := range []string{"db:deleted", "db:kept", "db:static"} {
		require.NoError(t, on.AddRolesForUser(user, []string{"custom"}))
	}

	// Validate does not check these users while RBAC is disabled, so they must
	// not reach the policy file.
	off := start(rbacconf.Config{RootUsers: []string{"root-user"}, AdminUsers: []string{"late-admin"}})
	requireRoles(off, map[string][]string{"deleted": {"custom"}, "late-admin": {}})
	require.NoError(t, off.RevokeRolesForUser("db:deleted", "custom"))

	requireRoles(start(enabled), map[string][]string{
		"deleted":    {},
		"kept":       {"custom"},
		"static":     {"custom"},
		"root-user":  {authorization.Root},
		"admin-user": {authorization.Admin},
		"late-admin": {},
	})
}

// TestRestoreSnapshotFromBefore130 pins that such a snapshot is not upgraded
// with RBAC disabled: the upgrade drops users whose authentication is off.
func TestRestoreSnapshotFromBefore130(t *testing.T) {
	blob, err := json.Marshal(snapshot{
		Policy:         [][]string{{"role:old", authorization.Cluster(), authorization.READ, authorization.ClusterDomain}},
		GroupingPolicy: [][]string{{"user:alice", "role:old"}},
		Version:        SnapshotVersionV0,
	})
	require.NoError(t, err)

	for _, tt := range []struct {
		name     string
		enabled  bool
		wantRole string
	}{
		{name: "RBAC enabled", enabled: true, wantRole: "old"},
		{name: "RBAC disabled", wantRole: "current"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			authN := config.Authentication{APIKey: config.StaticAPIKey{Enabled: tt.enabled, Users: []string{"alice"}}}
			m, err := New(t.TempDir(), rbacconf.Config{Enabled: tt.enabled}, authN, false, nil, logger)
			require.NoError(t, err)
			require.NoError(t, m.AddRolesForUser("db:alice", []string{"current"}))

			require.NoError(t, m.RestoreRaftSnapshot(blob))

			roles, err := m.GetRolesForUserOrGroup("alice", authentication.AuthTypeDb, false)
			require.NoError(t, err)
			assert.Len(t, roles, 1)
			assert.Contains(t, roles, tt.wantRole)
		})
	}
}
