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

package backup

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
)

// patternGrantAuthorizer returns a real rbac.Manager on which restoreCaller
// holds manage_backups on every collection, on the users pattern and on the
// roles pattern. An empty pattern grants nothing on that kind. The grants go
// through conv.RolesToPolicies, the conversion a REST role create runs, because
// the bug these tests pin lives in how casbin matches what that conversion stores.
func patternGrantAuthorizer(t *testing.T, users, roles string) *rbac.Manager {
	t.Helper()
	m, _ := auditedPatternGrantAuthorizer(t, users, roles)
	return m
}

// auditedPatternGrantAuthorizer is a patternGrantAuthorizer that also returns
// a hook recording the Manager's audit log.
func auditedPatternGrantAuthorizer(t *testing.T, users, roles string) (*rbac.Manager, *test.Hook) {
	t.Helper()
	return auditedGrantAuthorizer(t, "*", users, roles)
}

// auditedGrantAuthorizer is an auditedPatternGrantAuthorizer that also takes the
// collections pattern. An empty pattern grants nothing on that kind.
func auditedGrantAuthorizer(t *testing.T, collections, users, roles string) (*rbac.Manager, *test.Hook) {
	t.Helper()
	logger, _ := test.NewNullLogger()
	audit, hook := test.NewNullLogger()
	m, err := rbac.New(t.TempDir(), rbacconf.Config{Enabled: true}, config.Authentication{}, false, nil, logger, audit)
	require.NoError(t, err)
	role, action := "backup-operator", authorization.ManageBackups
	var perms []*models.Permission
	if collections != "" {
		perms = append(perms, &models.Permission{Action: &action, Backups: &models.PermissionBackups{Collection: &collections}})
	}
	if users != "" {
		perms = append(perms, &models.Permission{Action: &action, Backups: &models.PermissionBackups{User: &users}})
	}
	if roles != "" {
		perms = append(perms, &models.Permission{Action: &action, Backups: &models.PermissionBackups{Role: &roles}})
	}
	policies, err := conv.RolesToPolicies(&models.Role{Name: &role, Permissions: perms})
	require.NoError(t, err)
	require.NoError(t, m.CreateRolesPermissions(policies))
	require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromPrincipal(restoreCaller), []string{role}))
	return m, hook
}

func countDenials(hook *test.Hook) int {
	n := 0
	for _, e := range hook.AllEntries() {
		if e.Message == "authorization denied" {
			n++
		}
	}
	return n
}

// idDenier is a Manager whose FilterAuthorizedResources refuses the users and
// roles in ids, whatever grants the Manager holds. No real grant can reach the
// per-ID check of a restore and fail it, because the wildcard check runs first
// and refuses every grant that misses an ID.
type idDenier struct {
	*rbac.Manager
	ids []string
}

func (d idDenier) FilterAuthorizedResources(ctx context.Context, pr *models.Principal, verb string, resources ...string) ([]string, error) {
	allowed, err := d.Manager.FilterAuthorizedResources(ctx, pr, verb, resources...)
	return slices.DeleteFunc(allowed, func(r string) bool {
		return slices.Contains(d.ids, r[strings.LastIndex(r, "/")+1:])
	}), err
}

// roleOnlySnapshot builds an RBAC snapshot holding only the named roles' rows,
// as a backup filtered to named roles carries, so no built-in role is in it.
func roleOnlySnapshot(t *testing.T, roleNames ...string) []byte {
	t.Helper()
	logger, _ := test.NewNullLogger()
	m, err := rbac.New(t.TempDir(), rbacconf.Config{Enabled: true}, config.Authentication{}, false, nil, logger, logger)
	require.NoError(t, err)
	perms := make(map[string][]authorization.Policy, len(roleNames))
	for _, r := range roleNames {
		perms[r] = []authorization.Policy{{Resource: "data/collections/Movies/shards/*/objects/*", Verb: authorization.READ, Domain: authorization.DataDomain}}
	}
	require.NoError(t, m.CreateRolesPermissions(perms))
	snap, err := m.Snapshot(roleNames...)
	require.NoError(t, err)
	return snap
}

func TestSchedulerPatternGrants(t *testing.T) {
	t.Parallel()
	const (
		cls         = "Movies"
		node        = "Node-A"
		backendName = "gcs"
		backupID    = "pattern-grants"
	)
	ctx := context.Background()

	type createOutcome struct {
		desc backup.DistributedBackupDescriptor
		resp *models.BackupCreateResponse
		fs   *fakeScheduler
		logs *test.Hook
		err  error
	}
	// backUp runs a create as restoreCaller under auth against a cluster holding
	// users and roles, and returns the response, the descriptor it wrote and its
	// log. opts adjust the cluster before the create.
	backUp := func(t *testing.T, auth authorization.Authorizer, users, roles []string, req BackupRequest,
		opts ...func(*fakeScheduler),
	) createOutcome {
		t.Helper()
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		logger, logs := test.NewNullLogger()
		fs.log = logger
		fs.auth = auth
		for _, opt := range opts {
			opt(fs)
		}
		fs.userLister.users = users
		fs.roleLister.roles = roles
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		fs.selector.On("Backupable", ctx, mock.Anything).Return(nil)
		fs.selector.On("Shards", ctx, cls).Return([]string{node}, nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, backupID, BackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, backupID+"/"+node, BackupFile).
			Return(marshalMeta(backup.BackupDescriptor{Status: backup.Success}), nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("dst/path")
		fs.backend.On("Initialize", ctx, mock.Anything).Return(nil)
		fs.backend.On("PutObject", mock.Anything, backupID, GlobalBackupFile, mock.Anything).Return(nil)
		sReq := &StatusRequest{OpCreate, backupID, backendName, "", "", "", ""}
		fs.client.On("CanCommit", mock.Anything, node, mock.Anything).
			Return(&CanCommitResponse{Method: OpCreate, ID: backupID, Timeout: maxBooking(false)}, nil)
		fs.client.On("Commit", mock.Anything, node, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", mock.Anything, node, matchStatusReq(sReq)).
			Return(&StatusResponse{Status: backup.Success, ID: backupID, Method: OpCreate}, nil)

		req.ID, req.Backend = backupID, backendName
		s := fs.scheduler()
		resp, err := s.Backup(ctx, restoreCaller, &req)
		if err == nil {
			require.Eventually(t, func() bool { return s.backupper.lastOp.get().Status == "" },
				10*time.Second, 10*time.Millisecond, "backup did not finish")
			assert.Equal(t, backup.Success, fs.backend.globalMetaStatus())
		}
		fs.backend.RLock()
		defer fs.backend.RUnlock()
		return createOutcome{desc: fs.backend.glMeta, resp: resp, fs: fs, logs: logs, err: err}
	}
	requireRefused := func(t *testing.T, out createOutcome, kind authorization.BackupPrincipalKind) {
		t.Helper()
		require.ErrorAs(t, out.err, &authzerrors.Forbidden{})
		assert.NotErrorAs(t, out.err, &backup.ErrUnprocessable{})
		assert.EqualError(t, out.err, principalsRefusal(restoreCaller, kind, authzerrors.Forbidden{}).Error())
		assert.NotContains(t, out.err.Error(), "xavier")
		out.fs.backend.AssertNotCalled(t, "Initialize", mock.Anything, mock.Anything)
		out.fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
	}

	// req sets the kind's selector to sel (nil omits it) and the other kind's to
	// an empty list. A refusal can then come only from the kind under test.
	// picked reads the kind's IDs and skip flag from a descriptor.
	type principalKind struct {
		kind   authorization.BackupPrincipalKind
		field  string
		req    func(sel []string) BackupRequest
		picked func(d backup.DistributedBackupDescriptor) ([]string, bool)
	}
	kinds := []principalKind{
		{
			kind: authorization.BackupPrincipalUsers, field: "includeUsers",
			req:    func(sel []string) BackupRequest { return BackupRequest{IncludeUsers: sel, IncludeRoles: []string{}} },
			picked: func(d backup.DistributedBackupDescriptor) ([]string, bool) { return d.Users, d.SkipUsers },
		},
		{
			kind: authorization.BackupPrincipalRoles, field: "includeRoles",
			req:    func(sel []string) BackupRequest { return BackupRequest{IncludeUsers: []string{}, IncludeRoles: sel} },
			picked: func(d backup.DistributedBackupDescriptor) ([]string, bool) { return d.Roles, d.SkipRoles },
		},
	}
	namespacesOn := func(fs *fakeScheduler) { fs.schema.namespacesEnabled = true }

	var (
		users = []string{"alice", "bob", "xavier"}
		roles = []string{authorization.Admin, "editor", authorization.Viewer, "xavier"}
	)
	// Each grant is installed on users and roles alike. The cover check reads no
	// regex syntax beyond '.' and ".*", so .+ covers nothing.
	creates := []struct {
		grant   string
		refused bool
	}{
		{grant: "*"},
		{grant: ".*"},
		{grant: "", refused: true},
		{grant: "a*", refused: true},
		{grant: "[^x]*", refused: true},
		{grant: ".+", refused: true},
		{grant: ".", refused: true},
	}

	t.Run("a whole-store selector is answered by the grant alone, whatever the store holds", func(t *testing.T) {
		for _, kind := range kinds {
			for _, sel := range [][]string{nil, {"*"}} {
				for _, tt := range creates {
					for _, store := range [][]string{{}, {"a"}, {"a", "xavier"}} {
						t.Run(fmt.Sprintf("%s: selector %v, grant %q, store %v", kind.kind, sel, tt.grant, store), func(t *testing.T) {
							withBuiltIns := append([]string{authorization.Admin, authorization.Viewer}, store...)
							out := backUp(t, patternGrantAuthorizer(t, tt.grant, tt.grant), store, withBuiltIns, kind.req(sel))
							if tt.refused {
								requireRefused(t, out, kind.kind)
								return
							}
							require.NoError(t, out.err)
							ids, skipped := kind.picked(out.desc)
							if sel == nil {
								assert.Nil(t, ids, "a whole store names no ID")
								assert.False(t, skipped)
								return
							}
							assert.ElementsMatch(t, store, ids, "'*' names every custom ID")
							assert.Equal(t, len(store) == 0, skipped)
						})
					}
				}
			}
		}
	})

	t.Run("a pattern selector is answered by the grant alone, whatever the store holds", func(t *testing.T) {
		for _, kind := range kinds {
			for _, tt := range []struct {
				grant string
				sel   []string
				// want holds the IDs selected from the store below; nil is refused.
				want []string
			}{
				{grant: "ns1:*", sel: []string{"ns1:*"}, want: []string{"ns1:amy", "ns1:bob"}},
				{grant: "ns1:*", sel: []string{"ns1:a*"}, want: []string{"ns1:amy"}},
				{grant: "ns1:*", sel: []string{"ns1:b?b"}, want: []string{"ns1:bob"}},
				{grant: "*", sel: []string{"ns1:[ab]*"}, want: []string{"ns1:amy", "ns1:bob"}},
				{grant: "ns1:*", sel: []string{"ns1:*", "ns2:a*"}},
				{grant: "ns1:*", sel: []string{"ns1:*", "ns2:zz*"}},
				{grant: "ns1:*", sel: []string{"ns1:amy", "ns2:*"}},
				{grant: "ns1:*", sel: []string{"*:amy"}},
				{grant: "ns1:a*", sel: []string{"ns1:*"}},
				{grant: "ns1:amy", sel: []string{"ns1:am*"}},
			} {
				t.Run(fmt.Sprintf("%s: grant %s, selector %v", kind.kind, tt.grant, tt.sel), func(t *testing.T) {
					for _, ns2 := range [][]string{nil, {"ns2:amy"}} {
						store := append([]string{"ns1:amy", "ns1:bob"}, ns2...)
						out := backUp(t, patternGrantAuthorizer(t, tt.grant, tt.grant), store, store, kind.req(tt.sel), namespacesOn)
						if tt.want == nil {
							requireRefused(t, out, kind.kind)
							assert.Empty(t, out.fs.roleLister.oidcCarried)
							continue
						}
						require.NoError(t, out.err)
						ids, _ := kind.picked(out.desc)
						assert.ElementsMatch(t, tt.want, ids)
						if kind.kind == authorization.BackupPrincipalRoles {
							assert.Equal(t, [][]string{{"ns1"}}, out.fs.roleLister.oidcCarried, "only the granted namespace's OIDC assignments are carried")
						}
					}
				})
			}
		}
	})

	t.Run("a pattern grant covers the same pattern on a store without a match", func(t *testing.T) {
		storeUsers := []string{"ns3:bob"}
		storeRoles := []string{authorization.Admin, authorization.Viewer, "ns3:editor"}
		for _, kind := range kinds {
			for _, tt := range []struct {
				name          string
				sel           []string
				namespacesOff bool
				refused       bool
			}{
				{name: "ns1:* skips the snapshot", sel: []string{"ns1:*"}},
				{name: "ns1:* beside an ungranted ns2:* is refused", sel: []string{"ns1:*", "ns2:*"}, refused: true},
				{name: "* is refused", sel: []string{"*"}, refused: true},
				{name: "ns1:* with namespaces off is the kind wildcard and is refused", sel: []string{"ns1:*"}, namespacesOff: true, refused: true},
			} {
				t.Run(string(kind.kind)+": "+tt.name, func(t *testing.T) {
					var opts []func(*fakeScheduler)
					if !tt.namespacesOff {
						opts = append(opts, namespacesOn)
					}
					out := backUp(t, patternGrantAuthorizer(t, "ns1:*", "ns1:*"), storeUsers, storeRoles, kind.req(tt.sel), opts...)
					if tt.refused {
						requireRefused(t, out, kind.kind)
						return
					}
					require.NoError(t, out.err)
					ids, skipped := kind.picked(out.desc)
					assert.Nil(t, ids)
					assert.True(t, skipped)
					var warned bool
					for _, e := range out.logs.AllEntries() {
						warned = warned || (e.Level == logrus.WarnLevel && strings.HasPrefix(e.Message, fmt.Sprintf("'%s' %v matches no", kind.field, tt.sel)))
					}
					assert.True(t, warned, "the zero-match warning is logged")
				})
			}
		}
	})

	t.Run("a caller without a grant of the kind is refused the same whatever exists", func(t *testing.T) {
		for _, store := range []struct {
			name              string
			users, roles      []string
			matching, missing string
			opts              []func(*fakeScheduler)
		}{
			{name: "namespaces off", users: users, roles: roles, matching: "x*", missing: "zz*"},
			{
				name: "namespaces on", users: []string{"ns1:alice", "ns1:xavier"}, roles: []string{authorization.Admin, "ns1:xavier"},
				matching: "ns1:*", missing: "ns9:*", opts: []func(*fakeScheduler){namespacesOn},
			},
		} {
			for _, kind := range kinds {
				t.Run(store.name+", "+string(kind.kind), func(t *testing.T) {
					for _, sel := range []string{store.matching, store.missing} {
						out := backUp(t, patternGrantAuthorizer(t, "", ""), store.users, store.roles, kind.req([]string{sel}), store.opts...)
						requireRefused(t, out, kind.kind)
					}
				})
			}
		}
	})

	t.Run("each refusal writes one audited denial", func(t *testing.T) {
		for _, kind := range kinds {
			for _, tt := range []struct {
				name, grant string
				sel         []string
			}{
				{name: "omitted, kind wildcard refused", grant: ""},
				{name: "omitted, grant misses an ID", grant: "[^x]*"},
				{name: "pattern, grant misses a match", grant: "[^x]*", sel: []string{"*"}},
				{name: "pattern, no grant", grant: "", sel: []string{"x*"}},
			} {
				t.Run(string(kind.kind)+": "+tt.name, func(t *testing.T) {
					auth, audit := auditedPatternGrantAuthorizer(t, tt.grant, tt.grant)
					out := backUp(t, auth, users, roles, kind.req(tt.sel))
					requireRefused(t, out, kind.kind)
					var denials []*logrus.Entry
					for _, e := range audit.AllEntries() {
						if e.Message == "authorization denied" {
							denials = append(denials, e)
						}
					}
					require.Len(t, denials, 1)
					line, err := denials[0].String()
					require.NoError(t, err)
					assert.NotContains(t, line, "xavier")
				})
			}
		}
	})

	usersDenial := authzerrors.NewForbidden(restoreCaller, "create_backups", "backups/users/*").Error()
	rolesDenial := authzerrors.NewForbidden(restoreCaller, "create_backups", "backups/roles/*").Error()

	// The stores hold no xavier, so a refusal comes from the grant alone. This
	// protects an ID created after the check. The restore replaces that ID too,
	// and no check of the current IDs can see it.
	t.Run("a restore is answered by the grant alone, whatever the store holds", func(t *testing.T) {
		for _, scope := range []struct {
			name             string
			userOpt, rbacOpt string
			denial           string
		}{
			{name: "users and roles", denial: usersDenial},
			{name: "users", rbacOpt: models.RestoreConfigRolesOptionsNoRestore, denial: usersDenial},
			{name: "roles", userOpt: models.RestoreConfigUsersOptionsNoRestore, denial: rolesDenial},
		} {
			for _, classless := range []bool{false, true} {
				for _, tt := range creates {
					t.Run(fmt.Sprintf("%s: classless %t, grant %q", scope.name, classless, tt.grant), func(t *testing.T) {
						auth, audit := auditedPatternGrantAuthorizer(t, tt.grant, tt.grant)
						out := runRestorePrincipals(t, restorePrincipalsCase{
							auth: auth, classless: classless, userOpt: scope.userOpt, rbacOpt: scope.rbacOpt,
							currentUsers: []string{"a"}, blobUsers: []string{"a"},
							currentRoles: []string{"a"}, rbacBlob: roleOnlySnapshot(t, "a"),
						})
						if !tt.refused {
							require.NoError(t, out.err)
							assert.Len(t, out.applied, 1)
							assert.Zero(t, countDenials(audit))
							return
						}
						require.ErrorAs(t, out.err, &authzerrors.Forbidden{})
						assert.EqualError(t, out.err, scope.denial)
						assert.Equal(t, 1, countDenials(audit))
						out.fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
						assert.Empty(t, out.applied)
					})
				}
			}
		}
	})

	// "A|[^X]*" matches the text "*" but not the collection Xavier.
	t.Run("including every collection takes a grant that covers every collection", func(t *testing.T) {
		readable := marshalCoordinatorMeta(backup.DistributedBackupDescriptor{
			ID: backupID, StartedAt: time.Now().UTC(), Version: Version, ServerVersion: "1.39.6", Status: backup.Failed,
			Nodes: map[string]*backup.NodeDescriptor{node: {Classes: []string{cls}}}, SkipUsers: true, SkipRoles: true,
		})
		all := []string{"*"}
		for _, op := range []struct {
			name string
			meta []byte
			run  func(s *Scheduler) error
		}{
			{name: "create", run: func(s *Scheduler) error {
				_, err := s.Backup(ctx, restoreCaller, &BackupRequest{ID: backupID, Backend: backendName, Include: all, IncludeUsers: []string{}, IncludeRoles: []string{}})
				return err
			}},
			{name: "restore of a missing backup", run: func(s *Scheduler) error {
				_, err := s.Restore(ctx, restoreCaller, &BackupRequest{ID: backupID, Backend: backendName, Include: all}, false)
				return err
			}},
			{name: "restore of a failed backup", meta: readable, run: func(s *Scheduler) error {
				_, err := s.Restore(ctx, restoreCaller, &BackupRequest{ID: backupID, Backend: backendName, Include: all}, false)
				return err
			}},
		} {
			for _, tt := range []struct {
				grant   string
				refused bool
			}{{grant: "*"}, {grant: "A|.*"}, {grant: "A|[^X]*", refused: true}, {grant: cls, refused: true}} {
				t.Run(op.name+": grant "+tt.grant, func(t *testing.T) {
					auth, audit := auditedGrantAuthorizer(t, tt.grant, "", "")
					fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
					fs.auth = auth
					fs.selector.On("ListClasses", ctx).Return([]string{cls})
					fs.selector.On("Backupable", ctx, mock.Anything).Return(ErrAny)
					if op.meta != nil {
						fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(op.meta, nil)
					}
					fs.backend.On("GetObject", ctx, backupID, mock.Anything).Return(nil, backup.ErrNotFound{})
					fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("dst/path")

					err := op.run(fs.scheduler())
					require.Error(t, err)
					assert.Equal(t, tt.refused, errors.As(err, &authzerrors.Forbidden{}), "%v", err)
					want := 0
					if tt.refused {
						want = 1
					}
					assert.Equal(t, want, countDenials(audit))
				})
			}
		}
	})

	t.Run("a restore whose every collection is refused audits one denial", func(t *testing.T) {
		auth, audit := auditedGrantAuthorizer(t, "A|[^M]*", "*", "*")
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		fs.auth = auth
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(marshalCoordinatorMeta(backup.DistributedBackupDescriptor{
			ID: backupID, Status: backup.Success, Nodes: map[string]*backup.NodeDescriptor{node: {Classes: []string{cls}}},
		}), nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("dst/path")

		_, err := fs.scheduler().Restore(ctx, restoreCaller, &BackupRequest{ID: backupID, Backend: backendName}, false)
		require.ErrorAs(t, err, &authzerrors.Forbidden{})
		assert.Equal(t, 1, countDenials(audit))
	})

	t.Run("a restore is refused when the per-ID check refuses an ID the apply touches", func(t *testing.T) {
		// Each case puts xavier on exactly one leg of one subsystem. The
		// descriptors name no IDs, as a backup of the whole store records
		// none, so only the snapshot blobs carry the snapshot leg.
		legs := []struct {
			name string
			c    restorePrincipalsCase
			want string
		}{
			{
				name: "a current user the snapshot lacks, which the apply deletes",
				c: restorePrincipalsCase{
					currentUsers: []string{"alice", "xavier"}, blobUsers: []string{"alice"},
					currentRoles: []string{"editor"}, blobRoles: []string{"editor"},
				},
				want: usersDenial,
			},
			{
				name: "a snapshot user the cluster lacks, which the apply creates",
				c: restorePrincipalsCase{
					currentUsers: []string{"alice"}, blobUsers: []string{"alice", "xavier"},
					currentRoles: []string{"editor"}, blobRoles: []string{"editor"},
				},
				want: usersDenial,
			},
			{
				name: "a user on both sides, which the apply overwrites",
				c: restorePrincipalsCase{
					currentUsers: []string{"alice", "xavier"}, blobUsers: []string{"alice", "xavier"},
					currentRoles: []string{"editor"}, blobRoles: []string{"editor"},
				},
				want: usersDenial,
			},
			{
				name: "a current role the snapshot lacks, which the apply deletes",
				c: restorePrincipalsCase{
					currentUsers: []string{"alice"}, blobUsers: []string{"alice"},
					currentRoles: []string{"editor", "xavier", authorization.Admin}, blobRoles: []string{"editor"},
				},
				want: rolesDenial,
			},
			{
				name: "a snapshot role the cluster lacks, which the apply creates",
				c: restorePrincipalsCase{
					currentUsers: []string{"alice"}, blobUsers: []string{"alice"},
					currentRoles: []string{"editor"}, blobRoles: []string{"editor", "xavier"},
				},
				want: rolesDenial,
			},
			{
				name: "a role on both sides, which the apply overwrites",
				c: restorePrincipalsCase{
					currentUsers: []string{"alice"}, blobUsers: []string{"alice"},
					currentRoles: []string{"editor", "xavier"}, blobRoles: []string{"editor", "xavier"},
				},
				want: rolesDenial,
			},
		}
		// How the audit log writes the kind wildcard that each denial names.
		audited := map[string]string{usersDenial: "[Domain: backups, User: *]", rolesDenial: "[Domain: backups, Role: *]"}
		for _, leg := range legs {
			t.Run(leg.name, func(t *testing.T) {
				c := leg.c
				auth, audit := auditedPatternGrantAuthorizer(t, "*", "*")
				c.auth = idDenier{Manager: auth, ids: []string{"xavier"}}
				out := runRestorePrincipals(t, c)
				require.ErrorAs(t, out.err, &authzerrors.Forbidden{}, "restored over a refused xavier")
				assert.EqualError(t, out.err, leg.want)
				out.fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
				assert.Empty(t, out.applied)

				var denials []*logrus.Entry
				for _, e := range audit.AllEntries() {
					if e.Message == "authorization denied" {
						denials = append(denials, e)
					}
				}
				require.Len(t, denials, 1, "audit denials for a restore refused over xavier")
				assert.Equal(t, audited[leg.want], denials[0].Data["resource"])
				line, err := denials[0].String()
				require.NoError(t, err)
				assert.NotContains(t, line, "xavier")

				c.auth = auth
				out = runRestorePrincipals(t, c)
				require.NoError(t, out.err, "the same restore with xavier permitted")
				assert.Len(t, out.applied, 1)
			})
		}

		// The restore re-applies root's assignments from config, so a current
		// root role is not checked.
		t.Run("an env-configured built-in role on the cluster is not checked", func(t *testing.T) {
			out := runRestorePrincipals(t, restorePrincipalsCase{
				auth:         idDenier{Manager: patternGrantAuthorizer(t, "*", "*"), ids: []string{authorization.Root}},
				currentUsers: []string{"a", "b"}, blobUsers: []string{"a", "c"},
				currentRoles: []string{"e", "w", authorization.Root}, rbacBlob: roleOnlySnapshot(t, "e", "r"),
			})
			require.NoError(t, out.err)
			assert.Len(t, out.applied, 1)
		})

		t.Run("an API-managed built-in role on the cluster is checked", func(t *testing.T) {
			out := runRestorePrincipals(t, restorePrincipalsCase{
				auth:         idDenier{Manager: patternGrantAuthorizer(t, "*", "*"), ids: []string{authorization.Admin}},
				currentUsers: []string{"a", "b"}, blobUsers: []string{"a", "c"},
				currentRoles: []string{"e", "w", authorization.Admin}, rbacBlob: roleOnlySnapshot(t, "e", "r"),
			})
			require.ErrorAs(t, out.err, &authzerrors.Forbidden{})
			assert.EqualError(t, out.err, rolesDenial)
			out.fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
			assert.Empty(t, out.applied)
		})

		t.Run("built-in role rows in the snapshot are checked", func(t *testing.T) {
			// A full RBAC snapshot carries the built-in roles' rows.
			out := runRestorePrincipals(t, restorePrincipalsCase{
				auth:         idDenier{Manager: patternGrantAuthorizer(t, "*", "*"), ids: []string{authorization.Root}},
				currentUsers: []string{"a"}, blobUsers: []string{"a"},
				currentRoles: []string{"e"}, blobRoles: []string{"e"},
			})
			require.ErrorAs(t, out.err, &authzerrors.Forbidden{})
			assert.EqualError(t, out.err, rolesDenial)
			assert.Empty(t, out.applied)
		})

		t.Run("an unreadable snapshot fails without naming what it holds", func(t *testing.T) {
			for _, tt := range []struct {
				name string
				c    restorePrincipalsCase
				want string
			}{
				{
					// encoding/json names the map key of a mistyped value.
					name: "users",
					c: restorePrincipalsCase{
						userBlob: []byte(`{"Data":{"Users":{"xavier":"not a user"}},"Version":0}`),
						rbacOpt:  models.RestoreConfigRolesOptionsNoRestore,
					},
					want: "the backup's users snapshot cannot be read",
				},
				{
					name: "roles",
					c: restorePrincipalsCase{
						rbacBlob: []byte(`{"roles_policies":[["role:xavier",1]],"version":1}`),
						userOpt:  models.RestoreConfigUsersOptionsNoRestore,
					},
					want: "the backup's roles snapshot cannot be read",
				},
			} {
				t.Run(tt.name, func(t *testing.T) {
					c := tt.c
					c.auth = patternGrantAuthorizer(t, "*", "*")
					out := runRestorePrincipals(t, c)
					require.IsType(t, backup.ErrUnprocessable{}, out.err)
					assert.EqualError(t, out.err, tt.want)
					out.fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
				})
			}
		})

		t.Run("an empty store and an empty snapshot still need the kind wildcard", func(t *testing.T) {
			out := runRestorePrincipals(t, restorePrincipalsCase{
				auth:     patternGrantAuthorizer(t, "", ""),
				userBlob: makeUserSnapshot(t), rbacOpt: models.RestoreConfigRolesOptionsNoRestore,
			})
			require.ErrorAs(t, out.err, &authzerrors.Forbidden{})
			out.fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
			assert.Empty(t, out.applied)
		})
	})
}
