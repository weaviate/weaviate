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
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/namespaces"
)

// Five IDs listed out of order: a descriptor list comes from map iteration, so
// fewer IDs could pass an unsorted check by chance.
var (
	unsortedUsers = []string{"ns1:erin", "ns1:carol", "ns1:alice", "ns1:dave", "ns1:bob"}
	unsortedRoles = []string{"ns1:writer", "ns1:auditor", "ns1:editor", "ns1:reader", "ns1:owner"}
	qualifiedIDs  = []string{
		"backups/users/ns1:alice", "backups/users/ns1:bob", "backups/users/ns1:carol", "backups/users/ns1:dave", "backups/users/ns1:erin",
		"backups/roles/ns1:auditor", "backups/roles/ns1:editor", "backups/roles/ns1:owner", "backups/roles/ns1:reader", "backups/roles/ns1:writer",
	}
	strippedIDs = []string{
		"backups/users/alice", "backups/users/bob", "backups/users/carol", "backups/users/dave", "backups/users/erin",
		"backups/roles/auditor", "backups/roles/editor", "backups/roles/owner", "backups/roles/reader", "backups/roles/writer",
	}
)

func TestSchedulerBackupPrincipals(t *testing.T) {
	t.Parallel()
	const (
		cls         = "Movies"
		node        = "Node-A"
		backendName = "gcs"
		backupID    = "principals"
	)
	ctx := context.Background()
	caller := &models.Principal{Username: "operator"}
	call := func(resources ...string) mocks.AuthZReq {
		return mocks.AuthZReq{Principal: caller, Verb: authorization.CREATE, Resources: resources, Method: mocks.MethodAuthorize}
	}
	// filtered is the per-ID check of an omitted or pattern selector.
	filtered := func(resources ...string) mocks.AuthZReq {
		return mocks.AuthZReq{Principal: caller, Verb: authorization.CREATE, Resources: resources, Method: mocks.MethodFilterAuthorizedResources}
	}

	// setup wires a create that runs to completion and returns the request the
	// participant receives.
	setup := func(fs *fakeScheduler) *Request {
		nodeReq := new(Request)
		fs.userLister.users = []string{"alice", "bob"}
		fs.roleLister.roles = []string{"editor", "writer"}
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
			Return(&CanCommitResponse{Method: OpCreate, ID: backupID, Timeout: maxBooking(false)}, nil).
			Run(func(a mock.Arguments) { *nodeReq = *a.Get(2).(*Request) })
		fs.client.On("Commit", mock.Anything, node, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", mock.Anything, node, matchStatusReq(sReq)).
			Return(&StatusResponse{Status: backup.Success, ID: backupID, Method: OpCreate}, nil)
		return nodeReq
	}
	run := func(t *testing.T, fs *fakeScheduler, req *BackupRequest) error {
		t.Helper()
		s := fs.scheduler()
		_, err := s.Backup(ctx, caller, req)
		if err == nil {
			require.Eventually(t, func() bool { return s.backupper.lastOp.get().Status == "" },
				10*time.Second, 10*time.Millisecond, "backup did not finish")
			assert.Equal(t, backup.Success, fs.backend.globalMetaStatus())
		}
		return err
	}
	// requireRefused asserts err is the 403 refusing kind, which names no ID,
	// and that the create touched neither the backend nor a participant.
	requireRefused := func(t *testing.T, fs *fakeScheduler, err error, kind authorization.BackupPrincipalKind) {
		t.Helper()
		require.ErrorAs(t, err, &authzerrors.Forbidden{})
		assert.NotErrorAs(t, err, &backup.ErrUnprocessable{})
		assert.EqualError(t, err, principalsRefusal(caller, kind, authzerrors.Forbidden{}).Error())
		fs.backend.AssertNotCalled(t, "Initialize", mock.Anything, mock.Anything)
		fs.backend.AssertNotCalled(t, "PutObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
	}

	t.Run("an omitted selector checks its kind wildcard and every current ID after the class check", func(t *testing.T) {
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		nodeReq := setup(fs)
		fs.roleLister.roles = []string{"writer", authorization.Admin, "editor"}

		require.NoError(t, run(t, fs, &BackupRequest{ID: backupID, Backend: backendName}))
		assert.Equal(t, []mocks.AuthZReq{
			filtered("backups/collections/Movies"),
			call("backups/users/*"),
			filtered("backups/users/alice", "backups/users/bob"),
			call("backups/roles/*"),
			filtered("backups/roles/editor", "backups/roles/writer"),
		}, fs.auth.(*mocks.FakeAuthorizer).Calls())
		assert.False(t, nodeReq.SkipUsers)
		assert.False(t, nodeReq.SkipRoles)
		assert.Nil(t, nodeReq.Users, "the whole user store is backed up")
		assert.Nil(t, nodeReq.Roles, "the whole role store is backed up")
	})

	t.Run("an omitted selector the caller may not back up in full is refused", func(t *testing.T) {
		users := authorization.BackupPrincipalUsers
		roles := authorization.BackupPrincipalRoles
		tests := []struct {
			name string
			deny []string
			// emptyStores lists no user and no custom role.
			emptyStores bool
			kind        authorization.BackupPrincipalKind
			denied      string
			want        []mocks.AuthZReq
		}{
			{
				name: "users wildcard denied, every user granted by name", deny: []string{"backups/users/*"}, kind: users,
				want: []mocks.AuthZReq{call("backups/users/*")},
			},
			{
				name: "one user denied", deny: []string{"backups/users/bob"}, kind: users, denied: "bob",
				want: []mocks.AuthZReq{call("backups/users/*"), filtered("backups/users/alice", "backups/users/bob")},
			},
			{
				name: "no user permitted", deny: []string{"backups/users/*", "backups/users/alice", "backups/users/bob"}, kind: users, denied: "alice",
				want: []mocks.AuthZReq{call("backups/users/*")},
			},
			{
				name: "users wildcard denied on an empty store", deny: []string{"backups/users/*"}, emptyStores: true, kind: users,
				want: []mocks.AuthZReq{call("backups/users/*")},
			},
			{
				name: "roles wildcard denied, every role granted by name", deny: []string{"backups/roles/*"}, kind: roles,
				want: []mocks.AuthZReq{call("backups/users/*"), filtered("backups/users/alice", "backups/users/bob"), call("backups/roles/*")},
			},
			{
				name: "one role denied", deny: []string{"backups/roles/editor"}, kind: roles, denied: "editor",
				want: []mocks.AuthZReq{
					call("backups/users/*"), filtered("backups/users/alice", "backups/users/bob"),
					call("backups/roles/*"), filtered("backups/roles/editor", "backups/roles/writer"),
				},
			},
			{
				name: "no role permitted", deny: []string{"backups/roles/*", "backups/roles/editor", "backups/roles/writer"}, kind: roles, denied: "editor",
				want: []mocks.AuthZReq{call("backups/users/*"), filtered("backups/users/alice", "backups/users/bob"), call("backups/roles/*")},
			},
			{
				name: "roles wildcard denied on an empty store", deny: []string{"backups/roles/*"}, emptyStores: true, kind: roles,
				want: []mocks.AuthZReq{call("backups/users/*"), call("backups/roles/*")},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
				fs.auth.(*mocks.FakeAuthorizer).Deny(tt.deny...)
				setup(fs)
				if tt.emptyStores {
					fs.userLister.users, fs.roleLister.roles = nil, []string{authorization.Admin}
				}

				err := run(t, fs, &BackupRequest{ID: backupID, Backend: backendName})
				requireRefused(t, fs, err, tt.kind)
				if tt.denied != "" {
					assert.NotContains(t, err.Error(), tt.denied)
				}
				assert.Equal(t, append([]mocks.AuthZReq{filtered("backups/collections/Movies")}, tt.want...),
					fs.auth.(*mocks.FakeAuthorizer).Calls())
			})
		}
	})

	t.Run("explicit empty lists back up the collections with no users or roles check", func(t *testing.T) {
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		fs.auth.(*mocks.FakeAuthorizer).Deny(wholeStores...)
		nodeReq := setup(fs)

		require.NoError(t, run(t, fs, &BackupRequest{
			ID: backupID, Backend: backendName, IncludeUsers: []string{}, IncludeRoles: []string{},
		}))
		assert.Equal(t, []mocks.AuthZReq{filtered("backups/collections/Movies")}, fs.auth.(*mocks.FakeAuthorizer).Calls())
		assert.Equal(t, []string{cls}, nodeReq.Classes)
		assert.True(t, nodeReq.SkipUsers)
		assert.True(t, nodeReq.SkipRoles)
	})

	t.Run("per-ID checks name IDs as this cluster's grants do", func(t *testing.T) {
		for _, tt := range []struct {
			name         string
			nsEnabled    bool
			users, roles []string
			// pattern is what the selector ns1:* is checked as.
			pattern string
		}{
			{
				name: "namespaces on", nsEnabled: true, pattern: "ns1:.*",
				users: []string{"backups/users/ns1:alice", "backups/users/ns1:bob"}, roles: []string{"backups/roles/ns1:editor"},
			},
			{
				name: "namespaces off", pattern: ".*",
				users: []string{"backups/users/alice", "backups/users/bob"}, roles: []string{"backups/roles/editor"},
			},
		} {
			for _, sel := range []struct {
				name         string
				users, roles []string
				wildcards    bool
			}{
				{name: "omitted selectors", wildcards: true},
				{name: "pattern selectors", users: []string{"ns1:*"}, roles: []string{"ns1:*"}},
			} {
				t.Run(tt.name+", "+sel.name, func(t *testing.T) {
					fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
					fs.schema.namespacesEnabled = tt.nsEnabled
					if !sel.wildcards {
						fs.auth.(*mocks.FakeAuthorizer).Deny("backups/users/*", "backups/roles/*")
					}
					nodeReq := setup(fs)
					fs.userLister.users = []string{"ns1:bob", "ns1:alice"}
					fs.roleLister.roles = []string{"ns1:editor"}

					require.NoError(t, run(t, fs, &BackupRequest{
						ID: backupID, Backend: backendName, Include: []string{cls},
						IncludeUsers: sel.users, IncludeRoles: sel.roles,
					}))
					want := []mocks.AuthZReq{call("backups/collections/Movies")}
					if sel.wildcards {
						want = append(want, call("backups/users/*"), filtered(tt.users...), call("backups/roles/*"), filtered(tt.roles...))
					} else {
						want = append(want, call("backups/users/"+tt.pattern), filtered(tt.users...), call("backups/roles/"+tt.pattern), filtered(tt.roles...))
						assert.ElementsMatch(t, []string{"ns1:alice", "ns1:bob"}, nodeReq.Users, "the snapshot keeps the stored IDs")
						assert.Equal(t, []string{"ns1:editor"}, nodeReq.Roles)
					}
					assert.Equal(t, want, fs.auth.(*mocks.FakeAuthorizer).Calls())
				})
			}
		}
	})

	// xavier joins the store after the first listing, and the caller may not
	// back up xavier. A second listing would therefore either refuse the request
	// or carry xavier.
	t.Run("the users checked are the listing the backup uses", func(t *testing.T) {
		for _, tt := range []struct {
			name         string
			users, roles []string
		}{
			{name: "a pattern selector", users: []string{"*"}},
			{name: "an omitted selector carrying assignments", roles: []string{"editor"}},
		} {
			t.Run(tt.name, func(t *testing.T) {
				fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
				fs.auth.(*mocks.FakeAuthorizer).Deny("backups/users/xavier")
				nodeReq := setup(fs)
				s := fs.scheduler()
				lister := &changingUserLister{first: []string{"alice", "bob"}, then: []string{"alice", "bob", "xavier"}}
				s.userLister = lister

				_, err := s.Backup(ctx, caller, &BackupRequest{
					ID: backupID, Backend: backendName, IncludeUsers: tt.users, IncludeRoles: tt.roles,
				})
				require.NoError(t, err)
				require.Eventually(t, func() bool { return s.backupper.lastOp.get().Status == "" },
					10*time.Second, 10*time.Millisecond, "backup did not finish")
				assert.Equal(t, backup.Success, fs.backend.globalMetaStatus())
				if tt.users != nil {
					assert.Equal(t, []string{"alice", "bob"}, nodeReq.Users, "xavier joined after the check")
				} else {
					assert.Equal(t, [][]string{{"alice", "bob"}}, fs.roleLister.carried, "xavier joined after the check")
				}
				assert.Equal(t, 1, lister.calls)
			})
		}
	})

	t.Run("a skipped RBAC snapshot carries the users' built-in assignments", func(t *testing.T) {
		assignments := []byte(`{"version":1,"grouping_policies":[["db:alice","role:admin"]]}`)
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		setup(fs)
		fs.roleLister.assignments = assignments

		require.NoError(t, run(t, fs, &BackupRequest{
			ID: backupID, Backend: backendName, IncludeRoles: []string{},
		}))
		assert.Equal(t, [][]string{{"alice", "bob"}}, fs.roleLister.carried)
		fs.backend.RLock()
		defer fs.backend.RUnlock()
		assert.True(t, fs.backend.glMeta.SkipRoles)
		assert.False(t, fs.backend.glMeta.SkipUsers)
		assert.Equal(t, assignments, []byte(fs.backend.glMeta.BuiltInRoleAssignments))
	})

	t.Run("a non-Forbidden authorizer error fails as Unprocessable", func(t *testing.T) {
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		fs.auth.(*mocks.FakeAuthorizer).SetErrAfter(1, ErrAny)
		setup(fs)

		err := run(t, fs, &BackupRequest{ID: backupID, Backend: backendName})
		assert.IsType(t, backup.ErrUnprocessable{}, err)
		assert.Contains(t, err.Error(), ErrAny.Error())
		fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("literal selectors are checked per ID, sorted, before the store is read", func(t *testing.T) {
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		nodeReq := setup(fs)

		require.NoError(t, run(t, fs, &BackupRequest{
			ID: backupID, Backend: backendName, Include: []string{cls},
			IncludeUsers: []string{"bob", "alice"}, IncludeRoles: []string{"writer", "editor"},
		}))
		assert.Equal(t, []mocks.AuthZReq{
			call("backups/collections/Movies", "backups/users/alice", "backups/users/bob", "backups/roles/editor", "backups/roles/writer"),
		}, fs.auth.(*mocks.FakeAuthorizer).Calls())
		assert.ElementsMatch(t, []string{"alice", "bob"}, nodeReq.Users)
		assert.ElementsMatch(t, []string{"editor", "writer"}, nodeReq.Roles)
	})

	t.Run("a pattern after a literal is checked as a pattern, then every ID the list selects", func(t *testing.T) {
		for _, kind := range []struct {
			kind             authorization.BackupPrincipalKind
			literal, pattern string
			grant            string
			// ids is the listing; the pattern matches all but the literal.
			ids    []string
			req    func(sel []string) BackupRequest
			picked func(r *Request) []string
		}{
			{
				kind: authorization.BackupPrincipalUsers, literal: "bob", pattern: "a*", grant: "a.*", ids: []string{"bob", "anna", "alice"},
				req:    func(sel []string) BackupRequest { return BackupRequest{IncludeUsers: sel, IncludeRoles: []string{}} },
				picked: func(r *Request) []string { return r.Users },
			},
			{
				kind: authorization.BackupPrincipalRoles, literal: "writer", pattern: "e*", grant: "e.*", ids: []string{"writer", "eve", "editor"},
				req:    func(sel []string) BackupRequest { return BackupRequest{IncludeUsers: []string{}, IncludeRoles: sel} },
				picked: func(r *Request) []string { return r.Roles },
			},
		} {
			resources := func(ids ...string) []string { return authorization.BackupPrincipals(kind.kind, ids...) }
			patternCheck := call(resources(kind.grant)...)
			idCheck := filtered(resources(slices.Sorted(slices.Values(kind.ids))...)...)
			for _, tt := range []struct {
				name   string
				deny   []string
				want   []mocks.AuthZReq
				refuse bool
			}{
				{name: "pattern and IDs permitted", want: []mocks.AuthZReq{patternCheck, idCheck}},
				{name: "pattern refused", deny: resources(kind.grant), want: []mocks.AuthZReq{patternCheck}, refuse: true},
				{name: "pattern passed but the backstop refuses a match", deny: resources(kind.ids[2]), want: []mocks.AuthZReq{patternCheck, idCheck}, refuse: true},
			} {
				t.Run(string(kind.kind)+": "+tt.name, func(t *testing.T) {
					fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
					fs.auth.(*mocks.FakeAuthorizer).Deny(tt.deny...)
					nodeReq := setup(fs)
					if kind.kind == authorization.BackupPrincipalUsers {
						fs.userLister.users = kind.ids
					} else {
						fs.roleLister.roles = kind.ids
					}
					req := kind.req([]string{kind.literal, kind.pattern})
					req.ID, req.Backend, req.Include = backupID, backendName, []string{cls}

					err := run(t, fs, &req)
					literals := call(append([]string{"backups/collections/Movies"}, resources(kind.literal)...)...)
					assert.Equal(t, append([]mocks.AuthZReq{literals}, tt.want...), fs.auth.(*mocks.FakeAuthorizer).Calls())
					if tt.refuse {
						requireRefused(t, fs, err, kind.kind)
						return
					}
					require.NoError(t, err)
					assert.ElementsMatch(t, kind.ids, kind.picked(nodeReq))
				})
			}
		}
	})

	t.Run("a non-Forbidden error from the per-ID check fails as Unprocessable", func(t *testing.T) {
		for _, tt := range []struct {
			name string
			sel  []string
		}{
			{name: "omitted"},
			{name: "pattern", sel: []string{"a*"}},
		} {
			t.Run(tt.name, func(t *testing.T) {
				fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
				// The collections and kind checks pass; the next call fails.
				fs.auth.(*mocks.FakeAuthorizer).SetErrAfter(2, ErrAny)
				setup(fs)

				err := run(t, fs, &BackupRequest{ID: backupID, Backend: backendName, IncludeUsers: tt.sel, IncludeRoles: []string{}})
				assert.IsType(t, backup.ErrUnprocessable{}, err)
				assert.ErrorContains(t, err, ErrAny.Error())
				fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
			})
		}
	})

	t.Run("a pattern selector for a disabled subsystem is authorized before it is refused", func(t *testing.T) {
		for _, tt := range []struct {
			kind authorization.BackupPrincipalKind
			req  BackupRequest
			want string
		}{
			{kind: authorization.BackupPrincipalUsers, req: BackupRequest{IncludeUsers: []string{"a*"}}, want: "backups/users/a.*"},
			{kind: authorization.BackupPrincipalRoles, req: BackupRequest{IncludeRoles: []string{"e*"}}, want: "backups/roles/e.*"},
		} {
			t.Run(string(tt.kind), func(t *testing.T) {
				fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
				fs.nilListers = true
				fs.auth.(*mocks.FakeAuthorizer).Deny(append([]string{tt.want}, wholeStores...)...)
				setup(fs)
				req := tt.req
				req.ID, req.Backend = backupID, backendName

				err := run(t, fs, &req)
				requireRefused(t, fs, err, tt.kind)
				assert.Equal(t, []mocks.AuthZReq{filtered("backups/collections/Movies"), call(tt.want)}, fs.auth.(*mocks.FakeAuthorizer).Calls())
			})
		}
	})

	// The caller may back up bob and writer by name and nothing else. Whether a
	// literal selector names an existing ID or a missing one, the answer is the
	// same 403 and the store is never read.
	t.Run("a denied literal selector gets the same 403 whatever exists", func(t *testing.T) {
		denied := []string{
			"backups/users/*", "backups/users/alice", "backups/users/ghost",
			"backups/roles/*", "backups/roles/editor", "backups/roles/ghost",
		}
		tests := []struct {
			name         string
			users, roles []string
			want         string
		}{
			{name: "literal user that exists", users: []string{"alice"}, want: "backups/users/alice"},
			{name: "literal user that does not exist", users: []string{"ghost"}, want: "backups/users/ghost"},
			{name: "literal user beside a pattern", users: []string{"alice", "b*"}, want: "backups/users/alice"},
			{name: "literal role that exists", roles: []string{"editor"}, want: "backups/roles/editor"},
			{name: "literal role that does not exist", roles: []string{"ghost"}, want: "backups/roles/ghost"},
			{name: "literal role beside a pattern", roles: []string{"editor", "w*"}, want: "backups/roles/editor"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
				fs.auth.(*mocks.FakeAuthorizer).Deny(denied...)
				setup(fs)
				req := &BackupRequest{ID: backupID, Backend: backendName, IncludeUsers: tt.users, IncludeRoles: tt.roles}

				err := run(t, fs, req)
				require.ErrorAs(t, err, &authzerrors.Forbidden{})
				assert.EqualError(t, err, authzerrors.NewForbidden(caller, authorization.CREATE, tt.want).Error())
				assert.Equal(t, []mocks.AuthZReq{call(tt.want)}, fs.auth.(*mocks.FakeAuthorizer).Calls())
				fs.selector.AssertNotCalled(t, "ListClasses", mock.Anything)
				fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
			})
		}

		t.Run("a collection shares the selector's one call and the same 403", func(t *testing.T) {
			fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
			fs.auth.(*mocks.FakeAuthorizer).Deny(denied...)
			setup(fs)

			err := run(t, fs, &BackupRequest{
				ID: backupID, Backend: backendName, Include: []string{cls}, IncludeUsers: []string{"alice"},
			})
			require.ErrorAs(t, err, &authzerrors.Forbidden{})
			assert.EqualError(t, err, authzerrors.NewForbidden(caller, authorization.CREATE, "backups/users/alice").Error())
			assert.Equal(t, []mocks.AuthZReq{
				call("backups/collections/Movies", "backups/users/alice"),
			}, fs.auth.(*mocks.FakeAuthorizer).Calls())
			fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
		})
	})
}

// changingUserLister returns first on its first call and then on every later
// one, as a store that gains a user mid-request does.
type changingUserLister struct {
	calls       int
	first, then []string
}

func (l *changingUserLister) ListAllUsers() []string {
	l.calls++
	if l.calls == 1 {
		return l.first
	}
	return l.then
}

// restorePrincipalsCase describes one restore: what the backup descriptor
// records, the version of the node that uploaded the blobs, and what the
// cluster and request look like.
type restorePrincipalsCase struct {
	users, roles []string
	// blobUsers and blobRoles are the IDs inside the snapshots; unset, they
	// follow users and roles.
	blobUsers, blobRoles []string
	// userBlob and rbacBlob, when set, replace the snapshots built from the IDs.
	userBlob, rbacBlob []byte
	// noBlobs leaves both snapshots out of the backup.
	noBlobs bool
	// classless backs up no collection and restores without Include.
	classless bool
	// skipUsers and skipRoles are the backup descriptor's skip flags.
	skipUsers, skipRoles bool
	// status, when set, replaces the backup descriptor's Success status.
	status backup.Status
	// nilPrincipal restores as a nil principal instead of restoreCaller.
	nilPrincipal bool
	// currentUsers and currentRoles are what the restoring cluster holds.
	currentUsers, currentRoles []string
	// nilListers turns dynamic users and RBAC off on the restoring cluster.
	nilListers         bool
	namespacesEnabled  bool
	userOpt, rbacOpt   string
	reqUsers, reqRoles []string
	deny               []string
	// auth replaces the fake authorizer; deny is then ignored and no calls are
	// recorded.
	auth authorization.Authorizer
}

// restoreCaller is the principal runRestorePrincipals restores as, unless the
// case sets nilPrincipal.
var restoreCaller = &models.Principal{Username: "operator", UserType: models.UserTypeInputDb}

type restorePrincipalsOutcome struct {
	err     error
	calls   []mocks.AuthZReq
	applied []rolesAndUsersCall
	// restoreMeta is the restore descriptor the restore persisted.
	restoreMeta backup.DistributedBackupDescriptor
	fs          *fakeScheduler
}

func runRestorePrincipals(t *testing.T, c restorePrincipalsCase) restorePrincipalsOutcome {
	t.Helper()
	const (
		backupID = "restore-principals"
		node     = "Node-A"
	)
	ctx := context.Background()
	blobIDs := func(ids ...[]string) []string {
		for _, candidate := range ids {
			if len(candidate) > 0 {
				return candidate
			}
		}
		return nil
	}
	userBlob, rbacBlob := c.userBlob, c.rbacBlob
	if userBlob == nil && !c.noBlobs {
		userBlob = makeUserSnapshot(t, blobIDs(c.blobUsers, c.users, []string{"ns1:alice"})...)
	}
	if rbacBlob == nil && !c.noBlobs {
		rbacBlob = makeRbacSnapshot(t, blobIDs(c.blobRoles, c.roles, []string{"ns1:editor"})...)
	}
	classes := []string{"Movies"}
	var classDescs []backup.ClassDescriptor
	if c.classless {
		classes = nil
	} else {
		classDescs = []backup.ClassDescriptor{{Name: "Movies"}}
	}
	status := backup.Success
	if c.status != "" {
		status = c.status
	}
	nodeMeta, err := json.Marshal(backup.BackupDescriptor{
		ID: backupID, Status: backup.Success, ServerVersion: "1.39.6",
		Classes:     classDescs,
		UserBackups: userBlob,
		RbacBackups: rbacBlob,
	})
	require.NoError(t, err)
	meta := backup.DistributedBackupDescriptor{
		ID: backupID, StartedAt: time.Now().UTC(), Version: Version,
		ServerVersion: "1.39.6", Status: status, Leader: node,
		Nodes: map[string]*backup.NodeDescriptor{node: {Classes: classes}},
		Users: c.users, Roles: c.roles, SkipUsers: c.skipUsers, SkipRoles: c.skipRoles,
	}

	fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
	fs.nilListers = c.nilListers
	fs.schema.namespacesEnabled = c.namespacesEnabled
	if c.namespacesEnabled {
		fs.namespaces = namespaces.NewMockExisterInState(t, map[string]cmd.NamespaceState{"ns1": cmd.NamespaceStateActive})
	}
	fs.userLister.users = c.currentUsers
	fs.roleLister.roles = c.currentRoles
	if c.auth != nil {
		fs.auth = c.auth
	} else {
		fs.auth.(*mocks.FakeAuthorizer).Deny(c.deny...)
	}
	rec := &recordingRolesAndUsersRestorer{}
	fs.rolesAndUsers = rec
	fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
	fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
	fs.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
	fs.backend.On("GetObject", ctx, backupID+"/"+node, BackupFile).Return(nodeMeta, nil)
	fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
	fs.backend.On("PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.Anything).Return(nil)
	fs.client.On("CanCommit", mock.Anything, node, mock.Anything).
		Return(&CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: maxBooking(false)}, nil)
	fs.client.On("Commit", mock.Anything, node, mock.Anything).Return(nil)
	fs.client.On("Status", mock.Anything, node, mock.Anything).
		Return(&StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}, nil)

	opt := func(o, def string) string {
		if o == "" {
			return def
		}
		return o
	}
	pr := restoreCaller
	if c.nilPrincipal {
		pr = nil
	}
	s := fs.scheduler()
	_, err = s.Restore(ctx, pr, &BackupRequest{
		ID: backupID, Backend: "gcs", Include: classes,
		UserRestoreOption: opt(c.userOpt, models.RestoreConfigUsersOptionsAll),
		RbacRestoreOption: opt(c.rbacOpt, models.RestoreConfigRolesOptionsAll),
		IncludeUsers:      c.reqUsers, IncludeRoles: c.reqRoles,
	}, false)
	if err == nil {
		require.Eventually(t, func() bool { return s.restorer.lastOp.get().Status == "" },
			10*time.Second, 10*time.Millisecond, "restore did not finish")
	}
	fs.backend.RLock()
	restoreMeta := fs.backend.glMeta
	fs.backend.RUnlock()
	var calls []mocks.AuthZReq
	if fake, ok := fs.auth.(*mocks.FakeAuthorizer); ok {
		calls = fake.Calls()
	}
	return restorePrincipalsOutcome{
		err: err, calls: calls,
		applied: rec.recorded(), restoreMeta: restoreMeta, fs: fs,
	}
}

func TestSelectorToGrant(t *testing.T) {
	t.Parallel()
	for selector, want := range map[string]string{
		"*": ".*", "ns1:*": "ns1:.*", "a?b": "a.b", "*@x.com": ".*@x.com",
		"[ab]*": ".*", "ns1:[ab]*": ".*", "a\\*": ".*",
	} {
		assert.Equal(t, want, selectorToGrant(selector), selector)
	}
}

func TestPrincipalsRefusal(t *testing.T) {
	t.Parallel()
	caller := &models.Principal{Username: "operator"}
	for _, tt := range []struct {
		name string
		kind authorization.BackupPrincipalKind
		want string
	}{
		{
			name: "a users refusal names the kind wildcard and both ways out",
			kind: authorization.BackupPrincipalUsers,
			want: "authorization, forbidden action: user 'operator' has insufficient permissions to create_backups [backups/users/*]: " +
				"the backup selects users you may not back up; get one manage_backups permission that covers each wildcard you send, or '*' if you omit 'includeUsers', or send 'includeUsers': [] to leave them out",
		},
		{
			name: "a roles refusal names the kind wildcard and both ways out",
			kind: authorization.BackupPrincipalRoles,
			want: "authorization, forbidden action: user 'operator' has insufficient permissions to create_backups [backups/roles/*]: " +
				"the backup selects roles you may not back up; get one manage_backups permission that covers each wildcard you send, or '*' if you omit 'includeRoles', or send 'includeRoles': [] to leave them out",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := principalsRefusal(caller, tt.kind, authzerrors.NewForbidden(caller, authorization.CREATE, "backups/"+string(tt.kind)+"/xavier"))
			require.ErrorAs(t, err, &authzerrors.Forbidden{})
			assert.EqualError(t, err, tt.want)
		})
	}
}

func TestSchedulerRestorePrincipals(t *testing.T) {
	t.Parallel()
	caller := restoreCaller
	collections := mocks.AuthZReq{Principal: caller, Verb: authorization.CREATE, Resources: []string{"backups/collections/Movies"}, Method: mocks.MethodAuthorize}

	// fullSnapshotRoles lists, sorted, the roles resources a full RBAC snapshot
	// of roles names: those roles and the built-in roles whose rows it carries.
	fullSnapshotRoles := func(roles ...string) []string {
		return slices.Sorted(slices.Values(authorization.BackupRoles(slices.Concat(authorization.BuiltInRoles, roles)...)))
	}
	allowed := []struct {
		name string
		c    restorePrincipalsCase
		want []string
		// ids are the resources of each per-ID check after the wildcards.
		ids [][]string
	}{
		{
			name: "an applied restore checks the kind wildcards, then every ID it touches",
			c: restorePrincipalsCase{
				users: unsortedUsers, roles: unsortedRoles, namespacesEnabled: true,
				currentUsers: []string{"ns2:zed"}, currentRoles: []string{"ns2:zed", authorization.Viewer},
			},
			want: wholeStores,
			ids: [][]string{
				append(slices.Clone(qualifiedIDs[:5]), "backups/users/ns2:zed"),
				fullSnapshotRoles(append(slices.Clone(unsortedRoles), "ns2:zed")...),
			},
		},
		{
			name: "namespaces off checks the stripped IDs",
			c: restorePrincipalsCase{
				users: unsortedUsers, roles: unsortedRoles,
				currentUsers: []string{"zed"}, currentRoles: []string{"zed", authorization.Viewer},
			},
			want: wholeStores,
			ids: [][]string{
				append(slices.Clone(strippedIDs[:5]), "backups/users/zed"),
				fullSnapshotRoles("auditor", "editor", "owner", "reader", "writer", "zed"),
			},
		},
		{
			name: "request includeUsers and includeRoles are ignored",
			c: restorePrincipalsCase{
				users: []string{"ns1:alice"}, roles: []string{"ns1:editor"}, namespacesEnabled: true,
				reqUsers: []string{"mallory"}, reqRoles: []string{"intruder"},
			},
			want: wholeStores,
			ids:  [][]string{{"backups/users/ns1:alice"}, fullSnapshotRoles("ns1:editor")},
		},
		{
			name: "a users-only restore checks only the users wildcard and users",
			c: restorePrincipalsCase{
				users: []string{"ns1:alice"}, roles: []string{"ns1:editor"}, namespacesEnabled: true,
				rbacOpt: models.RestoreConfigRolesOptionsNoRestore,
			},
			want: []string{"backups/users/*"},
			ids:  [][]string{{"backups/users/ns1:alice"}},
		},
		{
			name: "a roles-only restore checks only the roles wildcard and roles",
			c: restorePrincipalsCase{
				users: []string{"ns1:alice"}, roles: []string{"ns1:editor"}, namespacesEnabled: true,
				userOpt: models.RestoreConfigUsersOptionsNoRestore,
			},
			want: []string{"backups/roles/*"},
			ids:  [][]string{fullSnapshotRoles("ns1:editor")},
		},
	}
	for _, tt := range allowed {
		t.Run(tt.name, func(t *testing.T) {
			out := runRestorePrincipals(t, tt.c)
			require.NoError(t, out.err)
			want := []mocks.AuthZReq{collections, {Principal: caller, Verb: authorization.CREATE, Resources: tt.want, Method: mocks.MethodAuthorize}}
			for _, ids := range tt.ids {
				want = append(want, mocks.AuthZReq{Principal: caller, Verb: authorization.CREATE, Resources: ids, Method: mocks.MethodFilterAuthorizedResources})
			}
			assert.Equal(t, want, out.calls)
			require.Len(t, out.applied, 1)
			assert.Equal(t, tt.c.userOpt == models.RestoreConfigUsersOptionsNoRestore, out.restoreMeta.SkipUsers)
			assert.Equal(t, tt.c.rbacOpt == models.RestoreConfigRolesOptionsNoRestore, out.restoreMeta.SkipRoles)
		})
	}

	denied := []struct {
		name string
		c    restorePrincipalsCase
	}{
		{
			name: "a denied users wildcard fails before any restore work, even with named IDs",
			c: restorePrincipalsCase{
				users: unsortedUsers, roles: unsortedRoles, namespacesEnabled: true,
				deny: []string{"backups/users/*"},
			},
		},
		{
			name: "a denied roles wildcard fails before any restore work",
			c: restorePrincipalsCase{
				users: unsortedUsers, roles: unsortedRoles,
				deny: []string{"backups/roles/*"},
			},
		},
	}
	for _, tt := range denied {
		t.Run(tt.name, func(t *testing.T) {
			out := runRestorePrincipals(t, tt.c)
			require.ErrorAs(t, out.err, &authzerrors.Forbidden{})
			assert.EqualError(t, out.err, backupsForbidden(caller, authorization.CREATE, tt.c.deny[0]).Error())
			out.fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
			out.fs.backend.AssertNotCalled(t, "PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.Anything)
			assert.Empty(t, out.applied)
		})
	}

	// deniedWholeStores lists the calls of a refused restore. The first is audited.
	// The second is silent and picks the wildcard that the error names.
	deniedWholeStores := []mocks.AuthZReq{
		{Principal: caller, Verb: authorization.CREATE, Resources: wholeStores, Method: mocks.MethodAuthorize},
		{Principal: caller, Verb: authorization.CREATE, Resources: wholeStores[:1], Method: mocks.MethodAuthorizeSilent},
	}

	// Each snapshot fails a content check the restore runs, and that check's 422
	// names what the snapshot holds. Only a caller who may restore it gets there.
	contentChecks := []struct {
		name  string
		c     restorePrincipalsCase
		names []string
	}{
		{
			name: "strip collisions",
			c: restorePrincipalsCase{
				blobUsers: []string{"ns1:alice", "ns2:alice"}, blobRoles: []string{"ns1:editor", "ns2:editor"},
			},
			names: []string{"alice", "editor"},
		},
		{
			name:  "a namespace missing on this cluster",
			c:     restorePrincipalsCase{blobUsers: []string{"ns9:alice"}, namespacesEnabled: true},
			names: []string{"ns9"},
		},
	}
	for _, tt := range contentChecks {
		t.Run(tt.name+" reach an authorized caller as a 422", func(t *testing.T) {
			out := runRestorePrincipals(t, tt.c)
			require.IsType(t, backup.ErrUnprocessable{}, out.err)
			for _, name := range tt.names {
				assert.Contains(t, out.err.Error(), name)
			}
		})
		t.Run(tt.name+" stay behind the 403 for a denied caller", func(t *testing.T) {
			c := tt.c
			c.deny = wholeStores
			out := runRestorePrincipals(t, c)
			require.ErrorAs(t, out.err, &authzerrors.Forbidden{})
			assert.EqualError(t, out.err, backupsForbidden(caller, authorization.CREATE, "backups/users/*").Error())
			for _, name := range tt.names {
				assert.NotContains(t, out.err.Error(), name)
			}
			assert.Equal(t, append([]mocks.AuthZReq{collections}, deniedWholeStores...), out.calls)
			out.fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
		})
	}

	t.Run("snapshots a cluster without dynamic users and RBAC does not apply are neither authorized nor read", func(t *testing.T) {
		out := runRestorePrincipals(t, restorePrincipalsCase{
			blobUsers: []string{"ns1:alice", "ns2:alice"}, blobRoles: []string{"ns1:editor", "ns2:editor"},
			nilListers: true, deny: wholeStores,
		})
		require.NoError(t, out.err)
		assert.Equal(t, []mocks.AuthZReq{collections}, out.calls)
		assert.Empty(t, out.applied)
	})

	// A class-less backup has no collection check, so the users and roles
	// checks alone stand between the caller and the restore slot.
	t.Run("a class-less restore", func(t *testing.T) {
		noRestore := models.RestoreConfigRolesOptionsNoRestore
		tests := []struct {
			name string
			c    restorePrincipalsCase
			// forbidden is the wildcard a Forbidden names; empty means a 422.
			forbidden string
			calls     []mocks.AuthZReq
		}{
			{
				name: "that applies nothing is refused before any check, even for a nil principal",
				c: restorePrincipalsCase{
					classless: true, skipUsers: true, nilPrincipal: true, rbacOpt: noRestore,
				},
			},
			{
				name: "with no blobs is refused to a caller without grants",
				c: restorePrincipalsCase{
					classless: true, noBlobs: true, deny: wholeStores,
				},
				forbidden: "backups/users/*",
				calls:     deniedWholeStores,
			},
			{
				name: "whose blobs leave nothing to apply is refused to a wildcard holder",
				c: restorePrincipalsCase{
					classless: true, noBlobs: true, rbacOpt: noRestore, deny: []string{"backups/roles/*"},
				},
				calls: []mocks.AuthZReq{{Principal: caller, Verb: authorization.CREATE, Resources: []string{"backups/users/*"}, Method: mocks.MethodAuthorize}},
			},
			{
				name: "of a failed backup is refused without naming its path",
				c: restorePrincipalsCase{
					classless: true, status: backup.Failed, deny: wholeStores,
				},
				forbidden: "backups/users/*",
				calls:     deniedWholeStores,
			},
			{
				name: "with dynamic users and RBAC disabled is refused before any check",
				c:    restorePrincipalsCase{classless: true, nilListers: true},
			},
			{
				name: "whose descriptor skips both stores is refused before any check",
				c:    restorePrincipalsCase{classless: true, skipUsers: true, skipRoles: true},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				out := runRestorePrincipals(t, tt.c)
				if tt.forbidden != "" {
					require.ErrorAs(t, out.err, &authzerrors.Forbidden{})
					assert.EqualError(t, out.err, backupsForbidden(caller, authorization.CREATE, tt.forbidden).Error())
				} else {
					require.IsType(t, backup.ErrUnprocessable{}, out.err)
					assert.ErrorContains(t, out.err, "nothing to restore")
				}
				assert.NotContains(t, out.err.Error(), "bucket/")
				assert.Equal(t, tt.calls, out.calls)
				out.fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
				out.fs.backend.AssertNotCalled(t, "PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.Anything)
				assert.Empty(t, out.applied)
			})
		}
	})

	t.Run("a default restore makes no users or roles call and is pollable and cancellable without their grants", func(t *testing.T) {
		out := runRestorePrincipals(t, restorePrincipalsCase{
			users: []string{"ns1:alice"}, roles: []string{"ns1:editor"}, namespacesEnabled: true,
			userOpt: models.RestoreConfigUsersOptionsNoRestore, rbacOpt: models.RestoreConfigRolesOptionsNoRestore,
		})
		require.NoError(t, out.err)
		assert.Equal(t, []mocks.AuthZReq{collections}, out.calls)
		assert.True(t, out.restoreMeta.SkipUsers)
		assert.True(t, out.restoreMeta.SkipRoles)
		assert.Empty(t, out.applied)

		// A caller with only collection grants polls and cancels that restore.
		restoreMeta := out.restoreMeta
		restoreMeta.Status = backup.Cancelled
		fs := newFakeScheduler(nil)
		fs.auth.(*mocks.FakeAuthorizer).Deny(wholeStores...)
		fs.backend.On("GetObject", mock.Anything, restoreMeta.ID, GlobalRestoreFile).Return(marshalCoordinatorMeta(restoreMeta), nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + restoreMeta.ID)
		fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
		s := fs.scheduler()

		_, err := s.RestorationStatus(context.Background(), caller, "gcs", restoreMeta.ID, "", "")
		require.NoError(t, err)
		require.NoError(t, s.CancelRestore(context.Background(), caller, "gcs", restoreMeta.ID, "", ""))
		assert.Equal(t, []mocks.AuthZReq{
			{Principal: caller, Verb: authorization.READ, Resources: []string{"backups/collections/Movies"}, Method: mocks.MethodAuthorize},
			{Principal: caller, Verb: authorization.DELETE, Resources: []string{"backups/collections/Movies"}, Method: mocks.MethodAuthorize},
		}, fs.auth.(*mocks.FakeAuthorizer).Calls())
	})
}

func TestSchedulerDescriptorPrincipals(t *testing.T) {
	t.Parallel()
	const backupID = "descriptor-principals"
	ctx := context.Background()
	caller := restoreCaller

	type operation struct {
		name string
		verb string
		run  func(s *Scheduler) error
		// restore marks an operation on a restore, which requires the kind
		// wildcards whatever IDs the descriptor names.
		restore bool
	}
	type descriptor struct {
		name                 string
		users, roles         []string
		skipUsers, skipRoles bool
		namespacesEnabled    bool
		// want is the users and roles call; nil means none is made.
		want []string
	}
	operations := []operation{
		{name: "backup status", verb: authorization.READ, run: func(s *Scheduler) error {
			_, err := s.BackupStatus(ctx, caller, "gcs", backupID, "", "")
			return err
		}},
		{name: "restore status", verb: authorization.READ, restore: true, run: func(s *Scheduler) error {
			_, err := s.RestorationStatus(ctx, caller, "gcs", backupID, "", "")
			return err
		}},
		{name: "cancel", verb: authorization.DELETE, run: func(s *Scheduler) error {
			return s.Cancel(ctx, caller, "gcs", backupID, "", "")
		}},
		{name: "cancel restore", verb: authorization.DELETE, restore: true, run: func(s *Scheduler) error {
			return s.CancelRestore(ctx, caller, "gcs", backupID, "", "")
		}},
	}
	descriptors := []descriptor{
		{name: "named IDs are checked per ID, sorted", users: unsortedUsers, roles: unsortedRoles, namespacesEnabled: true, want: qualifiedIDs},
		{name: "namespaces off checks the stripped IDs", users: unsortedUsers, roles: unsortedRoles, want: strippedIDs},
		{name: "empty lists check the kind wildcards", namespacesEnabled: true, want: wholeStores},
		{name: "a skipped subsystem requires nothing for it", roles: []string{"ns1:editor"}, skipUsers: true, namespacesEnabled: true, want: []string{"backups/roles/ns1:editor"}},
		{name: "both skipped make no users or roles call", users: []string{"ns1:alice"}, skipUsers: true, skipRoles: true, namespacesEnabled: true},
	}

	serve := func(fs *fakeScheduler, meta backup.DistributedBackupDescriptor) {
		b := marshalCoordinatorMeta(meta)
		fs.backend.On("GetObject", mock.Anything, backupID, GlobalBackupFile).Return(b, nil)
		fs.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(b, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
	}

	// All four operations authorize through the one helper that derives
	// resources from the descriptor, so the descriptor cases run on one
	// operation and each remaining operation pins its wiring and verb on the
	// richest descriptor. On it, the restore operations check the wildcards.
	statusOp := operations[0]
	runCase := func(op operation, d descriptor) {
		t.Run(op.name+": "+d.name, func(t *testing.T) {
			fs := newFakeScheduler(nil)
			fs.schema.namespacesEnabled = d.namespacesEnabled
			serve(fs, backup.DistributedBackupDescriptor{
				ID: backupID, Status: backup.Cancelled,
				Nodes: map[string]*backup.NodeDescriptor{"node1": {Classes: []string{"Movies"}}},
				Users: d.users, Roles: d.roles, SkipUsers: d.skipUsers, SkipRoles: d.skipRoles,
			})

			require.NoError(t, op.run(fs.scheduler()))
			want := []mocks.AuthZReq{{Principal: caller, Verb: op.verb, Resources: []string{"backups/collections/Movies"}, Method: mocks.MethodAuthorize}}
			if d.want != nil {
				want = append(want, mocks.AuthZReq{Principal: caller, Verb: op.verb, Resources: d.want, Method: mocks.MethodAuthorize})
			}
			assert.Equal(t, want, fs.auth.(*mocks.FakeAuthorizer).Calls())
		})
	}
	for _, d := range descriptors {
		runCase(statusOp, d)
	}
	for _, op := range operations[1:] {
		d := descriptors[0]
		if op.restore {
			d.name = "named IDs check the kind wildcards"
			d.want = wholeStores
		}
		runCase(op, d)
	}

	t.Run("a backup without collections is authorized by what it holds", func(t *testing.T) {
		noNodes := map[string]*backup.NodeDescriptor{"node1": {}}
		wholeStore := backup.DistributedBackupDescriptor{ID: backupID, Status: backup.Cancelled, Nodes: noNodes}
		onlyAlice := backup.DistributedBackupDescriptor{ID: backupID, Status: backup.Cancelled, Nodes: noNodes, Users: []string{"alice"}, SkipRoles: true}
		dottedUser := backup.DistributedBackupDescriptor{ID: backupID, Status: backup.Cancelled, Nodes: noNodes, Users: []string{"al.ice"}, SkipRoles: true}
		holdsNothing := backup.DistributedBackupDescriptor{ID: backupID, Status: backup.Cancelled, Nodes: noNodes, SkipUsers: true, SkipRoles: true}
		for _, tt := range []struct {
			name                      string
			collections, users, roles string
			meta                      backup.DistributedBackupDescriptor
			mayBackup, mayRestore     bool
		}{
			{name: "users and roles wildcards", users: "*", roles: "*", meta: wholeStore, mayBackup: true, mayRestore: true},
			{name: "the named user", users: "alice", meta: onlyAlice, mayBackup: true},
			{name: "a regex that escapes the dot of the named user", users: "al\\.ice", meta: dottedUser, mayBackup: true},
			{name: "the users wildcard, roles skipped", users: "*", meta: onlyAlice, mayBackup: true, mayRestore: true},
			{name: "the users wildcard, roles held", users: "*", meta: wholeStore},
			{name: "a regex that matches the text * but not every ID", users: "[^x]*", roles: "[^x]*", meta: wholeStore},
			{name: "that regex and the collections wildcard", collections: "*", users: "[^x]*", roles: "[^x]*", meta: wholeStore},
			{name: "a collections regex that matches the text *, nothing held", collections: "A|[^X]*", users: "*", roles: "*", meta: holdsNothing},
			{name: "the collections wildcard, users and roles held", collections: "*", meta: wholeStore},
			{name: "users and roles wildcards, nothing held", users: "*", roles: "*", meta: holdsNothing},
			{name: "the collections wildcard, nothing held", collections: "*", meta: holdsNothing, mayBackup: true, mayRestore: true},
			{name: "an unrelated grant", collections: "Other", meta: wholeStore},
		} {
			for _, op := range operations {
				t.Run(tt.name+": "+op.name, func(t *testing.T) {
					auth, audit := auditedGrantAuthorizer(t, tt.collections, tt.users, tt.roles)
					fs := newFakeScheduler(nil)
					fs.auth = auth
					serve(fs, tt.meta)
					err := op.run(fs.scheduler())
					denials := countDenials(audit)
					if op.restore && tt.mayRestore || !op.restore && tt.mayBackup {
						require.NoError(t, err)
						assert.Zero(t, denials)
						return
					}
					require.ErrorAs(t, err, &authzerrors.Forbidden{})
					assert.Equal(t, 1, denials)

					missing := newFakeScheduler(nil)
					missing.auth = auth
					missing.backend.On("GetObject", mock.Anything, backupID, mock.Anything).Return(nil, backup.ErrNotFound{})
					assert.EqualError(t, err, op.run(missing.scheduler()).Error(), "a missing backup is refused with the same text")
				})
			}
		}
	})

	t.Run("a backup with collections needs grants that cover the whole stores it holds", func(t *testing.T) {
		movies := map[string]*backup.NodeDescriptor{"node1": {Classes: []string{"Movies"}}}
		wholeStore := backup.DistributedBackupDescriptor{ID: backupID, Status: backup.Cancelled, Nodes: movies}
		dottedUserAllRoles := backup.DistributedBackupDescriptor{ID: backupID, Status: backup.Cancelled, Nodes: movies, Users: []string{"al.ice"}}
		for _, tt := range []struct {
			name                  string
			users, roles          string
			meta                  backup.DistributedBackupDescriptor
			mayBackup, mayRestore bool
			// refused is the wildcard that a backup operation's error names.
			refused string
		}{
			{name: "both wildcards", users: "*", roles: "*", meta: wholeStore, mayBackup: true, mayRestore: true},
			{name: "regexes that match the text * but not every ID", users: "[^x]*", roles: "[^x]*", meta: wholeStore, refused: "backups/users/*"},
			{name: "a roles regex that matches the text * but not every ID", users: "*", roles: "[^x]*", meta: wholeStore, refused: "backups/roles/*"},
			{name: "a regex the cover check does not read", users: ".+", roles: ".+", meta: wholeStore, refused: "backups/users/*"},
			{name: "the named user escaped, all roles", users: "al\\.ice", roles: "*", meta: dottedUserAllRoles, mayBackup: true, refused: "backups/users/*"},
			{name: "the named user, a roles regex", users: "al\\.ice", roles: "[^x]*", meta: dottedUserAllRoles, refused: "backups/roles/*"},
			{name: "neither the named user nor all roles", meta: dottedUserAllRoles, refused: "backups/users/*"},
		} {
			for _, op := range operations {
				t.Run(tt.name+": "+op.name, func(t *testing.T) {
					auth, audit := auditedGrantAuthorizer(t, "Movies", tt.users, tt.roles)
					fs := newFakeScheduler(nil)
					fs.auth = auth
					serve(fs, tt.meta)

					err := op.run(fs.scheduler())
					if op.restore && tt.mayRestore || !op.restore && tt.mayBackup {
						require.NoError(t, err)
						assert.Zero(t, countDenials(audit))
						return
					}
					want := tt.refused
					if op.restore {
						// A restore needs both wildcards. Its error names the first one
						// the caller lacks.
						want = "backups/users/*"
						if tt.users == "*" {
							want = "backups/roles/*"
						}
					}
					require.ErrorAs(t, err, &authzerrors.Forbidden{})
					assert.EqualError(t, err, backupsForbidden(caller, op.verb, want).Error())
					require.Equal(t, 1, countDenials(audit))
					auditedKind := "User: "
					if want == "backups/roles/*" {
						auditedKind = "Role: "
					}
					for _, e := range audit.AllEntries() {
						if e.Message == "authorization denied" {
							assert.Contains(t, e.Data["resource"], auditedKind, "the audit log and the error name the same kind")
						}
					}
				})
			}
		}
	})

	t.Run("without a descriptor, a collections regex that matches the text * is refused", func(t *testing.T) {
		for _, op := range operations {
			t.Run(op.name, func(t *testing.T) {
				fs := newFakeScheduler(nil)
				fs.auth, _ = auditedGrantAuthorizer(t, "A|[^X]*", "*", "*")
				fs.backend.On("GetObject", mock.Anything, backupID, mock.Anything).Return(nil, backup.ErrNotFound{})

				require.ErrorAs(t, op.run(fs.scheduler()), &authzerrors.Forbidden{})
			})
		}
	})

	// Before the restore writes its descriptor, the backup's decides.
	t.Run("a restore without collections is authorized by the backup descriptor until it writes its own", func(t *testing.T) {
		for _, op := range []operation{operations[1], operations[3]} {
			for _, tt := range []struct {
				users   string
				allowed bool
			}{{users: "*", allowed: true}, {users: "alice"}} {
				t.Run(op.name+": users "+tt.users, func(t *testing.T) {
					fs := newFakeScheduler(newFakeNodeResolver([]string{"node1"}))
					fs.auth, _ = auditedGrantAuthorizer(t, "", tt.users, "")
					fs.backend.On("GetObject", mock.Anything, backupID, GlobalBackupFile).Return(marshalCoordinatorMeta(backup.DistributedBackupDescriptor{
						ID: backupID, Status: backup.Success, Nodes: map[string]*backup.NodeDescriptor{"node1": {}}, Users: []string{"alice"}, SkipRoles: true,
					}), nil)
					fs.backend.On("GetObject", mock.Anything, backupID, mock.Anything).Return(nil, backup.ErrNotFound{})
					fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
					fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(ErrAny)

					err := op.run(fs.scheduler())
					assert.Equal(t, !tt.allowed, errors.As(err, &authzerrors.Forbidden{}), "%v", err)
				})
			}
		}
	})

	t.Run("a backup without collections records its grant and stops on an authorizer error", func(t *testing.T) {
		meta := backup.DistributedBackupDescriptor{ID: backupID, Status: backup.Cancelled, Nodes: map[string]*backup.NodeDescriptor{"node1": {}}}
		for _, op := range operations {
			silent := mocks.AuthZReq{Principal: caller, Verb: op.verb, Resources: wholeStores, Method: mocks.MethodAuthorizeSilent}
			audited := mocks.AuthZReq{Principal: caller, Verb: op.verb, Resources: wholeStores, Method: mocks.MethodAuthorize}

			fs := newFakeScheduler(nil)
			serve(fs, meta)
			require.NoError(t, op.run(fs.scheduler()), op.name)
			assert.Equal(t, []mocks.AuthZReq{silent, audited}, fs.auth.(*mocks.FakeAuthorizer).Calls(), op.name)

			fs = newFakeScheduler(nil)
			fs.auth.(*mocks.FakeAuthorizer).SetErr(ErrAny)
			serve(fs, meta)
			require.ErrorIs(t, op.run(fs.scheduler()), ErrAny, op.name)
			assert.Equal(t, []mocks.AuthZReq{silent}, fs.auth.(*mocks.FakeAuthorizer).Calls(), op.name)
		}
	})

	// The descriptor names IDs the caller did not, so a denial names the kind
	// wildcard and never the denied ID.
	t.Run("a denied per-ID resource fails naming only the kind wildcard", func(t *testing.T) {
		for _, op := range []operation{operations[0], operations[2]} {
			for _, tt := range []struct {
				name, denied, wildcard string
			}{
				{name: "user", denied: "backups/users/ns1:alice", wildcard: "backups/users/*"},
				{name: "role", denied: "backups/roles/ns1:owner", wildcard: "backups/roles/*"},
			} {
				t.Run(op.name+": "+tt.name, func(t *testing.T) {
					fs := newFakeScheduler(nil)
					fs.schema.namespacesEnabled = true
					fs.auth.(*mocks.FakeAuthorizer).Deny(tt.denied)
					serve(fs, backup.DistributedBackupDescriptor{
						ID: backupID, Status: backup.Cancelled,
						Nodes: map[string]*backup.NodeDescriptor{"node1": {Classes: []string{"Movies"}}},
						Users: []string{"ns1:zed", "ns1:alice"}, Roles: []string{"ns1:owner"},
					})

					err := op.run(fs.scheduler())
					require.ErrorAs(t, err, &authzerrors.Forbidden{})
					assert.EqualError(t, err, backupsForbidden(caller, op.verb, tt.wildcard).Error())
					assert.NotContains(t, err.Error(), "alice")
					assert.NotContains(t, err.Error(), "owner")
				})
			}
		}
	})

	// Until the restore writes its own descriptor, cancel-restore judges the
	// backup descriptor. A restore replaces whole stores, so cancelling takes
	// both wildcards whatever IDs the backup names, even for a restore that
	// applies neither.
	t.Run("cancel restore before the restore descriptor exists requires what the backup holds", func(t *testing.T) {
		for _, tt := range []struct {
			name string
			deny []string
		}{
			{name: "a collection-only caller is denied", deny: wholeStores},
			{name: "a caller holding both wildcards cancels"},
		} {
			t.Run(tt.name, func(t *testing.T) {
				fs := newFakeScheduler(newFakeNodeResolver([]string{"node1"}))
				fs.auth.(*mocks.FakeAuthorizer).Deny(tt.deny...)
				fs.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
				fs.backend.On("GetObject", mock.Anything, backupID, BackupFile).Return(nil, backup.ErrNotFound{}).Maybe()
				fs.backend.On("GetObject", mock.Anything, backupID, GlobalBackupFile).Return(marshalCoordinatorMeta(backup.DistributedBackupDescriptor{
					ID: backupID, Status: backup.Success,
					Nodes: map[string]*backup.NodeDescriptor{"node1": {Classes: []string{"Movies"}}},
					Users: unsortedUsers, Roles: unsortedRoles,
				}), nil)
				fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
				fs.selector.On("ListClasses", ctx).Return([]string{"Movies"})
				fs.selector.On("Shards", ctx, "Movies").Return([]string{"node1"}, nil)
				fs.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Return(nil)

				err := fs.scheduler().CancelRestore(ctx, caller, "gcs", backupID, "", "")
				want := []mocks.AuthZReq{
					{Principal: caller, Verb: authorization.DELETE, Resources: []string{"backups/collections/Movies"}, Method: mocks.MethodAuthorize},
					{Principal: caller, Verb: authorization.DELETE, Resources: wholeStores, Method: mocks.MethodAuthorize},
				}
				if len(tt.deny) > 0 {
					// The silent users check picks the wildcard the denial names.
					want = append(want, mocks.AuthZReq{Principal: caller, Verb: authorization.DELETE, Resources: wholeStores[:1], Method: mocks.MethodAuthorizeSilent})
				}
				assert.Equal(t, want, fs.auth.(*mocks.FakeAuthorizer).Calls())
				if len(tt.deny) > 0 {
					require.ErrorAs(t, err, &authzerrors.Forbidden{})
					fs.client.AssertNotCalled(t, "Abort", mock.Anything, mock.Anything, mock.Anything)
					return
				}
				require.NoError(t, err)
				fs.client.AssertCalled(t, "Abort", mock.Anything, mock.Anything, mock.Anything)
			})
		}
	})

	t.Run("cancel without a readable descriptor requires both wildcards", func(t *testing.T) {
		for _, op := range operations[2:] {
			fs := newFakeScheduler(nil)
			fs.backend.On("GetObject", mock.Anything, backupID, mock.Anything).Return(nil, ErrAny)
			fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(ErrAny)

			require.ErrorIs(t, op.run(fs.scheduler()), ErrAny, op.name)
			assert.Equal(t, []mocks.AuthZReq{
				{Principal: caller, Verb: authorization.DELETE, Resources: []string{"backups/collections/*"}, Method: mocks.MethodAuthorize},
				{Principal: caller, Verb: authorization.DELETE, Resources: wholeStores, Method: mocks.MethodAuthorize},
			}, fs.auth.(*mocks.FakeAuthorizer).Calls(), op.name)
		}
	})
}

func TestSchedulerListPrincipals(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	caller := &models.Principal{Username: "operator"}
	order := "desc"
	backups := []*backup.DistributedBackupDescriptor{
		{
			ID: "named", Status: backup.Success, StartedAt: time.Now(),
			Nodes: map[string]*backup.NodeDescriptor{"node1": {Classes: []string{"Movies"}}},
			Users: []string{"ns1:bob", "ns1:alice"}, SkipRoles: true,
		},
		{
			ID: "whole-store", Status: backup.Success, StartedAt: time.Now().Add(-time.Minute),
			Nodes: map[string]*backup.NodeDescriptor{"node1": {Classes: []string{"Movies"}}},
		},
		{
			ID: "skips-both", Status: backup.Success, StartedAt: time.Now().Add(-2 * time.Minute),
			Nodes:     map[string]*backup.NodeDescriptor{"node1": {Classes: []string{"Movies"}}},
			SkipUsers: true, SkipRoles: true,
		},
	}
	tests := []struct {
		name    string
		deny    []string
		wantIDs []string
	}{
		{
			name:    "a collections-only reader skips the blanket path and sees only backups without users or roles",
			deny:    append([]string{"backups/users/ns1:alice", "backups/users/ns1:bob"}, wholeStores...),
			wantIDs: []string{"skips-both"},
		},
		{
			name:    "a denied named user hides only the backup naming it",
			deny:    []string{"backups/collections/*", "backups/users/ns1:bob"},
			wantIDs: []string{"whole-store", "skips-both"},
		},
		{
			name:    "per-ID grants show the backup naming those IDs",
			deny:    append([]string{"backups/collections/*"}, wholeStores...),
			wantIDs: []string{"named", "skips-both"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs := newFakeScheduler(nil)
			fs.schema.namespacesEnabled = true
			authorizer := fs.auth.(*mocks.FakeAuthorizer)
			authorizer.Deny(tt.deny...)
			fs.backend.On("AllBackups", mock.Anything).Return(backups, nil)

			resp, err := fs.scheduler().List(ctx, caller, "gcs", &order, false)
			require.NoError(t, err)
			gotIDs := make([]string, 0, len(*resp))
			for _, item := range *resp {
				gotIDs = append(gotIDs, item.ID)
			}
			assert.Equal(t, tt.wantIDs, gotIDs)
			assert.Equal(t, []mocks.AuthZReq{
				{Principal: caller, Verb: authorization.READ, Resources: listWildcards, Method: mocks.MethodAuthorizeSilent},
				{Principal: caller, Verb: authorization.READ, Resources: []string{
					"backups/collections/Movies", "backups/users/ns1:alice", "backups/users/ns1:bob",
				}, Method: mocks.MethodFilterAuthorizedResources},
				{Principal: caller, Verb: authorization.READ, Resources: []string{"backups/roles/*", "backups/users/*"}, Method: mocks.MethodFilterAuthorizedResources},
			}, authorizer.Calls())
		})
	}
}

func TestSchedulerListWithoutCollections(t *testing.T) {
	t.Parallel()
	order := "desc"
	now := time.Now()
	backups := []*backup.DistributedBackupDescriptor{
		{ID: "whole-store", StartedAt: now},
		{ID: "alice", StartedAt: now.Add(-time.Minute), Users: []string{"alice"}, SkipRoles: true},
		{ID: "nothing", StartedAt: now.Add(-2 * time.Minute), SkipUsers: true, SkipRoles: true},
		{
			ID: "with-collection", StartedAt: now.Add(-3 * time.Minute), SkipRoles: true, Users: []string{"alice"},
			Nodes: map[string]*backup.NodeDescriptor{"node1": {Classes: []string{"Movies"}}},
		},
	}
	for _, tt := range []struct {
		name                      string
		collections, users, roles string
		want                      []string
	}{
		{name: "users and roles wildcards", users: "*", roles: "*", want: []string{"whole-store", "alice"}},
		{name: "one named user", users: "alice", want: []string{"alice"}},
		{name: "the collections wildcard", collections: "*", want: []string{"nothing"}},
		{name: "an unrelated grant", collections: "Other", want: []string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fs := newFakeScheduler(nil)
			fs.auth, _ = auditedGrantAuthorizer(t, tt.collections, tt.users, tt.roles)
			fs.backend.On("AllBackups", mock.Anything).Return(backups, nil)

			resp, err := fs.scheduler().List(context.Background(), restoreCaller, "gcs", &order, false)
			require.NoError(t, err)
			got := make([]string, 0, len(*resp))
			for _, item := range *resp {
				got = append(got, item.ID)
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestSchedulerListPatternGrants(t *testing.T) {
	t.Parallel()
	order := "desc"
	now := time.Now()
	nodes := func(class string) map[string]*backup.NodeDescriptor {
		return map[string]*backup.NodeDescriptor{"node1": {Classes: []string{class}}}
	}
	backups := []*backup.DistributedBackupDescriptor{
		{ID: "whole-store", StartedAt: now, Nodes: nodes("Movies")},
		{ID: "whole-store-classless", StartedAt: now.Add(-time.Minute)},
		{ID: "user-xavier", StartedAt: now.Add(-2 * time.Minute), Nodes: nodes("Movies"), Users: []string{"xavier"}, SkipRoles: true},
		{ID: "user-al.ice", StartedAt: now.Add(-3 * time.Minute), Nodes: nodes("Movies"), Users: []string{"al.ice"}, SkipRoles: true},
		{ID: "collection-Xavier", StartedAt: now.Add(-4 * time.Minute), Nodes: nodes("Xavier"), SkipUsers: true, SkipRoles: true},
	}
	for _, tt := range []struct {
		name                      string
		collections, users, roles string
		want                      []string
	}{
		{
			name: "all three wildcards", collections: "*", users: "*", roles: "*",
			want: []string{"whole-store", "whole-store-classless", "user-xavier", "user-al.ice", "collection-Xavier"},
		},
		{
			name: "users and roles regexes with the collections wildcard", collections: "*", users: "[^x]*", roles: "[^x]*",
			want: []string{"user-al.ice", "collection-Xavier"},
		},
		{
			name: "users and roles regexes with one collection", collections: "Movies", users: "[^x]*", roles: "[^x]*",
			want: []string{"user-al.ice"},
		},
		{
			name: "a regex that escapes the dot of the named user", collections: "Movies", users: "al\\.ice",
			want: []string{"user-al.ice"},
		},
		{
			name: "a collections regex that matches the text *", collections: "A|[^X]*", users: "*", roles: "*",
			want: []string{"whole-store", "whole-store-classless", "user-xavier", "user-al.ice"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fs := newFakeScheduler(nil)
			fs.auth, _ = auditedGrantAuthorizer(t, tt.collections, tt.users, tt.roles)
			fs.backend.On("AllBackups", mock.Anything).Return(slices.Clone(backups), nil)

			resp, err := fs.scheduler().List(context.Background(), restoreCaller, "gcs", &order, false)
			require.NoError(t, err)
			got := make([]string, 0, len(*resp))
			for _, item := range *resp {
				got = append(got, item.ID)
			}
			assert.Equal(t, tt.want, got)
		})
	}
}
