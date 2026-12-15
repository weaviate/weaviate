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
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/license"
	"github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func TestSchedulerValidateCreateBackup(t *testing.T) {
	t.Parallel()
	var (
		cls         = "C1"
		backendName = "s3"
		s           = newFakeScheduler(nil).scheduler()
		ctx         = context.Background()
		id          = "123"
		path        = "root/123"
	)
	t.Run("ValidateEmptyID", func(t *testing.T) {
		_, err := s.Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      "",
			Include: []string{cls},
		})
		assert.NotNil(t, err)
	})

	t.Run("ValidateID", func(t *testing.T) {
		_, err := s.Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      "A*:",
			Include: []string{cls},
		})
		assert.NotNil(t, err)
	})

	t.Run("IncludeExclude", func(t *testing.T) {
		_, err := s.Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      "1234",
			Include: []string{cls},
			Exclude: []string{cls},
		})
		assert.NotNil(t, err)
	})

	t.Run("ValidateBaseBackupID", func(t *testing.T) {
		tests := []struct {
			name            string
			baseID          string
			wantBaseIDError bool
		}{
			{"empty string is skipped", "", false},
			{"valid lowercase accepted", "valid_id-123", false},
			{"uppercase rejected", "BadID", true},
			{"special characters rejected", "bad*id", true},
			{"whitespace rejected", "bad id", true},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				// Include + Exclude is set so that valid/empty base IDs trip
				// the downstream errIncludeExclude check (mirroring the
				// IncludeExclude sub-test above), giving us a predictable
				// non-mock failure path that cannot mention "base backup id".
				_, err := s.Backup(ctx, nil, &BackupRequest{
					Backend:      backendName,
					ID:           "1234",
					Include:      []string{cls},
					Exclude:      []string{cls},
					BaseBackupID: tc.baseID,
				})
				assert.NotNil(t, err)
				if tc.wantBaseIDError {
					assert.ErrorContains(t, err, "base backup id:")
					assert.ErrorContains(t, err, "invalid backup id")
				} else {
					assert.NotContains(t, err.Error(), "base backup id:")
				}
			})
		}
	})

	t.Run("RequestIncludeHasDuplicate", func(t *testing.T) {
		_, err := s.Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      "1234",
			Include: []string{"C2", "C2", "C1"},
			Exclude: []string{},
		})
		assert.NotNil(t, err)
		assert.ErrorContains(t, err, "C2")
	})

	t.Run("ResultingClassListIsEmpty", func(t *testing.T) {
		// return one class and exclude it in the request
		fs := newFakeScheduler(nil)
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		_, err := fs.scheduler().Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      "1234",
			Include: []string{},
			Exclude: []string{cls},
		})
		assert.NotNil(t, err)
	})
	t.Run("ClassNotBackupable", func(t *testing.T) {
		// return an error in case index doesn't exist or a shard has multiple nodes
		fs := newFakeScheduler(nil)
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		fs.selector.On("Backupable", ctx, []string{cls}).Return(ErrAny)
		_, err := fs.scheduler().Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      "1234",
			Include: []string{},
		})
		assert.NotNil(t, err)
	})

	t.Run("EmptyIncludeSelectsFromPermittedClasses", func(t *testing.T) {
		tests := []struct {
			name          string
			permitted     []string
			authErr       error
			exclude       []string
			backupableErr error
			wantErr       string
			wantForbidden bool
		}{
			{name: "no permitted class", exclude: []string{"*"}, wantErr: "forbidden", wantForbidden: true},
			{name: "every permitted class excluded", permitted: []string{"Allowed"}, exclude: []string{"Allowed"}, wantErr: "no collections, users, or roles: available collections: [Allowed]"},
			{name: "permitted class not backupable", permitted: []string{"Allowed"}, backupableErr: ErrAny, wantErr: ErrAny.Error()},
			{name: "permitted class blocked by reindex", permitted: []string{"Allowed"}, backupableErr: fmt.Errorf("Allowed: %w", backup.ErrBackupBlockedByInFlightReindex), wantErr: "exclude that collection"},
			{name: "reindex check could not run", permitted: []string{"Allowed"}, backupableErr: fmt.Errorf("Allowed: cannot check for a running runtime-reindex task: leader not found (%w)", backup.ErrBackupBlockedByInFlightReindex), wantErr: "otherwise retry later"},
			{name: "authorizer fails", authErr: ErrAny, wantErr: ErrAny.Error()},
			// adminlist refuses a list it does not wholly permit.
			{name: "authorizer refuses the whole list", authErr: fmt.Errorf("adminlist: %w", authzerrors.NewForbidden(&models.Principal{}, authorization.CREATE, authorization.Backups("Allowed", "Hidden")...)), wantErr: "forbidden", wantForbidden: true},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				fs := newFakeScheduler(nil)
				fs.auth = permitBackupsOf(tc.permitted...)
				if tc.authErr != nil {
					failing := mocks.NewMockAuthorizer()
					failing.SetErr(tc.authErr)
					fs.auth = failing
				}
				fs.selector.On("ListClasses", ctx).Return([]string{"Allowed", "Hidden"})
				fs.selector.On("Backupable", ctx, []string{"Allowed"}).Return(tc.backupableErr).Maybe()
				_, err := fs.scheduler().Backup(ctx, nil, &BackupRequest{
					Backend: backendName,
					ID:      "1234",
					Exclude: tc.exclude,
				})
				require.ErrorContains(t, err, tc.wantErr)
				assert.NotContains(t, err.Error(), "Hidden")
				if tc.wantForbidden {
					assert.ErrorAs(t, err, &authzerrors.Forbidden{})
				} else {
					assert.IsType(t, backup.ErrUnprocessable{}, err)
				}
			})
		}
	})

	t.Run("IncludeWildcardMatchesNoClass", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		_, err := fs.scheduler().Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      "1234",
			Include: []string{"Zzz*"},
		})
		require.ErrorContains(t, err, "matches no class")
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})

	t.Run("IncludeWildcardExpandsOnlyToPermittedClasses", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		// The authorizer grants the pattern itself but not every class it matches.
		fs.auth = permitBackupsOf("Article?*", "Article")
		fs.selector.On("ListClasses", ctx).Return([]string{"Article", "ArticleSecret"})
		_, err := fs.scheduler().Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      "1234",
			Include: []string{"Article?*"},
		})
		require.ErrorContains(t, err, "matches no class")
		assert.NotContains(t, err.Error(), "ArticleSecret")
	})

	t.Run("WildcardDenialFailsUnprocessable", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.auth = wildcardAuthFails{permitBackupsOf()}
		fs.selector.On("ListClasses", ctx).Return([]string{"Allowed", "Hidden"})
		_, err := fs.scheduler().Backup(ctx, nil, &BackupRequest{Backend: backendName, ID: "1234"})
		require.ErrorContains(t, err, ErrAny.Error())
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})

	t.Run("GetMetadataFails", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		fs.selector.On("Backupable", ctx, []string{cls}).Return(nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, errors.New("can not be read"))
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})

		meta, err := fs.scheduler().Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      id,
			Include: []string{cls},
		})

		assert.Nil(t, meta)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), fmt.Sprintf("check if backup %q exists", id))
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})
	t.Run("MetadataNotFound", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		fs.selector.On("Backupable", ctx, []string{cls}).Return(nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		bytes := marshalMeta(backup.BackupDescriptor{ID: id})
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(bytes, nil)
		meta, err := fs.scheduler().Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      id,
			Include: []string{cls},
		})

		assert.Nil(t, meta)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), fmt.Sprintf("backup %q already exists", id))
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})
}

func TestValidateBackupRequest(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	tests := []struct {
		name         string
		allClasses   []string
		include      []string
		exclude      []string
		includeUsers []string
		includeRoles []string
		wantClasses  []string
		wantUsers    []string
		wantRoles    []string
		wantSkipUser bool
		wantSkipRole bool
		wantErr      string
		allUsers     []string
		allRoles     []string
		noUsers      bool
		noRoles      bool
		roleErr      error
		permitted    []string
	}{
		{
			name:         "users only with no collections",
			includeUsers: []string{"alice"},
			wantUsers:    []string{"alice"},
		},
		{
			name:         "roles only with no collections",
			includeRoles: []string{"reader"},
			wantRoles:    []string{"reader"},
		},
		{
			name:         "users and roles with an unmatched collection pattern",
			allClasses:   []string{"Other"},
			include:      []string{"ns1:*"},
			includeUsers: []string{"alice"},
			includeRoles: []string{"reader"},
			wantUsers:    []string{"alice"},
			wantRoles:    []string{"reader"},
		},
		{
			name: "omitted identity selectors select full backends",
		},
		{
			name:         "empty user selection keeps default roles",
			includeUsers: []string{},
			wantSkipUser: true,
		},
		{
			name:         "empty role selection keeps default users",
			includeRoles: []string{},
			wantSkipRole: true,
		},
		{
			name:         "empty identity selections omit snapshots with collections",
			allClasses:   []string{"Books"},
			wantClasses:  []string{"Books"},
			includeUsers: []string{},
			includeRoles: []string{},
			wantSkipUser: true,
			wantSkipRole: true,
			noUsers:      true,
			noRoles:      true,
		},
		{
			name:         "empty identity selections without collections select nothing",
			includeUsers: []string{},
			includeRoles: []string{},
			wantSkipUser: true,
			wantSkipRole: true,
			wantErr:      "no collections, users, or roles",
		},
		{
			name:     "empty default backends select nothing",
			allUsers: []string{},
			allRoles: []string{},
			wantErr:  "no collections, users, or roles",
		},
		{
			name:         "disabled default backends select nothing",
			noUsers:      true,
			noRoles:      true,
			wantSkipUser: true,
			wantSkipRole: true,
			wantErr:      "no collections, users, or roles",
		},
		{
			name:         "default users suffice with roles disabled",
			noRoles:      true,
			wantSkipRole: true,
		},
		{
			name:         "default roles suffice with users disabled",
			noUsers:      true,
			wantSkipUser: true,
		},
		{
			name:         "omitted roles include built-in roles",
			includeUsers: []string{},
			allRoles:     authorization.BuiltInRoles,
			wantSkipUser: true,
		},
		{
			name:         "role wildcard excludes built-in roles",
			includeUsers: []string{},
			includeRoles: []string{"*"},
			allRoles:     authorization.BuiltInRoles,
			wantSkipUser: true,
			wantSkipRole: true,
			wantErr:      "no collections, users, or roles",
		},
		{
			name:         "default role lookup failure is returned",
			includeUsers: []string{},
			roleErr:      errors.New("role lookup failed"),
			wantSkipUser: true,
			wantErr:      "list all roles: role lookup failed",
		},
		{
			// An omitted includeRoles keeps the whole store only when every role
			// is checked, so it needs the role list even beside collections.
			name:        "default roles fail on a role lookup failure beside collections",
			allClasses:  []string{"Books"},
			wantClasses: []string{"Books"},
			roleErr:     errors.New("role lookup failed"),
			wantErr:     "list all roles: role lookup failed",
		},
		{
			name:         "missed user wildcard keeps default roles",
			includeUsers: []string{"missing*"},
			wantSkipUser: true,
		},
		{
			name:         "missed role wildcard keeps default users",
			includeRoles: []string{"missing*"},
			wantSkipRole: true,
		},
		{
			name:       "unmatched collection wildcard keeps default identities",
			allClasses: []string{"Books"},
			include:    []string{"missing*"},
		},
		{
			name:         "excluded permitted collections leave selected users",
			allClasses:   []string{"Allowed", "Hidden"},
			permitted:    []string{"Allowed"},
			exclude:      []string{"Allowed"},
			includeUsers: []string{"alice"},
			wantUsers:    []string{"alice"},
			wantSkipRole: true,
		},
		{
			name:         "wildcard omits forbidden collections but keeps users",
			allClasses:   []string{"Allowed", "AllowedSecret"},
			permitted:    []string{"Allowed", "Allowed?*"},
			include:      []string{"Allowed?*"},
			includeUsers: []string{"alice"},
			wantUsers:    []string{"alice"},
			wantSkipRole: true,
		},
		{
			name:         "selected users do not bypass total collection denial",
			allClasses:   []string{"Hidden"},
			permitted:    []string{},
			includeUsers: []string{"alice"},
			wantErr:      "forbidden",
		},
		{
			name:         "identity selectors that both miss select nothing",
			includeUsers: []string{"missing*"},
			includeRoles: []string{"missing*"},
			wantSkipUser: true,
			wantSkipRole: true,
			wantErr:      "no collections, users, or roles",
		},
		{
			name:         "one identity selector match is enough",
			includeUsers: []string{"alice"},
			includeRoles: []string{"missing*"},
			wantUsers:    []string{"alice"},
			wantSkipRole: true,
		},
		{
			name:         "exclusions may remove every collection when a role remains",
			allClasses:   []string{"Books"},
			exclude:      []string{"Books"},
			includeRoles: []string{"reader"},
			wantRoles:    []string{"reader"},
		},
		{
			name:        "collection selection is unchanged",
			allClasses:  []string{"Books", "Movies"},
			include:     []string{"Books"},
			wantClasses: []string{"Books"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs := newFakeScheduler(nil)
			fs.userLister.users = []string{"alice", "bob"}
			fs.roleLister.roles = []string{"reader", "writer"}
			if tt.allUsers != nil {
				fs.userLister.users = tt.allUsers
			}
			if tt.allRoles != nil {
				fs.roleLister.roles = tt.allRoles
			}
			fs.roleLister.err = tt.roleErr
			scheduler := fs.scheduler()
			if tt.permitted != nil {
				scheduler.authorizer = permitBackupsOf(tt.permitted...)
			}
			if tt.noUsers {
				scheduler.userLister = nil
			}
			if tt.noRoles {
				scheduler.roleLister = nil
			}
			fs.selector.On("ListClasses", ctx).Return(tt.allClasses)
			if len(tt.wantClasses) > 0 {
				fs.selector.On("Backupable", ctx, tt.wantClasses).Return(nil)
			}

			id := "selection-test"
			if tt.wantErr == "" {
				fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("backups/" + id)
				fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
				fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})
			}
			store := coordStore{objectStore{backend: fs.backend, backupId: id}}
			got, err := scheduler.validateBackupRequest(ctx, store, nil, &BackupRequest{
				ID: id, Include: tt.include, Exclude: tt.exclude,
				IncludeUsers: tt.includeUsers, IncludeRoles: tt.includeRoles,
			})

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.ElementsMatch(t, tt.wantClasses, got.classes)
				assert.ElementsMatch(t, tt.wantUsers, got.users)
				assert.ElementsMatch(t, tt.wantRoles, got.roles)
			}
			assert.Equal(t, tt.wantSkipUser, got.skipUsers)
			assert.Equal(t, tt.wantSkipRole, got.skipRoles)
		})
	}

	assignments := []byte(`{"version":1,"grouping_policies":[["db:alice","role:admin"]]}`)
	oidcAssignments := []byte(`{"version":1,"grouping_policies":[["oidc:ns1:bob","role:admin"]],"namespaces":["ns1"]}`)
	for _, tt := range []struct {
		name         string
		allClasses   []string
		allUsers     []string
		allRoles     []string
		includeUsers []string
		includeRoles []string
		noUsers      bool
		// oidc is what OIDCBuiltInAssignments returns; nil keeps the carried blob
		// equal to the BuiltInAssignments one.
		oidc []byte
		// wantCarried is the ids of each BuiltInAssignments call; nil means no call.
		wantCarried [][]string
		// wantOIDC is the namespaces of each OIDCBuiltInAssignments call; nil means
		// no call.
		wantOIDC [][]string
		// wantRows, when set, is the carried blob's decoded grouping rows and
		// wantNamespaces its namespace list.
		wantRows       [][]string
		wantNamespaces []string
	}{
		{
			name:         "explicit empty includeRoles carries the resolved users' assignments and no oidc grants",
			includeUsers: []string{"alice"},
			includeRoles: []string{},
			oidc:         oidcAssignments,
			wantCarried:  [][]string{{"alice"}},
		},
		{
			name:         "namespace wildcards with no custom roles",
			allUsers:     []string{"alice", "ns1:alice", "ns2:bob"},
			allRoles:     []string{authorization.Admin, authorization.Viewer, "ns2:reader"},
			includeUsers: []string{"ns1:*"},
			includeRoles: []string{"ns1:*"},
			wantCarried:  [][]string{{"ns1:alice"}},
			wantOIDC:     [][]string{{"ns1"}},
		},
		{
			name:           "a namespaced role selection carries oidc grants with users skipped",
			allClasses:     []string{"Books"},
			includeUsers:   []string{},
			includeRoles:   []string{"ns1:*"},
			oidc:           oidcAssignments,
			wantOIDC:       [][]string{{"ns1"}},
			wantRows:       [][]string{{"oidc:ns1:bob", "role:admin"}},
			wantNamespaces: []string{"ns1"},
		},
		{
			name:           "db and oidc grants merge into one carried blob",
			allUsers:       []string{"alice", "ns1:alice"},
			includeUsers:   []string{"ns1:alice"},
			includeRoles:   []string{"ns1:*"},
			oidc:           oidcAssignments,
			wantCarried:    [][]string{{"ns1:alice"}},
			wantOIDC:       [][]string{{"ns1"}},
			wantRows:       [][]string{{"db:alice", "role:admin"}, {"oidc:ns1:bob", "role:admin"}},
			wantNamespaces: []string{"ns1"},
		},
		{
			name:           "an unqualified wildcard takes oidc namespaces from the roles it resolves to",
			allRoles:       []string{"ns1:editor"},
			includeUsers:   []string{},
			includeRoles:   []string{"*"},
			oidc:           oidcAssignments,
			wantOIDC:       [][]string{{"ns1"}},
			wantRows:       [][]string{{"oidc:ns1:bob", "role:admin"}},
			wantNamespaces: []string{"ns1"},
		},
		{
			name:         "an unqualified wildcard resolving to unqualified roles carries no oidc grants",
			includeUsers: []string{},
			includeRoles: []string{"*"},
			oidc:         oidcAssignments,
		},
		{
			name:         "includeRoles omitted calls nothing",
			includeUsers: []string{"alice"},
		},
		{
			name:         "includeUsers omitted carries every dynamic user",
			includeRoles: []string{"reader"},
			wantCarried:  [][]string{{"alice", "bob"}},
		},
		{
			name:         "includeUsers omitted with namespaced selectors carries only their namespaces' users",
			allUsers:     []string{"ns1:alice", "ns2:boss"},
			allRoles:     []string{authorization.Admin, authorization.Viewer},
			includeRoles: []string{"ns1:*"},
			wantCarried:  [][]string{{"ns1:alice"}},
			wantOIDC:     [][]string{{"ns1"}},
		},
		{
			name:         "includeUsers omitted with explicit empty includeRoles carries every dynamic user",
			includeRoles: []string{},
			wantCarried:  [][]string{{"alice", "bob"}},
		},
		{
			name:         "dynamic users disabled carries nothing",
			includeRoles: []string{"reader"},
			noUsers:      true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fs := newFakeScheduler(nil)
			fs.userLister.users = []string{"alice", "bob"}
			fs.roleLister.roles = []string{"reader", "writer"}
			if tt.allUsers != nil {
				fs.userLister.users = tt.allUsers
			}
			if tt.allRoles != nil {
				fs.roleLister.roles = tt.allRoles
			}
			fs.roleLister.assignments = assignments
			fs.roleLister.oidcAssignments = tt.oidc
			scheduler := fs.scheduler()
			if tt.noUsers {
				scheduler.userLister = nil
			}
			fs.selector.On("ListClasses", ctx).Return(tt.allClasses)
			if len(tt.allClasses) > 0 {
				fs.selector.On("Backupable", ctx, tt.allClasses).Return(nil)
			}

			id := "carry-test"
			fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("backups/" + id)
			fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
			fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})
			store := coordStore{objectStore{backend: fs.backend, backupId: id}}
			got, err := scheduler.validateBackupRequest(ctx, store, nil, &BackupRequest{
				ID: id, IncludeUsers: tt.includeUsers, IncludeRoles: tt.includeRoles,
			})

			require.NoError(t, err)
			assert.Equal(t, tt.wantCarried, fs.roleLister.carried)
			assert.Equal(t, tt.wantOIDC, fs.roleLister.oidcCarried)
			blob, err := rbac.MergeSnapshots(got.userBuiltInAssignments, got.oidcBuiltInAssignments)
			require.NoError(t, err)
			switch {
			case tt.wantRows != nil:
				var carried struct {
					GroupingPolicy [][]string `json:"grouping_policies"`
					Namespaces     []string   `json:"namespaces"`
				}
				require.NoError(t, json.Unmarshal(blob, &carried))
				assert.ElementsMatch(t, tt.wantRows, carried.GroupingPolicy)
				assert.Equal(t, tt.wantNamespaces, carried.Namespaces)
			case tt.wantCarried == nil:
				assert.Nil(t, blob)
			default:
				assert.Equal(t, assignments, blob)
			}
		})
	}

	t.Run("empty selection wrapper returns unprocessable", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.selector.On("ListClasses", ctx).Return([]string(nil))
		_, err := fs.scheduler().Backup(ctx, nil, &BackupRequest{ID: "empty-selection", Backend: "s3"})
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})
}

func TestFilterBackupableClasses(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	principal := &models.Principal{Username: "test-user"}

	for _, operation := range []string{"create", "restore"} {
		t.Run(operation+" performs no authorization call", func(t *testing.T) {
			fs := newFakeScheduler(nil)
			got, err := fs.scheduler().filterBackupableClasses(ctx, principal, authorization.CREATE, nil)
			require.NoError(t, err)
			assert.Empty(t, got)
			assert.Empty(t, fs.auth.(*mocks.FakeAuthorizer).Calls())
		})
	}

	t.Run("non-empty input with no allowed collection is forbidden", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		auth := fs.auth.(*mocks.FakeAuthorizer)
		auth.SetErr(authzerrors.NewForbidden(principal, authorization.CREATE, authorization.Backups("Books")...))
		got, err := fs.scheduler().filterBackupableClasses(ctx, principal, authorization.CREATE, []string{"Books"})
		assert.Nil(t, got)
		assert.ErrorAs(t, err, &authzerrors.Forbidden{})
		assert.Len(t, auth.Calls(), 2)
	})

	t.Run("allowed collections are retained", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		auth := fs.auth.(*mocks.FakeAuthorizer)
		auth.Deny(authorization.Backups("Movies")...)
		got, err := fs.scheduler().filterBackupableClasses(ctx, principal, authorization.CREATE, []string{"Books", "Movies"})
		require.NoError(t, err)
		assert.Equal(t, []string{"Books"}, got)
		assert.Len(t, auth.Calls(), 1)
	})

	t.Run("authorizer errors are unprocessable", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		auth := fs.auth.(*mocks.FakeAuthorizer)
		auth.SetErr(ErrAny)
		got, err := fs.scheduler().filterBackupableClasses(ctx, principal, authorization.CREATE, []string{"Books"})
		assert.Nil(t, got)
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})

	t.Run("explicit create include is authorized before validation", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.selector.On("ListClasses", ctx).Return([]string(nil))
		_, err := fs.scheduler().Backup(ctx, principal, &BackupRequest{
			ID: "explicit-create", Backend: "s3", Include: []string{"Book*"},
		})
		require.Error(t, err)
		// The omitted users and roles selectors are checked next: the class-less
		// check counts only what the caller may back up.
		assert.Equal(t, []mocks.AuthZReq{
			{Principal: principal, Verb: authorization.CREATE, Resources: authorization.Backups("Book*"), Method: mocks.MethodAuthorize},
			{Principal: principal, Verb: authorization.CREATE, Resources: authorization.BackupUsers(), Method: mocks.MethodAuthorizeSilent},
			{Principal: principal, Verb: authorization.CREATE, Resources: authorization.BackupUsers(), Method: mocks.MethodAuthorize},
			{Principal: principal, Verb: authorization.CREATE, Resources: authorization.BackupRoles(), Method: mocks.MethodAuthorizeSilent},
			{Principal: principal, Verb: authorization.CREATE, Resources: authorization.BackupRoles(), Method: mocks.MethodAuthorize},
		}, fs.auth.(*mocks.FakeAuthorizer).Calls())
	})
}

func TestSchedulerBackupStatus(t *testing.T) {
	t.Parallel()
	var (
		backendName = "s3"
		id          = "1234"
		ctx         = context.Background()
		starTime    = time.Date(2022, 1, 1, 1, 0, 0, 0, time.UTC)
		nodeHome    = id + "/" + nodeName
		path        = "bucket/backups/" + nodeHome
		want        = &Status{
			Path:      path,
			StartedAt: starTime,
			Status:    backup.Transferring,
		}
	)

	t.Run("ActiveState", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		s := fs.scheduler()
		s.backupper.lastOp.reqState = reqState{
			Starttime: starTime,
			ID:        id,
			Status:    backup.Transferring,
			Path:      path,
		}
		// The meta of an in-flight backup is not persisted yet, so authorizeBackupByID
		// requires the wildcard permission, which the fake authorizer grants, and
		// OnStatus answers from lastOp.
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})
		st, err := s.BackupStatus(ctx, nil, backendName, id, "", "")
		assert.Nil(t, err)
		assert.Equal(t, want, st)
	})

	t.Run("ActiveStatePartialMeta", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		s := fs.scheduler()
		s.backupper.lastOp.reqState = reqState{
			Starttime: starTime,
			ID:        id,
			Status:    backup.Transferring,
			Path:      path,
		}
		// A status poll racing an in-progress meta write reads a partial file
		// that fails to unmarshal; authz must tolerate it so the poll succeeds.
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return([]byte("{"), nil)
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})
		st, err := s.BackupStatus(ctx, nil, backendName, id, "", "")
		assert.Nil(t, err)
		assert.Equal(t, want, st)
	})

	t.Run("GetBackupProvider", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backendErr = ErrAny
		_, err := fs.scheduler().BackupStatus(ctx, nil, backendName, id, "", "")
		assert.NotNil(t, err)
	})

	t.Run("MetadataNotFound", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})

		_, err := fs.scheduler().BackupStatus(ctx, nil, backendName, id, "", "")
		assert.NotNil(t, err)
		nerr := backup.ErrNotFound{}
		if !errors.As(err, &nerr) {
			t.Errorf("error want=%v got=%v", nerr, err)
		}
	})

	t.Run("MetadataReadFails", func(t *testing.T) {
		// A transient/operational read failure propagates raw so the handler
		// default arm maps it to 500 instead of misclassifying as 404.
		fs := newFakeScheduler(nil)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, ErrAny)
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, ErrAny)

		_, err := fs.scheduler().BackupStatus(ctx, nil, backendName, id, "", "")
		assert.ErrorIs(t, err, ErrAny, "underlying backend error should propagate unwrapped")
	})

	t.Run("ReadFromMetadata", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		completedAt := starTime.Add(time.Hour)
		bytes := marshalCoordinatorMeta(
			backup.DistributedBackupDescriptor{
				StartedAt: starTime, CompletedAt: completedAt,
				Nodes:  map[string]*backup.NodeDescriptor{"N1": {Classes: []string{"C1"}}},
				Status: backup.Success,
				// 2.5Gb
				PreCompressionSizeBytes: 2684354560,
			},
		)
		want := want
		want.CompletedAt = completedAt
		want.Status = backup.Success
		want.Size = 2.5
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		got, err := fs.scheduler().BackupStatus(ctx, nil, backendName, id, "", "")
		assert.Nil(t, err)
		assert.Equal(t, want, got)
	})

	t.Run("class-less metadata uses wildcard authorization", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		bytes := marshalCoordinatorMeta(backup.DistributedBackupDescriptor{
			StartedAt: starTime, Status: backup.Success,
			Nodes: map[string]*backup.NodeDescriptor{"N1": {Classes: nil}},
		})
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)

		got, err := fs.scheduler().BackupStatus(ctx, &models.Principal{Username: "test-user"}, backendName, id, "", "")
		require.NoError(t, err)
		assert.Equal(t, backup.Success, got.Status)
		calls := fs.auth.(*mocks.FakeAuthorizer).Calls()
		require.Len(t, calls, 2)
		assert.Equal(t, authorization.Backups(), calls[0].Resources)
		assert.Equal(t, wholeStores, calls[1].Resources)
	})

	t.Run("RejectSingleNodeMetadata", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		bytes := marshalMeta(
			backup.BackupDescriptor{
				StartedAt:   starTime,
				CompletedAt: starTime.Add(time.Hour),
				Status:      backup.Success,
			},
		)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, ErrAny)
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		got, err := fs.scheduler().BackupStatus(ctx, nil, backendName, id, "", "")
		require.ErrorIs(t, err, errLegacySingleNode)
		assert.Nil(t, got)
	})
}

func TestSchedulerRestorationStatus(t *testing.T) {
	t.Parallel()
	var (
		backendName = "s3"
		id          = "1234"
		ctx         = context.Background()
		starTime    = time.Date(2022, 1, 1, 1, 0, 0, 0, time.UTC)
		nodeHome    = id + "/" + nodeName
		path        = "bucket/backups/" + nodeHome
		want        = &Status{
			Path:      path,
			StartedAt: starTime,
			Status:    backup.Transferring,
		}
	)

	t.Run("ActiveState", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		s := fs.scheduler()
		s.restorer.lastOp.reqState = reqState{
			Starttime: starTime,
			ID:        id,
			Status:    backup.Transferring,
			Path:      path,
		}
		// The meta of an in-flight restore is not persisted yet and no backup meta
		// exists, so authorizeBackupByID requires the wildcard permission, which the
		// fake authorizer grants, and OnStatus answers from lastOp.
		fs.backend.On("GetObject", ctx, id, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})
		st, err := s.RestorationStatus(ctx, nil, backendName, id, "", "")
		assert.Nil(t, err)
		assert.Equal(t, want, st)
	})

	t.Run("ActiveStatePartialMeta", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		s := fs.scheduler()
		s.restorer.lastOp.reqState = reqState{
			Starttime: starTime,
			ID:        id,
			Status:    backup.Transferring,
			Path:      path,
		}
		// A status poll racing an in-progress meta write reads a partial file
		// that fails to unmarshal; authz must tolerate it so the poll succeeds.
		fs.backend.On("GetObject", ctx, id, GlobalRestoreFile).Return([]byte("{"), nil)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})
		st, err := s.RestorationStatus(ctx, nil, backendName, id, "", "")
		assert.Nil(t, err)
		assert.Equal(t, want, st)
	})

	t.Run("GetBackupProvider", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backendErr = ErrAny
		_, err := fs.scheduler().RestorationStatus(ctx, nil, backendName, id, "", "")
		assert.NotNil(t, err)
	})

	t.Run("MetadataNotFound", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backend.On("GetObject", ctx, id, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})
		_, err := fs.scheduler().RestorationStatus(ctx, nil, backendName, id, "", "")
		assert.NotNil(t, err)
		nerr := backup.ErrNotFound{}
		if !errors.As(err, &nerr) {
			t.Errorf("error want=%v got=%v", nerr, err)
		}
	})

	t.Run("MetadataReadFails", func(t *testing.T) {
		// A transient/operational read failure propagates raw so the handler
		// default arm maps it to 500 instead of misclassifying as 404.
		fs := newFakeScheduler(nil)
		fs.backend.On("GetObject", ctx, id, GlobalRestoreFile).Return(nil, ErrAny)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})
		_, err := fs.scheduler().RestorationStatus(ctx, nil, backendName, id, "", "")
		assert.ErrorIs(t, err, ErrAny, "underlying backend error should propagate unwrapped")
	})

	t.Run("ReadFromMetadata", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		completedAt := starTime.Add(time.Hour)
		bytes := marshalMeta(backup.BackupDescriptor{StartedAt: starTime, CompletedAt: completedAt, Status: backup.Success})
		want := want
		want.CompletedAt = completedAt
		want.Status = backup.Success
		fs.backend.On("GetObject", ctx, id, GlobalRestoreFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		got, err := fs.scheduler().RestorationStatus(ctx, nil, backendName, id, "", "")
		assert.Nil(t, err)
		assert.Equal(t, want, got)
	})

	t.Run("class-less metadata uses wildcard authorization", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		bytes := marshalCoordinatorMeta(backup.DistributedBackupDescriptor{
			StartedAt: starTime, Status: backup.Success,
			Nodes: map[string]*backup.NodeDescriptor{"N1": {Classes: nil}},
		})
		fs.backend.On("GetObject", ctx, id, GlobalRestoreFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)

		got, err := fs.scheduler().RestorationStatus(ctx, &models.Principal{Username: "test-user"}, backendName, id, "", "")
		require.NoError(t, err)
		assert.Equal(t, backup.Success, got.Status)
		calls := fs.auth.(*mocks.FakeAuthorizer).Calls()
		require.Len(t, calls, 2)
		assert.Equal(t, authorization.Backups(), calls[0].Resources)
		assert.Equal(t, wholeStores, calls[1].Resources)
	})
}

// A status poll whose descriptor is missing or partial must not reveal the
// operation this node runs to a caller who may not read every backup. It must
// not serve that operation for a bucket or path it does not run under either.
func TestSchedulerStatusWithoutDescriptor(t *testing.T) {
	t.Parallel()
	const (
		backendName = "s3"
		runningID   = "nightly-2026-10-29"
		runningBkt  = "ops-backups"
		runningPath = "prod/eu1"
	)
	ctx := context.Background()
	running := reqState{
		Starttime:      time.Date(2022, 1, 1, 1, 0, 0, 0, time.UTC),
		ID:             runningID,
		Status:         backup.Transferring,
		Path:           runningBkt + "/" + runningPath + "/" + runningID,
		OverrideBucket: runningBkt,
		OverridePath:   runningPath,
	}

	ops := []struct {
		name   string
		file   string
		lastOp func(*Scheduler) *backupStat
		status func(s *Scheduler, id, bucket, path string) (*Status, error)
	}{
		{
			name:   "backup",
			file:   GlobalBackupFile,
			lastOp: func(s *Scheduler) *backupStat { return &s.backupper.lastOp },
			status: func(s *Scheduler, id, bucket, path string) (*Status, error) {
				return s.BackupStatus(ctx, &models.Principal{Username: "bob"}, backendName, id, bucket, path)
			},
		},
		{
			name:   "restore",
			file:   GlobalRestoreFile,
			lastOp: func(s *Scheduler) *backupStat { return &s.restorer.lastOp },
			status: func(s *Scheduler, id, bucket, path string) (*Status, error) {
				return s.RestorationStatus(ctx, &models.Principal{Username: "bob"}, backendName, id, bucket, path)
			},
		},
	}

	cases := []struct {
		name             string
		id, bucket, path string
		descriptor       []byte // nil reads as not found
		partialFirst     bool   // the first read of descriptor is partial
		readErr          error
		denyWildcard     bool
		wantForbidden    bool
		wantNotFound     bool
		wantOtherErr     bool
	}{
		{
			name: "caller without the wildcard permission is forbidden for an unknown id",
			id:   "x", denyWildcard: true, wantForbidden: true,
		},
		{
			name: "caller without the wildcard permission is forbidden for the running id at another path",
			id:   runningID, path: "nothing-here", denyWildcard: true, wantForbidden: true,
		},
		{
			name: "caller without the wildcard permission is forbidden while the descriptor is partial",
			id:   runningID, bucket: runningBkt, path: runningPath, descriptor: []byte("{"),
			denyWildcard: true, wantForbidden: true,
		},
		{
			name: "caller without the wildcard permission is forbidden on a backend read error",
			id:   "x", readErr: ErrAny, denyWildcard: true, wantForbidden: true,
		},
		{
			name: "caller holding the descriptor's class is served from memory once a partial read heals",
			id:   runningID, bucket: runningBkt, path: runningPath, partialFirst: true,
			descriptor: []byte(`{"nodes":{"N1":{"classes":["C1"]}}}`), denyWildcard: true,
		},
		{
			name: "a partial descriptor at another path fails without naming the running operation",
			id:   runningID, path: "nothing-here", descriptor: []byte("{"), wantOtherErr: true,
		},
		{
			name: "an unknown id is not found",
			id:   "x", wantNotFound: true,
		},
		{
			name: "the running id at another path is not found",
			id:   runningID, bucket: runningBkt, path: "nothing-here", wantNotFound: true,
		},
		{
			name: "the running id at another location that shares its home dir is not found",
			id:   runningID, path: runningBkt + "/" + runningPath, wantNotFound: true,
		},
		{
			name: "the running id in another bucket is not found",
			id:   runningID, bucket: "other-bucket", path: runningPath, wantNotFound: true,
		},
		{
			name: "the running id at its own bucket and path is served from memory",
			id:   runningID, bucket: runningBkt, path: runningPath,
		},
	}

	for _, op := range ops {
		for _, tc := range cases {
			t.Run(op.name+"/"+tc.name, func(t *testing.T) {
				fs := newFakeScheduler(nil)
				if tc.denyWildcard {
					fs.auth.(*mocks.FakeAuthorizer).Deny(authorization.Backups()...)
				}
				if tc.partialFirst {
					fs.backend.On("GetObject", ctx, tc.id, op.file).Return([]byte("{"), nil).Once()
				}
				switch {
				case tc.readErr != nil:
					fs.backend.On("GetObject", ctx, tc.id, op.file).Return(nil, tc.readErr)
				case tc.descriptor == nil:
					fs.backend.On("GetObject", ctx, tc.id, op.file).Return(nil, backup.ErrNotFound{})
				default:
					fs.backend.On("GetObject", ctx, tc.id, op.file).Return(tc.descriptor, nil)
				}
				if op.file == GlobalRestoreFile {
					// Restore status falls back to the backup descriptor.
					fs.backend.On("GetObject", ctx, tc.id, GlobalBackupFile).Return(nil, backup.ErrNotFound{}).Maybe()
				}
				fs.backend.On("GetObject", ctx, tc.id, BackupFile).Return(nil, backup.ErrNotFound{}).Maybe()
				fs.backend.On("HomeDir", runningBkt, runningPath, runningID).Return(running.Path).Maybe()
				fs.backend.On("HomeDir", "", runningBkt+"/"+runningPath, runningID).Return(running.Path).Maybe()
				fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/elsewhere").Maybe()
				s := fs.scheduler()
				op.lastOp(s).reqState = running

				st, err := op.status(s, tc.id, tc.bucket, tc.path)

				switch {
				case tc.wantForbidden:
					require.ErrorAs(t, err, &authzerrors.Forbidden{})
				case tc.wantNotFound:
					require.ErrorAs(t, err, &backup.ErrNotFound{})
				case tc.wantOtherErr:
					require.Error(t, err)
					require.NotErrorAs(t, err, &backup.ErrNotFound{})
				default:
					require.NoError(t, err)
					require.Equal(t, &Status{Path: running.Path, StartedAt: running.Starttime, Status: running.Status}, st)
					return
				}
				require.NotContains(t, err.Error(), running.Path)
				if tc.bucket != runningBkt && tc.path != runningPath {
					require.NotContains(t, err.Error(), runningBkt)
					require.NotContains(t, err.Error(), runningPath)
				}
				if tc.id != runningID {
					require.NotContains(t, err.Error(), runningID)
				}
			})
		}
	}
}

// Until its restore descriptor exists, a restore status is authorized against the
// backup descriptor, as CancelRestore is, so a caller who may read every class of
// the backup gets 404 or the running restore instead of 403.
func TestSchedulerRestorationStatusFallsBackToBackupDescriptor(t *testing.T) {
	t.Parallel()
	const (
		backendName = "s3"
		id          = "nightly"
	)
	ctx := context.Background()
	descriptor := func(classes ...string) []byte {
		return marshalCoordinatorMeta(backup.DistributedBackupDescriptor{
			Nodes: map[string]*backup.NodeDescriptor{"N1": {Classes: classes}},
		})
	}
	running := reqState{
		Starttime: time.Date(2022, 1, 1, 1, 0, 0, 0, time.UTC),
		ID:        id,
		Status:    backup.Transferring,
		Path:      "bucket/backups/" + id,
	}

	cases := []struct {
		name          string
		restoreDesc   []byte // nil reads as restoreErr, or as not found without one
		restoreErr    error
		backupDesc    []byte // nil reads as not found
		restoring     bool   // this node runs a restore of id
		wantForbidden bool
		wantNotFound  bool
		wantErr       error
	}{
		{
			name:       "a caller who may read the backup gets 404 before any restore",
			backupDesc: descriptor("C1"), wantNotFound: true,
		},
		{
			name:       "a caller who may read the backup is served the restore before its descriptor exists",
			backupDesc: descriptor("C1"), restoring: true,
		},
		{
			name:       "a caller who may not read a class of the backup is forbidden",
			backupDesc: descriptor("C1", "C2"), wantForbidden: true,
		},
		{
			name:        "the restore descriptor's classes take precedence over the backup's",
			restoreDesc: descriptor("C2"), backupDesc: descriptor("C1"), wantForbidden: true,
		},
		{
			name:       "a caller who may read the backup gets the restore descriptor's read error",
			restoreErr: ErrAny, backupDesc: descriptor("C1"), wantErr: ErrAny,
		},
		{
			name:          "a caller without the wildcard permission is forbidden when neither descriptor exists",
			wantForbidden: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs := newFakeScheduler(nil)
			fs.auth.(*mocks.FakeAuthorizer).Deny(append(authorization.Backups(), authorization.Backups("C2")...)...)
			switch {
			case tc.restoreDesc != nil:
				fs.backend.On("GetObject", ctx, id, GlobalRestoreFile).Return(tc.restoreDesc, nil).Maybe()
			case tc.restoreErr != nil:
				fs.backend.On("GetObject", ctx, id, GlobalRestoreFile).Return(nil, tc.restoreErr).Maybe()
			default:
				fs.backend.On("GetObject", ctx, id, GlobalRestoreFile).Return(nil, backup.ErrNotFound{}).Maybe()
			}
			if tc.backupDesc != nil {
				fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(tc.backupDesc, nil).Maybe()
			} else {
				fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{}).Maybe()
			}
			fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{}).Maybe()
			fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(running.Path).Maybe()
			s := fs.scheduler()
			if tc.restoring {
				s.restorer.lastOp.reqState = running
			}

			st, err := s.RestorationStatus(ctx, &models.Principal{Username: "bob"}, backendName, id, "", "")

			switch {
			case tc.wantForbidden:
				require.ErrorAs(t, err, &authzerrors.Forbidden{})
			case tc.wantNotFound:
				require.ErrorAs(t, err, &backup.ErrNotFound{})
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			default:
				require.NoError(t, err)
				require.Equal(t, &Status{Path: running.Path, StartedAt: running.Starttime, Status: running.Status}, st)
			}
		})
	}
}

// A denial by backup id must read the same whether the backup exists or not,
// or its text tells the caller which. A backend failure the denial hides is
// logged for operators.
func TestSchedulerDenialByIDHidesExistence(t *testing.T) {
	t.Parallel()
	const (
		backendName = "s3"
		id          = "nightly"
	)
	ctx := context.Background()
	bob := &models.Principal{Username: "bob"}
	denyRead := backupsForbidden(bob, authorization.READ, authorization.Backups()[0]).Error() + ": "
	denyManage := backupsForbidden(bob, authorization.DELETE, authorization.Backups()[0]).Error() + ": "
	salaries := marshalCoordinatorMeta(backup.DistributedBackupDescriptor{
		Nodes: map[string]*backup.NodeDescriptor{"N1": {Classes: []string{"Articles", "Salaries"}}},
	})

	ops := []struct {
		name string
		call func(s *Scheduler) error
		want string
	}{
		{
			name: "BackupStatus",
			call: func(s *Scheduler) error {
				_, err := s.BackupStatus(ctx, bob, backendName, id, "", "")
				return err
			},
			want: denyRead + `backup "nightly" was not found at this location or includes collections you may not read`,
		},
		{
			name: "RestorationStatus",
			call: func(s *Scheduler) error {
				_, err := s.RestorationStatus(ctx, bob, backendName, id, "", "")
				return err
			},
			want: denyRead + `no restore of backup "nightly" was found at this location, or it includes collections you may not read`,
		},
		{
			name: "Cancel",
			call: func(s *Scheduler) error { return s.Cancel(ctx, bob, backendName, id, "", "") },
			want: denyManage + `backup "nightly" was not found at this location or includes collections you may not manage`,
		},
		{
			name: "CancelRestore",
			call: func(s *Scheduler) error { return s.CancelRestore(ctx, bob, backendName, id, "", "") },
			want: denyManage + `no restore of backup "nightly" was found at this location, or it includes collections you may not manage`,
		},
	}

	states := []struct {
		name            string
		backup, restore []byte // nil reads as readErr, or as not found without one
		readErr         error
		wantWarn        bool
	}{
		{name: "neither descriptor exists"},
		{name: "the backup includes Salaries", backup: salaries},
		{name: "the backup and its restore include Salaries", backup: salaries, restore: salaries},
		{name: "the descriptors are mid-write", backup: []byte("{"), restore: []byte("{")},
		{name: "the backend fails to read", readErr: ErrAny, wantWarn: true},
	}
	warned := func(hook *test.Hook) bool {
		for _, e := range hook.AllEntries() {
			if e.Level == logrus.WarnLevel && strings.Contains(e.Message, ErrAny.Error()) {
				return true
			}
		}
		return false
	}

	for _, op := range ops {
		for _, st := range states {
			t.Run(op.name+"/"+st.name, func(t *testing.T) {
				fs := newFakeScheduler(nil)
				logger, hook := test.NewNullLogger()
				fs.log = logger
				fs.auth.(*mocks.FakeAuthorizer).Deny(append(authorization.Backups(), authorization.Backups("Salaries")...)...)
				for file, desc := range map[string][]byte{GlobalBackupFile: st.backup, GlobalRestoreFile: st.restore, BackupFile: nil} {
					switch {
					case desc != nil:
						fs.backend.On("GetObject", ctx, id, file).Return(desc, nil).Maybe()
					case st.readErr != nil:
						fs.backend.On("GetObject", ctx, id, file).Return(nil, st.readErr).Maybe()
					default:
						fs.backend.On("GetObject", ctx, id, file).Return(nil, backup.ErrNotFound{}).Maybe()
					}
				}

				err := op.call(fs.scheduler())

				require.ErrorAs(t, err, &authzerrors.Forbidden{})
				require.EqualError(t, err, op.want)
				require.Equal(t, st.wantWarn, warned(hook))
			})
		}
	}

	// Restore filters out the collections it may not restore, so it is denied only
	// on a read failure or when nothing is left; both must read alike.
	onlySalaries := marshalCoordinatorMeta(backup.DistributedBackupDescriptor{
		Nodes: map[string]*backup.NodeDescriptor{"N1": {Classes: []string{"Salaries"}}},
	})
	for _, tc := range []struct {
		name     string
		desc     []byte
		readErr  error
		wantWarn bool
	}{
		{name: "the backend fails to read", readErr: ErrAny, wantWarn: true},
		{name: "the backup includes only Salaries", desc: onlySalaries},
	} {
		t.Run("Restore without include/"+tc.name, func(t *testing.T) {
			fs := newFakeScheduler(nil)
			logger, hook := test.NewNullLogger()
			fs.log = logger
			fs.auth.(*mocks.FakeAuthorizer).Deny(append(authorization.Backups(), authorization.Backups("Salaries")...)...)
			fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("dst").Maybe()
			fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(tc.desc, tc.readErr)
			fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, ErrAny).Maybe()

			_, err := fs.scheduler().Restore(ctx, bob, &BackupRequest{ID: id, Backend: backendName}, false)

			require.ErrorAs(t, err, &authzerrors.Forbidden{})
			require.EqualError(t, err, backupsForbidden(bob, authorization.CREATE, authorization.Backups()[0]).Error()+": "+
				`backup "nightly" was not found at this location or includes collections you may not manage`)
			require.Equal(t, tc.wantWarn, warned(hook))
		})
	}
}

func TestSchedulerCreateBackup(t *testing.T) {
	t.Parallel()
	var (
		cls         = "Class-A"
		node        = "Node-A"
		backendName = "gcs"
		backupID    = "1"
		any         = mock.Anything
		ctx         = context.Background()
		path        = "dst/path"
		req         = BackupRequest{
			ID:      backupID,
			Include: []string{cls},
			Backend: backendName,
		}
		cresp = &CanCommitResponse{Method: OpCreate, ID: backupID, Timeout: maxBooking(false)}
		sReq  = &StatusRequest{OpCreate, backupID, backendName, "", "", "", ""}
		sresp = &StatusResponse{Status: backup.Success, ID: backupID, Method: OpCreate}
	)

	t.Run("AnotherBackupIsInProgress", func(t *testing.T) {
		req1 := BackupRequest{
			ID:      backupID,
			Include: []string{cls},
			Backend: backendName,
		}

		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		// first
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		fs.selector.On("Backupable", ctx, req1.Include).Return(nil)
		fs.selector.On("Shards", ctx, cls).Return([]string{node}, nil)

		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, backupID, BackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("Initialize", ctx, mock.Anything).Return(nil)
		fs.client.On("CanCommit", any, node, any).Return(cresp, nil)
		fs.client.On("Commit", any, node, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", any, node, matchStatusReq(sReq)).Return(sresp, nil)
		fs.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(nil).Twice()
		fs.backend.On("GetObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, backup.ErrNotFound{})
		m := fs.scheduler()
		resp1, err := m.Backup(ctx, nil, &req1)
		assert.Nil(t, err)
		status1 := string(backup.Started)
		want1 := &models.BackupCreateResponse{
			Backend: backendName,
			Classes: req1.Include,
			ID:      backupID,
			Status:  &status1,
			Path:    path,
		}
		assert.Equal(t, resp1, want1)
		resp2, err := m.Backup(ctx, nil, &req1)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "already in progress")
		assert.IsType(t, backup.ErrUnprocessable{}, err)
		assert.Nil(t, resp2)
	})

	t.Run("BackendUnregistered", func(t *testing.T) {
		classes := []string{cls}
		backendError := errors.New("I do not exist")
		fs := newFakeScheduler(nil)
		fs.backendErr = backendError
		meta, err := fs.scheduler().Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      backupID,
			Include: classes,
		})

		assert.Nil(t, meta)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), backendName)
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})

	t.Run("InitMetadata", func(t *testing.T) {
		classes := []string{cls}
		fs := newFakeScheduler(nil)
		fs.selector.On("ListClasses", ctx).Return(classes)
		fs.selector.On("Backupable", ctx, classes).Return(nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(nil, backup.NewErrNotFound(errors.New("not found")))
		fs.backend.On("GetObject", ctx, backupID, BackupFile).Return(nil, backup.ErrNotFound{})

		initErr := errors.New("init meta failed")
		fs.backend.On("Initialize", ctx, backupID).Return(initErr)
		meta, err := fs.scheduler().Backup(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      backupID,
			Include: classes,
		})

		assert.Nil(t, meta)
		assert.NotNil(t, err)
		assert.ErrorIs(t, err, initErr, "underlying init error should propagate unwrapped")
		assert.Contains(t, err.Error(), "init uploader")
	})

	t.Run("Success", func(t *testing.T) {
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		fs.selector.On("Backupable", ctx, req.Include).Return(nil)
		fs.selector.On("Shards", ctx, cls).Return([]string{node}, nil)

		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, backupID, BackupFile).Return(nil, backup.ErrNotFound{})

		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("Initialize", ctx, mock.Anything).Return(nil)
		fs.client.On("CanCommit", any, node, any).Return(cresp, nil)
		fs.client.On("Commit", any, node, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", any, node, matchStatusReq(sReq)).Return(sresp, nil)
		fs.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(nil).Twice()
		bytes := marshalMeta(backup.BackupDescriptor{Status: backup.Success})
		fs.backend.On("GetObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(bytes, nil)

		s := fs.scheduler()
		resp, err := s.Backup(ctx, nil, &req)
		assert.Nil(t, err)
		status1 := string(backup.Started)
		want1 := &models.BackupCreateResponse{
			Backend: backendName,
			Classes: req.Include,
			ID:      backupID,
			Status:  &status1,
			Path:    path,
		}
		assert.Equal(t, resp, want1)

		for i := range 10 {
			time.Sleep(time.Millisecond * 50)
			if i > 0 && s.backupper.lastOp.get().Status == "" {
				break
			}
		}
		assert.Equal(t, backup.Success, fs.backend.glMeta.Status)
		assert.Equal(t, "", fs.backend.glMeta.Error)
	})

	t.Run("class-less create authorizes the named users and every role", func(t *testing.T) {
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		fs.userLister.users = []string{"alice"}
		fs.selector.On("ListClasses", ctx).Return([]string(nil))
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, backupID, BackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("Initialize", ctx, mock.Anything).Return(nil)
		fs.client.On("CanCommit", any, node, mock.MatchedBy(func(req *Request) bool {
			return len(req.Classes) == 0 && slices.Equal(req.Users, []string{"alice"})
		})).Return(cresp, nil)
		fs.client.On("Commit", any, node, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", any, node, matchStatusReq(sReq)).Return(sresp, nil)
		fs.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(nil).Twice()

		s := fs.scheduler()
		resp, err := s.Backup(ctx, &models.Principal{Username: "test-user"}, &BackupRequest{
			ID: backupID, Backend: backendName, IncludeUsers: []string{"alice"},
		})
		require.NoError(t, err)
		assert.Empty(t, resp.Classes)
		assert.Equal(t, []mocks.AuthZReq{
			{Principal: &models.Principal{Username: "test-user"}, Verb: authorization.CREATE, Resources: []string{"backups/users/alice"}, Method: mocks.MethodAuthorize},
			{Principal: &models.Principal{Username: "test-user"}, Verb: authorization.CREATE, Resources: []string{"backups/roles/*"}, Method: mocks.MethodAuthorizeSilent},
			{Principal: &models.Principal{Username: "test-user"}, Verb: authorization.CREATE, Resources: []string{"backups/roles/*"}, Method: mocks.MethodAuthorize},
		}, fs.auth.(*mocks.FakeAuthorizer).Calls())
		require.Eventually(t, func() bool { return s.backupper.lastOp.get().Status == "" },
			10*time.Second, 10*time.Millisecond, "backup did not finish")
		fs.client.AssertExpectations(t)
	})
}

// denyClassAuthorizer forbids any resource naming deny, so filterBackupableClasses narrows per class.
type denyClassAuthorizer struct {
	*mocks.FakeAuthorizer
	deny string
}

func (a *denyClassAuthorizer) Authorize(ctx context.Context, principal *models.Principal, verb string, resources ...string) error {
	for _, r := range resources {
		if strings.Contains(strings.ToUpper(r), strings.ToUpper(a.deny)) {
			return authzerrors.NewForbidden(principal, verb, resources...)
		}
	}
	return a.FakeAuthorizer.Authorize(ctx, principal, verb, resources...)
}

func (a *denyClassAuthorizer) FilterAuthorizedResources(_ context.Context, _ *models.Principal, _ string, resources ...string) ([]string, error) {
	return slices.DeleteFunc(slices.Clone(resources), func(r string) bool {
		return strings.Contains(strings.ToUpper(r), strings.ToUpper(a.deny))
	}), nil
}

func TestSchedulerRestoration(t *testing.T) {
	var (
		cls         = "MyClassA"
		nodeA       = "Node-A"
		nodeB       = "Node-B"
		any         = mock.Anything
		backendName = "gcs"
		backupID    = "1"
		timePt      = time.Now().UTC()
		ctx         = context.Background()
		bucket      = "bucket/backups/"
		path        = bucket + backupID
		keyNodeA    = backupID + "/" + nodeA
		keyNodeB    = backupID + "/" + nodeB
		cResp       = &CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: maxBooking(false)}
		sReq        = &StatusRequest{OpRestore, backupID, backendName, "", "", "", ""}
		sresp       = &StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}
	)
	meta := backup.DistributedBackupDescriptor{
		ID:            backupID,
		StartedAt:     timePt,
		Version:       Version,
		ServerVersion: "1.23",
		Status:        backup.Success,
		Nodes: map[string]*backup.NodeDescriptor{
			nodeA: {Classes: []string{cls}},
			nodeB: {Classes: []string{cls}},
		},
	}

	shardingStateBytes1, _ := json.Marshal(&sharding.State{
		IndexID: cls,
		Physical: map[string]sharding.Physical{"S1": {
			Name: "S1",
		}},
	})
	shardingStateBytes2, _ := json.Marshal(&sharding.State{
		IndexID:  cls,
		Physical: map[string]sharding.Physical{"S1": {Name: "S1"}, "S2": {Name: "S2"}},
	})
	rawClassBytes, _ := json.Marshal(&models.Class{Class: cls})
	meta1 := backup.BackupDescriptor{
		ID:     backupID,
		Status: backup.Success,
		Classes: []backup.ClassDescriptor{{
			Name:          cls,
			Schema:        rawClassBytes,
			ShardingState: shardingStateBytes1,
		}},
	}
	meta2 := backup.BackupDescriptor{
		ID:     backupID,
		Status: backup.Success,
		Classes: []backup.ClassDescriptor{{
			Name:          cls,
			Schema:        rawClassBytes,
			ShardingState: shardingStateBytes2,
		}},
	}
	metaBytes1, _ := json.Marshal(meta1)
	metaBytes2, _ := json.Marshal(meta2)

	t.Run("AnotherBackupIsInProgress", func(t *testing.T) {
		req1 := BackupRequest{
			ID:      backupID,
			Include: []string{cls},
			Backend: backendName,
		}
		fs := newFakeScheduler(newFakeNodeResolver([]string{nodeA, nodeB}))
		bytes := marshalCoordinatorMeta(meta)
		fs.backend.On("Initialize", ctx, mock.Anything).Return(nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(bytes, nil)
		fs.backend.On("GetObject", ctx, keyNodeA, BackupFile).Return(metaBytes1, nil)
		fs.backend.On("GetObject", ctx, keyNodeB, BackupFile).Return(metaBytes2, nil)

		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.AnythingOfType("[]uint8")).Return(nil)
		fs.client.On("CanCommit", any, nodeA, any).Return(cResp, nil)
		fs.client.On("Commit", any, nodeA, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", any, nodeA, matchStatusReq(sReq)).Return(sresp, nil).After(time.Minute)
		fs.client.On("CanCommit", any, nodeB, any).Return(cResp, nil)
		fs.client.On("Commit", any, nodeB, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", any, nodeB, matchStatusReq(sReq)).Return(sresp, nil).After(time.Minute)

		s := fs.scheduler()
		resp, err := s.Restore(ctx, nil, &req1, false)
		assert.Nil(t, err)
		status1 := string(backup.Started)
		want1 := &models.BackupRestoreResponse{
			Backend: backendName,
			Classes: req1.Include,
			ID:      backupID,
			Status:  &status1,
			Path:    path,
		}
		assert.Equal(t, resp, want1)

		resp, err = s.Restore(ctx, nil, &req1, false)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "already in progress")
		assert.IsType(t, backup.ErrUnprocessable{}, err)
		assert.Nil(t, resp)
	})

	restore := func(fs *fakeScheduler) {
		{
			req := BackupRequest{
				ID:      backupID,
				Include: []string{cls},
				Backend: backendName,
			}
			bytes := marshalCoordinatorMeta(meta)
			fs.backend.On("Initialize", ctx, mock.Anything).Return(nil)
			fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(bytes, nil)
			fs.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(bytes, nil)
			fs.backend.On("GetObject", ctx, keyNodeA, BackupFile).Return(metaBytes1, nil)
			fs.backend.On("GetObject", ctx, keyNodeB, BackupFile).Return(metaBytes2, nil)
			fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
			// PutMeta is called 3 times: initial (TRANSFERRING), Finalizing, and final (SUCCESS)
			fs.backend.On("PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.AnythingOfType("[]uint8")).Return(nil).Times(3)
			fs.client.On("CanCommit", any, nodeA, any).Return(cResp, nil)
			fs.client.On("Commit", any, nodeA, matchStatusReq(sReq)).Return(nil)
			fs.client.On("Status", any, nodeA, matchStatusReq(sReq)).Return(sresp, nil)
			fs.client.On("CanCommit", any, nodeB, any).Return(cResp, nil)
			fs.client.On("Commit", any, nodeB, matchStatusReq(sReq)).Return(nil)
			fs.client.On("Status", any, nodeB, matchStatusReq(sReq)).Return(sresp, nil)
			s := fs.scheduler()
			resp, err := s.Restore(ctx, nil, &req, false)
			assert.Nil(t, err)
			status1 := string(backup.Started)
			want1 := &models.BackupRestoreResponse{
				Backend: backendName,
				Classes: req.Include,
				ID:      backupID,
				Status:  &status1,
				Path:    path,
			}
			assert.Equal(t, resp, want1)
			for i := range 10 {
				time.Sleep(time.Millisecond * 60)
				if i > 0 && s.restorer.lastOp.get().Status == "" {
					break
				}
			}
		}
	}

	t.Run("CannotRestoreClass", func(t *testing.T) {
		fs := newFakeScheduler(newFakeNodeResolver([]string{nodeA, nodeB}))
		fs.schema.errRestoreClass = ErrAny
		restore(fs)
		assert.Equal(t, fs.backend.glMeta.Status, backup.Failed)
		assert.Contains(t, fs.backend.glMeta.Error, ErrAny.Error())
	})

	t.Run("Success", func(t *testing.T) {
		fs := newFakeScheduler(newFakeNodeResolver([]string{nodeA, nodeB}))
		restore(fs)
		assert.Equal(t, fs.backend.glMeta.Status, backup.Success)
		assert.Contains(t, fs.backend.glMeta.Error, "")
	})

	t.Run("ImplicitRestoreDropsUnauthorizedNodes", func(t *testing.T) {
		clsB := "MyClass-B"
		twoNodeMeta := backup.DistributedBackupDescriptor{
			ID: backupID, StartedAt: timePt, Version: Version, ServerVersion: "1.23", Status: backup.Success,
			Nodes: map[string]*backup.NodeDescriptor{
				nodeA: {Classes: []string{cls}},
				nodeB: {Classes: []string{clsB}},
			},
		}
		fs := newFakeScheduler(&strictResolver{newFakeNodeResolver([]string{nodeA})})
		fs.auth = &denyClassAuthorizer{FakeAuthorizer: mocks.NewMockAuthorizer(), deny: clsB}
		bytes := marshalCoordinatorMeta(twoNodeMeta)
		fs.backend.On("Initialize", ctx, mock.Anything).Return(nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(bytes, nil)
		fs.backend.On("GetObject", ctx, keyNodeA, BackupFile).Return(metaBytes1, nil)
		fs.backend.On("GetObject", ctx, keyNodeB, BackupFile).Return(metaBytes2, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.AnythingOfType("[]uint8")).Return(nil)
		fs.client.On("CanCommit", any, nodeA, any).Return(cResp, nil)
		fs.client.On("Commit", any, nodeA, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", any, nodeA, matchStatusReq(sReq)).Return(sresp, nil)

		s := fs.scheduler()
		resp, err := s.Restore(ctx, nil, &BackupRequest{ID: backupID, Backend: backendName}, false)
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, []string{cls}, resp.Classes)
		require.Eventually(t, func() bool { return s.restorer.lastOp.get().Status == "" }, 5*time.Second, 50*time.Millisecond)
		assert.Equal(t, backup.Success, fs.backend.glMeta.Status)
	})

	t.Run("SuccessWithBaseBackup", func(t *testing.T) {
		baseID := "base-1"
		metaWithBase := meta
		metaWithBase.CompressionType = backup.CompressionGZIP
		metaWithBase.BaseBackupID = baseID
		baseMeta := backup.DistributedBackupDescriptor{
			ID:              baseID,
			ServerVersion:   meta.ServerVersion,
			Status:          backup.Success,
			CompressionType: backup.CompressionGZIP,
		}

		fs := newFakeScheduler(newFakeNodeResolver([]string{nodeA, nodeB}))
		bytes := marshalCoordinatorMeta(metaWithBase)
		fs.backend.On("Initialize", ctx, mock.Anything).Return(nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(bytes, nil)
		fs.backend.On("GetObject", ctx, baseID, GlobalBackupFile).Return(marshalCoordinatorMeta(baseMeta), nil)
		fs.backend.On("GetObject", ctx, keyNodeA, BackupFile).Return(metaBytes1, nil)
		fs.backend.On("GetObject", ctx, keyNodeB, BackupFile).Return(metaBytes2, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.AnythingOfType("[]uint8")).Return(nil)
		fs.client.On("CanCommit", any, nodeA, any).Return(cResp, nil)
		fs.client.On("Commit", any, nodeA, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", any, nodeA, matchStatusReq(sReq)).Return(sresp, nil)
		fs.client.On("CanCommit", any, nodeB, any).Return(cResp, nil)
		fs.client.On("Commit", any, nodeB, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", any, nodeB, matchStatusReq(sReq)).Return(sresp, nil)

		s := fs.scheduler()
		req := BackupRequest{ID: backupID, Include: []string{cls}, Backend: backendName}
		resp, err := s.Restore(ctx, nil, &req, false)
		require.NoError(t, err)
		require.NotNil(t, resp)
	})

	t.Run("NodeMappingPassedCorrectly", func(t *testing.T) {
		oldNodeA := "Old-Node-A"
		oldNodeB := "Old-Node-B"
		newNodeA := "New-Node-A"
		newNodeB := "New-Node-B"
		nodeMapping := map[string]string{
			oldNodeA: newNodeA,
			oldNodeB: newNodeB,
		}

		// Create meta with old node names
		metaWithOldNodes := backup.DistributedBackupDescriptor{
			ID:            backupID,
			StartedAt:     timePt,
			Version:       Version,
			ServerVersion: "1.23",
			Status:        backup.Success,
			Nodes: map[string]*backup.NodeDescriptor{
				oldNodeA: {Classes: []string{cls}},
				oldNodeB: {Classes: []string{cls}},
			},
		}

		fs := newFakeScheduler(newFakeNodeResolver([]string{newNodeA, newNodeB}))
		bytes := marshalCoordinatorMeta(metaWithOldNodes)
		fs.backend.On("Initialize", ctx, mock.Anything).Return(nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(bytes, nil)
		fs.backend.On("GetObject", ctx, backupID+"/"+oldNodeA, BackupFile).Return(metaBytes1, nil)
		fs.backend.On("GetObject", ctx, backupID+"/"+oldNodeB, BackupFile).Return(metaBytes2, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.AnythingOfType("[]uint8")).Return(nil).Twice()
		fs.backend.On("PutObject", any, backupID, GlobalRestoreFile, any).Return(nil).Twice()

		// Verify CanCommit is called with new node names and Request contains NodeMapping
		fs.client.On("CanCommit", any, newNodeA, mock.MatchedBy(func(r *Request) bool {
			return r.Method == OpRestore && r.ID == backupID && r.Backend == backendName &&
				len(r.Classes) == 1 && r.Classes[0] == cls &&
				len(r.NodeMapping) == 2 &&
				r.NodeMapping[oldNodeA] == newNodeA &&
				r.NodeMapping[oldNodeB] == newNodeB
		})).Return(cResp, nil)
		fs.client.On("CanCommit", any, newNodeB, mock.MatchedBy(func(r *Request) bool {
			return r.Method == OpRestore && r.ID == backupID && r.Backend == backendName &&
				len(r.Classes) == 1 && r.Classes[0] == cls &&
				len(r.NodeMapping) == 2 &&
				r.NodeMapping[oldNodeA] == newNodeA &&
				r.NodeMapping[oldNodeB] == newNodeB
		})).Return(cResp, nil)
		fs.client.On("Commit", any, newNodeA, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Commit", any, newNodeB, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", any, newNodeA, matchStatusReq(sReq)).Return(sresp, nil)
		fs.client.On("Status", any, newNodeB, matchStatusReq(sReq)).Return(sresp, nil)

		// Ensure RestoreClass succeeds so we can verify NodeMapping was passed
		fs.schema.errRestoreClass = nil

		s := fs.scheduler()
		req := BackupRequest{
			ID:          backupID,
			Include:     []string{cls},
			Backend:     backendName,
			NodeMapping: nodeMapping,
		}
		resp, err := s.Restore(ctx, nil, &req, false)
		assert.Nil(t, err)
		status1 := string(backup.Started)
		want1 := &models.BackupRestoreResponse{
			Backend: backendName,
			Classes: req.Include,
			ID:      backupID,
			Status:  &status1,
			Path:    path,
		}
		assert.Equal(t, resp, want1)

		// Wait for restore to complete
		for i := range 10 {
			time.Sleep(time.Millisecond * 60)
			if i > 0 && s.restorer.lastOp.get().Status == "" {
				break
			}
		}

		// The descriptor keeps the backup's own node names and carries the
		// mapping alongside; every consumer resolves the new name itself.
		assert.Equal(t, fs.backend.glMeta.Status, backup.Success)
		assert.Equal(t, fs.backend.glMeta.NodeMapping, nodeMapping)
		assert.Equal(t, nodeMapping, fs.schema.lastNodeMapping)
		fs.client.AssertExpectations(t)
	})
}

func TestSchedulerRestoreRequestValidation(t *testing.T) {
	var (
		cls         = "MyClass"
		backendName = "s3"
		s           = newFakeScheduler(nil).scheduler()
		id          = "1234"
		timePt      = time.Now().UTC()
		ctx         = context.Background()
		path        = "bucket/backups/" + id
		req         = &BackupRequest{
			Backend: backendName,
			ID:      id,
			Include: []string{cls},
			Exclude: []string{},
		}
	)
	meta := backup.DistributedBackupDescriptor{
		ID:            id,
		StartedAt:     timePt,
		Version:       Version,
		ServerVersion: "1.23",
		Status:        backup.Success,
		Nodes: map[string]*backup.NodeDescriptor{
			nodeName: {Classes: []string{cls}},
		},
	}

	t.Run("NonEmptyIncludeAndExclude", func(t *testing.T) {
		_, err := s.Restore(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      id,
			Include: []string{cls},
			Exclude: []string{cls},
		}, false)
		assert.NotNil(t, err)
	})

	t.Run("RequestIncludeHasDuplicates", func(t *testing.T) {
		_, err := s.Restore(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      id,
			Include: []string{"C1", "C2", "C1"},
			Exclude: []string{},
		}, false)
		assert.NotNil(t, err)
		assert.ErrorContains(t, err, "C1")
	})

	t.Run("BackendFailure", func(t *testing.T) { //  backend provider fails
		fs := newFakeScheduler(nil)
		fs.backendErr = ErrAny
		_, err := fs.scheduler().Restore(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      id,
			Include: []string{cls},
			Exclude: []string{},
		}, false)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), backendName)
	})

	t.Run("GetMetadataFile", func(t *testing.T) {
		fs := newFakeScheduler(nil)

		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, ErrAny)
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})

		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, req, false)
		if err == nil || !strings.Contains(err.Error(), "find") {
			t.Errorf("must return an error if it fails to get meta data: %v", err)
		}
		// meta data not found
		fs = newFakeScheduler(nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})

		_, err = fs.scheduler().Restore(ctx, nil, req, false)
		if !errors.As(err, &backup.ErrNotFound{}) {
			t.Errorf("must return an error if meta data doesn't exist: %v", err)
		}
	})

	t.Run("RejectSingleNodeBackup", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		bytes := marshalMeta(backup.BackupDescriptor{ID: id, Status: backup.Success})
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)

		// backup.ErrUnprocessable has no Unwrap, so match on the surfaced message.
		_, err := fs.scheduler().Restore(ctx, nil, req, false)
		require.ErrorContains(t, err, errLegacySingleNode.Error())
	})

	t.Run("RejectLegacyBackup", func(t *testing.T) {
		tests := []struct {
			name          string
			version       string
			serverVersion string
			wantErr       error
		}{
			{name: "uncompressed 1.0", version: "1.0", serverVersion: meta.ServerVersion, wantErr: errLegacyUncompressed},
			{name: "uncompressed 1", version: "1", serverVersion: meta.ServerVersion, wantErr: errLegacyUncompressed},
			{name: "flat file structure", version: meta.Version, serverVersion: "1.22", wantErr: errLegacyFlatFS},
			{name: "unreadable server version", version: meta.Version, serverVersion: "1", wantErr: errUnreadableServerVersion},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				legacy := meta
				legacy.Version = tc.version
				legacy.ServerVersion = tc.serverVersion
				fs := newFakeScheduler(nil)
				fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(legacy), nil)
				fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)

				_, err := fs.scheduler().Restore(ctx, nil, req, false)
				require.ErrorContains(t, err, tc.wantErr.Error())
			})
		}
	})

	t.Run("FailedBackup", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		bytes := marshalMeta(backup.BackupDescriptor{ID: id, Status: backup.Failed})
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, req, false)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), backup.Failed)
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})

	t.Run("BackupWithHigherVersion", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		version := "4.0"
		meta := backup.DistributedBackupDescriptor{
			ID:            id,
			StartedAt:     timePt,
			Version:       version,
			ServerVersion: "2.0",
			Status:        backup.Success,
			Nodes: map[string]*backup.NodeDescriptor{
				nodeName: {Classes: []string{cls}},
			},
		}

		bytes := marshalCoordinatorMeta(meta)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, req, false)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), errMsgHigherVersion)
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})

	t.Run("DedupeVersionGates", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			version string
			dedupe  bool
			wantErr string
		}{
			{name: "V3WithoutFlagIsChainFloor", version: "3.0", dedupe: false},
			{name: "V2WithFlag", version: "2.1", dedupe: true, wantErr: "inconsistent with dedupeReplicas"},
			{name: "UnparseableVersion", version: "x.0", dedupe: false, wantErr: "unrecognized structure version"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fs := newFakeScheduler(nil)
				meta := backup.DistributedBackupDescriptor{
					ID:             id,
					StartedAt:      timePt,
					Version:        tc.version,
					ServerVersion:  "2.0",
					Status:         backup.Success,
					DedupeReplicas: tc.dedupe,
					Nodes: map[string]*backup.NodeDescriptor{
						nodeName: {Classes: []string{cls}},
					},
				}

				bytes := marshalCoordinatorMeta(meta)
				fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(bytes, nil)
				fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
				restoreReq := *req
				if tc.wantErr == "" {
					restoreReq.Include = []string{"NoSuchClass"}
				}
				_, err := fs.scheduler().Restore(ctx, nil, &restoreReq, false)
				assert.NotNil(t, err)
				assert.IsType(t, backup.ErrUnprocessable{}, err)
				if tc.wantErr == "" {
					assert.NotContains(t, err.Error(), "inconsistent with dedupeReplicas")
				} else {
					assert.Contains(t, err.Error(), tc.wantErr)
				}
			})
		}
	})

	t.Run("DedupeGatesPassLegacyArtifact", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)

		_, err := fs.scheduler().Restore(ctx, nil, &BackupRequest{
			Backend: backendName,
			ID:      id,
			Include: []string{"NoSuchClass"},
		}, false)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "inconsistent with dedupeReplicas")
		assert.NotContains(t, err.Error(), errMsgHigherVersion)
	})

	t.Run("CorruptedBackupFile", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		bytes := marshalMeta(backup.BackupDescriptor{ID: id, Status: backup.Success, ServerVersion: "1.23"})
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, req, false)
		assert.NotNil(t, err)
		assert.IsType(t, backup.ErrUnprocessable{}, err)
		assert.Contains(t, err.Error(), "corrupted")
	})

	t.Run("RejectEscapingNamesBeforeCanCommit", func(t *testing.T) {
		const escape = "../../../../bin"
		classBytes, err := json.Marshal(&models.Class{Class: cls})
		require.NoError(t, err)
		tests := []struct {
			name    string
			class   string
			shard   string
			wantMsg string
		}{
			{name: "class name", class: escape, shard: "S1", wantMsg: "not a valid class name"},
			{name: "shard name", class: cls, shard: escape, wantMsg: "not a valid tenant name"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				crafted := meta
				crafted.Nodes = map[string]*backup.NodeDescriptor{nodeName: {Classes: []string{tc.class}}}
				ssBytes, err := json.Marshal(&sharding.State{
					Physical: map[string]sharding.Physical{tc.shard: {Name: tc.shard, BelongsToNodes: []string{nodeName}}},
				})
				require.NoError(t, err)
				nodeMeta := backup.BackupDescriptor{ID: id, Status: backup.Success, Classes: []backup.ClassDescriptor{{
					Name: tc.class, Schema: classBytes, ShardingState: ssBytes,
				}}}

				fs := newFakeScheduler(newFakeNodeResolver([]string{nodeName}))
				fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(crafted), nil)
				fs.backend.On("GetObject", ctx, id+"/"+nodeName, BackupFile).Return(marshalMeta(nodeMeta), nil)
				fs.backend.On("GetObject", mock.Anything, id, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
				fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
				fs.client.On("CanCommit", mock.Anything, mock.Anything, mock.Anything).Return(nil, ErrAny)
				fs.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

				_, err = fs.scheduler().Restore(ctx, nil, &BackupRequest{Backend: backendName, ID: id}, false)
				require.ErrorContains(t, err, tc.wantMsg)
				assert.IsType(t, backup.ErrUnprocessable{}, err)
				fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
			})
		}
	})

	t.Run("WrongBackupFile", func(t *testing.T) {
		fs := newFakeScheduler(nil)

		bytes := marshalMeta(backup.BackupDescriptor{ID: "123", Status: backup.Success})
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, req, false)
		assert.NotNil(t, err)
		assert.IsType(t, backup.ErrUnprocessable{}, err)
		assert.Contains(t, err.Error(), "wrong backup file")

		assert.Contains(t, err.Error(), req.ID,
			"error must surface the request ID")
		assert.Contains(t, err.Error(), "123",
			"error must surface the metadata's stored ID")
		assert.Contains(t, err.Error(), GlobalBackupFile,
			"error must name the descriptor file path")
		assert.Contains(t, err.Error(), path,
			"error must include the destination path")
	})

	t.Run("UnknownClass", func(t *testing.T) {
		fs := newFakeScheduler(nil)

		bytes := marshalCoordinatorMeta(meta)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, &BackupRequest{ID: id, Include: []string{"unknown"}}, false)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "unknown")
		// The caller is authorized for the classes it named, not the backup's others.
		assert.NotContains(t, err.Error(), cls)
	})

	t.Run("IncludeWildcardMatchesNoClass", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, &BackupRequest{ID: id, Include: []string{"Zzz*"}}, false)
		require.ErrorContains(t, err, "matches no class in the backup")
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})

	t.Run("IncludeWildcardExpandsOnlyToPermittedClasses", func(t *testing.T) {
		twoClasses := meta
		twoClasses.Nodes = map[string]*backup.NodeDescriptor{nodeName: {Classes: []string{"Article", "ArticleSecret"}}}
		fs := newFakeScheduler(nil)
		// The authorizer grants the pattern itself but not every class it matches.
		fs.auth = permitBackupsOf("Article?*", "Article")
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(twoClasses), nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, &BackupRequest{ID: id, Include: []string{"Article?*"}}, false)
		require.ErrorContains(t, err, "matches no class in the backup")
		assert.NotContains(t, err.Error(), "ArticleSecret")
	})

	t.Run("EmptyIncludeDeniedBeforeBackupStatusIsChecked", func(t *testing.T) {
		failed := meta
		failed.Status = backup.Failed
		fs := newFakeScheduler(nil)
		fs.auth = permitBackupsOf()
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(failed), nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, &BackupRequest{ID: id}, false)
		require.ErrorAs(t, err, &authzerrors.Forbidden{})
		assert.NotContains(t, err.Error(), string(backup.Failed))
	})

	t.Run("EmptyIncludeSelectsFromPermittedClasses", func(t *testing.T) {
		twoClasses := meta
		twoClasses.Nodes = map[string]*backup.NodeDescriptor{nodeName: {Classes: []string{"Allowed", "Hidden"}}}
		tests := []struct {
			name          string
			permitted     []string
			authErr       error
			exclude       []string
			wantErr       string
			wantForbidden bool
		}{
			{name: "no permitted class", exclude: []string{"*"}, wantErr: "forbidden", wantForbidden: true},
			{name: "every permitted class excluded", permitted: []string{"Allowed"}, exclude: []string{"Allowed"}, wantErr: "please choose from : [Allowed]"},
			{name: "authorizer fails", authErr: ErrAny, wantErr: ErrAny.Error()},
			// adminlist refuses a list it does not wholly permit.
			{name: "authorizer refuses the whole list", authErr: fmt.Errorf("adminlist: %w", authzerrors.NewForbidden(&models.Principal{}, authorization.CREATE, authorization.Backups("Allowed", "Hidden")...)), wantErr: "forbidden", wantForbidden: true},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				fs := newFakeScheduler(nil)
				fs.auth = permitBackupsOf(tc.permitted...)
				if tc.authErr != nil {
					failing := mocks.NewMockAuthorizer()
					failing.SetErr(tc.authErr)
					fs.auth = failing
				}
				fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(twoClasses), nil)
				fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
				_, err := fs.scheduler().Restore(ctx, nil, &BackupRequest{ID: id, Exclude: tc.exclude}, false)
				require.ErrorContains(t, err, tc.wantErr)
				assert.NotContains(t, err.Error(), "Hidden")
				if tc.wantForbidden {
					assert.ErrorAs(t, err, &authzerrors.Forbidden{})
				} else {
					assert.IsType(t, backup.ErrUnprocessable{}, err)
				}
			})
		}
	})

	t.Run("EmptyResultClassList", func(t *testing.T) { //  backup was successful but class list is empty
		fs := newFakeScheduler(&fakeNodeResolver{})

		bytes := marshalCoordinatorMeta(meta)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(bytes, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, &BackupRequest{ID: id, Exclude: []string{cls}}, false)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), cls)
	})

	t.Run("MissingBaseBackup", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		metaWithBase := meta
		metaWithBase.CompressionType = backup.CompressionGZIP
		metaWithBase.BaseBackupID = "base-1"
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(metaWithBase), nil)
		fs.backend.On("GetObject", ctx, "base-1", GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, req, false)
		require.Error(t, err)
		assert.IsType(t, backup.ErrUnprocessable{}, err)
		assert.ErrorContains(t, err, "resolve base backup chain")
	})

	t.Run("BaseBackupNotSuccessful", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		metaWithBase := meta
		metaWithBase.CompressionType = backup.CompressionGZIP
		metaWithBase.BaseBackupID = "base-1"
		baseMeta := backup.DistributedBackupDescriptor{
			ID:              "base-1",
			Status:          backup.Failed,
			CompressionType: backup.CompressionGZIP,
		}
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(metaWithBase), nil)
		fs.backend.On("GetObject", ctx, "base-1", GlobalBackupFile).Return(marshalCoordinatorMeta(baseMeta), nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		_, err := fs.scheduler().Restore(ctx, nil, req, false)
		require.Error(t, err)
		assert.IsType(t, backup.ErrUnprocessable{}, err)
		assert.ErrorContains(t, err, "resolve base backup chain")
	})
}

func TestValidateRestoreRequest(t *testing.T) {
	t.Parallel()

	const (
		id        = "classless-restore"
		node      = "Node-1"
		all       = "all"
		noRestore = models.RestoreConfigUsersOptionsNoRestore
	)
	ctx := context.Background()
	tests := []struct {
		name        string
		include     []string
		exclude     []string
		usersOption string
		rolesOption string
		wantErr     string
	}{
		{name: "users restore keeps the leader", usersOption: all, rolesOption: noRestore},
		{name: "roles restore keeps the leader", usersOption: noRestore, rolesOption: all},
		{name: "both restore options disabled", usersOption: noRestore, rolesOption: noRestore, wantErr: "nothing to restore"},
		{name: "exact include", include: []string{"Books"}, usersOption: all, rolesOption: all, wantErr: "cannot be restored with 'include'"},
		{name: "wildcard include", include: []string{"Book*"}, usersOption: all, rolesOption: all, wantErr: "cannot be restored with 'include'"},
		{name: "empty include entry", include: []string{""}, usersOption: all, rolesOption: all, wantErr: "cannot be restored with 'include'"},
		{name: "exact exclude", exclude: []string{"Books"}, usersOption: all, rolesOption: all, wantErr: "cannot be restored with 'exclude'"},
		{name: "wildcard exclude", exclude: []string{"Book*"}, usersOption: all, rolesOption: all, wantErr: "cannot be restored with 'exclude'"},
		{name: "empty exclude entry", exclude: []string{""}, usersOption: all, rolesOption: all, wantErr: "cannot be restored with 'exclude'"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs := newFakeScheduler(nil)
			meta := backup.DistributedBackupDescriptor{
				ID: id, StartedAt: time.Now().UTC(), Version: Version,
				ServerVersion: "1.23", Status: backup.Success, Leader: node,
				Nodes: map[string]*backup.NodeDescriptor{node: {Classes: nil}},
			}
			fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
			fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("backups/" + id)
			store := coordStore{objectStore{backend: fs.backend, backupId: id}}

			got, err := fs.scheduler().validateRestoreRequest(ctx, store, nil, &BackupRequest{
				ID: id, Include: tt.include, Exclude: tt.exclude,
				UserRestoreOption: tt.usersOption, RbacRestoreOption: tt.rolesOption,
			})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, got)
				return
			}

			require.NoError(t, err)
			require.NotNil(t, got.Nodes[node])
			assert.Empty(t, got.Nodes[node].Classes)
			assert.Equal(t, node, got.Leader)
		})
	}

	t.Run("wrapper returns unprocessable", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		meta := backup.DistributedBackupDescriptor{
			ID: id, StartedAt: time.Now().UTC(), Version: Version,
			ServerVersion: "1.23", Status: backup.Success, Leader: node,
			Nodes: map[string]*backup.NodeDescriptor{node: {Classes: nil}},
		}
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("backups/" + id)

		_, err := fs.scheduler().Restore(ctx, &models.Principal{Username: "test-user"}, &BackupRequest{
			ID: id, Backend: "s3", UserRestoreOption: noRestore, RbacRestoreOption: noRestore,
		}, false)
		assert.IsType(t, backup.ErrUnprocessable{}, err)
		assert.Empty(t, fs.auth.(*mocks.FakeAuthorizer).Calls())
	})

	t.Run("explicit include is authorized before validation", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		meta := backup.DistributedBackupDescriptor{
			ID: id, StartedAt: time.Now().UTC(), Version: Version,
			ServerVersion: "1.23", Status: backup.Success, Leader: node,
			Nodes: map[string]*backup.NodeDescriptor{node: {Classes: nil}},
		}
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("backups/" + id)

		_, err := fs.scheduler().Restore(ctx, &models.Principal{Username: "test-user"}, &BackupRequest{
			ID: id, Backend: "s3", Include: []string{"Books"},
			UserRestoreOption: all, RbacRestoreOption: all,
		}, false)
		require.Error(t, err)
		calls := fs.auth.(*mocks.FakeAuthorizer).Calls()
		require.Len(t, calls, 2)
		assert.Equal(t, authorization.CREATE, calls[0].Verb)
		assert.Equal(t, authorization.Backups("Books"), calls[0].Resources)
		assert.Equal(t, wholeStores, calls[1].Resources, "the class-less wildcard check precedes the include 422")
	})
}

func TestSchedulerList(t *testing.T) {
	t.Parallel()
	var (
		backendName         = "s3"
		ctx                 = context.Background()
		backupID1           = "backup-1"
		backupID2           = "backup-2"
		cls1                = "Class1"
		cls2                = "Class2"
		defaultListOrdering = func(s string) *string { return &s }("desc")
	)

	t.Run("BackendNotFound", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backendErr = ErrAny
		_, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, false)
		assert.NotNil(t, err)
		assert.ErrorAs(t, err, &backup.ErrUnprocessable{}, "missing backend module should map to 422 unprocessable")
		assert.Contains(t, err.Error(), backendName)
		assert.Contains(t, err.Error(), ErrAny.Error())
	})

	t.Run("AllBackupsFails", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.backend.On("AllBackups", mock.Anything).Return(nil, ErrAny)
		_, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, false)
		assert.NotNil(t, err)
		assert.Equal(t, ErrAny, err)
	})

	t.Run("Success", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		backups := []*backup.DistributedBackupDescriptor{
			{
				ID:     backupID1,
				Status: backup.Success,
				Nodes: map[string]*backup.NodeDescriptor{
					"node1": {Classes: []string{cls1}},
				},
				PreCompressionSizeBytes: 16106127360, // 15 GB
				BaseBackupID:            "base-1",
			},
			{
				ID:     backupID2,
				Status: backup.Failed,
				Nodes: map[string]*backup.NodeDescriptor{
					"node2": {Classes: []string{cls2}},
				},
				PreCompressionSizeBytes: 2147483648, // 2 GB
				BaseBackupID:            "base-2",
			},
		}
		fs.backend.On("AllBackups", mock.Anything).Return(backups, nil)

		resp, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, true)
		assert.Nil(t, err)
		assert.NotNil(t, resp)
		assert.Len(t, *resp, 2)

		// Check first backup
		assert.Equal(t, backupID1, (*resp)[0].ID)
		assert.Equal(t, string(backup.Success), (*resp)[0].Status)
		assert.Equal(t, []string{cls1}, (*resp)[0].Classes)
		assert.Equal(t, float64(15), (*resp)[0].Size)
		assert.Equal(t, "base-1", (*resp)[0].IncrementalBaseBackupID)

		// Check second backup
		assert.Equal(t, backupID2, (*resp)[1].ID)
		assert.Equal(t, string(backup.Failed), (*resp)[1].Status)
		assert.Equal(t, []string{cls2}, (*resp)[1].Classes)
		assert.Equal(t, float64(2), (*resp)[1].Size)
		assert.Equal(t, "base-2", (*resp)[1].IncrementalBaseBackupID)
	})

	t.Run("BaseBackupIDHiddenWhenNotIncluded", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		backups := []*backup.DistributedBackupDescriptor{
			{
				ID:           backupID1,
				Status:       backup.Success,
				BaseBackupID: "base-1",
			},
		}
		fs.backend.On("AllBackups", mock.Anything).Return(backups, nil)

		resp, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, false)
		require.NoError(t, err)
		require.Len(t, *resp, 1)
		assert.Empty(t, (*resp)[0].IncrementalBaseBackupID)
	})

	t.Run("class-less backup uses wildcard authorization", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		backups := []*backup.DistributedBackupDescriptor{{
			ID: backupID1, Status: backup.Success,
			Nodes: map[string]*backup.NodeDescriptor{"node1": {Classes: nil}},
		}}
		fs.backend.On("AllBackups", mock.Anything).Return(backups, nil)

		resp, err := fs.scheduler().List(ctx, &models.Principal{Username: "test-user"}, backendName, defaultListOrdering, false)
		require.NoError(t, err)
		require.Len(t, *resp, 1)
		assert.Empty(t, (*resp)[0].Classes)
		calls := fs.auth.(*mocks.FakeAuthorizer).Calls()
		require.Len(t, calls, 2)
		assert.Equal(t, listWildcards, calls[0].Resources)
	})

	t.Run("EmptyList", func(t *testing.T) {
		authorizer := mocks.NewMockAuthorizer()
		fs := newFakeScheduler(nil)
		fs.auth = authorizer
		fs.backend.On("AllBackups", mock.Anything).Return([]*backup.DistributedBackupDescriptor{}, nil)

		resp, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, false)
		assert.Nil(t, err)
		assert.NotNil(t, resp)
		assert.Len(t, *resp, 0)
		assert.Empty(t, authorizer.Calls(),
			"an empty listing must not reach the authorizer: rbac rejects a filter carrying zero resources")
	})

	t.Run("AuthorizesTheWholeListingAtOnceForABlanketReader", func(t *testing.T) {
		authorizer := mocks.NewMockAuthorizer()
		fs := newFakeScheduler(nil)
		fs.auth = authorizer
		fs.backend.On("AllBackups", mock.Anything).Return([]*backup.DistributedBackupDescriptor{
			{
				ID:     backupID1,
				Status: backup.Success,
				Nodes:  map[string]*backup.NodeDescriptor{"node1": {Classes: []string{cls1, cls2}}},
			},
			{
				ID:     backupID2,
				Status: backup.Success,
				Nodes:  map[string]*backup.NodeDescriptor{"node1": {Classes: []string{cls1, cls2}}},
			},
		}, nil)

		resp, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, false)
		require.NoError(t, err)
		require.Len(t, *resp, 2)

		calls := authorizer.Calls()
		require.Len(t, calls, 2, "blanket backup READ covers the listing, so no collection is authorized on its own")
		for _, call := range calls {
			assert.Equal(t, authorization.READ, call.Verb)
			assert.Equal(t, listWildcards, call.Resources)
		}
		assert.Equal(t, mocks.MethodAuthorizeSilent, calls[0].Method,
			"the probe must not log a denial for callers who hold no blanket READ")
		assert.Equal(t, mocks.MethodAuthorize, calls[1].Method,
			"nothing else authorizes this endpoint, so the grant must reach the audit log")
	})

	t.Run("AuthorizesEachCollectionOnceForTheWholeListing", func(t *testing.T) {
		authorizer := mocks.NewMockAuthorizer()
		authorizer.Deny(authorization.Backups()...)
		fs := newFakeScheduler(nil)
		fs.auth = authorizer
		backups := []*backup.DistributedBackupDescriptor{
			{
				ID:     backupID1,
				Status: backup.Success,
				Nodes:  map[string]*backup.NodeDescriptor{"node1": {Classes: []string{cls1, cls2}}},
			},
			{
				ID:     backupID2,
				Status: backup.Success,
				Nodes:  map[string]*backup.NodeDescriptor{"node1": {Classes: []string{cls1, cls2}}},
			},
		}
		fs.backend.On("AllBackups", mock.Anything).Return(backups, nil)

		resp, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, false)
		require.NoError(t, err)
		require.Len(t, *resp, 2)

		calls := authorizer.Calls()
		require.Len(t, calls, 2, "the blanket probe, then one call covering the collections both backups name")
		assert.Equal(t, listWildcards, calls[0].Resources)
		assert.Equal(t, authorization.READ, calls[1].Verb)
		assert.ElementsMatch(t, append(authorization.Backups(cls1, cls2), wholeStores...), calls[1].Resources)
	})

	t.Run("AuthorizesEachCollectionOnceForADeniedCaller", func(t *testing.T) {
		authorizer := mocks.NewMockAuthorizer()
		authorizer.Deny(append(authorization.Backups(cls1, cls2), authorization.Backups()...)...)
		fs := newFakeScheduler(nil)
		fs.auth = authorizer
		backups := []*backup.DistributedBackupDescriptor{
			{
				ID:     backupID1,
				Status: backup.Success,
				Nodes:  map[string]*backup.NodeDescriptor{"node1": {Classes: []string{cls1, cls2}}},
			},
			{
				ID:     backupID2,
				Status: backup.Success,
				Nodes:  map[string]*backup.NodeDescriptor{"node1": {Classes: []string{cls1, cls2}}},
			},
		}
		fs.backend.On("AllBackups", mock.Anything).Return(backups, nil)

		resp, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, false)
		require.NoError(t, err)
		require.Len(t, *resp, 0)
		require.Len(t, authorizer.Calls(), 2, "a caller who may read nothing still costs the blanket probe and one filter")
	})

	t.Run("FiltersByReadPermission", func(t *testing.T) {
		var (
			withoutClasses = "backup-without-classes"
			withOneClass   = "backup-with-one-class"
			withTwoClasses = "backup-with-two-classes"
			timestamp      = time.Now()
		)
		tests := []struct {
			name    string
			denied  []string
			wantIDs []string
		}{
			{
				name:    "nothing denied lists every backup",
				wantIDs: []string{withTwoClasses, withOneClass, withoutClasses},
			},
			{
				// A caller denied cls2 holds no blanket READ either, so deny
				// both. The wildcard authorizes the backup naming no collection.
				name:    "one denied collection hides every backup naming it",
				denied:  append(authorization.Backups(cls2), authorization.Backups()...),
				wantIDs: []string{withOneClass},
			},
			{
				name:    "denying only the wildcard hides the backup naming no collection",
				denied:  authorization.Backups(),
				wantIDs: []string{withTwoClasses, withOneClass},
			},
			{
				name:    "denying everything lists nothing",
				denied:  append(authorization.Backups(cls1, cls2), authorization.Backups()...),
				wantIDs: []string{},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				authorizer := mocks.NewMockAuthorizer()
				authorizer.Deny(test.denied...)
				fs := newFakeScheduler(nil)
				fs.auth = authorizer
				backups := []*backup.DistributedBackupDescriptor{
					{
						ID:        withoutClasses,
						Status:    backup.Success,
						StartedAt: timestamp.Add(-3 * time.Minute),
					},
					{
						ID:        withOneClass,
						Status:    backup.Success,
						StartedAt: timestamp.Add(-2 * time.Minute),
						Nodes:     map[string]*backup.NodeDescriptor{"node1": {Classes: []string{cls1}}},
					},
					{
						ID:        withTwoClasses,
						Status:    backup.Success,
						StartedAt: timestamp.Add(-1 * time.Minute),
						Nodes:     map[string]*backup.NodeDescriptor{"node1": {Classes: []string{cls1, cls2}}},
					},
				}
				fs.backend.On("AllBackups", mock.Anything).Return(backups, nil)

				resp, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, false)
				require.NoError(t, err)
				gotIDs := make([]string, 0, len(*resp))
				for _, item := range *resp {
					gotIDs = append(gotIDs, item.ID)
				}
				assert.Equal(t, test.wantIDs, gotIDs)
			})
		}
	})

	t.Run("ForbiddenFilterListsNothing", func(t *testing.T) {
		authorizer := mocks.NewMockAuthorizer()
		authorizer.SetErr(authzerrors.NewForbidden(&models.Principal{}, authorization.READ, authorization.Backups(cls1)...))
		fs := newFakeScheduler(nil)
		fs.auth = authorizer
		fs.backend.On("AllBackups", mock.Anything).Return([]*backup.DistributedBackupDescriptor{
			{
				ID:     backupID1,
				Status: backup.Success,
				Nodes:  map[string]*backup.NodeDescriptor{"node1": {Classes: []string{cls1}}},
			},
		}, nil)

		resp, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, false)
		require.NoError(t, err)
		assert.Len(t, *resp, 0)
	})

	t.Run("AuthorizerErrorFailsTheListing", func(t *testing.T) {
		authorizer := mocks.NewMockAuthorizer()
		authorizer.SetErr(ErrAny)
		fs := newFakeScheduler(nil)
		fs.auth = authorizer
		fs.backend.On("AllBackups", mock.Anything).Return([]*backup.DistributedBackupDescriptor{
			{
				ID:     backupID1,
				Status: backup.Success,
				Nodes:  map[string]*backup.NodeDescriptor{"node1": {Classes: []string{cls1}}},
			},
		}, nil)

		_, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, false)
		require.ErrorIs(t, err, ErrAny)
	})

	t.Run("SortedList", func(t *testing.T) {
		timestamp := time.Now()

		fs := newFakeScheduler(nil)
		backups := []*backup.DistributedBackupDescriptor{
			{
				ID:                      "mock-backup-0",
				Status:                  backup.Success,
				PreCompressionSizeBytes: 100,
				StartedAt:               timestamp.Add(-5 * time.Minute),
			},
			{
				ID:                      "mock-backup-4",
				Status:                  backup.Started,
				PreCompressionSizeBytes: 10,
				StartedAt:               timestamp.Add(-1 * time.Minute),
			},
			{
				ID:                      "mock-backup-2",
				Status:                  backup.Failed,
				PreCompressionSizeBytes: 0,
				StartedAt:               timestamp.Add(-3 * time.Minute),
			},
			{
				ID:                      "mock-backup-1",
				Status:                  backup.Failed,
				PreCompressionSizeBytes: 0,
				StartedAt:               timestamp.Add(-4 * time.Minute),
			},
			{
				ID:                      "mock-backup-3",
				Status:                  backup.Success,
				PreCompressionSizeBytes: 120,
				StartedAt:               timestamp.Add(-2 * time.Minute),
			},
		}
		fs.backend.On("AllBackups", mock.Anything).Return(backups, nil)

		t.Run("return results sorted by default (desc)", func(t *testing.T) {
			resp, err := fs.scheduler().List(ctx, nil, backendName, defaultListOrdering, false)
			assert.Nil(t, err)
			assert.NotNil(t, resp)
			assert.Len(t, *resp, 5)

			expectedOrder := []string{
				"mock-backup-4",
				"mock-backup-3",
				"mock-backup-2",
				"mock-backup-1",
				"mock-backup-0",
			}

			for i, backup := range *resp {
				assert.Equal(t, expectedOrder[i], backup.ID, "backups are not in expected order")
			}
		})

		t.Run("return results sorted (asc)", func(t *testing.T) {
			resp, err := fs.scheduler().List(ctx, nil, backendName, func(s string) *string { return &s }("asc"), false)
			assert.Nil(t, err)
			assert.NotNil(t, resp)
			assert.Len(t, *resp, 5)

			expectedOrder := []string{
				"mock-backup-0",
				"mock-backup-1",
				"mock-backup-2",
				"mock-backup-3",
				"mock-backup-4",
			}

			for i, backup := range *resp {
				assert.Equal(t, expectedOrder[i], backup.ID, "backups are not in expected order")
			}
		})
	})
}

func TestSchedulerLogsOperationDuration(t *testing.T) {
	t.Parallel()
	const (
		backendName = "s3"
		backupID    = "backup-1"
		delay       = 50 * time.Millisecond
	)
	ctx := context.Background()

	tests := []struct {
		name   string
		action string
		// slowCall is the backend method the scheduler waits on, delayed so the
		// logged duration has something to cover.
		slowCall func(fs *fakeScheduler)
		invoke   func(s *Scheduler) error
	}{
		{
			name:   "list",
			action: "list_backup",
			slowCall: func(fs *fakeScheduler) {
				fs.backend.On("AllBackups", mock.Anything).
					Return([]*backup.DistributedBackupDescriptor{}, nil).
					Run(func(mock.Arguments) { time.Sleep(delay) })
			},
			invoke: func(s *Scheduler) error {
				_, err := s.List(ctx, nil, backendName, func(o string) *string { return &o }("desc"), false)
				return err
			},
		},
		{
			name:   "restoration status",
			action: "restoration_status",
			slowCall: func(fs *fakeScheduler) {
				fs.backend.On("GetObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
					Return(nil, ErrAny).
					Run(func(mock.Arguments) { time.Sleep(delay) })
			},
			invoke: func(s *Scheduler) error {
				_, err := s.RestorationStatus(ctx, nil, backendName, backupID, "", "")
				return err
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, hook := test.NewNullLogger()
			fs := newFakeScheduler(nil)
			fs.log = logger
			tc.slowCall(fs)

			tc.invoke(fs.scheduler())

			var took time.Duration
			for _, entry := range hook.AllEntries() {
				if entry.Data["action"] == tc.action {
					took, _ = entry.Data["took"].(time.Duration)
				}
			}
			require.GreaterOrEqual(t, took, delay,
				"took must measure the whole operation, not the instant it finished")
		})
	}
}

// TestSchedulerAuditLogOmitsUnrequestedClasses checks, against RBAC, that no
// audit entry names a class the caller neither asked for nor may use. A request
// left with no class writes one denial, for the wildcard its error names.
func TestSchedulerAuditLogOmitsUnrequestedClasses(t *testing.T) {
	t.Parallel()
	const (
		backendName = "s3"
		id          = "1234"
		hidden      = "Payroll"
	)
	var (
		ctx     = context.Background()
		alice   = &models.Principal{Username: "alice", UserType: models.UserTypeInputDb}
		order   = "desc"
		classes = []string{"Article", hidden}
	)
	// The descriptors skip users and roles so visibility here turns on
	// collections alone; identity visibility is TestSchedulerListPrincipals.
	backupOf := func(id string, classes ...string) *backup.DistributedBackupDescriptor {
		return &backup.DistributedBackupDescriptor{
			ID: id, Version: Version, ServerVersion: "1.23", Status: backup.Failed,
			Nodes:     map[string]*backup.NodeDescriptor{nodeName: {Classes: classes}},
			SkipUsers: true, SkipRoles: true,
		}
	}

	tests := []struct {
		name  string
		grant string // collections alice may manage backups of, none when empty
		call  func(t *testing.T, s *Scheduler, backend *fakeBackend)
		// wantLogged is text some entry holds, unchecked when empty. wantDenial
		// is text the only denial holds, and empty wants no denial.
		wantLogged string
		wantDenial string
	}{
		{
			name:  "backup with empty include",
			grant: "Art*",
			call: func(t *testing.T, s *Scheduler, _ *fakeBackend) {
				_, err := s.Backup(ctx, alice, &BackupRequest{Backend: backendName, ID: id})
				require.ErrorContains(t, err, ErrAny.Error())
			},
			wantLogged: "Collection: Article",
		},
		{
			name:  "backup with wildcard include",
			grant: "Art*",
			call: func(t *testing.T, s *Scheduler, _ *fakeBackend) {
				_, err := s.Backup(ctx, alice, &BackupRequest{Backend: backendName, ID: id, Include: []string{"Art*"}})
				require.ErrorContains(t, err, ErrAny.Error())
			},
			wantLogged: "Collection: Article",
		},
		{
			name: "backup with empty include and no permitted class",
			call: func(t *testing.T, s *Scheduler, _ *fakeBackend) {
				_, err := s.Backup(ctx, alice, &BackupRequest{Backend: backendName, ID: id})
				require.ErrorAs(t, err, &authzerrors.Forbidden{})
			},
			wantDenial: "Collection: *",
		},
		{
			name:  "backup naming a class alice may not back up",
			grant: "Art*",
			call: func(t *testing.T, s *Scheduler, _ *fakeBackend) {
				_, err := s.Backup(ctx, alice, &BackupRequest{Backend: backendName, ID: id, Include: []string{hidden}})
				require.ErrorAs(t, err, &authzerrors.Forbidden{})
			},
			wantDenial: "Collection: " + hidden,
		},
		{
			name:  "restore with empty include",
			grant: "Art*",
			call: func(t *testing.T, s *Scheduler, _ *fakeBackend) {
				_, err := s.Restore(ctx, alice, &BackupRequest{Backend: backendName, ID: id}, false)
				require.ErrorContains(t, err, string(backup.Failed))
			},
			wantLogged: "Collection: Article",
		},
		{
			name:  "restore with wildcard include",
			grant: "Art*",
			call: func(t *testing.T, s *Scheduler, _ *fakeBackend) {
				_, err := s.Restore(ctx, alice, &BackupRequest{Backend: backendName, ID: id, Include: []string{"Art*"}}, false)
				require.ErrorContains(t, err, string(backup.Failed))
			},
			wantLogged: "Collection: Article",
		},
		{
			name: "restore with empty include and no permitted class",
			call: func(t *testing.T, s *Scheduler, _ *fakeBackend) {
				_, err := s.Restore(ctx, alice, &BackupRequest{Backend: backendName, ID: id}, false)
				require.ErrorAs(t, err, &authzerrors.Forbidden{})
			},
			wantDenial: "Collection: *",
		},
		{
			name:  "list",
			grant: "Art*",
			call: func(t *testing.T, s *Scheduler, backend *fakeBackend) {
				// A backup with no class is visible only through the wildcard resource.
				backend.On("AllBackups", ctx).Return([]*backup.DistributedBackupDescriptor{
					backupOf("article", "Article"), backupOf("payroll", hidden), backupOf("mixed", "Article", hidden), backupOf("none"),
				}, nil)
				resp, err := s.List(ctx, alice, backendName, &order, false)
				require.NoError(t, err)
				require.Len(t, *resp, 1)
				assert.Equal(t, "article", (*resp)[0].ID)
			},
			wantLogged: "Collection: Article",
		},
		{
			name:  "list with no backup",
			grant: "Art*",
			call: func(t *testing.T, s *Scheduler, backend *fakeBackend) {
				backend.On("AllBackups", ctx).Return([]*backup.DistributedBackupDescriptor{}, nil)
				resp, err := s.List(ctx, alice, backendName, &order, false)
				require.NoError(t, err)
				assert.Empty(t, *resp)
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, hook := test.NewNullLogger()
			m, err := rbac.New(t.TempDir(), rbacconf.Config{Enabled: true}, config.Authentication{}, false, nil, logger, logger)
			require.NoError(t, err)
			if tc.grant != "" {
				role, action := "backup-articles", authorization.ManageBackups
				policies, err := conv.RolesToPolicies(&models.Role{Name: &role, Permissions: []*models.Permission{
					{Action: &action, Backups: &models.PermissionBackups{Collection: &tc.grant}},
				}})
				require.NoError(t, err)
				require.NoError(t, m.CreateRolesPermissions(policies))
				require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId(alice.Username, authentication.AuthTypeDb), []string{role}))
			}

			fs := newFakeScheduler(nil)
			fs.auth = m
			fs.selector.On("ListClasses", ctx).Return(classes)
			// Backupable fails, which stops a backup once its classes are chosen.
			fs.selector.On("Backupable", ctx, []string{"Article"}).Return(ErrAny)
			fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(*backupOf(id, classes...)), nil)
			fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/backups/" + id)
			tc.call(t, fs.scheduler(), fs.backend)

			var logged, denials []string
			for _, e := range hook.AllEntries() {
				line, err := e.String()
				require.NoError(t, err)
				logged = append(logged, line)
				if e.Message == "authorization denied" {
					denials = append(denials, line)
				}
			}
			if tc.wantDenial == "" {
				assert.Empty(t, denials)
			} else {
				require.Len(t, denials, 1)
				assert.Contains(t, denials[0], tc.wantDenial)
			}
			if tc.wantLogged != "" {
				assert.Contains(t, strings.Join(logged, "\n"), tc.wantLogged)
			}
			if !strings.Contains(tc.wantDenial, hidden) {
				assert.NotContains(t, strings.Join(logged, "\n"), hidden)
			}
		})
	}
}

// TestSchedulerReadBackupsAction pins that read_backups lists backups and reads
// their status, but cannot create, restore or cancel one.
func TestSchedulerReadBackupsAction(t *testing.T) {
	t.Parallel()
	const (
		backendName = "s3"
		id          = "1234"
	)
	var (
		ctx     = context.Background()
		alice   = &models.Principal{Username: "alice", UserType: models.UserTypeInputDb}
		order   = "desc"
		classes = []string{"Article", "Payroll"}
		all     = "*"
	)
	// The descriptors skip users and roles so the subtests turn on the action's
	// verb alone; identity visibility is TestSchedulerListPrincipals.
	backupOf := func(id string, classes ...string) *backup.DistributedBackupDescriptor {
		return &backup.DistributedBackupDescriptor{
			ID: id, Version: Version, ServerVersion: "1.23", Status: backup.Success,
			Nodes:     map[string]*backup.NodeDescriptor{nodeName: {Classes: classes}},
			SkipUsers: true, SkipRoles: true,
		}
	}

	setup := func(t *testing.T) (*Scheduler, *fakeBackend) {
		logger, _ := test.NewNullLogger()
		m, err := rbac.New(t.TempDir(), rbacconf.Config{Enabled: true}, config.Authentication{}, false, nil, logger, logger)
		require.NoError(t, err)
		role, action := "backup-reader", authorization.ReadBackups
		policies, err := conv.RolesToPolicies(&models.Role{Name: &role, Permissions: []*models.Permission{
			{Action: &action, Backups: &models.PermissionBackups{Collection: &all}},
		}})
		require.NoError(t, err)
		require.NoError(t, m.CreateRolesPermissions(policies))
		require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId(alice.Username, authentication.AuthTypeDb), []string{role}))

		fs := newFakeScheduler(nil)
		fs.auth = m
		fs.selector.On("ListClasses", ctx).Return(classes).Maybe()
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(*backupOf(id, classes...)), nil).Maybe()
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/backups/" + id).Maybe()
		return fs.scheduler(), fs.backend
	}

	t.Run("list", func(t *testing.T) {
		s, backend := setup(t)
		backend.On("AllBackups", ctx).Return([]*backup.DistributedBackupDescriptor{
			backupOf("article", "Article"), backupOf("payroll", "Payroll"),
		}, nil)
		resp, err := s.List(ctx, alice, backendName, &order, false)
		require.NoError(t, err)
		assert.Len(t, *resp, 2)
	})

	t.Run("backup status", func(t *testing.T) {
		s, _ := setup(t)
		_, err := s.BackupStatus(ctx, alice, backendName, id, "", "")
		assert.False(t, errors.As(err, &authzerrors.Forbidden{}), "status must not be forbidden: %v", err)
	})

	t.Run("create is forbidden", func(t *testing.T) {
		s, _ := setup(t)
		_, err := s.Backup(ctx, alice, &BackupRequest{Backend: backendName, ID: id})
		require.ErrorAs(t, err, &authzerrors.Forbidden{})
	})

	t.Run("restore is forbidden", func(t *testing.T) {
		s, _ := setup(t)
		_, err := s.Restore(ctx, alice, &BackupRequest{Backend: backendName, ID: id}, false)
		require.ErrorAs(t, err, &authzerrors.Forbidden{})
	})

	t.Run("cancel is forbidden", func(t *testing.T) {
		s, _ := setup(t)
		err := s.Cancel(ctx, alice, backendName, id, "", "")
		require.ErrorAs(t, err, &authzerrors.Forbidden{})
	})
}

type fakeScheduler struct {
	selector     fakeSelector
	userLister   fakeUserLister
	roleLister   fakeRoleLister
	client       fakeClient
	schema       fakeSchemaManger
	backend      *fakeBackend
	backendErr   error
	auth         authorization.Authorizer
	nodeResolver NodeResolver
	log          logrus.FieldLogger
	// staticAPIKeyUsers is what the cluster configures in
	// AUTHENTICATION_APIKEY_USERS.
	staticAPIKeyUsers []string
	// nilListers builds the scheduler with genuinely nil UserLister and
	// RoleLister interfaces, the shape of a cluster with dynamic users and RBAC
	// turned off.
	nilListers    bool
	rolesAndUsers rolesAndUsersRestorer
	namespaces    namespaces.Exister
	dedupeMode    DedupeModeFunc
	dedupePlanner DedupePlanner
}

// fakeUserLister is a static UserLister for scheduler tests.
type fakeUserLister struct {
	users []string
}

func (f *fakeUserLister) ListAllUsers() []string { return f.users }

// fakeRoleLister is a static RoleLister for scheduler tests. carried records the
// ids of each BuiltInAssignments call, and oidcCarried the namespaces of each
// OIDCBuiltInAssignments call. snapshot and snapshotErr are what Snapshot returns.
// When refreshed is non-nil, the second and later Snapshot calls return it in
// place of snapshot.
type fakeRoleLister struct {
	roles           []string
	err             error
	assignments     []byte
	carried         [][]string
	oidcAssignments []byte
	oidcCarried     [][]string
	snapshot        []byte
	snapshotErr     error
	refreshed       []byte

	mu            sync.Mutex
	snapshotReads int
}

func (f *fakeRoleLister) ListAllRoles() ([]string, error) { return f.roles, f.err }

func (f *fakeRoleLister) BuiltInAssignments(userIDs ...string) ([]byte, error) {
	f.carried = append(f.carried, userIDs)
	return f.assignments, nil
}

func (f *fakeRoleLister) OIDCBuiltInAssignments(namespaces ...string) ([]byte, error) {
	f.oidcCarried = append(f.oidcCarried, namespaces)
	return f.oidcAssignments, nil
}

func (f *fakeRoleLister) Snapshot(...string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snapshotReads++
	if f.snapshotReads > 1 && f.refreshed != nil {
		return f.refreshed, f.snapshotErr
	}
	return f.snapshot, f.snapshotErr
}

func newFakeScheduler(resolver NodeResolver) *fakeScheduler {
	fc := fakeScheduler{}
	fc.backend = newFakeBackend()
	fc.backendErr = nil
	logger, _ := test.NewNullLogger()
	fc.auth = mocks.NewMockAuthorizer()
	fc.log = logger
	if resolver == nil {
		fc.nodeResolver = &fakeNodeResolver{}
	} else {
		fc.nodeResolver = resolver
	}
	return &fc
}

func (f *fakeScheduler) scheduler() *Scheduler {
	provider := &fakeBackupBackendProvider{f.backend, f.backendErr}
	var userLister UserLister
	var roleLister RoleLister
	if !f.nilListers {
		userLister, roleLister = &f.userLister, &f.roleLister
	}
	c := NewScheduler(f.auth, &f.client, &f.selector, f.dedupeMode, f.dedupePlanner, userLister, roleLister, provider,
		f.nodeResolver, &f.schema, f.staticAPIKeyUsers, f.rolesAndUsers, f.namespaces, f.log)
	c.backupper.timeoutNextRound = time.Millisecond * 200
	c.restorer.timeoutNextRound = time.Millisecond * 200
	return c
}

var (
	// wholeStores is what a descriptor that skips neither subsystem and names
	// no IDs requires: its users and roles snapshots hold the whole stores.
	wholeStores = []string{"backups/users/*", "backups/roles/*"}
	// listWildcards is the blanket READ a listing probes for first.
	listWildcards = []string{"backups/collections/*", "backups/users/*", "backups/roles/*"}
)

// roleRows decodes an RBAC snapshot blob into its policy and grouping-policy rows.
func roleRows(t *testing.T, blob []byte) (policies, grouping [][]string) {
	t.Helper()
	var s struct {
		Policies [][]string `json:"roles_policies"`
		Grouping [][]string `json:"grouping_policies"`
	}
	require.NoError(t, json.Unmarshal(blob, &s))
	return s.Policies, s.Grouping
}

// TestRestoreDynamicUserAssignmentsGate checks that Restore replaces the backup's
// dynamic-user role assignments with the target's exactly when no backup users
// apply. The backup and target share no dynamic-user row, so the applied roles
// show whether the replace ran. The replace also drops the carried db:dave row,
// which shows it runs after the carried assignments are merged in.
//
// The target loses db:erin between the request and the dispatch. The replace
// adds db:erin, so its absence from the applied roles shows the refresh ran at
// dispatch. When the backup users apply, the applied roles keep db:alice and
// db:dave. The refreshed target lacks both, so their presence shows no refresh
// ran in that case.
func TestRestoreDynamicUserAssignmentsGate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const (
		backupID = "dynamic-user-gate"
		node     = "Node-A"
	)
	backupRoles := []byte(`{"version":1,"roles_policies":[["role:editor","*","R","*"]],"grouping_policies":[["db:alice","role:editor"],["oidc:carol","role:editor"]]}`)
	carried := []byte(`{"version":1,"grouping_policies":[["db:dave","role:admin"]]}`)
	target := []byte(`{"version":1,"roles_policies":[["role:editor","*","R","*"]],"grouping_policies":[["db:bob","role:editor"],["db:erin","role:editor"]]}`)
	refreshedTarget := []byte(`{"version":1,"roles_policies":[["role:editor","*","R","*"]],"grouping_policies":[["db:bob","role:editor"]]}`)
	policies := [][]string{{"role:editor", "*", "R", "*"}}
	replaced := [][]string{{"oidc:carol", "role:editor"}, {"db:bob", "role:editor"}}
	kept := [][]string{{"db:alice", "role:editor"}, {"oidc:carol", "role:editor"}, {"db:dave", "role:admin"}}
	userBlob := []byte(`{"Version":0,"Data":{"Users":{"alice":{"Id":"alice"}}}}`)

	// Restores that pass the request-time checks succeed.
	setup := func(t *testing.T, withUsers bool) (*fakeScheduler, *recordingRolesAndUsersRestorer) {
		t.Helper()
		meta := backup.DistributedBackupDescriptor{
			ID: backupID, StartedAt: time.Now().UTC(), Version: Version,
			ServerVersion: "1.23", Status: backup.Success, Leader: node,
			Nodes:                  map[string]*backup.NodeDescriptor{node: {Classes: []string{"Movies"}}},
			BuiltInRoleAssignments: carried,
		}
		nodeDesc := backup.BackupDescriptor{
			ID: backupID, Status: backup.Success,
			Classes:     []backup.ClassDescriptor{{Name: "Movies"}},
			RbacBackups: backupRoles,
		}
		if withUsers {
			nodeDesc.UserBackups = userBlob
		}
		nodeMeta, err := json.Marshal(nodeDesc)
		require.NoError(t, err)

		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		fs.roleLister.snapshot = target
		fs.roleLister.refreshed = refreshedTarget
		rec := &recordingRolesAndUsersRestorer{}
		fs.rolesAndUsers = rec
		fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{}).Maybe()
		fs.backend.On("GetObject", ctx, backupID+"/"+node, BackupFile).Return(nodeMeta, nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		fs.backend.On("PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.Anything).Return(nil).Maybe()
		fs.client.On("CanCommit", mock.Anything, mock.Anything, mock.Anything).
			Return(&CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: maxBooking(false)}, nil).Maybe()
		fs.client.On("Commit", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		fs.client.On("Status", mock.Anything, mock.Anything, mock.Anything).
			Return(&StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}, nil).Maybe()
		return fs, rec
	}
	restoreReq := func(usersOption string) *BackupRequest {
		return &BackupRequest{
			ID: backupID, Backend: "gcs", Include: []string{"Movies"},
			UserRestoreOption: usersOption, RbacRestoreOption: models.RestoreConfigRolesOptionsAll,
		}
	}

	tests := []struct {
		name          string
		usersOption   string
		withUsers     bool
		nilUserLister bool
		wantGrouping  [][]string
	}{
		{
			name:         "usersOptions=noRestore replaces the assignments",
			usersOption:  models.RestoreConfigUsersOptionsNoRestore,
			withUsers:    true,
			wantGrouping: replaced,
		},
		{
			name:          "dynamic users disabled on the target replaces the assignments",
			usersOption:   models.RestoreConfigUsersOptionsAll,
			withUsers:     true,
			nilUserLister: true,
			wantGrouping:  replaced,
		},
		{
			name:         "a backup without a user snapshot replaces the assignments",
			usersOption:  models.RestoreConfigUsersOptionsAll,
			wantGrouping: replaced,
		},
		{
			name:         "users that apply keep the backup's assignments",
			usersOption:  models.RestoreConfigUsersOptionsAll,
			withUsers:    true,
			wantGrouping: kept,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs, rec := setup(t, tt.withUsers)
			s := fs.scheduler()
			if tt.nilUserLister {
				s.userLister = nil
			}

			_, err := s.Restore(ctx, nil, restoreReq(tt.usersOption), false)
			require.NoError(t, err)
			require.Eventually(t, func() bool { return s.restorer.lastOp.get().Status == "" },
				10*time.Second, 10*time.Millisecond, "restore did not finish")

			calls := rec.recorded()
			require.Len(t, calls, 1)
			gotPolicies, gotGrouping := roleRows(t, calls[0].roles)
			assert.ElementsMatch(t, policies, gotPolicies)
			assert.ElementsMatch(t, tt.wantGrouping, gotGrouping)
		})
	}

	t.Run("a target read error is returned unchanged", func(t *testing.T) {
		fs, _ := setup(t, false)
		readErr := errors.New("read failed")
		fs.roleLister.snapshotErr = readErr
		_, err := fs.scheduler().Restore(ctx, nil, restoreReq(models.RestoreConfigUsersOptionsAll), false)
		assert.Equal(t, readErr, err)
		fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("an undecodable target is unprocessable", func(t *testing.T) {
		fs, _ := setup(t, false)
		fs.roleLister.snapshot = []byte(`not json`)
		_, err := fs.scheduler().Restore(ctx, nil, restoreReq(models.RestoreConfigUsersOptionsAll), false)
		require.Error(t, err)
		assert.IsType(t, backup.ErrUnprocessable{}, err)
		fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
	})
}

func marshalCoordinatorMeta(m backup.DistributedBackupDescriptor) []byte {
	bytes, _ := json.MarshalIndent(m, "", "")
	return bytes
}

func TestFirstDuplicate(t *testing.T) {
	tests := []struct {
		in   []string
		want string
	}{
		{},
		{[]string{"1"}, ""},
		{[]string{"1", "1"}, "1"},
		{[]string{"1", "2", "2", "1"}, "2"},
		{[]string{"1", "2", "3", "1"}, "1"},
	}
	for _, test := range tests {
		got := findDuplicate(test.in)
		if got != test.want {
			t.Errorf("firstDuplicate(%v) want=%s got=%s", test.in, test.want, got)
		}
	}
}

func TestCancellingBackup(t *testing.T) {
	var (
		ctx           = context.Background()
		backendName   = "s3"
		backupID      = "abc"
		fakeScheduler = newFakeScheduler(nil)
		scheduler     = fakeScheduler.scheduler()
	)

	t.Run("ValidateEmptyID-Cancellation", func(t *testing.T) {
		assert.NotNil(t, scheduler.Cancel(ctx, nil, backendName, "", "", ""))
	})

	t.Run("ValidateID", func(t *testing.T) {
		assert.NotNil(t, scheduler.Cancel(ctx, nil, backendName, "A*:", "", ""))
	})

	t.Run("CancellingSucceeded", func(t *testing.T) {
		fakeScheduler := newFakeScheduler(nil)
		ds := backup.BackupDescriptor{
			Status: backup.Success,
		}
		b, err := json.Marshal(ds)
		assert.Nil(t, err)

		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalBackupFile).Return(b, nil)
		fakeScheduler.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)

		err = fakeScheduler.scheduler().Cancel(ctx, nil, backendName, "abc", "", "")
		assert.NotNil(t, err)
		assert.Equal(t, fmt.Sprintf("backup %q already succeeded", backupID), err.Error())
		fakeScheduler.backend.AssertExpectations(t)
	})

	t.Run("PartialMetaRetriesAndScopesAuthz", func(t *testing.T) {
		fakeScheduler := newFakeScheduler(nil)
		ds := backup.DistributedBackupDescriptor{
			Status: backup.Cancelled,
			Nodes:  map[string]*backup.NodeDescriptor{"node1": {Classes: []string{"Class1"}}},
		}
		b, err := json.Marshal(ds)
		assert.NoError(t, err)

		// First read races an in-progress meta write and returns a partial file;
		// the retry resolves the real meta so authz is scoped to the backup's
		// classes instead of a wildcard DELETE that a scoped caller would fail.
		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalBackupFile).Return([]byte("{"), nil).Once()
		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalBackupFile).Return(b, nil)
		// The partial GlobalBackupFile read makes coordStore.Meta probe for single-node
		// metadata; deny it so the json.SyntaxError surfaces and the read is retried.
		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, BackupFile).Return(nil, backup.ErrNotFound{})
		fakeScheduler.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)

		err = fakeScheduler.scheduler().Cancel(ctx, nil, backendName, backupID, "", "")
		assert.NoError(t, err)

		calls := fakeScheduler.auth.(*mocks.FakeAuthorizer).Calls()
		assert.Len(t, calls, 2)
		assert.Equal(t, authorization.DELETE, calls[0].Verb)
		assert.Equal(t, authorization.Backups("Class1"), calls[0].Resources)
		assert.Equal(t, authorization.DELETE, calls[1].Verb)
		assert.Equal(t, wholeStores, calls[1].Resources)
		fakeScheduler.backend.AssertExpectations(t)
	})

	t.Run("class-less metadata uses wildcard authorization", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		ds := backup.DistributedBackupDescriptor{
			ID: backupID, Status: backup.Cancelled,
			Nodes: map[string]*backup.NodeDescriptor{"node1": {Classes: nil}},
		}
		fs.backend.On("GetObject", mock.Anything, backupID, GlobalBackupFile).Return(marshalCoordinatorMeta(ds), nil)
		fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)

		err := fs.scheduler().Cancel(ctx, &models.Principal{Username: "test-user"}, backendName, backupID, "", "")
		require.NoError(t, err)
		calls := fs.auth.(*mocks.FakeAuthorizer).Calls()
		require.Len(t, calls, 2)
		assert.Equal(t, authorization.Backups(), calls[0].Resources)
		assert.Equal(t, wholeStores, calls[1].Resources)
	})
}

func TestWildcardExpansion(t *testing.T) {
	t.Parallel()

	t.Run("MatchesWildcard", func(t *testing.T) {
		tests := []struct {
			pattern   string
			className string
			expected  bool
		}{
			{"data-202212*", "data-20221223", true},
			{"data-202212*", "data-20221122", false},
			{"data-*", "data-20221223", true},
			{"*-December", "Backup-December", true},
			{"Class?", "ClassA", true},
			{"Class?", "ClassAB", false},
			{"ExactMatch", "ExactMatch", true},
			{"ExactMatch", "NotMatch", false},
		}
		for _, tc := range tests {
			got := matchesWildcard(tc.pattern, tc.className)
			assert.Equal(t, tc.expected, got, "pattern=%s class=%s", tc.pattern, tc.className)
		}
	})

	t.Run("ExpandWildcards", func(t *testing.T) {
		candidates := []string{
			"data-20221122",
			"data-20221223",
			"data-20221224",
			"data-20221225",
			"Article",
			"Blog",
		}

		tests := []struct {
			patterns []string
			expected []string
		}{
			// Empty patterns returns empty
			{[]string{}, []string{}},
			// Exact match, no wildcards
			{[]string{"Article"}, []string{"Article"}},
			// Wildcard matching December dates
			{[]string{"data-202212*"}, []string{"data-20221223", "data-20221224", "data-20221225"}},
			// Wildcard matching all data classes
			{[]string{"data-*"}, []string{"data-20221122", "data-20221223", "data-20221224", "data-20221225"}},
			// Mixed: exact and wildcard
			{[]string{"Article", "data-202212*"}, []string{"Article", "data-20221223", "data-20221224", "data-20221225"}},
			// Pattern that matches nothing (stays as-is for non-wildcard)
			{[]string{"NonExistent"}, []string{"NonExistent"}},
			// Wildcard that matches nothing returns empty for that pattern
			{[]string{"nothing-*"}, []string{}},
		}
		for _, tc := range tests {
			got := expandWildcards(tc.patterns, candidates)
			assert.ElementsMatch(t, tc.expected, got, "patterns=%v", tc.patterns)
		}
	})
}

func TestCancellingRestore(t *testing.T) {
	var (
		ctx           = context.Background()
		backendName   = "s3"
		backupID      = "abc"
		fakeScheduler = newFakeScheduler(nil)
		scheduler     = fakeScheduler.scheduler()
	)

	t.Run("ValidateEmptyID-Cancellation", func(t *testing.T) {
		assert.NotNil(t, scheduler.CancelRestore(ctx, nil, backendName, "", "", ""))
	})

	t.Run("ValidateID", func(t *testing.T) {
		assert.NotNil(t, scheduler.CancelRestore(ctx, nil, backendName, "A*:", "", ""))
	})

	t.Run("CancellingSucceeded", func(t *testing.T) {
		fakeScheduler := newFakeScheduler(nil)
		ds := backup.DistributedBackupDescriptor{
			Status: backup.Success,
		}
		b, err := json.Marshal(ds)
		assert.Nil(t, err)

		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(b, nil)
		fakeScheduler.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)

		err = fakeScheduler.scheduler().CancelRestore(ctx, nil, backendName, backupID, "", "")
		assert.NotNil(t, err)
		assert.Equal(t, fmt.Sprintf("restore %q already succeeded", backupID), err.Error())
		fakeScheduler.backend.AssertExpectations(t)
	})

	t.Run("CancellingAlreadyCancelled", func(t *testing.T) {
		fakeScheduler := newFakeScheduler(nil)
		ds := backup.DistributedBackupDescriptor{
			Status: backup.Cancelled,
		}
		b, err := json.Marshal(ds)
		assert.Nil(t, err)

		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(b, nil)
		fakeScheduler.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)

		err = fakeScheduler.scheduler().CancelRestore(ctx, nil, backendName, backupID, "", "")
		assert.Nil(t, err) // Should return nil for already cancelled
		fakeScheduler.backend.AssertExpectations(t)
	})

	t.Run("class-less metadata uses wildcard authorization", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		ds := backup.DistributedBackupDescriptor{
			ID: backupID, Status: backup.Cancelled,
			Nodes: map[string]*backup.NodeDescriptor{"node1": {Classes: nil}},
		}
		fs.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(marshalCoordinatorMeta(ds), nil)
		fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)

		err := fs.scheduler().CancelRestore(ctx, &models.Principal{Username: "test-user"}, backendName, backupID, "", "")
		require.NoError(t, err)
		calls := fs.auth.(*mocks.FakeAuthorizer).Calls()
		require.Len(t, calls, 2)
		assert.Equal(t, authorization.Backups(), calls[0].Resources)
		assert.Equal(t, wholeStores, calls[1].Resources)
	})

	t.Run("CancellingFinalizing", func(t *testing.T) {
		fakeScheduler := newFakeScheduler(nil)
		ds := backup.DistributedBackupDescriptor{
			Status: backup.Finalizing,
		}
		b, err := json.Marshal(ds)
		assert.Nil(t, err)

		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(b, nil)
		fakeScheduler.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)

		err = fakeScheduler.scheduler().CancelRestore(ctx, nil, backendName, backupID, "", "")
		assert.NotNil(t, err)
		assert.Equal(t, fmt.Sprintf("restore %q is applying schema changes and cannot be cancelled", backupID), err.Error())
		fakeScheduler.backend.AssertExpectations(t)
	})

	t.Run("CancellingInProgress", func(t *testing.T) {
		fakeScheduler := newFakeScheduler(newFakeNodeResolver([]string{"node1"}))
		ds := backup.DistributedBackupDescriptor{
			Status: backup.Transferring,
			ID:     backupID,
			Nodes: map[string]*backup.NodeDescriptor{
				"node1": {Classes: []string{"Class1"}},
			},
		}
		b, err := json.Marshal(ds)
		assert.Nil(t, err)

		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(b, nil)
		fakeScheduler.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
		fakeScheduler.selector.On("ListClasses", ctx).Return([]string{"Class1"})
		fakeScheduler.selector.On("Shards", ctx, "Class1").Return([]string{"node1"}, nil)
		fakeScheduler.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Return(nil)
		fakeScheduler.backend.On("PutObject", mock.Anything, backupID, GlobalRestoreFile, mock.Anything).Return(nil)

		err = fakeScheduler.scheduler().CancelRestore(ctx, nil, backendName, backupID, "", "")
		assert.Nil(t, err)
		fakeScheduler.backend.AssertExpectations(t)
	})

	t.Run("CancellingAlreadyInCancellingState", func(t *testing.T) {
		// When status is already CANCELLING, another coordinator is handling it - return early
		fakeScheduler := newFakeScheduler(nil)
		ds := backup.DistributedBackupDescriptor{
			Status: backup.Cancelling,
			ID:     backupID,
		}
		b, err := json.Marshal(ds)
		assert.Nil(t, err)

		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(b, nil)
		fakeScheduler.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)

		err = fakeScheduler.scheduler().CancelRestore(ctx, nil, backendName, backupID, "", "")
		assert.Nil(t, err) // Should return nil - another coordinator is handling
		fakeScheduler.backend.AssertExpectations(t)
		// Verify no PutObject was called - we should NOT try to write when already CANCELLING
		fakeScheduler.backend.AssertNotCalled(t, "PutObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("CancellingWritesCANCELLINGFirst", func(t *testing.T) {
		// Verify that CancelRestore writes CANCELLING status before proceeding
		fakeScheduler := newFakeScheduler(newFakeNodeResolver([]string{"node1"}))
		ds := backup.DistributedBackupDescriptor{
			Status: backup.Transferring,
			ID:     backupID,
			Nodes: map[string]*backup.NodeDescriptor{
				"node1": {Classes: []string{"Class1"}},
			},
		}
		b, err := json.Marshal(ds)
		assert.Nil(t, err)

		var putObjectCalls []backup.Status
		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(b, nil)
		fakeScheduler.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
		fakeScheduler.selector.On("ListClasses", ctx).Return([]string{"Class1"})
		fakeScheduler.selector.On("Shards", ctx, "Class1").Return([]string{"node1"}, nil)
		fakeScheduler.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Return(nil)
		fakeScheduler.backend.On("PutObject", mock.Anything, backupID, GlobalRestoreFile, mock.Anything).Run(func(args mock.Arguments) {
			data := args.Get(3).([]byte)
			var desc backup.DistributedBackupDescriptor
			json.Unmarshal(data, &desc)
			putObjectCalls = append(putObjectCalls, desc.Status)
		}).Return(nil)

		err = fakeScheduler.scheduler().CancelRestore(ctx, nil, backendName, backupID, "", "")
		assert.Nil(t, err)
		// Verify CANCELLING was written first, then CANCELLED
		assert.Len(t, putObjectCalls, 2)
		assert.Equal(t, backup.Cancelling, putObjectCalls[0], "First write should be CANCELLING")
		assert.Equal(t, backup.Cancelled, putObjectCalls[1], "Second write should be CANCELLED")
	})

	t.Run("CancellingPutMetaFailsExitsEarly", func(t *testing.T) {
		// When PutMeta fails to write CANCELLING (e.g., storage contention),
		// we should exit early without calling Abort - another coordinator may be handling it
		fakeScheduler := newFakeScheduler(newFakeNodeResolver([]string{"node1"}))
		ds := backup.DistributedBackupDescriptor{
			Status: backup.Transferring,
			ID:     backupID,
			Nodes: map[string]*backup.NodeDescriptor{
				"node1": {Classes: []string{"Class1"}},
			},
		}
		b, _ := json.Marshal(ds)

		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(b, nil)
		fakeScheduler.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
		// PutObject fails - simulating storage contention or another coordinator winning
		fakeScheduler.backend.On("PutObject", mock.Anything, backupID, GlobalRestoreFile, mock.Anything).Return(fmt.Errorf("storage write failed")).Once()

		err := fakeScheduler.scheduler().CancelRestore(ctx, nil, backendName, backupID, "", "")
		assert.Nil(t, err) // Should return nil - let another coordinator handle it
		// Should NOT call Abort since we couldn't claim cancellation
		fakeScheduler.client.AssertNotCalled(t, "Abort", mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("PartialMetaRetriesAndScopesAuthz", func(t *testing.T) {
		fakeScheduler := newFakeScheduler(nil)
		ds := backup.DistributedBackupDescriptor{
			Status: backup.Cancelled,
			Nodes:  map[string]*backup.NodeDescriptor{"node1": {Classes: []string{"Class1"}}},
		}
		b, err := json.Marshal(ds)
		assert.NoError(t, err)

		// First read races an in-progress meta write and returns a partial file;
		// the retry resolves the real meta so authz is scoped to the backup's
		// classes instead of a wildcard DELETE that a scoped caller would fail.
		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return([]byte("{"), nil).Once()
		fakeScheduler.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(b, nil)
		fakeScheduler.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)

		err = fakeScheduler.scheduler().CancelRestore(ctx, nil, backendName, backupID, "", "")
		assert.NoError(t, err)

		calls := fakeScheduler.auth.(*mocks.FakeAuthorizer).Calls()
		assert.Len(t, calls, 2)
		assert.Equal(t, authorization.DELETE, calls[0].Verb)
		assert.Equal(t, authorization.Backups("Class1"), calls[0].Resources)
		assert.Equal(t, authorization.DELETE, calls[1].Verb)
		assert.Equal(t, wholeStores, calls[1].Resources)
		fakeScheduler.backend.AssertExpectations(t)
	})
}

// resolveUserSelectors is the pure core of includeUsers resolution: it must
// behave like the class include-list (dedup + wildcard expansion), reject an
// exact selector that names nothing, and let a missed wildcard through empty.
func TestResolveUserSelectors(t *testing.T) {
	t.Parallel()

	// stored ids are the qualified "namespace:userId" form; "dave" is a
	// pre-namespace unqualified user.
	allUsers := []string{"ns1:alice", "ns1:bob", "ns2:carol", "dave"}

	tests := []struct {
		name        string
		include     []string
		want        []string
		wantErrPart string
	}{
		{
			name:    "exact match",
			include: []string{"ns1:alice"},
			want:    []string{"ns1:alice"},
		},
		{
			name:    "namespace wildcard",
			include: []string{"ns1:*"},
			want:    []string{"ns1:alice", "ns1:bob"},
		},
		{
			name:    "question-mark wildcard",
			include: []string{"dav?"},
			want:    []string{"dave"},
		},
		{
			name:    "bare star matches every user",
			include: []string{"*"},
			want:    []string{"ns1:alice", "ns1:bob", "ns2:carol", "dave"},
		},
		{
			name:    "exact selector plus wildcard, deduplicated",
			include: []string{"ns2:carol", "ns2:*"},
			want:    []string{"ns2:carol"},
		},
		{
			name:        "duplicate selector",
			include:     []string{"ns1:*", "ns1:*"},
			wantErrPart: "duplicate",
		},
		{
			name:        "exact selector for a missing user",
			include:     []string{"ns1:zoe"},
			wantErrPart: `user "ns1:zoe" in 'includeUsers' does not exist`,
		},
		{
			name:    "wildcard matches nothing",
			include: []string{"ns9:*"},
			want:    []string{},
		},
		{
			name:    "missed wildcard beside a live user",
			include: []string{"ns9:*", "dave"},
			want:    []string{"dave"},
		},
		{
			name:        "missed wildcard beside a missing user",
			include:     []string{"ns9:*", "ns1:zoe"},
			wantErrPart: `user "ns1:zoe" in 'includeUsers' does not exist`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveUserSelectors(tt.include, allUsers)
			if tt.wantErrPart != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErrPart)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.want, got)
		})
	}
}

// resolveUsers wraps resolveUserSelectors with the empty-input and
// users-disabled handling that callers depend on.
func TestResolveUsers(t *testing.T) {
	t.Parallel()

	t.Run("absent includeUsers yields no users", func(t *testing.T) {
		s := &Scheduler{} // no userLister: must not be consulted at all
		users, err := s.resolveUsers(context.Background(), nil, nil)
		require.NoError(t, err)
		assert.Nil(t, users)
	})

	t.Run("empty includeUsers needs no user backend", func(t *testing.T) {
		users, err := (&Scheduler{}).resolveUsers(context.Background(), nil, []string{})
		require.NoError(t, err)
		assert.Equal(t, []string{}, users)
	})

	t.Run("includeUsers without a user lister is rejected", func(t *testing.T) {
		s := &Scheduler{authorizer: mocks.NewMockAuthorizer()} // userLister nil => dynamic DB users disabled
		users, err := s.resolveUsers(context.Background(), nil, []string{"ns1:*"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "dynamic DB users are not enabled")
		assert.Nil(t, users)
	})

	t.Run("resolves against the user lister", func(t *testing.T) {
		s := &Scheduler{
			userLister: &fakeUserLister{users: []string{"ns1:alice", "ns2:bob"}},
			authorizer: mocks.NewMockAuthorizer(), schema: &fakeSchemaManger{namespacesEnabled: true},
		}
		users, err := s.resolveUsers(context.Background(), nil, []string{"ns1:*"})
		require.NoError(t, err)
		assert.Equal(t, []string{"ns1:alice"}, users)
	})
}

func TestResolveRoleSelectors(t *testing.T) {
	t.Parallel()

	// What ListAllRoles returns: custom roles plus every built-in. No built-in may
	// ever come out of the resolver, whether it was named directly or matched by a
	// wildcard. Restore re-applies them from env and code anyway.
	allRoles := []string{
		"ns1:reader", "ns1:writer", "ns2:auditor", "dave",
		authorization.Viewer, authorization.Admin, authorization.Root, authorization.ReadOnly,
	}

	tests := []struct {
		name        string
		include     []string
		want        []string
		wantErrPart string
	}{
		{
			name:    "exact match",
			include: []string{"ns1:reader"},
			want:    []string{"ns1:reader"},
		},
		{
			name:    "namespace wildcard",
			include: []string{"ns1:*"},
			want:    []string{"ns1:reader", "ns1:writer"},
		},
		{
			name:    "question-mark wildcard",
			include: []string{"dav?"},
			want:    []string{"dave"},
		},
		{
			name:    "bare star matches every custom role but no built-in",
			include: []string{"*"},
			want:    []string{"ns1:reader", "ns1:writer", "ns2:auditor", "dave"},
		},
		{
			name:    "exact selector plus wildcard, deduplicated",
			include: []string{"ns2:auditor", "ns2:*"},
			want:    []string{"ns2:auditor"},
		},
		{
			name:        "duplicate selector",
			include:     []string{"ns1:*", "ns1:*"},
			wantErrPart: "duplicate",
		},
		{
			name:        "exact selector for a missing role",
			include:     []string{"ns1:ghost"},
			wantErrPart: `role "ns1:ghost" in 'includeRoles' does not exist`,
		},
		{
			name:    "wildcard matches nothing",
			include: []string{"ns9:*"},
			want:    []string{},
		},
		{
			name:    "missed wildcard beside a live role",
			include: []string{"ns9:*", "dave"},
			want:    []string{"dave"},
		},
		{
			name:        "missed wildcard beside a missing role",
			include:     []string{"ns9:*", "ns1:ghost"},
			wantErrPart: `role "ns1:ghost" in 'includeRoles' does not exist`,
		},
		{
			name:        "explicit built-in role rejected",
			include:     []string{authorization.Admin},
			wantErrPart: "built-in role",
		},
		{
			name:        "explicit env-var built-in rejected",
			include:     []string{authorization.ReadOnly},
			wantErrPart: "built-in role",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveRoleSelectors(tt.include, allRoles)
			if tt.wantErrPart != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErrPart)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.want, got)
		})
	}
}

// resolveRoles adds three things on top of resolveRoleSelectors: empty input,
// RBAC being disabled, and a failing lister, which must error rather than return
// a partial set.
func TestResolveRoles(t *testing.T) {
	t.Parallel()

	t.Run("absent includeRoles yields no roles", func(t *testing.T) {
		s := &Scheduler{} // no roleLister: must not be consulted at all
		roles, err := s.resolveRoles(context.Background(), nil, nil)
		require.NoError(t, err)
		assert.Nil(t, roles)
	})

	t.Run("empty includeRoles needs no role backend", func(t *testing.T) {
		roles, err := (&Scheduler{}).resolveRoles(context.Background(), nil, []string{})
		require.NoError(t, err)
		assert.Equal(t, []string{}, roles)
	})

	t.Run("includeRoles without a role lister is rejected", func(t *testing.T) {
		s := &Scheduler{authorizer: mocks.NewMockAuthorizer()} // roleLister nil => RBAC disabled
		roles, err := s.resolveRoles(context.Background(), nil, []string{"ns1:*"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "RBAC is not enabled")
		assert.Nil(t, roles)
	})

	t.Run("resolves against the role lister", func(t *testing.T) {
		s := &Scheduler{
			roleLister: &fakeRoleLister{roles: []string{"ns1:reader", "ns2:writer"}},
			authorizer: mocks.NewMockAuthorizer(), schema: &fakeSchemaManger{namespacesEnabled: true},
		}
		roles, err := s.resolveRoles(context.Background(), nil, []string{"ns1:*"})
		require.NoError(t, err)
		assert.Equal(t, []string{"ns1:reader"}, roles)
	})

	t.Run("a lister failure fails the resolve", func(t *testing.T) {
		s := &Scheduler{roleLister: &fakeRoleLister{err: errors.New("boom")}}
		roles, err := s.resolveRoles(context.Background(), nil, []string{"ns1:reader"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "boom")
		assert.Nil(t, roles)
	})
}

// Scheduler.Backup must resolve includeUsers and surface them in the
// create-backup response.
func TestSchedulerCreateBackupIncludeUsers(t *testing.T) {
	t.Parallel()

	var (
		cls         = "Class-A"
		backendName = "gcs"
		backupID    = "1"
		ctx         = context.Background()
	)

	t.Run("duplicate includeUsers selector is rejected", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.userLister.users = []string{"ns1:alice"}
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		fs.selector.On("Backupable", ctx, mock.Anything).Return(nil)

		resp, err := fs.scheduler().Backup(ctx, &models.Principal{}, &BackupRequest{
			ID:           backupID,
			Backend:      backendName,
			Include:      []string{cls},
			IncludeUsers: []string{"ns1:*", "ns1:*"},
		})
		assert.Nil(t, resp)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "duplicate")
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})

	t.Run("includeUsers naming a missing user is rejected", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.userLister.users = []string{"ns1:alice"}
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		fs.selector.On("Backupable", ctx, mock.Anything).Return(nil)

		resp, err := fs.scheduler().Backup(ctx, &models.Principal{}, &BackupRequest{
			ID:           backupID,
			Backend:      backendName,
			Include:      []string{cls},
			IncludeUsers: []string{"ns1:ghost"},
		})
		assert.Nil(t, resp)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "does not exist")
		assert.IsType(t, backup.ErrUnprocessable{}, err)
	})
}

// Scheduler.Backup must record the resolved dynamic-user IDs on the global
// descriptor so the restore side can authorize them later. Ordinary backups (no
// includeUsers) must record no users, keeping the on-disk shape unchanged.
func TestSchedulerCreateBackupRecordsUsers(t *testing.T) {
	t.Parallel()

	var (
		cls         = "Class-A"
		node        = "Node-A"
		backendName = "gcs"
		backupID    = "1"
		any         = mock.Anything
		ctx         = context.Background()
		path        = "dst/path"
		cresp       = &CanCommitResponse{Method: OpCreate, ID: backupID, Timeout: maxBooking(false)}
		sReq        = &StatusRequest{OpCreate, backupID, backendName, "", "", "", ""}
		sresp       = &StatusResponse{Status: backup.Success, ID: backupID, Method: OpCreate}
	)

	// setup returns the request fanned out to the node, so the users and the
	// skip flag the participant actually sees are pinned, not just the descriptor.
	setup := func(fs *fakeScheduler, req *BackupRequest) *Request {
		nodeReq := new(Request)
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		fs.selector.On("Backupable", ctx, req.Include).Return(nil)
		fs.selector.On("Shards", ctx, cls).Return([]string{node}, nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, backupID, BackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("Initialize", ctx, mock.Anything).Return(nil)
		fs.client.On("CanCommit", any, node, any).Return(cresp, nil).Run(func(a mock.Arguments) {
			*nodeReq = *a.Get(2).(*Request)
		})
		fs.client.On("Commit", any, node, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", any, node, matchStatusReq(sReq)).Return(sresp, nil)
		fs.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(nil).Twice()
		fs.backend.On("GetObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(marshalMeta(backup.BackupDescriptor{Status: backup.Success}), nil)
		return nodeReq
	}

	t.Run("includeUsers are recorded on the global descriptor", func(t *testing.T) {
		req := BackupRequest{
			ID:           backupID,
			Include:      []string{cls},
			Backend:      backendName,
			IncludeUsers: []string{"ns1:*"},
		}
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		fs.userLister.users = []string{"ns1:alice", "ns1:bob", "ns2:carol"}
		nodeReq := setup(fs, &req)

		_, err := fs.scheduler().Backup(ctx, &models.Principal{}, &req)
		require.Nil(t, err)
		assert.ElementsMatch(t, []string{"ns1:alice", "ns1:bob"}, fs.backend.glMeta.UserList())
		assert.ElementsMatch(t, []string{"ns1:alice", "ns1:bob"}, nodeReq.Users)
		assert.False(t, nodeReq.SkipUsers)
	})

	for _, body := range []string{`{}`, `{"includeUsers":null}`} {
		t.Run("default user snapshot for "+body, func(t *testing.T) {
			var payload models.BackupCreateRequest
			require.NoError(t, json.Unmarshal([]byte(body), &payload))
			require.Nil(t, payload.IncludeUsers)
			req := BackupRequest{
				ID:           backupID,
				Include:      []string{cls},
				Backend:      backendName,
				IncludeUsers: payload.IncludeUsers,
			}
			fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
			nodeReq := setup(fs, &req)

			_, err := fs.scheduler().Backup(ctx, &models.Principal{}, &req)
			require.Nil(t, err)
			assert.Nil(t, fs.backend.glMeta.Users)
			assert.False(t, fs.backend.glMeta.SkipUsers)
			assert.Empty(t, nodeReq.Users)
			assert.False(t, nodeReq.SkipUsers)
		})
	}

	for _, tt := range []struct {
		name string
		body string
	}{
		{name: "unmatched user wildcard", body: `{"includeUsers":["ns9:*"]}`},
		{name: "empty user list", body: `{"includeUsers":[]}`},
	} {
		t.Run(tt.name+" skips the user snapshot", func(t *testing.T) {
			var body models.BackupCreateRequest
			require.NoError(t, json.Unmarshal([]byte(tt.body), &body))
			req := BackupRequest{
				ID:           backupID,
				Include:      []string{cls},
				Backend:      backendName,
				IncludeUsers: body.IncludeUsers,
			}
			fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
			fs.userLister.users = []string{"ns1:alice"}
			nodeReq := setup(fs, &req)

			_, err := fs.scheduler().Backup(ctx, &models.Principal{}, &req)
			require.NoError(t, err)
			assert.Empty(t, fs.backend.glMeta.Users)
			assert.True(t, fs.backend.glMeta.SkipUsers)
			assert.False(t, fs.backend.glMeta.SkipRoles)
			assert.Empty(t, nodeReq.Users)
			assert.True(t, nodeReq.SkipUsers)
			assert.False(t, nodeReq.SkipRoles)
		})
	}
}

// Scheduler.Backup must resolve includeRoles and record them on the global
// descriptor, which is how participants know to filter the RBAC blob. A backup
// without includeRoles must record no roles and keep the whole-cluster default.
//
// This is the test that resolveRoles is actually wired into the create path. If
// it were not, the filter would do nothing and nothing else would complain.
func TestSchedulerCreateBackupRecordsRoles(t *testing.T) {
	t.Parallel()

	var (
		cls         = "Class-A"
		node        = "Node-A"
		backendName = "gcs"
		backupID    = "1"
		any         = mock.Anything
		ctx         = context.Background()
		path        = "dst/path"
		cresp       = &CanCommitResponse{Method: OpCreate, ID: backupID, Timeout: maxBooking(false)}
		sReq        = &StatusRequest{OpCreate, backupID, backendName, "", "", "", ""}
		sresp       = &StatusResponse{Status: backup.Success, ID: backupID, Method: OpCreate}
	)

	// setup returns the per-node request, so the roles and the skip flag are pinned. The global descriptor is
	// written by a different line than the one that fans out to the nodes, so asserting
	// the descriptor alone leaves that fan-out unpinned: a node would take a full RBAC
	// snapshot while the descriptor still advertised the caller's subset.
	setup := func(fs *fakeScheduler, req *BackupRequest) *Request {
		nodeReq := new(Request)
		fs.selector.On("ListClasses", ctx).Return([]string{cls})
		fs.selector.On("Backupable", ctx, req.Include).Return(nil)
		fs.selector.On("Shards", ctx, cls).Return([]string{node}, nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, backupID, BackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("Initialize", ctx, mock.Anything).Return(nil)
		fs.client.On("CanCommit", any, node, any).Return(cresp, nil).Run(func(a mock.Arguments) {
			*nodeReq = *a.Get(2).(*Request)
		})
		fs.client.On("Commit", any, node, matchStatusReq(sReq)).Return(nil)
		fs.client.On("Status", any, node, matchStatusReq(sReq)).Return(sresp, nil)
		fs.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(nil).Twice()
		fs.backend.On("GetObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(marshalMeta(backup.BackupDescriptor{Status: backup.Success}), nil)
		return nodeReq
	}

	t.Run("includeRoles are resolved and recorded on the global descriptor", func(t *testing.T) {
		req := BackupRequest{
			ID:           backupID,
			Include:      []string{cls},
			Backend:      backendName,
			IncludeRoles: []string{"ns1:*"},
		}
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		fs.roleLister.roles = []string{"ns1:reader", "ns1:writer", "ns2:auditor", authorization.Admin}
		nodeReq := setup(fs, &req)

		_, err := fs.scheduler().Backup(ctx, &models.Principal{}, &req)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"ns1:reader", "ns1:writer"}, fs.backend.glMeta.Roles)
		assert.ElementsMatch(t, []string{"ns1:reader", "ns1:writer"}, nodeReq.Roles)
		assert.False(t, nodeReq.SkipRoles)
	})

	for _, body := range []string{`{}`, `{"includeRoles":null}`} {
		t.Run("default role snapshot for "+body, func(t *testing.T) {
			var payload models.BackupCreateRequest
			require.NoError(t, json.Unmarshal([]byte(body), &payload))
			require.Nil(t, payload.IncludeRoles)
			req := BackupRequest{
				ID:           backupID,
				Include:      []string{cls},
				Backend:      backendName,
				IncludeRoles: payload.IncludeRoles,
			}
			fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
			fs.roleLister.roles = []string{"ns1:reader"}
			nodeReq := setup(fs, &req)

			_, err := fs.scheduler().Backup(ctx, &models.Principal{}, &req)
			require.NoError(t, err)
			assert.Nil(t, fs.backend.glMeta.Roles)
			assert.Empty(t, nodeReq.Roles)
			assert.False(t, nodeReq.SkipRoles)
		})
	}

	for _, tt := range []struct {
		name string
		body string
	}{
		{name: "unmatched role wildcard", body: `{"includeRoles":["ns9:*"]}`},
		{name: "empty role list", body: `{"includeRoles":[]}`},
	} {
		t.Run(tt.name+" skips the RBAC snapshot", func(t *testing.T) {
			var body models.BackupCreateRequest
			require.NoError(t, json.Unmarshal([]byte(tt.body), &body))
			req := BackupRequest{
				ID:           backupID,
				Include:      []string{cls},
				Backend:      backendName,
				IncludeRoles: body.IncludeRoles,
			}
			fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
			fs.roleLister.roles = []string{"ns1:reader"}
			nodeReq := setup(fs, &req)

			_, err := fs.scheduler().Backup(ctx, &models.Principal{}, &req)
			require.NoError(t, err)
			assert.Empty(t, fs.backend.glMeta.Roles)
			assert.True(t, fs.backend.glMeta.SkipRoles)
			assert.False(t, fs.backend.glMeta.SkipUsers)
			assert.Empty(t, nodeReq.Roles)
			assert.True(t, nodeReq.SkipRoles)
			assert.False(t, nodeReq.SkipUsers)
		})
	}

	t.Run("carried built-in assignments reach the global descriptor and not the nodes", func(t *testing.T) {
		assignments := []byte(`{"version":1,"grouping_policies":[["db:ns1:alice","role:admin"]]}`)
		req := BackupRequest{
			ID:           backupID,
			Include:      []string{cls},
			Backend:      backendName,
			IncludeUsers: []string{"ns1:*"},
			IncludeRoles: []string{"ns1:*"},
		}
		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		fs.userLister.users = []string{"ns1:alice", "ns2:bob"}
		fs.roleLister.roles = []string{authorization.Admin, "ns2:reader"}
		fs.roleLister.assignments = assignments
		nodeReq := setup(fs, &req)

		_, err := fs.scheduler().Backup(ctx, &models.Principal{}, &req)
		require.NoError(t, err)
		select {
		case <-fs.backend.doneChan: // closed by the final GlobalBackupFile write
		case <-time.After(10 * time.Second):
			t.Fatal("backup did not finish")
		}

		writes := 0
		for _, call := range fs.backend.Calls {
			if call.Method != "PutObject" || call.Arguments.String(2) != GlobalBackupFile {
				continue
			}
			var desc backup.DistributedBackupDescriptor
			require.NoError(t, json.Unmarshal(call.Arguments.Get(3).([]byte), &desc))
			assert.Equal(t, assignments, desc.BuiltInRoleAssignments)
			assert.True(t, desc.SkipRoles)
			writes++
		}
		assert.Equal(t, 2, writes)
		assert.Equal(t, [][]string{{"ns1:alice"}}, fs.roleLister.carried)
		assert.Empty(t, nodeReq.Roles)
		assert.True(t, nodeReq.SkipRoles)
		assert.Nil(t, nodeReq.BuiltInRoleAssignments)
	})
}

// classDesc builds a per-node class descriptor, optionally carrying aliases.
// makeUserSnapshot builds a real dynamic-user snapshot blob containing the
// given qualified ids, so validation exercises the exact apply-time
// strip-and-collide logic rather than a stand-in.
func makeUserSnapshot(t *testing.T, ids ...string) []byte {
	t.Helper()
	logger, _ := test.NewNullLogger()
	dbu, err := apikey.NewDBUser(t.TempDir(), true, logger, namespaces.NewController(logger))
	require.NoError(t, err)
	for _, id := range ids {
		require.NoError(t, dbu.CreateUser(id, "hash-"+id, "ident-"+id, "", namespacing.NamespaceFromQualified(id), time.Now(), time.Time{}))
	}
	snap, err := dbu.Snapshot()
	require.NoError(t, err)
	return snap
}

// makeRbacSnapshot builds a real RBAC snapshot blob from a set of role names, so
// the coordinator dry-run runs the same strip logic the nodes do at apply time.
// Whether it collides depends only on the names: two roles in different
// namespaces that strip to the same short name collide, a single-namespace set
// does not.
func makeRbacSnapshot(t *testing.T, roleNames ...string) []byte {
	t.Helper()
	logger, _ := test.NewNullLogger()
	m, err := rbac.New(t.TempDir(), rbacconf.Config{Enabled: true},
		config.Authentication{APIKey: config.StaticAPIKey{Enabled: true, Users: []string{"test-user"}}}, true, nil, logger, logger)
	require.NoError(t, err)
	perms := make(map[string][]authorization.Policy, len(roleNames))
	for _, r := range roleNames {
		perms[r] = []authorization.Policy{{
			Resource: "data/collections/Movies/shards/*/objects/*",
			Verb:     authorization.READ,
			Domain:   authorization.DataDomain,
		}}
	}
	require.NoError(t, m.CreateRolesPermissions(perms))
	snap, err := m.Snapshot()
	require.NoError(t, err)
	return snap
}

// makeRbacSnapshotWithSubjects builds a real RBAC snapshot blob holding one
// namespaced role assigned to each of the given db user ids, so the dry-run has
// db grouping subjects to strip.
func makeRbacSnapshotWithSubjects(t *testing.T, role string, dbUserIDs ...string) []byte {
	t.Helper()
	logger, _ := test.NewNullLogger()
	m, err := rbac.New(t.TempDir(), rbacconf.Config{Enabled: true},
		config.Authentication{APIKey: config.StaticAPIKey{Enabled: true, Users: []string{"test-user"}}}, true, nil, logger, logger)
	require.NoError(t, err)
	require.NoError(t, m.CreateRolesPermissions(map[string][]authorization.Policy{
		role: {{
			Resource: "data/collections/Movies/shards/*/objects/*",
			Verb:     authorization.READ,
			Domain:   authorization.DataDomain,
		}},
	}))
	for _, id := range dbUserIDs {
		require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId(id, authentication.AuthTypeDb), []string{role}))
	}
	snap, err := m.Snapshot()
	require.NoError(t, err)
	return snap
}

func classDesc(t *testing.T, name string, aliases ...string) backup.ClassDescriptor {
	t.Helper()
	d := backup.ClassDescriptor{Name: name}
	if len(aliases) == 0 {
		return d
	}
	xs := make([]*models.Alias, len(aliases))
	for i, a := range aliases {
		xs[i] = &models.Alias{Alias: a}
	}
	b, err := json.Marshal(xs)
	require.NoError(t, err)
	d.Aliases = b
	d.AliasesIncluded = true
	return d
}

// TestValidateNamespaceStripping pins the fail-fast collision check for
// restores into a namespace-disabled cluster: entities that strip to the
// same identity must reject the whole restore before any node stages data.
// Everything is judged from the per-node descriptors — the payload nodes
// actually restore. Class and alias comparisons fold case; user snapshots
// are dry-run through the UserLister so the collision semantics are exactly
// the apply-time ones.
func TestValidateNamespaceStripping(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Real snapshot blobs, so validation exercises the exact apply-time
	// strip-and-collide logic rather than a stand-in.
	collidingUsers := makeUserSnapshot(t, "ns1:alice", "ns2:alice")
	cleanUsers := makeUserSnapshot(t, "ns1:alice", "ns2:bob")
	collidingRoles := makeRbacSnapshot(t, "ns1:editor", "ns2:editor")
	cleanRoles := makeRbacSnapshot(t, "ns1:editor", "ns1:auditor")
	// "svc:reporting" is a global static user while the cluster configures it,
	// and a namespaced dynamic user once it does not.
	staticUserRoles := makeRbacSnapshotWithSubjects(t, "ns1:editor", "svc:reporting", "reporting")

	tests := []struct {
		name              string
		descriptors       func(t *testing.T) []backup.ClassDescriptor
		selected          []string
		userBlob          []byte
		rbacBlob          []byte
		liveEntities      []string // live class/alias names served by the fake's ClassEqual
		liveClasses       []string // nil means ListClasses must not be called (it only serves stripped aliases)
		namespacesEnabled bool
		userRestoreOption string
		rbacRestoreOption string
		staticAPIKeyUsers []string
		nilUserLister     bool
		nilRoleLister     bool
		wantErr           []string // substrings; empty means no error
		wantNotErr        []string // substrings the error must not contain
	}{
		{
			name: "NamespacedTargetSkipsValidation",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "ns1:Movies"), classDesc(t, "ns2:Movies")}
			},
			selected:          []string{"ns1:Movies", "ns2:Movies"},
			namespacesEnabled: true,
		},
		{
			// A backup without qualified names must not even read the live
			// schema: plain restores keep their pre-existing semantics. The
			// unstubbed ListClasses mock panics if this regresses.
			name: "PlainBackupBypassesLiveSchemaRead",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "Movies"), classDesc(t, "Books")}
			},
			selected: []string{"Movies", "Books"},
		},
		{
			name: "TwoNamespacesSameClass",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "ns1:Movies"), classDesc(t, "ns2:Movies")}
			},
			selected: []string{"ns1:Movies", "ns2:Movies"},
			wantErr:  []string{"ns1:Movies", "ns2:Movies", `"Movies"`},
		},
		{
			name: "CaseVariantClassesCollide",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "ns1:MOVIES"), classDesc(t, "ns2:Movies")}
			},
			selected: []string{"ns1:MOVIES", "ns2:Movies"},
			wantErr:  []string{"ns1:MOVIES", "ns2:Movies"},
		},
		{
			name: "QualifiedCollidesWithUnqualified",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "Movies"), classDesc(t, "ns1:Movies")}
			},
			selected: []string{"Movies", "ns1:Movies"},
			wantErr:  []string{"[Movies ns1:Movies]"},
		},
		{
			name: "SingleNamespaceIsCollisionFree",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "ns1:Movies"), classDesc(t, "ns1:Books")}
			},
			selected: []string{"ns1:Movies", "ns1:Books"},
		},
		{
			// The request's include/exclude selection governs: a colliding
			// class left out of the restore must not block it.
			name: "UnselectedDescriptorsIgnored",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "ns1:Movies"), classDesc(t, "ns2:Movies")}
			},
			selected: []string{"ns1:Movies"},
		},
		{
			name: "StrippedNameTakenByLiveClass",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "ns1:Movies")}
			},
			selected:     []string{"ns1:Movies"},
			liveEntities: []string{"Movies"},
			wantErr:      []string{"already exists in the cluster"},
		},
		{
			name: "StrippedNameTakenByLiveCaseVariant",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "ns1:Movies")}
			},
			selected:     []string{"ns1:Movies"},
			liveEntities: []string{"MOVIES"},
			wantErr:      []string{`"MOVIES"`},
		},
		{
			// ClassEqual spans live classes AND live aliases — the same
			// predicate the RAFT gate rejects with — so a stripped class
			// landing on a live alias fails fast instead of partially
			// committing mid-restore. The class/alias distinction inside
			// the predicate is pinned at the gate's own test
			// (TestSchemaManager_PreApplyFilterRestoreClassCollision).
			name: "StrippedClassTakenByLiveAlias",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "ns1:Movies")}
			},
			selected:     []string{"ns1:Movies"},
			liveEntities: []string{"Movies"},
			wantErr:      []string{`already exists in the cluster as "Movies"`},
		},
		{
			// An unqualified backup class colliding with a live class keeps
			// the pre-existing lazy per-class RAFT rejection; only names
			// changed by stripping fail fast here.
			name: "UnqualifiedKeepsLazyPerClassSemantics",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "Movies"), classDesc(t, "ns1:Books")}
			},
			selected:     []string{"Movies", "ns1:Books"},
			liveEntities: []string{"Movies"},
		},
		{
			name: "AliasesMergeAcrossNamespaces",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{
					classDesc(t, "ns1:Movies", "ns1:Films"),
					classDesc(t, "ns2:Books", "ns2:Films"),
				}
			},
			selected:    []string{"ns1:Movies", "ns2:Books"},
			liveClasses: []string{},
			wantErr:     []string{"ns1:Films", "ns2:Films", `"Films"`},
		},
		{
			name: "CaseVariantAliasesCollide",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{
					classDesc(t, "ns1:Movies", "ns1:FILMS"),
					classDesc(t, "ns2:Books", "ns2:Films"),
				}
			},
			selected:    []string{"ns1:Movies", "ns2:Books"},
			liveClasses: []string{},
			wantErr:     []string{"ns1:FILMS", "ns2:Films"},
		},
		{
			name: "AliasCollidesWithClass",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{
					classDesc(t, "ns1:Movies"),
					classDesc(t, "ns2:Books", "ns2:Movies"),
				}
			},
			selected:    []string{"ns1:Movies", "ns2:Books"},
			liveClasses: []string{},
			wantErr:     []string{"ns2:Movies", "collides with backup class [ns1:Movies]"},
		},
		{
			// A stripped alias landing on a live class hard-errors in
			// CreateAlias only after its class's data is committed — the
			// one-namespace-at-a-time workflow hits this when an earlier
			// restore's class owns the name the alias strips to.
			name: "StrippedAliasTakenByLiveClass",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "ns2:Books", "ns2:Movies")}
			},
			selected:    []string{"ns2:Books"},
			liveClasses: []string{"Movies"},
			wantErr:     []string{"ns2:Movies", `already exists as class "Movies"`},
		},
		{
			name: "StrippedAliasTakenByLiveCaseVariantClass",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "ns2:Books", "ns2:movies")}
			},
			selected:    []string{"ns2:Books"},
			liveClasses: []string{"MOVIES"},
			wantErr:     []string{`already exists as class "MOVIES"`},
		},
		{
			// A stripped alias alone must trigger the live-schema read even
			// when no selected class name changes.
			name: "AliasStripAloneTriggersLiveCheck",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "Books", "ns2:Movies")}
			},
			selected:    []string{"Books"},
			liveClasses: []string{"Movies"},
			wantErr:     []string{"ns2:Movies", `already exists as class "Movies"`},
		},
		{
			name: "DistinctAliasesPass",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{
					classDesc(t, "ns1:Movies", "ns1:Films"),
					classDesc(t, "ns2:Books", "ns2:Novels"),
				}
			},
			selected:    []string{"ns1:Movies", "ns2:Books"},
			liveClasses: []string{},
		},
		{
			name: "AliasesNotIncludedSkipped",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				d := classDesc(t, "ns1:Movies", "ns1:Films")
				d.AliasesIncluded = false
				e := classDesc(t, "ns2:Books", "ns2:Films")
				e.AliasesIncluded = false
				return []backup.ClassDescriptor{d, e}
			},
			selected: []string{"ns1:Movies", "ns2:Books"},
		},
		{
			name: "MalformedAliasBlobErrors",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{
					{Name: "ns1:Movies", Aliases: []byte("{"), AliasesIncluded: true},
				}
			},
			selected: []string{"ns1:Movies"},
			wantErr:  []string{"unmarshal aliases", "ns1:Movies"},
		},
		{
			// The user snapshot is validated by dry-running the apply-time
			// strip, so implicit whole-cluster snapshots are covered even
			// though no user ids appear in any descriptor.
			name:     "UserSnapshotCollisionRejects",
			userBlob: collidingUsers,
			wantErr:  []string{"dynamic users:", `"alice"`},
		},
		{
			name:     "CleanUserSnapshotPasses",
			userBlob: cleanUsers,
		},
		{
			name:              "UserOptOutSkipsUserCheck",
			userBlob:          collidingUsers,
			userRestoreOption: models.RestoreConfigUsersOptionsNoRestore,
		},
		{
			// The user check runs whether or not userLister is set, unlike the role
			// check below, so a colliding snapshot still fails fast here.
			name:          "NilUserListerStillValidates",
			userBlob:      collidingUsers,
			nilUserLister: true,
			wantErr:       []string{"dynamic users:", `"alice"`},
		},
		{
			name: "AllCollisionsReported",
			descriptors: func(t *testing.T) []backup.ClassDescriptor {
				return []backup.ClassDescriptor{classDesc(t, "ns1:Movies"), classDesc(t, "ns2:Movies")}
			},
			selected: []string{"ns1:Movies", "ns2:Movies"},
			userBlob: collidingUsers,
			wantErr:  []string{`"Movies"`, `"alice"`},
		},
		{
			// casbin merges colliding roles without reporting anything, so this
			// dry-run is the only place the merge is caught before it happens.
			name:     "RoleSnapshotCollisionRejects",
			rbacBlob: collidingRoles,
			wantErr:  []string{"roles:", `"editor"`},
		},
		{
			name:     "CleanRoleSnapshotPasses",
			rbacBlob: cleanRoles,
		},
		{
			name:              "RoleOptOutSkipsRoleCheck",
			rbacBlob:          collidingRoles,
			rbacRestoreOption: models.RestoreConfigRolesOptionsNoRestore,
		},
		{
			// The dry run must judge db subjects with the cluster's own static API
			// key users, the same list the nodes strip with. With "svc:reporting"
			// configured the two subjects stay distinct.
			name:              "ConfiguredStaticUserKeepsSubjectsDistinct",
			rbacBlob:          staticUserRoles,
			staticAPIKeyUsers: []string{"svc:reporting"},
		},
		{
			// Without it configured, "svc:reporting" can only be a namespaced
			// dynamic user, so it strips onto the other subject and collides.
			name:     "UnconfiguredStaticUserCollides",
			rbacBlob: staticUserRoles,
			wantErr:  []string{"roles:", `"db:reporting"`},
		},
		{
			// RBAC is off on the target, so no node applies the blob. Rejecting
			// here would fail the class data over roles nothing would restore.
			name:          "NilRoleListerSkipsRoleCheck",
			rbacBlob:      collidingRoles,
			nilRoleLister: true,
		},
		{
			// The two listers must not be nil-checked alike: a nil userLister
			// still leaves a node that applies the user blob.
			name:          "NilRoleListerLeavesUserCheckAlone",
			userBlob:      collidingUsers,
			rbacBlob:      collidingRoles,
			nilRoleLister: true,
			wantErr:       []string{"dynamic users:", `"alice"`},
			wantNotErr:    []string{"roles:"},
		},
		{
			// Users and roles collisions are reported together in one aggregate.
			name:     "UserAndRoleCollisionsBothReported",
			userBlob: collidingUsers,
			rbacBlob: collidingRoles,
			wantErr:  []string{"dynamic users:", "roles:"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fs := newFakeScheduler(nil)
			fs.schema.namespacesEnabled = tc.namespacesEnabled
			fs.schema.liveEntities = tc.liveEntities
			fs.staticAPIKeyUsers = tc.staticAPIKeyUsers
			if tc.liveClasses != nil {
				fs.selector.On("ListClasses", mock.Anything).Return(tc.liveClasses)
			}
			s := fs.scheduler()
			if tc.nilUserLister {
				s.userLister = nil
			}
			if tc.nilRoleLister {
				s.roleLister = nil
			}
			var descriptors []backup.ClassDescriptor
			if tc.descriptors != nil {
				descriptors = tc.descriptors(t)
			}

			err := s.validateNamespaceStripping(ctx, descriptors, tc.userBlob, tc.rbacBlob, tc.selected, tc.userRestoreOption, tc.rbacRestoreOption)

			if len(tc.wantErr) == 0 {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, want := range tc.wantErr {
				assert.Contains(t, err.Error(), want)
			}
			for _, unwanted := range tc.wantNotErr {
				assert.NotContains(t, err.Error(), unwanted)
			}
		})
	}
}

// TestRestoreNamespaceStrippingCollisionFailsFast proves the whole restore
// is rejected at the scheduler, before any participant node is contacted:
// no staging, no state mutation, terminal Unprocessable error.
func TestRestoreNamespaceStrippingCollisionFailsFast(t *testing.T) {
	t.Parallel()
	var (
		ctx         = context.Background()
		backendName = "gcs"
		backupID    = "stripping-collision"
		nodeName    = "Node-A"
		nodeKey     = backupID + "/" + nodeName
	)

	tests := []struct {
		name     string
		classes  []string
		rbacBlob []byte
		userBlob []byte
		carried  []byte
		wantErr  []string
	}{
		{
			name:    "classes stripping to one name",
			classes: []string{"ns1:Movies", "ns2:Movies"},
			wantErr: []string{"strip to the same name"},
		},
		{
			name:     "a carried assignment colliding with a node-blob subject",
			classes:  []string{"ns1:Movies"},
			rbacBlob: []byte(`{"version":1,"namespaces":["ns2"],"roles_policies":[["role:ns2:editor","*","R","*"]],"grouping_policies":[["db:ns2:alice","role:ns2:editor"]]}`),
			// Users apply, so the dynamic-user rows above are not replaced with the target's.
			userBlob: makeUserSnapshot(t, "ns1:alice"),
			carried:  []byte(`{"version":1,"grouping_policies":[["db:ns1:alice","role:admin"]]}`),
			wantErr:  []string{"db:ns1:alice", "db:ns2:alice", `strip to the same name "db:alice"`},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Neither blob collides alone. In the carried row only the merged
			// blob collides, so the strip check must run after the merge.
			require.NoError(t, rbac.ValidateNamespaceStrip(tt.rbacBlob, nil))
			require.NoError(t, rbac.ValidateNamespaceStrip(tt.carried, nil))

			meta := backup.DistributedBackupDescriptor{
				ID:            backupID,
				StartedAt:     time.Now().UTC(),
				Version:       Version,
				ServerVersion: "1.23",
				Status:        backup.Success,
				Leader:        nodeName,
				Nodes: map[string]*backup.NodeDescriptor{
					nodeName: {Classes: tt.classes},
				},
				BuiltInRoleAssignments: tt.carried,
			}
			nodeMeta := backup.BackupDescriptor{
				ID:          backupID,
				Status:      backup.Success,
				RbacBackups: tt.rbacBlob,
				UserBackups: tt.userBlob,
			}
			for _, class := range tt.classes {
				nodeMeta.Classes = append(nodeMeta.Classes, backup.ClassDescriptor{Name: class})
			}
			nodeMetaBytes, err := json.Marshal(nodeMeta)
			require.NoError(t, err)

			fs := newFakeScheduler(newFakeNodeResolver([]string{nodeName}))
			fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
			fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
			fs.backend.On("GetObject", ctx, nodeKey, BackupFile).Return(nodeMetaBytes, nil)
			fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
			// ListClasses is deliberately unstubbed: class collisions are judged via
			// ClassEqual, so the selector must not be consulted here.
			//
			// If the pre-restore checks wrongly pass, the restore calls the stubs below.
			// They let the test fail on its assertions instead of panicking on an unexpected mock call.
			fs.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{}).Maybe()
			fs.client.On("CanCommit", mock.Anything, mock.Anything, mock.Anything).Return(nil, ErrAny).Maybe()

			s := fs.scheduler()
			resp, err := s.Restore(ctx, nil, &BackupRequest{
				ID:      backupID,
				Backend: backendName,
				Include: tt.classes,
			}, false)

			require.Error(t, err)
			assert.Nil(t, resp)
			assert.IsType(t, backup.ErrUnprocessable{}, err)
			for _, want := range tt.wantErr {
				assert.Contains(t, err.Error(), want)
			}
			fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// TestRestoreSecondNamespaceAliasCollisionFailsFast pins the sequential
// one-namespace-at-a-time workflow: an earlier restore's class already owns
// the name a later namespace's alias strips to. Without fail-fast validation
// the second restore would commit its class via RAFT and only then fail in
// CreateAlias, leaving a partial commit behind a Failed status.
func TestRestoreSecondNamespaceAliasCollisionFailsFast(t *testing.T) {
	t.Parallel()
	var (
		ctx      = context.Background()
		backupID = "second-namespace-alias-collision"
		nodeName = "Node-A"
		nodeKey  = backupID + "/" + nodeName
	)
	meta := backup.DistributedBackupDescriptor{
		ID:            backupID,
		StartedAt:     time.Now().UTC(),
		Version:       Version,
		ServerVersion: "1.23",
		Status:        backup.Success,
		Leader:        nodeName,
		Nodes: map[string]*backup.NodeDescriptor{
			nodeName: {Classes: []string{"ns2:Books"}},
		},
	}
	nodeMeta := backup.BackupDescriptor{
		ID:      backupID,
		Status:  backup.Success,
		Classes: []backup.ClassDescriptor{classDesc(t, "ns2:Books", "ns2:Movies")},
	}
	nodeMetaBytes, err := json.Marshal(nodeMeta)
	require.NoError(t, err)

	fs := newFakeScheduler(newFakeNodeResolver([]string{nodeName}))
	fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
	fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
	fs.backend.On("GetObject", ctx, nodeKey, BackupFile).Return(nodeMetaBytes, nil)
	fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
	// "Movies" is live from the previous namespace's restore.
	fs.selector.On("ListClasses", mock.Anything).Return([]string{"Movies"})

	s := fs.scheduler()
	resp, err := s.Restore(ctx, nil, &BackupRequest{
		ID:      backupID,
		Backend: "gcs",
		Include: []string{"ns2:Books"},
	}, false)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.IsType(t, backup.ErrUnprocessable{}, err)
	assert.Contains(t, err.Error(), `already exists as class "Movies"`)
	fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
}

// TestFetchSchemaFailsClosed pins the union path's error handling: a node
// meta that cannot be read must fail the fetch instead of silently returning
// a partial descriptor set, which would skip the missing node's classes at
// restore time and blind the strip validation.
func TestFetchSchemaFailsClosed(t *testing.T) {
	t.Parallel()
	var (
		ctx      = context.Background()
		backupID = "fetch-schema-fails-closed"
		nodeA    = "Node-A"
		nodeB    = "Node-B"
	)
	meta := backup.DistributedBackupDescriptor{
		ID:     backupID,
		Status: backup.Success,
		// No Leader is recorded, so fetchSchema reads every node's descriptor instead of the leader's alone.
		Nodes: map[string]*backup.NodeDescriptor{
			nodeA: {Classes: []string{"ClassA"}},
			nodeB: {Classes: []string{"ClassB"}},
		},
	}
	nodeMeta := backup.BackupDescriptor{
		ID:      backupID,
		Status:  backup.Success,
		Classes: []backup.ClassDescriptor{{Name: "ClassA"}},
	}
	nodeMetaBytes, err := json.Marshal(nodeMeta)
	require.NoError(t, err)

	fs := newFakeScheduler(newFakeNodeResolver([]string{nodeA, nodeB}))
	fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
	fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
	fs.backend.On("GetObject", ctx, backupID+"/"+nodeA, BackupFile).Return(nodeMetaBytes, nil)
	fs.backend.On("GetObject", ctx, backupID+"/"+nodeB, BackupFile).Return(nil, ErrAny)
	// The node-meta read falls back to the pre-node-dir legacy layout on
	// error; deny it so the original failure surfaces.
	fs.backend.On("GetObject", ctx, backupID, BackupFile).Return(nil, backup.ErrNotFound{})

	s := fs.scheduler()
	schema, userBlob, rbacBlob, err := s.fetchSchema(ctx, "gcs", "", "", &meta)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "fetch meta of node")
	assert.Nil(t, schema)
	assert.Nil(t, userBlob)
	assert.Nil(t, rbacBlob)
}

// TestFetchSchemaReturnsAuthSnapshots covers fetchSchema returning the leader's
// RBAC and user snapshots, and returning none at all from the union over nodes
// that runs when no leader is recorded. A descriptor without a leader predates
// both snapshot fields, so the union can never carry them. Reading them there
// would be dead code the strip and namespace validators would still have to
// defend against.
func TestFetchSchemaReturnsAuthSnapshots(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rbacBlob := []byte(`{"version":1,"roles_policies":[["role:ns1:editor","*","R","*"]]}`)
	userBlob := []byte(`{"Version":0,"Data":{"Users":{"alice":{"Id":"alice"}}}}`)

	leaderTests := []struct {
		name     string
		rbacBlob []byte
		userBlob []byte
	}{
		{name: "LeaderPathReturnsBothSnapshots", rbacBlob: rbacBlob, userBlob: userBlob},
		{name: "LeaderWithoutSnapshotsReturnsNone"},
	}
	for _, tt := range leaderTests {
		t.Run(tt.name, func(t *testing.T) {
			backupID := "fetch-auth-" + tt.name
			nodeName := "Node-A"
			meta := backup.DistributedBackupDescriptor{
				ID: backupID, Status: backup.Success, Leader: nodeName,
				Nodes: map[string]*backup.NodeDescriptor{nodeName: {Classes: []string{"ClassA"}}},
			}
			nodeMeta, err := json.Marshal(backup.BackupDescriptor{
				ID: backupID, Status: backup.Success,
				Classes:     []backup.ClassDescriptor{{Name: "ClassA"}},
				RbacBackups: tt.rbacBlob,
				UserBackups: tt.userBlob,
			})
			require.NoError(t, err)

			fs := newFakeScheduler(newFakeNodeResolver([]string{nodeName}))
			fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
			fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
			fs.backend.On("GetObject", ctx, backupID+"/"+nodeName, BackupFile).Return(nodeMeta, nil)

			_, gotUsers, gotRoles, err := fs.scheduler().fetchSchema(ctx, "gcs", "", "", &meta)
			require.NoError(t, err)
			if len(tt.rbacBlob) > 0 {
				assert.Equal(t, tt.rbacBlob, gotRoles)
			} else {
				assert.Empty(t, gotRoles)
			}
			if len(tt.userBlob) > 0 {
				assert.Equal(t, tt.userBlob, gotUsers)
			} else {
				assert.Empty(t, gotUsers)
			}
		})
	}

	t.Run("UnionUnionsClassesAndCarriesNoSnapshots", func(t *testing.T) {
		backupID := "fetch-auth-union"
		nodeA, nodeB := "Node-A", "Node-B"
		meta := backup.DistributedBackupDescriptor{
			ID:     backupID,
			Status: backup.Success,
			// No Leader is recorded, so fetchSchema reads every node's descriptor instead of the leader's alone.
			Nodes: map[string]*backup.NodeDescriptor{
				nodeA: {Classes: []string{"ClassA"}},
				nodeB: {Classes: []string{"ClassB"}},
			},
		}
		mkNode := func(cls string) []byte {
			b, err := json.Marshal(backup.BackupDescriptor{
				ID: backupID, Status: backup.Success,
				Classes: []backup.ClassDescriptor{{Name: cls}},
			})
			require.NoError(t, err)
			return b
		}

		fs := newFakeScheduler(newFakeNodeResolver([]string{nodeA, nodeB}))
		fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		fs.backend.On("GetObject", ctx, backupID+"/"+nodeA, BackupFile).Return(mkNode("ClassA"), nil)
		fs.backend.On("GetObject", ctx, backupID+"/"+nodeB, BackupFile).Return(mkNode("ClassB"), nil)

		classes, gotUsers, gotRoles, err := fs.scheduler().fetchSchema(ctx, "gcs", "", "", &meta)
		require.NoError(t, err)
		assert.Len(t, classes, 2, "the union still merges every node's classes")
		assert.Empty(t, gotRoles)
		assert.Empty(t, gotUsers)
	})
}

// TestRestoreRejectsInactiveNamespaceRefs pins the half of the fail-closed
// namespace check that runs at request time: a blob naming a namespace this
// cluster is missing or deleting is rejected before any node stages data, and
// the message names it. Suspended and resuming namespaces pass.
func TestRestoreRejectsInactiveNamespaceRefs(t *testing.T) {
	ctx := context.Background()
	// The blob's namespaces list is how a roles blob names its namespaces.
	rbacBlob := []byte(`{"version":1,"namespaces":["ns1"],"roles_policies":[["role:ns1:editor","*","R","*"]]}`)
	// The only mention of ns3 is the role assignment. The role name is global and
	// the blob lists its namespaces, so nothing else here carries ns3.
	rbacBlobDBSubject := []byte(`{"version":1,"namespaces":["ns1"],"roles_policies":[["role:ns1:editor","*","R","*"]],"grouping_policies":[["db:ns3:bob","role:viewer"]]}`)
	userBlob := []byte(`{"Version":0,"Data":{"Users":{"ns2:alice":{"Id":"ns2:alice","Namespace":"ns2"}}}}`)

	tests := []struct {
		name       string
		rbacBlob   []byte
		userBlob   []byte
		carried    []byte
		target     []byte // the target node's current RBAC snapshot
		states     map[string]cmd.NamespaceState
		options    func(req *BackupRequest)
		wantRoles  []byte // the roles blob applied by an accepted restore
		wantErr    []string
		wantNotErr []string
	}{
		{
			name:     "missing namespace in the roles blob is named",
			rbacBlob: rbacBlob,
			states:   map[string]cmd.NamespaceState{},
			wantErr:  []string{"roles", "ns1"},
		},
		{
			name:     "deleting namespace in the users blob is named",
			userBlob: userBlob,
			states:   map[string]cmd.NamespaceState{"ns2": cmd.NamespaceStateDeleting},
			wantErr:  []string{"dynamic users", "ns2"},
		},
		{
			name:     "active and suspended namespaces pass",
			rbacBlob: rbacBlob,
			userBlob: userBlob,
			states: map[string]cmd.NamespaceState{
				"ns1": cmd.NamespaceStateActive,
				"ns2": cmd.NamespaceStateSuspended,
			},
			wantRoles: rbacBlob,
		},
		{
			// noRestore skips the merge, so an undecodable carried blob is never decoded.
			name:     "noRestore skips the check for the artefact it turns off",
			rbacBlob: rbacBlob,
			carried:  []byte(`not json`),
			states:   map[string]cmd.NamespaceState{},
			options: func(req *BackupRequest) {
				req.RbacRestoreOption = models.RestoreConfigRolesOptionsNoRestore
			},
		},
		{
			// usersOptions=noRestore turns off the users-blob check. It also replaces
			// the backup's dynamic-user rows with the target's before the roles-blob
			// check. So the check skips the backup's ns3 row and sees the target's ns4 row.
			name:     "with users off the check reads the target's role assignments",
			rbacBlob: rbacBlobDBSubject,
			userBlob: userBlob,
			target:   []byte(`{"version":1,"grouping_policies":[["db:ns4:carol","role:viewer"]]}`),
			states:   map[string]cmd.NamespaceState{"ns1": cmd.NamespaceStateActive},
			options: func(req *BackupRequest) {
				req.UserRestoreOption = models.RestoreConfigUsersOptionsNoRestore
			},
			// The offending row is the target's, so the message must not blame the backup.
			wantErr:    []string{"the restore would apply roles or users", "roles", "ns4"},
			wantNotErr: []string{"ns2", "ns3", "backup"},
		},
		{
			// The check runs on the merged blob, so a carried assignment alone is enough.
			// Users apply, so the carried db:ns3 row is not replaced with the target's.
			name:     "a namespace named only by a carried assignment is caught",
			rbacBlob: rbacBlob,
			userBlob: userBlob,
			carried:  []byte(`{"version":1,"grouping_policies":[["db:ns3:bob","role:admin"]]}`),
			states: map[string]cmd.NamespaceState{
				"ns1": cmd.NamespaceStateActive,
				"ns2": cmd.NamespaceStateActive,
			},
			wantErr: []string{"roles", "ns3"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backupID := "ns-refs"
			nodeName := "Node-A"
			meta := backup.DistributedBackupDescriptor{
				ID: backupID, StartedAt: time.Now().UTC(), Version: Version,
				ServerVersion: "1.23", Status: backup.Success, Leader: nodeName,
				Nodes:                  map[string]*backup.NodeDescriptor{nodeName: {Classes: []string{"Movies"}}},
				BuiltInRoleAssignments: tt.carried,
			}
			nodeMeta, err := json.Marshal(backup.BackupDescriptor{
				ID: backupID, Status: backup.Success,
				Classes:     []backup.ClassDescriptor{{Name: "Movies"}},
				RbacBackups: tt.rbacBlob,
				UserBackups: tt.userBlob,
			})
			require.NoError(t, err)

			fs := newFakeScheduler(newFakeNodeResolver([]string{nodeName}))
			fs.schema.namespacesEnabled = true
			fs.namespaces = namespaces.NewMockExisterInState(t, tt.states)
			fs.roleLister.snapshot = tt.target
			rec := &recordingRolesAndUsersRestorer{}
			fs.rolesAndUsers = rec
			fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
			fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
			fs.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
			fs.backend.On("GetObject", ctx, backupID+"/"+nodeName, BackupFile).Return(nodeMeta, nil)
			fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
			fs.backend.On("PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.Anything).Return(nil).Maybe()
			fs.client.On("CanCommit", mock.Anything, mock.Anything, mock.Anything).
				Return(&CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: maxBooking(false)}, nil).Maybe()
			fs.client.On("Commit", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			fs.client.On("Status", mock.Anything, mock.Anything, mock.Anything).
				Return(&StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}, nil).Maybe()

			req := &BackupRequest{ID: backupID, Backend: "gcs", Include: []string{"Movies"}}
			if tt.options != nil {
				tt.options(req)
			}
			s := fs.scheduler()
			_, err = s.Restore(ctx, nil, req, false)

			if len(tt.wantErr) == 0 {
				require.NoError(t, err)
				// An accepted restore runs on its own goroutine and keeps using the
				// mocks. Waiting here stops it touching them after the test ends.
				require.Eventually(t, func() bool { return s.restorer.lastOp.get().Status == "" },
					10*time.Second, 10*time.Millisecond, "restore did not finish")
				var applied []byte
				for _, call := range rec.recorded() {
					applied = append(applied, call.roles...)
				}
				assert.Equal(t, tt.wantRoles, applied)
				return
			}
			require.Error(t, err)
			assert.IsType(t, backup.ErrUnprocessable{}, err)
			for _, want := range tt.wantErr {
				assert.Contains(t, err.Error(), want)
			}
			for _, unwanted := range tt.wantNotErr {
				assert.NotContains(t, err.Error(), unwanted)
			}
			fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// TestRestoreSelectsLeaderBlob pins which snapshots the cluster-wide entry
// carries: the leader's, none at all when the subsystem is disabled here, and
// none for a subsystem whose descriptor says the selector matched nothing.
func TestRestoreSelectsLeaderBlob(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	blobA := []byte(`{"version":1,"roles_policies":[["role:a","*","R","*"]]}`)
	blobB := []byte(`{"version":1,"roles_policies":[["role:b","*","R","*"]]}`)
	userBlob := []byte(`{"Version":0,"Data":{"Users":{"alice":{"Id":"alice"}}}}`)

	// nodeBlobs maps a node name to the RBAC blob its own descriptor carries.
	// carried is the global descriptor's built-in role assignments.
	type skip struct{ users, roles bool }
	drive := func(t *testing.T, leader string, nodeBlobs map[string][]byte, nilListers bool, sk skip, carried []byte) []rolesAndUsersCall {
		t.Helper()
		backupID := "pick-blob"
		nodes := make([]string, 0, len(nodeBlobs))
		for node := range nodeBlobs {
			nodes = append(nodes, node)
		}
		slices.Sort(nodes)

		descNodes := make(map[string]*backup.NodeDescriptor, len(nodes))
		for _, node := range nodes {
			descNodes[node] = &backup.NodeDescriptor{Classes: []string{"Movies"}}
		}
		meta := backup.DistributedBackupDescriptor{
			ID: backupID, StartedAt: time.Now().UTC(), Version: Version,
			ServerVersion: "1.23", Status: backup.Success, Leader: leader, Nodes: descNodes,
			SkipUsers: sk.users, SkipRoles: sk.roles, BuiltInRoleAssignments: carried,
		}

		fs := newFakeScheduler(newFakeNodeResolver(nodes))
		fs.nilListers = nilListers
		rec := &recordingRolesAndUsersRestorer{}
		fs.rolesAndUsers = rec
		fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
		fs.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
		for _, node := range nodes {
			nodeMeta, err := json.Marshal(backup.BackupDescriptor{
				ID: backupID, Status: backup.Success,
				Classes:     []backup.ClassDescriptor{{Name: "Movies"}},
				RbacBackups: nodeBlobs[node],
				UserBackups: userBlob,
			})
			require.NoError(t, err)
			fs.backend.On("GetObject", ctx, backupID+"/"+node, BackupFile).Return(nodeMeta, nil)
		}
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		fs.backend.On("PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.Anything).Return(nil)
		fs.client.On("CanCommit", mock.Anything, mock.Anything, mock.Anything).
			Return(&CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: maxBooking(false)}, nil)
		fs.client.On("Commit", mock.Anything, mock.Anything, mock.Anything).Return(nil)
		fs.client.On("Status", mock.Anything, mock.Anything, mock.Anything).
			Return(&StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}, nil)

		s := fs.scheduler()
		_, err := s.Restore(ctx, nil, &BackupRequest{
			ID: backupID, Backend: "gcs", Include: []string{"Movies"},
		}, false)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return s.restorer.lastOp.get().Status == "" },
			10*time.Second, 10*time.Millisecond, "restore did not finish")
		return rec.recorded()
	}

	t.Run("the leader's snapshots are the ones applied", func(t *testing.T) {
		calls := drive(t, "Node-B", map[string][]byte{"Node-A": blobA, "Node-B": blobB}, false, skip{}, nil)
		require.Len(t, calls, 1)
		assert.Equal(t, blobB, calls[0].roles)
		assert.Equal(t, userBlob, calls[0].users)
	})

	t.Run("subsystems disabled: no blob and no entry", func(t *testing.T) {
		calls := drive(t, "Node-A", map[string][]byte{"Node-A": blobA}, true, skip{}, nil)
		assert.Empty(t, calls, "a nil lister means the subsystem is off on this cluster")
	})

	// The node uploaded blobs the descriptor says were never selected, as a
	// participant from before the request carried skip flags does.
	t.Run("descriptor skip discards the users blob", func(t *testing.T) {
		calls := drive(t, "Node-A", map[string][]byte{"Node-A": blobA}, false, skip{users: true}, nil)
		require.Len(t, calls, 1)
		// No users apply, so the backup's dynamic-user rows are replaced with the
		// target's. Neither blobA nor the target has any, so the rows are blobA's.
		gotPolicies, gotGrouping := roleRows(t, calls[0].roles)
		wantPolicies, wantGrouping := roleRows(t, blobA)
		assert.ElementsMatch(t, wantPolicies, gotPolicies)
		assert.ElementsMatch(t, wantGrouping, gotGrouping)
		var gotVersion, wantVersion struct {
			Version int `json:"version"`
		}
		require.NoError(t, json.Unmarshal(calls[0].roles, &gotVersion))
		require.NoError(t, json.Unmarshal(blobA, &wantVersion))
		assert.Equal(t, wantVersion, gotVersion)
		assert.Empty(t, calls[0].users)
	})

	t.Run("descriptor skip discards the roles blob", func(t *testing.T) {
		calls := drive(t, "Node-A", map[string][]byte{"Node-A": blobA}, false, skip{roles: true}, nil)
		require.Len(t, calls, 1)
		assert.Empty(t, calls[0].roles)
		assert.Equal(t, userBlob, calls[0].users)
	})

	t.Run("descriptor skip on both: no entry", func(t *testing.T) {
		calls := drive(t, "Node-A", map[string][]byte{"Node-A": blobA}, false, skip{users: true, roles: true}, nil)
		assert.Empty(t, calls)
	})

	carried := []byte(`{"version":1,"grouping_policies":[["db:alice","role:admin"]]}`)

	// The node's blob is discarded and the carried one is applied in its place.
	t.Run("a SkipRoles backup applies the carried assignments", func(t *testing.T) {
		calls := drive(t, "Node-A", map[string][]byte{"Node-A": blobA}, false, skip{roles: true}, carried)
		require.Len(t, calls, 1)
		assert.Equal(t, carried, calls[0].roles)
		assert.Equal(t, userBlob, calls[0].users)
	})

	t.Run("a custom-role blob is merged with the carried assignments", func(t *testing.T) {
		calls := drive(t, "Node-A", map[string][]byte{"Node-A": blobA}, false, skip{}, carried)
		require.Len(t, calls, 1)
		assert.JSONEq(t, `{
			"version": 1,
			"roles_policies": [["role:a","*","R","*"]],
			"grouping_policies": [["db:alice","role:admin"]]
		}`, string(calls[0].roles))
	})

	t.Run("class-less restore authorizes both whole stores and every ID they touch", func(t *testing.T) {
		const (
			backupID = "classless-blobs"
			node     = "Node-A"
		)
		meta := backup.DistributedBackupDescriptor{
			ID: backupID, StartedAt: time.Now().UTC(), Version: Version,
			ServerVersion: "1.23", Status: backup.Success, Leader: node,
			Nodes: map[string]*backup.NodeDescriptor{node: {Classes: nil}},
		}
		nodeMeta, err := json.Marshal(backup.BackupDescriptor{
			ID: backupID, Status: backup.Success, RbacBackups: blobA, UserBackups: userBlob,
		})
		require.NoError(t, err)

		fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
		recorder := &recordingRolesAndUsersRestorer{}
		fs.rolesAndUsers = recorder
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

		s := fs.scheduler()
		_, err = s.Restore(ctx, &models.Principal{Username: "test-user"}, &BackupRequest{
			ID: backupID, Backend: "gcs",
			UserRestoreOption: "all", RbacRestoreOption: "all",
		}, false)
		require.NoError(t, err)
		pr := &models.Principal{Username: "test-user"}
		// validateRestoreRequest checks the wildcards before reading the
		// descriptor's details, and Restore checks them again on the applied blobs.
		assert.Equal(t, []mocks.AuthZReq{
			{Principal: pr, Verb: authorization.CREATE, Resources: wholeStores, Method: mocks.MethodAuthorize},
			{Principal: pr, Verb: authorization.CREATE, Resources: wholeStores, Method: mocks.MethodAuthorize},
			{Principal: pr, Verb: authorization.CREATE, Resources: []string{"backups/users/alice"}, Method: mocks.MethodFilterAuthorizedResources},
			{Principal: pr, Verb: authorization.CREATE, Resources: []string{"backups/roles/a"}, Method: mocks.MethodFilterAuthorizedResources},
		}, fs.auth.(*mocks.FakeAuthorizer).Calls())
		require.Eventually(t, func() bool { return s.restorer.lastOp.get().Status == "" },
			10*time.Second, 10*time.Millisecond, "restore did not finish")
		calls := recorder.recorded()
		require.Len(t, calls, 1)
		assert.Equal(t, blobA, calls[0].roles)
		assert.Equal(t, userBlob, calls[0].users)
		assert.Equal(t, backup.Success, fs.backend.glMeta.Status)
	})
}

// TestRestoreIgnoresNodeMappingForUnknownNode pins that a nodeMapping entry
// naming a node the backup does not contain is simply unused. If the entry were
// applied, it would inject a nil descriptor under the new name; canCommit
// dereferences that when the descriptor records a leader, and fetchSchema trips
// over it when it does not.
func TestRestoreIgnoresNodeMappingForUnknownNode(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	tests := []struct {
		name   string
		leader string
	}{
		{name: "leader stamped, the shape every current server produces", leader: "Node-A"},
		{name: "no leader, the legacy shape", leader: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backupID := "ghost-mapping"
			nodeName := "Node-A"
			newNode := "new-node"
			meta := backup.DistributedBackupDescriptor{
				ID: backupID, StartedAt: time.Now().UTC(), Version: Version,
				ServerVersion: "1.23", Status: backup.Success, Leader: tt.leader,
				Nodes: map[string]*backup.NodeDescriptor{nodeName: {Classes: []string{"Movies"}}},
			}
			nodeMeta, err := json.Marshal(backup.BackupDescriptor{
				ID: backupID, Status: backup.Success,
				Classes: []backup.ClassDescriptor{{Name: "Movies"}},
			})
			require.NoError(t, err)

			fs := newFakeScheduler(newFakeNodeResolver([]string{nodeName, newNode}))
			fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
			fs.backend.On("GetObject", ctx, backupID, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
			fs.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
			fs.backend.On("GetObject", ctx, backupID+"/"+nodeName, BackupFile).Return(nodeMeta, nil)
			fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
			fs.backend.On("PutObject", mock.Anything, mock.Anything, GlobalRestoreFile, mock.Anything).Return(nil)
			fs.client.On("CanCommit", mock.Anything, nodeName, mock.Anything).
				Return(&CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: maxBooking(false)}, nil)
			fs.client.On("Commit", mock.Anything, nodeName, mock.Anything).Return(nil)
			fs.client.On("Status", mock.Anything, nodeName, mock.Anything).
				Return(&StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}, nil)

			s := fs.scheduler()
			_, err = s.Restore(ctx, nil, &BackupRequest{
				ID: backupID, Backend: "gcs", Include: []string{"Movies"},
				// "ghost" is not in the backup.
				NodeMapping: map[string]string{"ghost": newNode},
			}, false)
			require.NoError(t, err)
			require.Eventually(t, func() bool { return s.restorer.lastOp.get().Status == "" },
				10*time.Second, 10*time.Millisecond, "restore did not finish")

			assert.Equal(t, backup.Success, fs.backend.glMeta.Status)
			fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, newNode, mock.Anything)
		})
	}
}

// newDedupeGateScheduler wires a one-node scheduler whose create request can run to a successful commit.
func newDedupeGateScheduler(t *testing.T, id string, mode DedupeModeFunc, planner DedupePlanner) (*Scheduler, *fakeScheduler) {
	t.Helper()
	const cls, node = "Class-A", "N1"
	any := mock.Anything
	fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
	fs.dedupeMode = mode
	fs.dedupePlanner = planner
	fs.selector.On("ListClasses", any).Return([]string{cls})
	fs.selector.On("Backupable", any, []string{cls}).Return(nil)
	fs.selector.On("Shards", any, cls).Return([]string{node}, nil)
	fs.backend.On("HomeDir", any, any, any).Return("home/" + id)
	fs.backend.On("GetObject", any, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
	fs.backend.On("GetObject", any, id, BackupFile).Return(nil, backup.ErrNotFound{})
	fs.backend.On("GetObject", any, id+"/"+node, any).Return(marshalMeta(backup.BackupDescriptor{Status: backup.Success}), nil)
	fs.backend.On("Initialize", any, any).Return(nil)
	fs.backend.On("PutObject", any, id, GlobalBackupFile, any).Return(nil)
	fs.client.On("CanCommit", any, node, any).Return(&CanCommitResponse{Method: OpCreate, ID: id, Timeout: maxBooking(false), DedupeHonored: true}, nil)
	fs.client.On("Commit", any, node, any).Return(nil)
	fs.client.On("Status", any, node, any).Return(&StatusResponse{Status: backup.Success, ID: id, Method: OpCreate}, nil)
	fs.client.On("Abort", any, node, any).Return(nil)
	return fs.scheduler(), fs
}

func TestSchedulerBackupDedupeGate(t *testing.T) {
	const id = "gate"
	type outcome int
	const (
		proceeds outcome = iota
		flagOff
		unlicensed
		plannerMissing
	)
	cases := []struct {
		name        string
		mode        license.Mode
		withPlanner bool
		option      bool
		want        outcome
		wantPlanned bool
	}{
		{name: "off refuses the option with a planner", mode: license.FeatureOff, withPlanner: true, option: true, want: flagOff},
		{name: "off refuses the option without a planner", mode: license.FeatureOff, option: true, want: flagOff},
		{name: "unlicensed refuses the option", mode: license.FeatureUnlicensed, option: true, want: unlicensed},
		{name: "licensed plans the option", mode: license.FeatureLicensed, withPlanner: true, option: true, want: proceeds, wantPlanned: true},
		{name: "licensed without a planner refuses the option", mode: license.FeatureLicensed, option: true, want: plannerMissing},
		{name: "out-of-range mode refuses the option", mode: license.Mode(99), withPlanner: true, option: true, want: unlicensed},
		{name: "off without the option backs up", mode: license.FeatureOff, want: proceeds},
		{name: "unlicensed without the option backs up", mode: license.FeatureUnlicensed, want: proceeds},
		{name: "licensed without the option backs up", mode: license.FeatureLicensed, withPlanner: true, want: proceeds},
		{name: "out-of-range mode without the option backs up", mode: license.Mode(99), want: proceeds},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeDedupePlanner{plan: &DedupePlan{}}
			var planner DedupePlanner
			if tc.withPlanner {
				planner = fake
			}
			s, fs := newDedupeGateScheduler(t, id, fixedDedupeMode(tc.mode), planner)

			resp, err := s.Backup(context.Background(), nil, &BackupRequest{ID: id, Backend: "s3", Include: []string{"Class-A"}, DedupeReplicas: tc.option})

			if tc.want == proceeds {
				require.NoError(t, err)
				require.NotNil(t, resp)
				require.Eventually(t, func() bool { return s.backupper.lastOp.get().ID == "" }, 5*time.Second, 10*time.Millisecond)
				assert.Equal(t, backup.Success, fs.backend.globalMetaStatus())
				if tc.wantPlanned {
					assert.Len(t, fake.recordedCalls(), 1)
				} else {
					assert.Empty(t, fake.recordedCalls())
				}
				return
			}
			require.Error(t, err)
			assert.Nil(t, resp)
			assert.Empty(t, fake.recordedCalls())
			fs.backend.AssertNotCalled(t, "Initialize", mock.Anything, mock.Anything)
			fs.backend.AssertNotCalled(t, "PutObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
			switch tc.want {
			case flagOff:
				assert.ErrorContains(t, err, "BACKUP_DEDUPE_ENABLED")
				assert.IsType(t, backup.ErrUnprocessable{}, err)
				assert.NotErrorIs(t, err, license.ErrRequired)
			case unlicensed:
				assert.ErrorIs(t, err, license.ErrRequired)
				assert.ErrorAs(t, err, &authzerrors.Forbidden{})
				assert.False(t, errors.As(err, &backup.ErrUnprocessable{}))
				assert.NotContains(t, err.Error(), ":")
			case plannerMissing:
				assert.ErrorIs(t, err, errDedupePlannerMissing)
				assert.NotErrorIs(t, err, license.ErrRequired)
				assert.False(t, errors.As(err, &backup.ErrUnprocessable{}))
			case proceeds:
			}
		})
	}
}

func TestSchedulerBackupDedupeGateAfterAuthorization(t *testing.T) {
	const id = "gate-authz"
	cases := []struct {
		name        string
		mode        license.Mode
		withPlanner bool
	}{
		{name: "off", mode: license.FeatureOff},
		{name: "unlicensed", mode: license.FeatureUnlicensed},
		{name: "licensed", mode: license.FeatureLicensed, withPlanner: true},
		{name: "licensed without a planner", mode: license.FeatureLicensed},
		{name: "out-of-range mode", mode: license.Mode(99)},
	}
	for _, tc := range cases {
		for _, include := range [][]string{nil, {"Class-A"}} {
			t.Run(fmt.Sprintf("%s include %v", tc.name, include), func(t *testing.T) {
				fake := &fakeDedupePlanner{plan: &DedupePlan{}}
				var planner DedupePlanner
				if tc.withPlanner {
					planner = fake
				}
				s, fs := newDedupeGateScheduler(t, id, fixedDedupeMode(tc.mode), planner)
				principal := &models.Principal{Username: "intruder"}
				fs.auth.(*mocks.FakeAuthorizer).SetErr(authzerrors.NewForbidden(principal, authorization.CREATE, authorization.Backups()...))

				resp, err := s.Backup(context.Background(), principal, &BackupRequest{ID: id, Backend: "s3", Include: include, DedupeReplicas: true})

				require.Error(t, err)
				assert.Nil(t, resp)
				assert.ErrorAs(t, err, &authzerrors.Forbidden{})
				assert.NotErrorIs(t, err, license.ErrRequired)
				assert.NotErrorIs(t, err, errDedupePlannerMissing)
				assert.NotContains(t, err.Error(), "BACKUP_DEDUPE_ENABLED")
				assert.NotContains(t, err.Error(), "license")
				assert.Empty(t, fake.recordedCalls())
				fs.backend.AssertNotCalled(t, "Initialize", mock.Anything, mock.Anything)
				fs.backend.AssertNotCalled(t, "PutObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			})
		}
	}
}

func fixedDedupeMode(mode license.Mode) DedupeModeFunc {
	return func() license.Mode { return mode }
}

func TestSchedulerBackupDedupeGateFollowsRuntimeMode(t *testing.T) {
	const id = "gate-runtime"
	var mode atomic.Int32
	planner := &fakeDedupePlanner{plan: &DedupePlan{}}
	s, fs := newDedupeGateScheduler(t, id, func() license.Mode { return license.Mode(mode.Load()) }, planner)

	isUnprocessable := func(t *testing.T, err error) { assert.IsType(t, backup.ErrUnprocessable{}, err) }
	isLicenseRequired := func(t *testing.T, err error) { assert.ErrorIs(t, err, license.ErrRequired) }
	steps := []struct {
		name      string
		mode      license.Mode
		wantErrIs func(t *testing.T, err error)
	}{
		{name: "off refuses", mode: license.FeatureOff, wantErrIs: isUnprocessable},
		{name: "turned on proceeds", mode: license.FeatureLicensed},
		{name: "unlicensed refuses", mode: license.FeatureUnlicensed, wantErrIs: isLicenseRequired},
		{name: "turned off refuses again", mode: license.FeatureOff, wantErrIs: isUnprocessable},
		{name: "turned on again proceeds", mode: license.FeatureLicensed},
	}
	planned := 0
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			mode.Store(int32(step.mode))

			resp, err := s.Backup(context.Background(), nil, &BackupRequest{ID: id, Backend: "s3", Include: []string{"Class-A"}, DedupeReplicas: true})

			if step.wantErrIs != nil {
				require.Error(t, err)
				assert.Nil(t, resp)
				step.wantErrIs(t, err)
				assert.Len(t, planner.recordedCalls(), planned)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.Eventually(t, func() bool { return s.backupper.lastOp.get().ID == "" }, 5*time.Second, 10*time.Millisecond)
			assert.Equal(t, backup.Success, fs.backend.globalMetaStatus())
			planned++
			assert.Len(t, planner.recordedCalls(), planned)
		})
	}
}

func TestSchedulerBackupDedupeNilModeIsOff(t *testing.T) {
	const id = "gate-nil-mode"
	planner := &fakeDedupePlanner{plan: &DedupePlan{}}
	s, fs := newDedupeGateScheduler(t, id, nil, planner)

	resp, err := s.Backup(context.Background(), nil, &BackupRequest{ID: id, Backend: "s3", Include: []string{"Class-A"}, DedupeReplicas: true})

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.IsType(t, backup.ErrUnprocessable{}, err)
	assert.ErrorContains(t, err, "backup_dedupe_enabled")
	assert.Empty(t, planner.recordedCalls())
	fs.backend.AssertNotCalled(t, "Initialize", mock.Anything, mock.Anything)
}

func TestSchedulerBackupDedupeInFlightSurvivesFlagOff(t *testing.T) {
	const id = "gate-in-flight"
	var mode atomic.Int32
	mode.Store(int32(license.FeatureLicensed))
	planner := &fakeDedupePlanner{plan: &DedupePlan{}, onPlan: func() { mode.Store(int32(license.FeatureOff)) }}
	s, fs := newDedupeGateScheduler(t, id, func() license.Mode { return license.Mode(mode.Load()) }, planner)

	resp, err := s.Backup(context.Background(), nil, &BackupRequest{ID: id, Backend: "s3", Include: []string{"Class-A"}, DedupeReplicas: true})

	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, license.FeatureOff, license.Mode(mode.Load()))
	require.Eventually(t, func() bool { return s.backupper.lastOp.get().ID == "" }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, backup.Success, fs.backend.globalMetaStatus())
	assert.Len(t, planner.recordedCalls(), 1)
}

// startPlanningBackup drives a dedupe create into its convergence wait and returns its result channel.
func startPlanningBackup(t *testing.T, id string) (*Scheduler, *fakeScheduler, *fakeDedupePlanner, chan error) {
	t.Helper()
	const cls = "Class1"
	fs := newFakeScheduler(&fakeNodeResolver{hosts: map[string]string{"N1": "h1", "N2": "h2"}, leader: "N1"})
	fs.selector.On("Backupable", mock.Anything, []string{cls}).Return(nil)
	fs.selector.On("Shards", mock.Anything, cls).Return([]string{"N1", "N2"}, nil)
	fs.selector.On("ListClasses", mock.Anything).Return([]string{cls})
	fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("home/")
	fs.backend.On("GetObject", mock.Anything, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
	fs.backend.On("GetObject", mock.Anything, id, BackupFile).Return(nil, backup.ErrNotFound{})
	fs.backend.On("Initialize", mock.Anything, mock.Anything).Return(nil)
	fs.backend.On("PutObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	fs.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	planner := &fakeDedupePlanner{plan: &DedupePlan{}, blockUntilCancelled: true}
	fs.dedupeMode = fixedDedupeMode(license.FeatureLicensed)
	fs.dedupePlanner = planner
	s := fs.scheduler()

	errCh := make(chan error, 1)
	go func() {
		_, err := s.Backup(context.Background(), nil, &BackupRequest{
			Backend: "s3", ID: id, Include: []string{cls},
			DedupeReplicas: true, DedupeConvergenceTimeoutSeconds: 30,
		})
		errCh <- err
	}()
	require.Eventually(t, func() bool { return s.backupper.lastOp.get().ID == id },
		5*time.Second, 10*time.Millisecond, "backup never took the op slot")
	require.Eventually(t, func() bool { return len(planner.recordedCalls()) == 1 },
		5*time.Second, 10*time.Millisecond, "backup never started planning")
	return s, fs, planner, errCh
}

// expectPlanningCancelled asserts the create unwinds cancelled without ever booking participants.
func expectPlanningCancelled(t *testing.T, s *Scheduler, fs *fakeScheduler, planner *fakeDedupePlanner, errCh chan error) {
	t.Helper()
	select {
	case err := <-errCh:
		require.Error(t, err, "cancelled backup must not report success")
		require.IsType(t, backup.ErrUnprocessable{}, err)
		require.Contains(t, strings.ToLower(err.Error()), "cancel")
	case <-time.After(5 * time.Second):
		t.Fatal("backup still planning 5s after cancel; the signal never reached the create path")
	}
	require.True(t, planner.observedCancel(), "the planner's cancelled() never reported the cancel")
	fs.client.AssertNotCalled(t, "CanCommit", mock.Anything, mock.Anything, mock.Anything)
	require.Eventually(t, func() bool { return s.backupper.lastOp.get().ID == "" },
		5*time.Second, 10*time.Millisecond, "op slot not released after cancel")
}

func TestSchedulerCancelDuringDedupePlanning(t *testing.T) {
	const id = "cancel-mid-planning"
	cases := []struct {
		name   string
		cancel func(t *testing.T, s *Scheduler)
	}{
		{name: "user cancel requests it", cancel: func(t *testing.T, s *Scheduler) {
			require.NoError(t, s.Cancel(context.Background(), nil, "s3", id, "", ""))
			// The create can unwind and reset the op before this read.
			op := s.backupper.lastOp.get()
			require.True(t, op.CancelRequested || op.ID == "", "cancel was neither recorded on the op nor had the op unwound; op=%+v", op)
		}},
		{name: "slot status cancelled", cancel: func(t *testing.T, s *Scheduler) {
			s.backupper.lastOp.set(backup.Cancelled)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, fs, planner, errCh := startPlanningBackup(t, id)
			tc.cancel(t, s)
			expectPlanningCancelled(t, s, fs, planner, errCh)
		})
	}
}

// TestRemoteAbortCancelsCoordinatorCreatePlanning pins non-coordinator DELETE reaching a planning create.
func TestRemoteAbortCancelsCoordinatorCreatePlanning(t *testing.T) {
	const id = "cancel-remote-abort"
	s, fs, planner, errCh := startPlanningBackup(t, id)

	require.False(t, s.cancelCoordinatorOp(OpCreate, id, "foreign-attempt"))
	require.False(t, s.backupper.lastOp.get().CancelRequested)
	ownAttempt := s.backupper.lastOp.get().AttemptID
	require.NotEmpty(t, ownAttempt)
	require.False(t, s.cancelCoordinatorOp(OpCreate, id, ownAttempt),
		"the coordinator's own cleanup abort must not flag its op cancelled")
	require.False(t, s.backupper.lastOp.get().CancelRequested)
	require.False(t, s.cancelCoordinatorOp(OpRestore, id, ""))
	require.False(t, s.backupper.lastOp.get().CancelRequested)

	require.False(t, planner.observedCancel())
	require.True(t, s.cancelCoordinatorOp(OpCreate, id, ""))
	expectPlanningCancelled(t, s, fs, planner, errCh)
}

func TestCancelCoordinatorOpGuards(t *testing.T) {
	tests := []struct {
		name          string
		method        Op
		reqID, reqAtt string
		want          bool
	}{
		{"user cancel matches", OpCreate, "b1", "", true},
		{"own-attempt cleanup abort refused", OpCreate, "b1", "a1", false},
		{"foreign-attempt abort refused", OpCreate, "b1", "a2", false},
		{"restore refused", OpRestore, "b1", "", false},
		{"wrong id refused", OpCreate, "b2", "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fs := newFakeScheduler(&fakeNodeResolver{hosts: map[string]string{"N1": "h1"}})
			s := fs.scheduler()
			require.Empty(t, s.backupper.lastOp.renew("b1", "a1", "p", "", ""))
			require.Equal(t, tc.want, s.cancelCoordinatorOp(tc.method, tc.reqID, tc.reqAtt))
			require.Equal(t, backup.Started, s.backupper.lastOp.get().Status)
			require.Equal(t, tc.want, s.backupper.lastOp.get().CancelRequested)
		})
	}
}

// After DELETE a poll keeps reporting the running status until the CANCELED descriptor is durable, so restore validation can never disagree with it.
func TestSchedulerCancelPublishesCanceledOnlyAfterDescriptorWrite(t *testing.T) {
	var (
		ctx      = context.Background()
		cls      = "Class-A"
		node     = "N1"
		backupID = "cancel-window"
		any      = mock.Anything
	)
	fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
	fs.backend.serveWrittenGlobalBackupMeta = true
	fs.selector.On("ListClasses", any).Return([]string{cls})
	fs.selector.On("Backupable", any, []string{cls}).Return(nil)
	fs.selector.On("Shards", any, cls).Return([]string{node}, nil)
	fs.backend.On("HomeDir", any, any, any).Return("bucket/backups/" + backupID)
	fs.backend.On("GetObject", any, backupID, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
	fs.backend.On("GetObject", any, backupID, BackupFile).Return(nil, backup.ErrNotFound{})
	fs.backend.On("Initialize", any, any).Return(nil)
	fs.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(nil)
	fs.client.On("CanCommit", any, node, any).Return(&CanCommitResponse{Method: OpCreate, ID: backupID, Timeout: maxBooking(false)}, nil)
	fs.client.On("Commit", any, node, any).Return(nil)
	fs.client.On("Abort", any, node, any).Return(nil)

	statusEntered := make(chan struct{}, 1)
	statusGate := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-statusGate:
		default:
			close(statusGate)
		}
	})
	fs.client.On("Status", any, node, any).
		Run(func(mock.Arguments) {
			select {
			case statusEntered <- struct{}{}:
			default:
			}
			<-statusGate
		}).
		Return(&StatusResponse{Status: backup.Transferring, ID: backupID, Method: OpCreate}, nil)

	s := fs.scheduler()
	_, err := s.Backup(ctx, nil, &BackupRequest{ID: backupID, Backend: "s3", Include: []string{cls}})
	require.NoError(t, err)
	select {
	case <-statusEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("commit never reached its polling loop")
	}

	require.NoError(t, s.Cancel(ctx, nil, "s3", backupID, "", ""))
	st, err := s.BackupStatus(ctx, nil, "s3", backupID, "", "")
	require.NoError(t, err)
	require.Equal(t, backup.Started, st.Status, "a poll must not read CANCELED before the descriptor write")
	require.Equal(t, backup.Started, fs.backend.globalMetaStatus())

	close(statusGate)
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, err := s.BackupStatus(ctx, nil, "s3", backupID, "", "")
		require.NoError(t, err)
		if st.Status == backup.Cancelled {
			require.Equal(t, backup.Cancelled, fs.backend.globalMetaStatus(), "a poll read CANCELED before the descriptor did")
			break
		}
		require.Equal(t, backup.Started, st.Status)
		require.True(t, time.Now().Before(deadline), "cancellation never completed")
		time.Sleep(10 * time.Millisecond)
	}

	require.Eventually(t, func() bool { return s.backupper.lastOp.get().ID == "" }, 5*time.Second, 10*time.Millisecond)
	_, err = s.Restore(ctx, nil, &BackupRequest{ID: backupID, Backend: "s3"}, false)
	require.Error(t, err)
	require.IsType(t, backup.ErrUnprocessable{}, err)
	require.ErrorContains(t, err, "status: "+string(backup.Cancelled))
	require.NotContains(t, err.Error(), "status: "+string(backup.Started))
}

// When the CANCELED descriptor write fails, polls keep reporting STARTED so they never contradict restore validation reading the stale descriptor.
func TestSchedulerCancelKeepsStartedWhenDescriptorWriteFails(t *testing.T) {
	var (
		ctx      = context.Background()
		cls      = "Class-A"
		node     = "N1"
		backupID = "cancel-put-meta-fails"
		any      = mock.Anything
	)
	fs := newFakeScheduler(newFakeNodeResolver([]string{node}))
	fs.backend.serveWrittenGlobalBackupMeta = true
	fs.selector.On("ListClasses", any).Return([]string{cls})
	fs.selector.On("Backupable", any, []string{cls}).Return(nil)
	fs.selector.On("Shards", any, cls).Return([]string{node}, nil)
	fs.backend.On("HomeDir", any, any, any).Return("bucket/backups/" + backupID)
	fs.backend.On("GetObject", any, backupID, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
	fs.backend.On("GetObject", any, backupID, BackupFile).Return(nil, backup.ErrNotFound{})
	fs.backend.On("Initialize", any, any).Return(nil)
	fs.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(nil).Once()
	fs.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(ErrAny)
	fs.client.On("CanCommit", any, node, any).Return(&CanCommitResponse{Method: OpCreate, ID: backupID, Timeout: maxBooking(false)}, nil)
	fs.client.On("Commit", any, node, any).Return(nil)
	fs.client.On("Abort", any, node, any).Return(nil)

	statusEntered := make(chan struct{}, 1)
	statusGate := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-statusGate:
		default:
			close(statusGate)
		}
	})
	fs.client.On("Status", any, node, any).
		Run(func(mock.Arguments) {
			select {
			case statusEntered <- struct{}{}:
			default:
			}
			<-statusGate
		}).
		Return(&StatusResponse{Status: backup.Transferring, ID: backupID, Method: OpCreate}, nil)

	s := fs.scheduler()
	_, err := s.Backup(ctx, nil, &BackupRequest{ID: backupID, Backend: "s3", Include: []string{cls}})
	require.NoError(t, err)
	select {
	case <-statusEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("commit never reached its polling loop")
	}

	require.NoError(t, s.Cancel(ctx, nil, "s3", backupID, "", ""))
	close(statusGate)
	require.Eventually(t, func() bool { return s.backupper.lastOp.get().ID == "" }, 5*time.Second, 10*time.Millisecond)

	st, err := s.BackupStatus(ctx, nil, "s3", backupID, "", "")
	require.NoError(t, err)
	require.Equal(t, backup.Started, st.Status, "an unwritten cancellation must not be served as CANCELED")
	require.Equal(t, backup.Started, fs.backend.globalMetaStatus())

	_, err = s.Restore(ctx, nil, &BackupRequest{ID: backupID, Backend: "s3"}, false)
	require.Error(t, err)
	require.ErrorContains(t, err, "status: "+string(backup.Started))
}

func TestValidateBackupRequestBaseChainFloor(t *testing.T) {
	t.Parallel()
	var (
		cls = "C1"
		ctx = context.Background()
		id  = "chain-floor-1"
	)
	designations := map[string]map[string]string{cls: {"s1": "N2"}, "Unselected": {"s9": "N1"}}
	for _, tc := range []struct {
		name             string
		baseVersion      string
		baseDedupe       bool
		baseStatus       backup.Status
		baseDesignations map[string]map[string]string
		noCompression    bool
		missingBase      bool
		want             bool
		wantDesignations map[string]map[string]string
		wantErr          string
	}{
		{name: "deduped base pins the floor", baseVersion: "3.0", baseDedupe: true, want: true},
		{name: "legacy base keeps the legacy floor", baseVersion: "2.1", want: false},
		{name: "pre-zstd base without compression field resolves as gzip", baseVersion: "2.0", noCompression: true, want: false},
		{name: "missing base refused", missingBase: true, wantErr: "could not fetch base backup"},
		{name: "unsuccessful base refused", baseVersion: "2.1", baseStatus: backup.Started, wantErr: `has status "STARTED"`},
		{name: "deduped base designations captured verbatim", baseVersion: "3.0", baseDedupe: true, baseDesignations: designations, want: true, wantDesignations: designations},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fs := newFakeScheduler(nil)
			fs.selector.On("ListClasses", ctx).Return([]string{cls})
			fs.selector.On("Backupable", ctx, []string{cls}).Return(nil)
			fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("root/" + id)
			fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
			fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})
			if tc.missingBase {
				fs.backend.On("GetObject", ctx, "base-1", GlobalBackupFile).Return(nil, backup.ErrNotFound{})
			} else {
				status := tc.baseStatus
				if status == "" {
					status = backup.Success
				}
				baseMeta := backup.DistributedBackupDescriptor{
					ID: "base-1", StartedAt: time.Now().Add(-time.Hour), Status: status,
					Version: tc.baseVersion, ServerVersion: "1.35", DedupeReplicas: tc.baseDedupe,
					DedupeDesignations: tc.baseDesignations,
				}
				if !tc.noCompression {
					baseMeta.CompressionType = backup.CompressionGZIP
				}
				fs.backend.On("GetObject", ctx, "base-1", GlobalBackupFile).Return(marshalCoordinatorMeta(baseMeta), nil)
			}

			s := fs.scheduler()
			store := coordStore{objectStore{fs.backend, id, "", "", ""}}
			sel, err := s.validateBackupRequest(ctx, store, nil, &BackupRequest{
				ID: id, Backend: "s3", Include: []string{cls}, BaseBackupID: "base-1",
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, sel.baseChainDeduped)
			assert.Equal(t, tc.wantDesignations, sel.baseDesignations)
		})
	}
}

// A class include list made only of wildcards that match nothing must not fall
// through to every class: the authorization check saw only the pattern, and a
// backup or restore of every class is not what was asked for.
func TestIncludeWildcardMiss(t *testing.T) {
	t.Parallel()
	var (
		ctx  = context.Background()
		id   = "wildcard-miss"
		path = "bucket/backups/" + id
	)

	t.Run("backup", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		fs.selector.On("ListClasses", ctx).Return([]string{"C1", "C2"})
		fs.selector.On("Backupable", ctx, mock.Anything).Return(nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(nil, backup.ErrNotFound{})
		fs.backend.On("GetObject", ctx, id, BackupFile).Return(nil, backup.ErrNotFound{})
		store := coordStore{objectStore{fs.backend, id, "", "", ""}}

		selection, err := fs.scheduler().validateBackupRequest(ctx, store, nil, &BackupRequest{
			ID: id, Backend: "s3", Include: []string{"Zzz*"},
		})
		require.Error(t, err, "resolved classes: %v", selection.classes)
		assert.Contains(t, err.Error(), "Zzz*")
	})

	t.Run("restore", func(t *testing.T) {
		fs := newFakeScheduler(nil)
		meta := backup.DistributedBackupDescriptor{
			ID:            id,
			StartedAt:     time.Now().UTC(),
			Version:       Version,
			ServerVersion: "1.23",
			Status:        backup.Success,
			Nodes:         map[string]*backup.NodeDescriptor{"Node-1": {Classes: []string{"C1", "C2"}}},
		}
		fs.backend.On("GetObject", ctx, id, GlobalBackupFile).Return(marshalCoordinatorMeta(meta), nil)
		fs.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		store := coordStore{objectStore{fs.backend, id, "", "", ""}}

		got, err := fs.scheduler().validateRestoreRequest(ctx, store, nil, &BackupRequest{
			ID: id, Backend: "s3", Include: []string{"Zzz*"},
		})
		var classes []string
		if got != nil {
			classes = got.Classes()
		}
		require.Error(t, err, "resolved classes: %v", classes)
		assert.Contains(t, err.Error(), "Zzz*")
	})
}
