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

package rest

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/authz"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/adminlist"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
)

func Test_DummyAuthorizer(t *testing.T) {
	t.Run("when no authz is configured", func(t *testing.T) {
		authorizer := authorization.DummyAuthorizer{}

		t.Run("any request is allowed", func(t *testing.T) {
			err := authorizer.Authorize(context.Background(), nil, "delete", "the/world")
			assert.Nil(t, err)
		})
	})
}

func Test_AdminListAuthorizer(t *testing.T) {
	t.Run("when adminlist is configured", func(t *testing.T) {
		cfg := config.Config{
			Authorization: config.Authorization{
				AdminList: adminlist.Config{
					Enabled: true,
					Users:   []string{"user1"},
				},
			},
		}

		authorizer := adminlist.New(cfg.Authorization.AdminList)
		t.Run("admin requests are allowed", func(t *testing.T) {
			err := authorizer.Authorize(context.Background(), &models.Principal{Username: "user1"}, "delete", "the/world")
			assert.Nil(t, err)
		})

		t.Run("non admin requests are allowed", func(t *testing.T) {
			err := authorizer.Authorize(context.Background(), &models.Principal{Username: "user2"}, "delete", "the/world")
			assert.NotNil(t, err)
		})
	})
}

func TestConfigureAuthorizer(t *testing.T) {
	const (
		aliceRow = "g, db:alice, role:custom\n"
		// encoding/csv refuses a bare quote, so loading this file fails.
		brokenRow = "g, db:al\"ice, role:custom\n"
	)
	rbacOn := config.Authorization{Rbac: rbacconf.Config{Enabled: true}}

	tests := []struct {
		name           string
		authz          config.Authorization
		policy         string
		policyVersion  string
		wantErr        bool
		wantAuthorizer any
		wantStore      bool
		wantFileKept   bool
	}{
		{name: "RBAC enabled", authz: rbacOn, policy: aliceRow, policyVersion: "1.39.0", wantStore: true},
		{name: "RBAC enabled, broken policy file", authz: rbacOn, policy: brokenRow, policyVersion: "1.39.0", wantErr: true},
		{
			name: "RBAC disabled", policy: aliceRow, policyVersion: "1.39.0",
			wantAuthorizer: &authorization.DummyAuthorizer{}, wantStore: true,
		},
		{
			name: "adminlist", authz: config.Authorization{AdminList: adminlist.Config{Enabled: true}},
			policy: aliceRow, policyVersion: "1.39.0",
			wantAuthorizer: &adminlist.Authorizer{}, wantStore: true,
		},
		{
			name: "RBAC disabled, broken policy file", policy: brokenRow, policyVersion: "1.39.0",
			wantAuthorizer: &authorization.DummyAuthorizer{}, wantFileKept: true,
		},
		{
			name: "RBAC disabled, broken version file", policy: aliceRow, policyVersion: "unknown",
			wantAuthorizer: &authorization.DummyAuthorizer{}, wantFileKept: true,
		},
		{
			name: "RBAC disabled, policy file from before v1.30", policy: "g, user:alice, role:custom\n",
			wantAuthorizer: &authorization.DummyAuthorizer{}, wantFileKept: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, hook := test.NewNullLogger()
			dataPath := t.TempDir()
			rbacDir := filepath.Join(dataPath, config.DefaultRaftDir, "rbac")
			policyFile := filepath.Join(rbacDir, "policy.csv")
			require.NoError(t, os.MkdirAll(rbacDir, 0o755))
			require.NoError(t, os.WriteFile(policyFile, []byte(tt.policy), 0o644))
			if tt.policyVersion != "" {
				require.NoError(t, os.WriteFile(filepath.Join(rbacDir, "version"), []byte(tt.policyVersion), 0o644))
			}
			appState := &state.State{
				Logger: logger,
				ServerConfig: &config.WeaviateConfig{Config: config.Config{
					Persistence:   config.Persistence{DataPath: dataPath},
					Authorization: tt.authz,
				}},
			}

			err := configureAuthorizer(appState)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)

			if tt.authz.Rbac.Enabled {
				assert.Same(t, appState.RBACStore, appState.RBAC)
				assert.Same(t, appState.RBACStore, appState.Authorizer)
				assert.Same(t, appState.RBACStore, appState.AuthzController)
			} else {
				assert.IsType(t, tt.wantAuthorizer, appState.Authorizer)
				assert.Nil(t, appState.RBAC)
				assert.Nil(t, appState.AuthzController)
			}
			if tt.wantStore {
				require.NotNil(t, appState.RBACStore)
				roles, err := appState.RBACStore.GetRolesForUserOrGroup("alice", authentication.AuthTypeDb, false)
				require.NoError(t, err)
				assert.Contains(t, roles, "custom")
			} else {
				assert.Nil(t, appState.RBACStore)
				assert.Len(t, hook.AllEntries(), 1)
			}
			if tt.wantFileKept {
				kept, err := os.ReadFile(policyFile)
				require.NoError(t, err)
				assert.Equal(t, tt.policy, string(kept))
			}
		})
	}
}

func TestRoleAPIController(t *testing.T) {
	raft := authz.NewMockControllerAndGetUsers(t)
	assert.Same(t, raft, roleAPIController(true, raft))
	assert.Equal(t, authz.InertController{Users: raft}, roleAPIController(false, raft))
}
