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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-openapi/loads"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/authz"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations"
	authzops "github.com/weaviate/weaviate/adapters/handlers/rest/operations/authz"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication/anonymous"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
)

func TestRoleAPIWithRBACListsRoles(t *testing.T) {
	api := &operations.WeaviateAPI{}
	logger, _ := test.NewNullLogger()
	controller := authz.NewMockControllerAndGetUsers(t)
	controller.On("GetRoles").Return(map[string][]authorization.Policy{"probeRole": {}}, nil).Once()
	authz.SetupHandlers(api, controller, config.StaticAPIKey{}, config.OIDC{}, rbacconf.Config{Enabled: true}, false, nil, &authorization.DummyAuthorizer{}, logger)

	params := authzops.GetRolesParams{HTTPRequest: httptest.NewRequest(http.MethodGet, "/v1/authz/roles", nil)}
	res := api.AuthzGetRolesHandler.Handle(params, &models.Principal{Username: "alice"})
	require.IsType(t, &authzops.GetRolesOK{}, res)
	roles := res.(*authzops.GetRolesOK).Payload
	require.Len(t, roles, 1)
	require.Equal(t, "probeRole", *roles[0].Name)
}

func TestRoleAPIWithoutRBAC(t *testing.T) {
	spec, err := loads.Embedded(SwaggerJSON, FlatSwaggerJSON)
	require.NoError(t, err)
	api := operations.NewWeaviateAPI(spec)
	api.OidcAuth = func(string, []string) (*models.Principal, error) {
		return &models.Principal{Username: "alice"}, nil
	}
	logger, _ := test.NewNullLogger()
	controller := authz.NewMockControllerAndGetUsers(t)
	authz.SetupHandlers(api, controller, config.StaticAPIKey{}, config.OIDC{}, rbacconf.Config{}, false, nil, &authorization.DummyAuthorizer{}, logger)
	setupAuthnHandlers(api, nil, rbacconf.Config{}, nil, false, logger)
	handler := api.Serve(makeSetupMiddlewares(&state.State{AnonymousAccess: anonymous.New(config.Config{})}))

	const permission = `{"action":"read_collections","collections":{"collection":"*"}}`
	const permissions = `{"name":"probeRole","permissions":[` + permission + `]}`
	const userRoles = `{"userType":"db","roles":["probeRole"]}`
	const groupRoles = `{"groupType":"oidc","roles":["probeRole"]}`
	for _, tt := range []struct{ method, path, body string }{
		{"POST", "/authz/roles", permissions},
		{"GET", "/authz/roles", ""},
		{"GET", "/authz/roles/probeRole", ""},
		{"DELETE", "/authz/roles/probeRole", ""},
		{"POST", "/authz/roles/probeRole/add-permissions", permissions},
		{"POST", "/authz/roles/probeRole/remove-permissions", permissions},
		{"POST", "/authz/roles/probeRole/has-permission", permission},
		{"GET", "/authz/roles/probeRole/users", ""},
		{"GET", "/authz/roles/probeRole/user-assignments", ""},
		{"GET", "/authz/roles/probeRole/group-assignments", ""},
		{"GET", "/authz/users/alice/roles", ""},
		{"GET", "/authz/users/alice/roles/db", ""},
		{"POST", "/authz/users/alice/assign", userRoles},
		{"POST", "/authz/users/alice/revoke", userRoles},
		{"POST", "/authz/groups/team/assign", groupRoles},
		{"POST", "/authz/groups/team/revoke", groupRoles},
		{"GET", "/authz/groups/team/roles/oidc", ""},
		{"GET", "/authz/groups/oidc", ""},
	} {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, "/v1"+tt.path, strings.NewReader(tt.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer test")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			require.Equal(t, http.StatusUnprocessableEntity, w.Code, w.Body.String())
			require.JSONEq(t, `{"error":[{"message":"role management is not enabled because RBAC is disabled on this cluster"}]}`, w.Body.String())
		})
	}

	t.Run("missing credentials still returns 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/authz/roles", nil)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		require.Equal(t, http.StatusUnauthorized, w.Code)
	})

	t.Run("own info remains available", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/users/own-info", nil)
		req.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), `"username":"alice"`)
	})
}
