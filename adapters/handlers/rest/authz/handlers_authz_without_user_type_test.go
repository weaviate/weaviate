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

package authz

import (
	"testing"

	"github.com/go-openapi/runtime/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/authz"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

// withoutUserTypeAPI wires the handlers through SetupHandlers for the static
// API-key user "alice", so a test also covers which flag reaches which handler.
func withoutUserTypeAPI(t *testing.T, authorizer authorization.Authorizer, controller ControllerAndGetUsers, namespacesEnabled bool,
	disableLookups, disableAssignments *configRuntime.DynamicValue[bool], metrics *monitoring.PrometheusMetrics,
) *operations.WeaviateAPI {
	t.Helper()
	logger, _ := test.NewNullLogger()

	api := &operations.WeaviateAPI{}
	SetupHandlers(api, controller, nil, config.StaticAPIKey{Enabled: true, Users: []string{"alice"}}, config.OIDC{},
		rbacconf.Config{Enabled: true}, namespacesEnabled, disableLookups, disableAssignments, metrics, authorizer, logger)
	return api
}

func TestRoleLookupsWithoutUserTypeGone(t *testing.T) {
	principal := &models.Principal{Username: "admin", UserType: models.UserTypeInputDb}
	endpoints := []struct {
		name     string
		call     func(api *operations.WeaviateAPI) middleware.Responder
		wantOK   middleware.Responder
		wantGone middleware.Responder
	}{
		{
			name: "roles for user",
			call: func(api *operations.WeaviateAPI) middleware.Responder {
				return api.AuthzGetRolesForUserDeprecatedHandler.Handle(
					authz.GetRolesForUserDeprecatedParams{HTTPRequest: req, ID: "alice"}, principal)
			},
			wantOK:   &authz.GetRolesForUserDeprecatedOK{},
			wantGone: &authz.GetRolesForUserDeprecatedGone{},
		},
		{
			name: "users for role",
			call: func(api *operations.WeaviateAPI) middleware.Responder {
				return api.AuthzGetUsersForRoleDeprecatedHandler.Handle(
					authz.GetUsersForRoleDeprecatedParams{HTTPRequest: req, ID: "reader"}, principal)
			},
			wantOK:   &authz.GetUsersForRoleDeprecatedOK{},
			wantGone: &authz.GetUsersForRoleDeprecatedGone{},
		},
	}
	for _, e := range endpoints {
		t.Run(e.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			authorizer.On("Authorize", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			controller := NewMockControllerAndGetUsers(t)
			controller.On("GetRolesForUserOrGroup", "alice", mock.Anything, false).Return(map[string][]authorization.Policy{}, nil).Maybe()
			controller.On("GetUsersOrGroupForRole", "reader", mock.Anything, false).Return([]string{}, nil).Maybe()

			disableLookups := configRuntime.NewDynamicValue(false)
			api := withoutUserTypeAPI(t, authorizer, controller, false, disableLookups, configRuntime.NewDynamicValue(true), nil)
			require.IsType(t, e.wantOK, e.call(api))

			require.NoError(t, disableLookups.SetValue(true))
			require.IsType(t, e.wantGone, e.call(api))

			// These mocks expect no call, so a permission check or a lookup before the 410 fails the test.
			api = withoutUserTypeAPI(t, authorization.NewMockAuthorizer(t), NewMockControllerAndGetUsers(t), true, nil, nil, nil)
			require.IsType(t, e.wantGone, e.call(api))
		})
	}
}

func TestRoleAssignmentsWithoutUserType(t *testing.T) {
	principal := &models.Principal{Username: "admin", UserType: models.UserTypeInputDb}
	roles := []string{"reader"}
	assign := func(api *operations.WeaviateAPI, userType models.UserTypeInput) middleware.Responder {
		return api.AuthzAssignRoleToUserHandler.Handle(authz.AssignRoleToUserParams{
			HTTPRequest: req, ID: "alice", Body: authz.AssignRoleToUserBody{Roles: roles, UserType: userType},
		}, principal)
	}
	revoke := func(api *operations.WeaviateAPI, userType models.UserTypeInput) middleware.Responder {
		return api.AuthzRevokeRoleFromUserHandler.Handle(authz.RevokeRoleFromUserParams{
			HTTPRequest: req, ID: "alice", Body: authz.RevokeRoleFromUserBody{Roles: roles, UserType: userType},
		}, principal)
	}
	tests := []struct {
		name               string
		call               func(api *operations.WeaviateAPI, userType models.UserTypeInput) middleware.Responder
		userType           models.UserTypeInput
		namespacesEnabled  bool
		disableAssignments bool
		// wantAssigned is empty where the request is refused.
		wantAssigned []authentication.AuthType
		want         middleware.Responder
		wantCount    float64
	}{
		{
			name: "assign, omitted", call: assign,
			wantAssigned: []authentication.AuthType{authentication.AuthTypeOIDC, authentication.AuthTypeDb},
			want:         &authz.AssignRoleToUserOK{}, wantCount: 1,
		},
		{name: "assign, omitted, flag set", call: assign, disableAssignments: true, want: &authz.AssignRoleToUserBadRequest{}, wantCount: 1},
		{name: "assign, omitted, namespaces enabled", call: assign, namespacesEnabled: true, want: &authz.AssignRoleToUserBadRequest{}, wantCount: 1},
		{
			name: "assign, set, flag set", call: assign, userType: models.UserTypeInputDb, disableAssignments: true,
			wantAssigned: []authentication.AuthType{authentication.AuthTypeDb}, want: &authz.AssignRoleToUserOK{},
		},
		{name: "revoke, omitted, flag set", call: revoke, disableAssignments: true, want: &authz.RevokeRoleFromUserBadRequest{}, wantCount: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// A refused request must reach neither mock.
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			if len(tt.wantAssigned) > 0 {
				authorizer.On("Authorize", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
				controller.On("GetRoles", "reader").Return(map[string][]authorization.Policy{"reader": {}}, nil)
			}
			for _, userType := range tt.wantAssigned {
				controller.On("AddRolesForUser", conv.UserNameWithTypeFromId("alice", userType), roles).Return(nil).Once()
			}

			metrics := &monitoring.PrometheusMetrics{Registerer: prometheus.NewPedanticRegistry()}
			// The flag starts off and is set after the handlers are wired, as
			// a runtime override does.
			disableAssignments := configRuntime.NewDynamicValue(false)
			api := withoutUserTypeAPI(t, authorizer, controller, tt.namespacesEnabled, configRuntime.NewDynamicValue(true), disableAssignments, metrics)
			require.NoError(t, disableAssignments.SetValue(tt.disableAssignments))

			require.IsType(t, tt.want, tt.call(api, tt.userType))

			counter, err := newRoleAssignmentsWithoutUserTypeCounter(metrics)
			require.NoError(t, err)
			require.Equal(t, tt.wantCount, testutil.ToFloat64(counter))
		})
	}
}
