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
	"fmt"
	"testing"

	"github.com/weaviate/weaviate/usecases/auth/authentication"

	"github.com/stretchr/testify/mock"

	"github.com/go-openapi/runtime/middleware"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/authz"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
)

func TestGetUsersForRoleSuccess(t *testing.T) {
	authorizer := authorization.NewMockAuthorizer(t)
	controller := NewMockControllerAndGetUsers(t)
	logger, _ := test.NewNullLogger()

	principal := &models.Principal{Username: "user1", UserType: models.UserTypeInputOidc}
	params := authz.GetUsersForRoleParams{
		ID:          "testuser",
		HTTPRequest: req,
	}

	expectedUsers := []string{"user1", "user2"}
	expectedResponse := []*authz.GetUsersForRoleOKBodyItems0{
		{UserID: expectedUsers[0], UserType: models.NewUserTypeOutput(models.UserTypeOutputOidc)},
		{UserID: expectedUsers[1], UserType: models.NewUserTypeOutput(models.UserTypeOutputOidc)},
		{UserID: expectedUsers[0], UserType: models.NewUserTypeOutput(models.UserTypeOutputDbEnvUser)},
		{UserID: expectedUsers[1], UserType: models.NewUserTypeOutput(models.UserTypeOutputDbEnvUser)},
	}

	authorizer.On("Authorize", mock.Anything, principal, authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_ALL), authorization.Roles(params.ID)[0]).Return(nil)
	for _, user := range authorization.Users(expectedUsers...) {
		authorizer.On("AuthorizeSilent", mock.Anything, principal, authorization.READ, user).Return(nil)
	}
	controller.On("GetUsersOrGroupForRole", params.ID, authentication.AuthTypeDb, false).Return(expectedUsers, nil)
	controller.On("GetUsersOrGroupForRole", params.ID, authentication.AuthTypeOIDC, false).Return(expectedUsers, nil)
	controller.On("GetUsers", expectedUsers[0], expectedUsers[1]).Return(nil, nil)

	h := &authZHandlers{
		authorizer: authorizer,
		controller: controller,
		logger:     logger,
	}
	res := h.getUsersForRole(params, principal)
	parsed, ok := res.(*authz.GetUsersForRoleOK)
	assert.True(t, ok)
	assert.NotNil(t, parsed)
	assert.Equal(t, expectedResponse, parsed.Payload)
}

func TestGetUsersForRoleForbidden(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.GetUsersForRoleParams
		principal     *models.Principal
		authorizeErr  error
		skipAuthZ     bool
		expectedError string
	}

	tests := []testCase{
		{
			name: "authorization error",
			params: authz.GetUsersForRoleParams{
				ID:          "testRole",
				HTTPRequest: req,
			},
			principal:     &models.Principal{Username: "user1"},
			authorizeErr:  fmt.Errorf("authorization error"),
			expectedError: "authorization error",
		},
		{
			name: "root",
			params: authz.GetUsersForRoleParams{
				ID:          "root",
				HTTPRequest: req,
			},
			skipAuthZ:     true,
			principal:     &models.Principal{Username: "user1"},
			expectedError: "modifying 'root' role or changing its assignments is not allowed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			if !tt.skipAuthZ {
				authorizer.On("Authorize", mock.Anything, tt.principal, authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_ALL), authorization.Roles(tt.params.ID)[0]).Return(tt.authorizeErr)
				if tt.authorizeErr != nil {
					authorizer.On("Authorize", mock.Anything, tt.principal, authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_MATCH), authorization.Roles(tt.params.ID)[0]).Return(tt.authorizeErr)
				}
			}

			h := &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
			}
			res := h.getUsersForRole(tt.params, tt.principal)
			parsed, ok := res.(*authz.GetUsersForRoleForbidden)
			assert.True(t, ok)

			if tt.expectedError != "" {
				assert.Contains(t, parsed.Payload.Error[0].Message, tt.expectedError)
			}
		})
	}
}

func TestRoleAssignmentsOfRootWithBlankRootUser(t *testing.T) {
	tests := []struct {
		name          string
		call          func(h *authZHandlers, principal *models.Principal) middleware.Responder
		wantOK        middleware.Responder
		wantForbidden middleware.Responder
	}{
		{
			name: "users for role",
			call: func(h *authZHandlers, principal *models.Principal) middleware.Responder {
				return h.getUsersForRole(authz.GetUsersForRoleParams{ID: authorization.Root, HTTPRequest: req}, principal)
			},
			wantOK:        &authz.GetUsersForRoleOK{},
			wantForbidden: &authz.GetUsersForRoleForbidden{},
		},
		{
			name: "users for role, deprecated",
			call: func(h *authZHandlers, principal *models.Principal) middleware.Responder {
				return h.getUsersForRoleDeprecated(authz.GetUsersForRoleDeprecatedParams{ID: authorization.Root, HTTPRequest: req}, principal)
			},
			wantOK:        &authz.GetUsersForRoleDeprecatedOK{},
			wantForbidden: &authz.GetUsersForRoleForbidden{},
		},
		{
			name: "groups for role",
			call: func(h *authZHandlers, principal *models.Principal) middleware.Responder {
				return h.getGroupsForRole(authz.GetGroupsForRoleParams{ID: authorization.Root, HTTPRequest: req}, principal)
			},
			wantOK:        &authz.GetGroupsForRoleOK{},
			wantForbidden: &authz.GetGroupsForRoleForbidden{},
		},
	}

	for _, tt := range tests {
		newHandler := func(t *testing.T) (*authZHandlers, *authorization.MockAuthorizer, *MockControllerAndGetUsers) {
			logger, _ := test.NewNullLogger()
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			return &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
				rbacconfig: rbacconf.Config{Enabled: true, RootUsers: []string{"alice", ""}},
			}, authorizer, controller
		}

		t.Run(tt.name+"/empty username", func(t *testing.T) {
			// The root check comes first, so the mocks expect no call.
			h, _, _ := newHandler(t)
			assert.IsType(t, tt.wantForbidden, tt.call(h, &models.Principal{}))
		})

		t.Run(tt.name+"/root user", func(t *testing.T) {
			h, authorizer, controller := newHandler(t)
			alice := &models.Principal{Username: "alice"}
			authorizer.On("Authorize", mock.Anything, alice, mock.Anything, authorization.Roles(authorization.Root)[0]).Return(nil)
			controller.On("GetUsersOrGroupForRole", authorization.Root, mock.Anything, mock.Anything).Return(nil, nil)
			controller.On("GetUsers").Return(nil, nil).Maybe()
			assert.IsType(t, tt.wantOK, tt.call(h, alice))
		})
	}
}

func TestGetUsersForRoleInternalServerError(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.GetUsersForRoleParams
		principal     *models.Principal
		getUsersErr   error
		expectedError string
	}

	tests := []testCase{
		{
			name: "internal server error",
			params: authz.GetUsersForRoleParams{
				ID:          "testRole",
				HTTPRequest: req,
			},
			principal:     &models.Principal{Username: "user1"},
			getUsersErr:   fmt.Errorf("internal server error"),
			expectedError: "internal server error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_ALL), authorization.Roles(tt.params.ID)[0]).Return(nil)

			controller.On("GetUsersOrGroupForRole", tt.params.ID, authentication.AuthTypeOIDC, false).Return(nil, tt.getUsersErr)

			h := &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
			}
			res := h.getUsersForRole(tt.params, tt.principal)
			parsed, ok := res.(*authz.GetUsersForRoleInternalServerError)
			assert.True(t, ok)

			if tt.expectedError != "" {
				assert.Contains(t, parsed.Payload.Error[0].Message, tt.expectedError)
			}
		})
	}
}

// TestGetUsersForRole_SameNameOtherType pins that OIDC user bob needs permission
// to see DB user bob in the list.
func TestGetUsersForRole_SameNameOtherType(t *testing.T) {
	const (
		role      = "testRole"
		user      = "bob"
		otherUser = "alice"
	)
	oidcEntry := &authz.GetUsersForRoleOKBodyItems0{UserID: user, UserType: models.NewUserTypeOutput(models.UserTypeOutputOidc)}
	dbEntry := &authz.GetUsersForRoleOKBodyItems0{UserID: user, UserType: models.NewUserTypeOutput(models.UserTypeOutputDbUser)}

	tests := []struct {
		name        string
		canReadUser bool
		dbUsers     []string
		oidcUsers   []string
		wantEntries []*authz.GetUsersForRoleOKBodyItems0
		wantNames   []string // the deprecated endpoint returns names without a type
	}{
		{
			name:      "oidc caller does not see the db user",
			dbUsers:   []string{user},
			wantNames: []string{},
		},
		{
			name:        "oidc caller sees only itself when others hold the role",
			dbUsers:     []string{user},
			oidcUsers:   []string{otherUser, user},
			wantEntries: []*authz.GetUsersForRoleOKBodyItems0{oidcEntry},
			wantNames:   []string{user},
		},
		{
			name:        "caller who may read users sees both, and the name once",
			canReadUser: true,
			dbUsers:     []string{user},
			oidcUsers:   []string{user},
			wantEntries: []*authz.GetUsersForRoleOKBodyItems0{oidcEntry, dbEntry},
			wantNames:   []string{user},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			principal := &models.Principal{Username: user, UserType: models.UserTypeInputOidc}
			var readUserErr error
			if !tt.canReadUser {
				readUserErr = fmt.Errorf("not allowed")
			}

			authorizer := authorization.NewMockAuthorizer(t)
			authorizer.On("Authorize", mock.Anything, principal, authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_ALL), authorization.Roles(role)[0]).Return(nil)
			for _, resource := range authorization.Users(user, otherUser) {
				authorizer.On("AuthorizeSilent", mock.Anything, principal, authorization.READ, resource).Return(readUserErr).Maybe()
			}

			controller := NewMockControllerAndGetUsers(t)
			controller.On("GetUsersOrGroupForRole", role, authentication.AuthTypeDb, false).Return(tt.dbUsers, nil)
			controller.On("GetUsersOrGroupForRole", role, authentication.AuthTypeOIDC, false).Return(tt.oidcUsers, nil)
			controller.On("GetUsers").Return(nil, nil).Maybe()
			controller.On("GetUsers", user).Return(map[string]apikey.UserView{user: {}}, nil).Maybe()

			logger, _ := test.NewNullLogger()
			h := &authZHandlers{authorizer: authorizer, controller: controller, logger: logger}

			res := h.getUsersForRole(authz.GetUsersForRoleParams{ID: role, HTTPRequest: req}, principal)
			parsed, ok := res.(*authz.GetUsersForRoleOK)
			require.True(t, ok, "got %T", res)
			assert.Equal(t, tt.wantEntries, []*authz.GetUsersForRoleOKBodyItems0(parsed.Payload))

			res = h.getUsersForRoleDeprecated(authz.GetUsersForRoleDeprecatedParams{ID: role, HTTPRequest: req}, principal)
			parsedDeprecated, ok := res.(*authz.GetUsersForRoleDeprecatedOK)
			require.True(t, ok, "got %T", res)
			require.Equal(t, tt.wantNames, parsedDeprecated.Payload)
		})
	}
}
