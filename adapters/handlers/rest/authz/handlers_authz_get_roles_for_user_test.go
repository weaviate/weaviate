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
	"path/filepath"
	"testing"

	"github.com/weaviate/weaviate/usecases/auth/authentication"

	"github.com/stretchr/testify/mock"

	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/authz"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
)

func TestGetRolesForUserSuccess(t *testing.T) {
	authorizer := authorization.NewMockAuthorizer(t)
	controller := NewMockControllerAndGetUsers(t)
	logger, _ := test.NewNullLogger()

	policies := []authorization.Policy{
		{
			Resource: authorization.Collections("ABC")[0],
			Verb:     authorization.READ,
			Domain:   authorization.SchemaDomain,
		},
	}
	userType := models.UserTypeInputDb
	returnedPolices := map[string][]authorization.Policy{
		"testRole": policies,
	}
	truep := true
	falseP := false
	tests := []struct {
		name        string
		params      authz.GetRolesForUserParams
		principal   *models.Principal
		expectAuthz bool
	}{
		{
			name: "success",
			params: authz.GetRolesForUserParams{
				ID:               "testUser",
				UserType:         string(userType),
				HTTPRequest:      req,
				IncludeFullRoles: &truep,
			},
			principal:   &models.Principal{Username: "user1", UserType: models.UserTypeInputDb},
			expectAuthz: true,
		},
		{
			name: "success without roles",
			params: authz.GetRolesForUserParams{
				ID:               "testUser",
				UserType:         string(userType),
				IncludeFullRoles: &falseP,
				HTTPRequest:      req,
			},
			principal:   &models.Principal{Username: "user1", UserType: models.UserTypeInputDb},
			expectAuthz: true,
		},
		{
			name: "success for own user",
			params: authz.GetRolesForUserParams{
				ID:               "user1",
				UserType:         string(userType),
				IncludeFullRoles: &truep,
				HTTPRequest:      req,
			},
			principal:   &models.Principal{Username: "user1", UserType: models.UserTypeInputDb},
			expectAuthz: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.expectAuthz {
				authorizer.On("Authorize", mock.Anything, tt.principal, authorization.READ, authorization.Users(tt.params.ID)[0]).Return(nil)
				if *tt.params.IncludeFullRoles {
					authorizer.On("Authorize", mock.Anything, tt.principal, authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_ALL), authorization.Roles("testRole")[0]).Return(nil)
				}
			}
			controller.On("GetRolesForUserOrGroup", tt.params.ID, authentication.AuthTypeDb, false).Return(returnedPolices, nil)
			controller.On("GetUsers", tt.params.ID).Return(map[string]apikey.UserView{"testUser": {}}, nil)

			h := &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
			}
			res := h.getRolesForUser(tt.params, tt.principal)
			parsed, ok := res.(*authz.GetRolesForUserOK)
			assert.True(t, ok)
			assert.NotNil(t, parsed)

			permissions, err := conv.PoliciesToPermission(logger, policies...)
			assert.Nil(t, err)

			roles := []*models.Role{
				{
					Name:        String("testRole"),
					Permissions: permissions,
				},
			}
			expectedRoles := models.RolesListResponse(roles)
			if *tt.params.IncludeFullRoles {
				assert.Equal(t, expectedRoles, parsed.Payload)
			} else {
				assert.Nil(t, parsed.Payload[0].Permissions)
			}
			assert.Equal(t, *roles[0].Name, *parsed.Payload[0].Name)
		})
	}
}

func TestGetRolesForUserForbidden(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.GetRolesForUserParams
		principal     *models.Principal
		authorizeErr  error
		expectedError string
	}
	truep := true
	userType := models.UserTypeInputDb
	tests := []testCase{
		{
			name: "authorization error no access to role",
			params: authz.GetRolesForUserParams{
				ID:               "testUser",
				UserType:         string(userType),
				IncludeFullRoles: &truep,
				HTTPRequest:      req,
			},
			principal:     &models.Principal{Username: "user1", UserType: userType},
			authorizeErr:  fmt.Errorf("authorization error"),
			expectedError: "authorization error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			returnedPolices := map[string][]authorization.Policy{
				"testRole": {
					{
						Resource: authorization.Collections("ABC")[0],
						Verb:     authorization.READ,
						Domain:   authorization.SchemaDomain,
					},
				},
			}
			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.READ, authorization.Users(tt.params.ID)[0]).Return(nil)

			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_ALL), authorization.Roles("testRole")[0]).Return(tt.authorizeErr)
			if tt.authorizeErr != nil {
				authorizer.On("Authorize", mock.Anything, tt.principal, authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_MATCH), authorization.Roles("testRole")[0]).Return(tt.authorizeErr)
			}
			controller.On("GetRolesForUserOrGroup", tt.params.ID, authentication.AuthType(userType), false).Return(returnedPolices, nil)
			controller.On("GetUsers", tt.params.ID).Return(map[string]apikey.UserView{tt.params.ID: {}}, nil)
			h := &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
			}
			res := h.getRolesForUser(tt.params, tt.principal)
			parsed, ok := res.(*authz.GetRolesForUserForbidden)
			assert.True(t, ok)

			if tt.expectedError != "" {
				assert.Contains(t, parsed.Payload.Error[0].Message, tt.expectedError)
			}
		})
	}
}

func TestGetRolesForUserInternalServerError(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.GetRolesForUserParams
		principal     *models.Principal
		getRolesErr   error
		expectedError string
	}

	userType := models.UserTypeInputDb
	tests := []testCase{
		{
			name: "internal server error",
			params: authz.GetRolesForUserParams{
				ID:          "testUser",
				UserType:    string(userType),
				HTTPRequest: req,
			},
			principal:     &models.Principal{Username: "user1", UserType: userType},
			getRolesErr:   fmt.Errorf("internal server error"),
			expectedError: "internal server error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.READ, authorization.Users(tt.params.ID)[0]).Return(nil)
			controller.On("GetRolesForUserOrGroup", tt.params.ID, authentication.AuthType(userType), false).Return(nil, tt.getRolesErr)
			controller.On("GetUsers", tt.params.ID).Return(map[string]apikey.UserView{tt.params.ID: {}}, nil)

			h := &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
			}
			res := h.getRolesForUser(tt.params, tt.principal)
			parsed, ok := res.(*authz.GetRolesForUserInternalServerError)
			assert.True(t, ok)

			if tt.expectedError != "" {
				assert.Contains(t, parsed.Payload.Error[0].Message, tt.expectedError)
			}

			res = h.getRolesForUserDeprecated(authz.GetRolesForUserDeprecatedParams{ID: tt.params.ID, HTTPRequest: req}, tt.principal)
			require.IsType(t, &authz.GetRolesForUserDeprecatedInternalServerError{}, res)
		})
	}
}

func TestSortRolesByName(t *testing.T) {
	tests := []struct {
		name     string
		input    []*models.Role
		expected []*models.Role
	}{
		{
			name: "already sorted",
			input: []*models.Role{
				{Name: String("admin")},
				{Name: String("editor")},
				{Name: String("user")},
			},
			expected: []*models.Role{
				{Name: String("admin")},
				{Name: String("editor")},
				{Name: String("user")},
			},
		},
		{
			name: "unsorted",
			input: []*models.Role{
				{Name: String("user")},
				{Name: String("admin")},
				{Name: String("editor")},
			},
			expected: []*models.Role{
				{Name: String("admin")},
				{Name: String("editor")},
				{Name: String("user")},
			},
		},
		{
			name: "same name",
			input: []*models.Role{
				{Name: String("admin")},
				{Name: String("admin")},
				{Name: String("editor")},
			},
			expected: []*models.Role{
				{Name: String("admin")},
				{Name: String("admin")},
				{Name: String("editor")},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sortByName(tt.input)
			assert.Equal(t, tt.expected, tt.input)
		})
	}
}

// TestGetRolesForUser_Namespaces — resolved key drives validate, authz,
// and storage; global op qualified passthrough unchanged.
func TestGetRolesForUser_Namespaces(t *testing.T) {
	falseP := false
	userType := models.UserTypeInputDb
	roles := map[string][]authorization.Policy{
		"role1": {{Resource: authorization.Collections("X")[0], Verb: authorization.READ, Domain: authorization.SchemaDomain}},
	}

	tests := []struct {
		name             string
		userID           string
		principalNS      string
		isGlobalOperator bool
		authzKey         string // resolved users/<id> key authz is asked for
		wantStatus       any
	}{
		{
			name:        "namespaced caller short name with grant succeeds",
			userID:      "bob",
			principalNS: "customer1",
			authzKey:    "customer1:bob",
			wantStatus:  &authz.GetRolesForUserOK{},
		},
		{
			name:        "namespaced caller short name no grant returns 403",
			userID:      "bob",
			principalNS: "customer1",
			authzKey:    "customer1:bob",
			wantStatus:  &authz.GetRolesForUserForbidden{},
		},
		{
			name:        "namespaced caller non-existent own-ns user returns 404",
			userID:      "ghost",
			principalNS: "customer1",
			authzKey:    "customer1:ghost",
			wantStatus:  &authz.GetRolesForUserNotFound{},
		},
		{
			name:             "global operator qualified passthrough",
			userID:           "customer1:bob",
			isGlobalOperator: true,
			authzKey:         "customer1:bob",
			wantStatus:       &authz.GetRolesForUserOK{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			principal := &models.Principal{
				IsGlobalOperator: tt.isGlobalOperator,
				Namespace:        tt.principalNS,
				UserType:         userType,
			}
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			switch tt.wantStatus.(type) {
			case *authz.GetRolesForUserForbidden:
				authorizer.On("Authorize", mock.Anything, principal, authorization.READ, authorization.Users(tt.authzKey)[0]).Return(fmt.Errorf("not allowed"))
			case *authz.GetRolesForUserOK:
				authorizer.On("Authorize", mock.Anything, principal, authorization.READ, authorization.Users(tt.authzKey)[0]).Return(nil)
				// Name-only visibility gate: a namespaced caller only sees a
				// role whose permissions it holds. The operator skips the gate.
				authorizer.On("Authorize", mock.Anything, principal, authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_ALL), authorization.Roles()[0]).Return(fmt.Errorf("no all")).Maybe()
				authorizer.On("AuthorizeSilent", mock.Anything, principal, mock.Anything, mock.Anything).Return(nil).Maybe()
				controller.On("GetUsers", tt.authzKey).Return(map[string]apikey.UserView{tt.authzKey: {}}, nil)
				controller.On("GetRolesForUserOrGroup", tt.authzKey, authentication.AuthTypeDb, false).Return(roles, nil)
			case *authz.GetRolesForUserNotFound:
				authorizer.On("Authorize", mock.Anything, principal, authorization.READ, authorization.Users(tt.authzKey)[0]).Return(nil)
				controller.On("GetUsers", tt.authzKey).Return(map[string]apikey.UserView{}, nil)
			}

			h := &authZHandlers{
				authorizer:        authorizer,
				controller:        controller,
				logger:            logger,
				namespacesEnabled: true,
			}
			res := h.getRolesForUser(authz.GetRolesForUserParams{
				ID:               tt.userID,
				UserType:         string(userType),
				IncludeFullRoles: &falseP,
				HTTPRequest:      req,
			}, principal)
			assert.IsType(t, tt.wantStatus, res)
		})
	}
}

// TestGetRolesForUser_NameOnlyHidesUnheldGlobalRole pins that in the name-only
// path a namespaced caller must not see a global role whose permissions it does
// not hold — the role's existence would otherwise leak by name.
func TestGetRolesForUser_NameOnlyHidesUnheldGlobalRole(t *testing.T) {
	falseP := false
	userType := models.UserTypeInputDb
	principal := &models.Principal{Namespace: "customer1", UserType: userType}
	const authzKey = "customer1:bob"
	roles := map[string][]authorization.Policy{
		"globalrole": {{Resource: authorization.Collections("X")[0], Verb: authorization.READ, Domain: authorization.SchemaDomain}},
	}

	tests := []struct {
		name      string
		holdsPerm bool
		wantRoles int
	}{
		{name: "caller lacks the role's permission: hidden", holdsPerm: false, wantRoles: 0},
		{name: "caller holds the role's permission: visible", holdsPerm: true, wantRoles: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			authorizer.On("Authorize", mock.Anything, principal, authorization.READ, authorization.Users(authzKey)[0]).Return(nil)
			controller.On("GetUsers", authzKey).Return(map[string]apikey.UserView{authzKey: {}}, nil)
			controller.On("GetRolesForUserOrGroup", authzKey, authentication.AuthTypeDb, false).Return(roles, nil)
			// Visibility gate: caller has no role-read-all, so it falls to the
			// per-policy check that decides whether the role is held.
			authorizer.On("Authorize", mock.Anything, principal, authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_ALL), authorization.Roles()[0]).Return(fmt.Errorf("no all"))
			var silentErr error
			if !tt.holdsPerm {
				silentErr = fmt.Errorf("not held")
			}
			authorizer.On("AuthorizeSilent", mock.Anything, principal, mock.Anything, mock.Anything).Return(silentErr)

			h := &authZHandlers{authorizer: authorizer, controller: controller, logger: logger, namespacesEnabled: true}
			res := h.getRolesForUser(authz.GetRolesForUserParams{
				ID:               "bob",
				UserType:         string(userType),
				IncludeFullRoles: &falseP,
				HTTPRequest:      req,
			}, principal)

			ok, isOK := res.(*authz.GetRolesForUserOK)
			require.True(t, isOK)
			assert.Len(t, ok.Payload, tt.wantRoles)
		})
	}
}

// TestGetRolesForUser_OwnUserSelfReadBypass — the bypass fires when the
// resolved key and the user type are the caller's; otherwise authz gates the
// read.
func TestGetRolesForUser_OwnUserSelfReadBypass(t *testing.T) {
	falseP := false
	principal := &models.Principal{
		Username:  "customer1:alice",
		Namespace: "customer1",
		UserType:  models.UserTypeInputDb,
	}

	tests := []struct {
		name       string
		userID     string // short name the caller sends
		userType   models.UserTypeInput
		authzKey   string // qualified key the handler resolves to
		wantStatus any
	}{
		{
			// OK with no Authorize mock pins the bypass: an authz call here
			// would be an unexpected mock invocation and fail the test.
			name:       "own roles via short name with no grant",
			userID:     "alice",
			userType:   models.UserTypeInputDb,
			authzKey:   "customer1:alice",
			wantStatus: &authz.GetRolesForUserOK{},
		},
		{
			name:       "foreign own-ns user via short name with no grant",
			userID:     "bob",
			userType:   models.UserTypeInputDb,
			authzKey:   "customer1:bob",
			wantStatus: &authz.GetRolesForUserForbidden{},
		},
		{
			name:       "oidc user with the db caller's name with no grant",
			userID:     "alice",
			userType:   models.UserTypeInputOidc,
			authzKey:   "customer1:alice",
			wantStatus: &authz.GetRolesForUserForbidden{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			switch tt.wantStatus.(type) {
			case *authz.GetRolesForUserOK:
				controller.On("GetUsers", tt.authzKey).Return(map[string]apikey.UserView{tt.authzKey: {}}, nil)
				controller.On("GetRolesForUserOrGroup", tt.authzKey, authentication.AuthTypeDb, false).Return(map[string][]authorization.Policy{}, nil)
			case *authz.GetRolesForUserForbidden:
				authorizer.On("Authorize", mock.Anything, principal, authorization.READ, authorization.Users(tt.authzKey)[0]).Return(fmt.Errorf("not allowed"))
			}

			h := &authZHandlers{authorizer: authorizer, controller: controller, logger: logger, namespacesEnabled: true}
			res := h.getRolesForUser(authz.GetRolesForUserParams{
				ID:               tt.userID,
				UserType:         string(tt.userType),
				IncludeFullRoles: &falseP,
				HTTPRequest:      req,
			}, principal)
			assert.IsType(t, tt.wantStatus, res)
		})
	}
}

// TestGetRolesForUser_PlaceholderUserReadsNoRoles runs both role-read endpoints
// against a real rbac.Manager. A user reading its own roles skips Authorize, so only
// RolesToShow can hide the custom roles assigned to db:wv_internal_empty.
func TestGetRolesForUser_PlaceholderUserReadsNoRoles(t *testing.T) {
	logger, _ := test.NewNullLogger()
	apiKeys := config.StaticAPIKey{Enabled: true, Users: []string{conv.InternalPlaceHolder}}
	m, err := rbac.New(filepath.Join(t.TempDir(), "policy.csv"), rbacconf.Config{Enabled: true},
		config.Authentication{APIKey: apiKeys}, false, nil, logger, logger)
	require.NoError(t, err)
	require.NoError(t, m.CreateRolesPermissions(map[string][]authorization.Policy{
		"finance-reader": {{Resource: authorization.CollectionsMetadata("Invoices")[0], Verb: authorization.READ, Domain: authorization.SchemaDomain}},
	}))
	h := &authZHandlers{authorizer: m, controller: rbacController{m}, logger: logger, apiKeysConfigs: apiKeys}
	principal := &models.Principal{Username: conv.InternalPlaceHolder, UserType: models.UserTypeInputDb}

	t.Run("by user type", func(t *testing.T) {
		truep := true
		res := h.getRolesForUser(authz.GetRolesForUserParams{
			ID:               conv.InternalPlaceHolder,
			UserType:         string(models.UserTypeInputDb),
			IncludeFullRoles: &truep,
			HTTPRequest:      req,
		}, principal)
		parsed, ok := res.(*authz.GetRolesForUserOK)
		require.True(t, ok, "got %T", res)
		assert.Empty(t, parsed.Payload)
	})

	t.Run("deprecated", func(t *testing.T) {
		res := h.getRolesForUserDeprecated(authz.GetRolesForUserDeprecatedParams{
			ID:          conv.InternalPlaceHolder,
			HTTPRequest: req,
		}, principal)
		parsed, ok := res.(*authz.GetRolesForUserDeprecatedOK)
		require.True(t, ok, "got %T", res)
		assert.Empty(t, parsed.Payload)
	})
}

// TestGetRolesForUserDeprecated_SameNameOtherType pins that OIDC user bob needs
// permission to read the roles of DB user bob, and the other way around. The
// response merges the roles of both users.
func TestGetRolesForUserDeprecated_SameNameOtherType(t *testing.T) {
	const (
		user     = "bob"
		dbRole   = "dbRole"
		oidcRole = "oidcRole"
	)

	tests := []struct {
		name          string
		caller        string               // defaults to user
		callerType    models.UserTypeInput // defaults to OIDC
		canReadUser   bool
		canReadRoles  bool
		dbRoles       []string
		oidcRoles     []string
		wantRoles     []string
		wantForbidden bool
	}{
		{
			name:         "oidc caller does not see the db user's roles",
			canReadRoles: true,
			dbRoles:      []string{dbRole},
			oidcRoles:    []string{oidcRole},
			wantRoles:    []string{oidcRole},
		},
		{
			name:         "db caller does not see the oidc user's roles",
			callerType:   models.UserTypeInputDb,
			canReadRoles: true,
			dbRoles:      []string{dbRole},
			oidcRoles:    []string{oidcRole},
			wantRoles:    []string{dbRole},
		},
		{
			name:         "caller who may read users and roles sees both",
			canReadUser:  true,
			canReadRoles: true,
			dbRoles:      []string{dbRole},
			oidcRoles:    []string{oidcRole},
			wantRoles:    []string{dbRole, oidcRole},
		},
		{
			name:        "caller who may read users but not roles sees only its own",
			canReadUser: true,
			dbRoles:     []string{dbRole},
			oidcRoles:   []string{oidcRole},
			wantRoles:   []string{oidcRole},
		},
		{
			name:        "caller without roles who may read users but not roles is not refused",
			canReadUser: true,
			dbRoles:     []string{dbRole},
		},
		{
			name:          "other user without read on users is refused",
			caller:        "alice",
			canReadRoles:  true,
			dbRoles:       []string{dbRole},
			wantForbidden: true,
		},
		{
			name:          "other user without read on roles is refused",
			caller:        "alice",
			canReadUser:   true,
			oidcRoles:     []string{oidcRole},
			wantForbidden: true,
		},
		{
			name:        "other user without roles returns an empty list",
			caller:      "alice",
			canReadUser: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			caller := tt.caller
			if caller == "" {
				caller = user
			}
			callerType := tt.callerType
			if callerType == "" {
				callerType = models.UserTypeInputOidc
			}
			principal := &models.Principal{Username: caller, UserType: callerType}

			allowedIf := func(allowed bool) error {
				if allowed {
					return nil
				}
				return fmt.Errorf("not allowed")
			}
			authorizer := authorization.NewMockAuthorizer(t)
			for _, method := range []string{"Authorize", "AuthorizeSilent"} {
				authorizer.On(method, mock.Anything, principal, authorization.READ, authorization.Users(user)[0]).Return(allowedIf(tt.canReadUser)).Maybe()
			}
			for _, scope := range []string{authorization.ROLE_SCOPE_ALL, authorization.ROLE_SCOPE_MATCH} {
				authorizer.On("Authorize", mock.Anything, principal, authorization.VerbWithScope(authorization.READ, scope), mock.Anything).Return(allowedIf(tt.canReadRoles)).Maybe()
			}

			rolesWithPolicies := func(names []string) map[string][]authorization.Policy {
				roles := map[string][]authorization.Policy{}
				for _, name := range names {
					roles[name] = []authorization.Policy{{Resource: authorization.Collections("ABC")[0], Verb: authorization.READ, Domain: authorization.SchemaDomain}}
				}
				return roles
			}
			controller := NewMockControllerAndGetUsers(t)
			controller.On("GetRolesForUserOrGroup", user, authentication.AuthTypeDb, false).Return(rolesWithPolicies(tt.dbRoles), nil).Maybe()
			controller.On("GetRolesForUserOrGroup", user, authentication.AuthTypeOIDC, false).Return(rolesWithPolicies(tt.oidcRoles), nil).Maybe()

			logger, _ := test.NewNullLogger()
			h := &authZHandlers{
				authorizer:  authorizer,
				controller:  controller,
				logger:      logger,
				oidcConfigs: config.OIDC{Enabled: true},
			}
			res := h.getRolesForUserDeprecated(authz.GetRolesForUserDeprecatedParams{ID: user, HTTPRequest: req}, principal)
			if tt.wantForbidden {
				require.IsType(t, &authz.GetRolesForUserDeprecatedForbidden{}, res)
				return
			}

			parsed, ok := res.(*authz.GetRolesForUserDeprecatedOK)
			require.True(t, ok, "got %T", res)
			var gotRoles []string
			for _, role := range parsed.Payload {
				gotRoles = append(gotRoles, *role.Name)
			}
			require.Equal(t, tt.wantRoles, gotRoles)
		})
	}
}
