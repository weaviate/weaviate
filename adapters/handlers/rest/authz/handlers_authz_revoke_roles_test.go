//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package authz

import (
	"cmp"
	"fmt"
	"testing"

	"github.com/weaviate/weaviate/usecases/auth/authentication"

	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/authz"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
)

func TestRevokeRoleFromUserSuccess(t *testing.T) {
	userType := models.UserTypeInputDb
	tests := []struct {
		name              string
		principal         *models.Principal
		params            authz.RevokeRoleFromUserParams
		configuredAdmins  []string
		configuredViewers []string
	}{
		{
			name:      "successful revocation",
			principal: &models.Principal{Username: "user1"},
			params: authz.RevokeRoleFromUserParams{
				ID:          "user1",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromUserBody{
					Roles:    []string{"testRole"},
					UserType: userType,
				},
			},
		},
		{
			name: "revoke another user not configured admin role",
			params: authz.RevokeRoleFromUserParams{
				ID:          "user1",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromUserBody{
					Roles:    []string{"admin"},
					UserType: userType,
				},
			},
			configuredAdmins: []string{"testUser"},
			principal:        &models.Principal{Username: "user1"},
		},
		{
			name: "revoke another user user not configured viewer role",
			params: authz.RevokeRoleFromUserParams{
				ID:          "user1",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromUserBody{
					Roles:    []string{"viewer"},
					UserType: userType,
				},
			},
			configuredViewers: []string{"testUser"},
			principal:         &models.Principal{Username: "user1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Users(tt.params.ID)[0]).Return(nil)
			controller.On("GetRoles", tt.params.Body.Roles[0]).Return(map[string][]authorization.Policy{tt.params.Body.Roles[0]: {}}, nil)
			controller.On("RevokeRolesForUser", conv.UserNameWithTypeFromId(tt.params.ID, authentication.AuthType(tt.params.Body.UserType)), tt.params.Body.Roles[0]).Return(nil)

			h := &authZHandlers{
				authorizer:     authorizer,
				controller:     controller,
				apiKeysConfigs: config.StaticAPIKey{Enabled: true, Users: []string{"user1"}},
				logger:         logger,
			}
			res := h.revokeRoleFromUser(tt.params, tt.principal)
			parsed, ok := res.(*authz.RevokeRoleFromUserOK)
			assert.True(t, ok)
			assert.NotNil(t, parsed)
		})
	}
}

func TestRevokeRoleFromGroupSuccess(t *testing.T) {
	tests := []struct {
		name              string
		principal         *models.Principal
		params            authz.RevokeRoleFromGroupParams
		configuredAdmins  []string
		configuredViewers []string
		subject           string // defaults to conv.PrefixGroupName(params.ID)
	}{
		{
			name:      "prefixed form of a configured group is a different group",
			principal: &models.Principal{Username: "root-user"},
			params: authz.RevokeRoleFromGroupParams{
				ID:          "group:root-group",
				HTTPRequest: req,
				Body:        authz.RevokeRoleFromGroupBody{Roles: []string{"testRole"}, GroupType: models.GroupTypeOidc},
			},
			subject: "group:group:root-group",
		},
		{
			name:      "bare form of a group configured with the prefix is a different group",
			principal: &models.Principal{Username: "root-user"},
			params: authz.RevokeRoleFromGroupParams{
				ID:          "prefixed-root-group",
				HTTPRequest: req,
				Body:        authz.RevokeRoleFromGroupBody{Roles: []string{"testRole"}, GroupType: models.GroupTypeOidc},
			},
			subject: "group:prefixed-root-group",
		},
		{
			name:      "successful revocation",
			principal: &models.Principal{Username: "root-user"},
			params: authz.RevokeRoleFromGroupParams{
				ID:          "user1",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromGroupBody{
					Roles: []string{"testRole"}, GroupType: models.GroupTypeOidc,
				},
			},
		},
		{
			name:      "successful revocation via root group",
			principal: &models.Principal{Username: "not-root-user", Groups: []string{"root-group"}},
			params: authz.RevokeRoleFromGroupParams{
				ID:          "user1",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromGroupBody{
					Roles: []string{"testRole"}, GroupType: models.GroupTypeOidc,
				},
			},
		},
		{
			name: "revoke another user not configured admin role",
			params: authz.RevokeRoleFromGroupParams{
				ID:          "user1",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromGroupBody{
					Roles: []string{"admin"}, GroupType: models.GroupTypeOidc,
				},
			},
			configuredAdmins: []string{"testUser"},
			principal:        &models.Principal{Username: "root-user"},
		},
		{
			name: "revoke another user user not configured viewer role",
			params: authz.RevokeRoleFromGroupParams{
				ID:          "user1",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromGroupBody{
					Roles: []string{"viewer"}, GroupType: models.GroupTypeOidc,
				},
			},
			configuredViewers: []string{"testUser"},
			principal:         &models.Principal{Username: "root-user"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Groups(authentication.AuthType(tt.params.Body.GroupType), tt.params.ID)[0]).Return(nil)
			controller.On("GetRoles", tt.params.Body.Roles[0]).Return(map[string][]authorization.Policy{tt.params.Body.Roles[0]: {}}, nil)
			subject := cmp.Or(tt.subject, conv.PrefixGroupName(tt.params.ID))
			controller.On("RevokeRolesForUser", subject, tt.params.Body.Roles[0]).Return(nil)

			h := &authZHandlers{
				authorizer:     authorizer,
				controller:     controller,
				apiKeysConfigs: config.StaticAPIKey{Enabled: true, Users: []string{"user1"}},
				logger:         logger,
				rbacconfig: rbacconf.Config{
					RootUsers: []string{"root-user"}, RootGroups: []string{"root-group", "group:prefixed-root-group"},
					ReadOnlyGroups: []string{"viewer-root-group"}, MetadataGroups: []string{"metadata-group"},
				},
			}
			res := h.revokeRoleFromGroup(tt.params, tt.principal)
			parsed, ok := res.(*authz.RevokeRoleFromGroupOK)
			require.True(t, ok, "got %T", res)
			assert.NotNil(t, parsed)
		})
	}
}

func TestRevokeRoleFromUserBadRequest(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.RevokeRoleFromUserParams
		principal     *models.Principal
		expectedError string
		existedRoles  map[string][]authorization.Policy
		callAuthZ     bool
	}

	tests := []testCase{
		{
			name: "empty role",
			params: authz.RevokeRoleFromUserParams{
				ID:          "testUser",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromUserBody{
					Roles: []string{""},
				},
			},
			principal:     &models.Principal{Username: "user1"},
			expectedError: "one or more of the roles you want to revoke is empty",
			existedRoles:  map[string][]authorization.Policy{},
		},
		{
			// With OIDC enabled and no user type, the revoke covers the db subject even when no such user exists.
			name: "reserved placeholder user",
			params: authz.RevokeRoleFromUserParams{
				ID:          conv.InternalPlaceHolder,
				HTTPRequest: req,
				Body:        authz.RevokeRoleFromUserBody{Roles: []string{"testRole"}},
			},
			principal:     &models.Principal{Username: "user1"},
			expectedError: "reserved",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			if tt.callAuthZ {
				authorizer.On("Authorize", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
			}

			h := &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
			}
			res := h.revokeRoleFromUser(tt.params, tt.principal)
			parsed, ok := res.(*authz.RevokeRoleFromUserBadRequest)
			assert.True(t, ok)

			if tt.expectedError != "" {
				assert.Contains(t, parsed.Payload.Error[0].Message, tt.expectedError)
			}
		})
	}
}

func TestRevokeRoleFromGroupBadRequest(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.RevokeRoleFromGroupParams
		principal     *models.Principal
		expectedError string
		existedRoles  map[string][]authorization.Policy
		callAuthZ     bool
	}

	tests := []testCase{
		{
			name: "empty role",
			params: authz.RevokeRoleFromGroupParams{
				ID:          "testUser",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromGroupBody{
					Roles: []string{""},
				},
			},
			principal:     &models.Principal{Username: "user1"},
			expectedError: "one or more of the roles you want to revoke is empty",
			existedRoles:  map[string][]authorization.Policy{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			if tt.callAuthZ {
				authorizer.On("Authorize", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
			}

			h := &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
				rbacconfig: rbacconf.Config{
					RootUsers:      []string{"root-user"},
					RootGroups:     []string{"root-group"},
					ReadOnlyGroups: []string{"viewer-root-group"},
					MetadataGroups: []string{"metadata-group"},
				},
			}
			res := h.revokeRoleFromGroup(tt.params, tt.principal)
			parsed, ok := res.(*authz.RevokeRoleFromGroupBadRequest)
			require.True(t, ok, "got %T", res)

			if tt.expectedError != "" {
				assert.Contains(t, parsed.Payload.Error[0].Message, tt.expectedError)
			}
		})
	}
}

func TestRevokeRoleFromUserOrUserNotFound(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.RevokeRoleFromUserParams
		principal     *models.Principal
		existedRoles  map[string][]authorization.Policy
		existedUsers  []string
		callToGetUser bool
	}

	tests := []testCase{
		{
			name: "user not found",
			params: authz.RevokeRoleFromUserParams{
				ID:          "user_not_exist",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromUserBody{
					Roles: []string{"role1"},
				},
			},
			principal:     &models.Principal{Username: "user1"},
			existedRoles:  map[string][]authorization.Policy{"role1": {}},
			existedUsers:  []string{"user1"},
			callToGetUser: true,
		},
		{
			name: "role not found",
			params: authz.RevokeRoleFromUserParams{
				ID:          "user1",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromUserBody{
					Roles: []string{"role1"},
				},
			},
			principal:     &models.Principal{Username: "user1"},
			existedRoles:  map[string][]authorization.Policy{},
			existedUsers:  []string{"user1"},
			callToGetUser: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Users(tt.params.ID)[0]).Return(nil)

			controller.On("GetRoles", tt.params.Body.Roles[0]).Return(tt.existedRoles, nil)
			if tt.callToGetUser {
				controller.On("GetUsers", tt.params.ID).Return(nil, nil)
			}

			h := &authZHandlers{
				authorizer:     authorizer,
				controller:     controller,
				apiKeysConfigs: config.StaticAPIKey{Enabled: true, Users: tt.existedUsers},
				logger:         logger,
			}
			res := h.revokeRoleFromUser(tt.params, tt.principal)
			parsed, ok := res.(*authz.RevokeRoleFromUserNotFound)
			assert.True(t, ok)
			assert.Contains(t, parsed.Payload.Error[0].Message, "doesn't exist")
		})
	}
}

func TestRevokeRoleFromGroupOrUserNotFound(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.RevokeRoleFromGroupParams
		principal     *models.Principal
		existedRoles  map[string][]authorization.Policy
		existedUsers  []string
		callToGetRole bool
	}

	tests := []testCase{
		{
			name: "role not found",
			params: authz.RevokeRoleFromGroupParams{
				ID:          "user1",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromGroupBody{
					Roles: []string{"role1"}, GroupType: models.GroupTypeOidc,
				},
			},
			principal:     &models.Principal{Username: "root-user"},
			existedRoles:  map[string][]authorization.Policy{},
			existedUsers:  []string{"user1"},
			callToGetRole: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Groups(authentication.AuthType(tt.params.Body.GroupType), tt.params.ID)[0]).Return(nil)
			if tt.callToGetRole {
				controller.On("GetRoles", tt.params.Body.Roles[0]).Return(tt.existedRoles, nil)
			}

			h := &authZHandlers{
				authorizer:     authorizer,
				controller:     controller,
				apiKeysConfigs: config.StaticAPIKey{Enabled: true, Users: tt.existedUsers},
				logger:         logger,
				rbacconfig: rbacconf.Config{
					RootUsers: []string{"root-user"},
				},
			}
			res := h.revokeRoleFromGroup(tt.params, tt.principal)
			_, ok := res.(*authz.RevokeRoleFromGroupNotFound)
			assert.True(t, ok)
		})
	}
}

func TestRevokeRoleFromUserForbidden(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.RevokeRoleFromUserParams
		principal     *models.Principal
		authorizeErr  error
		expectedError string
		skipAuthZ     bool
	}

	tests := []testCase{
		{
			name: "authorization error",
			params: authz.RevokeRoleFromUserParams{
				ID:          "testUser",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromUserBody{
					Roles: []string{"testRole"},
				},
			},
			principal:     &models.Principal{Username: "user1"},
			authorizeErr:  fmt.Errorf("authorization error"),
			expectedError: "authorization error",
		},
		{
			name: "revoke configured root role",
			params: authz.RevokeRoleFromUserParams{
				ID:          "root-user",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromUserBody{
					Roles: []string{"root"},
				},
			},
			skipAuthZ:     true,
			principal:     &models.Principal{Username: "user1"},
			expectedError: "revoking: modifying 'root' role or changing its assignments is not allowed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			if !tt.skipAuthZ {
				authorizer.On("Authorize", mock.Anything, tt.principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Users(tt.params.ID)[0]).Return(tt.authorizeErr)
			}

			h := &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
				rbacconfig: rbacconf.Config{
					RootUsers: []string{"root-user"},
				},
			}
			res := h.revokeRoleFromUser(tt.params, tt.principal)
			parsed, ok := res.(*authz.RevokeRoleFromUserForbidden)
			assert.True(t, ok)

			if tt.expectedError != "" {
				assert.Contains(t, parsed.Payload.Error[0].Message, tt.expectedError)
			}
		})
	}
}

func TestRevokeRoleFromUserConfiguredGrant(t *testing.T) {
	principal := &models.Principal{Username: "operator"}
	apiKeys := config.StaticAPIKey{Enabled: true, Users: []string{"alice"}}
	tests := []struct {
		name     string
		userType models.UserTypeInput
		role     string
		oidc     bool
		rbacConf rbacconf.Config
		// wantErr is a substring of the refusal message. Empty means the revoke succeeds.
		wantErr string
	}{
		{
			name:     "a db admin env grant is refused",
			userType: models.UserTypeInputDb,
			role:     authorization.Admin,
			rbacConf: rbacconf.Config{Enabled: true, AdminUsers: []string{"alice"}},
			wantErr:  "EXPERIMENTAL_AUTHORIZATION_RBAC_ADMIN_USERS env var or the admin_users config key",
		},
		{
			name:     "an oidc viewer env grant is refused",
			userType: models.UserTypeInputOidc,
			role:     authorization.Viewer,
			oidc:     true,
			rbacConf: rbacconf.Config{Enabled: true, ViewerUsers: []string{"alice"}},
			wantErr:  "EXPERIMENTAL_AUTHORIZATION_RBAC_READONLY_USERS env var or the viewer_users config key",
		},
		{
			name:     "an env grant is refused when the user type is omitted",
			role:     authorization.Admin,
			rbacConf: rbacconf.Config{Enabled: true, AdminUsers: []string{"alice"}},
			wantErr:  "EXPERIMENTAL_AUTHORIZATION_RBAC_ADMIN_USERS env var or the admin_users config key",
		},
		{
			name:     "a role the config does not grant the user is revoked",
			userType: models.UserTypeInputDb,
			role:     authorization.Viewer,
			rbacConf: rbacconf.Config{Enabled: true, AdminUsers: []string{"alice"}},
		},
		{
			name:     "the same user and role with the user absent from the config is revoked",
			userType: models.UserTypeInputDb,
			role:     authorization.Admin,
			rbacConf: rbacconf.Config{Enabled: true, AdminUsers: []string{"bob"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			// A refused revoke sets no expectation, so any controller call fails the test.
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()
			params := authz.RevokeRoleFromUserParams{
				ID:          "alice",
				HTTPRequest: req,
				Body:        authz.RevokeRoleFromUserBody{Roles: []string{tt.role}, UserType: tt.userType},
			}
			authorizer.On("Authorize", mock.Anything, principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Users("alice")[0]).Return(nil)
			if tt.wantErr == "" {
				controller.On("GetRoles", tt.role).Return(map[string][]authorization.Policy{tt.role: {}}, nil)
				controller.On("RevokeRolesForUser", conv.UserNameWithTypeFromId("alice", authentication.AuthType(tt.userType)), tt.role).Return(nil).Once()
			}

			h := &authZHandlers{
				authorizer:     authorizer,
				controller:     controller,
				logger:         logger,
				apiKeysConfigs: apiKeys,
				oidcConfigs:    config.OIDC{Enabled: tt.oidc},
				rbacconfig:     tt.rbacConf,
			}
			res := h.revokeRoleFromUser(params, principal)

			if tt.wantErr == "" {
				assert.IsType(t, &authz.RevokeRoleFromUserOK{}, res)
				return
			}
			parsed, ok := res.(*authz.RevokeRoleFromUserForbidden)
			require.True(t, ok, "got %T", res)
			assert.Contains(t, parsed.Payload.Error[0].Message, tt.wantErr)
		})
	}

	t.Run("with InertController a configured grant returns role not found", func(t *testing.T) {
		authorizer := authorization.NewMockAuthorizer(t)
		authorizer.On("Authorize", mock.Anything, principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Users("alice")[0]).Return(nil)
		logger, _ := test.NewNullLogger()
		h := &authZHandlers{
			authorizer:     authorizer,
			controller:     InertController{Users: NewMockControllerAndGetUsers(t)},
			logger:         logger,
			apiKeysConfigs: apiKeys,
			rbacconfig:     rbacconf.Config{AdminUsers: []string{"alice"}},
		}
		params := authz.RevokeRoleFromUserParams{
			ID:          "alice",
			HTTPRequest: req,
			Body:        authz.RevokeRoleFromUserBody{Roles: []string{authorization.Admin}, UserType: models.UserTypeInputDb},
		}

		// InertController.GetRoles lists no roles, so the inert response is the
		// unknown-role 404, not the configured-grant 403.
		res := h.revokeRoleFromUser(params, principal)
		assert.IsType(t, &authz.RevokeRoleFromUserNotFound{}, res)
	})
}

func TestRevokeRoleFromGroupForbidden(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.RevokeRoleFromGroupParams
		principal     *models.Principal
		authorizeErr  error
		expectedError string
		skipAuthZ     bool
	}

	tests := []testCase{
		{
			name: "authorization error",
			params: authz.RevokeRoleFromGroupParams{
				ID:          "testUser",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromGroupBody{
					Roles: []string{"testRole"}, GroupType: models.GroupTypeOidc,
				},
			},
			principal:     &models.Principal{Username: "user1", Groups: []string{"testGroup"}},
			authorizeErr:  fmt.Errorf("authorization error"),
			expectedError: "authorization error",
		},
		{
			name: "revoke role from root group as root user",
			params: authz.RevokeRoleFromGroupParams{
				ID:          "viewer-root-group",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromGroupBody{
					Roles: []string{"something"}, GroupType: models.GroupTypeOidc,
				},
			},
			principal:     &models.Principal{Username: "root-user"},
			expectedError: "revoking: cannot assign or revoke from root group",
		},
		{
			name: "revoke role from root group",
			params: authz.RevokeRoleFromGroupParams{
				ID:          "root-group",
				HTTPRequest: req,
				Body:        authz.RevokeRoleFromGroupBody{Roles: []string{"something"}, GroupType: models.GroupTypeOidc},
			},
			principal:     &models.Principal{Username: "root-user"},
			expectedError: "revoking: cannot assign or revoke from root group root-group",
		},
		{
			name: "revoke role from metadata group",
			params: authz.RevokeRoleFromGroupParams{
				ID:          "metadata-group",
				HTTPRequest: req,
				Body:        authz.RevokeRoleFromGroupBody{Roles: []string{"something"}, GroupType: models.GroupTypeOidc},
			},
			principal:     &models.Principal{Username: "root-user"},
			expectedError: "revoking: cannot assign or revoke from root group metadata-group",
		},
		{
			name: "revoke configured root role",
			params: authz.RevokeRoleFromGroupParams{
				ID:          "testUser",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromGroupBody{
					Roles: []string{"root"}, GroupType: models.GroupTypeOidc,
				},
			},
			skipAuthZ:     true,
			principal:     &models.Principal{Username: "user1"},
			expectedError: "revoking: modifying 'root' role or changing its assignments is not allowed",
		},
	}
	for _, group := range []string{"group:prefixed-root-group", "group:prefixed-viewer-group", "group:prefixed-metadata-group"} {
		tests = append(tests, testCase{
			name: "revoke role from group configured as " + group,
			params: authz.RevokeRoleFromGroupParams{
				ID:          group,
				HTTPRequest: req,
				Body:        authz.RevokeRoleFromGroupBody{Roles: []string{"something"}, GroupType: models.GroupTypeOidc},
			},
			principal:     &models.Principal{Username: "root-user"},
			expectedError: "revoking: cannot assign or revoke from root group " + group,
		})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			if !tt.skipAuthZ {
				authorizer.On("Authorize", mock.Anything, tt.principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Groups(authentication.AuthType(tt.params.Body.GroupType), tt.params.ID)[0]).Return(tt.authorizeErr)
			}

			rbacconfig := rbacconf.Config{
				RootUsers:      []string{"root-user"},
				RootGroups:     []string{"root-group", "group:prefixed-root-group"},
				ReadOnlyGroups: []string{"viewer-root-group", "group:prefixed-viewer-group"},
				MetadataGroups: []string{"metadata-group", "group:prefixed-metadata-group"},
			}
			h := &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
				rbacconfig: rbacconfig,
			}
			res := h.revokeRoleFromGroup(tt.params, tt.principal)
			parsed, ok := res.(*authz.RevokeRoleFromGroupForbidden)
			assert.True(t, ok)

			if tt.expectedError != "" {
				assert.Contains(t, parsed.Payload.Error[0].Message, tt.expectedError)
			}
		})
	}
}

func TestRevokeRoleFromUserInternalServerError(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.RevokeRoleFromUserParams
		principal     *models.Principal
		getRolesErr   error
		revokeErr     error
		expectedError string
	}
	userType := models.UserTypeInputDb
	tests := []testCase{
		{
			name: "internal server error from revoking",
			params: authz.RevokeRoleFromUserParams{
				ID:          "testUser",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromUserBody{
					Roles:    []string{"testRole"},
					UserType: userType,
				},
			},
			principal:     &models.Principal{Username: "user1"},
			revokeErr:     fmt.Errorf("internal server error"),
			expectedError: "internal server error",
		},
		{
			name: "internal server error from getting role",
			params: authz.RevokeRoleFromUserParams{
				ID:          "testUser",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromUserBody{
					Roles:    []string{"testRole"},
					UserType: userType,
				},
			},
			principal:     &models.Principal{Username: "user1"},
			getRolesErr:   fmt.Errorf("internal server error"),
			expectedError: "internal server error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Users(tt.params.ID)[0]).Return(nil)
			controller.On("GetRoles", tt.params.Body.Roles[0]).Return(map[string][]authorization.Policy{tt.params.Body.Roles[0]: {}}, tt.getRolesErr)
			if tt.getRolesErr == nil {
				controller.On("GetUsers", "testUser").Return(map[string]apikey.UserView{"testUser": {}}, nil)
				controller.On("RevokeRolesForUser", conv.UserNameWithTypeFromId(tt.params.ID, authentication.AuthType(tt.params.Body.UserType)), tt.params.Body.Roles[0]).Return(tt.revokeErr)
			}

			h := &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
			}
			res := h.revokeRoleFromUser(tt.params, tt.principal)
			parsed, ok := res.(*authz.RevokeRoleFromUserInternalServerError)
			assert.True(t, ok)

			if tt.expectedError != "" {
				assert.Contains(t, parsed.Payload.Error[0].Message, tt.expectedError)
			}
		})
	}
}

func TestRevokeRoleFromGroupInternalServerError(t *testing.T) {
	type testCase struct {
		name          string
		params        authz.RevokeRoleFromGroupParams
		principal     *models.Principal
		getRolesErr   error
		revokeErr     error
		expectedError string
	}

	tests := []testCase{
		{
			name: "internal server error from revoking",
			params: authz.RevokeRoleFromGroupParams{
				ID:          "testUser",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromGroupBody{
					Roles: []string{"testRole"}, GroupType: models.GroupTypeOidc,
				},
			},
			principal:     &models.Principal{Username: "root-user"},
			revokeErr:     fmt.Errorf("internal server error"),
			expectedError: "internal server error",
		},
		{
			name: "internal server error from getting role",
			params: authz.RevokeRoleFromGroupParams{
				ID:          "testUser",
				HTTPRequest: req,
				Body: authz.RevokeRoleFromGroupBody{
					Roles: []string{"testRole"}, GroupType: models.GroupTypeOidc,
				},
			},
			principal:     &models.Principal{Username: "root-user"},
			getRolesErr:   fmt.Errorf("internal server error"),
			expectedError: "internal server error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Groups(authentication.AuthType(tt.params.Body.GroupType), tt.params.ID)[0]).Return(nil)
			controller.On("GetRoles", tt.params.Body.Roles[0]).Return(map[string][]authorization.Policy{tt.params.Body.Roles[0]: {}}, tt.getRolesErr)
			if tt.getRolesErr == nil {
				controller.On("RevokeRolesForUser", conv.PrefixGroupName(tt.params.ID), tt.params.Body.Roles[0]).Return(tt.revokeErr)
			}

			h := &authZHandlers{
				authorizer: authorizer,
				controller: controller,
				logger:     logger,
				rbacconfig: rbacconf.Config{
					RootUsers: []string{"root-user"},
				},
			}
			res := h.revokeRoleFromGroup(tt.params, tt.principal)
			parsed, ok := res.(*authz.RevokeRoleFromGroupInternalServerError)
			assert.True(t, ok)

			if tt.expectedError != "" {
				assert.Contains(t, parsed.Payload.Error[0].Message, tt.expectedError)
			}
		})
	}
}

// TestRevokeRoleFromUser_Namespaces — namespaced short → 403-at-authz on
// the qualified resource; global op qualified → 200.
func TestRevokeRoleFromUser_Namespaces(t *testing.T) {
	userType := models.UserTypeInputDb
	roles := []string{"testRole"}

	tests := []struct {
		name             string
		userID           string
		principalNS      string
		isGlobalOperator bool
		authzKey         string
		wantStatus       any
	}{
		{
			name:        "namespaced caller short name no grant returns 403",
			userID:      "bob",
			principalNS: "customer1",
			authzKey:    "customer1:bob",
			wantStatus:  &authz.RevokeRoleFromUserForbidden{},
		},
		{
			name:             "global operator qualified passthrough succeeds",
			userID:           "customer1:bob",
			isGlobalOperator: true,
			authzKey:         "customer1:bob",
			wantStatus:       &authz.RevokeRoleFromUserOK{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			principal := &models.Principal{
				Namespace:        tt.principalNS,
				IsGlobalOperator: tt.isGlobalOperator,
			}
			authorizer := authorization.NewMockAuthorizer(t)
			controller := NewMockControllerAndGetUsers(t)
			logger, _ := test.NewNullLogger()

			switch tt.wantStatus.(type) {
			case *authz.RevokeRoleFromUserForbidden:
				authorizer.On("Authorize", mock.Anything, principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Users(tt.authzKey)[0]).Return(fmt.Errorf("not allowed"))
			case *authz.RevokeRoleFromUserOK:
				authorizer.On("Authorize", mock.Anything, principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Users(tt.authzKey)[0]).Return(nil)
				controller.On("GetRoles", roles[0]).Return(map[string][]authorization.Policy{roles[0]: {}}, nil)
				controller.On("GetUsers", tt.authzKey).Return(map[string]apikey.UserView{tt.authzKey: {}}, nil)
				controller.On("RevokeRolesForUser", conv.UserNameWithTypeFromId(tt.authzKey, authentication.AuthType(userType)), roles[0]).Return(nil)
			}

			h := &authZHandlers{
				authorizer:        authorizer,
				controller:        controller,
				logger:            logger,
				namespacesEnabled: true,
			}
			res := h.revokeRoleFromUser(authz.RevokeRoleFromUserParams{
				ID:          tt.userID,
				HTTPRequest: req,
				Body:        authz.RevokeRoleFromUserBody{Roles: roles, UserType: userType},
			}, principal)
			assert.IsType(t, tt.wantStatus, res)
		})
	}
}
