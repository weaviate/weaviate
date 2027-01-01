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

package db_users

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/weaviate/weaviate/usecases/config"

	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/users"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
)

func TestSuccessRotate(t *testing.T) {
	principal := &models.Principal{}
	authorizer := authorization.NewMockAuthorizer(t)
	authorizer.On("Authorize", mock.Anything, principal, authorization.UPDATE, authorization.Users("user")[0]).Return(nil)
	dynUser := NewMockDbUserAndRolesGetter(t)
	dynUser.On("GetUsers", "user").Return(map[string]apikey.UserView{"user": {Id: "user"}}, nil)
	dynUser.On("CheckUserIdentifierExists", mock.Anything).Return(false, nil)
	dynUser.On("RotateKey", mock.Anything, "user", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	h := dynUserHandler{
		dbUsers:       dynUser,
		authorizer:    authorizer,
		dbUserEnabled: true,
	}

	res := h.rotateKey(users.RotateUserAPIKeyParams{UserID: "user", HTTPRequest: req}, principal)
	parsed, ok := res.(*users.RotateUserAPIKeyOK)
	assert.True(t, ok)
	assert.NotNil(t, parsed)

	require.Len(t, *parsed.Payload.Apikey, 88)
}

func TestRotateInternalServerError(t *testing.T) {
	principal := &models.Principal{}
	tests := []struct {
		name               string
		GetUserReturnErr   error
		GetUserReturnValue map[string]apikey.UserView
		GetRolesErr        error
		RotateKeyError     error
	}{
		{name: "get user error", GetUserReturnErr: errors.New("some error"), GetUserReturnValue: nil},
		{name: "get roles error", GetUserReturnValue: map[string]apikey.UserView{"user": {Id: "user", InternalIdentifier: "abc"}}, GetRolesErr: errors.New("some error")},
		{name: "rotate key error", GetUserReturnErr: nil, GetUserReturnValue: map[string]apikey.UserView{"user": {Id: "user", InternalIdentifier: "abc"}}, RotateKeyError: errors.New("some error")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			authorizer.On("Authorize", mock.Anything, principal, authorization.UPDATE, authorization.Users("user")[0]).Return(nil)
			dynUser := NewMockDbUserAndRolesGetter(t)
			dynUser.On("GetUsers", "user").Return(tt.GetUserReturnValue, tt.GetUserReturnErr)
			if tt.GetUserReturnErr == nil {
				dynUser.On("GetRolesForUserOrGroup", "user", authentication.AuthTypeDb, false).Return(map[string][]authorization.Policy{}, tt.GetRolesErr)
			}
			if tt.GetUserReturnErr == nil && tt.GetRolesErr == nil {
				dynUser.On("CheckUserIdentifierExists", mock.Anything).Return(false, nil)
				dynUser.On("RotateKey", mock.Anything, "user", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(tt.RotateKeyError)
			}

			h := dynUserHandler{
				dbUsers: dynUser, authorizer: authorizer, dbUserEnabled: true,
				rbacConfig: rbacconf.Config{Enabled: true},
			}

			res := h.rotateKey(users.RotateUserAPIKeyParams{UserID: "user", HTTPRequest: req}, principal)
			parsed, ok := res.(*users.RotateUserAPIKeyInternalServerError)
			assert.True(t, ok)
			assert.NotNil(t, parsed)
		})
	}
}

func TestRotateNotFound(t *testing.T) {
	principal := &models.Principal{}
	authorizer := authorization.NewMockAuthorizer(t)
	authorizer.On("Authorize", mock.Anything, principal, authorization.UPDATE, authorization.Users("user")[0]).Return(nil)
	dynUser := NewMockDbUserAndRolesGetter(t)
	dynUser.On("GetUsers", "user").Return(map[string]apikey.UserView{}, nil)

	h := dynUserHandler{
		dbUsers:    dynUser,
		authorizer: authorizer, dbUserEnabled: true,
	}

	res := h.rotateKey(users.RotateUserAPIKeyParams{UserID: "user", HTTPRequest: req}, principal)
	_, ok := res.(*users.RotateUserAPIKeyNotFound)
	assert.True(t, ok)
}

func TestRotateForbidden(t *testing.T) {
	principal := &models.Principal{}
	authorizer := authorization.NewMockAuthorizer(t)
	authorizer.On("Authorize", mock.Anything, principal, authorization.UPDATE, authorization.Users("user")[0]).Return(errors.New("some error"))

	dynUser := NewMockDbUserAndRolesGetter(t)

	h := dynUserHandler{
		dbUsers:    dynUser,
		authorizer: authorizer, dbUserEnabled: true,
	}

	res := h.rotateKey(users.RotateUserAPIKeyParams{UserID: "user", HTTPRequest: req}, principal)
	_, ok := res.(*users.RotateUserAPIKeyForbidden)
	assert.True(t, ok)
}

func TestRotateUnprocessableEntity(t *testing.T) {
	principal := &models.Principal{}
	authorizer := authorization.NewMockAuthorizer(t)
	authorizer.On("Authorize", mock.Anything, principal, authorization.UPDATE, authorization.Users("user")[0]).Return(nil)

	dynUser := NewMockDbUserAndRolesGetter(t)
	dynUser.On("GetUsers", "user").Return(map[string]apikey.UserView{}, nil)

	h := dynUserHandler{
		dbUsers:    dynUser,
		authorizer: authorizer, dbUserEnabled: true,

		staticApiKeysConfigs: config.StaticAPIKey{Enabled: true, Users: []string{"user"}, AllowedKeys: []string{"key"}},
	}

	res := h.rotateKey(users.RotateUserAPIKeyParams{UserID: "user", HTTPRequest: req}, principal)
	_, ok := res.(*users.RotateUserAPIKeyUnprocessableEntity)
	assert.True(t, ok)
}

func TestRotateNoDynamic(t *testing.T) {
	principal := &models.Principal{}
	authorizer := authorization.NewMockAuthorizer(t)
	authorizer.On("Authorize", mock.Anything, principal, authorization.UPDATE, authorization.Users("user")[0]).Return(nil)

	h := dynUserHandler{
		dbUsers:       NewMockDbUserAndRolesGetter(t),
		authorizer:    authorizer,
		dbUserEnabled: false,
	}

	res := h.rotateKey(users.RotateUserAPIKeyParams{UserID: "user", HTTPRequest: req}, principal)
	_, ok := res.(*users.RotateUserAPIKeyUnprocessableEntity)
	assert.True(t, ok)
}

// TestRotateKey_Namespaces — resolved-key flow; self-rotation is allowed
// (no self-target guard).
func TestRotateKey_Namespaces(t *testing.T) {
	tests := []struct {
		name             string
		userID           string
		principalNS      string
		isGlobalOperator bool
		authzKey         string
		wantStatus       any
	}{
		{
			name:        "namespaced principal own user succeeds",
			userID:      "bob",
			principalNS: "customer1",
			authzKey:    "customer1:bob",
			wantStatus:  &users.RotateUserAPIKeyOK{},
		},
		{
			name:        "namespaced principal self-rotation allowed",
			userID:      "alice",
			principalNS: "customer1",
			authzKey:    "customer1:alice",
			wantStatus:  &users.RotateUserAPIKeyOK{},
		},
		{
			name:        "namespaced principal foreign short returns 404",
			userID:      "bob",
			principalNS: "customer2",
			authzKey:    "customer2:bob",
			wantStatus:  &users.RotateUserAPIKeyNotFound{},
		},
		{
			name:             "global operator qualified passes through",
			userID:           "customer1:bob",
			isGlobalOperator: true,
			authzKey:         "customer1:bob",
			wantStatus:       &users.RotateUserAPIKeyOK{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			principal := &models.Principal{
				IsGlobalOperator: tt.isGlobalOperator,
				Namespace:        tt.principalNS,
			}
			authorizer := authorization.NewMockAuthorizer(t)
			authorizer.On("Authorize", mock.Anything, principal, authorization.UPDATE, authorization.Users(tt.authzKey)[0]).Return(nil)

			dynUser := NewMockDbUserAndRolesGetter(t)
			switch tt.wantStatus.(type) {
			case *users.RotateUserAPIKeyOK:
				dynUser.On("GetUsers", tt.authzKey).Return(map[string]apikey.UserView{tt.authzKey: {InternalIdentifier: "old-id"}}, nil)
				dynUser.On("CheckUserIdentifierExists", mock.Anything).Return(false, nil)
				dynUser.On("RotateKey", mock.Anything, tt.authzKey, mock.Anything, mock.Anything, "old-id", mock.Anything).Return(nil)
			case *users.RotateUserAPIKeyNotFound:
				dynUser.On("GetUsers", tt.authzKey).Return(map[string]apikey.UserView{}, nil)
			}

			h := dynUserHandler{
				dbUsers:           dynUser,
				authorizer:        authorizer,
				dbUserEnabled:     true,
				namespacesEnabled: true,
			}

			res := h.rotateKey(users.RotateUserAPIKeyParams{UserID: tt.userID, HTTPRequest: req}, principal)
			assert.IsType(t, tt.wantStatus, res)
		})
	}
}

// TestRotateKey_ResolveThenAuthorize — authz mocked only on the qualified key;
// a pre-resolution call on the raw short name would fail as an unexpected mock invocation.
func TestRotateKey_ResolveThenAuthorize(t *testing.T) {
	principal := &models.Principal{Namespace: "customer1"}
	authorizer := authorization.NewMockAuthorizer(t)
	authorizer.On("Authorize", mock.Anything, principal, authorization.UPDATE, authorization.Users("customer1:bob")[0]).Return(nil)

	dynUser := NewMockDbUserAndRolesGetter(t)
	dynUser.On("GetUsers", "customer1:bob").Return(map[string]apikey.UserView{"customer1:bob": {InternalIdentifier: "old-id"}}, nil)
	dynUser.On("CheckUserIdentifierExists", mock.Anything).Return(false, nil)
	dynUser.On("RotateKey", mock.Anything, "customer1:bob", mock.Anything, mock.Anything, "old-id", mock.Anything).Return(nil)

	h := dynUserHandler{
		dbUsers:           dynUser,
		authorizer:        authorizer,
		dbUserEnabled:     true,
		namespacesEnabled: true,
	}

	res := h.rotateKey(users.RotateUserAPIKeyParams{UserID: "bob", HTTPRequest: req}, principal)
	_, ok := res.(*users.RotateUserAPIKeyOK)
	require.True(t, ok, "expected 200, got %T", res)
}

func TestRotateKeyTargetPermissions(t *testing.T) {
	coll := func(verb, collection string) authorization.Policy {
		return authorization.Policy{Resource: authorization.Collections(collection)[0], Verb: verb, Domain: authorization.SchemaDomain}
	}
	readUser := func(user string) authorization.Policy {
		return authorization.Policy{Resource: authorization.Users(user)[0], Verb: authorization.READ, Domain: authorization.UsersDomain}
	}
	admin := &models.Principal{Username: "admin", UserType: models.UserTypeInputDb}
	nsAdmin := &models.Principal{Username: "customer1:admin", UserType: models.UserTypeInputDb, Namespace: "customer1"}

	tests := []struct {
		name              string
		principal         *models.Principal
		namespacesEnabled bool
		userID            string
		internalKey       string
		targetRoles       map[string][]authorization.Policy
		callerHolds       []authorization.Policy
		wantOK            bool
	}{
		{
			name:        "caller holds only the first of one role's permissions",
			principal:   admin,
			userID:      "user",
			internalKey: "user",
			targetRoles: map[string][]authorization.Policy{
				"editor": {coll(authorization.READ, "Movies"), coll(authorization.DELETE, "Movies")},
			},
			callerHolds: []authorization.Policy{coll(authorization.READ, "Movies")},
		},
		{
			name:        "self-rotation with only update on itself",
			principal:   &models.Principal{Username: "user", UserType: models.UserTypeInputDb},
			userID:      "user",
			internalKey: "user",
			targetRoles: map[string][]authorization.Policy{"deleter": {coll(authorization.DELETE, "Movies")}},
			wantOK:      true,
		},
		{
			name:              "namespaced caller: global role projected into the target's namespace",
			principal:         nsAdmin,
			namespacesEnabled: true,
			userID:            "bob",
			internalKey:       "customer1:bob",
			targetRoles:       map[string][]authorization.Policy{"viewer": {coll(authorization.READ, "Movies")}},
			callerHolds:       []authorization.Policy{coll(authorization.READ, "customer1:Movies")},
			wantOK:            true,
		},
		{
			name:              "namespaced caller: a role bound to another namespace does not end the check",
			principal:         nsAdmin,
			namespacesEnabled: true,
			userID:            "bob",
			internalKey:       "customer1:bob",
			targetRoles:       map[string][]authorization.Policy{"mixed": {coll(authorization.READ, "customer2:Movies"), coll(authorization.READ, "Movies")}},
		},
		{
			name:              "global caller: a bare user grant is checked in the target's namespace",
			principal:         admin,
			namespacesEnabled: true,
			userID:            "customer1:target",
			internalKey:       "customer1:target",
			targetRoles:       map[string][]authorization.Policy{"reader": {readUser("bob")}},
			callerHolds:       []authorization.Policy{readUser("bob")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.UPDATE, authorization.Users(tt.internalKey)[0]).Return(nil)
			authorizer.On("AuthorizeSilent", mock.Anything, tt.principal, mock.Anything, mock.Anything).
				Return(func(_ context.Context, _ *models.Principal, verb string, resources ...string) error {
					for _, held := range tt.callerHolds {
						if held.Verb == verb && held.Resource == resources[0] {
							return nil
						}
					}
					return fmt.Errorf("forbidden: %s on %s", verb, resources[0])
				}).Maybe()

			dynUser := NewMockDbUserAndRolesGetter(t)
			dynUser.On("GetUsers", tt.internalKey).Return(map[string]apikey.UserView{tt.internalKey: {InternalIdentifier: "old-id"}}, nil)
			dynUser.On("GetRolesForUserOrGroup", tt.internalKey, authentication.AuthTypeDb, false).Return(tt.targetRoles, nil).Maybe()
			if tt.wantOK {
				dynUser.On("CheckUserIdentifierExists", mock.Anything).Return(false, nil)
				dynUser.On("RotateKey", mock.Anything, tt.internalKey, mock.Anything, mock.Anything, "old-id", mock.Anything).Return(nil)
			}

			h := dynUserHandler{
				dbUsers:           dynUser,
				authorizer:        authorizer,
				dbUserEnabled:     true,
				rbacConfig:        rbacconf.Config{Enabled: true},
				namespacesEnabled: tt.namespacesEnabled,
			}

			res := h.rotateKey(users.RotateUserAPIKeyParams{UserID: tt.userID, HTTPRequest: req}, tt.principal)
			if tt.wantOK {
				require.IsType(t, &users.RotateUserAPIKeyOK{}, res)
				return
			}
			forbidden, ok := res.(*users.RotateUserAPIKeyForbidden)
			require.True(t, ok, "expected 403, got %T", res)
			require.NotContains(t, forbidden.Payload.Error[0].Message, "collections/", "403 must not name the target's permissions")
			dynUser.AssertNotCalled(t, "RotateKey", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

func TestRotateKeyRootTarget(t *testing.T) {
	const target = "imported-root"
	rootConf := rbacconf.Config{Enabled: true, RootUsers: []string{target}, RootGroups: []string{"ops"}}

	tests := []struct {
		name      string
		principal *models.Principal
		wantOK    bool
	}{
		{
			name:      "admin holding every permission of the target",
			principal: &models.Principal{Username: "admin", UserType: models.UserTypeInputDb},
		},
		{
			name:      "root caller by group",
			principal: &models.Principal{Username: "oidc-user", UserType: models.UserTypeInputOidc, Groups: []string{"ops"}},
			wantOK:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := authorization.NewMockAuthorizer(t)
			authorizer.On("Authorize", mock.Anything, tt.principal, authorization.UPDATE, authorization.Users(target)[0]).Return(nil)
			authorizer.On("AuthorizeSilent", mock.Anything, tt.principal, mock.Anything, mock.Anything).Return(nil).Maybe()

			dynUser := NewMockDbUserAndRolesGetter(t)
			dynUser.On("GetUsers", target).Return(map[string]apikey.UserView{target: {InternalIdentifier: "old-id"}}, nil)
			rootRole := map[string][]authorization.Policy{authorization.Root: {{Resource: "*", Verb: authorization.UPDATE, Domain: "*"}}}
			dynUser.On("GetRolesForUserOrGroup", target, authentication.AuthTypeDb, false).Return(rootRole, nil).Maybe()
			if tt.wantOK {
				dynUser.On("CheckUserIdentifierExists", mock.Anything).Return(false, nil)
				dynUser.On("RotateKey", mock.Anything, target, mock.Anything, mock.Anything, "old-id", mock.Anything).Return(nil)
			}

			h := dynUserHandler{dbUsers: dynUser, authorizer: authorizer, dbUserEnabled: true, rbacConfig: rootConf}

			res := h.rotateKey(users.RotateUserAPIKeyParams{UserID: target, HTTPRequest: req}, tt.principal)
			if tt.wantOK {
				require.IsType(t, &users.RotateUserAPIKeyOK{}, res)
				return
			}
			forbidden, ok := res.(*users.RotateUserAPIKeyForbidden)
			require.True(t, ok, "expected 403, got %T", res)
			require.Contains(t, forbidden.Payload.Error[0].Message, "root user")
			dynUser.AssertNotCalled(t, "RotateKey", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// TestRotateKeyPlaceholderTarget pins that update_users alone does not rotate the key
// of a DB user named wv_internal_empty. Nodes not yet upgraded grant that key every
// custom role, so the role lookup has to keep returning them to rotateKey.
func TestRotateKeyPlaceholderTarget(t *testing.T) {
	logger, _ := test.NewNullLogger()
	rbacConfig := rbacconf.Config{Enabled: true}
	m, err := rbac.New(filepath.Join(t.TempDir(), "policy.csv"), rbacConfig, config.Authentication{}, false, nil, logger, logger)
	require.NoError(t, err)
	require.NoError(t, m.CreateRolesPermissions(map[string][]authorization.Policy{
		"finance-reader": {{Resource: authorization.CollectionsMetadata("Invoices")[0], Verb: authorization.READ, Domain: authorization.SchemaDomain}},
		"user-updater":   {{Resource: authorization.Users("*")[0], Verb: authorization.UPDATE, Domain: authorization.UsersDomain}},
	}))
	require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId("mallory", authentication.AuthTypeDb), []string{"user-updater"}))
	roles, err := m.GetRolesForUserOrGroup(conv.InternalPlaceHolder, authentication.AuthTypeDb, false)
	require.NoError(t, err)

	// No RotateKey is mocked, because the rotation is refused before the store call.
	dynUser := NewMockDbUserAndRolesGetter(t)
	dynUser.On("GetUsers", conv.InternalPlaceHolder).Return(map[string]apikey.UserView{conv.InternalPlaceHolder: {InternalIdentifier: "old-id"}}, nil)
	dynUser.On("GetRolesForUserOrGroup", conv.InternalPlaceHolder, authentication.AuthTypeDb, false).Return(roles, nil)
	h := dynUserHandler{dbUsers: dynUser, authorizer: m, dbUserEnabled: true, rbacConfig: rbacConfig}

	res := h.rotateKey(users.RotateUserAPIKeyParams{UserID: conv.InternalPlaceHolder, HTTPRequest: req},
		&models.Principal{Username: "mallory", UserType: models.UserTypeInputDb})
	forbidden, ok := res.(*users.RotateUserAPIKeyForbidden)
	require.True(t, ok, "expected 403, got %T", res)
	require.Contains(t, forbidden.Payload.Error[0].Message, "less or equal permissions")
}
