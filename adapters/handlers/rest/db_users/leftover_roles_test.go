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

package db_users

import (
	"errors"
	"testing"

	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/experimental"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/users"
	"github.com/weaviate/weaviate/entities/dbuser"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
)

// TestNewUserStartsWithoutLeftoverRoles covers both ways to create a db user
// with a fresh credential: roles still stored for the id are revoked before the
// user exists, and the user is not created if they cannot be. If a concurrent
// create took the id, its roles stay.
func TestNewUserStartsWithoutLeftoverRoles(t *testing.T) {
	const key = "ns1:bob"
	principal := &models.Principal{Username: "root-user", IsGlobalOperator: true}

	// Each create returns an empty string if the user was created, else the error.
	creates := map[string]func(t *testing.T, h *dynUserHandler, dynUser *MockDbUserAndRolesGetter) string{
		"create": func(t *testing.T, h *dynUserHandler, _ *MockDbUserAndRolesGetter) string {
			res := h.createUser(users.CreateUserParams{UserID: key, HTTPRequest: req}, principal)
			switch r := res.(type) {
			case *users.CreateUserCreated:
				return ""
			case *users.CreateUserConflict:
				return r.Payload.Error[0].Message
			}
			return responderErrMessage(t, res)
		},
		"import": func(t *testing.T, h *dynUserHandler, dynUser *MockDbUserAndRolesGetter) string {
			dynUser.On("ExportUsers", key).Return(map[string]dbuser.ExportRecord{}, nil)
			id := "bob"
			rec := &models.DBUserCredential{UserID: &id, UserIdentifier: "identifier-16-ch", SecureHash: strongHash, APIKeyFirstLetters: "abc", Active: true}
			res := h.importUsers(experimental.ImportUsersParams{
				HTTPRequest: req,
				Body:        &models.UserImportRequest{Namespace: "ns1", Users: []*models.DBUserCredential{rec}},
			}, principal)
			parsed, ok := res.(*experimental.ImportUsersOK)
			require.True(t, ok)
			require.Len(t, parsed.Payload.Results, 1)
			return parsed.Payload.Results[0].Error
		},
	}

	tests := []struct {
		name   string
		stored map[string][]authorization.Policy
		getErr error
		// recheck is the user lookup made once stored roles are found.
		recheck     map[string]apikey.UserView
		recheckErr  error
		revokeErr   error
		wantRevoked []string
		wantErr     string
	}{
		{name: "no stored roles"},
		{
			name:        "stored roles are revoked first",
			stored:      map[string][]authorization.Policy{"writer": {}, authorization.Admin: {}},
			wantRevoked: []string{authorization.Admin, "writer"},
		},
		{name: "role lookup fails", getErr: errors.New("no leader"), wantErr: "no leader"},
		{
			name:    "a concurrent create took the id, so the roles are its own",
			stored:  map[string][]authorization.Policy{"writer": {}},
			recheck: map[string]apikey.UserView{key: {}},
			wantErr: "already exists",
		},
		{
			name:       "user lookup fails",
			stored:     map[string][]authorization.Policy{"writer": {}},
			recheckErr: errors.New("no leader"),
			wantErr:    "no leader",
		},
		{
			name:        "revoke fails",
			stored:      map[string][]authorization.Policy{"writer": {}},
			wantRevoked: []string{"writer"},
			revokeErr:   errors.New("no leader"),
			wantErr:     "no leader",
		},
	}

	for createName, create := range creates {
		for _, tt := range tests {
			t.Run(createName+"/"+tt.name, func(t *testing.T) {
				authorizer := authorization.NewMockAuthorizer(t)
				authorizer.On("Authorize", mock.Anything, principal, mock.Anything, authorization.Users(key)[0]).Return(nil)

				dynUser := NewMockDbUserAndRolesGetter(t)
				dynUser.On("CheckUserIdentifierExists", mock.Anything).Return(false, nil)
				before := []*mock.Call{
					dynUser.On("GetRolesForUserOrGroup", key, authentication.AuthTypeDb, false).Return(tt.stored, tt.getErr).Once(),
				}
				if len(tt.wantRevoked) > 0 {
					args := []any{conv.UserNameWithTypeFromId(key, authentication.AuthTypeDb)}
					for _, role := range tt.wantRevoked {
						args = append(args, role)
					}
					before = append(before, dynUser.On("RevokeRolesForUser", args...).Return(tt.revokeErr).Once())
				}
				if createName == "create" {
					dynUser.On("GetUsers", key).Return(map[string]apikey.UserView{}, nil).Once()
				}
				if len(tt.stored) > 0 {
					dynUser.On("GetUsers", key).Return(tt.recheck, tt.recheckErr).Once()
				}
				// Without this expectation the mock fails the test on any CreateUser call.
				if tt.wantErr == "" {
					dynUser.On("CreateUser", mock.Anything, key, mock.Anything, mock.Anything, mock.Anything, "ns1", mock.Anything).
						Return(nil).NotBefore(before...)
				}

				logger, hook := logrustest.NewNullLogger()
				h := &dynUserHandler{
					rbacConfig: rbacconf.Config{Enabled: true, RootUsers: []string{"root-user"}},
					dbUsers:    dynUser, authorizer: authorizer, dbUserEnabled: true,
					namespacesEnabled: true, namespaces: activeNsExister(t), logger: logger,
				}

				errMsg := create(t, h, dynUser)
				if tt.wantErr != "" {
					require.Contains(t, errMsg, tt.wantErr)
					require.NotContains(t, errMsg, apikey.ErrUserExists.Error())
					require.Empty(t, hook.AllEntries())
					return
				}
				require.Empty(t, errMsg)
				if len(tt.wantRevoked) == 0 {
					require.Empty(t, hook.AllEntries())
					return
				}
				require.Len(t, hook.AllEntries(), 1)
				require.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
				require.Equal(t, key, hook.LastEntry().Data["user"])
				require.Equal(t, tt.wantRevoked, hook.LastEntry().Data["roles"])
			})
		}
	}
}
