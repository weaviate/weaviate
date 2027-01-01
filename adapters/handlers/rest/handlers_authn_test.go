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

package rest

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/db_users"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/users"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
)

// TestGetOwnInfo pins that GET /users/me strips the caller's own namespace
// from every namespace-bearing field a role can carry — including the user-ref
// added by namespaced user management — for a namespaced caller, while an
// operator's response stays raw.
func TestGetOwnInfo(t *testing.T) {
	// A role whose only permission references a user id in the caller's own
	// namespace. Built via the conv round-trip so it is a real stored policy.
	userRefPerm := &models.Permission{
		Action: strPtr("read_users"),
		Users:  &models.PermissionUsers{Users: strPtr("customer1:apiuser")},
	}
	policyPtrs, err := conv.PermissionToPolicies(userRefPerm)
	require.NoError(t, err)
	policies := make([]authorization.Policy, len(policyPtrs))
	for i, p := range policyPtrs {
		policies[i] = *p
	}

	expiresAt := strfmt.DateTime(time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC))

	tests := []struct {
		name      string
		principal *models.Principal
		// lookup is what GetUsers returns for the principal's name. A nil lookup
		// sets no expectation, so a call to GetUsers fails the row.
		lookup        map[string]apikey.UserView
		lookupErr     error
		wantUser      string
		wantExpiresAt *strfmt.DateTime
	}{
		{
			name:      "namespaced caller: own-namespace user-ref stripped",
			principal: &models.Principal{Username: "customer1:u", UserType: "db", Namespace: "customer1", IsDynamicDbUser: true},
			lookup:    map[string]apikey.UserView{},
			wantUser:  "apiuser",
		},
		{
			name:      "static key operator: response stays raw, store not read even if a DB user shares its name",
			principal: &models.Principal{Username: "admin", UserType: "db", IsGlobalOperator: true},
			wantUser:  "customer1:apiuser",
		},
		{
			name:          "namespaced db caller's expiry is read by its qualified name",
			principal:     &models.Principal{Username: "customer1:u", UserType: "db", Namespace: "customer1", IsDynamicDbUser: true},
			lookup:        map[string]apikey.UserView{"customer1:u": {Id: "customer1:u", ExpiresAt: time.Time(expiresAt)}},
			wantUser:      "apiuser",
			wantExpiresAt: &expiresAt,
		},
		{
			name:      "store read fails",
			principal: &models.Principal{Username: "customer1:u", UserType: "db", Namespace: "customer1", IsDynamicDbUser: true},
			lookup:    map[string]apikey.UserView{},
			lookupErr: errors.New("store unavailable"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			controller := authorization.NewMockController(t)
			controller.On("GetRolesForUserOrGroup", tt.principal.Username, mock.Anything, false).
				Return(map[string][]authorization.Policy{"viewer": policies}, nil)
			localUsers := db_users.NewMockDbUserAndRolesGetter(t)
			if tt.lookup != nil {
				localUsers.On("GetUsers", tt.principal.Username).Return(tt.lookup, tt.lookupErr)
			}

			logger, _ := test.NewNullLogger()
			h := &authNHandlers{
				authzController: controller,
				rbacConfig:      rbacconf.Config{Enabled: true},
				localUsers:      localUsers,
				dbUsersEnabled:  true,
				logger:          logger,
			}

			res := h.getOwnInfo(users.GetOwnInfoParams{}, tt.principal)
			if tt.lookupErr != nil {
				_, ok := res.(*users.GetOwnInfoInternalServerError)
				require.True(t, ok, "got %T", res)
				return
			}
			parsed, ok := res.(*users.GetOwnInfoOK)
			require.True(t, ok, "got %T", res)
			require.Len(t, parsed.Payload.Roles, 1)
			require.Len(t, parsed.Payload.Roles[0].Permissions, 1)
			require.NotNil(t, parsed.Payload.Roles[0].Permissions[0].Users)
			require.Equal(t, tt.wantUser, *parsed.Payload.Roles[0].Permissions[0].Users.Users)
			require.Equal(t, tt.wantExpiresAt, parsed.Payload.ExpiresAt)
		})
	}
}

func TestGetOwnInfoBackupPrincipalsView(t *testing.T) {
	manage := authorization.ManageBackups
	collection := &models.Permission{Action: &manage, Backups: &models.PermissionBackups{Collection: strPtr("Movies")}}
	policyPtrs, err := conv.PermissionToPolicies(collection,
		&models.Permission{Action: &manage, Backups: authorization.AllBackupUsers},
		&models.Permission{Action: &manage, Backups: authorization.AllBackupRoles},
	)
	require.NoError(t, err)
	policies := make([]authorization.Policy, len(policyPtrs))
	for i, p := range policyPtrs {
		policies[i] = *p
	}
	for _, tt := range []struct {
		name   string
		header string // empty sends no header
		want   int
	}{
		{name: "no header omits users and roles grants", want: 1},
		{name: "header false omits users and roles grants", header: "false", want: 1},
		{name: "header true returns them", header: "true", want: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			principal := &models.Principal{Username: "u", UserType: models.UserTypeInputDb}
			controller := authorization.NewMockController(t)
			controller.On("GetRolesForUserOrGroup", principal.Username, mock.Anything, false).
				Return(map[string][]authorization.Policy{"backup-role": policies}, nil)
			logger, _ := test.NewNullLogger()
			h := &authNHandlers{authzController: controller, rbacConfig: rbacconf.Config{Enabled: true}, logger: logger}

			req := httptest.NewRequest(http.MethodGet, "/v1/users/own-info", nil)
			if tt.header != "" {
				req.Header.Set(conv.AcceptBackupPrincipalsHeader, tt.header)
			}
			res := h.getOwnInfo(users.GetOwnInfoParams{HTTPRequest: req}, principal)
			parsed, ok := res.(*users.GetOwnInfoOK)
			require.True(t, ok, "got %T", res)
			require.Len(t, parsed.Payload.Roles, 1)
			perms := parsed.Payload.Roles[0].Permissions
			require.Len(t, perms, tt.want)
			require.Equal(t, collection, perms[0])
		})
	}
}

// TestGetOwnInfo_PlaceholderUser pins that a DB user named wv_internal_empty reads
// none of the custom roles assigned to the placeholder. An OIDC user of that name is
// another subject and reads the role assigned to it.
func TestGetOwnInfo_PlaceholderUser(t *testing.T) {
	logger, _ := test.NewNullLogger()
	rbacConfig := rbacconf.Config{Enabled: true}
	m, err := rbac.New(filepath.Join(t.TempDir(), "policy.csv"), rbacConfig, config.Authentication{}, false, nil, logger, logger)
	require.NoError(t, err)
	require.NoError(t, m.CreateRolesPermissions(map[string][]authorization.Policy{
		"finance-reader": {{Resource: authorization.CollectionsMetadata("Invoices")[0], Verb: authorization.READ, Domain: authorization.SchemaDomain}},
	}))
	require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId(conv.InternalPlaceHolder, authentication.AuthTypeOIDC), []string{"finance-reader"}))
	h := &authNHandlers{authzController: m, rbacConfig: rbacConfig, logger: logger}

	for userType, wantRoles := range map[models.UserTypeInput]int{models.UserTypeInputDb: 0, models.UserTypeInputOidc: 1} {
		t.Run(string(userType), func(t *testing.T) {
			res := h.getOwnInfo(users.GetOwnInfoParams{}, &models.Principal{Username: conv.InternalPlaceHolder, UserType: userType})
			parsed, ok := res.(*users.GetOwnInfoOK)
			require.True(t, ok, "got %T", res)
			require.Len(t, parsed.Payload.Roles, wantRoles)
		})
	}
}
