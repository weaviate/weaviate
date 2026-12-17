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
	"context"
	"path/filepath"
	"testing"

	"github.com/go-openapi/runtime/middleware"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/authz"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
)

// TestUserGrantToHoldersInAnyNamespace drives the REST handlers with the real
// enforcer. ops grants users/bob, which a holder in customer1 uses to reach
// customer1:bob, so ops must reach the bob of every namespace itself.
func TestUserGrantToHoldersInAnyNamespace(t *testing.T) {
	users := func(action, pattern string) *models.Permission {
		return &models.Permission{Action: String(action), Users: &models.PermissionUsers{Users: String(pattern)}}
	}
	matchRoles := func(action string) *models.Permission {
		return &models.Permission{Action: String(action), Roles: &models.PermissionRoles{Role: String("*"), Scope: String(models.PermissionRolesScopeMatch)}}
	}
	ops := &models.Principal{Username: "ops", UserType: models.UserTypeInputDb, IsGlobalOperator: true}

	// setup gives ops action on each held user pattern. The role "bob" grants
	// action on bob to nobody yet, and "movies" is held by group eng and carl.
	setup := func(t *testing.T, namespacesEnabled bool, action string, held []string) (*authZHandlers, *rbac.Manager) {
		t.Helper()
		logger, _ := test.NewNullLogger()
		m, err := rbac.New(filepath.Join(t.TempDir(), "policy.csv"), rbacconf.Config{Enabled: true},
			config.Authentication{APIKey: config.StaticAPIKey{Enabled: true, Users: []string{"ops"}}}, namespacesEnabled, nil, logger, logger)
		require.NoError(t, err)
		opsPermissions := []*models.Permission{
			matchRoles(authorization.CreateRoles), matchRoles(authorization.UpdateRoles), matchRoles(authorization.DeleteRoles),
			{Action: String(authorization.AssignAndRevokeGroups), Groups: &models.PermissionGroups{Group: String("eng"), GroupType: models.GroupTypeOidc}},
		}
		for _, pattern := range held {
			opsPermissions = append(opsPermissions, users(action, pattern))
		}
		policies, err := conv.RolesToPolicies(
			&models.Role{Name: String("ops-role"), Permissions: opsPermissions},
			&models.Role{Name: String("bob"), Permissions: []*models.Permission{users(action, "bob")}},
			&models.Role{Name: String("movies"), Permissions: []*models.Permission{{
				Action: String(authorization.ReadCollections), Collections: &models.PermissionCollections{Collection: String("Movies")},
			}}},
		)
		require.NoError(t, err)
		require.NoError(t, m.CreateRolesPermissions(policies))
		for subject, role := range map[string]string{
			conv.UserNameWithTypeFromId("ops", authentication.AuthTypeDb):            "ops-role",
			conv.UserNameWithTypeFromId("customer1:carl", authentication.AuthTypeDb): "movies",
			conv.PrefixGroupName("eng"):                                              "movies",
		} {
			require.NoError(t, m.AddRolesForUser(subject, []string{role}))
		}
		return &authZHandlers{
			authorizer: m, controller: rbacController{m}, logger: logger, namespacesEnabled: namespacesEnabled,
		}, m
	}
	assignToGroup := func(h *authZHandlers) middleware.Responder {
		return h.assignRoleToGroup(authz.AssignRoleToGroupParams{
			ID: "eng", HTTPRequest: req, Body: authz.AssignRoleToGroupBody{Roles: []string{"bob"}, GroupType: models.GroupTypeOidc},
		}, ops)
	}
	addToHeldRole := func(h *authZHandlers, action string) middleware.Responder {
		return h.addPermissions(authz.AddPermissionsParams{
			ID: "movies", HTTPRequest: req, Body: authz.AddPermissionsBody{Permissions: []*models.Permission{users(action, "bob")}},
		}, ops)
	}

	tests := []struct {
		name               string
		namespacesDisabled bool
		held               []string
		forbidden          bool
	}{
		{name: "only the global bob", held: []string{"bob"}, forbidden: true},
		{name: "every user starting with b", held: []string{"b*"}, forbidden: true},
		{name: "every user", held: []string{"*"}},
		{name: "every user ending in bob", held: []string{"*bob"}},
		{name: "the global bob and the bob of every namespace", held: []string{"bob", "*:bob"}},
		{name: "namespaces disabled", namespacesDisabled: true, held: []string{"bob"}},
	}
	for _, action := range []struct{ name, verb string }{
		{name: authorization.ReadUsers, verb: authorization.READ},
		{name: authorization.DeleteUsers, verb: authorization.DELETE},
	} {
		for _, tt := range tests {
			// alice gets roles through group eng, carl is assigned them directly.
			alice := &models.Principal{Username: "customer1:alice", UserType: models.UserTypeInputOidc, Namespace: "customer1", Groups: []string{"eng"}}
			carl := &models.Principal{Username: "customer1:carl", UserType: models.UserTypeInputDb, Namespace: "customer1"}
			bob := "customer1:bob"
			if tt.namespacesDisabled {
				alice.Namespace, carl.Namespace, bob = "", "", "bob"
			}
			reachesBob := func(m *rbac.Manager, principal *models.Principal) bool {
				return m.Authorize(context.Background(), principal, action.verb, authorization.Users(bob)...) == nil
			}
			denied := "insufficient permissions to " + action.name + " [[Domain: users, User: *:bob]]"

			t.Run(action.name+"/"+tt.name+"/assign role to group", func(t *testing.T) {
				h, m := setup(t, !tt.namespacesDisabled, action.name, tt.held)
				require.False(t, reachesBob(m, alice))
				res := assignToGroup(h)
				if tt.forbidden {
					require.IsType(t, &authz.AssignRoleToGroupForbidden{}, res)
					require.Contains(t, res.(*authz.AssignRoleToGroupForbidden).Payload.Error[0].Message, denied)
				} else {
					require.IsType(t, &authz.AssignRoleToGroupOK{}, res)
				}
				require.Equal(t, !tt.forbidden, reachesBob(m, alice))
			})
			t.Run(action.name+"/"+tt.name+"/add permission to held role", func(t *testing.T) {
				h, m := setup(t, !tt.namespacesDisabled, action.name, tt.held)
				require.False(t, reachesBob(m, alice))
				require.False(t, reachesBob(m, carl))
				res := addToHeldRole(h, action.name)
				if tt.forbidden {
					require.IsType(t, &authz.AddPermissionsForbidden{}, res)
					require.Contains(t, res.(*authz.AddPermissionsForbidden).Payload.Error[0].Message, denied)
				} else {
					require.IsType(t, &authz.AddPermissionsOK{}, res)
				}
				require.Equal(t, !tt.forbidden, reachesBob(m, alice))
				require.Equal(t, !tt.forbidden, reachesBob(m, carl))
			})
		}
	}

	// None of these gives a namespaced user a permission, so holding bob is enough.
	for _, tt := range []struct {
		name string
		call func(h *authZHandlers) middleware.Responder
		want middleware.Responder
	}{
		{name: "create role", want: &authz.CreateRoleCreated{}, call: func(h *authZHandlers) middleware.Responder {
			return h.createRole(authz.CreateRoleParams{HTTPRequest: req, Body: &models.Role{Name: String("new"), Permissions: []*models.Permission{users(authorization.ReadUsers, "bob")}}}, ops)
		}},
		{name: "remove permissions", want: &authz.RemovePermissionsOK{}, call: func(h *authZHandlers) middleware.Responder {
			return h.removePermissions(authz.RemovePermissionsParams{ID: "bob", HTTPRequest: req, Body: authz.RemovePermissionsBody{Permissions: []*models.Permission{users(authorization.ReadUsers, "bob")}}}, ops)
		}},
		{name: "delete role", want: &authz.DeleteRoleNoContent{}, call: func(h *authZHandlers) middleware.Responder {
			return h.deleteRole(authz.DeleteRoleParams{ID: "bob", HTTPRequest: req}, ops)
		}},
	} {
		t.Run("holding only the global bob/"+tt.name, func(t *testing.T) {
			h, _ := setup(t, true, authorization.ReadUsers, []string{"bob"})
			require.IsType(t, tt.want, tt.call(h))
		})
	}
}
