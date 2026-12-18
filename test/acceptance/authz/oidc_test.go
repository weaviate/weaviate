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
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/weaviate/mockoidc"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/client/authz"
	"github.com/weaviate/weaviate/client/experimental"
	clschema "github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

func TestRbacWithOIDC(t *testing.T) {
	customKey := "custom-key"
	customUser := "custom-user"
	tests := []struct {
		name          string
		image         *docker.Compose
		nameCollision bool // same username for DB and OIDC
		onlyOIDC      bool
	}{
		{
			name: "RBAC with OIDC",
			image: docker.New().
				WithWeaviate().WithMockOIDC().WithRBAC().WithRbacRoots("admin-user"),
			nameCollision: false,
			onlyOIDC:      true,
		},
		{
			name: "RBAC with OIDC and API key",
			image: docker.New().
				WithWeaviate().WithMockOIDC().WithRBAC().WithRbacRoots("admin-user").
				WithApiKey().WithUserApiKey("other", "random-key"),
			nameCollision: false,
		},
		{
			name: "RBAC with OIDC and API key overlapping user names",
			image: docker.New().
				WithWeaviate().WithMockOIDC().
				WithRBAC().WithRbacRoots("admin-user").
				WithApiKey().WithUserApiKey("other", "random-key").
				WithApiKey().WithUserApiKey("custom-user", customKey),
			nameCollision: true,
		},
		{
			name: "RBAC with OIDC with certificate",
			image: docker.New().
				WithWeaviate().WithMockOIDCWithCertificate().WithRBAC().WithRbacRoots("admin-user"),
			nameCollision: false,
			onlyOIDC:      true,
		},
		{
			name: "RBAC with OIDC with certificate and API key",
			image: docker.New().
				WithWeaviate().WithMockOIDCWithCertificate().WithRBAC().WithRbacRoots("admin-user").
				WithApiKey().WithUserApiKey("other", "random-key"),
			nameCollision: false,
		},
		{
			name: "RBAC with OIDC with certificate and API key overlapping user names",
			image: docker.New().
				WithWeaviate().WithMockOIDCWithCertificate().
				WithRBAC().WithRbacRoots("admin-user").
				WithApiKey().WithUserApiKey("other", "random-key").
				WithApiKey().WithUserApiKey("custom-user", customKey),
			nameCollision: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			compose, err := test.image.Start(ctx)
			require.NoError(t, err)
			defer func() {
				require.NoError(t, compose.Terminate(ctx))
			}()

			helper.SetupClient(compose.GetWeaviate().URI())
			defer helper.ResetClient()

			// the oidc mock server returns first the token for the admin user and then for the custom-user. See its
			// description for details
			tokenAdmin, _ := docker.GetTokensFromMockOIDCWithHelper(t, compose.GetMockOIDCHelper().URI())
			tokenCustom, _ := docker.GetTokensFromMockOIDCWithHelper(t, compose.GetMockOIDCHelper().URI())

			// prepare roles to assign later
			all := "*"
			readSchemaAction := authorization.ReadCollections
			createSchemaAction := authorization.CreateCollections
			createSchemaRoleName := "createSchema"
			createSchemaRole := &models.Role{
				Name: &createSchemaRoleName,
				Permissions: []*models.Permission{
					{Action: &readSchemaAction, Collections: &models.PermissionCollections{Collection: &all}},
					{Action: &createSchemaAction, Collections: &models.PermissionCollections{Collection: &all}},
				},
			}
			helper.DeleteRole(t, tokenAdmin, createSchemaRoleName)
			helper.CreateRole(t, tokenAdmin, createSchemaRole)
			defer helper.DeleteRole(t, tokenAdmin, createSchemaRoleName)

			// custom-user does not have any roles/permissions
			err = createClass(t, &models.Class{Class: "testingOidc"}, helper.CreateAuth(tokenCustom))
			require.Error(t, err)
			var forbidden *clschema.SchemaObjectsCreateForbidden
			require.True(t, errors.As(err, &forbidden))

			// assigning to OIDC user
			helper.AssignRoleToUserOIDC(t, tokenAdmin, createSchemaRoleName, customUser)
			err = createClass(t, &models.Class{Class: "testingOidc"}, helper.CreateAuth(tokenCustom))
			require.NoError(t, err)

			// only OIDC user has role assigned
			rolesOIDC := helper.GetRolesForUserOIDC(t, customUser, tokenAdmin)
			require.Len(t, rolesOIDC, 1)

			if test.onlyOIDC || !test.nameCollision {
				// validation check for existence will fail
				_, err := helper.Client(t).Authz.GetRolesForUser(authz.NewGetRolesForUserParams().WithID(customUser).WithUserType(string(models.UserTypeInputDb)), helper.CreateAuth(tokenAdmin))
				require.Error(t, err)
				var notFound *authz.GetRolesForUserNotFound
				require.True(t, errors.As(err, &notFound))
			} else {
				rolesDB := helper.GetRolesForUser(t, customUser, tokenAdmin, true)
				require.Len(t, rolesDB, 0)
			}

			usersOidc := helper.GetUserForRolesBoth(t, createSchemaRoleName, tokenAdmin)
			require.Len(t, usersOidc, 1)
			if test.onlyOIDC || !test.nameCollision {
				_, err := helper.Client(t).Authz.GetRolesForUser(authz.NewGetRolesForUserParams().WithID(customUser).WithUserType(string(models.UserTypeInputDb)), helper.CreateAuth(tokenAdmin))
				require.Error(t, err)
				var notFound *authz.GetRolesForUserNotFound
				require.True(t, errors.As(err, &notFound))
			} else {
				usersDB := helper.GetUserForRoles(t, createSchemaRoleName, tokenAdmin)
				require.Len(t, usersDB, 0)
			}

			// assign role to non-existing user => no error (if OIDC is enabled)
			helper.AssignRoleToUserOIDC(t, tokenAdmin, createSchemaRoleName, "i-dont-exist")

			// only oidc root user, as api-keys are either not enabled or do not have a root user
			users := helper.GetUserForRolesBoth(t, "root", tokenAdmin)
			for _, user := range users {
				require.Equal(t, *user.UserType, models.UserTypeOutputOidc)
			}

			if test.nameCollision {
				// api key user does NOT have the rights, even though it has the same name
				err = createClass(t, &models.Class{Class: "testingApiKey"}, helper.CreateAuth(customKey))
				require.Error(t, err)
				var forbidden *clschema.SchemaObjectsCreateForbidden
				require.True(t, errors.As(err, &forbidden))

				helper.AssignRoleToUser(t, tokenAdmin, createSchemaRoleName, "custom-user")
				err = createClass(t, &models.Class{Class: "testingApiKey"}, helper.CreateAuth(customKey))
				require.NoError(t, err)
			}

			if test.onlyOIDC {
				// cannot assign/revoke to/from db users
				resp, err := helper.Client(t).Authz.AssignRoleToUser(
					authz.NewAssignRoleToUserParams().WithID("random-user").WithBody(authz.AssignRoleToUserBody{Roles: []string{createSchemaRoleName}, UserType: models.UserTypeInputDb}),
					helper.CreateAuth(tokenAdmin),
				)
				require.Nil(t, resp)
				require.Error(t, err)

				resp2, err := helper.Client(t).Authz.RevokeRoleFromUser(
					authz.NewRevokeRoleFromUserParams().WithID("random-user").WithBody(authz.RevokeRoleFromUserBody{Roles: []string{createSchemaRoleName}, UserType: models.UserTypeInputDb}),
					helper.CreateAuth(tokenAdmin),
				)
				require.Nil(t, resp2)
				require.Error(t, err)

				// no validation for deprecated path when OIDC is enabled:
				_, err = helper.Client(t).Authz.AssignRoleToUser(
					authz.NewAssignRoleToUserParams().WithID("random-user").WithBody(authz.AssignRoleToUserBody{Roles: []string{createSchemaRoleName}}),
					helper.CreateAuth(tokenAdmin),
				)
				require.NoError(t, err)

				_, err = helper.Client(t).Authz.RevokeRoleFromUser(
					authz.NewRevokeRoleFromUserParams().WithID("random-user").WithBody(authz.RevokeRoleFromUserBody{Roles: []string{createSchemaRoleName}}),
					helper.CreateAuth(tokenAdmin),
				)
				require.NoError(t, err)
			}
		})
	}
}

// prefixedGroupUser is the mock OIDC subject whose token carries prefixedGroup,
// custom-group with the "group:" prefix casbin puts on group subjects.
const (
	prefixedGroupUser = "prefixed-group-user"
	prefixedGroup     = "group:custom-group"
)

func TestRbacWithOIDCGroups(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name  string
		image *docker.Compose
	}{
		{
			name:  "without certificate",
			image: docker.New().WithWeaviate().WithMockOIDC().WithRBAC().WithRbacRoots("admin-user"),
		},
		{
			name:  "with certificate",
			image: docker.New().WithWeaviate().WithMockOIDCWithCertificate().WithRBAC().WithRbacRoots("admin-user"),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			compose, err := test.image.Start(ctx)
			require.NoError(t, err)
			defer func() {
				require.NoError(t, compose.Terminate(ctx))
			}()
			helper.SetupClient(compose.GetWeaviate().URI())
			defer helper.ResetClient()

			// the oidc mock server returns first the token for the admin user and then for the custom-user. See its
			// description for details
			tokenAdmin, _ := docker.GetTokensFromMockOIDCWithHelper(t, compose.GetMockOIDCHelper().URI())
			tokenCustom, _ := docker.GetTokensFromMockOIDCWithHelper(t, compose.GetMockOIDCHelper().URI())

			// prepare roles to assign later
			className := strings.Replace(t.Name(), "/", "", 1) + "Class"
			readSchemaAction := authorization.ReadCollections
			createSchemaAction := authorization.CreateCollections
			createSchemaRoleName := "createSchema"
			createSchemaRole := &models.Role{
				Name: &createSchemaRoleName,
				Permissions: []*models.Permission{
					{Action: &readSchemaAction, Collections: &models.PermissionCollections{Collection: &className}},
					{Action: &createSchemaAction, Collections: &models.PermissionCollections{Collection: &className}},
				},
			}
			helper.DeleteRole(t, tokenAdmin, createSchemaRoleName)
			helper.CreateRole(t, tokenAdmin, createSchemaRole)
			defer helper.DeleteRole(t, tokenAdmin, createSchemaRoleName)
			helper.DeleteClassWithAuthz(t, className, helper.CreateAuth(tokenAdmin))

			roles := helper.GetRolesForGroup(t, tokenAdmin, "custom-group", false)
			require.Len(t, roles, 0)

			// custom-user does not have any roles/permissions
			err = createClass(t, &models.Class{Class: className}, helper.CreateAuth(tokenCustom))
			require.Error(t, err)
			var forbidden *clschema.SchemaObjectsCreateForbidden
			require.True(t, errors.As(err, &forbidden))

			ownInfo := helper.GetInfoForOwnUser(t, tokenCustom)
			require.Contains(t, ownInfo.Groups, "custom-group")
			require.Len(t, ownInfo.Roles, 0)

			// assigning role to group and now user has permission
			helper.AssignRoleToGroup(t, tokenAdmin, createSchemaRoleName, "custom-group")
			err = createClass(t, &models.Class{Class: className}, helper.CreateAuth(tokenCustom))
			require.NoError(t, err)

			ownInfo = helper.GetInfoForOwnUser(t, tokenCustom)
			require.Contains(t, ownInfo.Groups, "custom-group")
			require.Len(t, ownInfo.Roles, 1)
			require.Equal(t, *ownInfo.Roles[0].Name, createSchemaRoleName)

			rolesWithRoles := helper.GetRolesForGroup(t, tokenAdmin, "custom-group", true)
			require.Len(t, rolesWithRoles, 1)
			require.Equal(t, *rolesWithRoles[0].Name, createSchemaRoleName)
			require.Len(t, rolesWithRoles[0].Permissions, 2)

			// getGroupsForRole filters through the groups domain and exposes the
			// caller's own groups. Root bypasses authorization, so exercise the
			// non-root filter path with the OIDC custom user.
			t.Run("getGroupsForRole visibility", func(t *testing.T) {
				otherGroup := "other-oidc-group"
				helper.AssignRoleToGroup(t, tokenAdmin, createSchemaRoleName, otherGroup)
				defer helper.RevokeRoleFromGroup(t, tokenAdmin, createSchemaRoleName, otherGroup)

				// root sees every group assigned to the role
				adminGroups := helper.GetGroupsForRole(t, tokenAdmin, createSchemaRoleName)
				require.ElementsMatch(t, []string{"custom-group", otherGroup}, adminGroups)

				// roles + groups read, but nothing on the users domain
				viewerRoleName := "groupAndRoleViewer"
				allResources := "*"
				viewerRole := &models.Role{
					Name: &viewerRoleName,
					Permissions: []*models.Permission{
						{Action: &authorization.ReadRoles, Roles: &models.PermissionRoles{Role: &allResources}},
						{Action: &authorization.ReadGroups, Groups: &models.PermissionGroups{Group: &allResources, GroupType: models.GroupTypeOidc}},
					},
				}
				helper.DeleteRole(t, tokenAdmin, viewerRoleName)
				helper.CreateRole(t, tokenAdmin, viewerRole)
				defer helper.DeleteRole(t, tokenAdmin, viewerRoleName)
				helper.AssignRoleToGroup(t, tokenAdmin, viewerRoleName, "custom-group")
				defer helper.RevokeRoleFromGroup(t, tokenAdmin, viewerRoleName, "custom-group")

				// custom-group via the own-group bypass, other-oidc-group via the
				// groups-domain filter; neither would appear under the users domain
				customGroups := helper.GetGroupsForRole(t, tokenCustom, createSchemaRoleName)
				require.ElementsMatch(t, []string{"custom-group", otherGroup}, customGroups)
			})

			// group:custom-group is a group of its own: it holds none of custom-group's
			// roles, and its own assignments leave custom-group's alone.
			t.Run("group named with the group prefix", func(t *testing.T) {
				tokenPrefixed, _ := docker.GetTokensFromMockOIDCWithHelperFor(t, compose.GetMockOIDCHelper().URI(), prefixedGroupUser)
				helper.DeleteClassWithAuthz(t, className, helper.CreateAuth(tokenAdmin))

				ownInfo := helper.GetInfoForOwnUser(t, tokenPrefixed)
				require.Equal(t, []string{prefixedGroup}, ownInfo.Groups)
				require.Empty(t, ownInfo.Roles)
				require.Empty(t, helper.GetRolesForGroup(t, tokenAdmin, prefixedGroup, false))
				err := createClass(t, &models.Class{Class: className}, helper.CreateAuth(tokenPrefixed))
				require.ErrorAs(t, err, &forbidden)

				helper.AssignRoleToGroup(t, tokenAdmin, createSchemaRoleName, prefixedGroup)
				require.NoError(t, createClass(t, &models.Class{Class: className}, helper.CreateAuth(tokenPrefixed)))
				roles := helper.GetRolesForGroup(t, tokenAdmin, prefixedGroup, false)
				require.Len(t, roles, 1)
				require.Equal(t, createSchemaRoleName, *roles[0].Name)
				require.ElementsMatch(t, []string{"custom-group", prefixedGroup}, helper.GetGroupsForRole(t, tokenAdmin, createSchemaRoleName))
				require.Subset(t, helper.GetKnownGroups(t, tokenAdmin), []string{"custom-group", prefixedGroup})

				helper.RevokeRoleFromGroup(t, tokenAdmin, createSchemaRoleName, prefixedGroup)
				require.Empty(t, helper.GetRolesForGroup(t, tokenAdmin, prefixedGroup, false))
				require.Len(t, helper.GetRolesForGroup(t, tokenAdmin, "custom-group", false), 1)
				helper.DeleteClassWithAuthz(t, className, helper.CreateAuth(tokenAdmin))
				err = createClass(t, &models.Class{Class: className}, helper.CreateAuth(tokenPrefixed))
				require.ErrorAs(t, err, &forbidden)
			})

			// delete class to test again after revocation
			helper.DeleteClassWithAuthz(t, className, helper.CreateAuth(tokenAdmin))
			helper.RevokeRoleFromGroup(t, tokenAdmin, createSchemaRoleName, "custom-group")
			err = createClass(t, &models.Class{Class: className}, helper.CreateAuth(tokenCustom))
			require.Error(t, err)
		})
	}
}

func TestRbacWithOIDCRootGroups(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name  string
		image *docker.Compose
	}{
		{
			name:  "without certificate",
			image: docker.New().WithWeaviate().WithMockOIDC().WithRBAC().WithRbacRoots("admin-user"),
		},
		{
			name:  "with certificate",
			image: docker.New().WithWeaviate().WithMockOIDCWithCertificate().WithRBAC().WithRbacRoots("admin-user"),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			compose, err := test.image.WithDbUsers().WithRbacRootGroups("custom-group").WithRbacViewerGroups(prefixedGroup).Start(ctx)
			require.NoError(t, err)
			defer func() {
				require.NoError(t, compose.Terminate(ctx))
			}()
			helper.SetupClient(compose.GetWeaviate().URI())
			defer helper.ResetClient()

			// the oidc mock server returns first the token for the admin user and then for the custom-user. See its
			// description for details
			tokenAdmin, _ := docker.GetTokensFromMockOIDCWithHelper(t, compose.GetMockOIDCHelper().URI())
			tokenCustom, _ := docker.GetTokensFromMockOIDCWithHelper(t, compose.GetMockOIDCHelper().URI())
			tokenPrefixed, _ := docker.GetTokensFromMockOIDCWithHelperFor(t, compose.GetMockOIDCHelper().URI(), prefixedGroupUser)

			className := strings.Replace(t.Name(), "/", "", 1) + "Class"
			helper.DeleteClassWithAuthz(t, className, helper.CreateAuth(tokenAdmin))

			// group:custom-group is a viewer group, not the root group custom-group
			err = createClass(t, &models.Class{Class: className}, helper.CreateAuth(tokenPrefixed))
			var forbidden *clschema.SchemaObjectsCreateForbidden
			require.ErrorAs(t, err, &forbidden)
			requireRootOnlyExport(t, tokenPrefixed, false)

			// custom user can create collection without any extra roles, because of membership in root group
			err = createClass(t, &models.Class{Class: className}, helper.CreateAuth(tokenCustom))
			require.NoError(t, err)
			requireRootOnlyExport(t, tokenCustom, true)

			require.Equal(t, className, helper.GetClassAuth(t, className, tokenPrefixed).Class)

			// each configured group is protected from role changes under its own name
			for _, group := range []string{"custom-group", prefixedGroup} {
				_, err = helper.Client(t).Authz.AssignRoleToGroup(
					authz.NewAssignRoleToGroupParams().WithID(group).WithBody(authz.AssignRoleToGroupBody{Roles: []string{authorization.Viewer}, GroupType: models.GroupTypeOidc}),
					helper.CreateAuth(tokenAdmin),
				)
				var assignForbidden *authz.AssignRoleToGroupForbidden
				require.ErrorAs(t, err, &assignForbidden, group)
			}
		})
	}
}

func TestRbacWithOIDCViewerGroups(t *testing.T) {
	ctx := context.Background()
	image := docker.New().WithWeaviate().WithMockOIDC().WithRBAC().WithRbacRoots("admin-user").WithDbUsers()

	compose, err := image.WithRbacViewerGroups("custom-group").WithRbacRootGroups(prefixedGroup).Start(ctx)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, compose.Terminate(ctx))
	}()
	helper.SetupClient(compose.GetWeaviate().URI())
	defer helper.ResetClient()

	// the oidc mock server returns first the token for the admin user and then for the custom-user. See its
	// description for details
	tokenAdmin, _ := docker.GetTokensFromMockOIDCWithHelper(t, compose.GetMockOIDCHelper().URI())
	tokenCustom, _ := docker.GetTokensFromMockOIDCWithHelper(t, compose.GetMockOIDCHelper().URI())
	tokenPrefixed, _ := docker.GetTokensFromMockOIDCWithHelperFor(t, compose.GetMockOIDCHelper().URI(), prefixedGroupUser)

	className := strings.Replace(t.Name(), "/", "", 1) + "Class"
	helper.DeleteClassWithAuthz(t, className, helper.CreateAuth(tokenAdmin))

	// only viewer rights => custom user can NOT create collection, as the root group is group:custom-group
	err = createClass(t, &models.Class{Class: className}, helper.CreateAuth(tokenCustom))
	require.Error(t, err)
	var forbidden *clschema.SchemaObjectsCreateForbidden
	require.True(t, errors.As(err, &forbidden))
	requireRootOnlyExport(t, tokenCustom, false)

	require.NoError(t, createClass(t, &models.Class{Class: className}, helper.CreateAuth(tokenAdmin)))

	// can list collection
	classes := helper.GetClassAuth(t, className, tokenCustom)
	require.Equal(t, classes.Class, className)

	// group:custom-group is the root group
	requireRootOnlyExport(t, tokenPrefixed, true)
	helper.DeleteClassWithAuthz(t, className, helper.CreateAuth(tokenPrefixed))

	// cannot modify assignment
	_, err = helper.Client(t).Authz.RevokeRoleFromGroup(
		authz.NewRevokeRoleFromGroupParams().WithID("custom-group").WithBody(authz.RevokeRoleFromGroupBody{Roles: []string{"read-only"}}),
		helper.CreateAuth(tokenAdmin),
	)
	require.Error(t, err)
}

// requireRootOnlyExport checks whether token may call the root-only user export,
// which matches the caller's groups against the configured root groups outside casbin.
func requireRootOnlyExport(t *testing.T, token string, root bool) {
	t.Helper()
	_, err := helper.Client(t).Experimental.ExportUsers(experimental.NewExportUsersParams(), helper.CreateAuth(token))
	if root {
		require.NoError(t, err)
		return
	}
	var forbidden *experimental.ExportUsersForbidden
	require.ErrorAs(t, err, &forbidden)
}

const AuthCode = "auth"

// This test starts an oidc mock server with the same settings as the containerized one. Helpful if you want to know
// why a OIDC request fails
// use docker.GetTokensFromMockOIDCWithHelperManualTest(t, "127.0.0.1:48001") to get the tokens
func TestRbacWithOIDCManual(t *testing.T) {
	t.Skip("This is for testing/debugging only")
	rsaKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	m, _ := mockoidc.NewServer(rsaKey)
	ln, _ := net.Listen("tcp", "127.0.0.1:48001")
	m.Start(ln, nil)
	defer m.Shutdown()
	m.ClientSecret = "Secret"
	m.ClientID = "mock-oidc-test"

	// allow many runs without restart
	for i := 0; i < 1000; i++ {
		admin := &mockoidc.MockUser{Subject: "admin-user"}
		m.QueueUser(admin)
		m.QueueCode(AuthCode)

		custom := &mockoidc.MockUser{Subject: "custom-user", Groups: []string{"custom-group"}}
		m.QueueUser(custom)
		m.QueueCode(AuthCode)
	}

	// this should just run until we are done with testing
	for {
		fmt.Println(m.Issuer())
		fmt.Println(m.TokenEndpoint())
		time.Sleep(time.Second)
	}
}

func TestOidcRootAndDynamicUsers(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name  string
		image *docker.Compose
	}{
		{
			name:  "without certificate",
			image: docker.New().WithWeaviate().WithMockOIDC().WithDbUsers(),
		},
		{
			name:  "with certificate",
			image: docker.New().WithWeaviate().WithMockOIDCWithCertificate().WithDbUsers(),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			compose, err := test.image.Start(ctx)
			require.NoError(t, err)
			defer func() {
				require.NoError(t, compose.Terminate(ctx))
			}()

			helper.SetupClient(compose.GetWeaviate().URI())
			defer helper.ResetClient()

			// the oidc mock server returns first the token for the admin user and then for the custom-user. See its
			// description for details
			tokenAdmin, _ := docker.GetTokensFromMockOIDCWithHelper(t, compose.GetMockOIDCHelper().URI())

			helper.DeleteUser(t, "dynamic1", tokenAdmin)
			apiKey := helper.CreateUser(t, "dynamic1", tokenAdmin)

			info := helper.GetInfoForOwnUser(t, apiKey)
			require.Equal(t, *info.Username, "dynamic1")
		})
	}
}

func TestOidcWrongCertificate(t *testing.T) {
	ctx := context.Background()
	t.Run("wrong certificates", func(t *testing.T) {
		// MockOIDC server has been created with it's own certifcates but we pass here some other certifcate, this situation should
		// lead to Weaviate not being able to connect OIDC server thus not being able to start
		wrongCertificate, _, err := docker.GenerateCertificateAndKey(docker.MockOIDC)
		require.NoError(t, err)
		compose, err := docker.New().
			WithWeaviate().WithDbUsers().
			WithMockOIDCWithCertificate().
			// pass some other certificate which is not used by MockOIDC
			WithWeaviateEnv("AUTHENTICATION_OIDC_CERTIFICATE", wrongCertificate).
			Start(ctx)
		// Weaviate should not start in this configuration
		require.Error(t, err)
		require.NoError(t, compose.Terminate(ctx))
	})
	t.Run("proper certificates", func(t *testing.T) {
		compose, err := docker.New().
			WithWeaviate().WithDbUsers().
			WithMockOIDCWithCertificate().
			Start(ctx)
		require.NoError(t, err)
		require.NoError(t, compose.Terminate(ctx))
	})
}
