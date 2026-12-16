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
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/authz"
	"github.com/weaviate/weaviate/client/meta"
	"github.com/weaviate/weaviate/client/users"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

func TestAuthzRolesForUsers(t *testing.T) {
	adminUser := "admin-user"
	adminKey := "admin-key"

	customUser := "custom-user"
	customKey := "custom-key"

	_, down := composeUpShared(t)
	defer down()

	t.Run("all roles", func(t *testing.T) {
		roles := helper.GetRoles(t, adminKey)
		require.Equal(t, NumBuildInRoles, len(roles))
	})

	t.Run("role exists for admin", func(t *testing.T) {
		roles := helper.GetRolesForUser(t, adminUser, adminKey, false)
		require.Equal(t, 1, len(roles))
	})

	t.Run("get empty roles for existing user without role", func(t *testing.T) {
		roles := helper.GetRolesForUser(t, customUser, adminKey, false)
		require.Equal(t, 0, len(roles))
	})

	t.Run("get roles for non existing user", func(t *testing.T) {
		_, err := helper.Client(t).Authz.GetRolesForUser(authz.NewGetRolesForUserParams().WithID("notExists").WithUserType(string(models.UserTypeInputDb)), helper.CreateAuth(adminKey))
		require.NotNil(t, err)
		var targetErr *authz.GetRolesForUserNotFound
		require.True(t, errors.As(err, &targetErr))
		require.Equal(t, 404, targetErr.Code())
	})

	// A delegate holding only assign_and_revoke_users must not be able to assign
	// itself a higher-privileged role (e.g. admin). Role setup stays in this
	// subtest so its t.Cleanup runs before the parent's container teardown.
	t.Run("assign_and_revoke_users alone cannot escalate privileges", func(t *testing.T) {
		all := "*"
		assignUsers := authorization.AssignAndRevokeUsers
		helper.CreateRoleAndAssign(t, adminKey, customUser, "delegate", &models.Permission{
			Action: &assignUsers,
			Users:  &models.PermissionUsers{Users: &all},
		})
		helper.WaitForOwnRole(t, customKey, "delegate")

		t.Run("cannot assign built-in admin to itself", func(t *testing.T) {
			_, err := helper.Client(t).Authz.AssignRoleToUser(
				authz.NewAssignRoleToUserParams().WithID(customUser).WithBody(
					authz.AssignRoleToUserBody{Roles: []string{authorization.Admin}, UserType: models.UserTypeInputDb}),
				helper.CreateAuth(customKey),
			)
			require.Error(t, err)
			var forbidden *authz.AssignRoleToUserForbidden
			require.True(t, errors.As(err, &forbidden), "expected 403, got %T", err)
			require.Contains(t, forbidden.Payload.Error[0].Message, "less or equal permissions")
		})

		t.Run("cannot assign a custom role granting permissions it lacks", func(t *testing.T) {
			powerful := "powerful-role"
			helper.DeleteRole(t, adminKey, powerful)
			helper.CreateRole(t, adminKey, &models.Role{
				Name: &powerful,
				Permissions: []*models.Permission{
					helper.NewCollectionsPermission().WithAction(authorization.DeleteCollections).WithCollection("*").Permission(),
				},
			})
			defer helper.DeleteRole(t, adminKey, powerful)

			_, err := helper.Client(t).Authz.AssignRoleToUser(
				authz.NewAssignRoleToUserParams().WithID(customUser).WithBody(
					authz.AssignRoleToUserBody{Roles: []string{powerful}, UserType: models.UserTypeInputDb}),
				helper.CreateAuth(customKey),
			)
			require.Error(t, err)
			var forbidden *authz.AssignRoleToUserForbidden
			require.True(t, errors.As(err, &forbidden), "expected 403, got %T", err)
			require.Contains(t, forbidden.Payload.Error[0].Message, "less or equal permissions")
		})

		t.Run("can assign a role whose permissions it already holds", func(t *testing.T) {
			readCollectionA := func() *models.Permission {
				return helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection("CollectionA").Permission()
			}
			// Also grant the delegate read_data on CollectionA, so it now holds
			// exactly what assignable-role grants (identical builder => identical
			// policy) and the guard is satisfied.
			helper.CreateRoleAndAssign(t, adminKey, customUser, "data-reader", readCollectionA())
			helper.WaitForOwnRole(t, customKey, "data-reader")

			assignable := "assignable-role"
			helper.DeleteRole(t, adminKey, assignable)
			helper.CreateRole(t, adminKey, &models.Role{
				Name:        &assignable,
				Permissions: []*models.Permission{readCollectionA()},
			})
			defer helper.DeleteRole(t, adminKey, assignable)

			resp, err := helper.Client(t).Authz.AssignRoleToUser(
				authz.NewAssignRoleToUserParams().WithID(customUser).WithBody(
					authz.AssignRoleToUserBody{Roles: []string{assignable}, UserType: models.UserTypeInputDb}),
				helper.CreateAuth(customKey),
			)
			require.NoError(t, err)
			require.NotNil(t, resp)
			helper.RevokeRoleFromUser(t, adminKey, assignable, customUser)
		})

		// A manage permission is stored as a union of the verbs C, R, U and D.
		// casbin's unanchored verb match accepts that union from a caller holding
		// any one of them, such as the viewer role's R.
		t.Run("holding one verb of a manage permission is not enough", func(t *testing.T) {
			backupManager := "backup-manager"
			helper.DeleteRole(t, adminKey, backupManager)
			helper.CreateRole(t, adminKey, &models.Role{
				Name: &backupManager,
				Permissions: []*models.Permission{
					helper.NewBackupPermission().WithAction(authorization.ManageBackups).WithCollection("*").Permission(),
				},
			})
			defer helper.DeleteRole(t, adminKey, backupManager)

			t.Run("a viewer cannot assign manage_backups to itself", func(t *testing.T) {
				helper.AssignRoleToUser(t, adminKey, authorization.Viewer, customUser)
				defer helper.RevokeRoleFromUser(t, adminKey, authorization.Viewer, customUser)
				helper.WaitForOwnRole(t, customKey, authorization.Viewer)

				_, err := helper.Client(t).Authz.AssignRoleToUser(
					authz.NewAssignRoleToUserParams().WithID(customUser).WithBody(
						authz.AssignRoleToUserBody{Roles: []string{backupManager}, UserType: models.UserTypeInputDb}),
					helper.CreateAuth(customKey),
				)
				var forbidden *authz.AssignRoleToUserForbidden
				require.True(t, errors.As(err, &forbidden), "expected 403, got %T: %v", err, err)
				require.Contains(t, forbidden.Payload.Error[0].Message, "less or equal permissions")
				requireDeniedOnce(t, forbidden.Payload.Error[0].Message, authorization.ManageBackups)
			})

			t.Run("a holder of manage_backups can assign it", func(t *testing.T) {
				helper.AssignRoleToUser(t, adminKey, backupManager, customUser)
				helper.WaitForOwnRole(t, customKey, backupManager)

				target := "custom-user2"
				helper.AssignRoleToUser(t, customKey, backupManager, target)
				roles := helper.GetRolesForUser(t, target, adminKey, false)
				require.Len(t, roles, 1)
				require.Equal(t, backupManager, *roles[0].Name)
			})
		})
	})
}

func TestAuthzRolesAndUserHaveTheSameName(t *testing.T) {
	adminKey := "admin-key"
	similar := "custom-user"

	_, down := composeUpShared(t)
	defer down()

	t.Run("create role with the same name of the user", func(t *testing.T) {
		helper.CreateRole(t, adminKey, &models.Role{
			Name: String(similar),
			Permissions: []*models.Permission{
				{Action: String(authorization.CreateCollections), Collections: &models.PermissionCollections{Collection: String("*")}},
			},
		})
	})

	t.Run("assign role to user", func(t *testing.T) {
		helper.AssignRoleToUser(t, adminKey, similar, similar)
	})

	t.Run("get role and user were they have the same name", func(t *testing.T) {
		role := helper.GetRoleByName(t, adminKey, similar)
		require.NotNil(t, role)
		require.Equal(t, similar, *role.Name)
		require.Len(t, role.Permissions, 1)
		require.Equal(t, authorization.CreateCollections, *role.Permissions[0].Action)
		require.Equal(t, "*", *role.Permissions[0].Collections.Collection)

		roles := helper.GetRolesForUser(t, similar, adminKey, true)
		require.Equal(t, 1, len(roles))
		require.NotNil(t, role)
		require.Equal(t, similar, *role.Name)
		require.Len(t, role.Permissions, 1)
		require.Equal(t, authorization.CreateCollections, *role.Permissions[0].Action)
		require.Equal(t, "*", *role.Permissions[0].Collections.Collection)
	})
}

func TestUserPermissions(t *testing.T) {
	adminKey := "admin-key"

	customUser := "custom-user"
	customKey := "custom-key"

	_, down := composeUpShared(t)
	defer down()

	// create roles for later
	assignUserAction := authorization.AssignAndRevokeUsers
	readCollectionAction := authorization.ReadCollections
	readRolesAction := authorization.ReadRoles

	all := "*"
	roleNameUpdate := "userRoleCreate"
	otherRoleName := "collectionRead"
	roleNameReadRoles := "roleRead"

	userUpdateRole := &models.Role{
		Name: &roleNameUpdate,
		Permissions: []*models.Permission{{
			Action: &assignUserAction,
			Users:  &models.PermissionUsers{Users: &all},
		}},
	}
	roleReadRole := &models.Role{
		Name: &roleNameReadRoles,
		Permissions: []*models.Permission{{
			Action: &readRolesAction,
			Roles:  &models.PermissionRoles{Role: &all, Scope: String(models.PermissionRolesScopeAll)},
		}},
	}
	otherRole := &models.Role{
		Name: &otherRoleName,
		Permissions: []*models.Permission{{
			Action: &readCollectionAction,
			Users:  &models.PermissionUsers{Users: &all},
		}},
	}
	helper.DeleteRole(t, adminKey, roleNameUpdate)
	helper.DeleteRole(t, adminKey, otherRoleName)
	helper.DeleteRole(t, adminKey, roleNameReadRoles)
	helper.CreateRole(t, adminKey, userUpdateRole)
	helper.CreateRole(t, adminKey, otherRole)
	helper.CreateRole(t, adminKey, roleReadRole)

	t.Run("test returns", func(t *testing.T) {
		role := helper.GetRoleByName(t, adminKey, roleNameUpdate)
		require.NotNil(t, role)
		require.Len(t, role.Permissions, 1)
		require.Equal(t, role.Permissions[0].Users.Users, &all)
	})

	t.Run("assign users", func(t *testing.T) {
		_, err := helper.Client(t).Authz.AssignRoleToUser(
			authz.NewAssignRoleToUserParams().WithID(customUser).WithBody(authz.AssignRoleToUserBody{Roles: []string{otherRoleName}}),
			helper.CreateAuth(customKey),
		)
		require.Error(t, err)
		var errType *authz.AssignRoleToUserForbidden
		require.True(t, errors.As(err, &errType))

		helper.AssignRoleToUser(t, adminKey, roleNameUpdate, customUser)
		defer helper.RevokeRoleFromUser(t, adminKey, roleNameUpdate, customUser)
		helper.AssignRoleToUser(t, adminKey, roleNameReadRoles, customUser)
		defer helper.RevokeRoleFromUser(t, adminKey, roleNameReadRoles, customUser)
		// grant otherRoleName up front so the assign guard (caller must
		// already hold the role's permissions) is satisfied below
		helper.AssignRoleToUser(t, adminKey, otherRoleName, customUser)
		defer helper.RevokeRoleFromUser(t, adminKey, otherRoleName, customUser)

		// assigning works after user has appropriate rights
		helper.AssignRoleToUser(t, customKey, otherRoleName, customUser)
	})

	t.Run("revoke users", func(t *testing.T) {
		helper.AssignRoleToUser(t, adminKey, otherRoleName, customUser)
		defer helper.RevokeRoleFromUser(t, adminKey, otherRoleName, customUser)

		_, err := helper.Client(t).Authz.RevokeRoleFromUser(
			authz.NewRevokeRoleFromUserParams().WithID(customUser).WithBody(authz.RevokeRoleFromUserBody{Roles: []string{otherRoleName}}),
			helper.CreateAuth(customKey),
		)
		require.Error(t, err)
		var errType *authz.RevokeRoleFromUserForbidden
		require.True(t, errors.As(err, &errType))

		helper.AssignRoleToUser(t, adminKey, roleNameUpdate, customUser)
		defer helper.RevokeRoleFromUser(t, adminKey, roleNameUpdate, customUser)
		helper.AssignRoleToUser(t, adminKey, roleNameReadRoles, customUser)
		defer helper.RevokeRoleFromUser(t, adminKey, roleNameReadRoles, customUser)

		// revoking works after user has appropriate rights
		roles := helper.GetRolesForUser(t, customUser, customKey, true)
		require.Len(t, roles, 3)
		helper.RevokeRoleFromUser(t, customKey, otherRoleName, customUser)
		roles = helper.GetRolesForUser(t, customUser, customKey, true)
		require.Len(t, roles, 2)
	})
}

func TestReadUserPermissions(t *testing.T) {
	adminKey := "admin-key"

	customUser := "custom-user"
	customKey := "custom-key"

	secondUser := "custom-user2"
	secondKey := "custom-key2"

	_, down := composeUpShared(t)
	defer down()

	// create roles for later
	readUserAction := authorization.ReadUsers
	readRolesAction := authorization.ReadRoles

	all := "*"
	roleNameReadUsers := "userRead"
	otherRoleName := "otherName"
	roleNameReadRoles := "rolesRead"

	userReadRole := &models.Role{
		Name: &roleNameReadUsers,
		Permissions: []*models.Permission{{
			Action: &readUserAction,
			Users:  &models.PermissionUsers{Users: &secondUser},
		}},
	}
	roleReadRole := &models.Role{
		Name: &roleNameReadRoles,
		Permissions: []*models.Permission{{
			Action: &readRolesAction,
			Roles:  &models.PermissionRoles{Role: &all, Scope: String(models.PermissionRolesScopeAll)},
		}},
	}

	otherRole := &models.Role{
		Name: &otherRoleName,
		Permissions: []*models.Permission{{
			Action: &readUserAction,
			Users:  &models.PermissionUsers{Users: &all},
		}},
	}

	helper.DeleteRole(t, adminKey, roleNameReadUsers)
	helper.CreateRole(t, adminKey, userReadRole)
	helper.DeleteRole(t, adminKey, roleNameReadRoles)
	helper.CreateRole(t, adminKey, roleReadRole)
	helper.DeleteRole(t, adminKey, otherRoleName)
	helper.CreateRole(t, adminKey, otherRole)
	helper.AssignRoleToUser(t, adminKey, otherRoleName, secondUser)

	t.Run("admin can return roles", func(t *testing.T) {
		roles := helper.GetRolesForUser(t, secondUser, adminKey, true)
		require.NotNil(t, roles)
		require.Len(t, roles, 1)
	})

	t.Run("user can return roles for themselves", func(t *testing.T) {
		roles := helper.GetRolesForUser(t, secondUser, secondKey, true)
		require.NotNil(t, roles)
		require.Len(t, roles, 1)
	})

	t.Run("user cannot return roles for other user", func(t *testing.T) {
		_, err := helper.Client(t).Authz.GetRolesForUser(authz.NewGetRolesForUserParams().WithID(secondUser).WithUserType(string(models.UserTypeInputDb)), helper.CreateAuth(customKey))
		require.Error(t, err)
		var errType *authz.GetRolesForUserForbidden
		require.True(t, errors.As(err, &errType))
	})

	t.Run("add permission", func(t *testing.T) {
		helper.AssignRoleToUser(t, adminKey, roleNameReadUsers, customUser)
		helper.AssignRoleToUser(t, adminKey, roleNameReadRoles, customUser)
		roles := helper.GetRolesForUser(t, secondUser, customKey, false)
		require.NotNil(t, roles)
		require.Len(t, roles, 1)

		helper.RevokeRoleFromUser(t, adminKey, roleNameReadUsers, customUser)
		helper.RevokeRoleFromUser(t, adminKey, roleNameReadRoles, customUser)
	})

	t.Run("check returns", func(t *testing.T) {
		helper.RevokeRoleFromUser(t, adminKey, roleNameReadUsers, customUser)
		helper.AssignRoleToUser(t, adminKey, roleNameReadUsers, customUser)
		roles := helper.GetRolesForUser(t, customUser, customKey, true)
		require.NotNil(t, roles)
		require.Len(t, roles, 1)
		require.Len(t, roles[0].Permissions, 1)

		require.Equal(t, secondUser, *roles[0].Permissions[0].Users.Users)
		require.Equal(t, readUserAction, *roles[0].Permissions[0].Action)

		helper.RevokeRoleFromUser(t, adminKey, roleNameReadUsers, customUser)
	})
}

func TestUserEndpoint(t *testing.T) {
	adminKey := "admin-key"
	customUser := "custom-user"
	_, down := composeUpShared(t)
	defer down()

	testUser := "endpoint-test-user"
	helper.DeleteUser(t, testUser, adminKey)
	testKey := helper.CreateUser(t, testUser, adminKey)

	// create roles for later
	readUserAction := authorization.ReadUsers
	createUsersAction := authorization.CreateUsers
	updateUsersAction := authorization.UpdateUsers
	deleteUsersAction := authorization.DeleteUsers

	all := "*"
	readUserRoleName := "userRead"
	createUserRoleName := "userCreate"
	updateUserRoleName := "userUpdate"
	deleteUserRoleName := "userDel"

	createUserRole := &models.Role{
		Name: &createUserRoleName,
		Permissions: []*models.Permission{{
			Action: &createUsersAction,
			Users:  &models.PermissionUsers{Users: &all},
		}},
	}
	readUserRole := &models.Role{
		Name: &readUserRoleName,
		Permissions: []*models.Permission{{
			Action: &readUserAction,
			Users:  &models.PermissionUsers{Users: &all},
		}},
	}
	updateUserRole := &models.Role{
		Name: &updateUserRoleName,
		Permissions: []*models.Permission{{
			Action: &updateUsersAction,
			Users:  &models.PermissionUsers{Users: &all},
		}},
	}
	deleteUserRole := &models.Role{
		Name: &deleteUserRoleName,
		Permissions: []*models.Permission{{
			Action: &deleteUsersAction,
			Users:  &models.PermissionUsers{Users: &all},
		}},
	}

	roles := []*models.Role{deleteUserRole, createUserRole, updateUserRole, readUserRole}
	for _, role := range roles {
		helper.DeleteRole(t, adminKey, *role.Name)
		helper.CreateRole(t, adminKey, role)
	}
	defer func() {
		for _, role := range roles {
			helper.DeleteRole(t, adminKey, *role.Name)
		}
	}()

	t.Run("Create User", func(t *testing.T) {
		otherTestUser := "otherTestUser"
		defer helper.DeleteUser(t, otherTestUser, adminKey)
		_, err := helper.Client(t).Users.CreateUser(users.NewCreateUserParams().WithUserID(otherTestUser), helper.CreateAuth(testKey))
		require.Error(t, err)
		var createUserForbidden *users.CreateUserForbidden
		ok := errors.As(err, &createUserForbidden)
		assert.True(t, ok)

		helper.AssignRoleToUser(t, adminKey, createUserRoleName, testUser)
		defer helper.RevokeRoleFromUser(t, adminKey, createUserRoleName, testUser)

		otherTestUserApiKey := helper.CreateUser(t, otherTestUser, testKey)
		require.Greater(t, len(otherTestUserApiKey), 10)
	})

	t.Run("Read User", func(t *testing.T) {
		start := time.Now()
		otherTestUserName := "otherTestUser"
		helper.DeleteUser(t, otherTestUserName, adminKey)
		defer helper.DeleteUser(t, otherTestUserName, adminKey)
		helper.CreateUser(t, otherTestUserName, adminKey)

		_, err := helper.Client(t).Users.GetUserInfo(users.NewGetUserInfoParams().WithUserID(otherTestUserName), helper.CreateAuth(testKey))
		require.Error(t, err)
		var getUserForbidden *users.GetUserInfoForbidden
		ok := errors.As(err, &getUserForbidden)
		assert.True(t, ok)

		helper.AssignRoleToUser(t, adminKey, readUserRoleName, testUser)
		defer helper.RevokeRoleFromUser(t, adminKey, readUserRoleName, testUser)

		otherTestUser := helper.GetUser(t, otherTestUserName, testKey)
		require.Equal(t, *otherTestUser.UserID, otherTestUserName)
		require.Less(t, strfmt.DateTime(start), otherTestUser.CreatedAt)
		require.Less(t, otherTestUser.CreatedAt, strfmt.DateTime(time.Now()))
	})

	t.Run("Get static user", func(t *testing.T) {
		staticUser := helper.GetUser(t, customUser, adminKey)
		require.Equal(t, *staticUser.UserID, customUser)
		require.Less(t, staticUser.CreatedAt, strfmt.DateTime(time.Now().Add(-1000*time.Hour))) // static user have minimum time
	})

	t.Run("Update (rotate, Deactivate, activate) user", func(t *testing.T) {
		otherTestUser := "otherTestUser"
		helper.DeleteUser(t, otherTestUser, adminKey)
		defer helper.DeleteUser(t, otherTestUser, adminKey)
		apiKey := helper.CreateUser(t, otherTestUser, adminKey)

		// rotate, Deactivate and activate are all update
		_, err := helper.Client(t).Users.RotateUserAPIKey(users.NewRotateUserAPIKeyParams().WithUserID(otherTestUser), helper.CreateAuth(testKey))
		require.Error(t, err)
		var rotateUserForbidden *users.RotateUserAPIKeyForbidden
		assert.True(t, errors.As(err, &rotateUserForbidden))

		_, err = helper.Client(t).Users.DeactivateUser(users.NewDeactivateUserParams().WithUserID(otherTestUser), helper.CreateAuth(testKey))
		require.Error(t, err)
		var DeactivateUserForbidden *users.DeactivateUserForbidden
		assert.True(t, errors.As(err, &DeactivateUserForbidden))

		_, err = helper.Client(t).Users.ActivateUser(users.NewActivateUserParams().WithUserID(otherTestUser), helper.CreateAuth(testKey))
		require.Error(t, err)
		var activateUserForbidden *users.ActivateUserForbidden
		assert.True(t, errors.As(err, &activateUserForbidden))

		helper.AssignRoleToUser(t, adminKey, updateUserRoleName, testUser)
		defer helper.RevokeRoleFromUser(t, adminKey, updateUserRoleName, testUser)

		// with update role all three operations work
		otherTestUserApiKey := helper.RotateKey(t, otherTestUser, testKey)
		require.Greater(t, len(otherTestUserApiKey), 10)

		// key is not valid anymore
		_, err = helper.Client(t).Users.GetOwnInfo(users.NewGetOwnInfoParams(), helper.CreateAuth(apiKey))
		var ownInfoUnauthorized *users.GetOwnInfoUnauthorized
		assert.True(t, errors.As(err, &ownInfoUnauthorized))

		helper.DeactivateUser(t, testKey, otherTestUser, false)
		helper.ActivateUser(t, testKey, otherTestUser)
	})

	t.Run("Delete user", func(t *testing.T) {
		otherTestUser := "otherTestUser"
		helper.DeleteUser(t, otherTestUser, adminKey)
		defer helper.DeleteUser(t, otherTestUser, adminKey)
		helper.CreateUser(t, otherTestUser, adminKey)

		_, err := helper.Client(t).Users.DeleteUser(users.NewDeleteUserParams().WithUserID(otherTestUser), helper.CreateAuth(testKey))
		require.Error(t, err)
		var createUserForbidden *users.DeleteUserForbidden
		assert.True(t, errors.As(err, &createUserForbidden))

		helper.AssignRoleToUser(t, adminKey, deleteUserRoleName, testUser)
		defer helper.RevokeRoleFromUser(t, adminKey, deleteUserRoleName, testUser)

		helper.DeleteUser(t, otherTestUser, testKey)
		// user does not exist after deleting
		resp, err := helper.Client(t).Users.GetUserInfo(users.NewGetUserInfoParams().WithUserID(otherTestUser), helper.CreateAuth(adminKey))
		require.Nil(t, resp)
		require.Error(t, err)
		var getUserNotFound *users.GetUserInfoNotFound
		assert.True(t, errors.As(err, &getUserNotFound))
	})

	t.Run("delete user revokes roles", func(t *testing.T) {
		testUserName := "DeleteUserTestUser"
		helper.DeleteUser(t, testUserName, adminKey)

		// create user and assign roles
		helper.CreateUser(t, testUserName, adminKey)
		helper.AssignRoleToUser(t, adminKey, deleteUserRoleName, testUserName)
		rolesRet := helper.GetRolesForUser(t, testUserName, adminKey, false)
		require.Len(t, rolesRet, 1)

		// delete user and recreate with same name => role assignment should be gone
		helper.DeleteUser(t, testUserName, adminKey)
		helper.CreateUser(t, testUserName, adminKey)
		rolesRet = helper.GetRolesForUser(t, testUserName, adminKey, false)
		require.Len(t, rolesRet, 0)
	})
}

func TestDynamicUsers(t *testing.T) {
	adminKey := "admin-key"

	viewerUser := "viewer-user"
	viewerKey := "viewer-key"

	_, down := composeUpShared(t)
	defer down()

	helper.AssignRoleToUser(t, adminKey, "viewer", viewerUser)
	t.Run("List all users", func(t *testing.T) {
		start := time.Now()
		userNames := make([]string, 0, 10)
		for i := 0; i < cap(userNames); i++ {
			userNames = append(userNames, fmt.Sprintf("user-%d", i))
		}

		apiKeys := make([]string, 0, len(userNames))
		for i, userName := range userNames {
			helper.DeleteUser(t, userName, adminKey)
			apiKey := helper.CreateUser(t, userName, adminKey)
			apiKeys = append(apiKeys, apiKey)
			if i%2 == 0 {
				helper.AssignRoleToUser(t, adminKey, "viewer", userName)
			}
			if i%5 == 0 {
				helper.DeactivateUser(t, adminKey, userName, false)
			}
		}
		// cleanup at end of test
		defer func() {
			for _, userName := range userNames {
				helper.DeleteUser(t, userName, adminKey)
			}
		}()

		allUsersAdmin := helper.ListAllUsers(t, adminKey)
		require.Equal(t, len(userNames), countDynamicUsers(allUsersAdmin))

		for _, user := range allUsersAdmin {
			name := *user.UserID

			if *user.DbUserType == models.DBUserInfoDbUserTypeDbEnvUser {
				require.Less(t, user.CreatedAt, strfmt.DateTime(start)) // minimum time for static users
				continue
			}

			number, err := strconv.Atoi(strings.Split(name, "-")[1])
			require.NoError(t, err)
			if number%2 == 0 {
				require.Len(t, user.Roles, 1)
				require.Equal(t, user.Roles[0], "viewer")
			}

			require.Equal(t, number%5 != 0, *user.Active)
			require.Less(t, strfmt.DateTime(start), user.CreatedAt)
			require.Less(t, user.CreatedAt, strfmt.DateTime(time.Now()))
			require.Len(t, user.APIKeyFirstLetters, 3)
			require.Equal(t, user.APIKeyFirstLetters, apiKeys[number][:3])
		}

		allUsersViewer := helper.ListAllUsers(t, viewerKey)
		require.Len(t, allUsersViewer, len(userNames))
	})

	t.Run("List all users using non-admin", func(t *testing.T) {
		userNames := make([]string, 0, 10)
		for i := 0; i < cap(userNames); i++ {
			userNames = append(userNames, fmt.Sprintf("user-%d", i))
		}

		for i, userName := range userNames {
			helper.DeleteUser(t, userName, adminKey)
			helper.CreateUser(t, userName, adminKey)
			if i%2 == 0 {
				helper.AssignRoleToUser(t, adminKey, "viewer", userName)
			}
			if i%5 == 0 {
				helper.DeactivateUser(t, adminKey, userName, false)
			}
		}
		// cleanup at end of test
		defer func() {
			for _, userName := range userNames {
				helper.DeleteUser(t, userName, adminKey)
			}
		}()

		allUsers := helper.ListAllUsers(t, adminKey)
		require.Equal(t, len(userNames), countDynamicUsers(allUsers))

		for _, user := range allUsers {
			name := *user.UserID

			if *user.DbUserType == models.DBUserInfoDbUserTypeDbEnvUser {
				continue
			}

			number, err := strconv.Atoi(strings.Split(name, "-")[1])
			require.NoError(t, err)
			if number%2 == 0 {
				require.Len(t, user.Roles, 1)
				require.Equal(t, user.Roles[0], "viewer")
			}

			require.Equal(t, number%5 != 0, *user.Active)
		}
	})

	t.Run("filtered list users", func(t *testing.T) {
		length := 10
		userNames := make([]string, 0, length)
		for i := 0; i < length; i++ {
			var userName string
			if i%2 == 0 {
				userName = fmt.Sprintf("finance-user-%d", i)
			} else {
				userName = fmt.Sprintf("sales-user-%d", i)
			}

			userNames = append(userNames, userName)
		}
		for _, userName := range userNames {
			helper.DeleteUser(t, userName, adminKey)
			helper.CreateUser(t, userName, adminKey)
		}
		// cleanup at end of test
		defer func() {
			for _, userName := range userNames {
				helper.DeleteUser(t, userName, adminKey)
			}
		}()

		// create role that can only view finance users
		readUserAction := authorization.ReadUsers

		finance := "finance-*"
		readUserRoleName := "userRead"

		readUserRole := &models.Role{
			Name: &readUserRoleName,
			Permissions: []*models.Permission{{
				Action: &readUserAction,
				Users:  &models.PermissionUsers{Users: &finance},
			}},
		}
		financeUserViewer := "test-finance-user-viewer"
		helper.DeleteUser(t, financeUserViewer, adminKey)
		apiKey := helper.CreateUser(t, financeUserViewer, adminKey)
		defer helper.DeleteUser(t, financeUserViewer, adminKey)
		helper.DeleteRole(t, adminKey, readUserRoleName)
		helper.CreateRole(t, adminKey, readUserRole)
		defer helper.DeleteRole(t, adminKey, readUserRoleName)

		helper.AssignRoleToUser(t, adminKey, readUserRoleName, financeUserViewer)

		filteredUsers := helper.ListAllUsers(t, apiKey)
		require.Len(t, filteredUsers, length/2)
	})

	t.Run("import static user and check roles", func(t *testing.T) {
		importUser := sharedImportUser
		importKey := sharedImportKey
		// add a role to ensure it is present after import
		roleName := "testRole"
		testRole := &models.Role{Name: &roleName, Permissions: []*models.Permission{{Action: &authorization.ReadUsers, Users: &models.PermissionUsers{Users: &roleName}}}}
		helper.DeleteRole(t, adminKey, roleName)
		helper.CreateRole(t, adminKey, testRole)
		defer helper.DeleteRole(t, adminKey, roleName)
		helper.AssignRoleToUser(t, adminKey, roleName, importUser)
		roles := helper.GetRolesForUser(t, importUser, adminKey, false)
		require.Len(t, roles, 1)
		require.Equal(t, *testRole.Name, *roles[0].Name)

		oldKey := helper.CreateUserWithApiKey(t, importUser, adminKey, nil)
		require.Equal(t, oldKey, importKey)

		info := helper.GetInfoForOwnUser(t, oldKey)
		require.Equal(t, importUser, *info.Username)

		rolesAfterImport := helper.GetRolesForUser(t, importUser, adminKey, false)
		require.Len(t, rolesAfterImport, 1)
		require.Equal(t, *testRole.Name, *rolesAfterImport[0].Name)

		helper.DeleteUser(t, importUser, adminKey)
	})
}

func TestUserPermissionReturns(t *testing.T) {
	adminKey := "admin-key"
	all := "*"

	_, down := composeUpShared(t)
	defer down()

	roleName := "testingUserPermissionReturns"
	defer helper.DeleteRole(t, adminKey, roleName)
	for _, action := range []string{authorization.ReadUsers, authorization.CreateUsers, authorization.UpdateUsers, authorization.DeleteUsers, authorization.AssignAndRevokeUsers} {
		helper.DeleteRole(t, adminKey, roleName)

		role := &models.Role{
			Name: &roleName,
			Permissions: []*models.Permission{{
				Action: &action,
				Users:  &models.PermissionUsers{Users: &all},
			}},
		}

		helper.CreateRole(t, adminKey, role)
		roleRet := helper.GetRoleByName(t, adminKey, roleName)
		require.NotNil(t, roleRet)
		require.Equal(t, *roleRet.Permissions[0].Users.Users, all)
		require.Equal(t, *roleRet.Permissions[0].Action, action)
	}
}

func TestGetLastUsageMultinode(t *testing.T) {
	adminKey := "admin-key"
	ctx := context.Background()

	compose, down := composeUpSharedCluster(t)
	defer down()

	t.Run("get last usage multinode", func(t *testing.T) {
		helper.SetupClient(compose.GetWeaviate().URI())

		dynUser := "dyn-user"
		helper.DeleteUser(t, dynUser, adminKey)
		defer helper.DeleteUser(t, dynUser, adminKey)
		apiKey := helper.CreateUser(t, dynUser, adminKey)

		time.Sleep(time.Millisecond * 100) // sometimes takes a little bit until a user has been propagated to all nodes
		before := time.Now()

		info := helper.GetInfoForOwnUser(t, apiKey)
		require.Equal(t, *info.Username, dynUser)

		user := helper.GetUserWithLastUsedTime(t, dynUser, adminKey, true)
		require.Equal(t, *user.UserID, dynUser)
		require.Less(t, before, user.LastUsedAt)
		require.Less(t, user.LastUsedAt, time.Now())

		lastLoginTime := user.LastUsedAt
		// make request to other node and check that login time has been update in first node
		helper.SetupClient(compose.GetWeaviateNode2().URI())

		require.Equal(t, *helper.GetInfoForOwnUser(t, apiKey).Username, dynUser)

		helper.SetupClient(compose.GetWeaviateNode3().URI())

		user = helper.GetUserWithLastUsedTime(t, dynUser, adminKey, true)
		require.Equal(t, *user.UserID, dynUser)
		require.Less(t, lastLoginTime, user.LastUsedAt)
		require.Less(t, user.LastUsedAt, time.Now())

		allUsers := helper.WaitForUsersListedWithIncludeTime(t, adminKey, true, dynUser)
		for _, user := range allUsers {
			if *user.UserID != dynUser {
				continue
			}
			require.Less(t, lastLoginTime, user.LastUsedAt)
			require.Less(t, user.LastUsedAt, time.Now())
		}
	})

	t.Run("last usage with shutdowns", func(t *testing.T) {
		firstNode := compose.GetWeaviateNode(2)
		secondNode := compose.GetWeaviateNode(1)
		helper.SetupClient(firstNode.URI())

		dynUser := "dyn-user"
		helper.DeleteUser(t, dynUser, adminKey)
		defer helper.DeleteUser(t, dynUser, adminKey)
		apiKey := helper.CreateUser(t, dynUser, adminKey)

		time.Sleep(time.Millisecond * 100) // sometimes takes a little bit until a user has been propagated to all nodes
		before := time.Now()

		info := helper.GetInfoForOwnUser(t, apiKey)
		require.Equal(t, *info.Username, dynUser)

		user := helper.GetUserWithLastUsedTime(t, dynUser, adminKey, true)
		require.Equal(t, *user.UserID, dynUser)
		require.Less(t, before, user.LastUsedAt)
		require.Less(t, user.LastUsedAt, time.Now())

		// shutdown node, its login time should be transferred to other nodes
		timeout := time.Minute
		err := firstNode.Container().Stop(ctx, &timeout)
		require.NoError(t, err)

		// wait to make sure that node is gone
		start := time.Now()
		for time.Since(start) < timeout {
			_, err = helper.Client(t).Meta.MetaGet(meta.NewMetaGetParams(), nil)
			if err != nil {
				break
			}
			time.Sleep(time.Second)
		}
		time.Sleep(time.Second * 5) // wait to make sure that node is gone
		_, err = helper.Client(t).Meta.MetaGet(meta.NewMetaGetParams(), nil)
		require.Error(t, err)

		helper.ResetClient()
		helper.SetupClient(secondNode.URI())

		userNode2 := helper.GetUserWithLastUsedTime(t, dynUser, adminKey, true)
		require.Equal(t, *user.UserID, dynUser)
		require.Less(t, before, userNode2.LastUsedAt)
		require.Less(t, userNode2.LastUsedAt, time.Now())
		require.Equal(t, userNode2.LastUsedAt, user.LastUsedAt)

		allUsers := helper.WaitForUsersListedWithIncludeTime(t, adminKey, true, dynUser)
		for _, user := range allUsers {
			if *user.UserID != dynUser {
				continue
			}
			require.Less(t, user.LastUsedAt, time.Now())
			require.Equal(t, user.LastUsedAt, userNode2.LastUsedAt)
		}
	})
}

// TestListUsersMultinode pins that every node's user list converges on writes
// made through node 1. They assign and revoke a role, delete the user, and
// recreate it under the same id, which must not list the old roles.
func TestListUsersMultinode(t *testing.T) {
	adminKey := "admin-key"
	dynUser := "list-multinode-user"

	compose, down := composeUpSharedCluster(t)
	defer down()

	nodeURIs := []string{compose.GetWeaviate().URI(), compose.GetWeaviateNode2().URI(), compose.GetWeaviateNode3().URI()}
	// requireListedOnEveryNode waits until each node lists dynUser with wantRoles,
	// or does not list it at all when listed is false.
	requireListedOnEveryNode := func(t *testing.T, listed bool, wantRoles []string) {
		t.Helper()
		for _, uri := range nodeURIs {
			helper.SetupClient(uri)
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				var found *models.DBUserInfo
				for _, user := range helper.ListAllUsers(t, adminKey) {
					if *user.UserID == dynUser {
						found = user
					}
				}
				if !listed {
					assert.Nil(c, found, "node %s still lists %s", uri, dynUser)
					return
				}
				if assert.NotNil(c, found, "node %s does not list %s", uri, dynUser) {
					assert.ElementsMatch(c, wantRoles, found.Roles, "node %s", uri)
				}
			}, 10*time.Second, 100*time.Millisecond)
		}
		helper.SetupClient(nodeURIs[0])
	}

	helper.DeleteUser(t, dynUser, adminKey)
	defer helper.DeleteUser(t, dynUser, adminKey)

	helper.CreateUser(t, dynUser, adminKey)
	requireListedOnEveryNode(t, true, []string{})

	helper.AssignRoleToUser(t, adminKey, "viewer", dynUser)
	requireListedOnEveryNode(t, true, []string{"viewer"})

	helper.RevokeRoleFromUser(t, adminKey, "viewer", dynUser)
	requireListedOnEveryNode(t, true, []string{})

	helper.AssignRoleToUser(t, adminKey, "viewer", dynUser)
	requireListedOnEveryNode(t, true, []string{"viewer"})

	helper.DeleteUser(t, dynUser, adminKey)
	requireListedOnEveryNode(t, false, nil)

	helper.CreateUser(t, dynUser, adminKey)
	requireListedOnEveryNode(t, true, []string{})
}

// A db user deleted with RBAC off keeps its stored role assignment. A user
// recreated with the same id once RBAC is back on must not inherit it.
func TestRecreatedUserDoesNotInheritRoles(t *testing.T) {
	const (
		adminUser = "admin-user"
		adminKey  = "admin-key"
		userName  = "tmp_leftover_user"
		roleName  = "tmp_leftover_writer"
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	compose, err := docker.New().WithWeaviate().
		WithApiKey().WithUserApiKey(adminUser, adminKey).
		WithRBAC().WithRbacRoots(adminUser).
		WithDbUsers().WithWeaviateDataVolumes().Start(ctx)
	require.NoError(t, err)
	defer func() {
		helper.ResetClient()
		require.NoError(t, compose.Terminate(ctx))
	}()
	setRBAC := func(t *testing.T, enabled bool) {
		t.Helper()
		require.NoError(t, compose.ReplaceNodeWithEnv(ctx, 0, map[string]string{"AUTHORIZATION_RBAC_ENABLED": strconv.FormatBool(enabled)}))
		helper.SetupClient(compose.GetWeaviate().URI())
	}
	helper.SetupClient(compose.GetWeaviate().URI())

	helper.CreateRole(t, adminKey, &models.Role{
		Name: String(roleName),
		Permissions: []*models.Permission{
			{Action: String(authorization.CreateCollections), Collections: &models.PermissionCollections{Collection: String("*")}},
		},
	})
	helper.CreateUser(t, userName, adminKey)
	helper.AssignRoleToUser(t, adminKey, roleName, userName)

	setRBAC(t, false)
	helper.DeleteUser(t, userName, adminKey)

	setRBAC(t, true)
	helper.CreateUser(t, userName, adminKey)
	require.Empty(t, helper.GetRolesForUser(t, userName, adminKey, false))
}

func TestStaticUserImport(t *testing.T) {
	rootKey := "root-key"
	rootUser := "root-user"

	readOnlyUser := "readOnly-user"
	readOnlyKey := "readOnly-key"

	adminUser := "admin-user"
	adminKey := "admin-key"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	compose, err := docker.New().WithWeaviate().
		WithApiKey().WithUserApiKey(rootUser, rootKey).WithUserApiKey(readOnlyUser, readOnlyKey).WithUserApiKey(adminUser, adminKey).
		WithRBAC().WithRbacRoots(rootUser).
		WithWeaviateEnv("EXPERIMENTAL_AUTHORIZATION_RBAC_READONLY_USERS", "readOnly-user").
		WithWeaviateEnv("EXPERIMENTAL_AUTHORIZATION_RBAC_ADMIN_USERS", "admin-user").
		WithDbUsers().Start(ctx)
	require.Nil(t, err)

	defer func() {
		helper.ResetClient()
		require.NoError(t, compose.Terminate(ctx))
		cancel()
	}()
	helper.SetupClient(compose.GetWeaviate().URI())

	keys := map[string]string{readOnlyUser: readOnlyKey, adminUser: adminKey}

	for userName, role := range map[string]string{readOnlyUser: "viewer", adminUser: "admin"} {
		t.Run("import static user and check roles for "+userName, func(t *testing.T) {
			roles := helper.GetRolesForUser(t, userName, rootKey, false)
			require.Len(t, roles, 1)
			require.Equal(t, role, *roles[0].Name)

			oldKey := helper.CreateUserWithApiKey(t, userName, rootKey, nil)
			require.Equal(t, oldKey, keys[userName])

			newKey := helper.RotateKey(t, userName, rootKey)
			_, err := helper.Client(t).Users.GetOwnInfo(users.NewGetOwnInfoParams(), helper.CreateAuth(oldKey))
			require.Error(t, err)

			user := helper.GetUser(t, userName, rootKey)
			require.Equal(t, user.APIKeyFirstLetters, newKey[:3])
			require.NotEqual(t, newKey, oldKey)

			info := helper.GetInfoForOwnUser(t, newKey)
			require.Equal(t, userName, *info.Username)
			require.Len(t, info.Roles, 1)
			require.Equal(t, *info.Roles[0].Name, role)
		})
	}
}
