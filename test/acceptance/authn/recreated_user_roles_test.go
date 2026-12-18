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

package authn

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

// TestRecreatedUserHasNoRolesOfUserDeletedWithRBACOff pins that a db user does
// not inherit the roles of an earlier user with the same id when the delete runs
// with RBAC disabled.
func TestRecreatedUserHasNoRolesOfUserDeletedWithRBACOff(t *testing.T) {
	tests := []struct {
		name                     string
		recreateWithRBACDisabled bool
	}{
		{name: "recreated after RBAC is enabled"},
		{name: "recreated while RBAC is disabled", recreateWithRBACDisabled: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testRecreatedUserRoles(t, tt.recreateWithRBACDisabled)
		})
	}
}

func testRecreatedUserRoles(t *testing.T, recreateWithRBACDisabled bool) {
	const (
		adminUser = "admin-user"
		adminKey  = "admin-key"
		userID    = "alice"
		keptUser  = "bob"
	)
	roleName := "collectionCreator"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	compose, err := docker.New().
		WithWeaviate().
		WithWeaviateDataVolumes().
		WithApiKey().WithUserApiKey(adminUser, adminKey).
		WithRBAC().WithRbacRoots(adminUser).
		WithDbUsers().
		Start(ctx)
	require.NoError(t, err)
	defer func() {
		if err := compose.Terminate(context.Background()); err != nil {
			t.Errorf("failed to terminate test containers: %v", err)
		}
	}()
	helper.SetupClient(compose.GetWeaviate().URI())
	defer helper.ResetClient()

	restartWithRBAC := func(enabled string) {
		t.Helper()
		require.NoError(t, compose.ReplaceNodeWithEnv(ctx, 0, map[string]string{"AUTHORIZATION_RBAC_ENABLED": enabled}))
		helper.SetupClient(compose.GetWeaviate().URI())
	}
	createClass := func(class, key string) error {
		_, err := helper.Client(t).Schema.SchemaObjectsCreate(
			schema.NewSchemaObjectsCreateParams().WithObjectClass(&models.Class{Class: class}), helper.CreateAuth(key))
		return err
	}

	action, all := authorization.CreateCollections, "*"
	helper.CreateRole(t, adminKey, &models.Role{Name: &roleName, Permissions: []*models.Permission{
		{Action: &action, Collections: &models.PermissionCollections{Collection: &all}},
	}})
	oldKey := helper.CreateUser(t, userID, adminKey)
	keptKey := helper.CreateUser(t, keptUser, adminKey)
	helper.AssignRoleToUser(t, adminKey, roleName, userID)
	helper.AssignRoleToUser(t, adminKey, roleName, keptUser)
	require.NoError(t, createClass("CreatedByFirstUser", oldKey))

	restartWithRBAC("false")
	roleCreatedWithRBACOff := "createdWithRBACOff"
	helper.CreateRole(t, adminKey, &models.Role{Name: &roleCreatedWithRBACOff, Permissions: []*models.Permission{
		{Action: &action, Collections: &models.PermissionCollections{Collection: &all}},
	}})
	helper.DeleteUser(t, userID, adminKey)
	var newKey string
	if recreateWithRBACDisabled {
		newKey = helper.CreateUser(t, userID, adminKey)
	}

	restartWithRBAC("true")
	if !recreateWithRBACDisabled {
		newKey = helper.CreateUser(t, userID, adminKey)
	}
	for _, role := range helper.GetRoles(t, adminKey) {
		require.NotEqual(t, roleCreatedWithRBACOff, *role.Name)
	}
	require.Empty(t, helper.GetUser(t, userID, adminKey).Roles)
	var forbidden *schema.SchemaObjectsCreateForbidden
	require.ErrorAs(t, createClass("CreatedBySecondUser", newKey), &forbidden)

	// A user that was never deleted keeps its role across the same restarts.
	require.NoError(t, createClass("CreatedByKeptUser", keptKey))

	// So does the new user, once it is given the role.
	helper.AssignRoleToUser(t, adminKey, roleName, userID)
	restartWithRBAC("true")
	require.Equal(t, []string{roleName}, helper.GetUser(t, userID, adminKey).Roles)
	require.NoError(t, createClass("CreatedBySecondUser", newKey))
}
