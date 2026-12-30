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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/authz"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

func TestAdminList(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	compose, err := docker.
		New().
		WithWeaviateWithGRPC().
		WithApiKey().WithUserApiKey("admin-user", "admin-key").WithUserApiKey("custom-user", "custom-key").WithUserApiKey("readonly-user", "readonly-key").
		WithAdminListAdmins("admin-user").WithAdminListUsers("readonly-user").
		Start(ctx)
	require.NoError(t, err)

	helper.SetupClient(compose.GetWeaviate().URI())
	helper.SetupGRPCClient(t, compose.GetWeaviate().GrpcURI())
	defer helper.ResetClient()
	defer func() {
		require.NoError(t, compose.Terminate(ctx))
	}()

	t.Run("RBAC endpoints", testAdminListRBACEndpoints)
	t.Run("auto tenant activation", testAdminListAutoTenantActivation)
}

func testAdminListRBACEndpoints(t *testing.T) {
	adminKey := "admin-key"
	customKey := "custom-key"
	readonlyKey := "readonly-key"

	adminAuth := helper.CreateAuth(adminKey)

	// as admin you can all the endpoints, but nothing happens
	testRoleName := "testing"
	testRole := &models.Role{Name: &testRoleName, Permissions: []*models.Permission{
		{
			Action: String(authorization.CreateCollections),
			Collections: &models.PermissionCollections{
				Collection: String("*"),
			},
		},
	}}

	helper.Client(t).Authz.DeleteRole(
		authz.NewDeleteRoleParams().WithID(testRoleName),
		adminAuth,
	)
	helper.DeleteRole(t, adminKey, testRoleName)
	helper.CreateRole(t, adminKey, testRole)

	roles := helper.GetRoles(t, adminKey)
	require.Len(t, roles, 0)

	// as read only user you can cannot do anything
	_, err := helper.Client(t).Authz.GetRoles(authz.NewGetRolesParams(), helper.CreateAuth(readonlyKey))
	require.NoError(t, err)

	_, err = helper.Client(t).Authz.CreateRole(authz.NewCreateRoleParams().WithBody(testRole), helper.CreateAuth(readonlyKey))
	require.Error(t, err)

	// if you are not admin or readonly you also cannot do anything
	_, err = helper.Client(t).Authz.GetRoles(authz.NewGetRolesParams(), helper.CreateAuth(customKey))
	require.NoError(t, err)
}
