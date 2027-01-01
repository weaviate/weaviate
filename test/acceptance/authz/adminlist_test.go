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

	// Admin-list authorization does not enable RBAC. Role management
	// requests must fail even for admin-list administrators.
	testRoleName := "testing"
	testRole := &models.Role{Name: &testRoleName, Permissions: []*models.Permission{
		{
			Action: String(authorization.CreateCollections),
			Collections: &models.PermissionCollections{
				Collection: String("*"),
			},
		},
	}}

	_, err := helper.Client(t).Authz.DeleteRole(authz.NewDeleteRoleParams().WithID(testRoleName), adminAuth)
	require.IsType(t, &authz.DeleteRoleUnprocessableEntity{}, err)

	_, err = helper.Client(t).Authz.CreateRole(authz.NewCreateRoleParams().WithBody(testRole), adminAuth)
	var createErr *authz.CreateRoleUnprocessableEntity
	require.ErrorAs(t, err, &createErr)
	require.Len(t, createErr.Payload.Error, 1)
	require.Contains(t, createErr.Payload.Error[0].Message, "RBAC is disabled")

	_, err = helper.Client(t).Authz.GetRoles(authz.NewGetRolesParams(), adminAuth)
	require.IsType(t, &authz.GetRolesUnprocessableEntity{}, err)

	_, err = helper.Client(t).Authz.GetRoles(authz.NewGetRolesParams(), helper.CreateAuth(readonlyKey))
	require.IsType(t, &authz.GetRolesUnprocessableEntity{}, err)

	_, err = helper.Client(t).Authz.CreateRole(authz.NewCreateRoleParams().WithBody(testRole), helper.CreateAuth(readonlyKey))
	require.Error(t, err)

	_, err = helper.Client(t).Authz.GetRoles(authz.NewGetRolesParams(), helper.CreateAuth(customKey))
	require.IsType(t, &authz.GetRolesUnprocessableEntity{}, err)
}
