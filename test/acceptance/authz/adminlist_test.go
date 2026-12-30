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

func TestAdminlistWithRBACEndpoints(t *testing.T) {
	adminKey := "admin-key"
	adminUser := "admin-user"
	customKey := "custom-key"
	customUser := "custom-user"
	readonlyKey := "readonly-key"
	readonlyUser := "readonly-user"

	adminAuth := helper.CreateAuth(adminKey)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	compose, err := docker.
		New().
		WithWeaviate().
		WithApiKey().WithUserApiKey(adminUser, adminKey).WithUserApiKey(customUser, customKey).WithUserApiKey(readonlyUser, readonlyKey).
		WithAdminListAdmins(adminUser).WithAdminListUsers(readonlyUser).
		Start(ctx)
	require.NoError(t, err)

	helper.SetupClient(compose.GetWeaviate().URI())
	defer helper.ResetClient()
	defer func() {
		require.NoError(t, compose.Terminate(ctx))
	}()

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

	_, err = helper.Client(t).Authz.DeleteRole(authz.NewDeleteRoleParams().WithID(testRoleName), adminAuth)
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
