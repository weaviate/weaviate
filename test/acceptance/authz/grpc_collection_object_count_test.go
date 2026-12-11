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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

func TestAuthzCollectionObjectCountWithGRPC(t *testing.T) {
	const (
		adminKey = "admin-key"

		allTenantsUser = "custom-user"
		allTenantsKey  = "custom-key"
		oneTenantUser  = "custom-user2"
		oneTenantKey   = "custom-key2"
		// noRoleKey is test-user's key. composeUpShared leaves that user with no role.
		noRoleKey = "test-key"
	)

	_, down := composeUpShared(t)
	defer down()

	grpcClient := helper.ClientGRPC(t)

	cls := &models.Class{
		Class:              "AuthzCollectionObjectCount",
		Vectorizer:         "none",
		MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
		Properties: []*models.Property{
			{Name: "name", DataType: schema.DataTypeText.PropString()},
		},
	}
	helper.CreateClassAuth(t, cls, adminKey)
	defer helper.DeleteClassAuth(t, cls.Class, adminKey)

	sizes := map[string]int{"tenant1": 1, "tenant2": 2}
	var tenants []*models.Tenant
	var objects []*models.Object
	for tenant, n := range sizes {
		tenants = append(tenants, &models.Tenant{Name: tenant})
		for range n {
			objects = append(objects, &models.Object{Class: cls.Class, Tenant: tenant, Properties: map[string]any{"name": "object"}})
		}
	}
	helper.CreateTenantsAuth(t, cls.Class, tenants, adminKey)
	helper.CreateObjectsBatchAuth(t, objects, adminKey)

	readData := func(tenant string) *models.Permission {
		return helper.NewDataPermission().
			WithAction(authorization.ReadData).
			WithCollection(cls.Class).
			WithTenant(tenant).
			Permission()
	}
	withKey := func(key string) context.Context {
		return metadata.AppendToOutgoingContext(context.Background(), "authorization", fmt.Sprintf("Bearer %s", key))
	}
	request := &pb.CollectionObjectCountRequest{Collection: cls.Class}

	t.Run("read_data on every tenant is served", func(t *testing.T) {
		helper.CreateRoleAndAssign(t, adminKey, allTenantsUser, "collection-object-count-all-tenants", readData("*"))

		// The count is eventually consistent, so the test polls for the total.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			reply, err := grpcClient.CollectionObjectCount(withKey(allTenantsKey), request)
			if !assert.NoError(c, err) {
				return
			}
			assert.Equal(c, int64(3), reply.GetCount())
		}, 30*time.Second, 200*time.Millisecond)
	})

	t.Run("no permission is refused", func(t *testing.T) {
		_, err := grpcClient.CollectionObjectCount(withKey(noRoleKey), request)
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	})

	t.Run("read_data on one tenant is refused", func(t *testing.T) {
		helper.CreateRoleAndAssign(t, adminKey, oneTenantUser, "collection-object-count-one-tenant", readData("tenant1"))

		// The role is already in effect: it allows a read of tenant1.
		aggregate, err := grpcClient.Aggregate(withKey(oneTenantKey), &pb.AggregateRequest{
			Collection:   cls.Class,
			Tenant:       "tenant1",
			ObjectsCount: true,
		})
		require.NoError(t, err)
		require.Equal(t, int64(1), aggregate.GetSingleResult().GetObjectsCount())

		_, err = grpcClient.CollectionObjectCount(withKey(oneTenantKey), request)
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	})
}
