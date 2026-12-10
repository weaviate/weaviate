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

package test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/test/helper"
)

func TestCollectionObjectCount(t *testing.T) {
	ctx := context.Background()

	host := "localhost:8080"
	helper.SetupClient(host)

	grpcClient, _ := newClient(t)
	require.NotNil(t, grpcClient)

	newClass := func(name string, multiTenant bool) *models.Class {
		return &models.Class{
			Class:              name,
			Vectorizer:         "none",
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: multiTenant},
			Properties: []*models.Property{
				{Name: "name", DataType: schema.DataTypeText.PropString()},
			},
		}
	}
	newObjects := func(class, tenant string, n int) []*models.Object {
		objects := make([]*models.Object, n)
		for i := range objects {
			objects[i] = &models.Object{Class: class, Tenant: tenant, Properties: map[string]any{"name": "object"}}
		}
		return objects
	}
	// The count is eventually consistent, so the test polls for the total.
	requireEventualCount := func(t *testing.T, collection string, want int64) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			reply, err := grpcClient.CollectionObjectCount(ctx, &pb.CollectionObjectCountRequest{Collection: collection})
			if !assert.NoError(c, err) {
				return
			}
			assert.Equal(c, want, reply.GetCount())
		}, 30*time.Second, 200*time.Millisecond)
	}

	t.Run("Multi-tenant total", func(t *testing.T) {
		class := newClass("CollectionObjectCountMT", true)
		helper.CreateClass(t, class)
		defer helper.DeleteClass(t, class.Class)

		// Every subset of these sizes has a distinct sum, so a missing tenant
		// cannot hide behind another.
		sizes := map[string]int{"Tenant1": 1, "Tenant2": 2, "Tenant3": 4}
		tenants := make([]*models.Tenant, 0, len(sizes))
		var objects []*models.Object
		var want int64
		for name, n := range sizes {
			tenants = append(tenants, &models.Tenant{Name: name, ActivityStatus: models.TenantActivityStatusHOT})
			objects = append(objects, newObjects(class.Class, name, n)...)
			want += int64(n)
		}
		helper.CreateTenants(t, class.Class, tenants)
		helper.CreateObjectsBatch(t, objects)
		helper.SetTenantsStatus(t, class.Class, []string{"Tenant3"}, models.TenantActivityStatusCOLD)

		requireEventualCount(t, class.Class, want)
	})

	t.Run("Single-tenant total", func(t *testing.T) {
		class := newClass("CollectionObjectCountST", false)
		helper.CreateClass(t, class)
		defer helper.DeleteClass(t, class.Class)

		helper.CreateObjectsBatch(t, newObjects(class.Class, "", 3))

		requireEventualCount(t, class.Class, 3)
	})
}
