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

package multi_node

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/nodes"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/verbosity"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

func TestCollectionObjectCountMultiNode(t *testing.T) {
	ctx := context.Background()
	compose, err := docker.New().
		WithWeaviateClusterWithGRPC().
		Start(ctx)
	require.NoError(t, err)
	defer func() {
		if err := compose.Terminate(ctx); err != nil {
			t.Fatalf("failed to terminate test containers: %s", err.Error())
		}
	}()

	helper.SetupClient(compose.GetWeaviate().URI())

	cls := &models.Class{
		Class:              "CollectionObjectCountMultiNode",
		Vectorizer:         "none",
		MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
		ReplicationConfig:  &models.ReplicationConfig{Factor: 2},
		Properties: []*models.Property{
			{Name: "name", DataType: schema.DataTypeText.PropString()},
		},
	}
	helper.CreateClass(t, cls)
	defer helper.DeleteClass(t, cls.Class)

	// Each shard has two replicas, so a tenant can be counted zero, one or two
	// times. The sizes are distinct powers of two. Under that limit, the total
	// matches only when every tenant is counted exactly once.
	sizes := map[string]int{"Tenant1": 1, "Tenant2": 2, "Tenant3": 4, "Tenant4": 8}
	tenants := make([]*models.Tenant, 0, len(sizes))
	var objects []*models.Object
	var want int64
	for name, n := range sizes {
		tenants = append(tenants, &models.Tenant{Name: name, ActivityStatus: models.TenantActivityStatusHOT})
		for range n {
			objects = append(objects, &models.Object{Class: cls.Class, Tenant: name, Properties: map[string]any{"name": "object"}})
		}
		want += int64(n)
	}
	helper.CreateTenants(t, cls.Class, tenants)
	helper.CreateObjectsBatch(t, objects)

	// tenant4Holders maps each node whose own shard map lists Tenant4's shard
	// to whether that shard is loaded. A node that does not answer lists no
	// shards, as if it had dropped Tenant4. So the closure fails c unless all
	// three nodes answered, which means each reports HEALTHY or UNHEALTHY.
	tenant4Holders := func(c *assert.CollectT) (map[string]bool, bool) {
		output := verbosity.OutputVerbose
		params := nodes.NewNodesGetClassParams().WithClassName(cls.Class).WithOutput(&output)
		resp, err := helper.Client(t).Nodes.NodesGetClass(params, nil)
		if !assert.NoError(c, err) || !assert.Len(c, resp.Payload.Nodes, 3) {
			return nil, false
		}
		answered := []string{models.NodeStatusStatusHEALTHY, models.NodeStatusStatusUNHEALTHY}
		holders := map[string]bool{}
		for _, node := range resp.Payload.Nodes {
			if !assert.NotNil(c, node.Status, "node %s", node.Name) ||
				!assert.Contains(c, answered, *node.Status, "node %s", node.Name) {
				return nil, false
			}
			for _, shard := range node.Shards {
				if shard.Name == "Tenant4" {
					holders[node.Name] = shard.Loaded
				}
			}
		}
		return holders, true
	}

	// Before the switch to COLD, both nodes that hold a Tenant4 replica list
	// the shard as loaded.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		if holders, ok := tenant4Holders(c); ok {
			assert.Len(c, holders, 2)
			for node, loaded := range holders {
				assert.True(c, loaded, "Tenant4 is not loaded on node %s", node)
			}
		}
	}, 30*time.Second, 200*time.Millisecond)

	helper.SetTenantsStatus(t, cls.Class, []string{"Tenant4"}, models.TenantActivityStatusCOLD)

	// A node takes a deactivated tenant's shard out of its shard map, so a
	// node that no longer lists it has applied the switch to COLD there.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		if holders, ok := tenant4Holders(c); ok {
			assert.Empty(c, holders, "nodes that still list Tenant4's shard")
		}
	}, 30*time.Second, 200*time.Millisecond)

	for n := 1; n <= 3; n++ {
		t.Run(fmt.Sprintf("asked on node %d", n), func(t *testing.T) {
			conn, err := helper.CreateGrpcConnectionClient(compose.GetWeaviateNode(n).GrpcURI())
			require.NoError(t, err)
			defer conn.Close()
			grpcClient := helper.CreateGrpcWeaviateClient(conn)

			// A node takes Tenant4's shard out of its shard map before the
			// shard's shutdown stores its object count. Until the shutdown
			// ends, the count can read low, so the test polls for the total.
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				reply, err := grpcClient.CollectionObjectCount(ctx, &pb.CollectionObjectCountRequest{Collection: cls.Class})
				if !assert.NoError(c, err) {
					return
				}
				assert.Equal(c, want, reply.GetCount())
			}, 30*time.Second, 200*time.Millisecond)
		})
	}
}
