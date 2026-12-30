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

package namespace

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/namespaces"
	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/client/replication"
	"github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

// shardOwners maps each shard verboseNodes reports to the nodes that list it.
func shardOwners(t *testing.T, c *assert.CollectT, qualifiedClass, key string) (map[string][]string, bool) {
	t.Helper()
	nodeList, ok := verboseNodes(t, c, qualifiedClass, key)
	if !ok {
		return nil, false
	}
	owners := map[string][]string{}
	for _, n := range nodeList {
		for _, s := range n.Shards {
			owners[s.Name] = append(owners[s.Name], n.Name)
		}
	}
	return owners, true
}

// TestNamespaces_ReplicatedPlacement checks placement, reads, home_nodes updates
// and a scale plan in namespaces whose home_nodes list two or three nodes.
func TestNamespaces_ReplicatedPlacement(t *testing.T) {
	t.Parallel()
	ns := uniqueNS()
	homeNodes := []string{docker.Weaviate0, docker.Weaviate1, docker.Weaviate2}

	helper.CreateNamespaceWithHomeNodes(t, ns, homeNodes, adminKey)
	t.Cleanup(func() { helper.DeleteNamespace(t, ns, adminKey) })

	userKey := createNamespacedUser(t, "u1", ns, adminKey)
	t.Cleanup(func() { helper.DeleteUser(t, ns+":u1", adminKey) })

	helper.CreateClassAuth(t, &models.Class{
		Class:             "Movies",
		ReplicationConfig: &models.ReplicationConfig{Factor: 3},
	}, userKey)
	t.Cleanup(func() { helper.DeleteClassAuth(t, ns+":Movies", adminKey) })

	t.Run("an RF=3 class has a shard per home node, each on every home node", func(t *testing.T) {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			owners, ok := shardOwners(t, c, ns+":Movies", adminKey)
			if !ok || !assert.Len(c, owners, len(homeNodes), "expected a shard per home node, got %v", owners) {
				return
			}
			for _, nodes := range owners {
				assert.ElementsMatch(c, homeNodes, nodes)
			}
		}, 30*time.Second, 500*time.Millisecond, "the RF=3 class never had a shard per home node on all three")
	})

	t.Run("an RF=1 class with desiredCount 3 puts one shard on each home node", func(t *testing.T) {
		helper.CreateClassAuth(t, &models.Class{
			Class:             "Shows",
			Properties:        []*models.Property{{Name: "title", DataType: []string{"text"}}},
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			ShardingConfig:    map[string]any{"desiredCount": 3},
		}, userKey)
		t.Cleanup(func() { helper.DeleteClassAuth(t, ns+":Shows", adminKey) })

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			owners, ok := shardOwners(t, c, ns+":Shows", adminKey)
			if !ok || !assert.Len(c, owners, 3, "expected three shards, got %v", owners) {
				return
			}
			var placed []string
			for _, nodes := range owners {
				placed = append(placed, nodes...)
			}
			assert.ElementsMatch(c, homeNodes, placed)
		}, 30*time.Second, 500*time.Millisecond, "the three shards never sat one on each home node")

		written := seedObjects(t, "Shows", userKey, 30)
		c := helper.NewClient(t, uriForNode(t, homeNodes[1]))
		helper.WaitForClassVia(t, c, "Shows", userKey)
		class, limit := "Shows", int64(100)
		resp, err := c.Objects.ObjectsList(
			objects.NewObjectsListParams().WithClass(&class).WithLimit(&limit),
			helper.CreateAuth(userKey),
		)
		require.NoError(t, err)
		listed := make([]strfmt.UUID, 0, len(resp.Payload.Objects))
		for _, obj := range resp.Payload.Objects {
			listed = append(listed, obj.ID)
		}
		assert.ElementsMatch(t, written, listed)
	})

	t.Run("an object written at ALL reads back at ONE from each node", func(t *testing.T) {
		id := strfmt.UUID(uuid.NewString())
		require.NoError(t, helper.CreateObjectVia(t, helper.Client(t),
			&models.Object{ID: id, Class: "Movies"}, types.ConsistencyLevelAll, userKey))
		for _, node := range homeNodes {
			c := helper.NewClient(t, uriForNode(t, node))
			helper.WaitForClassVia(t, c, "Movies", userKey)
			_, err := helper.GetObjectVia(t, c, "Movies", "", id, types.ConsistencyLevelOne, userKey)
			require.NoError(t, err, "object missing on %s", node)
		}
	})

	t.Run("home_nodes cannot shrink below the RF=3 class", func(t *testing.T) {
		_, err := helper.Client(t).Namespaces.UpdateNamespace(
			namespaces.NewUpdateNamespaceParams().
				WithNamespaceID(ns).
				WithBody(&models.NamespaceUpdateRequest{HomeNodes: homeNodes[:2]}),
			helper.CreateAuth(adminKey),
		)
		var unproc *namespaces.UpdateNamespaceUnprocessableEntity
		require.ErrorAs(t, err, &unproc)
		assert.Equal(t, homeNodes, helper.GetNamespace(t, ns, adminKey).HomeNodes)
	})

	t.Run("a scale plan to RF=2 adds another home node to every tenant", func(t *testing.T) {
		scaleNS := uniqueNS()
		scaleHomeNodes := []string{docker.Weaviate2, docker.Weaviate0}
		helper.CreateNamespaceWithHomeNodes(t, scaleNS, scaleHomeNodes, adminKey)
		t.Cleanup(func() { helper.DeleteNamespace(t, scaleNS, adminKey) })
		scaleUserKey := createNamespacedUser(t, "u2", scaleNS, adminKey)
		t.Cleanup(func() { helper.DeleteUser(t, scaleNS+":u2", adminKey) })

		helper.CreateClassAuth(t, &models.Class{
			Class:              "Shelves",
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
			ReplicationConfig:  &models.ReplicationConfig{Factor: 1},
		}, scaleUserKey)
		t.Cleanup(func() { helper.DeleteClassAuth(t, scaleNS+":Shelves", adminKey) })
		// A pick that ignores home_nodes orders the nodes by free disk, which ties
		// here, so it would add the node outside home_nodes to about half of the tenants.
		tenants := make([]*models.Tenant, 8)
		for i := range tenants {
			tenants[i] = &models.Tenant{Name: fmt.Sprintf("tenant%d", i)}
		}
		_, err := helper.Client(t).Schema.TenantsCreate(
			schema.NewTenantsCreateParams().WithClassName("Shelves").WithBody(tenants),
			helper.CreateAuth(scaleUserKey),
		)
		require.NoError(t, err)

		var owners map[string][]string
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var ok bool
			owners, ok = shardOwners(t, c, scaleNS+":Shelves", adminKey)
			if !ok {
				return
			}
			for _, tenant := range tenants {
				assert.Len(c, owners[tenant.Name], 1, tenant.Name)
			}
		}, 30*time.Second, 500*time.Millisecond, "the tenants never had one owner each")
		var placed []string
		for _, nodes := range owners {
			placed = append(placed, nodes...)
		}
		slices.Sort(placed)
		assert.ElementsMatch(t, scaleHomeNodes, slices.Compact(placed), "one tenant add spreads its tenants over every home node")

		resp, err := helper.Client(t).Replication.GetReplicationScalePlan(
			replication.NewGetReplicationScalePlanParams().WithCollection(scaleNS+":Shelves").WithReplicationFactor(2),
			helper.CreateAuth(adminKey),
		)
		require.NoError(t, err)
		require.Len(t, resp.Payload.ShardScaleActions, len(tenants))
		for tenant, actions := range resp.Payload.ShardScaleActions {
			assert.Len(t, actions.AddNodes, 1, tenant)
			for added, source := range actions.AddNodes {
				assert.Contains(t, scaleHomeNodes, added, tenant)
				assert.Equal(t, owners[tenant], []string{source}, tenant)
				assert.NotEqual(t, source, added, tenant)
			}
			assert.Empty(t, actions.RemoveNodes, tenant)
		}
	})
}

// classShard is one shard of a class, with the tenant it holds where the
// class has tenants.
type classShard struct{ class, tenant, shard string }

// newRF2Shards creates in ns an RF=2 class and an RF=2 class with one HOT
// tenant, each with a title property, and returns their two shards. Its cleanup
// asserts nothing, so a test may delete the classes with their namespace.
func newRF2Shards(t *testing.T, ns, userKey string) []classShard {
	t.Helper()

	const singleClass, multiClass, tenant = "Docs", "Books", "warm"
	for _, class := range []*models.Class{searchableClass(singleClass), mtClass(multiClass)} {
		class.ReplicationConfig = &models.ReplicationConfig{Factor: 2}
		helper.CreateClassAuth(t, class, userKey)
		t.Cleanup(func() { helper.DeleteClassWithoutAssert(t, ns+":"+class.Class, adminKey) })
	}
	helper.CreateTenantsAuth(t, multiClass, []*models.Tenant{{Name: tenant}}, userKey)
	return []classShard{
		{class: singleClass, shard: requireShardCountEventually(t, ns+":"+singleClass, 1)[0]},
		{class: multiClass, tenant: tenant, shard: tenant},
	}
}

// writeAtAllEventually writes an object to tg at ALL, retrying while a replica
// cannot acknowledge, and returns its id. The server picks the id, because the
// existence check of a supplied one fails on a replica that a suspend closed.
func writeAtAllEventually(t *testing.T, tg classShard, key string) strfmt.UUID {
	t.Helper()

	all := string(types.ConsistencyLevelAll)
	params := objects.NewObjectsCreateParams().WithConsistencyLevel(&all).
		WithBody(&models.Object{Class: tg.class, Tenant: tg.tenant})
	var id strfmt.UUID
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		resp, err := helper.Client(t).Objects.ObjectsCreate(params, helper.CreateAuth(key))
		if assert.NoError(c, err) {
			id = resp.Payload.ID
		}
	}, movementTimeout, 500*time.Millisecond, "a write at ALL to %s %q never succeeded", tg.class, tg.shard)
	return id
}

// requireReplicaServes waits until node lists the shard of tg and answers a read
// of id at ONE. A read at ONE fails over to another replica only on an error, so
// a node that lists the shard but lacks id answers 404.
func requireReplicaServes(t *testing.T, ns, node string, tg classShard, id strfmt.UUID, key string) {
	t.Helper()

	client := helper.NewClient(t, uriForNode(t, node))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		shard, _, err := shardOnNode(t, ns+":"+tg.class, tg.shard, node)
		if !assert.NoError(c, err) || !assert.NotNil(c, shard, "%q lists no shard %q", node, tg.shard) {
			return
		}
		_, err = helper.GetObjectVia(t, client, tg.class, tg.tenant, id, types.ConsistencyLevelOne, key)
		assert.NoError(c, err)
	}, movementTimeout, 500*time.Millisecond, "%q never served %s %q", node, tg.class, tg.shard)
}

// TestNamespaces_StoppedHomeNodeKeepsPlacement creates an RF=2 class and tenant
// while one of its two home nodes is stopped. That node stays in the RAFT
// configuration, so placement keeps it, and it serves both replicas once
// restarted. Not parallel, because it stops a node.
func TestNamespaces_StoppedHomeNodeKeepsPlacement(t *testing.T) {
	homeNodes := []string{restartNodeName, docker.Weaviate0}
	ns, userKey := newNamespaceOnNodes(t, homeNodes...)

	var targets []classShard
	withNodeStopped(t, restartNodeName, nil, func(t *testing.T) {
		targets = newRF2Shards(t, ns, userKey)

		t.Run("the stopped node keeps its place among the replicas", func(t *testing.T) {
			for _, tg := range targets {
				replicas, err := shardReplicas(t, ns+":"+tg.class, tg.shard)
				require.NoError(t, err)
				assert.ElementsMatch(t, homeNodes, replicas, "%s %q", tg.class, tg.shard)
			}
		})
	})

	t.Run("the restarted node serves both replicas", func(t *testing.T) {
		for _, tg := range targets {
			id := writeAtAllEventually(t, tg, userKey)
			requireReplicaServes(t, ns, restartNodeName, tg, id, userKey)
		}
	})
}
