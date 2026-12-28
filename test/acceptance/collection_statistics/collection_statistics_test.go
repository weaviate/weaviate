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

package collection_statistics

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	httptransport "github.com/go-openapi/runtime/client"
	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiclient "github.com/weaviate/weaviate/client"
	"github.com/weaviate/weaviate/client/nodes"
	"github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/objectcount"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

func TestCollectionStatistics(t *testing.T) {
	ctx := context.Background()
	compose, err := docker.New().
		With3NodeCluster().
		WithWeaviateEnv("OBJECT_COUNT_SYNC_INTERVAL", "1s").
		Start(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, compose.Terminate(ctx)) }()
	helper.SetupClient(compose.GetWeaviate().URI())

	replicated := &models.ReplicationConfig{Factor: 2}
	helper.CreateClass(t, &models.Class{Class: "Replicated", ReplicationConfig: replicated, ShardingConfig: map[string]any{"desiredCount": 3}})
	helper.CreateClass(t, &models.Class{Class: "Unreplicated", ShardingConfig: map[string]any{"desiredCount": 3}})
	helper.CreateClass(t, &models.Class{Class: "Tenants", ReplicationConfig: replicated, MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}})
	helper.CreateTenants(t, "Tenants", []*models.Tenant{{Name: "hot"}, {Name: "cold"}})

	for _, obj := range createObjects(t, "Replicated", "", 30)[:5] {
		helper.DeleteObject(t, obj)
	}
	createObjects(t, "Tenants", "hot", 10)
	createObjects(t, "Tenants", "cold", 7)

	want := map[string]models.CollectionStatistics{
		"Replicated":   {TotalDistinctObjectCount: 25},
		"Unreplicated": {},
		"Tenants":      {TotalDistinctObjectCount: 17},
	}
	requireStatistics(t, compose, want, 1, 2, 3)

	helper.SetTenantsStatus(t, "Tenants", []string{"cold"}, models.TenantActivityStatusCOLD)
	requireStatistics(t, compose, want, 1, 2, 3)

	// the other replica must answer for the shard the stopped node owns; each
	// node holds one Unreplicated shard
	stopped, running := ownerOfAReplicatedShard(t)
	require.NoError(t, compose.StopNode(ctx, stopped, nil))
	want["Unreplicated"] = models.CollectionStatistics{MissingShards: 1}
	requireStatistics(t, compose, want, running...)

	require.NoError(t, compose.StartNode(ctx, stopped))
	want["Unreplicated"] = models.CollectionStatistics{}
	requireStatistics(t, compose, want, 1, 2, 3)

	_, err = helper.Client(t).Schema.SchemaObjectsStatisticsGet(
		schema.NewSchemaObjectsStatisticsGetParams().WithClassName("Unknown"), nil)
	require.ErrorAs(t, err, new(*schema.SchemaObjectsStatisticsGetNotFound))
}

// ownerOfAReplicatedShard returns the node that answers for a Replicated
// shard, as StopNode counts it from 0, and the other nodes as
// GetWeaviateNode counts them from 1.
func ownerOfAReplicatedShard(t *testing.T) (int, []int) {
	t.Helper()
	verbose := "verbose"
	resp, err := helper.Client(t).Nodes.NodesGetClass(
		nodes.NewNodesGetClassParams().WithClassName("Replicated").WithOutput(&verbose), nil)
	require.NoError(t, err)
	replicas := map[string][]string{}
	for _, node := range resp.Payload.Nodes {
		for _, shard := range node.Shards {
			replicas[shard.Name] = append(replicas[shard.Name], node.Name)
		}
	}
	shards := slices.Sorted(maps.Keys(replicas))
	require.NotEmpty(t, shards)
	var stopped int
	_, err = fmt.Sscanf(objectcount.Owner(shards[0], replicas[shards[0]]), "weaviate-%d", &stopped)
	require.NoError(t, err)
	var running []int
	for n := 1; n <= 3; n++ {
		if n != stopped+1 {
			running = append(running, n)
		}
	}
	return stopped, running
}

func createObjects(t *testing.T, class, tenant string, n int) []*models.Object {
	t.Helper()
	objs := make([]*models.Object, n)
	for i := range objs {
		objs[i] = &models.Object{Class: class, ID: strfmt.UUID(uuid.NewString()), Tenant: tenant}
	}
	helper.CreateObjectsBatch(t, objs)
	return objs
}

// requireStatistics waits until every node reports want at once, then checks
// that they keep reporting it over a few sync rounds.
func requireStatistics(t *testing.T, compose *docker.DockerCompose, want map[string]models.CollectionStatistics, nodes ...int) {
	t.Helper()
	expected := map[string]any{}
	for _, n := range nodes {
		for class, stats := range want {
			expected[fmt.Sprintf("%s on node %d", class, n)] = stats
		}
	}
	got := func() map[string]any {
		answers := map[string]any{}
		for _, n := range nodes {
			client := apiclient.New(httptransport.New(compose.GetWeaviateNode(n).URI(), "/v1", []string{"http"}), strfmt.Default)
			for class := range want {
				key := fmt.Sprintf("%s on node %d", class, n)
				resp, err := client.Schema.SchemaObjectsStatisticsGet(schema.NewSchemaObjectsStatisticsGetParams().WithClassName(class), nil)
				if err != nil {
					answers[key] = err.Error()
					continue
				}
				answers[key] = *resp.Payload
			}
		}
		return answers
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, expected, got())
	}, time.Minute, 250*time.Millisecond)
	for range 3 {
		time.Sleep(time.Second)
		require.Equal(t, expected, got())
	}
}
