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

package replication

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/client/nodes"
	"github.com/weaviate/weaviate/client/replication"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/verbosity"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/sample-schema/articles"
)

func TestReplicationReplicateWithLazyShardLoading(t *testing.T) {
	t.Setenv("TEST_WEAVIATE_IMAGE", "weaviate/test-server")

	const (
		tenantCount      = 25
		objectsPerTenant = 100
	)

	mainCtx := context.Background()
	ctx, cancel := context.WithTimeout(mainCtx, 10*time.Minute)

	compose, err := docker.New().
		WithWeaviateCluster(3).
		WithWeaviateEnv("REPLICATION_ENGINE_MAX_WORKERS", "100").
		WithWeaviateEnv("REPLICA_MOVEMENT_ENABLED", "true").
		WithWeaviateEnv("LAZY_LOAD_SHARD_COUNT_THRESHOLD", "0").
		Start(ctx)
	if cancel != nil {
		cancel()
	}
	// a failed Start returns the containers it started, or nil
	if compose != nil {
		defer func() {
			if err := compose.Terminate(mainCtx); err != nil {
				t.Fatalf("failed to terminate test containers: %s", err.Error())
			}
		}()
	}
	require.NoError(t, err, "failed to start docker compose cluster: %+v", err)

	helper.SetupClient(compose.GetWeaviate().URI())

	cls := articles.ParagraphsClass()
	cls.MultiTenancyConfig = &models.MultiTenancyConfig{
		Enabled:              true,
		AutoTenantActivation: true,
		AutoTenantCreation:   true,
	}

	// Create the class
	t.Log("Creating class", cls.Class)
	helper.DeleteClass(t, cls.Class)
	helper.CreateClass(t, cls)

	t.Log("Creating tenants and finding their nodes")
	tenants := make([]*models.Tenant, tenantCount)
	for i := range tenants {
		tenants[i] = &models.Tenant{Name: fmt.Sprintf("tenant-%d", i)}
	}
	helper.CreateTenants(t, cls.Class, tenants)

	verbose := verbosity.OutputVerbose
	var replicaByTenant map[string]string
	var nodeNames []string
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		res, err := helper.Client(t).Nodes.NodesGetClass(
			nodes.NewNodesGetClassParams().WithClassName(cls.Class).WithOutput(&verbose),
			nil,
		)
		require.NoError(ct, err, "failed to get nodes for class %s: %v", cls.Class, err)

		replicaByTenant = make(map[string]string, tenantCount)
		nodeNames = nil
		for _, node := range res.Payload.Nodes {
			nodeNames = append(nodeNames, node.Name)
			for _, shard := range node.Shards {
				// an empty tenant's shard is unloaded only when lazy loading is on
				require.False(ct, shard.Loaded, "shard %s is loaded, so lazy loading is off", shard.Name)
				replicaByTenant[shard.Name] = node.Name
			}
		}
		require.Len(ct, replicaByTenant, tenantCount, "every tenant should be on a node")
	}, 30*time.Second, 500*time.Millisecond, "tenants are not all on a node with an unloaded shard")

	// Load data
	t.Log("Loading data...")
	for _, tenant := range tenants {
		t.Logf("into tenant %s", tenant.Name)
		batch := make([]*models.Object, objectsPerTenant)
		for j := 0; j < objectsPerTenant; j++ {
			batch[j] = (*models.Object)(articles.NewParagraph().
				WithContents(fmt.Sprintf("paragraph#%d", j)).
				WithTenant(tenant.Name).
				Object())
		}
		helper.CreateObjectsBatch(t, batch)
	}

	// Deactivate all the tenants
	t.Log("Deactivating all tenants")
	for _, tenant := range tenants {
		tenant.ActivityStatus = models.TenantActivityStatusINACTIVE
	}
	helper.UpdateTenants(t, cls.Class, tenants)

	opIds := make([]strfmt.UUID, 0, len(replicaByTenant))
	// wantCounts maps each tenant to its target node and the object count expected there
	wantCounts := make(map[string]map[string]int64, len(replicaByTenant))
	for tenantName, sourceNode := range replicaByTenant {
		t.Run(fmt.Sprintf("replicate tenant %s on node %s", tenantName, sourceNode), func(t *testing.T) {
			// Choose random node as the target node
			var targetNode string
			rand.Shuffle(len(nodeNames), func(i, j int) {
				nodeNames[i], nodeNames[j] = nodeNames[j], nodeNames[i]
			})
			for _, tgtNode := range nodeNames {
				if sourceNode != tgtNode {
					targetNode = tgtNode
					t.Logf("Selected target node %s for tenant %s", targetNode, tenantName)
					break
				}
			}

			// Start replication
			t.Logf("Starting replication for tenant %s from node %s to target node %s", tenantName, sourceNode, targetNode)
			move := "MOVE"
			res, err := helper.Client(t).Replication.Replicate(
				replication.NewReplicateParams().WithBody(&models.ReplicationReplicateReplicaRequest{
					SourceNode: &sourceNode,
					TargetNode: &targetNode,
					Collection: &cls.Class,
					Shard:      &tenantName,
					Type:       &move,
				}),
				nil,
			)
			require.NoError(t, err, "failed to start replication for tenant %s on node %s: %v", tenantName, sourceNode, err)
			opIds = append(opIds, *res.Payload.ID)
			wantCounts[tenantName] = map[string]int64{targetNode: objectsPerTenant}
		})
	}

	// Wait for all replication operations to complete
	t.Log("Waiting for replication operations to complete")
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		completed := make(map[strfmt.UUID]bool, len(opIds))
		for _, opId := range opIds {
			res, err := helper.Client(t).Replication.ReplicationDetails(
				replication.NewReplicationDetailsParams().WithID(opId),
				nil,
			)
			assert.NoError(ct, err, "failed to get replication operation %s: %v", opId, err)
			if err != nil {
				continue
			}
			if res.Payload.Status.State == models.ReplicationReplicateDetailsReplicaStatusStateREADY {
				completed[opId] = true
			} else {
				completed[opId] = false
			}
		}
		howManyDone := 0
		for _, done := range completed {
			if done {
				howManyDone++
			}
		}
		t.Log("Replication operations completed:", howManyDone, "of", len(completed))
		assert.True(ct, howManyDone == len(completed), "not all replication operations completed yet")
	}, 300*time.Second, 500*time.Millisecond, "replication operations did not complete in time")

	t.Log("Checking that each tenant is only on its target node, with all its objects")
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		res, err := helper.Client(t).Nodes.NodesGetClass(
			nodes.NewNodesGetClassParams().WithClassName(cls.Class).WithOutput(&verbose),
			nil,
		)
		require.NoError(ct, err, "failed to get nodes for class %s: %v", cls.Class, err)

		gotCounts := make(map[string]map[string]int64, tenantCount)
		for _, node := range res.Payload.Nodes {
			for _, shard := range node.Shards {
				if gotCounts[shard.Name] == nil {
					gotCounts[shard.Name] = map[string]int64{}
				}
				gotCounts[shard.Name][node.Name] = shard.ObjectCount
			}
		}
		assert.Equal(ct, wantCounts, gotCounts)
	}, 30*time.Second, 500*time.Millisecond, "tenants are not on their target nodes with all their objects")
}

func random[T any](s []T, k int) []T {
	if k > len(s) {
		k = len(s)
	}
	indices := rand.Perm(len(s))[:k]
	result := make([]T, k)
	for i, idx := range indices {
		result[i] = s[idx]
	}
	return result
}
