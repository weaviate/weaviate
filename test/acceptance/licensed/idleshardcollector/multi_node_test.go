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

package idleshardcollector

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiclient "github.com/weaviate/weaviate/client"
	"github.com/weaviate/weaviate/client/graphql"
	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/client/replication"
	"github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
	reindexhelpers "github.com/weaviate/weaviate/test/acceptance/helpers/reindex"
	"github.com/weaviate/weaviate/test/docker"
)

const clusterSize = 3

var all = "ALL"

type cluster struct {
	compose *docker.DockerCompose
	cl      *apiclient.Weaviate
	names   []string
}

// seed writes a multi-tenant class at consistency ALL and waits until every node unloaded its idle shards.
func (c *cluster) seed(ctx context.Context, t *testing.T, class string, rf int64, tenantCount, perShard int) ([]string, *ledger) {
	t.Helper()
	l := newLedger()
	tenants := seedClass(ctx, t, c.cl, l, class, tenantCount, perShard, rf, &all)
	eventuallyLoaded(ctx, t, c.compose, clusterSize, 0, "every node unloads its idle shards")
	return tenants, l
}

func TestMultiNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 18*time.Minute)
	defer cancel()
	compose := start(ctx, t, newCompose(t, true, clusterSize, idleTTL).
		WithWeaviateEnv("REPLICA_MOVEMENT_ENABLED", "true").
		WithWeaviateEnv("RUNTIME_REINDEX_ENABLED", "true").
		WithWeaviateEnv("DISTRIBUTED_TASKS_SCHEDULER_TICK_INTERVAL_SECONDS", "1"))
	c := &cluster{compose: compose, cl: newClient(compose.GetWeaviateNode(1).URI())}
	for i := 1; i <= clusterSize; i++ {
		c.names = append(c.names, compose.GetWeaviateNode(i).Name())
	}
	t.Run("async replication repairs a replica that missed deletes", func(t *testing.T) { testAsyncReplication(ctx, t, c) })
	t.Run("replica movement", func(t *testing.T) { testReplicaMovement(ctx, t, c) })
	t.Run("runtime reindex over idle-unloaded tenants", func(t *testing.T) { testRuntimeReindex(ctx, t, c) })
}

func testAsyncReplication(ctx context.Context, t *testing.T, c *cluster) {
	const class = "AsyncRep"
	setOverrides(ctx, t, c.compose, clusterSize, idleTTL)
	tenants, l := c.seed(ctx, t, class, 3, 10, 3)
	lagging := c.names[2]
	require.NoError(t, c.compose.StopAt(ctx, 2, nil))
	one := "ONE"
	deleted := map[string]strfmt.UUID{}
	for _, tenant := range tenants[:3] {
		id := l.ids(class, tenant)[0]
		_, err := c.cl.Objects.ObjectsClassDelete(objects.NewObjectsClassDeleteParams().WithContext(ctx).
			WithClassName(class).WithID(id).WithTenant(&tenant).WithConsistencyLevel(&one), nil)
		require.NoError(t, err)
		l.remove(class, tenant, id)
		deleted[tenant] = id
	}
	eventuallyLoaded(ctx, t, c.compose, clusterSize-1, 0, "the surviving nodes unload their idle shards")
	require.NoError(t, c.compose.StartAt(ctx, 2))
	lc := newClient(c.compose.GetWeaviateNode(3).URI())

	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		for tenant, id := range deleted {
			for _, n := range c.names {
				require.NoError(ct, readObject(ctx, c.cl, class, tenant, l.ids(class, tenant)[0], &n))
			}
			var notFound *objects.ObjectsClassGetNotFound
			require.ErrorAs(ct, readObject(ctx, lc, class, tenant, id, &lagging), &notFound,
				"%s still holds the delete it missed in %s", lagging, tenant)
		}
	}, 5*time.Minute, 2*time.Second, "async replication repairs the replica that missed the deletes")
	verify(ctx, t, c.cl, l, class, tenants, true)
	eventuallyLoaded(ctx, t, c.compose, clusterSize, 0, "every node unloads its idle shards again")
}

func testReplicaMovement(ctx context.Context, t *testing.T, c *cluster) {
	class := "Movement"
	tenants, l := c.seed(ctx, t, class, 2, 12, 3)
	setOverrides(ctx, t, c.compose, clusterSize, "1s")
	shardingState := func() map[string][]string {
		resp, err := c.cl.Replication.GetCollectionShardingState(replication.NewGetCollectionShardingStateParams().
			WithContext(ctx).WithCollection(&class), nil)
		require.NoError(t, err)
		replicas := map[string][]string{}
		for _, s := range resp.Payload.ShardingState.Shards {
			replicas[s.Shard] = s.Replicas
		}
		return replicas
	}
	type move struct{ shard, source, target, typ string }
	before := shardingState()
	var moves []move
	for i, shard := range tenants[:4] {
		typ := api.MOVE.String()
		if i == 3 {
			typ = api.COPY.String()
		}
		for _, n := range c.names {
			if !slices.Contains(before[shard], n) {
				moves = append(moves, move{shard: shard, source: before[shard][0], target: n, typ: typ})
			}
		}
	}
	require.Len(t, moves, 4)

	opIDs := make([]strfmt.UUID, len(moves))
	for i, m := range moves {
		resp, err := c.cl.Replication.Replicate(replication.NewReplicateParams().WithContext(ctx).WithBody(
			&models.ReplicationReplicateReplicaRequest{Collection: &class, Shard: &m.shard, SourceNode: &m.source, TargetNode: &m.target, Type: &m.typ}), nil)
		require.NoError(t, err, "start %s of %s %s->%s", m.typ, m.shard, m.source, m.target)
		opIDs[i] = *resp.Payload.ID
	}
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		for i, id := range opIDs {
			details, err := c.cl.Replication.ReplicationDetails(replication.NewReplicationDetailsParams().WithContext(ctx).WithID(id), nil)
			require.NoError(ct, err)
			require.NotNil(ct, details.Payload.Status)
			require.Equal(ct, "READY", details.Payload.Status.State, "%s of %s", moves[i].typ, moves[i].shard)
		}
	}, 5*time.Minute, 2*time.Second, "every op completes while idle shards unload")

	after := shardingState()
	for _, m := range moves {
		require.Contains(t, after[m.shard], m.target)
		require.Equal(t, m.typ == api.COPY.String(), slices.Contains(after[m.shard], m.source), "%s of %s", m.typ, m.shard)
		for _, id := range l.ids(class, m.shard) {
			require.NoError(t, readObject(ctx, c.cl, class, m.shard, id, &m.target), "%s replica on %s", m.typ, m.target)
		}
	}
	verify(ctx, t, c.cl, l, class, tenants, true)
	eventuallyLoaded(ctx, t, c.compose, clusterSize, 0, "every node unloads its idle shards again")
}

// testRuntimeReindex keeps idle_ttl short so the shards a reindex unit loads go idle while the task is still running.
func testRuntimeReindex(ctx context.Context, t *testing.T, c *cluster) {
	const class, perShard = "ReindexIdle", 100
	setOverrides(ctx, t, c.compose, clusterSize, "1s")
	tenants, _ := c.seed(ctx, t, class, clusterSize, 300, perShard)
	uri := c.compose.GetWeaviateNode(1).URI()
	taskID := reindexhelpers.SubmitIndexUpsert(t, uri, class, "seq", "rangeFilters", `{}`)
	reindexhelpers.AwaitReindexFinished(t, uri, taskID, reindexhelpers.WithTimeout(5*time.Minute))
	require.Eventually(t, func() bool {
		resp, err := c.cl.Schema.SchemaObjectsGet(schema.NewSchemaObjectsGetParams().WithContext(ctx).WithClassName(class), nil)
		if err != nil {
			return false
		}
		i := slices.IndexFunc(resp.Payload.Properties, func(p *models.Property) bool { return p.Name == "seq" })
		return i >= 0 && resp.Payload.Properties[i].IndexRangeFilters != nil && *resp.Payload.Properties[i].IndexRangeFilters
	}, 30*time.Second, time.Second, "the schema shows seq rangeable")

	ranges := map[string]int{
		`{path:["seq"],operator:GreaterThanEqual,valueInt:0}`:                                                                         perShard,
		`{operator:And,operands:[{path:["seq"],operator:GreaterThanEqual,valueInt:10},{path:["seq"],operator:LessThan,valueInt:25}]}`: 15,
	}
	require.NoError(t, forEachTenant(ctx, tenants, func(ctx context.Context, tenant string) error {
		for where, want := range ranges {
			if n, err := aggregateCount(ctx, c.cl, class, tenant, where); err != nil || n != want {
				return fmt.Errorf("%s/%s: %s matches %d objects, want %d: %w", class, tenant, where, n, want, err)
			}
		}
		return nil
	}))
	eventuallyLoaded(ctx, t, c.compose, clusterSize, 0, "idle shards unload once the reindex finished")
}

func aggregateCount(ctx context.Context, cl *apiclient.Weaviate, class, tenant, where string) (int, error) {
	q := fmt.Sprintf(`{Aggregate{%s(tenant:%q,where:%s){meta{count}}}}`, class, tenant, where)
	resp, err := cl.Graphql.GraphqlPost(graphql.NewGraphqlPostParams().WithContext(ctx).WithBody(&models.GraphQLQuery{Query: q}), nil)
	if err != nil {
		return 0, err
	}
	if len(resp.Payload.Errors) > 0 {
		return 0, fmt.Errorf("%s", resp.Payload.Errors[0].Message)
	}
	raw, err := json.Marshal(resp.Payload.Data["Aggregate"])
	if err != nil {
		return 0, err
	}
	var out map[string][]struct {
		Meta struct {
			Count int `json:"count"`
		} `json:"meta"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || len(out[class]) != 1 {
		return 0, fmt.Errorf("unexpected result %s: %w", raw, err)
	}
	return out[class][0].Meta.Count, nil
}
