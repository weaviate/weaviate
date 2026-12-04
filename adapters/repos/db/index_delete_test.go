//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_| \__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package db

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
	"github.com/weaviate/weaviate/usecases/sharding/remote"
)

type countingReplicationClient struct {
	FakeReplicationClient
	deleteCalls atomic.Int32
}

func (c *countingReplicationClient) DeleteObject(ctx context.Context, host, index, shard, requestID string,
	id strfmt.UUID, deletionTime time.Time, schemaVersion uint64,
) (replica.SimpleResponse, error) {
	c.deleteCalls.Add(1)
	return replica.SimpleResponse{}, nil
}

type remoteDeleteClient struct {
	FakeRemoteClient
	exists      atomic.Bool
	existsCalls atomic.Int32
	deleteCalls atomic.Int32
}

func (c *remoteDeleteClient) Exists(ctx context.Context, hostName, indexName,
	shardName string, id strfmt.UUID, schemaVersion uint64,
) (bool, error) {
	c.existsCalls.Add(1)
	return c.exists.Load(), nil
}

func (c *remoteDeleteClient) DeleteObject(ctx context.Context, hostName, indexName,
	shardName string, id strfmt.UUID, deletionTime time.Time, schemaVersion uint64,
) error {
	c.deleteCalls.Add(1)
	return nil
}

func TestIndexDeleteObjectSingleReplica(t *testing.T) {
	className := "DeleteSingleReplica"
	idx, shard := refCountTestIndex(t, className)

	missingID := strfmt.UUID(uuid.NewString())
	err := idx.deleteObject(t.Context(), missingID, time.Now(), nil, "", 0)
	require.ErrorAs(t, err, &objects.ErrNotFound{})

	obj := testObject(className)
	require.NoError(t, shard.PutObject(t.Context(), obj))
	require.NoError(t, idx.deleteObject(t.Context(), obj.ID(), time.Now(), nil, "", 0))

	exists, err := shard.Exists(t.Context(), obj.ID())
	require.NoError(t, err)
	require.False(t, exists)
}

func TestIndexDeleteObjectOverReplicatedRF1UsesReplicatedPath(t *testing.T) {
	className := "DeleteOverReplicatedRF1"
	idx, shard := refCountTestIndex(t, className)
	shardName := shard.name
	replicas := []types.Replica{
		{NodeName: "node1", ShardName: shardName, HostAddr: "127.0.0.1"},
		{NodeName: "node2", ShardName: shardName, HostAddr: "127.0.0.2"},
	}
	replicaSet := types.WriteReplicaSet{Replicas: replicas}

	router := types.NewMockRouter(t)
	router.EXPECT().GetWriteReplicasLocation(className, mock.Anything, shardName).
		Return(replicaSet, nil).Maybe()
	router.EXPECT().BuildRoutingPlanOptions(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(tenant, shard string, cl types.ConsistencyLevel, direct string) types.RoutingPlanBuildOptions {
			return types.RoutingPlanBuildOptions{Shard: shard, Tenant: tenant, ConsistencyLevel: cl}
		}).Maybe()
	router.EXPECT().BuildWriteRoutingPlan(mock.Anything).
		Return(types.WriteRoutingPlan{
			Shard:               shardName,
			ReplicaSet:          replicaSet,
			IntConsistencyLevel: 1,
		}, nil).Maybe()

	client := &countingReplicationClient{}
	replicator, err := replica.NewReplicator(
		className,
		router,
		cluster.NewMockNodeResolver(t),
		"node1",
		func() string { return models.ReplicationConfigDeletionStrategyNoAutomatedResolution },
		client,
		nil,
		nil,
		idx.logger,
	)
	require.NoError(t, err)
	idx.router = router
	idx.replicator = replicator

	missingID := strfmt.UUID(uuid.NewString())
	err = idx.deleteObject(t.Context(), missingID, time.Now(), nil, "", 0)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return client.deleteCalls.Load() == 2
	}, time.Second, time.Millisecond, "the write must be sent to both write replicas through the replicator")

	exists, err := shard.Exists(t.Context(), missingID)
	require.NoError(t, err)
	require.False(t, exists, "the replicated path must not use the local single-replica delete")
}

func TestIndexDeleteObjectSingleReplicaRemote(t *testing.T) {
	className := "DeleteSingleReplicaRemote"
	idx, shard := refCountTestIndex(t, className)
	forwardToRemote(t, idx, className, shard.name)

	client := &remoteDeleteClient{}
	nodeResolver := cluster.NewMockNodeResolver(t)
	nodeResolver.EXPECT().NodeHostname(mock.Anything).Return("127.0.0.1", true).Maybe()
	idx.remote = remote.NewIndex(className, idx.getSchema, nil, nodeResolver, client)

	missingID := strfmt.UUID(uuid.NewString())
	err := idx.deleteObject(t.Context(), missingID, time.Now(), nil, "", 0)
	require.ErrorAs(t, err, &objects.ErrNotFound{})
	require.Equal(t, int32(1), client.existsCalls.Load())
	require.Zero(t, client.deleteCalls.Load())

	client.exists.Store(true)
	require.NoError(t, idx.deleteObject(t.Context(), missingID, time.Now(), nil, "", 0))
	require.Equal(t, int32(2), client.existsCalls.Load())
	require.Equal(t, int32(1), client.deleteCalls.Load())
}
