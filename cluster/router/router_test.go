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

package router_test

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/models"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/router"
	"github.com/weaviate/weaviate/cluster/router/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"

	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
	"github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
	"github.com/weaviate/weaviate/usecases/sharding/config"
)

func createShardingStateWithShards(shards []string) *sharding.State {
	state := &sharding.State{
		Physical: make(map[string]sharding.Physical),
		Config:   config.Config{},
	}

	for _, shard := range shards {
		state.Physical[shard] = sharding.Physical{
			Name:           shard,
			BelongsToNodes: []string{"node1", "node2"},
			OwnsPercentage: 1.0 / float64(len(shards)),
		}
	}

	return state
}

func TestSingleTenantRouter_GetReadWriteReplicasLocation_NoShards(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")

	emptyState := createShardingStateWithShards([]string{})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(emptyState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, emptyState)
	}).Maybe()

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "", "")

	require.NoError(t, err, "unexpected error while getting read/write replica locations")
	require.Empty(t, rs.Replicas, "read replica locations should be empty")
	require.Empty(t, ws.Replicas, "write replica locations should be empty")
}

func TestSingleTenantRouter_GetReadWriteReplicasLocation_OneShard(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2", "node3")

	state := createShardingStateWithShards([]string{"shard1"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1", "node2"}, nil)

	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "shard1", []string{"node1", "node2"}).
		Return([]string{"node1", "node2"})
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "shard1", []string{"node1", "node2"}).
		Return([]string{"node1"})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "", "")

	expectedReadReplicas := types.ReadReplicaSet{
		Replicas: []types.Replica{
			{
				NodeName:  "node1",
				ShardName: "shard1",
				HostAddr:  "node1",
			},
			{
				NodeName:  "node2",
				ShardName: "shard1",
				HostAddr:  "node2",
			},
		},
	}

	expectedWriteReplicas := types.WriteReplicaSet{
		Replicas: []types.Replica{
			{
				NodeName:  "node1",
				ShardName: "shard1",
				HostAddr:  "node1",
			},
		},
	}

	require.NoError(t, err, "unexpected error while getting read/write replica locations")
	require.Equal(t, expectedReadReplicas, rs)
	require.Equal(t, expectedWriteReplicas, ws)
}

func TestSingleTenantRouter_GetReadWriteReplicasLocation_MultipleShards(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2", "node3")

	state := createShardingStateWithShards([]string{"shard1", "shard2", "shard3"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1", "node2"}, nil)
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard2").Return([]string{"node2", "node3"}, nil)
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard3").Return([]string{"node3", "node1"}, nil)

	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "shard1", []string{"node1", "node2"}).
		Return([]string{"node1", "node2"})
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "shard1", []string{"node1", "node2"}).
		Return([]string{"node1"})
	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "shard2", []string{"node2", "node3"}).
		Return([]string{"node2", "node3"})
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "shard2", []string{"node2", "node3"}).
		Return([]string{"node2"})
	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "shard3", []string{"node3", "node1"}).
		Return([]string{"node3", "node1"})
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "shard3", []string{"node3", "node1"}).
		Return([]string{"node3"})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "", "")

	expectedReadReplicas := []types.Replica{
		{NodeName: "node1", ShardName: "shard1", HostAddr: "node1"},
		{NodeName: "node2", ShardName: "shard1", HostAddr: "node2"},
		{NodeName: "node2", ShardName: "shard2", HostAddr: "node2"},
		{NodeName: "node3", ShardName: "shard2", HostAddr: "node3"},
		{NodeName: "node3", ShardName: "shard3", HostAddr: "node3"},
		{NodeName: "node1", ShardName: "shard3", HostAddr: "node1"},
	}

	expectedWriteReplicas := []types.Replica{
		{NodeName: "node1", ShardName: "shard1", HostAddr: "node1"},
		{NodeName: "node2", ShardName: "shard2", HostAddr: "node2"},
		{NodeName: "node3", ShardName: "shard3", HostAddr: "node3"},
	}

	require.NoError(t, err, "unexpected error while getting read/write replica locations")
	require.ElementsMatch(t, expectedReadReplicas, rs.Replicas)
	require.ElementsMatch(t, expectedWriteReplicas, ws.Replicas)
}

func TestSingleTenantRouter_GetWriteReplicasLocation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")

	state := createShardingStateWithShards([]string{"shard1"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1", "node2"}, nil)

	mockReplicationFSM.EXPECT().
		FilterOneShardReplicasWrite("TestClass", "shard1", []string{"node1", "node2"}).
		Return([]string{"node1"})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	ws, err := r.GetWriteReplicasLocation("TestClass", "", "")
	require.NoError(t, err, "unexpected error while getting write replicas")

	expectedWriteReplicas := []types.Replica{
		{NodeName: "node1", ShardName: "shard1", HostAddr: "node1"},
	}

	require.ElementsMatch(t, expectedWriteReplicas, ws.Replicas)
}

func TestSingleTenantRouter_GetReadReplicasLocation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")

	state := createShardingStateWithShards([]string{"shard1"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1", "node2"}, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "shard1", []string{"node1", "node2"}).
		Return([]string{"node1", "node2"})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	readReplicas, err := r.GetReadReplicasLocation("TestClass", "", "")
	expectedReadReplicas := []types.Replica{
		{NodeName: "node1", ShardName: "shard1", HostAddr: "node1"},
		{NodeName: "node2", ShardName: "shard1", HostAddr: "node2"},
	}

	require.NoError(t, err)
	require.ElementsMatch(t, expectedReadReplicas, readReplicas.Replicas)
}

func TestSingleTenantRouter_ErrorInMiddleOfShardProcessing(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	state := createShardingStateWithShards([]string{"shard1", "shard2", "shard3"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()

	// First shard success
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1"}, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "shard1", []string{"node1"}).
		Return([]string{"node1"})
	// Second shard failure
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard2").Return([]string{}, errors.New("shard2 error"))

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "", "")

	require.Error(t, err)
	require.Contains(t, err.Error(), "shard2 error")
	require.Empty(t, rs.Replicas)
	require.Empty(t, ws.Replicas)
}

func TestMultiTenantRouter_GetReadWriteReplicasLocation_Success(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	mockSchemaReader.EXPECT().
		ShardReplicas("TestClass", "luke").
		Return([]string{"node1"}, nil)

	tenantStatus := map[string]string{
		"luke": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().
		OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
		Return(tenantStatus, nil)

	mockReplicationFSM.EXPECT().
		FilterOneShardReplicasRead("TestClass", "luke", []string{"node1"}).
		Return([]string{"node1", "node2"})

	mockReplicationFSM.EXPECT().
		FilterOneShardReplicasWrite("TestClass", "luke", []string{"node1"}).
		Return([]string{"node1"})

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "luke", "")

	expectedReadReplicas := []types.Replica{
		{NodeName: "node1", ShardName: "luke", HostAddr: "node1"},
		{NodeName: "node2", ShardName: "luke", HostAddr: "node2"},
	}
	expectedWriteReplicas := []types.Replica{
		{NodeName: "node1", ShardName: "luke", HostAddr: "node1"},
	}

	require.NoError(t, err)
	require.ElementsMatch(t, expectedReadReplicas, rs.Replicas)
	require.ElementsMatch(t, expectedWriteReplicas, ws.Replicas)
}

func TestMultiTenantRouter_GetReadWriteReplicasLocation_TenantNotFound(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	tenantStatus := map[string]string{}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
		Return(tenantStatus, errors.New("tenant not found: \"luke\""))

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "luke", "")

	require.Error(t, err)
	require.Contains(t, err.Error(), "tenant not found: \"luke\"")
	require.Empty(t, rs.Replicas)
	require.Empty(t, ws.Replicas)
}

func TestMultiTenantRouter_GetReadWriteReplicasLocation_TenantNotActive(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	tenantStatus := map[string]string{
		"luke": models.TenantActivityStatusCOLD,
	}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
		Return(tenantStatus, nil)

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "luke", "")

	require.Error(t, err)
	require.Contains(t, err.Error(), "tenant not active: 'luke'")
	require.Empty(t, rs.Replicas)
	require.Empty(t, ws.Replicas)
}

func TestMultiTenantRouter_GetReadWriteReplicasLocation_NonTenantRequestForMultiTenant(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	metadataReader := local.NewMockSchemaReader(t)

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		metadataReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "", "")

	require.Error(t, err)
	require.Contains(t, err.Error(), "class TestClass has multi-tenancy enabled, but request was without tenant")
	require.Empty(t, rs.Replicas)
	require.Empty(t, ws.Replicas)
}

func TestMultiTenantRouter_GetWriteReplicasLocation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "luke").Return([]string{"node1"}, nil)

	tenantStatus := map[string]string{
		"luke": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().
		OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
		Return(tenantStatus, nil)
	mockReplicationFSM.EXPECT().
		FilterOneShardReplicasWrite("TestClass", "luke", []string{"node1"}).
		Return([]string{"node1"})

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	ws, err := r.GetWriteReplicasLocation("TestClass", "luke", "")
	require.NoError(t, err)

	expectedWriteReplicas := []types.Replica{
		{NodeName: "node1", ShardName: "luke", HostAddr: "node1"},
	}

	require.Equal(t, expectedWriteReplicas, ws.Replicas)
}

func TestMultiTenantRouter_GetReadReplicasLocation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "luke").Return([]string{"node1"}, nil)
	tenantStatus := map[string]string{
		"luke": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().
		OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
		Return(tenantStatus, nil)
	mockReplicationFSM.EXPECT().
		FilterOneShardReplicasRead("TestClass", "luke", []string{"node1"}).
		Return([]string{"node1"})

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	readReplicas, err := r.GetReadReplicasLocation("TestClass", "luke", "")
	require.NoError(t, err)

	expected := []types.Replica{
		{NodeName: "node1", ShardName: "luke", HostAddr: "node1"},
	}
	require.Equal(t, expected, readReplicas.Replicas)
}

func TestMultiTenantRouter_TenantStatusChangeDuringOperation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")
	mockSchemaReader := local.NewMockSchemaReader(t)

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "luke").Return([]string{"node1"}, nil)
	tenantStatusFirst := map[string]string{
		"luke": models.TenantActivityStatusHOT,
	}
	tenantStatusSecond := map[string]string{
		"luke": models.TenantActivityStatusFREEZING,
	}

	mockSchemaGetter.EXPECT().
		OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
		Return(tenantStatusFirst, nil).Once() // first tenant read replicas
	mockSchemaGetter.EXPECT().
		OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
		Return(tenantStatusFirst, nil).Once() // first tenant write replicas
	mockSchemaGetter.EXPECT().
		OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
		Return(tenantStatusSecond, nil).Once() // second tenant read replica (error)

	mockReplicationFSM.EXPECT().
		FilterOneShardReplicasRead("TestClass", "luke", []string{"node1"}).
		Return([]string{"node1"}).Once()
	mockReplicationFSM.EXPECT().
		FilterOneShardReplicasWrite("TestClass", "luke", []string{"node1"}).
		Return([]string{"node1"}).Once()

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "luke", "")
	require.NoError(t, err)

	expected := []types.Replica{
		{NodeName: "node1", ShardName: "luke", HostAddr: "node1"},
	}
	require.Equal(t, expected, rs.Replicas)
	require.Equal(t, expected, ws.Replicas)

	rs, ws, err = r.GetReadWriteReplicasLocation("TestClass", "luke", "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "tenant not active: 'luke'")
	require.Empty(t, rs.Replicas)
	require.Empty(t, ws.Replicas)
}

func TestMultiTenantRouter_VariousTenantStatuses(t *testing.T) {
	statusTests := []struct {
		status    string
		shouldErr bool
		errMsg    string
	}{
		{models.TenantActivityStatusHOT, false, ""},
		{models.TenantActivityStatusCOLD, true, "tenant not active"},
		{models.TenantActivityStatusFROZEN, true, "tenant not active"},
		{models.TenantActivityStatusFREEZING, true, "tenant not active"},
		{"UNKNOWN_STATUS", true, "tenant not active"},
	}

	for _, test := range statusTests {
		t.Run("status_"+test.status, func(t *testing.T) {
			mockSchemaGetter := schema.NewMockTenantActivator(t)
			mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
			mockNodeSelector := mocks.NewMockNodeSelector("node1")
			mockSchemaReader := local.NewMockSchemaReader(t)

			tenantStatus := map[string]string{
				"luke": test.status,
			}
			mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
				Return(tenantStatus, nil)

			var expectedReplicas []types.Replica
			if !test.shouldErr {
				mockSchemaReader.EXPECT().ShardReplicas("TestClass", "luke").Return([]string{"node1"}, nil)
				mockReplicationFSM.EXPECT().
					FilterOneShardReplicasRead("TestClass", "luke", []string{"node1"}).
					Return([]string{"node1"})
				mockReplicationFSM.EXPECT().
					FilterOneShardReplicasWrite("TestClass", "luke", []string{"node1"}).
					Return([]string{"node1"})
				expectedReplicas = []types.Replica{
					{NodeName: "node1", ShardName: "luke", HostAddr: "node1"},
				}
			}

			r := router.NewBuilder(
				"TestClass",
				true,
				mockNodeSelector,
				mockSchemaGetter,
				mockSchemaReader,
				mockReplicationFSM,
			).Build()

			rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "luke", "")

			if test.shouldErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), test.errMsg)
				require.Empty(t, rs.Replicas)
				require.Empty(t, ws.Replicas)
			} else {
				require.NoError(t, err)
				require.Equal(t, expectedReplicas, rs.Replicas)
				require.Equal(t, expectedReplicas, ws.Replicas)
			}
		})
	}
}

func TestSingleTenantRouter_BuildReadRoutingPlan_NoReplicas(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")
	emptyState := createShardingStateWithShards([]string{"shard1"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(emptyState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, emptyState)
	}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{}, nil)
	mockReplicationFSM.EXPECT().
		FilterOneShardReplicasRead("TestClass", "shard1", []string{}).
		Return([]string{})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()
	rs, err := r.GetReadReplicasLocation("TestClass", "", "shard1")

	require.NoError(t, err)
	require.Equal(t, []types.Replica(nil), rs.Replicas)
}

func TestMultiTenantRouter_BuildReadRoutingPlan_NoReplicas(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "luke").Return([]string{}, nil)
	tenantStatus := map[string]string{
		"luke": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().
		OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
		Return(tenantStatus, nil)
	mockReplicationFSM.EXPECT().
		FilterOneShardReplicasRead("TestClass", "luke", []string{}).
		Return([]string{})

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()
	rs, err := r.GetReadReplicasLocation("TestClass", "luke", "")
	require.NoError(t, err)
	require.Empty(t, rs.Replicas, "should have empty replicas when no replicas available")
}

func TestMultiTenantRouter_BuildReadRoutingPlan_Success(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "luke").Return([]string{"node1"}, nil)
	tenantStatus := map[string]string{
		"luke": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
		Return(tenantStatus, nil)

	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "luke", []string{"node1"}).
		Return([]string{"node1"})

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()
	rs, err := r.GetReadReplicasLocation("TestClass", "luke", "")
	require.NoError(t, err)
	require.Equal(t, []types.Replica{{
		NodeName:  "node1",
		ShardName: "luke",
		HostAddr:  "node1",
	}}, rs.Replicas)
}

func TestMultiTenantRouter_BuildRoutingPlan_TenantNotFoundDuringBuild(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	metadataReader := local.NewMockSchemaReader(t)

	tenantStatus := map[string]string{}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "nonexistent", mock.Anything).
		Return(tenantStatus, nil)

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		metadataReader,
		mockReplicationFSM,
	).Build()
	rs, err := r.GetReadReplicasLocation("TestClass", "nonexistent", "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "tenant not found: \"nonexistent\"")
	require.Empty(t, rs.Replicas)
}

func TestRouter_NodeHostname(t *testing.T) {
	tests := []struct {
		name         string
		partitioning bool
	}{
		{"single-tenant", false},
		{"multi-tenant", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockNodeSelector := cluster.NewMockNodeSelector(t)
			mockSchemaGetter := schema.NewMockTenantActivator(t)
			mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
			mockNodeSelector.EXPECT().NodeHostname("node1").Return("host1.example.com", true)
			mockNodeSelector.EXPECT().NodeHostname("node2").Return("", false)

			var mockSchemaReader local.SchemaReader
			if !tt.partitioning {
				mockSchemaReader = local.NewMockSchemaReader(t)
			}

			r := router.NewBuilder(
				"TestClass",
				tt.partitioning,
				mockNodeSelector,
				mockSchemaGetter,
				mockSchemaReader,
				mockReplicationFSM,
			).Build()

			hostname, ok := r.NodeHostname("node1")
			require.True(t, ok)
			require.Equal(t, "host1.example.com", hostname)

			hostname, ok = r.NodeHostname("node2")
			require.False(t, ok)
			require.Empty(t, hostname)
		})
	}
}

func TestRouter_AllHostnames(t *testing.T) {
	tests := []struct {
		name         string
		partitioning bool
	}{
		{"single-tenant", false},
		{"multi-tenant", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2", "node3")
			mockSchemaGetter := schema.NewMockTenantActivator(t)
			mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)

			var mockSchemaReader local.SchemaReader
			if !tt.partitioning {
				mockSchemaReader = local.NewMockSchemaReader(t)
			}

			expectedHostnames := []string{"node1", "node2", "node3"}

			r := router.NewBuilder(
				"TestClass",
				tt.partitioning,
				mockNodeSelector,
				mockSchemaGetter,
				mockSchemaReader,
				mockReplicationFSM,
			).Build()

			hostnames := r.AllHostnames()
			require.Equal(t, expectedHostnames, hostnames)
		})
	}
}

func TestMultiTenantRouter_MultipleTenantsSameCollection(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2", "node3", "node4")
	mockSchemaReader := local.NewMockSchemaReader(t)

	tenants := map[string][]string{
		"alice":   {"node1", "node2"},
		"bob":     {"node2", "node3"},
		"charlie": {"node1", "node3"},
		"diana":   {"node3", "node4"},
	}

	for tenant, replicas := range tenants {
		tenantStatus := map[string]string{tenant: models.TenantActivityStatusHOT}
		mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", tenant, mock.Anything).
			Return(tenantStatus, nil)
		mockSchemaReader.EXPECT().ShardReplicas("TestClass", tenant).Return(replicas, nil)
		mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", tenant, replicas).
			Return(replicas)
		mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", tenant, replicas).
			Return([]string{replicas[0]})
	}

	r := router.NewBuilder("TestClass", true, mockNodeSelector,
		mockSchemaGetter, mockSchemaReader, mockReplicationFSM).Build()

	for tenant, expected := range tenants {
		rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", tenant, "")

		require.NoError(t, err, "unexpected error for tenant %s", tenant)

		require.Equal(t, sorted(expected), sorted(rs.NodeNames()), "read replicas mismatch for tenant %s", tenant)
		require.Equal(t, []string{expected[0]}, ws.NodeNames(), "write replicas mismatch for tenant %s", tenant)
	}
}

// sorted returns a sorted copy of a string slice
func sorted(input []string) []string {
	cp := append([]string(nil), input...)
	sort.Strings(cp)
	return cp
}

func TestMultiTenantRouter_MixedTenantStates(t *testing.T) {
	tenants := map[string]struct {
		status      string
		shouldWork  bool
		description string
	}{
		"active-tenant-1": {models.TenantActivityStatusHOT, true, "router error for active-tenant-1"},
		"active-tenant-2": {models.TenantActivityStatusHOT, true, "router error for active-tenant-2"},
		"cold-tenant":     {models.TenantActivityStatusCOLD, false, "tenant not active"},
		"frozen-tenant":   {models.TenantActivityStatusFROZEN, false, "tenant not active"},
		"freezing-tenant": {models.TenantActivityStatusFREEZING, false, "tenant not active"},
	}

	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2", "node3")
	mockSchemaReader := local.NewMockSchemaReader(t)

	for tenantName, tenantsStatus := range tenants {
		tenantStatus := map[string]string{tenantName: tenantsStatus.status}
		mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", tenantName, mock.Anything).
			Return(tenantStatus, nil)

		if tenantsStatus.shouldWork {
			mockSchemaReader.EXPECT().ShardReplicas("TestClass", tenantName).Return([]string{"node1", "node2"}, nil)
			mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", tenantName, []string{"node1", "node2"}).
				Return([]string{"node1", "node2"})
			mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", tenantName, []string{"node1", "node2"}).
				Return([]string{"node1"})
		}
	}

	r := router.NewBuilder("TestClass", true, mockNodeSelector,
		mockSchemaGetter, mockSchemaReader, mockReplicationFSM).Build()

	for tenantName, tenantsStatus := range tenants {
		t.Run(tenantName, func(t *testing.T) {
			rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", tenantName, "")

			if tenantsStatus.shouldWork {
				require.NoError(t, err, "%s: should work", tenantsStatus.description)
				require.ElementsMatch(t, []string{"node1", "node2"}, rs.NodeNames())
				require.Equal(t, []string{"node1"}, ws.NodeNames())
			} else {
				require.Error(t, err, "%s: should fail", tenantsStatus.description)
				require.Contains(t, err.Error(), "tenant not active", "error should mention tenant not active")
				require.Empty(t, rs.Replicas)
				require.Empty(t, ws.Replicas)
			}
		})
	}
}

func TestMultiTenantRouter_SameTenantDifferentCollections(t *testing.T) {
	collections := []string{"Articles", "Users", "Products"}
	tenantName := "alice"

	for _, collection := range collections {
		t.Run(collection, func(t *testing.T) {
			mockSchemaGetter := schema.NewMockTenantActivator(t)
			mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
			mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2", "node3")
			mockSchemaReader := local.NewMockSchemaReader(t)

			var expectedReplicas []string
			switch collection {
			case "Articles":
				expectedReplicas = []string{"node1", "node2"}
			case "Users":
				expectedReplicas = []string{"node2", "node3"}
			case "Products":
				expectedReplicas = []string{"node1", "node3"}
			}

			tenantStatus := map[string]string{tenantName: models.TenantActivityStatusHOT}
			mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, collection, tenantName, mock.Anything).
				Return(tenantStatus, nil)
			mockSchemaReader.EXPECT().ShardReplicas(collection, tenantName).Return(expectedReplicas, nil)
			mockReplicationFSM.EXPECT().FilterOneShardReplicasRead(collection, tenantName, expectedReplicas).
				Return(expectedReplicas)
			mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite(collection, tenantName, expectedReplicas).
				Return([]string{expectedReplicas[0]})

			r := router.NewBuilder(collection, true, mockNodeSelector,
				mockSchemaGetter, mockSchemaReader, mockReplicationFSM).Build()

			rs, ws, err := r.GetReadWriteReplicasLocation(collection, tenantName, "")

			require.NoError(t, err, "unexpected error for collection %s", collection)
			require.ElementsMatch(t, expectedReplicas, rs.NodeNames(), "read replicas mismatch for collection %s", collection)
			require.Equal(t, []string{expectedReplicas[0]}, ws.NodeNames(), "write replicas mismatch for collection %s", collection)
		})
	}
}

func TestSingleTenantRouter_GetReadWriteReplicasLocation_SpecificRandomShard(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2", "node3", "node4", "node5")

	allShards := []string{"shard1", "shard2", "shard3", "shard4", "shard5"}
	state := createShardingStateWithShards(allShards)
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()
	targetShard := allShards[rand.Intn(len(allShards))]
	shardToNodes := map[string][]string{
		"shard1": {"node1", "node2"},
		"shard2": {"node2", "node3"},
		"shard3": {"node3", "node4"},
		"shard4": {"node4", "node5"},
		"shard5": {"node5", "node1"},
	}

	targetNodes := shardToNodes[targetShard]
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", targetShard).Return(targetNodes, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", targetShard, targetNodes).
		Return(targetNodes)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", targetShard, targetNodes).
		Return([]string{targetNodes[0]})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "", targetShard)

	var expectedReadReplicas []types.Replica

	for _, node := range targetNodes {
		expectedReadReplicas = append(expectedReadReplicas, types.Replica{
			NodeName: node, ShardName: targetShard, HostAddr: node,
		})
	}

	expectedWriteReplicas := []types.Replica{
		{NodeName: targetNodes[0], ShardName: targetShard, HostAddr: targetNodes[0]},
	}

	require.NoError(t, err)
	require.Equal(t, expectedReadReplicas, rs.Replicas)
	require.Equal(t, expectedWriteReplicas, ws.Replicas)
}

func TestSingleTenantRouter_GetReadWriteReplicasLocation_InvalidShard(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")

	state := createShardingStateWithShards([]string{"shard1", "shard2"})
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "", "invalid_shard")

	require.Error(t, err)
	require.Contains(t, err.Error(), "error while trying to find shard: invalid_shard in collection: TestClass")
	require.Empty(t, rs.Replicas)
	require.Empty(t, ws.Replicas)
}

func TestSingleTenantRouter_BroadcastVsTargeted(t *testing.T) {
	allShards := []string{"shard1", "shard2", "shard3", "shard4", "shard5"}
	randomShard := allShards[rand.Intn(len(allShards))]

	testCases := []struct {
		name         string
		shard        string
		expectShards []string
		description  string
	}{
		{
			name:         "broadcast_empty_shard",
			shard:        "",
			expectShards: allShards,
			description:  "empty shard should target all shards",
		},
		{
			name:         "targeted_random_shard",
			shard:        randomShard,
			expectShards: []string{randomShard},
			description:  fmt.Sprintf("specific shard %s should target only that shard", randomShard),
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			mockSchemaGetter := schema.NewMockTenantActivator(t)
			mockSchemaReader := local.NewMockSchemaReader(t)
			mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
			mockNodeSelector := cluster.NewMockNodeSelector(t)

			state := createShardingStateWithShards(allShards)
			mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
			mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
				class := &models.Class{Class: className}
				return readFunc(class, state)
			}).Maybe()

			for _, shard := range testCase.expectShards {
				mockSchemaReader.EXPECT().ShardReplicas("TestClass", shard).Return([]string{"node1"}, nil)
				mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", shard, []string{"node1"}).
					Return([]string{"node1"})
				mockNodeSelector.EXPECT().NodeHostname("node1").Return("host1.example.com", true)
			}

			r := router.NewBuilder(
				"TestClass",
				false,
				mockNodeSelector,
				mockSchemaGetter,
				mockSchemaReader,
				mockReplicationFSM,
			).Build()
			rs, err := r.GetReadReplicasLocation("TestClass", "", testCase.shard)
			require.NoError(t, err, "unexpected error for %s", testCase.description)
			actualShards := rs.Shards()
			require.ElementsMatch(t, testCase.expectShards, actualShards, "shard targeting mismatch for %s", testCase.description)
		})
	}
}

func TestSingleTenantRouter_BuildWriteRoutingPlan_NoWriteReplicas(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := cluster.NewMockNodeSelector(t)

	emptyState := createShardingStateWithShards([]string{"shard1"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(emptyState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, emptyState)
	}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1", "node2", "node3"}, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "shard1", []string{"node1", "node2", "node3"}).
		Return([]string{})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()
	ws, err := r.GetWriteReplicasLocation("TestClass", "", "shard1")
	require.NoError(t, err)
	require.Empty(t, ws.Replicas)
}

func TestSingleTenantRouter_BuildWriteRoutingPlan_MultipleShards(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := cluster.NewMockNodeSelector(t)

	state := createShardingStateWithShards([]string{"shard1", "shard2", "shard3"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1", "node2"}, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "shard1", []string{"node1", "node2"}).
		Return([]string{"node1"})

	for _, node := range []string{"node1", "node2", "node3"} {
		mockNodeSelector.EXPECT().NodeHostname(node).Return(node+".example.com", true).Maybe()
	}

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()
	ws, err := r.GetWriteReplicasLocation("TestClass", "", "shard1")
	require.NoError(t, err)

	// Should contain write replicas from all shards
	expectedWriteReplicas := []types.Replica{
		{NodeName: "node1", ShardName: "shard1", HostAddr: "node1.example.com"},
	}

	require.ElementsMatch(t, expectedWriteReplicas, ws.Replicas)
}

func TestMultiTenantRouter_BuildWriteRoutingPlan_Success(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockSchemaReader := local.NewMockSchemaReader(t)

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "alice").Return([]string{"node1", "node2"}, nil)
	tenantStatus := map[string]string{
		"alice": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "alice", mock.Anything).
		Return(tenantStatus, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "alice", []string{"node1", "node2"}).
		Return([]string{"node1"})
	mockNodeSelector.EXPECT().NodeHostname("node1").Return("host1.example.com", true)

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()
	ws, err := r.GetWriteReplicasLocation("TestClass", "alice", "")
	require.NoError(t, err)
	expectedWriteReplicas := []types.Replica{
		{NodeName: "node1", ShardName: "alice", HostAddr: "host1.example.com"},
	}
	require.Equal(t, expectedWriteReplicas, ws.Replicas)
}

func TestMultiTenantRouter_BuildWriteRoutingPlan_NoWriteReplicas(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "alice").Return([]string{}, nil)
	tenantStatus := map[string]string{
		"alice": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "alice", mock.Anything).
		Return(tenantStatus, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "alice", []string{}).
		Return([]string{})

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()
	ws, err := r.GetWriteReplicasLocation("TestClass", "alice", "")
	require.NoError(t, err)
	require.Empty(t, ws.Replicas)
}

func TestMultiTenantRouter_BuildWriteRoutingPlan_TenantValidation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockSchemaReader := local.NewMockSchemaReader(t)

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()
	ws, err := r.GetWriteReplicasLocation("TestClass", "", "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "class TestClass has multi-tenancy enabled, but request was without tenant")
	require.Empty(t, ws.Replicas)
}

func TestMultiTenantRouter_BuildWriteRoutingPlan_TenantNotActive(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	tenantStatus := map[string]string{
		"alice": models.TenantActivityStatusCOLD,
	}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "alice", mock.Anything).
		Return(tenantStatus, nil)

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()
	ws, err := r.GetWriteReplicasLocation("TestClass", "alice", "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "tenant not active")
	require.Empty(t, ws.Replicas)
}

func TestSingleTenantRouter_BuildWriteRoutingPlan_SpecifiedShard(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := cluster.NewMockNodeSelector(t)

	state := createShardingStateWithShards([]string{"shardA"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shardA").
		Return([]string{"node1", "node2"}, nil)

	mockReplFSM.EXPECT().
		FilterOneShardReplicasWrite("TestClass", "shardA", []string{"node1", "node2"}).
		Return([]string{"node1"})

	mockNodeSelector.EXPECT().NodeHostname("node1").Return("host1", true)
	mockNodeSelector.EXPECT().LocalName().Return("node1")

	r := router.NewBuilder("TestClass", false, mockNodeSelector,
		mockSchemaGetter, mockSchemaReader, mockReplFSM).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:              "",
		Shard:               "shardA",
		ConsistencyLevel:    types.ConsistencyLevelOne,
		DirectCandidateNode: "",
	}

	plan, err := r.BuildWriteRoutingPlan(opts)
	require.NoError(t, err)

	want := []types.Replica{{NodeName: "node1", ShardName: "shardA", HostAddr: "host1"}}
	require.Equal(t, want, plan.ReplicaSet.Replicas)
}

func TestMultiTenantRouter_BuildWriteRoutingPlan_DefaultShard(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := cluster.NewMockNodeSelector(t)

	tenant := "luke"

	mockSchemaGetter.EXPECT().
		OptimisticTenantStatus(mock.Anything, "TestClass", tenant, mock.Anything).
		Return(map[string]string{tenant: models.TenantActivityStatusHOT}, nil)

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", tenant).
		Return([]string{"node1", "node2"}, nil)

	mockReplFSM.EXPECT().
		FilterOneShardReplicasWrite("TestClass", tenant, []string{"node1", "node2"}).
		Return([]string{"node1"})

	mockNodeSelector.EXPECT().NodeHostname("node1").Return("host1", true)
	mockNodeSelector.EXPECT().LocalName().Return("node1")

	r := router.NewBuilder("TestClass", true, mockNodeSelector,
		mockSchemaGetter, mockSchemaReader, mockReplFSM).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:              tenant,
		Shard:               "",
		ConsistencyLevel:    types.ConsistencyLevelOne,
		DirectCandidateNode: "",
	}

	plan, err := r.BuildWriteRoutingPlan(opts)
	require.NoError(t, err)

	want := []types.Replica{{NodeName: "node1", ShardName: tenant, HostAddr: "host1"}}
	require.Equal(t, want, plan.ReplicaSet.Replicas)
}

func TestSingleTenantRouter_BuildWriteRoutingPlan_NoReplicas(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	emptyState := createShardingStateWithShards([]string{"shard1"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(emptyState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, emptyState)
	}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1"}, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "shard1", []string{"node1"}).
		Return([]string{}) // No write replicas

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:           "",
		Shard:            "shard1",
		ConsistencyLevel: types.ConsistencyLevelOne,
	}

	plan, err := r.BuildWriteRoutingPlan(opts)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no write replica found")
	require.Empty(t, plan.ReplicaSet.Replicas)
}

func TestSingleTenantRouter_BuildWriteRoutingPlan_TenantValidation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:           "some-tenant",
		Shard:            "shard1",
		ConsistencyLevel: types.ConsistencyLevelOne,
	}

	plan, err := r.BuildWriteRoutingPlan(opts)
	require.Error(t, err)
	require.ErrorIs(t, err, enterrors.ErrTenantForNonMultiTenantClass)
	require.Contains(t, err.Error(), "class TestClass has multi-tenancy disabled, but request was with tenant")
	require.Empty(t, plan.ReplicaSet.Replicas)
}

func TestSingleTenantRouter_BuildWriteRoutingPlan_ConsistencyLevelValidation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")

	state := createShardingStateWithShards([]string{"shard1"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1", "node2"}, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "shard1", []string{"node1", "node2"}).
		Return([]string{"node1"})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:           "",
		Shard:            "shard1",
		ConsistencyLevel: "INVALID_LEVEL", // Invalid consistency level
	}

	plan, err := r.BuildWriteRoutingPlan(opts)
	require.NoError(t, err)
	require.Equal(t, 1, plan.IntConsistencyLevel)
}

func TestSingleTenantRouter_BuildWriteRoutingPlan_ReplicaOrdering(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2", "node3")

	state := createShardingStateWithShards([]string{"shard1"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1", "node2", "node3"}, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "shard1", []string{"node1", "node2", "node3"}).
		Return([]string{"node1", "node2"})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:              "",
		Shard:               "shard1",
		ConsistencyLevel:    types.ConsistencyLevelOne,
		DirectCandidateNode: "node2", // Should be ordered first
	}

	plan, err := r.BuildWriteRoutingPlan(opts)
	require.NoError(t, err)
	require.Equal(t, "node2", plan.ReplicaSet.Replicas[0].NodeName, "DirectCandidateNode should be first")
}

func TestMultiTenantRouter_BuildWriteRoutingPlan_NoReplicas(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "alice").Return([]string{"node1"}, nil)
	tenantStatus := map[string]string{
		"alice": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "alice", mock.Anything).
		Return(tenantStatus, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "alice", []string{"node1"}).
		Return([]string{}) // No write replicas

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:           "alice",
		Shard:            "",
		ConsistencyLevel: types.ConsistencyLevelOne,
	}

	plan, err := r.BuildWriteRoutingPlan(opts)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no write replica found")
	require.Empty(t, plan.ReplicaSet.Replicas)
}

func TestMultiTenantRouter_BuildWriteRoutingPlan_ConsistencyLevelValidation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "alice").Return([]string{"node1", "node2"}, nil)
	tenantStatus := map[string]string{
		"alice": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "alice", mock.Anything).
		Return(tenantStatus, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "alice", []string{"node1", "node2"}).
		Return([]string{"node1"})

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:           "alice",
		Shard:            "",
		ConsistencyLevel: "INVALID_LEVEL",
	}

	plan, err := r.BuildWriteRoutingPlan(opts)
	require.NoError(t, err)
	require.Equal(t, 1, plan.IntConsistencyLevel)
}

func TestMultiTenantRouter_BuildWriteRoutingPlan_ReplicaOrdering(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2", "node3")
	mockSchemaReader := local.NewMockSchemaReader(t)

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "alice").Return([]string{"node1", "node2", "node3"}, nil)
	tenantStatus := map[string]string{
		"alice": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "alice", mock.Anything).
		Return(tenantStatus, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasWrite("TestClass", "alice", []string{"node1", "node2", "node3"}).
		Return([]string{"node1", "node3"})

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:              "alice",
		Shard:               "",
		ConsistencyLevel:    types.ConsistencyLevelOne,
		DirectCandidateNode: "node3", // Should be ordered first
	}

	plan, err := r.BuildWriteRoutingPlan(opts)
	require.NoError(t, err)
	require.Equal(t, "node3", plan.ReplicaSet.Replicas[0].NodeName, "DirectCandidateNode should be first")
}

func TestMultiTenantRouter_BuildWriteRoutingPlan_TenantNotFound(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	tenantStatus := map[string]string{}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "nonexistent", mock.Anything).
		Return(tenantStatus, errors.New("tenant not found: \"nonexistent\""))

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:           "nonexistent",
		Shard:            "",
		ConsistencyLevel: types.ConsistencyLevelOne,
	}

	plan, err := r.BuildWriteRoutingPlan(opts)
	require.Error(t, err)
	require.Contains(t, err.Error(), "tenant not found: \"nonexistent\"")
	require.Empty(t, plan.ReplicaSet.Replicas)
}

func TestSingleTenantRouter_BuildReadRoutingPlan_TenantValidation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:           "some-tenant", // Single tenant should reject non-empty tenant
		Shard:            "shard1",
		ConsistencyLevel: types.ConsistencyLevelOne,
	}

	plan, err := r.BuildReadRoutingPlan(opts)
	require.Error(t, err)
	require.ErrorIs(t, err, enterrors.ErrTenantForNonMultiTenantClass)
	require.Contains(t, err.Error(), "class TestClass has multi-tenancy disabled, but request was with tenant")
	require.Empty(t, plan.ReplicaSet.Replicas)
}

func TestMultiTenantRouter_BuildReadRoutingPlan_ConsistencyLevelValidation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "alice").Return([]string{"node1", "node2"}, nil)
	tenantStatus := map[string]string{
		"alice": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "alice", mock.Anything).
		Return(tenantStatus, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "alice", []string{"node1", "node2"}).
		Return([]string{"node1", "node2"})

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		AllowTenantActivation: true,
		Tenant:                "alice",
		Shard:                 "",
		ConsistencyLevel:      "INVALID_LEVEL",
	}

	plan, err := r.BuildReadRoutingPlan(opts)
	require.NoError(t, err)
	require.Equal(t, 1, plan.IntConsistencyLevel)
}

func TestMultiTenantRouter_BuildReadRoutingPlan_NoReplicasError(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "alice").Return([]string{}, nil)
	tenantStatus := map[string]string{
		"alice": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "alice", mock.Anything).
		Return(tenantStatus, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "alice", []string{}).
		Return([]string{}) // No read replicas

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		AllowTenantActivation: true,
		Tenant:                "alice",
		Shard:                 "",
		ConsistencyLevel:      types.ConsistencyLevelOne,
	}

	plan, err := r.BuildReadRoutingPlan(opts)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no read replica found")
	require.Empty(t, plan.ReplicaSet.Replicas)
}

func TestSingleTenantRouter_BuildReadRoutingPlan_ConsistencyLevelValidation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")

	state := createShardingStateWithShards([]string{"shard1"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1", "node2"}, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "shard1", []string{"node1", "node2"}).
		Return([]string{"node1", "node2"})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:           "",
		Shard:            "shard1",
		ConsistencyLevel: "INVALID_LEVEL",
	}

	plan, err := r.BuildReadRoutingPlan(opts)
	require.NoError(t, err)
	require.Equal(t, 1, plan.IntConsistencyLevel)
}

func TestSingleTenantRouter_BuildReadRoutingPlan_ReplicaOrdering(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2", "node3")

	state := createShardingStateWithShards([]string{"shard1"})
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, state)
	}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "shard1").Return([]string{"node1", "node2", "node3"}, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "shard1", []string{"node1", "node2", "node3"}).
		Return([]string{"node1", "node2", "node3"})

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:              "",
		Shard:               "shard1",
		ConsistencyLevel:    types.ConsistencyLevelOne,
		DirectCandidateNode: "node3",
	}

	plan, err := r.BuildReadRoutingPlan(opts)
	require.NoError(t, err)
	require.Equal(t, "node3", plan.ReplicaSet.Replicas[0].NodeName, "DirectCandidateNode should be first")
}

func TestMultiTenantRouter_BuildReadRoutingPlan_ReplicaOrdering(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2", "node3")
	mockSchemaReader := local.NewMockSchemaReader(t)

	mockSchemaReader.EXPECT().ShardReplicas("TestClass", "alice").Return([]string{"node1", "node2", "node3"}, nil)
	tenantStatus := map[string]string{
		"alice": models.TenantActivityStatusHOT,
	}
	mockSchemaGetter.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "alice", mock.Anything).
		Return(tenantStatus, nil)
	mockReplicationFSM.EXPECT().FilterOneShardReplicasRead("TestClass", "alice", []string{"node1", "node2", "node3"}).
		Return([]string{"node1", "node2", "node3"})

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		AllowTenantActivation: true,
		Tenant:                "alice",
		Shard:                 "",
		ConsistencyLevel:      types.ConsistencyLevelOne,
		DirectCandidateNode:   "node2",
	}

	plan, err := r.BuildReadRoutingPlan(opts)
	require.NoError(t, err)
	require.Equal(t, "node2", plan.ReplicaSet.Replicas[0].NodeName, "DirectCandidateNode should be first")
}

func TestMultiTenantRouter_BuildReadRoutingPlan_TenantValidation(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := types.RoutingPlanBuildOptions{
		Tenant:           "", // Empty tenant should fail for multi-tenant
		Shard:            "",
		ConsistencyLevel: types.ConsistencyLevelOne,
	}

	plan, err := r.BuildReadRoutingPlan(opts)
	require.Error(t, err)
	require.Contains(t, err.Error(), "class TestClass has multi-tenancy enabled, but request was without tenant")
	require.Empty(t, plan.ReplicaSet.Replicas)
}

func TestSingleTenantRouter_BuildRoutingPlanOptions(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := r.BuildRoutingPlanOptions("ignored-tenant", "shard1", types.ConsistencyLevelQuorum, "node2")

	expected := types.RoutingPlanBuildOptions{
		Shard:               "shard1",
		Tenant:              "",
		ConsistencyLevel:    types.ConsistencyLevelQuorum,
		DirectCandidateNode: "node2",
	}

	require.Equal(t, expected, opts)
}

func TestMultiTenantRouter_BuildRoutingPlanOptions(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := r.BuildRoutingPlanOptions("alice", "shard1", types.ConsistencyLevelAll, "node3")

	expected := types.RoutingPlanBuildOptions{
		Shard:               "shard1",
		Tenant:              "alice",
		ConsistencyLevel:    types.ConsistencyLevelAll,
		DirectCandidateNode: "node3",
	}

	require.Equal(t, expected, opts)
}

func TestSingleTenantRouter_BuildRoutingPlanOptions_EmptyInputs(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	r := router.NewBuilder(
		"TestClass",
		false,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := r.BuildRoutingPlanOptions("", "", types.ConsistencyLevelOne, "")

	expected := types.RoutingPlanBuildOptions{
		Shard:               "",
		Tenant:              "",
		ConsistencyLevel:    types.ConsistencyLevelOne,
		DirectCandidateNode: "",
	}

	require.Equal(t, expected, opts)
}

func TestMultiTenantRouter_BuildRoutingPlanOptions_EmptyInputs(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	opts := r.BuildRoutingPlanOptions("", "", types.ConsistencyLevelOne, "")

	expected := types.RoutingPlanBuildOptions{
		Shard:               "",
		Tenant:              "",
		ConsistencyLevel:    types.ConsistencyLevelOne,
		DirectCandidateNode: "",
	}

	require.Equal(t, expected, opts)
}

func TestMultiTenantRouter_GetReadWriteReplicasLocation_ShardMismatch(t *testing.T) {
	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1", "node2")
	mockSchemaReader := local.NewMockSchemaReader(t)

	r := router.NewBuilder(
		"TestClass",
		true,
		mockNodeSelector,
		mockSchemaGetter,
		mockSchemaReader,
		mockReplicationFSM,
	).Build()

	rs, ws, err := r.GetReadWriteReplicasLocation("TestClass", "alice", "bob")

	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid tenant shard")
	require.Empty(t, rs.Replicas)
	require.Empty(t, ws.Replicas)
}

// shardNodes is one shard's replica nodes as the schema holds them, and the subset the
// replication FSM leaves after filtering that shard for reads. A shard ends up with no
// read replica either because the FSM filters them all out or because the node selector
// resolves no hostname for the ones left, and the two are independent.
type shardNodes struct {
	inSchema []string
	readable []string
}

// TestSingleTenantRouter_BuildReadRoutingPlan_ShardCoverage pins that a read plan fails
// rather than silently omitting a shard that has no read replica.
func TestSingleTenantRouter_BuildReadRoutingPlan_ShardCoverage(t *testing.T) {
	const collection = "TestClass"

	// Only node1 and node2 resolve to a hostname, so a replica on node9 is unresolvable.
	resolvableNodes := []string{"node1", "node2"}

	for _, tt := range []struct {
		name string
		// shards is the collection's shard list; targetShard is what the caller asks
		// for, empty meaning all of them. nodesByShard holds a stub per shard the
		// plan build is expected to visit.
		shards                []string
		targetShard           string
		nodesByShard          map[string]shardNodes
		skipReachabilityCheck bool
		wantShards            []string
		wantErr               string
	}{
		{
			name:   "every shard has a read replica",
			shards: []string{"shard1", "shard2"},
			nodesByShard: map[string]shardNodes{
				"shard1": {inSchema: []string{"node1"}, readable: []string{"node1"}},
				"shard2": {inSchema: []string{"node1"}, readable: []string{"node1"}},
			},
			wantShards: []string{"shard1", "shard2"},
		},
		{
			name:   "one of several shards has every replica filtered out of reads",
			shards: []string{"shard1", "shard2", "shard3"},
			nodesByShard: map[string]shardNodes{
				"shard1": {inSchema: []string{"node1"}, readable: []string{"node1"}},
				"shard2": {inSchema: []string{"node1"}, readable: []string{}},
				"shard3": {inSchema: []string{"node1"}, readable: []string{"node1"}},
			},
			wantErr: `no read replica found for shards ["shard2"]`,
		},
		{
			// An unresolvable node is unreachable, which the consistency check reports.
			name:   "a shard's only read replica sits on a node that resolves to no hostname",
			shards: []string{"shard1", "shard2"},
			nodesByShard: map[string]shardNodes{
				"shard1": {inSchema: []string{"node1"}, readable: []string{"node1"}},
				"shard2": {inSchema: []string{"node9"}, readable: []string{"node9"}},
			},
			wantErr: `shard "shard2": 0 of 1 replicas reachable`,
		},
		{
			name:   "a shard with no reachable replica still fails when the reachability check is skipped",
			shards: []string{"shard1", "shard2"},
			nodesByShard: map[string]shardNodes{
				"shard1": {inSchema: []string{"node1"}, readable: []string{"node1"}},
				"shard2": {inSchema: []string{"node9"}, readable: []string{"node9"}},
			},
			skipReachabilityCheck: true,
			wantErr:               `no read replica found for shards ["shard2"]`,
		},
		{
			name:   "a shard keeps its resolvable read replica when another resolves to no hostname",
			shards: []string{"shard1", "shard2"},
			nodesByShard: map[string]shardNodes{
				"shard1": {inSchema: []string{"node1", "node9"}, readable: []string{"node1", "node9"}},
				"shard2": {inSchema: []string{"node1"}, readable: []string{"node1"}},
			},
			wantShards: []string{"shard1", "shard2"},
		},
		{
			name:        "the targeted shard has no read replica",
			shards:      []string{"shard1", "shard2"},
			targetShard: "shard2",
			nodesByShard: map[string]shardNodes{
				"shard2": {inSchema: []string{"node1"}, readable: []string{}},
			},
			wantErr: `no read replica found for shards ["shard2"]`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mockSchemaGetter := schema.NewMockTenantActivator(t)
			mockSchemaReader := local.NewMockSchemaReader(t)
			mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
			mockNodeSelector := mocks.NewMockNodeSelector(resolvableNodes...)

			state := createShardingStateWithShards(tt.shards)
			mockSchemaReader.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
			mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
				return readFunc(&models.Class{Class: className}, state)
			}).Maybe()

			for shard, nodes := range tt.nodesByShard {
				mockSchemaReader.EXPECT().ShardReplicas(collection, shard).Return(nodes.inSchema, nil)
				mockReplicationFSM.EXPECT().FilterOneShardReplicasRead(collection, shard, nodes.inSchema).
					Return(nodes.readable)
			}

			r := router.NewBuilder(collection, false, mockNodeSelector, mockSchemaGetter,
				mockSchemaReader, mockReplicationFSM).Build()

			plan, err := r.BuildReadRoutingPlan(types.RoutingPlanBuildOptions{
				Tenant:                "",
				Shard:                 tt.targetShard,
				ConsistencyLevel:      types.ConsistencyLevelOne,
				SkipReachabilityCheck: tt.skipReachabilityCheck,
			})

			if tt.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)
				require.Empty(t, plan.ReplicaSet.Replicas)
				return
			}

			require.NoError(t, err)
			require.ElementsMatch(t, tt.wantShards, plan.Shards())
		})
	}
}

// TestMultiTenantRouter_BuildReadRoutingPlan_TenantActivation pins who may activate a tenant
// as a side effect of asking where its shard lives.
//
// Resolving replicas requires a tenant status check, which under auto tenant activation turns
// a COLD tenant HOT via a RAFT write. Right for an external request, wrong for internal work:
// async replication must not revive a tenant an operator deactivated. So the router must
// forward the caller's AllowTenantActivation to the lookup, unchanged.
func TestMultiTenantRouter_BuildReadRoutingPlan_TenantActivation(t *testing.T) {
	const (
		collection = "TestClass"
		tenant     = "luke"
	)

	for _, tt := range []struct {
		name string
		// allowTenantActivation is what the caller declares: true for external request paths,
		// false (the zero value) for internal ones such as async replication.
		allowTenantActivation bool
	}{
		{
			name:                  "external request may activate the tenant",
			allowTenantActivation: true,
		},
		{
			name:                  "internal caller must not activate the tenant",
			allowTenantActivation: false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mockSchemaGetter := schema.NewMockTenantActivator(t)
			mockSchemaReader := local.NewMockSchemaReader(t)
			mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
			mockNodeSelector := mocks.NewMockNodeSelector("node1")

			// Expecting the exact bool is the assertion: forwarding the wrong one fails here.
			status := map[string]string{tenant: models.TenantActivityStatusHOT}
			mockSchemaGetter.EXPECT().
				OptimisticTenantStatus(mock.Anything, collection, tenant, tt.allowTenantActivation).
				Return(status, nil).Once()

			mockSchemaReader.EXPECT().ShardReplicas(collection, tenant).Return([]string{"node1"}, nil)
			mockReplicationFSM.EXPECT().
				FilterOneShardReplicasRead(collection, tenant, []string{"node1"}).
				Return([]string{"node1"})

			r := router.NewBuilder(
				collection,
				true,
				mockNodeSelector,
				mockSchemaGetter,
				mockSchemaReader,
				mockReplicationFSM,
			).Build()

			plan, err := r.BuildReadRoutingPlan(types.RoutingPlanBuildOptions{
				Tenant:                tenant,
				ConsistencyLevel:      types.ConsistencyLevelOne,
				AllowTenantActivation: tt.allowTenantActivation,
			})
			require.NoError(t, err)
			require.Equal(t, []types.Replica{
				{NodeName: "node1", ShardName: tenant, HostAddr: "node1"},
			}, plan.ReplicaSet.Replicas)
		})
	}
}

// TestMultiTenantRouter_RoutingPlanOptions_DoNotActivateByDefault pins the safe default:
// AllowTenantActivation is opt-in, so a caller who says nothing does not activate. A forgotten
// flag then merely fails to route an inactive tenant instead of silently reviving one.
func TestMultiTenantRouter_RoutingPlanOptions_DoNotActivateByDefault(t *testing.T) {
	const (
		collection = "TestClass"
		tenant     = "luke"
	)

	mockSchemaGetter := schema.NewMockTenantActivator(t)
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockReplicationFSM := replicationTypes.NewMockReplicationFSMReader(t)
	mockNodeSelector := mocks.NewMockNodeSelector("node1")

	// The lookup must be told not to activate; activating on options that never opted in fails.
	mockSchemaGetter.EXPECT().
		OptimisticTenantStatus(mock.Anything, collection, tenant, false).
		Return(map[string]string{tenant: models.TenantActivityStatusHOT}, nil).Once()
	mockSchemaReader.EXPECT().ShardReplicas(collection, tenant).Return([]string{"node1"}, nil)
	mockReplicationFSM.EXPECT().
		FilterOneShardReplicasRead(collection, tenant, []string{"node1"}).
		Return([]string{"node1"})

	r := router.NewBuilder(
		collection, true, mockNodeSelector, mockSchemaGetter, mockSchemaReader, mockReplicationFSM,
	).Build()

	// Options built the way the async-replication paths build them: no opt-in.
	options := r.BuildRoutingPlanOptions(tenant, tenant, types.ConsistencyLevelOne, "")
	require.False(t, options.AllowTenantActivation,
		"BuildRoutingPlanOptions must not opt into tenant activation on the caller's behalf")

	_, err := r.BuildReadRoutingPlan(options)
	require.NoError(t, err)
}

func TestRouter_BuildReadRoutingPlan_LocalOnly(t *testing.T) {
	expected := []types.Replica{{NodeName: "node1", ShardName: "luke", HostAddr: "node1"}}

	tests := []struct {
		name         string
		partitioning bool
		localOnly    bool
		setup        func(sg *schema.MockTenantActivator, sr *local.MockSchemaReader, fsm *replicationTypes.MockReplicationFSMReader)
	}{
		{
			// Regression: LocalOnly must resolve replicas without OptimisticTenantStatus,
			// so no leader read and no implicit tenant activation. No expectation on the
			// getter ⇒ mockery fails if the tenant-status path is taken.
			name:         "multi_tenant_local_only_skips_tenant_status",
			partitioning: true,
			localOnly:    true,
			setup: func(sg *schema.MockTenantActivator, sr *local.MockSchemaReader, fsm *replicationTypes.MockReplicationFSMReader) {
				sr.EXPECT().ShardReplicas("TestClass", "luke").Return([]string{"node1"}, nil)
				fsm.EXPECT().FilterOneShardReplicasRead("TestClass", "luke", []string{"node1"}).Return([]string{"node1"})
			},
		},
		{
			name:         "multi_tenant_default_uses_tenant_status",
			partitioning: true,
			localOnly:    false,
			setup: func(sg *schema.MockTenantActivator, sr *local.MockSchemaReader, fsm *replicationTypes.MockReplicationFSMReader) {
				sg.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", "luke", mock.Anything).
					Return(map[string]string{"luke": models.TenantActivityStatusHOT}, nil)
				sr.EXPECT().ShardReplicas("TestClass", "luke").Return([]string{"node1"}, nil)
				fsm.EXPECT().FilterOneShardReplicasRead("TestClass", "luke", []string{"node1"}).Return([]string{"node1"})
			},
		},
		{
			name:         "single_tenant_local_only_noop",
			partitioning: false,
			localOnly:    true,
			setup: func(sg *schema.MockTenantActivator, sr *local.MockSchemaReader, fsm *replicationTypes.MockReplicationFSMReader) {
				state := createShardingStateWithShards([]string{"luke"})
				sr.EXPECT().Shards(mock.Anything).Return(state.AllPhysicalShards(), nil).Maybe()
				sr.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
					return readFunc(&models.Class{Class: className}, state)
				}).Maybe()
				sr.EXPECT().ShardReplicas("TestClass", "luke").Return([]string{"node1"}, nil)
				fsm.EXPECT().FilterOneShardReplicasRead("TestClass", "luke", []string{"node1"}).Return([]string{"node1"})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sg := schema.NewMockTenantActivator(t)
			sr := local.NewMockSchemaReader(t)
			fsm := replicationTypes.NewMockReplicationFSMReader(t)
			ns := mocks.NewMockNodeSelector("node1", "node2")
			tt.setup(sg, sr, fsm)

			r := router.NewBuilder("TestClass", tt.partitioning, ns, sg, sr, fsm).Build()

			opts := r.BuildRoutingPlanOptions("luke", "luke", types.ConsistencyLevelOne, "")
			opts.LocalOnly = tt.localOnly
			plan, err := r.BuildReadRoutingPlan(opts)
			require.NoError(t, err)
			require.Equal(t, expected, plan.ReplicaSet.Replicas)
		})
	}
}

func TestRouter_BuildRoutingPlan_ReachabilityCheck(t *testing.T) {
	const (
		readPlan  = "read"
		writePlan = "write"
	)
	threeNodes := []string{"node1", "node2", "node3"}

	tests := []struct {
		name           string
		schemaReplicas []string // returned by ShardReplicas
		fsmReplicas    []string // returned by the FSM read and write filters
		reachable      []string // nodes known to the node selector
		level          types.ConsistencyLevel
		skip           bool     // RoutingPlanBuildOptions.SkipReachabilityCheck
		plans          []string // plan kinds to build; nil means read and write
		want           int
		wantErr        string // substring of the rejection; empty means no error
	}{
		{
			name:      "only node1 reachable: QUORUM is rejected",
			reachable: []string{"node1"},
			level:     types.ConsistencyLevelQuorum,
			wantErr:   "1 of 3 replicas reachable",
		},
		{
			name:      "only node1 reachable: ALL is rejected",
			reachable: []string{"node1"},
			level:     types.ConsistencyLevelAll,
			wantErr:   "1 of 3 replicas reachable",
		},
		{
			name:      "only node1 reachable: ONE requires 1",
			reachable: []string{"node1"},
			level:     types.ConsistencyLevelOne,
			want:      1,
		},
		{
			name:      "node1 and node2 reachable: QUORUM requires 2",
			reachable: []string{"node1", "node2"},
			level:     types.ConsistencyLevelQuorum,
			want:      2,
		},
		{
			name:      "node1 and node2 reachable: ALL requires 2",
			reachable: []string{"node1", "node2"},
			level:     types.ConsistencyLevelAll,
			want:      2,
		},
		{
			name:      "skipped check: ALL read with only node1 reachable requires 1",
			reachable: []string{"node1"},
			level:     types.ConsistencyLevelAll,
			skip:      true,
			plans:     []string{readPlan},
			want:      1,
		},
		{
			name:      "write plans ignore the skip option",
			reachable: []string{"node1"},
			level:     types.ConsistencyLevelAll,
			skip:      true,
			plans:     []string{writePlan},
			wantErr:   "1 of 3 replicas reachable",
		},
		{
			name:           "replica count is taken after the FSM filter",
			schemaReplicas: []string{"node1", "node2", "node3", "node4"},
			fsmReplicas:    threeNodes,
			reachable:      []string{"node1", "node2"},
			level:          types.ConsistencyLevelQuorum,
			want:           2,
		},
	}

	routers := []struct {
		name         string
		partitioning bool
		tenant       string
		shard        string // shard passed in the plan options
		shardName    string // shard the router resolves
	}{
		{name: "single_tenant", shard: "shard1", shardName: "shard1"},
		{name: "multi_tenant", partitioning: true, tenant: "luke", shardName: "luke"},
	}

	for _, tt := range tests {
		if tt.schemaReplicas == nil {
			tt.schemaReplicas = threeNodes
		}
		if tt.fsmReplicas == nil {
			tt.fsmReplicas = tt.schemaReplicas
		}
		if tt.plans == nil {
			tt.plans = []string{readPlan, writePlan}
		}

		t.Run(tt.name, func(t *testing.T) {
			for _, rt := range routers {
				for _, plan := range tt.plans {
					t.Run(rt.name+"_"+plan, func(t *testing.T) {
						sg := schema.NewMockTenantActivator(t)
						sr := local.NewMockSchemaReader(t)
						fsm := replicationTypes.NewMockReplicationFSMReader(t)

						state := createShardingStateWithShards([]string{rt.shardName})
						sr.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
							return readFunc(&models.Class{Class: className}, state)
						}).Maybe()
						sr.EXPECT().ShardReplicas("TestClass", rt.shardName).Return(tt.schemaReplicas, nil)
						sg.EXPECT().OptimisticTenantStatus(mock.Anything, "TestClass", rt.tenant, mock.Anything).
							Return(map[string]string{rt.tenant: models.TenantActivityStatusHOT}, nil).Maybe()
						fsm.EXPECT().FilterOneShardReplicasRead("TestClass", rt.shardName, tt.schemaReplicas).Return(tt.fsmReplicas).Maybe()
						fsm.EXPECT().FilterOneShardReplicasWrite("TestClass", rt.shardName, tt.schemaReplicas).Return(tt.fsmReplicas).Maybe()

						r := router.NewBuilder("TestClass", rt.partitioning, mocks.NewMockNodeSelector(tt.reachable...), sg, sr, fsm).Build()
						opts := types.RoutingPlanBuildOptions{
							Shard:                 rt.shard,
							Tenant:                rt.tenant,
							ConsistencyLevel:      tt.level,
							SkipReachabilityCheck: tt.skip,
						}

						var got int
						var err error
						if plan == readPlan {
							var p types.ReadRoutingPlan
							p, err = r.BuildReadRoutingPlan(opts)
							got = p.IntConsistencyLevel
						} else {
							var p types.WriteRoutingPlan
							p, err = r.BuildWriteRoutingPlan(opts)
							got = p.IntConsistencyLevel
						}

						if tt.wantErr != "" {
							require.ErrorIs(t, err, replicaerrors.ErrReplicas)
							require.ErrorContains(t, err, "cannot reach enough replicas")
							require.ErrorContains(t, err, tt.wantErr)
							return
						}
						require.NoError(t, err)
						require.Equal(t, tt.want, got)
					})
				}
			}
		})
	}

	// Single-shard plans fail with "no read replica found" before validation when no
	// replica is reachable, so the reachability check at ONE needs a multi-shard plan.
	shardReplicas := map[string][]string{
		"shard1": threeNodes,
		"shard2": {"node4", "node5", "node6"},
	}
	allShardsTests := []struct {
		name      string
		reachable []string
		want      int
		wantErr   string
	}{
		{
			name:      "all shards: ONE is rejected when no replica of shard2 is reachable",
			reachable: threeNodes,
			wantErr:   `shard "shard2": 0 of 3 replicas reachable`,
		},
		{
			name:      "all shards: ONE requires 1 when one replica of shard2 is reachable",
			reachable: []string{"node1", "node2", "node3", "node4"},
			want:      1,
		},
	}

	for _, tt := range allShardsTests {
		t.Run(tt.name, func(t *testing.T) {
			sg := schema.NewMockTenantActivator(t)
			sr := local.NewMockSchemaReader(t)
			fsm := replicationTypes.NewMockReplicationFSMReader(t)

			state := createShardingStateWithShards([]string{"shard1", "shard2"})
			sr.EXPECT().Shards("TestClass").Return(state.AllPhysicalShards(), nil)
			for shard, replicas := range shardReplicas {
				sr.EXPECT().ShardReplicas("TestClass", shard).Return(replicas, nil)
				fsm.EXPECT().FilterOneShardReplicasRead("TestClass", shard, replicas).Return(replicas)
			}

			r := router.NewBuilder("TestClass", false, mocks.NewMockNodeSelector(tt.reachable...), sg, sr, fsm).Build()
			plan, err := r.BuildReadRoutingPlan(types.RoutingPlanBuildOptions{ConsistencyLevel: types.ConsistencyLevelOne})

			if tt.wantErr != "" {
				require.ErrorIs(t, err, replicaerrors.ErrReplicas)
				require.ErrorContains(t, err, "cannot reach enough replicas")
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, plan.IntConsistencyLevel)
			require.ElementsMatch(t, []string{"shard1", "shard2"}, plan.Shards())
		})
	}
}
