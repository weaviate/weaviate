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

package cluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	raftbolt "github.com/hashicorp/raft-boltdb/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	command "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/replication"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
	usecasesNamespaces "github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func TestRaftEndpoints(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	addr := fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)
	m.indexer.On("Open", Anything).Return(nil)
	m.indexer.On("Close", Anything).Return(nil)
	m.indexer.On("AddClass", Anything).Return(nil)
	m.indexer.On("RestoreClassDir", Anything).Return(nil)
	m.indexer.On("UpdateClass", Anything).Return(nil)
	m.indexer.On("DeleteClass", Anything).Return(nil)
	m.indexer.On("AddProperty", Anything, Anything).Return(nil)
	m.indexer.On("UpdateShardStatus", Anything).Return(nil)
	m.indexer.On("AddTenants", Anything, Anything).Return(nil)
	m.indexer.On("UpdateTenants", Anything, Anything, Anything).Return(nil)
	m.indexer.On("DeleteTenants", Anything, Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.indexer.On("AddReplicaToShard", Anything, Anything, Anything).Return(nil)
	m.indexer.On("DeleteReplicaFromShard", Anything, Anything, Anything).Return(nil)
	m.indexer.On("ReconcileAsyncReplicationForShard", Anything, Anything).Return(nil)

	m.parser.On("ParseClass", mock.Anything).Return(nil)
	m.parser.On("ParseClassUpdate", mock.Anything, mock.Anything).Return(mock.Anything, nil)

	m.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()
	m.replicationFSM.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()

	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)

	// LeaderNotFound
	_, err := srv.Execute(ctx, &command.ApplyRequest{})
	assert.ErrorIs(t, err, types.ErrLeaderNotFound)
	// This number sits far above every defined apply type, so no new type will claim it.
	_, err = srv.Execute(ctx, &command.ApplyRequest{Type: command.ApplyRequest_Type(1 << 20)})
	assert.ErrorIs(t, err, types.ErrUnknownCommand)
	assert.ErrorIs(t, srv.Join(ctx, m.store.cfg.NodeID, addr, true), types.ErrLeaderNotFound)
	assert.ErrorIs(t, srv.Remove(ctx, m.store.cfg.NodeID), types.ErrLeaderNotFound)

	// Deadline exceeded while waiting for DB to be restored
	func() {
		ctx, cancel := context.WithTimeout(ctx, time.Millisecond*30)
		defer cancel()
		assert.ErrorIs(t, srv.WaitUntilDBRestored(ctx, 5*time.Millisecond, make(chan struct{})), context.DeadlineExceeded)
	}()

	// Open
	defer srv.Close(ctx)
	assert.Nil(t, srv.Open(ctx, m.indexer))

	// node lose leadership after service call
	assert.ErrorIs(t, srv.store.Join(m.store.cfg.NodeID, addr, true), types.ErrNotLeader)
	assert.ErrorIs(t, srv.store.Remove(m.store.cfg.NodeID), types.ErrNotLeader)

	// Connect
	assert.Nil(t, srv.store.Notify(m.cfg.NodeID, addr))

	assert.Nil(t, srv.WaitUntilDBRestored(ctx, time.Second*1, make(chan struct{})))
	assert.True(t, tryNTimesWithWait(20, time.Millisecond*200, srv.store.IsLeader))
	assert.True(t, tryNTimesWithWait(10, time.Millisecond*200, srv.Ready))
	schemaReader := srv.SchemaReader()
	assert.Equal(t, schemaReader.Len(), 0)

	// AddClass
	_, err = srv.AddClass(ctx, nil, nil)
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	assert.Equal(t, schemaReader.ClassEqual("C"), "")

	cls := &models.Class{
		Class:              "C",
		MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
	}
	ss := &sharding.State{PartitioningEnabled: true, Physical: map[string]sharding.Physical{"T0": {Name: "T0", BelongsToNodes: []string{"N0"}}}}
	version0, err := srv.AddClass(ctx, cls, ss)
	assert.Nil(t, err)
	assert.Equal(t, schemaReader.ClassEqual("C"), "C")

	// Add same class again
	_, err = srv.AddClass(ctx, cls, ss)
	assert.Error(t, err)
	assert.Equal(t, "class name C already exists", err.Error())

	// Add similar class
	_, err = srv.AddClass(ctx, &models.Class{Class: "c"}, ss)
	assert.ErrorIs(t, err, schema.ErrClassExists)

	// QueryReadOnlyClass
	readOnlyVClass, err := srv.ReadOnlyClassesFromLeader(cls.Class)
	assert.NoError(t, err)
	assert.NotNil(t, readOnlyVClass[cls.Class].Class)
	assert.Equal(t, cls, readOnlyVClass[cls.Class].Class)

	// ClassVersionsFromLeader
	classVersions, err := srv.ClassVersionsFromLeader(cls.Class)
	assert.NoError(t, err)
	assert.Equal(t, readOnlyVClass[cls.Class].Version, classVersions[cls.Class])

	// SchemaFromLeader
	getSchema, err := srv.SchemaFromLeader()
	assert.NoError(t, err)
	assert.NotNil(t, getSchema)
	assert.Equal(t, models.Schema{Classes: []*models.Class{readOnlyVClass[cls.Class].Class}}, getSchema)

	// TenantsFromLeader all
	getTenantsAll, _, err := srv.TenantsFromLeader(cls.Class, []string{})
	assert.NoError(t, err)
	assert.NotNil(t, getTenantsAll)
	assert.Equal(t, []*models.Tenant{{
		Name:           "T0",
		ActivityStatus: models.TenantActivityStatusHOT,
	}}, getTenantsAll)

	// TenantsFromLeader one
	getTenantsOne, _, err := srv.TenantsFromLeader(cls.Class, []string{"T0"})
	assert.NoError(t, err)
	assert.NotNil(t, getTenantsOne)
	assert.Equal(t, []*models.Tenant{{
		Name:           "T0",
		ActivityStatus: models.TenantActivityStatusHOT,
	}}, getTenantsOne)

	// TenantsFromLeader one
	getTenantsNone, _, err := srv.TenantsFromLeader(cls.Class, []string{"T"})
	assert.NoError(t, err)
	assert.NotNil(t, getTenantsNone)
	assert.Equal(t, []*models.Tenant{}, getTenantsNone)

	// Query ShardTenant
	getTenantShards, _, err := srv.TenantsShardsFromLeader(cls.Class, "T0")
	for tenant, status := range getTenantShards {
		assert.Nil(t, err)
		assert.Equal(t, "T0", tenant)
		assert.Equal(t, models.TenantActivityStatusHOT, status)
	}

	// ShardOwnerFromLeader
	srv.ReplaceClass(ctx, cls, &sharding.State{PartitioningEnabled: true, Physical: map[string]sharding.Physical{"T0": {Name: "T0", BelongsToNodes: []string{"N0"}}}}, command.ClassUpdateOriginUser)
	getShardOwner, _, err := srv.ShardOwnerFromLeader(cls.Class, "T0")
	assert.Nil(t, err)
	assert.Equal(t, "N0", getShardOwner)
	// Verify that updating with nil sharding state does not change the sharding state
	srv.ReplaceClass(ctx, cls, nil, command.ClassUpdateOriginUser)
	getShardOwner, _, err = srv.ShardOwnerFromLeader(cls.Class, "T0")
	assert.Nil(t, err)
	assert.Equal(t, "N0", getShardOwner)

	// ShardingStateFromLeader
	shardingState := &sharding.State{PartitioningEnabled: true, Physical: map[string]sharding.Physical{"T0": {Name: "T0", BelongsToNodes: []string{"N0"}}}, ReplicationFactor: 1}
	srv.ReplaceClass(ctx, cls, shardingState, command.ClassUpdateOriginUser)

	getShardingState, _, err := srv.ShardingStateFromLeader(cls.Class)
	assert.Nil(t, err)
	assert.Equal(t, shardingState, getShardingState)

	// UpdateClass
	info := schema.ClassInfo{
		Exists:            true,
		MultiTenancy:      models.MultiTenancyConfig{Enabled: true},
		ReplicationFactor: 1,
		Tenants:           1,
	}
	_, err = srv.ReplaceClass(ctx, nil, nil, command.ClassUpdateOriginUser)
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	cls.MultiTenancyConfig = &models.MultiTenancyConfig{Enabled: true}
	cls.ReplicationConfig = &models.ReplicationConfig{Factor: 1}
	ss.Physical = map[string]sharding.Physical{"T0": {Name: "T0"}}
	version, err := srv.ReplaceClass(ctx, cls, nil, command.ClassUpdateOriginUser)
	info.ClassVersion = version
	info.ShardVersion = version0
	assert.Nil(t, err)
	assert.Nil(t, srv.store.WaitForAppliedIndex(ctx, time.Millisecond*10, version))
	assert.Equal(t, info, schemaReader.ClassInfo("C"))
	assert.ErrorIs(t, srv.store.WaitForAppliedIndex(ctx, time.Millisecond*10, srv.store.lastAppliedIndex.Load()+1), types.ErrDeadlineExceeded)

	// DeleteClass
	m.replicationFSM.EXPECT().DeleteReplicationsByCollection(Anything).Return(nil).Times(2)
	_, err = srv.DeleteClass(ctx, "X")
	assert.Nil(t, err)
	_, err = srv.DeleteClass(ctx, "C")
	assert.Nil(t, err)
	assert.Equal(t, schema.ClassInfo{}, schemaReader.ClassInfo("C"))

	// RestoreClass
	_, err = srv.RestoreClass(ctx, nil, nil)
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	version, err = srv.RestoreClass(ctx, cls, ss)
	assert.Nil(t, err)
	info.ClassVersion = version
	info.ShardVersion = version
	assert.Equal(t, info, schemaReader.ClassInfo("C"))

	// AddProperty
	_, err = srv.AddProperty(ctx, "C", nil)
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	_, err = srv.AddProperty(ctx, "", &models.Property{Name: "P1"})
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	version, err = srv.AddProperty(ctx, "C", &models.Property{Name: "P1"})
	assert.Nil(t, err)
	info.ClassVersion = version
	info.Properties = 1
	assert.Equal(t, info, schemaReader.ClassInfo("C"))

	// UpdateStatus
	_, err = srv.UpdateShardStatus(ctx, "", "A", "ACTIVE")
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	_, err = srv.UpdateShardStatus(ctx, "C", "", "ACTIVE")
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	_, err = srv.UpdateShardStatus(ctx, "C", "A", "ACTIVE")
	assert.Nil(t, err)

	// AddTenants
	_, err = srv.AddTenants(ctx, "", &command.AddTenantsRequest{})
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	version, err = srv.AddTenants(ctx, "C", &command.AddTenantsRequest{
		ClusterNodes: []string{"Node-1"},
		Tenants:      []*command.Tenant{nil, {Name: "T2", Status: "S1"}, nil},
	})
	assert.Nil(t, err)
	info.ShardVersion = version
	info.Tenants += 1
	assert.Equal(t, info, schemaReader.ClassInfo("C"))

	// AddReplicaToShard
	_, err = srv.AddReplicaToShard(ctx, "", "", "")
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	version, err = srv.AddReplicaToShard(ctx, "C", "T2", "Node-2")
	assert.Nil(t, err)
	info.ClassVersion = version
	assert.Equal(t, info, schemaReader.ClassInfo("C"))
	ss, err = readShardingState(schemaReader, "C")
	require.Nil(t, err)
	assert.Equal(t, []string{"Node-1", "Node-2"}, ss.Physical["T2"].BelongsToNodes)

	// DeleteReplicaFromShard
	_, err = srv.DeleteReplicaFromShard(ctx, "", "", "")
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	version, err = srv.DeleteReplicaFromShard(ctx, "C", "T2", "Node-2")
	assert.Nil(t, err)
	info.ClassVersion = version
	assert.Equal(t, info, schemaReader.ClassInfo("C"))
	ss, err = readShardingState(schemaReader, "C")
	require.Nil(t, err)
	assert.Equal(t, []string{"Node-1"}, ss.Physical["T2"].BelongsToNodes)

	// UpdateTenants
	_, err = srv.UpdateTenants(ctx, "", &command.UpdateTenantsRequest{})
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	_, err = srv.UpdateTenants(ctx, "C", &command.UpdateTenantsRequest{Tenants: []*command.Tenant{{Name: "T2", Status: "S2"}}})
	assert.Nil(t, err)

	// DeleteTenants
	m.replicationFSM.EXPECT().DeleteReplicationsByTenants(Anything, Anything).Return(nil)
	_, err = srv.DeleteTenants(ctx, "", &command.DeleteTenantsRequest{})
	assert.ErrorIs(t, err, schema.ErrBadRequest)
	version, err = srv.DeleteTenants(ctx, "C", &command.DeleteTenantsRequest{Tenants: []string{"T0", "Tn"}})
	assert.Nil(t, err)
	info.Tenants -= 1
	info.ShardVersion = version
	assert.Equal(t, info, schemaReader.ClassInfo("C"))
	ss, err = readShardingState(schemaReader, "C")
	require.Nil(t, err)
	assert.Equal(t, "S2", ss.Physical["T2"].Status)

	// Self Join
	assert.Nil(t, srv.Join(ctx, m.store.cfg.NodeID, addr, true))
	assert.True(t, srv.store.IsLeader())
	assert.Nil(t, srv.Join(ctx, m.store.cfg.NodeID, addr, false))
	assert.True(t, srv.store.IsLeader())
	assert.ErrorContains(t, srv.Remove(ctx, m.store.cfg.NodeID), "configuration")
	assert.True(t, srv.store.IsLeader())

	// Stats
	stats := srv.Stats()
	// stats:raft_state
	assert.Equal(t, "Leader", stats["raft"].(map[string]string)["state"])
	// stats:leader_address
	leaderAddress := string(stats["leader_address"].(raft.ServerAddress))
	splitAddress := strings.Split(leaderAddress, ":")
	assert.Len(t, splitAddress, 2)
	ipAddress, portStr := splitAddress[0], splitAddress[1]
	assert.Equal(t, "127.0.0.1", ipAddress)
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Errorf("Port should have been parsable as an int but was: %v", portStr)
	}
	assert.GreaterOrEqual(t, port, 0)
	// stats:leader_id
	leaderID := string(stats["leader_id"].(raft.ServerID))
	assert.Equal(t, m.store.cfg.NodeID, leaderID)

	// create snapshot
	assert.Nil(t, srv.store.raft.Load().Barrier(2*time.Second).Error())
	assert.Nil(t, srv.store.raft.Load().Snapshot().Error())

	// restore from snapshot
	assert.Nil(t, srv.Close(ctx))

	s := NewFSM(m.cfg, prometheus.NewPedanticRegistry())
	m.store = &s
	srv = NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	assert.Nil(t, srv.Open(ctx, m.indexer))
	assert.Nil(t, srv.store.Notify(m.cfg.NodeID, addr))
	assert.Nil(t, srv.WaitUntilDBRestored(ctx, time.Second*1, make(chan struct{})))
	assert.True(t, tryNTimesWithWait(20, time.Millisecond*200, srv.store.IsLeader))
	assert.True(t, tryNTimesWithWait(10, time.Millisecond*200, srv.Ready))
	schemaReader = srv.SchemaReader()
	assert.Equal(t, info, schemaReader.ClassInfo("C"))
}

// TestRaftUpdateClass_NamespaceGate pins that Raft.UpdateClass puts its origin on
// the command, by updating a class in a suspended namespace.
func TestRaftUpdateClass_NamespaceGate(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	m.indexer.On("AddClass", mock.Anything).Return(nil)
	m.indexer.On("UpdateClass", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	m.parser.On("ParseClassUpdate", mock.Anything, mock.Anything).Return(nil, nil)
	m.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()

	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	defer srv.Close(ctx)
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
	require.True(t, tryNTimesWithWait(20, 200*time.Millisecond, srv.store.IsLeader))

	_, _, err := srv.AddNamespace(ctx, command.Namespace{Name: "alpha", HomeNodes: []string{m.cfg.NodeID}})
	require.NoError(t, err)
	cls := &models.Class{Class: "alpha:C", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}
	_, err = srv.AddClass(ctx, cls, &sharding.State{PartitioningEnabled: true})
	require.NoError(t, err)
	_, err = srv.ChangeNamespaceState(ctx, "alpha", command.NamespaceStateSuspended)
	require.NoError(t, err)

	tests := []struct {
		name    string
		origin  command.ClassUpdateOrigin
		wantErr error
	}{
		{
			name:   "a BlockMax cutover is admitted",
			origin: command.ClassUpdateOriginBlockmaxCutover,
		},
		{
			name:    "a user update is refused",
			origin:  command.ClassUpdateOriginUser,
			wantErr: usecasesNamespaces.ErrNamespaceSuspended,
		},
		{
			name:    "an update from a node predating the origin is refused",
			origin:  command.ClassUpdateOriginUnspecified,
			wantErr: usecasesNamespaces.ErrNamespaceSuspended,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			update := &models.Class{Class: cls.Class, Description: tt.name, MultiTenancyConfig: cls.MultiTenancyConfig}
			_, err := srv.ReplaceClass(ctx, update, nil, tt.origin)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.name, srv.SchemaReader().ReadOnlyClass(cls.Class).Description)
		})
	}
}

func TestRaftStoreInit(t *testing.T) {
	var (
		ctx   = context.Background()
		m     = NewMockStore(t, "Node-1", 9093)
		store = m.store
		addr  = fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)
	)

	// Initialize raft stores for testing
	var err error
	store.logStore, err = raftbolt.NewBoltStore(filepath.Join(store.cfg.WorkDir, "raft.db"))
	assert.NoError(t, err)

	store.logCache, err = raft.NewLogCache(128, store.logStore)
	assert.NoError(t, err)

	store.snapshotStore, err = raft.NewFileSnapshotStore(store.cfg.WorkDir, 2, store.log.Out)
	assert.NoError(t, err)

	// NotOpen
	assert.ErrorIs(t, store.Join(m.store.cfg.NodeID, addr, true), types.ErrNotOpen)
	assert.ErrorIs(t, store.Remove(m.store.cfg.NodeID), types.ErrNotOpen)
	assert.ErrorIs(t, store.Notify(m.store.cfg.NodeID, addr), types.ErrNotOpen)

	// Already Open
	store.open.Store(true)
	assert.Nil(t, store.Open(ctx))

	// notify non voter
	store.cfg.BootstrapExpect = 0
	assert.Nil(t, store.Notify("A", "localhost:123"))

	// not enough voter
	store.cfg.BootstrapExpect = 2
	assert.Nil(t, store.Notify("A", "localhost:123"))
}

func TestRaftClose(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	addr := fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)
	s := NewFSM(m.cfg, prometheus.NewPedanticRegistry())
	m.store = &s
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	m.indexer.On("Open", mock.Anything).Return(nil)
	assert.Nil(t, srv.Open(ctx, m.indexer))
	assert.Nil(t, srv.store.Notify(m.cfg.NodeID, addr))
	close := make(chan struct{})
	go func() {
		time.Sleep(time.Second)
		close <- struct{}{}
	}()
	now := time.Now()
	assert.Nil(t, srv.WaitUntilDBRestored(ctx, time.Second*10, close))
	after := time.Now()
	assert.Less(t, after.Sub(now), 2*time.Second)
}

func TestServiceCloseChannelsAreBuffered(t *testing.T) {
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	cfg := m.cfg
	cfg.BindAddr = cfg.Host
	cfg.RPCPort = utils.MustGetFreeTCPPort()

	svc := New(cfg, nil)

	assert.Equal(t, 1, cap(svc.closeBootstrapper))
	assert.Equal(t, 1, cap(svc.closeOnFSMCaughtUp))
	assert.Equal(t, 1, cap(svc.closeWaitForDB))

	assertNonBlockingSend(t, svc.closeBootstrapper)
	assertNonBlockingSend(t, svc.closeOnFSMCaughtUp)
	assertNonBlockingSend(t, svc.closeWaitForDB)
}

func assertNonBlockingSend(t *testing.T, ch chan struct{}) {
	t.Helper()
	select {
	case ch <- struct{}{}:
	default:
		t.Fatal("channel send should not block")
	}
}

func TestRaftPanics(t *testing.T) {
	m := NewMockStore(t, "Node-1", 9091)

	// Assert Correct Response Type
	ret := m.store.Apply(&raft.Log{Type: raft.LogNoop})
	resp, ok := ret.(Response)
	assert.True(t, ok)
	assert.Equal(t, resp, Response{})

	// Not a Valid Payload
	assert.Panics(t, func() { m.store.Apply(&raft.Log{Data: []byte("a")}) })

	// Cannot Open File Store
	m.indexer.On("Open", mock.Anything).Return(errAny)
	assert.Panics(t, func() { m.store.openDatabase(context.TODO()) })
}

func readShardingState(schemaReader schema.SchemaReader, className string) (*sharding.State, error) {
	var result *sharding.State
	err := schemaReader.Read(className, true, func(_ *models.Class, state *sharding.State) error {
		stateCopy := state.DeepCopy()
		result = &stateCopy
		return nil
	})
	return result, err
}

func requireNoReplicationOps(t *testing.T, r *Raft, collection string) {
	t.Helper()
	ops, err := r.GetReplicationDetailsByCollection(context.Background(), collection)
	if errors.Is(err, replicationTypes.ErrReplicationOperationNotFound) {
		return
	}
	require.NoError(t, err)
	require.Empty(t, ops)
}

// applyRecordingClient records the type of every command sent to the leader.
type applyRecordingClient struct {
	queryForwardingClient
	applied []command.ApplyRequest_Type
}

func (c *applyRecordingClient) Apply(_ context.Context, _ string, req *command.ApplyRequest) (*command.ApplyResponse, error) {
	c.applied = append(c.applied, req.Type)
	return &command.ApplyResponse{}, nil
}

// TestScalePlanReadsHomeNodesFromLeader sends a plan to a follower that still
// lists n3 as a home node of acme.
func TestScalePlanReadsHomeNodesFromLeader(t *testing.T) {
	addEmptyOnN3 := map[string]command.ShardReplicationScaleActions{
		"s1": {AddNodes: map[string]string{"n3": ""}, RemoveNodes: map[string]struct{}{"n2": {}}},
	}
	tests := []struct {
		name            string
		leaderHomeNodes []string // the leader has no acme when nil
		actions         map[string]command.ShardReplicationScaleActions
		wantErr         error
	}{
		{
			name:            "a node the leader has dropped is refused before the removal",
			leaderHomeNodes: []string{"n1", "n2"},
			actions:         addEmptyOnN3,
			wantErr:         replicationTypes.ErrInvalidRequest,
		},
		{
			name:    "a namespace the leader has deleted is gone",
			actions: addEmptyOnN3,
			wantErr: usecasesNamespaces.ErrNamespaceGone,
		},
		{
			name: "a plan that adds no replica is not checked",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			leader := NewMockStore(t, "leader", 0)
			if tt.leaderHomeNodes != nil {
				require.NoError(t, leader.cfg.NamespacesController.Create(
					command.Namespace{Name: "acme", HomeNodes: tt.leaderHomeNodes}, 1))
			}

			follower := NewMockStore(t, "node-1", 0)
			follower.parser.On("ParseClass", mock.Anything).Return(nil)
			follower.indexer.On("AddClass", mock.Anything).Return(nil)
			follower.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			require.NoError(t, follower.cfg.NamespacesController.Create(
				command.Namespace{Name: "acme", HomeNodes: []string{"n1", "n2", "n3"}}, 1))
			resp := follower.store.Apply(&raft.Log{Index: 2, Type: raft.LogCommand, Data: cmdAsBytes("acme:Books",
				command.ApplyRequest_TYPE_ADD_CLASS, command.AddClassRequest{
					Class: &models.Class{Class: "acme:Books"},
					State: &sharding.State{ReplicationFactor: 1, PartitioningEnabled: true, Physical: map[string]sharding.Physical{
						"s1": {Name: "s1", BelongsToNodes: []string{"n1", "n2"}},
					}},
				}, nil)}).(Response)
			require.NoError(t, resp.Error)
			heartbeatFromLeader(t, follower.store)

			cl := &applyRecordingClient{queryForwardingClient: queryForwardingClient{query: toLeader(leader.store)}}
			r := NewRaft(mocks.NewMockNodeSelector(), follower.store, cl)
			_, err := r.ApplyReplicationScalePlan(context.Background(), command.ReplicationScalePlan{
				Collection:                   "acme:Books",
				ShardReplicationScaleActions: tt.actions,
			})
			require.ErrorIs(t, err, tt.wantErr)
			require.Empty(t, cl.applied)
		})
	}
}

func TestApplyReplicationScalePlan(t *testing.T) {
	ctx := context.Background()

	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort(), func(c *Config) {
		c.DistributedTaskConflictDetectors = map[string]distributedtask.ConflictDetector{
			exclusionNamespace: decodeCollection(func([]byte) (string, bool) { return "TestCollection", true }),
		}
	})
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	m.parser.On("ParseClassUpdate", mock.Anything, mock.Anything).Return(mock.Anything, nil)

	m.indexer.On("Open", mock.Anything).Return(nil)
	// Relax expectations for lifecycle-invoked methods with correct signatures
	m.indexer.On("Close", mock.Anything).Return(nil).Maybe()
	m.indexer.On("UpdateClass", mock.Anything, mock.Anything).Return(nil).Maybe()
	m.indexer.On("DeleteClass", mock.Anything).Return(nil).Maybe()
	m.indexer.On("AddReplicaToShard", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	m.indexer.On("DeleteReplicaFromShard", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	m.indexer.On("ReconcileAsyncReplicationForShard", mock.Anything, mock.Anything).Return(nil).Maybe()
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.indexer.On("AddClass", mock.Anything).Return(nil)

	// Relax expectations for lifecycle-invoked methods
	m.indexer.On("Close", mock.Anything).Return(nil).Maybe()
	m.indexer.On("UpdateClass", mock.Anything).Return(nil).Maybe()
	m.indexer.On("DeleteClass", mock.Anything).Return(nil).Maybe()
	m.indexer.On("AddReplicaToShard", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	m.indexer.On("DeleteReplicaFromShard", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

	r := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	require.NoError(t, r.Open(ctx, m.indexer))
	addr := fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)
	require.NoError(t, r.store.Notify(m.cfg.NodeID, addr))
	require.True(t, tryNTimesWithWait(40, 200*time.Millisecond, r.store.IsLeader))

	defer m.indexer.AssertExpectations(t)

	class := "TestCollection"
	shard := "ShardA"
	otherShard := "ShardB"
	sourceNode := "Node-1"
	destNode := "Node-2"
	removeNode := "Node-3"

	cls := &models.Class{Class: class}
	shardingState := &sharding.State{
		PartitioningEnabled: true,
		Physical: map[string]sharding.Physical{
			shard:      {Name: shard, BelongsToNodes: []string{sourceNode, removeNode}},
			otherShard: {Name: otherShard, BelongsToNodes: []string{sourceNode}},
		},
	}
	_, err := r.AddClass(ctx, cls, shardingState)
	require.NoError(t, err)

	t.Run("Node adds itself", func(t *testing.T) {
		plan := command.ReplicationScalePlan{
			Collection: class,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {AddNodes: map[string]string{sourceNode: sourceNode}},
			},
		}

		_, err := r.ApplyReplicationScalePlan(ctx, plan)
		require.ErrorContains(t, err, "cannot be added as replica from itself")
	})

	t.Run("Node both added and removed", func(t *testing.T) {
		plan := command.ReplicationScalePlan{
			Collection: class,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {
					AddNodes:    map[string]string{destNode: sourceNode},
					RemoveNodes: map[string]struct{}{destNode: {}},
				},
			},
		}

		_, err := r.ApplyReplicationScalePlan(ctx, plan)
		require.ErrorContains(t, err, "cannot be both removed and added")
	})

	t.Run("Empty source node should create empty replica", func(t *testing.T) {
		plan := command.ReplicationScalePlan{
			Collection: class,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {
					AddNodes: map[string]string{"Node-4": ""},
				},
			},
		}
		uuids, err := r.ApplyReplicationScalePlan(ctx, plan)
		require.NoError(t, err)
		require.Empty(t, uuids)
	})

	t.Run("Invalid multiple source node usage", func(t *testing.T) {
		plan := command.ReplicationScalePlan{
			Collection: class,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {
					AddNodes: map[string]string{
						"Node-5": sourceNode,
						"Node-6": sourceNode,
					},
					RemoveNodes: map[string]struct{}{sourceNode: {}},
				},
			},
		}
		_, err := r.ApplyReplicationScalePlan(ctx, plan)
		require.ErrorContains(t, err, "invalid scale plan: source node")
	})

	t.Run("While a reindex runs a copy is refused before any step, removals and empty additions still apply", func(t *testing.T) {
		seedExclusionTask(t, r.store)
		before, err := readShardingState(r.SchemaReader(), class)
		require.NoError(t, err)

		plan := command.ReplicationScalePlan{
			Collection: class,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {
					AddNodes:    map[string]string{destNode: sourceNode},
					RemoveNodes: map[string]struct{}{removeNode: {}},
				},
				otherShard: {AddNodes: map[string]string{destNode: ""}},
			},
		}
		_, err = r.ApplyReplicationScalePlan(ctx, plan)
		require.ErrorIs(t, err, replicationTypes.ErrMovementBlockedByTask)
		// Node-9 holds no replica, so this copy would also fail its validation.
		_, err = r.ApplyReplicationScalePlan(ctx, command.ReplicationScalePlan{
			Collection: class,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {AddNodes: map[string]string{destNode: "Node-9"}},
			},
		})
		require.ErrorIs(t, err, replicationTypes.ErrMovementBlockedByTask)
		caseTwin := plan
		caseTwin.Collection = strings.ToUpper(class)
		_, err = r.ApplyReplicationScalePlan(ctx, caseTwin)
		require.ErrorIs(t, err, replicationTypes.ErrNotFound)
		removalOnly := command.ReplicationScalePlan{
			Collection: strings.ToUpper(class),
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {RemoveNodes: map[string]struct{}{removeNode: {}}},
			},
		}
		_, err = r.ApplyReplicationScalePlan(ctx, removalOnly)
		require.ErrorIs(t, err, replicationTypes.ErrNotFound)

		after, err := readShardingState(r.SchemaReader(), class)
		require.NoError(t, err)
		require.Equal(t, before.Physical[shard].BelongsToNodes, after.Physical[shard].BelongsToNodes)
		require.Equal(t, before.Physical[otherShard].BelongsToNodes, after.Physical[otherShard].BelongsToNodes)
		require.Contains(t, after.Physical[shard].BelongsToNodes, removeNode)

		plan = command.ReplicationScalePlan{
			Collection: class,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {RemoveNodes: map[string]struct{}{removeNode: {}}},
			},
		}
		_, err = r.ApplyReplicationScalePlan(ctx, plan)
		require.NoError(t, err)

		after, err = readShardingState(r.SchemaReader(), class)
		require.NoError(t, err)
		require.NotContains(t, after.Physical[shard].BelongsToNodes, removeNode)

		plan = command.ReplicationScalePlan{
			Collection: class,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {AddNodes: map[string]string{"Node-7": ""}},
			},
		}
		_, err = r.ApplyReplicationScalePlan(ctx, plan)
		require.NoError(t, err)

		after, err = readShardingState(r.SchemaReader(), class)
		require.NoError(t, err)
		require.Contains(t, after.Physical[shard].BelongsToNodes, "Node-7")
	})

	t.Run("While its namespace is suspended a copy is refused before any step, and applies once it is active", func(t *testing.T) {
		const nsClass = "alpha:Books"
		namespaces := m.cfg.NamespacesController
		require.NoError(t, namespaces.Create(command.Namespace{Name: "alpha", HomeNodes: []string{sourceNode, destNode, removeNode}}, nsCreateIndex))
		_, err := r.AddClass(ctx, &models.Class{Class: nsClass}, &sharding.State{
			PartitioningEnabled: true,
			Physical: map[string]sharding.Physical{
				shard:      {Name: shard, BelongsToNodes: []string{sourceNode, removeNode}},
				otherShard: {Name: otherShard, BelongsToNodes: []string{sourceNode}},
			},
		})
		require.NoError(t, err)
		require.NoError(t, namespaces.ChangeState("alpha", command.NamespaceStateSuspended,
			usecasesNamespaces.StateChange{AppliedIndex: nsFlipIndex}))

		plan := command.ReplicationScalePlan{
			Collection: nsClass,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {
					AddNodes:    map[string]string{destNode: sourceNode},
					RemoveNodes: map[string]struct{}{removeNode: {}},
				},
				otherShard: {AddNodes: map[string]string{destNode: ""}},
			},
		}
		_, err = r.ApplyReplicationScalePlan(ctx, plan)
		require.ErrorIs(t, err, usecasesNamespaces.ErrNamespaceSuspended)

		after, err := readShardingState(r.SchemaReader(), nsClass)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{sourceNode, removeNode}, after.Physical[shard].BelongsToNodes)
		require.ElementsMatch(t, []string{sourceNode}, after.Physical[otherShard].BelongsToNodes)

		require.NoError(t, namespaces.ChangeState("alpha", command.NamespaceStateActive,
			usecasesNamespaces.StateChange{AppliedIndex: nsFlipIndex + 1}))
		uuids, err := r.ApplyReplicationScalePlan(ctx, plan)
		require.NoError(t, err)
		require.Len(t, uuids, 1)
	})

	t.Run("While its namespace is being deleted a copy is refused before any step", func(t *testing.T) {
		const nsClass = "beta:Books"
		namespaces := m.cfg.NamespacesController
		require.NoError(t, namespaces.Create(command.Namespace{Name: "beta", HomeNodes: []string{sourceNode, removeNode}}, nsCreateIndex))
		_, err := r.AddClass(ctx, &models.Class{Class: nsClass}, &sharding.State{
			PartitioningEnabled: true,
			Physical: map[string]sharding.Physical{
				shard: {Name: shard, BelongsToNodes: []string{sourceNode, removeNode}},
			},
		})
		require.NoError(t, err)
		require.NoError(t, namespaces.ChangeState("beta", command.NamespaceStateDeleting,
			usecasesNamespaces.StateChange{AppliedIndex: nsFlipIndex}))

		_, err = r.ApplyReplicationScalePlan(ctx, command.ReplicationScalePlan{
			Collection: nsClass,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {
					AddNodes:    map[string]string{destNode: sourceNode},
					RemoveNodes: map[string]struct{}{removeNode: {}},
				},
			},
		})
		require.ErrorIs(t, err, usecasesNamespaces.ErrNamespaceDeleting)

		after, err := readShardingState(r.SchemaReader(), nsClass)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{sourceNode, removeNode}, after.Physical[shard].BelongsToNodes)
	})

	t.Run("A copy or plan adding a replica outside the home nodes is an invalid request and applies no step", func(t *testing.T) {
		const (
			nsClass = "gamma:Books"
			refusal = `node "Node-2" is not a home node of the namespace`
		)
		require.NoError(t, m.cfg.NamespacesController.Create(
			command.Namespace{Name: "gamma", HomeNodes: []string{sourceNode, removeNode}}, nsCreateIndex))
		_, err := r.AddClass(ctx, &models.Class{Class: nsClass}, &sharding.State{
			PartitioningEnabled: true,
			Physical: map[string]sharding.Physical{
				shard: {Name: shard, BelongsToNodes: []string{sourceNode, removeNode}},
			},
		})
		require.NoError(t, err)

		err = r.ReplicationReplicateReplica(ctx, "0b6f7c1e-52d4-4a39-8e1b-7d3c9a5f2e60",
			sourceNode, nsClass, shard, destNode, command.COPY.String())
		require.ErrorIs(t, err, replicationTypes.ErrInvalidRequest)
		require.ErrorContains(t, err, refusal)

		// The plan's removal runs ahead of its empty addition, so only a check
		// before both leaves removeNode in place.
		_, err = r.ApplyReplicationScalePlan(ctx, command.ReplicationScalePlan{
			Collection: nsClass,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {
					AddNodes:    map[string]string{destNode: ""},
					RemoveNodes: map[string]struct{}{removeNode: {}},
				},
			},
		})
		require.ErrorIs(t, err, replicationTypes.ErrInvalidRequest)
		require.ErrorContains(t, err, refusal)

		after, err := readShardingState(r.SchemaReader(), nsClass)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{sourceNode, removeNode}, after.Physical[shard].BelongsToNodes)
		requireNoReplicationOps(t, r, nsClass)
	})

	t.Run("A refused copy applies no removal and no empty addition", func(t *testing.T) {
		tests := []struct {
			name    string
			shards  map[string][]string
			actions map[string]command.ShardReplicationScaleActions
		}{
			{
				name:   "removal and empty addition on another shard",
				shards: map[string][]string{shard: {sourceNode, removeNode}, otherShard: {sourceNode, removeNode}},
				actions: map[string]command.ShardReplicationScaleActions{
					otherShard: {
						AddNodes:    map[string]string{"Node-4": ""},
						RemoveNodes: map[string]struct{}{removeNode: {}},
					},
					shard: {AddNodes: map[string]string{removeNode: sourceNode}},
				},
			},
			{
				name:   "a copy registered ahead of the refused one",
				shards: map[string][]string{shard: {sourceNode, removeNode}},
				actions: map[string]command.ShardReplicationScaleActions{
					shard: {AddNodes: map[string]string{destNode: sourceNode, removeNode: sourceNode}},
				},
			},
		}
		for i, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				collection := fmt.Sprintf("RefusedCopy%d", i)
				physical := make(map[string]sharding.Physical, len(tt.shards))
				for name, nodes := range tt.shards {
					physical[name] = sharding.Physical{Name: name, BelongsToNodes: nodes}
				}
				_, err := r.AddClass(ctx, &models.Class{Class: collection}, &sharding.State{PartitioningEnabled: true, Physical: physical})
				require.NoError(t, err)

				// Go ranges a two-key map from its first-inserted key 7 times in 8. Eight calls
				// catch a membership step applied before another shard's copy registers, and
				// ops lost ahead of a refusal.
				for range 8 {
					_, err = r.ApplyReplicationScalePlan(ctx, command.ReplicationScalePlan{Collection: collection, ShardReplicationScaleActions: tt.actions})
					require.ErrorIs(t, err, replication.ErrAlreadyExists)
				}

				after, err := readShardingState(r.SchemaReader(), collection)
				require.NoError(t, err)
				for name, nodes := range tt.shards {
					require.ElementsMatch(t, nodes, after.Physical[name].BelongsToNodes)
				}
				requireNoReplicationOps(t, r, collection)
			})
		}
	})

	t.Run("A failed membership step force-deletes the copies registered ahead of it", func(t *testing.T) {
		tests := []struct {
			name    string
			shards  map[string][]string
			actions map[string]command.ShardReplicationScaleActions
			wantErr string
		}{
			{
				// Removing the only replica of otherShard fails on its replication factor.
				name:   "removal of a shard's only replica",
				shards: map[string][]string{shard: {sourceNode, removeNode}, otherShard: {sourceNode}},
				actions: map[string]command.ShardReplicationScaleActions{
					shard:      {AddNodes: map[string]string{destNode: sourceNode}},
					otherShard: {RemoveNodes: map[string]struct{}{sourceNode: {}}},
				},
				wantErr: "delete replica",
			},
			{
				// The collection has no ShardC, so its empty addition fails.
				name:   "empty addition to a shard the collection lacks",
				shards: map[string][]string{shard: {sourceNode, removeNode}},
				actions: map[string]command.ShardReplicationScaleActions{
					shard:    {AddNodes: map[string]string{destNode: sourceNode}},
					"ShardC": {AddNodes: map[string]string{"Node-4": ""}},
				},
				wantErr: "add empty replica",
			},
		}
		for i, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				collection := fmt.Sprintf("FailedMembership%d", i)
				physical := make(map[string]sharding.Physical, len(tt.shards))
				for name, nodes := range tt.shards {
					physical[name] = sharding.Physical{Name: name, BelongsToNodes: nodes}
				}
				_, err := r.AddClass(ctx, &models.Class{Class: collection}, &sharding.State{PartitioningEnabled: true, Physical: physical})
				require.NoError(t, err)

				_, err = r.ApplyReplicationScalePlan(ctx, command.ReplicationScalePlan{Collection: collection, ShardReplicationScaleActions: tt.actions})
				require.ErrorContains(t, err, tt.wantErr)

				after, err := readShardingState(r.SchemaReader(), collection)
				require.NoError(t, err)
				for name, nodes := range tt.shards {
					require.ElementsMatch(t, nodes, after.Physical[name].BelongsToNodes)
				}
				requireNoReplicationOps(t, r, collection)
			})
		}
	})

	t.Run("A removed node that sources an addition is moved, and the plan's other removals apply", func(t *testing.T) {
		const collection = "MoveCollection"
		_, err := r.AddClass(ctx, &models.Class{Class: collection}, &sharding.State{
			PartitioningEnabled: true,
			Physical: map[string]sharding.Physical{
				shard: {Name: shard, BelongsToNodes: []string{sourceNode, removeNode, "Node-4"}},
			},
		})
		require.NoError(t, err)

		uuids, err := r.ApplyReplicationScalePlan(ctx, command.ReplicationScalePlan{
			Collection: collection,
			ShardReplicationScaleActions: map[string]command.ShardReplicationScaleActions{
				shard: {
					AddNodes:    map[string]string{destNode: removeNode},
					RemoveNodes: map[string]struct{}{removeNode: {}, "Node-4": {}},
				},
			},
		})
		require.NoError(t, err)
		require.Len(t, uuids, 1)

		ops, err := r.GetReplicationDetailsByCollection(ctx, collection)
		require.NoError(t, err)
		require.Len(t, ops, 1)
		require.Equal(t, command.MOVE.String(), ops[0].TransferType)

		after, err := readShardingState(r.SchemaReader(), collection)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{sourceNode, removeNode}, after.Physical[shard].BelongsToNodes)
	})
}

// TestGetReplicationScalePlan_NamespacedClassPicksHomeNodes pins which replicas
// a scale plan for acme:Books adds and removes on its one shard.
func TestGetReplicationScalePlan_NamespacedClassPicksHomeNodes(t *testing.T) {
	const (
		sourceNode = "Node-1"
		removeNode = "Node-3"
		nonHome    = "Node-4"
	)
	tests := []struct {
		name        string
		homeNodes   []string
		replicas    []string
		selector    []string // the store's storage candidates; localhost when nil
		factor      int
		wantAdded   []string
		wantRemoved []string
		wantErr     error
		wantErrText string
	}{
		{
			name:      "a raise adds the home node the storage candidates list first",
			homeNodes: []string{"Node-3", "Node-2", "Node-1"}, replicas: []string{"Node-3"},
			selector: []string{"Node-0", "Node-1", "Node-2", "Node-3"}, factor: 2, wantAdded: []string{"Node-1"},
		},
		{
			name:      "a shrink drops a non-home replica first",
			homeNodes: []string{sourceNode, removeNode}, replicas: []string{nonHome, sourceNode},
			factor: 1, wantRemoved: []string{nonHome},
		},
		{
			name:      "a raise keeps a non-home replica",
			homeNodes: []string{sourceNode, removeNode}, replicas: []string{nonHome},
			selector: []string{sourceNode, removeNode}, factor: 2, wantAdded: []string{sourceNode},
		},
		{
			name:      "a shrink keeps home nodes that are storage candidates in stored order",
			homeNodes: []string{"n1", "n2"}, replicas: []string{"n2", "n1"},
			selector: []string{"n1", "n2"}, factor: 1, wantRemoved: []string{"n1"},
		},
		{
			name:      "a shrink keeps a non-home storage candidate ahead of a home node that is not one",
			homeNodes: []string{sourceNode}, replicas: []string{nonHome, sourceNode},
			selector: []string{nonHome}, factor: 1, wantRemoved: []string{sourceNode},
		},
		{
			name:      "a raise skips a home node that is not a storage candidate",
			homeNodes: []string{"n1", "n2", "n3"}, replicas: []string{"n1"},
			selector: []string{"n1", "n3"}, factor: 2, wantAdded: []string{"n3"},
		},
		{
			name:      "a raise counts a non-home replica toward the factor",
			homeNodes: []string{"n1", "n2", "n3"}, replicas: []string{"n1", "x"},
			selector: []string{"n1", "n2", "x"}, factor: 3, wantAdded: []string{"n2"},
		},
		{
			name:      "a raise past the home nodes that are storage candidates is refused",
			homeNodes: []string{"n1", "n2"}, replicas: []string{"n1"},
			selector: []string{"n1"}, factor: 2, wantErrText: `home node(s) n2 of namespace "acme"`,
		},
		{
			name:      "a raise above the home-node count is a bad request",
			homeNodes: []string{"n1", "n2"}, replicas: []string{"n1"},
			selector: []string{"n1", "n2"}, factor: 3,
			wantErr: schema.ErrBadRequest, wantErrText: `exceeds the 2 home node(s) of namespace "acme"`,
		},
		{
			name:      "a raise above the home-node count is a bad request on a shard above that count",
			homeNodes: []string{"n1"}, replicas: []string{"n1", "n2"},
			selector: []string{"n1", "n2", "n3"}, factor: 3,
			wantErr: schema.ErrBadRequest, wantErrText: `exceeds the 1 home node(s) of namespace "acme"`,
		},
		{
			name:      "a shrink above the home-node count keeps the home nodes first",
			homeNodes: []string{"n1"}, replicas: []string{"n2", "n3", "n1"},
			selector: []string{"n1", "n2", "n3"}, factor: 2, wantRemoved: []string{"n3"},
		},
		{
			name:      "a factor above the home-node count that equals the replica count changes nothing",
			homeNodes: []string{"n1"}, replicas: []string{"n1", "n2"},
			selector: []string{"n1", "n2"}, factor: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var tweaks []func(*Config)
			if tt.selector != nil {
				tweaks = append(tweaks, func(c *Config) { c.NodeSelector = mocks.NewMockNodeSelector(tt.selector...) })
			}
			srv, m := newBarrierTestStore(t, tweaks...)
			ctx := context.Background()

			// The leader refuses a create with a replica off the home nodes, so a
			// non-home replica gets there through a later home_nodes update.
			createHomeNodes := slices.Clone(tt.homeNodes)
			for _, node := range tt.replicas {
				if !slices.Contains(createHomeNodes, node) {
					createHomeNodes = append(createHomeNodes, node)
				}
			}
			namespaces := m.cfg.NamespacesController
			require.NoError(t, namespaces.Create(command.Namespace{Name: "acme", HomeNodes: createHomeNodes}, nsCreateIndex))
			_, err := srv.AddClass(ctx, &models.Class{Class: "acme:Books"}, &sharding.State{
				PartitioningEnabled: true,
				Physical:            map[string]sharding.Physical{"ShardA": {Name: "ShardA", BelongsToNodes: tt.replicas}},
			})
			require.NoError(t, err)
			require.NoError(t, namespaces.Update(command.Namespace{Name: "acme", HomeNodes: tt.homeNodes}))

			plan, err := srv.GetReplicationScalePlan(ctx, "acme:Books", tt.factor)
			if tt.wantErrText != "" {
				require.ErrorContains(t, err, tt.wantErrText)
				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)
				}
				return
			}
			require.NoError(t, err)
			actions := plan.ShardReplicationScaleActions["ShardA"]
			assert.ElementsMatch(t, tt.wantAdded, slices.Collect(maps.Keys(actions.AddNodes)))
			assert.ElementsMatch(t, tt.wantRemoved, slices.Collect(maps.Keys(actions.RemoveNodes)))
		})
	}
}

// TestClusterID_CommittedByRealRaftLeader drives cluster-id commit through a
// real single-node raft leader end to end (onLeaderFound -> Execute -> Apply -> commit).
func TestClusterID_CommittedByRealRaftLeader(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	addr := fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()

	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	defer srv.Close(ctx)
	require.NoError(t, srv.Open(ctx, m.indexer))
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, addr))

	require.True(t, tryNTimesWithWait(25, 200*time.Millisecond, srv.store.IsLeader),
		"node did not become raft leader")
	require.True(t, tryNTimesWithWait(10, 200*time.Millisecond, srv.Ready),
		"node did not become ready")

	// generous ceiling for a loaded CI runner; onLeaderFound commits once a leader is found
	require.True(t, tryNTimesWithWait(75, 200*time.Millisecond, func() bool {
		return srv.store.ClusterID() != ""
	}), "leader did not commit a clusterId via real raft within timeout")

	id := srv.store.ClusterID()
	require.NotEmpty(t, id)

	// Set-once under real raft: another leader commit attempt must not change it.
	srv.store.maybeCommitClusterID()
	assert.Equal(t, id, srv.store.ClusterID(),
		"clusterId must be stable once committed (set-once)")
}
