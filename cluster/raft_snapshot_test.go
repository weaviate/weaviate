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
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
	"github.com/weaviate/weaviate/usecases/fakes"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// TestSnapshotRestoreSchemaOnly ensures that when restoring a snapshot we correctly restore the state of the schema
// without impacting the underlying database if it has integrated changes already
func TestSnapshotRestoreSchemaOnly(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	addr := fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)

	// Open
	m.indexer.On("Open", Anything).Return(nil)
	assert.Nil(t, srv.Open(ctx, m.indexer))

	// Ensure Raft starts and a leader is elected
	assert.Nil(t, srv.store.Notify(m.cfg.NodeID, addr))
	assert.Nil(t, srv.WaitUntilDBRestored(ctx, time.Second*1, make(chan struct{})))
	assert.True(t, tryNTimesWithWait(20, time.Millisecond*200, srv.store.IsLeader))
	assert.True(t, tryNTimesWithWait(10, time.Millisecond*200, srv.Ready))

	// DeleteClass
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.indexer.On("DeleteClass", Anything).Return(nil)
	m.replicationFSM.On("DeleteReplicationsByCollection", Anything).Return(nil)
	_, err := srv.DeleteClass(ctx, "C")
	assert.Nil(t, err)

	// Add a class C with a tenant T0 with state S0
	m.indexer.On("AddClass", Anything).Return(nil)
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	cls := &models.Class{
		Class:              "C",
		MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
	}
	// Get a shema reader to verify our schema operation are working
	schemaReader := srv.SchemaReader()
	ss := &sharding.State{PartitioningEnabled: true, Physical: map[string]sharding.Physical{"T0": {Name: "T0", Status: "S0"}}}
	_, err = srv.AddClass(ctx, cls, ss)
	assert.Nil(t, err)
	assert.Equal(t, schemaReader.ClassEqual(cls.Class), cls.Class)
	assert.Equal(t, "S0", getTenantStatus(t, schemaReader, cls.Class, "T0"))

	// Create a snapshot here with the class and the tenant existing
	assert.Nil(t, srv.store.raft.Load().Barrier(2*time.Second).Error())
	assert.Nil(t, srv.store.raft.Load().Snapshot().Error())

	m.indexer.On("DeleteTenants", Anything, Anything).Return(nil)
	m.replicationFSM.On("DeleteReplicationsByTenants", Anything, Anything).Return(nil)
	// Now let's drop the tenant T0 (this will be a log entry and not included in the snapshot)
	_, err = srv.DeleteTenants(ctx, cls.Class, &api.DeleteTenantsRequest{Tenants: []string{"T0"}})
	require.NoError(t, err)

	// Now re-add the tenant T0 with state S1
	m.indexer.On("AddTenants", Anything, Anything).Return(nil)
	_, err = srv.AddTenants(ctx, cls.Class, &api.AddTenantsRequest{
		ClusterNodes: []string{"Node-1"},
		Tenants:      []*api.Tenant{{Name: "T0", Status: "S1"}},
	})
	require.NoError(t, err)
	assert.Equal(t, "S1", getTenantStatus(t, schemaReader, cls.Class, "T0"))

	// close service
	m.indexer.On("Close", Anything).Return(nil)
	assert.Nil(t, srv.Close(ctx))
	m.indexer.AssertExpectations(t)

	// Create a new FSM that will restore from it's state from the disk (using snapshot and logs)
	s := NewFSM(m.cfg, prometheus.NewPedanticRegistry())
	m.store = &s
	// We refresh the mock schema to ensure that we can assert no calls except Open are sent to the database
	m.indexer = fakes.NewMockSchemaExecutor()
	// NewRaft will try to restore from any snapshot it can find on disk
	srv = NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	// Ensure raft starts and a leader is elected. The DB is opened before the
	// snapshot and logs replay the schema, so the schema must still be empty at
	// that point — the index set is derived from the schema, so nothing is
	// materialized before replay.
	classesAtOpen := -1
	m.indexer.On("Open", Anything).Run(func(mock.Arguments) {
		classesAtOpen = m.store.SchemaReader().Len()
	}).Return(nil)
	// shall be called because of restoring from snapshot
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return().Once()
	assert.Nil(t, srv.Open(ctx, m.indexer))
	assert.Nil(t, srv.store.Notify(m.cfg.NodeID, addr))
	assert.Nil(t, srv.WaitUntilDBRestored(ctx, time.Second*1, make(chan struct{})))
	assert.True(t, tryNTimesWithWait(10, time.Millisecond*200, srv.Ready))
	tryNTimesWithWait(20, time.Millisecond*100, srv.store.IsLeader)

	// Ensure that the class has been restored and that the tenant is present with the right state
	schemaReader = srv.SchemaReader()
	assert.Equal(t, cls.Class, schemaReader.ClassEqual(cls.Class))
	assert.Equal(t, "S1", getTenantStatus(t, schemaReader, cls.Class, "T0"))
	assert.Equal(t, 0, classesAtOpen, "schema must be empty when the DB is opened on restart")

	// Ensure there was no supplementary call to the underlying DB as we were just recovering the schema
	m.indexer.AssertExpectations(t)
}

// TestSnapshotRestoreReloadsDBBeforeWaitToRestoreDB pins the startup ordering
// that decides where progress logging can live. On a node restarting with a
// snapshot, the DB reload runs inside raft.NewRaft, inside Store.Open —
// before the caller can invoke WaitToRestoreDB. So WaitToRestoreDB returns
// having logged nothing, and only the tracker inside reloadDBFromSchema can
// report that load.
func TestSnapshotRestoreReloadsDBBeforeWaitToRestoreDB(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	addr := fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)

	// Seed a node: one class, then snapshot as the last raft entry so the
	// reopen restores through the snapshot path.
	m.indexer.On("Open", Anything).Return(nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, addr))
	require.NoError(t, srv.WaitUntilDBRestored(ctx, time.Second, make(chan struct{})))
	require.True(t, tryNTimesWithWait(20, time.Millisecond*200, srv.store.IsLeader))

	// With telemetry on, onLeaderFound commits a cluster-ID entry up to a second
	// after leadership. Let it land before the snapshot.
	if m.cfg.TelemetryEnabled {
		require.True(t, tryNTimesWithWait(30, time.Millisecond*200, func() bool {
			return srv.store.ClusterID() != ""
		}), "background cluster-ID command was never committed")
	}

	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.indexer.On("AddClass", Anything).Return(nil)
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	cls := &models.Class{Class: "C", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}
	ss := &sharding.State{PartitioningEnabled: true, Physical: map[string]sharding.Physical{"T0": {Name: "T0", Status: "S0"}}}
	_, err := srv.AddClass(ctx, cls, ss)
	require.NoError(t, err)

	require.NoError(t, srv.store.raft.Load().Barrier(2*time.Second).Error())
	require.NoError(t, srv.store.raft.Load().Snapshot().Error())

	lastCmd, err := srv.store.LastAppliedCommand()
	require.NoError(t, err)
	require.LessOrEqual(t, lastCmd, lastSnapshotIndex(srv.store.snapshotStore),
		"a command was committed after the snapshot, so the reopen would take the log-replay path")

	m.indexer.On("Close", Anything).Return(nil)
	require.NoError(t, srv.Close(ctx))

	// Reopen from disk. TriggerSchemaUpdateCallbacks runs inside the reload,
	// so it records whether Open had already returned at that moment.
	s := NewFSM(m.cfg, prometheus.NewPedanticRegistry())
	m.store = &s
	m.indexer = fakes.NewMockSchemaExecutor()
	srv = NewRaft(mocks.NewMockNodeSelector(), m.store, nil)

	logHook := logrustest.NewLocal(m.logger)
	countMsg := func(msg string) int {
		n := 0
		for _, e := range logHook.AllEntries() {
			if e.Message == msg {
				n++
			}
		}
		return n
	}

	var openReturned, reloadRanDuringOpen atomic.Bool
	m.indexer.On("Open", Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Run(func(mock.Arguments) {
		reloadRanDuringOpen.Store(!openReturned.Load())
	}).Return()

	require.NoError(t, srv.Open(ctx, m.indexer))
	openReturned.Store(true)

	m.indexer.AssertCalled(t, "TriggerSchemaUpdateCallbacks")
	assert.True(t, reloadRanDuringOpen.Load(),
		"the snapshot-path reload must run inside Open, via raft.NewRaft restoring the FSM")
	assert.True(t, m.store.dbLoaded.Load(),
		"the DB must be fully loaded by the time Open returns")
	assert.Equal(t, 1, countMsg("local DB loaded from schema"),
		"the tracker inside reloadDBFromSchema is what reported this load")

	require.NoError(t, srv.WaitUntilDBRestored(ctx, time.Second, make(chan struct{})))
	assert.Equal(t, 0, countMsg("waiting for database to be restored"),
		"WaitToRestoreDB never logs on this path: the load finished before it was called")

	m.indexer.On("Close", Anything).Return(nil)
	require.NoError(t, srv.Close(ctx))
}

func TestForcedOneNodeRecoveryKeepsTheAppliedIndex(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	m.indexer.On("Open", Anything).Return(nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
	require.True(t, tryNTimesWithWait(20, time.Millisecond*200, srv.store.IsLeader))
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.indexer.On("AddClass", Anything).Return(nil)
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	ss := &sharding.State{PartitioningEnabled: true, Physical: map[string]sharding.Physical{"T0": {Name: "T0", Status: "S0"}}}
	version, err := srv.AddClass(ctx, &models.Class{Class: "C", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}, ss)
	require.NoError(t, err)
	m.indexer.On("Close", Anything).Return(nil)
	require.NoError(t, srv.Close(ctx))

	m.cfg.EnableOneNodeRecovery, m.cfg.ForceOneNodeRecovery = true, true
	s := NewFSM(m.cfg, prometheus.NewPedanticRegistry())
	srv = NewRaft(mocks.NewMockNodeSelector(), &s, nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	t.Cleanup(func() { require.NoError(t, srv.Close(ctx)) })
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, s.WaitForAppliedIndex(canceled, time.Millisecond, version))
}

type openHook struct{ fire func() }

func (openHook) Levels() []logrus.Level { return logrus.AllLevels }

func (h openHook) Fire(e *logrus.Entry) error {
	if e.Data["action"] == "replace_states_node_name" {
		h.fire()
	}
	return nil
}

// The hook holds Open after raft has started, while a command is queued but still inside the FSM.
func TestOpenDoesNotCountAQueuedCommandAsApplied(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	m.indexer.On("Open", Anything).Return(nil)
	m.indexer.On("Close", Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.indexer.On("AddClass", Anything).Return(nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
	require.True(t, tryNTimesWithWait(20, time.Millisecond*200, srv.store.IsLeader))
	require.NoError(t, srv.Close(ctx))

	m.cfg.NodeID = "Node-2"
	m.cfg.EnableOneNodeRecovery, m.cfg.ForceOneNodeRecovery = true, true
	s := NewFSM(m.cfg, prometheus.NewPedanticRegistry())
	srv = NewRaft(mocks.NewMockNodeSelector(), &s, nil)

	inFSM, release := make(chan struct{}), make(chan struct{})
	m.parser.On("ParseClass", mock.Anything).Run(func(mock.Arguments) {
		close(inFSM)
		<-release
	}).Return(nil)
	var queued raft.ApplyFuture
	m.logger.AddHook(openHook{fire: func() {
		require.True(t, tryNTimesWithWait(100, 100*time.Millisecond, s.IsLeader))
		ss := &sharding.State{PartitioningEnabled: true, Physical: map[string]sharding.Physical{"T0": {Name: "T0", Status: "S0"}}}
		rn := s.raft.Load()
		queued = rn.Apply(cmdAsBytes("C", api.ApplyRequest_TYPE_ADD_CLASS, api.AddClassRequest{Class: &models.Class{Class: "C", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}, State: ss}, nil), 0)
		<-inFSM
		require.Eventually(t, func() bool { return rn.AppliedIndex() >= rn.LastIndex() }, 10*time.Second, 10*time.Millisecond)
	}})

	require.NoError(t, srv.Open(ctx, m.indexer))
	t.Cleanup(func() { require.NoError(t, srv.Close(ctx)) })
	version := s.raft.Load().LastIndex()
	applied := s.lastAppliedIndex.Load()
	close(release)
	require.NotNil(t, queued)
	require.NoError(t, queued.Error())
	require.Equal(t, version, queued.Index())
	require.Less(t, applied, version, "the FSM had not run the command yet")
	require.Eventually(t, func() bool { return s.lastAppliedIndex.Load() == version }, 10*time.Second, 10*time.Millisecond)
}

// raft falls back to an older snapshot when it cannot open the newest one.
func TestOpenFallsBackToAnOlderSnapshot(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	m.indexer.On("Open", Anything).Return(nil)
	m.indexer.On("Close", Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.indexer.On("AddClass", Anything).Return(nil)
	release := make(chan struct{})
	var restarted atomic.Bool
	m.parser.On("ParseClass", mock.Anything).Run(func(args mock.Arguments) {
		if restarted.Load() && args.Get(0).(*models.Class).Class == "C2" {
			<-release
		}
	}).Return(nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
	require.True(t, tryNTimesWithWait(20, time.Millisecond*200, srv.store.IsLeader))
	for _, class := range []string{"C1", "C2"} {
		ss := &sharding.State{PartitioningEnabled: true, Physical: map[string]sharding.Physical{"T0": {Name: "T0", Status: "S0"}}}
		_, err := srv.AddClass(ctx, &models.Class{Class: class, MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}, ss)
		require.NoError(t, err)
		require.NoError(t, srv.store.ForceSnapshot())
	}
	snaps, err := srv.store.snapshotStore.List()
	require.NoError(t, err)
	require.Len(t, snaps, 2)
	require.NoError(t, srv.Close(ctx))
	newest, older := snaps[0], snaps[1]
	require.Greater(t, newest.Index, older.Index)
	require.NoError(t, os.WriteFile(filepath.Join(m.cfg.WorkDir, "snapshots", newest.ID, "state.bin"), []byte("corrupt"), 0o600))

	restarted.Store(true)
	s := NewFSM(m.cfg, prometheus.NewPedanticRegistry())
	srv = NewRaft(mocks.NewMockNodeSelector(), &s, nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	t.Cleanup(func() { require.NoError(t, srv.Close(ctx)) })
	applied, loaded := s.lastAppliedIndex.Load(), s.dbLoaded.Load()
	close(release)
	assert.Equal(t, older.Index, applied, "C2 has not been replayed yet")
	assert.False(t, loaded, "the DB must load only once C2 is in the schema")
	require.Eventually(t, func() bool { return s.dbLoaded.Load() && s.lastAppliedIndex.Load() >= newest.Index }, 10*time.Second, 10*time.Millisecond)
	require.NotNil(t, s.SchemaReader().ReadOnlyClass("C2"))
}

func getTenantStatus(t *testing.T, schemaReader interface{}, className, tenantName string) string {
	type schemaReaderWithRead interface {
		Read(className string, retryIfClassNotFound bool, readerFunc func(*models.Class, *sharding.State) error) error
	}

	reader, ok := schemaReader.(schemaReaderWithRead)
	if !ok {
		t.Fatalf("schemaReader does not have Read method")
	}

	var tenantStatus string

	err := reader.Read(className, true, func(_ *models.Class, state *sharding.State) error {
		if state == nil {
			return fmt.Errorf("no sharding state found for class %s", className)
		}

		physical, exists := state.Physical[tenantName]
		if !exists {
			return fmt.Errorf("tenant %s	 not found in class %s", tenantName, className)
		}

		tenantStatus = physical.Status
		return nil
	})

	require.NoError(t, err)
	return tenantStatus
}
