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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/hashicorp/raft"
	raftbolt "github.com/hashicorp/raft-boltdb/v2"
	raftmocks "github.com/weaviate/weaviate/cluster/mocks"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/utils"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
	"github.com/weaviate/weaviate/usecases/fakes"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func TestStoreOpenLatchesStartedWithoutRaftState(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	s := NewFSM(m.cfg, prometheus.NewPedanticRegistry())
	m.store = &s
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	t.Cleanup(func() { require.NoError(t, srv.Close(ctx)) })

	require.True(t, srv.store.startedWithoutRaftState.Load())
}

type ctxRecordingIndexer struct {
	*fakes.MockSchemaExecutor
	ctx     context.Context
	dropped []string
	events  []string
}

func (r *ctxRecordingIndexer) DropOrphanedClass(_ context.Context, class string, _ bool) error {
	r.dropped = append(r.dropped, class)
	r.events = append(r.events, "drop "+class)
	return nil
}

func wipedJoinerMarkerExists(t *testing.T, st *Store) bool {
	t.Helper()
	_, err := os.Stat(filepath.Join(st.cfg.WorkDir, wipedJoinerMarker))
	if errors.Is(err, fs.ErrNotExist) {
		return false
	}
	require.NoError(t, err)
	return true
}

func (r *ctxRecordingIndexer) ReloadLocalDB(ctx context.Context, all []cmd.UpdateClassRequest) error {
	r.ctx = ctx
	return r.MockSchemaExecutor.ReloadLocalDB(ctx, all)
}

func TestReloadDBFromSchemaTagsStartedWithoutRaftState(t *testing.T) {
	for _, started := range []bool{true, false} {
		t.Run(fmt.Sprintf("started_without_raft_state=%v", started), func(t *testing.T) {
			ms := NewMockStore(t, fmt.Sprintf("reload-ctx-%v", started), utils.MustGetFreeTCPPort())
			rec := &ctxRecordingIndexer{MockSchemaExecutor: fakes.NewMockSchemaExecutor()}
			cfg := ms.cfg
			cfg.DB = rec
			replicationFSM := schema.NewMockreplicationFSM(t)
			replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()
			replicationFSM.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
			st := NewFSM(cfg, prometheus.NewPedanticRegistry())
			st.schemaManager.SetReplicationFSM(replicationFSM)
			require.NoError(t, st.init())
			rec.On("TriggerSchemaUpdateCallbacks").Return()
			st.startedWithoutRaftState.Store(started)

			st.reloadDBFromSchema(false)

			require.NotNil(t, rec.ctx)
			require.Equal(t, started, enterrors.IsStartedWithoutRaftState(rec.ctx))
		})
	}
}

// TestWipedJoinerFallbackReloadsMarkALaggingSchema: only a reload before the
// join barrier is reached may run on a schema older than the node's data.
func TestWipedJoinerFallbackReloadsMarkALaggingSchema(t *testing.T) {
	tests := []struct {
		name        string
		barrier     uint64
		reload      func(st *Store)
		wantLagging bool
	}{
		{name: "join barrier reached", reload: func(st *Store) { st.finishWipedJoinerReload(false) }},
		{name: "snapshot covering the join barrier", barrier: 3, reload: func(st *Store) { st.wipedJoinerRestoreReload(5) }},
		{name: "snapshot from a leader that sent no barrier", reload: func(st *Store) { st.wipedJoinerRestoreReload(5) }, wantLagging: true},
		{name: "no barrier before the deadline", reload: func(st *Store) { st.watchWipedJoiner() }, wantLagging: true},
		{name: "barrier not reached before the timeout", barrier: 1 << 40, reload: func(st *Store) { st.watchWipedJoiner() }, wantLagging: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ms := NewMockStore(t, "lagging-reload", utils.MustGetFreeTCPPort())
			rec := &ctxRecordingIndexer{MockSchemaExecutor: fakes.NewMockSchemaExecutor()}
			cfg := ms.cfg
			cfg.DB = rec
			cfg.WipedJoinerBarrierTimeout = 100 * time.Millisecond
			replicationFSM := schema.NewMockreplicationFSM(t)
			replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()
			replicationFSM.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
			st := NewFSM(cfg, prometheus.NewPedanticRegistry())
			st.schemaManager.SetReplicationFSM(replicationFSM)
			require.NoError(t, st.init())
			rec.On("TriggerSchemaUpdateCallbacks").Return()
			require.NoError(t, os.WriteFile(filepath.Join(cfg.WorkDir, wipedJoinerMarker), nil, 0o644))
			st.wipedJoinerCandidate.Store(true)
			st.wipedJoinerJoined.Store(true)
			st.joinBarrier.Store(tt.barrier)
			st.open.Store(true)

			tt.reload(&st)

			require.True(t, st.wipedJoinerReloaded.Load())
			require.NotNil(t, rec.ctx)
			require.Equal(t, tt.wantLagging, schema.IsLaggingSchema(rec.ctx))
			require.Equal(t, tt.wantLagging, st.wipedJoinerLagged.Load())
			require.Equal(t, tt.wantLagging, wipedJoinerMarkerExists(t, &st), "the marker outlives a lagging load only")
		})
	}
}

// TestStoreOpenResumesAWipedStart: a wiped joiner that restarts before its DB
// loaded catches up to a join barrier again instead of loading at its log end.
func TestStoreOpenResumesAWipedStart(t *testing.T) {
	source := NewMockStore(t, "resume-source", utils.MustGetFreeTCPPort())
	setupTestSchema(t, source)
	sink := &raftmocks.SnapshotSink{Buffer: bytes.NewBuffer(nil)}
	snapshot, err := source.store.Snapshot()
	require.NoError(t, err)
	require.NoError(t, snapshot.Persist(sink))

	tests := []struct {
		name          string
		selfRecovery  bool
		metadataOnly  bool
		state         string // RAFT state left by the previous start: "", "log" or "snapshot"
		marker        bool
		markerIsDir   bool
		wantErr       bool
		wantCandidate bool
		wantMarker    bool
	}{
		{name: "wiped start writes the marker", selfRecovery: true, wantCandidate: true, wantMarker: true},
		{name: "wiped start fails when the marker can't be written", selfRecovery: true, markerIsDir: true, wantErr: true},
		{name: "restart with the marker resumes the wiped start", selfRecovery: true, state: "log", marker: true, wantCandidate: true, wantMarker: true},
		{name: "restart from a snapshot with the marker loads nothing", selfRecovery: true, state: "snapshot", marker: true, wantCandidate: true, wantMarker: true},
		{name: "restart without the marker", selfRecovery: true, state: "log"},
		{name: "restart from a snapshot without the marker loads it", selfRecovery: true, state: "snapshot"},
		{name: "start without self-recovery writes no marker"},
		{name: "marker resumes the wiped start with self-recovery turned off since", state: "log", marker: true, wantCandidate: true, wantMarker: true},
		{name: "marker ignored on a metadata-only voter", selfRecovery: true, metadataOnly: true, state: "log", marker: true, wantMarker: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			switch tt.state {
			case "log":
				logs, err := raftbolt.NewBoltStore(filepath.Join(dir, raftDBName))
				require.NoError(t, err)
				require.NoError(t, logs.StoreLog(&raft.Log{Index: 1, Term: 1, Type: raft.LogCommand, Data: []byte("x")}))
				require.NoError(t, logs.Close())
			case "snapshot":
				snapshots, err := raft.NewFileSnapshotStore(dir, 3, nil)
				require.NoError(t, err)
				snap, err := snapshots.Create(raft.SnapshotVersionMax, 5, 1, raft.Configuration{}, 1, nil)
				require.NoError(t, err)
				_, err = snap.Write(sink.Buffer.Bytes())
				require.NoError(t, err)
				require.NoError(t, snap.Close())
			}
			path := filepath.Join(dir, wipedJoinerMarker)
			if tt.marker {
				require.NoError(t, os.WriteFile(path, nil, 0o644))
			}
			if tt.markerIsDir {
				require.NoError(t, os.Mkdir(path, 0o755))
			}
			// Two expected voters: no election, so only a restored snapshot loads the DB.
			m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort(), func(c *Config) {
				c.WorkDir = dir
				c.SelfRecoveryEnabled = tt.selfRecovery
				c.MetadataOnlyVoters = tt.metadataOnly
				c.BootstrapExpect = 2
			})
			m.parser.On("ParseClass", mock.Anything).Return(nil)
			m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			m.indexer.On("RestoreClassDir", mock.Anything).Return(nil)
			m.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
			m.indexer.On("AddClass", mock.Anything).Return(nil)
			m.indexer.On("Open", mock.Anything).Return(nil)
			m.indexer.On("Close", mock.Anything).Return(nil)
			srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)

			err := srv.Open(ctx, m.indexer)
			if tt.wantErr {
				require.Error(t, err)
				require.NoError(t, m.store.raftTransport.Close())
				return
			}
			require.NoError(t, err)
			st := srv.store

			require.Equal(t, tt.wantCandidate, st.wipedJoinerCandidate.Load())
			require.Equal(t, tt.wantCandidate, st.NeedsJoinBarrier())
			require.Equal(t, tt.wantCandidate || tt.state == "", st.startedWithoutRaftState.Load())
			require.Equal(t, tt.wantMarker, wipedJoinerMarkerExists(t, st))
			if tt.state == "snapshot" {
				require.Equal(t, !tt.wantCandidate, st.dbLoaded.Load(), "loaded at the snapshot")
			}

			// Closed before the watcher saw the store open, it must still stop.
			closeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			require.NoError(t, srv.Close(closeCtx))
			if done := st.wipedJoinerDone; done != nil {
				select {
				case <-done:
				default:
					t.Fatal("wiped-joiner watcher outlived Close")
				}
			}
		})
	}
}

func classCmd(t *testing.T, class string, typ cmd.ApplyRequest_Type) []byte {
	t.Helper()
	if typ == cmd.ApplyRequest_TYPE_DELETE_CLASS {
		return cmdAsBytes(class, typ, nil, nil)
	}
	return cmdAsBytes(class, typ, cmd.AddClassRequest{Class: &models.Class{Class: class}, State: &sharding.State{}}, nil)
}

func newWipedJoinerApplyStore(t *testing.T) (*Store, *ctxRecordingIndexer) {
	t.Helper()
	rec := &ctxRecordingIndexer{MockSchemaExecutor: fakes.NewMockSchemaExecutor()}
	ms := NewMockStore(t, "wiped", 0, func(c *Config) { c.DB = rec })
	ms.parser.On("ParseClass", mock.Anything).Return(nil)
	ms.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()
	ms.replicationFSM.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	ms.replicationFSM.EXPECT().DeleteReplicationsByCollection(mock.Anything).Return(nil).Maybe()
	rec.On("TriggerSchemaUpdateCallbacks").Return()
	rec.On("AddClass", mock.Anything).Run(func(args mock.Arguments) {
		rec.events = append(rec.events, "add "+args.Get(0).(cmd.AddClassRequest).Class.Class)
	}).Return(nil).Maybe()
	rec.On("DeleteClass", mock.Anything).Run(func(args mock.Arguments) {
		rec.events = append(rec.events, "delete "+args.String(0))
	}).Return(nil).Maybe()
	require.NoError(t, os.WriteFile(filepath.Join(ms.cfg.WorkDir, wipedJoinerMarker), nil, 0o644))
	ms.store.wipedJoinerCandidate.Store(true)
	return ms.store, rec
}

func applyAt(t *testing.T, st *Store, index uint64, data []byte) {
	t.Helper()
	resp, ok := st.Apply(&raft.Log{Index: index, Type: raft.LogCommand, Data: data}).(Response)
	require.True(t, ok)
	require.NoError(t, resp.Error)
}

// TestResumedWipedStartLoadsAtTheBarrier: the data may already hold the entries
// between the log end and the barrier, so they stay schema-only, and the DB
// loads once, at the barrier.
func TestResumedWipedStartLoadsAtTheBarrier(t *testing.T) {
	const logEnd = 2
	addA, addB := classCmd(t, "A", cmd.ApplyRequest_TYPE_ADD_CLASS), classCmd(t, "B", cmd.ApplyRequest_TYPE_ADD_CLASS)
	addX, delX := classCmd(t, "X", cmd.ApplyRequest_TYPE_ADD_CLASS), classCmd(t, "X", cmd.ApplyRequest_TYPE_DELETE_CLASS)
	tests := []struct {
		name        string
		entries     [][]byte // the barrier is the last one
		wantDropped []string
	}{
		{name: "class deleted before the barrier", entries: [][]byte{addA, addX, delX, addB}, wantDropped: []string{"X"}},
		{name: "class deleted and created again before the barrier", entries: [][]byte{addA, addX, delX, addX, addB}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st, rec := newWipedJoinerApplyStore(t)
			st.lastAppliedIndexToDB.Store(logEnd)
			barrier := uint64(len(tt.entries))
			st.SetJoinBarrier(barrier)

			for i, data := range tt.entries {
				index := uint64(i + 1)
				applyAt(t, st, index, data)
				if index < barrier {
					require.Nil(t, rec.ctx, "loaded at %d, before the barrier", index)
				}
			}

			require.NotNil(t, rec.ctx, "no load at the barrier")
			require.False(t, schema.IsLaggingSchema(rec.ctx))
			require.True(t, st.dbLoaded.Load())
			require.Equal(t, tt.wantDropped, rec.dropped)
			require.False(t, wipedJoinerMarkerExists(t, st))
			rec.AssertNotCalled(t, "DeleteClass", mock.Anything)
			rec.AssertNotCalled(t, "AddClass", mock.Anything)
		})
	}
}

// TestFallbackLoadDropsOrphansAtTheBarrier: a fallback load keeps orphans, as its
// schema may be older than the data; they go once the log reached the barrier,
// before the next entry can create one again.
func TestFallbackLoadDropsOrphansAtTheBarrier(t *testing.T) {
	addA, addB, addC := classCmd(t, "A", cmd.ApplyRequest_TYPE_ADD_CLASS), classCmd(t, "B", cmd.ApplyRequest_TYPE_ADD_CLASS), classCmd(t, "C", cmd.ApplyRequest_TYPE_ADD_CLASS)
	addX, delX := classCmd(t, "X", cmd.ApplyRequest_TYPE_ADD_CLASS), classCmd(t, "X", cmd.ApplyRequest_TYPE_DELETE_CLASS)
	tests := []struct {
		name       string
		barrier    uint64
		late       uint64   // a barrier set after the fallback load
		after      [][]byte // applied after the fallback load, from index 3
		indexes    []uint64 // of after, when not consecutive
		wantEvents []string
		wantMarker bool
	}{
		{name: "barrier reached", barrier: 4, after: [][]byte{addA, addB, addC}, wantEvents: []string{"add A", "add B", "drop X", "add C"}},
		{name: "class created again before the barrier", barrier: 4, after: [][]byte{addX, addB, addC}, wantEvents: []string{"add X", "add B", "add C"}},
		{name: "class created again right after the barrier", barrier: 4, after: [][]byte{addA, addB, addX}, wantEvents: []string{"add A", "add B", "drop X", "add X"}},
		// A configuration change, say, never reaches the store.
		{name: "barrier on an entry the store doesn't see", barrier: 4, after: [][]byte{addA, addX}, indexes: []uint64{3, 5}, wantEvents: []string{"add A", "drop X", "add X"}},
		{name: "barrier not reached", barrier: 6, after: [][]byte{addA, addB, addC}, wantEvents: []string{"add A", "add B", "add C"}, wantMarker: true},
		{name: "no barrier", after: [][]byte{addA, addB, addC}, wantEvents: []string{"add A", "add B", "add C"}, wantMarker: true},
		{name: "barrier set after the fallback load", late: 4, after: [][]byte{addA, addB, addX}, wantEvents: []string{"add A", "add B", "drop X", "add X"}},
		{name: "barrier sent again after the fallback load", barrier: 4, late: 9, after: [][]byte{addA, addB, addX}, wantEvents: []string{"add A", "add B", "drop X", "add X"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st, rec := newWipedJoinerApplyStore(t)
			st.joinBarrier.Store(tt.barrier)
			applyAt(t, st, 1, addX)
			applyAt(t, st, 2, delX)

			st.finishWipedJoinerReload(true)
			require.Empty(t, rec.events, "a fallback load keeps orphans")
			if tt.late != 0 {
				st.SetJoinBarrier(tt.late)
			}

			for i, data := range tt.after {
				index := uint64(i + 3)
				if tt.indexes != nil {
					index = tt.indexes[i]
				}
				applyAt(t, st, index, data)
			}

			require.Equal(t, tt.wantEvents, rec.events)
			require.Equal(t, tt.wantMarker, wipedJoinerMarkerExists(t, st))
		})
	}
}

// TestWipedJoinerLoadBelowTheLogEnd: a resumed start that loads before its log
// end applies the entries after its load to the DB.
func TestWipedJoinerLoadBelowTheLogEnd(t *testing.T) {
	const logEnd = 5
	addA, addB := classCmd(t, "A", cmd.ApplyRequest_TYPE_ADD_CLASS), classCmd(t, "B", cmd.ApplyRequest_TYPE_ADD_CLASS)
	addX, delX := classCmd(t, "X", cmd.ApplyRequest_TYPE_ADD_CLASS), classCmd(t, "X", cmd.ApplyRequest_TYPE_DELETE_CLASS)
	tests := []struct {
		name    string
		barrier uint64
		load    func(st *Store)
	}{
		{name: "fallback load", load: func(st *Store) { st.finishWipedJoinerReload(true) }},
		{name: "barrier below the log end", barrier: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st, rec := newWipedJoinerApplyStore(t)
			require.NoError(t, st.init())
			t.Cleanup(func() { require.NoError(t, st.raftTransport.Close()) })
			for i := uint64(1); i <= logEnd; i++ {
				require.NoError(t, st.logStore.StoreLog(&raft.Log{Index: i, Term: 1, Type: raft.LogCommand, Data: []byte("x")}))
			}
			st.lastAppliedIndexToDB.Store(logEnd)
			if tt.barrier > 0 {
				st.SetJoinBarrier(tt.barrier)
			}
			applyAt(t, st, 1, addA)
			applyAt(t, st, 2, addB)
			if tt.load != nil {
				tt.load(st)
			}
			require.True(t, st.wipedJoinerReloaded.Load())

			applyAt(t, st, 3, addX)
			applyAt(t, st, 4, delX)

			require.Equal(t, []string{"add X", "delete X"}, rec.events)
		})
	}
}
