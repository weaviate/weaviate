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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWipedJoinerIsCandidate(t *testing.T) {
	tests := []struct {
		name            string
		selfRecovery    bool
		metadataOnly    bool
		lastAppliedToDB uint64
		snapIndex       uint64
		want            bool
	}{
		{name: "wiped node, feature on -> candidate", selfRecovery: true, want: true},
		{name: "feature off -> legacy eager", selfRecovery: false, want: false},
		{name: "metadata-only voter excluded", selfRecovery: true, metadataOnly: true, want: false},
		{name: "prior applied state excluded", selfRecovery: true, lastAppliedToDB: 42, want: false},
		{name: "prior snapshot excluded", selfRecovery: true, snapIndex: 7, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want,
				wipedJoinerIsCandidate(tt.selfRecovery, tt.metadataOnly, tt.lastAppliedToDB, tt.snapIndex))
		})
	}
}

func TestWipedJoinerBarrierReached(t *testing.T) {
	tests := []struct {
		name     string
		reloaded bool
		barrier  uint64
		applied  uint64
		want     bool
	}{
		{name: "no barrier yet -> not reached", barrier: 0, applied: 100, want: false},
		{name: "below barrier -> not reached", barrier: 50, applied: 49, want: false},
		{name: "at barrier -> reached", barrier: 50, applied: 50, want: true},
		{name: "past barrier -> reached", barrier: 50, applied: 80, want: true},
		{name: "already reloaded -> no", reloaded: true, barrier: 50, applied: 80, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, wipedJoinerBarrierReached(tt.reloaded, tt.barrier, tt.applied))
		})
	}
}

// A follower's commit view lags the leader mid-stream, so only a LOCAL leader may load without a barrier.
func TestWipedJoinerSelfLeaderReady(t *testing.T) {
	tests := []struct {
		name     string
		isLeader bool
		commit   uint64
		applied  uint64
		want     bool
	}{
		{name: "local leader, caught up -> ready", isLeader: true, commit: 3, applied: 3, want: true},
		{name: "follower excluded even when views match", isLeader: false, commit: 3, applied: 3, want: false},
		{name: "commit==0 (t=0 race) -> wait", isLeader: true, commit: 0, applied: 0, want: false},
		{name: "leader not yet caught up -> wait", isLeader: true, commit: 5, applied: 2, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want,
				wipedJoinerSelfLeaderReady(tt.isLeader, tt.commit, tt.applied))
		})
	}
}

func TestWipedJoinerSnapshotCoversBarrier(t *testing.T) {
	tests := []struct {
		name      string
		joined    bool
		barrier   uint64
		snapIndex uint64
		want      bool
	}{
		{name: "snapshot below barrier -> defer", joined: true, barrier: 220, snapIndex: 218, want: false},
		{name: "snapshot at barrier -> covers", joined: true, barrier: 220, snapIndex: 220, want: true},
		{name: "snapshot past barrier -> covers", joined: true, barrier: 220, snapIndex: 230, want: true},
		{name: "no barrier, joined pre-barrier leader -> covers", joined: true, barrier: 0, snapIndex: 10, want: true},
		{name: "no barrier, join still in flight -> defer", joined: false, barrier: 0, snapIndex: 10, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, wipedJoinerSnapshotCoversBarrier(tt.joined, tt.barrier, tt.snapIndex))
		})
	}
}

// Pins snapshot-tail divergence: Restore below the barrier keeps candidacy so the barrier path recovers tail classes.
func TestWipedJoinerRestoreReloadDefersBelowBarrier(t *testing.T) {
	logger, _ := logrustest.NewNullLogger()
	st := &Store{
		log:     logger,
		cfg:     Config{MetadataOnlyVoters: true},
		metrics: newStoreMetrics("n1", prometheus.NewPedanticRegistry()),
	}
	st.wipedJoinerCandidate.Store(true)
	st.SetJoinBarrier(220)

	require.False(t, st.wipedJoinerRestoreReload(218), "restore below the barrier must not reload")
	require.True(t, st.wipedJoinerCandidate.Load(), "candidacy survives a below-barrier restore")
	require.False(t, st.wipedJoinerReloaded.Load())
	require.True(t, st.wipedJoinerCandidate.Load() && !st.wipedJoinerReloaded.Load(), "applies must stay schemaOnly")

	require.True(t, st.wipedJoinerRestoreReload(220), "a later snapshot reaching the barrier completes")
	require.True(t, st.wipedJoinerReloaded.Load())
	require.False(t, st.wipedJoinerCandidate.Load())
}

func TestWipedJoinerRestoreReloadCompletesWhenCovered(t *testing.T) {
	logger, _ := logrustest.NewNullLogger()

	t.Run("snapshot at barrier reloads", func(t *testing.T) {
		st := &Store{
			log:     logger,
			cfg:     Config{MetadataOnlyVoters: true},
			metrics: newStoreMetrics("n1", prometheus.NewPedanticRegistry()),
		}
		st.wipedJoinerCandidate.Store(true)
		st.SetJoinBarrier(116)

		require.True(t, st.wipedJoinerRestoreReload(116))
		require.True(t, st.wipedJoinerReloaded.Load())
		require.False(t, st.wipedJoinerCandidate.Load())
		require.True(t, st.dbLoaded.Load())
	})

	t.Run("joined pre-barrier leader keeps legacy restore-time reload", func(t *testing.T) {
		st := &Store{
			log:     logger,
			cfg:     Config{MetadataOnlyVoters: true},
			metrics: newStoreMetrics("n1", prometheus.NewPedanticRegistry()),
		}
		st.wipedJoinerCandidate.Store(true)
		st.SetJoinBarrier(0)

		require.True(t, st.wipedJoinerRestoreReload(50))
		require.True(t, st.wipedJoinerReloaded.Load())
	})

	t.Run("join in flight defers until the barrier can arrive", func(t *testing.T) {
		st := &Store{
			log:     logger,
			cfg:     Config{MetadataOnlyVoters: true},
			metrics: newStoreMetrics("n1", prometheus.NewPedanticRegistry()),
		}
		st.wipedJoinerCandidate.Store(true)

		require.False(t, st.wipedJoinerRestoreReload(50))
		require.True(t, st.wipedJoinerCandidate.Load())
	})
}

func TestNeedsJoinBarrier(t *testing.T) {
	t.Run("un-joined candidate needs it", func(t *testing.T) {
		st := &Store{}
		st.wipedJoinerCandidate.Store(true)
		assert.True(t, st.NeedsJoinBarrier())
	})

	t.Run("satisfied once a barrier is set", func(t *testing.T) {
		logger, _ := logrustest.NewNullLogger()
		st := &Store{log: logger}
		st.wipedJoinerCandidate.Store(true)
		st.SetJoinBarrier(99)
		assert.False(t, st.NeedsJoinBarrier())
	})

	t.Run("satisfied by a joined pre-barrier leader", func(t *testing.T) {
		logger, _ := logrustest.NewNullLogger()
		st := &Store{log: logger}
		st.wipedJoinerCandidate.Store(true)
		st.SetJoinBarrier(0)
		assert.False(t, st.NeedsJoinBarrier())
	})

	t.Run("non-candidate never needs it", func(t *testing.T) {
		st := &Store{}
		assert.False(t, st.NeedsJoinBarrier())
	})

	t.Run("reloaded never needs it", func(t *testing.T) {
		st := &Store{}
		st.wipedJoinerCandidate.Store(true)
		st.wipedJoinerReloaded.Store(true)
		assert.False(t, st.NeedsJoinBarrier())
	})
}

func TestSetJoinBarrier(t *testing.T) {
	logger, _ := logrustest.NewNullLogger()

	t.Run("candidate + barrier sets barrier and joined", func(t *testing.T) {
		st := &Store{log: logger}
		st.wipedJoinerCandidate.Store(true)

		st.SetJoinBarrier(99)

		assert.True(t, st.wipedJoinerJoined.Load(), "joined existing cluster")
		assert.Equal(t, uint64(99), st.joinBarrier.Load())
	})

	t.Run("older leader (barrier 0) marks joined but leaves barrier 0", func(t *testing.T) {
		st := &Store{log: logger}
		st.wipedJoinerCandidate.Store(true)

		st.SetJoinBarrier(0)

		assert.True(t, st.wipedJoinerJoined.Load(), "still joined an existing cluster")
		assert.Equal(t, uint64(0), st.joinBarrier.Load(), "no barrier from an older leader")
	})

	t.Run("non-candidate is a no-op", func(t *testing.T) {
		st := &Store{log: logger}

		st.SetJoinBarrier(99)

		assert.False(t, st.wipedJoinerJoined.Load())
		assert.Equal(t, uint64(0), st.joinBarrier.Load())
	})

	t.Run("already reloaded is a no-op", func(t *testing.T) {
		st := &Store{log: logger}
		st.wipedJoinerCandidate.Store(true)
		st.wipedJoinerReloaded.Store(true)

		st.SetJoinBarrier(99)

		assert.False(t, st.wipedJoinerJoined.Load())
		assert.Equal(t, uint64(0), st.joinBarrier.Load())
	})
}

func TestClaimWipedJoinerReload(t *testing.T) {
	st := &Store{}

	const callers = 16
	var wins int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if st.claimWipedJoinerReload() {
				atomic.AddInt64(&wins, 1)
			}
		}()
	}
	close(start)
	wg.Wait()

	assert.Equal(t, int64(1), wins, "exactly one concurrent caller runs the reload")
	assert.False(t, st.claimWipedJoinerReload(), "a later caller never wins again")
}

// Pins X3: schemaOnly suppression must hold while a claimed reload is still in flight.
func TestForceSchemaOnlyHeldDuringInflightReload(t *testing.T) {
	st := &Store{}
	st.wipedJoinerCandidate.Store(true)

	require.True(t, st.claimWipedJoinerReload())

	forceSchemaOnly := st.wipedJoinerCandidate.Load() && !st.wipedJoinerReloaded.Load()
	require.True(t, forceSchemaOnly, "applies must stay schemaOnly until the reload COMPLETES")
}

// The completed reload releases suppression and re-enables snapshot-driven reloads.
func TestFinishWipedJoinerReloadCompletion(t *testing.T) {
	logger, _ := logrustest.NewNullLogger()
	st := &Store{
		log:     logger,
		cfg:     Config{MetadataOnlyVoters: true},
		metrics: newStoreMetrics("n1", prometheus.NewPedanticRegistry()),
	}
	st.wipedJoinerCandidate.Store(true)

	st.finishWipedJoinerReload()

	require.True(t, st.wipedJoinerReloaded.Load())
	require.False(t, st.wipedJoinerCandidate.Load(), "candidate must clear so later snapshot restores reload the DB")
	require.True(t, st.dbLoaded.Load())

	st.finishWipedJoinerReload()
	require.True(t, st.wipedJoinerReloaded.Load())
}

func TestWipedJoinerBarrierTimeout(t *testing.T) {
	t.Run("default when unset", func(t *testing.T) {
		st := &Store{}
		assert.Equal(t, wipedJoinerNoProgressTimeout, st.wipedJoinerBarrierTimeout())
	})

	t.Run("config override honoured", func(t *testing.T) {
		st := &Store{cfg: Config{WipedJoinerBarrierTimeout: 90 * time.Second}}
		assert.Equal(t, 90*time.Second, st.wipedJoinerBarrierTimeout())
	})
}

// Pins X2b: a joined candidate with no barrier must load after a bounded deadline, never wedge.
func TestWatchWipedJoinerZeroBarrierDeadline(t *testing.T) {
	logger, _ := logrustest.NewNullLogger()
	st := &Store{
		log:     logger,
		cfg:     Config{MetadataOnlyVoters: true, WipedJoinerBarrierTimeout: 100 * time.Millisecond},
		metrics: newStoreMetrics("n1", prometheus.NewPedanticRegistry()),
	}
	st.wipedJoinerCandidate.Store(true)
	st.wipedJoinerJoined.Store(true)
	st.open.Store(true)

	done := make(chan struct{})
	go func() { st.watchWipedJoiner(); close(done) }()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("watcher did not load within the zero-barrier deadline")
	}
	require.True(t, st.wipedJoinerReloaded.Load())
	require.True(t, st.dbLoaded.Load())
}

func TestWatchWipedJoinerAtTheBarrier(t *testing.T) {
	tests := []struct {
		name      string
		readFails bool
		timeout   time.Duration
	}{
		{name: "the last command drains, then applies", timeout: time.Minute},
		{name: "the log is unreadable until the timeout", readFails: true, timeout: 2 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := logrustest.NewNullLogger()
			st := &Store{
				log:     logger,
				cfg:     Config{MetadataOnlyVoters: true, WipedJoinerBarrierTimeout: tt.timeout},
				metrics: newStoreMetrics("n1", prometheus.NewPedanticRegistry()),
			}
			barrier := attachLeaderRaft(t, st).AppliedIndex()
			logs := raft.NewInmemStore()
			for i := uint64(1); i < barrier; i++ {
				require.NoError(t, logs.StoreLog(&raft.Log{Index: i, Type: raft.LogCommand}))
			}
			require.NoError(t, logs.StoreLog(&raft.Log{Index: barrier, Type: raft.LogNoop}))
			var store raft.LogStore = logs
			if tt.readFails {
				store = failingLogStore{logs}
			}
			cache, err := raft.NewLogCache(16, store)
			require.NoError(t, err)
			st.logCache = cache
			st.lastAppliedIndex.Store(barrier - 2)
			st.joinBarrier.Store(barrier)
			st.wipedJoinerJoined.Store(true)
			st.wipedJoinerCandidate.Store(true)
			st.open.Store(true)

			go st.watchWipedJoiner()
			require.Never(t, st.wipedJoinerReloaded.Load, 1200*time.Millisecond, 50*time.Millisecond)
			st.lastAppliedIndex.Store(barrier - 1)
			require.Eventually(t, st.wipedJoinerReloaded.Load, 10*time.Second, 50*time.Millisecond)
		})
	}
}

func TestNonCandidateNotSuppressed(t *testing.T) {
	st := &Store{}
	require.False(t, st.wipedJoinerCandidate.Load())
	assert.False(t, st.wipedJoinerCandidate.Load() && !st.wipedJoinerReloaded.Load())
}

func TestFSMReachedIndexWaitsForTheLastCommand(t *testing.T) {
	entries := []raft.LogType{raft.LogConfiguration, raft.LogCommand, raft.LogCommand, raft.LogNoop, raft.LogConfiguration}
	tests := []struct {
		name      string
		compacted uint64
		hole      uint64
		applied   uint64
		index     uint64
		want      bool
	}{
		{name: "the FSM is at the index", applied: 5, index: 5, want: true},
		{name: "the last command is applied", applied: 3, index: 5, want: true},
		{name: "the last command is queued", applied: 2, index: 5},
		{name: "the log does not reach the index", applied: 3, index: 6},
		{name: "a snapshot holds every command", compacted: 3, applied: 3, index: 5, want: true},
		{name: "a hole below the index", hole: 4, applied: 3, index: 5, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := NewMockStore(t, "node1", 0).store
			for r := attachLeaderRaft(t, st); r.AppliedIndex() < 5; {
				require.NoError(t, r.Barrier(5*time.Second).Error())
			}
			logs := raft.NewInmemStore()
			for i, typ := range entries {
				require.NoError(t, logs.StoreLog(&raft.Log{Index: uint64(i + 1), Type: typ}))
			}
			if tt.compacted > 0 {
				require.NoError(t, logs.DeleteRange(1, tt.compacted))
			}
			if tt.hole > 0 {
				require.NoError(t, logs.DeleteRange(tt.hole, tt.hole))
			}
			cache, err := raft.NewLogCache(16, logs)
			require.NoError(t, err)
			st.logCache = cache
			st.lastAppliedIndex.Store(tt.applied)

			got, err := st.fsmReachedIndex(tt.index)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

type failingLogStore struct{ raft.LogStore }

func (failingLogStore) GetLog(uint64, *raft.Log) error { return errors.New("disk read failed") }

// A failed read must not pass for a compacted log, because raft's applied index already covers the barrier.
func TestFSMReachedIndexFailsClosedOnALogReadError(t *testing.T) {
	st := NewMockStore(t, "node1", 0).store
	r := attachLeaderRaft(t, st)
	logs := raft.NewInmemStore()
	for i := uint64(1); i <= 3; i++ {
		require.NoError(t, logs.StoreLog(&raft.Log{Index: i, Type: raft.LogCommand}))
	}
	cache, err := raft.NewLogCache(16, failingLogStore{logs})
	require.NoError(t, err)
	st.logCache = cache

	index := r.AppliedIndex()
	require.NotZero(t, index)
	got, err := st.fsmReachedIndex(index)
	require.ErrorContains(t, err, "disk read failed")
	assert.False(t, got)

	st.logCache = nil
	_, err = st.fsmReachedIndex(index)
	require.ErrorContains(t, err, "raft log is not open")
}

// attachLeaderRaft gives store a bootstrapped single-node raft that has won its election.
func attachLeaderRaft(t *testing.T, store *Store) *raft.Raft {
	t.Helper()
	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID("node1")
	cfg.Logger = hclog.NewNullLogger()
	cfg.HeartbeatTimeout = 50 * time.Millisecond
	cfg.ElectionTimeout = 50 * time.Millisecond
	cfg.LeaderLeaseTimeout = 50 * time.Millisecond
	logs := raft.NewInmemStore()
	snapshots := raft.NewInmemSnapshotStore()
	addr, transport := raft.NewInmemTransport("")
	require.NoError(t, raft.BootstrapCluster(cfg, logs, logs, snapshots, transport,
		raft.Configuration{Servers: []raft.Server{{ID: cfg.LocalID, Address: addr}}}))

	r, err := raft.NewRaft(cfg, store, logs, logs, snapshots, transport)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Shutdown().Error()) })
	require.Eventually(t, func() bool { return r.State() == raft.Leader }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, r.Barrier(5*time.Second).Error())

	store.raft.Store(r)
	return r
}
