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
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	raftbolt "github.com/hashicorp/raft-boltdb/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	googleproto "google.golang.org/protobuf/proto"

	"github.com/weaviate/weaviate/cluster/fsm"
	"github.com/weaviate/weaviate/cluster/mocks"
	api "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/raftauth"
	"github.com/weaviate/weaviate/cluster/replication"
	replicationmetrics "github.com/weaviate/weaviate/cluster/replication/metrics"
	"github.com/weaviate/weaviate/cluster/resolver"
	"github.com/weaviate/weaviate/cluster/rpc"
	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/cluster/utils"
	clustermocks "github.com/weaviate/weaviate/usecases/cluster/mocks"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

const testRaftAuthSecret = "test-raft-auth-secret-0123456789abcdef"

func TestRaftAuthLevelApply(t *testing.T) {
	t.Run("a raise writes raft.db and then publishes", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		st := ms.store
		openTestLogStore(t, st)
		// The guard logs the raise right after it publishes it. The hook reads
		// raft.db at that moment, on the apply goroutine. A missing key reads
		// as 0.
		var onDisk []uint64
		ms.logger.AddHook(&raiseHook{onRaise: func() {
			level, _ := st.logStore.GetUint64(raftAuthLevelKey)
			onDisk = append(onDisk, level)
		}})

		require.NoError(t, applyAuthLevel(t, st, 1).Error)
		require.Equal(t, []uint64{1}, onDisk)
		require.Equal(t, uint32(1), st.authGuard.Agreed())
	})

	t.Run("the weaviate_raft_auth_level gauge follows the seeded and raised level", func(t *testing.T) {
		dir := t.TempDir()
		writeStoredAuthLevel(t, dir, 1)
		seeded, reg := newRaftAuthStore(t, testRaftAuthSecret, false, func(c *Config) { c.WorkDir = dir })
		openTestLogStore(t, seeded.store)
		requireLevelGauges(t, reg, 1, 1)

		raised, reg := newRaftAuthStore(t, testRaftAuthSecret, false)
		openTestLogStore(t, raised.store)
		requireLevelGauges(t, reg, 0, 0)
		require.NoError(t, applyAuthLevel(t, raised.store, 1).Error)
		requireLevelGauges(t, reg, 1, 1)
	})

	t.Run("with RAFT_AUTH_DISABLE_ENFORCEMENT, a raise to 1 writes 1 and sets only the agreed gauge to 1, and no legacy connection closes", func(t *testing.T) {
		ms, reg := newRaftAuthStore(t, testRaftAuthSecret, true)
		st := ms.store
		initTestStore(t, st)
		legacy, err := net.Dial("tcp", string(st.raftTransport.LocalAddr()))
		require.NoError(t, err)
		defer legacy.Close()
		_, err = legacy.Write([]byte{0}) // raft's AppendEntries type byte
		require.NoError(t, err)

		require.NoError(t, applyAuthLevel(t, st, 1).Error)
		require.Equal(t, uint64(1), storedAuthLevel(t, st))
		requireLevelGauges(t, reg, 1, 0)

		require.NoError(t, legacy.SetReadDeadline(time.Now().Add(500*time.Millisecond)))
		_, err = legacy.Read(make([]byte, 1))
		var ne net.Error
		require.True(t, errors.As(err, &ne) && ne.Timeout(), "the legacy connection is still open: %v", err)
	})

	t.Run("a failed write leaves the level unraised and returns the error in ret.Error", func(t *testing.T) {
		ms, reg := newRaftAuthStore(t, testRaftAuthSecret, false)
		st := ms.store
		require.NoError(t, st.openLogStore())
		require.NoError(t, st.logStore.Close())

		err := applyAuthLevel(t, st, 1).Error
		require.ErrorContains(t, err, "write raft auth level 1 to raft.db")
		require.ErrorContains(t, err, "database not open")
		require.Equal(t, uint32(0), st.authGuard.Agreed())
		requireLevelGauges(t, reg, 0, 0)
	})

	t.Run("a lower or equal level is a no-op", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		st := ms.store
		require.NoError(t, st.openLogStore())
		require.NoError(t, applyAuthLevel(t, st, 1).Error)
		// A write would fail now, so no error means nothing was written.
		require.NoError(t, st.logStore.Close())

		for _, level := range []uint32{0, 1} {
			require.NoError(t, applyAuthLevel(t, st, level).Error, "level %d", level)
			require.Equal(t, uint32(1), st.authGuard.Agreed())
		}
	})

	t.Run("a level above 1 is refused", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		st := ms.store
		openTestLogStore(t, st)

		require.EqualError(t, applyAuthLevel(t, st, 2).Error, "raft auth level 2 is above the highest level 1")
		require.Equal(t, uint32(0), st.authGuard.Agreed())
		_, err := st.logStore.GetUint64(raftAuthLevelKey)
		require.ErrorIs(t, err, raftbolt.ErrKeyNotFound)
	})

	t.Run("a nil log store (the recovery FSM) does not panic", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		require.Nil(t, ms.store.logStore)

		require.NoError(t, applyAuthLevel(t, ms.store, 1).Error)
		require.Equal(t, uint32(1), ms.store.authGuard.Agreed())
	})

	t.Run("reopening the store reads the written level", func(t *testing.T) {
		dir := t.TempDir()
		first, _ := newRaftAuthStore(t, testRaftAuthSecret, false, func(c *Config) { c.WorkDir = dir })
		require.NoError(t, first.store.openLogStore())
		require.NoError(t, applyAuthLevel(t, first.store, 1).Error)
		require.NoError(t, first.store.logStore.Close())

		second, _ := newRaftAuthStore(t, testRaftAuthSecret, false, func(c *Config) { c.WorkDir = dir })
		openTestLogStore(t, second.store)
		require.Equal(t, uint32(1), second.store.authGuard.Agreed())
	})
}

func TestRaftAuthLevelSnapshot(t *testing.T) {
	t.Run("a snapshot carries the agreed level", func(t *testing.T) {
		// With enforcement disabled the working level is 0; the snapshot
		// still carries 1.
		for _, disabled := range []bool{false, true} {
			ms, _ := newRaftAuthStore(t, testRaftAuthSecret, disabled)
			require.NoError(t, ms.store.raiseAuthLevel(1))

			var snap map[string]any
			require.NoError(t, json.Unmarshal(persistSnapshot(t, ms.store), &snap))
			require.Equal(t, 1.0, snap["raft_auth_level"], "enforcement disabled %t", disabled)
		}
	})

	t.Run("restore raises the level", func(t *testing.T) {
		source, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		require.NoError(t, source.store.raiseAuthLevel(1))
		target := newRestoreTarget(t)

		require.NoError(t, target.store.Restore(io.NopCloser(bytes.NewReader(persistSnapshot(t, source.store)))))
		require.Equal(t, uint32(1), target.store.authGuard.Agreed())
		require.Equal(t, uint64(1), storedAuthLevel(t, target.store))
	})

	t.Run("restoring a snapshot without the field does not lower the level", func(t *testing.T) {
		// Level 0 is the only lower level, and a snapshot at level 0 omits
		// the field.
		target := newRestoreTarget(t)
		require.NoError(t, target.store.raiseAuthLevel(1))
		source, _ := newRaftAuthStore(t, testRaftAuthSecret, false)

		require.NoError(t, target.store.Restore(io.NopCloser(bytes.NewReader(persistSnapshot(t, source.store)))))
		require.Equal(t, uint32(1), target.store.authGuard.Agreed())
		require.Equal(t, uint64(1), storedAuthLevel(t, target.store))
	})

	t.Run("a new snapshot decodes into the old struct", func(t *testing.T) {
		newSnap, err := json.Marshal(fsm.Snapshot{NodeID: "n1", RaftAuthLevel: 1})
		require.NoError(t, err)
		require.Contains(t, string(newSnap), `"raft_auth_level":1`)
		var old struct {
			NodeID string `json:"node_id"`
		}
		require.NoError(t, json.Unmarshal(newSnap, &old))
		require.Equal(t, "n1", old.NodeID)
	})
}

func TestStoreOpenLogStore(t *testing.T) {
	t.Run("a fresh directory reads level 0", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "raft")
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false, func(c *Config) { c.WorkDir = dir })
		openTestLogStore(t, ms.store)

		require.FileExists(t, filepath.Join(dir, raftDBName))
		require.Equal(t, uint32(0), ms.store.authGuard.Agreed())
		require.Equal(t, uint32(0), ms.store.authGuard.Working())
	})

	t.Run("a stored level 1 seeds the guard before init builds the transport, which refuses a stock-transport peer", func(t *testing.T) {
		dir := t.TempDir()
		writeStoredAuthLevel(t, dir, 1)
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false, func(c *Config) { c.WorkDir = dir })
		st := ms.store
		initTestStore(t, st) // raft.NewRaft is not called; the test answers RPCs itself
		grantPreVotes(t, st.raftTransport)
		require.Equal(t, uint32(1), st.authGuard.Working())

		require.Error(t, testPreVote(t, newStockTransport(t), st.raftTransport.LocalAddr()))

		// A dialler that sends the handshake is served, so the refusal above
		// comes from the level, not from a dead transport.
		logger, _ := logrustest.NewNullLogger()
		g := raftauth.NewGuard(testRaftAuthSecret, nil, "dialler", prometheus.NewPedanticRegistry(), logger)
		g.Seed(1)
		trans, err := raftauth.NewTransport(g, "127.0.0.1:0", nil, nil, 2, time.Second, logger)
		require.NoError(t, err)
		defer trans.Close()
		require.NoError(t, testPreVote(t, trans, st.raftTransport.LocalAddr()))
	})

	t.Run("a stored level 1 with no secret returns the start-up error", func(t *testing.T) {
		dir := t.TempDir()
		writeStoredAuthLevel(t, dir, 1)
		ms, _ := newRaftAuthStore(t, "", false, func(c *Config) { c.WorkDir = dir })

		err := ms.store.openLogStore()
		require.ErrorContains(t, err, "raft auth level is 1, read from raft.db")
		require.ErrorContains(t, err, "RAFT_AUTH_SECRET is not set")
		require.ErrorContains(t, err, "set RAFT_AUTH_SECRET to the cluster's raft auth secret")
		// The error names RAFT_AUTH_DISABLE_ENFORCEMENT=true only after it
		// states the condition: every node already runs with it. It does not
		// offer the setting as an option equal to setting the secret.
		qualifier := strings.Index(err.Error(), "only if every node in the cluster already runs with RAFT_AUTH_DISABLE_ENFORCEMENT=true")
		require.GreaterOrEqual(t, qualifier, 0, err.Error())
		require.Greater(t, strings.LastIndex(err.Error(), "set RAFT_AUTH_DISABLE_ENFORCEMENT=true on this node instead"), qualifier, err.Error())
		require.Nil(t, ms.store.logStore)
	})

	t.Run("with a secret, init's transport resolves a server ID through the store's resolver", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		st := ms.store
		initTestStore(t, st)
		grantPreVotes(t, st.raftTransport)

		// The resolver maps this node's own ID to its Raft address. Nothing
		// listens on 127.0.0.1:1, so the call succeeds only if the transport
		// dials the resolved address.
		var resp raft.RequestPreVoteResponse
		require.NoError(t, st.raftTransport.RequestPreVote(raft.ServerID(ms.cfg.NodeID), "127.0.0.1:1", &raft.RequestPreVoteRequest{
			RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax},
			Term:      1,
		}, &resp))
	})

	t.Run("a stored level 1 with no secret and RAFT_AUTH_DISABLE_ENFORCEMENT starts at working level 0", func(t *testing.T) {
		dir := t.TempDir()
		writeStoredAuthLevel(t, dir, 1)
		ms, _ := newRaftAuthStore(t, "", true, func(c *Config) { c.WorkDir = dir })

		openTestLogStore(t, ms.store)
		require.Equal(t, uint32(1), ms.store.authGuard.Agreed())
		require.Equal(t, uint32(0), ms.store.authGuard.Working())
	})

	t.Run("a second call is a no-op", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		openTestLogStore(t, ms.store)
		first := ms.store.logStore

		// A second open of raft.db would block on bbolt's file lock.
		done := make(chan error, 1)
		go func() { done <- ms.store.openLogStore() }()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("the second openLogStore call blocked")
		}
		require.Same(t, first, ms.store.logStore)
	})

	t.Run("Open, Close and Open again on one store reopens raft.db and keeps the stored level", func(t *testing.T) {
		ctx := context.Background()
		for _, secret := range []string{"", testRaftAuthSecret} {
			dir := t.TempDir()
			var level uint32
			if secret != "" {
				level = 1
				writeStoredAuthLevel(t, dir, uint64(level))
			}
			ms, _ := newRaftAuthStore(t, secret, false, func(c *Config) { c.WorkDir = dir })
			ms.indexer.On("Open", mock.Anything).Return(nil)
			ms.indexer.On("Close", mock.Anything).Return(nil)
			ms.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			srv := NewRaft(clustermocks.NewMockNodeSelector(), ms.store, nil)

			for open := 1; open <= 2; open++ {
				require.NoError(t, srv.Open(ctx, ms.indexer), "open %d, secret set %t", open, secret != "")
				require.Equal(t, level, ms.store.authGuard.Agreed(), "open %d", open)
				require.Equal(t, level, ms.store.authGuard.Working(), "open %d", open)
				// A peer using raft's stock transport is served when no secret
				// is set and refused at level 1. This checks the reopened
				// transport enforces the stored level.
				err := testPreVote(t, newStockTransport(t), ms.store.raftTransport.LocalAddr())
				if secret == "" {
					require.NoError(t, err, "open %d", open)
				} else {
					require.Error(t, err, "open %d", open)
				}
				require.NoError(t, srv.Close(ctx), "close %d", open)
			}
		}
	})
}

func TestServiceOpen(t *testing.T) {
	t.Run("the raft auth start-up check runs before the RPC server opens", func(t *testing.T) {
		dir := t.TempDir()
		writeStoredAuthLevel(t, dir, 1)
		ms, _ := newRaftAuthStore(t, "", false, func(c *Config) { c.WorkDir = dir })
		rpcAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
		rpcServer := rpc.NewServer(ms.store, nil, rpcAddr, 1<<20, nil, ms.store.authGuard, ms.logger)
		t.Cleanup(rpcServer.Close)
		svc := &Service{
			Raft:      NewRaft(clustermocks.NewMockNodeSelector(), ms.store, nil),
			rpcServer: rpcServer,
			config:    &ms.cfg,
			logger:    ms.logger,
		}

		require.ErrorContains(t, svc.Open(context.Background(), ms.indexer), "RAFT_AUTH_SECRET is not set")
		_, err := net.DialTimeout("tcp", rpcAddr, time.Second)
		require.Error(t, err, "port 8301 is not listening")
	})

	t.Run("an RPC server that fails to open leaves raft.db closed", func(t *testing.T) {
		dir := t.TempDir()
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false, func(c *Config) { c.WorkDir = dir })
		svc := &Service{
			Raft:      NewRaft(clustermocks.NewMockNodeSelector(), ms.store, nil),
			rpcServer: rpc.NewServer(ms.store, nil, "", 1<<20, nil, ms.store.authGuard, ms.logger),
			config:    &ms.cfg,
			logger:    ms.logger,
		}

		require.ErrorContains(t, svc.Open(context.Background(), ms.indexer), "start rpc service")
		require.Nil(t, ms.store.logStore)
		// This open succeeds only if bbolt's file lock was released.
		db, err := bolt.Open(filepath.Join(dir, raftDBName), 0o600, &bolt.Options{Timeout: time.Second})
		require.NoError(t, err)
		require.NoError(t, db.Close())
	})

	t.Run("Open starts the raft auth level proposer loop, and Close stops it", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false, func(c *Config) { c.BootstrapTimeout = 10 * time.Second })
		ms.indexer.On("Open", mock.Anything).Return(nil)
		ms.indexer.On("Close", mock.Anything).Return(nil)
		ms.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		st := ms.store
		newFakeProbe(st, 0, nil)
		raftNode := NewRaft(clustermocks.NewMockNodeSelector(), st, nil)
		rpcAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
		svc := &Service{
			Raft: raftNode,
			replicationEngine: replication.NewShardReplicationEngine(ms.logger, ms.cfg.NodeID, idleOpProducer{}, idleOpConsumer{},
				1, 1, time.Second, replicationmetrics.NewReplicationEngineCallbacksBuilder().Build()),
			raftAddr:           fmt.Sprintf("%s:%d", ms.cfg.Host, ms.cfg.RaftPort),
			config:             &ms.cfg,
			rpcClient:          rpc.NewClient(fixedRPCAddr(rpcAddr), 1<<20, st.authGuard, ms.logger),
			rpcServer:          rpc.NewServer(st, raftNode, rpcAddr, 1<<20, nil, st.authGuard, ms.logger),
			logger:             ms.logger,
			closeBootstrapper:  make(chan struct{}, 1),
			closeOnFSMCaughtUp: make(chan struct{}, 1),
			closeWaitForDB:     make(chan struct{}, 1),
		}
		// The bootstrapper returns at once; the test makes the node leader.
		svc.closeBootstrapper <- struct{}{}
		loopsBefore := proposerLoops()

		require.NoError(t, svc.Open(context.Background(), ms.indexer))
		require.NoError(t, st.Notify(ms.cfg.NodeID, svc.raftAddr))
		// The loop's first tick comes 10 seconds after Open. A sole leader
		// has no member to probe, so that tick proposes level 1.
		require.Eventually(t, func() bool { return st.authGuard.Agreed() >= 1 }, 20*time.Second, 100*time.Millisecond)

		cancelLoop := svc.cancelAuthProposer
		var cancelled bool
		svc.cancelAuthProposer = func() {
			cancelled = true
			cancelLoop()
		}
		require.NoError(t, svc.Close(context.Background()))
		require.True(t, cancelled, "Close cancels the proposer loop")
		require.Eventually(t, func() bool { return proposerLoops() == loopsBefore }, 5*time.Second, 10*time.Millisecond,
			"the proposer loop's goroutine exits after Close")
	})
}

// proposerLoops counts the goroutines running a raft auth proposer loop.
func proposerLoops() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), "cluster.(*Store).runAuthProposer(")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// goroutinesBlockedInJoin counts the goroutines waiting for a mutex inside
// Store.Join.
func goroutinesBlockedInJoin() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			count := 0
			for _, g := range strings.Split(string(buf[:n]), "\n\n") {
				if strings.Contains(g, "[sync.Mutex.Lock") && strings.Contains(g, "cluster.(*Store).Join(") {
					count++
				}
			}
			return count
		}
		buf = make([]byte, 2*len(buf))
	}
}

// idleOpProducer and idleOpConsumer let a replication engine run with no
// operations until its context ends.
type (
	idleOpProducer struct{}
	idleOpConsumer struct{}
)

func (idleOpProducer) Produce(ctx context.Context, _ chan<- replication.ShardReplicationOpAndStatus) error {
	<-ctx.Done()
	return ctx.Err()
}

func (idleOpConsumer) Consume(ctx context.Context, _ <-chan replication.ShardReplicationOpAndStatus) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestRaftAuthProbe(t *testing.T) {
	t.Run("the probe New installs runs the handshake on the RPC port resolved from the Raft address", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		ms.store.authGuard.Seed(1)
		rpcPort := utils.MustGetFreeTCPPort()
		rpcServer := rpc.NewServer(ms.store, nil, fmt.Sprintf("127.0.0.1:%d", rpcPort), 1<<20, nil, ms.store.authGuard, ms.logger)
		require.NoError(t, rpcServer.Open())
		t.Cleanup(rpcServer.Close)
		prober, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		// Nothing listens on the Raft port, so only a dial to the resolved RPC
		// address succeeds.
		raftAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
		probe := raftAuthProbe(prober.store.authGuard, resolver.NewRpc(false, rpcPort))

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		level, err := probe(ctx, ms.cfg.NodeID, raftAddr)
		require.NoError(t, err)
		require.Equal(t, uint32(1), level)

		cancelled, cancelNow := context.WithCancel(context.Background())
		cancelNow()
		_, err = probe(cancelled, ms.cfg.NodeID, raftAddr)
		require.ErrorIs(t, err, context.Canceled, "the probe dials under the caller's context")
	})

	t.Run("a probe naming member a against a server holding the secret as member b fails", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		ms.store.authGuard.Seed(1)
		rpcPort := utils.MustGetFreeTCPPort()
		rpcServer := rpc.NewServer(ms.store, nil, fmt.Sprintf("127.0.0.1:%d", rpcPort), 1<<20, nil, ms.store.authGuard, ms.logger)
		require.NoError(t, rpcServer.Open())
		t.Cleanup(rpcServer.Close)
		prober, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		probe := raftAuthProbe(prober.store.authGuard, resolver.NewRpc(false, rpcPort))
		raftAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NotEqual(t, "a", ms.cfg.NodeID)
		_, err := probe(ctx, "a", raftAddr)
		require.ErrorContains(t, err, "is not the node dialled")
	})
}

func TestRaftAuthStatus(t *testing.T) {
	// The first two cases differ in working level and in the setting, so a
	// swap of the levels or of the two flags shows in one of them.
	type status struct {
		agreed, working                uint32
		enforcementDisabled, hasSecret bool
	}
	for _, tc := range []struct {
		name     string
		secret   string
		disabled bool
		raise    uint32
		want     status
	}{
		{"a secret at level 1 reports agreed 1, working 1 and enforcement not disabled", testRaftAuthSecret, false, 1, status{1, 1, false, true}},
		{"a secret at level 1 with the setting reports agreed 1, working 0 and enforcement disabled", testRaftAuthSecret, true, 1, status{1, 0, true, true}},
		{"no secret reports secret configured false", "", false, 0, status{0, 0, false, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms, _ := newRaftAuthStore(t, tc.secret, tc.disabled)
			require.NoError(t, ms.store.raiseAuthLevel(tc.raise))

			var got status
			got.agreed, got.working, got.enforcementDisabled, got.hasSecret = NewRaft(clustermocks.NewMockNodeSelector(), ms.store, nil).RaftAuth()
			require.Equal(t, tc.want, got)
		})
	}

	t.Run("the status follows a change of the store config's setting, read live", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		require.NoError(t, ms.store.raiseAuthLevel(1))
		srv := NewRaft(clustermocks.NewMockNodeSelector(), ms.store, nil)

		require.NoError(t, ms.cfg.RaftAuthDisableEnforcement.SetValue(true))
		_, working, disabled, _ := srv.RaftAuth()
		require.Equal(t, uint32(0), working)
		require.True(t, disabled)

		require.NoError(t, ms.cfg.RaftAuthDisableEnforcement.SetValue(false))
		_, working, disabled, _ = srv.RaftAuth()
		require.Equal(t, uint32(1), working)
		require.False(t, disabled)
	})
}

func TestApplyRaftAuthSetting(t *testing.T) {
	t.Run("at agreed level 1, clearing the setting closes a tracked plaintext connection and sets the working gauge to 1", func(t *testing.T) {
		ms, reg := newRaftAuthStore(t, testRaftAuthSecret, true)
		st := ms.store
		initTestStore(t, st)
		grantPreVotes(t, st.raftTransport)
		require.NoError(t, st.raiseAuthLevel(1))

		// A served pre-vote means the store accepted and tracked the old
		// peer's plaintext connection.
		peer := newDialRecorder(t)
		require.NoError(t, testPreVote(t, peer.transport(t), st.raftTransport.LocalAddr()))
		conn := <-peer.dialled
		requireLevelGauges(t, reg, 1, 0)

		require.NoError(t, ms.cfg.RaftAuthDisableEnforcement.SetValue(false))
		NewRaft(clustermocks.NewMockNodeSelector(), st, nil).ApplyRaftAuthSetting()

		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		_, err := conn.Read(make([]byte, 1))
		require.Error(t, err)
		var ne net.Error
		require.False(t, errors.As(err, &ne) && ne.Timeout(), "the store closed the tracked connection: %v", err)
		requireLevelGauges(t, reg, 1, 1)
	})
}

func TestNewFSMRaftAuthGuard(t *testing.T) {
	const (
		storeSecret = "store-raft-auth-secret-0123456789abcdef"
		unrelated   = "unrelated-raft-auth-secret-0123456789abcdef"
	)
	ms, _ := newRaftAuthStore(t, storeSecret, false)
	st := ms.store
	st.authGuard.Seed(1)
	peerGuard := func(secret string) *raftauth.Guard {
		g := raftauth.NewGuard(secret, nil, "peer", prometheus.NewPedanticRegistry(), ms.logger)
		g.Seed(1)
		return g
	}
	probe := func(g *raftauth.Guard, rpcAddr string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := g.Probe(ctx, rpcAddr, ms.cfg.NodeID)
		return err
	}

	t.Run("the store's RPC server accepts a peer holding the store's secret and refuses an unrelated one", func(t *testing.T) {
		rpcAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
		rpcServer := rpc.NewServer(st, nil, rpcAddr, 1<<20, nil, st.authGuard, ms.logger)
		require.NoError(t, rpcServer.Open())
		t.Cleanup(rpcServer.Close)

		require.NoError(t, probe(peerGuard(storeSecret), rpcAddr))
		require.Error(t, probe(peerGuard(unrelated), rpcAddr))
	})

	t.Run("the store dials with its secret", func(t *testing.T) {
		for secret, want := range map[string]bool{storeSecret: true, unrelated: false} {
			rpcAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
			rpcServer := rpc.NewServer(st, nil, rpcAddr, 1<<20, nil, peerGuard(secret), ms.logger)
			require.NoError(t, rpcServer.Open())
			t.Cleanup(rpcServer.Close)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := st.authGuard.Probe(ctx, rpcAddr, "peer")
			cancel()
			require.Equal(t, want, err == nil, "peer secret matches: %t, probe error: %v", want, err)
		}
	})
}

func TestStoreJoinRaftAuth(t *testing.T) {
	errProbe := errors.New("probe failed")

	t.Run("before enforcement the probe is not called and the server is added", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		probe := newFakeProbe(st, 0, nil)

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		require.Zero(t, probe.callCount())
		requireServer(t, st, "n2", raft.Nonvoter)
	})

	t.Run("under enforcement a failed probe refuses a voter and a non-voter", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		probe := newFakeProbe(st, 0, errProbe)
		require.NoError(t, st.proposeAuthLevel(1))
		for _, voter := range []bool{true, false} {
			id := fmt.Sprintf("n-%t", voter)
			err := st.Join(id, "127.0.0.1:1", voter)
			require.ErrorIs(t, err, errProbe)
			require.ErrorContains(t, err, fmt.Sprintf("node %s at 127.0.0.1:1 did not prove the raft auth secret", id))
			requireNoServer(t, st, id)
		}
		require.Equal(t, []string{"127.0.0.1:1", "127.0.0.1:1"}, probe.addrs())
	})

	t.Run("with no probe function the join fails and adds nothing", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		require.NoError(t, st.proposeAuthLevel(1))

		err := st.Join("n2", "127.0.0.1:1", false)
		require.ErrorIs(t, err, errAuthProbeNotConfigured)
		require.ErrorContains(t, err, "raft auth probe is not configured")
		requireNoServer(t, st, "n2")
	})

	t.Run("a successful probe adds the server", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		require.NoError(t, st.proposeAuthLevel(1))
		probe := newFakeProbe(st, 1, nil)

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		require.Equal(t, 1, probe.callCount())
		requireServer(t, st, "n2", raft.Nonvoter)
	})

	t.Run("a leader with RAFT_AUTH_DISABLE_ENFORCEMENT at agreed level 1 does not call the probe and adds the server", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, true)
		require.NoError(t, st.proposeAuthLevel(1))
		require.Equal(t, uint32(1), st.authGuard.Agreed())
		probe := newFakeProbe(st, 0, errProbe)

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		require.Zero(t, probe.callCount())
		requireServer(t, st, "n2", raft.Nonvoter)
	})

	t.Run("under enforcement a joiner reporting level 0 is added with one more level entry in raft.db, and a joiner reporting 1 adds none", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		require.NoError(t, st.proposeAuthLevel(1))
		probe := newFakeProbe(st, 0, nil)
		before := levelEntries(t, st)
		require.Equal(t, 1, before)

		require.NoError(t, st.Join("below", "127.0.0.1:1", false))
		requireServer(t, st, "below", raft.Nonvoter)
		require.Equal(t, before+1, levelEntries(t, st), "the leader proposed the agreed level again")

		probe.set(1, nil)
		require.NoError(t, st.Join("at", "127.0.0.1:2", false))
		requireServer(t, st, "at", raft.Nonvoter)
		require.Equal(t, before+1, levelEntries(t, st), "no proposal for a joiner at the agreed level")
		require.Equal(t, uint32(1), st.authGuard.Agreed())
	})

	t.Run("authMu is free while the probe runs, and the barrier ran before it", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		require.NoError(t, st.proposeAuthLevel(1))
		st.fsmCaughtUpTerm.Store(0) // forget the barrier the proposal ran
		var ran, lockFree, caughtUp bool
		st.setAuthProbe(func(context.Context, string, string) (uint32, error) {
			ran = true
			if lockFree = st.authMu.TryLock(); lockFree {
				st.authMu.Unlock()
			}
			caughtUp = st.fsmCaughtUpForTerm(st.raft.Load().CurrentTerm())
			return 1, nil
		})

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		require.True(t, ran, "the probe ran")
		require.True(t, lockFree, "authMu is free while the probe runs")
		require.True(t, caughtUp, "the barrier ran before the probe")
	})

	t.Run("a join that starts before enforcement while the level rises to 1 is refused when the probe fails", func(t *testing.T) {
		// The join is refused whichever comes first: its judgement or the
		// raise. Here the test holds authMu, so a join that judged at level 0
		// waits for authMu. Under authMu it sees the raised level and judges
		// again, which probes.
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		probe := newFakeProbe(st, 0, errProbe)
		st.fsmCaughtUpTerm.Store(0) // make the join run the barrier, so the test sees it pass

		st.authMu.Lock()
		done := make(chan error, 1)
		go func() { done <- st.Join("n2", "127.0.0.1:1", false) }()
		require.Eventually(t, func() bool { return st.fsmCaughtUpForTerm(st.raft.Load().CurrentTerm()) }, 5*time.Second, time.Millisecond)
		// Give the join time to judge at level 0 and reach authMu.
		time.Sleep(100 * time.Millisecond)
		require.NoError(t, st.proposeAuthLevel(1))
		st.authMu.Unlock()

		var err error
		select {
		case err = <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("the join did not return")
		}
		require.ErrorIs(t, err, errProbe)
		require.Equal(t, 1, probe.callCount())
		requireNoServer(t, st, "n2")
	})

	t.Run("a probe that panics when the join judges again after the level rose leaves authMu free", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		st.setAuthProbe(func(context.Context, string, string) (uint32, error) { panic("probe crashed") })

		st.authMu.Lock()
		recovered := make(chan any, 1)
		go func() {
			defer func() { recovered <- recover() }()
			_ = st.Join("n2", "127.0.0.1:1", false)
		}()
		// The join has judged at level 0, which runs no probe, and now waits
		// for authMu. Once it holds authMu, it sees level 1 and judges again.
		require.Eventually(t, func() bool { return goroutinesBlockedInJoin() == 1 }, 5*time.Second, time.Millisecond)
		require.NoError(t, st.proposeAuthLevel(1))
		st.authMu.Unlock()

		select {
		case r := <-recovered:
			require.Equal(t, "probe crashed", r)
		case <-time.After(10 * time.Second):
			t.Fatal("the join did not return")
		}
		require.True(t, st.authMu.TryLock(), "authMu is free after the panic")
		st.authMu.Unlock()
		requireNoServer(t, st, "n2")
	})

	t.Run("the probe receives the joiner's id, and a probe that refuses that id refuses the join", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		require.NoError(t, st.proposeAuthLevel(1))
		errWrongNode := errors.New("peer is not the node dialled")
		probe := newFakeProbe(st, 1, nil)
		st.setAuthProbe(func(ctx context.Context, nodeID, addr string) (uint32, error) {
			level, err := probe.probe(ctx, nodeID, addr)
			if nodeID == "intruder" {
				return 0, errWrongNode
			}
			return level, err
		})

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		require.ErrorIs(t, st.Join("intruder", "127.0.0.1:2", false), errWrongNode)
		require.Equal(t, []string{"n2", "intruder"}, probe.ids())
		requireServer(t, st, "n2", raft.Nonvoter)
		requireNoServer(t, st, "intruder")
	})

	t.Run("the probe's context ends 5 seconds after the probe starts", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		require.NoError(t, st.proposeAuthLevel(1))
		probe := newDeadlineProbe(st)

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		probe.requireDeadline(t, 5*time.Second)
	})
}

func TestMaybeRaiseAuthLevel(t *testing.T) {
	ctx := context.Background()

	t.Run("a non-leader does nothing", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		st := openRaftAuthStore(t, ms)
		// One of the two voters is unreachable, so this node cannot win an
		// election.
		require.NoError(t, st.raft.Load().BootstrapCluster(raft.Configuration{Servers: []raft.Server{
			{ID: raft.ServerID(ms.cfg.NodeID), Address: st.raftTransport.LocalAddr(), Suffrage: raft.Voter},
			{ID: "n2", Address: "127.0.0.1:1", Suffrage: raft.Voter},
		}}).Error())
		probe := newFakeProbe(st, 0, nil)

		st.maybeRaiseAuthLevel(ctx)
		require.False(t, st.IsLeader())
		require.Zero(t, probe.callCount())
		require.Zero(t, testutil.ToFloat64(st.metrics.leaderFSMBarriers), "no barrier was attempted")
		require.Equal(t, uint32(0), st.authGuard.Agreed())
	})

	t.Run("any failing member blocks the raise", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		addNonvoters(t, st, "127.0.0.1:1", "127.0.0.1:2")
		probe := newFakeProbe(st, 0, nil)
		probe.setFor("127.0.0.1:2", 0, errors.New("probe failed"))

		st.maybeRaiseAuthLevel(ctx)
		require.Equal(t, 2, probe.callCount())
		require.Equal(t, uint32(0), st.authGuard.Agreed())
	})

	t.Run("a probe that panics for one member blocks the raise and names it", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		logHook := logrustest.NewLocal(ms.logger)
		st := startRaftAuthLeaderFrom(t, ms).store
		addNonvoters(t, st, "127.0.0.1:1", "127.0.0.1:2")
		probe := newFakeProbe(st, 0, nil)
		st.setAuthProbe(func(ctx context.Context, nodeID, addr string) (uint32, error) {
			level, err := probe.probe(ctx, nodeID, addr)
			if addr == "127.0.0.1:2" {
				panic("probe crashed")
			}
			return level, err
		})

		st.maybeRaiseAuthLevel(ctx)
		require.Equal(t, 2, probe.callCount())
		require.Equal(t, uint32(0), st.authGuard.Agreed())
		require.True(t, slices.ContainsFunc(logHook.AllEntries(), func(e *logrus.Entry) bool {
			return strings.HasSuffix(e.Message, "until every member proves the secret: 127.0.0.1:2 (probe panicked)")
		}), "the hold-back log names the member whose probe panicked, and only it")
	})

	t.Run("with no probe function nothing is proposed", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		addNonvoters(t, st, "127.0.0.1:1")

		st.maybeRaiseAuthLevel(ctx)
		require.Zero(t, levelEntries(t, st), "no level entry reached the log")
		require.Equal(t, uint32(0), st.authGuard.Agreed())
	})

	t.Run("all members passing at level 0 proposes 1", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		addNonvoters(t, st, "127.0.0.1:1", "127.0.0.1:2")
		probe := newFakeProbe(st, 0, nil)

		st.maybeRaiseAuthLevel(ctx)
		require.ElementsMatch(t, []string{"127.0.0.1:1", "127.0.0.1:2"}, probe.addrs())
		require.Equal(t, uint32(1), st.authGuard.Agreed())
	})

	t.Run("each member is probed at its address under its own server id, and a member whose probe refuses that id blocks the raise", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		require.NoError(t, st.raft.Load().AddNonvoter("n2", "127.0.0.1:1", 0, 0).Error())
		require.NoError(t, st.raft.Load().AddNonvoter("n3", "127.0.0.1:2", 0, 0).Error())
		probe := newFakeProbe(st, 0, nil)
		refuseN3 := true
		st.setAuthProbe(func(ctx context.Context, nodeID, addr string) (uint32, error) {
			level, err := probe.probe(ctx, nodeID, addr)
			if refuseN3 && nodeID == "n3" {
				return 0, errors.New("peer is not the node dialled")
			}
			return level, err
		})

		st.maybeRaiseAuthLevel(ctx)
		require.ElementsMatch(t, []string{"127.0.0.1:1", "127.0.0.1:2"}, probe.addrs())
		require.ElementsMatch(t, []string{"n2", "n3"}, probe.ids())
		require.Equal(t, uint32(0), st.authGuard.Agreed(), "n3 refused its own id, so it blocks the raise")

		refuseN3 = false
		st.maybeRaiseAuthLevel(ctx)
		require.Equal(t, uint32(1), st.authGuard.Agreed())
	})

	for _, tc := range []struct {
		name     string
		resolved map[raft.ServerID]raft.ServerAddress
		want     string
	}{
		{
			name:     "a member is probed at the address its id resolves to, not the address stored in the Raft configuration",
			resolved: map[raft.ServerID]raft.ServerAddress{"n2": "127.0.0.1:2"},
			want:     "127.0.0.1:2",
		},
		{
			name: "a member whose id does not resolve is probed at the address stored in the Raft configuration",
			want: "127.0.0.1:1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := startRaftAuthLeader(t, testRaftAuthSecret, false)
			require.NoError(t, st.raft.Load().AddNonvoter("n2", "127.0.0.1:1", 0, 0).Error())
			st.raftResolver = &mapResolver{RaftResolver: st.raftResolver, addrs: tc.resolved}
			probe := newFakeProbe(st, 0, nil)

			st.maybeRaiseAuthLevel(ctx)
			require.Equal(t, []string{tc.want}, probe.addrs())
			require.Equal(t, []string{"n2"}, probe.ids())
		})
	}

	t.Run("at level 1 nothing happens", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		require.NoError(t, st.proposeAuthLevel(1))
		addNonvoters(t, st, "127.0.0.1:1")
		probe := newFakeProbe(st, 1, nil)
		before := st.raft.Load().LastIndex()

		st.maybeRaiseAuthLevel(ctx)
		require.Zero(t, probe.callCount())
		require.Equal(t, before, st.raft.Load().LastIndex())
	})

	t.Run("with no secret nothing happens", func(t *testing.T) {
		st := startRaftAuthLeader(t, "", false)
		addNonvoters(t, st, "127.0.0.1:1")
		probe := newFakeProbe(st, 0, nil)
		before := st.raft.Load().LastIndex()

		st.maybeRaiseAuthLevel(ctx)
		require.Zero(t, probe.callCount())
		require.Equal(t, before, st.raft.Load().LastIndex())
		require.Equal(t, uint32(0), st.authGuard.Agreed())
	})

	t.Run("a leader with RAFT_AUTH_DISABLE_ENFORCEMENT proposes 1 when every member passes", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, true)
		addNonvoters(t, st, "127.0.0.1:1")
		probe := newFakeProbe(st, 0, nil)

		st.maybeRaiseAuthLevel(ctx)
		require.Equal(t, 1, probe.callCount())
		require.Equal(t, uint32(1), st.authGuard.Agreed())
		require.Equal(t, uint32(0), st.authGuard.Working())
	})

	t.Run("authMu is free while the probes run, and the barrier ran before them", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		addNonvoters(t, st, "127.0.0.1:1")
		st.fsmCaughtUpTerm.Store(0)
		var ran, lockFree, caughtUp bool
		st.setAuthProbe(func(context.Context, string, string) (uint32, error) {
			ran = true
			if lockFree = st.authMu.TryLock(); lockFree {
				st.authMu.Unlock()
			}
			caughtUp = st.fsmCaughtUpForTerm(st.raft.Load().CurrentTerm())
			return 0, nil
		})

		st.maybeRaiseAuthLevel(ctx)
		require.True(t, ran, "the probe ran")
		require.True(t, lockFree, "authMu is free while the probe runs")
		require.True(t, caughtUp, "the barrier ran before the probe")
		require.Equal(t, uint32(1), st.authGuard.Agreed())
	})

	t.Run("a member that joins through Store.Join while the probes run stops the proposal, and the next call probes it too", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		addNonvoters(t, st, "127.0.0.1:1")
		probe := newFakeProbe(st, 0, nil)
		var (
			joinOnce sync.Once
			joinErr  error
		)
		st.setAuthProbe(func(ctx context.Context, nodeID, addr string) (uint32, error) {
			joinOnce.Do(func() { joinErr = st.Join("127.0.0.1:2", "127.0.0.1:2", false) })
			return probe.probe(ctx, nodeID, addr)
		})

		st.maybeRaiseAuthLevel(ctx)
		require.NoError(t, joinErr)
		requireServer(t, st, "127.0.0.1:2", raft.Nonvoter)
		require.Equal(t, []string{"127.0.0.1:1"}, probe.addrs())
		require.Equal(t, uint32(0), st.authGuard.Agreed(), "the configuration changed after the probes started")
		require.Zero(t, levelEntries(t, st), "nothing was proposed")

		st.maybeRaiseAuthLevel(ctx)
		require.ElementsMatch(t, []string{"127.0.0.1:1", "127.0.0.1:1", "127.0.0.1:2"}, probe.addrs())
		require.Equal(t, uint32(1), st.authGuard.Agreed())
	})

	t.Run("a leader that loses and regains leadership in a new term while the probes run proposes nothing, and the next call proposes 1", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		addNonvoters(t, st, "127.0.0.1:1")
		rn := st.raft.Load()
		peer := newStockTransport(t)
		probe := newFakeProbe(st, 0, nil)
		var (
			electOnce sync.Once
			electErr  error
		)
		st.setAuthProbe(func(ctx context.Context, nodeID, addr string) (uint32, error) {
			electOnce.Do(func() {
				// TimeoutNow makes the leader start an election in the next
				// term. It wins as the only voter.
				term := rn.CurrentTerm()
				electErr = peer.TimeoutNow(raft.ServerID(st.cfg.NodeID), st.raftTransport.LocalAddr(),
					&raft.TimeoutNowRequest{RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax}}, &raft.TimeoutNowResponse{})
				if electErr == nil && !tryNTimesWithWait(100, 50*time.Millisecond, func() bool {
					return st.IsLeader() && rn.CurrentTerm() > term
				}) {
					electErr = errors.New("the node did not lead again in a later term")
				}
			})
			return probe.probe(ctx, nodeID, addr)
		})

		st.maybeRaiseAuthLevel(ctx)
		require.NoError(t, electErr)
		require.True(t, st.IsLeader())
		require.Equal(t, uint32(0), st.authGuard.Agreed(), "the term changed after the probes started")
		require.Zero(t, levelEntries(t, st), "nothing was proposed")

		st.maybeRaiseAuthLevel(ctx)
		require.Equal(t, []string{"127.0.0.1:1", "127.0.0.1:1"}, probe.addrs())
		require.Equal(t, uint32(1), st.authGuard.Agreed())
	})

	t.Run("each probe's context ends 5 seconds after the probe starts", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		addNonvoters(t, st, "127.0.0.1:1")
		probe := newDeadlineProbe(st)

		st.maybeRaiseAuthLevel(ctx)
		probe.requireDeadline(t, 5*time.Second)
	})

	t.Run("the proposer loop raises the level to 1 on its ticks and stops when its context ends", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		loopCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			st.runAuthProposer(loopCtx, 20*time.Millisecond)
		}()

		require.Eventually(t, func() bool { return st.authGuard.Agreed() == 1 }, 10*time.Second, 20*time.Millisecond)
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the proposer loop did not stop")
		}
	})
}

func TestRaftAuthDisabledIsInert(t *testing.T) {
	ms, reg := newRaftAuthStore(t, "", false)
	logHook := logrustest.NewLocal(ms.logger)
	srv := startRaftAuthLeaderFrom(t, ms)
	st := srv.store
	require.False(t, st.authGuard.Enabled())
	_, err := st.Execute(buildClusterIDApplyRequest(t, "inert-cluster-id"))
	require.NoError(t, err)

	rpcAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
	rpcServer := rpc.NewServer(st, srv, rpcAddr, 1<<20, nil, st.authGuard, ms.logger)
	require.NoError(t, rpcServer.Open())
	t.Cleanup(rpcServer.Close)

	t.Run("port 8300 serves a stock-transport RPC, and closes on a TLS ClientHello with nothing logged above Debug", func(t *testing.T) {
		require.NoError(t, testPreVote(t, newStockTransport(t), st.raftTransport.LocalAddr()))

		// The guard and the transport log to ms.logger, which logHook records.
		ms.logger.SetLevel(logrus.DebugLevel)
		t.Cleanup(func() { ms.logger.SetLevel(logrus.InfoLevel) })
		logHook.Reset()

		// A close with unread bytes may arrive as a reset rather than EOF.
		err := sendClientHello(t, string(st.raftTransport.LocalAddr()))
		require.Error(t, err)
		var ne net.Error
		require.False(t, errors.As(err, &ne) && ne.Timeout(), "the server closed the connection: %v", err)
		require.Eventually(t, func() bool {
			return slices.ContainsFunc(logHook.AllEntries(), func(e *logrus.Entry) bool {
				return e.Level == logrus.DebugLevel && e.Data["action"] == "raft_auth_decline"
			})
		}, 5*time.Second, 10*time.Millisecond, "the hook records the guard's Debug line for the declined connection")
		for _, e := range logHook.AllEntries() {
			require.Equal(t, logrus.DebugLevel, e.Level, "logged above Debug: %s", e.Message)
		}
	})

	t.Run("port 8301 answers a TLS ClientHello with an HTTP/2 SETTINGS frame and serves an insecure client", func(t *testing.T) {
		var notTLS tls.RecordHeaderError
		require.ErrorAs(t, sendClientHello(t, rpcAddr), &notTLS)
		// The record header holds the first 5 bytes of the HTTP/2 frame header.
		require.Equal(t, byte(0x4), notTLS.RecordHeader[3], "the frame type is SETTINGS")

		client, err := grpc.NewClient(rpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer client.Close()
		callCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err = api.NewClusterServiceClient(client).NotifyPeer(callCtx, &api.NotifyPeerRequest{Id: "n9", Address: "127.0.0.1:1"})
		require.NoError(t, err)
	})

	t.Run("the client dials a TLS-only test listener in plaintext, so it never sends a ClientHello", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer lis.Close()
		client := rpc.NewClient(fixedRPCAddr(lis.Addr().String()), 1<<20, st.authGuard, ms.logger)
		defer client.Close()

		// Notify dials its own connection; Apply dials the cached leader
		// connection.
		for name, call := range map[string]func(context.Context) error{
			"Notify": func(ctx context.Context) error {
				_, err := client.Notify(ctx, "leader:8300", &api.NotifyPeerRequest{})
				return err
			},
			"Apply": func(ctx context.Context) error {
				_, err := client.Apply(ctx, "leader:8300", &api.ApplyRequest{})
				return err
			},
		} {
			callCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			go call(callCtx)
			conn, err := lis.Accept()
			require.NoError(t, err, name)
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
			head := make([]byte, 4)
			_, err = io.ReadFull(conn, head)
			require.NoError(t, err, name)
			require.Equal(t, "PRI ", string(head), "%s sent the HTTP/2 preface first", name)
			conn.Close()
			cancel()
		}
	})

	t.Run("Store.Join does not wait for authMu", func(t *testing.T) {
		st.authMu.Lock()
		defer st.authMu.Unlock()
		done := make(chan error, 1)
		go func() { done <- st.Join("n3", "127.0.0.1:3", false) }()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("Store.Join waited for authMu")
		}
	})

	t.Run("maybeRaiseAuthLevel on the leader and Store.Join make no probe call, and the log's last index does not change across proposer ticks", func(t *testing.T) {
		probe := newFakeProbe(st, 0, nil)
		before := st.raft.Load().LastIndex()

		loopCtx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			st.runAuthProposer(loopCtx, 10*time.Millisecond)
		}()
		time.Sleep(200 * time.Millisecond)
		cancel()
		<-done
		st.maybeRaiseAuthLevel(context.Background())
		require.Equal(t, before, st.raft.Load().LastIndex())

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		requireServer(t, st, "n2", raft.Nonvoter)
		require.Zero(t, probe.callCount())
	})

	t.Run("a snapshot persisted after some applies has no raft_auth_level key in its JSON", func(t *testing.T) {
		require.NotZero(t, st.lastAppliedIndex.Load())
		var snap map[string]any
		require.NoError(t, json.Unmarshal(persistSnapshot(t, st), &snap))
		require.Equal(t, ms.cfg.NodeID, snap["node_id"])
		require.NotContains(t, snap, "raft_auth_level")
	})

	t.Run("after open, apply and snapshot, the raft.db key-value bucket holds no weaviate_raft_auth_level key", func(t *testing.T) {
		require.NoError(t, st.ForceSnapshot())
		_, err := st.logStore.GetUint64(raftAuthLevelKey)
		require.ErrorIs(t, err, raftbolt.ErrKeyNotFound)
	})

	t.Run("no weaviate_raft_auth_ metric is registered", func(t *testing.T) {
		families, err := reg.Gather()
		require.NoError(t, err)
		require.NotEmpty(t, families, "the store registered its own metrics on reg")
		for _, f := range families {
			require.False(t, strings.HasPrefix(f.GetName(), "weaviate_raft_auth_"), f.GetName())
		}
	})
}

// newRaftAuthStore returns a store built by NewFSM with the raft auth secret
// (none when empty) and the RAFT_AUTH_DISABLE_ENFORCEMENT setting, and the
// registry NewFSM registered its metrics on. ms.cfg.RaftAuthDisableEnforcement
// is the setting the store's guard reads.
func newRaftAuthStore(t *testing.T, secret string, disableEnforcement bool, tweaks ...func(*Config)) (*MockStore, *prometheus.Registry) {
	t.Helper()
	tweaks = append([]func(*Config){func(c *Config) {
		c.RaftAuthSecret = secret
		c.RaftAuthDisableEnforcement = configRuntime.NewDynamicValue(disableEnforcement)
		c.TelemetryEnabled = false
	}}, tweaks...)
	ms := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort(), tweaks...)
	reg := prometheus.NewPedanticRegistry()
	s := NewFSM(ms.cfg, reg)
	s.schemaManager.SetReplicationFSM(ms.replicationFSM)
	ms.store = &s
	return &ms, reg
}

func openTestLogStore(t *testing.T, st *Store) {
	t.Helper()
	require.NoError(t, st.openLogStore())
	t.Cleanup(func() { st.logStore.Close() })
}

// initTestStore runs init, which opens raft.db and the Raft transport, and
// closes both at the end of the test.
func initTestStore(t *testing.T, st *Store) {
	t.Helper()
	require.NoError(t, st.init())
	t.Cleanup(func() {
		st.raftTransport.Close()
		st.logStore.Close()
	})
}

// openRaftAuthStore opens a real raft node on ms, without bootstrapping it.
func openRaftAuthStore(t *testing.T, ms *MockStore) *Store {
	t.Helper()
	ms.indexer.On("Open", mock.Anything).Return(nil)
	ms.indexer.On("Close", mock.Anything).Return(nil)
	ms.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	srv := NewRaft(clustermocks.NewMockNodeSelector(), ms.store, nil)
	require.NoError(t, srv.Open(context.Background(), ms.indexer))
	t.Cleanup(func() { srv.Close(context.Background()) })
	return ms.store
}

// startRaftAuthLeader returns the store of a single-node raft leader with the
// raft auth secret (none when empty) and the RAFT_AUTH_DISABLE_ENFORCEMENT
// setting.
func startRaftAuthLeader(t *testing.T, secret string, disableEnforcement bool) *Store {
	t.Helper()
	ms, _ := newRaftAuthStore(t, secret, disableEnforcement)
	return startRaftAuthLeaderFrom(t, ms).store
}

func startRaftAuthLeaderFrom(t *testing.T, ms *MockStore) *Raft {
	t.Helper()
	st := openRaftAuthStore(t, ms)
	require.NoError(t, st.Notify(ms.cfg.NodeID, fmt.Sprintf("%s:%d", ms.cfg.Host, ms.cfg.RaftPort)))
	require.True(t, tryNTimesWithWait(100, 100*time.Millisecond, st.IsLeader), "node did not become raft leader")
	return NewRaft(clustermocks.NewMockNodeSelector(), st, nil)
}

// addNonvoters adds a non-voter at each address, with the address as its ID.
func addNonvoters(t *testing.T, st *Store, addrs ...string) {
	t.Helper()
	for _, addr := range addrs {
		require.NoError(t, st.raft.Load().AddNonvoter(raft.ServerID(addr), raft.ServerAddress(addr), 0, 0).Error())
	}
}

func requireServer(t *testing.T, st *Store, id string, suffrage raft.ServerSuffrage) {
	t.Helper()
	for _, s := range raftServers(t, st) {
		if string(s.ID) == id {
			require.Equal(t, suffrage, s.Suffrage)
			return
		}
	}
	t.Fatalf("server %s is not in the raft configuration", id)
}

func requireNoServer(t *testing.T, st *Store, id string) {
	t.Helper()
	for _, s := range raftServers(t, st) {
		require.NotEqual(t, raft.ServerID(id), s.ID, "server %s is in the raft configuration", id)
	}
}

func raftServers(t *testing.T, st *Store) []raft.Server {
	t.Helper()
	fut := st.raft.Load().GetConfiguration()
	require.NoError(t, fut.Error())
	return fut.Configuration().Servers
}

// levelEntries counts the TYPE_RAFT_AUTH_LEVEL_SET entries in st's raft.db
// log.
func levelEntries(t *testing.T, st *Store) int {
	t.Helper()
	first, err := st.logStore.FirstIndex()
	require.NoError(t, err)
	last, err := st.logStore.LastIndex()
	require.NoError(t, err)
	n := 0
	for i := max(first, 1); i <= last; i++ {
		var entry raft.Log
		require.NoError(t, st.logStore.GetLog(i, &entry))
		if entry.Type != raft.LogCommand {
			continue
		}
		var req api.ApplyRequest
		if googleproto.Unmarshal(entry.Data, &req) == nil && req.Type == api.ApplyRequest_TYPE_RAFT_AUTH_LEVEL_SET {
			n++
		}
	}
	return n
}

// fakeProbe answers raft auth probes with a level and an error, by address.
type fakeProbe struct {
	mu sync.Mutex
	// calls and nodeIDs hold the address and the node id of each probe.
	calls   []string
	nodeIDs []string
	level   uint32
	err     error
	byAddr  map[string]probeAnswer
}

type probeAnswer struct {
	level uint32
	err   error
}

// newFakeProbe installs on st a fakeProbe that answers level and err.
func newFakeProbe(st *Store, level uint32, err error) *fakeProbe {
	p := &fakeProbe{level: level, err: err, byAddr: map[string]probeAnswer{}}
	st.setAuthProbe(p.probe)
	return p
}

func (p *fakeProbe) probe(_ context.Context, nodeID, addr string) (uint32, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, addr)
	p.nodeIDs = append(p.nodeIDs, nodeID)
	if a, ok := p.byAddr[addr]; ok {
		return a.level, a.err
	}
	return p.level, p.err
}

func (p *fakeProbe) set(level uint32, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.level, p.err = level, err
}

func (p *fakeProbe) setFor(addr string, level uint32, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.byAddr[addr] = probeAnswer{level, err}
}

func (p *fakeProbe) addrs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

func (p *fakeProbe) ids() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.nodeIDs...)
}

func (p *fakeProbe) callCount() int {
	return len(p.addrs())
}

// deadlineProbe records how much time each probe's context had left when the
// probe started. Every probe returns level 1.
type deadlineProbe struct {
	mu   sync.Mutex
	left []time.Duration
}

func newDeadlineProbe(st *Store) *deadlineProbe {
	p := &deadlineProbe{}
	st.setAuthProbe(func(ctx context.Context, _, _ string) (uint32, error) {
		deadline, ok := ctx.Deadline()
		p.mu.Lock()
		defer p.mu.Unlock()
		if !ok {
			p.left = append(p.left, -1)
		} else {
			p.left = append(p.left, time.Until(deadline))
		}
		return 1, nil
	})
	return p
}

// requireDeadline checks that the probe ran once, and that its context's
// deadline was about want after the probe started.
func (p *deadlineProbe) requireDeadline(t *testing.T, want time.Duration) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Len(t, p.left, 1)
	require.Positive(t, p.left[0], "the probe's context has a deadline")
	require.InDelta(t, want, p.left[0], float64(time.Second))
}

// raiseHook calls onRaise when the raft auth guard logs a raise.
type raiseHook struct {
	onRaise func()
}

func (h *raiseHook) Levels() []logrus.Level { return logrus.AllLevels }

func (h *raiseHook) Fire(e *logrus.Entry) error {
	if strings.HasPrefix(e.Message, "raft auth level raised to") {
		h.onRaise()
	}
	return nil
}

func applyAuthLevel(t *testing.T, st *Store, level uint32) Response {
	t.Helper()
	sub, err := googleproto.Marshal(&api.SetRaftAuthLevelRequest{Level: level})
	require.NoError(t, err)
	data, err := googleproto.Marshal(&api.ApplyRequest{Type: api.ApplyRequest_TYPE_RAFT_AUTH_LEVEL_SET, SubCommand: sub})
	require.NoError(t, err)
	resp, ok := st.Apply(&raft.Log{Index: 1, Type: raft.LogCommand, Data: data}).(Response)
	require.True(t, ok)
	return resp
}

// writeStoredAuthLevel writes level to raft.db in dir, as an earlier run of
// the node would have.
func writeStoredAuthLevel(t *testing.T, dir string, level uint64) {
	t.Helper()
	s, err := raftbolt.NewBoltStore(filepath.Join(dir, raftDBName))
	require.NoError(t, err)
	require.NoError(t, s.SetUint64(raftAuthLevelKey, level))
	require.NoError(t, s.Close())
}

func storedAuthLevel(t *testing.T, st *Store) uint64 {
	t.Helper()
	level, err := st.logStore.GetUint64(raftAuthLevelKey)
	require.NoError(t, err)
	return level
}

func requireLevelGauges(t *testing.T, reg prometheus.Gatherer, agreed, working uint32) {
	t.Helper()
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(fmt.Sprintf(`
# HELP weaviate_raft_auth_level Raft auth level of this node: agreed by Raft, or working, which stays 0 while RAFT_AUTH_DISABLE_ENFORCEMENT is set
# TYPE weaviate_raft_auth_level gauge
weaviate_raft_auth_level{kind="agreed"} %d
weaviate_raft_auth_level{kind="working"} %d
`, agreed, working)), "weaviate_raft_auth_level"))
}

func persistSnapshot(t *testing.T, st *Store) []byte {
	t.Helper()
	snapshot, err := st.Snapshot()
	require.NoError(t, err)
	sink := &mocks.SnapshotSink{Buffer: bytes.NewBuffer(nil)}
	require.NoError(t, snapshot.Persist(sink))
	return sink.Buffer.Bytes()
}

// newRestoreTarget returns a store with raft.db open, ready to restore an
// empty schema snapshot.
func newRestoreTarget(t *testing.T) *MockStore {
	t.Helper()
	ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
	openTestLogStore(t, ms.store)
	ms.parser.On("ParseClass", mock.Anything).Return(nil)
	ms.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	return ms
}

// grantPreVotes answers every pre-vote trans receives until the test ends.
func grantPreVotes(t *testing.T, trans *raft.NetworkTransport) {
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for {
			select {
			case rpc := <-trans.Consumer():
				rpc.Respond(&raft.RequestPreVoteResponse{Granted: true}, nil)
			case <-done:
				return
			}
		}
	}()
}

// newStockTransport returns an old peer: hashicorp/raft's own TCP transport.
func newStockTransport(t *testing.T) *raft.NetworkTransport {
	t.Helper()
	trans, err := raft.NewTCPTransport("127.0.0.1:0", nil, 2, time.Second, io.Discard)
	require.NoError(t, err)
	t.Cleanup(func() { trans.Close() })
	return trans
}

// dialRecorder is an old peer's stream layer, like the one raft's TCP
// transport uses. It sends each connection it dials to dialled for the test
// to read. dialled holds one connection, so a test that dials twice must
// read dialled in between.
type dialRecorder struct {
	net.Listener
	dialled chan net.Conn
}

func newDialRecorder(t *testing.T) *dialRecorder {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return &dialRecorder{Listener: lis, dialled: make(chan net.Conn, 1)}
}

func (r *dialRecorder) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", string(addr), timeout)
	if err == nil {
		r.dialled <- conn
	}
	return conn, err
}

// transport returns a stock raft transport over r.
func (r *dialRecorder) transport(t *testing.T) *raft.NetworkTransport {
	t.Helper()
	trans := raft.NewNetworkTransport(r, 2, time.Second, io.Discard)
	t.Cleanup(func() { trans.Close() })
	return trans
}

func testPreVote(t *testing.T, trans *raft.NetworkTransport, target raft.ServerAddress) error {
	t.Helper()
	var resp raft.RequestPreVoteResponse
	return trans.RequestPreVote("Node-1", target, &raft.RequestPreVoteRequest{
		RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax},
		Term:      1,
	}, &resp)
}

// sendClientHello opens a TLS client handshake to addr, as a node with a
// secret would, and returns the handshake's error. It accepts any server
// certificate, so an error means the server did not speak TLS.
func sendClientHello(t *testing.T, addr string) error {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	return tls.Client(conn, &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true}).Handshake()
}

// mapResolver resolves a server id through addrs, and fails for an id that
// addrs does not hold.
type mapResolver struct {
	types.RaftResolver
	addrs map[raft.ServerID]raft.ServerAddress
}

func (r *mapResolver) ServerAddr(id raft.ServerID) (raft.ServerAddress, error) {
	if addr, ok := r.addrs[id]; ok {
		return addr, nil
	}
	return "", fmt.Errorf("could not resolve server id %s", id)
}

// fixedRPCAddr resolves every Raft address to one RPC address.
type fixedRPCAddr string

func (a fixedRPCAddr) Address(string) (string, error) { return string(a), nil }
