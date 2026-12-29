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
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/rpc"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// queuedBehindBlockedApply entries queue for the FSM as separate batches; raft's runFSM answers
// them all before taking its shutdown case with probability 2^-queuedBehindBlockedApply.
const queuedBehindBlockedApply = 64

func TestStoreClose_ReturnsEveryWaitOnAnEntryQueuedForTheFSM(t *testing.T) {
	tests := []struct {
		name string
		seed func(t *testing.T, ctx context.Context, srv *Raft)
		wait func(ctx context.Context, srv *Raft) error
		// entry matches the log entry wait proposes.
		entry func(l *raft.Log) bool
		// answered is the error the wait returns when raft answers its entry before shutting down.
		answered error
	}{
		{
			name:  "apply",
			entry: applyEntryFor("Tail"),
			wait: func(ctx context.Context, srv *Raft) error {
				_, err := srv.AddClass(ctx, &models.Class{Class: "Tail"}, oneShardState())
				return err
			},
		},
		{
			name:  "barrier for a property of a missing class",
			entry: entryOfType(raft.LogBarrier),
			wait: func(ctx context.Context, srv *Raft) error {
				_, err := srv.AddProperty(ctx, "Missing", &models.Property{Name: "p"})
				return err
			},
			answered: schema.ErrClassNotFound,
		},
		{
			name:  "barrier for a tenant of a missing class",
			entry: entryOfType(raft.LogBarrier),
			seed: func(t *testing.T, ctx context.Context, srv *Raft) {
				_, version, err := srv.AddNamespace(ctx, cmd.Namespace{Name: "tenants"})
				require.NoError(t, err)
				require.NoError(t, srv.WaitForUpdate(ctx, version))
			},
			wait: func(ctx context.Context, srv *Raft) error {
				_, err := srv.AddTenants(ctx, "tenants:Missing", &cmd.AddTenantsRequest{Tenants: []*cmd.Tenant{{Name: "t"}}})
				return err
			},
			answered: schema.ErrClassNotFound,
		},
		{
			name:  "leader catch-up barrier",
			entry: entryOfType(raft.LogBarrier),
			wait: func(_ context.Context, srv *Raft) error {
				srv.store.fsmCaughtUpTerm.Store(0)
				return srv.store.waitLeaderFSMCaughtUp()
			},
		},
		{
			name:  "export users barrier",
			entry: entryOfType(raft.LogBarrier),
			wait: func(ctx context.Context, srv *Raft) error {
				_, err := srv.Query(ctx, &cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_EXPORT_USERS, SubCommand: []byte("{}")})
				return err
			},
		},
		{
			name:  "join a non-voter",
			entry: entryOfType(raft.LogConfiguration),
			wait: func(_ context.Context, srv *Raft) error {
				return srv.store.Join("ghost", "127.0.0.1:1", false)
			},
		},
		{
			name:  "remove a server",
			entry: entryOfType(raft.LogConfiguration),
			wait: func(_ context.Context, srv *Raft) error {
				return srv.store.Remove("ghost")
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort(), func(c *Config) { c.Replication.MaximumFactor = 1 })
			entered, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			releaseFSM := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releaseFSM)
			m.indexer.On("Open", mock.Anything).Return(nil)
			m.indexer.On("Close", mock.Anything).Return(nil)
			m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			m.indexer.On("AddClass", mock.MatchedBy(func(r cmd.AddClassRequest) bool { return r.Class.Class == "Blocker" })).
				Run(func(mock.Arguments) { close(entered); <-release }).Return(nil).Once()
			m.indexer.On("AddClass", mock.Anything).Return(nil)
			m.parser.On("ParseClass", mock.Anything).Return(nil)
			m.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()

			srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
			require.NoError(t, srv.Open(ctx, m.indexer))
			rn := srv.store.raft.Load()
			require.NoError(t, srv.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
			awaitRaftState(rn, raft.Leader)
			if tc.seed != nil {
				tc.seed(t, ctx, srv)
			}

			waitCtx, cancelWaits := context.WithCancel(ctx)
			t.Cleanup(cancelWaits)
			results := make(chan error, queuedBehindBlockedApply+1)
			tailErr := make(chan error, 1)
			propose := func(out chan<- error, entry func(*raft.Log) bool, wait func() error) {
				from := rn.LastIndex() + 1
				go func() { out <- wait() }()
				awaitDispatched(t, srv, from, entry)
			}
			addClass := func(name string) func() error {
				return func() error {
					_, err := srv.AddClass(waitCtx, &models.Class{Class: name}, oneShardState())
					return err
				}
			}
			propose(results, applyEntryFor("Blocker"), addClass("Blocker"))
			<-entered
			for i := range queuedBehindBlockedApply {
				class := fmt.Sprintf("Queued%d", i)
				propose(results, applyEntryFor(class), addClass(class))
			}
			propose(tailErr, tc.entry, func() error { return tc.wait(waitCtx, srv) })
			cancelWaits()

			closed := make(chan error, 1)
			go func() { closed <- srv.Close(ctx) }()
			awaitRaftState(rn, raft.Shutdown)
			require.False(t, srv.store.raftHasShutDown())
			releaseFSM()
			require.NoError(t, <-closed)

			for range queuedBehindBlockedApply + 1 {
				if err := <-results; err != nil {
					requireRaftShutdown(t, err)
				}
			}
			if err := <-tailErr; err != nil && (tc.answered == nil || !errors.Is(err, tc.answered)) {
				requireRaftShutdown(t, err)
			}
		})
	}
}

func TestStoreClose_StopsRaftWaits(t *testing.T) {
	errAnswered := errors.New("answered")
	tests := []struct {
		name        string
		open, close bool
		call        func(ctx context.Context, t *testing.T, srv *Raft) error
		want        error
	}{
		{
			name: "answered future on an open store",
			open: true,
			call: func(_ context.Context, _ *testing.T, srv *Raft) error {
				return srv.store.waitFuture(answeredFuture{err: errAnswered})
			},
			want: errAnswered,
		},
		{
			name: "unanswered future on a closed store",
			open: true, close: true,
			call: func(_ context.Context, t *testing.T, srv *Raft) error {
				return srv.store.waitFuture(newUnansweredFuture(t))
			},
			want: raft.ErrRaftShutdown,
		},
		{
			name: "execute stops retrying",
			open: true, close: true,
			call: func(ctx context.Context, _ *testing.T, srv *Raft) error {
				_, err := srv.AddClass(ctx, &models.Class{Class: "AfterClose"}, oneShardState())
				return err
			},
			want: raft.ErrRaftShutdown,
		},
		{
			name: "answered future on a never opened store",
			call: func(_ context.Context, _ *testing.T, srv *Raft) error {
				if srv.store.raftHasShutDown() {
					return raft.ErrRaftShutdown
				}
				return srv.store.waitFuture(answeredFuture{err: errAnswered})
			},
			want: errAnswered,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
			m.indexer.On("Open", mock.Anything).Return(nil)
			m.indexer.On("Close", mock.Anything).Return(nil)
			srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
			if tc.open {
				require.NoError(t, srv.Open(ctx, m.indexer))
				t.Cleanup(func() { require.NoError(t, srv.Close(ctx)) })
			}
			if tc.close {
				require.NoError(t, srv.Close(ctx))
			}
			require.ErrorIs(t, tc.call(ctx, t, srv), tc.want)
		})
	}
}

func TestStoreClose_WaitFutureAnswersAnAppliedEntry(t *testing.T) {
	const applied = 5
	errAnswered := errors.New("answered")
	tests := []struct {
		name    string
		index   uint64
		answers bool
		answer  error
		want    error
	}{
		{name: "applied entry answered without error", index: applied, answers: true},
		{name: "earlier applied entry answered with an error", index: applied - 1, answers: true, answer: errAnswered, want: errAnswered},
		{name: "entry never dispatched", index: 0, want: raft.ErrRaftShutdown},
		{name: "entry dispatched but not applied", index: applied + 1, want: raft.ErrRaftShutdown},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
			m.indexer.On("Open", mock.Anything).Return(nil)
			m.indexer.On("Close", mock.Anything).Return(nil)
			srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
			require.NoError(t, srv.Open(ctx, m.indexer))
			srv.store.lastAppliedIndex.Store(applied)
			require.NoError(t, srv.Close(ctx))

			f := newIndexedFuture(t, tc.index)
			result := make(chan error, 1)
			go func() { result <- srv.store.waitFuture(f) }()
			var err error
			select {
			case <-f.indexRead:
				if tc.answers {
					f.answer <- tc.answer
				}
				err = <-result
			case err = <-result:
			}
			if tc.want == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestStoreClose_ReopenedStoreAcceptsWrites(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort(), func(c *Config) { c.Replication.MaximumFactor = 1 })
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return().Maybe()
	m.indexer.On("AddClass", mock.Anything).Return(nil)
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	m.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
	awaitRaftState(srv.store.raft.Load(), raft.Leader)
	require.NoError(t, srv.Close(ctx))

	require.NoError(t, srv.Open(ctx, m.indexer))
	t.Cleanup(func() { require.NoError(t, srv.Close(ctx)) })
	awaitRaftState(srv.store.raft.Load(), raft.Leader)
	_, err := srv.AddClass(ctx, &models.Class{Class: "AfterReopen"}, oneShardState())
	require.NoError(t, err)
}

func TestStoreClose_WaitFutureIgnoresAnEntryAppliedAfterReopen(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort(), func(c *Config) { c.Replication.MaximumFactor = 1 })
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return().Maybe()
	m.indexer.On("AddClass", mock.Anything).Return(nil)
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	m.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
	rn := srv.store.raft.Load()
	awaitRaftState(rn, raft.Leader)
	require.NoError(t, srv.Close(ctx))

	f := &reopenedFuture{index: rn.LastIndex() + 1, indexRead: make(chan struct{}), proceed: make(chan struct{})}
	result := make(chan error, 1)
	go func() { result <- srv.store.waitFuture(f) }()
	<-f.indexRead

	require.NoError(t, srv.Open(ctx, m.indexer))
	t.Cleanup(func() { require.NoError(t, srv.Close(ctx)) })
	awaitRaftState(srv.store.raft.Load(), raft.Leader)
	for i := 0; srv.store.lastAppliedIndex.Load() < f.index; i++ {
		_, err := srv.AddClass(ctx, &models.Class{Class: fmt.Sprintf("AfterReopen%d", i)}, oneShardState())
		require.NoError(t, err)
	}
	close(f.proceed)
	require.ErrorIs(t, <-result, raft.ErrRaftShutdown)
}

// reopenedFuture is an entry its raft instance dropped; Index and Error both wait for proceed.
type reopenedFuture struct {
	index     uint64
	indexRead chan struct{}
	readOnce  sync.Once
	proceed   chan struct{}
}

func (f *reopenedFuture) Index() uint64 {
	f.readOnce.Do(func() { close(f.indexRead) })
	<-f.proceed
	return f.index
}

func (f *reopenedFuture) Error() error {
	<-f.proceed
	return errors.New("answered by a later raft instance")
}

// indexedFuture is answered only through answer; Index closes indexRead on its first call.
type indexedFuture struct {
	index     uint64
	indexRead chan struct{}
	readOnce  sync.Once
	answer    chan error
}

func newIndexedFuture(t *testing.T, index uint64) *indexedFuture {
	f := &indexedFuture{index: index, indexRead: make(chan struct{}), answer: make(chan error, 1)}
	t.Cleanup(func() { close(f.answer) })
	return f
}

func (f *indexedFuture) Index() uint64 {
	f.readOnce.Do(func() { close(f.indexRead) })
	return f.index
}

func (f *indexedFuture) Error() error { return <-f.answer }

type answeredFuture struct{ err error }

func (f answeredFuture) Error() error { return f.err }

type unansweredFuture struct{ done chan struct{} }

func newUnansweredFuture(t *testing.T) unansweredFuture {
	f := unansweredFuture{done: make(chan struct{})}
	t.Cleanup(func() { close(f.done) })
	return f
}

func (f unansweredFuture) Error() error {
	<-f.done
	return nil
}

func oneShardState() *sharding.State {
	return &sharding.State{Physical: map[string]sharding.Physical{"S0": {Name: "S0", BelongsToNodes: []string{"Node-1"}}}}
}

// applyEntryFor matches the apply entry for class; the leader proposes others, e.g. its cluster id.
func applyEntryFor(class string) func(*raft.Log) bool {
	return func(l *raft.Log) bool {
		var req cmd.ApplyRequest
		return l.Type == raft.LogCommand && proto.Unmarshal(l.Data, &req) == nil && req.Class == class
	}
}

func entryOfType(typ raft.LogType) func(*raft.Log) bool {
	return func(l *raft.Log) bool { return l.Type == typ }
}

// requireRaftShutdown also pins it unretried: the waits' ctx is cancelled, so a retry would return context.Canceled.
func requireRaftShutdown(t *testing.T, err error) {
	t.Helper()
	require.ErrorIs(t, err, raft.ErrRaftShutdown)
	require.NotErrorIs(t, err, types.ErrFSMNotCaughtUp)
	require.True(t, types.IsNoLeader(err), "IsNoLeader(%v)", err)
}

// awaitDispatched returns once raft has handed the FSM an entry at or after from that matches entry.
func awaitDispatched(t *testing.T, srv *Raft, from uint64, entry func(*raft.Log) bool) {
	t.Helper()
	rn := srv.store.raft.Load()
	for next := from; ; {
		for ; next <= rn.AppliedIndex(); next++ {
			var l raft.Log
			require.NoError(t, srv.store.logCache.GetLog(next, &l))
			if entry(&l) {
				return
			}
		}
		runtime.Gosched()
	}
}

func awaitRaftState(rn *raft.Raft, want raft.RaftState) {
	for rn.State() != want {
		runtime.Gosched()
	}
}

func TestStoreOpen_OneNodeRecoveryAcceptsWrites(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort(), func(c *Config) { c.Replication.MaximumFactor = 1 })
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return().Maybe()
	m.indexer.On("AddClass", mock.Anything).Return(nil)
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	m.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
	awaitRaftState(srv.store.raft.Load(), raft.Leader)
	_, err := srv.AddClass(ctx, &models.Class{Class: "BeforeRecovery"}, oneShardState())
	require.NoError(t, err)
	require.NoError(t, srv.Close(ctx))

	srv.store.cfg.EnableOneNodeRecovery = true
	srv.store.cfg.ForceOneNodeRecovery = true
	require.NoError(t, srv.Open(ctx, m.indexer))
	t.Cleanup(func() { require.NoError(t, srv.Close(ctx)) })
	awaitRaftState(srv.store.raft.Load(), raft.Leader)
	_, err = srv.AddClass(ctx, &models.Class{Class: "AfterRecovery"}, oneShardState())
	require.NoError(t, err)
}

func TestServiceClose_ReturnsWithForwardedWritesQueuedForTheFSM(t *testing.T) {
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort(), func(c *Config) { c.Replication.MaximumFactor = 1 })
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseFSM := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseFSM)
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.indexer.On("AddClass", mock.MatchedBy(func(r cmd.AddClassRequest) bool { return r.Class.Class == "Blocker" })).
		Run(func(mock.Arguments) { close(entered); <-release }).Return(nil).Once()
	m.indexer.On("AddClass", mock.Anything).Return(nil)
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	m.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()

	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	rn := srv.store.raft.Load()
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
	awaitRaftState(rn, raft.Leader)

	rpcAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
	rpcServer := rpc.NewServer(m.store, srv, rpcAddr, 1<<20, nil, m.store.authGuard, m.logger)
	require.NoError(t, rpcServer.Open())
	svc := &Service{
		Raft:               srv,
		rpcServer:          rpcServer,
		rpcClient:          rpc.NewClient(nil, 1<<20, m.store.authGuard, m.logger),
		logger:             m.logger,
		closeBootstrapper:  make(chan struct{}, 1),
		closeWaitForDB:     make(chan struct{}, 1),
		closeOnFSMCaughtUp: make(chan struct{}, 1),
	}

	conn, err := grpc.NewClient(rpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	follower := cmd.NewClusterServiceClient(conn)
	results := make(chan error, queuedBehindBlockedApply+1)
	forward := func(class string) {
		sub, err := json.Marshal(&cmd.AddClassRequest{Class: &models.Class{Class: class}, State: oneShardState()})
		require.NoError(t, err)
		from := rn.LastIndex() + 1
		go func() {
			_, err := follower.Apply(ctx, &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_ADD_CLASS, Class: class, SubCommand: sub})
			results <- err
		}()
		awaitDispatched(t, srv, from, applyEntryFor(class))
	}
	forward("Blocker")
	<-entered
	for i := range queuedBehindBlockedApply {
		forward(fmt.Sprintf("Queued%d", i))
	}

	closed := make(chan error, 1)
	go func() { closed <- svc.Close(ctx) }()
	awaitRaftState(rn, raft.Shutdown)
	require.False(t, srv.store.raftHasShutDown())
	releaseFSM()
	require.NoError(t, <-closed)

	for range queuedBehindBlockedApply + 1 {
		if err := <-results; err != nil {
			require.Equal(t, rpc.NotLeaderRPCCode, status.Code(err), "%v", err)
			require.ErrorContains(t, err, types.ErrLeaderNotFound.Error())
		}
	}
}
