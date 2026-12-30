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

// queuedBehindBlockedApply separate FSM batches all get answered before shutdown with probability 2^-n.
const queuedBehindBlockedApply = 64

func TestServiceClose_ReturnsEveryWaitOnAnEntryQueuedForTheFSM(t *testing.T) {
	tests := []struct {
		name  string
		seed  func(t *testing.T, ctx context.Context, srv *Raft)
		wait  func(ctx context.Context, srv *Raft) error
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
			entered, release := make(chan struct{}), make(chan struct{})
			srv, m := openRaft(t, "Node-1", func(m MockStore) {
				m.indexer.On("AddClass", mock.MatchedBy(func(r cmd.AddClassRequest) bool { return r.Class.Class == "Blocker" })).
					Run(func(mock.Arguments) { close(entered); <-release }).Return(nil).Once()
			})
			releaseFSM := sync.OnceFunc(func() { close(release) })
			t.Cleanup(releaseFSM)
			rn := srv.store.raft.Load()
			require.NoError(t, srv.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
			awaitRaftState(rn, raft.Leader)
			if tc.seed != nil {
				tc.seed(t, ctx, srv)
			}
			rpcAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
			svc := &Service{
				Raft:               srv,
				rpcServer:          rpc.NewServer(m.store, srv, rpcAddr, 1<<20, nil, m.store.authGuard, m.logger),
				rpcClient:          rpc.NewClient(nil, 1<<20, m.store.authGuard, m.logger),
				logger:             m.logger,
				closeBootstrapper:  make(chan struct{}, 1),
				closeWaitForDB:     make(chan struct{}, 1),
				closeOnFSMCaughtUp: make(chan struct{}, 1),
			}
			require.NoError(t, svc.rpcServer.Open())
			conn, err := grpc.NewClient(rpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })

			waitCtx, cancelWaits := context.WithCancel(ctx)
			t.Cleanup(cancelWaits)
			forwarded := make(chan error, queuedBehindBlockedApply+1)
			tailErr := make(chan error, 1)
			propose := func(out chan<- error, entry func(*raft.Log) bool, wait func() error) {
				from := rn.LastIndex() + 1
				go func() { out <- wait() }()
				awaitDispatched(t, srv, from, entry)
			}
			forward := func(class string) {
				sub, err := json.Marshal(&cmd.AddClassRequest{Class: &models.Class{Class: class}, State: oneShardState()})
				require.NoError(t, err)
				req := &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_ADD_CLASS, Class: class, SubCommand: sub}
				propose(forwarded, applyEntryFor(class), func() error {
					_, err := cmd.NewClusterServiceClient(conn).Apply(ctx, req)
					return err
				})
			}
			forward("Blocker")
			<-entered
			for i := range queuedBehindBlockedApply {
				forward(fmt.Sprintf("Queued%d", i))
			}
			propose(tailErr, tc.entry, func() error { return tc.wait(waitCtx, srv) })
			cancelWaits()

			closed := make(chan error, 1)
			go func() { closed <- svc.Close(ctx) }()
			awaitRaftState(rn, raft.Shutdown)
			require.False(t, srv.store.raftHasShutDown())
			releaseFSM()
			require.NoError(t, <-closed)

			for range queuedBehindBlockedApply + 1 {
				if err := <-forwarded; err != nil {
					require.Equal(t, rpc.NotLeaderRPCCode, status.Code(err), "%v", err)
					require.ErrorContains(t, err, types.ErrLeaderNotFound.Error())
				}
			}
			if err := <-tailErr; err != nil && (tc.answered == nil || !errors.Is(err, tc.answered)) {
				require.ErrorIs(t, err, raft.ErrRaftShutdown)
				require.NotErrorIs(t, err, types.ErrFSMNotCaughtUp)
				require.True(t, types.IsNoLeader(err), "IsNoLeader(%v)", err)
			}
		})
	}
}

func TestStoreClose_WaitFutureAnswersOnlyAnAppliedEntry(t *testing.T) {
	const applied = 5
	errAnswered := errors.New("answered")
	require.False(t, new(Store).raftHasShutDown())
	tests := []struct {
		name   string
		index  uint64
		config bool
		want   error
	}{
		{name: "applied entry", index: applied, want: errAnswered},
		{name: "applied configuration entry", index: applied, config: true, want: errAnswered},
		{name: "earlier applied entry", index: applied - 1, want: errAnswered},
		{name: "entry never dispatched", index: 0, want: raft.ErrRaftShutdown},
		{name: "entry dispatched but not applied", index: applied + 1, want: raft.ErrRaftShutdown},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			srv, _ := openRaft(t, "Node-1")
			if tc.config {
				srv.store.StoreConfiguration(applied, raft.Configuration{})
			} else {
				srv.store.Apply(&raft.Log{Index: applied, Type: raft.LogCommand})
			}
			srv.store.lastAppliedIndex.Store(applied + 1)
			require.NoError(t, srv.Close(ctx))
			_, err := srv.AddClass(ctx, &models.Class{Class: "AfterClose"}, oneShardState())
			require.ErrorIs(t, err, raft.ErrRaftShutdown)
			require.ErrorIs(t, waitGated(srv, srv.store.raftShutDown.Load(), tc.index, errAnswered, func() {}), tc.want)
		})
	}
}

func TestStoreClose_WaitFutureIgnoresAnEntryAppliedAfterReopen(t *testing.T) {
	tests := []struct {
		name       string
		reopen     func(*Config)
		beforeWait bool
	}{
		{name: "reopen", reopen: func(*Config) {}},
		{name: "one-node recovery", reopen: func(c *Config) { c.EnableOneNodeRecovery, c.ForceOneNodeRecovery = true, true }},
		{name: "reopen before the wait starts", reopen: func(*Config) {}, beforeWait: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			srv, m := openRaft(t, "Node-1")
			require.NoError(t, srv.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
			awaitRaftState(srv.store.raft.Load(), raft.Leader)
			sig, _ := srv.store.raftInstance()
			require.NoError(t, srv.Close(ctx))
			index := srv.store.raft.Load().LastIndex() + 1
			tc.reopen(&srv.store.cfg)
			reopen := func() {
				require.NoError(t, srv.Open(ctx, m.indexer))
				awaitRaftState(srv.store.raft.Load(), raft.Leader)
				for i := 0; i == 0 || srv.store.lastAppliedIndex.Load() < index; i++ {
					_, err := srv.AddClass(ctx, &models.Class{Class: fmt.Sprintf("AfterReopen%d", i)}, oneShardState())
					require.NoError(t, err)
				}
			}
			if tc.beforeWait {
				reopen()
				reopen = func() {}
			}

			err := waitGated(srv, sig, index, errors.New("answered by a later raft instance"), reopen)
			require.ErrorIs(t, err, raft.ErrRaftShutdown)
		})
	}
}

func TestStoreRemove_LeaderRemovingItselfStaysUpAsFollower(t *testing.T) {
	srv, m1 := openRaft(t, "node-1")
	_, m2 := openRaft(t, "node-2")
	n1 := srv.store
	require.NoError(t, n1.Notify(m1.cfg.NodeID, fmt.Sprintf("%s:%d", m1.cfg.Host, m1.cfg.RaftPort)))
	awaitRaftState(n1.raft.Load(), raft.Leader)
	require.NoError(t, n1.Join(m2.cfg.NodeID, fmt.Sprintf("%s:%d", m2.cfg.Host, m2.cfg.RaftPort), true))

	removed := make(chan error, 1)
	go func() { removed <- n1.Remove(m1.cfg.NodeID) }()
	for n1.IsLeader() {
		runtime.Gosched()
	}
	require.Equal(t, raft.Follower, n1.raft.Load().State())
	require.NoError(t, <-removed)
}

// openRaft opens a voter, closed on cleanup; setup registers mocks that must match before the defaults.
func openRaft(t *testing.T, id string, setup ...func(MockStore)) (*Raft, MockStore) {
	t.Helper()
	m := NewMockStore(t, id, utils.MustGetFreeTCPPort(), func(c *Config) { c.Replication.MaximumFactor = 1 })
	for _, s := range setup {
		s(m)
	}
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.indexer.On("AddClass", mock.Anything).Return(nil)
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	m.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	require.NoError(t, srv.Open(context.Background(), m.indexer))
	t.Cleanup(func() { require.NoError(t, srv.Close(context.Background())) })
	return srv, m
}

// waitGated runs waitFuture on an entry at index answering answer; its Index and Error block until between returns.
func waitGated(srv *Raft, sig *raftShutdownSignal, index uint64, answer error, between func()) error {
	f := &gatedFuture{index: index, answer: answer, indexRead: make(chan struct{}), proceed: make(chan struct{})}
	result := make(chan error, 1)
	go func() { result <- srv.store.waitFuture(sig, f) }()
	<-f.indexRead
	between()
	close(f.proceed)
	return <-result
}

type gatedFuture struct {
	index              uint64
	answer             error
	indexRead, proceed chan struct{}
}

func (f *gatedFuture) Index() uint64 {
	close(f.indexRead)
	<-f.proceed
	return f.index
}

func (f *gatedFuture) Error() error {
	<-f.proceed
	return f.answer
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
