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
	"maps"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/resolver"
	"github.com/weaviate/weaviate/cluster/rpc"
	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
)

// queryErrClient answers every forwarded Query with payload and err. Its
// other methods are nil and panic if called.
type queryErrClient struct {
	client
	payload []byte
	err     error
}

func (c *queryErrClient) Query(context.Context, string, *cmd.QueryRequest) (*cmd.QueryResponse, error) {
	return &cmd.QueryResponse{Payload: c.payload}, c.err
}

// attachFollowerWithLeader gives store a real raft instance that is a
// nonvoter following a separate single-voter leader, so Raft.Query forwards
// to the leader through the rpc client.
func attachFollowerWithLeader(t *testing.T, store *Store) {
	t.Helper()
	leaderAddr, leaderTrans := raft.NewInmemTransport("leader")
	followerAddr, followerTrans := raft.NewInmemTransport("follower")
	leaderTrans.Connect(followerAddr, followerTrans)
	followerTrans.Connect(leaderAddr, leaderTrans)

	newNode := func(id raft.ServerID, fsm raft.FSM, trans raft.Transport) *raft.Raft {
		cfg := raft.DefaultConfig()
		cfg.LocalID = id
		cfg.Logger = hclog.NewNullLogger()
		cfg.HeartbeatTimeout = 50 * time.Millisecond
		cfg.ElectionTimeout = 50 * time.Millisecond
		cfg.LeaderLeaseTimeout = 50 * time.Millisecond
		inmem := raft.NewInmemStore()
		r, err := raft.NewRaft(cfg, fsm, inmem, inmem, raft.NewInmemSnapshotStore(), trans)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, r.Shutdown().Error()) })
		return r
	}

	leader := newNode("leader", &raft.MockFSM{}, leaderTrans)
	require.NoError(t, leader.BootstrapCluster(raft.Configuration{Servers: []raft.Server{
		{Suffrage: raft.Voter, ID: "leader", Address: leaderAddr},
		{Suffrage: raft.Nonvoter, ID: "follower", Address: followerAddr},
	}}).Error())
	store.raft.Store(newNode("follower", store, followerTrans))

	require.True(t, tryNTimesWithWait(50, 100*time.Millisecond, func() bool {
		return store.Leader() == string(leaderAddr)
	}), "follower never learned the leader")
}

func TestGetDistributedTask(t *testing.T) {
	m := NewMockStore(t, "node-1", 0)
	attachFollowerWithLeader(t, m.store)
	cl := &queryErrClient{}
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, cl)

	// A pre-v1.40 leader has no case for TYPE_DISTRIBUTED_TASK_GET and prints
	// the type as a number. The text is what its rpc server sends; the join is
	// what this node's rpc client rebuilds for codes.Unimplemented.
	unknownCommand := errors.Join(
		status.Error(codes.Unimplemented, "unknown command type 301: consider upgrading to newer version"),
		types.ErrUnknownCommand)
	leaderFault := status.Error(codes.Internal, "leader fault")
	// The leader-local query error keeps the sentinel in its chain.
	notExistOnLeader := fmt.Errorf("could not get distributed task: %w", distributedtask.ErrTaskDoesNotExist)
	// The same error after the gRPC hop. The leader's rpc server sends only
	// the text of store_query.go's wrap around wrapPermanent. This node's rpc
	// client passes the FailedPrecondition status through, so the sentinel is
	// gone.
	notExistFlattened := status.Error(distributedtask.PermanentRejectionRPCCode,
		"could not get distributed task: [dtm-perm/task-not-exist] task ns/task-1 does not exist: task does not exist\npermanent FSM rejection")

	tests := []struct {
		name     string
		queryErr error
		wantErr  error
	}{
		{name: "a leader that does not know the query type propagates as an error", queryErr: unknownCommand, wantErr: types.ErrUnknownCommand},
		{name: "other query errors propagate", queryErr: leaderFault, wantErr: leaderFault},
		{name: "a missing task returns no task and no error", queryErr: notExistOnLeader},
		{name: "a missing task flattened by the gRPC hop returns no task and no error", queryErr: notExistFlattened},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cl.err = tt.queryErr
			task, err := srv.GetDistributedTask(context.Background(), "ns", "task-1")
			assert.Nil(t, task)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

// The by-id answer carries no unit counts, so the fetched task must rebuild
// them before its unit questions are asked.
func TestGetDistributedTaskCountsUnits(t *testing.T) {
	m := NewMockStore(t, "node-1", 0)
	attachFollowerWithLeader(t, m.store)
	payload, err := json.Marshal(&distributedtask.GetDistributedTaskResponse{Task: &distributedtask.Task{
		Namespace:      "ns",
		TaskDescriptor: distributedtask.TaskDescriptor{ID: "task-1", Version: 1},
		Status:         distributedtask.TaskStatusStarted,
		Units: map[string]*distributedtask.Unit{
			"u1": {ID: "u1", NodeID: "node-1", Status: distributedtask.UnitStatusFailed},
			"u2": {ID: "u2", Status: distributedtask.UnitStatusPending},
		},
	}})
	require.NoError(t, err)
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, &queryErrClient{payload: payload})

	task, err := srv.GetDistributedTask(context.Background(), "ns", "task-1")
	require.NoError(t, err)
	require.NotNil(t, task)
	assert.True(t, task.AnyUnitFailed(), "the failed unit must count")
	assert.False(t, task.AllUnitsTerminal(), "the pending unit must count")
	assert.True(t, task.NodeHasNonTerminalUnits("node-2"), "an unclaimed unit counts for every node")
}

func TestListDistributedTasksUnreachableLeader(t *testing.T) {
	list := func(ctx context.Context, srv *Raft) error {
		_, err := srv.ListDistributedTasks(ctx)
		return err
	}
	write := func(ctx context.Context, srv *Raft) error {
		return srv.MarkDistributedTaskFinalized(ctx, "ns", "t", 1)
	}
	bounded := 100 * time.Millisecond
	tests := []struct {
		name            string
		call            func(context.Context, *Raft) error
		consistencyWait time.Duration
		callerCancel    time.Duration
		wantCode        codes.Code
	}{
		{name: "caller without deadline", call: list, consistencyWait: bounded, wantCode: codes.DeadlineExceeded},
		{name: "header list, caller without deadline", consistencyWait: bounded, wantCode: codes.DeadlineExceeded, call: func(ctx context.Context, srv *Raft) error {
			_, err := srv.ListDistributedTaskHeaders(ctx)
			return err
		}},
		{name: "caller without deadline cancels first", call: list, consistencyWait: time.Hour, callerCancel: 100 * time.Millisecond, wantCode: codes.Canceled},
		{name: "task write, caller cancels first", call: write, consistencyWait: time.Hour, callerCancel: 100 * time.Millisecond, wantCode: codes.Canceled},
		{name: "unit completion", consistencyWait: bounded, wantCode: codes.DeadlineExceeded, call: func(ctx context.Context, srv *Raft) error {
			return srv.RecordDistributedTaskUnitCompletion(ctx, "ns", "t", 1, "node-1", "u")
		}},
		{name: "unit progress", consistencyWait: bounded, wantCode: codes.DeadlineExceeded, call: func(ctx context.Context, srv *Raft) error {
			return srv.UpdateDistributedTaskUnitProgress(ctx, "ns", "t", 1, "node-1", "u", 0.5)
		}},
		{name: "clean up", consistencyWait: bounded, wantCode: codes.DeadlineExceeded, call: func(ctx context.Context, srv *Raft) error {
			return srv.CleanUpDistributedTask(ctx, "ns", "t", 1)
		}},
		{name: "mark failed", consistencyWait: bounded, wantCode: codes.DeadlineExceeded, call: func(ctx context.Context, srv *Raft) error {
			return srv.MarkDistributedTaskFailed(ctx, "ns", "t", 1, "e")
		}},
		{name: "post-completion ack", consistencyWait: bounded, wantCode: codes.DeadlineExceeded, call: func(ctx context.Context, srv *Raft) error {
			return srv.RecordDistributedTaskPostCompletionAck(ctx, "ns", "t", 1, "g", "node-1", true, "")
		}},
		{name: "preparation ack", consistencyWait: bounded, wantCode: codes.DeadlineExceeded, call: func(ctx context.Context, srv *Raft) error {
			return srv.RecordDistributedTaskPreparationCompleteAck(ctx, "ns", "t", 1, "g", "node-1", true, "")
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewMockStore(t, "node-1", 0)
			m.store.cfg.ConsistencyWaitTimeout = tt.consistencyWait
			// The RPC client below dials a freed port, so this leader never answers.
			heartbeatFromLeader(t, m.store)

			cl := rpc.NewClient(resolver.NewRpc(false, utils.MustGetFreeTCPPort()), 1<<20, false, m.logger)
			t.Cleanup(cl.Close)
			srv := NewRaft(mocks.NewMockNodeSelector(), m.store, cl)

			ctx := context.Background()
			if tt.callerCancel > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				defer cancel()
				time.AfterFunc(tt.callerCancel, cancel)
			}
			done := make(chan error, 1)
			go func() { done <- tt.call(ctx, srv) }()
			select {
			case err := <-done:
				require.Equal(t, tt.wantCode, status.Code(err))
			case <-time.After(5 * time.Second):
				t.Fatal("call did not return")
			}
		})
	}
}

func TestSchedulerTickSurvivesUnreachableLeader(t *testing.T) {
	m := NewMockStore(t, "node-1", 0)
	m.store.cfg.ConsistencyWaitTimeout = 100 * time.Millisecond
	apply := func(sub any) *cmd.ApplyRequest {
		raw, err := json.Marshal(sub)
		require.NoError(t, err)
		return &cmd.ApplyRequest{SubCommand: raw}
	}
	tasks := m.store.distributedTasksManager
	require.NoError(t, tasks.AddTask(apply(&cmd.AddDistributedTaskRequest{Namespace: "ns", Id: "t", UnitIds: []string{"u"}}), 1))
	require.NoError(t, tasks.RecordUnitCompletion(apply(&cmd.RecordDistributedTaskUnitCompletionRequest{
		Namespace: "ns", Id: "t", Version: 1, NodeId: "node-1", UnitId: "u",
	})))
	heartbeatFromLeader(t, m.store)
	cl := rpc.NewClient(resolver.NewRpc(false, utils.MustGetFreeTCPPort()), 1<<20, false, m.logger)
	t.Cleanup(cl.Close)
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, cl)

	clock := clockwork.NewFakeClock()
	provider := &tickCountingProvider{}
	sched := distributedtask.NewScheduler(distributedtask.SchedulerParams{
		TaskSource:       srv.SchedulerTaskSource(),
		TaskFinalizer:    srv,
		TaskCleaner:      srv,
		Providers:        map[string]distributedtask.Provider{"ns": provider},
		Clock:            clock,
		Logger:           m.logger,
		LocalNode:        "node-1",
		TickInterval:     time.Minute,
		CompletedTaskTTL: time.Hour,
	})
	require.NoError(t, sched.Start(context.Background()))
	t.Cleanup(sched.Close)
	require.NoError(t, clock.BlockUntilContext(context.Background(), 1))

	for tick := 1; tick <= 2; tick++ {
		before := provider.calls.Load()
		clock.Advance(time.Minute)
		require.Eventually(t, func() bool { return provider.calls.Load() > before }, 5*time.Second, 10*time.Millisecond,
			"tick %d did not finish", tick)
	}
}

type tickCountingProvider struct{ calls atomic.Int32 }

func (p *tickCountingProvider) SetCompletionRecorder(distributedtask.TaskCompletionRecorder) {}

func (p *tickCountingProvider) GetLocalTasks() []distributedtask.TaskDescriptor {
	p.calls.Add(1)
	return nil
}

func (p *tickCountingProvider) CleanupTask(distributedtask.TaskDescriptor) error { return nil }

func (p *tickCountingProvider) StartTask(*distributedtask.Task) (distributedtask.TaskHandle, error) {
	return nil, errors.New("this node owns no unit")
}

func heartbeatFromLeader(t *testing.T, store *Store) {
	t.Helper()
	followerTransport := attachFollowerRaft(t, store)
	leaderAddr, leaderTransport := raft.NewInmemTransport("127.0.0.1:1")
	leaderTransport.Connect(followerTransport.LocalAddr(), followerTransport)
	require.NoError(t, leaderTransport.AppendEntries("node-1", followerTransport.LocalAddr(),
		&raft.AppendEntriesRequest{RPCHeader: raft.RPCHeader{
			ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("leader"), Addr: []byte(leaderAddr),
		}, Term: 1},
		&raft.AppendEntriesResponse{}))
	require.Equal(t, string(leaderAddr), store.Leader())
}

func TestSchedulerTaskSource(t *testing.T) {
	for _, tt := range []struct {
		name   string
		leader bool
	}{
		{name: "leader known", leader: true},
		{name: "no leader"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := NewMockStore(t, "node-1", 0)
			sub, err := json.Marshal(&cmd.AddDistributedTaskRequest{Namespace: "ns", Id: "t", UnitIds: []string{"u"}})
			require.NoError(t, err)
			require.NoError(t, m.store.distributedTasksManager.AddTask(&cmd.ApplyRequest{SubCommand: sub}, 1))
			if tt.leader {
				heartbeatFromLeader(t, m.store)
			} else {
				attachFollowerRaft(t, m.store)
				require.Empty(t, m.store.Leader())
			}

			var c distributedtask.TaskCopy
			err = NewRaft(mocks.NewMockNodeSelector(), m.store, nil).SchedulerTaskSource().UpdateTaskCopy(&c)
			if !tt.leader {
				require.ErrorIs(t, err, types.ErrLeaderNotFound)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []distributedtask.TaskDescriptor{{ID: "t", Version: 1}}, slices.Collect(maps.Keys(c.Tasks()["ns"])))
		})
	}
}

// The header query answers as the full list does about headers, statuses and groups, at a tenth of the bytes.
func TestDistributedTaskHeadersQuery(t *testing.T) {
	newManager := func() *distributedtask.Manager {
		return distributedtask.NewManager(distributedtask.ManagerParameters{
			ConflictDetectors: map[string]distributedtask.ConflictDetector{
				"ns": decodeCollection(func(p []byte) (string, bool) { return string(p), len(p) > 0 }),
			},
		})
	}
	m := NewMockStore(t, "node-1", 0)
	m.store.distributedTasksManager = newManager()
	specs := make([]*cmd.UnitSpec, 0, 10_000)
	for i := range 10_000 {
		group, node := fmt.Sprintf("tenant-%03d", i%1000), fmt.Sprintf("node-%d", i/1000)
		specs = append(specs, &cmd.UnitSpec{Id: group + "__" + node, GroupId: group, Node: node})
	}
	apply := func(sub any, call func(*cmd.ApplyRequest) error) {
		raw, err := json.Marshal(sub)
		require.NoError(t, err)
		require.NoError(t, call(&cmd.ApplyRequest{SubCommand: raw}))
	}
	tasks := m.store.distributedTasksManager
	apply(&cmd.AddDistributedTaskRequest{
		Namespace: "ns", Id: "t", Payload: []byte("C"), UnitSpecs: specs, NeedsPreparationBarrier: true,
	}, func(r *cmd.ApplyRequest) error { return tasks.AddTask(r, 1) })
	decided := "tenant-000"
	for n := range 10 {
		node := fmt.Sprintf("node-%d", n)
		apply(&cmd.RecordDistributedTaskUnitCompletionRequest{Namespace: "ns", Id: "t", Version: 1, UnitId: decided + "__" + node, NodeId: node},
			tasks.RecordUnitCompletion)
	}
	for n := range 10 {
		apply(&cmd.RecordDistributedTaskPreparationCompleteAckRequest{
			Namespace: "ns", Id: "t", Version: 1, GroupId: &decided, NodeId: fmt.Sprintf("node-%d", n), Success: true,
		}, tasks.RecordPreparationCompleteAck)
	}
	// An ungrouped task, whose status entry reads the "" group.
	ungrouped := ""
	apply(&cmd.AddDistributedTaskRequest{
		Namespace: "ns", Id: "u", Payload: []byte("C"), UnitSpecs: []*cmd.UnitSpec{{Id: "u", Node: "node-0"}}, NeedsPreparationBarrier: true,
	}, func(r *cmd.ApplyRequest) error { return tasks.AddTask(r, 2) })
	apply(&cmd.RecordDistributedTaskUnitCompletionRequest{Namespace: "ns", Id: "u", Version: 2, UnitId: "u", NodeId: "node-0"},
		tasks.RecordUnitCompletion)
	apply(&cmd.RecordDistributedTaskPreparationCompleteAckRequest{
		Namespace: "ns", Id: "u", Version: 2, GroupId: &ungrouped, NodeId: "node-0", Success: true,
	}, tasks.RecordPreparationCompleteAck)

	full, err := m.store.Query(&cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_DISTRIBUTED_TASK_LIST})
	require.NoError(t, err)
	headers, err := m.store.Query(&cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_DISTRIBUTED_TASK_HEADERS})
	require.NoError(t, err)
	receiver := newManager()
	fullTasks, err := receiver.DecodeTaskList(full.Payload)
	require.NoError(t, err)
	headerTasks, err := receiver.DecodeTaskHeaders(headers.Payload)
	require.NoError(t, err)

	require.Len(t, headerTasks["ns"], len(fullTasks["ns"]))
	for i, want := range fullTasks["ns"] {
		got := headerTasks["ns"][i]
		require.Equal(t, want.TaskDescriptor, got.TaskDescriptor)
		require.Nil(t, got.Units)
		require.ElementsMatch(t, want.Groups(), got.Groups())
		require.Equal(t, want.Header(), got.Header())
		require.Equal(t, want.Status, got.Status)
		require.Equal(t, want.SwapDecidedGroups, got.SwapDecidedGroups)
		require.Equal(t, want.StatusEntryFor(decided), got.StatusEntryFor(decided))
	}
	require.Less(t, len(headers.Payload)*10, len(full.Payload))
}
