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
	"net"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/resolver"
	"github.com/weaviate/weaviate/cluster/rpc"
	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/cluster/utils"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func openSingleNodeLeader(t *testing.T) (*Raft, MockStore) {
	t.Helper()
	ctx := context.Background()
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort())
	addr := fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	t.Cleanup(func() { require.NoError(t, srv.Close(ctx)) })
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, addr))
	require.NoError(t, srv.WaitUntilDBRestored(ctx, time.Second, make(chan struct{})))
	require.True(t, tryNTimesWithWait(300, 100*time.Millisecond, srv.store.IsLeader))
	return srv, m
}

func addBarrierClass(ctx context.Context, srv *Raft, name string) (uint64, error) {
	return srv.AddClass(ctx, &models.Class{Class: name}, &sharding.State{
		Physical: map[string]sharding.Physical{"S0": {Name: "S0", BelongsToNodes: []string{"Node-1"}}},
	})
}

// TestAppliedIndexBarrierLeader pins that the leader answers only after its FSM applied every entry before the barrier.
func TestAppliedIndexBarrierLeader(t *testing.T) {
	t.Run("returns at least the index of an applied entry", func(t *testing.T) {
		srv, m := openSingleNodeLeader(t)
		m.indexer.On("AddClass", mock.Anything).Return(nil)

		version, err := addBarrierClass(context.Background(), srv, "Applied")
		require.NoError(t, err)

		got, err := srv.AppliedIndexBarrier(context.Background())
		require.NoError(t, err)
		require.GreaterOrEqual(t, got, version)
		require.NoError(t, srv.WaitForUpdate(context.Background(), got))
	})

	t.Run("waits for an entry the FSM is still applying", func(t *testing.T) {
		srv, m := openSingleNodeLeader(t)
		held, release := holdCall(t, m.indexer.On("AddClass", mock.Anything))

		type result struct {
			index   uint64
			applied uint64
			err     error
		}
		addDone := make(chan result, 1)
		enterrors.GoWrapper(func() {
			v, err := addBarrierClass(context.Background(), srv, "Held")
			addDone <- result{index: v, err: err}
		}, m.logger)
		waitHeld(t, held)
		heldLast := srv.store.raft.Load().LastIndex()

		barrierDone := make(chan result, 1)
		enterrors.GoWrapper(func() {
			v, err := srv.AppliedIndexBarrier(context.Background())
			barrierDone <- result{index: v, applied: srv.store.lastAppliedIndex.Load(), err: err}
		}, m.logger)
		require.Eventually(t, func() bool { return srv.store.raft.Load().LastIndex() > heldLast }, 30*time.Second, time.Millisecond,
			"the barrier never reached the log behind the held entry")

		release()
		added := <-addDone
		require.NoError(t, added.err)
		select {
		case r := <-barrierDone:
			require.NoError(t, r.err)
			require.GreaterOrEqual(t, r.index, added.index)
			require.GreaterOrEqual(t, r.applied, r.index, "the barrier answered before its index was applied")
		case <-time.After(30 * time.Second):
			t.Fatal("barrier never answered after the FSM was released")
		}
	})

	t.Run("a node that is not the leader refuses", func(t *testing.T) {
		m := NewMockStore(t, "node-1", 0)
		attachFollowerRaft(t, m.store)
		m.store.lastAppliedIndex.Store(42)

		_, err := m.store.Query(&cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_GET_APPLIED_INDEX_BARRIER})
		require.ErrorIs(t, err, raft.ErrNotLeader)
	})

	t.Run("a store without raft refuses instead of answering unknown", func(t *testing.T) {
		m := NewMockStore(t, "node-1", 0)
		m.store.lastAppliedIndex.Store(42)

		_, err := m.store.Query(&cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_GET_APPLIED_INDEX_BARRIER})
		require.ErrorIs(t, err, types.ErrNotOpen)
		require.NotErrorIs(t, err, types.ErrUnknownCommand)
	})
}

type queryFuncService struct {
	cmd.UnimplementedClusterServiceServer
	query func(context.Context, *cmd.QueryRequest) (*cmd.QueryResponse, error)
	seen  chan cmd.QueryRequest_Type
}

func (q *queryFuncService) Query(ctx context.Context, req *cmd.QueryRequest) (*cmd.QueryResponse, error) {
	select {
	case q.seen <- req.Type:
	default:
	}
	return q.query(ctx, req)
}

func serveLeaderQueries(t *testing.T, query func(context.Context, *cmd.QueryRequest) (*cmd.QueryResponse, error)) (int, *queryFuncService) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	svc := &queryFuncService{query: query, seen: make(chan cmd.QueryRequest_Type, 1)}
	srv := grpc.NewServer()
	cmd.RegisterClusterServiceServer(srv, svc)
	enterrors.GoWrapper(func() {
		if err := srv.Serve(lis); err != nil {
			t.Errorf("serve leader queries: %v", err)
		}
	}, logrus.New())
	t.Cleanup(srv.Stop)
	return lis.Addr().(*net.TCPAddr).Port, svc
}

func followerOf(t *testing.T, rpcPort int) *Raft {
	t.Helper()
	m := NewMockStore(t, "node-1", 0)
	followerTransport := attachFollowerRaft(t, m.store)
	leaderAddr, leaderTransport := raft.NewInmemTransport("127.0.0.1:1")
	leaderTransport.Connect(followerTransport.LocalAddr(), followerTransport)
	require.NoError(t, leaderTransport.AppendEntries("node-1", followerTransport.LocalAddr(),
		&raft.AppendEntriesRequest{RPCHeader: raft.RPCHeader{
			ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("leader"), Addr: []byte(leaderAddr),
		}, Term: 1},
		&raft.AppendEntriesResponse{}))
	require.Equal(t, string(leaderAddr), m.store.Leader())

	cl := rpc.NewClient(resolver.NewRpc(false, rpcPort), 1<<20, false, m.logger)
	t.Cleanup(cl.Close)
	return NewRaft(mocks.NewMockNodeSelector(), m.store, cl)
}

// TestAppliedIndexBarrierFollower pins that a follower forwards the query and treats every leader failure as no proof.
func TestAppliedIndexBarrierFollower(t *testing.T) {
	leader, m := openSingleNodeLeader(t)
	m.indexer.On("AddClass", mock.Anything).Return(nil)
	version, err := addBarrierClass(context.Background(), leader, "Forwarded")
	require.NoError(t, err)
	leaderRPC := rpc.NewServer(leader.store, leader, "", 1<<20, false, nil, m.logger)

	tests := []struct {
		name      string
		query     func(context.Context, *cmd.QueryRequest) (*cmd.QueryResponse, error)
		wantIndex uint64
		wantIs    error
		wantErr   bool
	}{
		{name: "current leader answers after its barrier", query: leaderRPC.Query, wantIndex: version},
		{
			name: "leader without the query type",
			query: func(context.Context, *cmd.QueryRequest) (*cmd.QueryResponse, error) {
				return nil, status.Error(codes.Unimplemented, "unknown command type TYPE_GET_APPLIED_INDEX_BARRIER")
			},
			wantIs:  types.ErrUnknownCommand,
			wantErr: true,
		},
		{
			name: "older leader reports an internal error",
			query: func(context.Context, *cmd.QueryRequest) (*cmd.QueryResponse, error) {
				return nil, status.Error(codes.Internal, "unknown command type 400: consider upgrading to newer version")
			},
			wantErr: true,
		},
		{
			name: "leader answers with an empty payload",
			query: func(context.Context, *cmd.QueryRequest) (*cmd.QueryResponse, error) {
				return &cmd.QueryResponse{}, nil
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			port, svc := serveLeaderQueries(t, tt.query)
			follower := followerOf(t, port)

			got, err := follower.AppliedIndexBarrier(context.Background())
			require.Equal(t, cmd.QueryRequest_TYPE_GET_APPLIED_INDEX_BARRIER, <-svc.seen)
			if tt.wantErr {
				require.Error(t, err)
				require.Zero(t, got)
				if tt.wantIs != nil {
					require.ErrorIs(t, err, tt.wantIs)
				}
				return
			}
			require.NoError(t, err)
			require.GreaterOrEqual(t, got, tt.wantIndex)
		})
	}
}
