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
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// TestAppliedIndexBarrierLeader pins that the leader answers its lastAppliedIndex only after its FSM applied every entry before the barrier.
func TestAppliedIndexBarrierLeader(t *testing.T) {
	srv, m := newBarrierTestStore(t)
	m.indexer.On("DeleteClass", mock.Anything, mock.Anything).Return(nil)
	require.NoError(t, srv.store.schemaManager.AddClass(addClassCmd(t, heldClass), srv.store.cfg.NodeID, true, false))
	held, release := holdCall(t, m.replicationFSM.On("DeleteReplicationsByCollection", heldClass))

	type result struct {
		index, applied uint64
		err            error
	}
	deleted, answered := make(chan result, 1), make(chan result, 1)
	enterrors.GoWrapper(func() {
		v, err := srv.store.Execute(&cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: heldClass})
		deleted <- result{index: v, err: err}
	}, m.logger)
	waitHeld(t, held)
	heldLast := srv.store.raft.Load().LastIndex()
	enterrors.GoWrapper(func() {
		v, err := srv.AppliedIndexBarrier(context.Background())
		answered <- result{index: v, applied: srv.store.lastAppliedIndex.Load(), err: err}
	}, m.logger)
	require.Eventually(t, func() bool { return srv.store.raft.Load().LastIndex() > heldLast }, 30*time.Second, time.Millisecond,
		"the barrier never reached the log behind the held entry")
	release()
	d, a := <-deleted, <-answered
	require.NoError(t, errors.Join(d.err, a.err))
	require.GreaterOrEqual(t, a.index, d.index)
	require.GreaterOrEqual(t, a.applied, a.index, "the barrier answered before its index was applied")
}

// TestAppliedIndexBarrierRefusals pins that a store without raft or leadership refuses, never as an unknown command.
func TestAppliedIndexBarrierRefusals(t *testing.T) {
	m := NewMockStore(t, "node-1", 0)
	query := &cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_GET_APPLIED_INDEX_BARRIER}
	_, err := m.store.Query(query)
	require.ErrorIs(t, err, types.ErrNotOpen)
	require.NotErrorIs(t, err, types.ErrUnknownCommand)
	attachFollowerRaft(t, m.store)
	_, err = m.store.Query(query)
	require.ErrorIs(t, err, raft.ErrNotLeader)
}

// TestAppliedIndexBarrierFollower pins that a follower forwards the query to the leader and treats every leader failure as no proof.
func TestAppliedIndexBarrierFollower(t *testing.T) {
	leader, _ := newBarrierTestStore(t)
	version, err := leader.store.Execute(addClassCmd(t, "Forwarded"))
	require.NoError(t, err)
	errInternal := status.Error(codes.Internal, "unknown command type 400: consider upgrading to newer version")

	for _, tt := range []struct {
		name    string
		query   func(*cmd.QueryRequest) (*cmd.QueryResponse, error)
		wantErr bool
		wantIs  error
	}{
		{name: "current leader answers after its barrier", query: toLeader(leader.store)},
		{
			name:    "leader without the query type",
			query:   failWith(errors.Join(status.Error(codes.Unimplemented, "unknown command type TYPE_GET_APPLIED_INDEX_BARRIER"), types.ErrUnknownCommand)),
			wantErr: true, wantIs: types.ErrUnknownCommand,
		},
		{name: "older leader reports an internal error", query: failWith(errInternal), wantErr: true, wantIs: errInternal},
		{
			name:    "leader answers with an empty payload",
			query:   func(*cmd.QueryRequest) (*cmd.QueryResponse, error) { return &cmd.QueryResponse{}, nil },
			wantErr: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var seen cmd.QueryRequest_Type
			got, err := followerRaft(t, func(req *cmd.QueryRequest) (*cmd.QueryResponse, error) {
				seen = req.Type
				return tt.query(req)
			}).AppliedIndexBarrier(context.Background())
			require.Equal(t, cmd.QueryRequest_TYPE_GET_APPLIED_INDEX_BARRIER, seen)
			if !tt.wantErr {
				require.NoError(t, err)
				require.GreaterOrEqual(t, got, version)
				return
			}
			require.Error(t, err)
			require.Zero(t, got)
			if tt.wantIs != nil {
				require.ErrorIs(t, err, tt.wantIs)
			}
		})
	}
}
