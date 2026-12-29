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
	"runtime"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
)

type selfRemoveNode struct {
	id   string
	addr string
	srv  *Raft
}

func (n selfRemoveNode) raft() *raft.Raft { return n.srv.store.raft.Load() }

func newSelfRemoveNode(t *testing.T, ctx context.Context, id string) selfRemoveNode {
	t.Helper()
	m := NewMockStore(t, id, utils.MustGetFreeTCPPort(), func(c *Config) { c.Replication.MaximumFactor = 1 })
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return().Maybe()
	m.indexer.On("AddClass", mock.Anything).Return(nil).Maybe()
	m.parser.On("ParseClass", mock.Anything).Return(nil).Maybe()
	m.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()
	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	t.Cleanup(func() { require.NoError(t, srv.Close(ctx)) })
	return selfRemoveNode{id: id, addr: fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort), srv: srv}
}

func awaitRaftStateNot(rn *raft.Raft, left raft.RaftState) raft.RaftState {
	for {
		if s := rn.State(); s != left {
			return s
		}
		runtime.Gosched()
	}
}

func awaitLeaderAmong(nodes ...selfRemoveNode) selfRemoveNode {
	for {
		for _, n := range nodes {
			if n.raft().State() == raft.Leader {
				return n
			}
		}
		runtime.Gosched()
	}
}

func TestStoreRemove_LeaderRemovingItselfStaysUpAsFollower(t *testing.T) {
	ctx := context.Background()
	n1 := newSelfRemoveNode(t, ctx, "node-1")
	n2 := newSelfRemoveNode(t, ctx, "node-2")
	n3 := newSelfRemoveNode(t, ctx, "node-3")
	require.NoError(t, n1.srv.store.Notify(n1.id, n1.addr))
	awaitRaftState(n1.raft(), raft.Leader)
	require.NoError(t, n1.srv.store.Join(n2.id, n2.addr, true))
	require.NoError(t, n1.srv.store.Join(n3.id, n3.addr, true))

	removed := make(chan error, 1)
	go func() { removed <- n1.srv.store.Remove(n1.id) }()
	require.Equal(t, raft.Follower, awaitRaftStateNot(n1.raft(), raft.Leader))
	require.NoError(t, <-removed)

	leader := awaitLeaderAmong(n2, n3)
	_, err := leader.srv.AddClass(ctx, &models.Class{Class: "AfterSelfRemoval"}, oneShardState())
	require.NoError(t, err)
	require.Equal(t, raft.Follower, n1.raft().State())
}
