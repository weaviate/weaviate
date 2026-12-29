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
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
)

func TestStoreRemove_LeaderRemovingItselfStaysUpAsFollower(t *testing.T) {
	nodes := make([]*Raft, 3)
	for i := range nodes {
		nodes[i], _ = openRaft(t, fmt.Sprintf("node-%d", i+1))
	}
	addr := func(n *Raft) string { return fmt.Sprintf("%s:%d", n.store.cfg.Host, n.store.cfg.RaftPort) }
	n1 := nodes[0].store
	require.NoError(t, n1.Notify(n1.cfg.NodeID, addr(nodes[0])))
	awaitRaftState(n1.raft.Load(), raft.Leader)
	for _, n := range nodes[1:] {
		require.NoError(t, n1.Join(n.store.cfg.NodeID, addr(n), true))
	}

	removed := make(chan error, 1)
	go func() { removed <- n1.Remove(n1.cfg.NodeID) }()
	for n1.IsLeader() {
		runtime.Gosched()
	}
	require.Equal(t, raft.Follower, n1.raft.Load().State())
	require.NoError(t, <-removed)

	var leader *Raft
	for ; leader == nil; runtime.Gosched() {
		for _, n := range nodes[1:] {
			if n.store.IsLeader() {
				leader = n
			}
		}
	}
	_, err := leader.AddClass(context.Background(), &models.Class{Class: "AfterSelfRemoval"}, oneShardState())
	require.NoError(t, err)
	require.Equal(t, raft.Follower, n1.raft.Load().State())
}
