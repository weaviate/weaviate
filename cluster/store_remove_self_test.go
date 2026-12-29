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
	"fmt"
	"runtime"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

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
