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
	"encoding/json"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/replication"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
)

const (
	rebalanceRaftWait = 10 * time.Second
	rebalanceRaftTick = 10 * time.Millisecond
)

type rebalanceRaftNode struct {
	id    string
	store *Store
	raft  *raft.Raft
}

// newRebalanceRaftCluster starts an in-memory three-voter raft cluster with a
// Store as each node's FSM.
func newRebalanceRaftCluster(t *testing.T) []rebalanceRaftNode {
	t.Helper()
	ids := []string{"node-1", "node-2", "node-3"}
	addrs := make([]raft.ServerAddress, len(ids))
	transports := make([]*raft.InmemTransport, len(ids))
	for i := range ids {
		addrs[i], transports[i] = raft.NewInmemTransport("")
	}
	for i := range transports {
		for j := range transports {
			if i != j {
				transports[i].Connect(addrs[j], transports[j])
			}
		}
	}

	nodes := make([]rebalanceRaftNode, len(ids))
	servers := make([]raft.Server, len(ids))
	for i, id := range ids {
		ms := NewMockStore(t, id, 0)
		cfg := raft.DefaultConfig()
		cfg.LocalID = raft.ServerID(id)
		cfg.Logger = hclog.NewNullLogger()
		cfg.HeartbeatTimeout = 100 * time.Millisecond
		cfg.ElectionTimeout = time.Second
		cfg.LeaderLeaseTimeout = 100 * time.Millisecond
		cfg.CommitTimeout = 5 * time.Millisecond
		inmem := raft.NewInmemStore()

		r, err := raft.NewRaft(cfg, ms.store, inmem, inmem, raft.NewInmemSnapshotStore(), transports[i])
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, r.Shutdown().Error()) })

		ms.store.raft.Store(r)
		nodes[i] = rebalanceRaftNode{id: id, store: ms.store, raft: r}
		servers[i] = raft.Server{Suffrage: raft.Voter, ID: raft.ServerID(id), Address: addrs[i]}
	}
	require.NoError(t, nodes[0].raft.BootstrapCluster(raft.Configuration{Servers: servers}).Error())
	return nodes
}

// awaitRebalanceLeader waits for a leader other than node except and returns it.
func awaitRebalanceLeader(t *testing.T, nodes []rebalanceRaftNode, except string) rebalanceRaftNode {
	t.Helper()
	var leader rebalanceRaftNode
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			if n.id != except && n.raft.State() == raft.Leader {
				leader = n
				return true
			}
		}
		return false
	}, rebalanceRaftWait, rebalanceRaftTick, "no leader other than %q", except)
	return leader
}

// transferRebalanceLeadership moves leadership off a and returns the new
// leader and its term.
func transferRebalanceLeadership(t *testing.T, nodes []rebalanceRaftNode, a rebalanceRaftNode, termA uint64) (rebalanceRaftNode, uint64) {
	t.Helper()
	require.NoError(t, a.raft.LeadershipTransfer().Error())
	b := awaitRebalanceLeader(t, nodes, a.id)
	termB := b.raft.CurrentTerm()
	require.NotEqual(t, a.id, b.id)
	require.Greater(t, termB, termA)
	return b, termB
}

func rebalanceCommand(t *testing.T, cmdType api.ApplyRequest_Type, sub any) *api.ApplyRequest {
	t.Helper()
	subCommand, err := json.Marshal(sub)
	require.NoError(t, err)
	return &api.ApplyRequest{Type: cmdType, SubCommand: subCommand}
}

// requireRebalancePlanAt waits for each node's Store to apply index, then
// asserts that node's plan.
func requireRebalancePlanAt(t *testing.T, nodes []rebalanceRaftNode, index uint64, want replication.Plan) {
	t.Helper()
	for _, n := range nodes {
		// lastAppliedIndex is set only after Store.Apply finishes the entry.
		require.Eventually(t, func() bool { return n.store.lastAppliedIndex.Load() >= index },
			rebalanceRaftWait, rebalanceRaftTick, "%s did not apply index %d", n.id, index)
		got, ok := (&Raft{store: n.store}).ReadRebalancePlan()
		require.True(t, ok, n.id)
		require.Equal(t, want, got, n.id)
	}
}

func TestRebalancePlan_DeposedLeaderCompletion(t *testing.T) {
	const planID = "plan-1"

	create := replication.CreatePlanRequest{
		PlanID:          planID,
		SourceNodes:     []string{"node-1"},
		TargetNodes:     []string{"node-2", "node-3"},
		Collections:     []string{"Books"},
		Namespaces:      []string{"tenant-a"},
		CreatedAtUnixMs: 1000,
	}
	complete := func(runTerm uint64) replication.CompletePlanningRequest {
		return replication.CompletePlanningRequest{
			PlanID:           planID,
			RunID:            "run-a",
			RunTerm:          runTerm,
			Outcome:          replication.PlanStateProposed,
			MeasuredAtUnixMs: 2000,
			Nodes:            []replicationTypes.RebalanceNodeMeasurement{{Node: "node-1", DiskTotalBytes: 100, DiskAvailableBytes: 10}},
			Reason:           "node-1 is above the disk goal",
			Baseline:         []replicationTypes.RebalanceNodeBalance{{Node: "node-1", DiskUtilisation: 0.9, ReplicaCount: 4}},
			Goal:             []replicationTypes.RebalanceNodeBalance{{Node: "node-1", DiskUtilisation: 0.6, ReplicaCount: 3}},
			MoveCount:        1,
			PlanHash:         "hash-1",
			Moves: []replication.PlanMove{{
				ID: "move-1", Collection: "Books", Shard: "shard-1",
				SourceNode: "node-1", TargetNode: "node-2", EstimatedBytes: 30,
			}},
			ApproveBeforeUnixMs: 5000,
		}
	}
	execute := func(t *testing.T, n rebalanceRaftNode, cmdType api.ApplyRequest_Type, sub any) (uint64, error) {
		t.Helper()
		return n.store.Execute(rebalanceCommand(t, cmdType, sub))
	}
	// createOnLeader creates the plan on the first leader. It returns that
	// leader, its term, and the create's log index.
	createOnLeader := func(t *testing.T, nodes []rebalanceRaftNode) (rebalanceRaftNode, uint64, uint64) {
		t.Helper()
		a := awaitRebalanceLeader(t, nodes, "")
		termA := a.raft.CurrentTerm()
		index, err := execute(t, a, api.ApplyRequest_TYPE_REPLICATION_REBALANCE_CREATE_PLAN, create)
		require.NoError(t, err)
		return a, termA, index
	}

	t.Run("the deposed leader's completion is refused, and each node shows PLANNING until the new leader's outcome applies", func(t *testing.T) {
		nodes := newRebalanceRaftCluster(t)
		planning := replication.Plan{
			ID:              planID,
			State:           replication.PlanStatePlanning,
			SourceNodes:     create.SourceNodes,
			TargetNodes:     create.TargetNodes,
			Collections:     create.Collections,
			Namespaces:      create.Namespaces,
			CreatedAtUnixMs: create.CreatedAtUnixMs,
		}

		a, termA, createIndex := createOnLeader(t, nodes)
		requireRebalancePlanAt(t, nodes, createIndex, planning)

		b, termB := transferRebalanceLeadership(t, nodes, a, termA)

		// The refused entry still commits, and Execute returns its index.
		staleIndex, err := execute(t, b, api.ApplyRequest_TYPE_REPLICATION_REBALANCE_COMPLETE_PLANNING, complete(termA))
		require.ErrorIs(t, err, replication.ErrPlanStaleRun)
		requireRebalancePlanAt(t, nodes, staleIndex, planning)

		current := complete(termB)
		currentIndex, err := execute(t, b, api.ApplyRequest_TYPE_REPLICATION_REBALANCE_COMPLETE_PLANNING, current)
		require.NoError(t, err)

		want := planning
		want.State = current.Outcome
		want.RunID = current.RunID
		want.RunTerm = current.RunTerm
		want.MeasuredAtUnixMs = current.MeasuredAtUnixMs
		want.Nodes = current.Nodes
		want.Reason = current.Reason
		want.Baseline = current.Baseline
		want.Goal = current.Goal
		want.MoveCount = current.MoveCount
		want.PlanHash = current.PlanHash
		want.ApproveBeforeUnixMs = current.ApproveBeforeUnixMs
		want.Moves = current.Moves
		requireRebalancePlanAt(t, nodes, currentIndex, want)
	})
}
