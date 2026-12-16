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
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/replication"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/usecases/cluster"
)

// Raft abstracts away the Raft store, providing clients with an interface that encompasses all query & write operations.
// It ensures that these operations are executed on the current leader, regardless of the specific leader in the cluster.
// If current node is the leader, then changes will be applied on the local node and bypass any networking requests.
type Raft struct {
	nodeSelector cluster.NodeSelector
	store        *Store
	cl           client
	log          *logrus.Logger

	// homeNodeIterator persists across AddNamespace calls so home-node
	// selection rotates through the cluster. Built lazily and rebuilt
	// whenever the candidate set changes (node join/leave) so newly added
	// nodes become eligible and removed ones drop out.
	homeNodeIteratorMu sync.Mutex
	homeNodeIterator   *cluster.NodeIterator
	homeNodeCandidates []string
}

// client to communicate with remote services
type client interface {
	Apply(ctx context.Context, leaderAddr string, req *cmd.ApplyRequest) (*cmd.ApplyResponse, error)
	Query(ctx context.Context, leaderAddr string, req *cmd.QueryRequest) (*cmd.QueryResponse, error)
	Remove(ctx context.Context, leaderAddress string, req *cmd.RemovePeerRequest) (*cmd.RemovePeerResponse, error)
	Join(ctx context.Context, leaderAddr string, req *cmd.JoinPeerRequest) (*cmd.JoinPeerResponse, error)
}

func NewRaft(selector cluster.NodeSelector, store *Store, client client) *Raft {
	return &Raft{nodeSelector: selector, store: store, cl: client, log: store.log}
}

// Open opens this store service and marked as such.
// It constructs a new Raft node using the provided configuration.
// If there is any old state, such as snapshots, logs, peers, etc., all of those will be restored
func (s *Raft) Open(ctx context.Context, db schema.Indexer) error {
	s.log.Info("starting raft sub-system ...")
	s.store.SetDB(db)
	return s.store.Open(ctx)
}

func (s *Raft) Close(ctx context.Context) (err error) {
	s.log.Info("shutting down raft sub-system ...")
	return s.store.Close(ctx)
}

// SetDistributedTaskSchedulerNotifier installs the wake-up notifier on
// the underlying distributed task FSM Manager. Called once at startup
// from MakeAppState, after both Raft and the Scheduler exist. See
// [distributedtask.SchedulerNotifier] for the contract.
func (s *Raft) SetDistributedTaskSchedulerNotifier(notifier distributedtask.SchedulerNotifier) {
	s.store.SetDistributedTaskSchedulerNotifier(notifier)
}

// LocalDistributedTasks reads this node's own FSM, not the leader. The schema
// lives in that same FSM at the same applied index, so a caller that reads
// tasks and then a schema flag gets a flag at least as new as the tasks. It
// can trail the leader, so a decision on the leader's state uses [Raft.ListDistributedTaskHeaders],
// or [Raft.ListDistributedTasks] where it reads units.
func (s *Raft) LocalDistributedTasks() map[string][]*distributedtask.Task {
	return s.store.LocalDistributedTasks()
}

// LocalTaskStatuses reads this node's FSM, which can lag behind the leader. A task the
// leader holds may be missing here or show an older status.
func (s *Raft) LocalTaskStatuses(namespace, shard string) []distributedtask.TaskStatusEntry {
	return s.store.LocalTaskStatuses(namespace, shard)
}

func (s *Raft) LocalTaskHasUnit(namespace string, desc distributedtask.TaskDescriptor, unitID func(node string) string) (has, known bool) {
	return s.store.distributedTasksManager.TaskHasUnit(namespace, desc, unitID)
}

func (s *Raft) Ready() bool {
	return s.store.Ready()
}

// SchedulerTaskSource fails while no leader is known, so a quorum loss skips the tick.
func (s *Raft) SchedulerTaskSource() distributedtask.TaskCopySource { return schedulerTaskSource{s} }

type schedulerTaskSource struct{ s *Raft }

func (l schedulerTaskSource) UpdateTaskCopy(c *distributedtask.TaskCopy) error {
	if l.s.store.Leader() == "" {
		return l.s.leaderErr()
	}
	return l.s.store.distributedTasksManager.UpdateTaskCopy(c)
}

// FSMHasCaughtUp reports only that the log held at store open was replayed.
func (s *Raft) FSMHasCaughtUp() bool {
	return s.store.FSMHasCaughtUp()
}

// readyToPlan is the rebalance planner's gate. The wait is last, so only a
// leader starts a barrier. It can block for the apply timeout, so it must not
// run inside an FSM apply; the planner calls it on its own goroutine.
func (s *Raft) readyToPlan() bool {
	return s.store.IsLeader() && s.store.Ready() && s.store.FSMHasCaughtUp() &&
		s.store.waitLeaderFSMCaughtUp() == nil
}

func (s *Raft) SchemaReader() schema.SchemaReader {
	return s.store.SchemaReader()
}

func (s *Raft) WaitUntilDBRestored(ctx context.Context, period time.Duration, close chan struct{}) error {
	return s.store.WaitToRestoreDB(ctx, period, close)
}

func (s *Raft) WaitForUpdate(ctx context.Context, schemaVersion uint64) error {
	return s.store.WaitForAppliedIndex(ctx, time.Millisecond*50, schemaVersion)
}

func (s *Raft) ReplicationAllPeersAtLeast(opID uint64, target cmd.ShardReplicationState) (bool, error) {
	rn := s.store.raft.Load()
	if rn == nil {
		return false, nil
	}
	cfg := rn.GetConfiguration()
	if err := cfg.Error(); err != nil {
		return false, fmt.Errorf("get raft configuration: %w", err)
	}
	servers := cfg.Configuration().Servers
	if len(servers) == 0 {
		return false, nil
	}
	peers := make([]string, 0, len(servers))
	for _, server := range servers {
		peers = append(peers, string(server.ID))
	}
	return s.store.replicationManager.GetReplicationFSM().AllPeersAtLeast(opID, target, peers), nil
}

func (s *Raft) ReplicationLocalOpCancelState(opID uint64) (replicationTypes.OpCancelState, error) {
	op, ok := s.store.replicationManager.GetReplicationFSM().GetOpById(opID)
	if !ok {
		return replicationTypes.OpCancelState{}, fmt.Errorf("op %d: %w", opID, replicationTypes.ErrReplicationOperationNotFound)
	}
	return replicationTypes.OpCancelState{
		State:         op.Status.GetCurrentState(),
		ShouldCancel:  op.Status.ShouldCancel,
		UnCancellable: op.Status.UnCancellable,
	}, nil
}

func (s *Raft) NodeSelector() cluster.NodeSelector {
	return s.nodeSelector
}

func (s *Raft) ReplicationFsm() *replication.ShardReplicationFSM {
	return s.store.replicationManager.GetReplicationFSM()
}

func (s *Raft) SetInflightDrainer(fn func(ctx context.Context, class, shard string) error) {
	s.store.replicationManager.SetInflightDrainer(fn)
}

func (s *Raft) IsLeader() bool {
	return s.store.IsLeader()
}

// ClusterID returns the stable cluster identity UUIDv7, or "" if not yet committed.
func (s *Raft) ClusterID() string {
	return s.store.ClusterID()
}

// ApplyRaftAuthSetting applies a change of RAFT_AUTH_ENFORCE. Call it after
// the setting changes.
func (s *Raft) ApplyRaftAuthSetting() {
	s.store.ApplyRaftAuthSetting()
}

// ForceSnapshot triggers an immediate RAFT snapshot. See Store.ForceSnapshot.
func (s *Raft) ForceSnapshot() error {
	return s.store.ForceSnapshot()
}
