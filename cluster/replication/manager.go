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

package replication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
)

var ErrBadRequest = errors.New("bad request")

type Manager struct {
	replicationFSM *ShardReplicationFSM
	schemaReader   schema.SchemaReader
	nodeSelector   cluster.NodeSelector
	namespaces     namespaces.Exister
	logger         logrus.FieldLogger

	// localNodeID is embedded in node-reached-state broadcasts so peers
	// know who reported.
	localNodeID                  string
	submitNodeReached            func(ctx context.Context, req *cmd.ReplicationNodeReachedStateRequest) error
	inflightDrainer              func(ctx context.Context, class, shard string) error
	inflightDrainFailuresCounter prometheus.Counter
	planChanged                  func()

	// ctx is cancelled by Close to stop in-flight broadcast/drain retry loops on
	// shutdown (the drain otherwise retries until the op is drained or terminal).
	ctx    context.Context
	cancel context.CancelFunc
}

const inflightDrainBackstop = 60 * time.Second

func NewManager(schemaReader schema.SchemaReader, nodeSelector cluster.NodeSelector, reg prometheus.Registerer) *Manager {
	replicationFSM := NewShardReplicationFSM(reg)
	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{
		replicationFSM: replicationFSM,
		schemaReader:   schemaReader,
		nodeSelector:   nodeSelector,
		ctx:            ctx,
		cancel:         cancel,
		inflightDrainFailuresCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "inflight_drain_failures_total",
			Help:      "Total number of failures to drain in-flight writes before transitioning to INTEGRATING or DEHYDRATING state",
		}),
	}
}

// Close cancels any in-flight node-reached-state broadcast and drain retry loops.
func (m *Manager) Close() {
	m.cancel()
}

func (m *Manager) SetLogger(logger logrus.FieldLogger) {
	m.logger = logger
}

// SetNamespaces installs the lookup QueryReplicationScalePlan reads a namespaced
// collection's home nodes from. Without it, every namespaced plan fails.
func (m *Manager) SetNamespaces(exister namespaces.Exister) {
	m.namespaces = exister
}

func (m *Manager) SetNodeReachedStateSubmitter(
	localNodeID string,
	submit func(ctx context.Context, req *cmd.ReplicationNodeReachedStateRequest) error,
) {
	m.localNodeID = localNodeID
	m.submitNodeReached = submit
}

func (m *Manager) SetInflightDrainer(fn func(ctx context.Context, class, shard string) error) {
	m.inflightDrainer = fn
}

// SetPlanChanged installs fn. CreateRebalancePlan, StopRebalancePlan and
// DeleteRebalancePlan call fn after the FSM accepts their change. They never
// call it for a refused or malformed command. fn runs inside the FSM apply, so
// it must not block.
func (m *Manager) SetPlanChanged(fn func()) {
	m.planChanged = fn
}

func (m *Manager) notifyPlanChanged() {
	if m.planChanged != nil {
		m.planChanged()
	}
}

// broadcastNodeReachedState submits a node-reached-state command async so
// the FSM apply that triggered it can't block on RAFT. Bounded backoff;
// idempotent on receipt (monotonic per peer).
func (m *Manager) broadcastNodeReachedState(opID uint64, state cmd.ShardReplicationState) {
	if m.submitNodeReached == nil || m.localNodeID == "" {
		return
	}

	enterrors.GoWrapper(func() {
		if state == cmd.INTEGRATING || state == cmd.DEHYDRATING {
			if err := m.drainInflight(opID); err != nil {
				// Op gone or terminal — nothing left to seal over, so skip the report.
				m.logger.WithFields(logrus.Fields{
					"op_id":   opID,
					"node_id": m.localNodeID,
					"state":   state,
				}).Warnf("not reporting %s: %v", state, err)
				return
			}
		}

		req := &cmd.ReplicationNodeReachedStateRequest{
			Version: cmd.ReplicationCommandVersionV0,
			Id:      opID,
			NodeId:  m.localNodeID,
			State:   state,
		}
		bo := backoff.NewExponentialBackOff()
		bo.MaxElapsedTime = 30 * time.Second
		err := backoff.Retry(func() error {
			return m.submitNodeReached(m.ctx, req)
		}, backoff.WithContext(bo, m.ctx))
		if err != nil {
			m.logger.WithFields(logrus.Fields{
				"op_id":   opID,
				"node_id": m.localNodeID,
				"state":   state,
			}).Error(fmt.Errorf("broadcast node-reached-state exhausted retries: %w", err))
		}
	}, m.logger)
}

// drainInflight blocks until this node's in-flight coordinated writes to the op's
// shard drain. It retries rather than proceeding on a backstop timeout: reporting
// INTEGRATING with writes still in flight lets the consumer seal the source log
// over them. Returns non-nil only once the op is gone or terminal (no report owed).
func (m *Manager) drainInflight(opID uint64) error {
	if m.inflightDrainer == nil {
		return nil
	}
	op, ok := m.replicationFSM.GetOpById(opID)
	if !ok {
		return fmt.Errorf("op %d not found; skipping drain", opID)
	}
	class := op.Op.SourceShard.CollectionId
	shard := op.Op.SourceShard.ShardId

	bo := backoff.NewExponentialBackOff()
	bo.MaxElapsedTime = 0 // retry until drained; bounded by op state below and Close (ctx)
	return backoff.Retry(func() error {
		cur, ok := m.replicationFSM.GetOpById(opID)
		if !ok {
			return backoff.Permanent(fmt.Errorf("op %d gone; abandoning drain", opID))
		}
		if s := cur.Status.GetCurrentState(); s == cmd.READY || s == cmd.CANCELLED {
			return backoff.Permanent(fmt.Errorf("op %d terminal (%s); abandoning drain", opID, s))
		}

		ctx, cancel := context.WithTimeout(m.ctx, inflightDrainBackstop)
		err := m.inflightDrainer(ctx, class, shard)
		cancel()
		if err != nil {
			m.inflightDrainFailuresCounter.Inc()
			m.logger.WithFields(logrus.Fields{
				"op_id":   opID,
				"node_id": m.localNodeID,
				"class":   class,
				"shard":   shard,
			}).Warnf("in-flight write drain not complete, retrying before reporting: %v", err)
		}
		return err
	}, backoff.WithContext(bo, m.ctx))
}

func (m *Manager) GetReplicationFSM() *ShardReplicationFSM {
	return m.replicationFSM
}

func (m *Manager) Snapshot() ([]byte, error) {
	return m.replicationFSM.Snapshot()
}

func (m *Manager) Restore(bytes []byte) error {
	if err := m.replicationFSM.Restore(bytes); err != nil {
		return err
	}
	m.reannounceReachedStatesAfterRestore()
	return nil
}

// reannounceReachedStatesAfterRestore re-broadcasts this node's reached state for
// every in-progress op after a snapshot restore. The case that matters is a
// runtime InstallSnapshot — a far-behind follower, or a node joining mid-op —
// where the node learns an op's state without applying its UPDATE_STATE, so it
// never broadcasts NodeReachedState. That leaves it absent from peers'
// PerNodeState and stalls the all-nodes AllPeersAtLeast cutover barrier forever.
// Re-announcing closes the gap and is idempotent on receipt, so redundant
// announcements are harmless.
func (m *Manager) reannounceReachedStatesAfterRestore() {
	for opID, state := range m.replicationFSM.NonTerminalOpStates() {
		m.broadcastNodeReachedState(opID, state)
	}
}

func (m *Manager) Replicate(logId uint64, c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationReplicateShardRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	// Validate that the command is valid and can be applied with the current schema
	if err := ValidateReplicationReplicateShard(m.schemaReader, req); err != nil {
		return err
	}

	// Store the shard replication op in the FSM
	return m.replicationFSM.Replicate(logId, req)
}

func (m *Manager) RegisterError(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationRegisterErrorRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	// Store an op's error emitted by the consumer in the FSM
	if err := m.replicationFSM.RegisterError(req); err != nil {
		if errors.Is(err, ErrMaxErrorsReached) {
			uuid, err := m.GetReplicationOpUUIDFromId(req.Id)
			if err != nil {
				return fmt.Errorf("failed to get op uuid from id %d: %w", req.Id, err)
			}
			if err := m.replicationFSM.CancelReplication(&cmd.ReplicationCancelRequest{
				Uuid: uuid,
			}); err != nil {
				return err
			}
			return nil
		}
		return err
	}
	return nil
}

func (m *Manager) GetReplicationOpUUIDFromId(id uint64) (strfmt.UUID, error) {
	return m.replicationFSM.GetReplicationOpUUIDFromId(id)
}

func (m *Manager) UpdateReplicateOpState(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationUpdateOpStateRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	if err := m.replicationFSM.UpdateReplicationOpStatus(req); err != nil {
		return err
	}
	m.broadcastNodeReachedState(req.Id, req.State)
	return nil
}

func (m *Manager) NodeReachedState(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationNodeReachedStateRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	return m.replicationFSM.NodeReachedState(req)
}

func (m *Manager) StoreSchemaVersion(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationStoreSchemaVersionRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return m.replicationFSM.StoreSchemaVersion(req)
}

func (m *Manager) CreateRebalancePlan(c *cmd.ApplyRequest) error {
	req := &CreatePlanRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if err := m.replicationFSM.CreatePlan(req); err != nil {
		return err
	}
	m.notifyPlanChanged()
	return nil
}

// CompleteRebalancePlanning applies a planning run's outcome. logTerm is the
// Raft term of the log entry carrying c.
func (m *Manager) CompleteRebalancePlanning(logTerm uint64, c *cmd.ApplyRequest) error {
	req := &CompletePlanningRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	return m.replicationFSM.CompletePlanning(logTerm, req)
}

func (m *Manager) StopRebalancePlan(c *cmd.ApplyRequest) error {
	req := &StopPlanRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if err := m.replicationFSM.StopPlan(req); err != nil {
		return err
	}
	m.notifyPlanChanged()
	return nil
}

func (m *Manager) DeleteRebalancePlan(c *cmd.ApplyRequest) error {
	req := &DeletePlanRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if err := m.replicationFSM.DeletePlan(req); err != nil {
		return err
	}
	m.notifyPlanChanged()
	return nil
}

// GetRebalancePlan returns the stored plan as JSON. The request carries no sub-command.
func (m *Manager) GetRebalancePlan(*cmd.QueryRequest) ([]byte, error) {
	plan, ok := m.replicationFSM.GetPlan()
	if !ok {
		return nil, ErrPlanNotFound
	}
	payload, err := json.Marshal(plan)
	if err != nil {
		return nil, fmt.Errorf("could not marshal rebalance plan %q: %w", plan.ID, err)
	}
	return payload, nil
}

func (m *Manager) GetReplicationDetailsByReplicationId(c *cmd.QueryRequest) ([]byte, error) {
	subCommand := cmd.ReplicationDetailsRequest{}
	if err := json.Unmarshal(c.SubCommand, &subCommand); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	op, ok := m.replicationFSM.GetOpByUuid(subCommand.Uuid)
	if !ok {
		return nil, fmt.Errorf("%w: %s", types.ErrReplicationOperationNotFound, subCommand.Uuid)
	}

	response := makeReplicationDetailsResponse(&op.Op, &op.Status)
	payload, err := json.Marshal(response)
	if err != nil {
		return nil, fmt.Errorf("could not marshal query response for replication operation '%s': %w", op.Op.UUID, err)
	}

	return payload, nil
}

func (m *Manager) GetReplicationOperationState(c *cmd.QueryRequest) ([]byte, error) {
	subCommand := cmd.ReplicationOperationStateRequest{}
	if err := json.Unmarshal(c.SubCommand, &subCommand); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	op, ok := m.replicationFSM.GetOpById(subCommand.Id)
	if !ok {
		return nil, fmt.Errorf("unable to retrieve replication operation '%d' status", subCommand.Id)
	}

	response := cmd.ReplicationOperationStateResponse{
		State: op.Status.GetCurrent().State,
	}
	payload, err := json.Marshal(response)
	if err != nil {
		return nil, fmt.Errorf("could not marshal query response for replication operation '%d': %w", subCommand.Id, err)
	}

	return payload, nil
}

func (m *Manager) GetReplicationDetailsByCollection(c *cmd.QueryRequest) ([]byte, error) {
	subCommand := cmd.ReplicationDetailsRequestByCollection{}
	if err := json.Unmarshal(c.SubCommand, &subCommand); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	responses := []cmd.ReplicationDetailsResponse{}
	ops, ok := m.replicationFSM.GetOpsForCollection(subCommand.Collection)
	if !ok {
		return nil, fmt.Errorf("%w: %s", types.ErrReplicationOperationNotFound, subCommand.Collection)
	}

	for _, op := range ops {
		responses = append(responses, makeReplicationDetailsResponse(&op.Op, &op.Status))
	}

	payload, err := json.Marshal(responses)
	if err != nil {
		return nil, fmt.Errorf("could not marshal query response: %w", err)
	}
	return payload, nil
}

func (m *Manager) GetReplicationDetailsByCollectionAndShard(c *cmd.QueryRequest) ([]byte, error) {
	subCommand := cmd.ReplicationDetailsRequestByCollectionAndShard{}
	if err := json.Unmarshal(c.SubCommand, &subCommand); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	responses := []cmd.ReplicationDetailsResponse{}
	ops, ok := m.replicationFSM.GetOpsForCollectionAndShard(subCommand.Collection, subCommand.Shard)
	if !ok {
		return nil, fmt.Errorf("%w: %s", types.ErrReplicationOperationNotFound, subCommand.Collection)
	}

	for _, op := range ops {
		responses = append(responses, makeReplicationDetailsResponse(&op.Op, &op.Status))
	}

	payload, err := json.Marshal(responses)
	if err != nil {
		return nil, fmt.Errorf("could not marshal query response: %w", err)
	}
	return payload, nil
}

func (m *Manager) GetReplicationDetailsByTargetNode(c *cmd.QueryRequest) ([]byte, error) {
	subCommand := cmd.ReplicationDetailsRequestByTargetNode{}
	if err := json.Unmarshal(c.SubCommand, &subCommand); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	responses := []cmd.ReplicationDetailsResponse{}
	ops, ok := m.replicationFSM.GetOpsForTargetNode(subCommand.Node)
	if !ok {
		return nil, fmt.Errorf("%w: %s", types.ErrReplicationOperationNotFound, subCommand.Node)
	}

	for _, op := range ops {
		responses = append(responses, makeReplicationDetailsResponse(&op.Op, &op.Status))
	}

	payload, err := json.Marshal(responses)
	if err != nil {
		return nil, fmt.Errorf("could not marshal query response: %w", err)
	}
	return payload, nil
}

func (m *Manager) GetAllReplicationDetails(c *cmd.QueryRequest) ([]byte, error) {
	statusByOps := m.replicationFSM.GetStatusByOps()
	responses := make([]cmd.ReplicationDetailsResponse, 0, len(statusByOps))
	for op, status := range statusByOps {
		responses = append(responses, makeReplicationDetailsResponse(&op, &status))
	}

	payload, err := json.Marshal(responses)
	if err != nil {
		return nil, fmt.Errorf("could not marshal query response: %w", err)
	}
	return payload, nil
}

func (m *Manager) QueryShardingStateByCollection(c *cmd.QueryRequest) ([]byte, error) {
	subCommand := cmd.ReplicationQueryShardingStateByCollectionRequest{}
	if err := json.Unmarshal(c.SubCommand, &subCommand); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	shards := make(map[string][]string)
	var err error

	err = m.schemaReader.Read(subCommand.Collection, true, func(_ *models.Class, state *sharding.State) error {
		if state == nil {
			return fmt.Errorf("%w: %s", types.ErrNotFound, subCommand.Collection)
		}
		for _, physical := range state.Physical {
			shards[physical.Name] = append([]string(nil), physical.BelongsToNodes...)
		}
		return nil
	})
	if err != nil {
		return nil, wrapClassNotFoundErr(err, subCommand.Collection)
	}

	response := cmd.ShardingState{
		Collection: subCommand.Collection,
		Shards:     shards,
	}
	payload, err := json.Marshal(response)
	if err != nil {
		return nil, fmt.Errorf("could not marshal query response: %w", err)
	}
	return payload, nil
}

func (m *Manager) QueryShardingStateByCollectionAndShard(c *cmd.QueryRequest) ([]byte, error) {
	subCommand := cmd.ReplicationQueryShardingStateByCollectionAndShardRequest{}
	if err := json.Unmarshal(c.SubCommand, &subCommand); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	var (
		shards map[string][]string
		err    error
	)

	err = m.schemaReader.Read(subCommand.Collection, true, func(_ *models.Class, state *sharding.State) error {
		if state == nil {
			return fmt.Errorf("%w: %s", types.ErrNotFound, subCommand.Collection)
		}

		physical, ok := state.Physical[subCommand.Shard]
		if !ok {
			return fmt.Errorf("%w: %s", types.ErrNotFound, subCommand.Shard)
		}
		shards = map[string][]string{
			subCommand.Shard: append([]string(nil), physical.BelongsToNodes...),
		}
		return nil
	})
	if err != nil {
		return nil, wrapClassNotFoundErr(err, subCommand.Collection)
	}

	response := cmd.ShardingState{
		Collection: subCommand.Collection,
		Shards:     shards,
	}
	payload, err := json.Marshal(response)
	if err != nil {
		return nil, fmt.Errorf("could not marshal query response: %w", err)
	}
	return payload, nil
}

// wrapClassNotFoundErr normalizes errors from SchemaReader.Read so the HTTP layer
// maps them to the correct HTTP status.
//   - If the collection is missing, Read returns schema.ErrClassNotFound and does
//     not invoke the callback. This wraps it as types.ErrNotFound with the collection
//     name so it maps to HTTP 404.
//   - Errors returned by the callback (e.g., shard not found) are passed through unchanged.
func wrapClassNotFoundErr(err error, collection string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, schema.ErrClassNotFound) {
		return fmt.Errorf("%w: %s", types.ErrNotFound, collection)
	}
	return err
}

func (m *Manager) QueryReplicationScalePlan(c *cmd.QueryRequest) ([]byte, error) {
	subCommand := cmd.ReplicationScalePlanRequest{}
	if err := json.Unmarshal(c.SubCommand, &subCommand); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	var (
		shardingState *sharding.State
		className     string
	)
	m.schemaReader.Read(subCommand.Collection, true, func(c *models.Class, s *sharding.State) error {
		className = c.Class
		stateCopy := s.DeepCopy()
		shardingState = &stateCopy
		return nil
	})

	if shardingState == nil {
		return nil, fmt.Errorf("%w: %s", ErrClassNotFound, subCommand.Collection)
	}

	factor := int(subCommand.ReplicationFactor)
	ns, err := m.scalePlanNamespace(className)
	if err != nil {
		return nil, err
	}

	currentShards := make(map[string][]string, len(shardingState.Physical))
	desiredShards := make(map[string][]string, len(shardingState.Physical))

	for name, shard := range shardingState.Physical {
		currentShards[name] = make([]string, len(shard.BelongsToNodes))
		copy(currentShards[name], shard.BelongsToNodes)

		if err := m.adjustReplicas(&shard, factor, ns); err != nil {
			return nil, err
		}

		desiredShards[name] = make([]string, len(shard.BelongsToNodes))
		copy(desiredShards[name], shard.BelongsToNodes)
	}

	scalePlan := cmd.ReplicationScalePlan{
		PlanID:                       strfmt.UUID(uuid.New().String()),
		Collection:                   subCommand.Collection,
		ShardReplicationScaleActions: make(map[string]cmd.ShardReplicationScaleActions),
	}

	diff := diffNodesPerShard(currentShards, desiredShards)

	for shardName, nodes := range diff {
		if len(nodes.Added) == 0 && len(nodes.Removed) == 0 {
			// No changes for this shard
			continue
		}

		if len(nodes.Added) > 0 && len(nodes.Remaining) == 0 {
			return nil, fmt.Errorf("cannot determine source node for shard %q: no remaining nodes", shardName)
		}

		scalePlan.ShardReplicationScaleActions[shardName] = cmd.ShardReplicationScaleActions{
			RemoveNodes: make(map[string]struct{}, len(nodes.Removed)),
			AddNodes:    make(map[string]string, len(nodes.Added)),
		}

		for node := range nodes.Removed {
			if _, ok := nodes.Remaining[node]; ok {
				return nil, fmt.Errorf("unexpected removed node %q is also in remaining for shard %q", node, shardName)
			}
			if _, ok := nodes.Added[node]; ok {
				return nil, fmt.Errorf("unexpected removed node %q is also in added for shard %q", node, shardName)
			}

			scalePlan.ShardReplicationScaleActions[shardName].RemoveNodes[node] = struct{}{}
		}

		for node := range nodes.Added {
			if _, ok := nodes.Remaining[node]; ok {
				return nil, fmt.Errorf("unexpected added node %q is also in remaining for shard %q", node, shardName)
			}
			if _, ok := nodes.Removed[node]; ok {
				return nil, fmt.Errorf("unexpected added node %q is also in removed for shard %q", node, shardName)
			}

			// pick a random source node from the remaining nodes
			var sourceNode string
			i := rand.Intn(len(nodes.Remaining))
			j := 0
			for n := range nodes.Remaining {
				if j == i {
					sourceNode = n
					break
				}
				j++
			}

			scalePlan.ShardReplicationScaleActions[shardName].AddNodes[node] = sourceNode
		}
	}

	response := cmd.ReplicationScalePlanResponse{
		ReplicationScalePlan: scalePlan,
	}

	payload, err := json.Marshal(response)
	if err != nil {
		return nil, fmt.Errorf("could not marshal query response: %w", err)
	}
	return payload, nil
}

// scalePlanNamespace returns the namespace of class, or nil for an unqualified
// class.
func (m *Manager) scalePlanNamespace(class string) (*cmd.Namespace, error) {
	name := namespacing.NamespaceFromQualified(class)
	if name == "" {
		return nil, nil
	}
	var (
		ns cmd.Namespace
		ok bool
	)
	if m.namespaces != nil {
		ns, ok = m.namespaces.GetNamespace(name)
	}
	if !ok {
		return nil, fmt.Errorf("namespace %q of collection %q does not exist", name, class)
	}
	return &ns, nil
}

// adjustReplicas sets shard's replicas to factor. For a class in ns, a raise
// adds only home nodes, in storage-candidate order, so a raise past the
// home-node count is a bad request. A shrink needs no home node.
func (m *Manager) adjustReplicas(shard *sharding.Physical, factor int, ns *cmd.Namespace) error {
	storageCandidates := m.nodeSelector.StorageCandidates()
	if ns == nil {
		return shard.AdjustReplicas(factor, storageCandidates)
	}
	shard.BelongsToNodes = homeNodesFirst(*ns, shard.BelongsToNodes, storageCandidates)
	if homeNodes := len(ns.HomeNodes); factor > homeNodes && factor > len(shard.BelongsToNodes) {
		return fmt.Errorf("%w: requested replication factor %d adds replicas to shard %q and exceeds the %d home node(s) of namespace %q; "+
			"request at most %d, or an administrator must add home nodes", schema.ErrBadRequest, factor, shard.Name, homeNodes, ns.Name, homeNodes)
	}
	pool := slices.Clone(shard.BelongsToNodes)
	for _, n := range ns.PlacementNodes(storageCandidates, len(ns.HomeNodes)) {
		if !slices.Contains(pool, n) {
			pool = append(pool, n)
		}
	}
	err := shard.AdjustReplicas(factor, pool)
	if errors.Is(err, sharding.ErrNotEnoughStorageReplicas) {
		return fmt.Errorf("home node(s) %s of namespace %q are not storage candidates: %w",
			strings.Join(ns.MissingHomeNodes(storageCandidates), ", "), ns.Name, err)
	}
	return err
}

// homeNodesFirst orders replicas for a shrink, which keeps the first ones. Home
// nodes of ns that are storage candidates lead, then other storage candidates,
// its other home nodes and the rest. Each group keeps the order of replicas.
func homeNodesFirst(ns cmd.Namespace, replicas, storageCandidates []string) []string {
	var live []string
	for _, node := range replicas {
		if slices.Contains(storageCandidates, node) {
			live = append(live, node)
		}
	}
	ordered := make([]string, 0, len(replicas))
	for _, node := range slices.Concat(ns.PlacementNodes(live, len(replicas)), live, ns.PlacementNodes(replicas, len(replicas)), replicas) {
		if !slices.Contains(ordered, node) {
			ordered = append(ordered, node)
		}
	}
	return ordered
}

func diffNodesPerShard(before, after map[string][]string) map[string]struct {
	Remaining map[string]struct{}
	Removed   map[string]struct{}
	Added     map[string]struct{}
} {
	result := make(map[string]struct {
		Remaining map[string]struct{}
		Removed   map[string]struct{}
		Added     map[string]struct{}
	}, len(before))

	for shardName, beforeShard := range before {
		beforeSet := make(map[string]struct{}, len(beforeShard))
		for _, n := range beforeShard {
			beforeSet[n] = struct{}{}
		}

		afterShard, ok := after[shardName]
		if !ok {
			// Shard missing entirely in the new state — all previous nodes are removed
			result[shardName] = struct {
				Remaining map[string]struct{}
				Removed   map[string]struct{}
				Added     map[string]struct{}
			}{
				Remaining: make(map[string]struct{}),
				Removed:   beforeSet,
				Added:     make(map[string]struct{}),
			}
			continue
		}

		afterSet := make(map[string]struct{}, len(afterShard))
		for _, n := range afterShard {
			afterSet[n] = struct{}{}
		}

		remaining := make(map[string]struct{})
		removed := make(map[string]struct{})
		added := make(map[string]struct{})

		for _, n := range beforeShard {
			if _, ok := afterSet[n]; ok {
				remaining[n] = struct{}{}
			} else {
				removed[n] = struct{}{}
			}
		}
		for _, n := range afterShard {
			if _, ok := beforeSet[n]; !ok {
				added[n] = struct{}{}
			}
		}

		result[shardName] = struct {
			Remaining map[string]struct{}
			Removed   map[string]struct{}
			Added     map[string]struct{}
		}{
			Remaining: remaining,
			Removed:   removed,
			Added:     added,
		}
	}

	return result
}

func makeReplicationDetailsResponse(op *ShardReplicationOp, status *ShardReplicationOpStatus) cmd.ReplicationDetailsResponse {
	return cmd.ReplicationDetailsResponse{
		Uuid:               op.UUID,
		Id:                 op.ID,
		ShardId:            op.SourceShard.ShardId,
		Collection:         op.SourceShard.CollectionId,
		SourceNodeId:       op.SourceShard.NodeId,
		TargetNodeId:       op.TargetShard.NodeId,
		TransferType:       op.TransferType.String(),
		StartTimeUnixMs:    op.StartTimeUnixMs,
		Uncancelable:       status.UnCancellable,
		ScheduledForCancel: status.ShouldCancel,
		ScheduledForDelete: status.ShouldDelete,
		Status:             status.GetCurrent().ToAPIFormat(),
		StatusHistory:      status.GetHistory().ToAPIFormat(),
	}
}

func (m *Manager) CancelReplication(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationCancelRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if err := m.replicationFSM.CancelReplication(req); err != nil {
		return err
	}
	return nil
}

func (m *Manager) DeleteReplication(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationDeleteRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if err := m.replicationFSM.DeleteReplication(req); err != nil {
		return err
	}
	return nil
}

func (m *Manager) DeleteAllReplications(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationDeleteAllRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	// Trigger deletion of all replication operation in the FSM
	return m.replicationFSM.DeleteAllReplications(req)
}

func (m *Manager) RemoveReplicaOp(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationRemoveOpRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	// Remove the replication operation itself from the FSM
	return m.replicationFSM.RemoveReplicationOp(req)
}

func (m *Manager) ReplicationCancellationComplete(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationCancellationCompleteRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	// Mark the replication operation as cancelled in the FSM
	return m.replicationFSM.CancellationComplete(req)
}

func (m *Manager) DeleteReplicationsByCollection(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationsDeleteByCollectionRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	// Trigger deletion of all replication operations for the specified class in the FSM
	return m.replicationFSM.DeleteReplicationsByCollection(req.Collection)
}

func (m *Manager) DeleteReplicationsByTenants(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationsDeleteByTenantsRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	// Trigger deletion of all replication operations for the specified class in the FSM
	return m.replicationFSM.DeleteReplicationsByTenants(req.Collection, req.Tenants)
}

func (m *Manager) ForceDeleteAll(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationForceDeleteAllRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return m.replicationFSM.ForceDeleteAll()
}

func (m *Manager) ForceDeleteByCollection(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationForceDeleteByCollectionRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return m.replicationFSM.ForceDeleteByCollection(req.Collection)
}

func (m *Manager) ForceDeleteByCollectionAndShard(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationForceDeleteByCollectionAndShardRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return m.replicationFSM.ForceDeleteByCollectionAndShard(req.Collection, req.Shard)
}

func (m *Manager) ForceDeleteByTargetNode(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationForceDeleteByTargetNodeRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return m.replicationFSM.ForceDeleteByTargetNode(req.Node)
}

func (m *Manager) ForceDeleteByUuid(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationForceDeleteByUuidRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return m.replicationFSM.ForceDeleteByUuid(req.Uuid)
}

func (m *Manager) ForceDeleteByIds(c *cmd.ApplyRequest) error {
	req := &cmd.ReplicationForceDeleteByIdsRequest{}
	if err := json.Unmarshal(c.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return m.replicationFSM.ForceDeleteByIds(req.Ids)
}
