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
	"fmt"

	"github.com/hashicorp/raft"
	"github.com/sirupsen/logrus"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// leaderReadReady never waits, since a query can run inside an FSM apply that a barrier waits on. Only a leader starts the catch-up.
func (st *Store) leaderReadReady() error {
	rn := st.raft.Load()
	if rn == nil || st.fsmCaughtUpForTerm(rn.CurrentTerm()) {
		return nil
	}
	if rn.State() == raft.Leader && st.catchUpRunning.CompareAndSwap(false, true) {
		enterrors.GoWrapper(func() {
			defer st.catchUpRunning.Store(false)
			_ = st.waitLeaderFSMCaughtUp()
		}, st.log)
	}
	return fmt.Errorf("%w: this leader has not applied its inherited log yet", types.ErrFSMNotCaughtUp)
}

func (st *Store) Query(req *cmd.QueryRequest) (*cmd.QueryResponse, error) {
	st.log.WithFields(logrus.Fields{"type": req.Type, "type_name": req.Type.String()}).Debug("server.query")
	if req.Type == cmd.QueryRequest_TYPE_DISTRIBUTED_TASK_HEADERS {
		if err := st.leaderReadReady(); err != nil {
			return &cmd.QueryResponse{}, err
		}
	}

	var payload []byte
	var err error
	switch req.Type {
	case cmd.QueryRequest_TYPE_GET_CLASSES:
		payload, err = st.schemaManager.QueryReadOnlyClasses(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get read only class: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_SCHEMA:
		payload, err = st.schemaManager.QuerySchema()
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get schema: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_COLLECTIONS_COUNT:
		payload, err = st.schemaManager.QueryCollectionsCount(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get collections count: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_TENANTS:
		payload, err = st.schemaManager.QueryTenants(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get tenants: %w", err)
		}
	case cmd.QueryRequest_TYPE_RESOLVE_ALIAS:
		payload, err = st.schemaManager.ResolveAlias(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not resolve alias: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_ALIASES:
		payload, err = st.schemaManager.GetAliases(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get aliases: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_SHARD_OWNER:
		payload, err = st.schemaManager.QueryShardOwner(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get shard owner: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_TENANTS_SHARDS:
		payload, err = st.schemaManager.QueryTenantsShardsStatus(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get tenant shard: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_SHARDING_STATE:
		payload, err = st.schemaManager.QueryShardingState(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get sharding state: %w", err)
		}
	case cmd.QueryRequest_TYPE_HAS_PERMISSION:
		payload, err = st.authZManager.HasPermission(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get RBAC permissions: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_ROLES:
		payload, err = st.authZManager.GetRoles(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get RBAC permissions: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_ROLES_FOR_USER:
		payload, err = st.authZManager.GetRolesForUserOrGroup(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get RBAC permissions: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_USERS_OR_GROUPS_WITH_ROLES:
		payload, err = st.authZManager.GetUsersOrGroupsWithRoles(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get users and groups with roles: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_USERS_FOR_ROLE:
		payload, err = st.authZManager.GetUsersForRole(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get RBAC permissions: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_CLASS_VERSIONS:
		payload, err = st.schemaManager.QueryClassVersions(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get class versions: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_USERS:
		payload, err = st.dynUserManager.GetUsers(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get dynamic user: %w", err)
		}
	case cmd.QueryRequest_TYPE_USER_IDENTIFIER_EXISTS:
		payload, err = st.dynUserManager.CheckUserIdentifierExists(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not check user identifier: %w", err)
		}
	case cmd.QueryRequest_TYPE_EXPORT_USERS:
		// Barrier proves this node is still leader and has applied every committed
		// entry, so a fresh leader cannot return a short roster. Per-id reads skip
		// it; the apply re-checks them. raft is nil only in unit-test stores.
		if rn := st.raft.Load(); rn != nil {
			var sub cmd.QueryExportUsersRequest
			if err := json.Unmarshal(req.SubCommand, &sub); err != nil {
				return &cmd.QueryResponse{}, fmt.Errorf("could not export dynamic users: %w", err)
			}
			if len(sub.UserIds) == 0 {
				if err := rn.Barrier(st.cfg.ConsistencyWaitTimeout).Error(); err != nil {
					return &cmd.QueryResponse{}, fmt.Errorf("verify leader before export: %w", err)
				}
			}
		}
		payload, err = st.dynUserManager.ExportUsers(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not export dynamic users: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_NAMESPACES:
		payload, err = st.namespaceManager.Get(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get namespaces: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_REPLICATION_DETAILS:
		payload, err = st.replicationManager.GetReplicationDetailsByReplicationId(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get replication operation details: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_REPLICATION_DETAILS_BY_COLLECTION:
		payload, err = st.replicationManager.GetReplicationDetailsByCollection(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get replication operation details by collection: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_REPLICATION_DETAILS_BY_COLLECTION_AND_SHARD:
		payload, err = st.replicationManager.GetReplicationDetailsByCollectionAndShard(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get replication operation details by collection and shards: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_REPLICATION_DETAILS_BY_TARGET_NODE:
		payload, err = st.replicationManager.GetReplicationDetailsByTargetNode(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get replication operation details by target node: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_SHARDING_STATE_BY_COLLECTION:
		payload, err = st.replicationManager.QueryShardingStateByCollection(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get sharding state by collection: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_SHARDING_STATE_BY_COLLECTION_AND_SHARD:
		payload, err = st.replicationManager.QueryShardingStateByCollectionAndShard(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get sharding state by collection and shard: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_REPLICATION_SCALE_PLAN:
		payload, err = st.replicationManager.QueryReplicationScalePlan(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get replication scale plan: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_REBALANCE_PLAN:
		payload, err = st.replicationManager.GetRebalancePlan(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get rebalance plan: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_ALL_REPLICATION_DETAILS:
		payload, err = st.replicationManager.GetAllReplicationDetails(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get all replication operation details: %w", err)
		}
	case cmd.QueryRequest_TYPE_DISTRIBUTED_TASK_LIST:
		payload, err = st.distributedTasksManager.ListDistributedTasksPayload(context.Background())
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get distributed task list: %w", err)
		}
	case cmd.QueryRequest_TYPE_DISTRIBUTED_TASK_GET:
		payload, err = st.distributedTasksManager.GetDistributedTaskPayload(req.SubCommand)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get distributed task: %w", err)
		}
	case cmd.QueryRequest_TYPE_DISTRIBUTED_TASK_HEADERS:
		payload, err = st.distributedTasksManager.ListTaskHeadersPayload()
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get distributed task headers: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_REPLICATION_OPERATION_STATE:
		payload, err = st.replicationManager.GetReplicationOperationState(req)
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get replication operation state: %w", err)
		}
	case cmd.QueryRequest_TYPE_GET_APPLIED_INDEX_BARRIER:
		payload, err = st.queryAppliedIndexBarrier()
		if err != nil {
			return &cmd.QueryResponse{}, fmt.Errorf("could not get applied index barrier: %w", err)
		}
	default:
		// No case above handles this type, as when the query started on a newer node. The error
		// wraps ErrUnknownCommand so callers can tell it apart from a leader fault.
		const msg = "consider upgrading to newer version"
		st.log.WithFields(logrus.Fields{
			"type": req.Type,
			"more": msg,
		}).Error("unknown command")
		return &cmd.QueryResponse{}, fmt.Errorf("%w type %s: %s", types.ErrUnknownCommand, req.Type, msg)
	}
	return &cmd.QueryResponse{Payload: payload}, nil
}

// queryAppliedIndexBarrier returns lastAppliedIndex after a leader barrier; raft.AppliedIndex counts non-FSM entries no follower's lastAppliedIndex ever meets.
func (st *Store) queryAppliedIndexBarrier() ([]byte, error) {
	rn := st.raft.Load()
	if rn == nil {
		return nil, types.ErrNotOpen
	}
	if err := rn.Barrier(st.cfg.ConsistencyWaitTimeout).Error(); err != nil {
		return nil, fmt.Errorf("barrier: %w", err)
	}
	payload, err := json.Marshal(cmd.QueryAppliedIndexBarrierResponse{Index: st.lastAppliedIndex.Load()})
	if err != nil {
		return nil, fmt.Errorf("marshal response: %w", err)
	}
	return payload, nil
}
