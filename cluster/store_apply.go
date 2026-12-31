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
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/raft"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/cluster/proto/api"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	usecasesNamespaces "github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func (st *Store) Execute(req *api.ApplyRequest) (uint64, error) {
	// The backup principal migration entry commits before any role write.
	// So the migration never adds grants to a role written after the upgrade.
	if st.cfg.RBAC != nil && (req.Type == api.ApplyRequest_TYPE_UPSERT_ROLES_PERMISSIONS ||
		req.Type == api.ApplyRequest_TYPE_REMOVE_PERMISSIONS || req.Type == api.ApplyRequest_TYPE_DELETE_ROLES) {
		migrated, err := st.cfg.RBAC.BackupPrincipalsMigrated()
		if err != nil {
			return 0, err
		}
		if !migrated {
			if _, err := st.migrateBackupPrincipalGrants(); err != nil {
				return 0, err
			}
		}
	}
	return st.execute(req)
}

// execute proposes req without the backup principal migration guard.
// migrateBackupPrincipalGrants commits through it.
func (st *Store) execute(req *api.ApplyRequest) (uint64, error) {
	st.log.WithFields(logrus.Fields{
		"type":  api.ApplyRequest_Type_name[int32(req.Type)],
		"class": req.Class,
	}).Debug("server.execute")

	// Serialize AddTenants per class so the pre-commit cap check can't race the
	// apply that increments the count (Execute blocks until apply). Skipped when
	// the cap is unlimited — nothing to make race-free.
	if req.Type == api.ApplyRequest_TYPE_ADD_TENANT && st.schemaManager.TenantLimitEnforced() {
		st.tenantAddLocks.Lock(req.Class)
		defer st.tenantAddLocks.Unlock(req.Class)
	}

	// Serialize AddClass per namespace for the same reason, keyed by the
	// namespace the collection cap counts against.
	if req.Type == api.ApplyRequest_TYPE_ADD_CLASS && st.schemaManager.CollectionLimitEnforced() {
		ns := namespacing.NamespaceFromQualified(req.Class)
		st.collectionAddLocks.Lock(ns)
		defer st.collectionAddLocks.Unlock(ns)
	}

	// Serialize AddProperty per class so the case-variant check in
	// [schema.SchemaManager.PreApplyFilter] judges against a schema that
	// includes the previous add.
	if req.Type == api.ApplyRequest_TYPE_ADD_PROPERTY {
		st.propertyAddLocks.Lock(req.Class)
		defer st.propertyAddLocks.Unlock(req.Class)
	}

	// An AddTenants or AddClass takes its cap lock above before homeNodesLocks.
	unlockHomeNodes, err := st.lockHomeNodes(req)
	if err != nil {
		return 0, err
	}
	defer unlockHomeNodes()

	// Tenant deletes, tenant updates and class deletes hold taskMovementLocks shared until they apply, so a submit waits for them.
	collection, task, err := st.taskOrMovementCollection(req)
	if err != nil {
		return 0, err
	}
	switch key := classLockKey(cmp.Or(collection, req.Class)); {
	case collection != "":
		st.taskMovementLocks.Lock(key)
		defer st.taskMovementLocks.Unlock(key)
	case req.Type == api.ApplyRequest_TYPE_DELETE_TENANT || req.Type == api.ApplyRequest_TYPE_UPDATE_TENANT ||
		req.Type == api.ApplyRequest_TYPE_DELETE_CLASS:
		st.taskMovementLocks.RLock(key)
		defer st.taskMovementLocks.RUnlock(key)
	}

	// WriteTenantNodes and PreApplyFilter below read in-memory FSM state, so a
	// leader that has not drained what it inherited must not run them yet. After the tenant,
	// collection, property, home-node and task-movement locks, not before: each is held across the
	// apply, so a caller can wait on it long enough for leadership to turn over,
	// and a term confirmed before the wait says nothing about the term it wakes
	// up in.
	if err := st.waitLeaderFSMCaughtUp(); err != nil {
		return 0, err
	}

	if err := refuseUnknownFields(req); err != nil {
		return 0, err
	}

	if req.Type == api.ApplyRequest_TYPE_ADD_PROPERTY {
		if err := st.applyCommittedIfClassMissing(req.Class); err != nil {
			return 0, err
		}
	}

	// Namespace admission runs before the schema-shape filter so a suspended
	// namespace answers with its own state rather than a complaint about the
	// entity the caller named.
	if err := st.admitPropose(req, collection, task); err != nil {
		return 0, err
	}

	// WriteTenantNodes runs after admitPropose, so a suspended namespace still
	// answers with its state, and before the entry is encoded, since it rewrites req.
	err = st.schemaManager.WriteTenantNodes(req, st.storageCandidates)
	if errors.Is(err, schema.ErrClassNotFound) {
		// A follower can forward req for a class it has applied and this leader has
		// only committed. Barrier waits for that apply, and WriteTenantNodes looks again.
		if err := st.raft.Load().Barrier(st.applyTimeout).Error(); err != nil {
			return 0, fmt.Errorf("%w: %w", types.ErrFSMNotCaughtUp, err)
		}
		err = st.schemaManager.WriteTenantNodes(req, st.storageCandidates)
	}
	if err != nil {
		return 0, err
	}
	cmdBytes, err := proto.Marshal(req)
	if err != nil {
		return 0, fmt.Errorf("marshal command: %w", err)
	}

	// Call the filtering to avoid committing to the FSM unnecessary updates
	if err := st.schemaManager.PreApplyFilter(req); err != nil {
		return 0, err
	}

	// The change is validated, we can apply it in RAFT
	fut := st.raft.Load().Apply(cmdBytes, st.applyTimeout)

	// Always call Error first otherwise the response can't  be read from the future
	if err := fut.Error(); err != nil {
		return 0, err
	}

	// Always wait for the response
	futureResponse := fut.Response()
	resp, ok := futureResponse.(Response)
	if !ok {
		// This should not happen, but it's better to log an error *if* it happens than panic and crash.
		return 0, fmt.Errorf("response returned from raft apply is not of type Response instead got: %T, this should not happen", futureResponse)
	}
	return resp.Version, resp.Error
}

// lockHomeNodes locks the namespace whose HomeNodes PreApplyFilter reads for a class
// create, restore or update, and WriteTenantNodes for a tenant add. Those commands
// share it, and an UPDATE_NAMESPACE takes it exclusively. A tenant update skips it, so
// no activation waits behind a home-node update. WriteTenantNodes can then give an
// unfreeze the HomeNodes a pending UPDATE_NAMESPACE replaces.
func (st *Store) lockHomeNodes(req *api.ApplyRequest) (func(), error) {
	switch req.Type {
	case api.ApplyRequest_TYPE_UPDATE_NAMESPACE:
		ns, err := updatedNamespace(req)
		if err != nil {
			return nil, err
		}
		st.homeNodesLocks.Lock(ns)
		return func() { st.homeNodesLocks.Unlock(ns) }, nil
	case api.ApplyRequest_TYPE_ADD_CLASS, api.ApplyRequest_TYPE_RESTORE_CLASS, api.ApplyRequest_TYPE_UPDATE_CLASS,
		api.ApplyRequest_TYPE_ADD_TENANT:
		ns := namespacing.NamespaceFromQualified(req.Class)
		if ns == "" {
			return func() {}, nil
		}
		st.homeNodesLocks.RLock(ns)
		return func() { st.homeNodesLocks.RUnlock(ns) }, nil
	default:
		return func() {}, nil
	}
}

// updatedNamespace returns the name of the namespace an UPDATE_NAMESPACE changes.
func updatedNamespace(req *api.ApplyRequest) (string, error) {
	sub := &api.UpdateNamespaceRequest{}
	if err := json.Unmarshal(req.SubCommand, sub); err != nil {
		return "", fmt.Errorf("%w: unmarshal update-namespace subcommand: %w", usecasesNamespaces.ErrBadRequest, err)
	}
	return sub.Namespace.Name, nil
}

// refuseUnknownFields refuses an update carrying a field this binary does not
// know before it is appended. Once committed, only newer nodes could apply it.
func refuseUnknownFields(req *api.ApplyRequest) error {
	switch req.Type {
	case api.ApplyRequest_TYPE_UPDATE_USER:
		if err := json.Unmarshal(req.SubCommand, &api.UpdateUserRequest{}); err != nil {
			return fmt.Errorf("unmarshal update-user subcommand: %w", err)
		}
		return nil
	default:
		return nil
	}
}

// applyCommittedIfClassMissing runs a barrier when the leader's schema does not
// hold class. A follower can apply a committed ADD_CLASS before the leader's FSM
// does, and the case-variant check cannot judge a class it cannot read.
func (st *Store) applyCommittedIfClassMissing(class string) error {
	rn := st.raft.Load()
	if rn == nil || st.SchemaReader().ReadOnlyClass(class) != nil {
		return nil
	}

	if err := rn.Barrier(st.applyTimeout).Error(); err != nil {
		st.log.Warnf("leader barrier for missing class %q failed: %v", class, err)
		return fmt.Errorf("%w: %w", types.ErrFSMNotCaughtUp, err)
	}
	return nil
}

// admitPropose refuses a command whose namespace is not in a state that admits
// it. It runs on the leader before the entry is appended. A check in Apply would
// have an older binary carry out what an upgraded one refuses, live during a
// rolling update and again on every replay of that entry. Refusing before the
// append means no node ever sees a committed entry it has to reject, so the set
// of commands checked here can grow without becoming a compatibility event.
//
// The check reads the leader's namespace state and the entry commits shortly
// after, so a state flip landing in between still lets an accepted command
// through. That is deliberate, and matches the rule that a suspend does not
// cancel work already accepted. Every node applies the entry either way, so the
// outcome stays the same across the cluster. A replica movement is the one
// exception, which every node of one binary refuses once the flip has applied.
//
// A command that materializes a shard is checked here too. The flip it can race
// leaves the schema entry standing with its shard still to open, which is the
// state namespaces.AppliedChangeMayOpenShard already governs for every other
// apply whose schema half has committed. An Apply-side check would not close
// that window either: the DB half runs after the schema half commits, so a flip
// landing in between produces the same state.
// admitPropose also refuses a replicate while a task is active on its collection, and a task while a movement is. It also refuses a task whose units no longer match the current replicas of the shards they name. collection is "" unless the command is a replicate or a task whose namespace has a header decoder that reads a collection from its payload.
func (st *Store) admitPropose(req *api.ApplyRequest, collection string, task *api.AddDistributedTaskRequest) error {
	if err := st.admitDestructive(req); err != nil {
		return err
	}
	if err := st.admitCreateLike(req); err != nil {
		return err
	}
	if err := st.admitShardStatus(req); err != nil {
		return err
	}
	if err := st.admitNamespaceUpdate(req); err != nil {
		return err
	}
	if err := st.admitReplicaMovement(req); err != nil {
		return err
	}
	if err := st.admitTaskOrMovement(req.Type, collection); err != nil {
		return err
	}
	return st.admitTaskReplicas(task, collection)
}

// classLockKey gives every spelling of a class one key, since the schema matches class names with strings.EqualFold.
func classLockKey(class string) string {
	return strings.ToLower(strings.ToUpper(class))
}

// admitTaskReplicas refuses a task naming a shard that is not HOT, or one whose units no longer match the current replicas of the shards they name. A replica with no unit is never reindexed.
// A copy that finishes between the REST handler's read and this check has already changed the sharding state read here.
func (st *Store) admitTaskReplicas(task *api.AddDistributedTaskRequest, collection string) error {
	if task == nil || collection == "" {
		return nil
	}
	taskReplicas := map[string][]string{}
	for _, spec := range task.UnitSpecs {
		if spec.Shard != "" {
			taskReplicas[spec.Shard] = append(taskReplicas[spec.Shard], spec.Node)
		}
	}
	if len(taskReplicas) == 0 {
		return nil
	}

	changed, notHot := false, false
	if err := st.schemaManager.NewSchemaReader().Read(collection, false, func(_ *models.Class, state *sharding.State) error {
		for shard, nodes := range taskReplicas {
			physical := state.Physical[shard]
			if !sameNodes(nodes, physical.BelongsToNodes) {
				changed = true
				return nil
			}
			if physical.ActivityStatus() != models.TenantActivityStatusHOT {
				notHot = true
			}
		}
		return nil
	}); errors.Is(err, schema.ErrClassNotFound) {
		changed = true
	} else if err != nil {
		return fmt.Errorf("read sharding state of collection %q: %w", collection, err)
	}
	if changed {
		return distributedtask.NewReplicasChangedError(collection)
	}
	if notHot {
		return distributedtask.NewTenantsNotHotError(collection)
	}
	return nil
}

func sameNodes(a, b []string) bool {
	// The submit path skips empty node names, so the comparison must too.
	notEmpty := func(nodes []string) []string {
		nodes = slices.DeleteFunc(slices.Clone(nodes), func(n string) bool { return n == "" })
		slices.Sort(nodes)
		return slices.Compact(nodes)
	}
	return slices.Equal(notEmpty(a), notEmpty(b))
}

// taskOrMovementCollection also returns the decoded task of a task add, so admitPropose need not decode it again.
func (st *Store) taskOrMovementCollection(req *api.ApplyRequest) (string, *api.AddDistributedTaskRequest, error) {
	switch req.Type {
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE:
		sub := &api.ReplicationReplicateShardRequest{}
		if err := json.Unmarshal(req.SubCommand, sub); err != nil {
			return "", nil, fmt.Errorf("unmarshal replicate subcommand: %w", err)
		}
		return sub.SourceCollection, nil, nil

	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_ADD:
		sub := &api.AddDistributedTaskRequest{}
		if err := json.Unmarshal(req.SubCommand, sub); err != nil {
			return "", nil, fmt.Errorf("unmarshal add-task subcommand: %w", err)
		}
		return st.distributedTasksManager.CollectionOfTask(sub.Namespace, sub.Payload), sub, nil

	default:
		return "", nil, nil
	}
}

// admitTaskOrMovement keeps a task and a movement from running on the same collection at once, since a reindex rewrites the files a movement copies.
func (st *Store) admitTaskOrMovement(cmdType api.ApplyRequest_Type, collection string) error {
	switch cmdType {
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE:
		if !st.distributedTasksManager.HasActiveTaskForCollection(collection) {
			return nil
		}
		return fmt.Errorf("%w: collection %q has a running background task; retry after it completes",
			replicationTypes.ErrMovementBlockedByTask, collection)

	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_ADD:
		if !st.replicationManager.GetReplicationFSM().HasActiveReplicationForCollection(collection) {
			return nil
		}
		return distributedtask.NewBlockedByReplicaMovementError(collection)

	default:
		return nil
	}
}

// admitReplicaMovement refuses a replica movement outside the active state. The
// suspend sweep keeps the shards a movement copies out of and into loaded, so
// one registered while suspended would hold the namespace's shards open.
func (st *Store) admitReplicaMovement(req *api.ApplyRequest) error {
	if req.Type != api.ApplyRequest_TYPE_REPLICATION_REPLICATE {
		return nil
	}
	// The command carries no Class, so the namespace comes off the subcommand's
	// collection.
	sub := &api.ReplicationReplicateShardRequest{}
	if err := json.Unmarshal(req.SubCommand, sub); err != nil {
		return fmt.Errorf("unmarshal replicate subcommand: %w", err)
	}
	if err := usecasesNamespaces.RequireActive(st.namespaceManager, namespacing.NamespaceFromQualified(sub.SourceCollection)); err != nil {
		return fmt.Errorf("replica movement of shard %q of %q: %w", sub.SourceShard, sub.SourceCollection, err)
	}
	return nil
}

// admitShardStatus refuses a manual shard status change outside the active
// state. It writes no schema, only the status of a shard the namespace holds
// open, which a namespace that serves no requests has nothing to set.
func (st *Store) admitShardStatus(req *api.ApplyRequest) error {
	if req.Type != api.ApplyRequest_TYPE_UPDATE_SHARD_STATUS {
		return nil
	}
	// The command names its class outright, and Handler.UpdateShardStatus
	// qualifies it before the propose.
	return usecasesNamespaces.RequireActive(st.namespaceManager, namespacing.NamespaceFromQualified(req.Class))
}

// admitNamespaceUpdate runs AdmitNamespaceUpdate before PreApplyFilter can
// refuse the update for its class factors. The command carries no Class, so
// the name comes off the subcommand.
func (st *Store) admitNamespaceUpdate(req *api.ApplyRequest) error {
	if req.Type != api.ApplyRequest_TYPE_UPDATE_NAMESPACE {
		return nil
	}
	ns, err := updatedNamespace(req)
	if err != nil {
		return err
	}
	return usecasesNamespaces.AdmitNamespaceUpdate(st.namespaceManager, ns)
}

// admitCreateLike refuses a create-like, property or class update command
// outside the active state, except the completions its UPDATE_PROPERTY and
// UPDATE_CLASS arms exempt. The alias commands write schema and no store, and
// the RBAC and user commands write neither, so a late one leaves nothing
// half-built. admitPropose says why a check this early is enough for
// ADD_CLASS, RESTORE_CLASS and the tenant commands, which materialize a shard.
// It also refuses a user create whose ID prefix is not its namespace.
func (st *Store) admitCreateLike(req *api.ApplyRequest) error {
	switch req.Type {
	case api.ApplyRequest_TYPE_ADD_CLASS,
		api.ApplyRequest_TYPE_RESTORE_CLASS,
		api.ApplyRequest_TYPE_ADD_TENANT,
		api.ApplyRequest_TYPE_UPDATE_TENANT,
		api.ApplyRequest_TYPE_ADD_PROPERTY:
		// These name their class outright, so the namespace comes off the
		// request rather than a subcommand.
		return usecasesNamespaces.RequireActive(st.namespaceManager, namespacing.NamespaceFromQualified(req.Class))

	case api.ApplyRequest_TYPE_UPDATE_PROPERTY:
		sub := &api.UpdatePropertyRequest{}
		if err := json.Unmarshal(req.SubCommand, sub); err != nil {
			return fmt.Errorf("unmarshal update-property subcommand: %w", err)
		}
		// A reindex's schema flip finishes work that a suspend does not cancel.
		if sub.FromInFlightMigration {
			return nil
		}
		return usecasesNamespaces.RequireActive(st.namespaceManager, namespacing.NamespaceFromQualified(req.Class))

	case api.ApplyRequest_TYPE_UPDATE_CLASS:
		sub := &api.UpdateClassRequest{}
		if err := json.Unmarshal(req.SubCommand, sub); err != nil {
			return fmt.Errorf("unmarshal update-class subcommand: %w", err)
		}
		switch sub.Origin {
		case api.ClassUpdateOriginDropVectorFinalize, api.ClassUpdateOriginBlockmaxCutover:
			// A vector drop's cleanup and a BlockMax migration's cutover finish
			// work that a suspend does not cancel.
			return nil
		case api.ClassUpdateOriginUser, api.ClassUpdateOriginUnspecified:
			// These reach RequireActive below, as does an origin this build does
			// not name.
		}
		return usecasesNamespaces.RequireActive(st.namespaceManager, namespacing.NamespaceFromQualified(req.Class))

	case api.ApplyRequest_TYPE_CREATE_ALIAS:
		sub := &api.CreateAliasRequest{}
		if err := proto.Unmarshal(req.SubCommand, sub); err != nil {
			return fmt.Errorf("unmarshal create-alias subcommand: %w", err)
		}
		return usecasesNamespaces.RequireActive(st.namespaceManager, namespacing.NamespaceFromQualified(sub.Alias))

	case api.ApplyRequest_TYPE_REPLACE_ALIAS:
		sub := &api.ReplaceAliasRequest{}
		if err := proto.Unmarshal(req.SubCommand, sub); err != nil {
			return fmt.Errorf("unmarshal replace-alias subcommand: %w", err)
		}
		return usecasesNamespaces.RequireActive(st.namespaceManager, namespacing.NamespaceFromQualified(sub.Alias))

	case api.ApplyRequest_TYPE_UPSERT_ROLES_PERMISSIONS:
		// Permission-only upserts re-mint the role row too, so gate every name
		// regardless of RoleCreation.
		sub := &api.CreateRolesRequest{}
		if err := json.Unmarshal(req.SubCommand, sub); err != nil {
			return fmt.Errorf("unmarshal upsert-roles subcommand: %w", err)
		}
		for name := range sub.Roles {
			if err := usecasesNamespaces.RequireActive(st.namespaceManager, namespacing.NamespaceFromQualified(name)); err != nil {
				return err
			}
		}
		return nil

	case api.ApplyRequest_TYPE_ADD_ROLES_FOR_USER:
		// While deleting, a late assignment would leave a grouping row behind
		// after the cleanup cascade has emptied the namespace.
		sub := &api.AddRolesForUsersRequest{}
		if err := json.Unmarshal(req.SubCommand, sub); err != nil {
			return fmt.Errorf("unmarshal add-roles-for-user subcommand: %w", err)
		}
		// With namespaces off, a ':' in a subject is part of the user id, as in
		// the OIDC subject "urn:example:alice", and names no namespace.
		if !st.cfg.NamespacesEnabled {
			return nil
		}
		ns, err := subjectNamespace(sub.User)
		if err != nil {
			return fmt.Errorf("resolve namespace of subject %q: %w", sub.User, err)
		}
		return usecasesNamespaces.RequireActive(st.namespaceManager, ns)

	case api.ApplyRequest_TYPE_UPSERT_USER:
		// The request carries its namespace outright. The empty-namespace
		// validation stays in the dynusers manager: it reads node-local config,
		// not namespace state.
		sub := &api.CreateUsersRequest{}
		if err := json.Unmarshal(req.SubCommand, sub); err != nil {
			return fmt.Errorf("unmarshal upsert-user subcommand: %w", err)
		}
		// NamespaceLocalRBAC finds a user's role assignments by its ID prefix, and
		// DeleteUsersInNamespace finds its record by Namespace, so a mismatch
		// splits the user across two namespaces.
		if namespacing.NamespaceFromQualified(sub.UserId) != sub.Namespace {
			return fmt.Errorf("user %q is not in namespace %q", sub.UserId, sub.Namespace)
		}
		return usecasesNamespaces.RequireActive(st.namespaceManager, sub.Namespace)

	default:
		return nil
	}
}

// admitDestructive refuses a data-destroying command whose namespace is not in a
// state that admits one. Unlike the create-like commands it also passes while
// deleting, so the cleanup cascade can empty a namespace.
func (st *Store) admitDestructive(req *api.ApplyRequest) error {
	var name string
	switch req.Type {
	case api.ApplyRequest_TYPE_DELETE_CLASS:
		// Index.drop renames the whole class directory, taking every tenant
		// with it, loaded or not.
		name = req.Class
	case api.ApplyRequest_TYPE_DELETE_TENANT:
		// Index.dropShards destroys the data on both arms: shard.drop when the
		// shard is loaded, os.RemoveAll on its path when it is not.
		name = req.Class
	case api.ApplyRequest_TYPE_DELETE_ALIAS:
		// The command carries no Class, so the namespace comes off the alias
		// name. An alias may target a class in another namespace, and
		// AliasesInNamespace lists by alias prefix, so that is the same key.
		sub := &api.DeleteAliasRequest{}
		if err := proto.Unmarshal(req.SubCommand, sub); err != nil {
			return fmt.Errorf("unmarshal delete-alias subcommand: %w", err)
		}
		name = sub.Alias
	default:
		return nil
	}
	return usecasesNamespaces.AdmitDestructiveApply(st.namespaceManager, namespacing.NamespaceFromQualified(name))
}

// StoreConfiguration is invoked once a log entry containing a configuration
// change is committed. It takes the index at which the configuration was
// written and the configuration value.

// We implemented this to keep `lastAppliedIndex` metric to correct value
// to also handle `LogConfiguration` type of Raft command.
func (st *Store) StoreConfiguration(index uint64, _ raft.Configuration) {
	st.metrics.raftLastAppliedIndex.Set(float64(index))
}

// Apply is called once a log entry is committed by a majority of the cluster.
// Apply should apply the log to the FSM. Apply must be deterministic and
// produce the same result on all peers in the cluster.
// The returned value is returned to the client as the ApplyFuture.Response.
//
// That determinism is why [Store.admitPropose] refuses a command for its
// namespace state before the entry is appended. TYPE_REPLICATION_REPLICATE is
// the one command an arm below refuses as well. Every node of one binary
// answers it the same, because the namespace and replication FSMs restore from
// one snapshot.
func (st *Store) Apply(l *raft.Log) any {
	ret := Response{Version: l.Index}

	start := time.Now()
	// Resolved once the command is unmarshalled below; the closure reads it then.
	cmdType := "unknown"
	defer func() {
		// this defer is final one that called before returning and thus capturing the
		// applyDuration correctly.
		st.metrics.applyDuration.WithLabelValues(cmdType).Observe(time.Since(start).Seconds())
	}()

	if l.Type != raft.LogCommand {
		st.log.WithFields(logrus.Fields{
			"type":  l.Type,
			"index": l.Index,
		}).Warn("not a valid command")
		return ret
	}
	cmd := api.ApplyRequest{}
	if err := proto.Unmarshal(l.Data, &cmd); err != nil {
		st.log.WithError(err).Error("decode command")
		panic("error proto un-marshalling log data")
	}

	// Before this entry can create a name a fallback load kept the files of.
	st.wipedJoinerCaughtUp(l.Index - 1)

	// Exclude the watcher's off-thread reload for this entry's whole apply; uncontended outside the wiped-joiner window.
	if st.wipedJoinerCandidate.Load() {
		st.wipedJoinerApplyMu.RLock()
		defer st.wipedJoinerApplyMu.RUnlock()
	}

	// schemaOnly is necessary so that on restart when we are re-applying RAFT log entries to our in-memory schema we
	// don't update the database. This can lead to data loss for example if we drop then re-add a class.
	// If we don't have any last applied index on start, schema only is always false.
	// we check for index !=0 to force apply of the 1st index in both db and schema
	catchingUp := l.Index != 0 && l.Index <= st.lastAppliedIndexToDB.Load()

	// A wiped joiner forces schemaOnly until its reload, so re-hydratable shards aren't materialised empty.
	forceSchemaOnly := st.wipedJoinerCandidate.Load() && !st.wipedJoinerReloaded.Load()

	// TODO: get rid off schema only as it causes more trouble than it's worth
	// T-Nr: DB-306
	schemaOnly := catchingUp || forceSchemaOnly || st.cfg.MetadataOnlyVoters

	// Callback gated off during catch-up so it fires once at the reload, not per replayed entry.
	schemaCallback := !catchingUp && !forceSchemaOnly
	defer func() {
		// If we have an applied index from the previous store (i.e from disk). Then reload the DB once we catch up as
		// that means we're done doing schema only.
		// we do this at the beginning to handle situation were schema was catching up
		// and to make sure no matter is the error status we are going to open the db on startup
		// we reload the db only if we have a previous state and the db is not loaded
		// A resumed wiped start loads at its barrier instead.
		dbReloadRequired := st.lastAppliedIndexToDB.Load() != 0 && !st.dbLoaded.Load() && !st.wipedJoinerCandidate.Load()
		if dbReloadRequired && l.Index != 0 && l.Index >= st.lastAppliedIndexToDB.Load() {
			st.log.WithFields(logrus.Fields{
				"log_type":                     l.Type,
				"log_name":                     l.Type.String(),
				"log_index":                    l.Index,
				"last_store_log_applied_index": st.lastAppliedIndexToDB.Load(),
			}).Info("reloading local DB as RAFT and local DB are now caught up")
			st.reloadDBFromSchema(false)
		}

		// Reload on the Apply thread once applied up to the barrier; idempotent with the other paths.
		if st.wipedJoinerCandidate.Load() &&
			wipedJoinerBarrierReached(st.wipedJoinerReloaded.Load(), st.joinBarrier.Load(), l.Index) {
			st.log.WithFields(logrus.Fields{
				"log_index":    l.Index,
				"join_barrier": st.joinBarrier.Load(),
			}).Info("wiped joiner: caught up to join barrier; running self-recovery reload")
			st.finishWipedJoinerReload(false)
		}

		// we update no mater the error status to avoid any edge cases in the DB layer for already released versions,
		// however we do not update the metrics so the metric will be the source of truth
		// about AppliedIndex
		st.lastAppliedIndex.Store(l.Index)

		if ret.Error != nil {
			st.metrics.applyFailures.Inc()
			_, leaderID := st.LeaderWithID()
			nodeState := ""
			if rn := st.raft.Load(); rn != nil {
				nodeState = rn.State().String()
			}
			st.log.WithFields(logrus.Fields{
				"log_type":        l.Type,
				"log_name":        l.Type.String(),
				"log_index":       l.Index,
				"cmd_type":        cmd.Type,
				"cmd_type_name":   cmd.Type.String(),
				"cmd_class":       cmd.Class,
				"raft_leader":     string(leaderID),
				"raft_node_state": nodeState,
			}).WithFields(enterrors.DocsLinkFields(ret.Error)).
				WithError(ret.Error).Error("apply command")
			return
		}

		st.metrics.fsmLastAppliedIndex.Set(float64(l.Index))
		st.metrics.raftLastAppliedIndex.Set(float64(l.Index))
	}()

	cmdType = cmd.Type.String()

	cmd.Version = l.Index
	// Report only when not ready the progress made on applying log entries. This help users with big schema and long
	// startup time to keep track of progress.
	// We check for ready state and index <= lastAppliedIndexToDB because just checking ready state would mean this log line
	// would keep printing if the node has caught up but there's no leader in the cluster.
	// This can happen for example if quorum is lost briefly.
	// By checking lastAppliedIndexToDB we ensure that we never print past that index
	if !st.Ready() && l.Index <= st.lastAppliedIndexToDB.Load() {
		st.log.Debugf("Schema catching up: applying log entry: [%d/%d]", l.Index, st.lastAppliedIndexToDB.Load())
	}
	st.log.WithFields(logrus.Fields{
		"log_type":        l.Type,
		"log_name":        l.Type.String(),
		"log_index":       l.Index,
		"cmd_type":        cmd.Type,
		"cmd_type_name":   cmd.Type.String(),
		"cmd_class":       cmd.Class,
		"cmd_schema_only": schemaOnly,
	}).Debug("server.apply")

	f := func() {}

	switch cmd.Type {

	case api.ApplyRequest_TYPE_ADD_CLASS:
		f = func() {
			ret.Error = st.schemaManager.AddClass(&cmd, st.cfg.NodeID, schemaOnly, schemaCallback)
		}

	case api.ApplyRequest_TYPE_RESTORE_CLASS:
		f = func() {
			ret.Error = st.schemaManager.RestoreClass(&cmd, st.cfg.NodeID, schemaOnly, schemaCallback)
		}

	case api.ApplyRequest_TYPE_UPDATE_CLASS:
		f = func() {
			ret.Error = st.schemaManager.UpdateClass(&cmd, st.cfg.NodeID, schemaOnly, schemaCallback)
		}

	case api.ApplyRequest_TYPE_DELETE_CLASS:
		f = func() {
			// During RAFT log replay (schemaOnly=true), apply case-insensitive handling
			// to prevent silent failures due to case mismatches in log entries.
			// This ensures we capture the correct class name as stored in memory,
			// regardless of what the user used in the original request.
			//
			// Example scenario:
			// - Old RAFT entry: add Class "FooBar"
			// - New RAFT entry: delete Class "foobar"
			//
			// Without case-insensitive handling, we would never delete "FooBar"
			// because the new log entry contains "foobar", leading to class
			// reappearance during rollout.
			if schemaOnly {
				existingClass := st.SchemaReader().ClassEqual(cmd.Class)
				if existingClass != "" {
					cmd.Class = existingClass
				}
			}
			ret.Error = st.schemaManager.DeleteClass(&cmd, schemaOnly, schemaCallback)
		}

	case api.ApplyRequest_TYPE_ADD_PROPERTY:
		f = func() {
			ret.Error = st.schemaManager.AddProperty(&cmd, schemaOnly, schemaCallback)
		}
	case api.ApplyRequest_TYPE_UPDATE_PROPERTY:
		f = func() {
			ret.Error = st.schemaManager.UpdateProperty(&cmd, schemaOnly, schemaCallback)
		}
	case api.ApplyRequest_TYPE_CREATE_ALIAS:
		f = func() {
			ret.Error = st.schemaManager.CreateAlias(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLACE_ALIAS:
		f = func() {
			ret.Error = st.schemaManager.ReplaceAlias(&cmd)
		}
	case api.ApplyRequest_TYPE_DELETE_ALIAS:
		f = func() {
			ret.Error = st.schemaManager.DeleteAlias(&cmd)
		}
	case api.ApplyRequest_TYPE_UPDATE_SHARD_STATUS:
		f = func() {
			ret.Error = st.schemaManager.UpdateShardStatus(&cmd, schemaOnly)
		}
	case api.ApplyRequest_TYPE_ADD_REPLICA_TO_SHARD:
		f = func() {
			ret.Error = st.schemaManager.AddReplicaToShard(&cmd, schemaOnly)
		}
	case api.ApplyRequest_TYPE_DELETE_REPLICA_FROM_SHARD:
		f = func() {
			ret.Error = st.schemaManager.DeleteReplicaFromShard(&cmd, schemaOnly)
		}

	case api.ApplyRequest_TYPE_ADD_TENANT:
		f = func() {
			ret.Error = st.schemaManager.AddTenants(&cmd, schemaOnly)
		}

	case api.ApplyRequest_TYPE_UPDATE_TENANT:
		f = func() {
			ret.Error = st.schemaManager.UpdateTenants(&cmd, schemaOnly)
		}

	case api.ApplyRequest_TYPE_DELETE_TENANT:
		f = func() {
			ret.Error = st.schemaManager.DeleteTenants(&cmd, schemaOnly)
		}

	case api.ApplyRequest_TYPE_TENANT_PROCESS:
		f = func() {
			ret.Error = st.schemaManager.UpdateTenantsProcess(&cmd, schemaOnly)
		}

	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_SYNC_SHARD: //nolint:staticcheck // deliberate use of the deprecated tombstone type
	case api.ApplyRequest_TYPE_UPSERT_ROLES_PERMISSIONS:
		f = func() {
			ret.Error = st.authZManager.UpsertRolesPermissions(&cmd)
		}
	case api.ApplyRequest_TYPE_DELETE_ROLES:
		f = func() {
			ret.Error = st.authZManager.DeleteRoles(&cmd)
		}
	case api.ApplyRequest_TYPE_REMOVE_PERMISSIONS:
		f = func() {
			ret.Error = st.authZManager.RemovePermissions(&cmd)
		}
	case api.ApplyRequest_TYPE_ADD_ROLES_FOR_USER:
		f = func() {
			ret.Error = st.authZManager.AddRolesForUser(&cmd)
		}
	case api.ApplyRequest_TYPE_REVOKE_ROLES_FOR_USER:
		f = func() {
			ret.Error = st.authZManager.RevokeRolesForUser(&cmd)
		}
	case api.ApplyRequest_TYPE_RESTORE_ROLES_AND_USERS:
		// The payload replaces both stores in full, so checking namespaces row by
		// row would drop rows silently. applyRestoreRolesAndUsers rejects the
		// whole entry instead.
		f = func() {
			ret.Error = applyRestoreRolesAndUsers(&cmd, st.authZManager, st.dynUserManager, st.namespaceManager)
		}

	case api.ApplyRequest_TYPE_UPSERT_USER:
		f = func() {
			ret.Error = st.dynUserManager.CreateUser(&cmd)
		}
	case api.ApplyRequest_TYPE_DELETE_USER:
		f = func() {
			ret.Error = st.dynUserManager.DeleteUser(&cmd)
		}
	case api.ApplyRequest_TYPE_ROTATE_USER_API_KEY:
		f = func() {
			ret.Error = st.dynUserManager.RotateKey(&cmd)
		}
	case api.ApplyRequest_TYPE_SUSPEND_USER:
		f = func() {
			ret.Error = st.dynUserManager.SuspendUser(&cmd)
		}
	case api.ApplyRequest_TYPE_ACTIVATE_USER:
		f = func() {
			ret.Error = st.dynUserManager.ActivateUser(&cmd)
		}
	case api.ApplyRequest_TYPE_CREATE_USER_WITH_KEY:
		f = func() {
			ret.Error = st.dynUserManager.CreateUserWithKeyRequest(&cmd)
		}
	case api.ApplyRequest_TYPE_UPDATE_USER:
		f = func() {
			ret.Error = st.dynUserManager.UpdateUser(&cmd)
		}

	case api.ApplyRequest_TYPE_ADD_NAMESPACE:
		f = func() {
			ret.Error = st.namespaceManager.Add(&cmd)
		}
	case api.ApplyRequest_TYPE_UPDATE_NAMESPACE:
		f = func() {
			ret.Error = st.namespaceManager.Update(&cmd)
		}
	case api.ApplyRequest_TYPE_CHANGE_NAMESPACE_STATE:
		f = func() {
			ret.Error = st.namespaceManager.ChangeState(&cmd)
		}
	case api.ApplyRequest_TYPE_REMOVE_NAMESPACE_ENTITY:
		f = func() {
			ret.Error = st.namespaceManager.RemoveEntity(&cmd)
		}
	case api.ApplyRequest_TYPE_DELETE_USERS_IN_NAMESPACE:
		f = func() {
			ret.Error = st.dynUserManager.DeleteUsersInNamespace(&cmd)
		}

	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE:
		f = func() {
			// The propose check can race a suspend appended ahead of this entry,
			// and only Apply sees which of the two came first in the log.
			if ret.Error = st.admitReplicaMovement(&cmd); ret.Error != nil {
				return
			}
			ret.Error = st.replicationManager.Replicate(l.Index, &cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_REGISTER_ERROR:
		f = func() {
			ret.Error = st.replicationManager.RegisterError(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_UPDATE_STATE:
		f = func() {
			ret.Error = st.replicationManager.UpdateReplicateOpState(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_NODE_REACHED_STATE:
		f = func() {
			ret.Error = st.replicationManager.NodeReachedState(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_CANCEL:
		f = func() {
			ret.Error = st.replicationManager.CancelReplication(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_DELETE:
		f = func() {
			ret.Error = st.replicationManager.DeleteReplication(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_DELETE_ALL:
		f = func() {
			ret.Error = st.replicationManager.DeleteAllReplications(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_REMOVE:
		f = func() {
			ret.Error = st.replicationManager.RemoveReplicaOp(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_CANCELLATION_COMPLETE:
		f = func() {
			ret.Error = st.replicationManager.ReplicationCancellationComplete(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_DELETE_BY_COLLECTION:
		f = func() {
			ret.Error = st.replicationManager.DeleteReplicationsByCollection(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_DELETE_BY_TENANTS:
		f = func() {
			ret.Error = st.replicationManager.DeleteReplicationsByTenants(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REGISTER_SCHEMA_VERSION:
		f = func() {
			ret.Error = st.replicationManager.StoreSchemaVersion(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_ADD_REPLICA_TO_SHARD:
		f = func() {
			ret.Error = st.schemaManager.ReplicationAddReplicaToShard(&cmd, schemaOnly)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_FORCE_DELETE_ALL:
		f = func() {
			ret.Error = st.replicationManager.ForceDeleteAll(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_FORCE_DELETE_BY_COLLECTION:
		f = func() {
			ret.Error = st.replicationManager.ForceDeleteByCollection(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_FORCE_DELETE_BY_COLLECTION_AND_SHARD:
		f = func() {
			ret.Error = st.replicationManager.ForceDeleteByCollectionAndShard(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_FORCE_DELETE_BY_TARGET_NODE:
		f = func() {
			ret.Error = st.replicationManager.ForceDeleteByTargetNode(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_FORCE_DELETE_BY_UUID:
		f = func() {
			ret.Error = st.replicationManager.ForceDeleteByUuid(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REPLICATE_FORCE_DELETE_BY_IDS:
		f = func() {
			ret.Error = st.replicationManager.ForceDeleteByIds(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REBALANCE_CREATE_PLAN:
		f = func() {
			ret.Error = st.replicationManager.CreateRebalancePlan(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REBALANCE_COMPLETE_PLANNING:
		f = func() {
			ret.Error = st.replicationManager.CompleteRebalancePlanning(l.Term, &cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REBALANCE_STOP:
		f = func() {
			ret.Error = st.replicationManager.StopRebalancePlan(&cmd)
		}
	case api.ApplyRequest_TYPE_REPLICATION_REBALANCE_DELETE:
		f = func() {
			ret.Error = st.replicationManager.DeleteRebalancePlan(&cmd)
		}

	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_ADD:
		f = func() {
			ret.Error = st.distributedTasksManager.AddTask(&cmd, l.Index)
		}
	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_CANCEL:
		f = func() {
			ret.Error = st.distributedTasksManager.CancelTask(&cmd)
		}
	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_CLEAN_UP:
		f = func() {
			ret.Error = st.distributedTasksManager.CleanUpTask(&cmd)
		}
	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_RECORD_UNIT_COMPLETED:
		f = func() {
			ret.Error = st.distributedTasksManager.RecordUnitCompletion(&cmd)
		}
	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_UPDATE_UNIT_PROGRESS:
		f = func() {
			ret.Error = st.distributedTasksManager.UpdateUnitProgress(&cmd)
		}
	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_MARK_FINALIZED:
		f = func() {
			ret.Error = st.distributedTasksManager.MarkTaskFinalized(&cmd)
		}
	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_MARK_FAILED:
		f = func() {
			ret.Error = st.distributedTasksManager.MarkTaskFailed(&cmd)
		}
	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_RECORD_POST_COMPLETION_ACK:
		f = func() {
			ret.Error = st.distributedTasksManager.RecordPostCompletionAck(&cmd)
		}
	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_RECORD_PREPARATION_COMPLETE_ACK:
		f = func() {
			ret.Error = st.distributedTasksManager.RecordPreparationCompleteAck(&cmd)
		}
	case api.ApplyRequest_TYPE_CLUSTER_ID_SET:
		f = func() {
			ret.Error = st.applyClusterIDSet(&cmd)
		}
	case api.ApplyRequest_TYPE_DISTRIBUTED_TASK_FORCE_TERMINATE:
		f = func() {
			ret.Error = st.distributedTasksManager.ForceTerminateTask(&cmd)
		}

	default:
		// A command introduced by a newer app version. Log and no-op rather than
		// panic: a crash would wedge the FSM on every unknown entry during a
		// rolling upgrade. The applied index still advances, so the node stays
		// consistent and skips the command's effect until it upgrades.
		const msg = "consider upgrading to newer version"
		st.log.WithFields(logrus.Fields{
			"type":  cmd.Type,
			"class": cmd.Class,
			"more":  msg,
		}).Error("unknown command")
	}

	// Wrap the function in a go routine to ensure panic recovery. This is necessary as this function is run in an
	// unwrapped goroutine in the raft library
	wg := sync.WaitGroup{}
	wg.Add(1)
	g := func() {
		defer wg.Done()
		f()
	}
	enterrors.GoWrapper(g, st.log)
	wg.Wait()

	return ret
}

// applyClusterIDSet applies a TYPE_CLUSTER_ID_SET log entry, set-once.
func (st *Store) applyClusterIDSet(cmd *api.ApplyRequest) error {
	req := &api.SetClusterIDRequest{}
	if err := proto.Unmarshal(cmd.SubCommand, req); err != nil {
		return fmt.Errorf("unmarshal cluster-id set command: %w", err)
	}
	if req.ClusterId == "" {
		return fmt.Errorf("empty cluster_id in cluster-id set command")
	}
	st.setClusterID(req.ClusterId)
	return nil
}
