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

package schema

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	gproto "google.golang.org/protobuf/proto"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	command "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	entSchema "github.com/weaviate/weaviate/entities/schema"
	usecasesNamespaces "github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

var (
	ErrBadRequest = errors.New("bad request")
	errDB         = errors.New("updating db")
	ErrSchema     = errors.New("updating schema")

	errHomeNodesNotApplied = fmt.Errorf("%w: the node that received this request has not yet applied the namespace's current home nodes", ErrBadRequest)
)

type replicationFSM interface {
	HasActiveReplicationForShard(collection, shard string) bool
	HasActiveReplicationForCollection(collection string) bool
	DeleteReplicationsByCollection(collection string) error
	DeleteReplicationsByTenants(collection string, tenants []string) error
	SetUnCancellable(id uint64) error
}

// MutationGuard is consulted at RAFT-apply time for cross-FSM conflicts
// before a destructive schema mutation merges. Prevents bucket↔schema
// inversion when a schema mutation lands mid-reindex (DELETE searchable,
// UPDATE tokenization, DELETE class, DELETE/UPDATE tenants). See
// weaviate/0-weaviate-issues#218.
//
// FSM-determinism: implementations MUST be pure functions of their
// arguments + RAFT-replicated FSM state.
type MutationGuard interface {
	CheckPropertyUpdate(className, propertyName string) error

	// CheckMigrationPropertyUpdate gates a migration's flip: admitted only while its run is SWAPPING.
	CheckMigrationPropertyUpdate(className, propertyName string, run command.MigrationRun) error

	// CheckClassMutation gates class-wide destructive ops (DeleteClass).
	// Stricter than CheckPropertyUpdate: any in-flight reindex on the
	// class blocks the mutation.
	CheckClassMutation(className string) error

	// CheckTenantMutation gates tenant transitions that make shards
	// locally unavailable. Transitions toward available are not a
	// conflict — callers must filter via
	// [tenantsTransitioningAwayFromActive] before invoking.
	CheckTenantMutation(className string, tenants []string) error

	// CheckVectorConfigRemoval gates removal of dropped ("none") VectorConfig
	// entries: only the completing cleanup task's in-flight (SWAPPING)
	// finalize vouches, and only when it covers every shard in shards —
	// the collection's shard set from the FSM state being applied (the
	// coverage baseline; FINISHED records never vouch). Returns non-nil to
	// reject.
	CheckVectorConfigRemoval(className string, removedVectors, shards []string) error

	// CheckVectorConfigRemovalAtPropose is the same gate asked on the leader
	// before the update is appended. It may refuse what the apply accepts.
	CheckVectorConfigRemovalAtPropose(className string, removedVectors, shards []string) error
}

// Narrow slice of *cluster/distributedtask.Manager so schema doesn't
// depend on the full Manager surface and tests can stub it. nil-safe.
type distributedTaskCascadeDeleter interface {
	DeleteTasksForCollection(collection string) []distributedtask.TaskDescriptor
	PurgeTasksForCollectionTargetVectors(collection string, targets []string) ([]distributedtask.TaskDescriptor, error)
	ForgetGroupsForCollection(collection string, groups []string)
}

type SchemaManager struct {
	schema                 *schema
	db                     Indexer
	parser                 Parser
	log                    *logrus.Logger
	replicationFSM         replicationFSM
	mutationGuard          MutationGuard
	distributedTaskManager distributedTaskCascadeDeleter
	namespaces             usecasesNamespaces.Exister
	// tenantLimit resolves the per-collection tenant cap (negative = unlimited;
	// nil = unenforced); read pre-commit, never in the FSM apply path.
	tenantLimit func() int
	// tenantLimitErrTemplate resolves the cap-exceeded message (empty = default).
	tenantLimitErrTemplate func() string
	// collectionLimit returns the per-namespace collection cap. Negative means
	// unlimited; nil means no cap. It is read before commit, never in FSM apply.
	collectionLimit func() int
	// collectionLimitErrTemplate resolves the cap-exceeded message (empty = default).
	collectionLimitErrTemplate func() string
	// shouldLogSlowApply controls whether slow RAFT apply diagnostics are
	// emitted.
	shouldLogSlowApply func() bool
	// minimumFactor is REPLICATION_MINIMUM_FACTOR, which bounds the lower factor
	// a factor refusal suggests.
	minimumFactor int64

	// metadataOnly nodes never reload, so a record would never be drained.
	metadataOnly bool

	orphansMu sync.Mutex
	// orphanedClasses maps classes dropped while the store went untouched to
	// whether they held frozen tenants.
	orphanedClasses map[string]bool
	// orphanedTenants maps classes to their tenants dropped while the store went
	// untouched.
	orphanedTenants map[string]map[string]struct{}
	// deferredClasses and deferredTenants hold the orphans a lagging load kept,
	// until DropDeferredOrphans.
	deferredClasses map[string]bool
	deferredTenants map[string]map[string]struct{}
}

// NewSchemaManager returns a SchemaManager. AddTenants and UpdateTenants read
// namespaces at apply, so namespaces must return each namespace as of the entry
// being applied.
func NewSchemaManager(nodeId string, db Indexer, parser Parser, namespaces usecasesNamespaces.Exister, reg prometheus.Registerer, log *logrus.Logger) *SchemaManager {
	return &SchemaManager{
		schema:     NewSchema(nodeId, reg),
		db:         db,
		parser:     parser,
		namespaces: namespaces,
		log:        log,
	}
}

// SetMutationGuard installs the [MutationGuard] consulted by
// [SchemaManager.UpdateProperty] before merging a property update.
// Pass nil to remove the guard. Safe to call once at startup after
// both this manager and the guard's backing FSM exist (today: the
// distributed-task FSM Manager, wired in cluster/store.go's NewFSM).
//
// Subsequent calls overwrite the previous registration. The setter
// itself is not synchronized — it must run during single-threaded
// FSM bootstrap, before any apply path can read the field.
func (s *SchemaManager) SetMutationGuard(g MutationGuard) {
	s.mutationGuard = g
}

// tenantsTransitioningAwayFromActive returns the names of tenants in
// the UpdateTenants payload that would transition AWAY from
// locally-available state (INACTIVE / OFFLOADED / FROZEN /
// transitional aliases). Returns an empty slice if every tenant is
// transitioning to a locally-available state (ACTIVE / HOT /
// ONLOADING / UNFREEZING) — in that case no MutationGuard check
// fires, matching the "transitions toward available are safe"
// semantics.
//
// Used by [SchemaManager.UpdateTenants] to narrow the guard
// invocation to tenants whose data would actually become locally
// unavailable mid-reindex (the only case where the bucket↔schema
// inversion family of bugs is reachable).
func tenantsTransitioningAwayFromActive(tenants []*command.Tenant) []string {
	if len(tenants) == 0 {
		return nil
	}
	var affected []string
	for _, t := range tenants {
		switch t.GetStatus() {
		case models.TenantActivityStatusINACTIVE,
			models.TenantActivityStatusOFFLOADED,
			models.TenantActivityStatusOFFLOADING,
			models.TenantActivityStatusFROZEN,
			models.TenantActivityStatusFREEZING,
			models.TenantActivityStatusCOLD:
			affected = append(affected, t.GetName())
		}
	}
	return affected
}

// SetTenantLimit installs the tenant-cap resolvers used by PreApplyFilter
// (negative = unlimited; nil = unenforced). Call once during FSM bootstrap.
func (s *SchemaManager) SetTenantLimit(limit func() int, errTemplate func() string) {
	s.tenantLimit = limit
	s.tenantLimitErrTemplate = errTemplate
}

// SetShouldLogSlowApply installs the gate for slow RAFT apply diagnostics.
func (s *SchemaManager) SetShouldLogSlowApply(fn func() bool) {
	s.shouldLogSlowApply = fn
}

// TenantLimitEnforced reports whether a tenant cap is in effect; callers skip
// the AddTenants serialization when it is not.
func (s *SchemaManager) TenantLimitEnforced() bool {
	return s.tenantLimit != nil && s.tenantLimit() >= 0
}

// DeleteClassFromDB is the store half of a DELETE_CLASS.
func (s *SchemaManager) DeleteClassFromDB(class string, hasFrozen bool) error {
	if s.replicationFSM == nil {
		return fmt.Errorf("replication deleter is not set, this should never happen")
	} else if err := s.replicationFSM.DeleteReplicationsByCollection(class); err != nil {
		// Logged, not returned: a stuck replication op must not block the
		// delete.
		s.log.WithField("class", class).Errorf("could not delete replication operations for deleted class: %v", err)
	}
	return s.db.DeleteClass(class, hasFrozen)
}

// HasFrozenTenants reports whether the class has tenants on cloud storage
func (s *SchemaManager) tenantNames(class string) []string {
	tenants, _ := s.schema.getTenants(class, nil)
	names := make([]string, len(tenants))
	for i, t := range tenants {
		names[i] = t.Name
	}
	return names
}

func (s *SchemaManager) HasFrozenTenants(class string) bool {
	tenants, err := s.schema.getTenants(class, nil)
	if err != nil {
		return false
	}
	for _, t := range tenants {
		if entSchema.TenantIsFrozenOrFreezing(t.ActivityStatus) {
			return true
		}
	}
	return false
}

// SetCollectionLimit installs the collection-cap resolvers used by
// PreApplyFilter (negative = unlimited; nil = unenforced). Call once during FSM
// bootstrap.
func (s *SchemaManager) SetCollectionLimit(limit func() int, errTemplate func() string) {
	s.collectionLimit = limit
	s.collectionLimitErrTemplate = errTemplate
}

// CollectionLimitEnforced reports whether a collection cap is in effect.
// When it is not, Execute skips the per-namespace AddClass lock.
func (s *SchemaManager) CollectionLimitEnforced() bool {
	return s.collectionLimit != nil && s.collectionLimit() >= 0
}

func (s *SchemaManager) NewSchemaReader() SchemaReader {
	return NewSchemaReader(
		s.schema,
		// Pass a versioned reader that will ignore all version and always return valid, we want to read the latest
		// state and not have to wait on a version
		VersionedSchemaReader{
			schema:        s.schema,
			WaitForUpdate: func(context.Context, uint64) error { return nil },
		},
	)
}

func (s *SchemaManager) NewSchemaReaderWithWaitFunc(f func(context.Context, uint64) error) SchemaReader {
	return NewSchemaReader(
		s.schema,
		VersionedSchemaReader{
			schema:        s.schema,
			WaitForUpdate: f,
		},
	)
}

func (s *SchemaManager) SetIndexer(idx Indexer) {
	s.db = idx
}

// SetMetadataOnly marks a node that stores no class data.
func (s *SchemaManager) SetMetadataOnly(v bool) {
	s.metadataOnly = v
}

// SetMinimumFactor installs REPLICATION_MINIMUM_FACTOR. Call once during FSM
// bootstrap.
func (s *SchemaManager) SetMinimumFactor(factor int) {
	s.minimumFactor = int64(factor)
}

func (s *SchemaManager) SetReplicationFSM(fsm replicationFSM) {
	s.replicationFSM = fsm
}

func (s *SchemaManager) classNamespace(class string) (command.Namespace, bool) {
	name := namespacing.NamespaceFromQualified(class)
	if name == "" {
		return command.Namespace{}, false
	}
	return s.namespaces.GetNamespace(name)
}

// Wires the cascade-delete used by [SchemaManager.DeleteClass]. nil-safe;
// the cascade is a no-op when unset (bootstrap / partial-harness tests).
func (s *SchemaManager) SetDistributedTaskManager(m distributedTaskCascadeDeleter) {
	s.distributedTaskManager = m
}

func (s *SchemaManager) SchemaSnapshot() ([]byte, error) {
	var buf bytes.Buffer

	err := json.NewEncoder(&buf).Encode(s.schema.MetaClasses())
	return buf.Bytes(), err
}

func (s *SchemaManager) AliasSnapshot() ([]byte, error) {
	var buf bytes.Buffer

	// Raft runs Persist concurrently with Apply, so the alias map must be
	// copied under the schema read lock.
	err := json.NewEncoder(&buf).Encode(s.schema.cloneAliases())
	return buf.Bytes(), err
}

// Restore installs a snapshot's schema. Nothing replays the DELETE_CLASS that
// dropped a class the snapshot no longer names, so this diff is the store's
// only signal.
func (s *SchemaManager) Restore(data []byte, parser Parser) error {
	dropped, err := s.schema.Restore(data, parser)
	if err != nil {
		return err
	}
	s.recordOrphans(dropped)
	return nil
}

// recordOrphanedTenants marks tenants dropped from class's schema whose data
// the store still holds: re-adding one on this node would bring it back.
func (s *SchemaManager) recordOrphanedTenants(class string, tenants []string) {
	if s.metadataOnly || len(tenants) == 0 {
		return
	}
	s.orphansMu.Lock()
	defer s.orphansMu.Unlock()
	if s.orphanedTenants == nil {
		s.orphanedTenants = map[string]map[string]struct{}{}
	}
	byName := s.orphanedTenants[class]
	if byName == nil {
		byName = map[string]struct{}{}
		s.orphanedTenants[class] = byName
	}
	for _, name := range tenants {
		byName[name] = struct{}{}
	}
}

// dropOrphanedTenants removes the recorded tenants' data, skipping any the
// schema names again, as dropOrphanedClasses does.
func (s *SchemaManager) dropOrphanedTenants() {
	s.orphansMu.Lock()
	orphans := s.orphanedTenants
	s.orphanedTenants = nil
	s.orphansMu.Unlock()

	for class, byName := range orphans {
		present, err := s.schema.getTenants(class, slices.Collect(maps.Keys(byName)))
		if err != nil {
			continue // the class is gone, and dropOrphanedClasses took its data
		}
		for _, t := range present {
			delete(byName, t.Name)
		}
		if len(byName) == 0 {
			continue
		}
		names := slices.Collect(maps.Keys(byName))
		if err := s.db.DropOrphanedTenants(types.WithinApply(context.Background()), class, names); err != nil {
			s.log.WithField("action", "drop_orphaned_tenants").WithField("class", class).
				Errorf("drop orphaned tenants: %v", err)
			s.recordOrphanedTenants(class, names)
		}
	}
}

// recordOrphans marks the classes and tenants a restore dropped.
func (s *SchemaManager) recordOrphans(dropped restoreDrops) {
	for class, hasFrozen := range dropped.classes {
		s.recordOrphan(class, hasFrozen)
	}
	for class, tenants := range dropped.tenants {
		s.recordOrphanedTenants(class, tenants)
	}
}

func (s *SchemaManager) recordOrphan(class string, hasFrozen bool) {
	if s.metadataOnly {
		return
	}
	s.orphansMu.Lock()
	defer s.orphansMu.Unlock()
	if s.orphanedClasses == nil {
		s.orphanedClasses = map[string]bool{}
	}
	// OR, never overwrite: deleted frozen, re-added, deleted hot still leaves
	// the first incarnation's cloud data.
	s.orphanedClasses[class] = s.orphanedClasses[class] || hasFrozen
}

// dropOrphanedClasses removes the recorded classes' data, skipping any the
// schema names again: catching up over [DELETE_CLASS C, ADD_CLASS C] records C
// on the way past, and dropping it here would destroy what the re-add created.
// Case-insensitive: "FooBar" and "Foobar" share one index directory.
func (s *SchemaManager) dropOrphanedClasses() {
	s.orphansMu.Lock()
	orphans := s.orphanedClasses
	s.orphanedClasses = nil
	s.orphansMu.Unlock()

	present := s.schema.classNames()
	presentFolded := make(map[string]struct{}, len(present))
	for name := range present {
		presentFolded[strings.ToLower(name)] = struct{}{}
	}
	for class, hasFrozen := range orphans {
		if _, revived := presentFolded[strings.ToLower(class)]; revived {
			continue
		}
		// DropOrphanedClass, not DeleteClass: no index is loaded to delete.
		if err := s.db.DropOrphanedClass(types.WithinApply(context.Background()), class, hasFrozen); err != nil {
			s.log.WithFields(logrus.Fields{
				"action": "drop_orphaned_class",
				"class":  class,
			}).Error(err)
			// Put it back; nothing else would name this data again.
			s.recordOrphan(class, hasFrozen)
		}
	}
}

func (s *SchemaManager) RestoreAliases(data []byte) error {
	return s.schema.RestoreAlias(data)
}

// RestoreLegacy is Restore for the old snapshot format, and drops classes the
// same way.
func (s *SchemaManager) RestoreLegacy(data []byte, parser Parser) error {
	dropped, err := s.schema.RestoreLegacy(data, parser)
	if err != nil {
		return err
	}
	s.recordOrphans(dropped)
	return nil
}

func (s *SchemaManager) PreApplyFilter(req *command.ApplyRequest) error {
	// Discard restoring a class if it, or a similar name, already exists.
	// ClassEqual mirrors the ADD_CLASS branch below: index directories are
	// lowercased on disk, so a variable case restore would land its data in
	// the existing class's directory even though the exact name check passes.
	if req.Type == command.ApplyRequest_TYPE_RESTORE_CLASS {
		if other, isAlias := s.schema.ClassEqual(req.Class); other != "" {
			item := "class"
			if isAlias {
				item = "alias"
			}
			s.log.WithField("class", req.Class).Infof("restore discarded: %s %q already exists", item, other)
			if other == req.Class {
				return fmt.Errorf("%s name %s already exists", item, req.Class)
			}
			return fmt.Errorf("%w: found similar %s %q", ErrClassExists, item, other)
		}
	}

	// Discard adding class if the name already exists or a similar one exists
	if req.Type == command.ApplyRequest_TYPE_ADD_CLASS {
		other, isAlias := s.schema.ClassEqual(req.Class)
		item := "class"
		if isAlias {
			item = "alias"
		}

		if other == req.Class {
			return fmt.Errorf("%s name %s already exists", item, req.Class)
		} else if other != "" {
			return fmt.Errorf("%w: found similar %s %q", ErrClassExists, item, other)
		}

		// Per-namespace collection cap, checked before commit. store.Execute
		// runs one AddClass per namespace at a time, so this count cannot go
		// stale before the apply adds to it. An unqualified class counts
		// against the global total. RESTORE_CLASS is not capped.
		if s.collectionLimit != nil {
			if maxCollections := s.collectionLimit(); maxCollections >= 0 &&
				s.schema.CollectionsCount(namespacing.NamespaceFromQualified(req.Class)) >= maxCollections {
				tmpl := ""
				if s.collectionLimitErrTemplate != nil {
					tmpl = s.collectionLimitErrTemplate()
				}
				return usagelimits.NewLimitExceededError(tmpl, usagelimits.LimitCollections, int64(maxCollections))
			}
		}
	}

	if req.Type == command.ApplyRequest_TYPE_UPDATE_CLASS {
		if err := s.admitDroppedVectorConfigRemoval(req); err != nil {
			return err
		}
	}

	// Names differing only in letter case would merge into one schema property
	// while the migrator builds buckets under the new exact name. Exact matches
	// stay allowed: they are upserts. store.Execute serializes AddProperty per
	// class, so the properties read here include every earlier add.
	if req.Type == command.ApplyRequest_TYPE_ADD_PROPERTY {
		apr := &command.AddPropertyRequest{}
		if err := json.Unmarshal(req.SubCommand, apr); err != nil {
			return fmt.Errorf("%w: %w", ErrBadRequest, err)
		}
		if err := s.rejectCaseVariantProperties(req.Class, apr.Properties); err != nil {
			return err
		}
	}

	// Older nodes apply a delete that names no tenant as a delete of every
	// tenant, so it must never be committed.
	if req.Type == command.ApplyRequest_TYPE_DELETE_TENANT {
		dtr := &command.DeleteTenantsRequest{}
		if err := gproto.Unmarshal(req.SubCommand, dtr); err != nil {
			return fmt.Errorf("%w: %w", ErrBadRequest, err)
		}
		if len(dtr.Tenants) == 0 {
			return fmt.Errorf("%w: no tenant names given", ErrBadRequest)
		}
	}

	// Per-collection tenant cap, enforced pre-commit. store.Execute serializes
	// AddTenants per class so this count read can't race the apply increment.
	if req.Type == command.ApplyRequest_TYPE_ADD_TENANT && s.tenantLimit != nil {
		if maxTenants := s.tenantLimit(); maxTenants >= 0 {
			atr := &command.AddTenantsRequest{}
			if err := gproto.Unmarshal(req.SubCommand, atr); err != nil {
				return fmt.Errorf("%w: %w", ErrBadRequest, err)
			}
			if current, additions, ok := s.schema.tenantCapUsage(req.Class, tenantNames(atr.Tenants)); ok &&
				current+additions > maxTenants {
				tmpl := ""
				if s.tenantLimitErrTemplate != nil {
					tmpl = s.tenantLimitErrTemplate()
				}
				return usagelimits.NewLimitExceededError(tmpl, usagelimits.LimitTenants, int64(maxTenants))
			}
		}
	}

	switch req.Type {
	case command.ApplyRequest_TYPE_ADD_CLASS, command.ApplyRequest_TYPE_RESTORE_CLASS, command.ApplyRequest_TYPE_UPDATE_CLASS:
		return s.checkClassAgainstHomeNodes(req)
	case command.ApplyRequest_TYPE_UPDATE_NAMESPACE:
		return s.checkHomeNodesAgainstClassFactors(req)
	default:
		return nil
	}
}

// WriteTenantNodes runs on the leader before a namespaced tenant add or update
// is encoded, and replaces its ClusterNodes with every home node that is a
// storage candidate, in storage-candidate order. Writing every home node lets
// GetPartitions spread one add's tenants over all of them. It refuses an add or
// unfreeze that finds none, and gives any other update that finds none
// HomeNodes[:factor]. An add or unfreeze whose pick is shorter than factor is
// appended, and GetPartitions refuses it at apply.
func (s *SchemaManager) WriteTenantNodes(req *command.ApplyRequest, storageCandidates func() []string) error {
	if req.Type != command.ApplyRequest_TYPE_ADD_TENANT && req.Type != command.ApplyRequest_TYPE_UPDATE_TENANT {
		return nil
	}
	ns, ok := s.classNamespace(req.Class)
	if !ok {
		return nil
	}
	info := s.schema.ClassInfo(req.Class)
	if !info.Exists {
		return fmt.Errorf("%w: %s: %w", ErrSchema, req.Type, ErrClassNotFound)
	}
	candidates := storageCandidates()
	nodes := ns.PlacementNodes(candidates)

	if req.Type == command.ApplyRequest_TYPE_ADD_TENANT {
		atr := &command.AddTenantsRequest{}
		if err := gproto.Unmarshal(req.SubCommand, atr); err != nil {
			return fmt.Errorf("%w: %w", ErrBadRequest, err)
		}
		if len(nodes) == 0 {
			return s.noHomeNodeCandidates(ns, candidates)
		}
		atr.ClusterNodes = nodes
		return setSubCommand(req, atr)
	}

	utr := &command.UpdateTenantsRequest{}
	if err := gproto.Unmarshal(req.SubCommand, utr); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if len(nodes) == 0 {
		if s.unfreezes(req.Class, utr) {
			return s.noHomeNodeCandidates(ns, candidates)
		}
		nodes = ns.HomeNodes[:min(info.ReplicationFactor, len(ns.HomeNodes))]
	}
	utr.ClusterNodes = nodes
	return setSubCommand(req, utr)
}

// unfreezes reports whether utr gives a tenant the schema holds FROZEN or
// FREEZING a status other than FROZEN, so metaClass.UpdateTenants places it on
// utr's nodes. A FREEZING tenant counts, as it can be FROZEN when utr applies.
func (s *SchemaManager) unfreezes(class string, utr *command.UpdateTenantsRequest) bool {
	names := make([]string, 0, len(utr.Tenants))
	for _, t := range utr.Tenants {
		if t != nil && t.Status != models.TenantActivityStatusFROZEN {
			names = append(names, t.Name)
		}
	}
	held, _ := s.schema.TenantsShardsStatus(class, names...)
	for _, status := range held {
		if entSchema.TenantIsFrozenOrFreezing(status) {
			return true
		}
	}
	return false
}

// noHomeNodeCandidates names no node in its error, as Handler.namespaceCandidates
// does, because a namespaced caller cannot list the cluster's nodes.
func (s *SchemaManager) noHomeNodeCandidates(ns command.Namespace, candidates []string) error {
	err := fmt.Errorf("none of the %d home node(s) of namespace %q are storage candidates on the leader; "+
		"retry once they rejoin, or have an administrator replace them in the namespace's home_nodes",
		len(ns.HomeNodes), ns.Name)
	s.log.WithField("namespace", ns.Name).WithField("home_nodes", ns.MissingHomeNodes(candidates)).
		Warnf("refusing tenant placement: %v", err)
	return err
}

func setSubCommand(req *command.ApplyRequest, sub gproto.Message) error {
	raw, err := gproto.Marshal(sub)
	if err != nil {
		return fmt.Errorf("marshal %s subcommand: %w", req.Type, err)
	}
	req.SubCommand = raw
	return nil
}

// checkClassAgainstHomeNodes refuses a namespaced class create, restore or factor
// raise above the HomeNodes count, and a create placed outside HomeNodes. The
// receiving node checks no restore and reads its own copy of the namespace,
// which can lag. Store.Execute holds homeNodesLocks until the apply returns.
func (s *SchemaManager) checkClassAgainstHomeNodes(req *command.ApplyRequest) error {
	ns, ok := s.classNamespace(req.Class)
	if !ok {
		return nil
	}
	var (
		class *models.Class
		// A restore keeps the shards where the backup had them.
		created *sharding.State
	)
	if req.Type == command.ApplyRequest_TYPE_UPDATE_CLASS {
		sub := command.UpdateClassRequest{}
		if err := json.Unmarshal(req.SubCommand, &sub); err != nil {
			return fmt.Errorf("%w: %w", ErrBadRequest, err)
		}
		class = sub.Class
	} else {
		sub := command.AddClassRequest{}
		if err := json.Unmarshal(req.SubCommand, &sub); err != nil {
			return fmt.Errorf("%w: %w", ErrBadRequest, err)
		}
		class = sub.Class
		if req.Type == command.ApplyRequest_TYPE_ADD_CLASS {
			created = sub.State
		}
	}
	factor := replicationFactor(class)
	// Only a raise is checked, so a class already above the HomeNodes count can
	// still be lowered or changed otherwise.
	if req.Type == command.ApplyRequest_TYPE_UPDATE_CLASS && factor <= int64(s.schema.ClassInfo(req.Class).ReplicationFactor) {
		return nil
	}
	if err := ns.CheckReplicationFactor(factor, s.minimumFactor); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	return checkShardsOnHomeNodes(ns, created)
}

// checkShardsOnHomeNodes refuses state where a shard has a replica on a node
// not in ns.HomeNodes. It checks membership only, so a create placed by a node
// that lags a reorder of HomeNodes is admitted.
func checkShardsOnHomeNodes(ns command.Namespace, state *sharding.State) error {
	if state == nil {
		return nil
	}
	for _, shard := range state.Physical {
		for _, node := range shard.BelongsToNodes {
			if !slices.Contains(ns.HomeNodes, node) {
				return errHomeNodesNotApplied
			}
		}
	}
	return nil
}

// replicationFactor returns the factor class sets, or 0 where it sets none.
func replicationFactor(class *models.Class) int64 {
	if class == nil || class.ReplicationConfig == nil {
		return 0
	}
	return class.ReplicationConfig.Factor
}

func (s *SchemaManager) checkHomeNodesAgainstClassFactors(req *command.ApplyRequest) error {
	sub := command.UpdateNamespaceRequest{}
	if err := json.Unmarshal(req.SubCommand, &sub); err != nil {
		return fmt.Errorf("%w: %w", usecasesNamespaces.ErrBadRequest, err)
	}
	factors := s.schema.ClassFactorsInNamespace(sub.Namespace.Name)
	if err := sub.Namespace.CheckClassFactors(factors); err != nil {
		return fmt.Errorf("%w: %w", usecasesNamespaces.ErrBadRequest, err)
	}
	return nil
}

func (s *SchemaManager) rejectCaseVariantProperties(class string, props []*models.Property) error {
	var existing []string
	if err := s.schema.Read(class, false, func(c *models.Class, _ *sharding.State) error {
		existing = make([]string, len(c.Properties))
		for i, p := range c.Properties {
			existing[i] = p.Name
		}
		return nil
	}); err != nil {
		// Store.Execute runs a barrier before this filter when the class is missing,
		// so a class still missing here does not exist; the apply reports it.
		return nil
	}

	incoming := make([]string, 0, len(props))
	for _, p := range props {
		if p != nil {
			incoming = append(incoming, p.Name)
		}
	}
	if err := entSchema.CaseVariantConflict(class, existing, incoming); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	return nil
}

func (s *SchemaManager) Load(ctx context.Context, nodeID string) error {
	if err := s.db.Open(ctx); err != nil {
		return err
	}
	return nil
}

type laggingSchemaKey struct{}

// WithLaggingSchema marks a reload whose schema may be older than the node's
// data, so names it lacks may still hold live data.
func WithLaggingSchema(ctx context.Context) context.Context {
	return context.WithValue(ctx, laggingSchemaKey{}, true)
}

func IsLaggingSchema(ctx context.Context) bool {
	v, _ := ctx.Value(laggingSchemaKey{}).(bool)
	return v
}

// deferOrphans sets the recorded orphans aside: a later load on a schema as old
// keeps them too.
func (s *SchemaManager) deferOrphans() {
	s.orphansMu.Lock()
	defer s.orphansMu.Unlock()
	s.deferredClasses = mergeOrphanedClasses(s.deferredClasses, s.orphanedClasses)
	s.deferredTenants = mergeOrphanedTenants(s.deferredTenants, s.orphanedTenants)
	s.orphanedClasses, s.orphanedTenants = nil, nil
}

// DropDeferredOrphans removes the files of the orphans lagging loads kept, now
// that the schema names everything the data may hold.
func (s *SchemaManager) DropDeferredOrphans() {
	s.orphansMu.Lock()
	s.orphanedClasses = mergeOrphanedClasses(s.orphanedClasses, s.deferredClasses)
	s.orphanedTenants = mergeOrphanedTenants(s.orphanedTenants, s.deferredTenants)
	s.deferredClasses, s.deferredTenants = nil, nil
	s.orphansMu.Unlock()
	s.dropOrphanedClasses()
	s.dropOrphanedTenants()
}

func mergeOrphanedClasses(into, from map[string]bool) map[string]bool {
	if len(from) == 0 {
		return into
	}
	if into == nil {
		into = make(map[string]bool, len(from))
	}
	for class, hasFrozen := range from {
		into[class] = into[class] || hasFrozen
	}
	return into
}

func mergeOrphanedTenants(into, from map[string]map[string]struct{}) map[string]map[string]struct{} {
	if len(from) == 0 {
		return into
	}
	if into == nil {
		into = make(map[string]map[string]struct{}, len(from))
	}
	for class, byName := range from {
		if into[class] == nil {
			into[class] = make(map[string]struct{}, len(byName))
		}
		maps.Copy(into[class], byName)
	}
	return into
}

func (s *SchemaManager) ReloadDBFromSchema(ctx context.Context) {
	classes := s.schema.MetaClasses()

	cs := make([]command.UpdateClassRequest, len(classes))
	i := 0
	for _, v := range classes {
		// Shards keep the class pointer, and &v.Class would keep v.Sharding alive with it.
		class := v.Class
		migratePropertiesIfNecessary(&class)
		cs[i] = command.UpdateClassRequest{Class: &class, State: &v.Sharding}
		i++
	}
	s.db.TriggerSchemaUpdateCallbacks()
	s.log.Info("reload local db: update schema ...")
	s.db.ReloadLocalDB(types.WithinApply(ctx), cs)

	// ReloadLocalDB only opens classes the schema still names. A schema older
	// than the data may lack a name re-added later: keep its orphans then.
	if IsLaggingSchema(ctx) {
		s.deferOrphans()
	} else {
		s.dropOrphanedClasses()
		s.dropOrphanedTenants()
	}

	names := s.schema.classNames()
	owned := make([]string, 0, len(names))
	for name := range names {
		owned = append(owned, name)
	}
	s.db.WarnUnownedIndexDirs(context.Background(), owned)
}

func (s *SchemaManager) Close(ctx context.Context) (err error) {
	return s.db.Close(ctx)
}

func (s *SchemaManager) AddClass(cmd *command.ApplyRequest, nodeID string, schemaOnly bool, enableSchemaCallback bool) error {
	req := command.AddClassRequest{}
	// dupa
	if err := json.Unmarshal(cmd.SubCommand, &req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if req.State == nil {
		return fmt.Errorf("%w: nil sharding state", ErrBadRequest)
	}
	// Validate xref existence. DataType is pre-qualified on NS clusters.
	for _, prop := range req.Class.Properties {
		if !entSchema.IsRefDataType(prop.DataType) {
			// don't need to validate non-xref data types
			continue
		}
		for _, dt := range prop.DataType {
			if dt == req.Class.Class {
				// self-references are always allowed
				continue
			}
			if s.schema.classExists(dt) {
				// class exists, all good
				continue
			}
			// class does not exist, error out
			return fmt.Errorf("%w: %w", ErrBadRequest, entSchema.ErrRefToNonexistentClass)
		}

	}
	if err := s.parser.ParseClass(req.Class); err != nil {
		return fmt.Errorf("%w: parsing class: %w", ErrBadRequest, err)
	}
	req.State.SetLocalName(nodeID)
	// We need to make a copy of the sharding state to ensure that the state stored in the internal schema has no
	// references to. As we will make modification to it to reflect change in the sharding state (adding/removing
	// tenant) we don't want another goroutine holding a pointer to it and finding issues with concurrent read/writes.
	shardingStateCopy := req.State.DeepCopy()
	return s.apply(
		applyOp{
			op:                   cmd.GetType().String(),
			updateSchema:         func() error { return s.schema.addClass(req.Class, &shardingStateCopy, cmd.Version) },
			updateStore:          func() error { return s.db.AddClass(req) },
			schemaOnly:           schemaOnly,
			enableSchemaCallback: enableSchemaCallback,
		},
	)
}

func (s *SchemaManager) RestoreClass(cmd *command.ApplyRequest, nodeID string, schemaOnly bool, enableSchemaCallback bool) error {
	req := command.AddClassRequest{}
	if err := json.Unmarshal(cmd.SubCommand, &req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if req.State == nil {
		return fmt.Errorf("%w: nil sharding state", ErrBadRequest)
	}
	if err := s.parser.ParseClass(req.Class); err != nil {
		return fmt.Errorf("%w: parsing class: %w", ErrBadRequest, err)
	}
	req.State.SetLocalName(nodeID)

	if err := s.db.RestoreClassDir(cmd.Class); err != nil {
		s.log.WithField("class", cmd.Class).WithError(err).
			Error("restore class directory from backup")
		// continue since we need to add class to the schema anyway
	}

	return s.apply(
		applyOp{
			op:                   cmd.GetType().String(),
			updateSchema:         func() error { return s.schema.addClass(req.Class, req.State, cmd.Version) },
			updateStore:          func() error { return s.db.AddClass(req) },
			schemaOnly:           schemaOnly,
			enableSchemaCallback: enableSchemaCallback,
		},
	)
}

// ReplaceStatesNodeName it update the node name inside sharding states.
// WARNING: this shall be used in one node cluster environments only.
// because it will replace the shard node name if the node name got updated
// only if the replication factor is 1, otherwise it's no-op
func (s *SchemaManager) ReplaceStatesNodeName(new string) {
	s.schema.replaceStatesNodeName(new)
}

// UpdateClass modifies the vectors and inverted indexes associated with a class
// Other class properties are handled by separate functions
func (s *SchemaManager) UpdateClass(cmd *command.ApplyRequest, nodeID string, schemaOnly bool, enableSchemaCallback bool) error {
	req := command.UpdateClassRequest{}
	if err := json.Unmarshal(cmd.SubCommand, &req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if req.State != nil {
		req.State.SetLocalName(nodeID)
	}

	update := func(meta *metaClass) error {
		// Ensure that if non-default values for properties is stored in raft we fix them before processing an update to
		// avoid triggering diff on properties and therefore discarding a legitimate update.
		migratePropertiesIfNecessary(&meta.Class)

		if len(req.FieldsToUpdate) > 0 {
			merged, err := mergeMaskedClass(&meta.Class, req.Class, req.FieldsToUpdate)
			if err != nil {
				return fmt.Errorf("%w: %w", ErrBadRequest, err)
			}
			req.Class = merged
		}

		u, err := s.parser.ParseClassUpdate(&meta.Class, req.Class)
		if err != nil {
			return fmt.Errorf("%w :parse class update: %w", ErrBadRequest, err)
		}

		// A structural vector change can't be reconciled by an in-flight movement's snapshot+CCL.
		if s.replicationFSM != nil && s.replicationFSM.HasActiveReplicationForCollection(meta.Class.Class) {
			if reason := dangerousVectorConfigChange(&meta.Class, u); reason != "" {
				return fmt.Errorf("%w: %w: %s on collection %q; retry after it completes",
					ErrBadRequest, ErrReplicaMovementInProgress, reason, meta.Class.Class)
			}
		}

		initialRF := replicationFactor(&meta.Class)
		updatedRF := replicationFactor(u)

		// validate replication factor increase
		if initialRF < updatedRF {
			for _, physical := range meta.Sharding.Physical {
				if int64(len(physical.BelongsToNodes)) < updatedRF {
					return fmt.Errorf(
						"not enough replicas in shard %q to increase replication factor to %d for class %q",
						physical.Name,
						updatedRF,
						meta.Class.Class,
					)
				}
			}
		}

		// Gate at apply time so the verdict is RAFT-deterministic. The FSM's own
		// sharding state is the coverage baseline: a shard neither in the vouching
		// task's units nor its inherited cleaned-shard set has not been cleaned,
		// and removing the marker would strand its data.
		if s.mutationGuard != nil {
			if removed := removedDroppedVectorConfigs(&meta.Class, u); len(removed) > 0 {
				shards := sortedShardNames(&meta.Sharding)
				if err := s.mutationGuard.CheckVectorConfigRemoval(meta.Class.Class, removed, shards); err != nil {
					return fmt.Errorf("%w: %w", ErrBadRequest, err)
				}
			}
		}

		// A NEWLY introduced drop marker purges the previous drop's task records
		// for the same (collection, target) in this same apply — atomically and
		// RAFT-deterministically. A re-created then re-dropped name therefore
		// starts with a clean record slate: stale records must not exist next to
		// a marker they don't belong to, or coverage inheritance and removal
		// vouching could misattribute them to the new drop. An introduction next
		// to a still-ACTIVE previous task (SWAPPING for a moment after its
		// finalize) is refused instead — deterministic and, normally, promptly
		// retryable; but a node that dies before delivering its post-completion
		// ack holds SWAPPING indefinitely, and then only DeleteClass clears the
		// refusal (finalize waits for every node, CancelTask accepts only
		// STARTED, the TTL pruner skips active tasks).
		//
		// LAST reject path — nothing between here and the meta assignments may
		// fail the apply: purging is a mutation, and this closure edits the live
		// metaClass with no rollback, so a later reject would strand a purge
		// from an update that never applied. (Moving the purge below the
		// assignments is no safer: the refusal above must not fire after the
		// meta was already mutated.)
		if introduced := introducedDroppedVectorConfigs(&meta.Class, u); len(introduced) > 0 {
			if s.distributedTaskManager == nil {
				// Mirrors cascadeDeleteDistributedTasks: a marker introduced
				// with no task manager wired leaves the previous drop's
				// records un-purged — visible, not silent.
				s.log.WithField("class", meta.Class.Class).
					Warnf("drop-vector marker introduced for %v with no distributed task manager wired; previous task records not purged", introduced)
			} else {
				removed, err := s.distributedTaskManager.PurgeTasksForCollectionTargetVectors(meta.Class.Class, introduced)
				if errors.Is(err, distributedtask.ErrTaskStillActiveForTargetVectors) {
					// Operator signal: normally a ms-scale SWAPPING window, but a
					// node that died holding its post-completion ack wedges the
					// task (and this refusal) until DeleteClass — repeated lines
					// here for the same class are that wedge, not retry noise.
					s.log.WithField("class", meta.Class.Class).
						WithField("targets", introduced).
						Warnf("drop-vector marker introduction refused; previous drop still completing: %v", err)
					return fmt.Errorf("%w: a previous drop of %v on %q is still completing; retry: %w",
						ErrBadRequest, introduced, meta.Class.Class, err)
				} else if err != nil {
					// Not the retryable refusal — surface as internal, not 4xx.
					return fmt.Errorf("purge previous drop's task records for %v on %q: %w",
						introduced, meta.Class.Class, err)
				}
				if len(removed) > 0 {
					s.log.WithField("class", meta.Class.Class).
						WithField("targets", introduced).
						WithField("removed_count", len(removed)).
						Info("purged previous drop's task records on new drop-vector marker")
				}
			}
		}

		// Apply updates
		meta.Class.VectorIndexConfig = u.VectorIndexConfig
		meta.Class.InvertedIndexConfig = u.InvertedIndexConfig
		meta.Class.VectorConfig = u.VectorConfig
		if u.ModuleConfig != nil {
			meta.Class.ModuleConfig = u.ModuleConfig
		}
		meta.Class.ReplicationConfig = u.ReplicationConfig
		meta.Class.MultiTenancyConfig = u.MultiTenancyConfig
		meta.Class.ObjectTTLConfig = u.ObjectTTLConfig
		meta.Class.Description = u.Description
		meta.Class.Properties = u.Properties
		meta.ClassVersion = cmd.Version

		if req.State != nil {
			meta.Sharding = *req.State
		}

		// update sharding replication factor
		if u.ReplicationConfig != nil {
			meta.Sharding.ReplicationFactor = updatedRF
		}

		return nil
	}

	return s.apply(
		applyOp{
			op:                   cmd.GetType().String(),
			updateSchema:         func() error { return s.schema.updateClass(req.Class.Class, update) },
			updateStore:          func() error { return s.db.UpdateClass(req) },
			schemaOnly:           schemaOnly,
			enableSchemaCallback: enableSchemaCallback,
		},
	)
}

// introducedDroppedVectorConfigs returns the names of VectorConfig entries that
// are dropped ("none") in next but were live or absent in prev — i.e. markers
// this update introduces.
func introducedDroppedVectorConfigs(prev, next *models.Class) []string {
	var introduced []string
	for name, cfg := range next.VectorConfig {
		if !modelsext.IsVectorIndexDropped(cfg) {
			continue
		}
		if prevCfg, ok := prev.VectorConfig[name]; ok && modelsext.IsVectorIndexDropped(prevCfg) {
			continue
		}
		introduced = append(introduced, name)
	}
	sort.Strings(introduced)
	return introduced
}

// mergeMaskedClass copies through JSON because ParseClassUpdate accepts only raw configs.
func mergeMaskedClass(current, payload *models.Class, fields []string) (*models.Class, error) {
	merged, err := modelsext.DeepCopyClass(current)
	if err != nil {
		return nil, fmt.Errorf("copy class %q: %w", current.Class, err)
	}
	for _, field := range fields {
		if field != command.ClassFieldUsingBlockMaxWAND {
			return nil, fmt.Errorf("unknown class field %q", field)
		}
		if payload.InvertedIndexConfig == nil || merged.InvertedIndexConfig == nil {
			return nil, fmt.Errorf("class field %q: no inverted index config", field)
		}
		merged.InvertedIndexConfig.UsingBlockMaxWAND = payload.InvertedIndexConfig.UsingBlockMaxWAND
	}
	return merged, nil
}

// removedDroppedVectorConfigs returns the names of dropped ("none") VectorConfig
// entries in prev that are absent from next. Only "none" entries: removing a live
// entry is already rejected by the parser.
func removedDroppedVectorConfigs(prev, next *models.Class) []string {
	var removed []string
	for name, cfg := range prev.VectorConfig {
		if !modelsext.IsVectorIndexDropped(cfg) {
			continue
		}
		if _, ok := next.VectorConfig[name]; !ok {
			removed = append(removed, name)
		}
	}
	return removed
}

func sortedShardNames(state *sharding.State) []string {
	shards := make([]string, 0, len(state.Physical))
	for name := range state.Physical {
		shards = append(shards, name)
	}
	sort.Strings(shards)
	return shards
}

// admitDroppedVectorConfigRemoval refuses, before the append, a class update
// that removes a dropped VectorConfig entry the propose-time gate does not
// allow. The apply-time gate in UpdateClass stays the deterministic one; this
// one may be stricter because a refusal here reaches no node. An update this
// cannot read is let through for the apply to reject.
func (s *SchemaManager) admitDroppedVectorConfigRemoval(cmd *command.ApplyRequest) error {
	if s.mutationGuard == nil {
		return nil
	}
	req := command.UpdateClassRequest{}
	if err := json.Unmarshal(cmd.SubCommand, &req); err != nil || req.Class == nil {
		return nil
	}
	var removed, shards []string
	if err := s.schema.Read(cmd.Class, false, func(class *models.Class, state *sharding.State) error {
		next := req.Class
		if len(req.FieldsToUpdate) > 0 {
			merged, err := mergeMaskedClass(class, req.Class, req.FieldsToUpdate)
			if err != nil {
				return err
			}
			next = merged
		}
		removed = removedDroppedVectorConfigs(class, next)
		if state != nil {
			shards = sortedShardNames(state)
		}
		return nil
	}); err != nil || len(removed) == 0 {
		return nil
	}
	if err := s.mutationGuard.CheckVectorConfigRemovalAtPropose(cmd.Class, removed, shards); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	return nil
}

func (s *SchemaManager) DeleteClass(cmd *command.ApplyRequest, schemaOnly bool, enableSchemaCallback bool) error {
	// Cross-FSM mutation guard — see [MutationGuard.CheckClassMutation].
	if s.mutationGuard != nil {
		if err := s.mutationGuard.CheckClassMutation(cmd.Class); err != nil {
			return fmt.Errorf("%w: %w", ErrBadRequest, err)
		}
	}

	// Sampled here, not inside updateStore: apply() runs updateSchema (which
	// drops the class from the schema)
	hasFrozen := s.HasFrozenTenants(cmd.Class)
	// A class created again under this name would load these tenants' files.
	var tenants []string
	if schemaOnly {
		tenants = s.tenantNames(cmd.Class)
	}

	return s.apply(
		applyOp{
			op: cmd.GetType().String(),
			updateSchema: func() error {
				// Only a delete that removed an entry leaves data behind:
				// DeleteClass validates nothing, so a name that was never a
				// collection would otherwise be recorded too. Whether the
				// directory is really ours is settled at the drop.
				if s.schema.deleteClass(cmd.Class) && schemaOnly {
					s.recordOrphan(cmd.Class, hasFrozen)
					s.recordOrphanedTenants(cmd.Class, tenants)
				}
				// Cascade lives in updateSchema (not updateStore) so it
				// also runs on schemaOnly catchup replay: DTM is in-memory
				// FSM state, rebuilt from RAFT log on restart, and the
				// DELETE_CLASS apply MUST drop tasks the replay just
				// re-added. weaviate/0-weaviate-issues#231.
				s.cascadeDeleteDistributedTasks(cmd.Class)
				// Same reasoning for the replication FSM: its ops must be
				// flagged on every apply path, schemaOnly replay and
				// MetadataOnlyVoters included. Otherwise ShouldConsumeOps(),
				// and with it three schema gates, disagrees between nodes.
				s.cascadeDeleteReplicationOps(cmd.Class)
				return nil
			},
			updateStore: func() error {
				return s.db.DeleteClass(cmd.Class, hasFrozen)
			},
			schemaOnly:           schemaOnly,
			enableSchemaCallback: enableSchemaCallback,
		},
	)
}

// cascadeDeleteReplicationOps flags every replication op of class for deletion.
// It logs and continues rather than returning an error: it runs inside
// updateSchema, whose error aborts the whole apply, and a replication-FSM
// hiccup must never block a class deletion.
func (s *SchemaManager) cascadeDeleteReplicationOps(class string) {
	if s.replicationFSM == nil {
		s.log.WithField("class", class).
			Debug("replication FSM not set; skipping cascade-delete on class delete")
		return
	}
	if err := s.replicationFSM.DeleteReplicationsByCollection(class); err != nil {
		s.log.WithField("class", class).
			Errorf("could not delete replication operations for deleted class: %v", err)
	}
}

// cascadeDeleteReplicationOpsForTenants is cascadeDeleteReplicationOps scoped to
// the tenants a DELETE_TENANT apply removes.
func (s *SchemaManager) cascadeDeleteReplicationOpsForTenants(class string, tenants []string) {
	if s.replicationFSM == nil {
		s.log.WithField("class", class).
			Debug("replication FSM not set; skipping cascade-delete on tenant delete")
		return
	}
	if err := s.replicationFSM.DeleteReplicationsByTenants(class, tenants); err != nil {
		s.log.WithField("class", class).WithField("tenants", tenants).
			Errorf("could not delete replication operations for deleted tenants: %v", err)
	}
}

func (s *SchemaManager) cascadeDeleteDistributedTasks(class string) {
	if s.distributedTaskManager == nil {
		s.log.WithField("class", class).
			Debug("distributed-task manager not set; skipping cascade-delete on class delete")
		return
	}
	removed := s.distributedTaskManager.DeleteTasksForCollection(class)
	if len(removed) == 0 {
		return
	}
	s.log.WithField("class", class).
		WithField("removed_count", len(removed)).
		Info("cascade-deleted distributed-task records for dropped class")
	// IsLevelEnabled gates the allocation, not just the emit.
	if s.log.IsLevelEnabled(logrus.DebugLevel) {
		ids := make([]string, 0, len(removed))
		for _, d := range removed {
			ids = append(ids, fmt.Sprintf("%s/%d", d.ID, d.Version))
		}
		s.log.WithField("class", class).
			WithField("removed_tasks", ids).
			Debug("cascade-deleted distributed-task IDs (full list)")
	}
}

func (s *SchemaManager) AddProperty(cmd *command.ApplyRequest, schemaOnly bool, enableSchemaCallback bool) error {
	req := command.AddPropertyRequest{}
	if err := json.Unmarshal(cmd.SubCommand, &req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if len(req.Properties) == 0 {
		return fmt.Errorf("%w: empty property", ErrBadRequest)
	}

	return s.apply(
		applyOp{
			op:                   cmd.GetType().String(),
			updateSchema:         func() error { return s.schema.addProperty(cmd.Class, cmd.Version, req.Properties...) },
			updateStore:          func() error { return s.db.AddProperty(cmd.Class, req) },
			schemaOnly:           schemaOnly,
			enableSchemaCallback: enableSchemaCallback,
		},
	)
}

func (s *SchemaManager) UpdateProperty(cmd *command.ApplyRequest, schemaOnly bool, enableSchemaCallback bool) error {
	req := command.UpdatePropertyRequest{}
	if err := json.Unmarshal(cmd.SubCommand, &req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if req.Property == nil {
		return fmt.Errorf("%w: empty property", ErrBadRequest)
	}

	// Cross-FSM mutation guard — see [MutationGuard]. A flip naming no run (older binary) is admitted.
	if s.mutationGuard != nil {
		var err error
		switch {
		case !req.FromInFlightMigration:
			err = s.mutationGuard.CheckPropertyUpdate(cmd.Class, req.Property.Name)
		case req.MigrationRun != nil:
			err = s.mutationGuard.CheckMigrationPropertyUpdate(cmd.Class, req.Property.Name, *req.MigrationRun)
		}
		if err != nil {
			return fmt.Errorf("%w: %w", ErrBadRequest, err)
		}
	}

	// Disabling an index deletes the property's LSM buckets, which an in-flight movement's
	// snapshot+CCL can't reconcile. A migration's own flip skips this check.
	if s.replicationFSM != nil && !req.FromInFlightMigration &&
		s.replicationFSM.HasActiveReplicationForCollection(cmd.Class) {
		if cls, _ := s.schema.ReadOnlyClass(cmd.Class); cls != nil {
			if old := findProp(cls, req.Property.Name); old != nil && disablesAnyIndex(old, req.Property) {
				return fmt.Errorf("%w: %w: property %q index removal blocked on collection %q; retry after it completes",
					ErrBadRequest, ErrReplicaMovementInProgress, req.Property.Name, cmd.Class)
			}
		}
	}

	return s.apply(
		applyOp{
			op: cmd.GetType().String(),
			updateSchema: func() error {
				merged, err := s.schema.updateProperty(cmd.Class, cmd.Version, req.Property, req.FieldsToUpdate)
				if err != nil {
					return err
				}
				if merged != nil {
					// The store half drops the buckets of every index type its
					// property says is off, so hand it what the schema kept.
					req.Property = merged
				}
				return nil
			},
			updateStore:          func() error { return s.db.UpdateProperty(cmd.Class, req) },
			schemaOnly:           schemaOnly,
			enableSchemaCallback: enableSchemaCallback,
		},
	)
}

func (s *SchemaManager) UpdateShardStatus(cmd *command.ApplyRequest, schemaOnly bool) error {
	req := command.UpdateShardStatusRequest{}
	if err := json.Unmarshal(cmd.SubCommand, &req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return s.apply(
		applyOp{
			op:           cmd.GetType().String(),
			updateSchema: func() error { return nil },
			updateStore:  func() error { return s.db.UpdateShardStatus(&req) },
			schemaOnly:   schemaOnly,
		},
	)
}

func (s *SchemaManager) AddReplicaToShard(cmd *command.ApplyRequest, schemaOnly bool) error {
	req := command.AddReplicaToShard{}
	if err := json.Unmarshal(cmd.SubCommand, &req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return s.apply(
		applyOp{
			op:           cmd.GetType().String(),
			updateSchema: func() error { return s.schema.addReplicaToShard(cmd.Class, cmd.Version, req.Shard, req.TargetNode) },
			updateStore: func() error {
				if req.TargetNode == s.schema.nodeID {
					if err := s.db.AddReplicaToShard(req.Class, req.Shard, req.TargetNode); err != nil {
						return err
					}
				}
				return s.db.ReconcileAsyncReplicationForShard(req.Class, req.Shard)
			},
			schemaOnly: schemaOnly,
		},
	)
}

func (s *SchemaManager) DeleteReplicaFromShard(cmd *command.ApplyRequest, schemaOnly bool) error {
	req := command.DeleteReplicaFromShard{}
	if err := json.Unmarshal(cmd.SubCommand, &req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return s.apply(
		applyOp{
			op: cmd.GetType().String(),
			updateSchema: func() error {
				return s.schema.deleteReplicaFromShard(cmd.Class, cmd.Version, req.Shard, req.TargetNode)
			},
			updateStore: func() error {
				if req.TargetNode == s.schema.nodeID {
					if err := s.db.DeleteReplicaFromShard(req.Class, req.Shard, req.TargetNode); err != nil {
						return err
					}
				}
				return s.db.ReconcileAsyncReplicationForShard(req.Class, req.Shard)
			},
			schemaOnly: schemaOnly,
		},
	)
}

func (s *SchemaManager) AddTenants(cmd *command.ApplyRequest, schemaOnly bool) error {
	req := &command.AddTenantsRequest{}
	if err := gproto.Unmarshal(cmd.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if len(req.ClusterNodes) == 0 {
		if ns, ok := s.classNamespace(cmd.Class); ok {
			factor := s.schema.ClassInfo(cmd.Class).ReplicationFactor
			req.ClusterNodes = ns.HomeNodes[:min(factor, len(ns.HomeNodes))]
		}
	}

	return s.apply(
		applyOp{
			op:           cmd.GetType().String(),
			updateSchema: func() error { return s.schema.addTenants(cmd.Class, cmd.Version, req) },
			updateStore:  func() error { return s.db.AddTenants(cmd.Class, req) },
			schemaOnly:   schemaOnly,
		},
	)
}

func (s *SchemaManager) UpdateTenants(cmd *command.ApplyRequest, schemaOnly bool) error {
	req := &command.UpdateTenantsRequest{}
	if err := gproto.Unmarshal(cmd.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if len(req.ClusterNodes) == 0 {
		// metaClass.unfreeze calls GetPartitions per tenant, so each takes the first RF entries.
		if ns, ok := s.classNamespace(cmd.Class); ok {
			req.ClusterNodes = ns.HomeNodes
		}
	}

	// Cross-FSM mutation guard — see [MutationGuard.CheckTenantMutation].
	// Per the asymmetric-semantics clause in that godoc, narrow to
	// tenants whose transition would make shards locally unavailable
	// before invoking; transitions toward available are skipped.
	if s.mutationGuard != nil {
		affectedTenants := tenantsTransitioningAwayFromActive(req.GetTenants())
		if len(affectedTenants) > 0 {
			if err := s.mutationGuard.CheckTenantMutation(cmd.Class, affectedTenants); err != nil {
				return fmt.Errorf("%w: %w", ErrBadRequest, err)
			}
		}
	}

	// apply() runs updateSchema before updateStore, so this is complete when the DB reads it
	preFreezeStatuses := make(map[string]string)

	return s.apply(
		applyOp{
			op: cmd.GetType().String(),
			// updateSchema func will update the request's tenants and therefore we use it as a filter that is then sent
			// to the updateStore function. This allows us to effectively use the schema update to narrow down work for
			// the DB update.
			updateSchema: func() error {
				return s.schema.updateTenants(cmd.Class, cmd.Version, req, s.replicationFSM, preFreezeStatuses)
			},
			updateStore:           func() error { return s.db.UpdateTenants(cmd.Class, req, preFreezeStatuses) },
			schemaOnly:            schemaOnly,
			allowPartialSchemaErr: true,
		},
	)
}

func (s *SchemaManager) DeleteTenants(cmd *command.ApplyRequest, schemaOnly bool) error {
	req := &command.DeleteTenantsRequest{}
	if err := gproto.Unmarshal(cmd.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	// Cross-FSM mutation guard — see [MutationGuard.CheckTenantMutation].
	// Deleting tenants destroys their shard state unconditionally, so
	// no toward-available filtering applies here (cf. UpdateTenants).
	if s.mutationGuard != nil && len(req.Tenants) > 0 {
		if err := s.mutationGuard.CheckTenantMutation(cmd.Class, req.Tenants); err != nil {
			return fmt.Errorf("%w: %w", ErrBadRequest, err)
		}
	}

	// getTenants returns every tenant for an empty list, so an empty delete must
	// not reach it: the schema half would remove nothing while the store dropped
	// every tenant's data.
	var tenants []*models.Tenant
	var err error
	if len(req.Tenants) > 0 {
		tenants, err = s.schema.getTenants(cmd.Class, req.Tenants)
	}
	if err != nil {
		// error are handled by the updateSchema, so they are ignored here.
		// Instead, we log the error to detect tenant status before deleting
		// them from the schema. this allows the database layer to decide whether
		// to send the delete request to the cloud provider.
		s.log.WithFields(logrus.Fields{
			"class":   cmd.Class,
			"tenants": req.Tenants,
			"error":   err.Error(),
		}).Error("error getting tenants")
	}

	return s.apply(
		applyOp{
			op: cmd.GetType().String(),
			updateSchema: func() error {
				// In updateSchema so it also runs on schemaOnly applies; see deleteClass.
				if err := s.schema.deleteTenants(cmd.Class, cmd.Version, req); err != nil {
					return err
				}
				if schemaOnly {
					names := make([]string, len(tenants))
					for i, t := range tenants {
						names[i] = t.Name
					}
					s.recordOrphanedTenants(cmd.Class, names)
				}
				s.cascadeDeleteReplicationOpsForTenants(cmd.Class, req.Tenants)
				if s.distributedTaskManager != nil {
					s.distributedTaskManager.ForgetGroupsForCollection(cmd.Class, req.Tenants)
				}
				return nil
			},
			updateStore: func() error {
				if len(tenants) == 0 {
					return nil
				}
				return s.db.DeleteTenants(cmd.Class, tenants)
			},
			schemaOnly: schemaOnly,
		},
	)
}

func (s *SchemaManager) UpdateTenantsProcess(cmd *command.ApplyRequest, schemaOnly bool) error {
	req := &command.TenantProcessRequest{}
	if err := gproto.Unmarshal(cmd.SubCommand, req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return s.apply(
		applyOp{
			op:           cmd.GetType().String(),
			updateSchema: func() error { return s.schema.updateTenantsProcess(cmd.Class, cmd.Version, req) },
			updateStore:  func() error { return s.db.UpdateTenantsProcess(cmd.Class, req) },
			schemaOnly:   schemaOnly,
		},
	)
}

func (s *SchemaManager) ReplicationAddReplicaToShard(cmd *command.ApplyRequest, schemaOnly bool) error {
	req := command.ReplicationAddReplicaToShard{}
	if err := json.Unmarshal(cmd.SubCommand, &req); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	return s.apply(
		applyOp{
			op: cmd.GetType().String(),
			updateSchema: func() error {
				err := s.replicationFSM.SetUnCancellable(req.OpId)
				if err != nil {
					return fmt.Errorf("set un-cancellable: %w", err)
				}
				return s.schema.addReplicaToShard(cmd.Class, cmd.Version, req.Shard, req.TargetNode)
			},
			updateStore: func() error {
				if req.TargetNode == s.schema.nodeID {
					if err := s.db.AddReplicaToShardForMovement(req.Class, req.Shard, req.TargetNode); err != nil {
						return err
					}
				}
				return s.db.ReconcileAsyncReplicationForShard(req.Class, req.Shard)
			},
			schemaOnly: schemaOnly,
		},
	)
}

type applyOp struct {
	op                   string
	updateSchema         func() error
	updateStore          func() error
	schemaOnly           bool
	enableSchemaCallback bool
	// allowPartialSchemaErr, when true, allows updateStore to proceed when
	// updateSchema returns a *PartialUpdateError. This is used for operations
	// where the schema layer filters out invalid entries (e.g. missing or
	// transitional-state tenants) and the DB must still be updated for the
	// entries that were successfully applied.
	// The schema error is returned to the caller after updateStore completes.
	allowPartialSchemaErr bool
}

func (op applyOp) validate() error {
	if op.op == "" {
		return fmt.Errorf("op is not specified")
	}
	if op.updateSchema == nil {
		return fmt.Errorf("updateSchema func is nil")
	}
	if op.updateStore == nil {
		return fmt.Errorf("updateStore func is nil")
	}
	return nil
}

const slowApplyThreshold = 10 * time.Second

func humanizeDuration(d time.Duration) string {
	switch {
	case d < time.Second:
		return d.Round(time.Millisecond).String()
	case d < time.Minute:
		return d.Round(10 * time.Millisecond).String()
	default:
		return d.Round(time.Second).String()
	}
}

// apply does apply commands from RAFT to schema 1st and then db
func (s *SchemaManager) apply(op applyOp) error {
	if err := op.validate(); err != nil {
		return fmt.Errorf("could not validate raft apply op: %w", err)
	}

	begin := time.Now()
	var schemaTook, callbackTook, storeTook time.Duration
	defer func() {
		total := time.Since(begin)
		if s.shouldLogSlowApply == nil || !s.shouldLogSlowApply() || total < slowApplyThreshold || s.log == nil {
			return
		}
		s.log.WithFields(logrus.Fields{
			"action":        "raft_apply_time",
			"op":            op.op,
			"took":          humanizeDuration(total),
			"schema_took":   humanizeDuration(schemaTook),
			"callback_took": humanizeDuration(callbackTook),
			"store_took":    humanizeDuration(storeTook),
		}).Warnf("raft apply held the apply loop for %s; commands queued behind it are delayed",
			humanizeDuration(total))
	}()

	// schema applied 1st to make sure any validation happen before applying it to db
	schemaBegin := time.Now()
	schemaErr := op.updateSchema()
	schemaTook = time.Since(schemaBegin)
	if schemaErr != nil {
		var partialErr *PartialUpdateError
		if !op.allowPartialSchemaErr || !errors.As(schemaErr, &partialErr) {
			return fmt.Errorf("%w: %s: %w", ErrSchema, op.op, schemaErr)
		}
	}

	if op.enableSchemaCallback && s.db != nil {
		// TriggerSchemaUpdateCallbacks is concurrent and at
		// this point of time schema shall be up to date.
		callbackBegin := time.Now()
		s.db.TriggerSchemaUpdateCallbacks()
		callbackTook = time.Since(callbackBegin)
	}

	if !op.schemaOnly {
		storeBegin := time.Now()
		err := op.updateStore()
		storeTook = time.Since(storeBegin)
		if err != nil {
			if schemaErr != nil {
				// Both the schema update (partial) and the DB update failed.
				// Return both so the caller is informed of what was skipped
				// and what failed.
				return fmt.Errorf("%w: %s: %w; %w: %s: %w",
					ErrSchema, op.op, schemaErr,
					errDB, op.op, err)
			}
			return fmt.Errorf("%w: %s: %w", errDB, op.op, err)
		}
	}

	if schemaErr != nil {
		return fmt.Errorf("%w: %s: %w", ErrSchema, op.op, schemaErr)
	}

	return nil
}

// migratePropertiesIfNecessary migrate properties and set default values for them.
// This is useful when adding new properties to ensure that their default value is properly set.
// Current migrated properties:
// IndexRangeFilters was introduced with 1.26, so objects which were created
// on an older version, will have this value set to nil when the instance is
// upgraded. If we come across a property with nil IndexRangeFilters, it
// needs to be set as false, to avoid false positive class differences on
// comparison during class updates.
func migratePropertiesIfNecessary(class *models.Class) {
	for _, prop := range class.Properties {
		if prop.IndexRangeFilters == nil {
			prop.IndexRangeFilters = func() *bool { f := false; return &f }()
		}

		// Ensure we also migrate nested properties
		for _, nprop := range prop.NestedProperties {
			migrateNestedPropertiesIfNecessary(nprop)
		}
	}
}

func migrateNestedPropertiesIfNecessary(nprop *models.NestedProperty) {
	if nprop.IndexRangeFilters == nil {
		nprop.IndexRangeFilters = func() *bool { f := false; return &f }()
	}
	// Recurse on all nested properties this one has
	for _, recurseNestedProperty := range nprop.NestedProperties {
		migrateNestedPropertiesIfNecessary(recurseNestedProperty)
	}
}
