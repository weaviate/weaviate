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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"

	"github.com/cenkalti/backoff/v4"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	command "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/entities/models"
	entSchema "github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
)

var (
	ErrClassExists   = errors.New("class already exists")
	ErrClassNotFound = errors.New("class not found")
	ErrShardNotFound = errors.New("shard not found")
	ErrAliasExists   = errors.New("alias already exists")
	ErrAliasNotFound = errors.New("alias not found")
	ErrMTDisabled    = errors.New("multi-tenancy is not enabled")
	// ErrClassVersionConflict rejects an UpdateClass apply whose
	// ExpectedClassVersion no longer matches — the proposer read stale state
	// and must retry from a fresh read.
	ErrClassVersionConflict      = errors.New("class changed concurrently")
	ErrTenantTransitionalState   = errors.New("tenant is in a transitional state")
	ErrReplicaMovementInProgress = errors.New("replica movement in progress")
)

// PartialUpdateError wraps one or more schema errors that represent a partial
// success: some entries in the request were skipped (e.g. missing or
// transitional-state tenants), but the remaining entries were applied and the
// DB update should still proceed for them. The wrapped errors are returned to
// the caller after the DB update completes.
type PartialUpdateError struct {
	Errs []error
}

func (e *PartialUpdateError) Error() string {
	msgs := make([]string, 0, len(e.Errs))
	for _, err := range e.Errs {
		if err != nil {
			msgs = append(msgs, err.Error())
		}
	}
	return strings.Join(msgs, "; ")
}

func (e *PartialUpdateError) Unwrap() []error { return e.Errs }

type ClassInfo struct {
	Exists            bool
	MultiTenancy      models.MultiTenancyConfig
	ReplicationFactor int
	Tenants           int
	Properties        int
	ClassVersion      uint64
	ShardVersion      uint64
}

func (ci *ClassInfo) Version() uint64 {
	return max(ci.ClassVersion, ci.ShardVersion)
}

type schema struct {
	nodeID      string
	shardReader shardReader

	// mu protects `classes`, `aliases` and `classCountByNamespace`
	mu      sync.RWMutex
	classes map[string]*metaClass
	aliases map[string]string // key: canonical form all in TitleCase.

	// classCountByNamespace is kept in step with classes by addClass,
	// deleteClass and replaceClasses, so the per-namespace collection cap is
	// checked without scanning every class. An emptied namespace has no entry.
	classCountByNamespace map[string]int

	// metrics
	// collectionsCount is the number of collections in this node's copy of the
	// schema, split by the namespace owning them; every node applies every schema
	// change, so the value is the cluster's. Collections with no namespace prefix
	// are counted under an empty namespace.
	collectionsCount *prometheus.GaugeVec

	// shardsCount represents the number of shards (of all collections) on this specific node.
	shardsCount *prometheus.GaugeVec
}

func NewSchema(nodeID string, shardReader shardReader, reg prometheus.Registerer) *schema {
	// this also registers the prometheus metrics with given `reg` in addition to just creating it.
	r := promauto.With(reg)

	s := &schema{
		nodeID:                nodeID,
		classes:               make(map[string]*metaClass, 128),
		aliases:               make(map[string]string, 128),
		classCountByNamespace: make(map[string]int),
		shardReader:           shardReader,
		collectionsCount: r.NewGaugeVec(prometheus.GaugeOpts{
			Namespace:   "weaviate",
			Name:        "schema_collections",
			Help:        "Number of collections per node and namespace",
			ConstLabels: prometheus.Labels{"nodeID": nodeID},
			// Named collection_namespace, not namespace: a Kubernetes scrape
			// attaches its own namespace label, and Prometheus resolves the
			// clash by renaming ours to exported_namespace, so a query for
			// namespace= matches nothing.
		}, []string{"collection_namespace"}), // empty for a collection with no prefix
		shardsCount: r.NewGaugeVec(prometheus.GaugeOpts{
			Namespace:   "weaviate",
			Name:        "schema_shards",
			Help:        "Number of shards per node with corresponding status",
			ConstLabels: prometheus.Labels{"nodeID": nodeID},
		}, []string{"status"}), // status: HOT, WARM, COLD, FROZEN
	}

	// Create the empty-namespace series now so a node with no collections reports
	// zero instead of omitting the metric until its first collection arrives.
	s.collectionsCount.WithLabelValues("")

	return s
}

func (s *schema) ClassInfo(class string) ClassInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()

	cl, ok := s.classes[class]
	if !ok {
		return ClassInfo{}
	}
	return cl.ClassInfo()
}

// ClassEqual returns the name of an existing class with a similar name, and "" otherwise
// strings.EqualFold is used to compare classes
// additional bool return true if it's a alias match
func (s *schema) ClassEqual(name string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.unsafeClassEqual(name)
}

func (s *schema) unsafeClassEqual(name string) (string, bool) {
	for alias := range s.aliases {
		if strings.EqualFold(alias, name) {
			return alias, true
		}
	}
	for k := range s.classes {
		if strings.EqualFold(k, name) {
			return k, false
		}
	}
	return "", false
}

func (s *schema) MultiTenancy(class string) models.MultiTenancyConfig {
	mtc, _ := s.metaClass(class).MultiTenancyConfig()
	return mtc
}

// Read performs a read operation `reader` on the specified class and sharding state
func (s *schema) Read(class string, retryIfClassNotFound bool, reader func(*models.Class, *sharding.State) error) error {
	meta := s.metaClass(class)
	if meta == nil {
		if retryIfClassNotFound {
			return ErrClassNotFound
		} else {
			return backoff.Permanent(ErrClassNotFound)
		}
	}
	return meta.RLockGuard(reader)
}

// ReadSchema performs a read operation `reader` on the schema
func (s *schema) ReadSchema(reader func(models.Class, uint64)) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, meta := range s.classes {
		reader(meta.Class, meta.ClassVersion)
	}
}

func (s *schema) metaClass(class string) *metaClass {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.unsafeResolveClass(class)
}

// ReadOnlyClass returns a shallow copy of a class.
// The copy is read-only and should not be modified.
func (s *schema) ReadOnlyClass(class string) (*models.Class, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.unsafeReadOnlyClass(class)
}

func (s *schema) unsafeReadOnlyClass(class string) (*models.Class, uint64) {
	meta := s.unsafeResolveClass(class)
	if meta == nil {
		return nil, 0
	}
	return meta.CloneClass(), meta.ClassVersion
}

// ReadOnlyClass returns a shallow copy of a class.
// The copy is read-only and should not be modified.
func (s *schema) ReadOnlyClasses(classes ...string) map[string]versioned.Class {
	if len(classes) == 0 {
		return nil
	}

	vclasses := make(map[string]versioned.Class, len(classes))
	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, class := range classes {
		meta := s.unsafeResolveClass(class)
		if meta == nil {
			continue
		}
		vclasses[class] = versioned.Class{Class: meta.CloneClass(), Version: meta.ClassVersion}
	}

	return vclasses
}

// ReadOnlySchema returns a read only schema
// Changing the schema outside this package might lead to undefined behavior.
//
// it creates a shallow copy of existing classes
//
// This function assumes that class attributes are being overwritten.
// The properties attribute is the only one that might vary in size;
// therefore, we perform a shallow copy of the existing properties.
// This implementation assumes that individual properties are overwritten rather than partially updated
func (s *schema) ReadOnlySchema() models.Schema {
	cp := models.Schema{}
	s.mu.RLock()
	defer s.mu.RUnlock()

	cp.Classes = make([]*models.Class, len(s.classes))
	i := 0
	for _, meta := range s.classes {
		cp.Classes[i] = meta.CloneClass()
		i++
	}

	return cp
}

// CollectionsCount returns the number of stored classes. With an empty
// namespace it is the cluster-global total. With a non-empty namespace it
// counts only classes whose internal name carries that namespace prefix.
func (s *schema) CollectionsCount(namespace string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if namespace == "" {
		return len(s.classes)
	}
	return s.classCountByNamespace[namespace]
}

// ShardOwner returns the node owner of the specified shard
func (s *schema) ShardOwner(class, shard string) (string, uint64, error) {
	meta := s.metaClass(class)
	if meta == nil {
		return "", 0, ErrClassNotFound
	}

	return meta.ShardOwner(shard)
}

// ShardFromUUID returns shard name of the provided uuid
func (s *schema) ShardFromUUID(class string, uuid []byte) (string, uint64) {
	meta := s.metaClass(class)
	if meta == nil {
		return "", 0
	}
	return meta.ShardFromUUID(uuid)
}

// ShardReplicas returns the replica nodes of a shard
func (s *schema) ShardReplicas(class, shard string) ([]string, uint64, error) {
	meta := s.metaClass(class)
	if meta == nil {
		return nil, 0, ErrClassNotFound
	}
	return meta.ShardReplicas(shard)
}

// TenantsShards returns shard name for the provided tenant and its activity status
func (s *schema) TenantsShards(class string, tenants ...string) (map[string]string, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	meta := s.unsafeResolveClass(class)
	if meta == nil {
		return nil, 0
	}

	return meta.TenantsShards(class, tenants...)
}

func (s *schema) CopyShardingState(class string) (*sharding.State, uint64) {
	meta := s.metaClass(class)
	if meta == nil {
		return nil, 0
	}

	var (
		shardingState sharding.State
		version       uint64
	)
	_ = meta.RLockGuard(func(_ *models.Class, state *sharding.State) error {
		shardingState = state.DeepCopy()
		version = meta.version()
		return nil
	})

	return &shardingState, version
}

func (s *schema) GetShardsStatus(class, tenant string) (models.ShardStatusList, error) {
	return s.shardReader.GetShardsStatus(class, tenant)
}

type shardReader interface {
	GetShardsStatus(class, tenant string) (models.ShardStatusList, error)
}

// hasFrozenTenant reports whether class has a tenant on offloaded storage.
func (s *schema) hasFrozenTenant(class string) bool {
	tenants, err := s.getTenants(class, nil)
	if err != nil {
		return false
	}
	for _, t := range tenants {
		if t.ActivityStatus == models.TenantActivityStatusFROZEN ||
			t.ActivityStatus == models.TenantActivityStatusFREEZING {
			return true
		}
	}
	return false
}

// classNames returns the names the schema holds, without MetaClasses' deep copy.
func (s *schema) classNames() map[string]struct{} {
	s.mu.RLock()
	defer s.mu.RUnlock()

	names := make(map[string]struct{}, len(s.classes))
	for name := range s.classes {
		names[name] = struct{}{}
	}
	return names
}

func (s *schema) len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return len(s.classes)
}

func (s *schema) multiTenancyEnabled(class string) (bool, *metaClass, ClassInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	meta := s.unsafeResolveClass(class)
	if meta == nil {
		return false, nil, ClassInfo{}, ErrClassNotFound
	}
	info := s.unsafeResolveClass(class).ClassInfo()
	if !info.MultiTenancy.Enabled {
		return false, nil, ClassInfo{}, fmt.Errorf("%w for class %q", ErrMTDisabled, class)
	}
	return true, meta, info, nil
}

func (s *schema) addClass(cls *models.Class, ss *sharding.State, v uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, exists := s.classes[cls.Class]
	if exists {
		return ErrClassExists
	}

	meta := &metaClass{
		Class: *cls, Sharding: *ss, ClassVersion: v, ShardVersion: v,
	}
	meta.indexTenantCase()
	s.classes[cls.Class] = meta

	ns := namespacing.NamespaceFromQualified(cls.Class)
	s.collectionsCount.WithLabelValues(ns).Inc()
	if ns != "" {
		s.classCountByNamespace[ns]++
	}

	for _, shard := range ss.Physical {
		s.shardsCount.WithLabelValues(shard.Status).Inc()
	}

	return nil
}

// updateClass modifies existing class based on the givin update function
func (s *schema) updateClass(name string, f func(*metaClass) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	meta := s.unsafeResolveClass(name)
	if meta == nil {
		return ErrClassNotFound
	}
	return meta.LockGuard(f)
}

func (s *schema) deleteClass(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	// since `delete(map, key)` is no-op if `key` doesn't exist, check before deleting
	// so that we can increment the `collectionsCount` correctly.
	class, ok := s.classes[name]
	if !ok {
		return false
	}

	// sc tracks number of shards in this collection to be deleted by status.
	sc := make(map[string]int)

	// need to decrement shards count on this class.
	for _, shard := range class.Sharding.Physical {
		sc[shard.Status]++
	}

	delete(s.classes, name)

	ns := namespacing.NamespaceFromQualified(name)
	s.collectionsCount.WithLabelValues(ns).Dec()
	if ns != "" {
		s.classCountByNamespace[ns]--
		// Drop the key and its series at zero: a cluster that churns namespaces
		// would otherwise keep an entry for every namespace it ever held.
		if s.classCountByNamespace[ns] == 0 {
			delete(s.classCountByNamespace, ns)
			s.collectionsCount.DeleteLabelValues(ns)
		}
	}

	for status, count := range sc {
		s.shardsCount.WithLabelValues(status).Sub(float64(count))
	}

	return true
}

func (s *schema) classExists(name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	_, exists := s.classes[name]
	return exists
}

// replaceClasses replaces the existing `schema.Classes` with given `classes`
// mainly used in cases like restoring the whole schema from backup or something.
func (s *schema) replaceClasses(classes map[string]*metaClass) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, ss := range s.classes {
		for _, shard := range ss.Sharding.Physical {
			s.shardsCount.WithLabelValues(shard.Status).Dec()
		}
	}

	previousNamespaces := s.classCountByNamespace

	s.classes = classes
	s.classCountByNamespace = countClassesByNamespace(classes)
	s.republishCollectionsCount(previousNamespaces)

	for _, ss := range s.classes {
		for _, shard := range ss.Sharding.Physical {
			s.shardsCount.WithLabelValues(shard.Status).Inc()
		}
	}
}

// republishCollectionsCount rewrites one series per classCountByNamespace entry,
// puts the remaining classes on the empty-namespace series, and drops namespaces
// the new set no longer holds. Refresh classCountByNamespace from s.classes first,
// or the empty-namespace count goes negative. Overwriting rather than resetting
// keeps the metric present for a concurrent scrape. Callers hold s.mu.
func (s *schema) republishCollectionsCount(previousNamespaces map[string]int) {
	namespaced := 0
	for ns, count := range s.classCountByNamespace {
		s.collectionsCount.WithLabelValues(ns).Set(float64(count))
		namespaced += count
	}
	s.collectionsCount.WithLabelValues("").Set(float64(len(s.classes) - namespaced))

	for ns := range previousNamespaces {
		if _, ok := s.classCountByNamespace[ns]; !ok {
			s.collectionsCount.DeleteLabelValues(ns)
		}
	}
}

// countClassesByNamespace counts the classes qualified by each namespace. A
// class with no namespace prefix belongs to no namespace and is left out.
func countClassesByNamespace(classes map[string]*metaClass) map[string]int {
	counts := make(map[string]int)
	for name := range classes {
		if ns := namespacing.NamespaceFromQualified(name); ns != "" {
			counts[ns]++
		}
	}
	return counts
}

// replaceStatesNodeName it update the node name inside sharding states.
// WARNING: this shall be used in one node cluster environments only.
// because it will replace the shard node name if the node name got updated
// only if the replication factor is 1, otherwise it's no-op
func (s *schema) replaceStatesNodeName(new string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, meta := range s.classes {
		meta.LockGuard(func(mc *metaClass) error {
			if meta.Class.ReplicationConfig.Factor > 1 {
				return nil
			}

			for idx := range meta.Sharding.Physical {
				cp := meta.Sharding.Physical[idx].DeepCopy()
				cp.BelongsToNodes = []string{new}
				meta.Sharding.Physical[idx] = cp
			}
			return nil
		})
	}
}

func (s *schema) addProperty(class string, v uint64, props ...*models.Property) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	meta := s.unsafeResolveClass(class)
	if meta == nil {
		return ErrClassNotFound
	}
	return meta.AddProperty(v, props...)
}

// updateProperty merges `property` into the named class. When `mask` is
// non-empty, only the listed fields are merged onto an existing property
// of the same name (see MergePropsMasked).
//
// Returns the merged property (post-merge view) so the FSM apply path can
// pass it to the storage layer, which needs the full property to decide
// which buckets to create / remove.
func (s *schema) updateProperty(class string, v uint64, property *models.Property, mask []string) (*models.Property, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	meta := s.unsafeResolveClass(class)
	if meta == nil {
		return nil, ErrClassNotFound
	}
	return meta.UpdateProperty(v, property, mask)
}

func (s *schema) addReplicaToShard(class string, v uint64, shard string, replica string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	meta := s.unsafeResolveClass(class)
	if meta == nil {
		return ErrClassNotFound
	}
	return meta.AddReplicaToShard(v, shard, replica)
}

func (s *schema) deleteReplicaFromShard(class string, v uint64, shard string, replica string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	meta := s.unsafeResolveClass(class)
	if meta == nil {
		return ErrClassNotFound
	}
	return meta.DeleteReplicaFromShard(v, shard, replica)
}

func (s *schema) addTenants(class string, v uint64, req *command.AddTenantsRequest) error {
	req.Tenants = removeNilTenants(req.Tenants)

	ok, meta, info, err := s.multiTenancyEnabled(class)
	if !ok {
		return err
	}

	sc, err := meta.AddTenants(s.nodeID, req, int64(info.ReplicationFactor), v)
	if err != nil {
		return err
	}
	for status, count := range sc {
		s.shardsCount.WithLabelValues(status).Add(float64(count))
	}

	return nil
}

// tenantCapUsage returns the current physical-tenant count for class and how
// many of the incoming names are not yet present. ok is false if class is
// unknown.
func (s *schema) tenantCapUsage(class string, incoming []string) (current, additions int, ok bool) {
	meta := s.metaClass(class)
	if meta == nil {
		return 0, 0, false
	}
	meta.RLock()
	defer meta.RUnlock()
	current = len(meta.Sharding.Physical)
	for _, name := range incoming {
		if _, exists := meta.Sharding.Physical[name]; !exists {
			additions++
		}
	}
	return current, additions, true
}

// rejectCaseVariantTenants refuses, in request order, every name in names that tenantCaseConflicts refuses.
func (s *schema) rejectCaseVariantTenants(class string, names []string) error {
	meta := s.metaClass(class)
	if meta == nil {
		// A class create appended between this check and this add would apply
		// before it, and could hold a case variant of these names.
		return fmt.Errorf("%w: %s", ErrClassNotFound, class)
	}
	meta.RLock()
	defer meta.RUnlock()
	if mt := meta.Class.MultiTenancyConfig; mt == nil || !mt.Enabled {
		return nil
	}

	conflicts := tenantCaseConflicts(class, meta.Sharding.Physical, meta.caseKeys, names)
	if len(conflicts) == 0 {
		return nil
	}
	return RefuseTenants(names, conflicts)
}

// maxRefusedTenants bounds the names one refusal lists, which keeps the gRPC status a
// forwarded refusal travels in well under gRPC's default 16 MiB limit.
const maxRefusedTenants = 10_000

// RefuseTenants refuses, in the order of names, every name conflicts holds an error for,
// once each, listing at most maxRefusedTenants. It deletes the refused names from conflicts.
func RefuseTenants(names []string, conflicts map[string]error) *entSchema.RefusedTenantsError {
	refused := make([]entSchema.RefusedTenant, 0, min(len(conflicts), maxRefusedTenants))
	omitted := 0
	for _, name := range names {
		err, ok := conflicts[name]
		if !ok {
			continue
		}
		delete(conflicts, name)
		if len(refused) == maxRefusedTenants {
			omitted++
			continue
		}
		refused = append(refused, entSchema.RefusedTenant{Name: name, Reason: err.Error()})
	}
	return NewRefusedTenantsError(refused, omitted)
}

// NewRefusedTenantsError refuses, as a bad request, the tenants in refused and omitted more.
func NewRefusedTenantsError(refused []entSchema.RefusedTenant, omitted int) *entSchema.RefusedTenantsError {
	errs := make([]error, len(refused), len(refused)+1)
	for i, r := range refused {
		errs[i] = errors.New(r.Reason)
	}
	if omitted > 0 {
		errs = append(errs, fmt.Errorf("and %d more tenants", omitted))
	}
	return &entSchema.RefusedTenantsError{
		Refused: refused, Omitted: omitted,
		Err: fmt.Errorf("%w: %w", ErrBadRequest, errors.Join(errs...)),
	}
}

// tenantCaseConflicts returns, keyed by name, an error for each name not in physical
// that differs only in letter case from a tenant in physical or from an earlier name.
// Case-insensitive storage maps both spellings to one directory. caseKeys is metaClass.caseKeys.
func tenantCaseConflicts(class string, physical map[string]sharding.Physical, caseKeys map[string]int, names []string) map[string]error {
	var conflicts map[string]error
	refuse := func(name, detail string) {
		if conflicts == nil {
			conflicts = make(map[string]error)
		}
		conflicts[name] = tenantCaseConflictError(class, name, detail)
	}

	var newByLower map[string]string
	for _, name := range names {
		if _, ok := physical[name]; ok {
			// This is a re-send, even for one spelling of an existing case-variant pair. Appended
			// after a pending delete of that spelling, it recreates the pair, which is too rare to track.
			continue
		}
		lower := LowerTenantName(name)
		// A spelling another request holds but has not applied looks new here, so a request mixing
		// it with its variant can have both refused until that apply lands. A retry then succeeds.
		if other, ok := newByLower[lower]; ok {
			if other != name {
				refuse(name, sameRequestDetail)
			}
			continue
		}
		if newByLower == nil {
			newByLower = make(map[string]string, len(names))
		}
		newByLower[lower] = name
	}
	// A lower-case tenant is its own key, so Physical holds it, and caseKeys holds the rest.
	for lower, name := range newByLower {
		if _, ok := physical[lower]; ok || caseKeys[lower] > 0 {
			refuse(name, otherTenantDetail)
		}
	}
	return conflicts
}

// LowerTenantName returns name with its ASCII letters lowered, which two names differing only
// in letter case share. A Unicode fold would match a Kelvin sign to k and refuse an invalid
// name as a case variant.
func LowerTenantName(name string) string {
	for i := 0; i < len(name); i++ {
		if c := name[i]; 'A' <= c && c <= 'Z' {
			b := []byte(name)
			for j := i; j < len(b); j++ {
				if 'A' <= b[j] && b[j] <= 'Z' {
					b[j] += 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return name
}

const (
	otherTenantDetail = "differs only in letter case from another tenant"
	sameRequestDetail = "differs only in letter case from another tenant in the same request"
)

// TenantCaseConflictError refuses tenant name of class as a case variant of another
// tenant. It does not say whether that tenant is applied or in flight.
func TenantCaseConflictError(class, name string) error {
	return tenantCaseConflictError(class, name, otherTenantDetail)
}

func tenantCaseConflictError(class, name, detail string) error {
	return fmt.Errorf("class %q: conflict for tenant %q: already in use or provided multiple times (%s)",
		class, name, detail)
}

func (s *schema) deleteTenants(class string, v uint64, req *command.DeleteTenantsRequest) error {
	ok, meta, _, err := s.multiTenancyEnabled(class)
	if !ok {
		return err
	}
	sc, err := meta.DeleteTenants(req, v)
	if err != nil {
		return err
	}

	for status, count := range sc {
		s.shardsCount.WithLabelValues(status).Sub(float64(count))
	}

	return nil
}

func (s *schema) updateTenants(class string, v uint64, req *command.UpdateTenantsRequest, replicationFSM replicationFSM, preFreezeStatuses map[string]string) error {
	ok, meta, _, err := s.multiTenancyEnabled(class)
	if !ok {
		return err
	}
	sc, err := meta.UpdateTenants(s.nodeID, req, replicationFSM, v, preFreezeStatuses)
	// partial update possible
	for status, count := range sc {
		// count can be positive or negative.
		s.shardsCount.WithLabelValues(status).Add(float64(count))
	}

	return err
}

func (s *schema) updateTenantsProcess(class string, v uint64, req *command.TenantProcessRequest) error {
	ok, meta, _, err := s.multiTenancyEnabled(class)
	if !ok {
		return err
	}

	sc, err := meta.UpdateTenantsProcess(s.nodeID, req, v)
	// partial update possible
	for status, count := range sc {
		// count can be positive or negative.
		s.shardsCount.WithLabelValues(status).Add(float64(count))
	}

	return err
}

func (s *schema) getTenants(class string, tenants []string) ([]*models.Tenant, error) {
	ok, meta, _, err := s.multiTenancyEnabled(class)
	if !ok {
		return nil, err
	}

	// Read tenants using the meta lock guard
	var res []*models.Tenant
	f := func(_ *models.Class, ss *sharding.State) error {
		if len(tenants) == 0 {
			res = make([]*models.Tenant, len(ss.Physical))
			i := 0
			for tenantName, physical := range ss.Physical {
				// Ensure we copy the belongs to nodes array to avoid it being modified
				cpy := make([]string, len(physical.BelongsToNodes))
				copy(cpy, physical.BelongsToNodes)

				res[i] = &models.Tenant{
					Name:           tenantName,
					ActivityStatus: entSchema.ActivityStatus(physical.Status),
				}

				// Increment our result iterator
				i++
			}
		} else {
			res = make([]*models.Tenant, 0, len(tenants))
			for _, tenantName := range tenants {
				if physical, ok := ss.Physical[tenantName]; ok {
					// Ensure we copy the belongs to nodes array to avoid it being modified
					cpy := make([]string, len(physical.BelongsToNodes))
					copy(cpy, physical.BelongsToNodes)
					res = append(res, &models.Tenant{
						Name:           tenantName,
						ActivityStatus: entSchema.ActivityStatus(physical.Status),
					})
				}
			}
		}
		return nil
	}
	return res, meta.RLockGuard(f)
}

func (s *schema) States() map[string]types.ClassState {
	s.mu.RLock()
	defer s.mu.RUnlock()

	cs := make(map[string]types.ClassState, len(s.classes))
	for _, c := range s.classes {
		cs[c.Class.Class] = types.ClassState{
			Class:  c.Class,
			Shards: c.Sharding,
		}
	}

	return cs
}

// MetaClasses is thread-safe and returns a deep copy of the meta classes and sharding states
func (s *schema) MetaClasses() map[string]*metaClass {
	s.mu.RLock()
	defer s.mu.RUnlock()

	classesCopy := make(map[string]*metaClass, len(s.classes))
	for k, v := range s.classes {
		v.RLock()
		classesCopy[k] = &metaClass{
			Class:        v.Class,
			ClassVersion: v.ClassVersion,
			Sharding:     v.Sharding.DeepCopy(),
			ShardVersion: v.ShardVersion,
		}
		v.RUnlock()
	}

	return classesCopy
}

func (s *schema) Restore(data []byte, parser Parser) (map[string]bool, error) {
	var classes map[string]*metaClass
	if err := json.Unmarshal(data, &classes); err != nil {
		return nil, fmt.Errorf("restore snapshot: decode json: %w", err)
	}

	if classes == nil {
		classes = make(map[string]*metaClass)
	}

	return s.restore(classes, parser)
}

func (s *schema) RestoreLegacy(data []byte, parser Parser) (map[string]bool, error) {
	snap := snapshot{}
	if err := json.Unmarshal(data, &snap); err != nil {
		return nil, fmt.Errorf("restore snapshot: decode json: %w", err)
	}

	if snap.Classes == nil {
		snap.Classes = make(map[string]*metaClass)
	}

	return s.restore(snap.Classes, parser)
}

// restore reports the classes it dropped, each mapped to whether it has a
// tenant on offloaded storage. Both are resolved before the swap: afterwards
// the schema can no longer answer either question.
func (s *schema) restore(classes map[string]*metaClass, parser Parser) (map[string]bool, error) {
	for _, cls := range classes {
		if err := parser.ParseClass(&cls.Class); err != nil { // should not fail
			return nil, fmt.Errorf("parsing class %q: %w", cls.Class.Class, err) // schema might be corrupted
		}
		cls.Sharding.SetLocalName(s.nodeID)
		cls.indexTenantCase()
	}

	dropped := s.droppedBy(classes)
	s.replaceClasses(classes)
	return dropped, nil
}

// droppedBy returns the classes incoming does not name, each with whether it
// has a tenant on offloaded storage. Only the dropped classes are looked up, so
// a restore that removes nothing costs nothing.
func (s *schema) droppedBy(incoming map[string]*metaClass) map[string]bool {
	s.mu.RLock()
	var names []string
	for name := range s.classes {
		if _, kept := incoming[name]; !kept {
			names = append(names, name)
		}
	}
	s.mu.RUnlock()

	if len(names) == 0 {
		return nil
	}
	dropped := make(map[string]bool, len(names))
	for _, name := range names {
		dropped[name] = s.hasFrozenTenant(name)
	}
	return dropped
}

func (s *schema) RestoreAlias(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.aliases = make(map[string]string)
	if err := json.Unmarshal(data, &s.aliases); err != nil {
		return fmt.Errorf("restore alias: parse json: %w", err)
	}
	return nil
}

func (s *schema) createAlias(class, alias string) error {
	alias = s.canonicalAlias(alias)

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.unsafeAliasExists(alias) {
		return fmt.Errorf("create alias: %s, %w", alias, ErrAliasExists)
	}
	if cls, _ := s.unsafeReadOnlyClass(class); cls == nil {
		return fmt.Errorf("create alias: %s, %w, %s", alias, ErrClassNotFound, class)
	}
	// trying to check if any class exists with passed 'alias' name
	other, isAlias := s.unsafeClassEqual(alias)
	item := "class"
	if isAlias {
		item = "alias"
	}

	if other == alias {
		return fmt.Errorf("create alias: %s %s already exists", item, alias)
	}
	s.aliases[alias] = class
	return nil
}

func (s *schema) replaceAlias(newClass, alias string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.classes[newClass] == nil {
		return fmt.Errorf("replace alias: class %s does not exist", newClass)
	}
	if !s.unsafeAliasExists(alias) {
		return fmt.Errorf("replace alias: alias %s does not exist", alias)
	}
	s.aliases[alias] = newClass
	return nil
}

// unsafeAliasExists is not concurrency-safe! Lock s.aliases before calling
func (s *schema) unsafeAliasExists(alias string) bool {
	for v := range s.aliases {
		if strings.EqualFold(v, alias) {
			return true
		}
	}
	return false
}

// canonicalAlias normalizes an alias name to its stored form. On
// namespaced names ("<ns>:<Name>") only the class portion is uppercased;
// the lowercase namespace prefix is preserved verbatim so namespace-prefix
// matchers (e.g. AliasesInNamespace) and the canonical store key agree.
func (s *schema) canonicalAlias(alias string) string {
	return entSchema.UppercaseClassName(alias)
}

func (s *schema) GetAliasesForClass(class string) []*models.Alias {
	s.mu.RLock()
	defer s.mu.RUnlock()

	res := make([]*models.Alias, 0)
	if class == "" {
		return res
	}
	for alias, className := range s.aliases {
		if className == class {
			res = append(res, &models.Alias{
				Alias: alias,
				Class: className,
			})
		}
	}
	return res
}

func (s *schema) getAliases(alias, class string) map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if alias != "" {
		if className, ok := s.aliases[alias]; ok {
			return map[string]string{alias: className}
		}
	}
	if class != "" {
		aliases := make(map[string]string)
		for aliasName, className := range s.aliases {
			if className == class {
				aliases[aliasName] = className
			}
		}
		return aliases
	}

	// asked for all aliases.
	if alias == "" && class == "" {
		return maps.Clone(s.aliases)
	}
	// if asked for spefic class or alias return nil, meaning not found.
	return nil
}

// cloneAliases returns a copy of the whole alias map, safe to hand to callers
// that read it while the FSM keeps applying alias commands.
func (s *schema) cloneAliases() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return maps.Clone(s.aliases)
}

func (s *schema) ResolveAlias(alias string) string {
	alias = s.canonicalAlias(alias)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.unsafeResolveAlias(alias)
}

func (s *schema) unsafeResolveAlias(alias string) string {
	return s.aliases[alias]
}

func (s *schema) deleteAlias(alias string) error {
	alias = s.canonicalAlias(alias)

	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.aliases, alias)
	// purposefully idempotent
	return nil
}

func (s *schema) unsafeResolveClass(class string) *metaClass {
	return s.classes[class]
}
