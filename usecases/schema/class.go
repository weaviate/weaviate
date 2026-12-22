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
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/entities/modelsext"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	vectorindexcommon "github.com/weaviate/weaviate/entities/vectorindex/common"
	"github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	"github.com/weaviate/weaviate/entities/vectorindex/flat"
	enthfresh "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"golang.org/x/text/unicode/norm"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted/stopwords"
	"github.com/weaviate/weaviate/adapters/repos/db/ttl"
	"github.com/weaviate/weaviate/cluster/proto/api"
	clusterUtils "github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/classcache"
	entcfg "github.com/weaviate/weaviate/entities/config"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/replication"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/tokenizer"
	"github.com/weaviate/weaviate/entities/vectorindex"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/config"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/replica"
	"github.com/weaviate/weaviate/usecases/restrictions"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
	shardingcfg "github.com/weaviate/weaviate/usecases/sharding/config"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

func (h *Handler) GetClass(ctx context.Context, principal *models.Principal, name string) (*models.Class, error) {
	if err := h.Authorizer.Authorize(ctx, principal, authorization.READ, authorization.CollectionsMetadata(name)...); err != nil {
		return nil, err
	}
	name = schema.UppercaseClassName(name)

	cl := h.schemaReader.ReadOnlyClass(name)
	return cl, nil
}

func (h *Handler) GetConsistentClass(ctx context.Context, principal *models.Principal,
	name string, consistency bool,
) (*models.Class, uint64, error) {
	// NOTE: Support getting class via alias name
	// Also we resolve before doing `Authorize` so that Authorizer will work
	// with correct `collectionName` for permissions and errors UX
	resolved, _, err := namespacing.Resolve(principal, h.schemaReader, h.qualifier, name)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %w", ErrValidation, err)
	}
	name = resolved

	if err := h.Authorizer.Authorize(ctx, principal, authorization.READ, authorization.CollectionsMetadata(name)...); err != nil {
		return nil, 0, err
	}

	if consistency {
		vclasses, err := h.schemaManager.ReadOnlyClassesFromLeader(name)
		return vclasses[name].Class, vclasses[name].Version, err
	}
	class, err := h.schemaReader.ReadOnlyClassWithVersion(ctx, name, 0)
	return class, 0, err
}

// GetCachedClass will return the class from the cache if it exists. Note that the context cache
// will likely be at the "request" or "operation" level and not be shared between requests.
// Uses the Handler's getClassMethod to determine how to get the class data.
func (h *Handler) GetCachedClass(ctxWithClassCache context.Context,
	principal *models.Principal, names ...string,
) (map[string]versioned.Class, error) {
	if err := h.Authorizer.Authorize(ctxWithClassCache, principal, authorization.READ, authorization.CollectionsMetadata(names...)...); err != nil {
		return nil, err
	}

	return classcache.ClassesFromContext(ctxWithClassCache, func(names ...string) (map[string]versioned.Class, error) {
		return h.classGetter.getClasses(names)
	}, names...)
}

// GetCachedClassNoAuth will return the class from the cache if it exists. Note that the context cache
// will likely be at the "request" or "operation" level and not be shared between requests.
// Uses the Handler's getClassMethod to determine how to get the class data.
func (h *Handler) GetCachedClassNoAuth(ctxWithClassCache context.Context, names ...string) (map[string]versioned.Class, error) {
	return classcache.ClassesFromContext(ctxWithClassCache, func(names ...string) (map[string]versioned.Class, error) {
		return h.classGetter.getClasses(names)
	}, names...)
}

// AddClass to the schema
func (h *Handler) AddClass(ctx context.Context, principal *models.Principal,
	cls *models.Class,
) (*models.Class, uint64, error) {
	cls.Class = schema.UppercaseClassName(cls.Class)
	cls.Properties = schema.LowercaseAllPropertyNames(cls.Properties)
	clearInternalPropertyFields(cls.Properties...)

	// originalClassName must be passed to validateCanAddClass below: the
	// qualified form ("<ns>:<Class>") fails ValidateClassName because
	// ClassNameRegexCore forbids ":". Removing this capture would reject
	// every legitimate namespaced create. Both the rejection of
	// caller-supplied ":" and the success of the namespaced-create flow are
	// covered by test/acceptance/namespace/collection_alias_test.go.
	originalClassName := cls.Class
	qualified, err := namespacing.QualifyForCreate(principal, h.qualifier, cls.Class, "class")
	if errors.Is(err, namespacing.ErrCreateRequiresNamespace) {
		return nil, 0, authzerrors.NewNamespaceForbidden(principal)
	}
	if err != nil {
		return nil, 0, err
	}
	cls.Class = qualified
	if err := namespacing.QualifyPropertyDataTypes(principal, h.qualifier, cls.Class, cls.Properties); err != nil {
		return nil, 0, err
	}

	if err := h.Authorizer.Authorize(ctx, principal, authorization.CREATE, authorization.CollectionsMetadata(cls.Class)...); err != nil {
		return nil, 0, err
	}

	if cls.ObjectTTLConfig != nil && cls.ObjectTTLConfig.Enabled {
		if err := h.Authorizer.Authorize(ctx, principal, authorization.DELETE, authorization.CollectionsData(cls.Class)...); err != nil {
			return nil, 0, err
		}
	}

	for _, prop := range cls.Properties {
		if err := schema.ValidateReservedPropertyNameIgnoringCase(prop.Name); err != nil {
			return nil, 0, err
		}
		if err := schema.ValidateReservedPropertyNameSuffix(prop.Name); err != nil {
			return nil, 0, err
		}
	}

	// DataType is pre-qualified; used as-is for authz + schema lookup.
	classGetterWithAuth := func(name string) (*models.Class, error) {
		if err := h.Authorizer.Authorize(ctx, principal, authorization.READ, authorization.CollectionsMetadata(name)...); err != nil {
			return nil, err
		}
		return h.schemaReader.ReadOnlyClass(name), nil
	}

	if err := h.setNewClassDefaults(cls, h.config.Replication); err != nil {
		return nil, 0, err
	}

	if err := h.validateCanAddClass(ctx, cls, originalClassName, classGetterWithAuth, true); err != nil {
		return nil, 0, err
	}
	if err := h.validateMuveraSettings(cls, nil); err != nil {
		return nil, 0, err
	}
	// migrate only after validation in completed
	h.migrateClassSettings(cls)

	// Reject explicit desiredCount != 1 before ParseClass replaces the raw
	// map — once parsed we can't distinguish user-asked-for-3 from the
	// NodeCount default.
	if h.config.Namespaces.Enabled {
		if err := rejectExplicitMultiShardOnNamespacedClass(cls.ShardingConfig); err != nil {
			return nil, 0, err
		}
	}

	sent, _ := cls.ShardingConfig.(map[string]any)
	_, countSent := sent["desiredCount"]
	if err := h.parser.ParseClass(cls); err != nil {
		return nil, 0, err
	}

	// This check fails fast on the local schema, which can lag the leader.
	// The authoritative cap check runs in the schema FSM's PreApplyFilter
	// before the AddClass commits.
	limit := h.schemaConfig.MaximumAllowedCollectionsCount.Get()
	if limit != config.DefaultMaximumAllowedCollectionsCount {
		// On namespace-enabled clusters the cap is enforced per namespace.
		// QualifyForCreate above already required principal.Namespace for this
		// flow, so it is the correct selector here.
		countNamespace := ""
		if h.config.Namespaces.Enabled {
			countNamespace = principal.Namespace
		}

		if h.schemaReader.CollectionsCount(countNamespace) >= limit {
			// Migrated from a free-text 422 to a typed 429 / RESOURCE_EXHAUSTED
			// in the usage-limits work; see docs/usage_limits.md for the wire
			// contract.
			return nil, 0, usagelimits.NewLimitExceededError(
				h.errorMessageTemplate(), usagelimits.LimitCollections, int64(limit))
		}
	}

	candidates, err := h.namespaceCandidates(cls.Class, cls.ReplicationConfig.Factor)
	if err != nil {
		return nil, 0, err
	}
	shardingCfg := cls.ShardingConfig.(shardingcfg.Config)
	if !schema.MultiTenancyEnabled(cls) {
		if h.config.Namespaces.Enabled {
			// A namespaced class has one shard, and InitState puts its replicas on
			// the first factor nodes namespaceCandidates returned.
			shardingCfg.DesiredCount = 1
		} else if !countSent && h.parser.defaultShardingCount.Get() <= 0 {
			// One shard per storage node, also for those that are down. They go on the
			// live nodes if those are enough, so that the class works right away.
			shardingCfg.DesiredCount = max(1, len(candidates))
			names := h.clusterState.AllNames()
			live := slices.DeleteFunc(slices.Clone(candidates), func(node string) bool { return !slices.Contains(names, node) })
			if int64(len(live)) >= max(1, cls.ReplicationConfig.Factor) {
				candidates = live
			}
		}
		shardingCfg.DesiredVirtualCount = shardingCfg.DesiredCount * shardingCfg.VirtualPerPhysical
		shardingCfg.ActualCount = shardingCfg.DesiredCount
		shardingCfg.ActualVirtualCount = shardingCfg.DesiredVirtualCount
		cls.ShardingConfig = shardingCfg
	}

	// Per-collection shard cap. Config-time check only — shard count comes
	// straight from the (post-namespace-override) DesiredCount, no live
	// state to consult. Multi-tenant collections set DesiredCount=0 (shards
	// are created per-tenant on demand) so the cap is naturally satisfied
	// for those; the check meaningfully constrains single-tenant
	// configurations only.
	if dv := h.config.UsageLimits.MaxShardsPerCollection; dv != nil {
		shardCap := dv.Get()
		if shardCap >= 0 {
			if shardingCfg.DesiredCount > shardCap {
				return nil, 0, usagelimits.NewLimitExceededError(
					h.errorMessageTemplate(), usagelimits.LimitShards, int64(shardCap))
			}
		}
	}

	if !schema.MultiTenancyEnabled(cls) {
		if err := shardingCfg.ValidateForCreate(); err != nil {
			return nil, 0, err
		}
	}

	shardState, err := sharding.InitState(cls.Class,
		shardingCfg,
		h.clusterState.LocalName(), candidates, cls.ReplicationConfig.Factor,
		schema.MultiTenancyEnabled(cls))
	if err != nil {
		return nil, 0, errors.Wrap(err, "init sharding state")
	}

	defaultQuantization := h.config.DefaultQuantization
	h.enableQuantization(cls, defaultQuantization)

	version, err := h.schemaManager.AddClass(ctx, cls, shardState)
	if err != nil {
		return nil, 0, err
	}
	return cls, version, err
}

// rejectExplicitMultiShardOnNamespacedClass rejects an explicit
// desiredCount != 1. ParseConfig with nodeCount=1 folds default and
// explicit-1 together; anything else came from the user. Parse errors
// fall through to parser.ParseClass below.
func rejectExplicitMultiShardOnNamespacedClass(shardingConfig any) error {
	if _, ok := shardingConfig.(map[string]interface{}); !ok {
		return nil
	}
	cfg, err := shardingcfg.ParseConfig(shardingConfig, 1)
	if err != nil {
		return nil
	}
	if cfg.DesiredCount != 1 {
		return fmt.Errorf("desiredCount is limited to 1 (got %d)", cfg.DesiredCount)
	}
	return nil
}

// namespaceCandidates returns every home node that is a storage candidate, in
// storage-candidate order, or every storage candidate with namespaces disabled.
// It refuses when fewer than factor home nodes are storage candidates.
func (h *Handler) namespaceCandidates(qualifiedClass string, factor int64) ([]string, error) {
	if !h.config.Namespaces.Enabled {
		return h.membership.StorageCandidates(), nil
	}
	factor = max(factor, 1)
	ns := namespacing.NamespaceFromQualified(qualifiedClass)
	if ns == "" {
		return nil, fmt.Errorf("expected namespace-qualified class name, got %q", qualifiedClass)
	}
	logger := h.logger.WithField("namespace", ns)
	refuse := func(entry logrus.FieldLogger, err error) ([]string, error) {
		entry.Warnf("refusing shard placement: %v", err)
		return nil, err
	}
	got, ok := h.namespacesExister.GetNamespace(ns)
	if !ok {
		return refuse(logger, errors.New("namespace not found"))
	}
	if err := h.checkNamespaceFactor(got, factor); err != nil {
		return nil, err
	}
	candidates := h.membership.StorageCandidates()
	placed := got.PlacementNodes(candidates)
	if int64(len(placed)) < factor {
		missing := got.MissingHomeNodes(candidates)
		return refuse(logger.WithField("home_nodes", missing), fmt.Errorf(
			"only %d of the namespace's %d home node(s) are storage candidates, fewer than "+
				"replication factor %d; placement resumes when the others rejoin, or an administrator must "+
				"replace them in its home_nodes",
			len(placed), len(got.HomeNodes), factor))
	}
	return placed, nil
}

// checkNamespaceFactor refuses a factor above the HomeNodes count of ns.
func (h *Handler) checkNamespaceFactor(ns api.Namespace, factor int64) error {
	if err := ns.CheckReplicationFactor(factor, int64(h.config.Replication.MinimumFactor)); err != nil {
		h.logger.WithField("namespace", ns.Name).Warnf("refusing replication factor: %v", err)
		return fmt.Errorf("%w: %w", ErrValidation, err)
	}
	return nil
}

// checkClassFactor runs checkNamespaceFactor against the namespace of
// className, and passes an unqualified class or a namespace not found.
func (h *Handler) checkClassFactor(className string, factor int64) error {
	nsName := namespacing.NamespaceFromQualified(className)
	if nsName == "" {
		return nil
	}
	ns, ok := h.namespacesExister.GetNamespace(nsName)
	if !ok {
		return nil
	}
	return h.checkNamespaceFactor(ns, factor)
}

func (h *Handler) enableQuantization(class *models.Class, defaultQuantization *configRuntime.DynamicValue[string]) {
	compression := defaultQuantization.Get()

	if compression == "" {
		return
	}

	var err error
	// A vector-less class carries no parsed config to quantize, and a class
	// whose named vector was dropped carries none for that entry. Both reach
	// here as a nil interface, so every assertion has to be checked.
	if cfg, ok := class.VectorIndexConfig.(schemaConfig.VectorIndexConfig); ok {
		class.VectorIndexConfig, err = setDefaultQuantization(class.VectorIndexType, cfg, compression)
		if err != nil {
			h.logger.Errorf("error while setting default quantization: %v", err)
		}
	}

	for k, vectorConfig := range class.VectorConfig {
		cfg, ok := vectorConfig.VectorIndexConfig.(schemaConfig.VectorIndexConfig)
		if !ok {
			continue
		}
		vectorConfig.VectorIndexConfig, err = setDefaultQuantization(vectorConfig.VectorIndexType, cfg, compression)
		class.VectorConfig[k] = vectorConfig
		if err != nil {
			h.logger.Errorf("error while setting default quantization: %v", err)
		}
	}
}

func setDefaultQuantization(vectorIndexType string, vectorIndexConfig schemaConfig.VectorIndexConfig, compression string) (schemaConfig.VectorIndexConfig, error) {
	if len(vectorIndexType) == 0 {
		vectorIndexType = vectorindex.DefaultVectorIndexType
	}
	if vectorIndexType == vectorindex.VectorIndexTypeHNSW && vectorIndexConfig.IndexType() == vectorindex.VectorIndexTypeHNSW {
		return hnsw.ParseDefaultQuantization(vectorIndexConfig, compression)
	} else if vectorIndexType == vectorindex.VectorIndexTypeFLAT && vectorIndexConfig.IndexType() == vectorindex.VectorIndexTypeFLAT {
		return flat.ParseDefaultQuantization(vectorIndexConfig, compression)
	} else if vectorIndexType == vectorindex.VectorIndexTypeDYNAMIC && vectorIndexConfig.IndexType() == vectorindex.VectorIndexTypeDYNAMIC {
		return dynamic.ParseDefaultQuantization(vectorIndexConfig, compression)
	}
	return vectorIndexConfig, nil
}

func (h *Handler) RestoreClass(ctx context.Context, d *backup.ClassDescriptor, m map[string]string, overwriteAlias bool, stripNamespaces bool) error {
	// get schema and sharding state
	class := &models.Class{}
	if err := json.Unmarshal(d.Schema, &class); err != nil {
		return fmt.Errorf("unmarshal class schema: %w", err)
	}
	var shardingState sharding.State
	if d.ShardingState != nil {
		err := json.Unmarshal(d.ShardingState, &shardingState)
		if err != nil {
			return fmt.Errorf("unmarshal sharding state: %w", err)
		}
		if err := shardingState.ValidateShardNames(); err != nil {
			return fmt.Errorf("sharding state: %w", err)
		}
	}

	aliases := make([]*models.Alias, 0)
	if d.AliasesIncluded {
		if err := json.Unmarshal(d.Aliases, &aliases); err != nil {
			return fmt.Errorf("unmarshal aliases: %w", err)
		}
	}

	// Strip before RAFT so the propagated class name matches the participant's
	// post-strip staging dir (see usecases/backup/restorer.restoreOne).
	if stripNamespaces {
		class.Class = namespacing.StripQualification(class.Class)
		namespacing.StripPropertyDataTypes(class.Properties)
		for _, alias := range aliases {
			alias.Alias = namespacing.StripQualification(alias.Alias)
		}
		shardingState.IndexID = class.Class
	}

	// Refuse a cross-namespace alias before schemaManager.RestoreClass commits the
	// class and the alias loop below deletes the live alias under overwriteAlias.
	for _, alias := range aliases {
		if err := namespacing.ValidateAliasTarget(alias.Alias, class.Class); err != nil {
			return fmt.Errorf("restore class %s: %w", class.Class, err)
		}
	}

	metric, err := monitoring.GetMetrics().BackupRestoreClassDurations.GetMetricWithLabelValues(class.Class)
	if err == nil {
		timer := prometheus.NewTimer(metric)
		defer timer.ObserveDuration()
	}

	class.Class = schema.UppercaseClassName(class.Class)
	class.Properties = schema.LowercaseAllPropertyNames(class.Properties)

	if err := h.setClassDefaults(class, h.config.Replication); err != nil {
		return err
	}

	// no validation of reference for restore
	classGetterWrapper := func(name string) (*models.Class, error) {
		return h.schemaReader.ReadOnlyClass(name), nil
	}

	err = h.validateClassInvariants(ctx, class, class.Class, classGetterWrapper, true, true)
	if err != nil {
		return err
	}
	// migrate only after validation in completed
	h.migrateClassSettings(class)

	if err := h.parser.ParseClass(class); err != nil {
		return err
	}

	err = shardingState.MigrateShardingStateReplicationFactor()
	if err != nil {
		return fmt.Errorf("error while migrating replication factor: %w", err)
	}
	shardingState.ApplyNodeMapping(m)
	_, err = h.schemaManager.RestoreClass(ctx, class, &shardingState)
	if err != nil {
		return fmt.Errorf("error when trying to restore class: %w", err)
	}

	for _, alias := range aliases {
		resolved := h.schemaReader.ResolveAlias(alias.Alias)

		// Alias do exist and don't want to overwrite
		if resolved != "" && !overwriteAlias {
			continue
		}

		if resolved != "" {
			_, err := h.schemaManager.DeleteAlias(ctx, alias.Alias)
			if err != nil {
				return fmt.Errorf("failed to restore alias for class: delete alias %s failed: %w", alias.Alias, err)
			}
		}

		_, err := h.schemaManager.CreateAlias(ctx, alias.Alias, class)
		if err != nil {
			return fmt.Errorf("failed to restore alias for class: create alias %s failed: %w", alias.Alias, err)
		}
	}

	return nil
}

// DeleteClass from the schema. Aliases are intentionally not resolved
// here: deleting via an alias name must be a no-op on the underlying
// class, otherwise an alias becomes a backdoor to drop its target.
func (h *Handler) DeleteClass(ctx context.Context, principal *models.Principal, class string) error {
	class, err := namespacing.QualifyClass(principal, h.qualifier, class)
	if err != nil {
		return err
	}

	if err := h.Authorizer.Authorize(ctx, principal, authorization.DELETE, authorization.CollectionsMetadata(class)...); err != nil {
		return err
	}

	if _, err := h.schemaManager.DeleteClass(ctx, class); err != nil {
		return err
	}

	return nil
}

func (h *Handler) UpdateClass(ctx context.Context, principal *models.Principal,
	className string, updated *models.Class,
) error {
	className, err := namespacing.QualifyClass(principal, h.qualifier, className)
	if err != nil {
		return err
	}

	// Namespaced callers send the stripped (short) class name in the body
	// after a GET. Qualify it and require it to match the path so a
	// mismatch surfaces explicitly instead of being silently overwritten.
	if updated != nil && namespacing.ConfinedNamespace(principal) != "" {
		qualifiedBody, err := namespacing.QualifyClass(principal, h.qualifier, updated.Class)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrValidation, err)
		}
		if qualifiedBody != className {
			return fmt.Errorf("%w: class name in body %q does not match path %q", ErrValidation, updated.Class, namespacing.StripOwnNamespace(principal, className))
		}
		updated.Class = qualifiedBody
	}
	if updated != nil {
		if err := namespacing.QualifyPropertyDataTypes(principal, h.qualifier, className, updated.Properties); err != nil {
			return fmt.Errorf("%w: %w", ErrValidation, err)
		}
	}

	if err := h.Authorizer.Authorize(ctx, principal, authorization.UPDATE, authorization.CollectionsMetadata(className)...); err != nil || updated == nil {
		return err
	}

	// Require DELETE permission on data when any TTL setting is being changed,
	// but not when the user is updating other collection settings without
	// touching TTL configuration.
	initial := h.schemaReader.ReadOnlyClass(className)
	if initial == nil {
		// Reject here and on a name change so the body's Class field can't
		// redirect the update to a different class.
		return fmt.Errorf("class %q: %w", className, ErrNotFound)
	}
	if updated.Class != initial.Class {
		return fmt.Errorf("class name is immutable: attempted change from %q to %q", initial.Class, updated.Class)
	}
	if ttl.IsTtlConfigChanged(initial.ObjectTTLConfig, updated.ObjectTTLConfig) {
		if err := h.Authorizer.Authorize(ctx, principal, authorization.DELETE, authorization.CollectionsData(className)...); err != nil {
			return err
		}
	}

	// Removing a VectorConfig entry through the generic update is the same
	// surface DeleteClassVectorIndex hardens: dropping a "none"-marked entry
	// performs the drop's schema-visible completion, and dropping a live one
	// discards an index outright. Both demand the drop endpoint's scope
	// (Collections = metadata + data), not metadata-only. The removal diff
	// runs against the LEADER's view: the local replica may lag behind a
	// recently added entry, and diffing against the stale view would let the
	// removal slip past the escalation. A failed leader read fails CLOSED —
	// require the stronger scope rather than guess.
	reference := initial.VectorConfig
	if vclasses, err := h.schemaManager.ReadOnlyClassesFromLeader(className); err != nil {
		if err := h.Authorizer.Authorize(ctx, principal, authorization.UPDATE, authorization.Collections(className)...); err != nil {
			return fmt.Errorf("cannot verify the update against the schema leader; the drop endpoint's scope is required: %w", err)
		}
		reference = nil // escalated unconditionally; nothing left to diff
	} else if vcls, ok := vclasses[className]; ok && vcls.Class != nil {
		reference = vcls.VectorConfig
	}
	for name := range reference {
		if _, ok := updated.VectorConfig[name]; !ok {
			if err := h.Authorizer.Authorize(ctx, principal, authorization.UPDATE, authorization.Collections(className)...); err != nil {
				return err
			}
			break
		}
	}

	return h.updateClass(ctx, className, updated, api.ClassUpdateOriginUser, nil)
}

// UpdateClassInternal updates a class without an authorization check.
func UpdateClassInternal(h *Handler, ctx context.Context, className string, updated *models.Class,
	origin api.ClassUpdateOrigin, field string, more ...string,
) error {
	ctx, cancel := clusterUtils.BoundIfNoDeadline(ctx, h.config.Raft.ConsistencyWaitTimeout)
	defer cancel()
	return h.updateClass(ctx, className, updated, origin, append([]string{field}, more...))
}

func ReplaceClassInternal(h *Handler, ctx context.Context, className string, updated *models.Class, origin api.ClassUpdateOrigin) error {
	return h.updateClass(ctx, className, updated, origin, nil)
}

// keepShardSettings fills the shard settings updated leaves out, which can't
// change. It runs before the RAFT proposal, so nodes of all versions agree.
func keepShardSettings(stored, updated *models.Class) {
	cfg, ok := stored.ShardingConfig.(shardingcfg.Config)
	sent, isMap := updated.ShardingConfig.(map[string]any)
	if !ok || (!isMap && updated.ShardingConfig != nil) {
		return
	}
	filled := map[string]any{"desiredCount": cfg.DesiredCount, "virtualPerPhysical": cfg.VirtualPerPhysical}
	maps.Copy(filled, sent)
	updated.ShardingConfig = filled
}

func (h *Handler) updateClass(ctx context.Context, className string, updated *models.Class, origin api.ClassUpdateOrigin, fields []string) error {
	cur := h.schemaReader.ReadOnlyClass(className)

	// An update body that omits the legacy vector fields is still validated
	// against a stored class that has them, so it needs those defaults filled
	// in even though the body alone no longer asks for a legacy index. The
	// stored class decides: an omitting body passes when the defaults match
	// what is stored and trips the immutability check when they don't, which
	// is what it has always done.
	if cur != nil && !hasTargetVectors(updated) && modelsext.ClassHasLegacyVectorIndex(cur) {
		h.setLegacyVectorDefaults(updated)
	}

	// make sure unset optionals on 'updated' don't lead to an error, as all
	// optionals would have been set with defaults on the initial already
	if err := h.setClassDefaults(updated, h.config.Replication); err != nil {
		return err
	}

	// A vector-less class (created without any vector, or its last named
	// vector dropped) keeps its legacy fields genuinely empty. The defaults
	// above never fill them for such a class, so any legacy field set here
	// came from the caller. Reject it: silently dropping it would answer 200
	// to a change that was never made. A class-level index cannot be added
	// after creation; a named vector can.
	if cur != nil && modelsext.IsVectorlessUpdate(cur, updated) && modelsext.ClassHasLegacyVectorIndex(updated) {
		return fmt.Errorf("%w: collection %q has no vector index: a class-level vectorizer or vector index "+
			"cannot be added through an update, add a named vector instead", ErrValidation, className)
	}

	if updated.ReplicationConfig != nil {
		if err := replication.ValidateAsyncConfig(updated.ReplicationConfig.AsyncConfig); err != nil {
			return fmt.Errorf("async replication config: %w", err)
		}
	}

	if ttlConfig, _, err := ttl.ValidateObjectTTLConfig(updated, true, h.config); err != nil {
		return fmt.Errorf("ObjectTTLConfig: %w", err)
	} else {
		updated.ObjectTTLConfig = ttlConfig
	}

	if cur != nil {
		keepShardSettings(cur, updated)
	}
	if err := h.parser.ParseClass(updated); err != nil {
		return err
	}

	// ideally, these calls would be encapsulated in ParseClass but ParseClass is
	// used in many different areas of the codebase that may cause BC issues with the
	// new validation logic. Issue ref: gh-5860
	// As our testing becomes more comprehensive, we can move these calls into ParseClass
	if err := h.parser.parseModuleConfig(updated); err != nil {
		return fmt.Errorf("parse module config: %w", err)
	}

	if err := h.parser.parseVectorConfig(updated); err != nil {
		return fmt.Errorf("parse vector config: %w", err)
	}

	// Initial class is read up-front for the grandfather-on-tighten skip
	// in validateVectorSettingsAgainst.
	initial := h.schemaReader.ReadOnlyClass(className)

	if err := rejectVectorIndexTypeNone(initial, updated); err != nil {
		vclasses, qErr := h.schemaManager.ReadOnlyClassesFromLeader(className)
		if qErr != nil {
			return err
		}
		consistent, ok := vclasses[className]
		if !ok || consistent.Class == nil {
			return err
		}
		if err := rejectVectorIndexTypeNone(consistent.Class, updated); err != nil {
			return err
		}
	}

	if err := h.validateVectorSettingsAgainst(updated, initial); err != nil {
		return err
	}

	if err := h.validateMuveraSettings(updated, initial); err != nil {
		return err
	}

	if initial != nil {
		_, err := validateUpdatingMT(initial, updated)
		if err != nil {
			return err
		}

		initialRF := initial.ReplicationConfig.Factor
		updatedRF := updated.ReplicationConfig.Factor

		if updatedRF <= 0 {
			return fmt.Errorf("replication factor must be at least 1, got %d", updatedRF)
		}

		if initialRF < updatedRF {
			// checkClassFactor goes first, so the caller gets its error rather than
			// the loop's "not enough replicas in shard" one. The loop alone passes an
			// MT class with no tenants.
			if err := h.checkClassFactor(className, updatedRF); err != nil {
				return err
			}
			var shardingState *sharding.State
			h.schemaReader.Read(className, true, func(c *models.Class, s *sharding.State) error {
				stateCopy := s.DeepCopy()
				shardingState = &stateCopy
				return nil
			})

			if shardingState == nil {
				return fmt.Errorf("sharding state not found for class %q", className)
			}

			for _, physical := range shardingState.Physical {
				if int64(len(physical.BelongsToNodes)) < updatedRF {
					return fmt.Errorf("not enough replicas in shard %q to increase replication factor to %d for class %q", physical.Name, updatedRF, className)
				}
			}
		}

		if err := rejectUnknownModules(h.parser.modules, initial, updated); err != nil {
			return err
		}

		allowed := mutableSettingsChanges(h.parser.modules, initial, updated)
		if err := validateImmutableFields(initial, updated, h.parser.modules, allowed); err != nil {
			return err
		}
		if err := h.validateChangedModuleConfigs(ctx, initial, updated); err != nil {
			return err
		}
	}
	// A nil sharding state means that the sharding state will not be updated.
	var err error
	if len(fields) == 0 {
		_, err = h.schemaManager.ReplaceClass(ctx, updated, nil, origin)
	} else {
		_, err = h.schemaManager.UpdateClass(ctx, updated, nil, origin, fields[0], fields[1:]...)
	}
	return err
}

// UpdatePropertyInternal updates a single property via the UpdateProperty RAFT
// command, bypassing the property immutability validation that UpdateClass
// enforces. This is intended for internal migrations that need to change
// property-level indexing fields (e.g., IndexRangeFilters) after building new
// indexes at runtime.
//
// Replication contract: this call synchronously awaits RAFT replication and
// local FSM apply before returning a nil error. The path is:
//
//	h.schemaManager.UpdateProperty (cluster/raft_apply_endpoints.go:113)
//	  → Raft.Execute (cluster/raft_apply_endpoints.go:296)
//	      // leader:   Store.Execute (cluster/store_apply.go:27) which calls
//	      //           raft.Apply(...) and blocks on fut.Error() + fut.Response()
//	      // follower: cl.Apply (cluster/rpc/client.go:194) forwards to the
//	      //           leader via gRPC and waits for the leader's response
//
// hashicorp/raft's ApplyFuture resolves only after the entry has been
// committed (quorum-acknowledged) AND applied to the local FSM. A nil error
// therefore implies the update is durable across a leader failover. Callers
// such as reindex strategies' OnMigrationComplete rely on this guarantee to
// flip schema flags (e.g. IndexFilterable=true) after a bucket swap without
// risking a silent loss of the schema change.
// UpdatePropertyInternal updates a single property via the UpdateProperty RAFT
// path. When `fields` is non-empty, the FSM merges ONLY the listed property
// fields onto the existing property; the rest are kept from the current class
// state. This closes the TOCTOU race where two reindex strategies that touch
// disjoint fields could clobber each other on RAFT apply. An empty `fields`
// preserves the legacy "replace every field" semantics, matching the public
// schema-update path.
//
// See cluster/proto/api.PropertyField* for the field tag constants.
func UpdatePropertyInternal(h *Handler, ctx context.Context, className string, prop *models.Property,
	fields ...string,
) error {
	setPropertyDefaults(prop)
	_, err := h.schemaManager.UpdateProperty(ctx, className, prop, fields...)
	return err
}

// UpdatePropertyInternalFromMigration is the migration-completion
// variant of [UpdatePropertyInternal]. It routes the RAFT command
// through [SchemaManager.UpdatePropertyFromMigration], which sets the
// [api.UpdatePropertyRequest.FromInFlightMigration] flag so the schema
// FSM checks it with MutationGuard.CheckMigrationPropertyUpdate. The flag
// also lets the update through while its namespace is not active.
//
// Used by the reindex provider's
// [adapters/repos/db.applyPerPropertySchemaUpdate] from the scheduler's
// OnTaskCompleted dispatch. Public-API callers (REST / gRPC handlers)
// must continue to call [UpdatePropertyInternal] (or
// h.schemaManager.UpdateProperty directly) so the MutationGuard
// applies to external mutations.
//
// Returns only after the local FSM has applied the update.
func UpdatePropertyInternalFromMigration(h *Handler, ctx context.Context, className string, run api.MigrationRun,
	prop *models.Property, fields ...string,
) error {
	ctx, cancel := clusterUtils.BoundIfNoDeadline(ctx, h.config.Raft.ConsistencyWaitTimeout)
	defer cancel()
	setPropertyDefaults(prop)
	version, err := h.schemaManager.UpdatePropertyFromMigration(ctx, className, run, prop, fields...)
	if err != nil {
		return err
	}
	return h.schemaReader.WaitForUpdate(ctx, version)
}

func (m *Handler) setNewClassDefaults(class *models.Class, globalCfg replication.GlobalConfig) error {
	if class.ShardingConfig != nil && schema.MultiTenancyEnabled(class) {
		return fmt.Errorf("cannot have both shardingConfig and multiTenancyConfig")
	} else if class.MultiTenancyConfig == nil {
		class.MultiTenancyConfig = &models.MultiTenancyConfig{}
	} else if class.MultiTenancyConfig.Enabled {
		class.ShardingConfig = shardingcfg.Config{DesiredCount: 0} // tenant shards will be created dynamically
	}

	if err := m.setClassDefaults(class, globalCfg); err != nil {
		return err
	}

	if class.ReplicationConfig == nil {
		class.ReplicationConfig = &models.ReplicationConfig{
			Factor:           int64(m.config.Replication.MinimumFactor),
			DeletionStrategy: models.ReplicationConfigDeletionStrategyTimeBasedResolution,
		}
		return nil
	}

	if class.ReplicationConfig.DeletionStrategy == "" {
		class.ReplicationConfig.DeletionStrategy = models.ReplicationConfigDeletionStrategyTimeBasedResolution
	}

	return nil
}

// setLegacyVectorDefaults fills the class-level vector fields from the global
// defaults. Whether a class is entitled to a legacy index at all is the
// caller's decision — this never creates one for a class that asked for none.
// A legacy index without a vectorizer never gets one: vectorization must be
// asked for explicitly, so it defaults to "none".
func (h *Handler) setLegacyVectorDefaults(class *models.Class) {
	if class.Vectorizer == "" {
		class.Vectorizer = config.VectorizerModuleNone
	}

	if class.VectorIndexType == "" {
		if v := h.config.DefaultVectorIndexType.Get(); v != "" {
			class.VectorIndexType = v
		} else {
			class.VectorIndexType = vectorindex.DefaultVectorIndexType
		}
	}

	if h.config.DefaultVectorDistanceMetric != "" {
		if class.VectorIndexConfig == nil {
			class.VectorIndexConfig = map[string]interface{}{"distance": h.config.DefaultVectorDistanceMetric}
		} else if vIdxCfgMap, ok := class.VectorIndexConfig.(map[string]interface{}); ok && vIdxCfgMap["distance"] == nil {
			class.VectorIndexConfig.(map[string]interface{})["distance"] = h.config.DefaultVectorDistanceMetric
		}
	}
}

func (h *Handler) setClassDefaults(class *models.Class, globalCfg replication.GlobalConfig) error {
	// Legacy vector index defaults apply only to a class that already asks for
	// a legacy index by setting one of vectorizer, vectorIndexType or
	// vectorIndexConfig. A class that configures no vector at all stays
	// vector-less: the defaults must never be what creates the index.
	if modelsext.ClassHasLegacyVectorIndex(class) {
		h.setLegacyVectorDefaults(class)
	}

	// apply default vector index type to named vectors
	for name, vectorConfig := range class.VectorConfig {
		if vectorConfig.VectorIndexType == "" {
			if v := h.config.DefaultVectorIndexType.Get(); v != "" {
				vectorConfig.VectorIndexType = v
			} else {
				vectorConfig.VectorIndexType = vectorindex.DefaultVectorIndexType
			}
			class.VectorConfig[name] = vectorConfig
		}
	}

	setInvertedConfigDefaults(class)
	for _, prop := range class.Properties {
		setPropertyDefaults(prop)
	}

	if class.ReplicationConfig == nil {
		class.ReplicationConfig = &models.ReplicationConfig{Factor: int64(globalCfg.MinimumFactor)}
	}

	if class.ReplicationConfig.Factor > 0 && class.ReplicationConfig.Factor < int64(globalCfg.MinimumFactor) {
		return fmt.Errorf("invalid replication factor: setup requires a minimum replication factor of %d: got %d",
			globalCfg.MinimumFactor, class.ReplicationConfig.Factor)
	}

	if globalCfg.MaximumFactor > 0 && class.ReplicationConfig.Factor > int64(globalCfg.MaximumFactor) {
		return fmt.Errorf("invalid replication factor: setup caps replication at %d: got %d",
			globalCfg.MaximumFactor, class.ReplicationConfig.Factor)
	}

	if class.ReplicationConfig.Factor < 1 {
		class.ReplicationConfig.Factor = int64(globalCfg.MinimumFactor)
	}

	h.moduleConfig.SetClassDefaults(class)
	return nil
}

func setPropertyDefaults(props ...*models.Property) {
	setPropertyDefaultTokenization(props...)
	setPropertyDefaultIndexing(props...)
	for _, prop := range props {
		setNestedPropertiesDefaults(prop.NestedProperties)
	}
}

// clearInternalPropertyFields nils RAFT-internal per-property fields on
// client-provided properties so they can only be set inside the engine.
// SearchableBlockmax is set only by a migration's cutover; nothing corrects a client value. Create paths only.
func clearInternalPropertyFields(props ...*models.Property) {
	for _, prop := range props {
		if prop != nil {
			prop.SearchableBlockmax = nil
		}
	}
}

func setPropertyDefaultTokenization(props ...*models.Property) {
	for _, prop := range props {
		switch dataType, _ := schema.AsPrimitive(prop.DataType); dataType {
		case schema.DataTypeString, schema.DataTypeStringArray:
			// deprecated as of v1.19, default tokenization was word
			// which will be migrated to text+whitespace
			if prop.Tokenization == "" {
				prop.Tokenization = models.PropertyTokenizationWord
			}
		case schema.DataTypeText, schema.DataTypeTextArray:
			if prop.Tokenization == "" {
				if os.Getenv("DEFAULT_TOKENIZATION") != "" {
					prop.Tokenization = os.Getenv("DEFAULT_TOKENIZATION")
				} else {
					prop.Tokenization = models.PropertyTokenizationWord
				}
			}
		default:
			// tokenization not supported for other data types
		}
	}
}

func setPropertyDefaultIndexing(props ...*models.Property) {
	for _, prop := range props {
		// if IndexInverted is set but IndexFilterable and IndexSearchable are not
		// migrate IndexInverted later.
		if prop.IndexInverted != nil &&
			prop.IndexFilterable == nil &&
			prop.IndexSearchable == nil &&
			prop.IndexRangeFilters == nil {
			continue
		}

		vTrue := true
		vFalse := false
		if prop.IndexFilterable == nil {
			prop.IndexFilterable = &vTrue
		}
		if prop.IndexSearchable == nil {
			switch dataType, _ := schema.AsPrimitive(prop.DataType); dataType {
			case schema.DataTypeString, schema.DataTypeStringArray:
				// string/string[] are migrated to text/text[] later,
				// at this point they are still valid data types, therefore should be handled here
				prop.IndexSearchable = &vTrue
			case schema.DataTypeText, schema.DataTypeTextArray:
				prop.IndexSearchable = &vTrue
			default:
				prop.IndexSearchable = &vFalse
			}
		}
		if prop.IndexRangeFilters == nil {
			prop.IndexRangeFilters = &vFalse
		}
	}
}

func setNestedPropertiesDefaults(properties []*models.NestedProperty) {
	for _, property := range properties {
		primitiveDataType, isPrimitive := schema.AsPrimitive(property.DataType)
		nestedDataType, isNested := schema.AsNested(property.DataType)

		setNestedPropertyDefaultTokenization(property, primitiveDataType, nestedDataType, isPrimitive, isNested)
		setNestedPropertyDefaultIndexing(property, primitiveDataType, nestedDataType, isPrimitive, isNested)

		if isNested {
			setNestedPropertiesDefaults(property.NestedProperties)
		}
	}
}

func setNestedPropertyDefaultTokenization(property *models.NestedProperty,
	primitiveDataType, nestedDataType schema.DataType,
	isPrimitive, isNested bool,
) {
	if property.Tokenization == "" && isPrimitive {
		switch primitiveDataType {
		case schema.DataTypeText, schema.DataTypeTextArray:
			property.Tokenization = models.NestedPropertyTokenizationWord
		default:
			// do nothing
		}
	}
}

func setNestedPropertyDefaultIndexing(property *models.NestedProperty,
	primitiveDataType, nestedDataType schema.DataType,
	isPrimitive, isNested bool,
) {
	vTrue := true
	vFalse := false

	if property.IndexFilterable == nil {
		property.IndexFilterable = &vTrue

		if isPrimitive && (primitiveDataType == schema.DataTypeBlob || primitiveDataType == schema.DataTypeBlobHash) {
			property.IndexFilterable = &vFalse
		}
	}

	if property.IndexSearchable == nil {
		property.IndexSearchable = &vFalse

		if isPrimitive {
			switch primitiveDataType {
			case schema.DataTypeText, schema.DataTypeTextArray:
				property.IndexSearchable = &vTrue
			default:
				// do nothing
			}
		}
	}

	if property.IndexRangeFilters == nil {
		property.IndexRangeFilters = &vFalse
	}
}

func (h *Handler) migrateClassSettings(class *models.Class) {
	for _, prop := range class.Properties {
		migratePropertySettings(prop)
	}
}

func migratePropertySettings(props ...*models.Property) {
	migratePropertyDataTypeAndTokenization(props...)
	migratePropertyIndexInverted(props...)
}

// as of v1.19 DataTypeString and DataTypeStringArray are deprecated
// here both are changed to Text/TextArray
// and proper, backward compatible tokenization
func migratePropertyDataTypeAndTokenization(props ...*models.Property) {
	for _, prop := range props {
		switch dataType, _ := schema.AsPrimitive(prop.DataType); dataType {
		case schema.DataTypeString:
			prop.DataType = schema.DataTypeText.PropString()
		case schema.DataTypeStringArray:
			prop.DataType = schema.DataTypeTextArray.PropString()
		default:
			// other types need no migration and do not support tokenization
			continue
		}

		switch prop.Tokenization {
		case models.PropertyTokenizationWord:
			prop.Tokenization = models.PropertyTokenizationWhitespace
		case models.PropertyTokenizationField:
			// stays field
		}
	}
}

// as of v1.19 IndexInverted is deprecated and replaced with
// IndexFilterable (set inverted index)
// and IndexSearchable (map inverted index with term frequencies;
// therefore applicable only to text/text[] data types)
func migratePropertyIndexInverted(props ...*models.Property) {
	vFalse := false

	for _, prop := range props {
		// if none of new options is set, use inverted settings
		if prop.IndexInverted != nil &&
			prop.IndexFilterable == nil &&
			prop.IndexSearchable == nil &&
			prop.IndexRangeFilters == nil {
			prop.IndexFilterable = prop.IndexInverted
			switch dataType, _ := schema.AsPrimitive(prop.DataType); dataType {
			// string/string[] are already migrated into text/text[], can be skipped here
			case schema.DataTypeText, schema.DataTypeTextArray:
				prop.IndexSearchable = prop.IndexInverted
			default:
				prop.IndexSearchable = &vFalse
			}
			prop.IndexRangeFilters = &vFalse
		}
		// new options have precedence so inverted can be reset
		prop.IndexInverted = nil
	}
}

func (h *Handler) validateProperty(
	class *models.Class, existingPropertyNames map[string]bool,
	relaxCrossRefValidation bool, classGetterWithAuth func(string) (*models.Class, error), props ...*models.Property,
) error {
	for _, property := range props {
		if _, err := schema.ValidatePropertyName(property.Name); err != nil {
			return err
		}

		if err := schema.ValidateReservedPropertyName(property.Name); err != nil {
			return err
		}

		if existingPropertyNames[strings.ToLower(property.Name)] {
			return fmt.Errorf("class %q: conflict for property %q: already in use or provided multiple times", class.Class, property.Name)
		}

		// Validate data type of property.
		propertyDataType, err := schema.FindPropertyDataTypeWithRefsAndAuth(classGetterWithAuth, property.DataType,
			relaxCrossRefValidation, schema.ClassName(class.Class))
		if err != nil {
			return fmt.Errorf("property '%s': invalid dataType: %v: %w", property.Name, property.DataType, err)
		}

		var userPresets map[string][]string
		if class.InvertedIndexConfig != nil {
			userPresets = class.InvertedIndexConfig.StopwordPresets
		}

		if propertyDataType.IsNested() {
			if err := validateNestedProperties(property.NestedProperties, property.Name, userPresets); err != nil {
				return err
			}
		} else {
			if len(property.NestedProperties) > 0 {
				return fmt.Errorf("property '%s': nestedProperties not allowed for data types other than object/object[]",
					property.Name)
			}
		}

		if err := h.validatePropertyTokenization(property.Tokenization, propertyDataType); err != nil {
			return err
		}

		if err := validatePropertyProcessing(property, propertyDataType, userPresets); err != nil {
			return err
		}

		if err := h.validatePropertyIndexing(property); err != nil {
			return err
		}

		if err := h.validatePropModuleConfig(class, property); err != nil {
			return err
		}
	}

	return nil
}

func setInvertedConfigDefaults(class *models.Class) {
	if class.InvertedIndexConfig == nil {
		class.InvertedIndexConfig = &models.InvertedIndexConfig{}
	}
	// Set the default only when not already true. This ensures that:
	//  - New classes get the default (config.DefaultUsingBlockMaxWAND).
	//  - Migrated classes that set UsingBlockMaxWAND=true explicitly are
	//    not reverted back to false when the default is false.
	if !class.InvertedIndexConfig.UsingBlockMaxWAND {
		class.InvertedIndexConfig.UsingBlockMaxWAND = config.DefaultUsingBlockMaxWAND
	}

	if class.InvertedIndexConfig.CleanupIntervalSeconds == 0 {
		class.InvertedIndexConfig.CleanupIntervalSeconds = config.DefaultCleanupIntervalSeconds
	}

	if class.InvertedIndexConfig.Bm25 == nil {
		class.InvertedIndexConfig.Bm25 = &models.BM25Config{
			K1: config.DefaultBM25k1,
			B:  config.DefaultBM25b,
		}
	}

	if class.InvertedIndexConfig.Stopwords == nil {
		class.InvertedIndexConfig.Stopwords = &models.StopwordConfig{
			Preset: stopwords.EnglishPreset,
		}
	}
}

// validateCanAddClass runs heavy creation-time validation. originalName is
// the raw user-supplied short class name; ValidateClassName must see it
// rather than the qualified form because ClassNameRegexCore forbids ":".
func (h *Handler) validateCanAddClass(ctx context.Context, class *models.Class, originalName string, classGetterWithAuth func(string) (*models.Class, error),
	relaxCrossRefValidation bool,
) error {
	if modelsext.ClassHasLegacyVectorIndex(class) && len(class.VectorConfig) > 0 {
		return fmt.Errorf("creating a class with both a class level vector index and named vectors is forbidden")
	}

	// Reject any vector config entry with the "none" sentinel on a brand-new
	// class. The "none" type is an internal marker set only by the
	// DeleteClassVectorIndex API for previously-existing indexes.
	for name, cfg := range class.VectorConfig {
		if modelsext.IsVectorIndexDropped(cfg) {
			return fmt.Errorf("vector %q: cannot create a new class with vectorIndexType %q; "+
				"this is an internal sentinel for dropped indexes", name, cfg.VectorIndexType)
		}
	}

	return h.validateClassInvariants(ctx, class, originalName, classGetterWithAuth, relaxCrossRefValidation, false)
}

// rejectVectorIndexTypeNone rejects a client update that newly introduces the
// dropped-index sentinel (VectorIndexType=="none"); an existing "none" may
// persist. That marker is set only server-side by DeleteClassVectorIndex.
func rejectVectorIndexTypeNone(prev, next *models.Class) error {
	if next == nil {
		return nil
	}
	for name, nextCfg := range next.VectorConfig {
		if !modelsext.IsVectorIndexDropped(nextCfg) {
			continue
		}
		if prev != nil {
			if prevCfg, ok := prev.VectorConfig[name]; ok && modelsext.IsVectorIndexDropped(prevCfg) {
				continue
			}
		}
		return fmt.Errorf("vector %q: vectorIndexType %q is an internal sentinel for "+
			"dropped indexes and cannot be set through a class update; use the drop "+
			"vector index API instead", name, modelsext.VectorIndexTypeNone)
	}
	if prev == nil {
		return nil
	}
	// The reverse direction is equally off-limits: flipping a dropped entry
	// back to a live type would resurrect a schema entry whose data and index
	// files the cleanup already strips (schema/data desync), cancel the drop
	// out from under its task, and dodge the Collections-scope escalation
	// that guards the drop surface. Re-creation is key-absent → new entry,
	// only possible after finalize frees the name.
	for name, prevCfg := range prev.VectorConfig {
		if !modelsext.IsVectorIndexDropped(prevCfg) {
			continue
		}
		if nextCfg, ok := next.VectorConfig[name]; ok && !modelsext.IsVectorIndexDropped(nextCfg) {
			return fmt.Errorf("vector %q: a dropped index entry cannot be revived to a live "+
				"type through a class update; the drop completes via its cleanup task — "+
				"re-create the vector after it finishes", name)
		}
	}
	return nil
}

// validateClassInvariants checks a class on create and on backup restore.
// restoring skips the create/update-only vector index checks: a restored
// class was accepted when it was first written and is persisted state, like
// a class parsed at startup, so a limit added since must not refuse it.
func (h *Handler) validateClassInvariants(
	ctx context.Context, class *models.Class, originalName string, classGetterWithAuth func(string) (*models.Class, error),
	relaxCrossRefValidation bool, restoring bool,
) error {
	if _, err := schema.ValidateClassName(originalName); err != nil {
		return err
	}

	existingPropertyNames := map[string]bool{}
	for _, property := range class.Properties {
		if err := h.validateProperty(class, existingPropertyNames, relaxCrossRefValidation, classGetterWithAuth, property); err != nil {
			return err
		}
		existingPropertyNames[strings.ToLower(property.Name)] = true
	}

	if err := h.validateVectorSettingsFor(class, nil, restoring); err != nil {
		return err
	}

	if err := h.moduleConfig.ValidateClass(ctx, class); err != nil {
		return err
	}

	if err := validateMT(class); err != nil {
		return err
	}

	if err := replica.ValidateConfig(class, h.config.Replication); err != nil {
		return err
	}

	if class.ReplicationConfig != nil {
		if err := replication.ValidateAsyncConfig(class.ReplicationConfig.AsyncConfig); err != nil {
			return fmt.Errorf("async replication config: %w", err)
		}
	}

	if ttlConfig, needsInvertedIndexTimestamp, err := ttl.ValidateObjectTTLConfig(class, false, h.config); err != nil {
		return fmt.Errorf("ObjectTTLConfig: %w", err)
	} else {
		class.ObjectTTLConfig = ttlConfig
		if needsInvertedIndexTimestamp {
			if class.InvertedIndexConfig == nil {
				class.InvertedIndexConfig = &models.InvertedIndexConfig{}
			}
			class.InvertedIndexConfig.IndexTimestamps = true
		}
	}

	if err := h.invertedConfigValidator(class.InvertedIndexConfig); err != nil {
		return err
	}

	// all is fine!
	return nil
}

func (h *Handler) validatePropertyTokenization(tokenization string, propertyDataType schema.PropertyDataType) error {
	if propertyDataType.IsPrimitive() {
		primitiveDataType := propertyDataType.AsPrimitive()

		switch primitiveDataType {
		case schema.DataTypeString, schema.DataTypeStringArray:
			// deprecated as of v1.19, will be migrated to DataTypeText/DataTypeTextArray
			switch tokenization {
			case models.PropertyTokenizationField, models.PropertyTokenizationWord:
				return nil
			}
		case schema.DataTypeText, schema.DataTypeTextArray:
			switch tokenization {
			case models.PropertyTokenizationField, models.PropertyTokenizationWord,
				models.PropertyTokenizationWhitespace, models.PropertyTokenizationLowercase,
				models.PropertyTokenizationTrigram:
				return nil
			case models.PropertyTokenizationGse:
				if !entcfg.Enabled(os.Getenv("USE_GSE")) && !entcfg.Enabled(os.Getenv("ENABLE_TOKENIZER_GSE")) {
					return fmt.Errorf("the GSE tokenizer is not enabled; set 'ENABLE_TOKENIZER_GSE' to 'true' to enable")
				}
				if !tokenizer.UseGse {
					return fmt.Errorf("the GSE tokenizer is enabled but failed to load its dictionary; see the startup log")
				}
				return nil
			case models.PropertyTokenizationGseCh:
				if !entcfg.Enabled(os.Getenv("ENABLE_TOKENIZER_GSE_CH")) {
					return fmt.Errorf("the Chinese tokenizer is not enabled; set 'ENABLE_TOKENIZER_GSE_CH' to 'true' to enable")
				}
				if !tokenizer.UseGseCh {
					return fmt.Errorf("the Chinese tokenizer is enabled but failed to load its dictionary; see the startup log")
				}
				return nil
			case models.PropertyTokenizationKagomeKr:
				if !entcfg.Enabled(os.Getenv("ENABLE_TOKENIZER_KAGOME_KR")) {
					return fmt.Errorf("the Korean tokenizer is not enabled; set 'ENABLE_TOKENIZER_KAGOME_KR' to 'true' to enable")
				}
				return nil
			case models.PropertyTokenizationKagomeJa:
				if !entcfg.Enabled(os.Getenv("ENABLE_TOKENIZER_KAGOME_JA")) {
					return fmt.Errorf("the Japanese tokenizer is not enabled; set 'ENABLE_TOKENIZER_KAGOME_JA' to 'true' to enable")
				}
				return nil
			}
		default:
			if tokenization == "" {
				return nil
			}
			return fmt.Errorf("tokenization is not allowed for data type '%s'", primitiveDataType)
		}
		return fmt.Errorf("tokenization '%s' is not allowed for data type '%s'", tokenization, primitiveDataType)
	}

	if tokenization == "" {
		return nil
	}

	if propertyDataType.IsNested() {
		return fmt.Errorf("tokenization is not allowed for object/object[] data types")
	}
	return fmt.Errorf("tokenization is not allowed for reference data type")
}

func (h *Handler) validatePropertyIndexing(prop *models.Property) error {
	if prop.IndexInverted != nil {
		if prop.IndexFilterable != nil || prop.IndexSearchable != nil || prop.IndexRangeFilters != nil {
			return fmt.Errorf("`indexInverted` is deprecated and can not be set together with `indexFilterable`, " + "`indexSearchable` or `indexRangeFilters`")
		}
	}

	dataType, _ := schema.AsPrimitive(prop.DataType)
	if prop.IndexSearchable != nil {
		switch dataType {
		case schema.DataTypeString, schema.DataTypeStringArray:
			// string/string[] are migrated to text/text[] later,
			// at this point they are still valid data types, therefore should be handled here.
			// true or false allowed
		case schema.DataTypeText, schema.DataTypeTextArray:
			// true or false allowed
		default:
			if *prop.IndexSearchable {
				return fmt.Errorf("`indexSearchable` is allowed only for text/text[] data types. " +
					"For other data types set false or leave empty")
			}
		}
	}
	if prop.IndexRangeFilters != nil {
		switch dataType {
		case schema.DataTypeNumber, schema.DataTypeInt, schema.DataTypeDate:
			// true or false allowed
		case schema.DataTypeNumberArray, schema.DataTypeIntArray, schema.DataTypeDateArray:
			// not supported (yet?)
			fallthrough
		default:
			if *prop.IndexRangeFilters {
				return fmt.Errorf("`indexRangeFilters` is allowed only for number/int/date data types. " +
					"For other data types set false or leave empty")
			}
		}
	}

	return nil
}

func validatePropertyProcessing(prop *models.Property, propertyDataType schema.PropertyDataType, userPresets map[string][]string) error {
	// Treat an empty config as absent — some client generators emit
	// "textAnalyzer": {} by default and this should not block creation.
	if prop.TextAnalyzer != nil && !prop.TextAnalyzer.ASCIIFold && len(prop.TextAnalyzer.ASCIIFoldIgnore) == 0 && prop.TextAnalyzer.StopwordPreset == "" {
		prop.TextAnalyzer = nil
	}
	if prop.TextAnalyzer == nil {
		return nil
	}

	// processing only makes sense for text/text[] with searchable index
	if !propertyDataType.IsPrimitive() {
		return fmt.Errorf("property '%s': processing options are only allowed for text and text[] data types", prop.Name)
	}

	dt := propertyDataType.AsPrimitive()
	switch dt {
	case schema.DataTypeText, schema.DataTypeTextArray:
		// allowed
	default:
		return fmt.Errorf("property '%s': processing options are only allowed for text and text[] data types, got '%s'", prop.Name, dt)
	}

	if (prop.IndexSearchable == nil || !*prop.IndexSearchable) && (prop.IndexFilterable == nil || !*prop.IndexFilterable) {
		return fmt.Errorf("property '%s': processing options are only allowed for properties with an inverted index, got IndexSearchable=%s and IndexFilterable=%s",
			prop.Name, fmtBoolPtr(prop.IndexSearchable), fmtBoolPtr(prop.IndexFilterable))
	}

	if !prop.TextAnalyzer.ASCIIFold && len(prop.TextAnalyzer.ASCIIFoldIgnore) > 0 {
		return fmt.Errorf("property '%s': asciiFoldIgnore requires asciiFold to be enabled", prop.Name)
	}

	for _, entry := range prop.TextAnalyzer.ASCIIFoldIgnore {
		if utf8.RuneCountInString(norm.NFC.String(entry)) != 1 {
			return fmt.Errorf("property '%s': each asciiFoldIgnore entry must be a single character, got %q",
				prop.Name, entry)
		}
	}

	// explicitly check for support for tokenizers:
	if prop.Tokenization != "" {
		switch prop.Tokenization {
		case models.PropertyTokenizationLowercase,
			models.PropertyTokenizationTrigram,
			models.PropertyTokenizationWord,
			models.PropertyTokenizationWhitespace,
			models.PropertyTokenizationField: // supported tokenizers, do nothing
		default:
			return fmt.Errorf("property '%s': unsupported tokenization '%s'", prop.Name, prop.Tokenization)
		}
	}

	if prop.TextAnalyzer.StopwordPreset != "" {
		if prop.Tokenization != models.PropertyTokenizationWord {
			return fmt.Errorf("property '%s': stopwordPreset is only supported with tokenization %q, got %q",
				prop.Name, models.PropertyTokenizationWord, prop.Tokenization)
		}
		_, builtIn := stopwords.Presets[prop.TextAnalyzer.StopwordPreset]
		_, userDefined := userPresets[prop.TextAnalyzer.StopwordPreset]
		if !builtIn && !userDefined {
			return fmt.Errorf("property '%s': unknown stopword preset %q; must be a built-in preset ('en', 'none') or defined in invertedIndexConfig.stopwordPresets",
				prop.Name, prop.TextAnalyzer.StopwordPreset)
		}
	}

	return nil
}

// validateStopwordPresetsStillReferenced rejects an inverted-index-config
// update that would remove a user-defined stopwordPreset still referenced by
// any (top-level or nested) property's textAnalyzer.stopwordPreset. Without
// this check, the property would silently fall back to no stopwords at query
// time once the preset disappears from the collection config.
func validateStopwordPresetsStillReferenced(properties []*models.Property,
	updatedPresets map[string][]string,
) error {
	check := func(propName, presetName string) error {
		if presetName == "" {
			return nil
		}
		if _, builtIn := stopwords.Presets[presetName]; builtIn {
			return nil
		}
		if _, ok := updatedPresets[presetName]; ok {
			return nil
		}
		return fmt.Errorf("invertedIndexConfig.stopwordPresets: cannot remove preset %q because it is still used by property %q",
			presetName, propName)
	}

	var walkNested func(parentName string, nested []*models.NestedProperty) error
	walkNested = func(parentName string, nested []*models.NestedProperty) error {
		for _, np := range nested {
			if np == nil {
				continue
			}
			fullName := parentName + "." + np.Name
			if np.TextAnalyzer != nil {
				if err := check(fullName, np.TextAnalyzer.StopwordPreset); err != nil {
					return err
				}
			}
			if err := walkNested(fullName, np.NestedProperties); err != nil {
				return err
			}
		}
		return nil
	}

	for _, prop := range properties {
		if prop == nil {
			continue
		}
		if prop.TextAnalyzer != nil {
			if err := check(prop.Name, prop.TextAnalyzer.StopwordPreset); err != nil {
				return err
			}
		}
		if err := walkNested(prop.Name, prop.NestedProperties); err != nil {
			return err
		}
	}
	return nil
}

// validateVectorSettingsAgainst is the AddClass / UpdateClass entry
// point (initial == nil on add). When initial is non-nil, allow-list
// checks for unchanged fields are skipped — operators who tighten
// policy after classes exist can still PUT-update those classes for
// unrelated edits. Per-type correctness (async-indexing for dynamic,
// vectorizer compatibility, etc.) always runs.
func (h *Handler) validateVectorSettingsAgainst(class, initial *models.Class) error {
	return h.validateVectorSettingsFor(class, initial, false)
}

// validateVectorSettingsFor is validateVectorSettingsAgainst with the
// backup-restore case: restoring skips the create/update-only checks
// (validateCreateUpdateOnlyBounds, validateRQDistance). A restored class
// was accepted when it was first written and is persisted state, like a
// class parsed at startup, so a limit added since must not refuse it.
func (h *Handler) validateVectorSettingsFor(class, initial *models.Class, restoring bool) error {
	if err := h.validateNewTargetVectors(class, initial); err != nil {
		return err
	}

	if modelsext.ClassHasLegacyVectorIndex(class) {
		typeUnchanged := initial != nil && initial.VectorIndexType == class.VectorIndexType
		if err := h.validateVectorIndexTypeBasic(class.VectorIndexType); err != nil {
			return err
		}
		if !typeUnchanged {
			if err := h.validateVectorIndexTypeAllowList(class.VectorIndexType, false); err != nil {
				return err
			}
		}

		if err := h.validateVectorizer(class.Vectorizer); err != nil {
			return err
		}

		parsed, err := h.parseLegacyVectorIndexConfig(class)
		if err != nil {
			return err
		}
		if parsed != nil && parsed.IsMultiVector() {
			return errors.New("class.VectorIndexConfig multi vector type index type is only configurable using named vectors")
		}
		if parsed != nil && !restoring {
			var initialParsed schemaConfig.VectorIndexConfig
			if initial != nil {
				initialParsed, _ = h.parseLegacyVectorIndexConfig(initial)
			}
			if err := validateCreateUpdateOnlyBounds(parsed, initialParsed); err != nil {
				return err
			}
			if err := validateRQDistance(parsed, initialParsed); err != nil {
				return err
			}
		}
		// Grandfather: same compression set ⇒ skip the policy check.
		if parsed != nil && !legacyCompressionUnchanged(parsed, initial, h) {
			if err := h.validateAllowedCompression(class.VectorIndexType, parsed); err != nil {
				return err
			}
		}
		if initial == nil && !restoring {
			forDefault := parsed
			if forDefault == nil && class.VectorIndexType != "" {
				forDefault = h.configCreationParses(class.VectorIndexType, class.VectorIndexConfig,
					h.parser.modules.IsMultiVector(class.Vectorizer))
			}
			if forDefault != nil {
				if err := h.validateDefaultCompressionApplies(class.VectorIndexType, forDefault); err != nil {
					return err
				}
			}
		}
	}

	for name, cfg := range class.VectorConfig {
		if modelsext.IsVectorIndexDropped(cfg) {
			continue
		}
		// check only if vectorizer correctly configured (map with single key being vectorizer name)
		// other cases are handled in module config validation
		if vm, ok := cfg.Vectorizer.(map[string]interface{}); ok && len(vm) == 1 {
			for vectorizer := range vm {
				if err := h.validateVectorizer(vectorizer); err != nil {
					return fmt.Errorf("target vector %q: %w", name, err)
				}
			}
		}
		typeUnchanged := false
		if initial != nil {
			if initCfg, ok := initial.VectorConfig[name]; ok && initCfg.VectorIndexType == cfg.VectorIndexType {
				typeUnchanged = true
			}
		}
		if err := h.validateVectorIndexTypeBasic(cfg.VectorIndexType); err != nil {
			return fmt.Errorf("target vector %q: %w", name, err)
		}
		if !typeUnchanged {
			if err := h.validateVectorIndexTypeAllowList(cfg.VectorIndexType, true); err != nil {
				return fmt.Errorf("target vector %q: %w", name, err)
			}
		}

		parsed, err := h.parseNamedVectorIndexConfig(name, cfg)
		if err != nil {
			return err
		}
		if parsed == nil {
			if initial == nil && !restoring {
				isMultiVector := false
				if vm, ok := cfg.Vectorizer.(map[string]interface{}); ok && len(vm) == 1 {
					for vectorizer := range vm {
						isMultiVector = h.parser.modules.IsMultiVector(vectorizer)
					}
				}
				if forDefault := h.configCreationParses(cfg.VectorIndexType, cfg.VectorIndexConfig, isMultiVector); forDefault != nil {
					if err := h.validateDefaultCompressionApplies(cfg.VectorIndexType, forDefault); err != nil {
						return fmt.Errorf("target vector %q: %w", name, err)
					}
				}
			}
			continue
		}
		// Create/update-only hard limits. They must not live in the config
		// parser itself: that also runs on startup, where a persisted
		// out-of-range class must not prevent the node from starting. For
		// the same reason they are skipped on backup restore.
		if !restoring {
			var initialParsed schemaConfig.VectorIndexConfig
			if initial != nil {
				if initCfg, ok := initial.VectorConfig[name]; ok {
					initialParsed, _ = h.parseNamedVectorIndexConfig(name, initCfg)
				}
			}
			if err := validateCreateUpdateOnlyBounds(parsed, initialParsed); err != nil {
				return fmt.Errorf("target vector %q: %w", name, err)
			}
			if err := validateRQDistance(parsed, initialParsed); err != nil {
				return fmt.Errorf("target vector %q: %w", name, err)
			}
		}
		// Grandfather: same VectorIndexType + same compressions on this
		// named-vector entry ⇒ skip the policy check.
		if namedCompressionUnchanged(parsed, name, initial, h) {
			continue
		}
		if err := h.validateAllowedCompression(cfg.VectorIndexType, parsed); err != nil {
			return fmt.Errorf("target vector %q: %w", name, err)
		}
		if initial == nil && !restoring {
			if err := h.validateDefaultCompressionApplies(cfg.VectorIndexType, parsed); err != nil {
				return fmt.Errorf("target vector %q: %w", name, err)
			}
		}
	}
	return nil
}

// validateCreateUpdateOnlyBounds enforces limits that only apply to schema
// writes (AddClass/UpdateClass), never to persisted schemas: startup
// parsing, RAFT log replay or backup restore.
func validateCreateUpdateOnlyBounds(parsed, initialParsed schemaConfig.VectorIndexConfig) error {
	switch uc := parsed.(type) {
	case enthfresh.UserConfig:
		if err := enthfresh.ValidateMultiVectorRequiresMuvera(uc); err != nil {
			return err
		}
		return enthfresh.ValidateMuveraUpperBounds(uc)
	case hnsw.UserConfig:
		var stored *hnsw.UserConfig
		if init, ok := initialParsed.(hnsw.UserConfig); ok {
			stored = &init
		}
		return hnsw.ValidateUpperBounds(uc, stored)
	case dynamic.UserConfig:
		var stored *hnsw.UserConfig
		if init, ok := initialParsed.(dynamic.UserConfig); ok {
			stored = &init.HnswUC
		}
		return hnsw.ValidateUpperBounds(uc.HnswUC, stored)
	}
	return nil
}

// validateRQDistance applies common.ValidateRQDistance to every RQ-capable
// index the config describes: hnsw, flat, and both arms of a dynamic index,
// which compress under the dynamic index's distance. It runs on create and
// update only, never on startup parsing or backup restore. An index whose stored config already
// has RQ enabled is grandfathered: distance and bits are immutable once set,
// so rejecting it would only block unrelated updates.
func validateRQDistance(parsed, initialParsed schemaConfig.VectorIndexConfig) error {
	grandfathered := map[string]bool{}
	for _, arm := range rqArms(initialParsed) {
		grandfathered[arm.name] = arm.enabled
	}
	for _, arm := range rqArms(parsed) {
		if grandfathered[arm.name] {
			continue
		}
		if err := vectorindexcommon.ValidateRQDistance(arm.enabled, arm.distance); err != nil {
			if arm.name != "" {
				return fmt.Errorf("%s: %w", arm.name, err)
			}
			return err
		}
	}
	return nil
}

type rqArm struct {
	name     string // "" for a plain index, "hnsw"/"flat" for a dynamic arm
	enabled  bool
	distance string
}

func rqArms(parsed schemaConfig.VectorIndexConfig) []rqArm {
	switch uc := parsed.(type) {
	case hnsw.UserConfig:
		return []rqArm{{"", uc.RQ.Enabled, uc.Distance}}
	case flat.UserConfig:
		return []rqArm{{"", uc.RQ.Enabled, uc.Distance}}
	case dynamic.UserConfig:
		return []rqArm{
			{"hnsw", uc.HnswUC.RQ.Enabled, uc.Distance},
			{"flat", uc.FlatUC.RQ.Enabled, uc.Distance},
		}
	}
	return nil
}

// validateNewTargetVectors checks each named vector the schema does not store
// yet. Its name must be valid and short enough for its index's file names,
// and its vectorizer must be exactly one module. A stored name that fails these
// is accepted, after confirming it with the leader, so its class can still be
// updated.
func (h *Handler) validateNewTargetVectors(class, initial *models.Class) error {
	stored := map[string]error{}
	for targetVector, cfg := range class.VectorConfig {
		nameErr := h.targetVectorNameError(targetVector, cfg.VectorIndexType)
		if initial != nil {
			if _, ok := initial.VectorConfig[targetVector]; ok {
				if nameErr != nil {
					stored[targetVector] = nameErr
				}
				continue
			}
		}
		if nameErr != nil {
			return nameErr
		}
		if err := schema.ValidateTargetVectorVectorizer(cfg.Vectorizer); err != nil {
			return err
		}
	}
	if len(stored) == 0 {
		return nil
	}

	vclasses, err := h.schemaManager.ReadOnlyClassesFromLeader(class.Class)
	if err != nil {
		return fmt.Errorf("confirm stored named vectors against the schema leader: %w", err)
	}
	var leaderVectorConfig map[string]models.VectorConfig
	if vcls, ok := vclasses[class.Class]; ok && vcls.Class != nil {
		leaderVectorConfig = vcls.VectorConfig
	}
	for targetVector, nameErr := range stored {
		if _, ok := leaderVectorConfig[targetVector]; !ok {
			return nameErr
		}
	}
	return nil
}

// targetVectorNameError returns why targetVector cannot name a new vector with
// an index of indexType, or nil.
func (h *Handler) targetVectorNameError(targetVector, indexType string) error {
	if err := schema.ValidateTargetVectorName(targetVector); err != nil {
		return err
	}
	if maxLen := helpers.MaxTargetVectorNameLen(indexType); len(targetVector) > maxLen {
		return fmt.Errorf("class.VectorConfig target vector name %q is not valid. "+
			"Target vector name should not be longer than %d characters for vector index type %q",
			targetVector, maxLen, indexType)
	}
	return nil
}

// validateMuveraSettings is the strict check of the muvera parameters on AddClass / UpdateClass
// (initial == nil on add). It is kept out of the parser, which also runs on restore and log
// replay of classes persisted before the check existed.
func (h *Handler) validateMuveraSettings(class, initial *models.Class) error {
	if modelsext.ClassHasLegacyVectorIndex(class) {
		parsed, err := h.parseLegacyVectorIndexConfig(class)
		if err != nil {
			return err
		}
		var initialParsed schemaConfig.VectorIndexConfig
		if initial != nil {
			initialParsed, _ = h.parseLegacyVectorIndexConfig(initial)
		}
		if err := validateMuveraConfig(parsed, initialParsed); err != nil {
			return fmt.Errorf("class.VectorIndexConfig: %w", err)
		}
	}

	for name, cfg := range class.VectorConfig {
		if modelsext.IsVectorIndexDropped(cfg) {
			continue
		}
		parsed, err := h.parseNamedVectorIndexConfig(name, cfg)
		if err != nil {
			return err
		}
		var initialParsed schemaConfig.VectorIndexConfig
		if initial != nil {
			if initCfg, ok := initial.VectorConfig[name]; ok && !modelsext.IsVectorIndexDropped(initCfg) {
				initialParsed, _ = h.parseNamedVectorIndexConfig(name, initCfg)
			}
		}
		if err := validateMuveraConfig(parsed, initialParsed); err != nil {
			return fmt.Errorf("target vector %q: %w", name, err)
		}
	}
	return nil
}

// validateMuveraConfig rejects muvera parameters the encoder cannot be built from. An index that
// already runs muvera is not re-validated, so a class persisted with bad values still takes
// unrelated updates, but its parameters cannot change: the encoder is built once from them.
func validateMuveraConfig(updated, initial schemaConfig.VectorIndexConfig) error {
	multivector, ok := multivectorFromIndexConfig(updated)
	if !ok || !multivector.MuveraConfig.Enabled {
		return nil
	}
	muvera := multivector.MuveraConfig

	if initialMultivector, ok := multivectorFromIndexConfig(initial); ok && initialMultivector.MuveraConfig.Enabled {
		previous := initialMultivector.MuveraConfig
		for _, field := range []struct {
			name          string
			previous, new int
		}{
			{"ksim", previous.KSim, muvera.KSim},
			{"dprojections", previous.DProjections, muvera.DProjections},
			{"repetitions", previous.Repetitions, muvera.Repetitions},
		} {
			if field.previous != field.new {
				return fmt.Errorf("muvera %s is immutable: attempted change from \"%d\" to \"%d\"",
					field.name, field.previous, field.new)
			}
		}
		return nil
	}

	if !multivector.Enabled {
		return errors.New("invalid muvera config: muvera requires multivector to be enabled")
	}
	if err := muvera.Validate(); err != nil {
		return fmt.Errorf("invalid muvera config: %w", err)
	}
	return nil
}

func multivectorFromIndexConfig(cfg schemaConfig.VectorIndexConfig) (hnsw.MultivectorConfig, bool) {
	switch c := cfg.(type) {
	case hnsw.UserConfig:
		return c.Multivector, true
	case dynamic.UserConfig:
		return c.HnswUC.Multivector, true
	case enthfresh.UserConfig:
		// hfresh keeps encoding with the parameters it was created with
		return c.Multivector, true
	default:
		return hnsw.MultivectorConfig{}, false
	}
}

// parseLegacyVectorIndexConfig returns the typed VectorIndexConfig for
// the legacy single-vector class, parsing the raw map form on demand.
// Returns nil (without error) when the class carries no legacy config.
func (h *Handler) parseLegacyVectorIndexConfig(class *models.Class) (schemaConfig.VectorIndexConfig, error) {
	if asMap, ok := class.VectorIndexConfig.(map[string]interface{}); ok && len(asMap) > 0 {
		parsed, err := h.parser.parseGivenVectorIndexConfig(class.VectorIndexType, class.VectorIndexConfig, h.parser.modules.IsMultiVector(class.Vectorizer), h.config.DefaultQuantization)
		if err != nil {
			return nil, fmt.Errorf("class.VectorIndexConfig can not parse: %w", err)
		}
		return parsed, nil
	}
	if typed, ok := class.VectorIndexConfig.(schemaConfig.VectorIndexConfig); ok {
		return typed, nil
	}
	return nil, nil
}

// parseNamedVectorIndexConfig parses cfg.VectorIndexConfig on demand —
// UpdateClass arrives already-typed, AddClass arrives as raw maps.
func (h *Handler) parseNamedVectorIndexConfig(name string, cfg models.VectorConfig) (schemaConfig.VectorIndexConfig, error) {
	switch v := cfg.VectorIndexConfig.(type) {
	case schemaConfig.VectorIndexConfig:
		return v, nil
	case map[string]interface{}:
		isMultiVector := false
		if vm, ok := cfg.Vectorizer.(map[string]interface{}); ok && len(vm) == 1 {
			for vectorizer := range vm {
				isMultiVector = h.parser.modules.IsMultiVector(vectorizer)
			}
		}
		p, err := h.parser.parseGivenVectorIndexConfig(cfg.VectorIndexType, v, isMultiVector, h.config.DefaultQuantization)
		if err != nil {
			return nil, fmt.Errorf("target vector %q: parse vector index config: %w", name, err)
		}
		return p, nil
	}
	return nil, nil
}

// legacyCompressionUnchanged reports whether the updated class has the
// same compression set as `initial`'s legacy vector index.
func legacyCompressionUnchanged(updated schemaConfig.VectorIndexConfig, initial *models.Class, h *Handler) bool {
	if initial == nil {
		return false
	}
	initialParsed, err := h.parseLegacyVectorIndexConfig(initial)
	if err != nil || initialParsed == nil {
		return false
	}
	return slices.Equal(
		compressionsFromIndexConfig(updated),
		compressionsFromIndexConfig(initialParsed),
	)
}

// namedCompressionUnchanged is the named-vector analogue of
// legacyCompressionUnchanged. Requires matching VectorIndexType too.
func namedCompressionUnchanged(updated schemaConfig.VectorIndexConfig, name string, initial *models.Class, h *Handler) bool {
	if initial == nil {
		return false
	}
	initCfg, ok := initial.VectorConfig[name]
	if !ok {
		return false
	}
	if initCfg.VectorIndexType != updated.IndexType() {
		return false
	}
	initialParsed, err := h.parseNamedVectorIndexConfig(name, initCfg)
	if err != nil || initialParsed == nil {
		return false
	}
	return slices.Equal(
		compressionsFromIndexConfig(updated),
		compressionsFromIndexConfig(initialParsed),
	)
}

// validateAllowedCompression rejects a class whose explicit compression
// is outside ALLOWED_COMPRESSION_TYPES. hfresh is skipped (no compression
// knobs); the DEFAULT_QUANTIZATION applied later in AddClass is itself
// allow-list-validated at startup.
func (h *Handler) validateAllowedCompression(vectorIndexType string, cfg schemaConfig.VectorIndexConfig) error {
	allow := h.allowedCompressionTypes()
	if allow == nil {
		return nil
	}
	if vectorIndexType == vectorindex.VectorIndexTypeHFresh {
		return nil
	}
	// Dynamic configures HnswUC + FlatUC independently — both must match.
	for _, compression := range compressionsFromIndexConfig(cfg) {
		if !slices.Contains(allow, compression) {
			return restrictions.NewViolationError(
				h.restrictionsErrorMessageTemplate(),
				restrictions.RestrictionCompression,
				compression,
				allow,
			)
		}
	}
	return nil
}

// validateDefaultCompressionApplies covers the gap validateAllowedCompression
// leaves on create. An index with no compression of its own passes it,
// because the server default (always an allowed entry under a compression
// allow-list) fills the gap at creation. The default does not always apply:
// an index type may not take it at all (flat takes only rq-1, rq-8 and bq),
// and an RQ default is skipped on a distance RQ cannot compress. Either way
// the index is created uncompressed. Rather than restate those rules, this
// applies the default to a copy of cfg through setDefaultQuantization, the
// path creation takes, and under an allow-list that does not admit "none"
// rejects the class when an index (or dynamic arm) still ends up with no
// compression, naming the restriction and the cause. Unrestricted servers
// keep creating such indexes uncompressed.
func (h *Handler) validateDefaultCompressionApplies(vectorIndexType string, cfg schemaConfig.VectorIndexConfig) error {
	allow := h.allowedCompressionTypes()
	if allow == nil || slices.Contains(allow, "none") || vectorIndexType == vectorindex.VectorIndexTypeHFresh {
		return nil
	}
	if h.config.DefaultQuantization == nil {
		return nil
	}
	defaultCompression := h.config.DefaultQuantization.Get()
	if defaultCompression == "" {
		return nil
	}
	if len(vectorIndexType) == 0 {
		vectorIndexType = vectorindex.DefaultVectorIndexType
	}
	// The parse error is not needed here: an arm the default could not be
	// applied to is left without compression, which is what is checked.
	applied, _ := setDefaultQuantization(vectorIndexType, cfg, defaultCompression)
	uncompressed := uncompressedArms(applied)
	if len(uncompressed) == 0 {
		return nil
	}
	// Tell the causes apart by the same path: if the default applies to the
	// arm once the distance is one every quantizer supports, the distance
	// was the cause; otherwise the index type cannot take the default.
	onDefaultDistance, _ := setDefaultQuantization(vectorIndexType,
		withDistance(cfg, vectorindexcommon.DefaultDistanceMetric), defaultCompression)
	stillUncompressed := uncompressedArms(onDefaultDistance)

	arm := uncompressed[0]
	v := restrictions.NewViolationError(
		h.restrictionsErrorMessageTemplate(),
		restrictions.RestrictionCompression,
		"none",
		allow,
	)
	where, armType := "", vectorIndexType
	if arm.name != "" {
		where = " on the dynamic index's " + arm.name + " arm"
		armType = arm.name
	}
	if slices.ContainsFunc(stillUncompressed, func(a rqArm) bool { return a.name == arm.name }) {
		v.RenderedMessage += fmt.Sprintf(" No compression is configured%s, and the default compression %q "+
			"cannot be applied to a %s index, so the index would be created uncompressed. Configure an allowed "+
			"compression the %s index supports explicitly, or use an index type %q applies to.",
			where, defaultCompression, armType, armType, defaultCompression)
		return v
	}
	v.RenderedMessage += fmt.Sprintf(" No compression is configured%s, and the default compression %q "+
		"cannot compress distance %q, so the index would be created uncompressed. Use a distance %q supports "+
		"or configure an allowed compression explicitly.", where, defaultCompression, arm.distance, defaultCompression)
	return v
}

// configCreationParses returns the config ParseClass builds, after
// validation, for an index that carries no config of its own: the index
// type's defaults, which the server default is then applied to. nil when
// that parse fails; ParseClass reports the error.
func (h *Handler) configCreationParses(vectorIndexType string, raw interface{}, isMultiVector bool) schemaConfig.VectorIndexConfig {
	parsed, err := h.parser.parseGivenVectorIndexConfig(vectorIndexType, raw, isMultiVector, h.config.DefaultQuantization)
	if err != nil {
		return nil
	}
	return parsed
}

// uncompressedArms lists the indexes in cfg (both arms of a dynamic index,
// under the dynamic index's distance) that have no compression and did not
// opt out of the default with skipDefaultQuantization.
func uncompressedArms(cfg schemaConfig.VectorIndexConfig) []rqArm {
	var out []rqArm
	switch c := cfg.(type) {
	case hnsw.UserConfig:
		if compressionFromHnsw(c) == "" {
			out = append(out, rqArm{"", false, c.Distance})
		}
	case flat.UserConfig:
		if compressionFromFlat(c) == "" {
			out = append(out, rqArm{"", false, c.Distance})
		}
	case dynamic.UserConfig:
		if compressionFromHnsw(c.HnswUC) == "" {
			out = append(out, rqArm{"hnsw", false, c.Distance})
		}
		if compressionFromFlat(c.FlatUC) == "" {
			out = append(out, rqArm{"flat", false, c.Distance})
		}
	}
	return out
}

// withDistance returns a copy of cfg whose distance (the dynamic index's,
// which both arms compress under) is distance.
func withDistance(cfg schemaConfig.VectorIndexConfig, distance string) schemaConfig.VectorIndexConfig {
	switch c := cfg.(type) {
	case hnsw.UserConfig:
		c.Distance = distance
		return c
	case flat.UserConfig:
		c.Distance = distance
		return c
	case dynamic.UserConfig:
		c.Distance = distance
		return c
	}
	return cfg
}

// compressionsFromIndexConfig lists every user-selected compression in
// cfg. HNSW/Flat: 0 or 1 entry. Dynamic: up to 2 (HnswUC + FlatUC).
// "none" appears only when SkipDefaultQuantization is set on a branch —
// that's the explicit opt-out signal.
func compressionsFromIndexConfig(cfg schemaConfig.VectorIndexConfig) []string {
	switch c := cfg.(type) {
	case hnsw.UserConfig:
		if v := compressionFromHnsw(c); v != "" {
			return []string{v}
		}
		return nil
	case flat.UserConfig:
		if v := compressionFromFlat(c); v != "" {
			return []string{v}
		}
		return nil
	case dynamic.UserConfig:
		var out []string
		if v := compressionFromHnsw(c.HnswUC); v != "" {
			out = append(out, v)
		}
		if v := compressionFromFlat(c.FlatUC); v != "" {
			out = append(out, v)
		}
		return out
	default:
		return nil
	}
}

func compressionFromHnsw(c hnsw.UserConfig) string {
	if c.PQ.Enabled {
		return "pq"
	}
	if c.SQ.Enabled {
		return "sq"
	}
	if c.RQ.Enabled {
		if c.RQ.Bits == 1 {
			return "rq-1"
		}
		if c.RQ.Bits == 4 {
			return "rq-4"
		}
		return "rq-8"
	}
	if c.BQ.Enabled {
		return "bq"
	}
	if c.SkipDefaultQuantization {
		return "none"
	}
	return ""
}

func compressionFromFlat(c flat.UserConfig) string {
	if c.PQ.Enabled {
		return "pq"
	}
	if c.SQ.Enabled {
		return "sq"
	}
	if c.RQ.Enabled {
		if c.RQ.Bits == 1 {
			return "rq-1"
		}
		return "rq-8"
	}
	if c.BQ.Enabled {
		return "bq"
	}
	if c.SkipDefaultQuantization {
		return "none"
	}
	return ""
}

func (h *Handler) validateVectorizer(vectorizer string) error {
	if vectorizer == config.VectorizerModuleNone {
		return nil
	}

	if err := h.vectorizerValidator.ValidateVectorizer(vectorizer); err != nil {
		return errors.Wrap(err, "vectorizer")
	}

	return nil
}

// validateVectorIndexTypeBasic is the per-type correctness gate
// (async-indexing for dynamic, known name).
// Runs unconditionally — these are invariants, not policy.
func (h *Handler) validateVectorIndexTypeBasic(vectorIndexType string) error {
	switch vectorIndexType {
	case vectorindex.VectorIndexTypeHNSW, vectorindex.VectorIndexTypeFLAT:
		return nil
	case vectorindex.VectorIndexTypeDYNAMIC:
		if !h.asyncIndexingEnabled {
			return fmt.Errorf("the dynamic index can only be created when async indexing is enabled")
		}
		return nil
	case vectorindex.VectorIndexTypeHFresh:
		return nil
	default:
		return errors.Errorf("unrecognized or unsupported vectorIndexType %q",
			vectorIndexType)
	}
}

// validateVectorIndexTypeAllowList enforces ALLOWED_VECTOR_INDEX_TYPES.
// Split from the basic check because the grandfather skip applies here.
//
// On a named-vector hnsw rejection the message gets an out-of-date-client
// hint: older clients send vectorIndexType="hnsw" implicitly even when
// the user didn't pick it, so a hfresh-only allow-list rejects requests
// the user never thought they made.
func (h *Handler) validateVectorIndexTypeAllowList(vectorIndexType string, forNamedVector bool) error {
	allow := h.allowedVectorIndexTypes()
	if allow == nil {
		return nil
	}
	for _, t := range allow {
		if t == vectorIndexType {
			return nil
		}
	}
	v := restrictions.NewViolationError(
		h.restrictionsErrorMessageTemplate(),
		restrictions.RestrictionVectorIndexType,
		vectorIndexType,
		allow,
	)
	if forNamedVector && vectorIndexType == vectorindex.VectorIndexTypeHNSW {
		v.RenderedMessage += " If you have not explicitly set vectorIndexType=hnsw, your client version is out of date — please update to the latest."
	}
	return v
}

func validateMT(class *models.Class) error {
	enabled := schema.MultiTenancyEnabled(class)
	if !enabled && schema.AutoTenantCreationEnabled(class) {
		return fmt.Errorf("can't enable autoTenantCreation on a non-multi-tenant class")
	}

	if !enabled && schema.AutoTenantActivationEnabled(class) {
		return fmt.Errorf("can't enable autoTenantActivation on a non-multi-tenant class")
	}

	return nil
}

// validateUpdatingMT validates toggling MT and returns whether mt is enabled
func validateUpdatingMT(current, update *models.Class) (enabled bool, err error) {
	enabled = schema.MultiTenancyEnabled(current)
	if schema.MultiTenancyEnabled(update) != enabled {
		if enabled {
			err = fmt.Errorf("disabling multi-tenancy for an existing class is not supported")
		} else {
			err = fmt.Errorf("enabling multi-tenancy for an existing class is not supported")
		}
	} else {
		err = validateMT(update)
	}

	return enabled, err
}

// rejectUnknownModules fails when the update adds a class-level module this
// node does not have, as class create does. A module already stored passes,
// so a class still updates after one of its modules is disabled. It runs
// before the RAFT command and not in the apply, where nodes with different
// modules would disagree.
func rejectUnknownModules(modules modulesProvider, initial, updated *models.Class) error {
	updatedConfig, _ := updated.ModuleConfig.(map[string]any)
	initialConfig, _ := initial.ModuleConfig.(map[string]any)
	for _, module := range slices.Sorted(maps.Keys(updatedConfig)) {
		if _, stored := initialConfig[module]; stored {
			continue
		}
		if !modules.HasModule(module) {
			return fmt.Errorf("module with name %s doesn't exist", module)
		}
	}
	return nil
}

func validateImmutableFields(initial, updated *models.Class, modulesProvider modulesProvider, allowed map[string][]string) error {
	immutableFields := []immutableText{
		{
			name:     "class name",
			accessor: func(c *models.Class) string { return c.Class },
		},
	}

	if err := validateImmutableTextFields(initial, updated, immutableFields...); err != nil {
		return err
	}

	for k, v := range updated.VectorConfig {
		if _, ok := initial.VectorConfig[k]; !ok {
			continue
		}
		initialVecCfg := initial.VectorConfig[k]
		if modelsext.IsVectorIndexDropped(v) || modelsext.IsVectorIndexDropped(initialVecCfg) {
			continue
		}

		// SkipDefaultQuantization and TrackDefaultQuantization must be effectively immutable
		// without enforcing that on the client. We just set these fields to their initial values.
		switch cfg := v.VectorIndexConfig.(type) {
		case hnsw.UserConfig:
			cfgInitial, ok := initialVecCfg.VectorIndexConfig.(hnsw.UserConfig)
			if !ok {
				return errVectorIndexTypeImmutable(k, initialVecCfg.VectorIndexType, v.VectorIndexType)
			}
			cfg.SkipDefaultQuantization = cfgInitial.SkipDefaultQuantization
			cfg.TrackDefaultQuantization = cfgInitial.TrackDefaultQuantization
			v.VectorIndexConfig = cfg
		case flat.UserConfig:
			cfgInitial, ok := initialVecCfg.VectorIndexConfig.(flat.UserConfig)
			if !ok {
				return errVectorIndexTypeImmutable(k, initialVecCfg.VectorIndexType, v.VectorIndexType)
			}
			cfg.SkipDefaultQuantization = cfgInitial.SkipDefaultQuantization
			cfg.TrackDefaultQuantization = cfgInitial.TrackDefaultQuantization
			v.VectorIndexConfig = cfg
		case dynamic.UserConfig:
			cfgInitial, ok := initialVecCfg.VectorIndexConfig.(dynamic.UserConfig)
			if !ok {
				return errVectorIndexTypeImmutable(k, initialVecCfg.VectorIndexType, v.VectorIndexType)
			}
			cfg.HnswUC.SkipDefaultQuantization = cfgInitial.HnswUC.SkipDefaultQuantization
			cfg.HnswUC.TrackDefaultQuantization = cfgInitial.HnswUC.TrackDefaultQuantization
			cfg.FlatUC.SkipDefaultQuantization = cfgInitial.FlatUC.SkipDefaultQuantization
			cfg.FlatUC.TrackDefaultQuantization = cfgInitial.FlatUC.TrackDefaultQuantization
			v.VectorIndexConfig = cfg
		}
		updated.VectorConfig[k] = v

		if !deepEqualVectorizerSettings(initial.VectorConfig[k].Vectorizer, v.Vectorizer) {
			if _, ok := allowed[k]; ok {
				continue
			}

			// There might be module settings that need to be migrated to new names, for example
			// if baseUrl property setting was renamed to baseURL then we need to adjust module settings
			// and migrate baseUrl to baseURL
			// initial shares its maps with the stored schema, so the migration runs on a copy.
			initialVectorizer := structToMap(initial.VectorConfig[k].Vectorizer)
			if modulesProvider.MigrateVectorizerSettings(initialVectorizer, v.Vectorizer) {
				// Module settings have been migrated, let's recheck vectorizer settings
				if deepEqualVectorizerSettings(initialVectorizer, v.Vectorizer) {
					continue
				}
			}

			return fmt.Errorf("vectorizer config of vector %q is immutable for class %s", k, updated.Class)
		}
	}

	// changing indexing not allowed
	compareIndexSetting := func(name string, extractVal func(config *models.InvertedIndexConfig) bool) error {
		initialVal := initial.InvertedIndexConfig != nil && extractVal(initial.InvertedIndexConfig)
		updatedVal := updated.InvertedIndexConfig != nil && extractVal(updated.InvertedIndexConfig)
		if initialVal != updatedVal {
			return fmt.Errorf("%q setting is immutable. Value changed from \"%v\" to \"%v\"", name, initialVal, updatedVal)
		}
		return nil
	}
	if err := compareIndexSetting("indexTimestamp", func(config *models.InvertedIndexConfig) bool { return config.IndexTimestamps }); err != nil {
		return err
	}
	if err := compareIndexSetting("indexNullState", func(config *models.InvertedIndexConfig) bool { return config.IndexNullState }); err != nil {
		return err
	}
	if err := compareIndexSetting("indexPropertyLength", func(config *models.InvertedIndexConfig) bool { return config.IndexPropertyLength }); err != nil {
		return err
	}

	return nil
}

func deepEqualVectorizerSettings(initial, updated any) bool {
	return reflect.DeepEqual(structToMap(initial), structToMap(updated))
}

// mutableSettingsChanges returns the modules whose settings changed in a way the module allows, keyed by target
// vector ("" for the class-level moduleConfig). It must run before MigrateVectorizerSettings overwrites initial.
func mutableSettingsChanges(modulesProvider modulesProvider, initial, updated *models.Class) map[string][]string {
	changes := map[string][]string{}
	collect := func(targetVector string, initialConfig, updatedConfig map[string]any) {
		for module := range updatedConfig {
			initialSettings, _ := initialConfig[module].(map[string]any)
			updatedSettings, _ := updatedConfig[module].(map[string]any)
			if initialSettings != nil && updatedSettings != nil && !reflect.DeepEqual(initialSettings, updatedSettings) &&
				modulesProvider.MutableSettings(module, initialSettings, updatedSettings) {
				changes[targetVector] = append(changes[targetVector], module)
			}
		}
	}

	collect("", structToMap(initial.ModuleConfig), structToMap(updated.ModuleConfig))
	for name, vectorConfig := range updated.VectorConfig {
		initialVectorizer, updatedVectorizer := structToMap(initial.VectorConfig[name].Vectorizer), structToMap(vectorConfig.Vectorizer)
		if len(initialVectorizer) == 1 && len(updatedVectorizer) == 1 {
			collect(name, initialVectorizer, updatedVectorizer)
		}
	}
	return changes
}

// validateChangedModuleConfigs runs module validation on every module config that updated adds or changes: a
// generative or reranker module set or replaced, a module added to the class-level moduleConfig, a vectorizer whose
// settings the module allows to change, and the vectorizer of a named vector the update adds. Settings left as
// initial holds them are not validated again, so a stored class keeps accepting updates that leave them alone.
func (h *Handler) validateChangedModuleConfigs(ctx context.Context, initial, updated *models.Class) error {
	initialModuleConfig, updatedModuleConfig := structToMap(initial.ModuleConfig), structToMap(updated.ModuleConfig)
	addedClassLevelModule := false
	for _, module := range slices.Sorted(maps.Keys(updatedModuleConfig)) {
		if err := h.validateChangedModuleConfig(ctx, updated, module, "", initialModuleConfig, updatedModuleConfig); err != nil {
			return err
		}
		if _, ok := initialModuleConfig[module]; !ok {
			addedClassLevelModule = true
		}
	}
	// Create counts the vectorizers of a class without named vectors, so a module added to its class-level config
	// is checked the same way.
	if addedClassLevelModule && len(updated.VectorConfig) == 0 && updated.Vectorizer != "none" {
		if err := h.moduleConfig.ValidateClassLevelVectorizers(updated); err != nil {
			return err
		}
	}
	for _, targetVector := range slices.Sorted(maps.Keys(updated.VectorConfig)) {
		initialVectorizer := structToMap(initial.VectorConfig[targetVector].Vectorizer)
		updatedVectorizer := structToMap(updated.VectorConfig[targetVector].Vectorizer)
		for _, module := range slices.Sorted(maps.Keys(updatedVectorizer)) {
			if err := h.validateChangedModuleConfig(ctx, updated, module, targetVector, initialVectorizer, updatedVectorizer); err != nil {
				return err
			}
		}
	}
	return nil
}

func (h *Handler) validateChangedModuleConfig(ctx context.Context, updated *models.Class, module, targetVector string,
	initialConfig, updatedConfig map[string]any,
) error {
	vectorizer := targetVector != "" || module == updated.Vectorizer
	if stored, ok := initialConfig[module]; ok && h.storedModuleSettingsUnchanged(module, vectorizer, stored, updatedConfig[module]) {
		return nil
	}
	return h.moduleConfig.ValidateModuleConfig(ctx, updated, module, targetVector)
}

// storedModuleSettingsUnchanged reports whether updated holds the stored settings of module once the update's own
// rewrites are applied to a copy of them. setClassDefaults gives a vectorizer the module's current defaults, and the
// immutability check migrates renamed settings, so a class stored before either still compares equal.
func (h *Handler) storedModuleSettingsUnchanged(module string, vectorizer bool, stored, updated any) bool {
	if reflect.DeepEqual(stored, updated) {
		return true
	}
	baseline := structToMap(stored)
	if baseline == nil {
		baseline = map[string]any{}
	}
	if configurator, ok := h.moduleConfig.GetByName(module).(modulecapabilities.ClassConfigurator); ok && vectorizer {
		for key, value := range configurator.ClassConfigDefaults() {
			if _, set := baseline[key]; !set {
				baseline[key] = value
			}
		}
	}
	storedConfig := map[string]any{module: baseline}
	updatedConfig := structToMap(map[string]any{module: updated})
	h.parser.modules.MigrateVectorizerSettings(storedConfig, updatedConfig)
	return deepEqualVectorizerSettings(storedConfig[module], updatedConfig[module])
}

func structToMap(obj any) (objMap map[string]any) {
	if obj == nil {
		return nil
	}
	data, _ := json.Marshal(obj)  // Convert to a json string
	json.Unmarshal(data, &objMap) // Convert to a map
	return objMap
}

func fmtBoolPtr(b *bool) string {
	if b == nil {
		return "<nil>"
	}
	if *b {
		return "true"
	}
	return "false"
}

type immutableText struct {
	accessor func(c *models.Class) string
	name     string
}

func validateImmutableTextFields(previous, next *models.Class,
	immutables ...immutableText,
) error {
	for _, immutable := range immutables {
		oldField := immutable.accessor(previous)
		newField := immutable.accessor(next)
		if oldField != newField {
			return errors.Errorf("%s is immutable: attempted change from %q to %q",
				immutable.name, oldField, newField)
		}
	}
	return nil
}

func validateLegacyVectorIndexConfigImmutableFields(initial, updated *models.Class) error {
	return validateImmutableTextFields(initial, updated, []immutableText{
		{
			name:     "vectorizer",
			accessor: func(c *models.Class) string { return c.Vectorizer },
		},
		{
			name:     "vector index type",
			accessor: func(c *models.Class) string { return c.VectorIndexType },
		},
	}...)
}
