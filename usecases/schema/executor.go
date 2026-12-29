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
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"

	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/cluster/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/usecases/sharding/remote"
)

var _NUMCPU = runtime.GOMAXPROCS(0)

type executor struct {
	schemaReader local.SchemaReader
	migrator     Migrator

	callbacksLock sync.RWMutex
	callbacks     []func(updatedSchema schema.SchemaWithAliases)

	logger                logrus.FieldLogger
	restoreClassDir       func(class, attemptID string) error
	releaseRestoreAttempt func(attemptID string) error
}

// NewManager creates a new manager
func NewExecutor(migrator Migrator, sr local.SchemaReader,
	logger logrus.FieldLogger, classBackupDir func(class, attemptID string) error,
	releaseRestoreAttempt func(attemptID string) error,
) *executor {
	return &executor{
		migrator:              migrator,
		logger:                logger,
		schemaReader:          sr,
		restoreClassDir:       classBackupDir,
		releaseRestoreAttempt: releaseRestoreAttempt,
	}
}

func (e *executor) Open(ctx context.Context) error {
	return e.migrator.WaitForStartup(ctx)
}

// DropOrphanedClass returns its error, unlike DeleteClass, so the next reload
// can retry a failed drop.
func (e *executor) DropOrphanedClass(ctx context.Context, cls string, hasFrozen bool) error {
	return e.migrator.DropOrphanedClass(ctx, cls, hasFrozen)
}

func (e *executor) WarnUnownedIndexDirs(ctx context.Context, classes []string) {
	e.migrator.WarnUnownedIndexDirs(ctx, classes)
}

// ReloadLocalDB reloads the local database using the latest schema.
func (e *executor) ReloadLocalDB(ctx context.Context, all []api.UpdateClassRequest) error {
	cs := make([]*models.Class, len(all))

	// Tag ctx so the SELF_RECOVERY hook treats these as startup loads of pre-existing classes, not new ones.
	ctx = enterrors.WithStartupDBLoad(ctx)
	g, ctx := enterrors.NewErrorGroupWithContextWrapper(e.logger, ctx)
	g.SetLimit(_NUMCPU * 2)

	var errList error
	var errMutex sync.Mutex

	for i, u := range all {
		i, u := i, u

		g.Go(func() error {
			e.logger.WithField("index", u.Class.Class).Info("reload local index")
			cs[i] = u.Class

			if err := e.migrator.UpdateIndex(ctx, u.Class, u.State); err != nil {
				e.logger.WithField("index", u.Class.Class).
					WithFields(enterrors.DocsLinkFields(err)).
					Errorf("failed to reload local index: %v", err)
				err := fmt.Errorf("failed to reload local index %d: %w", i, err)

				errMutex.Lock()
				errList = errors.Join(errList, err)
				errMutex.Unlock()
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}
	return errList
}

func (e *executor) Close(ctx context.Context) error {
	return e.migrator.Shutdown(ctx)
}

// applyContext is the ctx for work SchemaManager.apply runs: a schema version
// wait on it fails at once instead of waiting for the apply running it.
func applyContext() context.Context {
	return types.WithinApply(context.Background())
}

func (e *executor) AddClass(pl api.AddClassRequest) error {
	ctx := applyContext()
	if err := e.migrator.AddClass(ctx, pl.Class); err != nil {
		return fmt.Errorf("apply add class: %w", err)
	}
	return nil
}

// AddReplicaToShard loads the shard the schema now lists this node as a replica
// of. No replica movement accompanies it, and only a namespace being deleted
// leaves the shard closed.
func (e *executor) AddReplicaToShard(class string, shard string, targetNode string) error {
	if err := e.requireShardReplica(class, shard, targetNode); err != nil {
		return err
	}
	return e.migrator.LoadShardForNewReplica(applyContext(), class, shard)
}

// AddReplicaToShardForMovement loads the target shard of a replica movement.
func (e *executor) AddReplicaToShardForMovement(class string, shard string, targetNode string) error {
	if err := e.requireShardReplica(class, shard, targetNode); err != nil {
		return err
	}
	return e.migrator.LoadShardForMovement(applyContext(), class, shard)
}

// requireShardReplica fails unless the schema already lists targetNode among the
// shard's replicas.
func (e *executor) requireShardReplica(class, shard, targetNode string) error {
	replicas, err := e.schemaReader.ShardReplicas(class, shard)
	if err != nil {
		return fmt.Errorf("error reading replicas for collection %s shard %s: %w", class, shard, err)
	}
	if !slices.Contains(replicas, targetNode) {
		return fmt.Errorf("replica %s does not exists for collection %s shard %s", targetNode, class, shard)
	}
	return nil
}

func (e *executor) DeleteReplicaFromShard(class string, shard string, targetNode string) error {
	ctx := applyContext()
	if replicas, err := e.schemaReader.ShardReplicas(class, shard); err != nil {
		return fmt.Errorf("error reading replicas for collection %s shard %s: %w", class, shard, err)
	} else if slices.Contains(replicas, targetNode) {
		return fmt.Errorf("replica %s exists for collection %s shard %s", targetNode, class, shard)
	}
	return e.migrator.DropShard(ctx, class, shard)
}

func (e *executor) ReconcileAsyncReplicationForShard(class string, shard string) error {
	return e.migrator.ReconcileAsyncReplicationForShard(applyContext(), class, shard)
}

func (e *executor) LoadShard(class string, shard string) {
	ctx := context.Background()
	if err := e.migrator.LoadShardForNewReplica(ctx, class, shard); err != nil {
		e.logger.WithFields(logrus.Fields{
			"action": "load_shard",
			"class":  class,
			"shard":  shard,
		}).WithError(err).Warn("migrator")
	}
}

func (e *executor) ShutdownShard(class string, shard string) {
	ctx := context.Background()
	if err := e.migrator.ShutdownShard(ctx, class, shard); err != nil {
		e.logger.WithFields(logrus.Fields{
			"action": "shutdown_shard",
			"class":  class,
			"shard":  shard,
		}).WithError(err).Warn("migrator")
	}
}

// RestoreClassDir moves a class's staged restore data into place; a non-empty attemptID adopts only that attempt's staging.
// The Raft store invokes it for RESTORE_CLASS.
func (e *executor) RestoreClassDir(class, attemptID string) error {
	return e.restoreClassDir(class, attemptID)
}

// ReleaseRestoreAttempt removes a restore attempt's staging. The Raft store invokes it for RESTORE_ATTEMPT_DONE.
func (e *executor) ReleaseRestoreAttempt(attemptID string) error {
	return e.releaseRestoreAttempt(attemptID)
}

func (e *executor) UpdateClass(req api.UpdateClassRequest) error {
	className := req.Class.Class
	ctx := applyContext()

	if cfg, ok := req.Class.VectorIndexConfig.(schemaConfig.VectorIndexConfig); ok {
		if err := e.migrator.UpdateVectorIndexConfig(ctx, className, cfg); err != nil {
			return fmt.Errorf("vector index config update: %w", err)
		}
	}

	if cfgs := asVectorIndexConfigs(req.Class); cfgs != nil {
		// When a vector index is being dropped, skip UpdateVectorIndexConfigs
		// for the remaining active vectors. A drop operation only clears
		// VectorIndexType/Config for the dropped entry and never modifies
		// active vectors. Re-applying unchanged quantized configs triggers
		// async compression operations that corrupt the schema state in
		// cluster setups.
		hasDroppedVector := false
		for _, vc := range req.Class.VectorConfig {
			if modelsext.IsVectorIndexDropped(vc) {
				hasDroppedVector = true
				break
			}
		}

		if !hasDroppedVector {
			if err := e.migrator.UpdateVectorIndexConfigs(ctx, className, cfgs); err != nil {
				return fmt.Errorf("vector index configs update: %w", err)
			}
		}
	}

	// Detect vector configs that have been explicitly dropped (VectorIndexType
	// set to "none") and drop the corresponding indexes from disk. We read
	// the current vector index names from the DB layer (not the schema, which
	// has already been updated by this point in the RAFT apply flow). Skip the
	// legacy vector (empty string key) — it is not managed through VectorConfig
	// but through the class-level fields.
	// NOTE: We only drop when the config is explicitly marked as dropped
	// (IsVectorIndexDropped), not when it's merely absent from VectorConfig.
	// A missing entry could be caused by serialization bugs or older clients
	// that omit configs, and should not trigger silent data deletion.
	for _, targetVector := range e.migrator.GetVectorIndexNames(className) {
		if targetVector == "" {
			continue
		}
		if cfg, exists := req.Class.VectorConfig[targetVector]; exists && modelsext.IsVectorIndexDropped(cfg) {
			if err := e.migrator.DropVectorIndex(ctx, className, targetVector); err != nil {
				return fmt.Errorf("drop vector index %q: %w", targetVector, err)
			}
		}
	}

	if err := e.migrator.UpdateInvertedIndexConfig(ctx, className,
		req.Class.InvertedIndexConfig); err != nil {
		return fmt.Errorf("inverted index config: %w", err)
	}

	if err := e.migrator.UpdateReplicationConfig(ctx, className, req.Class.ReplicationConfig); err != nil {
		return fmt.Errorf("update replication config: %w", err)
	}

	return nil
}

func (e *executor) DeleteClass(cls string, hasFrozen bool) error {
	ctx := applyContext()
	if err := e.migrator.DropClass(ctx, cls, hasFrozen); err != nil {
		e.logger.WithFields(logrus.Fields{
			"action": "delete_class",
			"class":  cls,
		}).WithError(err).Errorf("migrator")
	}

	e.logger.WithFields(logrus.Fields{
		"action": "delete_class",
		"class":  cls,
	}).Debug("deleting class")

	return nil
}

func (e *executor) AddProperty(className string, req api.AddPropertyRequest) error {
	ctx := applyContext()
	if err := e.migrator.AddProperty(ctx, className, req.Properties...); err != nil {
		return err
	}

	e.logger.WithFields(logrus.Fields{
		"action": "add_property",
		"class":  className,
	}).Debug("adding property")
	return nil
}

func (e *executor) UpdateProperty(className string, req api.UpdatePropertyRequest) error {
	ctx := applyContext()
	if err := e.migrator.UpdateProperty(ctx, className, req.Property); err != nil {
		return err
	}

	e.logger.WithFields(logrus.Fields{
		"action": "update_property",
		"class":  className,
	}).Debug("updating property")
	return nil
}

func (e *executor) AddTenants(class string, req *api.AddTenantsRequest) error {
	if len(req.Tenants) == 0 {
		return nil
	}
	updates := make([]*CreateTenantPayload, len(req.Tenants))
	for i, p := range req.Tenants {
		updates[i] = &CreateTenantPayload{
			Name:   p.Name,
			Status: p.Status,
		}
	}
	cls := e.schemaReader.ReadOnlyClass(class)
	if cls == nil {
		return fmt.Errorf("class %q: %w", class, ErrNotFound)
	}
	ctx := applyContext()
	if err := e.migrator.NewTenants(ctx, cls, updates); err != nil {
		return fmt.Errorf("migrator.new_tenants: %w", err)
	}
	return nil
}

func (e *executor) UpdateTenants(class string, req *api.UpdateTenantsRequest, preFreezeStatuses map[string]string) error {
	ctx := applyContext()
	cls := e.schemaReader.ReadOnlyClass(class)
	if cls == nil {
		return fmt.Errorf("class %q: %w", class, ErrNotFound)
	}

	updates := make([]*UpdateTenantPayload, 0, len(req.Tenants))
	for _, tu := range req.Tenants {
		updates = append(updates, &UpdateTenantPayload{
			Name:            tu.Name,
			Status:          tu.Status,
			PreFreezeStatus: preFreezeStatuses[tu.Name],
		})
	}

	if err := e.migrator.UpdateTenants(ctx, cls, updates, req.ImplicitUpdateRequest); err != nil {
		e.logger.WithFields(logrus.Fields{
			"action": "update_tenants",
			"class":  class,
		}).WithFields(enterrors.DocsLinkFields(err)).
			WithError(err).Error("error updating tenants")
		return err
	}
	return nil
}

func (e *executor) UpdateTenantsProcess(class string, req *api.TenantProcessRequest) error {
	ctx := applyContext()
	cls := e.schemaReader.ReadOnlyClass(class)
	if cls == nil {
		return fmt.Errorf("class %q: %w", class, ErrNotFound)
	}
	// no error here because that means the process shouldn't be applied to db
	if req.TenantsProcesses == nil {
		return nil
	}

	updates := []*UpdateTenantPayload{}
	for idx := range req.TenantsProcesses {
		if req.TenantsProcesses[idx] == nil || req.TenantsProcesses[idx].Tenant == nil {
			continue
		}
		updates = append(updates, &UpdateTenantPayload{
			Name:   req.TenantsProcesses[idx].Tenant.Name,
			Status: req.TenantsProcesses[idx].Tenant.Status,
		})
	}

	if err := e.migrator.UpdateTenantsForProcess(ctx, cls, updates); err != nil {
		e.logger.WithFields(logrus.Fields{
			"action":     "update_tenants_process",
			"sub-action": "update_tenants",
			"class":      class,
		}).WithFields(enterrors.DocsLinkFields(err)).
			Errorf("error updating tenants: %v", err)
		return err
	}
	return nil
}

func (e *executor) DeleteTenants(class string, tenants []*models.Tenant) error {
	ctx := applyContext()
	if err := e.migrator.DeleteTenants(ctx, class, tenants); err != nil {
		e.logger.WithFields(logrus.Fields{
			"action": "delete_tenants",
			"class":  class,
		}).WithError(err).Error("error deleting tenants")
	}

	return nil
}

func (e *executor) UpdateShardStatus(req *api.UpdateShardStatusRequest) error {
	ctx := applyContext()
	return e.migrator.UpdateShardStatus(ctx, req.Class, req.Shard, req.Status, req.SchemaVersion)
}

func (e *executor) GetShardsStorageStatus(ctx context.Context, class, tenant string) (models.ShardStatusList, error) {
	ctx = remote.WithTimedOutPeers(ctx) // a peer that timed out on status is skipped for queue size
	shardsStatus, legacyStatus, err := e.migrator.GetShardsStorageStatus(ctx, class, tenant)
	if err != nil {
		return nil, err
	}
	shardsQueueSize, err := e.migrator.GetShardsQueueSize(ctx, class, tenant)
	if err != nil {
		return nil, err
	}

	resp := make(models.ShardStatusList, 0, len(shardsStatus))
	for shardName, status := range shardsStatus {
		queueSize, ok := shardsQueueSize[shardName]
		if !ok {
			continue // tenant deleted after the status lookup
		}
		resp = append(resp, &models.ShardStatusGetResponse{
			Name:            shardName,
			Status:          legacyStatus[shardName],
			PerNodeStatus:   status,
			VectorQueueSize: queueSize,
		})
	}

	return resp, nil
}

func (e *executor) TriggerSchemaUpdateCallbacks() {
	e.callbacksLock.RLock()
	defer e.callbacksLock.RUnlock()

	s := e.schemaReader.ReadOnlySchema()
	body := schema.SchemaWithAliases{
		Schema:  schema.Schema{Objects: &s},
		Aliases: e.schemaReader.Aliases(),
	}
	for _, cb := range e.callbacks {
		cb(body)
	}
}

// RegisterSchemaUpdateCallback allows other usecases to register a primitive
// type update callback. The callbacks will be called any time we persist a
// schema update
func (e *executor) RegisterSchemaUpdateCallback(callback func(updatedSchema schema.SchemaWithAliases)) {
	e.callbacksLock.Lock()
	defer e.callbacksLock.Unlock()

	e.callbacks = append(e.callbacks, callback)
}
