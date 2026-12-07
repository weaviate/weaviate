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

package db

import (
	"context"
	"fmt"
	"os"
	"path"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	resolver "github.com/weaviate/weaviate/adapters/repos/db/sharding"
	"github.com/weaviate/weaviate/cluster/router"
	"github.com/weaviate/weaviate/entities/diskio"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/tenantactivity"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/multitenancy"
	"github.com/weaviate/weaviate/usecases/replica"
	migratefs "github.com/weaviate/weaviate/usecases/schema/migrate/fs"
)

// init gets the current schema and creates one index object per class.
// The indices will in turn create shards, which will either read an
// existing db file from disk, or create a new one if none exists
func (db *DB) init(ctx context.Context) error {
	if err := os.MkdirAll(db.config.RootPath, 0o777); err != nil {
		return fmt.Errorf("create root path directory at %s: %w", db.config.RootPath, err)
	}

	// As of v1.22, db files are stored in a hierarchical structure
	// rather than a flat one. If weaviate is started with files
	// that are still in the flat structure, we will migrate them
	// over.
	if err := db.migrateFileStructureIfNecessary(); err != nil {
		return err
	}

	for _, class := range db.schemaGetter.ReadOnlySchema().Classes {
		invertedConfig := class.InvertedIndexConfig
		if invertedConfig == nil {
			// for backward compatibility, this field was introduced in v1.0.4,
			// prior schemas will not yet have the field. Init with the defaults
			// which were previously hard-coded.
			// In this method we are essentially reading the schema from disk, so
			// it could have been created before v1.0.4
			invertedConfig = &models.InvertedIndexConfig{
				CleanupIntervalSeconds: config.DefaultCleanupIntervalSeconds,
				Bm25: &models.BM25Config{
					K1: config.DefaultBM25k1,
					B:  config.DefaultBM25b,
				},
				UsingBlockMaxWAND: config.DefaultUsingBlockMaxWAND,
			}
		}
		if err := replica.ValidateConfig(class, db.config.Replication); err != nil {
			return fmt.Errorf("replication config: %w", err)
		}

		isMultiTenant := multitenancy.IsMultiTenant(class.MultiTenancyConfig)

		var totalShardSizeBytes uint64
		var localActiveShardsCount int
		var err error
		if isMultiTenant {
			// we need to calculate the local shards count if it's MT to be able to decide
			// to enable lazy load shards
			localActiveShardsCount, err = db.schemaReader.LocalActiveShardsCount(class.Class)
			if err != nil {
				return fmt.Errorf("get local shards count for class %q: %w", class.Class, err)
			}
			if shouldComputeShardSizes(db.config.EnableLazyLoadShards, localActiveShardsCount,
				db.config.LazyLoadShardCountThreshold, db.config.LazyLoadShardSizeThresholdGB) {
				// we do need to calculate shard size if it's MT to be able to decide
				// to enable lazy load shards based on total size
				localShards, err := db.schemaReader.LocalShards(class.Class)
				if err != nil {
					return fmt.Errorf("get local shard names for class %q: %w", class.Class, err)
				}
				sizeThresholdBytes := uint64(db.config.LazyLoadShardSizeThresholdGB * 1024 * 1024 * 1024)
				totalShardSizeBytes = db.totalShardSizeBytes(schema.ClassName(class.Class), localShards, sizeThresholdBytes)
			}
		}

		asyncConfig, err := asyncReplicationConfigFromModelOrDefaults(isMultiTenant, class.ReplicationConfig.AsyncConfig, db.logger.WithField("class", class.Class))
		if err != nil {
			return fmt.Errorf("async replication config: %w", err)
		}

		collection := schema.ClassName(class.Class).String()
		indexRouter := router.NewBuilder(
			collection,
			isMultiTenant,
			db.nodeSelector,
			db.schemaGetter,
			db.schemaReader,
			db.replicationFSM,
		).Build()
		shardResolver := resolver.NewShardResolver(collection, multitenancy.IsMultiTenant(class.MultiTenancyConfig), db.schemaGetter)
		var lazyLoadShardEnabled bool
		idx, err := NewIndex(ctx, db, IndexConfig{
			NodeName:                       db.localNodeName,
			ClassName:                      schema.ClassName(class.Class),
			RootPath:                       db.config.RootPath,
			ResourceUsage:                  db.config.ResourceUsage,
			QueryMaximumResults:            db.config.QueryMaximumResults,
			QueryHybridMaximumResults:      db.config.QueryHybridMaximumResults,
			QueryNestedRefLimit:            db.config.QueryNestedRefLimit,
			MemtablesFlushDirtyAfter:       db.config.MemtablesFlushDirtyAfter,
			MemtablesInitialSizeMB:         db.config.MemtablesInitialSizeMB,
			MemtablesMaxSizeMB:             db.config.MemtablesMaxSizeMB,
			MemtablesMinActiveSeconds:      db.config.MemtablesMinActiveSeconds,
			MemtablesMaxActiveSeconds:      db.config.MemtablesMaxActiveSeconds,
			MinMMapSize:                    db.config.MinMMapSize,
			LazySegmentsDisabled:           db.config.LazySegmentsDisabled,
			SegmentInfoIntoFileNameEnabled: db.config.SegmentInfoIntoFileNameEnabled,
			WriteMetadataFilesEnabled:      db.config.WriteMetadataFilesEnabled,
			MaxReuseWalSize:                db.config.MaxReuseWalSize,
			SegmentsCleanupIntervalSeconds: db.config.SegmentsCleanupIntervalSeconds,
			SeparateObjectsCompactions:     db.config.SeparateObjectsCompactions,
			CycleManagerRoutinesFactor:     db.config.CycleManagerRoutinesFactor,
			IndexRangeableInMemory:         db.config.IndexRangeableInMemory,
			IndexRangeableInMemoryProps:    db.config.IndexRangeableInMemoryProps[class.Class],
			ObjectsTTLBatchSize:            db.config.ObjectsTTLBatchSize,
			ObjectsTTLPauseEveryNoBatches:  db.config.ObjectsTTLPauseEveryNoBatches,
			ObjectsTTLPauseDuration:        db.config.ObjectsTTLPauseDuration,
			MaxSegmentSize:                 db.config.MaxSegmentSize,
			TrackVectorDimensions:          db.config.TrackVectorDimensions,
			TrackVectorDimensionsInterval:  db.config.TrackVectorDimensionsInterval,
			MigrateDimensionsToRoaringSet:  db.config.MigrateDimensionsToRoaringSet,
			DimensionsReindex:              &db.dimensionsReindex,
			PropertyLengthsRecount:         &db.propLengthsRecount,
			UsageEnabled:                   db.config.UsageEnabled,
			AvoidMMap:                      db.config.AvoidMMap,
			EnableLazyLoadShards: func() bool {
				// If explicitly set (true = always lazy, false = always eager),
				// skip auto-detection entirely.
				if db.config.EnableLazyLoadShards != nil {
					lazyLoadShardEnabled = *db.config.EnableLazyLoadShards
					return lazyLoadShardEnabled
				}

				lazyLoadShardEnabled = shouldAutoLazyLoadShards(
					isMultiTenant,
					localActiveShardsCount,
					totalShardSizeBytes,
					db.config.LazyLoadShardCountThreshold,
					db.config.LazyLoadShardSizeThresholdGB,
				)
				return lazyLoadShardEnabled
			}(),
			LazyLoadShardWarmupMinObjects:       db.config.LazyLoadShardWarmupMinObjects,
			ForceFullReplicasSearch:             db.config.ForceFullReplicasSearch,
			HaltForTransferTimeout:              db.config.HaltForTransferTimeout,
			LSMEnableSegmentsChecksumValidation: db.config.LSMEnableSegmentsChecksumValidation,
			SkipWriteClassNameOnDisk:            db.config.LSMSkipWriteClassNameEnabled,
			ReplicationFactor:                   class.ReplicationConfig.Factor,
			AsyncReplicationConfig:              asyncConfig,
			AsyncReplicationScheduler:           db.asyncReplicationScheduler,
			DeletionStrategy:                    class.ReplicationConfig.DeletionStrategy,
			ShardLoadLimiter:                    db.shardLoadLimiter,
			StartupShards:                       &db.startupShards,
			BucketLoadLimiter:                   db.bucketLoadLimiter,
			NamespacesExister:                   db.namespacesExister,
			QueryAdmission:                      db.queryAdmission,
			HNSWMaxLogSize:                      db.config.HNSWMaxLogSize,
			HNSWWaitForCachePrefill: func() bool {
				// don't wait if lazy load shard is enabled
				if lazyLoadShardEnabled {
					return false
				}
				return db.config.HNSWWaitForCachePrefill
			}(),
			HNSWFlatSearchConcurrency:     db.config.HNSWFlatSearchConcurrency,
			PostingEdgeBaseSize:           db.config.PostingEdgeBaseSize,
			PostingEdgeBlockHeal:          db.config.PostingEdgeBlockHeal,
			PostingEdgeHealWorkers:        db.config.PostingEdgeHealWorkers,
			PostingEdgeDumpInsertsPercent: db.config.PostingEdgeDumpInsertsPercent,
			PostingEdgeDumpSeconds:        db.config.PostingEdgeDumpSeconds,
			PostingEdgeQuerySources:       db.config.PostingEdgeQuerySources,
			PostingEdgeInsertSources:      db.config.PostingEdgeInsertSources,
			HNSWAcornFilterRatio:          db.config.HNSWAcornFilterRatio,
			BM25FilterTombMergeGateRatio:  db.config.BM25FilterTombMergeGateRatio,
			HNSWGeoIndexEF:                db.config.HNSWGeoIndexEF,
			VisitedListPoolMaxSize:        db.config.VisitedListPoolMaxSize,
			QuerySlowLogEnabled:           db.config.QuerySlowLogEnabled,
			QuerySlowLogThreshold:         db.config.QuerySlowLogThreshold,
			InvertedSorterDisabled:        db.config.InvertedSorterDisabled,
			QueryBatchedContainsEnabled:   db.config.QueryBatchedContainsEnabled,
			LazyPropertyLengthsEnabled:    db.config.LazyPropertyLengthsEnabled,
			MaintenanceModeEnabled:        db.config.MaintenanceModeEnabled,
			AutoTenantActivation:          schema.AutoTenantActivationEnabled(class),
			DisableDimensionMetrics:       db.config.DisableDimensionMetrics,
			SelfRecoveryOrchestrator:      db.selfRecoveryOrchestrator,
			ReplicationFSM:                db.replicationFSM,
		},
			inverted.ConfigFromModel(invertedConfig),
			convertToVectorIndexConfig(class.VectorIndexConfig),
			convertToVectorIndexConfigs(class.VectorConfig),
			indexRouter, shardResolver, db.schemaGetter, db.schemaReader, db, db.logger, db.nodeResolver, db.remoteIndex,
			db.replicaClient, &db.config.Replication, db.promMetrics, class, db.jobQueueCh, db.scheduler,
			db.memMonitor, db.reindexer, db.bitmapBufPool, db.AsyncIndexingEnabled, db.tenantsManager)
		if err != nil {
			return errors.Wrap(err, "create index")
		}

		idx.usageLimits = db.usageLimits
		idx.SetReplicationFSMReader(db.replicationFSM)
		db.indexLock.Lock()
		db.indices[idx.ID()] = idx
		db.indexLock.Unlock()
		db.logger.WithFields(logrus.Fields{
			"action":                  "lazy_shard_auto_detection",
			"class":                   class.Class,
			"enable_lazy_load_shards": lazyLoadShardEnabled,
			"background_warmup":       idx.Config.backgroundWarmupEnabled(),
			"warmup_min_objects":      db.config.LazyLoadShardWarmupMinObjects,
			"auto_detected":           db.config.EnableLazyLoadShards == nil,
			"local_shard_count":       localActiveShardsCount,
			"total_shard_size_bytes":  totalShardSizeBytes,
			"count_threshold":         db.config.LazyLoadShardCountThreshold,
			"size_threshold_gb":       db.config.LazyLoadShardSizeThresholdGB,
		}).Warn("lazy load shard auto-detection result")
	}

	// Collecting metrics that _can_ be aggregated on a node level,
	// i.e. replacing className and shardName labels with "n/a",
	// should be delegated to nodeWideMetricsObserver to centralize
	// control over how these metrics are aggregated.
	//
	// See also https://github.com/weaviate/weaviate/issues/4396
	//
	// NB: nodeWideMetricsObserver only tracks object_count if
	// node-level aggregation is enabled -- a decision made during
	// its original implementation.
	if db.promMetrics != nil {
		db.metricsObserver = newNodeWideMetricsObserver(db)
		db.metricsObserver.Start()
	}

	return nil
}

// shouldAutoLazyLoadShards decides, for a single collection, whether lazy
// shard loading should be enabled based on schema characteristics.
//
// Lazy loading is considered beneficial when multi-tenancy is enabled AND either:
//   - the number of (local) shards exceeds the count threshold, OR
//   - the total size of all local shards exceeds the size threshold
//
// Thresholds:
//   - Count: defaults to 1000, customizable via LAZY_LOAD_SHARD_COUNT_THRESHOLD
//   - Size: defaults to 100GB, customizable via LAZY_LOAD_SHARD_SIZE_THRESHOLD_GB
//
// Returns true if lazy loading should be enabled for this collection.
func shouldAutoLazyLoadShards(mtEnabled bool, localShardCount int, totalShardSizeBytes uint64, countThreshold int, sizeThresholdGB float64) bool {
	if !mtEnabled {
		return false
	}

	// Check shard count threshold
	if localShardCount > countThreshold {
		return true
	}

	// Check shard size threshold (convert GB to bytes: GB * 1024^3)
	sizeThresholdBytes := uint64(sizeThresholdGB * 1024 * 1024 * 1024)
	return totalShardSizeBytes > sizeThresholdBytes
}

// shouldComputeShardSizes reports whether the local shard directories of a
// collection have to be measured to decide on lazy loading.
func shouldComputeShardSizes(explicitLazyLoad *bool, localShardCount, countThreshold int, sizeThresholdGB float64) bool {
	if explicitLazyLoad != nil {
		return false
	}
	return sizeThresholdGB > 0 && localShardCount <= countThreshold
}

// totalShardSizeBytes returns the cumulative on-disk size (in bytes) of all local
// shards for a given collection. Each shard is a directory walk, so they run
// concurrently. Once the total is past sizeThresholdBytes the rest are skipped,
// making the result a lower bound rather than an exact sum.
func (db *DB) totalShardSizeBytes(className schema.ClassName, shardNames []string, sizeThresholdBytes uint64) uint64 {
	if len(shardNames) == 0 {
		return 0
	}

	indexPath := path.Join(db.config.RootPath, indexID(className))

	var total atomic.Uint64
	eg := enterrors.NewErrorGroupWrapper(db.logger)
	eg.SetLimit(min(len(shardNames), _NUMCPU*2))

	for _, shardName := range shardNames {
		eg.Go(func() error {
			// total only grows, so a skip here means it is already over the
			// threshold and stays over: the caller's verdict is unchanged.
			if sizeThresholdBytes > 0 && total.Load() > sizeThresholdBytes {
				return nil
			}

			// Prefer precomputed usage data if available; it is cheap to read
			// and already contains the full shard storage size.
			if shardusage.ComputedUsageDataExists(indexPath, shardName) {
				// the fingerprint of the vector configs is not compared here. The full
				// shard size on disk does not depend on them.
				saved, err := shardusage.LoadComputedUsageData(indexPath, shardName)
				if errors.Is(err, shardusage.ErrUsageVersionMismatch) {
					// a version bump leaves this behind on every shard that stayed
					// cold across it; the on-disk size below is exact anyway
					db.logger.WithField("action", "lazy_shard_auto_detection").
						WithField("class", className).
						WithField("shard", shardName).
						Debugf("pre-calculated shard usage unusable; falling back to on-disk size: %v", err)
				} else if err != nil {
					db.logger.WithField("action", "lazy_shard_auto_detection").
						WithField("class", className).
						WithField("shard", shardName).
						Warnf("failed to load pre-calculated shard usage; falling back to on-disk size: %v", err)
				} else {
					total.Add(saved.ShardUsage.FullShardStorageBytes)
					return nil
				}
			}

			size, err := diskio.GetDirSize(path.Join(indexPath, shardName))
			if err != nil {
				db.logger.WithField("action", "lazy_shard_auto_detection").
					WithField("class", className).
					WithField("shard", shardName).
					Warnf("failed to determine shard size; ignoring shard in lazy load auto-detection: %v", err)
				return nil
			}

			total.Add(size)
			return nil
		})
	}
	_ = eg.Wait() // no job returns an error; the wrapper logs a recovered panic

	return total.Load()
}

func (db *DB) LocalTenantActivity(filter tenantactivity.UsageFilter) tenantactivity.ByCollection {
	return db.metricsObserver.Usage(filter)
}

func (db *DB) migrateFileStructureIfNecessary() error {
	fsMigrationPath := path.Join(db.config.RootPath, "migration1.22.fs.hierarchy")
	exists, err := diskio.FileExists(fsMigrationPath)
	if err != nil {
		return err
	}
	if !exists {
		if err = db.migrateToHierarchicalFS(); err != nil {
			return fmt.Errorf("migrate to hierarchical fs: %w", err)
		}
		f, err := os.Create(fsMigrationPath)
		if err != nil {
			return fmt.Errorf("create hierarchical fs indicator: %w", err)
		}
		if err := f.Close(); err != nil {
			return fmt.Errorf("close hierarchical fs indicator: %w", err)
		}
	}
	return nil
}

func (db *DB) migrateToHierarchicalFS() error {
	before := time.Now()

	schema := db.schemaReader.ReadOnlySchema()
	collections := make([]migratefs.ClassShards, 0, len(schema.Classes))
	for _, class := range schema.Classes {
		shards, err := db.schemaReader.Shards(class.Class)
		if err != nil {
			return fmt.Errorf("unable to retrieve shards for class %q: %w", class.Class, err)
		}
		collections = append(collections, migratefs.ClassShards{Class: class, Shards: shards})
	}

	if err := migratefs.MigrateToHierarchicalFS(db.config.RootPath, collections); err != nil {
		return err
	}
	db.logger.WithField("action", "hierarchical_fs_migration").
		Debugf("fs migration took %s\n", time.Since(before))
	return nil
}
