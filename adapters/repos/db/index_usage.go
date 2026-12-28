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
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
	"golang.org/x/sync/semaphore"

	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	"github.com/weaviate/weaviate/adapters/repos/db/shardmeta"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/dynamic"
	"github.com/weaviate/weaviate/adapters/repos/db/vectormanifest"
	"github.com/weaviate/weaviate/cluster/usage/types"
	"github.com/weaviate/weaviate/entities/diskio"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	enthfresh "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// UsageForIndex computes usage for a single collection. shardReadSem bounds the number of
// concurrent shard readers within a single usage report — parallel UsageForIndex calls share
// the same semaphore.
func (db *DB) UsageForIndex(ctx context.Context, className schema.ClassName, shardReadSem *semaphore.Weighted, exactObjectCount bool, vectorsConfig map[string]models.VectorConfig) (*types.CollectionUsage, error) {
	var (
		index  *Index
		exists bool
	)
	func() {
		db.indexLock.RLock()
		defer db.indexLock.RUnlock()

		index, exists = db.indices[indexID(className)]
		if exists {
			index.dropIndex.RLock()
		}
	}()

	if !exists {
		return nil, nil
	}

	defer func() {
		index.dropIndex.RUnlock()
	}()

	usageCtx, done := index.cancelOnCloseRequested(ctx)
	defer done()

	usage, err := index.usageForCollection(usageCtx, shardReadSem, exactObjectCount, vectorsConfig)
	// only a collection being deleted may be left out; a scan aborted by node
	// shutdown must surface, or the report silently loses collections
	if err != nil && errors.Is(context.Cause(index.closeRequestedCtx), errIndexDropped) && ctx.Err() == nil {
		db.logger.Infof("usage scan aborted: collection %q is being dropped", className)
		return nil, nil
	}
	return usage, err
}

func (i *Index) usageForCollection(ctx context.Context, shardReadSem *semaphore.Weighted, exactObjectCount bool, vectorConfig map[string]models.VectorConfig) (*types.CollectionUsage, error) {
	collectionUsage := &types.CollectionUsage{
		Name:              i.Config.ClassName.String(),
		ReplicationFactor: int(i.Config.ReplicationFactor),
	}

	if shardReadSem == nil {
		shardReadSem = semaphore.NewWeighted(1)
	}

	// A dropped vector index keeps its schema entry but loses its VectorIndexConfig,
	// and a vector whose name cannot be used in file names never gets an index, so
	// there is nothing to report on for either. Filtering here, once per collection
	// rather than once per shard, matches the loaded path, where the shard holds no
	// such index to enumerate.
	activeVectorConfigs := make(map[string]models.VectorConfig, len(vectorConfig))
	for targetVector, cfg := range vectorConfig {
		if modelsext.IsVectorIndexDropped(cfg) || i.isUnindexableTargetVector(targetVector) {
			continue
		}
		activeVectorConfigs[targetVector] = cfg
	}
	// computed once per collection: every shard's saved usage is checked against it
	vectorConfigsFingerprint, err := shardusage.VectorConfigsFingerprint(activeVectorConfigs)
	if err != nil {
		return nil, fmt.Errorf("fingerprint vector configs: %w", err)
	}

	localShards := map[string]struct{}{}

	// We need a consistent view of the sharding state and the locals shards. At the same time, we do not want to lock
	// the entire state for the duration of the potentially long-running usage calculation. Therefore, we do this in steps:
	// 1) lock sharding state using schemaReader.Read while we collect all local shards and their status
	// 2) calculate usage depending on shard state below where only the given shard is locked (below)
	err = i.schemaReader.Read(i.Config.ClassName.String(), false, func(_ *models.Class, ss *sharding.State) error {
		for shardName := range ss.Physical {
			isLocal := ss.IsLocalShard(shardName)
			if !isLocal {
				continue
			}

			localShards[shardName] = struct{}{}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("schemareader: %w", err)
	}

	i.logger.WithField("class", i.Config.ClassName.String()).
		Infof("creating usage report with %d shards", len(localShards))

	shardNames := make([]string, 0, len(localShards))
	for shardName := range localShards {
		shardNames = append(shardNames, shardName)
	}

	// Acquiring the semaphore before spawning bounds both the concurrent shard readers and the
	// number of goroutines: a goroutine only exists while it holds a permit.
	var (
		mu        sync.Mutex
		processed atomic.Int64
	)
	start := time.Now()

	eg, egCtx := enterrors.NewErrorGroupWithContextWrapper(i.logger, ctx)
	for _, shardName := range shardNames {
		if err := shardReadSem.Acquire(egCtx, 1); err != nil {
			break
		}
		eg.Go(func() error {
			defer shardReadSem.Release(1)

			shardUsage, err := i.usageForShard(egCtx, shardName, exactObjectCount, activeVectorConfigs, vectorConfigsFingerprint)
			if err != nil {
				return err
			}

			count := processed.Add(1)
			if shardUsage != nil {
				func() {
					mu.Lock()
					defer mu.Unlock()
					collectionUsage.Shards = append(collectionUsage.Shards, shardUsage)
				}()
			}

			if count%1000 == 0 {
				i.logger.WithFields(
					logrus.Fields{
						"class":            i.Config.ClassName.String(),
						"processed_shards": count,
						"took":             time.Since(start).Seconds(),
					}).Debugf("processed %d/%d shards for usage report", count, len(shardNames))
			}
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}
	// the loop may have stopped early on a cancelled parent context without any shard error
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	uniqueShardCount := int(processed.Load())
	i.logger.WithFields(
		logrus.Fields{
			"class":            i.Config.ClassName.String(),
			"processed_shards": uniqueShardCount,
			"took":             time.Since(start).Seconds(),
		}).Infof("finished processing %d/%d shards for usage report", uniqueShardCount, len(shardNames))

	collectionUsage.UniqueShardCount = uniqueShardCount
	sort.Sort(collectionUsage.Shards)
	return collectionUsage, nil
}

// usageForShard computes usage for a single local shard. There is an important distinction between
// the state of the shard in the schema (in schemaReader) and the local state, which corresponds to
// which shard is loaded in memory — both can be out of sync, so the shard is locked against changes
// in the _local_ state (i.e. loading/unloading) for the duration of the calculation. A nil
// *ShardUsage with a nil error means the shard should be skipped (transitional states like
// FREEZING/OFFLOADING). Safe to call concurrently for distinct shards.
func (i *Index) usageForShard(ctx context.Context, shardName string, exactObjectCount bool, activeVectorConfigs map[string]models.VectorConfig, vectorConfigsFingerprint string) (*types.ShardUsage, error) {
	i.shardCreateLocks.RLock(shardName)
	defer i.shardCreateLocks.RUnlock(shardName)

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	shard := i.shards.Load(shardName)
	var localStatus string
	if shard != nil {
		localStatus = models.TenantActivityStatusACTIVE
	} else {
		// this might also be offloaded, we need to check this later
		localStatus = models.TenantActivityStatusINACTIVE
	}

	// case1: newly created empty tenant - status does not matter as there is no data yet. This also includes
	// tenants that were deleted in the meantime, but as we record zero usage, it doesn't matter
	exists, err := i.tenantDirExists(shardName)
	if err != nil {
		return nil, fmt.Errorf("tenant exists: %w", err)
	}
	if !exists {
		// no numbers to read from disk, but an unloaded lazy shard is still marked
		lazyShard, isLazy := asLazyLoadShard(shard)
		return emptyShardUsageWithNameAndActivity(shardName, localStatus, isLazy && !lazyShard.isLoaded()), nil
	}

	var err2 error
	var shardUsage *types.ShardUsage
	// true when the usage below was read from disk because the lazy shard is not loaded
	var unloadedLazy bool
	switch localStatus {
	case models.TenantActivityStatusACTIVE, models.TenantActivityStatusHOT:
		// active tenants can be either fully loaded or lazy loaded. Lazy shards should _not_ be loaded just for
		// usage calculation, so their usage is read from disk like an inactive shard's. They
		// still report an active status, marked as unloaded.
		lazyShard, isLazy := asLazyLoadShard(shard)
		if isLazy {
			// distinguish between loaded and unloaded lazy shards - make sure that the shard is not loaded
			// while we calculate usage for the unloaded case by blocking loading
			func() {
				release := lazyShard.blockLoading()
				defer release()

				loadedShard := lazyShard.currentShard()
				unloadedLazy = loadedShard == nil
				if loadedShard != nil {
					shardUsage, err2 = i.calculateLoadedShardUsage(ctx, loadedShard, exactObjectCount)
					if err2 != nil {
						err2 = fmt.Errorf("loaded lazy shard %s: %w", shardName, err2)
					}
				} else {
					savedCount, ok := lazyShard.idleUnloadedCount()
					if !ok {
						savedCount = -1
					}
					shardUsage, err2 = i.calculateUnloadedShardUsage(ctx, shardName, activeVectorConfigs, vectorConfigsFingerprint, savedCount)
					if err2 != nil {
						err2 = fmt.Errorf("unloaded lazy shard %s: %w", shardName, err2)
					}
				}
			}()
		} else {
			loadedShard, ok := shard.(*Shard)
			if !ok {
				return nil, fmt.Errorf("expected loaded shard, got %T", shard)
			}
			shardUsage, err2 = i.calculateLoadedShardUsage(ctx, loadedShard, exactObjectCount)
			if err2 != nil {
				err2 = fmt.Errorf("non-lazy shard %s: %w", shardName, err2)
			}
		}
	case models.TenantActivityStatusINACTIVE, models.TenantActivityStatusCOLD:
		shardUsage, err2 = i.calculateUnloadedShardUsage(ctx, shardName, activeVectorConfigs, vectorConfigsFingerprint, -1)
		if err2 != nil {
			err2 = fmt.Errorf("inactive shard %s: %w", shardName, err2)
		}
	case models.TenantActivityStatusFROZEN, models.TenantActivityStatusOFFLOADING, models.TenantActivityStatusOFFLOADED, models.TenantActivityStatusONLOADING, models.TenantActivityStatusUNFREEZING, models.TenantActivityStatusFREEZING:
		// skip for now and handle after we stabilized them
		return nil, nil
	default:
		// should not happen as we only collected local shards from the sharding state
		return nil, fmt.Errorf("shard %s has unknown local status %s", shardName, localStatus)
	}
	if err2 != nil {
		// Files vanished mid-deletion: record zero usage instead of failing
		// the whole report (same as the tenantDirExists check above).
		if errors.Is(err2, fs.ErrNotExist) {
			i.logger.WithFields(logrus.Fields{
				"class": i.Config.ClassName.String(),
				"shard": shardName,
			}).Warnf("shard files missing during usage calculation, likely deleted concurrently; recording empty usage: %v", err2)
			return emptyShardUsageWithNameAndActivity(shardName, localStatus, unloadedLazy), nil
		}
		return nil, err2
	}
	// both fields describe the tenant now, not its files, so neither is left to the
	// calculation above that saves its result to disk and serves it again later
	shardUsage.Status = strings.ToLower(localStatus)
	shardUsage.LazyUnloaded = unloadedLazy
	return shardUsage, nil
}

func (i *Index) calculateLoadedShardUsage(ctx context.Context, shard *Shard, exactCount bool) (*types.ShardUsage, error) {
	objectStorageSize, err := shard.ObjectStorageSize(ctx)
	if err != nil {
		return nil, err
	}
	var objectCount int64
	if exactCount {
		objectCountInt, err := shard.ObjectCount(ctx)
		if err != nil {
			return nil, err
		}
		objectCount = int64(objectCountInt)
	} else {
		objectCount, err = shard.ObjectCountAsync(ctx)
		if err != nil {
			return nil, err
		}
	}

	lsmPath := shardPathLSM(i.path(), shard.Name())

	directories, err := diskio.GetSubdirNames(lsmPath)
	if err != nil {
		return nil, err
	}

	vectorStorageSize, uncompressedVectorSize, dimensionsScans, err := shard.VectorStorageUsage(ctx, lsmPath, directories)
	if err != nil {
		return nil, err
	}

	indexUsage, err := shardusage.CalculateUnloadedIndicesSize(lsmPath, directories)
	if err != nil {
		return nil, err
	}

	vectorCommitLogsStorageSize, otherNonLSMFoldersStorageSize, err := shardusage.CalculateNonLSMStorage(i.path(), shard.Name())
	if err != nil {
		return nil, err
	}

	objectsWithoutVectors, vectorsInObjects := i.splitObjectsBucketSize(shard.Name(),
		uint64(objectStorageSize), uint64(uncompressedVectorSize))

	shardUsage := &types.ShardUsage{
		Name:                  shard.Name(),
		ObjectsCount:          objectCount,
		ObjectsStorageBytes:   objectsWithoutVectors,
		VectorStorageBytes:    uint64(vectorStorageSize) + vectorsInObjects + vectorCommitLogsStorageSize, // lsm/vectors + objects vectors + commit.log folders
		IndexStorageBytes:     indexUsage,                                                                 // lsm property folders and dimensions folder
		FullShardStorageBytes: vectorCommitLogsStorageSize + otherNonLSMFoldersStorageSize + indexUsage + uint64(objectStorageSize) + uint64(vectorStorageSize),
	}
	shardUsage.NamedVectors, err = i.vectorUsages(ctx, shard, dimensionsScans)
	if err != nil {
		return nil, err
	}
	return shardUsage, nil
}

// vectorUsages builds the usage entry of every vector index of a loaded shard.
// scans holds the dimensions rows [Shard.VectorStorageUsage] already read from the
// dimensions bucket; whatever it cannot answer is read on demand.
func (i *Index) vectorUsages(ctx context.Context, shard *Shard, scans map[string]shardusage.DimensionsScan) (types.VectorsUsage, error) {
	vectorConfigs := i.GetVectorIndexConfigs()
	var usages types.VectorsUsage
	if err := shard.ForEachVectorIndex(func(targetVector string, vectorIndex VectorIndex) error {
		vectorIndexConfig, exists := vectorConfigs[targetVector]
		if !exists {
			// dropVectorIndex deletes the config before it drops the index from every
			// shard, so a report that runs in between finds an index it cannot
			// describe. Routine enough for Debug: the next shard init drops the index.
			i.logger.WithFields(logrus.Fields{
				"class":         i.Config.ClassName.String(),
				"shard":         shard.Name(),
				"target_vector": targetVector,
			}).Debug("leaving vector index without a config out of the usage report")
			return nil
		}
		indexType := vectorIndexConfig.IndexType()

		// For dynamic indexes, get the actual underlying index type
		isDynamic := false
		isDynamicUpgraded := false // only matters for dynamic
		if dynamicIndex, ok := vectorIndex.(dynamic.Index); ok {
			indexType = dynamicIndex.UnderlyingIndex().String()
			isDynamic = true
			isDynamicUpgraded = dynamicIndex.IsUpgraded()
		}
		dimInfo := GetDimensionCategory(vectorIndexConfig, isDynamicUpgraded)

		opts := dimensionsScanOpts(vectorIndexConfig)
		opts.EncodedDimensions = i.muveraEncodedDimensions(shard.Name(), targetVector, vectorIndexConfig)
		scan, cached := scans[targetVector]
		if !cached {
			// a target vector added since VectorStorageUsage ran is missing from the map
			var err error
			if scan, err = shard.DimensionsUsage(ctx, targetVector, opts); err != nil {
				return err
			}
		}
		// the cached scan knows no MUVERA encoding
		scan = scan.WithEncodedDimensions(opts.EncodedDimensions)

		usages = append(usages, &types.VectorUsage{
			Name:                   targetVector,
			Compression:            dimInfo.category.String(),
			VectorIndexType:        indexType,
			IsDynamic:              isDynamic,
			VectorCompressionRatio: vectorCompressionRatio(vectorIndex.CompressionStats(), scan.ReportedDimensions()),
			Bits:                   dimInfo.bits,
			MultiVectorConfig:      multiVectorConfigFromConfig(vectorIndexConfig),
			Dimensionalities:       trackedDimensionalities(scan.Reported),
		})
		return nil
	}); err != nil {
		return nil, err
	}
	sort.Sort(usages)
	return usages, nil
}

// trackedDimensionalities wraps one target vector's reported dimensionalities for the
// report, and returns nothing when nothing was tracked. A configured vector holding no
// data has no dimensionality to bill, rather than one of zero.
func trackedDimensionalities(reported []types.Dimensionality) []*types.Dimensionality {
	var tracked []*types.Dimensionality
	for _, dimensionality := range reported {
		if dimensionality.Count <= 0 && dimensionality.Dimensions <= 0 {
			continue
		}
		tracked = append(tracked, &types.Dimensionality{
			Dimensions: dimensionality.Dimensions,
			Count:      dimensionality.Count,
		})
	}
	return tracked
}

// unloadedVectorState is what a shard's files say about one target vector that
// its schema config cannot: whether a configured quantizer has actually run, and
// which index a dynamic vector settled on.
type unloadedVectorState struct {
	quantizedVectorsExist bool
	dynamicUpgraded       bool
}

// unloadedVectorState reads the state of one target vector of an unloaded shard,
// whose files are named by indexID. Whether quantized vectors exist is taken from
// the vector metrics rather than read again, as the walk that produced them already
// sized the compressed bucket. cacheable is false when a load held the shard's
// metadata and the state could not be read. metadataLocked skips reads of the
// metadata a load is known to hold, which would each wait for the lock timeout.
func (i *Index) unloadedVectorState(shardName, targetVector, indexID string, metadataLocked bool,
	vectorConfig models.VectorConfig, vectorMetrics shardusage.VectorsMetrics,
) (state unloadedVectorState, cacheable bool) {
	state = unloadedVectorState{
		quantizedVectorsExist: vectorMetrics.QuantizedVectorsExist(indexID),
	}
	if metadataLocked {
		return state, false
	}
	cacheable = true
	if vectorConfig.VectorIndexType == common.IndexTypeDynamic {
		upgraded, err := dynamic.UpgradedOnDisk(shardPath(i.path(), shardName), indexID)
		if err != nil {
			cacheable = !shardmeta.IsLocked(err)
			i.logger.WithFields(logrus.Fields{
				"class":         i.Config.ClassName.String(),
				"shard":         shardName,
				"target_vector": targetVector,
			}).Warnf("cannot read dynamic upgrade state, reporting it as not upgraded: %v", err)
		}
		state.dynamicUpgraded = upgraded
	}
	return state, cacheable
}

// unloadedVectorUsage builds the usage entry of one target vector of an unloaded
// shard from its schema config, the dimensions read off disk, and what the shard's
// files say about the index the config asks for.
func unloadedVectorUsage(targetVector string, vectorConfig models.VectorConfig,
	scan shardusage.DimensionsScan, state unloadedVectorState,
) (*types.VectorUsage, error) {
	vectorIndexConfig, ok := vectorConfig.VectorIndexConfig.(schemaConfig.VectorIndexConfig)
	if !ok {
		return nil, fmt.Errorf("vector index config for %q is not of expected type", targetVector)
	}

	dimInfo := GetDimensionCategory(vectorIndexConfig, state.dynamicUpgraded)
	vectorUsage := &types.VectorUsage{
		Name:                   targetVector,
		Compression:            dimInfo.category.String(),
		Bits:                   dimInfo.bits,
		VectorCompressionRatio: dimInfo.compressionRatio(scan.ReportedDimensions(), state.quantizedVectorsExist),
		VectorIndexType:        vectorIndexConfig.IndexType(),
		IsDynamic:              vectorConfig.VectorIndexType == common.IndexTypeDynamic,
		Dimensionalities:       trackedDimensionalities(scan.Reported),
		MultiVectorConfig:      multiVectorConfigFromConfig(vectorIndexConfig),
	}
	if vectorUsage.IsDynamic {
		// name the index that holds the vectors, as the loaded path does
		vectorUsage.VectorIndexType = common.IndexTypeFlat
		if state.dynamicUpgraded {
			vectorUsage.VectorIndexType = common.IndexTypeHNSW
		}
	}
	return vectorUsage, nil
}

// calculateUnloadedShardUsage computes usage for a cold shard from disk. vectorConfigs must
// contain only active vectors — a dropped vector's entry carries a nil VectorIndexConfig —
// and vectorConfigsFingerprint must be their [shardusage.VectorConfigsFingerprint]. The result
// carries no tenant status: it is saved to disk and served when the tenant may have changed.
// savedCount, unless -1, is the exact count an idle unload took before its teardown, whose
// flushed segment gets the count sidecar the disk count reads only at the next load.
func (i *Index) calculateUnloadedShardUsage(ctx context.Context, shardName string, vectorConfigs map[string]models.VectorConfig, vectorConfigsFingerprint string, savedCount int64) (*types.ShardUsage, error) {
	if shardusage.ComputedUsageDataExists(i.path(), shardName) {
		// usage has been pre-calculated and can be read from disk
		saved, err := shardusage.LoadComputedUsageData(i.path(), shardName)
		// the computation below overwrites whatever cannot be served. A stale version
		// is routine. An unreadable file is worth an operator's attention.
		switch {
		case errors.Is(err, shardusage.ErrUsageVersionMismatch):
			i.logger.Debugf("recomputing usage data for shard %s: %v", shardName, err)
		case err != nil:
			i.logger.Warnf("failed to load pre-calculated usage data for shard %s: %v", shardName, err)
		case saved.VectorConfigsFingerprint != vectorConfigsFingerprint:
			i.logger.Debugf("recomputing usage data for shard %s: vector configs changed since it was saved", shardName)
		default:
			return saved.ShardUsage, nil
		}
	}
	// Read before anything is measured. A concurrent drop clears this shard's
	// files and dimension rows and bumps the generation last, so a value read
	// after any measurement can already describe a shard the measurement does
	// not. The save refuses to publish when the count moved.
	usageGeneration := shardusage.ComputedUsageGeneration(i.path(), shardName)

	lsmPath := shardPathLSM(i.path(), shardName)

	directories, err := diskio.GetSubdirNames(lsmPath)
	if err != nil {
		return nil, err
	}

	// Cold tenant: calculate from disk without loading
	objectUsage, err := shardusage.CalculateUnloadedObjectsMetrics(i.logger, i.path(), shardName, true)
	if err != nil {
		return nil, err
	}
	if savedCount >= 0 {
		objectUsage.Count = savedCount
	}

	vectorMetrics, err := shardusage.CalculateUnloadedVectorsMetrics(lsmPath, directories)
	if err != nil {
		return nil, err
	}

	indexUsage, err := shardusage.CalculateUnloadedIndicesSize(lsmPath, directories)
	if err != nil {
		return nil, err
	}

	vectorCommitLogsStorageSize, otherNonLSMFoldersStorageSize, err := shardusage.CalculateNonLSMStorage(i.path(), shardName)
	if err != nil {
		return nil, err
	}

	// Get named vector data for cold shards from schema configuration
	scanOpts := make(map[string]shardusage.ScanOpts, len(vectorConfigs))
	for targetVector, vectorConfig := range vectorConfigs {
		cfg, ok := vectorConfig.VectorIndexConfig.(schemaConfig.VectorIndexConfig)
		if !ok {
			return nil, fmt.Errorf("class %s, shard %s: vector index config for target vector %q has unexpected type %T",
				i.Config.ClassName, shardName, targetVector, vectorConfig.VectorIndexConfig)
		}
		opts := dimensionsScanOpts(cfg)
		opts.EncodedDimensions = i.muveraEncodedDimensions(shardName, targetVector, cfg)
		scanOpts[targetVector] = opts
	}
	// open the dimensions bucket once for all target vectors
	scansAll, err := shardusage.CalculateUnloadedDimensionsUsageAll(ctx, i.logger, i.path(), shardName, scanOpts)
	if err != nil {
		return nil, err
	}

	// one shard's unreadable mapping must not fail the whole collection's report
	indexIDs, locked, err := vectormanifest.UnloadedStorageIDs(shardPath(i.path(), shardName), slices.Collect(maps.Keys(vectorConfigs)))
	cacheable := !locked && err == nil
	if !cacheable {
		reason := "a load holds the vector index mapping"
		if err != nil {
			reason = err.Error()
		}
		i.logger.WithFields(logrus.Fields{
			"class": i.Config.ClassName.String(),
			"shard": shardName,
		}).Warnf("reporting vector state by the naming rule and not caching it: %s", reason)
	}

	var namedVectors types.VectorsUsage
	uncompressedVectorSize := uint64(0) // calculate total uncompressed vector size for all vectors
	for targetVector, vectorConfig := range vectorConfigs {
		scan := scansAll[targetVector]
		// disk accounting models raw dimensions, whatever MUVERA reports
		uncompressedVectorSize += uint64(scan.TotalDimensions()) * 4

		state, stateCacheable := i.unloadedVectorState(shardName, targetVector, indexIDs[targetVector], locked, vectorConfig, vectorMetrics)
		cacheable = cacheable && stateCacheable
		vectorUsage, err := unloadedVectorUsage(targetVector, vectorConfig, scan, state)
		if err != nil {
			return nil, err
		}
		namedVectors = append(namedVectors, vectorUsage)
	}

	sort.Sort(namedVectors)

	objectsWithoutVectors, vectorsInObjects := i.splitObjectsBucketSize(shardName,
		uint64(objectUsage.StorageBytes), uncompressedVectorSize)

	shardUsage := &types.ShardUsage{
		Name:                  shardName,
		ObjectsCount:          objectUsage.Count,
		ObjectsStorageBytes:   objectsWithoutVectors,
		VectorStorageBytes:    uint64(vectorMetrics.StorageBytes) + vectorsInObjects + vectorCommitLogsStorageSize,
		IndexStorageBytes:     indexUsage,
		FullShardStorageBytes: vectorCommitLogsStorageSize + otherNonLSMFoldersStorageSize + indexUsage + uint64(objectUsage.StorageBytes) + uint64(vectorMetrics.StorageBytes),
		NamedVectors:          namedVectors,
	}
	if !cacheable {
		return shardUsage, nil
	}
	saved, err := shardusage.SaveComputedUsageData(i.path(), shardName, shardUsage,
		vectorConfigsFingerprint, usageGeneration)
	if err != nil {
		return nil, fmt.Errorf("save usage to disk: %w", err)
	}
	if !saved {
		// The caller still gets this reading; only the cache is skipped, so the
		// next collection recomputes from the rows the drop left behind.
		i.logger.Debugf("shard %s: usage invalidated while it was computed; not caching this reading", shardName)
	}
	return shardUsage, nil
}

// splitObjectsBucketSize divides the objects bucket's measured size into the objects themselves and
// the uncompressed vectors stored alongside them. The vector part is modelled from the dimensions
// bucket rather than measured, so a stale bucket can model more bytes than the objects bucket holds
// — capping it keeps the subtraction from wrapping to a 16 EiB bill.
func (i *Index) splitObjectsBucketSize(shardName string, objectsBucketSize, uncompressedVectorSize uint64) (withoutVectors, vectors uint64) {
	if uncompressedVectorSize > objectsBucketSize {
		i.logger.WithFields(logrus.Fields{
			"class": i.Config.ClassName.String(),
			"shard": shardName,
		}).Warnf("dimensions bucket models %d vector bytes but the objects bucket holds only %d; reporting no object storage for this shard",
			uncompressedVectorSize, objectsBucketSize)
		return 0, objectsBucketSize
	}
	return objectsBucketSize - uncompressedVectorSize, uncompressedVectorSize
}

// emptyShardUsageWithNameAndActivity reports zero usage for a shard with no data on disk. Callers
// pass the schema's upper-case activity constants, while the report spells the status in lower
// case. lazyUnloaded marks an active shard that is not in memory, like a computed one.
func emptyShardUsageWithNameAndActivity(shardName, activity string, lazyUnloaded bool) *types.ShardUsage {
	return &types.ShardUsage{
		Name:                shardName,
		Status:              strings.ToLower(activity),
		LazyUnloaded:        lazyUnloaded,
		ObjectsCount:        0,
		ObjectsStorageBytes: 0,
		VectorStorageBytes:  0,
	}
}

// multivectorConfig returns the multi-vector settings of an HNSW or HFresh config.
func multivectorConfig(vectorConfig schemaConfig.VectorIndexConfig) enthnsw.MultivectorConfig {
	switch cfg := vectorConfig.(type) {
	case enthnsw.UserConfig:
		return cfg.Multivector
	case enthfresh.UserConfig:
		// hfresh only stores multi-vectors MUVERA-encoded and reads the muvera flag alone
		cfg.Multivector.Enabled = cfg.Multivector.MuveraConfig.Enabled
		return cfg.Multivector
	}
	return enthnsw.MultivectorConfig{}
}

// muveraEncodedDimensions returns the MUVERA-encoded dimensionality for configs with MUVERA enabled, 0 otherwise
func (i *Index) muveraEncodedDimensions(shardName, targetVector string, vectorConfig schemaConfig.VectorIndexConfig) int {
	multivector := multivectorConfig(vectorConfig)
	if !multivector.MuveraEnabled() {
		return 0
	}
	encodedDimensions := multivector.MuveraConfig.EncodedDimensions()
	if encodedDimensions == 0 {
		i.logger.WithFields(logrus.Fields{
			"class":         i.Config.ClassName.String(),
			"shard":         shardName,
			"target_vector": targetVector,
		}).Warnf("muvera config yields no encoded dimensionality (ksim %d, repetitions %d, dprojections %d); reporting raw vector dimensions",
			multivector.MuveraConfig.KSim, multivector.MuveraConfig.Repetitions, multivector.MuveraConfig.DProjections)
	}
	return encodedDimensions
}

func multiVectorConfigFromConfig(vectorConfig schemaConfig.VectorIndexConfig) *types.MultiVectorConfig {
	multivector := multivectorConfig(vectorConfig)
	if !multivector.Enabled {
		return &types.MultiVectorConfig{Enabled: false}
	}
	return &types.MultiVectorConfig{
		Enabled: true,
		MuveraConfig: &types.MuveraConfig{
			Enabled:      multivector.MuveraConfig.Enabled,
			KSim:         multivector.MuveraConfig.KSim,
			DProjections: multivector.MuveraConfig.DProjections,
			Repetitions:  multivector.MuveraConfig.Repetitions,
		},
	}
}
