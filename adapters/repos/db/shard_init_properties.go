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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/propertyspecific"
	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	entcfg "github.com/weaviate/weaviate/entities/config"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
)

func (s *Shard) initProperties(eg *enterrors.ErrorGroupWrapper, class *models.Class) {
	ctx := context.TODO()

	s.propertyIndices = propertyspecific.Indices{}
	s.geoQueues = make(map[string]*VectorIndexQueue)
	if class == nil {
		return
	}

	s.initPropertyBuckets(ctx, eg, s.lazySegmentLoadingEnabled, class.Properties...)

	eg.Go(func() error {
		return s.addIDProperty(ctx)
	})

	if s.index.invertedIndexConfig.IndexTimestamps {
		eg.Go(func() error {
			return s.addTimestampProperties(ctx)
		})
	}

	if s.index.Config.TrackVectorDimensions {
		eg.Go(func() error {
			return s.addDimensionsProperty(ctx)
		})
	}
}

func (s *Shard) initPropertyBuckets(ctx context.Context, eg *enterrors.ErrorGroupWrapper,
	lazyLoadSegments bool, props ...*models.Property,
) {
	makeBucketOptions := s.makeDefaultBucketOptions
	if lazyLoadSegments != s.lazySegmentLoadingEnabled {
		makeBucketOptions = s.overwrittenMakeDefaultBucketOptions(lsmkv.WithLazySegmentLoading(lazyLoadSegments))
	}

	initValueIndex := func(prop *models.Property) error {
		if err := s.createPropertyValueIndex(ctx, prop, makeBucketOptions); err != nil {
			return fmt.Errorf("init prop %q: value index: %w", prop.Name, err)
		}
		return nil
	}

	// when the server waits for cache prefill (the default), each geo prop's init
	// blocks on a 2*GOMAXPROCS-cursor scan of the objects bucket, so they run one
	// at a time rather than joining the fan-out below
	var geoProps []*models.Property

	for _, prop := range props {
		prop = s.withMigratedIndexes(prop)
		propCopy := *prop // prevent loop variable capture

		if _, ok := schema.AsNested(prop.DataType); ok {
			// Preview gate — strict skip when off (no goroutine spawned,
			// no buckets created). Pairs with the analyzer skip in
			// adapters/repos/db/inverted/objects.go; even if one leaks past
			// the other, absence of buckets keeps writes inert.
			if !entcfg.NestedFilteringEnabled() {
				continue
			}
			// TODO aliszka:nested_filtering respect top-level HasAnyInvertedIndex for
			// nested properties before creating buckets — currently bypassed because
			// the interaction between top-level and per-nested-property index settings
			// needs design discussion first (same issue tracked in objects.go).
			eg.Go(func() error {
				return s.createNestedPropertyBuckets(ctx, &propCopy, makeBucketOptions)
			})
			continue
		}

		if !inverted.HasAnyInvertedIndex(prop) {
			continue
		}

		if createsGeoIndex(prop) && !usesGeoBucket(prop) {
			geoProps = append(geoProps, &propCopy)
		} else {
			eg.Go(func() error {
				return initValueIndex(&propCopy)
			})
		}

		if s.index.invertedIndexConfig.IndexNullState {
			eg.Go(func() error {
				if err := s.createPropertyNullIndex(ctx, &propCopy, makeBucketOptions); err != nil {
					return fmt.Errorf("init prop %q: null index: %w", prop.Name, err)
				}
				return nil
			})
		}

		if s.index.invertedIndexConfig.IndexPropertyLength {
			eg.Go(func() error {
				if err := s.createPropertyLengthIndex(ctx, &propCopy, makeBucketOptions); err != nil {
					return fmt.Errorf("init prop %q: length index: %w", prop.Name, err)
				}
				return nil
			})
		}
	}

	if len(geoProps) > 0 {
		eg.Go(func() error {
			// one prop failing must not skip the rest, which each own a separate
			// index the shard would otherwise come up without
			ec := errorcompounder.New()
			for _, prop := range geoProps {
				if err := ctx.Err(); err != nil {
					ec.Add(err)
					break
				}
				ec.Add(initValueIndex(prop))
			}
			return ec.ToError()
		})
	}
}

// createsGeoIndex reports whether createPropertyValueIndex builds a geo index
// for prop rather than inverted buckets.
func createsGeoIndex(prop *models.Property) bool {
	if !inverted.HasFilterableIndex(prop) {
		return false
	}
	dt, _ := schema.AsPrimitive(prop.DataType)
	return dt == schema.DataTypeGeoCoordinates
}

type migrationSweepCounts struct {
	recordSetReads atomic.Int64
}

func (s *Shard) updatePropertyBuckets(ctx context.Context,
	eg *enterrors.ErrorGroupWrapper,
	prop *models.Property,
	counts *migrationSweepCounts,
) {
	eg.Go(func() error {
		var sweep *migrationSweepState
		sweepState := func() *migrationSweepState {
			if sweep == nil {
				sweep = s.migrationSweepState()
			}
			return sweep
		}
		defer func() {
			counts.recordSetReads.Add(int64(sweep.recordSetReads()))
		}()
		for _, indexType := range disabledIndexTypes(prop) {
			if s.migratedIndexStands(prop.Name, indexType) {
				continue
			}
			// The whole loop runs inside the RAFT apply, once per shard. Every
			// shard still queued for it drops out here rather than sweeping its
			// own directories for an apply that is already failing.
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("cannot remove %s index for %s property: %w", indexType, prop.Name, err)
			}
			mainBucket, ok := mainBucketForProperty(prop, indexType)
			if !ok {
				return fmt.Errorf("cannot remove %s index for %s property: no main bucket for this index type", indexType, prop.Name)
			}
			if indexType == "filterable" && isGeoHNSWProp(prop) {
				// its filterable index is a graph beside the shard, not a bucket
				if err := s.dropGeoProp(ctx, prop.Name); err != nil {
					return fmt.Errorf("cannot remove %s index for %s property: %w", indexType, prop.Name, err)
				}
				continue
			}
			s.retirePropertyOverlay(prop.Name, indexType)
			if err := s.removePropertyIndexBucket(ctx, mainBucket); err != nil {
				return fmt.Errorf("cannot remove %s index for %s property: %w", indexType, prop.Name, err)
			}
			s.cleanStaleSidecarDirs(ctx, mainBucket, sweepState().committed)
		}
		return nil
	})
}

// disabledIndexTypes drives the sweep in updatePropertyBuckets and names it in
// Index.updateProperty's summary log, so the two can never disagree.
func disabledIndexTypes(prop *models.Property) []string {
	var types []string
	if !inverted.HasFilterableIndex(prop) {
		types = append(types, "filterable")
	}
	if !inverted.HasSearchableIndex(prop) {
		types = append(types, "searchable")
	}
	if !inverted.HasRangeableIndex(prop) {
		types = append(types, "rangeable")
	}
	return types
}

type migrationSweepState struct {
	committed migrationPreservedState
	// One per state: the total should come to one per sweep, not per index type.
	recordReads int
}

func (s *migrationSweepState) recordSetReads() int {
	if s == nil {
		return 0
	}
	return s.recordReads
}

// No disk read: the shard's store is the only writer to .migrations/records/.
func (s *Shard) migrationSweepState() *migrationSweepState {
	store := s.migrationRecordStore()
	return &migrationSweepState{
		recordReads: 1,
		committed:   migrationPreservedStateFromRecords(store.Records(), store.Unreadable()),
	}
}

// CleanStalePartialReindexState removes the on-disk state of a previously
// cancelled (or otherwise abandoned) runtime-reindex for the named
// (propName, indexType), so a retry cannot resume against a partial bucket
// and silently report success.
//
// Crash safety: sidecar buckets shut down before their dirs go (open lsmkv
// handles); the .migrations/records/ record stays, still naming the run's dirs.
func (s *Shard) CleanStalePartialReindexState(ctx context.Context, propName, indexType string,
	dirs *dirNamesCache,
) error {
	mainBucketName, ok := mainBucketForPropertyIndex(propName, indexType)
	if !ok {
		return fmt.Errorf("clean stale partial reindex state: unknown indexType %q", indexType)
	}

	logger := s.index.logger.WithFields(map[string]any{
		"shard":       s.Name(),
		"property":    propName,
		"index_type":  indexType,
		"main_bucket": mainBucketName,
		"operation":   "CleanStalePartialReindexState",
	})

	// Only an unlistable dir withholds this shard's cleanup: any other unreadable record set
	// preserves every sidecar, and the sweep summary's count reports it.
	records, faults, err := migrationRecordsAt(s.pathLSM(), s.index.logger)
	dirs.chargeUnreadableRecordSet(s.pathLSM(), faults, err)
	if err != nil {
		return &cleanupWithheldError{faults: faults}
	}
	committed := migrationPreservedStateFromRecords(records, faults)

	loaded := s.store.GetBucketsByName()
	var shutDown []string
	for bucketName := range loaded {
		if !isSidecarDirOf(bucketName, mainBucketName) {
			continue
		}
		if committed.preservesBucket(bucketName) {
			continue
		}
		if key, prop, ok := committed.mirrorFor(bucketName); ok {
			s.DisarmMigrationMirror(key, prop)
		}
		if err := s.store.ShutdownBucket(ctx, bucketName); err != nil {
			if errors.Is(err, lsmkv.ErrBucketNotFound) {
				// Race with another teardown path (in-flight task's own
				// cancel sidecar shutdown, or restart-bootstrap pre-mark)
				// that already removed this bucket. The desired post-state
				// — bucket gone — is satisfied; keep going.
				continue
			}
			return fmt.Errorf(
				"shutting down stale sidecar bucket %q before partial-reindex cleanup: %w",
				bucketName, err)
		}
		shutDown = append(shutDown, bucketName)
	}
	logger.WithField("buckets_shut_down", shutDown).
		WithField("preserved_sidecars", committed.bucketsOf(mainBucketName)).
		Info("partial-reindex cleanup: sidecar buckets shut down")

	s.cleanStaleSidecarDirsWithPreserved(mainBucketName, committed)
	logger.Info("partial-reindex cleanup: sidecar dirs cleaned")

	return nil
}

// mainBucketForPropertyIndex returns the canonical main bucket name on
// disk for a given (propName, indexType). Used by
// CleanStalePartialReindexState to compute the prefix that identifies
// per-property sidecar buckets.
//
// KNOWN COLLISION (weaviate/weaviate#12574), pre-existing and wider than
// this function: bucket names are "property_<prop>" plus a fixed suffix, and
// property names can collide with them — e.g. "cat_searchable" filterable
// and "cat" searchable share a bucket name, so a sweep of either reaches the
// other's sidecars.
func mainBucketForPropertyIndex(propName, indexType string) (string, bool) {
	return mainBucketForPropertyIndexOfType(propName, false, indexType)
}

// mainBucketForProperty is mainBucketForPropertyIndex for a property whose
// schema is known: the filterable index of a geoCoordinates property with
// geoIndexType "bkd" is its geo bucket, not a roaringset one.
func mainBucketForProperty(prop *models.Property, indexType string) (string, bool) {
	dt, _ := schema.AsPrimitive(prop.DataType)
	geoBucket := dt == schema.DataTypeGeoCoordinates && prop.GeoIndexType == models.PropertyGeoIndexTypeBkd
	return mainBucketForPropertyIndexOfType(prop.Name, geoBucket, indexType)
}

func mainBucketForPropertyIndexOfType(propName string, geoBucket bool, indexType string) (string, bool) {
	if indexType == "filterable" && geoBucket {
		return helpers.BucketGeoFromPropNameLSM(propName), true
	}
	switch indexType {
	case "filterable":
		return helpers.BucketFromPropNameLSM(propName), true
	case "searchable":
		return helpers.BucketSearchableFromPropNameLSM(propName), true
	case "rangeable":
		return helpers.BucketRangeableFromPropNameLSM(propName), true
	}
	return "", false
}

func (s *Shard) cleanStaleSidecarDirs(ctx context.Context, mainBucketName string,
	committed migrationPreservedState,
) {
	keep := map[string]bool{}
	for bucketName := range s.store.GetBucketsByName() {
		if !isSidecarDirOf(bucketName, mainBucketName) {
			continue
		}
		if key, prop, ok := committed.mirrorFor(bucketName); ok {
			s.DisarmMigrationMirror(key, prop)
		}
		if err := s.store.ShutdownBucket(ctx, bucketName); err != nil &&
			!errors.Is(err, lsmkv.ErrBucketNotFound) {
			s.index.logger.WithField("bucket", bucketName).
				Errorf("shutting down a stale sidecar bucket before removing its directory: %v; "+
					"keeping the directory, since removing it under an open bucket fails every write "+
					"carrying this property until the process restarts", err)
			keep[bucketName] = true
		}
	}
	s.cleanStaleSidecarDirsWithPreserved(mainBucketName, migrationPreservingOnly(keep))
}

func (s *Shard) cleanStaleSidecarDirsWithPreserved(mainBucketName string, committed migrationPreservedState) {
	dirs := shardBucketDirs(s.pathLSM())
	entries, err := os.ReadDir(dirs.root)
	if err != nil {
		s.index.logger.WithField("path", dirs.root).
			Errorf("failed to enumerate LSM dir for sidecar cleanup after DELETE: %v; a subsequent re-enable may fail with 'file exists' when RunSwapOnShard tries to rotate buckets", err)
		return
	}
	const what = "a stale sidecar directory"
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !isSidecarDirOf(name, mainBucketName) {
			continue
		}
		if committed.preservesBucket(name) {
			s.index.logger.WithField("dir", name).
				Debug("partial-reindex cleanup: preserving the sidecar dir of a committed migration (live bucket pointer)")
			continue
		}
		path, err := dirs.Path(name, what)
		if err != nil {
			s.index.logger.WithField("dir", name).Errorf("stale sidecar cleanup after DELETE: %v", err)
			continue
		}
		// Drop the registry entry BEFORE removing the dir. The reverse order
		// is also correct (registry is a separate process-local store), but
		// the chosen order matches Bucket.Shutdown's defer (registry.Remove
		// fires before any other shutdown side effect), so a future reader
		// who already knows that contract finds the same shape here. Either
		// step is independently safe to retry / call when no entry exists.
		lsmkv.GlobalBucketRegistry.Remove(path)
		if err := dirs.Discard(name, what); err != nil {
			s.index.logger.WithField("dir", name).
				Errorf("failed to remove stale sidecar bucket dir after index DELETE: %v", err)
		}
	}
}

// sidecarRoleWords are the words every migration sidecar suffix ends in, once
// the generation tail is off, plus "backup"/"map" that only upgrades bring in.
var sidecarRoleWords = schema.SidecarRoleWords

// isSidecarDirOf reports whether name is a per-property sidecar of
// mainBucketName. "__" alone isn't enough: property names may contain "__"
// too, so "property_a__b" is "a__b"'s own main bucket, not a sidecar of "a"
// — the trailing role word decides instead. Shared with
// [hasStalePartialReindexState] for the same hydrate-or-skip decision.
//
// Still too weak: a property named "a__<word>_<role>" (or "a___del") reads as
// a sidecar of "a" on all three index types, so sweeping "a" deletes that
// property's live bucket. weaviate/weaviate#12621
func isSidecarDirOf(name, mainBucketName string) bool {
	if name == mainBucketName+lsmkv.ReplacedBucketDirSuffix {
		return true
	}
	suffix, ok := strings.CutPrefix(name, mainBucketName+"__")
	if !ok {
		return false
	}
	return slices.Contains(sidecarRoleWords, sidecarRoleWord(suffix))
}

// sidecarRoleWord returns a sidecar suffix's trailing word, ignoring the
// "_<gen>" tail [genSuffix] appends. Shared with the property-name check that
// refuses a name of this shape at creation time.
func sidecarRoleWord(suffix string) string {
	return schema.SidecarRoleWord(suffix)
}

// removePropertyIndexBucket is removeBucket, holding off a rebuild of a geo
// bucket, which would otherwise recreate the bucket this removes.
func (s *Shard) removePropertyIndexBucket(ctx context.Context, bucketName string) error {
	s.geoInitLock.Lock()
	defer s.geoInitLock.Unlock()
	return s.removeBucket(ctx, bucketName)
}

func (s *Shard) removeBucket(ctx context.Context, bucketName string) error {
	// Shutdown the bucket first - after this point, the bucket cannot be used
	if s.store.Bucket(bucketName) != nil {
		if err := s.store.ShutdownBucket(ctx, bucketName); err != nil {
			return fmt.Errorf("failed to shutdown bucket %s: %w", bucketName, err)
		}
	}
	// Remove the directory even if the store forgot the bucket: a removal
	// that failed here after the shutdown left it behind.
	if err := removeDirIfExists(s.pathLSM(), bucketName); err != nil {
		return fmt.Errorf("bucket %s shut down successfully but directory removal failed: %w", bucketName, err)
	}
	return nil
}

func removeDirIfExists(parentDir, dirName string) error {
	dirPath := filepath.Join(parentDir, dirName)
	if _, err := os.Stat(dirPath); !os.IsNotExist(err) {
		if err := os.RemoveAll(dirPath); err != nil {
			return fmt.Errorf("failed to remove data for %s: "+
				"orphaned data remains at %s (manual cleanup may be required): %w", dirName, dirPath, err)
		}
	}
	return nil
}

func (s *Shard) createPropertyValueIndex(ctx context.Context, prop *models.Property,
	makeBucketOptions lsmkv.MakeBucketOptions,
) error {
	if err := s.isReadOnly(); err != nil {
		return err
	}

	if usesGeoBucket(prop) {
		return s.initGeoBucket(ctx, prop, makeBucketOptions)
	}
	if createsGeoIndex(prop) {
		return s.initGeoProp(prop)
	}

	if inverted.HasFilterableIndex(prop) {
		if schema.IsRefDataType(prop.DataType) {
			if err := s.store.CreateOrLoadBucket(ctx,
				helpers.BucketFromPropNameMetaCountLSM(prop.Name),
				makeBucketOptions(lsmkv.StrategyRoaringSet, s.filterableReadMode(prop.Name))...,
			); err != nil {
				return err
			}
		}

		if err := s.store.CreateOrLoadBucket(ctx,
			helpers.BucketFromPropNameLSM(prop.Name),
			makeBucketOptions(lsmkv.StrategyRoaringSet, s.filterableReadMode(prop.Name))...,
		); err != nil {
			return err
		}
	}

	if inverted.HasSearchableIndex(prop) {
		// The per-property stamp overrides the class-level flag: a new tenant
		// shard on a permanently-partial class must create a blockmax bucket for
		// an already-stamped property, not default to the class-wide WAND flag.
		blockmax := s.usingBlockMaxWAND
		if prop.SearchableBlockmax != nil {
			blockmax = *prop.SearchableBlockmax
		}
		strategy := lsmkv.DefaultSearchableStrategy(blockmax)
		searchableBucketOpts := makeBucketOptions(strategy)

		if s.class.InvertedIndexConfig != nil {
			searchableBucketOpts = append(searchableBucketOpts, lsmkv.WithBM25Config(s.class.InvertedIndexConfig.Bm25))
		}

		bucketName := helpers.BucketSearchableFromPropNameLSM(prop.Name)
		if err := s.store.CreateOrLoadBucket(ctx, bucketName, searchableBucketOpts...); err != nil {
			return err
		}

		bucket, release := s.store.AcquireBucketForRead(bucketName)
		if bucket == nil {
			return fmt.Errorf("searchable bucket %q of shard %q: %w", bucketName, s.name, lsmkv.ErrBucketNotFound)
		}
		actualStrategy := bucket.Strategy()
		release()
		if actualStrategy == lsmkv.StrategyInverted {
			s.markSearchableBlockmaxProperties(prop.Name)
		}
	}

	if inverted.HasRangeableIndex(prop) {
		if err := s.store.CreateOrLoadBucket(ctx,
			helpers.BucketRangeableFromPropNameLSM(prop.Name),
			makeBucketOptions(lsmkv.StrategyRoaringSetRange, s.rangeableMemoryMode(prop.Name))...,
		); err != nil {
			return err
		}
	}

	return nil
}

func (s *Shard) createPropertyLengthIndex(ctx context.Context, prop *models.Property,
	makeBucketOptions lsmkv.MakeBucketOptions,
) error {
	if err := s.isReadOnly(); err != nil {
		return err
	}

	// some datatypes are not added to the inverted index, so we can skip them here
	switch schema.DataType(prop.DataType[0]) {
	case schema.DataTypeGeoCoordinates, schema.DataTypePhoneNumber, schema.DataTypeBlob, schema.DataTypeBlobHash, schema.DataTypeInt,
		schema.DataTypeNumber, schema.DataTypeBoolean, schema.DataTypeDate:
		return nil
	default:
	}

	return s.store.CreateOrLoadBucket(ctx,
		helpers.BucketFromPropNameLengthLSM(prop.Name),
		makeBucketOptions(lsmkv.StrategyRoaringSet, s.filterableReadMode(prop.Name))...,
	)
}

func (s *Shard) createPropertyNullIndex(ctx context.Context, prop *models.Property,
	makeBucketOptions lsmkv.MakeBucketOptions,
) error {
	if err := s.isReadOnly(); err != nil {
		return err
	}

	return s.store.CreateOrLoadBucket(ctx,
		helpers.BucketFromPropNameNullLSM(prop.Name),
		makeBucketOptions(lsmkv.StrategyRoaringSet, s.filterableReadMode(prop.Name))...,
	)
}

func (s *Shard) addIDProperty(ctx context.Context) error {
	if err := s.isReadOnly(); err != nil {
		return err
	}

	err := s.store.CreateOrLoadBucket(ctx,
		helpers.BucketFromPropNameLSM(filters.InternalPropID),
		s.makeDefaultBucketOptions(lsmkv.StrategySetCollection,
			s.filterableReadMode(filters.InternalPropID))...,
	)
	if err != nil {
		return fmt.Errorf("create id property: %w", err)
	}
	return nil
}

func (s *Shard) createDimensionsBucket(ctx context.Context, name string) error {
	if err := s.isReadOnly(); err != nil {
		return err
	}
	return s.loadDimensionsBucket(ctx, name)
}

// loadDimensionsBucket, unlike createDimensionsBucket, does not refuse a read only shard.
func (s *Shard) loadDimensionsBucket(ctx context.Context, name string) error {
	bucketPath := filepath.Join(s.pathLSM(), name)
	strategy, err := lsmkv.DetermineUnloadedBucketStrategyAmong(bucketPath, lsmkv.DimensionsBucketPrioritizedStrategies)
	if err != nil {
		return fmt.Errorf("determine dimensions bucket strategy: %w", err)
	}

	if err = s.store.CreateOrLoadBucket(ctx, name, s.makeDefaultBucketOptions(strategy)...); err != nil {
		return fmt.Errorf("create dimensions bucket: %w", err)
	}
	return nil
}

func (s *Shard) addDimensionsProperty(ctx context.Context) error {
	if err := s.isReadOnly(); err != nil {
		return err
	}

	// a usage scan that takes the shard for unloaded must not open the bucket meanwhile
	unlock, err := shardusage.LockUnloadedDimensionsBucket(ctx, s.index.path(), s.name)
	if err != nil {
		return fmt.Errorf("create dimensions tracking property: %w", err)
	}
	defer unlock()

	// nothing can read or write the bucket yet, so a migration needs no double writes
	if _, err := shardusage.PrepareDimensionsBucket(ctx, s.index.logger, s.index.path(), s.name,
		s.index.Config.MigrateDimensionsToRoaringSet); err != nil {
		return fmt.Errorf("create dimensions tracking property: %w", err)
	}

	if err := s.createDimensionsBucket(ctx, helpers.DimensionsBucketLSM); err != nil {
		return fmt.Errorf("create dimensions tracking property: %w", err)
	}

	return nil
}

func (s *Shard) addTimestampProperties(ctx context.Context) error {
	if err := s.isReadOnly(); err != nil {
		return err
	}

	if err := s.addCreationTimeUnixProperty(ctx); err != nil {
		return fmt.Errorf("create creation time property: %w", err)
	}

	if err := s.addLastUpdateTimeUnixProperty(ctx); err != nil {
		return fmt.Errorf("create last update time property: %w", err)
	}

	return nil
}

func (s *Shard) addCreationTimeUnixProperty(ctx context.Context) error {
	return s.store.CreateOrLoadBucket(ctx,
		helpers.BucketFromPropNameLSM(filters.InternalPropCreationTimeUnix),
		s.makeDefaultBucketOptions(lsmkv.StrategyRoaringSet,
			s.filterableReadMode(filters.InternalPropCreationTimeUnix))...,
	)
}

func (s *Shard) addLastUpdateTimeUnixProperty(ctx context.Context) error {
	return s.store.CreateOrLoadBucket(ctx,
		helpers.BucketFromPropNameLSM(filters.InternalPropLastUpdateTimeUnix),
		s.makeDefaultBucketOptions(lsmkv.StrategyRoaringSet,
			s.filterableReadMode(filters.InternalPropLastUpdateTimeUnix))...,
	)
}

func (s *Shard) markSearchableBlockmaxProperties(propNames ...string) {
	s.searchableBlockmaxPropNamesLock.Lock()
	s.searchableBlockmaxPropNames = append(s.searchableBlockmaxPropNames, propNames...)
	s.searchableBlockmaxPropNamesLock.Unlock()
}

func (s *Shard) getSearchableBlockmaxProperties() []string {
	// since slice is only appended, it should be safe to return it that way
	s.searchableBlockmaxPropNamesLock.Lock()
	defer s.searchableBlockmaxPropNamesLock.Unlock()
	return s.searchableBlockmaxPropNames
}
