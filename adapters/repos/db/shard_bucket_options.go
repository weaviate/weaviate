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
	"slices"
	"time"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/usecases/config"
)

// makeDefaultBucketOptions returns the shard's default options for strategy followed by
// customOptions, which win since a later option overrides an earlier one.
func (s *Shard) makeDefaultBucketOptions(strategy string, customOptions ...lsmkv.BucketOption) []lsmkv.BucketOption {
	options := []lsmkv.BucketOption{
		lsmkv.WithStrategy(strategy),
		lsmkv.WithPread(s.index.Config.AvoidMMap),
		lsmkv.WithAllocChecker(s.index.allocChecker),
		lsmkv.WithMaxSegmentSize(s.index.Config.MaxSegmentSize),
		lsmkv.WithSegmentsChecksumValidationEnabled(s.index.Config.LSMEnableSegmentsChecksumValidation),
		lsmkv.WithMinMMapSize(s.index.Config.MinMMapSize),
		lsmkv.WithMinWalThreshold(s.index.Config.MaxReuseWalSize),
		lsmkv.WithWriteSegmentInfoIntoFileName(s.index.Config.SegmentInfoIntoFileNameEnabled),
		lsmkv.WithWriteMetadata(s.index.Config.WriteMetadataFilesEnabled),
		lsmkv.WithDirtyThreshold(
			time.Duration(s.index.Config.MemtablesFlushDirtyAfter) * time.Second),
		lsmkv.WithSegmentsCleanupInterval(
			time.Duration(s.index.Config.SegmentsCleanupIntervalSeconds) * time.Second),
		lsmkv.WithDynamicMemtableSizing(
			s.index.Config.MemtablesInitialSizeMB*1024*1024,
			s.index.Config.MemtablesMaxSizeMB*1024*1024,
			s.index.Config.MemtablesMinActiveSeconds,
			s.index.Config.MemtablesMaxActiveSeconds,
		),
		lsmkv.WithLazySegmentLoading(s.lazySegmentLoadingEnabled),
	}

	switch strategy {
	case lsmkv.StrategyRoaringSet:
		options = append(options,
			lsmkv.WithBitmapBufPool(s.bitmapBufPool),
		)
	case lsmkv.StrategyRoaringSetRange:
		options = append(options,
			lsmkv.WithBitmapBufPool(s.bitmapBufPool),
			// Only a creator holds the property name this resolves against,
			// so each appends its own value after this one, which wins.
			lsmkv.WithKeepSegmentsInMemory(slices.Contains(
				s.index.Config.IndexRangeableInMemoryProps, config.AllProperties)),
			lsmkv.WithUseBloomFilter(false),
		)
	case lsmkv.StrategyMapCollection:
		if s.versioner.Version() < 2 {
			options = append(options,
				lsmkv.WithLegacyMapSorting(),
			)
		}
	case lsmkv.StrategyInverted:
		options = append(options,
			lsmkv.WithLazyPropertyLengths(s.index.Config.LazyPropertyLengthsEnabled),
			lsmkv.WithBM25FilterTombMergeGateRatio(s.index.Config.BM25FilterTombMergeGateRatio),
		)
	}

	return append(options, customOptions...)
}

// filterableReadMode returns the WithPread option INDEX_FILTERABLE_MMAP sets for
// propName's filterable buckets.
func (s *Shard) filterableReadMode(propName string) lsmkv.BucketOption {
	return lsmkv.WithPread(s.index.Config.filterableUsesPread(propName))
}

// rangeableMemoryMode returns the WithKeepSegmentsInMemory option
// INDEX_RANGEABLE_IN_MEMORY sets for propName's rangeable bucket.
func (s *Shard) rangeableMemoryMode(propName string) lsmkv.BucketOption {
	return lsmkv.WithKeepSegmentsInMemory(s.index.Config.keepRangeableInMemory(propName))
}

func (s *Shard) overwrittenMakeDefaultBucketOptions(overwrittenDefaults ...lsmkv.BucketOption) lsmkv.MakeBucketOptions {
	return func(strategy string, customOptions ...lsmkv.BucketOption) []lsmkv.BucketOption {
		return s.makeDefaultBucketOptions(strategy, append(overwrittenDefaults, customOptions...)...)
	}
}
