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
	"encoding/binary"
	"fmt"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	dynamicent "github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	flatent "github.com/weaviate/weaviate/entities/vectorindex/flat"
	hfreshent "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	hnswent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	postingedgeent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

type DimensionCategory int

const (
	DimensionCategoryStandard DimensionCategory = iota
	DimensionCategoryPQ
	DimensionCategoryBQ
	DimensionCategorySQ
	DimensionCategoryRQ
	DimensionCategoryAuto
)

type DimensionInfo struct {
	category DimensionCategory
	segments int
	bits     int16
}

func (c DimensionCategory) String() string {
	switch c {
	case DimensionCategoryPQ:
		return "pq"
	case DimensionCategoryBQ:
		return "bq"
	case DimensionCategorySQ:
		return "sq"
	case DimensionCategoryRQ:
		return "rq"
	case DimensionCategoryAuto:
		return "auto"
	default:
		return "standard"
	}
}

// DimensionsUsage scans the dimensions bucket for a given vector, see shardusage.ScanTargetVectorDimensions
func (s *Shard) DimensionsUsage(ctx context.Context, targetVector string, opts shardusage.ScanOpts) (shardusage.DimensionsScan, error) {
	b := s.store.Bucket(helpers.DimensionsBucketLSM)
	if b == nil {
		return shardusage.DimensionsScan{}, errors.Errorf("dimensionsUsage: no bucket dimensions")
	}
	return shardusage.ScanTargetVectorDimensions(ctx, b, targetVector, opts)
}

// dimensionsScanOpts reads a vector without a config as a single vector.
func dimensionsScanOpts(cfg schemaConfig.VectorIndexConfig) shardusage.ScanOpts {
	return shardusage.ScanOpts{MultiVector: cfg != nil && cfg.IsMultiVector()}
}

// Dimensions returns the total number of dimensions for a given vector
func (s *Shard) Dimensions(ctx context.Context, targetVector string) (int, error) {
	scan, err := s.calcTargetVectorDimensions(ctx, targetVector, dimensionsScanOpts(s.index.vectorIndexConfig(targetVector)))
	if err != nil {
		return 0, err
	}
	return scan.TotalDimensions(), nil
}

func (s *Shard) QuantizedDimensions(ctx context.Context, targetVector string, segments int) (int, error) {
	scan, err := s.calcTargetVectorDimensions(ctx, targetVector, dimensionsScanOpts(s.index.vectorIndexConfig(targetVector)))
	if err != nil {
		return 0, err
	}
	return quantizedDimensions(scan.Totals(), segments), nil
}

// quantizedDimensions is the PQ segments of every object counted together. Unset
// segments are derived per row, as a multi-vector's rows differ in dimensionality.
func quantizedDimensions(totals shardusage.DimensionsTotals, segments int) int {
	if segments > 0 {
		return totals.Count * segments
	}
	return totals.OptimalSegments
}

func (s *Shard) calcTargetVectorDimensions(ctx context.Context, targetVector string, opts shardusage.ScanOpts,
) (shardusage.DimensionsScan, error) {
	if b := s.store.Bucket(helpers.DimensionsBucketLSM); b != nil {
		return shardusage.ScanTargetVectorDimensions(ctx, b, targetVector, opts)
	}
	if s.index.Config.TrackVectorDimensions {
		return shardusage.DimensionsScan{}, errors.Errorf("calcTargetVectorDimensions: no bucket dimensions")
	}
	// A shard that does not track dimensions never opened the bucket, so read what
	// an earlier tracking run left on disk — the same source an unloaded shard
	// reads, so one shard reports the same either way.
	return shardusage.CalculateUnloadedDimensionsUsage(ctx, s.index.logger, s.index.path(), s.name, targetVector, opts)
}

// DimensionMetrics represents the dimension tracking metrics for a vector.
// The metrics are used to track memory usage and performance characteristics
// of different vector compression methods.
//
// Usage patterns:
// - Standard vectors: Only Uncompressed is set (4 bytes per dimension)
// - PQ (Product Quantization): Only Compressed is set (1 byte per segment)
// - BQ (Binary Quantization): Only Compressed is set (1 bit per dimension, packed in uint64 blocks)
//
// The metrics are aggregated across all vectors in a shard and published
// to Prometheus for monitoring and capacity planning.
type DimensionMetrics struct {
	Uncompressed int // Uncompressed dimensions count (for standard vectors)
	Compressed   int // Compressed dimensions count (for PQ/BQ vectors)
}

// Add creates a new DimensionMetrics instance with total values summed pairwise.
func (dm DimensionMetrics) Add(add DimensionMetrics) DimensionMetrics {
	return DimensionMetrics{
		Uncompressed: dm.Uncompressed + add.Uncompressed,
		Compressed:   dm.Compressed + add.Compressed,
	}
}

// Set shard's vector_dimensions_sum and vector_segments_sum metrics to 0.
func (s *Shard) clearDimensionMetrics() {
	if s.promMetrics == nil {
		return
	}
	clearDimensionMetrics(s.index.Config, s.promMetrics, s.index.Config.ClassName.String(), s.name)
}

// Set shard's vector_dimensions_sum and vector_segments_sum metrics to 0.
//
// Vector dimension metrics are collected on the node level and
// are normally _polled_ from each shard. Shard dimension metrics
// should only be updated on the shard level iff it is being shut
// down or dropped and metrics grouping is disabled.
// If metrics grouping is enabled, the difference is eventually
// accounted for the next time nodeWideMetricsObserver recalculates
// total vector dimensions, because only _active_ shards are considered.
func clearDimensionMetrics(cfg IndexConfig, promMetrics *monitoring.PrometheusMetrics, className, shardName string) {
	if promMetrics == nil || !cfg.TrackVectorDimensions || promMetrics.Group {
		return
	}
	namespace := namespacing.NamespaceFromQualified(className)
	if g, err := promMetrics.VectorDimensionsSum.
		GetMetricWithLabelValues(className, shardName, namespace); err == nil {
		g.Set(0)
	}
	if g, err := promMetrics.VectorSegmentsSum.
		GetMetricWithLabelValues(className, shardName, namespace); err == nil {
		g.Set(0)
	}
}

func GetDimensionCategoryLegacy(cfg schemaConfig.VectorIndexConfig) DimensionInfo {
	// We have special dimension tracking for BQ and PQ to represent reduced costs
	// these are published under the separate vector_segments_dimensions metric
	if hnswUserConfig, ok := cfg.(hnswent.UserConfig); ok {
		if hnswUserConfig.PQ.Enabled {
			return DimensionInfo{category: DimensionCategoryPQ, segments: hnswUserConfig.PQ.Segments}
		}
		if hnswUserConfig.BQ.Enabled {
			return DimensionInfo{category: DimensionCategoryBQ}
		}
		if hnswUserConfig.SQ.Enabled {
			return DimensionInfo{category: DimensionCategorySQ}
		}
		if hnswUserConfig.RQ.Enabled {
			return DimensionInfo{category: DimensionCategoryRQ, bits: hnswUserConfig.RQ.Bits}
		}
	}
	return DimensionInfo{category: DimensionCategoryStandard}
}

func GetDimensionCategory(cfg schemaConfig.VectorIndexConfig, dynamicUpgraded bool) DimensionInfo {
	// We have special dimension tracking for BQ and PQ to represent reduced costs
	// these are published under the separate vector_segments_dimensions metric
	switch config := cfg.(type) {
	case hnswent.UserConfig:
		return getHNSWCompression(config)
	case flatent.UserConfig:
		return getFlatCompression(config)
	case dynamicent.UserConfig:
		return getDynamicCompression(config, dynamicUpgraded)
	case hfreshent.UserConfig:
		return DimensionInfo{category: DimensionCategoryAuto}
	case postingedgeent.UserConfig:
		// As hfresh: its codes are fixed, 1-bit RQ.
		return DimensionInfo{category: DimensionCategoryAuto}
	default:
		return DimensionInfo{category: DimensionCategoryStandard}
	}
}

// getHNSWCompression extracts compression info from HNSW configuration
func getHNSWCompression(config hnswent.UserConfig) DimensionInfo {
	if config.PQ.Enabled {
		return DimensionInfo{category: DimensionCategoryPQ, segments: config.PQ.Segments}
	}
	if config.BQ.Enabled {
		return DimensionInfo{category: DimensionCategoryBQ}
	}
	if config.SQ.Enabled {
		return DimensionInfo{category: DimensionCategorySQ}
	}
	if config.RQ.Enabled {
		return DimensionInfo{category: DimensionCategoryRQ, bits: config.RQ.Bits}
	}
	return DimensionInfo{category: DimensionCategoryStandard}
}

// getFlatCompression extracts compression info from Flat configuration
func getFlatCompression(config flatent.UserConfig) DimensionInfo {
	if config.BQ.Enabled {
		return DimensionInfo{category: DimensionCategoryBQ}
	}
	if config.RQ.Enabled {
		return DimensionInfo{category: DimensionCategoryRQ, bits: int16(config.RQ.Bits)}
	}
	// Note: Flat indices only support BQ compression currently
	return DimensionInfo{category: DimensionCategoryStandard}
}

// getDynamicCompression extracts compression info from Dynamic configuration
// Dynamic indices can switch between HNSW and Flat based on data size.
// For metrics purposes, we check both configurations and return the first enabled compression.
func getDynamicCompression(config dynamicent.UserConfig, dynamicUpgraded bool) DimensionInfo {
	if dynamicUpgraded {
		return getHNSWCompression(config.HnswUC)
	} else {
		return getFlatCompression(config.FlatUC)
	}
}

// compressionRatio reports how many times smaller a compressed vector is than
// its float32 form, by asking the quantizer the configuration selects. Each
// quantizer derives the ratio from the dimensions alone, so an unloaded shard
// can report it without its index.
//
// quantizedVectorsExist says whether the shard's quantized vectors bucket holds
// anything, which the configuration does not settle: PQ and SQ wait for their
// training limit before compressing anything, and until then the vectors on disk
// are float32. hfresh is exempt — it keeps its codes in its own postings.
func (di DimensionInfo) compressionRatio(dimensions int, quantizedVectorsExist bool) float64 {
	if !quantizedVectorsExist && di.category != DimensionCategoryAuto {
		return compressionhelpers.UncompressedStats{}.CompressionRatio(dimensions)
	}

	var stats compressionhelpers.CompressionStats
	switch di.category {
	case DimensionCategoryPQ:
		stats = compressionhelpers.PQStats{M: correctEmptySegments(di.segments, dimensions)}
	case DimensionCategoryBQ:
		stats = compressionhelpers.BQStats{}
	case DimensionCategorySQ:
		stats = compressionhelpers.SQStats{}
	case DimensionCategoryRQ:
		if di.bits == 1 {
			stats = compressionhelpers.BinaryRQStats{}
		} else {
			stats = compressionhelpers.RQStats{Bits: uint32(di.bits)}
		}
	case DimensionCategoryAuto:
		// hfresh quantizes with RQ on 1 bit; its config validation rejects
		// disabling it or asking for another bit count
		stats = compressionhelpers.BinaryRQStats{}
	default:
		stats = compressionhelpers.UncompressedStats{}
	}
	return vectorCompressionRatio(stats, dimensions)
}

// vectorCompressionRatio turns a quantizer's stats into the ratio the usage
// report carries, for a loaded shard's index and an unloaded shard's
// configuration alike.
func vectorCompressionRatio(stats compressionhelpers.CompressionStats, dimensions int) float64 {
	// with nothing tracked there is nothing to compress, and PQ's optimal
	// segment count would collapse to zero and divide by it
	if dimensions <= 0 {
		return compressionhelpers.UncompressedStats{}.CompressionRatio(dimensions)
	}
	return stats.CompressionRatio(dimensions)
}

func correctEmptySegments(segments int, dimensions int) int {
	// If segments is 0 (unset), in this case PQ will calculate the number of segments
	// based on the number of dimensions
	if segments > 0 {
		return segments
	}
	return common.CalculateOptimalSegments(dimensions)
}

// extendDimensionTrackerLSM records a vector's dimensions, but only for a vector
// this shard still indexes. A drop removes the index in the schema apply and
// clears the rows later, on the drop task. A write that checked the class
// before the drop can arrive here after that clear, and would bring the rows
// back for a re-created vector of the same name to inherit. The check sits at
// the write so nothing can stall between the two.
func (s *Shard) extendDimensionTrackerLSM(dimLength int, docID uint64, targetVector string) error {
	if _, ok := s.vectors.get(targetVector); !ok {
		return nil
	}
	return s.addToDimensionBucket(dimLength, docID, targetVector, false)
}

// Key (target vector name and dimensionality) | Value Doc IDs
// targetVector,128 | 1,2,4,5,17
// targetVector,128 | 1,2,4,5,17, Tombstone 4,
func (s *Shard) removeDimensionsLSM(dimLength int, docID uint64, targetVector string) error {
	return s.addToDimensionBucket(dimLength, docID, targetVector, true)
}

// removeAllDimensionsLSM clears every dimension row targetVector owns.
//
// A missing bucket means the shard never tracked dimensions — unless it is
// shutting down, because Store.Shutdown blanks bucketsByName before it drains.
// Reporting success there would lose the clear for good: the finalizer then
// drops the name from the schema and no route ever looks at it again. Callers
// that can race a teardown hold preventShutdown; this is what catches the ones
// that forget.
func (s *Shard) removeAllDimensionsLSM(ctx context.Context, targetVector string) error {
	// Stops when the shard is dropped. Store.Shutdown waits on the pin below, so
	// a tenant or collection delete, which is a RAFT apply, would otherwise wait
	// out the rest of the clear once its reference drain gives up.
	if s.shutCtx != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(s.shutCtx, cancel)
		defer stop()
		// AfterFunc cancels on its own goroutine even when shutCtx is already
		// done, which could let the first chunk through.
		if s.shutCtx.Err() != nil {
			cancel()
		}
	}

	// Pinned, not just fetched: the clear walks the bucket and then writes to
	// it, and replaceDimensionsBucket can swap this bucket underneath it
	// (Store.ReplaceBuckets). The pin also covers the segments its cursors read,
	// which a concurrent Shutdown would otherwise unmap.
	b, release := s.store.AcquireBucketForRead(helpers.DimensionsBucketLSM)
	defer release()
	if b == nil {
		if s.shut.Load() || s.shutdownRequested.Load() {
			return fmt.Errorf("remove dimensions for %q: %w", targetVector, errAlreadyShutdown)
		}
		return nil
	}
	if err := shardusage.RemoveTargetVectorDimensions(ctx, b, targetVector); err != nil {
		if s.shutCtx != nil && s.shutCtx.Err() != nil {
			return fmt.Errorf("remove dimensions for %q: %w", targetVector, context.Cause(s.shutCtx))
		}
		return err
	}
	// Written through before returning, as every write path does. The caller
	// records the drop complete next, and nothing retries a clear that a
	// process crash undid.
	return b.WriteWAL()
}

func (s *Shard) addToDimensionBucket(dimLength int, docID uint64, vecName string, tombstone bool) error {
	b := s.store.Bucket(helpers.DimensionsBucketLSM)
	if b == nil {
		return errors.Errorf("add dimension bucket: no bucket dimensions")
	}

	if err := lsmkv.CheckExpectedStrategy(b.Strategy(), lsmkv.StrategyMapCollection, lsmkv.StrategyRoaringSet); err != nil {
		return fmt.Errorf("addToDimensionBucket: %w", err)
	}

	vecNameBytes := []byte(vecName)
	nameLen := len(vecNameBytes)
	dim := uint32(dimLength)

	switch b.Strategy() {
	case lsmkv.StrategyMapCollection:
		// Since weaviate 1.34 default dimension bucket strategy is StrategyRoaringSet.
		// For backward compatibility StrategyMapCollection is still supported.

		// 8 bytes for doc id (map key)
		// 4 bytes for dim count (row key)
		// len(vecName) bytes for vector name (prefix of row key)
		buf := make([]byte, 12+nameLen)
		binary.LittleEndian.PutUint64(buf[:8], docID)
		binary.LittleEndian.PutUint32(buf[8+nameLen:], dim)
		copy(buf[8:], vecNameBytes)

		return b.MapSet(buf[8:], lsmkv.MapPair{
			Key:       buf[:8],
			Value:     []byte{},
			Tombstone: tombstone,
		})
	default:
		key := make([]byte, nameLen+4) // 4 for uint32 dimLength
		copy(key[:nameLen], vecNameBytes)
		binary.LittleEndian.PutUint32(key[nameLen:], dim)

		if tombstone {
			return b.RoaringSetRemoveOne(key, docID)
		}
		return b.RoaringSetAddOne(key, docID)
	}
}
