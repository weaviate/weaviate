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
	"sync"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	"github.com/weaviate/weaviate/cluster/usage/types"
	"github.com/weaviate/weaviate/entities/diskio"
	"github.com/weaviate/weaviate/entities/models"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	entflat "github.com/weaviate/weaviate/entities/vectorindex/flat"
	enthfresh "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// TestIndex_UsageForCollection_MultiVectorRows pins that a multi-vector whose objects
// differ in token count, and so spread over several dimensions rows, is reported as one
// entry averaged over all of them on the loaded and the unloaded path.
func TestIndex_UsageForCollection_MultiVectorRows(t *testing.T) {
	const (
		multiVector  = "colbert"
		singleVector = "single"
		tenantName   = "test-tenant"
	)
	objectCount := int(populatedObjectsCount)
	muvera := enthnsw.MuveraConfig{Enabled: true, KSim: 2, DProjections: 4, Repetitions: 2}

	tests := []struct {
		name     string
		tokenDim int
		tokens   func(i int) int
		muvera   bool
		hfresh   bool
		wantRows []types.Dimensionality
		// wantReported defaults to wantRows
		wantReported []types.Dimensionality
	}{
		{
			name:     "token counts differ",
			tokenDim: 32,
			tokens:   func(i int) int { return 2 + i%3 },
			wantRows: []types.Dimensionality{
				{Dimensions: 64, Count: 7},
				{Dimensions: 96, Count: 7},
				{Dimensions: 128, Count: 6},
			},
			// 1888 dimensions over 20 objects, 94.4 rounded
			wantReported: []types.Dimensionality{{Dimensions: 94, Count: objectCount}},
		},
		{
			// little-endian keys put the 200 row last in the bucket
			name:     "rows whose key order is not their numeric order",
			tokenDim: 100,
			tokens:   func(i int) int { return 2 + i%3 },
			wantRows: []types.Dimensionality{
				{Dimensions: 200, Count: 7},
				{Dimensions: 300, Count: 7},
				{Dimensions: 400, Count: 6},
			},
			wantReported: []types.Dimensionality{{Dimensions: 295, Count: objectCount}},
		},
		{
			name:     "every object has the same token count",
			tokenDim: 32,
			tokens:   func(i int) int { return 3 },
			wantRows: []types.Dimensionality{{Dimensions: 96, Count: objectCount}},
		},
		{
			name:     "muvera with differing token counts",
			tokenDim: 32,
			tokens:   func(i int) int { return 2 + i%3 },
			muvera:   true,
			wantRows: []types.Dimensionality{
				{Dimensions: 64, Count: 7},
				{Dimensions: 96, Count: 7},
				{Dimensions: 128, Count: 6},
			},
			wantReported: []types.Dimensionality{{Dimensions: muvera.EncodedDimensions(), Count: objectCount}},
		},
		{
			name:     "hfresh muvera with differing token counts",
			tokenDim: 32,
			tokens:   func(i int) int { return 2 + i%3 },
			muvera:   true,
			hfresh:   true,
			wantRows: []types.Dimensionality{
				{Dimensions: 64, Count: 7},
				{Dimensions: 96, Count: 7},
				{Dimensions: 128, Count: 6},
			},
			wantReported: []types.Dimensionality{{Dimensions: muvera.EncodedDimensions(), Count: objectCount}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			if tt.wantReported == nil {
				tt.wantReported = tt.wantRows
			}

			multiCfg := enthnsw.NewDefaultUserConfig()
			multiCfg.Multivector.Enabled = true
			if tt.muvera {
				multiCfg.Multivector.MuveraConfig = muvera
			}
			var multiVectorCfg schemaConfig.VectorIndexConfig = multiCfg
			if tt.hfresh {
				// hfresh sets only the muvera flag
				hfreshCfg := enthfresh.NewDefaultUserConfig()
				hfreshCfg.Multivector.MuveraConfig = muvera
				multiVectorCfg = hfreshCfg
			}
			singleCfg := entflat.NewDefaultUserConfig()

			index, vectorConfigs := setupPopulatedLazyIndex(ctx, t, usageIndexParams{
				namedVectors: map[string]models.VectorConfig{
					multiVector:  {VectorIndexType: multiVectorCfg.IndexType(), VectorIndexConfig: multiVectorCfg},
					singleVector: {VectorIndexType: singleCfg.IndexType(), VectorIndexConfig: singleCfg},
				},
				vectorDimensions:  tt.tokenDim,
				multiVectorTokens: tt.tokens,
			})
			t.Cleanup(func() { _ = index.Shutdown(ctx) })

			multiVectorFloats := 0
			for i := range objectCount {
				multiVectorFloats += tt.tokens(i) * tt.tokenDim
			}
			singleVectorFloats := objectCount * tt.tokenDim

			reported := func(t *testing.T, shardUsage *types.ShardUsage, targetVector string) []types.Dimensionality {
				t.Helper()
				for _, vectorUsage := range shardUsage.NamedVectors {
					if vectorUsage.Name != targetVector {
						continue
					}
					dimensionalities := make([]types.Dimensionality, 0, len(vectorUsage.Dimensionalities))
					for _, dimensionality := range vectorUsage.Dimensionalities {
						dimensionalities = append(dimensionalities, *dimensionality)
					}
					return dimensionalities
				}
				require.Failf(t, "vector missing from the usage report", "vector %q", targetVector)
				return nil
			}
			assertReport := func(t *testing.T, shardUsage *types.ShardUsage) {
				t.Helper()
				for _, vectorUsage := range shardUsage.NamedVectors {
					if vectorUsage.Name == multiVector {
						require.NotNil(t, vectorUsage.MultiVectorConfig)
						assert.True(t, vectorUsage.MultiVectorConfig.Enabled)
						require.NotNil(t, vectorUsage.MultiVectorConfig.MuveraConfig)
						assert.Equal(t, tt.muvera, vectorUsage.MultiVectorConfig.MuveraConfig.Enabled)
					}
				}
				assert.Equal(t, tt.wantReported, reported(t, shardUsage, multiVector))
				assert.Equal(t, []types.Dimensionality{{Dimensions: tt.tokenDim, Count: objectCount}},
					reported(t, shardUsage, singleVector), "a single vector keeps its one entry")
			}

			shardLike, releaseShard, err := index.GetShard(ctx, tenantName)
			require.NoError(t, err)
			// a failed assertion must not leave the shard pinned for the index shutdown
			var released sync.Once
			release := func() { released.Do(releaseShard) }
			t.Cleanup(release)
			lazy, ok := shardLike.(*LazyLoadShard)
			require.True(t, ok)
			shard := lazy.loadedShard()
			require.NotNil(t, shard)

			scan, err := shard.calcTargetVectorDimensions(ctx, multiVector, shardusage.ScanOpts{MultiVector: true})
			require.NoError(t, err)
			assert.Equal(t, tt.wantRows, scan.Rows)

			dimensions, err := shardLike.Dimensions(ctx, multiVector)
			require.NoError(t, err)
			assert.Equal(t, multiVectorFloats, dimensions, "the dimensions gauge counts every row")

			lsmPath := shardPathLSM(index.path(), tenantName)
			directories, err := diskio.GetSubdirNames(lsmPath)
			require.NoError(t, err)
			_, uncompressed, scans, err := shard.VectorStorageUsage(ctx, lsmPath, directories)
			require.NoError(t, err)
			assert.Equal(t, int64(multiVectorFloats+singleVectorFloats)*4, uncompressed,
				"the vector bytes are modelled from every row")

			for name, captured := range map[string]map[string]shardusage.DimensionsScan{
				"captured by the sweep": scans,
				"read on demand":        {},
			} {
				t.Run(name, func(t *testing.T) {
					usages, err := index.vectorUsages(ctx, shard, captured)
					require.NoError(t, err)
					assertReport(t, &types.ShardUsage{NamedVectors: usages})
				})
			}

			loaded, err := index.usageForCollection(ctx, semaphore.NewWeighted(4), true, vectorConfigs)
			release()
			require.NoError(t, err)
			require.Len(t, loaded.Shards, 1)
			assertReport(t, loaded.Shards[0])

			// the unloaded path opens the same buckets
			loadedShard, ok := index.shards.LoadAndDelete(tenantName)
			require.True(t, ok)
			require.NoError(t, loadedShard.Shutdown(ctx))

			unloaded, err := index.usageForCollection(ctx, semaphore.NewWeighted(4), true, vectorConfigs)
			require.NoError(t, err)
			require.Len(t, unloaded.Shards, 1)
			assertReport(t, unloaded.Shards[0])

			assert.Equal(t, loaded.Shards[0].NamedVectors, unloaded.Shards[0].NamedVectors)
			assert.Equal(t, loaded.Shards[0].ObjectsStorageBytes, unloaded.Shards[0].ObjectsStorageBytes)
			if !tt.hfresh {
				// hfresh flushes one more segment of its own state on shutdown
				assert.Equal(t, loaded.Shards[0].VectorStorageBytes, unloaded.Shards[0].VectorStorageBytes)
				assert.Equal(t, loaded.Shards[0].FullShardStorageBytes, unloaded.Shards[0].FullShardStorageBytes)
			}
			assert.GreaterOrEqual(t, unloaded.Shards[0].VectorStorageBytes, uint64(multiVectorFloats+singleVectorFloats)*4)
		})
	}
}

// TestDimensionMetricsFromRows pins that the dimension gauges add up every row.
func TestDimensionMetricsFromRows(t *testing.T) {
	rows := []types.Dimensionality{
		{Dimensions: 64, Count: 7},
		{Dimensions: 96, Count: 7},
		{Dimensions: 128, Count: 6},
	}
	scan := shardusage.DimensionsScan{Rows: rows, Reported: rows}
	const floats = 64*7 + 96*7 + 128*6

	plain := enthnsw.NewDefaultUserConfig()
	plain.Multivector.Enabled = true

	// unset PQ segments are half the dimensions of each of these rows
	assert.Equal(t, shardusage.DimensionsTotals{Count: 20, Dimensions: floats, OptimalSegments: floats / 2}, scan.Totals())

	pq := enthnsw.NewDefaultUserConfig()
	pq.Multivector.Enabled = true
	pq.PQ.Enabled = true
	assert.Equal(t, DimensionMetrics{Compressed: floats / 2}, dimensionMetricsFrom(pq, scan.Totals()),
		"unset segments are derived from every row")
	pq.PQ.Segments = 8
	assert.Equal(t, DimensionMetrics{Compressed: 20 * 8}, dimensionMetricsFrom(pq, scan.Totals()))

	// one short object must not stand in for the long ones
	skewed := shardusage.DimensionsScan{Rows: []types.Dimensionality{{Dimensions: 384, Count: 1}, {Dimensions: 25600, Count: 999}}}
	assert.Equal(t, 96+999*3200, quantizedDimensions(skewed.Totals(), 0))
	assert.Equal(t, DimensionMetrics{Uncompressed: floats}, dimensionMetricsFrom(plain, scan.Totals()))
	assert.Equal(t, DimensionMetrics{}, dimensionMetricsFrom(plain, shardusage.DimensionsTotals{}))
}

// TestIndex_UsageForCollection_EmptiedVector pins that compressed vectors whose objects were all
// deleted report like untracked ones, no dimensionality and no compression, loaded and unloaded.
func TestIndex_UsageForCollection_EmptiedVector(t *testing.T) {
	const (
		multiVector  = "colbert"
		singleVector = "single"
		tenantName   = "test-tenant"
		tokenDim     = 64
	)
	ctx := context.Background()

	multiCfg := enthnsw.NewDefaultUserConfig()
	multiCfg.Multivector.Enabled = true
	multiCfg.BQ.Enabled = true
	singleCfg := entflat.NewDefaultUserConfig()
	singleCfg.BQ.Enabled = true

	index, vectorConfigs := setupPopulatedLazyIndex(ctx, t, usageIndexParams{
		namedVectors: map[string]models.VectorConfig{
			multiVector:  {VectorIndexType: multiCfg.IndexType(), VectorIndexConfig: multiCfg},
			singleVector: {VectorIndexType: singleCfg.IndexType(), VectorIndexConfig: singleCfg},
		},
		vectorDimensions:  tokenDim,
		multiVectorTokens: func(i int) int { return 2 + i%3 },
	})
	t.Cleanup(func() { _ = index.Shutdown(ctx) })

	assertReport := func(t *testing.T, usage *types.CollectionUsage, wantCount int, wantRatio float64) {
		t.Helper()
		require.Len(t, usage.Shards, 1)
		seen := 0
		for _, vectorUsage := range usage.Shards[0].NamedVectors {
			if vectorUsage.Name != multiVector && vectorUsage.Name != singleVector {
				continue
			}
			seen++
			count := 0
			for _, dimensionality := range vectorUsage.Dimensionalities {
				count += dimensionality.Count
			}
			assert.Equal(t, wantCount, count, "objects of %q", vectorUsage.Name)
			if wantCount == 0 {
				assert.Empty(t, vectorUsage.Dimensionalities, "dimensionalities of %q", vectorUsage.Name)
			}
			assert.InDelta(t, wantRatio, vectorUsage.VectorCompressionRatio, 1e-9, "compression ratio of %q", vectorUsage.Name)
		}
		assert.Equal(t, 2, seen)
	}

	shardLike, releaseShard, err := index.GetShard(ctx, tenantName)
	require.NoError(t, err)
	var released sync.Once
	release := func() { released.Do(releaseShard) }
	t.Cleanup(release)
	lazy, ok := shardLike.(*LazyLoadShard)
	require.True(t, ok)
	require.NotNil(t, lazy.loadedShard())

	populated, err := index.usageForCollection(ctx, semaphore.NewWeighted(4), true, vectorConfigs)
	require.NoError(t, err)
	assertReport(t, populated, int(populatedObjectsCount), 32)

	for i := range int(populatedObjectsCount) {
		id := strfmt.UUID(fmt.Sprintf("00000000-0000-0000-0000-%012d", i))
		require.NoError(t, index.deleteObject(ctx, id, time.Now(), nil, tenantName, 0))
	}

	loaded, err := index.usageForCollection(ctx, semaphore.NewWeighted(4), true, vectorConfigs)
	release()
	require.NoError(t, err)
	assertReport(t, loaded, 0, 1)

	loadedShard, ok := index.shards.LoadAndDelete(tenantName)
	require.True(t, ok)
	require.NoError(t, loadedShard.Shutdown(ctx))

	unloaded, err := index.usageForCollection(ctx, semaphore.NewWeighted(4), true, vectorConfigs)
	require.NoError(t, err)
	assertReport(t, unloaded, 0, 1)
}
