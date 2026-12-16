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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	"github.com/weaviate/weaviate/cluster/usage/types"
	"github.com/weaviate/weaviate/entities/diskio"
	"github.com/weaviate/weaviate/entities/models"
	entflat "github.com/weaviate/weaviate/entities/vectorindex/flat"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// TestIndex_UsageForCollection_MultiVectorRows pins that a multi-vector whose objects
// differ in token count, and so spread over several dimensions rows, is reported from
// all of them on the loaded and the unloaded path.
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
			singleCfg := entflat.NewDefaultUserConfig()

			index, vectorConfigs := setupPopulatedLazyIndex(ctx, t, usageIndexParams{
				namedVectors: map[string]models.VectorConfig{
					multiVector:  {VectorIndexType: multiCfg.IndexType(), VectorIndexConfig: multiCfg},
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
				assert.Equal(t, tt.wantReported, reported(t, shardUsage, multiVector))
				assert.Equal(t, []types.Dimensionality{{Dimensions: tt.tokenDim, Count: objectCount}},
					reported(t, shardUsage, singleVector), "a single vector keeps its one entry")
			}

			shardLike, release, err := index.GetShard(ctx, tenantName)
			require.NoError(t, err)
			lazy, ok := shardLike.(*LazyLoadShard)
			require.True(t, ok)
			shard := lazy.loadedShard()
			require.NotNil(t, shard)

			scan, err := shard.calcTargetVectorDimensions(ctx, multiVector)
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
			assert.Equal(t, loaded.Shards[0].VectorStorageBytes, unloaded.Shards[0].VectorStorageBytes)
			assert.Equal(t, loaded.Shards[0].ObjectsStorageBytes, unloaded.Shards[0].ObjectsStorageBytes)
			assert.Equal(t, loaded.Shards[0].FullShardStorageBytes, unloaded.Shards[0].FullShardStorageBytes)
			assert.GreaterOrEqual(t, unloaded.Shards[0].VectorStorageBytes, uint64(multiVectorFloats+singleVectorFloats)*4)
		})
	}
}

// TestDimensionMetricsFromRows pins that the dimension gauges add up every row.
func TestDimensionMetricsFromRows(t *testing.T) {
	scan := shardusage.DimensionsScan{Rows: []types.Dimensionality{
		{Dimensions: 64, Count: 7},
		{Dimensions: 96, Count: 7},
		{Dimensions: 128, Count: 6},
	}}
	const floats = 64*7 + 96*7 + 128*6

	plain := enthnsw.NewDefaultUserConfig()
	plain.Multivector.Enabled = true
	pq := enthnsw.NewDefaultUserConfig()
	pq.Multivector.Enabled = true
	pq.PQ.Enabled = true
	pq.PQ.Segments = 8

	assert.Equal(t, floats, totalDimensions(scan))
	assert.Equal(t, DimensionMetrics{Uncompressed: floats}, dimensionMetricsFrom(plain, scan))
	assert.Equal(t, DimensionMetrics{Compressed: 20 * 8}, dimensionMetricsFrom(pq, scan))
	assert.Equal(t, DimensionMetrics{}, dimensionMetricsFrom(plain, shardusage.DimensionsScan{}))
}
