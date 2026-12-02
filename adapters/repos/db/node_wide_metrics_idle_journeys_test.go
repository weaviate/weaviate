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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

func setLegacyConfig(cfg enthnsw.UserConfig) func(t *testing.T, f *unloadFixture) {
	return func(t *testing.T, f *unloadFixture) {
		require.NoError(t, f.index.updateVectorIndexConfig(testCtx(), cfg))
		f.schemaClass.VectorIndexConfig = cfg
	}
}

func dropNamedVector(name string) func(t *testing.T, f *unloadFixture) {
	return func(t *testing.T, f *unloadFixture) {
		require.NoError(t, f.migrator.DropVectorIndex(testCtx(), f.index.Config.ClassName.String(), name))
		f.schemaClass.VectorConfig[name] = models.VectorConfig{VectorIndexType: modelsext.VectorIndexTypeNone}
	}
}

func TestIdleUnloadedDimensionsFollowASchemaChangeAsAReloadWould(t *testing.T) {
	tests := []struct {
		name     string
		category dimensionCategory
		change   func(t *testing.T, f *unloadFixture)
		want     DimensionMetrics
	}{
		{name: "pq enabled, zero segments", category: standardDims, change: setLegacyConfig(hnswWith(func(c *enthnsw.UserConfig) { c.PQ.Enabled = true })), want: DimensionMetrics{Compressed: 160}},
		{name: "named vector dropped", category: namedDims, change: dropNamedVector("binary"), want: DimensionMetrics{Uncompressed: 320}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleDimensionsFixture(t, false, true, true, tt.category.class)
			putVectors(t, f, idleDimsObjects, tt.category.vectors)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			tt.change(t, f)
			require.Equal(t, tt.want, publishedDimensions(t, f))
			require.False(t, f.lazy.isLoaded())
			forceLoad(t, f)
			require.Equal(t, tt.want, publishedDimensions(t, f))
		})
	}
}

func TestDeletedIdleUnloadedTenantZeroesItsSeries(t *testing.T) {
	f := newIdleDimensionsFixture(t, true, true, false, standardDims.class)
	putVectors(t, f, idleDimsObjects, standardDims.vectors)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	require.Equal(t, standardDims.want, publishedDimensions(t, f))
	require.NoError(t, f.index.dropShards([]string{f.name}))
	dims, segs := dimensionGaugesOf(t, f.index.Config.ClassName.String(), f.name, "")
	require.Equal(t, [2]float64{0, 0}, [2]float64{dims, segs})
	require.Equal(t, DimensionMetrics{}, publishedDimensions(t, f))
}

func TestSavedDimensionsOfAWrapperNoLongerInTheMapAreNotPublished(t *testing.T) {
	f := newIdleDimensionsFixture(t, true, true, true, standardDims.class)
	putVectors(t, f, idleDimsObjects, standardDims.vectors)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	configs := f.index.GetVectorIndexConfigs()
	got, ok := shardDimensionMetrics(testCtx(), f.index, f.name, f.lazy, f.lazy, configs)
	require.Equal(t, [2]any{standardDims.want, true}, [2]any{got, ok})
	f.index.shards.LoadAndDelete(f.name)
	got, ok = shardDimensionMetrics(testCtx(), f.index, f.name, f.lazy, f.lazy, configs)
	require.Equal(t, [2]any{DimensionMetrics{}, false}, [2]any{got, ok})
}

func TestShardsNotIdleUnloadedPublishWhatMainDoes(t *testing.T) {
	for _, torn := range []bool{false, true} {
		t.Run(map[bool]string{false: "tracking off, idle unloaded", true: "torn idle unload"}[torn], func(t *testing.T) {
			prep := func(db *DB) {
				db.config.TrackVectorDimensions = torn
				db.promMetrics.Group = true
			}
			f := newColdStatusFixtureWith(t, true, true, prep, standardDims.class)
			putVectors(t, f, idleDimsObjects, standardDims.vectors)
			if torn {
				replaceLegacyVectorIndex(t, f.lazy.currentShard(), func(v VectorIndex) VectorIndex { return failingShutdownVectorIndex{v} })
			}
			require.Equal(t, !torn, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			require.Equal(t, !torn, f.lazy.idleUnloaded.Load())
			require.Equal(t, torn, f.lazy.savedDims.Load() != nil)
			require.Equal(t, DimensionMetrics{}, publishedDimensions(t, f))
		})
	}
}
