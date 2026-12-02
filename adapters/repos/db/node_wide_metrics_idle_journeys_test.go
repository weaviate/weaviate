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
	named := namedVectorClass(map[string]enthnsw.UserConfig{"plain": hnswWith(nil), "binary": hnswWith(func(c *enthnsw.UserConfig) { c.BQ.Enabled = true })})
	namedVecs := objectVectors{named: map[string][]float32{"plain": filledVector(64), "binary": filledVector(32)}}
	legacy := objectVectors{legacy: filledVector(64)}
	tests := []struct {
		name    string
		class   func(*models.Class)
		vectors objectVectors
		change  func(t *testing.T, f *unloadFixture)
		want    DimensionMetrics
	}{
		{name: "pq enabled", class: legacyVectorClass(nil), vectors: legacy, change: setLegacyConfig(hnswWith(func(c *enthnsw.UserConfig) { c.PQ.Enabled, c.PQ.Segments = true, 16 })), want: DimensionMetrics{Compressed: 80}},
		{name: "pq enabled, zero segments", class: legacyVectorClass(nil), vectors: legacy, change: setLegacyConfig(hnswWith(func(c *enthnsw.UserConfig) { c.PQ.Enabled = true })), want: DimensionMetrics{Compressed: 160}},
		{name: "named vector dropped", class: named, vectors: namedVecs, change: dropNamedVector("binary"), want: DimensionMetrics{Uncompressed: 320}},
		{name: "named vector dropped and swept", class: named, vectors: namedVecs, change: func(t *testing.T, f *unloadFixture) {
			dropNamedVector("binary")(t, f)
			require.NoError(t, f.lazy.sweepDroppedVectorIndexes([]string{"binary"}))
		}, want: DimensionMetrics{Uncompressed: 320}},
	}
	for _, tt := range tests {
		for _, mode := range dimensionsModes {
			t.Run(tt.name+"/"+mode.name, func(t *testing.T) {
				f := newIdleDimensionsFixture(t, mode.multiTenant, true, mode.grouped, tt.class)
				putVectors(t, f, idleDimsObjects, tt.vectors)
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
				tt.change(t, f)
				require.Equal(t, tt.want, publishedDimensions(t, f))
				require.False(t, f.lazy.isLoaded())
				forceLoad(t, f)
				require.Equal(t, tt.want, publishedDimensions(t, f))
			})
		}
	}
}

func TestIdleUnloadedTenantLeavingTheMapStopsCounting(t *testing.T) {
	tests := []struct {
		name         string
		zeroesSeries bool
		leave        func(t *testing.T, f *unloadFixture)
	}{
		{name: "set COLD", leave: func(t *testing.T, f *unloadFixture) {
			_, err := f.index.UnloadLocalShard(testCtx(), f.name)
			require.NoError(t, err)
		}},
		{name: "deleted", zeroesSeries: true, leave: func(t *testing.T, f *unloadFixture) {
			require.NoError(t, f.index.dropShards([]string{f.name}))
		}},
	}
	for _, tt := range tests {
		for _, grouped := range []bool{true, false} {
			t.Run(tt.name+"/"+map[bool]string{true: "grouped", false: "per shard"}[grouped], func(t *testing.T) {
				c := dimensionCategories()[0]
				f := newIdleDimensionsFixture(t, true, true, grouped, c.class)
				putVectors(t, f, idleDimsObjects, c.vectors)
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
				require.Equal(t, c.want, publishedDimensions(t, f))
				tt.leave(t, f)
				require.Nil(t, f.index.shards.Load(f.name))
				if tt.zeroesSeries && !grouped {
					dims, segs := dimensionGaugesOf(t, f.index.Config.ClassName.String(), f.name, "")
					require.Equal(t, [2]float64{0, 0}, [2]float64{dims, segs})
				}
				require.Equal(t, DimensionMetrics{}, publishedDimensions(t, f))
			})
		}
	}
}

func TestSavedDimensionsOfAWrapperNoLongerInTheMapAreNotPublished(t *testing.T) {
	c := dimensionCategories()[0]
	f := newIdleDimensionsFixture(t, true, true, true, c.class)
	putVectors(t, f, idleDimsObjects, c.vectors)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	configs := f.index.GetVectorIndexConfigs()
	got, ok := shardDimensionMetrics(testCtx(), f.index, f.name, f.lazy, f.lazy, configs)
	require.Equal(t, [2]any{c.want, true}, [2]any{got, ok})
	f.index.shards.LoadAndDelete(f.name)
	got, ok = shardDimensionMetrics(testCtx(), f.index, f.name, f.lazy, f.lazy, configs)
	require.Equal(t, [2]any{DimensionMetrics{}, false}, [2]any{got, ok})
}

func TestShardsNotIdleUnloadedPublishWhatMainDoes(t *testing.T) {
	c := dimensionCategories()[0]
	put := func(t *testing.T, f *unloadFixture) { putVectors(t, f, idleDimsObjects, c.vectors) }
	shut := func(t *testing.T, f *unloadFixture) {
		put(t, f)
		require.NoError(t, f.lazy.Shutdown(testCtx()))
	}
	tests := []struct {
		name                         string
		collector, track, keepsSaved bool
		run                          func(t *testing.T, f *unloadFixture)
		want                         DimensionMetrics
	}{
		{name: "never loaded", collector: true, track: true, run: func(*testing.T, *unloadFixture) {}},
		{name: "shut down, not idle unloaded", collector: true, track: true, run: shut},
		{name: "collector off, loaded", track: true, run: put, want: c.want},
		{name: "collector off, shut down", track: true, run: shut},
		{name: "tracking off, idle unloaded", collector: true, run: func(t *testing.T, f *unloadFixture) {
			put(t, f)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
		}},
		{name: "torn idle unload", collector: true, track: true, keepsSaved: true, run: func(t *testing.T, f *unloadFixture) {
			put(t, f)
			replaceLegacyVectorIndex(t, f.lazy.currentShard(), func(v VectorIndex) VectorIndex { return failingShutdownVectorIndex{v} })
			require.False(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			require.False(t, f.lazy.idleUnloaded.Load())
		}},
	}
	for _, tt := range tests {
		for _, grouped := range []bool{true, false} {
			t.Run(tt.name+"/"+map[bool]string{true: "grouped", false: "per shard"}[grouped], func(t *testing.T) {
				prep := func(db *DB) {
					db.config.TrackVectorDimensions = tt.track
					db.promMetrics.Group = grouped
				}
				f := newColdStatusFixtureWith(t, true, tt.collector, prep, c.class)
				tt.run(t, f)
				require.Equal(t, tt.keepsSaved, f.lazy.savedDims.Load() != nil)
				require.Equal(t, tt.want, publishedDimensions(t, f))
			})
		}
	}
}
