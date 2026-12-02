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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

const idleDimsObjects = 5

type objectVectors struct {
	legacy []float32
	named  map[string][]float32
}

func filledVector(dims int) []float32 {
	vec := make([]float32, dims)
	for i := range vec {
		vec[i] = float32(i+1) / float32(dims)
	}
	return vec
}

func hnswWith(set func(*enthnsw.UserConfig)) enthnsw.UserConfig {
	cfg := enthnsw.NewDefaultUserConfig()
	if set != nil {
		set(&cfg)
	}
	return cfg
}

func legacyVectorClass(set func(*enthnsw.UserConfig)) func(*models.Class) {
	return func(class *models.Class) {
		class.VectorIndexType = "hnsw"
		class.VectorIndexConfig = hnswWith(set)
	}
}

func namedVectorClass(configs map[string]enthnsw.UserConfig) func(*models.Class) {
	return func(class *models.Class) {
		class.VectorIndexConfig = nil
		class.VectorConfig = map[string]models.VectorConfig{}
		for name, cfg := range configs {
			class.VectorConfig[name] = models.VectorConfig{VectorIndexType: "hnsw", VectorIndexConfig: cfg}
		}
	}
}

type dimensionCategory struct {
	class   func(*models.Class)
	vectors objectVectors
	want    DimensionMetrics
}

var (
	standardDims = dimensionCategory{class: legacyVectorClass(nil), vectors: objectVectors{legacy: filledVector(64)}, want: DimensionMetrics{Uncompressed: 320}}
	namedDims    = dimensionCategory{
		class:   namedVectorClass(map[string]enthnsw.UserConfig{"plain": hnswWith(nil), "binary": hnswWith(func(c *enthnsw.UserConfig) { c.BQ.Enabled = true })}),
		vectors: objectVectors{named: map[string][]float32{"plain": filledVector(64), "binary": filledVector(32)}},
		want:    DimensionMetrics{Uncompressed: 320, Compressed: 24},
	}
)

func newIdleDimensionsFixture(t *testing.T, multiTenant, collector, grouped bool, classOpts ...func(*models.Class)) *unloadFixture {
	t.Helper()
	prep := func(db *DB) {
		db.config.TrackVectorDimensions = true
		db.promMetrics.Group = grouped
	}
	return newColdStatusFixtureWith(t, multiTenant, collector, prep, classOpts...)
}

func putVectors(t *testing.T, f *unloadFixture, n int, vecs objectVectors) {
	t.Helper()
	shard, release, err := f.index.GetShard(testCtx(), f.name)
	require.NoError(t, err)
	defer release()
	for range n {
		obj := testObject(f.index.Config.ClassName.String())
		obj.Vector, obj.Vectors = vecs.legacy, vecs.named
		require.NoError(t, shard.PutObject(testCtx(), obj))
	}
}

// publishedDimensions deletes the series it reads first, so a value left from an earlier pass reads as 0.
func publishedDimensions(t *testing.T, f *unloadFixture) DimensionMetrics {
	t.Helper()
	return publishedDimensionsWith(t, testCtx(), f)
}

func publishedDimensionsWith(t *testing.T, ctx context.Context, f *unloadFixture) DimensionMetrics {
	t.Helper()
	className, shardName := f.index.Config.ClassName.String(), f.name
	if f.index.db.promMetrics.Group {
		className, shardName = "n/a", "n/a"
	}
	metrics := monitoring.GetMetrics()
	metrics.VectorDimensionsSum.DeleteLabelValues(className, shardName, "")
	metrics.VectorSegmentsSum.DeleteLabelValues(className, shardName, "")
	(&nodeWideMetricsObserver{db: f.index.db}).publishVectorMetrics(ctx)
	dims, segs := dimensionGaugesOf(t, className, shardName, "")
	return DimensionMetrics{Uncompressed: int(dims), Compressed: int(segs)}
}

func TestIdleUnloadedShardPublishesTheDimensionsAReloadWould(t *testing.T) {
	for _, multiTenant := range []bool{false, true} {
		t.Run(map[bool]string{false: "single tenant, grouped", true: "multi tenant, per shard"}[multiTenant], func(t *testing.T) {
			f := newIdleDimensionsFixture(t, multiTenant, true, !multiTenant, standardDims.class)
			putVectors(t, f, idleDimsObjects, standardDims.vectors)
			require.Equal(t, standardDims.want, publishedDimensions(t, f))
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			require.False(t, f.lazy.isLoaded())
			require.NotNil(t, f.lazy.savedDims.Load())
			require.Equal(t, standardDims.want, publishedDimensions(t, f))
			forceLoad(t, f)
			require.Nil(t, f.lazy.savedDims.Load())
			require.Equal(t, standardDims.want, publishedDimensions(t, f))
		})
	}
}

func renameCopyIn(t *testing.T, f *unloadFixture) {
	f.lazy.blockLoad(errors.New("copy in progress"))
	f.lazy.clearLoadBlock()
}

func TestIdleUnloadedShardWithUnknownDimensionsReadsThemOnceFromDisk(t *testing.T) {
	f := newIdleDimensionsFixture(t, false, true, true, namedDims.class)
	putVectors(t, f, idleDimsObjects, namedDims.vectors)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	f.lazy.savedDims.Store(nil)
	cancelled, cancel := context.WithCancel(testCtx())
	cancel()
	require.Equal(t, DimensionMetrics{}, publishedDimensionsWith(t, cancelled, f))
	require.Nil(t, f.lazy.savedDims.Load())
	require.Equal(t, namedDims.want, publishedDimensions(t, f))
	require.False(t, f.lazy.isLoaded())
	require.NotNil(t, f.lazy.savedDims.Load())
	require.Equal(t, namedDims.want, publishedDimensions(t, f))
}

func TestColdDimensionMetricsNeverReadsAShardThatIsNotIdleUnloaded(t *testing.T) {
	for _, shut := range []bool{false, true} {
		t.Run(map[bool]string{false: "loaded since the walk read it unloaded", true: "shut down, not idle unloaded"}[shut], func(t *testing.T) {
			f := newIdleDimensionsFixture(t, false, true, true, standardDims.class)
			putVectors(t, f, idleDimsObjects, standardDims.vectors)
			if shut {
				require.NoError(t, f.lazy.Shutdown(testCtx()))
			}
			got, ok := f.lazy.coldDimensionMetrics(testCtx(), f.index.GetVectorIndexConfigs())
			require.Equal(t, [2]any{map[bool]DimensionMetrics{false: standardDims.want}[shut], !shut}, [2]any{got, ok})
			require.Equal(t, !shut, f.lazy.isLoaded())
			require.Nil(t, f.lazy.savedDims.Load())
		})
	}
}
