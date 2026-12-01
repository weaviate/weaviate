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
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

const idleDimsObjects = 5

type objectVectors struct {
	legacy []float32
	named  map[string][]float32
	multi  map[string][][]float32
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

func multiVectors(card, dims int) [][]float32 {
	vecs := make([][]float32, card)
	for i := range vecs {
		vecs[i] = filledVector(dims)
	}
	return vecs
}

type dimensionCategory struct {
	name    string
	class   func(*models.Class)
	vectors objectVectors
	want    DimensionMetrics
}

func dimensionCategories() []dimensionCategory {
	legacy := objectVectors{legacy: filledVector(64)}
	multi := func(c *enthnsw.UserConfig) { c.Multivector.Enabled = true }
	muvera := func(c *enthnsw.UserConfig) {
		c.Multivector.Enabled = true
		c.Multivector.MuveraConfig.Enabled = true
	}
	return []dimensionCategory{
		{name: "standard", class: legacyVectorClass(nil), vectors: legacy, want: DimensionMetrics{Uncompressed: 320}},
		{name: "pq", class: legacyVectorClass(func(c *enthnsw.UserConfig) { c.PQ.Enabled, c.PQ.Segments = true, 16 }), vectors: legacy, want: DimensionMetrics{Compressed: 80}},
		{name: "bq", class: legacyVectorClass(func(c *enthnsw.UserConfig) { c.BQ.Enabled = true }), vectors: legacy, want: DimensionMetrics{Compressed: 40}},
		{name: "rq-1", class: legacyVectorClass(func(c *enthnsw.UserConfig) { c.RQ.Enabled, c.RQ.Bits = true, 1 }), vectors: legacy, want: DimensionMetrics{Compressed: 40}},
		{name: "rq-4", class: legacyVectorClass(func(c *enthnsw.UserConfig) { c.RQ.Enabled, c.RQ.Bits = true, 4 }), vectors: legacy, want: DimensionMetrics{Compressed: 160}},
		{name: "rq-8", class: legacyVectorClass(func(c *enthnsw.UserConfig) { c.RQ.Enabled, c.RQ.Bits = true, 8 }), vectors: legacy, want: DimensionMetrics{Uncompressed: 320}},
		{
			name:    "named",
			class:   namedVectorClass(map[string]enthnsw.UserConfig{"plain": hnswWith(nil), "binary": hnswWith(func(c *enthnsw.UserConfig) { c.BQ.Enabled = true })}),
			vectors: objectVectors{named: map[string][]float32{"plain": filledVector(64), "binary": filledVector(32)}},
			want:    DimensionMetrics{Uncompressed: 320, Compressed: 24},
		},
		{
			name:    "multi-vector",
			class:   namedVectorClass(map[string]enthnsw.UserConfig{"colbert": hnswWith(multi)}),
			vectors: objectVectors{multi: map[string][][]float32{"colbert": multiVectors(3, 16)}},
			want:    DimensionMetrics{Uncompressed: 240},
		},
		{
			name:    "multi-vector, muvera",
			class:   namedVectorClass(map[string]enthnsw.UserConfig{"colbert": hnswWith(muvera)}),
			vectors: objectVectors{multi: map[string][][]float32{"colbert": multiVectors(3, 16)}},
			want:    DimensionMetrics{Uncompressed: 240},
		},
	}
}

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
		obj.Vector, obj.Vectors, obj.MultiVectors = vecs.legacy, vecs.named, vecs.multi
		require.NoError(t, shard.PutObject(testCtx(), obj))
	}
}

// publishedDimensions deletes the series it reads first, so a value left from an earlier pass reads as 0.
func publishedDimensions(t *testing.T, f *unloadFixture) DimensionMetrics {
	t.Helper()
	className, shardName := f.index.Config.ClassName.String(), f.name
	if f.index.db.promMetrics.Group {
		className, shardName = "n/a", "n/a"
	}
	metrics := monitoring.GetMetrics()
	metrics.VectorDimensionsSum.DeleteLabelValues(className, shardName, "")
	metrics.VectorSegmentsSum.DeleteLabelValues(className, shardName, "")
	(&nodeWideMetricsObserver{db: f.index.db}).publishVectorMetrics(testCtx())
	dims, segs := dimensionGaugesOf(t, className, shardName, "")
	return DimensionMetrics{Uncompressed: int(dims), Compressed: int(segs)}
}

type dimensionsMode struct {
	name                 string
	multiTenant, grouped bool
}

var dimensionsModes = []dimensionsMode{
	{name: "single tenant, grouped", grouped: true},
	{name: "single tenant, per shard"},
	{name: "multi tenant, grouped", multiTenant: true, grouped: true},
	{name: "multi tenant, per shard", multiTenant: true},
}

func TestIdleUnloadedShardPublishesTheDimensionsAReloadWould(t *testing.T) {
	for _, c := range dimensionCategories() {
		for _, mode := range dimensionsModes {
			t.Run(c.name+"/"+mode.name, func(t *testing.T) {
				f := newIdleDimensionsFixture(t, mode.multiTenant, true, mode.grouped, c.class)
				putVectors(t, f, idleDimsObjects, c.vectors)
				require.Equal(t, c.want, publishedDimensions(t, f))
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
				require.False(t, f.lazy.isLoaded())
				require.Equal(t, c.want, publishedDimensions(t, f))
				forceLoad(t, f)
				require.Equal(t, c.want, publishedDimensions(t, f))
			})
		}
	}
}
