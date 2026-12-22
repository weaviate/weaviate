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

	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	"github.com/weaviate/weaviate/entities/models"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

func exportedObjectCount(t *testing.T, f *unloadFixture, exact bool) int64 {
	t.Helper()
	configs := map[string]models.VectorConfig{}
	fingerprint, err := shardusage.VectorConfigsFingerprint(configs)
	require.NoError(t, err)
	usage, err := f.index.usageForShard(testCtx(), f.name, exact, configs, fingerprint)
	require.NoError(t, err)
	return usage.ObjectsCount
}

func TestUsageExportOfAnIdleUnloadedShardCountsWhatAReloadWould(t *testing.T) {
	tests := []struct {
		name        string
		multiTenant bool
		exact       bool
		flushed     bool
	}{
		{name: "single tenant, unflushed"},
		{name: "single tenant, unflushed, exact count", exact: true},
		{name: "multi tenant, unflushed", multiTenant: true},
		{name: "single tenant, flushed then more writes", flushed: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleDimensionsFixture(t, tt.multiTenant, true, false, legacyVectorClass(nil))
			want := int64(idleDimsObjects)
			if tt.flushed {
				putVectors(t, f, idleDimsObjects, objectVectors{legacy: filledVector(8)})
				require.NoError(t, f.lazy.currentShard().Store().FlushMemtables(testCtx()))
				want *= 2
			}
			putVectors(t, f, idleDimsObjects, objectVectors{legacy: filledVector(8)})
			for round := 0; round < 2; round++ {
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
				require.Equal(t, want, exportedObjectCount(t, f, tt.exact))
				require.Equal(t, want, exportedObjectCount(t, f, tt.exact))
				require.False(t, f.lazy.isLoaded())
				forceLoad(t, f)
				require.Equal(t, want, exportedObjectCount(t, f, tt.exact))
				putVectors(t, f, 1, objectVectors{legacy: filledVector(8)})
				want++
			}
		})
	}
}

func TestIdleUnloadedShardReportsCompressionAReloadWouldAfterASchemaChange(t *testing.T) {
	bq := func(c *enthnsw.UserConfig) { c.BQ.Enabled = true }
	rq := func(c *enthnsw.UserConfig) { c.RQ.Enabled, c.RQ.Bits = true, 8 }
	legacy := objectVectors{legacy: filledVector(16)}
	two := objectVectors{named: map[string][]float32{"plain": filledVector(16), "second": filledVector(16)}}
	named := func(second func(*enthnsw.UserConfig)) func(*models.Class) {
		return namedVectorClass(map[string]enthnsw.UserConfig{"plain": hnswWith(nil), "second": hnswWith(second)})
	}
	tests := []struct {
		name    string
		class   func(*models.Class)
		vectors objectVectors
		change  func(t *testing.T, f *unloadFixture)
		want    bool
	}{
		{name: "flat bq, unchanged", class: flatBQ, vectors: legacy, want: true},
		{name: "bq enabled", class: legacyVectorClass(nil), vectors: legacy, change: setLegacyConfig(hnswWith(bq)), want: true},
		{name: "bq disabled", class: legacyVectorClass(bq), vectors: legacy, change: setLegacyConfig(hnswWith(nil))},
		{name: "rq compressed, rq disabled", class: legacyVectorClass(rq), vectors: legacy, change: setLegacyConfig(hnswWith(nil)), want: true},
		{name: "rq enabled", class: legacyVectorClass(nil), vectors: legacy, change: setLegacyConfig(hnswWith(rq))},
		{name: "pq enabled", class: legacyVectorClass(nil), vectors: legacy, change: setLegacyConfig(hnswWith(func(c *enthnsw.UserConfig) { c.PQ.Enabled = true }))},
		{name: "sq enabled", class: legacyVectorClass(nil), vectors: legacy, change: setLegacyConfig(hnswWith(func(c *enthnsw.UserConfig) { c.SQ.Enabled = true }))},
		{name: "named bq enabled", class: named(nil), vectors: two, change: func(t *testing.T, f *unloadFixture) {
			require.NoError(t, f.index.updateVectorIndexConfigs(testCtx(), map[string]schemaConfig.VectorIndexConfig{"second": hnswWith(bq)}))
			f.schemaClass.VectorConfig["second"] = models.VectorConfig{VectorIndexType: "hnsw", VectorIndexConfig: hnswWith(bq)}
		}, want: true},
		{name: "bq named vector dropped", class: named(bq), vectors: two, change: dropNamedVector("second")},
		{name: "rq named vector dropped", class: named(rq), vectors: two, change: dropNamedVector("second")},
		{name: "rq named vector kept, other dropped", class: named(rq), vectors: two, change: dropNamedVector("plain"), want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleDimensionsFixture(t, false, true, true, tt.class)
			putVectors(t, f, 20, tt.vectors)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			if tt.change != nil {
				tt.change(t, f)
			}
			cold, _ := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
			require.False(t, cold.Loaded)
			forceLoad(t, f)
			live, _ := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
			require.Equal(t, tt.want, live.Compressed)
			require.Equal(t, live.Compressed, cold.Compressed)
		})
	}
}
