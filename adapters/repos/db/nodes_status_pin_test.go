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
	"github.com/weaviate/weaviate/entities/storagestate"
)

// compressedProbe runs onCompressed whenever a status read asks the index whether it is compressed.
type compressedProbe struct {
	VectorIndex
	onCompressed func()
}

func (p compressedProbe) Compressed() bool {
	p.onCompressed()
	return p.VectorIndex.Compressed()
}

// collectorOffShard returns the only shard of an index built without a shard unloader.
func collectorOffShard(t *testing.T, lazy bool) (*Index, string, ShardLike) {
	t.Helper()
	f := newAddPropertyLazyFixture(t, "StatusPin", singleShardState(),
		func(c *Config) { c.EnableLazyLoadShards = boolPtr(lazy) })
	require.Nil(t, f.index.Config.ShardUnloader)
	var name string
	var shard ShardLike
	require.NoError(t, f.index.shards.Range(func(n string, s ShardLike) error {
		name, shard = n, s
		return nil
	}))
	require.NotNil(t, shard)
	return f.index, name, shard
}

// loadedInner loads shard and returns the *Shard a status read works on.
func loadedInner(t *testing.T, shard ShardLike) *Shard {
	t.Helper()
	lazy, ok := shard.(*LazyLoadShard)
	if !ok {
		inner, ok := shard.(*Shard)
		require.True(t, ok)
		return inner
	}
	_, _, err := lazy.loadIfCold(testCtx())
	require.NoError(t, err)
	return lazy.currentShard()
}

// probeCompressed records the inner shard's pins each time a status read reaches its vector index.
func probeCompressed(t *testing.T, inner *Shard) *[]int64 {
	t.Helper()
	pins := &[]int64{}
	t.Cleanup(replaceLegacyVectorIndex(t, inner, func(v VectorIndex) VectorIndex {
		return compressedProbe{VectorIndex: v, onCompressed: func() {
			*pins = append(*pins, inner.inUseCounter.Load())
		}}
	}))
	return pins
}

func TestShardNodeStatusPinsTheShardItReads(t *testing.T) {
	for _, tt := range []struct {
		name string
		lazy bool
	}{
		{name: "loaded lazy shard", lazy: true},
		{name: "bare shard", lazy: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			index, name, shard := collectorOffShard(t, tt.lazy)
			inner := loadedInner(t, shard)
			pins := probeCompressed(t, inner)

			status, _ := index.shardNodeStatus(testCtx(), name, shard, 1, 1)

			require.True(t, status.Loaded)
			require.NotEmpty(t, *pins)
			for _, held := range *pins {
				require.Positive(t, held, "the shard is pinned while it is read")
			}
			require.Zero(t, inner.inUseCounter.Load())
		})
	}
}

func TestShardNodeStatusDoesNotReadAShardGoneFromTheShardMap(t *testing.T) {
	for _, tt := range []struct {
		name string
		lazy bool
	}{
		{name: "loaded lazy shard", lazy: true},
		{name: "bare shard", lazy: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			index, name, shard := collectorOffShard(t, tt.lazy)
			inner := loadedInner(t, shard)
			pins := probeCompressed(t, inner)
			stale, ok := index.shards.LoadAndDelete(name)
			require.True(t, ok)
			require.Same(t, shard, stale)
			t.Cleanup(func() { index.shards.Store(name, stale) })

			status, _ := index.shardNodeStatus(testCtx(), name, shard, 1, 1)

			require.Empty(t, *pins, "a shard an unload took out of the map is not read")
			require.False(t, status.Loaded)
			require.Zero(t, inner.inUseCounter.Load())
		})
	}
}

func TestNodeStatusReportsAnUnloadedShardWithoutLoadingIt(t *testing.T) {
	for _, tt := range []struct {
		name       string
		recovering bool
		want       storagestate.Status
	}{
		{name: "never loaded lazy shard", want: storagestate.StatusLazyLoading},
		{name: "recovering shard", recovering: true, want: storagestate.StatusRecovering},
	} {
		t.Run(tt.name, func(t *testing.T) {
			index, name, shard := collectorOffShard(t, true)
			lazy, ok := shard.(*LazyLoadShard)
			require.True(t, ok)
			if tt.recovering {
				index.shards.Store(name, &RecoveringShard{LazyLoadShard: lazy})
				t.Cleanup(func() { index.shards.Store(name, lazy) })
			}

			var statuses []*models.NodeShardStatus
			_, shardCount, err := index.getShardsNodeStatus(testCtx(), &statuses, "")

			require.NoError(t, err)
			require.EqualValues(t, 1, shardCount)
			require.Len(t, statuses, 1)
			require.False(t, statuses[0].Loaded)
			require.Equal(t, tt.want.String(), statuses[0].VectorIndexingStatus)
			require.False(t, lazy.isLoaded())
		})
	}
}
