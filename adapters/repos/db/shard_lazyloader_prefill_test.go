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

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
)

func prefillActions(hook *test.Hook) (sync, async int) {
	for _, e := range hook.AllEntries() {
		switch e.Data["action"] {
		case "hnsw_prefill_cache_sync":
			sync++
		case "hnsw_prefill_cache_async":
			async++
		}
	}
	return sync, async
}

func prefillClass() *models.Class {
	class := newClassWithWarmProp("Prefill")
	class.Properties = append(class.Properties, &models.Property{
		Name: "location", DataType: schema.DataTypeGeoCoordinates.PropString(),
	})
	return class
}

func prefillObjectShard(t *testing.T, index *Index) (string, ShardLike, func()) {
	t.Helper()
	var name string
	require.NoError(t, index.ForEachShard(func(n string, _ ShardLike) error { name = n; return nil }))
	shard, release, err := index.GetShard(testCtx(), name)
	require.NoError(t, err)
	return name, shard, release
}

func loadedBuild(t *testing.T, shard ShardLike) *Shard {
	t.Helper()
	switch s := shard.(type) {
	case *LazyLoadShard:
		loaded := s.currentShard()
		require.NotNil(t, loaded)
		return loaded
	case *Shard:
		return s
	default:
		require.FailNow(t, "unexpected shard type", "%T", shard)
		return nil
	}
}

func TestCachePrefillWaitOnlyOnAWrappersFirstBuild(t *testing.T) {
	tests := []struct {
		name          string
		lazy          *bool
		unloader      bool
		wantFirstWait bool
	}{
		{name: "auto-detected eager wrapper", unloader: true, wantFirstWait: true},
		{name: "lazy wrapper", lazy: boolPtr(true), unloader: true},
		{name: "auto-detected eager without unloader", wantFirstWait: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root, state := t.TempDir(), singleShardState()
			class := prefillClass()
			open := func() (*DB, *Index, *test.Hook) {
				opts := []func(*Config){func(c *Config) {
					c.RootPath = root
					c.EnableLazyLoadShards = tt.lazy
					c.HNSWWaitForCachePrefill = true
				}}
				if tt.unloader {
					opts = append(opts, withShardUnloader(newFakeShardUnloader()))
				}
				repo, migrator, schemaGetter, hook := newLazyLoadRepoWithConfig(t, state, true, -1, opts...)
				schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}}
				require.NoError(t, migrator.AddClass(testCtx(), class))
				return repo, repo.GetIndex(testCtx(), schema.ClassName(class.Class)), hook
			}

			repo, index, _ := open()
			_, shard, release := prefillObjectShard(t, index)
			lat, lon := float32(52.5), float32(13.4)
			obj := testObject(class.Class)
			obj.Vector = []float32{1, 2, 3}
			obj.Object.Properties = map[string]any{"location": &models.GeoCoordinates{Latitude: &lat, Longitude: &lon}}
			require.NoError(t, shard.PutObject(testCtx(), obj))
			release()
			require.NoError(t, repo.Shutdown(context.Background()))

			repo, index, hook := open()
			t.Cleanup(func() { require.NoError(t, repo.Shutdown(context.Background())) })
			name, shard, release := prefillObjectShard(t, index)
			first := loadedBuild(t, shard)
			release()
			require.Equal(t, tt.wantFirstWait, first.waitForCachePrefill)
			sync, async := prefillActions(hook)
			require.Equal(t, tt.wantFirstWait, sync > 0, "first build: %d sync, %d async prefills", sync, async)
			require.Equal(t, !tt.wantFirstWait, async > 0, "first build: %d sync, %d async prefills", sync, async)

			lazy, ok := shard.(*LazyLoadShard)
			if !tt.unloader {
				require.False(t, ok, "without an unloader an eager collection has no wrapper")
				return
			}
			require.True(t, ok)
			require.True(t, lazy.TryUnload(testCtx(), UnloadRequest{}))
			hook.Reset()

			shard, release, err := index.GetShard(testCtx(), name)
			require.NoError(t, err)
			reloaded := loadedBuild(t, shard)
			release()
			require.NotSame(t, first, reloaded)
			require.False(t, reloaded.waitForCachePrefill, "a reload never waits for the cache prefill")
			sync, async = prefillActions(hook)
			require.Zero(t, sync, "reload: %d sync, %d async prefills", sync, async)
			require.GreaterOrEqual(t, async, 2, "the vector and the geo index both prefill in the background")
		})
	}
}
