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

func TestCachePrefillWaitOnlyOnAWrappersFirstBuild(t *testing.T) {
	root, state := t.TempDir(), singleShardState()
	class := newClassWithWarmProp("Prefill")
	class.Properties = append(class.Properties, &models.Property{
		Name: "location", DataType: schema.DataTypeGeoCoordinates.PropString(),
	})
	open := func() (*DB, *unloadFixture, *test.Hook) {
		repo, migrator, schemaGetter, hook := newLazyLoadRepoWithConfig(t, state, true, -1, func(c *Config) {
			c.RootPath, c.EnableLazyLoadShards = root, nil
			c.HNSWWaitForCachePrefill = true
		}, withShardUnloader(newFakeShardUnloader()))
		schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}}
		require.NoError(t, migrator.AddClass(testCtx(), class))
		f := &unloadFixture{addPropertyLazyFixture: &addPropertyLazyFixture{index: repo.GetIndex(testCtx(), schema.ClassName(class.Class))}}
		require.NoError(t, f.index.ForEachShard(func(name string, shard ShardLike) error {
			f.name, f.lazy = name, shard.(*LazyLoadShard)
			return nil
		}))
		return repo, f, hook
	}

	repo, f, _ := open()
	lat, lon := float32(52.5), float32(13.4)
	obj := testObject(class.Class)
	obj.Vector = []float32{1, 2, 3}
	obj.Object.Properties = map[string]any{"location": &models.GeoCoordinates{Latitude: &lat, Longitude: &lon}}
	require.NoError(t, f.lazy.PutObject(testCtx(), obj))
	require.NoError(t, repo.Shutdown(context.Background()))

	repo, f, hook := open()
	t.Cleanup(func() { require.NoError(t, repo.Shutdown(context.Background())) })
	forceLoad(t, f)
	first := f.lazy.currentShard()
	require.True(t, first.waitForCachePrefill)
	sync, async := prefillActions(hook)
	require.True(t, sync > 0 && async == 0, "first build: %d sync, %d async prefills", sync, async)

	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	hook.Reset()
	forceLoad(t, f)
	reloaded := f.lazy.currentShard()
	require.NotSame(t, first, reloaded)
	require.False(t, reloaded.waitForCachePrefill, "a reload never waits for the cache prefill")
	sync, async = prefillActions(hook)
	require.Zero(t, sync, "reload: %d sync, %d async prefills", sync, async)
	require.GreaterOrEqual(t, async, 2, "the vector and the geo index both prefill in the background")
}
