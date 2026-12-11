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
	"testing"
	"time"

	"github.com/go-openapi/strfmt"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
)

func TestLazyShardUnloadingWrapsEagerPathsAndKeepsAutoEagerLoadsEager(t *testing.T) {
	const bare, loaded, cold = "bare", "loaded wrapper", "cold wrapper"
	paths := []struct {
		name      string
		autoEager bool
		init      func(index *Index, name string) error
	}{
		{name: "movement target", init: func(index *Index, name string) error { return index.LoadLocalShardForMovement(testCtx(), name) }},
		{name: "new replica", init: func(index *Index, name string) error { return index.LoadLocalShardForNewReplica(testCtx(), name) }},
		{name: "tenant process", init: func(index *Index, name string) error { return index.LoadLocalShardForTenantProcess(testCtx(), name) }},
		{name: "namespace reopen", init: func(index *Index, name string) error {
			return index.db.ReopenShard(testCtx(), index.Config.ClassName.String(), name)
		}},
		{name: "write init", init: func(index *Index, name string) error {
			_, release, err := index.getOrInitShard(testCtx(), name)
			release()
			return err
		}},
		{name: "tenant add", autoEager: true, init: func(index *Index, name string) error { return index.LoadLocalShardForTenantAdd(testCtx(), name) }},
		{name: "tenant activation", autoEager: true, init: func(index *Index, name string) error {
			return index.LoadLocalShardForTenantActivation(testCtx(), name, false)
		}},
		{name: "schema reload", autoEager: true, init: func(index *Index, name string) error { return index.loadLocalShardForReload(testCtx(), name) }},
	}
	modes := []struct {
		name             string
		lazy             *bool
		unloader         bool
		eager, autoEager string
	}{
		{name: "lazy loading on without unloader", lazy: boolPtr(true), eager: bare, autoEager: cold},
		{name: "lazy loading off with unloader", lazy: boolPtr(false), unloader: true, eager: bare, autoEager: bare},
		{name: "lazy loading on with unloader", lazy: boolPtr(true), unloader: true, eager: loaded, autoEager: cold},
		{name: "auto-detected without unloader", eager: bare, autoEager: bare},
		{name: "auto-detected with unloader", unloader: true, eager: loaded, autoEager: loaded},
	}
	for _, mode := range modes {
		for _, path := range paths {
			t.Run(mode.name+"/"+path.name, func(t *testing.T) {
				opts := []func(*Config){func(c *Config) { c.EnableLazyLoadShards = mode.lazy }}
				if mode.unloader {
					opts = append(opts, withShardUnloader(newFakeShardUnloader()))
				}
				index := newAddPropertyLazyFixture(t, "Wrap", singleShardState(), opts...).index
				var name string
				require.NoError(t, index.ForEachShard(func(n string, _ ShardLike) error { name = n; return nil }))
				_, err := index.UnloadLocalShard(testCtx(), name)
				require.NoError(t, err)
				require.Nil(t, index.shards.Load(name))

				require.NoError(t, path.init(index, name))

				want := map[bool]string{false: mode.eager, true: mode.autoEager}[path.autoEager]
				got := index.shards.Load(name)
				lazy, isLazy := got.(*LazyLoadShard)
				require.Equal(t, want != bare, isLazy, "got %T", got)
				var status []*models.NodeShardStatus
				_, _, err = index.getShardsNodeStatus(testCtx(), &status, "")
				require.NoError(t, err)
				require.Len(t, status, 1)
				require.Equal(t, want != cold, status[0].Loaded)
				if want == loaded {
					require.EqualValues(t, 1, index.Config.ShardUnloader.Registry().Loaded())
					require.True(t, lazy.TryUnload(testCtx(), UnloadRequest{}))
					require.Same(t, lazy, index.shards.Load(name))
				}
			})
		}
	}
}

func TestLazyShardUnloadingRestartLoadsEveryAutoEagerShard(t *testing.T) {
	root, state := t.TempDir(), singleShardState()
	classes := make([]*models.Class, 5)
	for n := range classes {
		classes[n] = newClassWithWarmProp(fmt.Sprintf("Restart%d", n))
	}
	open := func(u *fakeShardUnloader) *DB {
		repo, migrator, schemaGetter, _ := newLazyLoadRepoWithConfig(t, state, true, -1,
			func(c *Config) { c.RootPath = root; c.EnableLazyLoadShards = nil }, withShardUnloader(u))
		schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: classes}}
		for _, class := range classes {
			require.NoError(t, migrator.AddClass(testCtx(), class))
		}
		return repo
	}
	withShard := func(repo *DB, class string, f func(ShardLike)) {
		index := repo.GetIndex(testCtx(), schema.ClassName(class))
		require.True(t, index.Config.EnableLazyLoadShards, "an unloader makes an auto-detected collection lazy")
		require.False(t, index.Config.lazyLoadsShards(), "auto-detection still picks eager loading")
		var name string
		require.NoError(t, index.ForEachShard(func(n string, _ ShardLike) error { name = n; return nil }))
		shard, release, err := index.GetShard(testCtx(), name)
		require.NoError(t, err)
		defer release()
		_, ok := shard.(*LazyLoadShard)
		require.True(t, ok, "got %T", shard)
		f(shard)
	}

	repo := open(newFakeShardUnloader())
	ids := make([]strfmt.UUID, len(classes))
	for n, class := range classes {
		obj := testObject(class.Class)
		ids[n] = obj.ID()
		withShard(repo, class.Class, func(s ShardLike) { require.NoError(t, s.PutObject(testCtx(), obj)) })
	}
	require.NoError(t, repo.Shutdown(context.Background()))

	u := newFakeShardUnloader()
	repo = open(u)
	t.Cleanup(func() { require.NoError(t, repo.Shutdown(context.Background())) })
	require.EqualValues(t, len(classes), u.registry.Loaded())
	for n, class := range classes {
		withShard(repo, class.Class, func(s ShardLike) {
			ok, err := s.Exists(testCtx(), ids[n])
			require.NoError(t, err)
			require.True(t, ok, "%s keeps its object", class.Class)
		})
	}
}

func TestStartupWarmupAcrossIndexesLoadsEveryShard(t *testing.T) {
	const indexes = 6
	u := newFakeShardUnloader()
	repo, migrator, _, _ := newLazyLoadRepoWithConfig(t, singleShardState(), true, 0, withShardUnloader(u))
	t.Cleanup(func() { require.NoError(t, repo.Shutdown(context.Background())) })
	for n := range indexes {
		require.NoError(t, migrator.AddClass(testCtx(), newClassWithWarmProp(fmt.Sprintf("Warmup%d", n))))
	}
	for n := range indexes {
		index := repo.GetIndex(testCtx(), schema.ClassName(fmt.Sprintf("Warmup%d", n)))
		require.NotNil(t, index)
		require.Eventually(t, index.allShardsReady.Load, 20*time.Second, 10*time.Millisecond)
	}
	require.EqualValues(t, indexes, u.registry.Loaded(), "warmup loads every shard")
}
