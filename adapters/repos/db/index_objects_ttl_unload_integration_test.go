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

//go:build integrationTest

package db

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backgroundaccess"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func setupTTLUnloaderRepo(t *testing.T, shardState *sharding.State, class *models.Class,
	tenant string, expiredCount int,
) (*Index, *LazyLoadShard) {
	t.Helper()

	repo := setupTestDBWithShardState(t, t.TempDir(), shardState, func(cfg *Config) {
		cfg.EnableLazyLoadShards = boolPtr(true)
		cfg.LazyLoadShardWarmupMinObjects = -1
		cfg.ShardUnloader = newFakeShardUnloader()
	}, nil, class)
	t.Cleanup(func() { require.NoError(t, repo.Shutdown(context.Background())) })

	insertTTLObjects(t, repo, tenant, expiredCount, 2)
	index, lazy := onlyLazyShard(t, repo)
	require.True(t, lazy.isLoaded())
	return index, lazy
}

func onlyLazyShard(t *testing.T, repo *DB) (*Index, *LazyLoadShard) {
	t.Helper()
	index, _ := ttlIndex(t, repo)
	var lazy *LazyLoadShard
	require.NoError(t, index.ForEachShard(func(_ string, shard ShardLike) error {
		l, ok := shard.(*LazyLoadShard)
		require.True(t, ok, "got %T", shard)
		lazy = l
		return nil
	}))
	require.NotNil(t, lazy)
	return index, lazy
}

func runTTLSweep(t *testing.T, index *Index) int32 {
	t.Helper()

	var deleted atomic.Int32
	eg := enterrors.NewErrorGroupWrapper(index.logger)
	ec := errorcompounder.NewSafe()
	index.incomingDeleteObjectsExpired(context.Background(), eg, ec, batchDeleteTTLProp,
		time.Now(), time.Now(), func(n int32) { deleted.Add(n) }, 1)
	eg.Wait()
	require.NoError(t, ec.ToError())
	return deleted.Load()
}

func ttlExpiredFilter() *filters.LocalFilter {
	return &filters.LocalFilter{Root: &filters.Clause{
		Operator: filters.OperatorLessThanEqual,
		Value:    &filters.Value{Value: time.Now(), Type: schema.DataTypeDate},
		On:       &filters.Path{Class: schema.ClassName(batchDeleteTTLClassName), Property: schema.PropertyName(batchDeleteTTLProp)},
	}}
}

func setupUnlicensedColdTTLRepo(t *testing.T, expiredCount int) (*Index, *LazyLoadShard) {
	t.Helper()

	dir, state := t.TempDir(), singleShardState()
	override := func(cfg *Config) {
		cfg.EnableLazyLoadShards = boolPtr(true)
		cfg.LazyLoadShardWarmupMinObjects = -1
	}
	seed := setupTestDBWithShardState(t, dir, state, override, nil, batchDeleteTTLClass())
	insertTTLObjects(t, seed, "", expiredCount, 2)
	require.NoError(t, seed.Shutdown(context.Background()))

	repo := setupTestDBWithShardState(t, dir, state, override, nil, batchDeleteTTLClass())
	t.Cleanup(func() { require.NoError(t, repo.Shutdown(context.Background())) })
	index, lazy := onlyLazyShard(t, repo)
	require.False(t, lazy.isLoaded())
	return index, lazy
}

func TestTTLSweepAndFindUUIDsCountAsShardAccessOnlyWhenTheyShould(t *testing.T) {
	tests := []struct {
		name                              string
		find, background, multiTenant     bool
		unload, collectorIdle, noUnloader bool
		expired, want                     int
		wantLoaded, wantAccess            bool
	}{
		{name: "sweep, single tenant, nothing expired", wantLoaded: true},
		{name: "sweep, single tenant, expired objects", expired: 3, want: 3, wantLoaded: true, wantAccess: true},
		{name: "sweep, single tenant, unloaded", expired: 3, unload: true},
		{name: "sweep, single tenant, unloaded, collector idle", expired: 3, unload: true, collectorIdle: true, want: 3, wantLoaded: true, wantAccess: true},
		{name: "sweep, multi tenant, nothing expired", multiTenant: true, wantLoaded: true},
		{name: "sweep, multi tenant, expired objects", multiTenant: true, expired: 3, want: 3, wantLoaded: true, wantAccess: true},
		{name: "sweep, multi tenant, unloaded, collector idle", multiTenant: true, expired: 3, unload: true, collectorIdle: true},
		{name: "sweep, cold without an unloader", noUnloader: true, expired: 3, want: 3, wantLoaded: true},
		{name: "request find, unloaded", find: true, expired: 3, unload: true, want: 3, wantLoaded: true, wantAccess: true},
		{name: "background find, loaded", find: true, background: true, expired: 3, want: 3, wantLoaded: true},
		{name: "background find, unloaded", find: true, background: true, expired: 3, unload: true},
		{name: "background find, unloaded, collector idle", find: true, background: true, expired: 3, unload: true, collectorIdle: true, want: 3, wantLoaded: true},
		{name: "background find, cold without an unloader", find: true, background: true, noUnloader: true, expired: 3, want: 3, wantLoaded: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var index *Index
			var lazy *LazyLoadShard
			if tt.noUnloader {
				index, lazy = setupUnlicensedColdTTLRepo(t, tt.expired)
			} else {
				state, class, tenant := singleShardState(), batchDeleteTTLClass(), ""
				if tt.multiTenant {
					state, class, tenant = batchDeleteTenantShardState(batchDeleteTenant), ttlMultiTenantClass(), batchDeleteTenant
				}
				index, lazy = setupTTLUnloaderRepo(t, state, class, tenant, tt.expired)
				if tt.unload {
					require.True(t, lazy.TryUnload(testCtx(), UnloadRequest{}))
				}
				index.Config.ShardUnloader.(*fakeShardUnloader).idle.Store(tt.collectorIdle)
				lazy.lastAccess.Store(0)
			}

			got := 0
			if tt.find {
				ctx := context.Background()
				if tt.background {
					ctx = backgroundaccess.With(ctx)
				}
				uuids, err := index.IncomingFindUUIDs(ctx, lazy.Name(), ttlExpiredFilter(), 100)
				require.NoError(t, err)
				got = len(uuids)
			} else {
				got = int(runTTLSweep(t, index))
			}

			require.Equal(t, tt.want, got)
			require.Equal(t, tt.wantLoaded, lazy.isLoaded())
			require.Equal(t, tt.wantAccess, lazy.LastAccess() != 0)
		})
	}
}
