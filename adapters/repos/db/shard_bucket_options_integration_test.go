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
	"path/filepath"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

// A copy of the limit taken when a class is added, or loaded at startup, would ignore the runtime change.
func TestShardBuckets_MaxSegmentSizeChangeAppliesAtRuntime(t *testing.T) {
	ctx := context.Background()
	rootDir, shardState := t.TempDir(), singleShardState()
	className := "MaxSegmentSizeRuntime"
	limit := configRuntime.NewDynamicValue(configRuntime.ByteSize(1))
	withLimit := func(c *Config) { c.MaxSegmentSize = limit }

	// requireLimitAppliesAtRuntime writes one segment per id, then checks they compact only once
	// the limit is lifted. Ids come in pairs because compaction pairs segments of one level.
	requireLimitAppliesAtRuntime := func(repo *DB, ids ...strfmt.UUID) {
		t.Helper()
		require.NoError(t, limit.SetValue(1))
		index := repo.GetIndex(context.Background(), schema.ClassName(className))
		require.True(t, <-index.cycleCallbacks.compactionCycle.Stop(ctx), "the test drives compaction itself")

		var objects *lsmkv.Bucket
		require.NoError(t, index.ForEachShard(func(_ string, shard ShardLike) error {
			objects = shard.Store().Bucket(helpers.ObjectsBucketLSM)
			return nil
		}))
		segments := func() int {
			files, err := objects.ListFiles(ctx, index.Config.RootPath)
			require.NoError(t, err)
			count := 0
			for _, f := range files {
				if filepath.Ext(f) == ".db" {
					count++
				}
			}
			return count
		}
		compact := func() {
			index.cycleCallbacks.compactionCallbacks.CycleCallback(func() bool { return false })
		}

		before := segments()
		for _, id := range ids {
			require.NoError(t, repo.PutObject(ctx, &models.Object{
				ID:         id,
				Class:      className,
				Properties: map[string]interface{}{"description": "segment", "counter": float64(1)},
			}, []float32{0.1}, nil, nil, nil, 0))
			require.NoError(t, objects.FlushMemtable())
		}
		written := before + len(ids)
		require.Equal(t, written, segments())

		compact()
		require.Equal(t, written, segments(), "a pair larger than the limit must not be compacted")

		require.NoError(t, limit.SetValue(0))
		compact()
		require.Less(t, segments(), written, "removing the limit at runtime must let the pair compact")
	}

	migrator, repo, schemaGetter := openRepoAt(t, rootDir, shardState, nil, withLimit)
	createDescriptionCounterClass(t, ctx, migrator, schemaGetter, className, invertedConfig())
	requireLimitAppliesAtRuntime(repo, "8a7c9d1e-0000-4000-8000-000000000001", "8a7c9d1e-0000-4000-8000-000000000002")
	require.NoError(t, repo.Shutdown(ctx))

	_, repo, _ = openRepoAt(t, rootDir, shardState, schemaGetter.schema.Objects.Classes, withLimit)
	defer repo.Shutdown(ctx)
	requireLimitAppliesAtRuntime(repo, "8a7c9d1e-0000-4000-8000-000000000003", "8a7c9d1e-0000-4000-8000-000000000004")
}
