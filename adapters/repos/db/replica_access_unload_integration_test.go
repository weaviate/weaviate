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
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
)

func TestOnlyDataChangesAndUserReadsCountAsReplicaAccess(t *testing.T) {
	bg := withBackgroundShardAccess(context.Background())
	ids, absent := []strfmt.UUID{batchDeleteObjectID(0)}, []strfmt.UUID{batchDeleteObjectID(999)}
	overwrite := func(conflict bool, change func(v objects.VObject, cur int64) objects.VObject) func(t *testing.T, index *Index, shard string) {
		return func(t *testing.T, index *Index, shard string) {
			rep, err := index.FetchObject(context.Background(), shard, ids[0])
			require.NoError(t, err)
			require.NotNil(t, rep.Object)
			v := change(objects.VObject{LatestObject: &rep.Object.Object}, rep.LastUpdateTimeUnixMilli)
			index.shards.Load(shard).(*LazyLoadShard).lastAccess.Store(0)
			resp, err := index.OverwriteObjects(context.Background(), shard, []*objects.VObject{&v})
			require.NoError(t, err)
			require.Len(t, resp, map[bool]int{true: 1}[conflict])
		}
	}
	prepare := func(t *testing.T, ctx context.Context, index *Index, shard string, ids []strfmt.UUID, dryRun bool) {
		require.Empty(t, index.ReplicateDeletions(ctx, shard, "r1", ids, time.Now(), dryRun, 0).Errors)
	}
	commit := func(t *testing.T, index *Index, shard string) {
		resp, ok := index.CommitReplication(bg, shard, "r1").(replica.DeleteBatchResponse)
		require.True(t, ok)
		require.NoError(t, resp.FirstError())
	}
	batchDelete := func(ids []strfmt.UUID, dryRun, wantErr bool) func(t *testing.T, index *Index, shard string) {
		return func(t *testing.T, index *Index, shard string) {
			res := index.IncomingDeleteObjectBatch(bg, shard, ids, time.Now(), dryRun, 0)
			require.Len(t, res, 1)
			require.Equal(t, wantErr, res[0].Err != nil)
		}
	}
	tests := []struct {
		name                 string
		readOnly, wantAccess bool
		op                   func(t *testing.T, index *Index, shard string)
	}{
		{name: "overwrite applying a newer version", wantAccess: true, op: overwrite(false, func(v objects.VObject, cur int64) objects.VObject {
			v.LatestObject.LastUpdateTimeUnix = cur + 1000
			v.LastUpdateTimeUnixMilli, v.StaleUpdateTime = cur+1000, cur
			return v
		})},
		{name: "overwrite applying a delete", wantAccess: true, op: overwrite(false, func(v objects.VObject, cur int64) objects.VObject {
			return objects.VObject{ID: v.LatestObject.ID, Deleted: true, LastUpdateTimeUnixMilli: cur + 1000, StaleUpdateTime: cur}
		})},
		{name: "overwrite already up to date", op: overwrite(false, func(v objects.VObject, cur int64) objects.VObject {
			v.LastUpdateTimeUnixMilli, v.StaleUpdateTime = cur, cur-1
			return v
		})},
		{name: "overwrite in conflict", op: overwrite(true, func(v objects.VObject, cur int64) objects.VObject {
			v.LatestObject.LastUpdateTimeUnix = cur + 5
			v.LastUpdateTimeUnixMilli, v.StaleUpdateTime = cur+5, cur-1
			return v
		})},
		{name: "compare digests", op: func(t *testing.T, index *Index, shard string) {
			_, err := index.CompareDigests(context.Background(), shard, []types.RepairDigest{})
			require.NoError(t, err)
		}},
		{name: "digest objects in range", op: func(t *testing.T, index *Index, shard string) {
			_, err := index.DigestObjectsInRange(context.Background(), shard, batchDeleteObjectID(0), batchDeleteObjectID(9), 10)
			require.NoError(t, err)
		}},
		{name: "user read fetch objects", wantAccess: true, op: func(t *testing.T, index *Index, shard string) {
			_, err := index.FetchObjects(context.Background(), shard, ids)
			require.NoError(t, err)
		}},
		{name: "user read digest objects", wantAccess: true, op: func(t *testing.T, index *Index, shard string) {
			_, err := index.DigestObjects(context.Background(), shard, ids)
			require.NoError(t, err)
		}},
		{name: "user replicated prepare", wantAccess: true, op: func(t *testing.T, index *Index, shard string) {
			prepare(t, context.Background(), index, shard, ids, false)
			index.AbortReplication(context.Background(), shard, "r1")
		}},
		{name: "background replicated prepare", op: func(t *testing.T, index *Index, shard string) {
			prepare(t, bg, index, shard, ids, false)
			index.AbortReplication(bg, shard, "r1")
		}},
		{name: "background replicated delete committed", wantAccess: true, op: func(t *testing.T, index *Index, shard string) {
			prepare(t, bg, index, shard, ids, false)
			commit(t, index, shard)
		}},
		{name: "background replicated dry run committed", op: func(t *testing.T, index *Index, shard string) {
			prepare(t, bg, index, shard, ids, true)
			commit(t, index, shard)
		}},
		{name: "background replicated delete of an absent object committed", op: func(t *testing.T, index *Index, shard string) {
			prepare(t, bg, index, shard, absent, false)
			commit(t, index, shard)
		}},
		{name: "background replicated prepare on a readonly shard", readOnly: true, op: func(t *testing.T, index *Index, shard string) {
			require.NotEmpty(t, index.ReplicateDeletions(bg, shard, "r1", ids, time.Now(), false, 0).Errors)
		}},
		{name: "background remote batch delete", wantAccess: true, op: batchDelete(ids, false, false)},
		{name: "background remote batch delete of an absent object", op: batchDelete(absent, false, false)},
		{name: "background remote batch delete dry run", op: batchDelete(ids, true, false)},
		{name: "background remote batch delete on a readonly shard", readOnly: true, op: batchDelete(ids, false, true)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			index, lazy := setupTTLUnloaderRepo(t, singleShardState(), batchDeleteTTLClass(), "", 2)
			if tt.readOnly {
				require.NoError(t, lazy.SetStatusReadonly("test"))
			}
			lazy.lastAccess.Store(0)

			tt.op(t, index, lazy.Name())

			require.True(t, lazy.isLoaded())
			require.Equal(t, tt.wantAccess, lazy.LastAccess() != 0)
		})
	}
}
