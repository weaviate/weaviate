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
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storobj"
	flatent "github.com/weaviate/weaviate/entities/vectorindex/flat"
	hnswent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// deleteCrash is a row of the crashes after deletes: the vector index of the
// class, which has a property of coordinates too, and how it is fed.
type deleteCrash struct {
	name  string
	vic   schemaConfig.VectorIndexConfig
	async bool
}

func deleteCrashes() []deleteCrash {
	return []deleteCrash{
		{name: "hnsw", vic: hnswent.NewDefaultUserConfig()},
		{name: "flat", vic: flatent.NewDefaultUserConfig()},
		{name: "flat with binary quantization", vic: flatKeepingCodes()},
		{name: "hnsw, asynchronous indexing", vic: hnswent.NewDefaultUserConfig(), async: true},
		{name: "flat, asynchronous indexing", vic: flatent.NewDefaultUserConfig(), async: true},
	}
}

// flatKeepingCodes is a flat index that keeps the codes of its vectors in a second
// bucket of the store, next to the vectors.
func flatKeepingCodes() flatent.UserConfig {
	cfg := flatent.NewDefaultUserConfig()
	cfg.BQ.Enabled = true
	return cfg
}

// A batch that deletes does not have what a batch of objects had
// (TestShard_CrashAfterABatchWasAcknowledged): nothing of it goes to the
// shared workers of the node. Each delete runs to its end in the group the
// batch waits for (deleteSingleBatchInLSM, batchDeleteObject): the object out
// of the store, its doc out of every vector index and out of the index of
// every property of coordinates, through their queues, which hand it to the
// index at once without asynchronous indexing and keep it with it. Only then
// does the batch have the store write its logs and flush those queues
// (deleteObjectsBatcher.Delete: delete, then flushWALs).
//
// This holds it there. Every object a batch answered for without an error
// should stay deleted after a crash: not there by its id, its doc in no
// vector index and returned by no search, and in no index of coordinates. An
// object the batch did not name should be back whole.
func TestShard_CrashAfterABatchDeleteWasAcknowledged(t *testing.T) {
	for _, tt := range deleteCrashes() {
		t.Run(tt.name, func(t *testing.T) {
			crashAfterDeletesWereAcknowledged(t, tt,
				func(ctx context.Context, shard *Shard, ids []strfmt.UUID) []error {
					res := shard.DeleteObjectBatch(ctx, ids, time.Now(), false)
					errs := make([]error, len(res))
					for i := range res {
						errs[i] = res[i].Err
					}
					return errs
				})
		})
	}
}

// crashAfterDeletesWereAcknowledged deletes objects that are on disk with
// remove, which returns an error for each of them, takes the files as a crash
// then leaves them, restarts on them, and tells what is left of the objects.
func crashAfterDeletesWereAcknowledged(t *testing.T, tt deleteCrash,
	remove func(ctx context.Context, shard *Shard, ids []strfmt.UUID) []error,
) {
	if tt.async {
		t.Setenv("ASYNC_INDEXING_STALE_TIMEOUT", "100ms")
	}
	const (
		class = "DeleteCrash"
		// location is the property of coordinates of the class.
		location = "location"
		dims     = 16
		base     = 24
		deleted  = 16
	)
	ctx := context.Background()
	cls := &models.Class{Class: class, Properties: []*models.Property{geoProp(location)}}
	shd, idx := testShardWithSettings(t, ctx, cls, tt.vic, false, tt.async)
	shard := underlyingShard(t, shd)
	r := rand.New(rand.NewSource(13))
	objs := createRandomObjects(r, class, base, dims)
	for _, obj := range objs {
		obj.Object.Properties = map[string]interface{}{
			location: geoAt(48+r.Float32(), 11+r.Float32()),
		}
	}
	for _, err := range shard.PutObjectBatch(ctx, objs) {
		require.NoError(t, err)
	}
	vi, vq := getVectorIndexAndQueue(t, shard, "")
	gi, gq := geoIndexAndQueue(t, shard, location)
	require.NotNil(t, gq, "the index of the coordinates has no queue")
	if tt.async {
		waitForQueue(t, ctx, vq)
		waitForQueue(t, ctx, gq)
	}
	// Everything so far is on disk, whatever the batch that wrote it left in
	// a buffer: the logs of the store, and what the indexes logged.
	require.NoError(t, shard.store.WriteWALs())
	require.NoError(t, vi.Flush())
	require.NoError(t, gi.Flush())
	if tt.async {
		// The workers of the queues do not get to the deletes before the
		// crash.
		require.NoError(t, vq.Pause(ctx))
		require.NoError(t, gq.Pause(ctx))
	}

	// The deletes return, and the files as a crash then leaves them.
	gone, kept := objs[:deleted], objs[deleted:]
	ids := make([]strfmt.UUID, len(gone))
	for i, obj := range gone {
		ids[i] = obj.ID()
	}
	errs := remove(ctx, shard, ids)
	files := filesAsACrashLeavesThem(t, shard)
	require.Len(t, errs, deleted)
	for i, err := range errs {
		require.NoError(t, err, "delete %d", i)
	}

	// The node restarts on those files.
	restored := restartOn(t, ctx, idx, shard, files)
	restoredIndex, restoredQueue := getVectorIndexAndQueue(t, restored, "")
	restoredGeo, restoredGeoQueue := geoIndexAndQueue(t, restored, location)
	if tt.async {
		require.NotNil(t, restoredGeoQueue, "the index of the coordinates has no queue after the restart")
		waitForQueue(t, ctx, restoredQueue)
		waitForQueue(t, ctx, restoredGeoQueue)
	}
	// inRange are the docs the index of the coordinates returns over a range
	// that holds the whole planet.
	inRange := allWithinRange(t, ctx, restoredGeo)

	// back tells what is there of an object after the restart: the object,
	// its doc in the vector index, whether a search for its vector over
	// everything the index can hold returns it, and whether the index of the
	// coordinates returns it.
	back := func(obj *storobj.Object) (object, vector, found, ranged bool) {
		got, err := restored.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
		require.NoError(t, err)
		vector, found = vectorBack(t, ctx, restoredIndex, obj.Vector, obj.DocID, base)
		return got != nil, vector, found, slices.Contains(inRange, obj.DocID)
	}

	// What the deletes did not name is back whole: the restart of the test is
	// a restart, and no more was deleted than was asked for.
	for i, obj := range kept {
		object, vector, found, ranged := back(obj)
		require.True(t, object && vector && found && ranged,
			"object %d, which no delete named, doc %d: its object is back: %v; its vector: %v; a search for its "+
				"vector finds it: %v; the index of the coordinates returns it: %v", i+deleted, obj.DocID,
			object, vector, found, ranged)
	}

	var objectBack, vectorLeft, stillFound, coordinatesLeft []uint64
	for _, obj := range gone {
		object, vector, found, ranged := back(obj)
		if object {
			objectBack = append(objectBack, obj.DocID)
		}
		if vector {
			vectorLeft = append(vectorLeft, obj.DocID)
		}
		if found {
			stillFound = append(stillFound, obj.DocID)
		}
		if ranged {
			coordinatesLeft = append(coordinatesLeft, obj.DocID)
		}
	}
	t.Logf("after the crash, of the %d objects whose delete the shard answered for: %d are back, %d still have "+
		"their doc in the vector index, %d are still returned by a search for their vector, %d are still returned "+
		"by the index of the coordinates",
		deleted, len(objectBack), len(vectorLeft), len(stillFound), len(coordinatesLeft))
	assert.Empty(t, objectBack,
		"docs %v: the shard answered for their delete without an error, and they are back", objectBack)
	assert.Empty(t, vectorLeft,
		"docs %v: the shard answered for their delete without an error, and the vector index still holds them",
		vectorLeft)
	assert.Empty(t, stillFound,
		"docs %v: the shard answered for their delete without an error, and a search for their vector still "+
			"returns them", stillFound)
	assert.Empty(t, coordinatesLeft,
		"docs %v: the shard answered for their delete without an error, and the index of the coordinates still "+
			"returns them", coordinatesLeft)
}
