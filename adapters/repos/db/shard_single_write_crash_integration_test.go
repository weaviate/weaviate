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
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	hnswent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
)

// The delete of one object has the store write its logs before it takes the
// doc out of the vector indexes, and flushes the queues of the indexes after
// (deleteObject: WriteWALs, then queue.Delete and queue.Flush for every
// vector queue and every queue of coordinates). That flush is the log of an
// hnsw index. A flat index keeps its vectors in a bucket of the store, and
// its flush does nothing (flat.Flush): what it took out of that bucket after
// the store wrote its logs is still in a buffer of the process when the
// delete returns, until the next write to the shard has the store write its
// logs again.
//
// Every object whose delete the shard answered for without an error should
// stay deleted after a crash, as after a batch that deletes
// (TestShard_CrashAfterABatchDeleteWasAcknowledged), which this shares its
// rows and its body with.
func TestShard_CrashAfterADeleteWasAcknowledged(t *testing.T) {
	for _, tt := range deleteCrashes() {
		t.Run(tt.name, func(t *testing.T) {
			crashAfterDeletesWereAcknowledged(t, tt,
				func(ctx context.Context, shard *Shard, ids []strfmt.UUID) []error {
					errs := make([]error, len(ids))
					for i, id := range ids {
						errs[i] = shard.DeleteObject(ctx, id, time.Now())
					}
					return errs
				})
		})
	}
}

// The write of one object hands its coordinates to the index of their
// property and has the store write its logs, and nothing more (putOne and
// merge: updatePropertySpecificIndices, then WriteWALs). Nothing in it
// flushes that index, which is an hnsw one with a log of its own, nor its
// queue with asynchronous indexing: the batches and the deletes do
// (flushWALs, deleteObject), the write of one object does not. What it wrote
// of the coordinates is in a buffer of the process when it returns, and stays
// there until a batch, a delete or a shutdown flushes it. A process that dies
// before that leaves the object on disk and not its coordinates: no filter by
// range finds it, and nothing after the restart puts it back in the index.
//
// Every object a shard answered for without an error should come back after
// the restart to a filter by range on the coordinates it was written with.
func TestShard_CrashAfterCoordinatesWereAcknowledged(t *testing.T) {
	for _, tt := range []struct {
		name  string
		async bool
		// again has the writes be for objects of before them, with other
		// coordinates, instead of for new objects.
		again bool
		// merge has the writes go through MergeObject, with the coordinates
		// and nothing else.
		merge bool
	}{
		{name: "new objects, put one by one"},
		{name: "objects put again with other coordinates", again: true},
		{name: "objects merged with other coordinates", again: true, merge: true},
		{name: "new objects, put one by one, asynchronous indexing", async: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.async {
				t.Setenv("ASYNC_INDEXING_STALE_TIMEOUT", "100ms")
			}
			const (
				class = "CoordinatesCrash"
				// location is the property of coordinates of the class.
				location = "location"
				dims     = 16
				base     = 24
				n        = 8
				// reach is how far, in metres, a filter by range looks from
				// the middle of a place.
				reach = 200_000
			)
			ctx := context.Background()
			cls := &models.Class{Class: class, Properties: []*models.Property{geoProp(location)}}
			shd, idx := testShardWithSettings(t, ctx, cls, hnswent.NewDefaultUserConfig(), false, tt.async)
			shard := underlyingShard(t, shd)
			r := rand.New(rand.NewSource(13))
			// The objects of before the writes are within a degree of each
			// other around Munich, and what the writes write around Hamburg,
			// further from Munich than twice the reach of a filter.
			munich := func() *models.GeoCoordinates { return geoAt(48+r.Float32(), 11+r.Float32()) }
			hamburg := func() *models.GeoCoordinates { return geoAt(53+r.Float32(), 9+r.Float32()) }

			before := createRandomObjects(r, class, base, dims)
			for _, obj := range before {
				obj.Object.Properties = map[string]interface{}{location: munich()}
			}
			for _, err := range shard.PutObjectBatch(ctx, before) {
				require.NoError(t, err)
			}
			vi, vq := getVectorIndexAndQueue(t, shard, "")
			gi, gq := geoIndexAndQueue(t, shard, location)
			require.NotNil(t, gq, "the index of the coordinates has no queue")
			if tt.async {
				waitForQueue(t, ctx, vq)
				waitForQueue(t, ctx, gq)
			}
			// Everything so far is on disk, whatever the batch that wrote it
			// left in a buffer: the logs of the store, and what the indexes
			// logged.
			require.NoError(t, shard.store.WriteWALs())
			require.NoError(t, vi.Flush())
			require.NoError(t, gi.Flush())
			if tt.async {
				// The workers of the queues do not get to the writes before
				// the crash.
				require.NoError(t, vq.Pause(ctx))
				require.NoError(t, gq.Pause(ctx))
			}

			// The writes return, and the files as a crash then leaves them.
			written := createRandomObjects(r, class, n, dims)
			untouched := before
			if tt.again {
				for i, obj := range written {
					obj.Object.ID = before[i].Object.ID
					if tt.merge {
						// A merge of the coordinates leaves the vector.
						obj.Vector = before[i].Vector
					}
				}
				untouched = before[n:]
			}
			errs := make([]error, n)
			for i, obj := range written {
				place := hamburg()
				if tt.merge {
					errs[i] = shard.MergeObject(ctx, objects.MergeDocument{
						Class:           class,
						ID:              obj.ID(),
						UpdateTime:      time.Now().UnixMilli(),
						PrimitiveSchema: map[string]interface{}{location: place},
					})
					continue
				}
				obj.Object.Properties = map[string]interface{}{location: place}
				errs[i] = shard.PutObject(ctx, obj)
			}
			files := filesAsACrashLeavesThem(t, shard)
			for i, err := range errs {
				require.NoError(t, err, "write %d", i)
			}

			// The node restarts on those files.
			restored := restartOn(t, ctx, idx, shard, files)
			restoredIndex, restoredQueue := getVectorIndexAndQueue(t, restored, "")
			if tt.async {
				_, restoredGeoQueue := geoIndexAndQueue(t, restored, location)
				require.NotNil(t, restoredGeoQueue, "the index of the coordinates has no queue after the restart")
				waitForQueue(t, ctx, restoredQueue)
				waitForQueue(t, ctx, restoredGeoQueue)
			}
			// around are the objects a filter by range returns around a
			// place.
			around := func(latitude, longitude float32) []strfmt.UUID {
				ids, err := restored.FindUUIDs(ctx, &filters.LocalFilter{Root: &filters.Clause{
					Operator: filters.OperatorWithinGeoRange,
					On:       &filters.Path{Class: schema.ClassName(class), Property: schema.PropertyName(location)},
					Value: &filters.Value{
						Value: filters.GeoRange{GeoCoordinates: geoAt(latitude, longitude), Distance: reach},
						Type:  schema.DataTypeGeoCoordinates,
					},
				}}, 0)
				require.NoError(t, err)
				return ids
			}
			aroundMunich, aroundHamburg := around(48.5, 11.5), around(53.5, 9.5)

			// What the writes did not name is back whole: the restart of the
			// test is a restart.
			for i, obj := range untouched {
				got, err := restored.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
				require.NoError(t, err)
				has, found := vectorBack(t, ctx, restoredIndex, obj.Vector, obj.DocID, base+n)
				ranged := slices.Contains(aroundMunich, obj.ID())
				require.True(t, got != nil && has && found && ranged,
					"an object no write named, %d of them, doc %d: its object is back: %v; its vector: %v; a search "+
						"for its vector finds it: %v; a filter by range on its coordinates finds it: %v. It was all "+
						"on disk before the writes", i, obj.DocID, got != nil, has, found, ranged)
			}

			var noObject, noVector, notFound, notInRange []strfmt.UUID
			for _, obj := range written {
				got, err := restored.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
				require.NoError(t, err)
				if got == nil {
					noObject = append(noObject, obj.ID())
					continue
				}
				// The doc of the object is the one the write gave it, which a
				// merge does not hand back.
				has, found := vectorBack(t, ctx, restoredIndex, obj.Vector, got.DocID, base+n)
				if !has {
					noVector = append(noVector, obj.ID())
				}
				if !found {
					notFound = append(notFound, obj.ID())
				}
				if !slices.Contains(aroundHamburg, obj.ID()) {
					notInRange = append(notInRange, obj.ID())
				}
			}
			t.Logf("after the crash, of the %d objects the shard answered for: %d are not back, %d are back without "+
				"their vector, %d are not found by a search for their vector, %d are not found by a filter by range "+
				"on the coordinates they were written with",
				n, len(noObject), len(noVector), len(notFound), len(notInRange))
			assert.Empty(t, noObject,
				"objects %v: the shard answered for them without an error, and they are not there", noObject)
			assert.Empty(t, noVector, "objects %v: the object came back and its vector did not", noVector)
			assert.Empty(t, notFound,
				"objects %v: the shard answered for them without an error, and a search for their own vector does "+
					"not find them", notFound)
			assert.Empty(t, notInRange,
				"objects %v: the shard answered for them without an error, and a filter by range on the coordinates "+
					"they were written with does not find them", notInRange)
		})
	}
}
