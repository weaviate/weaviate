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
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	hnswent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
)

// A batch of references does not have what a batch of objects had
// (TestShard_CrashAfterABatchWasAcknowledged): nothing of it goes to the
// shared workers of the node, and nothing of it goes to a vector index. It
// writes each object again with its new reference, under the doc id it had
// (mutableMergeObjectLSM), then what changed of the references in the
// inverted index, their count among it (writeInverted), all of it in the
// store and on the goroutine of the caller, and only then has the store write
// its logs (referencesBatcher.References: storeInObjectStore, then
// flushWALs).
//
// This holds it there. Every reference a batch answered for without an error
// should be back after a crash: on its object, and in the count of references
// a filter reads. The object keeps its doc, so its vector is still found.
func TestShard_CrashAfterABatchOfReferencesWasAcknowledged(t *testing.T) {
	for _, tt := range []struct {
		name string
		// earlier is how many references every object already has, on disk,
		// before the batch.
		earlier int
		// added is how many references the batch gives every object.
		added int
	}{
		{name: "the first reference of every object", added: 1},
		{name: "one more reference for objects that have one", earlier: 1, added: 1},
		{name: "two references for every object in one batch", added: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const (
				class = "BatchReferencesCrash"
				// property is the property of the references, the one
				// batchRefTo writes to.
				property = "toRef"
				dims     = 16
				// sources is how many objects get references.
				sources = 8
				// others is how many objects get none.
				others = 8
			)
			ctx := context.Background()
			cls := &models.Class{
				Class:      class,
				Properties: []*models.Property{{Name: property, DataType: []string{class}}},
			}
			shd, idx := testShardWithSettings(t, ctx, cls, hnswent.NewDefaultUserConfig(), false, false)
			shard := underlyingShard(t, shd)
			r := rand.New(rand.NewSource(13))
			objs := createRandomObjects(r, class, sources+others, dims)
			for _, err := range shard.PutObjectBatch(ctx, objs) {
				require.NoError(t, err)
			}
			from := objs[:sources]

			// want are the references every object should end up with.
			want := map[strfmt.UUID][]string{}
			// references makes count references from every object, to objects
			// that are not there: a shard does not look a reference up.
			references := func(count int) objects.BatchReferences {
				var refs objects.BatchReferences
				for range count {
					for _, obj := range from {
						ref := batchRefTo(class, obj.ID().String(), uuid.NewString(), time.Now().UnixMilli())
						want[obj.ID()] = append(want[obj.ID()], string(ref.To.SingleRef().Beacon))
						refs = append(refs, ref)
					}
				}
				return refs
			}
			if tt.earlier > 0 {
				for i, err := range shard.AddReferencesBatch(ctx, references(tt.earlier)) {
					require.NoError(t, err, "reference %d of before the batch", i)
				}
			}
			// Everything so far is on disk, whatever the batch that wrote it
			// left in a buffer: the logs of the store, and what the index
			// logged of the vectors.
			vi, _ := getVectorIndexAndQueue(t, shard, "")
			require.NoError(t, shard.store.WriteWALs())
			require.NoError(t, vi.Flush())

			// The batch returns, and the files as a crash then leaves them.
			batch := references(tt.added)
			errs := shard.AddReferencesBatch(ctx, batch)
			files := filesAsACrashLeavesThem(t, shard)
			require.Len(t, errs, len(batch))
			for i, err := range errs {
				require.NoError(t, err, "reference %d of the batch", i)
			}

			// The node restarts on those files.
			restored := restartOn(t, ctx, idx, shard, files)
			restoredIndex, _ := getVectorIndexAndQueue(t, restored, "")

			// withCount are the objects a filter on the count of their
			// references returns.
			withCount := func(count int) []strfmt.UUID {
				ids, err := restored.FindUUIDs(ctx, &filters.LocalFilter{Root: &filters.Clause{
					Operator: filters.OperatorEqual,
					On:       &filters.Path{Class: schema.ClassName(class), Property: schema.PropertyName(property)},
					Value:    &filters.Value{Value: count, Type: schema.DataTypeInt},
				}}, 0)
				require.NoError(t, err)
				return ids
			}
			total := tt.earlier + tt.added
			counted := withCount(total)

			var notOnObject, notCounted []strfmt.UUID
			for i, obj := range from {
				got, err := restored.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
				require.NoError(t, err)
				require.NotNil(t, got, "object %d, doc %d, is not back: it was on disk before the batch", i, obj.DocID)
				var beacons []string
				if props, ok := got.Properties().(map[string]interface{}); ok {
					refs, _ := props[property].(models.MultipleRef)
					for _, ref := range refs {
						beacons = append(beacons, string(ref.Beacon))
					}
				}
				if !assert.ElementsMatch(t, want[obj.ID()], beacons,
					"object %d, doc %d: the references on the object after the crash are not the ones the shard "+
						"answered for", i, obj.DocID) {
					notOnObject = append(notOnObject, obj.ID())
				}
				if !slices.Contains(counted, obj.ID()) {
					notCounted = append(notCounted, obj.ID())
				}

				// A reference leaves the object under its doc id, and its
				// vector where it was.
				assert.Equal(t, obj.DocID, got.DocID, "object %d: a reference changed its doc id", i)
				has, found := vectorBack(t, ctx, restoredIndex, obj.Vector, obj.DocID, sources+others)
				assert.True(t, has && found,
					"object %d, doc %d: its vector is in the index: %v; a search for its vector finds it: %v. It was "+
						"on disk before the batch, and a reference does not touch it", i, obj.DocID, has, found)
			}
			t.Logf("after the crash, of the %d objects the batch gave %d references each: %d do not have them on the "+
				"object, %d are not returned by a filter for objects with %d references",
				sources, tt.added, len(notOnObject), len(notCounted), total)
			assert.Empty(t, notCounted,
				"objects %v: the batch answered for their references without an error, and a filter for objects "+
					"with %d references does not return them", notCounted, total)
			assert.Len(t, counted, sources,
				"a filter for objects with %d references returns objects that have none, or some twice", total)

			// An object is counted once: under the count it has now, and no
			// longer under one it had on the way to it. The count of an
			// object without references is not looked at: the batch did not
			// write it.
			for count := max(tt.earlier, 1); count < total; count++ {
				assert.Empty(t, withCount(count),
					"a filter for objects with %d references returns objects, and none has that many: every object "+
						"with references has %d", count, total)
			}
		})
	}
}
