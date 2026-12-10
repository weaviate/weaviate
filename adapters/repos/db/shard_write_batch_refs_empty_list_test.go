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
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
)

func TestShardBatchReferencesAfterEmptyRefList(t *testing.T) {
	putWithRefs := func(ctx context.Context, s *Shard, id strfmt.UUID, refs models.MultipleRef) error {
		props := docIDRaceProps(rand.New(rand.NewSource(1)))
		props["ref"] = refs
		return s.PutObject(ctx, &storobj.Object{
			MarshallerVersion: 1,
			Object:            models.Object{ID: id, Class: docIDRaceClass, Properties: props},
			Vector:            docIDRaceFixedVector(id),
		})
	}

	// deleteLastRef puts the object again with the emptied list, as
	// usecases/objects/references_delete.go does.
	deleteLastRef := func(t *testing.T, ctx context.Context, s *Shard, id strfmt.UUID) {
		require.NoError(t, docIDRacePut(ctx, s, rand.New(rand.NewSource(1)), id, ""))
		require.NoError(t, docIDRaceAddRef(ctx, s, id))

		prev := batchRefsEmptyListStored(t, s, id)
		props := prev.Properties().(map[string]interface{})
		refs, ok := props["ref"].(models.MultipleRef)
		require.True(t, ok, "got %T", props["ref"])
		props["ref"] = slices.DeleteFunc(refs, func(*models.SingleRef) bool { return true })
		mo := prev.Object
		mo.Properties = props
		mo.LastUpdateTimeUnix = time.Now().UnixMilli()
		require.NoError(t, s.PutObject(ctx, storobj.FromObject(&mo, prev.Vector, nil, nil)))
	}

	tests := []struct {
		name string
		// seed leaves the object in the state the batch starts from.
		seed func(t *testing.T, ctx context.Context, s *Shard, id strfmt.UUID)
		// untypedEmpty asserts the stored value is an empty []interface{}.
		untypedEmpty bool
		targets      int
	}{
		{
			name:         "last reference deleted, one batch reference",
			seed:         deleteLastRef,
			untypedEmpty: true,
			targets:      1,
		},
		{
			name:         "last reference deleted, two batch references in one call",
			seed:         deleteLastRef,
			untypedEmpty: true,
			targets:      2,
		},
		{
			name: "explicit empty reference list, one batch reference",
			seed: func(t *testing.T, ctx context.Context, s *Shard, id strfmt.UUID) {
				require.NoError(t, putWithRefs(ctx, s, id, models.MultipleRef{}))
			},
			untypedEmpty: true,
			targets:      1,
		},
		{
			name: "control: property never set, one batch reference",
			seed: func(t *testing.T, ctx context.Context, s *Shard, id strfmt.UUID) {
				require.NoError(t, docIDRacePut(ctx, s, rand.New(rand.NewSource(1)), id, ""))
			},
			targets: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			s := newDocIDRaceShard(t, ctx, true)
			id := strfmt.UUID(uuid.NewString())
			tt.seed(t, ctx, s, id)

			if tt.untypedEmpty {
				got := batchRefsEmptyListStored(t, s, id).Properties().(map[string]interface{})["ref"]
				list, ok := got.([]interface{})
				require.True(t, ok, "stored value is %T", got)
				require.Empty(t, list)
			}

			var batch objects.BatchReferences
			var beacons []string
			for i := 0; i < tt.targets; i++ {
				to := strfmt.UUID(uuid.NewString())
				beacons = append(beacons, "weaviate://localhost/"+docIDRaceClass+"/"+to.String())
				batch = append(batch, objects.BatchReference{
					From: &crossref.RefSource{
						Local: true, PeerName: "localhost",
						Class: schema.ClassName(docIDRaceClass), Property: "ref", TargetID: id,
					},
					To:         &crossref.Ref{Local: true, PeerName: "localhost", Class: docIDRaceClass, TargetID: to},
					UpdateTime: time.Now().UnixMilli(),
				})
			}
			for i, err := range s.AddReferencesBatch(ctx, batch) {
				require.NoError(t, err, "batch reference %d", i)
			}

			stored, ok := batchRefsEmptyListStored(t, s, id).Properties().(map[string]interface{})["ref"].(models.MultipleRef)
			require.True(t, ok)
			require.Len(t, stored, tt.targets)

			live := docIDRaceLiveObjects(t, s)
			require.Len(t, live, 1)
			require.Equal(t, tt.targets, live[0].refs)
			meta := docIDRaceExpectedMeta(t, live)
			docID := live[0].docID

			wantValues := map[string][]uint64{}
			for _, b := range beacons {
				wantValues[b] = []uint64{docID}
			}
			docIDRaceAssertTerms(t, wantValues,
				docIDRaceFilterableTerms(t, s, helpers.BucketFromPropNameLSM("ref")), "ref value")
			docIDRaceAssertTerms(t, meta.refCount,
				docIDRaceFilterableTerms(t, s, helpers.BucketFromPropNameMetaCountLSM("ref")), "ref count")
			docIDRaceAssertTerms(t, meta.nullRef,
				docIDRaceFilterableTerms(t, s, helpers.BucketFromPropNameNullLSM("ref")), "ref null state")
			docIDRaceAssertTerms(t, meta.lengthRef,
				docIDRaceFilterableTerms(t, s, helpers.BucketFromPropNameLengthLSM("ref")), "ref length")
		})
	}
}

func batchRefsEmptyListStored(t *testing.T, s *Shard, id strfmt.UUID) *storobj.Object {
	t.Helper()
	idBytes, err := uuid.MustParse(id.String()).MarshalBinary()
	require.NoError(t, err)
	obj, err := fetchObject(s.store.Bucket(helpers.ObjectsBucketLSM), idBytes)
	require.NoError(t, err)
	require.NotNil(t, obj)
	return obj
}
