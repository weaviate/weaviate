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
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storobj"
)

const discardBaseTime = int64(1_700_000_000_000)

func discardObject(id strfmt.UUID, text string, vec []float32, updateTime int64) *storobj.Object {
	return &storobj.Object{
		MarshallerVersion: 1,
		Object: models.Object{
			ID:                 id,
			Class:              schemaRaceClass,
			Properties:         map[string]interface{}{"text": text},
			CreationTimeUnix:   discardBaseTime,
			LastUpdateTimeUnix: updateTime,
		},
		Vector: vec,
	}
}

func TestShardWriteLikelyDiscarded(t *testing.T) {
	vec := []float32{1, 0, 0, 0}
	otherVec := []float32{0, 1, 0, 0}
	replay := withChangeLogReplay(context.Background())
	plain := context.Background()

	tests := []struct {
		name string
		ctx  context.Context
		// stored seeds the shard; deletedAt, when set, then deletes the object.
		stored    *storobj.Object
		deletedAt int64
		// prevFromStore passes the stored row as prev, nil otherwise.
		prevFromStore bool
		next          func(id strfmt.UUID) *storobj.Object
		want          bool
	}{
		{
			name: "insert of a new object",
			ctx:  plain,
			next: func(id strfmt.UUID) *storobj.Object { return discardObject(id, "a", vec, discardBaseTime) },
			want: false,
		},
		{
			name:          "newer timestamp with identical content",
			ctx:           plain,
			stored:        discardObject("", "a", vec, discardBaseTime),
			prevFromStore: true,
			next:          func(id strfmt.UUID) *storobj.Object { return discardObject(id, "a", vec, discardBaseTime+1) },
			want:          false,
		},
		{
			name:          "identical content and timestamp",
			ctx:           plain,
			stored:        discardObject("", "a", vec, discardBaseTime),
			prevFromStore: true,
			next:          func(id strfmt.UUID) *storobj.Object { return discardObject(id, "a", vec, discardBaseTime) },
			want:          true,
		},
		{
			name:          "identical content and older timestamp",
			ctx:           plain,
			stored:        discardObject("", "a", vec, discardBaseTime),
			prevFromStore: true,
			next:          func(id strfmt.UUID) *storobj.Object { return discardObject(id, "a", vec, discardBaseTime-1) },
			want:          true,
		},
		{
			name:          "different properties and same timestamp",
			ctx:           plain,
			stored:        discardObject("", "a", vec, discardBaseTime),
			prevFromStore: true,
			next:          func(id strfmt.UUID) *storobj.Object { return discardObject(id, "b", vec, discardBaseTime) },
			want:          false,
		},
		{
			name:          "different vector and same timestamp",
			ctx:           plain,
			stored:        discardObject("", "a", vec, discardBaseTime),
			prevFromStore: true,
			next:          func(id strfmt.UUID) *storobj.Object { return discardObject(id, "a", otherVec, discardBaseTime) },
			want:          false,
		},
		{
			name:          "different content and older timestamp outside changelog replay",
			ctx:           plain,
			stored:        discardObject("", "a", vec, discardBaseTime),
			prevFromStore: true,
			next:          func(id strfmt.UUID) *storobj.Object { return discardObject(id, "b", vec, discardBaseTime-1) },
			want:          false,
		},
		{
			name:          "changelog replay with a newer stored object",
			ctx:           replay,
			stored:        discardObject("", "a", vec, discardBaseTime),
			prevFromStore: true,
			next:          func(id strfmt.UUID) *storobj.Object { return discardObject(id, "b", otherVec, discardBaseTime-1) },
			want:          true,
		},
		{
			name:          "changelog replay with a newer incoming object",
			ctx:           replay,
			stored:        discardObject("", "a", vec, discardBaseTime),
			prevFromStore: true,
			next:          func(id strfmt.UUID) *storobj.Object { return discardObject(id, "b", otherVec, discardBaseTime+1) },
			want:          false,
		},
		{
			name:          "changelog replay with an equally old stored object and different content",
			ctx:           replay,
			stored:        discardObject("", "a", vec, discardBaseTime),
			prevFromStore: true,
			next:          func(id strfmt.UUID) *storobj.Object { return discardObject(id, "b", vec, discardBaseTime) },
			want:          false,
		},
		{
			name:      "changelog replay with a tombstone newer than the incoming object",
			ctx:       replay,
			stored:    discardObject("", "a", vec, discardBaseTime),
			deletedAt: discardBaseTime + 1000,
			next:      func(id strfmt.UUID) *storobj.Object { return discardObject(id, "b", vec, discardBaseTime+500) },
			want:      true,
		},
		{
			name:      "changelog replay with a tombstone older than the incoming object",
			ctx:       replay,
			stored:    discardObject("", "a", vec, discardBaseTime),
			deletedAt: discardBaseTime + 1000,
			next:      func(id strfmt.UUID) *storobj.Object { return discardObject(id, "b", vec, discardBaseTime+1500) },
			want:      false,
		},
		{
			name:      "tombstone newer than the incoming object outside changelog replay",
			ctx:       plain,
			stored:    discardObject("", "a", vec, discardBaseTime),
			deletedAt: discardBaseTime + 1000,
			next:      func(id strfmt.UUID) *storobj.Object { return discardObject(id, "b", vec, discardBaseTime+500) },
			want:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			s, _ := newSchemaRaceShard(t, ctx)
			bucket := s.store.Bucket(helpers.ObjectsBucketLSM)

			id := strfmt.UUID(uuid.NewString())
			idBytes, err := uuid.MustParse(string(id)).MarshalBinary()
			require.NoError(t, err)

			var prev *storobj.Object
			if tt.stored != nil {
				tt.stored.Object.ID = id
				require.NoError(t, s.PutObject(ctx, tt.stored))
				if tt.prevFromStore {
					prev, err = fetchObject(bucket, idBytes)
					require.NoError(t, err)
					require.NotNil(t, prev)
				}
				if tt.deletedAt != 0 {
					require.NoError(t, s.DeleteObject(ctx, id, time.UnixMilli(tt.deletedAt)))
				}
			}

			assert.Equal(t, tt.want, s.writeLikelyDiscarded(tt.ctx, bucket, idBytes, prev, tt.next(id)))
		})
	}
}

func TestShardWriteDiscardedPutLeavesIndexesUntouched(t *testing.T) {
	vec := []float32{1, 0, 0, 0}
	replay := withChangeLogReplay(context.Background())

	tests := []struct {
		name string
		ctx  context.Context
		next func(id strfmt.UUID) *storobj.Object
	}{
		{
			name: "identical content and timestamp",
			ctx:  context.Background(),
			next: func(id strfmt.UUID) *storobj.Object { return discardObject(id, "a", vec, discardBaseTime) },
		},
		{
			name: "changelog replay of an older version",
			ctx:  replay,
			next: func(id strfmt.UUID) *storobj.Object {
				return discardObject(id, "b", []float32{0, 1, 0, 0}, discardBaseTime-1)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			s, _ := newSchemaRaceShard(t, ctx)

			id := strfmt.UUID(uuid.NewString())
			idBytes, err := uuid.MustParse(string(id)).MarshalBinary()
			require.NoError(t, err)

			require.NoError(t, s.PutObject(ctx, discardObject(id, "a", vec, discardBaseTime)))

			objects := s.store.Bucket(helpers.ObjectsBucketLSM)
			rowBefore, err := objects.Get(idBytes)
			require.NoError(t, err)
			filterableBefore := docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLSM("text"))
			lengthBefore := docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLengthLSM("text"))
			dimsBefore, err := s.Dimensions(ctx, "")
			require.NoError(t, err)
			require.NotZero(t, dimsBefore)

			status, err := s.putObjectLSM(tt.ctx, tt.next(id), idBytes)
			require.NoError(t, err)
			assert.True(t, status.skipUpsert)

			rowAfter, err := objects.Get(idBytes)
			require.NoError(t, err)
			assert.Equal(t, rowBefore, rowAfter)
			assert.Equal(t, filterableBefore, docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLSM("text")))
			assert.Equal(t, lengthBefore, docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLengthLSM("text")))
			dimsAfter, err := s.Dimensions(ctx, "")
			require.NoError(t, err)
			assert.Equal(t, dimsBefore, dimsAfter)
		})
	}
}
