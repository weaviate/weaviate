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

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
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

func TestShardWriteDiscardedMergeLeavesIndexesUntouched(t *testing.T) {
	tests := []struct {
		name       string
		updateTime int64
	}{
		{name: "unchanged content and timestamp", updateTime: discardBaseTime},
		{name: "unchanged content and an older timestamp", updateTime: discardBaseTime - 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			s, _ := newSchemaRaceShard(t, ctx)

			id := strfmt.UUID(uuid.NewString())
			idBytes, err := uuid.MustParse(string(id)).MarshalBinary()
			require.NoError(t, err)

			require.NoError(t, s.PutObject(ctx, discardObject(id, "a", []float32{1, 0, 0, 0}, discardBaseTime)))

			objectsBucket := s.store.Bucket(helpers.ObjectsBucketLSM)
			rowBefore, err := objectsBucket.Get(idBytes)
			require.NoError(t, err)
			filterableBefore := docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLSM("text"))
			lengthBefore := docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLengthLSM("text"))
			dimsBefore, err := s.Dimensions(ctx, "")
			require.NoError(t, err)
			require.NotZero(t, dimsBefore)

			_, status, err := s.mergeObjectInStorage(ctx, objects.MergeDocument{
				Class:           schemaRaceClass,
				ID:              id,
				PrimitiveSchema: map[string]interface{}{"text": "a"},
				UpdateTime:      tt.updateTime,
			}, idBytes, s.index.getClass())
			require.NoError(t, err)
			assert.True(t, status.skipUpsert)

			rowAfter, err := objectsBucket.Get(idBytes)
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
