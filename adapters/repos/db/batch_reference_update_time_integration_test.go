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

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/usecases/objects"
)

const refUpdateTimeProp = "toOther"

func setupRefUpdateTimeRepo(t *testing.T) *DB {
	t.Helper()

	class := batchDeleteTTLClass()
	class.InvertedIndexConfig.IndexTimestamps = true
	class.Properties = append(class.Properties, &models.Property{
		Name: refUpdateTimeProp, DataType: []string{batchDeleteTTLClassName},
	})

	repo := setupTestDBWithShardState(t, t.TempDir(), singleShardState(), nil, class)
	t.Cleanup(func() { require.NoError(t, repo.Shutdown(context.Background())) })
	return repo
}

func putWithUpdateTime(t *testing.T, repo *DB, id strfmt.UUID, updateTime time.Time) {
	t.Helper()
	require.NoError(t, repo.PutObject(context.Background(), &models.Object{
		ID:                 id,
		Class:              batchDeleteTTLClassName,
		LastUpdateTimeUnix: updateTime.UnixMilli(),
		Properties:         map[string]interface{}{"stringProp": "x"},
	}, []float32{1, 2, 3}, nil, nil, nil, 0))
}

func addBatchReference(t *testing.T, repo *DB, from, to strfmt.UUID) {
	t.Helper()
	source, err := crossref.ParseSource("weaviate://localhost/" + batchDeleteTTLClassName + "/" + from.String() + "/" + refUpdateTimeProp)
	require.NoError(t, err)
	target, err := crossref.Parse("weaviate://localhost/" + to.String())
	require.NoError(t, err)

	res, err := repo.AddBatchReferences(context.Background(),
		objects.BatchReferences{{From: source, To: target, OriginalIndex: 0}}, nil, 0)
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.NoError(t, res[0].Err)
}

func searchByUpdateTime(t *testing.T, repo *DB, op filters.Operator, at time.Time) []strfmt.UUID {
	t.Helper()
	res, err := repo.Search(context.Background(), dto.GetParams{
		ClassName:  batchDeleteTTLClassName,
		Pagination: &filters.Pagination{Limit: 10},
		Filters: &filters.LocalFilter{Root: &filters.Clause{
			Operator: op,
			On:       &filters.Path{Class: schema.ClassName(batchDeleteTTLClassName), Property: filters.InternalPropLastUpdateTimeUnix},
			Value:    &filters.Value{Value: at, Type: schema.DataTypeDate},
		}},
	})
	require.NoError(t, err)
	ids := make([]strfmt.UUID, len(res))
	for i, r := range res {
		ids[i] = r.ID
	}
	return ids
}

func TestBatchReferenceMovesObjectInUpdateTimeFilter(t *testing.T) {
	repo := setupRefUpdateTimeRepo(t)
	source, target := batchDeleteObjectID(0), batchDeleteObjectID(1)
	old := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	putWithUpdateTime(t, repo, source, old)
	putWithUpdateTime(t, repo, target, old)

	addBatchReference(t, repo, source, target)

	tests := []struct {
		name string
		op   filters.Operator
		want []strfmt.UUID
	}{
		{"after the old time", filters.OperatorGreaterThan, []strfmt.UUID{source}},
		{"at or before the old time", filters.OperatorLessThanEqual, []strfmt.UUID{target}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.ElementsMatch(t, tt.want, searchByUpdateTime(t, repo, tt.op, old))
		})
	}
}

func TestTTLKeepsObjectThatReceivedBatchReference(t *testing.T) {
	repo := setupRefUpdateTimeRepo(t)
	index, logger := ttlIndex(t, repo)
	untouched, referenced := batchDeleteObjectID(0), batchDeleteObjectID(1)
	old := time.Now().Add(-2 * time.Hour).Truncate(time.Millisecond)
	putWithUpdateTime(t, repo, untouched, old)
	putWithUpdateTime(t, repo, referenced, old)

	addBatchReference(t, repo, referenced, untouched)

	var deleted atomic.Int32
	eg := enterrors.NewErrorGroupWrapper(logger)
	ec := errorcompounder.New()
	index.incomingDeleteObjectsExpired(context.Background(), eg, ec, filters.InternalPropLastUpdateTimeUnix,
		time.Now().Add(-time.Hour), time.Now(), func(n int32) { deleted.Add(n) }, 0)
	eg.Wait()
	require.NoError(t, ec.ToError())

	gone, err := repo.Object(context.Background(), batchDeleteTTLClassName, untouched, nil, additional.Properties{}, nil, "")
	require.NoError(t, err)
	assert.Nil(t, gone, "the untouched object expired")
	kept, err := repo.Object(context.Background(), batchDeleteTTLClassName, referenced, nil, additional.Properties{}, nil, "")
	require.NoError(t, err)
	assert.NotNil(t, kept, "the object that received the batch reference is kept")
	assert.Equal(t, int32(1), deleted.Load())
}
