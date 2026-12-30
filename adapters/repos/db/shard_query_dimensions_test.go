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

package db

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// TestShard_QueryVectorDimensionsBeforeFilteredSearch covers the case where a
// where filter matches no objects. The index only compares vector lengths
// while it compares candidates, so before the query vector was validated up
// front such a search returned an empty result instead of reporting that the
// query vector has the wrong number of dimensions.
func TestShard_QueryVectorDimensionsBeforeFilteredSearch(t *testing.T) {
	ctx := testCtx()

	class := &models.Class{
		Class: "QueryDimensions",
		Properties: []*models.Property{
			{Name: "num", DataType: schema.DataTypeInt.PropString()},
		},
	}

	shd, idx := testShardWithSettings(t, ctx, class, hnsw.NewDefaultUserConfig(), false, false)
	defer func() {
		require.Nil(t, idx.drop())
	}()

	r := getRandomSeed()
	const vectorDim = 4
	for _, obj := range createRandomObjects(r, class.Class, 10, vectorDim) {
		require.NoError(t, shd.PutObject(ctx, obj))
	}
	require.Equal(t, 10, int(shd.Counter().Get()))

	// No object has a value for "num", so the filter matches nothing and the
	// vector index never compares a candidate.
	noMatch := &filters.LocalFilter{Root: &filters.Clause{
		Operator: filters.OperatorEqual,
		On: &filters.Path{
			Class:    schema.ClassName(class.Class),
			Property: schema.PropertyName("num"),
		},
		Value: &filters.Value{Value: 999, Type: schema.DataTypeInt},
	}}

	_, _, err := shd.ObjectVectorSearch(ctx,
		[]models.Vector{[]float32{1, 2}}, []string{""}, 0, 10, noMatch,
		nil, nil, additional.Properties{}, nil, nil, nil)
	require.Error(t, err, "a query vector with the wrong length must be rejected even when the filter matches nothing")
	require.ErrorContains(t, err, "vector with length 2")

	// The same filter with a correctly sized query vector returns no results
	// and no error.
	ids, _, err := shd.ObjectVectorSearch(ctx,
		[]models.Vector{make([]float32, vectorDim)}, []string{""}, 0, 10, noMatch,
		nil, nil, additional.Properties{}, nil, nil, nil)
	require.NoError(t, err)
	require.Empty(t, ids)
}
