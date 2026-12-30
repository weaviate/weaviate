//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \/\ / / _ \/ _` \\ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V  V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_|\_/\_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io

//go:build integrationTest

package db

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/vectorindex/common"
	"github.com/weaviate/weaviate/entities/vectorindex/flat"
)

func TestObjectVectorSearchValidatesQueryDimensionsWithEmptyAllowList(t *testing.T) {
	ctx := context.Background()
	const className = "VectorSearchDimensionFilter"
	class := &models.Class{
		Class: className,
		Properties: []*models.Property{{
			Name:     "doc_id",
			DataType: schema.DataTypeInt.PropString(),
		}},
	}
	shard, index := testShardWithSettings(t, ctx, class,
		flat.UserConfig{Distance: common.DefaultDistanceMetric}, false, false)
	t.Cleanup(func() { require.NoError(t, index.drop()) })
	s := concreteShard(t, shard)

	obj := testObject(className)
	obj.Vector = []float32{1, 0, 0}
	obj.Object.Properties = map[string]interface{}{"doc_id": int64(1)}
	require.NoError(t, shard.PutObject(ctx, obj))

	filter := &filters.LocalFilter{Root: &filters.Clause{
		Operator: filters.OperatorEqual,
		On: &filters.Path{
			Class:    schema.ClassName(className),
			Property: schema.PropertyName("doc_id"),
		},
		Value: &filters.Value{Value: 999, Type: schema.DataTypeInt},
	}}
	allowList, err := s.buildAllowList(ctx, filter, additional.Properties{})
	require.NoError(t, err)
	require.NotNil(t, allowList)
	t.Cleanup(func() { allowList.Close() })
	require.Zero(t, allowList.Len())

	t.Run("wrong dimensions are rejected when the filter matches nothing", func(t *testing.T) {
		_, _, err := shard.ObjectVectorSearch(ctx, []models.Vector{[]float32{1, 0}}, []string{""},
			0, 10, filter, nil, nil, additional.Properties{}, nil, nil, nil)
		require.Error(t, err)
		require.ErrorContains(t, err, "wrong size")
	})

	t.Run("valid dimensions still return no results when the filter matches nothing", func(t *testing.T) {
		objects, _, err := shard.ObjectVectorSearch(ctx, []models.Vector{[]float32{1, 0, 0}}, []string{""},
			0, 10, filter, nil, nil, additional.Properties{}, nil, nil, nil)
		require.NoError(t, err)
		require.Empty(t, objects)
	})
}
