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

package inverted

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
)

func newDedupTestSearcher(class *models.Class) *Searcher {
	logger, _ := test.NewNullLogger()
	return &Searcher{
		logger: logger,
		getClass: func(name string) *models.Class {
			if name == class.Class {
				return class
			}
			return nil
		},
	}
}

func makeIntEqualClause(className, prop string, val int) filters.Clause {
	return filters.Clause{
		Operator: filters.OperatorEqual,
		On: &filters.Path{
			Class:    schema.ClassName(className),
			Property: schema.PropertyName(prop),
		},
		Value: &filters.Value{
			Value: val,
			Type:  schema.DataTypeInt,
		},
	}
}

func mustExtractSingleValue(t *testing.T, s *Searcher, className, prop string, val int) []byte {
	t.Helper()
	c := makeIntEqualClause(className, prop, val)
	pv, err := s.extractPropValuePair(context.Background(), &c, schema.ClassName(className))
	require.NoError(t, err)
	return pv.value
}

func TestExtractPropValuePair_DeduplicatesRepeatedAndOrOperands(t *testing.T) {
	vTrue := true
	class := &models.Class{
		Class: "EfaTest",
		Properties: []*models.Property{
			{
				Name:            "category5",
				DataType:        schema.DataTypeInt.PropString(),
				IndexFilterable: &vTrue,
			},
			{
				Name:            "tenant",
				DataType:        schema.DataTypeInt.PropString(),
				IndexFilterable: &vTrue,
			},
		},
	}
	s := newDedupTestSearcher(class)
	ctx := context.Background()

	valCat1 := mustExtractSingleValue(t, s, "EfaTest", "category5", 1)
	valCat2 := mustExtractSingleValue(t, s, "EfaTest", "category5", 2)
	valTenant7 := mustExtractSingleValue(t, s, "EfaTest", "tenant", 7)

	t.Run("AND with 128 identical OR groups collapses to 1 child", func(t *testing.T) {
		orGroup := filters.Clause{
			Operator: filters.OperatorOr,
			Operands: []filters.Clause{
				makeIntEqualClause("EfaTest", "category5", 1),
				makeIntEqualClause("EfaTest", "category5", 2),
			},
		}
		operands := make([]filters.Clause, 128)
		for i := range operands {
			operands[i] = orGroup
		}
		root := &filters.Clause{
			Operator: filters.OperatorAnd,
			Operands: operands,
		}

		pv, err := s.extractPropValuePair(ctx, root, "EfaTest")
		require.NoError(t, err)
		require.Equal(t, filters.OperatorAnd, pv.operator)
		require.Len(t, pv.children, 1)
		require.Equal(t, filters.OperatorOr, pv.children[0].operator)
		require.Len(t, pv.children[0].children, 2)
		assert.Equal(t, "category5", pv.children[0].children[0].prop)
		assert.Equal(t, valCat1, pv.children[0].children[0].value)
		assert.Equal(t, "category5", pv.children[0].children[1].prop)
		assert.Equal(t, valCat2, pv.children[0].children[1].value)
	})

	t.Run("OR deduplicates repeated siblings while preserving first-seen order", func(t *testing.T) {
		c1 := makeIntEqualClause("EfaTest", "category5", 1)
		c2 := makeIntEqualClause("EfaTest", "category5", 2)
		c3 := makeIntEqualClause("EfaTest", "tenant", 7)
		root := &filters.Clause{
			Operator: filters.OperatorOr,
			Operands: []filters.Clause{c1, c2, c1, c3, c2, c1},
		}

		pv, err := s.extractPropValuePair(ctx, root, "EfaTest")
		require.NoError(t, err)
		require.Equal(t, filters.OperatorOr, pv.operator)
		require.Len(t, pv.children, 3)
		assert.Equal(t, "category5", pv.children[0].prop)
		assert.Equal(t, valCat1, pv.children[0].value)
		assert.Equal(t, "category5", pv.children[1].prop)
		assert.Equal(t, valCat2, pv.children[1].value)
		assert.Equal(t, "tenant", pv.children[2].prop)
		assert.Equal(t, valTenant7, pv.children[2].value)
	})

	t.Run("nested AND and OR deduplicate recursively", func(t *testing.T) {
		c1 := makeIntEqualClause("EfaTest", "category5", 1)
		c2 := makeIntEqualClause("EfaTest", "category5", 2)
		inner := filters.Clause{
			Operator: filters.OperatorOr,
			Operands: []filters.Clause{c1, c1, c2, c2},
		}
		root := &filters.Clause{
			Operator: filters.OperatorAnd,
			Operands: []filters.Clause{inner, inner},
		}

		pv, err := s.extractPropValuePair(ctx, root, "EfaTest")
		require.NoError(t, err)
		require.Len(t, pv.children, 1)
		require.Equal(t, filters.OperatorOr, pv.children[0].operator)
		require.Len(t, pv.children[0].children, 2)
		assert.Equal(t, valCat1, pv.children[0].children[0].value)
		assert.Equal(t, valCat2, pv.children[0].children[1].value)
	})

	t.Run("NOT with duplicate operands is not deduplicated", func(t *testing.T) {
		c1 := makeIntEqualClause("EfaTest", "category5", 1)
		root := &filters.Clause{
			Operator: filters.OperatorNot,
			Operands: []filters.Clause{c1, c1},
		}

		pv, err := s.extractPropValuePair(ctx, root, "EfaTest")
		require.NoError(t, err)
		require.Equal(t, filters.OperatorNot, pv.operator)
		require.Len(t, pv.children, 2)
		assert.Equal(t, valCat1, pv.children[0].value)
		assert.Equal(t, valCat1, pv.children[1].value)
	})

	t.Run("duplicate NOT siblings inside AND collapse while NOT operands remain intact", func(t *testing.T) {
		c1 := makeIntEqualClause("EfaTest", "category5", 1)
		notClause := filters.Clause{
			Operator: filters.OperatorNot,
			Operands: []filters.Clause{c1, c1},
		}
		root := &filters.Clause{
			Operator: filters.OperatorAnd,
			Operands: []filters.Clause{notClause, notClause},
		}

		pv, err := s.extractPropValuePair(ctx, root, "EfaTest")
		require.NoError(t, err)
		require.Equal(t, filters.OperatorAnd, pv.operator)
		require.Len(t, pv.children, 1)
		require.Equal(t, filters.OperatorNot, pv.children[0].operator)
		require.Len(t, pv.children[0].children, 2)
	})

	t.Run("distinct operands in different order inside OR are not conflated", func(t *testing.T) {
		c1 := makeIntEqualClause("EfaTest", "category5", 1)
		c2 := makeIntEqualClause("EfaTest", "category5", 2)
		root := &filters.Clause{
			Operator: filters.OperatorAnd,
			Operands: []filters.Clause{
				{Operator: filters.OperatorOr, Operands: []filters.Clause{c1, c2}},
				{Operator: filters.OperatorOr, Operands: []filters.Clause{c2, c1}},
			},
		}

		pv, err := s.extractPropValuePair(ctx, root, "EfaTest")
		require.NoError(t, err)
		require.Len(t, pv.children, 2)
		assert.Equal(t, valCat1, pv.children[0].children[0].value)
		assert.Equal(t, valCat2, pv.children[0].children[1].value)
		assert.Equal(t, valCat2, pv.children[1].children[0].value)
		assert.Equal(t, valCat1, pv.children[1].children[1].value)
	})
}

func TestDeduplicateClauses_EdgeCases(t *testing.T) {
	lat1 := float32(52.5)
	lon1 := float32(13.4)
	lat1Copy := float32(52.5)
	lon1Copy := float32(13.4)
	lat2 := float32(48.8)

	utcTime := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	plusTwo := utcTime.In(time.FixedZone("UTC+2", 2*3600))
	laterTime := utcTime.Add(time.Second)

	negZero64 := math.Copysign(0, -1)
	negZero32 := float32(math.Copysign(0, -1))
	nan32 := float32(math.NaN())

	tests := []struct {
		name        string
		operands    []filters.Clause
		wantIndices []int
	}{
		{
			name:        "nil slice",
			operands:    nil,
			wantIndices: []int{},
		},
		{
			name:        "empty slice",
			operands:    []filters.Clause{},
			wantIndices: []int{},
		},
		{
			name:        "single operand",
			operands:    []filters.Clause{makeIntEqualClause("C", "a", 1)},
			wantIndices: []int{0},
		},
		{
			name: "two distinct operands",
			operands: []filters.Clause{
				makeIntEqualClause("C", "a", 1),
				makeIntEqualClause("C", "a", 2),
			},
			wantIndices: []int{0, 1},
		},
		{
			name: "two identical operands",
			operands: []filters.Clause{
				makeIntEqualClause("C", "a", 1),
				makeIntEqualClause("C", "a", 1),
			},
			wantIndices: []int{0},
		},
		{
			name: "different operators on same path and value are not conflated",
			operands: []filters.Clause{
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: 1, Type: schema.DataTypeInt}},
				{Operator: filters.OperatorNotEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: 1, Type: schema.DataTypeInt}},
			},
			wantIndices: []int{0, 1},
		},
		{
			name: "different value types int vs int64 vs int32 vs float64 vs float32 vs string are not conflated",
			operands: []filters.Clause{
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: int(1), Type: schema.DataTypeInt}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: int64(1), Type: schema.DataTypeInt}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: int32(1), Type: schema.DataTypeInt}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: float64(1), Type: schema.DataTypeNumber}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: float32(1), Type: schema.DataTypeNumber}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: "1", Type: schema.DataTypeText}},
			},
			wantIndices: []int{0, 1, 2, 3, 4, 5},
		},
		{
			name: "same raw value with different Value.Type is not conflated",
			operands: []filters.Clause{
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: int(1), Type: schema.DataTypeInt}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: int(1), Type: schema.DataTypeNumber}},
			},
			wantIndices: []int{0, 1},
		},
		{
			name: "hash path deduplicates identical int64, int32, string, and bool values",
			operands: []filters.Clause{
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "i64"}, Value: &filters.Value{Value: int64(42), Type: schema.DataTypeInt}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "i64"}, Value: &filters.Value{Value: int64(42), Type: schema.DataTypeInt}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "i32"}, Value: &filters.Value{Value: int32(7), Type: schema.DataTypeInt}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "i32"}, Value: &filters.Value{Value: int32(7), Type: schema.DataTypeInt}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "s"}, Value: &filters.Value{Value: "abc", Type: schema.DataTypeText}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "s"}, Value: &filters.Value{Value: "abc", Type: schema.DataTypeText}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "b"}, Value: &filters.Value{Value: true, Type: schema.DataTypeBoolean}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "b"}, Value: &filters.Value{Value: true, Type: schema.DataTypeBoolean}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "b"}, Value: &filters.Value{Value: false, Type: schema.DataTypeBoolean}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "b"}, Value: &filters.Value{Value: false, Type: schema.DataTypeBoolean}},
			},
			wantIndices: []int{0, 2, 4, 6, 8},
		},
		{
			name: "nil Value vs non-nil Value and nil raw value vs non-nil raw value",
			operands: []filters.Clause{
				{Operator: filters.OperatorIsNull, On: &filters.Path{Class: "C", Property: "p"}, Value: nil},
				{Operator: filters.OperatorIsNull, On: &filters.Path{Class: "C", Property: "p"}, Value: nil},
				{Operator: filters.OperatorIsNull, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: nil, Type: schema.DataTypeBoolean}},
				{Operator: filters.OperatorIsNull, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: nil, Type: schema.DataTypeBoolean}},
				{Operator: filters.OperatorIsNull, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: true, Type: schema.DataTypeBoolean}},
			},
			wantIndices: []int{0, 2, 4},
		},
		{
			name: "different reference child paths are not conflated",
			operands: []filters.Clause{
				{
					Operator: filters.OperatorEqual,
					On: &filters.Path{
						Class:    "C",
						Property: "ref",
						Child:    &filters.Path{Class: "TargetA", Property: "name"},
					},
					Value: &filters.Value{Value: "x", Type: schema.DataTypeText},
				},
				{
					Operator: filters.OperatorEqual,
					On: &filters.Path{
						Class:    "C",
						Property: "ref",
						Child:    &filters.Path{Class: "TargetB", Property: "name"},
					},
					Value: &filters.Value{Value: "x", Type: schema.DataTypeText},
				},
			},
			wantIndices: []int{0, 1},
		},
		{
			name: "identical reference child paths are deduplicated",
			operands: []filters.Clause{
				{
					Operator: filters.OperatorEqual,
					On: &filters.Path{
						Class:    "C",
						Property: "ref",
						Child:    &filters.Path{Class: "TargetA", Property: "name"},
					},
					Value: &filters.Value{Value: "x", Type: schema.DataTypeText},
				},
				{
					Operator: filters.OperatorEqual,
					On: &filters.Path{
						Class:    "C",
						Property: "ref",
						Child:    &filters.Path{Class: "TargetA", Property: "name"},
					},
					Value: &filters.Value{Value: "x", Type: schema.DataTypeText},
				},
			},
			wantIndices: []int{0},
		},
		{
			name: "NaN float64 and float32 values are never conflated on hash path",
			operands: []filters.Clause{
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "n"}, Value: &filters.Value{Value: math.NaN(), Type: schema.DataTypeNumber}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "n"}, Value: &filters.Value{Value: math.NaN(), Type: schema.DataTypeNumber}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "n"}, Value: &filters.Value{Value: nan32, Type: schema.DataTypeNumber}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "n"}, Value: &filters.Value{Value: nan32, Type: schema.DataTypeNumber}},
				makeIntEqualClause("C", "pad", 1),
				makeIntEqualClause("C", "pad", 2),
				makeIntEqualClause("C", "pad", 3),
				makeIntEqualClause("C", "pad", 4),
				makeIntEqualClause("C", "pad", 5),
			},
			wantIndices: []int{0, 1, 2, 3, 4, 5, 6, 7, 8},
		},
		{
			name: "positive and negative zero float64 and float32 are deduplicated via hash path",
			operands: []filters.Clause{
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "n"}, Value: &filters.Value{Value: float64(0.0), Type: schema.DataTypeNumber}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "n"}, Value: &filters.Value{Value: negZero64, Type: schema.DataTypeNumber}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "n"}, Value: &filters.Value{Value: float32(0.0), Type: schema.DataTypeNumber}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "n"}, Value: &filters.Value{Value: negZero32, Type: schema.DataTypeNumber}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "n"}, Value: &filters.Value{Value: float64(1.0), Type: schema.DataTypeNumber}},
				makeIntEqualClause("C", "pad", 1),
				makeIntEqualClause("C", "pad", 2),
				makeIntEqualClause("C", "pad", 3),
				makeIntEqualClause("C", "pad", 4),
			},
			wantIndices: []int{0, 2, 4, 5, 6, 7, 8},
		},
		{
			name: "equal time.Time instants in different zones are deduplicated on hash path",
			operands: []filters.Clause{
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "d"}, Value: &filters.Value{Value: utcTime, Type: schema.DataTypeDate}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "d"}, Value: &filters.Value{Value: plusTwo, Type: schema.DataTypeDate}},
				{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "d"}, Value: &filters.Value{Value: laterTime, Type: schema.DataTypeDate}},
				makeIntEqualClause("C", "pad", 1),
				makeIntEqualClause("C", "pad", 2),
				makeIntEqualClause("C", "pad", 3),
				makeIntEqualClause("C", "pad", 4),
				makeIntEqualClause("C", "pad", 5),
				makeIntEqualClause("C", "pad", 6),
			},
			wantIndices: []int{0, 2, 3, 4, 5, 6, 7, 8},
		},
		{
			name: "GeoRange equal coordinates and nil coordinates on hash path",
			operands: []filters.Clause{
				{
					Operator: filters.OperatorWithinGeoRange,
					On:       &filters.Path{Class: "C", Property: "g"},
					Value: &filters.Value{
						Value: filters.GeoRange{GeoCoordinates: &models.GeoCoordinates{Latitude: &lat1, Longitude: &lon1}, Distance: 100},
						Type:  schema.DataTypeGeoCoordinates,
					},
				},
				{
					Operator: filters.OperatorWithinGeoRange,
					On:       &filters.Path{Class: "C", Property: "g"},
					Value: &filters.Value{
						Value: filters.GeoRange{GeoCoordinates: &models.GeoCoordinates{Latitude: &lat1Copy, Longitude: &lon1Copy}, Distance: 100},
						Type:  schema.DataTypeGeoCoordinates,
					},
				},
				{
					Operator: filters.OperatorWithinGeoRange,
					On:       &filters.Path{Class: "C", Property: "g"},
					Value: &filters.Value{
						Value: filters.GeoRange{GeoCoordinates: &models.GeoCoordinates{Latitude: &lat2, Longitude: &lon1}, Distance: 100},
						Type:  schema.DataTypeGeoCoordinates,
					},
				},
				{
					Operator: filters.OperatorWithinGeoRange,
					On:       &filters.Path{Class: "C", Property: "g"},
					Value: &filters.Value{
						Value: filters.GeoRange{GeoCoordinates: nil, Distance: 100},
						Type:  schema.DataTypeGeoCoordinates,
					},
				},
				{
					Operator: filters.OperatorWithinGeoRange,
					On:       &filters.Path{Class: "C", Property: "g"},
					Value: &filters.Value{
						Value: filters.GeoRange{GeoCoordinates: &models.GeoCoordinates{Latitude: nil, Longitude: &lon1}, Distance: 100},
						Type:  schema.DataTypeGeoCoordinates,
					},
				},
				makeIntEqualClause("C", "pad", 1),
				makeIntEqualClause("C", "pad", 2),
				makeIntEqualClause("C", "pad", 3),
				makeIntEqualClause("C", "pad", 4),
			},
			wantIndices: []int{0, 2, 3, 4, 5, 6, 7, 8},
		},
		{
			name: "slice values string, int, float64, bool, and any distinguish nil, empty, and order on hash path",
			operands: []filters.Clause{
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "s"}, Value: &filters.Value{Value: []string(nil), Type: schema.DataTypeText}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "s"}, Value: &filters.Value{Value: []string(nil), Type: schema.DataTypeText}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "s"}, Value: &filters.Value{Value: []string{}, Type: schema.DataTypeText}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "s"}, Value: &filters.Value{Value: []string{"a", "b"}, Type: schema.DataTypeText}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "s"}, Value: &filters.Value{Value: []string{"a", "b"}, Type: schema.DataTypeText}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "s"}, Value: &filters.Value{Value: []string{"b", "a"}, Type: schema.DataTypeText}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "i"}, Value: &filters.Value{Value: []int(nil), Type: schema.DataTypeInt}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "i"}, Value: &filters.Value{Value: []int{1, 2}, Type: schema.DataTypeInt}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "i"}, Value: &filters.Value{Value: []int{1, 2}, Type: schema.DataTypeInt}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "f"}, Value: &filters.Value{Value: []float64(nil), Type: schema.DataTypeNumber}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "f"}, Value: &filters.Value{Value: []float64{0.0, 1.5}, Type: schema.DataTypeNumber}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "f"}, Value: &filters.Value{Value: []float64{negZero64, 1.5}, Type: schema.DataTypeNumber}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "b"}, Value: &filters.Value{Value: []bool(nil), Type: schema.DataTypeBoolean}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "b"}, Value: &filters.Value{Value: []bool{true, false}, Type: schema.DataTypeBoolean}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "b"}, Value: &filters.Value{Value: []bool{true, false}, Type: schema.DataTypeBoolean}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "a"}, Value: &filters.Value{Value: []any(nil), Type: schema.DataTypeText}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "a"}, Value: &filters.Value{Value: []any{"x", 1}, Type: schema.DataTypeText}},
				{Operator: filters.ContainsAny, On: &filters.Path{Class: "C", Property: "a"}, Value: &filters.Value{Value: []any{"x", 1}, Type: schema.DataTypeText}},
			},
			wantIndices: []int{0, 2, 3, 5, 6, 7, 9, 10, 12, 13, 15, 16},
		},
		{
			name: "nil vs non-nil empty Operands are not conflated",
			operands: []filters.Clause{
				{Operator: filters.OperatorAnd, Operands: nil},
				{Operator: filters.OperatorAnd, Operands: []filters.Clause{}},
			},
			wantIndices: []int{0, 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := deduplicateClauses(tt.operands)
			require.Len(t, got, len(tt.wantIndices))
			for i, wantIdx := range tt.wantIndices {
				want := tt.operands[wantIdx]
				if want.Value != nil {
					if f, ok := want.Value.Value.(float64); ok && math.IsNaN(f) {
						gotF, ok := got[i].Value.Value.(float64)
						require.True(t, ok)
						assert.True(t, math.IsNaN(gotF))
						continue
					}
					if f, ok := want.Value.Value.(float32); ok && math.IsNaN(float64(f)) {
						gotF, ok := got[i].Value.Value.(float32)
						require.True(t, ok)
						assert.True(t, math.IsNaN(float64(gotF)))
						continue
					}
				}
				assert.Equal(t, want, got[i])
			}
		})
	}
}

func TestDeduplicateClauses_HelperDirectCases(t *testing.T) {
	c := makeIntEqualClause("C", "a", 1)

	assert.True(t, clausesEqual(&c, &c))
	assert.True(t, clausesEqual(nil, nil))
	assert.False(t, clausesEqual(&c, nil))
	assert.False(t, clausesEqual(nil, &c))

	assert.Equal(t, fnvMixByte(fnvOffset64, 0), hashClause(nil))
	assert.NotEqual(t, hashClause(nil), hashClause(&c))
	assert.Equal(t, hashClause(&filters.Clause{Operator: filters.OperatorAnd, Operands: nil}), hashClause(&filters.Clause{Operator: filters.OperatorAnd, Operands: nil}))
	assert.NotEqual(t, hashClause(&filters.Clause{Operator: filters.OperatorAnd, Operands: nil}), hashClause(&filters.Clause{Operator: filters.OperatorAnd, Operands: []filters.Clause{}}))

	assert.False(t, filterValuesEqual(&filters.Value{Value: 1, Type: schema.DataTypeInt}, nil))
	assert.False(t, filterValuesEqual(nil, &filters.Value{Value: 1, Type: schema.DataTypeInt}))
	assert.False(t, rawValuesEqual(nil, 1))
	assert.False(t, rawValuesEqual(1, nil))
	assert.True(t, rawValuesEqual(nil, nil))
	assert.NotEqual(t, hashRawValue(fnvOffset64, nil), hashRawValue(fnvOffset64, 0))

	t.Run("positive zero is kept over negative zero in first-seen order", func(t *testing.T) {
		in := []filters.Clause{
			{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "n"}, Value: &filters.Value{Value: float64(0.0), Type: schema.DataTypeNumber}},
			{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "n"}, Value: &filters.Value{Value: math.Copysign(0, -1), Type: schema.DataTypeNumber}},
		}
		out := deduplicateClauses(in)
		require.Len(t, out, 1)
		assert.False(t, math.Signbit(out[0].Value.Value.(float64)))
	})

	t.Run("unexported containsKeys cache differences do not prevent deduplication", func(t *testing.T) {
		c1 := filters.Clause{
			Operator: filters.ContainsAny,
			On:       &filters.Path{Class: "C", Property: "tags"},
			Value:    &filters.Value{Value: []string{"a", "b"}, Type: schema.DataTypeText},
		}
		c2 := filters.Clause{
			Operator: filters.ContainsAny,
			On:       &filters.Path{Class: "C", Property: "tags"},
			Value:    &filters.Value{Value: []string{"a", "b"}, Type: schema.DataTypeText},
		}
		(&filters.LocalFilter{Root: &c1}).ShareContainsHashes()
		require.True(t, c1.Value.ContainsHashesShared())
		require.False(t, c2.Value.ContainsHashesShared())

		out := deduplicateClauses([]filters.Clause{c1, c2})
		require.Len(t, out, 1)
		assert.True(t, out[0].Value.ContainsHashesShared())
	})

	t.Run("hash collision fallback preserves distinct clauses and deduplicates colliding copies", func(t *testing.T) {
		type customVal struct{ id int }
		a := filters.Clause{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: customVal{id: 1}, Type: schema.DataTypeText}}
		b := filters.Clause{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: customVal{id: 2}, Type: schema.DataTypeText}}
		d := filters.Clause{Operator: filters.OperatorEqual, On: &filters.Path{Class: "C", Property: "p"}, Value: &filters.Value{Value: customVal{id: 3}, Type: schema.DataTypeText}}
		require.Equal(t, hashClause(&a), hashClause(&b))
		require.Equal(t, hashClause(&a), hashClause(&d))

		in := []filters.Clause{
			a, b, d, b, a, d,
			makeIntEqualClause("C", "pad", 1),
			makeIntEqualClause("C", "pad", 2),
			makeIntEqualClause("C", "pad", 3),
		}
		out := deduplicateClauses(in)
		require.Len(t, out, 6)
		assert.Equal(t, customVal{id: 1}, out[0].Value.Value)
		assert.Equal(t, customVal{id: 2}, out[1].Value.Value)
		assert.Equal(t, customVal{id: 3}, out[2].Value.Value)
	})

	t.Run("no duplicates returns original backing slice without copy on linear and hash paths", func(t *testing.T) {
		inSmall := []filters.Clause{
			makeIntEqualClause("C", "a", 1),
			makeIntEqualClause("C", "a", 2),
			makeIntEqualClause("C", "a", 3),
		}
		outSmall := deduplicateClauses(inSmall)
		require.Len(t, outSmall, 3)
		assert.Same(t, &inSmall[0], &outSmall[0])

		inLarge := make([]filters.Clause, 10)
		for i := range inLarge {
			inLarge[i] = makeIntEqualClause("C", "a", i)
		}
		outLarge := deduplicateClauses(inLarge)
		require.Len(t, outLarge, 10)
		assert.Same(t, &inLarge[0], &outLarge[0])
	})

	t.Run("caller input slice is never mutated when duplicates are removed", func(t *testing.T) {
		inPair := []filters.Clause{
			makeIntEqualClause("C", "a", 1),
			makeIntEqualClause("C", "a", 1),
		}
		outPair := deduplicateClauses(inPair)
		require.Len(t, outPair, 1)
		assert.Equal(t, 1, cap(outPair))

		inSmall := []filters.Clause{
			makeIntEqualClause("C", "a", 1),
			makeIntEqualClause("C", "a", 1),
			makeIntEqualClause("C", "a", 2),
			makeIntEqualClause("C", "a", 1),
		}
		origSmall := slices.Clone(inSmall)
		outSmall := deduplicateClauses(inSmall)
		require.Len(t, outSmall, 2)
		assert.Equal(t, origSmall, inSmall)
		assert.NotSame(t, &inSmall[0], &outSmall[0])

		inLarge := make([]filters.Clause, 10)
		for i := range inLarge {
			inLarge[i] = makeIntEqualClause("C", "a", i%3)
		}
		origLarge := slices.Clone(inLarge)
		outLarge := deduplicateClauses(inLarge)
		require.Len(t, outLarge, 3)
		assert.Equal(t, origLarge, inLarge)
		assert.NotSame(t, &inLarge[0], &outLarge[0])
	})
}

func BenchmarkExtractPropValuePair_RepeatedAND128(b *testing.B) {
	vTrue := true
	class := &models.Class{
		Class: "EfaTest",
		Properties: []*models.Property{
			{
				Name:            "category5",
				DataType:        schema.DataTypeInt.PropString(),
				IndexFilterable: &vTrue,
			},
		},
	}
	s := newDedupTestSearcher(class)
	ctx := context.Background()

	orGroup := filters.Clause{
		Operator: filters.OperatorOr,
		Operands: []filters.Clause{
			makeIntEqualClause("EfaTest", "category5", 1),
			makeIntEqualClause("EfaTest", "category5", 2),
		},
	}
	operands := make([]filters.Clause, 128)
	for i := range operands {
		operands[i] = orGroup
	}
	root := &filters.Clause{
		Operator: filters.OperatorAnd,
		Operands: operands,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		pv, err := s.extractPropValuePair(ctx, root, "EfaTest")
		if err != nil {
			b.Fatal(err)
		}
		if len(pv.children) != 1 {
			b.Fatalf("expected 1 child, got %d", len(pv.children))
		}
	}
}
