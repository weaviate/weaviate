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

package storobj

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weaviate/weaviate/usecases/byteops"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
)

func TestStorageObjectMarshalling(t *testing.T) {
	before := FromObject(
		&models.Object{
			Class:              "MyFavoriteClass",
			CreationTimeUnix:   123456,
			LastUpdateTimeUnix: 56789,
			ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			Additional: models.AdditionalProperties{
				"interpretation": map[string]interface{}{
					"Source": []interface{}{
						map[string]interface{}{
							"concept":    "foo",
							"occurrence": float64(7),
							"weight":     float64(3),
						},
					},
				},
			},
			Properties: map[string]interface{}{
				"name": "MyName",
				"foo":  float64(17),
			},
		},
		[]float32{1, 2, 0.7},
		map[string][]float32{
			"vector1": {1, 2, 3},
			"vector2": {4, 5, 6},
		},
		nil,
	)
	before.DocID = 7

	asBinary, err := before.MarshalBinary()
	require.Nil(t, err)

	after, err := FromBinaryNetwork(asBinary)
	require.Nil(t, err)

	t.Run("compare", func(t *testing.T) {
		assert.Equal(t, before, after)
	})

	t.Run("extract only doc id and compare", func(t *testing.T) {
		id, updateTime, err := DocIDAndTimeFromBinary(asBinary)
		require.Nil(t, err)
		assert.Equal(t, uint64(7), id)
		assert.Equal(t, before.LastUpdateTimeUnix(), updateTime)
	})

	t.Run("extract single text prop", func(t *testing.T) {
		prop, ok, err := ParseAndExtractTextProp(asBinary, "name")
		require.Nil(t, err)
		require.True(t, ok)
		require.NotEmpty(t, prop)
		assert.Equal(t, "MyName", prop[0])
	})

	t.Run("extract non-existing text prop", func(t *testing.T) {
		prop, ok, err := ParseAndExtractTextProp(asBinary, "IDoNotExist")
		require.Nil(t, err)
		require.True(t, ok)
		require.Empty(t, prop)
	})
}

// TestFromBinaryDiskWithProps_EquivalentToJSONUnmarshal asserts both jsonparser
// paths, every property listed and every property stored, yield the same object
// as json.Unmarshal. MultiObjectByID relies on the first, listing on the second.
func TestFromBinaryDiskWithProps_EquivalentToJSONUnmarshal(t *testing.T) {
	const className = "MyFavoriteClass"

	cases := []struct {
		name  string
		props map[string]interface{}
	}{
		{
			name: "primitives",
			props: map[string]interface{}{
				"name":   "MyName",
				"count":  float64(17),
				"active": true,
			},
		},
		{
			name: "arrays",
			props: map[string]interface{}{
				"tags":    []interface{}{"a", "b", "c"},
				"numbers": []interface{}{float64(1), float64(2), float64(3)},
			},
		},
		{
			name: "cross_ref_beacons",
			props: map[string]interface{}{
				"hasRef": []interface{}{
					map[string]interface{}{"beacon": "weaviate://localhost/SomeClass/73f2eb5f-5abf-447a-81ca-74b1dd168247"},
					map[string]interface{}{"beacon": "weaviate://localhost/SomeClass/a1b2c3d4-5abf-447a-81ca-74b1dd168247"},
				},
			},
		},
		{
			name: "cross_ref_with_classification",
			props: map[string]interface{}{
				"hasRef": models.MultipleRef{
					{
						Beacon: "weaviate://localhost/SomeClass/73f2eb5f-5abf-447a-81ca-74b1dd168247",
						Classification: &models.ReferenceMetaClassification{
							ClosestOverallDistance: 0.1,
							MeanWinningDistance:    0.2,
							OverallCount:           5,
							WinningCount:           3,
							LosingCount:            2,
						},
					},
					{Beacon: "weaviate://localhost/SomeClass/a1b2c3d4-5abf-447a-81ca-74b1dd168247"},
				},
			},
		},
		{
			name: "nested_object",
			props: map[string]interface{}{
				"address": map[string]interface{}{
					"city": "Amsterdam",
					"zip":  float64(1011),
				},
			},
		},
		{
			name: "object_array_with_beacon_key_in_first_element_only",
			props: map[string]interface{}{
				"devices": []interface{}{
					map[string]interface{}{"beacon": "abc", "rssi": float64(-41)},
					map[string]interface{}{"rssi": float64(-40)},
				},
			},
		},
		{
			name: "object_array_with_beacon_and_text_classification",
			props: map[string]interface{}{
				"devices": []interface{}{
					map[string]interface{}{"beacon": "abc", "classification": "spam", "rssi": float64(-41)},
				},
			},
		},
		{
			name: "object_array_with_beacon_and_mistyped_classification_object",
			props: map[string]interface{}{
				"devices": []interface{}{
					map[string]interface{}{"beacon": "abc", "classification": map[string]interface{}{"overallCount": "many"}, "rssi": float64(-41)},
				},
			},
		},
		{
			name:  "empty",
			props: map[string]interface{}{},
		},
		{
			name:  "no_properties",
			props: nil,
		},
		{
			name:  "null_value",
			props: map[string]interface{}{"hasRef": models.MultipleRef(nil), "title": "x"},
		},
		{
			name:  "empty_array",
			props: map[string]interface{}{"tags": []interface{}{}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := FromObject(
				&models.Object{
					Class:              className,
					CreationTimeUnix:   123456,
					LastUpdateTimeUnix: 56789,
					ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
					Properties:         tc.props,
				},
				[]float32{1, 2, 0.7},
				map[string][]float32{"vector1": {1, 2, 3}},
				nil,
			)
			before.DocID = 7

			asBinary, err := before.MarshalBinary()
			require.NoError(t, err)

			viaJSON, err := FromBinaryDisk(asBinary, className)
			require.NoError(t, err)

			viaStored, err := FromBinaryDiskWithProps(asBinary, className, StoredPropertiesExtraction())
			require.NoError(t, err)
			assert.Equal(t, viaJSON, viaStored)

			if tc.props == nil {
				return // the listed path decodes a stored null as an empty map
			}
			pe := NewPropExtraction()
			for name := range tc.props {
				pe.Add(name)
			}
			viaJSONParser, err := FromBinaryDiskWithProps(asBinary, className, pe)
			require.NoError(t, err)

			assert.Equal(t, viaJSON, viaJSONParser)
		})
	}
}

func TestAllPropertiesExtraction(t *testing.T) {
	cases := []struct {
		name  string
		class *models.Class
		want  *PropertyExtraction
	}{
		{
			name:  "nil class",
			class: nil,
			want:  nil,
		},
		{
			name:  "no properties",
			class: &models.Class{Class: "Empty"},
			want:  nil,
		},
		{
			name: "lists every property as a single-element path",
			class: &models.Class{Class: "Doc", Properties: []*models.Property{
				{Name: "name"},
				{Name: "count"},
				{Name: "hasRef"},
			}},
			want: &PropertyExtraction{PropertyPaths: [][]string{
				{"name"}, {"count"}, {"hasRef"},
			}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, AllPropertiesExtraction(tc.class))
		})
	}
}

func TestStorageObjectMarshallingMultiVector(t *testing.T) {
	before := FromObject(
		&models.Object{
			Class:              "MyFavoriteClass",
			CreationTimeUnix:   123456,
			LastUpdateTimeUnix: 56789,
			ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			Additional: models.AdditionalProperties{
				"interpretation": map[string]interface{}{
					"Source": []interface{}{
						map[string]interface{}{
							"concept":    "foo",
							"occurrence": float64(7),
							"weight":     float64(3),
						},
					},
				},
			},
			Properties: map[string]interface{}{
				"name": "MyName",
				"foo":  float64(17),
			},
		},
		[]float32{1, 2, 0.7},
		map[string][]float32{
			"vector1": {1, 2, 3},
			"vector2": {4, 5, 6},
		},
		map[string][][]float32{
			"vector3": {{7, 8, 9}, {10, 11, 12}},
			"vector4": {{13, 14, 15}, {16, 17, 18}, {16, 1}, {1}},
			"vector5": {{19, 20, 21}, {22, 23, 24}},
		},
	)
	before.DocID = 7

	asBinary, err := before.MarshalBinary()
	require.Nil(t, err)

	after, err := FromBinaryNetwork(asBinary)
	require.Nil(t, err)

	t.Run("compare", func(t *testing.T) {
		assert.Equal(t, before, after)
	})

	t.Run("extract only doc id and compare", func(t *testing.T) {
		id, updateTime, err := DocIDAndTimeFromBinary(asBinary)
		require.Nil(t, err)
		assert.Equal(t, uint64(7), id)
		assert.Equal(t, before.LastUpdateTimeUnix(), updateTime)
	})

	t.Run("extract single text prop", func(t *testing.T) {
		prop, ok, err := ParseAndExtractTextProp(asBinary, "name")
		require.Nil(t, err)
		require.True(t, ok)
		require.NotEmpty(t, prop)
		assert.Equal(t, "MyName", prop[0])
	})

	t.Run("extract non-existing text prop", func(t *testing.T) {
		prop, ok, err := ParseAndExtractTextProp(asBinary, "IDoNotExist")
		require.Nil(t, err)
		require.True(t, ok)
		require.Empty(t, prop)
	})
}

func TestStorageObjectUnMarshallingMultiVector(t *testing.T) {
	t.Run("all vectors stored", func(t *testing.T) {
		before := FromObject(
			&models.Object{
				Class:              "MyFavoriteClass",
				CreationTimeUnix:   123456,
				LastUpdateTimeUnix: 56789,
				ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
				Additional: models.AdditionalProperties{
					"interpretation": map[string]interface{}{
						"Source": []interface{}{
							map[string]interface{}{
								"concept":    "foo",
								"occurrence": float64(7),
								"weight":     float64(3),
							},
						},
					},
				},
				Properties: map[string]interface{}{
					"name": "MyName",
					"foo":  float64(17),
				},
			},
			[]float32{1, 2, 0.7},
			map[string][]float32{
				"vector1": {1, 2, 3},
				"vector2": {4, 5, 6},
			},
			map[string][][]float32{
				"vector3": {{7, 8, 9}, {10, 11, 12}},
				"vector4": {{13, 14, 15}, {16, 17, 18}, {16, 1}, {1}},
				"vector5": {{19, 20, 21}, {22, 23, 24}, {22, 23, 24}, {22, 23, 24}, {22, 23, 24}},
			},
		)
		before.DocID = 7

		asBinary, err := before.MarshalBinary()
		require.Nil(t, err)

		after := &Object{}
		after.UnmarshalBinaryNetwork(asBinary)
		require.Nil(t, err)

		t.Run("compare", func(t *testing.T) {
			assert.Equal(t, before, after)
		})

		t.Run("check vector", func(t *testing.T) {
			require.NotEmpty(t, after.Vector)
			assert.ElementsMatch(t, after.Vector, before.Vector)
		})

		t.Run("check vectors", func(t *testing.T) {
			require.NotEmpty(t, after.Vectors)
			assert.ElementsMatch(t, after.Vectors["vector1"], before.Vectors["vector1"])
			assert.ElementsMatch(t, after.Vectors["vector2"], before.Vectors["vector2"])
		})

		t.Run("check multi vectors", func(t *testing.T) {
			require.NotEmpty(t, after.MultiVectors)
			assert.ElementsMatch(t, after.MultiVectors["vector3"], before.MultiVectors["vector3"])
			assert.ElementsMatch(t, after.MultiVectors["vector4"], before.MultiVectors["vector4"])
			assert.ElementsMatch(t, after.MultiVectors["vector5"], before.MultiVectors["vector5"])
		})

		t.Run("check multi vectors optional", func(t *testing.T) {
			t.Run("FromBinaryOptional: empty additional", func(t *testing.T) {
				afterMultiVectorsOptional, err := FromBinaryOptionalNetwork(asBinary, additional.Properties{}, nil)
				require.Nil(t, err)
				require.Nil(t, afterMultiVectorsOptional.MultiVectors)
			})

			t.Run("FromBinaryOptional: multi vector in additional", func(t *testing.T) {
				afterMultiVectorsOptional, err := FromBinaryOptionalNetwork(asBinary, additional.Properties{
					Vectors: []string{"vector4"},
				}, nil)
				require.Nil(t, err)
				require.NotEmpty(t, afterMultiVectorsOptional.MultiVectors)
				require.Len(t, afterMultiVectorsOptional.MultiVectors, 1)
				require.Equal(t, before.MultiVectors["vector4"], afterMultiVectorsOptional.MultiVectors["vector4"])
			})

			t.Run("FromBinaryOptional: named vector and multi vector in additional", func(t *testing.T) {
				afterMultiVectorsOptional, err := FromBinaryOptionalNetwork(asBinary, additional.Properties{
					Vectors: []string{"vector2", "vector4"},
				}, nil)
				require.Nil(t, err)
				require.NotEmpty(t, afterMultiVectorsOptional.Vectors)
				require.NotEmpty(t, afterMultiVectorsOptional.MultiVectors)
				require.Len(t, afterMultiVectorsOptional.Vectors, 2)
				require.Len(t, afterMultiVectorsOptional.MultiVectors, 1)
				require.Equal(t, before.Vectors["vector1"], afterMultiVectorsOptional.Vectors["vector1"])
				require.Equal(t, before.Vectors["vector2"], afterMultiVectorsOptional.Vectors["vector2"])
				require.Equal(t, before.MultiVectors["vector4"], afterMultiVectorsOptional.MultiVectors["vector4"])
			})
		})
	})

	t.Run("only vectors and multivectors", func(t *testing.T) {
		before := FromObject(
			&models.Object{
				Class:              "MyFavoriteClass",
				CreationTimeUnix:   123456,
				LastUpdateTimeUnix: 56789,
				ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
				Additional: models.AdditionalProperties{
					"interpretation": map[string]interface{}{
						"Source": []interface{}{
							map[string]interface{}{
								"concept":    "foo",
								"occurrence": float64(7),
								"weight":     float64(3),
							},
						},
					},
				},
				Properties: map[string]interface{}{
					"name": "MyName",
					"foo":  float64(17),
				},
			},
			nil,
			map[string][]float32{
				"vector1": {1, 2, 3},
				"vector2": {4, 5, 6},
			},
			map[string][][]float32{
				"vector3": {{7, 8, 9}, {10, 11, 12}},
				"vector4": {{13, 14, 15}, {16, 17, 18}, {16, 1}, {1}},
				"vector5": {{19, 20, 21}, {22, 23, 24}, {22, 23, 24}, {22, 23, 24}, {22, 23, 24}},
			},
		)
		before.DocID = 7

		asBinary, err := before.MarshalBinary()
		require.Nil(t, err)

		after := &Object{}
		after.UnmarshalBinaryNetwork(asBinary)
		require.Nil(t, err)

		t.Run("check vector", func(t *testing.T) {
			require.Empty(t, after.Vector)
		})

		t.Run("check vectors", func(t *testing.T) {
			require.NotEmpty(t, after.Vectors)
			assert.ElementsMatch(t, after.Vectors["vector1"], before.Vectors["vector1"])
			assert.ElementsMatch(t, after.Vectors["vector2"], before.Vectors["vector2"])
		})

		t.Run("check multivectors", func(t *testing.T) {
			require.NotEmpty(t, after.MultiVectors)
			assert.ElementsMatch(t, after.MultiVectors["vector3"], before.MultiVectors["vector3"])
			assert.ElementsMatch(t, after.MultiVectors["vector4"], before.MultiVectors["vector4"])
			assert.ElementsMatch(t, after.MultiVectors["vector5"], before.MultiVectors["vector5"])
		})
	})

	t.Run("only multi vectors", func(t *testing.T) {
		before := FromObject(
			&models.Object{
				Class:              "MyFavoriteClass",
				CreationTimeUnix:   123456,
				LastUpdateTimeUnix: 56789,
				ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
				Additional: models.AdditionalProperties{
					"interpretation": map[string]interface{}{
						"Source": []interface{}{
							map[string]interface{}{
								"concept":    "foo",
								"occurrence": float64(7),
								"weight":     float64(3),
							},
						},
					},
				},
				Properties: map[string]interface{}{
					"name": "MyName",
					"foo":  float64(17),
				},
			},
			nil,
			nil,
			map[string][][]float32{
				"vector3": {{7, 8, 9}, {10, 11, 12}},
				"vector4": {{13, 14, 15}, {16, 17, 18}, {16, 1}, {1}},
				"vector5": {{19, 20, 21}, {22, 23, 24}, {22, 23, 24}, {22, 23, 24}, {22, 23, 24}},
			},
		)
		before.DocID = 7

		asBinary, err := before.MarshalBinary()
		require.Nil(t, err)

		after := &Object{}
		after.UnmarshalBinaryNetwork(asBinary)
		require.Nil(t, err)

		t.Run("check vector", func(t *testing.T) {
			require.Empty(t, after.Vector)
		})

		t.Run("check vectors", func(t *testing.T) {
			require.Nil(t, after.Vectors)
		})

		t.Run("check multi vectors", func(t *testing.T) {
			require.NotEmpty(t, after.MultiVectors)
			assert.ElementsMatch(t, after.MultiVectors["vector3"], before.MultiVectors["vector3"])
			assert.ElementsMatch(t, after.MultiVectors["vector4"], before.MultiVectors["vector4"])
			assert.ElementsMatch(t, after.MultiVectors["vector5"], before.MultiVectors["vector5"])
		})
	})
}

func TestFilteringNilProperty(t *testing.T) {
	object := FromObject(
		&models.Object{
			Class: "MyFavoriteClass",
			ID:    "73f2eb5f-5abf-447a-81ca-74b1dd168247",
			Properties: map[string]interface{}{
				"IWillBeRemoved": nil,
				"IWillStay":      float64(17),
			},
		},
		[]float32{1, 2, 0.7},
		nil,
		nil,
	)
	props := object.Properties()
	propsTyped, ok := props.(map[string]interface{})
	require.True(t, ok)
	assert.Equal(t, propsTyped["IWillStay"], float64(17))

	elem, ok := propsTyped["IWillBeRemoved"]
	require.False(t, ok)
	require.Nil(t, elem)
}

func TestStorageObjectUnmarshallingSpecificProps(t *testing.T) {
	before := FromObject(
		&models.Object{
			Class:              "MyFavoriteClass",
			CreationTimeUnix:   123456,
			LastUpdateTimeUnix: 56789,
			ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			Additional: models.AdditionalProperties{
				"interpretation": map[string]interface{}{
					"Source": []interface{}{
						map[string]interface{}{
							"concept":    "foo",
							"occurrence": float64(7),
							"weight":     float64(3),
						},
					},
				},
			},
			Properties: map[string]interface{}{
				"name": "MyName",
				"foo":  float64(17),
			},
		},
		[]float32{1, 2, 0.7},
		map[string][]float32{
			"vector1": {1, 2, 3},
			"vector2": {4, 5, 6},
			"vector3": {7, 8, 9},
		},
		nil,
	)
	before.DocID = 7

	asBinary, err := before.MarshalBinary()
	require.Nil(t, err)

	t.Run("without any optional", func(t *testing.T) {
		after, err := FromBinaryOptionalNetwork(asBinary, additional.Properties{}, nil)
		require.Nil(t, err)

		t.Run("compare", func(t *testing.T) {
			// modify before to match expectations of after
			before.Object.Additional = nil
			before.Vector = nil
			before.VectorLen = 3
			before.Vectors = nil
			assert.Equal(t, before, after)

			assert.Equal(t, before.DocID, after.DocID)

			// The vector length should always be returned (for usage metrics
			// purposes) even if the vector itself is skipped
			assert.Equal(t, after.VectorLen, 3)
		})
	})
}

func TestNewStorageObject(t *testing.T) {
	t.Run("objects", func(t *testing.T) {
		so := New(12)

		t.Run("check index id", func(t *testing.T) {
			assert.Equal(t, uint64(12), so.DocID)
		})

		t.Run("is invalid without required params", func(t *testing.T) {
			assert.False(t, so.Valid())
		})

		t.Run("reassign index id", func(t *testing.T) {
			so.DocID = 13
			assert.Equal(t, uint64(13), so.DocID)
		})

		t.Run("assign class", func(t *testing.T) {
			so.SetClass("MyClass")
			assert.Equal(t, schema.ClassName("MyClass"), so.Class())
		})

		t.Run("assign uuid", func(t *testing.T) {
			id := strfmt.UUID("bf706904-8618-463f-899c-4a2aafd48d56")
			so.SetID(id)
			assert.Equal(t, id, so.ID())
		})

		t.Run("assign uuid", func(t *testing.T) {
			schema := map[string]interface{}{
				"foo": "bar",
			}
			so.SetProperties(schema)
			assert.Equal(t, schema, so.Properties())
		})

		t.Run("must now be valid", func(t *testing.T) {
			assert.True(t, so.Valid())
		})

		t.Run("make sure it's identical with an object created from an existing object",
			func(t *testing.T) {
				alt := FromObject(&models.Object{
					Class: "MyClass",
					ID:    "bf706904-8618-463f-899c-4a2aafd48d56",
					Properties: map[string]interface{}{
						"foo": "bar",
					},
				}, nil, nil, nil)
				alt.DocID = 13

				assert.Equal(t, so, alt)
			})
	})

	t.Run("objects", func(t *testing.T) {
		so := New(12)

		t.Run("check index id", func(t *testing.T) {
			assert.Equal(t, uint64(12), so.DocID)
		})

		t.Run("is invalid without required params", func(t *testing.T) {
			assert.False(t, so.Valid())
		})

		t.Run("reassign index id", func(t *testing.T) {
			so.DocID = 13
			assert.Equal(t, uint64(13), so.DocID)
		})

		t.Run("assign class", func(t *testing.T) {
			so.SetClass("MyClass")
			assert.Equal(t, schema.ClassName("MyClass"), so.Class())
		})

		t.Run("assign uuid", func(t *testing.T) {
			id := strfmt.UUID("bf706904-8618-463f-899c-4a2aafd48d56")
			so.SetID(id)
			assert.Equal(t, id, so.ID())
		})

		t.Run("assign uuid", func(t *testing.T) {
			schema := map[string]interface{}{
				"foo": "bar",
			}
			so.SetProperties(schema)
			assert.Equal(t, schema, so.Properties())
		})

		t.Run("must now be valid", func(t *testing.T) {
			assert.True(t, so.Valid())
		})

		t.Run("make sure it's identical with an object created from an existing action",
			func(t *testing.T) {
				alt := FromObject(&models.Object{
					Class: "MyClass",
					ID:    "bf706904-8618-463f-899c-4a2aafd48d56",
					Properties: map[string]interface{}{
						"foo": "bar",
					},
				}, nil, nil, nil)
				alt.DocID = 13

				assert.Equal(t, so, alt)
			})
	})
}

func TestStorageArrayObjectMarshalling(t *testing.T) {
	before := FromObject(
		&models.Object{
			Class:              "MyFavoriteClass",
			CreationTimeUnix:   123456,
			LastUpdateTimeUnix: 56789,
			ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			Additional: models.AdditionalProperties{
				"interpretation": map[string]interface{}{
					"Source": []interface{}{
						map[string]interface{}{
							"concept":    "foo",
							"occurrence": float64(7),
							"weight":     float64(3),
						},
					},
				},
			},
			Properties: map[string]interface{}{
				"textArray":   []string{"c", "d"},
				"numberArray": []float64{1.1, 2.1},
				"foo":         float64(17),
			},
		},
		[]float32{1, 2, 0.7},
		map[string][]float32{
			"vector1": {1, 2, 3},
			"vector2": {4, 5, 6},
			"vector3": {7, 8, 9},
		},
		nil,
	)
	before.DocID = 7

	asBinary, err := before.MarshalBinary()
	require.Nil(t, err)

	after, err := FromBinaryNetwork(asBinary)
	require.Nil(t, err)

	t.Run("compare", func(t *testing.T) {
		assert.Equal(t, before, after)
	})

	t.Run("extract only doc id and compare", func(t *testing.T) {
		id, updateTime, err := DocIDAndTimeFromBinary(asBinary)
		require.Nil(t, err)
		assert.Equal(t, uint64(7), id)
		assert.Equal(t, before.LastUpdateTimeUnix(), updateTime)
	})

	t.Run("extract text array prop", func(t *testing.T) {
		prop, ok, err := ParseAndExtractTextProp(asBinary, "textArray")
		require.Nil(t, err)
		require.True(t, ok)
		assert.Equal(t, []string{"c", "d"}, prop)
	})

	t.Run("extract number array prop", func(t *testing.T) {
		prop, ok, err := ParseAndExtractNumberArrayProp(asBinary, "numberArray")
		require.Nil(t, err)
		require.True(t, ok)
		assert.Equal(t, []float64{1.1, 2.1}, prop)
	})
}

func TestExtractionOfSingleProperties(t *testing.T) {
	expected := map[string]interface{}{
		"numberArray":  []interface{}{1.1, 2.1},
		"intArray":     []interface{}{1., 2., 5000.},
		"textArrayUTF": []interface{}{"語", "b"},
		"textArray":    []interface{}{"hello", ",", "I", "am", "a", "veeery", "long", "Array", "with some text."},
		"foo":          float64(17),
		"text":         "single string",
		"bool":         true,
		"time":         "2011-11-23T01:52:23.000004234Z",
		"boolArray":    []interface{}{true, false, true},
		"beacon":       models.MultipleRef{{Beacon: "weaviate://localhost/SomeClass/3453/73f4eb5f-5abf-447a-81ca-74b1dd168247"}},
		// unmarshalRef drops class and href, as parseCrossRef does
		"ref": models.MultipleRef{
			{Beacon: "weaviate://localhost/SomeClass/3453/73f4eb5f-5abf-447a-81ca-74b1dd168247"},
			{Beacon: "weaviate://localhost/SomeClass/3453/73f4eb5f-5abf-447a-81ca-74b1dd168248"},
		},
		"nested":      map[string]interface{}{"test": map[string]interface{}{"innerInt": float64(3), "innerStr": "avc"}},
		"nestedArray": []interface{}{map[string]interface{}{"test": map[string]interface{}{"innerArray": float64(3), "innerStr": "avc"}}},
	}
	properties := map[string]interface{}{
		"numberArray":  []float64{1.1, 2.1},
		"intArray":     []int32{1, 2, 5000},
		"textArrayUTF": []string{"語", "b"},
		"textArray":    []string{"hello", ",", "I", "am", "a", "veeery", "long", "Array", "with some text."},
		"foo":          float64(17),
		"text":         "single string",
		"bool":         true,
		"time":         time.Date(2011, 11, 23, 1, 52, 23, 4234, time.UTC),
		"boolArray":    []bool{true, false, true},
		"beacon":       []map[string]interface{}{{"beacon": "weaviate://localhost/SomeClass/3453/73f4eb5f-5abf-447a-81ca-74b1dd168247"}},
		"ref": []models.SingleRef{
			{Beacon: "weaviate://localhost/SomeClass/3453/73f4eb5f-5abf-447a-81ca-74b1dd168247", Class: "OtherClass", Href: "/v1/f81bfe5e-16ba-4615-a516-46c2ae2e5a80"},
			{Beacon: "weaviate://localhost/SomeClass/3453/73f4eb5f-5abf-447a-81ca-74b1dd168248", Class: "OtherClass", Href: "/v1/f81bfe5e-16ba-4615-a516-46c2ae2e5a81"},
		},
		"nested":      map[string]interface{}{"test": map[string]interface{}{"innerInt": 3, "innerStr": "avc"}},
		"nestedArray": []interface{}{map[string]interface{}{"test": map[string]interface{}{"innerArray": float64(3), "innerStr": "avc"}}},
	}
	before := FromObject(
		&models.Object{
			Class:              "MyFavoriteClass",
			CreationTimeUnix:   123456,
			LastUpdateTimeUnix: 56789,
			ID:                 "73f2eb5f-5abf-447a-81ca-74b1dd168247",
			Properties:         properties,
		},
		[]float32{1, 2, 0.7},
		nil,
		nil,
	)

	before.DocID = 7
	byteObject, err := before.MarshalBinary()
	require.Nil(t, err)

	var propStrings [][]string
	for key := range properties {
		propStrings = append(propStrings, []string{key})
	}

	extractedProperties := map[string]interface{}{}

	// test with reused property map
	for i := 0; i < 2; i++ {
		require.Nil(t, UnmarshalPropertiesFromObject(byteObject, extractedProperties, propStrings))
		for key := range expected {
			require.Equal(t, expected[key], extractedProperties[key])
		}
	}
}

func TestUnmarshalProperties(t *testing.T) {
	tests := []struct {
		name            string
		props           []byte
		want            map[string]interface{}
		wantErrContains string
	}{
		{
			name:  "requested property present",
			props: []byte(`{"text":"a","other":1}`),
			want:  map[string]interface{}{"text": "a"},
		},
		{
			name:  "requested property absent",
			props: []byte(`{"other":1}`),
			want:  map[string]interface{}{},
		},
		{
			name:  "no properties at all",
			props: []byte{},
			want:  map[string]interface{}{},
		},
		{
			name:            "property blob without its opening brace",
			props:           []byte(`"text":"a"}`),
			wantErrContains: "malformed",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := map[string]interface{}{}
			err := UnmarshalProperties(test.props, got, [][]string{{"text"}})

			if test.wantErrContains != "" {
				require.ErrorContains(t, err, test.wantErrContains)
				return
			}

			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}
}

func TestFromBinaryDiskWithPropsReturnsStoredDecodeError(t *testing.T) {
	obj := FromObject(&models.Object{
		Class:      "MyFavoriteClass",
		ID:         strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
		Properties: map[string]interface{}{"count": json.Number("1e400")}, // past float64, so json.Unmarshal rejects it too
	}, nil, nil, nil)
	asBinary, err := obj.MarshalBinary()
	require.NoError(t, err)

	_, err = FromBinaryDiskWithProps(asBinary, "MyFavoriteClass", StoredPropertiesExtraction())
	require.Error(t, err)
}

func TestStorageObjectMarshallingWithGroup(t *testing.T) {
	before := FromObject(
		&models.Object{
			Class:              "MyFavoriteClass",
			CreationTimeUnix:   123456,
			LastUpdateTimeUnix: 56789,
			ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			Additional: models.AdditionalProperties{
				"interpretation": map[string]interface{}{
					"Source": []interface{}{
						map[string]interface{}{
							"concept":    "foo",
							"occurrence": float64(7),
							"weight":     float64(3),
						},
					},
				},
				"group": &additional.Group{
					ID: 100,
					GroupedBy: &additional.GroupedBy{
						Value: "group-by-some-property",
						Path:  []string{"property-path"},
					},
					MaxDistance: 0.1,
					MinDistance: 0.2,
					Count:       200,
					Hits: []map[string]interface{}{
						{
							"property1": "value1",
							"_additional": &additional.GroupHitAdditional{
								ID:       "2c76ca18-2073-4c48-aa52-7f444d2f5b80",
								Distance: 0.24,
							},
						},
						{
							"property1": "value2",
						},
					},
				},
			},
			Properties: map[string]interface{}{
				"name": "MyName",
				"foo":  float64(17),
			},
		},
		[]float32{1, 2, 0.7},
		map[string][]float32{
			"vector1": {1, 2, 3},
			"vector2": {4, 5, 6},
			"vector3": {7, 8, 9},
		},
		nil,
	)
	before.DocID = 7

	asBinary, err := before.MarshalBinary()
	require.Nil(t, err)

	after, err := FromBinaryNetwork(asBinary)
	require.Nil(t, err)

	t.Run("compare", func(t *testing.T) {
		assert.Equal(t, before, after)
	})

	t.Run("extract only doc id and compare", func(t *testing.T) {
		id, updateTime, err := DocIDAndTimeFromBinary(asBinary)
		require.Nil(t, err)
		assert.Equal(t, uint64(7), id)
		assert.Equal(t, before.LastUpdateTimeUnix(), updateTime)
	})

	t.Run("extract single text prop", func(t *testing.T) {
		prop, ok, err := ParseAndExtractTextProp(asBinary, "name")
		require.Nil(t, err)
		require.True(t, ok)
		require.NotEmpty(t, prop)
		assert.Equal(t, "MyName", prop[0])
	})

	t.Run("extract non-existing text prop", func(t *testing.T) {
		prop, ok, err := ParseAndExtractTextProp(asBinary, "IDoNotExist")
		require.Nil(t, err)
		require.True(t, ok)
		require.Empty(t, prop)
	})

	t.Run("extract group additional property", func(t *testing.T) {
		require.NotNil(t, after.AdditionalProperties())
		require.NotNil(t, after.AdditionalProperties()["group"])
		group, ok := after.AdditionalProperties()["group"].(*additional.Group)
		require.True(t, ok)
		assert.Equal(t, 100, group.ID)
		assert.NotNil(t, group.GroupedBy)
		assert.Equal(t, "group-by-some-property", group.GroupedBy.Value)
		assert.Equal(t, []string{"property-path"}, group.GroupedBy.Path)
		assert.Equal(t, 200, group.Count)
		assert.Equal(t, float32(0.1), group.MaxDistance)
		assert.Equal(t, float32(0.2), group.MinDistance)
		require.Len(t, group.Hits, 2)
		require.NotNil(t, group.Hits[0]["_additional"])
		groupHitAdditional, ok := group.Hits[0]["_additional"].(*additional.GroupHitAdditional)
		require.True(t, ok)
		assert.Equal(t, strfmt.UUID("2c76ca18-2073-4c48-aa52-7f444d2f5b80"), groupHitAdditional.ID)
		assert.Equal(t, float32(0.24), groupHitAdditional.Distance)
		assert.Equal(t, "value1", group.Hits[0]["property1"])
		require.Nil(t, group.Hits[1]["_additional"])
		assert.Equal(t, "value2", group.Hits[1]["property1"])
	})
}

func TestStorageMaxVectorDimensionsObjectMarshalling(t *testing.T) {
	generateVector := func(dims uint16) []float32 {
		vector := make([]float32, dims)
		for i := range vector {
			vector[i] = 0.1
		}
		return vector
	}
	// 65535 is max uint16 number
	edgeVectorLengths := []uint16{0, 1, 768, 50000, 65535}
	for _, vectorLength := range edgeVectorLengths {
		t.Run(fmt.Sprintf("%v vector dimensions", vectorLength), func(t *testing.T) {
			t.Run("marshal binary", func(t *testing.T) {
				vector := generateVector(vectorLength)
				before := FromObject(
					&models.Object{
						Class:            "MyFavoriteClass",
						CreationTimeUnix: 123456,
						ID:               strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
						Properties: map[string]interface{}{
							"name": "myName",
						},
					},
					vector,
					nil,
					nil,
				)
				before.DocID = 7

				asBinary, err := before.MarshalBinary()
				require.Nil(t, err)

				after, err := FromBinaryNetwork(asBinary)
				require.Nil(t, err)

				t.Run("compare", func(t *testing.T) {
					assert.Equal(t, before, after)
				})

				t.Run("try to extract a property", func(t *testing.T) {
					prop, ok, err := ParseAndExtractTextProp(asBinary, "name")
					require.Nil(t, err)
					require.True(t, ok)
					assert.Equal(t, []string{"myName"}, prop)
				})
			})

			t.Run("marshal optional binary", func(t *testing.T) {
				vector := generateVector(vectorLength)
				before := FromObject(
					&models.Object{
						Class:            "MyFavoriteClass",
						CreationTimeUnix: 123456,
						ID:               strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
						Properties: map[string]interface{}{
							"name":   "myName",
							"second": "entry",
						},
					},
					vector,
					nil,
					nil,
				)
				before.DocID = 7

				asBinary, err := before.MarshalBinary()
				require.Nil(t, err)

				t.Run("get without additional properties", func(t *testing.T) {
					after, err := FromBinaryOptionalNetwork(asBinary, additional.Properties{}, nil)
					require.Nil(t, err)
					// modify before to match expectations of after
					before.Object.Additional = nil
					before.Vector = nil
					before.VectorLen = int(vectorLength)
					assert.Equal(t, before, after)

					assert.Equal(t, before.DocID, after.DocID)

					// The vector length should always be returned (for usage metrics
					// purposes) even if the vector itself is skipped
					assert.Equal(t, after.VectorLen, int(vectorLength))
				})

				t.Run("get with additional property vector", func(t *testing.T) {
					after, err := FromBinaryOptionalNetwork(asBinary, additional.Properties{Vector: true}, nil)
					require.Nil(t, err)
					// modify before to match expectations of after
					before.Object.Additional = nil
					before.Vector = vector
					before.VectorLen = int(vectorLength)

					assert.Equal(t, before, after)

					assert.Equal(t, before.DocID, after.DocID)

					// The vector length should always be returned (for usage metrics
					// purposes) even if the vector itself is skipped
					assert.Equal(t, after.VectorLen, int(vectorLength))
					assert.Equal(t, vector, after.Vector)
				})

				t.Run("with explicit properties", func(t *testing.T) {
					after, err := FromBinaryOptionalNetwork(asBinary, additional.Properties{},
						&PropertyExtraction{PropertyPaths: [][]string{{"name"}}},
					)
					require.Nil(t, err)

					assert.Equal(t, before.DocID, after.DocID)
					// second property is not included
					assert.Equal(t, map[string]interface{}{"name": "myName"}, after.Properties())
				})

				t.Run("test no props and moduleparams", func(t *testing.T) {
					after, err := FromBinaryOptionalNetwork(asBinary, additional.Properties{
						NoProps:      true,
						ModuleParams: map[string]interface{}{"foo": "bar"}, // this causes the property extraction code to run
					},
						&PropertyExtraction{PropertyPaths: nil},
					)
					require.Nil(t, err)

					assert.Equal(t, before.DocID, after.DocID)
					var emptyProps map[string]interface{}
					assert.Equal(t, emptyProps, after.Properties())
				})
			})
		})
	}
}

func TestVectorFromBinary(t *testing.T) {
	vector1 := []float32{1, 2, 3}
	vector2 := []float32{4, 5, 6}
	vector3 := []float32{7, 8, 9}
	before := FromObject(
		&models.Object{
			Class:              "MyFavoriteClass",
			CreationTimeUnix:   123456,
			LastUpdateTimeUnix: 56789,
			ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			Additional: models.AdditionalProperties{
				"interpretation": map[string]interface{}{
					"Source": []interface{}{
						map[string]interface{}{
							"concept":    "foo",
							"occurrence": float64(7),
							"weight":     float64(3),
						},
					},
				},
				"group": &additional.Group{
					ID: 100,
					GroupedBy: &additional.GroupedBy{
						Value: "group-by-some-property",
						Path:  []string{"property-path"},
					},
					MaxDistance: 0.1,
					MinDistance: 0.2,
					Count:       200,
					Hits: []map[string]interface{}{
						{
							"property1": "value1",
							"_additional": &additional.GroupHitAdditional{
								ID:       "2c76ca18-2073-4c48-aa52-7f444d2f5b80",
								Distance: 0.24,
							},
						},
						{
							"property1": "value2",
						},
					},
				},
			},
			Properties: map[string]interface{}{
				"name": "MyName",
				"foo":  float64(17),
			},
		},
		[]float32{1, 2, 0.7},
		map[string][]float32{
			"vector1": vector1,
			"vector2": vector2,
			"vector3": vector3,
		},
		nil,
	)
	before.DocID = 7

	asBinary, err := before.MarshalBinary()
	require.Nil(t, err)

	outVector1, err := VectorFromBinary(asBinary, nil, "vector1")
	require.Nil(t, err)
	assert.Equal(t, vector1, outVector1)

	outVector2, err := VectorFromBinary(asBinary, nil, "vector2")
	require.Nil(t, err)
	assert.Equal(t, vector2, outVector2)

	outVector3, err := VectorFromBinary(asBinary, nil, "vector3")
	require.Nil(t, err)
	assert.Equal(t, vector3, outVector3)
}

func TestMultiVectorFromBinary(t *testing.T) {
	vector1 := [][]float32{{1, 2, 3}, {4, 5, 6}}
	vector2 := [][]float32{{4, 5, 6}, {7, 8, 9}}
	vector3 := [][]float32{{7, 8, 9}, {10, 11, 12}, {13, 14, 15}}
	vector4 := []float32{1, 2, 3}
	before := FromObject(
		&models.Object{
			Class:              "MyFavoriteClass",
			CreationTimeUnix:   123456,
			LastUpdateTimeUnix: 56789,
			ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			Additional: models.AdditionalProperties{
				"interpretation": map[string]interface{}{
					"Source": []interface{}{
						map[string]interface{}{
							"concept":    "foo",
							"occurrence": float64(7),
							"weight":     float64(3),
						},
					},
				},
				"group": &additional.Group{
					ID: 100,
					GroupedBy: &additional.GroupedBy{
						Value: "group-by-some-property",
						Path:  []string{"property-path"},
					},
					MaxDistance: 0.1,
					MinDistance: 0.2,
					Count:       200,
					Hits: []map[string]interface{}{
						{
							"property1": "value1",
							"_additional": &additional.GroupHitAdditional{
								ID:       "2c76ca18-2073-4c48-aa52-7f444d2f5b80",
								Distance: 0.24,
							},
						},
						{
							"property1": "value2",
						},
					},
				},
			},
			Properties: map[string]interface{}{
				"name": "MyName",
				"foo":  float64(17),
			},
		},
		[]float32{1, 2, 0.7},
		map[string][]float32{
			"vector4": vector4,
		},
		map[string][][]float32{
			"vector1": vector1,
			"vector2": vector2,
			"vector3": vector3,
		},
	)
	before.DocID = 7

	asBinary, err := before.MarshalBinary()
	require.Nil(t, err)

	outVector1, err := MultiVectorFromBinary(asBinary, "vector1")
	require.Nil(t, err)
	assert.Equal(t, vector1, outVector1)

	outVector2, err := MultiVectorFromBinary(asBinary, "vector2")
	require.Nil(t, err)
	assert.Equal(t, vector2, outVector2)

	outVector3, err := MultiVectorFromBinary(asBinary, "vector3")
	require.Nil(t, err)
	assert.Equal(t, vector3, outVector3)

	outVector4, err := VectorFromBinary(asBinary, nil, "vector4")
	require.Nil(t, err)
	assert.Equal(t, vector4, outVector4)
}

func TestMarshalBinaryOptional(t *testing.T) {
	// Create an object with all vector types for testing
	before := FromObject(
		&models.Object{
			Class:              "MyFavoriteClass",
			CreationTimeUnix:   123456,
			LastUpdateTimeUnix: 56789,
			ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			Properties: map[string]interface{}{
				"name": "MyName",
				"foo":  float64(17),
			},
			Additional: map[string]interface{}{
				"explainScore": "test-explanation",
			},
		},
		[]float32{1, 2, 0.7}, // legacy vector
		map[string][]float32{
			"vector1": {1, 2, 3},
			"vector2": {4, 5, 6},
		},
		map[string][][]float32{
			"multiVec1": {{7, 8, 9}, {10, 11, 12}},
			"multiVec2": {{13, 14, 15}},
		},
	)
	before.DocID = 7

	t.Run("with Vector=false excludes legacy vector from serialization", func(t *testing.T) {
		// Marshal with Vector=false but include all target vectors
		optionalBytes, err := before.MarshalBinaryOptional(additional.Properties{
			Vector:  false,
			Vectors: []string{"vector1", "vector2", "multiVec1", "multiVec2"}, // Include all target vectors
		})
		require.Nil(t, err)

		// Marshal with default (includes everything)
		fullBytes, err := before.MarshalBinary()
		require.Nil(t, err)

		// The optional bytes should be smaller because legacy vector is excluded
		// Legacy vector is 3 floats * 4 bytes = 12 bytes
		assert.Less(t, len(optionalBytes), len(fullBytes))
		assert.Equal(t, 3*4, len(fullBytes)-len(optionalBytes)) // 3 floats * 4 bytes

		// Verify it can still be deserialized
		after, err := FromBinaryOptionalNetwork(optionalBytes, additional.Properties{Vector: false, Vectors: []string{"vector1", "vector2", "multiVec1", "multiVec2"}}, nil)
		require.Nil(t, err)
		assert.Equal(t, before.DocID, after.DocID)
		assert.Equal(t, before.ID(), after.ID())
		assert.Equal(t, before.Class(), after.Class())
		// Vector should be nil since it wasn't serialized
		assert.Nil(t, after.Vector)
		// But target vectors should be present
		assert.NotNil(t, after.Vectors)
		assert.NotNil(t, after.MultiVectors)
	})

	t.Run("with Vector=true includes legacy vector in serialization", func(t *testing.T) {
		optionalBytes, err := before.MarshalBinaryOptional(additional.Properties{
			Vector: true,
		})
		require.Nil(t, err)

		// Verify it can be deserialized with vector
		after, err := FromBinaryOptionalNetwork(optionalBytes, additional.Properties{Vector: true}, nil)
		require.Nil(t, err)
		assert.Equal(t, before.Vector, after.Vector)
	})

	t.Run("with NoProps=true excludes properties from serialization", func(t *testing.T) {
		optionalBytes, err := before.MarshalBinaryOptional(additional.Properties{
			NoProps: true,
			Vector:  true,
		})
		require.Nil(t, err)

		fullBytes, err := before.MarshalBinary()
		require.Nil(t, err)

		// The optional bytes should be smaller because properties are excluded
		assert.Less(t, len(optionalBytes), len(fullBytes))

		// Verify it can still be deserialized
		after, err := FromBinaryOptionalNetwork(optionalBytes, additional.Properties{NoProps: true, Vector: true}, nil)
		require.Nil(t, err)
		assert.Equal(t, before.DocID, after.DocID)
		assert.Equal(t, before.ID(), after.ID())
		// Properties should be empty since they were serialized as an empty map
		assert.Empty(t, after.Properties())
	})

	t.Run("with empty Vectors excludes target vectors from serialization", func(t *testing.T) {
		optionalBytes, err := before.MarshalBinaryOptional(additional.Properties{
			Vector:  false,
			Vectors: []string{}, // Empty means exclude all target vectors
		})
		require.Nil(t, err)

		fullBytes, err := before.MarshalBinary()
		require.Nil(t, err)

		// The optional bytes should be much smaller
		assert.Less(t, len(optionalBytes), len(fullBytes))

		// Verify it can still be deserialized
		after, err := FromBinaryOptionalNetwork(optionalBytes, additional.Properties{Vector: false, Vectors: []string{}}, nil)
		require.Nil(t, err)
		assert.Equal(t, before.DocID, after.DocID)
		// Target vectors should be nil since they weren't serialized
		assert.Nil(t, after.Vectors)
		assert.Nil(t, after.MultiVectors)
	})

	t.Run("with specific Vectors includes only requested target vectors", func(t *testing.T) {
		optionalBytes, err := before.MarshalBinaryOptional(additional.Properties{
			Vector:  true,
			Vectors: []string{"vector1", "multiVec1"}, // Only include these
		})
		require.Nil(t, err)

		// Verify it can still be deserialized with the specific vectors
		after, err := FromBinaryOptionalNetwork(optionalBytes, additional.Properties{Vector: true, Vectors: []string{"vector1", "multiVec1"}}, nil)
		require.Nil(t, err)
		assert.Equal(t, before.DocID, after.DocID)
		assert.Equal(t, before.Vector, after.Vector)
		// Only vector1 should be present in Vectors
		assert.Len(t, after.Vectors, 1)
		assert.Equal(t, before.Vectors["vector1"], after.Vectors["vector1"])
		// Only multiVec1 should be present in MultiVectors
		assert.Len(t, after.MultiVectors, 1)
		assert.Equal(t, before.MultiVectors["multiVec1"], after.MultiVectors["multiVec1"])
	})

	t.Run("full exclusion results in minimal payload", func(t *testing.T) {
		optionalBytes, err := before.MarshalBinaryOptional(additional.Properties{
			Vector:  false,
			NoProps: true,
			Vectors: []string{}, // Exclude all target vectors
		})
		require.Nil(t, err)

		fullBytes, err := before.MarshalBinary()
		require.Nil(t, err)

		// The optional bytes should be much smaller
		// Full serialization includes: vector(12 bytes) + properties + target vectors + multi vectors
		assert.Less(t, len(optionalBytes), len(fullBytes))

		// Calculate expected savings roughly:
		// - Legacy vector: 3 * 4 = 12 bytes
		// - Properties: ~30+ bytes
		// - Target vectors: 2 * 3 * 4 = 24 bytes + overhead
		// - Multi vectors: 3 * 4 = 12 + 3 * 4 = 12 for multiVec1 + 3 * 4 = 12 for multiVec2 + overhead
		t.Logf("Full bytes: %d, Optional bytes: %d, Savings: %d bytes (%.1f%%)",
			len(fullBytes), len(optionalBytes), len(fullBytes)-len(optionalBytes),
			float64(len(fullBytes)-len(optionalBytes))/float64(len(fullBytes))*100)

		// Verify it can still be deserialized
		after, err := FromBinaryOptionalNetwork(optionalBytes, additional.Properties{Vector: false, NoProps: true, Vectors: []string{}}, nil)
		require.Nil(t, err)
		assert.Equal(t, before.DocID, after.DocID)
		assert.Equal(t, before.ID(), after.ID())
		assert.Equal(t, before.Class(), after.Class())
	})

	t.Run("with NoProps=true but an additional prop excludes properties from serialization", func(t *testing.T) {
		t.Skip("This test currently fails as additional properties aren't being unserialized. Needs fixing.")
		optionalBytes, err := before.MarshalBinaryOptional(additional.Properties{
			ExplainScore: true,
			NoProps:      true,
			Vector:       true,
		})
		require.Nil(t, err)

		fullBytes, err := before.MarshalBinary()
		require.Nil(t, err)

		// The optional bytes should be smaller because properties are excluded
		assert.Less(t, len(optionalBytes), len(fullBytes))

		// Verify it can still be deserialized
		after, err := FromBinaryOptionalNetwork(optionalBytes, additional.Properties{NoProps: true, Vector: true}, nil)
		require.Nil(t, err)
		assert.Equal(t, before.DocID, after.DocID)
		assert.Equal(t, before.ID(), after.ID())
		// Properties should be empty since they were serialized as an empty map
		assert.Empty(t, after.Properties())
		assert.Equal(t, before.ExplainScore(), after.ExplainScore())
	})
}

func TestStorageInvalidObjectMarshalling(t *testing.T) {
	t.Run("invalid className", func(t *testing.T) {
		invalidClassName := make([]byte, maxClassNameLength+1)
		cryptorand.Read(invalidClassName[:])

		invalidObj := FromObject(
			&models.Object{
				Class:              string(invalidClassName),
				CreationTimeUnix:   123456,
				LastUpdateTimeUnix: 56789,
				ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			},
			nil,
			nil,
			nil,
		)

		_, err := invalidObj.MarshalBinary()
		require.ErrorContains(t, err, "could not marshal 'className' max length exceeded")
	})

	t.Run("invalid vector", func(t *testing.T) {
		invalidObj := FromObject(
			&models.Object{
				Class:              "classA",
				CreationTimeUnix:   123456,
				LastUpdateTimeUnix: 56789,
				ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			},
			make([]float32, maxVectorLength+1),
			nil,
			nil,
		)

		_, err := invalidObj.MarshalBinary()
		require.ErrorContains(t, err, "could not marshal 'vector' max length exceeded")
	})

	t.Run("invalid named vector size", func(t *testing.T) {
		invalidObj := FromObject(
			&models.Object{
				Class:              "classA",
				CreationTimeUnix:   123456,
				LastUpdateTimeUnix: 56789,
				ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			},
			nil,
			map[string][]float32{
				"vector1": make([]float32, maxVectorLength+1),
			},
			nil,
		)

		_, err := invalidObj.MarshalBinary()
		require.ErrorContains(t, err, "could not marshal 'vector' max length exceeded")
	})
}

// Test that using the same buffer as source for unmarshalling does not cause problems due to memoy reuse
func TestMemoryReuse(t *testing.T) {
	props := []map[string]interface{}{
		{
			"numberArray":  []interface{}{1.1, 2.1},
			"intArray":     []interface{}{1., 2., 5000.},
			"textArrayUTF": []interface{}{"語", "b"},
			"boolArray":    []interface{}{true, false},
			"textArray":    []interface{}{"hello", ",", "I", "am", "a", "veeery", "long", "Array", "with some text."},
			"ref":          models.MultipleRef{{Beacon: "weaviate://localhost/SomeClass/73f4eb5f-5abf-447a-81ca-74b1dd168247"}},
			"foo":          float64(17),
		},
		{
			"numberArray":  []interface{}{1.4, 6.1},
			"intArray":     []interface{}{4., 3., 9000.},
			"textArrayUTF": []interface{}{"a", "c"},
			"boolArray":    []interface{}{true, true},
			"textArray":    []interface{}{"I", "contain", "other", "text"},
			"ref":          models.MultipleRef{{Beacon: "weaviate://localhost/SomeClass/73f4eb5f-5abf-447a-81ca-74b1dd168248"}},
			"foo":          float64(5),
		},
		{
			"numberArray":  []interface{}{1.4, 6.1, 8.9},
			"intArray":     []interface{}{4., 3., 9000., 1.},
			"textArrayUTF": []interface{}{"a", "c", "d"},
			"boolArray":    []interface{}{true, true, false},
			"textArray":    []interface{}{"I", "contain", "other", "text", "too"},
			"ref":          models.MultipleRef{{Beacon: "weaviate://localhost/SomeClass/73f4eb5f-5abf-447a-81ca-74b1dd168249"}},
			"foo":          float64(9),
		},
	}

	largestSize := 0
	for i, prop := range props {
		obj := models.Object{
			Class:      "something",
			ID:         strfmt.UUID(fmt.Sprintf("73f4eb5f-5abf-447a-81ca-74b1dd16824%v", i)),
			Properties: prop,
		}
		before := FromObject(&obj, nil, nil, nil)
		asBinary, err := before.MarshalBinary()
		require.Nil(t, err)
		if len(asBinary) > largestSize {
			largestSize = len(asBinary)
		}
	}

	reuseableBuff := make([]byte, largestSize)
	afterProps := []map[string]interface{}{}
	for i, beforeProp := range props {
		obj := models.Object{
			Class:      "something",
			ID:         strfmt.UUID(fmt.Sprintf("73f4eb5f-5abf-447a-81ca-74b1dd16824%v", i)),
			Properties: beforeProp,
		}

		propertyPaths := make([][]string, 0, len(beforeProp))
		for j := range beforeProp {
			propertyPaths = append(propertyPaths, []string{j})
		}

		before := FromObject(&obj, nil, nil, nil)
		asBinary, err := before.MarshalBinary()
		require.Nil(t, err)
		reuseableBuff = reuseableBuff[:len(asBinary)]
		copy(reuseableBuff, asBinary)

		afterProp := map[string]interface{}{}
		require.Nil(t, UnmarshalProperties(reuseableBuff, afterProp, propertyPaths))
		afterProps = append(afterProps, afterProp)
	}

	for i, afterProp := range afterProps {
		assert.Equal(t, props[i], afterProp)
	}
}

// TestUnmarshalPropertyArray pins that an array decodes as json.Unmarshal decodes
// it, and that a non-empty one parseCrossRef accepts comes back as its MultipleRef.
// Commas inside strings, objects and nested arrays must reserve no slot.
func TestUnmarshalPropertyArray(t *testing.T) {
	tests := []struct {
		name  string
		array string
	}{
		{name: "empty", array: `[]`},
		{name: "numbers", array: `[1,2.5,-3]`},
		{name: "text_with_commas", array: `["a,b","c,,d",",",""]`},
		{name: "text_with_escaped_quotes", array: `["a\",b","c\\",",d","\\\",\\"]`},
		{name: "text_with_brackets", array: `["[{,","}],","]"]`},
		{name: "text_with_unicode_escape", array: `["\u002c,\""]`},
		{name: "text_with_backslash_runs", array: `["\\\\\",\\\\",","]`},
		{name: "text_starting_with_escaped_quote", array: `["\",,","x"]`},
		{name: "long_text_with_escaped_quote", array: `["` + strings.Repeat("a,", 100) + `\",,","x"]`},
		{name: "object_with_nested_arrays", array: `[{"a":[1,2,3],"b":"x,y"},{"a":[],"c":{"d":[4,5],"e":"]"}}]`},
		{name: "refs", array: `[{"beacon":"weaviate://localhost/A/73f2eb5f-5abf-447a-81ca-74b1dd168247"},{"beacon":"weaviate://localhost/A/x"}]`},
		{name: "ref_with_escaped_beacon", array: `[{"beacon":"weaviate:\/\/localhost\/A\/\u00e4"}]`},
		{name: "ref_with_href_and_class", array: `[{"beacon":"weaviate://localhost/A/x","class":"A","href":"/v1/x"}]`},
		{name: "ref_with_other_key_first", array: `[{"a":1,"beacon":"x"}]`},
		{name: "refs_with_classification", array: `[{"beacon":"weaviate://localhost/A/x","classification":{"overallCount":5,"winningCount":3}},{"beacon":"weaviate://localhost/A/y"}]`},
		{name: "ref_with_null_classification", array: `[{"beacon":"x","classification":null}]`},
		{name: "ref_with_text_classification", array: `[{"beacon":"x","classification":"spam"}]`},
		{name: "ref_with_mistyped_classification", array: `[{"beacon":"x","classification":{"overallCount":"many"}}]`},
		{name: "beacon_not_string", array: `[{"beacon":17}]`},
		{name: "beacon_null", array: `[{"beacon":null}]`},
		{name: "beacon_in_first_element_only", array: `[{"beacon":"x"},{"rssi":-40}]`},
		{name: "beacon_in_later_element_only", array: `[{"rssi":-40},{"beacon":"x","rssi":-41}]`},
		{name: "object_without_beacon", array: `[{"rssi":-41}]`},
		{name: "empty_object", array: `[{}]`},
		{name: "beacon_key_with_escaped_letter", array: `[{"be\u0061con":"x"}]`},
		{name: "beacon_key_fully_escaped", array: `[{"\u0062\u0065\u0061\u0063\u006f\u006e":"x"}]`},
		{name: "beacon_as_value", array: `[{"sku":"beacon"}]`},
		{name: "beacon_as_text", array: `["beacon","x"]`},
		{name: "beacon_in_nested_object", array: `[{"nested":{"beacon":"x"}}]`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var asJSON []interface{}
			require.NoError(t, json.Unmarshal([]byte(tt.array), &asJSON))
			var want interface{} = asJSON
			if refs, err := parseCrossRef(asJSON); err == nil && len(asJSON) > 0 {
				want = refs
			}

			got, err := unmarshalPropertyArray([]byte(tt.array))
			require.NoError(t, err)
			assert.Equal(t, want, got)
			switch got := got.(type) {
			case []interface{}:
				assert.Equal(t, len(got), cap(got))
			case models.MultipleRef:
				assert.Equal(t, len(got), cap(got))
			}
		})
	}
}

// BenchmarkUnmarshalPropertyArray: refs and long text are almost all string
// body, which countArrayEntries must not walk byte by byte. An object array
// without a beacon must skip the reference decode.
func BenchmarkUnmarshalPropertyArray(b *testing.B) {
	refs := make([]string, 3)
	for i := range refs {
		refs[i] = fmt.Sprintf(`{"beacon":"weaviate://localhost/Target/73f2eb5f-5abf-447a-81ca-74b1dd16%04d"}`, i)
	}
	texts := make([]string, 10)
	for i := range texts {
		texts[i] = `"` + strings.Repeat("lorem ipsum, dolor sit amet ", 40) + `"`
	}
	object := `{"sku":"A-1001","color":"red","price":19.99,"sizes":["S","M","L"],"dims":{"w":10,"h":20}}`
	longTextObject := `{"title":"t","body":"` + strings.Repeat("lorem ipsum dolor sit amet ", 400) + `"}`
	tests := []struct {
		name  string
		array []byte
	}{
		{name: "refs3", array: []byte("[" + strings.Join(refs, ",") + "]")},
		{name: "long_text10", array: []byte("[" + strings.Join(texts, ",") + "]")},
		{name: "object1", array: []byte("[" + object + "]")},
		{name: "long_text_object1", array: []byte("[" + longTextObject + "]")},
	}
	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := unmarshalPropertyArray(tt.array); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

var extractionBenchmarkProps = map[string]interface{}{
	"name":   "some long string",
	"second": "other very long string",
	"number": float64(17),
	"bool":   false,
	"array":  []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"},
}

func BenchmarkUnmarshalPropertiesFullObject(b *testing.B) {
	benchmarkExtraction(b, extractionBenchmarkProps, nil)
}

func BenchmarkUnmarshalPropertiesExplicitOnlySome(b *testing.B) {
	benchmarkExtraction(b, extractionBenchmarkProps, []string{"name", "second"})
}

func BenchmarkUnmarshalPropertiesExplicitAll(b *testing.B) {
	benchmarkExtraction(b, extractionBenchmarkProps, []string{"name", "second", "number", "bool", "array"})
}

// BenchmarkUnmarshalPropertiesReferences decodes references as MultiObjectByID
// does, through UnmarshalProperties and enrichSchemaTypes.
func BenchmarkUnmarshalPropertiesReferences(b *testing.B) {
	for _, n := range []int{1, 10, 100} {
		refs := make(models.MultipleRef, n)
		for i := range refs {
			refs[i] = &models.SingleRef{Beacon: strfmt.URI(fmt.Sprintf("weaviate://localhost/Target/73f2eb5f-5abf-447a-81ca-74b1dd%06d", i))}
		}
		b.Run(fmt.Sprintf("refs=%d", n), func(b *testing.B) {
			benchmarkExtraction(b, map[string]interface{}{"title": "some title", "hasRef": refs}, []string{"title", "hasRef"})
		})
	}
}

func benchmarkExtraction(b *testing.B, beforeProps map[string]interface{}, propStrings []string) {
	before := FromObject(
		&models.Object{
			Class:            "MyFavoriteClass",
			CreationTimeUnix: 123456,
			ID:               "73f2eb5f-5abf-447a-81ca-74b1dd168247",
			Properties:       beforeProps,
		},
		nil,
		nil,
		nil,
	)
	before.DocID = 7
	var props *PropertyExtraction

	if len(propStrings) > 0 {
		propertyPaths := make([][]string, len(propStrings))
		for i, prop := range propStrings {
			propertyPaths[i] = []string{prop}
		}

		props = &PropertyExtraction{
			PropertyPaths: propertyPaths,
		}
	}

	asBinary, err := before.MarshalBinary()
	require.Nil(b, err)

	b.ReportAllocs()
	b.ResetTimer()

	for n := 0; n < b.N; n++ {
		after, err := FromBinaryOptionalNetwork(asBinary, additional.Properties{}, props)
		require.Nil(b, err)
		require.NotNil(b, after)
	}
}

func TestObjectsByDocID(t *testing.T) {
	// the main variable is the input length here which has an effect on chunking
	// and parallelization
	tests := []struct {
		name     string
		inputIDs []uint64
		// there is no flag for expected output as that is deterministic based on
		// the doc ID, we use a convention for the UUID and set a specific prop
		// exactly to the doc ID.
	}{
		{
			name:     "1 object - sequential code path",
			inputIDs: []uint64{0},
		},
		{
			name:     "2 objects - concurrent code path",
			inputIDs: []uint64{0, 1},
		},
		{
			name:     "10 objects - consecutive from beginning",
			inputIDs: []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
		},
		{
			name: "30 objects - consecutive from beginning",
			inputIDs: []uint64{
				0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
				17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29,
			},
		},
		{
			name:     "100 objects - random - should perfectly match to divide into groups",
			inputIDs: pickRandomIDsBetween(0, 1000, 100),
		},
		{
			name:     "99 objects - random - uneven groups slightly below perfect chunk size",
			inputIDs: pickRandomIDsBetween(0, 1000, 99),
		},
		{
			name:     "101 objects - random - uneven groups slightly above perfect chunk size",
			inputIDs: pickRandomIDsBetween(0, 1000, 101),
		},
		{
			name:     "117 objects - random - because why not",
			inputIDs: pickRandomIDsBetween(0, 1000, 117),
		},
	}

	logger, _ := test.NewNullLogger()

	bucket := genFakeBucket(t, 1000)

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			res, err := ObjectsByDocID(context.Background(), bucket, test.inputIDs, additional.Properties{}, nil, logger)
			require.Nil(t, err)
			require.Len(t, res, len(test.inputIDs))

			for i, obj := range res {
				expectedDocID := test.inputIDs[i]
				assert.Equal(t, expectedDocID, uint64(obj.Properties().(map[string]any)["i"].(float64)))
				expectedUUID := strfmt.UUID(fmt.Sprintf("73f2eb5f-5abf-447a-81ca-74b1dd1%05d", expectedDocID))
				assert.Equal(t, expectedUUID, obj.ID())
			}
		})
	}
}

func TestObjectsByDocIDWithDists(t *testing.T) {
	logger, _ := test.NewNullLogger()
	bucket := genFakeBucket(t, 10) // doc IDs 0..9 exist, anything above is missing

	tests := []struct {
		name      string
		ids       []uint64
		dists     []float32
		wantIDs   []uint64
		wantDists []float32
	}{
		{
			name:      "nothing missing",
			ids:       []uint64{3, 1, 2},
			dists:     []float32{0.1, 0.2, 0.3},
			wantIDs:   []uint64{3, 1, 2},
			wantDists: []float32{0.1, 0.2, 0.3},
		},
		{
			name:      "missing best hit shifts nothing",
			ids:       []uint64{42, 1, 2},
			dists:     []float32{0.1, 0.2, 0.3},
			wantIDs:   []uint64{1, 2},
			wantDists: []float32{0.2, 0.3},
		},
		{
			name:      "missing in the middle",
			ids:       []uint64{0, 42, 2, 43, 4},
			dists:     []float32{0.1, 0.2, 0.3, 0.4, 0.5},
			wantIDs:   []uint64{0, 2, 4},
			wantDists: []float32{0.1, 0.3, 0.5},
		},
		{
			name:      "single id, sequential path, missing",
			ids:       []uint64{42},
			dists:     []float32{0.1},
			wantIDs:   []uint64{},
			wantDists: []float32{},
		},
		{
			name:      "everything missing",
			ids:       []uint64{42, 43},
			dists:     []float32{0.1, 0.2},
			wantIDs:   []uint64{},
			wantDists: []float32{},
		},
		{
			name:      "empty",
			ids:       []uint64{},
			dists:     []float32{},
			wantIDs:   []uint64{},
			wantDists: []float32{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			objs, dists, err := ObjectsByDocIDWithDists(context.Background(), bucket, tc.ids, tc.dists,
				additional.Properties{}, nil, logger)
			require.NoError(t, err)
			require.Len(t, objs, len(tc.wantIDs))
			require.Equal(t, tc.wantDists, dists)
			for i, obj := range objs {
				assert.Equal(t, tc.wantIDs[i], obj.DocID, "object at position %d", i)
			}
		})
	}

	t.Run("length mismatch is an error, not a truncation", func(t *testing.T) {
		_, _, err := ObjectsByDocIDWithDists(context.Background(), bucket, []uint64{0, 1, 2}, []float32{0.1},
			additional.Properties{}, nil, logger)
		require.Error(t, err)
	})
}

func TestObjectsByDocIDWorkersFollowBudget(t *testing.T) {
	logger, _ := test.NewNullLogger()
	// a GOMAXPROCS change after package init must still move the unbudgeted fan-out
	orig := runtime.GOMAXPROCS(0)
	runtime.GOMAXPROCS(orig + 1)
	t.Cleanup(func() { runtime.GOMAXPROCS(orig) })
	fallback := 2 * (orig + 1)
	ids := make([]uint64, 3*fallback)
	for i := range ids {
		ids[i] = uint64(i)
	}

	tests := []struct {
		name       string
		ctx        context.Context
		wantChunks int
		withEmpty  bool
	}{
		{name: "no budget fans out at twice GOMAXPROCS", ctx: context.Background(), wantChunks: fallback},
		{name: "budget of 2", ctx: concurrency.CtxWithBudget(context.Background(), 2), wantChunks: 2},
		{name: "budget above the fallback is capped", ctx: concurrency.CtxWithBudget(context.Background(), 10*fallback), wantChunks: fallback},
		{name: "with empties, budget of 2", ctx: concurrency.CtxWithBudget(context.Background(), 2), wantChunks: 2, withEmpty: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bucket := genFakeBucket(t, uint64(len(ids)))
			fetch := ObjectsByDocID
			if tt.withEmpty {
				fetch = ObjectsByDocIDWithEmpty
			}

			res, err := fetch(tt.ctx, bucket, ids, additional.Properties{}, nil, logger)
			require.NoError(t, err)
			require.Len(t, res, len(ids))
			for i, obj := range res {
				assert.Equal(t, ids[i], uint64(obj.Properties().(map[string]any)["i"].(float64)))
			}
			assert.Equal(t, int32(tt.wantChunks), bucket.classNameCalls.Load())
		})
	}
}

func TestObjectsByDocIDSharedView(t *testing.T) {
	logger, _ := test.NewNullLogger()

	tests := []struct {
		name     string
		inputIDs []uint64
	}{
		{name: "1 object - sequential code path", inputIDs: []uint64{0}},
		{name: "2 objects - concurrent code path", inputIDs: []uint64{0, 1}},
		{name: "100 objects - concurrent code path", inputIDs: pickRandomIDsBetween(0, 1000, 100)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bucket := genFakeBucket(t, 1000)

			res, err := ObjectsByDocID(context.Background(), bucket, tt.inputIDs, additional.Properties{}, nil, logger)
			require.NoError(t, err)
			require.Len(t, res, len(tt.inputIDs))

			// a single consistent view is acquired and released for the whole
			// batch, regardless of the number of objects or parallel chunks
			assert.Equal(t, 1, bucket.views)
			assert.Equal(t, 1, bucket.released)

			for i, obj := range res {
				expectedDocID := tt.inputIDs[i]
				assert.Equal(t, expectedDocID, uint64(obj.Properties().(map[string]any)["i"].(float64)))
			}
		})
	}
}

func TestObjectsByDocIDSharedViewReleasedOnError(t *testing.T) {
	logger, _ := test.NewNullLogger()

	for _, name := range []string{"sequential code path", "concurrent code path"} {
		t.Run(name, func(t *testing.T) {
			ids := []uint64{0}
			if name == "concurrent code path" {
				ids = pickRandomIDsBetween(0, 1000, 100)
			}

			bucket := genFakeBucket(t, 1000)
			bucket.lookupErr = fmt.Errorf("boom")

			_, err := ObjectsByDocID(context.Background(), bucket, ids, additional.Properties{}, nil, logger)
			require.Error(t, err)

			// the view is still released exactly once when a lookup fails mid-batch
			assert.Equal(t, 1, bucket.views)
			assert.Equal(t, 1, bucket.released)
		})
	}
}

func TestObjectsByDocIDEmptyBatch(t *testing.T) {
	logger, _ := test.NewNullLogger()
	bucket := genFakeBucket(t, 1000)

	res, err := ObjectsByDocID(context.Background(), bucket, nil, additional.Properties{}, nil, logger)
	require.NoError(t, err)
	require.Empty(t, res)

	// an empty batch acquires no consistent view
	assert.Equal(t, 0, bucket.views)
	assert.Equal(t, 0, bucket.released)
}

func TestObjectsByDocIDNilBucket(t *testing.T) {
	logger, _ := test.NewNullLogger()
	_, err := ObjectsByDocID(context.Background(), nil, []uint64{0}, additional.Properties{}, nil, logger)
	require.Error(t, err)
}

func TestSkipMissingObjects(t *testing.T) {
	bucket := genFakeBucket(t, 1000)
	logger, _ := test.NewNullLogger()
	ids := pickRandomIDsBetween(0, 1000, 100)
	ids = append(ids, 1001, 1002, 1003)
	objs, err := objectsByDocIDParallel(context.Background(), bucket, ids, additional.Properties{}, nil, logger)
	require.Nil(t, err)
	require.Len(t, objs, 100)
	for _, obj := range objs {
		require.NotNil(t, obj)
	}
}

func TestIterateThroughVectorDimensions(t *testing.T) {
	for _, tt := range []struct {
		name   string
		object Object

		expect map[string]int
	}{
		{
			name:   "empty",
			object: Object{},
			expect: map[string]int{},
		},
		{
			name: "legacy",
			object: Object{
				Vector: make([]float32, 100),
			},
			expect: map[string]int{
				"": 100,
			},
		},
		{
			name: "named",
			object: Object{
				Vectors: map[string][]float32{
					"vec1": make([]float32, 100),
					"vec2": make([]float32, 200),
				},
			},
			expect: map[string]int{
				"vec1": 100,
				"vec2": 200,
			},
		},
		{
			name: "multi",
			object: Object{
				MultiVectors: map[string][][]float32{
					"vec1": {
						make([]float32, 100),
						make([]float32, 200),
						make([]float32, 300),
					},
					"vec2": {
						make([]float32, 400),
						make([]float32, 500),
					},
				},
			},
			expect: map[string]int{
				"vec1": 600,
				"vec2": 900,
			},
		},
		{
			name: "mixed",
			object: Object{
				Vector: make([]float32, 100),
				Vectors: map[string][]float32{
					"vec1": make([]float32, 200),
					"vec2": make([]float32, 300),
				},
				MultiVectors: map[string][][]float32{
					"vec3": {
						make([]float32, 400),
					},
					"vec4": {
						make([]float32, 500),
					},
				},
			},
			expect: map[string]int{
				"":     100,
				"vec1": 200,
				"vec2": 300,
				"vec3": 400,
				"vec4": 500,
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			captured := map[string]int{}
			err := tt.object.IterateThroughVectorDimensions(func(targetVector string, dims int) error {
				captured[targetVector] += dims
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, tt.expect, captured)
		})
	}
}

func BenchmarkObjectsByDocID(b *testing.B) {
	bucket := genFakeBucket(b, 10000)
	logger, _ := test.NewNullLogger()
	ids := pickRandomIDsBetween(0, 10000, 100)

	tests := []struct {
		concurrent bool
		amount     int
	}{
		{concurrent: true, amount: 1},
		{concurrent: false, amount: 1},
		{concurrent: true, amount: 2},
		{concurrent: false, amount: 2},
		{concurrent: true, amount: 10},
		{concurrent: false, amount: 10},
		{concurrent: true, amount: 100},
		{concurrent: false, amount: 100},
	}
	b.ResetTimer()

	for _, tt := range tests {
		b.Run(fmt.Sprintf("Concurrent: %v with amount: %v", tt.concurrent, tt.amount), func(t *testing.B) {
			for i := 0; i < b.N; i++ {
				if tt.concurrent {
					_, err := objectsByDocIDParallel(context.Background(), bucket, ids[:tt.amount], additional.Properties{}, nil, logger)
					require.Nil(t, err)

				} else {
					_, err := objectsByDocIDSequential(bucket, ids[:tt.amount], additional.Properties{}, nil)
					require.Nil(t, err)
				}
			}
		})
	}
}

func intsToBytes(ints ...uint64) []byte {
	byteOps := byteops.NewReadWriter(make([]byte, len(ints)*8))
	for _, i := range ints {
		byteOps.WriteUint64(i)
	}
	return byteOps.Buffer
}

func FuzzObjectGet(f *testing.F) {
	maxSize := uint64(9999)
	logger, _ := test.NewNullLogger()
	bucket := genFakeBucket(f, maxSize)

	readTests := []struct {
		ids []uint64
	}{
		{ids: []uint64{0}},
		{ids: []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}},
		{ids: pickRandomIDsBetween(0, 1000, 100)},
	}
	for _, tc := range readTests {
		f.Add(intsToBytes(tc.ids...)) // Use f.Add to provide a seed corpus
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 || len(data)%8 != 0 {
			return
		}
		ids := make([]uint64, len(data)/8)
		for i := 0; i < len(ids); i++ {
			ids[i] = binary.LittleEndian.Uint64(data[i*8 : (i+1)*8])
			if ids[i] >= maxSize {
				return
			}
		}

		res, err := ObjectsByDocID(context.Background(), bucket, ids, additional.Properties{}, nil, logger)
		require.Nil(t, err)
		require.Len(t, res, len(ids))
		for i, obj := range res {
			expectedDocID := ids[i]
			assert.Equal(t, expectedDocID, uint64(obj.Properties().(map[string]any)["i"].(float64)))
			expectedUUID := strfmt.UUID(fmt.Sprintf("73f2eb5f-5abf-447a-81ca-74b1dd1%05d", expectedDocID))
			assert.Equal(t, expectedUUID, obj.ID())
		}
	})
}

type fakeBucket struct {
	objects map[uint64][]byte
	// views and released count how often a consistent view is acquired and
	// released for a batch.
	views    int
	released int
	// lookupErr, when set, makes every lookup fail, simulating an error
	// mid-batch.
	lookupErr error
	// classNameCalls counts fetch chunks, since each chunk reads the class name once.
	classNameCalls atomic.Int32
}

func (f *fakeBucket) SecondaryViewLookup() (secondaryLookup, func()) {
	f.views++
	return f.GetBySecondaryWithBuffer, func() { f.released++ }
}

func (f *fakeBucket) GetBySecondary(ctx context.Context, indexID int, docIDBytes []byte) ([]byte, error) {
	res, _, err := f.GetBySecondaryWithBuffer(ctx, indexID, docIDBytes, []byte{})
	return res, err
}

func (f *fakeBucket) GetBySecondaryWithBuffer(ctx context.Context, indexID int, docIDBytes []byte, lsmBuf []byte) ([]byte, []byte, error) {
	if f.lookupErr != nil {
		return nil, nil, f.lookupErr
	}
	docID := binary.LittleEndian.Uint64(docIDBytes)
	objBytes, ok := f.objects[docID]
	if !ok {
		return nil, nil, nil
	}
	if len(lsmBuf) < len(objBytes) {
		lsmBuf = make([]byte, len(objBytes))
	}

	copy(lsmBuf, objBytes)
	return lsmBuf[:len(objBytes)], lsmBuf, nil
}

func (f *fakeBucket) ClassName() (string, error) {
	f.classNameCalls.Add(1)
	return "MyClass", nil
}

func genFakeBucket(t testing.TB, maxSize uint64) *fakeBucket {
	bucket := &fakeBucket{objects: map[uint64][]byte{}}
	for i := uint64(0); i < maxSize; i++ {
		obj := New(i)
		obj.SetProperties(map[string]any{"i": i, "foo": strings.Repeat("bar", int(i))})
		obj.SetClass("MyClass")
		obj.SetID(strfmt.UUID(fmt.Sprintf("73f2eb5f-5abf-447a-81ca-74b1dd1%05d", i)))
		objBytes, err := obj.MarshalBinary()
		require.Nil(t, err)
		bucket.objects[i] = objBytes
	}

	return bucket
}

func TestDocIDAndTimeFromBinary_Errors(t *testing.T) {
	t.Run("input too short returns error", func(t *testing.T) {
		for _, length := range []int{0, 1, 10, 41} {
			input := make([]byte, length)
			_, _, err := DocIDAndTimeFromBinary(input)
			require.Error(t, err, "expected error for input length %d", length)
			assert.Contains(t, err.Error(), "binary data too short")
		}
	})

	t.Run("unsupported marshaller version returns error", func(t *testing.T) {
		input := make([]byte, 42)
		input[0] = 2 // version 2 is unsupported
		_, _, err := DocIDAndTimeFromBinary(input)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported binary marshaller version 2")
	})

	t.Run("version 0 returns error", func(t *testing.T) {
		input := make([]byte, 42)
		input[0] = 0
		_, _, err := DocIDAndTimeFromBinary(input)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported binary marshaller version 0")
	})
}

func TestPatchDocID(t *testing.T) {
	obj := FromObject(
		&models.Object{
			Class:              "MyFavoriteClass",
			CreationTimeUnix:   123456,
			LastUpdateTimeUnix: 56789,
			ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
			Properties:         map[string]interface{}{"name": "MyName"},
		},
		[]float32{1, 2, 0.7},
		map[string][]float32{"vector1": {1, 2, 3}},
		nil,
	)
	obj.DocID = 7

	asBinary, err := obj.MarshalBinary()
	require.NoError(t, err)

	require.NoError(t, PatchDocID(asBinary, 42))

	gotID, err := DocIDFromBinary(asBinary)
	require.NoError(t, err)
	assert.Equal(t, uint64(42), gotID)

	obj.DocID = 42
	expected, err := obj.MarshalBinary()
	require.NoError(t, err)
	assert.Equal(t, expected, asBinary)

	decoded, err := FromBinaryNetwork(asBinary)
	require.NoError(t, err)
	assert.Equal(t, uint64(42), decoded.DocID)
	assert.Equal(t, obj.ID(), decoded.ID())
}

func TestPatchDocID_Errors(t *testing.T) {
	t.Run("too short", func(t *testing.T) {
		require.Error(t, PatchDocID(make([]byte, 8), 1))
	})

	t.Run("unsupported version", func(t *testing.T) {
		buf := make([]byte, 9)
		buf[0] = 2
		require.Error(t, PatchDocID(buf, 1))
	})
}

func pickRandomIDsBetween(start, end uint64, count int) []uint64 {
	ids := make([]uint64, count)
	for i := 0; i < count; i++ {
		ids[i] = start + uint64(rand.Intn(int(end-start)))
	}
	return ids
}

func TestStorageObjectRemoveTargetVector(t *testing.T) {
	tests := []struct {
		name             string
		vectors          map[string][]float32
		multiVectors     map[string][][]float32
		targetVector     string
		wantChanged      bool
		wantVectors      []string
		wantMultiVectors []string
	}{
		{
			name:             "removes a regular vector",
			vectors:          map[string][]float32{"foo": {1, 2}, "bar": {3, 4}},
			targetVector:     "foo",
			wantChanged:      true,
			wantVectors:      []string{"bar"},
			wantMultiVectors: []string{},
		},
		{
			name:             "removes a multi vector",
			multiVectors:     map[string][][]float32{"mv": {{1, 2}}, "keep": {{3, 4}}},
			targetVector:     "mv",
			wantChanged:      true,
			wantVectors:      []string{},
			wantMultiVectors: []string{"keep"},
		},
		{
			name:             "absent name is a no-op",
			vectors:          map[string][]float32{"foo": {1}},
			multiVectors:     map[string][][]float32{"mv": {{2}}},
			targetVector:     "missing",
			wantChanged:      false,
			wantVectors:      []string{"foo"},
			wantMultiVectors: []string{"mv"},
		},
		{
			name:             "nil maps are a no-op",
			targetVector:     "foo",
			wantChanged:      false,
			wantVectors:      []string{},
			wantMultiVectors: []string{},
		},
	}

	vectorKeys := func(m map[string][]float32) []string {
		out := make([]string, 0, len(m))
		for k := range m {
			out = append(out, k)
		}
		return out
	}
	multiVectorKeys := func(m map[string][][]float32) []string {
		out := make([]string, 0, len(m))
		for k := range m {
			out = append(out, k)
		}
		return out
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := &Object{Vectors: tt.vectors, MultiVectors: tt.multiVectors}

			assert.Equal(t, tt.wantChanged, o.RemoveTargetVector(tt.targetVector))
			assert.ElementsMatch(t, tt.wantVectors, vectorKeys(o.Vectors))
			assert.ElementsMatch(t, tt.wantMultiVectors, multiVectorKeys(o.MultiVectors))

			assert.False(t, o.RemoveTargetVector(tt.targetVector))
		})
	}
}

func TestStorageObjectRemoveTargetVectorRoundTrip(t *testing.T) {
	before := FromObject(
		&models.Object{
			Class: "DropClass",
			ID:    strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
		},
		nil,
		map[string][]float32{"keep": {1, 2, 3}, "drop": {4, 5, 6}},
		map[string][][]float32{"mvkeep": {{7, 8}}, "mvdrop": {{9, 10}}},
	)
	before.DocID = 1

	asBinary, err := before.MarshalBinary()
	require.NoError(t, err)

	obj, err := FromBinaryDisk(asBinary, "DropClass")
	require.NoError(t, err)

	require.True(t, obj.RemoveTargetVector("drop"))
	require.True(t, obj.RemoveTargetVector("mvdrop"))
	require.False(t, obj.RemoveTargetVector("drop"))

	stripped, err := obj.MarshalBinary()
	require.NoError(t, err)

	after, err := FromBinaryDisk(stripped, "DropClass")
	require.NoError(t, err)

	vectorKeys := func(m map[string][]float32) []string {
		out := make([]string, 0, len(m))
		for k := range m {
			out = append(out, k)
		}
		return out
	}
	multiVectorKeys := func(m map[string][][]float32) []string {
		out := make([]string, 0, len(m))
		for k := range m {
			out = append(out, k)
		}
		return out
	}

	assert.ElementsMatch(t, []string{"keep"}, vectorKeys(after.Vectors))
	assert.ElementsMatch(t, []string{"mvkeep"}, multiVectorKeys(after.MultiVectors))
	assert.ElementsMatch(t, after.Vectors["keep"], []float32{1, 2, 3})
	assert.ElementsMatch(t, after.MultiVectors["mvkeep"], [][]float32{{7, 8}})

	assert.False(t, after.RemoveTargetVector("drop"))
	assert.False(t, after.RemoveTargetVector("mvdrop"))
}

func TestMultiVectorFromBinary_MissingVector(t *testing.T) {
	for _, tc := range []struct {
		name         string
		vectors      map[string][]float32
		multiVectors map[string][][]float32
	}{
		{name: "other multi vectors", multiVectors: map[string][][]float32{"other": {{1, 2}}}},
		{name: "only single vectors", vectors: map[string][]float32{"title": {1, 2}}},
		{name: "no vectors"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj := FromObject(&models.Object{Class: "C", ID: strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247")},
				nil, tc.vectors, tc.multiVectors)
			data, err := obj.MarshalBinary()
			require.NoError(t, err)

			_, err = MultiVectorFromBinary(data, "colbert")
			var notFound ErrTargetVectorNotFound
			require.ErrorAs(t, err, &notFound)
			require.Equal(t, "colbert", notFound.TargetVector)
		})
	}
}

func TestObjectArrayWithBeaconKeyRoundTrips(t *testing.T) {
	const className = "C"
	cases := []struct {
		name    string
		devices []interface{}
	}{
		{
			name:    "text_classification",
			devices: []interface{}{map[string]interface{}{"beacon": "abc", "classification": "spam", "rssi": float64(-41)}},
		},
		{
			name:    "mistyped_classification_object",
			devices: []interface{}{map[string]interface{}{"beacon": "abc", "classification": map[string]interface{}{"overallCount": "many"}, "rssi": float64(-41)}},
		},
		{
			name:    "other_keys",
			devices: []interface{}{map[string]interface{}{"beacon": "abc", "rssi": float64(-41)}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := FromObject(&models.Object{
				Class:      className,
				ID:         strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247"),
				Properties: map[string]interface{}{"devices": tc.devices},
			}, nil, nil, nil)
			asBinary, err := before.MarshalBinary()
			require.NoError(t, err)

			pe := NewPropExtraction()
			pe.Add("devices")
			for name, decode := range map[string]func() (*Object, error){
				"json": func() (*Object, error) { return FromBinaryDisk(asBinary, className) },
				"stored": func() (*Object, error) {
					return FromBinaryDiskWithProps(asBinary, className, StoredPropertiesExtraction())
				},
				"listed": func() (*Object, error) { return FromBinaryDiskWithProps(asBinary, className, pe) },
			} {
				after, err := decode()
				require.NoError(t, err, name)
				assert.Equal(t, tc.devices, after.Properties().(map[string]interface{})["devices"], name)
			}
		})
	}
}
