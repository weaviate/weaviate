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

package shared

import (
	"encoding/binary"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/searchparams"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

func Test_objectListPayload_Marshal(t *testing.T) {
	now := time.Now()
	vec1 := []float32{1, 2, 3, 4, 5}
	vec2 := []float32{10, 20, 30, 40, 50}
	id1 := strfmt.UUID("c6f85bf5-c3b7-4c1d-bd51-e899f9605336")
	id2 := strfmt.UUID("88750a99-a72d-46c2-a582-89f02654391d")

	for _, tt := range []struct {
		method string
		objs   []*storobj.Object
		assert func(t *testing.T, in, out []*storobj.Object)
	}{
		{
			method: MethodGet,
			objs: []*storobj.Object{
				{
					MarshallerVersion: 1,
					Object: models.Object{
						ID:                 id1,
						Class:              "SomeClass",
						CreationTimeUnix:   now.UnixMilli(),
						LastUpdateTimeUnix: now.Add(time.Hour).UnixMilli(), // time-traveling ;)
						Properties: map[string]interface{}{
							"propA":    "this is prop A",
							"propB":    "this is prop B",
							"someDate": now.Format(time.RFC3339Nano),
							"aNumber":  1e+06,
							"crossRef": models.MultipleRef{
								crossref.NewLocalhost("OtherClass", id1).
									SingleRef(),
							},
						},
						Additional: map[string]interface{}{
							"score": 0.055465422484,
						},
					},
					Vector:    vec1,
					VectorLen: 5,
				},
				nil,
				{
					MarshallerVersion: 1,
					Object: models.Object{
						ID:                 id2,
						Class:              "SomeClass",
						CreationTimeUnix:   now.UnixMilli(),
						LastUpdateTimeUnix: now.Add(time.Hour).UnixMilli(), // time-traveling ;)
						Properties: map[string]interface{}{
							"propA":    "this is prop A",
							"propB":    "this is prop B",
							"someDate": now.Format(time.RFC3339Nano),
							"aNumber":  1e+06,
							"crossRef": models.MultipleRef{
								crossref.NewLocalhost("OtherClass", id2).
									SingleRef(),
							},
						},
						Additional: map[string]interface{}{
							"score": 0.055465422484,
						},
					},
					Vector:    vec2,
					VectorLen: 5,
				},
			},
			assert: func(t *testing.T, in, out []*storobj.Object) {
				assert.Len(t, out, 2)
				assert.EqualValues(t, in[0].Object, out[0].Object)
				assert.EqualValues(t, in[0].ID(), out[0].ID())
				assert.EqualValues(t, in[2].Object, out[1].Object)
				assert.EqualValues(t, in[2].ID(), out[1].ID())
			},
		},
		{
			method: MethodPut,
			objs: []*storobj.Object{
				{
					MarshallerVersion: 1,
					Object: models.Object{
						ID:                 id1,
						Class:              "SomeClass",
						CreationTimeUnix:   now.UnixMilli(),
						LastUpdateTimeUnix: now.Add(time.Hour).UnixMilli(), // time-traveling ;)
						Properties: map[string]interface{}{
							"propA":    "this is prop A",
							"propB":    "this is prop B",
							"someDate": now.Format(time.RFC3339Nano),
							"aNumber":  1e+06,
							"crossRef": models.MultipleRef{
								crossref.NewLocalhost("OtherClass", id1).
									SingleRef(),
							},
						},
						Additional: map[string]interface{}{
							"score": 0.055465422484,
						},
						Vector: vec1,
					},
					Vector:    vec1,
					VectorLen: 5,
				},
			},
			assert: func(t *testing.T, in, out []*storobj.Object) {
				assert.Len(t, out, 1)
				assert.EqualValues(t, in[0].Object, out[0].Object)
				assert.EqualValues(t, in[0].ID(), out[0].ID())
			},
		},
	} {
		t.Run(tt.method, func(t *testing.T) {
			payload := objectListPayload{}
			b, err := payload.Marshal(tt.objs, tt.method)
			require.Nil(t, err)

			received, err := payload.Unmarshal(b, tt.method)
			require.Nil(t, err)
			tt.assert(t, tt.objs, received)
		})
	}
}

type searchParamsPayloadOld struct{}

func (p searchParamsPayloadOld) Marshal(vector []float32, targetVector string, limit int,
	filter *filters.LocalFilter, keywordRanking *searchparams.KeywordRanking,
	sort []filters.Sort, cursor *filters.Cursor, groupBy *searchparams.GroupBy,
	addP additional.Properties,
) ([]byte, error) {
	type params struct {
		SearchVector   []float32                    `json:"searchVector"`
		TargetVector   string                       `json:"targetVector"`
		Limit          int                          `json:"limit"`
		Filters        *filters.LocalFilter         `json:"filters"`
		KeywordRanking *searchparams.KeywordRanking `json:"keywordRanking"`
		Sort           []filters.Sort               `json:"sort"`
		Cursor         *filters.Cursor              `json:"cursor"`
		GroupBy        *searchparams.GroupBy        `json:"groupBy"`
		Additional     additional.Properties        `json:"additional"`
	}

	par := params{vector, targetVector, limit, filter, keywordRanking, sort, cursor, groupBy, addP}
	return json.Marshal(par)
}

func (p searchParamsPayloadOld) Unmarshal(in []byte) ([]float32, string, float32, int,
	*filters.LocalFilter, *searchparams.KeywordRanking, []filters.Sort,
	*filters.Cursor, *searchparams.GroupBy, additional.Properties, error,
) {
	type searchParametersPayload struct {
		SearchVector   []float32                    `json:"searchVector"`
		TargetVector   string                       `json:"targetVector"`
		Distance       float32                      `json:"distance"`
		Limit          int                          `json:"limit"`
		Filters        *filters.LocalFilter         `json:"filters"`
		KeywordRanking *searchparams.KeywordRanking `json:"keywordRanking"`
		Sort           []filters.Sort               `json:"sort"`
		Cursor         *filters.Cursor              `json:"cursor"`
		GroupBy        *searchparams.GroupBy        `json:"groupBy"`
		Additional     additional.Properties        `json:"additional"`
	}
	var par searchParametersPayload
	err := json.Unmarshal(in, &par)
	return par.SearchVector, par.TargetVector, par.Distance, par.Limit,
		par.Filters, par.KeywordRanking, par.Sort, par.Cursor, par.GroupBy, par.Additional, err
}

// This tests the backward compatibility of the searchParamsPayload with the old version in 1.25 and before (copied from the old code above)
func TestBackwardCompatibilitySearch(t *testing.T) {
	payload := searchParamsPayload{}
	tests := []struct {
		SearchVectors []models.Vector
		Targets       []string
		compatible    bool
	}{
		{
			SearchVectors: []models.Vector{[]float32{1, 2, 3}, []float32{4, 5, 6}},
			Targets:       []string{"target1", "target2"},
			compatible:    false,
		},
		{
			SearchVectors: []models.Vector{[]float32{1, 2, 3}},
			Targets:       []string{"target1"},
			compatible:    true,
		},
	}

	for _, tt := range tests {
		t.Run("test", func(t *testing.T) {
			b126, err := payload.Marshal(tt.SearchVectors, tt.Targets, 0.7, 10, nil, nil, nil, nil, nil, additional.Properties{}, nil, nil, nil, nil)
			require.Nil(t, err)

			vecs, targets, _, _, _, _, _, _, _, _, _, _, _, _, err := payload.Unmarshal(b126)
			require.Nil(t, err)
			assert.Equal(t, tt.SearchVectors, vecs)
			assert.Equal(t, tt.Targets, targets)

			if tt.compatible {
				payloadOld := searchParamsPayloadOld{}
				b125, err := payloadOld.Marshal(tt.SearchVectors[0].([]float32), tt.Targets[0], 10, nil, nil, nil, nil, nil, additional.Properties{})
				require.Nil(t, err)
				vecsOld, targetsOld, _, _, _, _, _, _, _, _, err := payloadOld.Unmarshal(b126)
				require.Nil(t, err)
				assert.Equal(t, tt.SearchVectors[0], vecsOld)
				assert.Equal(t, tt.Targets[0], targetsOld)

				vecs, targets, _, _, _, _, _, _, _, _, _, _, hnswEf, _, err := payload.Unmarshal(b125)
				assert.Nil(t, hnswEf)
				require.Nil(t, err)
				assert.Equal(t, tt.SearchVectors, vecs)
				assert.Equal(t, tt.Targets, targets)

			}
		})
	}
}

func TestSearchParamsPayloadRoundTripsHNSWEF(t *testing.T) {
	ef := 64
	payload := searchParamsPayload{}
	body, err := payload.Marshal(
		[]models.Vector{[]float32{1, 2, 3}},
		[]string{"default"},
		0.2, 10, nil, nil, nil, nil, nil,
		additional.Properties{}, nil, nil, &ef, nil,
	)
	require.NoError(t, err)
	assert.Contains(t, string(body), `"hnswEf":64`)

	_, _, _, _, _, _, _, _, _, _, _, _, got, _, err := payload.Unmarshal(body)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, 64, *got)

	// A payload from a node that does not know about search-time ef leaves it unset.
	legacy := []byte(`{"searchVector":[1,2,3],"targetVector":"default","limit":10}`)
	_, _, _, _, _, _, _, _, _, _, _, _, got, _, err= payload.Unmarshal(legacy)
	require.NoError(t, err)
	assert.Nil(t, got)
}
func Test_searchParametersPayload_VectorIndexParams(t *testing.T) {
	p := searchParamsPayload{}
	tests := []struct {
		name   string
		in     *searchparams.VectorIndexParams
		hasKey bool
	}{
		{"nil omitted", nil, false},
		{"ef set", &searchparams.VectorIndexParams{EF: 800}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, err := p.Marshal([]models.Vector{[]float32{1, 2, 3}}, []string{"t"}, 0.7, 10, nil, nil, nil, nil, nil, additional.Properties{}, nil, nil, nil, tt.in)
			require.NoError(t, err)
			assert.Equal(t, tt.hasKey, strings.Contains(string(b), `"vectorIndexParams"`))
			_, _, _, _, _, _, _, _, _, _, _, _, _, got, err := p.Unmarshal(b)
			require.NoError(t, err)
			assert.Equal(t, tt.in, got)
		})
	}
	t.Run("absent key from an old node unmarshals to nil", func(t *testing.T) {
		old := []byte(`{"searchVectors":[[1,2,3]],"TargetVectors":["t"],"limit":10}`)
		_, _, _, _, _, _, _, _, _, _, _, _, _, got, err := p.Unmarshal(old)
		require.NoError(t, err)
		assert.Nil(t, got)
	})
	t.Run("all fields round-trip", func(t *testing.T) {
		in := &searchparams.VectorIndexParams{
			EF: 64, SearchProbe: 16, FilterStrategy: "acorn",
			PerTarget: map[string]searchparams.VectorIndexParams{
				"title": {EF: 128, FilterStrategy: "sweeping"},
				"body":  {SearchProbe: 32},
			},
		}
		b, err := p.Marshal([]models.Vector{[]float32{1, 2, 3}}, []string{"t"}, 0.7, 10, nil, nil, nil, nil, nil, additional.Properties{}, nil, nil, nil, in)
		require.NoError(t, err)
		_, _, _, _, _, _, _, _, _, _, _, _, _, got, err := p.Unmarshal(b)
		require.NoError(t, err)
		assert.Equal(t, in, got)
	})
	t.Run("a payload carrying only ef decodes with zero new fields", func(t *testing.T) {
		old := []byte(`{"searchVectors":[[1,2,3]],"TargetVectors":["t"],"limit":10,"vectorIndexParams":{"ef":64}}`)
		_, _, _, _, _, _, _, _, _, _, _, _, _, got, err := p.Unmarshal(old)
		require.NoError(t, err)
		assert.Equal(t, &searchparams.VectorIndexParams{EF: 64}, got)
	})
	t.Run("a decoder that knows only ef keeps ef and drops the rest", func(t *testing.T) {
		in := &searchparams.VectorIndexParams{
			EF: 64, SearchProbe: 16, FilterStrategy: "acorn",
			PerTarget: map[string]searchparams.VectorIndexParams{"title": {EF: 128}},
		}
		b, err := p.Marshal([]models.Vector{[]float32{1, 2, 3}}, []string{"t"}, 0.7, 10, nil, nil, nil, nil, nil, additional.Properties{}, nil, nil, nil, in)
		require.NoError(t, err)

		// a reduced decoder stands in for a node that knows fewer fields;
		// nodes before this feature have no vectorIndexParams key at all
		var oldShape struct {
			VectorIndexParams *struct {
				EF int `json:"ef,omitempty"`
			} `json:"vectorIndexParams,omitempty"`
		}
		require.NoError(t, json.Unmarshal(b, &oldShape))
		require.NotNil(t, oldShape.VectorIndexParams)
		assert.Equal(t, 64, oldShape.VectorIndexParams.EF)
	})
}

func Test_searchParametersPayload_Unmarshal(t *testing.T) {
	tests := []struct {
		name          string
		payload       string
		isMultiVector bool
	}{
		{
			name: "regular vectors",
			payload: `{
				"limit": 10,
				"TargetVectors": ["vector1", "vector2"],
				"searchVectors": [[1.0, 2.0], [3.0, 4.0]]
			}`,
			isMultiVector: false,
		},
		{
			name: "multi vectors",
			payload: `{
				"limit": 10,
				"TargetVectors": ["vector1", "vector2"],
				"searchVectors": [[[1.0, 2.0], [3.0, 4.0]], [[11.0], [33.0]]]
			}`,
			isMultiVector: true,
		},
		{
			name: "empty search vectors",
			payload: `{
				"searchVector": [1,2,3],
				"targetVector": "target1",
				"limit": 10,
				"filters": null,
				"keywordRanking": null,
				"sort": null,
				"cursor": null,
				"groupBy": null,
				"additional": {
					"classification": false,
					"refMeta": false,
					"vector": false,
					"vectors": null,
					"certainty": false,
					"id": false,
					"creationTimeUnix": false,
					"lastUpdateTimeUnix": false,
					"moduleParams": null,
					"distance": false,
					"score": false,
					"explainScore": false,
					"isConsistent": false,
					"group": false,
					"noProps": true
				}
			}`,
			isMultiVector: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var par searchParametersPayload
			err := json.Unmarshal([]byte(tt.payload), &par)
			require.NoError(t, err)
			if par.SearchVectors != nil {
				require.Len(t, par.SearchVectors, 2)
				if tt.isMultiVector {
					for _, vec := range par.SearchVectors {
						vector, ok := vec.([][]float32)
						assert.True(t, ok)
						assert.True(t, len(vector) > 0)
					}
				} else {
					for _, vec := range par.SearchVectors {
						vector, ok := vec.([]float32)
						assert.True(t, ok)
						assert.True(t, len(vector) > 0)
					}
				}
			} else {
				require.NotNil(t, par.Additional)
				assert.True(t, par.Additional.NoProps)
			}
		})
	}
}

func TestSearchResultsPayload_MarshalUnmarshalWithProfiles(t *testing.T) {
	now := time.Now()
	id := strfmt.UUID("c6f85bf5-c3b7-4c1d-bd51-e899f9605336")
	objs := []*storobj.Object{
		{
			MarshallerVersion: 1,
			Object: models.Object{
				ID:               id,
				Class:            "TestClass",
				CreationTimeUnix: now.UnixMilli(),
			},
			Vector:    []float32{1, 2, 3},
			VectorLen: 3,
		},
	}
	dists := []float32{0.5, 0.8}
	queryProfiles := []helpers.ShardQueryProfile{
		{
			Name: "shard-1",
			Node: "node-1",
			Searches: map[string]helpers.SearchQueryProfile{
				"vector": {Details: map[string]string{
					"total_took":         "10ms",
					"vector_search_took": "8ms",
				}},
			},
		},
		{
			Name: "shard-2",
			Node: "node-2",
			Searches: map[string]helpers.SearchQueryProfile{
				"keyword": {Details: map[string]string{
					"total_took": "5ms",
				}},
			},
		},
	}

	payload := searchResultsPayload{}
	data, err := payload.MarshalWithAdditional(objs, dists, additional.Properties{}, queryProfiles)
	require.NoError(t, err)

	gotObjs, gotDists, gotProfiles, err := payload.Unmarshal(data)
	require.NoError(t, err)

	assert.Len(t, gotObjs, 1)
	assert.Equal(t, id, gotObjs[0].ID())
	assert.Equal(t, dists, gotDists)
	require.Len(t, gotProfiles, 2)
	assert.Equal(t, "shard-1", gotProfiles[0].Name)
	assert.Equal(t, "node-1", gotProfiles[0].Node)
	assert.Equal(t, "8ms", gotProfiles[0].Searches["vector"].Details["vector_search_took"])
	assert.Equal(t, "shard-2", gotProfiles[1].Name)
	assert.Equal(t, "node-2", gotProfiles[1].Node)
	assert.Equal(t, "5ms", gotProfiles[1].Searches["keyword"].Details["total_took"])
}

func TestSearchResultsPayload_UnmarshalOldFormatWithoutProfiles(t *testing.T) {
	now := time.Now()
	id := strfmt.UUID("c6f85bf5-c3b7-4c1d-bd51-e899f9605336")
	objs := []*storobj.Object{
		{
			MarshallerVersion: 1,
			Object: models.Object{
				ID:               id,
				Class:            "TestClass",
				CreationTimeUnix: now.UnixMilli(),
			},
			Vector:    []float32{1, 2, 3},
			VectorLen: 3,
		},
	}
	dists := []float32{0.5}

	// Use the old Marshal (without query profiles) to produce old-format payload.
	payload := searchResultsPayload{}
	data, err := payload.Marshal(objs, dists)
	require.NoError(t, err)

	gotObjs, gotDists, gotProfiles, err := payload.Unmarshal(data)
	require.NoError(t, err)

	assert.Len(t, gotObjs, 1)
	assert.Equal(t, dists, gotDists)
	assert.Nil(t, gotProfiles)
}

func TestSearchResultsPayload_UnmarshalTruncatedProfiles(t *testing.T) {
	now := time.Now()
	id := strfmt.UUID("c6f85bf5-c3b7-4c1d-bd51-e899f9605336")
	objs := []*storobj.Object{
		{
			MarshallerVersion: 1,
			Object: models.Object{
				ID:               id,
				Class:            "TestClass",
				CreationTimeUnix: now.UnixMilli(),
			},
			Vector:    []float32{1, 2, 3},
			VectorLen: 3,
		},
	}
	dists := []float32{0.5}

	// Marshal with query profiles to get valid data, then truncate.
	queryProfiles := []helpers.ShardQueryProfile{
		{Name: "shard-1", Searches: map[string]helpers.SearchQueryProfile{
			"vector": {Details: map[string]string{"total_took": "10ms"}},
		}},
	}
	payload := searchResultsPayload{}
	data, err := payload.MarshalWithAdditional(objs, dists, additional.Properties{}, queryProfiles)
	require.NoError(t, err)

	// Truncate the last 5 bytes so query profiles length exceeds remaining data.
	truncated := data[:len(data)-5]

	_, _, _, err = payload.Unmarshal(truncated)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "query profiles data truncated")
}

func TestSearchResultsPayload_UnmarshalCraftedOverflowLength(t *testing.T) {
	// Build a minimal valid payload (1 object, 1 dist) then append a
	// query profiles length header that claims more bytes than remain.
	now := time.Now()
	id := strfmt.UUID("c6f85bf5-c3b7-4c1d-bd51-e899f9605336")
	objs := []*storobj.Object{
		{
			MarshallerVersion: 1,
			Object: models.Object{
				ID:               id,
				Class:            "TestClass",
				CreationTimeUnix: now.UnixMilli(),
			},
			Vector:    []float32{1},
			VectorLen: 1,
		},
	}
	dists := []float32{0.1}

	payload := searchResultsPayload{}
	base, err := payload.Marshal(objs, dists)
	require.NoError(t, err)

	// Append a query profiles length header claiming 9999 bytes, followed by only 2 bytes.
	lengthBuf := make([]byte, 8)
	binary.LittleEndian.PutUint64(lengthBuf, 9999)
	crafted := append(base, lengthBuf...)
	crafted = append(crafted, []byte("ab")...)

	_, _, _, err = payload.Unmarshal(crafted)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "query profiles data truncated")
}

func TestVersionedObjectListPayloadV2RoundTrip(t *testing.T) {
	now := time.Now()

	testCases := []struct {
		name  string
		input []*objects.VObject
	}{
		{
			name: "single object with primary vector",
			input: []*objects.VObject{
				{
					LatestObject: &models.Object{
						ID:                 strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168241"),
						Class:              "C1",
						LastUpdateTimeUnix: now.UnixMilli(),
					},
					Vector:          []float32{0.1, 0.2, 0.3},
					StaleUpdateTime: now.UnixMilli(),
					Version:         1,
				},
			},
		},
		{
			name: "multiple objects with named and multi-vectors",
			input: []*objects.VObject{
				{
					LatestObject: &models.Object{
						ID:    strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168242"),
						Class: "C2",
					},
					Vectors: map[string][]float32{
						"text": {0.1, 0.2, 0.3},
					},
					MultiVectors: map[string][][]float32{
						"colbert": {{0.4, 0.5}, {0.6, 0.7}},
					},
					StaleUpdateTime: now.UnixMilli(),
				},
				{
					ID:              strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168243"),
					Deleted:         true,
					StaleUpdateTime: now.Add(time.Hour).UnixMilli(),
					Version:         5,
				},
			},
		},
		{
			name:  "empty list",
			input: []*objects.VObject{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := IndicesPayloads.VersionedObjectList.MarshalV2(tc.input)
			require.NoError(t, err)

			got, err := IndicesPayloads.VersionedObjectList.UnmarshalV2(data)
			require.NoError(t, err)
			require.Len(t, got, len(tc.input))

			for i, want := range tc.input {
				assert.Equal(t, want.Deleted, got[i].Deleted)
				assert.Equal(t, want.StaleUpdateTime, got[i].StaleUpdateTime)
				assert.Equal(t, want.Version, got[i].Version)
				assert.Equal(t, want.Vector, got[i].Vector)
				assert.Equal(t, want.Vectors, got[i].Vectors)
				assert.Equal(t, want.MultiVectors, got[i].MultiVectors)
				if want.LatestObject != nil {
					require.NotNil(t, got[i].LatestObject)
					assert.Equal(t, want.LatestObject.ID, got[i].LatestObject.ID)
					assert.Equal(t, want.LatestObject.Class, got[i].LatestObject.Class)
				}
				if want.ID != "" {
					assert.Equal(t, want.ID, got[i].ID)
				}
			}
		})
	}
}

func TestVersionedObjectListPayloadRawRoundTrip(t *testing.T) {
	mkRaw := func(id strfmt.UUID, docID uint64) []byte {
		o := storobj.FromObject(
			&models.Object{ID: id, Class: "C1", LastUpdateTimeUnix: 12345},
			[]float32{0.1, 0.2, 0.3}, nil, nil,
		)
		o.DocID = docID
		b, err := o.MarshalBinary()
		require.NoError(t, err)
		return b
	}

	input := []*objects.VObject{
		{StaleUpdateTime: 111, RawBytes: mkRaw("73f2eb5f-5abf-447a-81ca-74b1dd168241", 1)},
		{StaleUpdateTime: 222, RawBytes: mkRaw("73f2eb5f-5abf-447a-81ca-74b1dd168242", 2)},
	}

	data, err := IndicesPayloads.VersionedObjectList.MarshalRaw(input)
	require.NoError(t, err)

	got, err := IndicesPayloads.VersionedObjectList.UnmarshalRaw(data)
	require.NoError(t, err)
	require.Len(t, got, len(input))

	for i, want := range input {
		assert.Equal(t, want.StaleUpdateTime, got[i].StaleUpdateTime)
		assert.Equal(t, want.RawBytes, got[i].RawBytes)
		assert.Nil(t, got[i].LatestObject)

		decoded, err := storobj.FromBinaryNetwork(got[i].RawBytes)
		require.NoError(t, err)
		assert.Equal(t, "C1", decoded.Object.Class)
	}
}

// TestVersionedObjectListJSONUnmarshalRejectsRaw locks the graceful-degradation
// contract: an older node, which only has the JSON Unmarshal, must return an
// error (never panic) when handed a raw (or compressed-raw) payload.
func TestVersionedObjectListJSONUnmarshalRejectsRaw(t *testing.T) {
	o := storobj.FromObject(
		&models.Object{ID: "73f2eb5f-5abf-447a-81ca-74b1dd168241", Class: "C1", LastUpdateTimeUnix: 1},
		[]float32{0.1, 0.2}, nil, nil,
	)
	rawBytes, err := o.MarshalBinary()
	require.NoError(t, err)

	rawPayload, err := IndicesPayloads.VersionedObjectList.MarshalRaw(
		[]*objects.VObject{{StaleUpdateTime: 1, RawBytes: rawBytes}})
	require.NoError(t, err)

	t.Run("raw payload", func(t *testing.T) {
		_, err := IndicesPayloads.VersionedObjectList.Unmarshal(rawPayload)
		require.Error(t, err)
	})

	t.Run("compressed raw payload", func(t *testing.T) {
		_, err := IndicesPayloads.VersionedObjectList.Unmarshal(CompressOverwriteRaw(rawPayload))
		require.Error(t, err)
	})
}

func TestVersionedObjectListUnmarshalV2FramingErrors(t *testing.T) {
	p := IndicesPayloads.VersionedObjectList

	// Build a valid two-record payload to use as a base.
	input := []*objects.VObject{
		{ID: strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168241"), Version: 1},
		{ID: strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168242"), Deleted: true},
	}
	full, err := p.MarshalV2(input)
	require.NoError(t, err)

	t.Run("empty input is not an error", func(t *testing.T) {
		got, err := p.UnmarshalV2([]byte{})
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("truncated length prefix is an error", func(t *testing.T) {
		// Feed only 4 of the 8 length-prefix bytes.
		_, err := p.UnmarshalV2(full[:4])
		assert.Error(t, err)
	})

	t.Run("length prefix present but payload truncated", func(t *testing.T) {
		// 8-byte prefix is intact but only 4 bytes of payload follow.
		_, err := p.UnmarshalV2(full[:12])
		assert.Error(t, err)
	})

	t.Run("length prefix claims more bytes than remain", func(t *testing.T) {
		// Build a buffer whose length prefix is larger than the rest of the buffer.
		buf := make([]byte, 8+4)
		binary.LittleEndian.PutUint64(buf[:8], 1_000_000) // claims 1 MB
		copy(buf[8:], []byte{0x01, 0x02, 0x03, 0x04})     // only 4 bytes follow
		_, err := p.UnmarshalV2(buf)
		assert.Error(t, err)
	})

	t.Run("all truncated prefixes of a valid payload return errors", func(t *testing.T) {
		single := []*objects.VObject{{Version: 7}}
		data, err := p.MarshalV2(single)
		require.NoError(t, err)

		// Every prefix shorter than the full payload must be an error.
		for i := 1; i < len(data); i++ {
			_, err := p.UnmarshalV2(data[:i])
			assert.Errorf(t, err, "expected error for prefix length %d", i)
		}
	})
}

// TestVersionedObjectListPayloadV2LargeList verifies that the 8-byte length-prefix
// framing in MarshalV2/UnmarshalV2 is correct when applied to many objects. An
// off-by-one in the write cursor would corrupt subsequent entries and accumulate
// over a large number of objects.
func TestVersionedObjectListPayloadV2LargeList(t *testing.T) {
	const n = 1000
	input := make([]*objects.VObject, n)
	for i := range input {
		input[i] = &objects.VObject{
			Version: uint64(i),
			Vector:  []float32{float32(i), float32(i) + 0.5},
		}
	}

	data, err := IndicesPayloads.VersionedObjectList.MarshalV2(input)
	require.NoError(t, err)

	got, err := IndicesPayloads.VersionedObjectList.UnmarshalV2(data)
	require.NoError(t, err)
	require.Len(t, got, n)

	// Spot-check first, middle, and last entries.
	for _, idx := range []int{0, n / 2, n - 1} {
		assert.Equalf(t, input[idx].Version, got[idx].Version, "version mismatch at index %d", idx)
		assert.Equalf(t, input[idx].Vector, got[idx].Vector, "vector mismatch at index %d", idx)
	}
}

// TestErrorListPayload_RoundTrip covers both row encodings: plain errors
// round-trip as strings, *LimitExceededError keeps Limit and Value.
func TestErrorListPayload_RoundTrip(t *testing.T) {
	le := &usagelimits.LimitExceededError{
		Limit:           usagelimits.LimitObjects,
		Value:           10,
		RenderedMessage: "hit cap",
	}
	in := []error{
		nil,
		stderrors.New("plain error"),
		le,
		fmt.Errorf("wrapped: %w", le),
	}

	body, err := IndicesPayloads.ErrorList.Marshal(in)
	require.NoError(t, err)

	got := IndicesPayloads.ErrorList.Unmarshal(body)
	require.Len(t, got, len(in))
	assert.Nil(t, got[0], "nil slot must remain nil after round-trip")

	require.Error(t, got[1])
	assert.Equal(t, "plain error", got[1].Error())
	var le1 *usagelimits.LimitExceededError
	assert.False(t, stderrors.As(got[1], &le1), "plain error must not become *LimitExceededError")

	require.Error(t, got[2])
	var le2 *usagelimits.LimitExceededError
	require.True(t, stderrors.As(got[2], &le2), "row 2 must be a *LimitExceededError")
	assert.Equal(t, usagelimits.LimitObjects, le2.Limit)
	assert.Equal(t, int64(10), le2.Value)
	assert.Equal(t, "hit cap", le2.RenderedMessage)

	require.Error(t, got[3])
	var le3 *usagelimits.LimitExceededError
	require.True(t, stderrors.As(got[3], &le3), "wrapped row must be a *LimitExceededError")
	assert.Equal(t, int64(10), le3.Value)
}

// TestErrorListPayload_BackwardsCompat: Unmarshal still reads an
// all-strings payload (the shape an older node sends).
func TestErrorListPayload_BackwardsCompat(t *testing.T) {
	legacy := []byte(`[null, "first error", "second error"]`)
	got := IndicesPayloads.ErrorList.Unmarshal(legacy)

	require.Len(t, got, 3)
	assert.Nil(t, got[0])
	require.Error(t, got[1])
	assert.Equal(t, "first error", got[1].Error())
	require.Error(t, got[2])
	assert.Equal(t, "second error", got[2].Error())
}

// TestErrorListPayload_MixedShape: string rows and object rows can
// coexist in one payload.
func TestErrorListPayload_MixedShape(t *testing.T) {
	in := []error{
		stderrors.New("first error"),
		&usagelimits.LimitExceededError{Limit: usagelimits.LimitObjects, Value: 5, RenderedMessage: "cap hit"},
		stderrors.New("third error"),
	}
	body, err := IndicesPayloads.ErrorList.Marshal(in)
	require.NoError(t, err)

	got := IndicesPayloads.ErrorList.Unmarshal(body)
	require.Len(t, got, 3)
	assert.Equal(t, "first error", got[0].Error())
	var le *usagelimits.LimitExceededError
	require.True(t, stderrors.As(got[1], &le))
	assert.Equal(t, int64(5), le.Value)
	assert.Equal(t, "third error", got[2].Error())
}

func objectListFramingTestObject() *storobj.Object {
	obj := storobj.New(11)
	obj.MarshallerVersion = 1
	obj.Object = models.Object{
		ID:                 strfmt.UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
		Class:              "FramingClass",
		CreationTimeUnix:   1700000000000,
		LastUpdateTimeUnix: 1700000001000,
		Properties: map[string]interface{}{
			"prop": "value",
		},
	}
	obj.Vector = []float32{1, 2, 3}
	obj.VectorLen = 3
	return obj
}

func TestObjectListUnmarshalFramingErrors(t *testing.T) {
	obj := objectListFramingTestObject()
	payload, err := IndicesPayloads.ObjectList.Marshal([]*storobj.Object{obj}, MethodGet)
	require.NoError(t, err)

	t.Run("empty input", func(t *testing.T) {
		out, err := IndicesPayloads.ObjectList.Unmarshal(nil, MethodGet)
		require.NoError(t, err)
		assert.Empty(t, out)
	})

	t.Run("truncated length prefix", func(t *testing.T) {
		_, err := IndicesPayloads.ObjectList.Unmarshal(payload[:5], MethodGet)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "truncated length prefix")
	})

	t.Run("truncated object payload", func(t *testing.T) {
		_, err := IndicesPayloads.ObjectList.Unmarshal(payload[:len(payload)-3], MethodGet)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "exceeds remaining")
	})

	t.Run("crafted overflow length", func(t *testing.T) {
		crafted := make([]byte, 8)
		binary.LittleEndian.PutUint64(crafted, ^uint64(0))
		_, err := IndicesPayloads.ObjectList.Unmarshal(crafted, MethodGet)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "exceeds remaining")
	})

	t.Run("trailing garbage after valid object", func(t *testing.T) {
		withTrailing := append(append([]byte{}, payload...), 0x01, 0x02)
		_, err := IndicesPayloads.ObjectList.Unmarshal(withTrailing, MethodGet)
		require.Error(t, err)
	})

	t.Run("unsupported method", func(t *testing.T) {
		_, err := IndicesPayloads.ObjectList.Unmarshal(payload, "POST")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported operation type")
	})
}

// Clobbering the input buffer after Unmarshal must not affect decoded objects.
func TestObjectListUnmarshalDoesNotAliasInput(t *testing.T) {
	obj := objectListFramingTestObject()
	obj.Vectors = map[string][]float32{"named": {4, 5}}
	obj.MultiVectors = map[string][][]float32{"multi": {{6, 7}, {8}}}

	for _, method := range []string{MethodGet, MethodPut} {
		t.Run(method, func(t *testing.T) {
			payload, err := IndicesPayloads.ObjectList.Marshal([]*storobj.Object{obj}, method)
			require.NoError(t, err)

			decoded, err := IndicesPayloads.ObjectList.Unmarshal(payload, method)
			require.NoError(t, err)
			require.Len(t, decoded, 1)

			for i := range payload {
				payload[i] = 0xFF
			}

			got := decoded[0]
			assert.Equal(t, obj.DocID, got.DocID)
			assert.Equal(t, obj.ID(), got.ID())
			assert.Equal(t, obj.Object.Class, got.Object.Class)
			assert.Equal(t, obj.Vector, got.Vector)
			assert.Equal(t, obj.Vectors, got.Vectors)
			assert.Equal(t, obj.MultiVectors, got.MultiVectors)
			assert.Equal(t, obj.Object.Properties, got.Object.Properties)
		})
	}
}

// TestBatchDeleteResultsCarriesAFailedSlot pins that a failed slot crosses the wire with its message
// instead of failing the whole decode.
func TestBatchDeleteResultsCarriesAFailedSlot(t *testing.T) {
	const (
		okID     = strfmt.UUID("11111111-1111-1111-1111-111111111111")
		failedID = strfmt.UUID("22222222-2222-2222-2222-222222222222")
	)
	payload := IndicesPayloads.BatchDeleteResults

	in := objects.BatchSimpleObjects{
		{UUID: okID},
		{UUID: failedID, Err: stderrors.New("shard is read-only")},
	}

	encoded, err := payload.Marshal(in)
	require.NoError(t, err)

	out, err := payload.Unmarshal(encoded)
	require.NoError(t, err)
	require.Len(t, out, 2)

	assert.Equal(t, okID, out[0].UUID)
	assert.NoError(t, out[0].Err, "a slot that deleted stays a success across the wire")

	assert.Equal(t, failedID, out[1].UUID,
		"the failed slot names its object, so a caller can say which one")
	require.Error(t, out[1].Err)
	assert.Contains(t, out[1].Err.Error(), "shard is read-only")
}

// TestBatchDeleteResultsReadsAnOlderPeersFailure covers a coordinator on this build decoding a
// shard still on the build before the slot codec, which wrote a failure as an empty object.
func TestBatchDeleteResultsReadsAnOlderPeersFailure(t *testing.T) {
	legacy := []byte(`[{"UUID":"11111111-1111-1111-1111-111111111111","Err":null},` +
		`{"UUID":"22222222-2222-2222-2222-222222222222","Err":{}}]`)

	out, err := IndicesPayloads.BatchDeleteResults.Unmarshal(legacy)
	require.NoError(t, err)
	require.Len(t, out, 2)

	assert.NoError(t, out[0].Err)
	require.Error(t, out[1].Err, "an older peer's failure must not read as a success")
	assert.ErrorIs(t, out[1].Err, objects.ErrRemoteDeleteUnreadable)
}
