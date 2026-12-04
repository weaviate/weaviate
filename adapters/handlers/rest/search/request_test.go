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

package search

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/graphql/local/common_filters"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	nearTextArgs "github.com/weaviate/weaviate/usecases/modulecomponents/arguments/nearText"
)

func namedVectorsClass(vectors ...string) *models.Class {
	class := &models.Class{
		Class: "MultiVec",
		Properties: []*models.Property{
			{Name: "title", DataType: schema.DataTypeText.PropString()},
		},
		VectorConfig: map[string]models.VectorConfig{},
	}
	for _, name := range vectors {
		class.VectorConfig[name] = models.VectorConfig{
			Vectorizer:        map[string]any{"text2vec-contextionary": map[string]any{}},
			VectorIndexConfig: hnsw.UserConfig{Distance: "cosine"},
		}
	}
	return class
}

// multiVectorClass turns one of the class's named vectors into a multi-vector
// index. Only named vectors can carry one: the schema parser rejects a
// multi-vector config on the legacy class-level index.
func multiVectorClass(class *models.Class, vector string) *models.Class {
	vectorConfig := class.VectorConfig[vector]
	vectorConfig.VectorIndexConfig = hnsw.UserConfig{
		Distance:    "cosine",
		Multivector: hnsw.MultivectorConfig{Enabled: true},
	}
	class.VectorConfig[vector] = vectorConfig
	return class
}

// decodeModel unmarshals a JSON body into the typed request model, the way
// the swagger JSON consumer does (unknown fields ignored, type mismatches
// fail). A decode failure maps to the 400 the consumer returns live.
func decodeModel(body string) (*models.SearchNearTextRequest, *APIError) {
	var req models.SearchNearTextRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		return nil, newAPIError(http.StatusBadRequest, "invalid request body: %v", err)
	}
	return &req, nil
}

// fixtureGetClass resolves collections from the fixture schema with the same
// not-found sentinel the real classGetterWithAuthz produces.
func fixtureGetClass(deps *testDeps) classGetterFunc {
	return func(name string) (*models.Class, error) {
		if c, ok := deps.classes[name]; ok {
			return c, nil
		}
		return nil, fmt.Errorf("%w %s in schema", errCollectionNotFound, name)
	}
}

// buildParams runs the full body -> dto.GetParams conversion against the
// Movie/Author fixture schema, including the reserved-field 422 check that
// the handler runs before buildNearTextParams.
func buildParams(t *testing.T, class *models.Class, body string) (*fakeSearcher, *APIError) {
	t.Helper()
	deps := newTestHandlerWithClass(t, class)

	parsed, apiErr := decodeModel(body)
	if apiErr != nil {
		return nil, apiErr
	}
	if apiErr := checkReservedFields(&parsed.SearchCommon); apiErr != nil {
		return nil, apiErr
	}

	params, apiErr := deps.handler.buildNearTextParams(class, class.Class, parsed, fixtureGetClass(deps), nil)
	if apiErr != nil {
		return nil, apiErr
	}
	deps.searcher.lastParams = params
	return deps.searcher, nil
}

// decodeBm25Model unmarshals a JSON body into the typed bm25 request model,
// the way the swagger JSON consumer does (unknown fields ignored, type
// mismatches fail). A decode failure maps to the 400 the consumer returns
// live.
func decodeBm25Model(body string) (*models.SearchBm25Request, *APIError) {
	var req models.SearchBm25Request
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		return nil, newAPIError(http.StatusBadRequest, "invalid request body: %v", err)
	}
	return &req, nil
}

// buildBm25 runs the full bm25 body -> dto.GetParams conversion against the
// fixture schema, including the reserved-field 422 check that the handler
// runs before buildBm25Params.
func buildBm25(t *testing.T, class *models.Class, body string) (*fakeSearcher, *APIError) {
	t.Helper()
	deps := newTestHandlerWithClass(t, class)

	parsed, apiErr := decodeBm25Model(body)
	if apiErr != nil {
		return nil, apiErr
	}
	if apiErr := checkReservedFields(&parsed.SearchCommon); apiErr != nil {
		return nil, apiErr
	}

	params, apiErr := deps.handler.buildBm25Params(class, class.Class, parsed, fixtureGetClass(deps), nil)
	if apiErr != nil {
		return nil, apiErr
	}
	deps.searcher.lastParams = params
	return deps.searcher, nil
}

func nearTextFromParams(t *testing.T, searcher *fakeSearcher) *nearTextArgs.NearTextParams {
	t.Helper()
	raw, ok := searcher.lastParams.ModuleParams["nearText"]
	require.True(t, ok)
	params, ok := raw.(*nearTextArgs.NearTextParams)
	require.True(t, ok)
	return params
}

func TestUnknownFieldIgnored(t *testing.T) {
	// unknown fields are silently dropped at decode
	searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"],"not_a_field":1}`)
	require.Nil(t, apiErr)
	assert.Equal(t, []string{"space"}, nearTextFromParams(t, searcher).Values)
}

func TestReservedFieldsRejected(t *testing.T) {
	// each reserved field, set to a type-appropriate non-null value, is a
	// 422 "not yet supported"
	reserved := map[string]string{
		"singlePrompt":    `"x"`,
		"groupedTask":     `"x"`,
		"groupBy":         `"x"`,
		"numberOfGroups":  `2`,
		"objectsPerGroup": `2`,
		"rerank":          `{"property":"x"}`,
	}
	for field, value := range reserved {
		t.Run(field, func(t *testing.T) {
			_, apiErr := buildParams(t, movieClass(),
				fmt.Sprintf(`{"query":["space"],"%s":%s}`, field, value))
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "not yet supported")
			assert.Contains(t, apiErr.Error(), field)
		})
	}
}

func TestReservedFieldsAbsentOrNullAllowed(t *testing.T) {
	// a null (or omitted) reserved field leaves its pointer nil, so it is
	// treated as absent and the request proceeds
	for _, body := range []string{
		`{"query":["space"]}`,
		`{"query":["space"],"groupBy":null}`,
		`{"query":["space"],"rerank":null}`,
	} {
		t.Run(body, func(t *testing.T) {
			_, apiErr := buildParams(t, movieClass(), body)
			assert.Nil(t, apiErr)
		})
	}
}

func TestRerankValidationNamesPropertyOnce(t *testing.T) {
	req, apiErr := decodeModel(`{"query":["space"],"rerank":{}}`)
	require.Nil(t, apiErr)

	err := req.Validate(strfmt.Default)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rerank.property in body is required")
}

func TestTargetVectorIndexParamsEntryBindTimeValidation(t *testing.T) {
	// The map values are nullable in the schema so that an empty object entry
	// binds to an all-nil struct and passes the generated required check
	// (gRPC accepts an empty per-target entry too); only a JSON null entry is
	// rejected at bind time.
	t.Run("empty object entry passes bind-time validation", func(t *testing.T) {
		req, apiErr := decodeModel(`{"query":["space"],"targetVectorIndexParams":{"title":{}}}`)
		require.Nil(t, apiErr)
		require.NoError(t, req.Validate(strfmt.Default))
	})

	t.Run("null entry is rejected at bind time", func(t *testing.T) {
		req, apiErr := decodeModel(`{"query":["space"],"targetVectorIndexParams":{"title":null}}`)
		require.Nil(t, apiErr)
		err := req.Validate(strfmt.Default)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "targetVectorIndexParams.title in body is required")
	})
}

func TestParseQuery(t *testing.T) {
	t.Run("single string", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space opera"]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"space opera"}, nearTextFromParams(t, searcher).Values)
	})

	t.Run("array of strings", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space","opera"]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"space", "opera"}, nearTextFromParams(t, searcher).Values)
	})

	for name, body := range map[string]string{
		"missing":       `{}`,
		"null":          `{"query":null}`,
		"empty string":  `{"query":[""]}`,
		"empty array":   `{"query":[]}`,
		"empty concept": `{"query":["space",""]}`,
		"number":        `{"query":42}`,
		"object":        `{"query":{"text":"space"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, apiErr := buildParams(t, movieClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
		})
	}
}

func TestParsePagination(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"]}`)
		require.Nil(t, apiErr)
		pagination := searcher.lastParams.Pagination
		assert.Equal(t, 10, pagination.Limit) // handler default
		assert.Equal(t, 0, pagination.Offset)
		assert.Equal(t, 0, pagination.Autocut)
	})

	t.Run("explicit values", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"limit":3,"offset":6,"autoLimit":2}`)
		require.Nil(t, apiErr)
		pagination := searcher.lastParams.Pagination
		assert.Equal(t, 3, pagination.Limit)
		assert.Equal(t, 6, pagination.Offset)
		assert.Equal(t, 2, pagination.Autocut)
		// the near-text limit follows the pagination limit, like gRPC
		assert.Equal(t, 3, nearTextFromParams(t, searcher).Limit)
	})

	for name, body := range map[string]string{
		"negative limit":     `{"query":["space"],"limit":-1}`,
		"negative offset":    `{"query":["space"],"offset":-1}`,
		"negative autoLimit": `{"query":["space"],"autoLimit":-1}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, apiErr := buildParams(t, movieClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
		})
	}

	// pages beyond QUERY_MAXIMUM_RESULTS (fixture: 10000) are a 400 here,
	// not a db-layer error; huge values must not overflow into the negative
	// special limit flags
	for name, body := range map[string]string{
		"limit above maximum":          `{"query":["space"],"limit":10001}`,
		"offset above maximum":         `{"query":["space"],"offset":10001}`,
		"offset + limit above maximum": `{"query":["space"],"offset":6000,"limit":6000}`,
		"int64-boundary limit":         `{"query":["space"],"limit":9223372036854775807}`,
		"overflowing sum":              `{"query":["space"],"offset":9223372036854775806,"limit":2}`,
	} {
		t.Run(name+" is a 400", func(t *testing.T) {
			_, apiErr := buildParams(t, movieClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "QUERY_MAXIMUM_RESULTS")
		})
	}

	t.Run("offset + limit at the maximum is valid", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"],"offset":5000,"limit":5000}`)
		require.Nil(t, apiErr)
		assert.Equal(t, 5000, searcher.lastParams.Pagination.Limit)
		assert.Equal(t, 5000, searcher.lastParams.Pagination.Offset)
	})
}

func TestParseCertaintyAndDistance(t *testing.T) {
	t.Run("distance", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"],"distance":0.4}`)
		require.Nil(t, apiErr)
		params := nearTextFromParams(t, searcher)
		assert.Equal(t, 0.4, params.Distance)
		assert.True(t, params.WithDistance)
	})

	t.Run("certainty", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"],"certainty":0.8}`)
		require.Nil(t, apiErr)
		params := nearTextFromParams(t, searcher)
		assert.Equal(t, 0.8, params.Certainty)
		assert.False(t, params.WithDistance)
	})

	t.Run("both is a 400", func(t *testing.T) {
		_, apiErr := buildParams(t, movieClass(), `{"query":["space"],"certainty":0.8,"distance":0.4}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})

	t.Run("certainty on non-cosine is a 422", func(t *testing.T) {
		class := movieClass()
		class.VectorIndexConfig = hnsw.UserConfig{Distance: "l2-squared"}
		_, apiErr := buildParams(t, class, `{"query":["space"],"certainty":0.8}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
	})

	// certainty is normalized: values outside [0,1] are a 400, the
	// boundaries are valid
	for name, body := range map[string]string{
		"negative certainty": `{"query":["space"],"certainty":-0.1}`,
		"certainty above 1":  `{"query":["space"],"certainty":1.5}`,
	} {
		t.Run(name+" is a 400", func(t *testing.T) {
			_, apiErr := buildParams(t, movieClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "certainty")
		})
	}
	for name, body := range map[string]string{
		"certainty 0": `{"query":["space"],"certainty":0}`,
		"certainty 1": `{"query":["space"],"certainty":1}`,
	} {
		t.Run(name+" is valid", func(t *testing.T) {
			_, apiErr := buildParams(t, movieClass(), body)
			require.Nil(t, apiErr)
		})
	}
}

func TestTargetVectors(t *testing.T) {
	t.Run("single named vector is selected implicitly", func(t *testing.T) {
		searcher, apiErr := buildParams(t, namedVectorsClass("title_vec"), `{"query":["space"]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"title_vec"}, nearTextFromParams(t, searcher).TargetVectors)
	})

	t.Run("multiple named vectors require targetVector", func(t *testing.T) {
		_, apiErr := buildParams(t, namedVectorsClass("title_vec", "plot_vec"), `{"query":["space"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "multiple vectors")
	})

	t.Run("explicit targetVector", func(t *testing.T) {
		searcher, apiErr := buildParams(t, namedVectorsClass("title_vec", "plot_vec"),
			`{"query":["space"],"targetVector":"plot_vec"}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"plot_vec"}, nearTextFromParams(t, searcher).TargetVectors)
	})

	t.Run("unknown targetVector is a 400", func(t *testing.T) {
		_, apiErr := buildParams(t, namedVectorsClass("title_vec"),
			`{"query":["space"],"targetVector":"nope"}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})

	t.Run("targetVectors keeps the request order", func(t *testing.T) {
		searcher, apiErr := buildParams(t, namedVectorsClass("title_vec", "plot_vec"),
			`{"query":["space"],"targetVectors":["plot_vec","title_vec"]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"plot_vec", "title_vec"}, nearTextFromParams(t, searcher).TargetVectors)
		assert.Equal(t, &dto.TargetCombination{Type: dto.Minimum}, searcher.lastParams.TargetVectorCombination)
	})

	t.Run("empty targetVectors behaves as omitted", func(t *testing.T) {
		searcher, apiErr := buildParams(t, namedVectorsClass("title_vec"), `{"query":["space"],"targetVectors":[]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"title_vec"}, nearTextFromParams(t, searcher).TargetVectors)
		assert.Nil(t, searcher.lastParams.TargetVectorCombination)
	})

	for _, tt := range targetVectorListErrorCases() {
		t.Run(tt.name, func(t *testing.T) {
			_, apiErr := buildParams(t, namedVectorsClass("title_vec", "plot_vec"), `{"query":["space"],`+tt.fields+`}`)
			require.NotNil(t, apiErr)
			assert.Equal(t, tt.status, apiErr.Status)
			assert.Contains(t, apiErr.Error(), tt.want)
		})
	}
}

// targetVectorListErrorCases are the target-list rejections shared by every
// vector-capable search type, over a class with title_vec and plot_vec.
func targetVectorListErrorCases() []struct {
	name, fields, want string
	status             int
} {
	return []struct {
		name, fields, want string
		status             int
	}{
		{
			name: "targetVector and targetVectors are mutually exclusive", fields: `"targetVector":"title_vec","targetVectors":["plot_vec"]`,
			want: "targetVector and targetVectors are mutually exclusive", status: http.StatusUnprocessableEntity,
		},
		{
			name: "duplicate in targetVectors", fields: `"targetVectors":["title_vec","title_vec"]`,
			want: `targetVectors: "title_vec" is listed more than once`, status: http.StatusBadRequest,
		},
		{
			name: "empty entry in targetVectors", fields: `"targetVectors":["title_vec",""]`,
			want: "targetVectors entries must not be empty", status: http.StatusBadRequest,
		},
		{
			name: "unknown entry in targetVectors", fields: `"targetVectors":["title_vec","nope"]`,
			want: "does not have named vector nope configured", status: http.StatusBadRequest,
		},
		{
			name: "weights without a weighted method", fields: `"targetVectors":["title_vec","plot_vec"],"targetCombination":{"method":"sum","weights":{"title_vec":1}}`,
			want: "targetCombination: weights are only allowed with manualWeights or relativeScore", status: http.StatusUnprocessableEntity,
		},
		{
			name: "missing weight", fields: `"targetVectors":["title_vec","plot_vec"],"targetCombination":{"method":"manualWeights","weights":{"title_vec":1}}`,
			want: `targetCombination: weight for target "plot_vec" not provided`, status: http.StatusUnprocessableEntity,
		},
	}
}

// TestTargetCombination pins the targetCombination mapping on near-text; the
// other search types share resolveSearchTargets (see their target tests).
func TestTargetCombination(t *testing.T) {
	class := func() *models.Class { return namedVectorsClass("title_vec", "plot_vec") }
	tests := []struct {
		name   string
		fields string
		want   *dto.TargetCombination
		status int
		errMsg string
	}{
		{name: "one target, no method", fields: `"targetVector":"title_vec"`, want: nil},
		{name: "one target in a list, no method", fields: `"targetVectors":["title_vec"]`, want: nil},
		{name: "two targets default to minimum", fields: `"targetVectors":["title_vec","plot_vec"]`, want: &dto.TargetCombination{Type: dto.Minimum}},
		{name: "empty combination object defaults", fields: `"targetVectors":["title_vec","plot_vec"],"targetCombination":{}`, want: &dto.TargetCombination{Type: dto.Minimum}},
		{name: "sum", fields: `"targetVectors":["title_vec","plot_vec"],"targetCombination":{"method":"sum"}`, want: &dto.TargetCombination{Type: dto.Sum, Weights: []float32{1, 1}}},
		{name: "average", fields: `"targetVectors":["title_vec","plot_vec"],"targetCombination":{"method":"average"}`, want: &dto.TargetCombination{Type: dto.Average, Weights: []float32{0.5, 0.5}}},
		{name: "minimum", fields: `"targetVectors":["title_vec","plot_vec"],"targetCombination":{"method":"minimum"}`, want: &dto.TargetCombination{Type: dto.Minimum}},
		{
			name:   "manualWeights are positional in targetVectors order",
			fields: `"targetVectors":["plot_vec","title_vec"],"targetCombination":{"method":"manualWeights","weights":{"title_vec":0.25,"plot_vec":0.75}}`,
			want:   &dto.TargetCombination{Type: dto.ManualWeights, Weights: []float32{0.75, 0.25}},
		},
		{
			name:   "relativeScore",
			fields: `"targetVectors":["title_vec","plot_vec"],"targetCombination":{"method":"relativeScore","weights":{"title_vec":1,"plot_vec":2}}`,
			want:   &dto.TargetCombination{Type: dto.RelativeScore, Weights: []float32{1, 2}},
		},
		{
			name: "relativeScore without weights", fields: `"targetVectors":["title_vec","plot_vec"],"targetCombination":{"method":"relativeScore"}`,
			status: http.StatusUnprocessableEntity, errMsg: `targetCombination: weight for target "title_vec" not provided`,
		},
		{
			name:   "weight for a vector that is not a target",
			fields: `"targetVectors":["title_vec"],"targetCombination":{"method":"manualWeights","weights":{"title_vec":1,"plot_vec":2}}`,
			status: http.StatusUnprocessableEntity, errMsg: `targetCombination: weight given for "plot_vec", which is not a target vector of this search`,
		},
		{
			name: "weights without a method", fields: `"targetVectors":["title_vec","plot_vec"],"targetCombination":{"weights":{"title_vec":1}}`,
			status: http.StatusUnprocessableEntity, errMsg: "targetCombination: weights are only allowed with manualWeights or relativeScore",
		},
		{
			name: "unknown method (direct-call path)", fields: `"targetVectors":["title_vec","plot_vec"],"targetCombination":{"method":"max"}`,
			status: http.StatusUnprocessableEntity, errMsg: `targetCombination: unknown target combination method "max"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			searcher, apiErr := buildParams(t, class(), `{"query":["space"],`+tt.fields+`}`)
			if tt.status != 0 {
				require.NotNil(t, apiErr)
				assert.Equal(t, tt.status, apiErr.Status)
				assert.Contains(t, apiErr.Err.Error(), tt.errMsg)
				return
			}
			require.Nil(t, apiErr)
			assert.Equal(t, tt.want, searcher.lastParams.TargetVectorCombination)
		})
	}
}

func TestNoVectorizerIsA422(t *testing.T) {
	t.Run("legacy vectorizer none", func(t *testing.T) {
		class := movieClass()
		class.Vectorizer = "none"
		_, apiErr := buildParams(t, class, `{"query":["space"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
	})

	t.Run("named vector with vectorizer none", func(t *testing.T) {
		class := namedVectorsClass("title_vec")
		class.VectorConfig["title_vec"] = models.VectorConfig{
			Vectorizer:        map[string]any{"none": map[string]any{}},
			VectorIndexConfig: hnsw.UserConfig{Distance: "cosine"},
		}
		_, apiErr := buildParams(t, class, `{"query":["space"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
	})
}

func TestParseReturnMetadata(t *testing.T) {
	t.Run("omitted still requests the id", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"]}`)
		require.Nil(t, apiErr)
		addl := searcher.lastParams.AdditionalProperties
		assert.True(t, addl.ID)
		assert.False(t, addl.Distance)
	})

	t.Run("empty list still requests the id", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"],"returnMetadata":[]}`)
		require.Nil(t, apiErr)
		addl := searcher.lastParams.AdditionalProperties
		assert.True(t, addl.ID)
		assert.False(t, addl.Distance)
	})

	t.Run("id is not a metadata key", func(t *testing.T) {
		// returnMetadata selects metadata keys only; the id is a top-level
		// result field. Live, the swagger enum rejects "id" at bind (422);
		// the parser's own 400 covers the direct-call path.
		_, apiErr := buildParams(t, movieClass(), `{"query":["space"],"returnMetadata":["id"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
		assert.Contains(t, apiErr.Error(),
			"expected one of distance, certainty, score, explainScore, creationTime, lastUpdateTime")
	})

	t.Run("all supported values", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnMetadata":["distance","certainty","score","explainScore","creationTime","lastUpdateTime"]}`)
		require.Nil(t, apiErr)
		addl := searcher.lastParams.AdditionalProperties
		assert.True(t, addl.ID)
		assert.True(t, addl.Distance)
		assert.True(t, addl.Certainty)
		assert.True(t, addl.Score)
		assert.True(t, addl.ExplainScore)
		assert.True(t, addl.CreationTimeUnix)
		assert.True(t, addl.LastUpdateTimeUnix)
	})

	t.Run("certainty dropped on non-cosine", func(t *testing.T) {
		class := movieClass()
		class.VectorIndexConfig = hnsw.UserConfig{Distance: "l2-squared"}
		searcher, apiErr := buildParams(t, class, `{"query":["space"],"returnMetadata":["certainty"]}`)
		require.Nil(t, apiErr)
		assert.False(t, searcher.lastParams.AdditionalProperties.Certainty)
	})

	t.Run("unknown value is a 400", func(t *testing.T) {
		_, apiErr := buildParams(t, movieClass(), `{"query":["space"],"returnMetadata":["vector"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})
}

func TestParseReturnProperties(t *testing.T) {
	t.Run("omitted selects all non-ref non-blob properties", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"]}`)
		require.Nil(t, apiErr)
		props := searcher.lastParams.Properties
		names := make([]string, len(props))
		for i, prop := range props {
			names[i] = prop.Name
		}
		// poster (blob) and hasAuthor (ref) are excluded
		assert.ElementsMatch(t, []string{"title", "year"}, names)
		assert.False(t, searcher.lastParams.AdditionalProperties.NoProps)
	})

	t.Run("subset", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"],"returnProperties":["title"]}`)
		require.Nil(t, apiErr)
		props := searcher.lastParams.Properties
		require.Len(t, props, 1)
		assert.Equal(t, "title", props[0].Name)
		assert.True(t, props[0].IsPrimitive)
	})

	t.Run("empty list means no properties", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"],"returnProperties":[]}`)
		require.Nil(t, apiErr)
		assert.Empty(t, searcher.lastParams.Properties)
		assert.True(t, searcher.lastParams.AdditionalProperties.NoProps)
	})

	t.Run("unknown property is a 400", func(t *testing.T) {
		_, apiErr := buildParams(t, movieClass(), `{"query":["space"],"returnProperties":["nope"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})

	t.Run("a reference property is a 400 pointing at returnReferences", func(t *testing.T) {
		_, apiErr := buildParams(t, movieClass(), `{"query":["space"],"returnProperties":["hasAuthor"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "select it with returnReferences")
	})
}

// refProp finds the reference selection for name in the built params.
func refProp(t *testing.T, searcher *fakeSearcher, name string) search.SelectProperty {
	t.Helper()
	for _, prop := range searcher.lastParams.Properties {
		if prop.Name == name {
			return prop
		}
	}
	t.Fatalf("no selection for reference %q in %v", name, searcher.lastParams.Properties)
	return search.SelectProperty{}
}

func refPropNames(props search.SelectProperties) []string {
	names := make([]string, len(props))
	for i, prop := range props {
		names[i] = prop.Name
	}
	return names
}

func TestParseReturnReferences(t *testing.T) {
	t.Run("selects the reference and its properties", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnProperties":["title"],
			  "returnReferences":[{"linkOn":"hasAuthor","returnProperties":["name"]}]}`)
		require.Nil(t, apiErr)

		props := searcher.lastParams.Properties
		require.Len(t, props, 2)
		assert.Equal(t, "title", props[0].Name)

		ref := refProp(t, searcher, "hasAuthor")
		require.Len(t, ref.Refs, 1)
		assert.Equal(t, "Author", ref.Refs[0].ClassName)
		assert.Equal(t, []string{"name"}, refPropNames(ref.Refs[0].RefProperties))
		assert.False(t, searcher.lastParams.AdditionalProperties.NoProps)
	})

	t.Run("omitted returnProperties selects all non-ref non-blob of the target", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor"}]}`)
		require.Nil(t, apiErr)
		ref := refProp(t, searcher, "hasAuthor")
		// worksFor (ref) is excluded
		assert.ElementsMatch(t, []string{"name", "age"}, refPropNames(ref.Refs[0].RefProperties))
	})

	t.Run("empty returnProperties selects none", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor","returnProperties":[]}]}`)
		require.Nil(t, apiErr)
		ref := refProp(t, searcher, "hasAuthor")
		assert.Empty(t, ref.Refs[0].RefProperties)
	})

	t.Run("references alone still count as a selection", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnProperties":[],"returnReferences":[{"linkOn":"hasAuthor"}]}`)
		require.Nil(t, apiErr)
		assert.False(t, searcher.lastParams.AdditionalProperties.NoProps)
	})

	t.Run("case is normalized like every other property name", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnReferences":[{"linkOn":"HasAuthor","returnProperties":["Name"]}]}`)
		require.Nil(t, apiErr)
		ref := refProp(t, searcher, "hasAuthor")
		assert.Equal(t, []string{"name"}, refPropNames(ref.Refs[0].RefProperties))
	})

	for name, tc := range map[string]struct {
		body    string
		status  int
		message string
	}{
		"unknown reference property": {
			`{"query":["space"],"returnReferences":[{"linkOn":"nope"}]}`,
			http.StatusBadRequest, "no such prop",
		},
		"not a reference property": {
			`{"query":["space"],"returnReferences":[{"linkOn":"title"}]}`,
			http.StatusBadRequest, "returnProperties",
		},
		"empty linkOn": {
			`{"query":["space"],"returnReferences":[{"linkOn":""}]}`,
			http.StatusBadRequest, "linkOn",
		},
		"unknown property on the target": {
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor","returnProperties":["nope"]}]}`,
			http.StatusBadRequest, "no such prop",
		},
		"target collection the reference does not point at": {
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor","targetCollection":"Book"}]}`,
			http.StatusBadRequest, "does not target collection",
		},
		"multi-target without targetCollection": {
			`{"query":["space"],"returnReferences":[{"linkOn":"basedOn"}]}`,
			http.StatusBadRequest, "needs targetCollection",
		},
		"multi-target with an unknown target": {
			`{"query":["space"],"returnReferences":[{"linkOn":"basedOn","targetCollection":"Author"}]}`,
			http.StatusBadRequest, "does not target collection",
		},
		"duplicate selector for the same target": {
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor"},{"linkOn":"hasAuthor"}]}`,
			http.StatusBadRequest, "duplicate selector",
		},
		"reference property in a selector's returnProperties": {
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor","returnProperties":["worksFor"]}]}`,
			http.StatusBadRequest, "select it with returnReferences",
		},
	} {
		t.Run(name+" is a 400", func(t *testing.T) {
			_, apiErr := buildParams(t, movieClass(), tc.body)
			require.NotNil(t, apiErr)
			assert.Equal(t, tc.status, apiErr.Status)
			assert.Contains(t, apiErr.Error(), tc.message)
		})
	}

	t.Run("single-target accepts its own target collection", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor","targetCollection":"Author"}]}`)
		require.Nil(t, apiErr)
		ref := refProp(t, searcher, "hasAuthor")
		assert.Equal(t, "Author", ref.Refs[0].ClassName)
		assert.False(t, ref.IncludeTypeName, "single-target selections need no discriminator")
	})

	t.Run("multi-target selects one target per selector, merged into one selection", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnReferences":[
			   {"linkOn":"basedOn","targetCollection":"Book","returnProperties":["isbn"]},
			   {"linkOn":"basedOn","targetCollection":"Comic","returnProperties":["issue"]}]}`)
		require.Nil(t, apiErr)

		// one selection with one SelectClass per target: the resolver indexes
		// selections by name and would drop a second entry
		ref := refProp(t, searcher, "basedOn")
		assert.True(t, ref.IncludeTypeName, "multi-target selections carry the collection discriminator")
		require.Len(t, ref.Refs, 2)
		assert.Equal(t, "Book", ref.Refs[0].ClassName)
		assert.Equal(t, []string{"isbn"}, refPropNames(ref.Refs[0].RefProperties))
		assert.Equal(t, "Comic", ref.Refs[1].ClassName)
		assert.Equal(t, []string{"issue"}, refPropNames(ref.Refs[1].RefProperties))
	})

	t.Run("recursion selects a second hop", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor","returnProperties":["name"],
			   "returnReferences":[{"linkOn":"worksFor","returnProperties":["name"]}]}]}`)
		require.Nil(t, apiErr)

		ref := refProp(t, searcher, "hasAuthor")
		refProps := ref.Refs[0].RefProperties
		require.Len(t, refProps, 2)
		assert.Equal(t, "name", refProps[0].Name)
		nested := refProps[1]
		assert.Equal(t, "worksFor", nested.Name)
		require.Len(t, nested.Refs, 1)
		assert.Equal(t, "Studio", nested.Refs[0].ClassName)
		assert.Equal(t, []string{"name"}, refPropNames(nested.Refs[0].RefProperties))
	})

	t.Run("blobs stay out of an implicit target selection", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor",
			   "returnReferences":[{"linkOn":"worksFor"}]}]}`)
		require.Nil(t, apiErr)
		ref := refProp(t, searcher, "hasAuthor")
		nested := ref.Refs[0].RefProperties[len(ref.Refs[0].RefProperties)-1]
		// logo (blob) and ownedBy (ref) are excluded
		assert.Equal(t, []string{"name"}, refPropNames(nested.Refs[0].RefProperties))
	})
}

func TestParseReturnReferencesMetadata(t *testing.T) {
	t.Run("supported keys map onto the referenced object", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor",
			   "returnMetadata":["id","creationTime","lastUpdateTime"]}]}`)
		require.Nil(t, apiErr)
		addl := refProp(t, searcher, "hasAuthor").Refs[0].AdditionalProperties
		assert.True(t, addl.ID)
		assert.True(t, addl.CreationTimeUnix)
		assert.True(t, addl.LastUpdateTimeUnix)
		assert.False(t, addl.NoProps)
	})

	t.Run("id-only selection tells the db it needs no properties", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor",
			   "returnProperties":[],"returnMetadata":["id"]}]}`)
		require.Nil(t, apiErr)
		assert.True(t, refProp(t, searcher, "hasAuthor").Refs[0].AdditionalProperties.NoProps)
	})

	// a referenced object has no retrieval values, so they are not in the
	// vocabulary at all: the swagger enum rejects them at bind, and the
	// handler's own parser is the direct-call fallback
	for _, entry := range []string{"distance", "certainty", "score", "explainScore", "nope"} {
		t.Run(entry+" is not a reference metadata key", func(t *testing.T) {
			_, apiErr := buildParams(t, movieClass(),
				fmt.Sprintf(`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor","returnMetadata":[%q]}]}`, entry))
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "expected one of id, creationTime, lastUpdateTime")
		})
	}
}

// TestReturnReferencesDepthLimit: the traverser's own probe is untyped and
// would surface as a 500, so the handler rejects the same nesting first.
func TestReturnReferencesDepthLimit(t *testing.T) {
	// Movie -> Author -> Studio -> Studio -> ... , one selector per hop
	selector := func(hops int) string {
		body := `{"linkOn":"worksFor"`
		for i := 1; i < hops; i++ {
			body += `,"returnReferences":[{"linkOn":"ownedBy"`
		}
		body += strings.Repeat("}]", hops-1) + "}"
		return body
	}

	t.Run("within the limit", func(t *testing.T) {
		// hasAuthor + worksFor + 2 x ownedBy = depth 5
		_, apiErr := buildParams(t, movieClass(), fmt.Sprintf(
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor","returnReferences":[%s]}]}`, selector(3)))
		require.Nil(t, apiErr)
	})

	t.Run("beyond the limit is a 400", func(t *testing.T) {
		_, apiErr := buildParams(t, movieClass(), fmt.Sprintf(
			`{"query":["space"],"returnReferences":[{"linkOn":"hasAuthor","returnReferences":[%s]}]}`, selector(4)))
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "QUERY_CROSS_REFERENCE_DEPTH_LIMIT")
	})
}

// TestParseWhere covers the handler's filter validation. Structural
// WhereFilter violations are caught by swagger validation (422) before the
// handler; the 400s here are the semantic failures the handler owns.
func TestParseWhere(t *testing.T) {
	t.Run("valid filter", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"where":{"operator":"And","operands":[
				{"path":["year"],"operator":"GreaterThanEqual","valueInt":1980},
				{"path":["title"],"operator":"Equal","valueText":"Dune"}]}}`)
		require.Nil(t, apiErr)
		require.NotNil(t, searcher.lastParams.Filters)
		assert.Len(t, searcher.lastParams.Filters.Root.Operands, 2)
	})

	t.Run("malformed filter is a 400", func(t *testing.T) {
		_, apiErr := buildParams(t, movieClass(), `{"query":["space"],"where":{"operator":42}}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})

	t.Run("unknown operator is a 400", func(t *testing.T) {
		_, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"where":{"operator":"Nope","path":["year"],"valueInt":1}}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})

	t.Run("unknown property is a 400", func(t *testing.T) {
		_, apiErr := buildParams(t, movieClass(),
			`{"query":["space"],"where":{"operator":"Equal","path":["nope"],"valueText":"x"}}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})
}

func TestBm25KeywordRanking(t *testing.T) {
	t.Run("query maps to KeywordRanking, not module params", func(t *testing.T) {
		searcher, apiErr := buildBm25(t, movieClass(), `{"query":"space opera"}`)
		require.Nil(t, apiErr)
		kw := searcher.lastParams.KeywordRanking
		require.NotNil(t, kw)
		assert.Equal(t, "bm25", kw.Type)
		assert.Equal(t, "space opera", kw.Query)
		assert.Empty(t, kw.Properties)
		assert.False(t, kw.AdditionalExplanations)
		// a keyword search must not carry any vector-search params
		assert.Empty(t, searcher.lastParams.ModuleParams)
	})

	t.Run("explicit empty-string query is a 400", func(t *testing.T) {
		// absent/null query is swagger's 422 at bind (pinned live in the
		// acceptance suite); the handler's own 400 covers the empty string
		_, apiErr := buildBm25(t, movieClass(), `{"query":""}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "query")
	})

	t.Run("query is string-only: the array form fails decode", func(t *testing.T) {
		_, apiErr := buildBm25(t, movieClass(), `{"query":["space"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})
}

// assertQueryPropertiesParsing runs the gRPC-parity property-handling
// contract shared by the keyword endpoints (first letter lowercased,
// "^boost" passes through to the searcher) against one endpoint's builder.
func assertQueryPropertiesParsing(t *testing.T,
	build func(*testing.T, *models.Class, string) (*fakeSearcher, *APIError),
	props func(dto.GetParams) []string,
) {
	tests := []struct {
		name string
		body string
		want []string
	}{
		{"pass through", `{"query":"space","queryProperties":["title"]}`, []string{"title"}},
		{"boost suffix passes through", `{"query":"space","queryProperties":["title^2"]}`, []string{"title^2"}},
		{
			"first letter lowercased (gRPC parity)",
			`{"query":"space","queryProperties":["Title^2"]}`,
			[]string{"title^2"},
		},
		{"omitted searches all searchable properties", `{"query":"space"}`, nil},
		{"empty searches all searchable properties", `{"query":"space","queryProperties":[]}`, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			searcher, apiErr := build(t, movieClass(), tt.body)
			require.Nil(t, apiErr)
			got := props(searcher.lastParams)
			if tt.want == nil {
				assert.Empty(t, got)
			} else {
				assert.Equal(t, tt.want, got)
			}
		})
	}

	t.Run("first letter only, interior caps preserved", func(t *testing.T) {
		class := movieClass()
		class.Properties = append(class.Properties,
			&models.Property{Name: "camelCaseProp", DataType: schema.DataTypeText.PropString()})
		searcher, apiErr := build(t, class, `{"query":"space","queryProperties":["CamelCaseProp"]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"camelCaseProp"}, props(searcher.lastParams))
	})
}

// assertSharedFieldsFlow drives the SearchCommon fields through one
// endpoint's builder and asserts they land in dto.GetParams. requiredFields
// is the search type's own required body fragment, e.g. `"query":"space"`.
func assertSharedFieldsFlow(t *testing.T, requiredFields string,
	build func(*testing.T, *models.Class, string) (*fakeSearcher, *APIError),
) {
	searcher, apiErr := build(t, movieClass(),
		`{`+requiredFields+`,"limit":3,"offset":6,"autoLimit":2,"consistencyLevel":"QUORUM",`+
			`"where":{"path":["year"],"operator":"GreaterThanEqual","valueInt":1980},`+
			`"returnProperties":["title"]}`)
	require.Nil(t, apiErr)
	pagination := searcher.lastParams.Pagination
	assert.Equal(t, 3, pagination.Limit)
	assert.Equal(t, 6, pagination.Offset)
	assert.Equal(t, 2, pagination.Autocut)
	require.NotNil(t, searcher.lastParams.ReplicationProperties)
	assert.Equal(t, "QUORUM", searcher.lastParams.ReplicationProperties.ConsistencyLevel)
	require.NotNil(t, searcher.lastParams.Filters)
	require.Len(t, searcher.lastParams.Properties, 1)
	assert.Equal(t, "title", searcher.lastParams.Properties[0].Name)
}

func TestBm25QueryProperties(t *testing.T) {
	assertQueryPropertiesParsing(t, buildBm25, func(p dto.GetParams) []string {
		return p.KeywordRanking.Properties
	})
}

// TestQueryPropertiesBoost: the "^boost" suffix is validated at the handler,
// where the searcher would otherwise read a malformed one as 0.
func TestQueryPropertiesBoost(t *testing.T) {
	tests := []struct {
		name  string
		props string
		want  string
	}{
		{"non-numeric", `["title^abc"]`, "boost must be a positive number"},
		{"empty", `["title^"]`, "boost must be a positive number"},
		{"zero", `["title^0"]`, "boost must be a positive number"},
		{"negative", `["title^-1"]`, "boost must be a positive number"},
		{"infinite", `["title^inf"]`, "boost must be a positive number"},
		{"nan", `["title^nan"]`, "boost must be a positive number"},
		{"two suffixes", `["title^2^3"]`, "more than one ^boost"},
		{"empty property", `["^2"]`, "must not be empty"},
		{"duplicate property", `["title","title^2"]`, "listed more than once"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for endpoint, body := range map[string]string{
				"bm25":   fmt.Sprintf(`{"query":"x","queryProperties":%s}`, tt.props),
				"hybrid": fmt.Sprintf(`{"query":"x","alpha":1,"queryProperties":%s}`, tt.props),
			} {
				var apiErr *APIError
				if endpoint == "bm25" {
					_, apiErr = buildBm25(t, movieClass(), body)
				} else {
					_, apiErr = buildHybrid(t, movieClass(), body)
				}
				require.NotNil(t, apiErr, endpoint)
				assert.Equal(t, http.StatusBadRequest, apiErr.Status, endpoint)
				assert.Contains(t, apiErr.Error(), tt.want, endpoint)
			}
		})
	}

	t.Run("a valid boost passes through", func(t *testing.T) {
		searcher, apiErr := buildBm25(t, movieClass(), `{"query":"x","queryProperties":["Title^2.5"]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"title^2.5"}, searcher.lastParams.KeywordRanking.Properties)
	})
}

// TestDotPathsRejected: a dot path selects nothing in the engine, so each
// place that takes a property name rejects one.
func TestDotPathsRejected(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		// queryProperties names a searchable field: Catalog also has "secret"
		// with indexSearchable disabled, and a BM25 search that names no
		// properties is rejected before these return-property checks.
		{"returnProperties nested field", `{"query":"x","queryProperties":["title"],"returnProperties":["meta.isbn"]}`, "dot paths are not supported"},
		{"returnProperties through a reference", `{"query":"x","queryProperties":["title"],"returnProperties":["hasAuthor.name"]}`, "dot paths are not supported"},
		{"linkOn with a dot", `{"query":"x","queryProperties":["title"],"returnReferences":[{"linkOn":"hasAuthor.name"}]}`, "must be a reference property name"},
		{"queryProperties nested field", `{"query":"x","queryProperties":["meta.isbn"]}`, "nested fields cannot be keyword-searched"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, apiErr := doBm25(t, newCatalogHandler(t, false), nil, "Catalog", tt.body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
			assert.Contains(t, apiErr.Error(), tt.want)
		})
	}
}

func TestBm25UnknownQueryProperty(t *testing.T) {
	// an entry naming no schema property is a 400 like returnProperties;
	// an existing property without a searchable index is a 422
	for name, body := range map[string]string{
		"unknown":            `{"query":"space","queryProperties":["titel"]}`,
		"unknown with boost": `{"query":"space","queryProperties":["titel^2"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, apiErr := buildBm25(t, movieClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "no such prop")
		})
	}

	t.Run("existing but non-searchable is a 422", func(t *testing.T) {
		_, apiErr := buildBm25(t, unsearchableClass(), `{"query":"space","queryProperties":["code"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "no searchable index")
	})
}

func TestBm25ReturnMetadata(t *testing.T) {
	t.Run("score and explainScore", func(t *testing.T) {
		searcher, apiErr := buildBm25(t, movieClass(),
			`{"query":"space","returnMetadata":["score","explainScore"]}`)
		require.Nil(t, apiErr)
		addl := searcher.lastParams.AdditionalProperties
		assert.True(t, addl.ID)
		assert.True(t, addl.Score)
		assert.True(t, addl.ExplainScore)
		// explainScore also switches on the ranker's explanations (gRPC
		// parity: AdditionalExplanations follows ExplainScore)
		assert.True(t, searcher.lastParams.KeywordRanking.AdditionalExplanations)
	})

	t.Run("explainScore omitted leaves explanations off", func(t *testing.T) {
		searcher, apiErr := buildBm25(t, movieClass(), `{"query":"space","returnMetadata":["score"]}`)
		require.Nil(t, apiErr)
		assert.False(t, searcher.lastParams.KeywordRanking.AdditionalExplanations)
	})

	t.Run("certainty is inapplicable and silently dropped", func(t *testing.T) {
		searcher, apiErr := buildBm25(t, movieClass(),
			`{"query":"space","returnMetadata":["distance","certainty","score"]}`)
		require.Nil(t, apiErr)
		addl := searcher.lastParams.AdditionalProperties
		assert.False(t, addl.Certainty)
		assert.True(t, addl.Score)
	})

	t.Run("creation and update times", func(t *testing.T) {
		searcher, apiErr := buildBm25(t, movieClass(),
			`{"query":"space","returnMetadata":["creationTime","lastUpdateTime"]}`)
		require.Nil(t, apiErr)
		addl := searcher.lastParams.AdditionalProperties
		assert.True(t, addl.CreationTimeUnix)
		assert.True(t, addl.LastUpdateTimeUnix)
	})
}

// TestBm25NeedsNoVectorizer: bm25 is a pure keyword search — collections
// without any vectorizer module are fully searchable (unlike near-text,
// which 422s on them).
func TestBm25NeedsNoVectorizer(t *testing.T) {
	class := movieClass()
	class.Vectorizer = "none"
	_, apiErr := buildBm25(t, class, `{"query":"space"}`)
	assert.Nil(t, apiErr)
}

// TestBm25SharedFields smoke-tests that the SearchCommon fields flow through
// the shared parsers for bm25 exactly as they do for near-text.
func TestBm25SharedFields(t *testing.T) {
	t.Run("shared parsers flow through", func(t *testing.T) {
		assertSharedFieldsFlow(t, `"query":"space"`, buildBm25)
	})

	t.Run("near-text-only fields are unknown fields and ignored", func(t *testing.T) {
		// option-2 contract: fields outside the bm25 schema (targetVector,
		// certainty, distance live in the near-text extension) drop at decode
		searcher, apiErr := buildBm25(t, movieClass(),
			`{"query":"space","targetVector":"nope","certainty":0.9,"distance":0.1,"not_a_field":1}`)
		require.Nil(t, apiErr)
		require.NotNil(t, searcher.lastParams.KeywordRanking)
	})
}

// unsearchableClass has no searchable property: ints are never
// keyword-searchable and its sole text property disables its searchable
// index.
func unsearchableClass() *models.Class {
	searchable := false
	return &models.Class{
		Class:             "Ledger",
		Vectorizer:        "text2vec-contextionary",
		VectorIndexConfig: hnsw.UserConfig{Distance: "cosine"},
		Properties: []*models.Property{
			{Name: "year", DataType: schema.DataTypeInt.PropString()},
			{Name: "code", DataType: schema.DataTypeText.PropString(), IndexSearchable: &searchable},
		},
	}
}

func TestBm25NoSearchableProperties(t *testing.T) {
	// empty queryProperties expand to all searchable properties; with none,
	// the handler pre-checks with 422 (the engine error is the same type)
	for name, body := range map[string]string{
		"omitted": `{"query":"space"}`,
		"empty":   `{"query":"space","queryProperties":[]}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, apiErr := buildBm25(t, unsearchableClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "no searchable properties")
			assert.Contains(t, apiErr.Error(), "indexSearchable")
			assert.Contains(t, apiErr.Error(), "code")
			assert.Contains(t, apiErr.Error(), "Enable indexSearchable on a text property")
			assert.NotContains(t, apiErr.Error(), "search properties")
		})
	}

	t.Run("explicit non-searchable queryProperties are a 422", func(t *testing.T) {
		_, apiErr := buildBm25(t, unsearchableClass(), `{"query":"space","queryProperties":["code"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
	})
}

// mixedSearchableClass is the issue #5888 reproduction: one text property is
// searchable, another has indexSearchable disabled. A BM25 query that does
// not name properties must not silently search only the searchable one.
func mixedSearchableClass() *models.Class {
	off := false
	return &models.Class{
		Class:             "TestCollection",
		Vectorizer:        "text2vec-contextionary",
		VectorIndexConfig: hnsw.UserConfig{Distance: "cosine"},
		Properties: []*models.Property{
			{Name: "title", DataType: schema.DataTypeText.PropString()},
			{Name: "text", DataType: schema.DataTypeText.PropString(), IndexSearchable: &off},
		},
	}
}

func TestBm25DisabledSearchableProperty(t *testing.T) {
	class := mixedSearchableClass()

	for name, body := range map[string]string{
		"omitted": `{"query":"text"}`,
		"empty":   `{"query":"text","queryProperties":[]}`,
	} {
		t.Run("bm25 "+name, func(t *testing.T) {
			_, apiErr := buildBm25(t, class, body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "indexSearchable")
			assert.Contains(t, apiErr.Error(), `"text"`)
		})
	}

	t.Run("bm25 naming the searchable property succeeds", func(t *testing.T) {
		searcher, apiErr := buildBm25(t, class, `{"query":"title","queryProperties":["title"]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"title"}, searcher.lastParams.KeywordRanking.Properties)
	})

	t.Run("bm25 naming the disabled property is a 422", func(t *testing.T) {
		_, apiErr := buildBm25(t, class, `{"query":"text","queryProperties":["text"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "indexSearchable")
		assert.Contains(t, apiErr.Error(), "text")
	})

	for _, alpha := range []string{"0", "0.5"} {
		t.Run("hybrid alpha "+alpha+" without properties is a 422", func(t *testing.T) {
			_, apiErr := buildHybrid(t, class, `{"query":"text","alpha":`+alpha+`}`)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "indexSearchable")
			assert.Contains(t, apiErr.Error(), `"text"`)
		})
	}

	t.Run("hybrid alpha 1 skips the keyword part", func(t *testing.T) {
		_, apiErr := buildHybrid(t, class, `{"query":"text","alpha":1}`)
		assert.Nil(t, apiErr)
	})

	t.Run("hybrid naming the searchable property succeeds below alpha 1", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, class, `{"query":"title","alpha":0,"queryProperties":["title"]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"title"}, searcher.lastParams.HybridSearch.Properties)
	})
}

// decodeNearObjectModel unmarshals a JSON body into the typed near-object
// request model, the way the swagger JSON consumer does (unknown fields
// ignored, type mismatches fail). A decode failure maps to the 400 the
// consumer returns live.
func decodeNearObjectModel(body string) (*models.SearchNearObjectRequest, *APIError) {
	var req models.SearchNearObjectRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		return nil, newAPIError(http.StatusBadRequest, "invalid request body: %v", err)
	}
	return &req, nil
}

// buildNearObject runs the full near-object body -> dto.GetParams conversion
// against the fixture schema, including the reserved-field 422 check that
// the handler runs before buildNearObjectParams.
func buildNearObject(t *testing.T, class *models.Class, body string) (*fakeSearcher, *APIError) {
	t.Helper()
	deps := newTestHandlerWithClass(t, class)

	parsed, apiErr := decodeNearObjectModel(body)
	if apiErr != nil {
		return nil, apiErr
	}
	if apiErr := checkReservedFields(&parsed.SearchCommon); apiErr != nil {
		return nil, apiErr
	}

	params, apiErr := deps.handler.buildNearObjectParams(class, class.Class, parsed, fixtureGetClass(deps), nil)
	if apiErr != nil {
		return nil, apiErr
	}
	deps.searcher.lastParams = params
	return deps.searcher, nil
}

const nearObjectSourceID = "11111111-2222-4333-8444-555555555555"

func TestNearObjectParams(t *testing.T) {
	t.Run("id maps to NearObject, not module or keyword params", func(t *testing.T) {
		searcher, apiErr := buildNearObject(t, movieClass(),
			fmt.Sprintf(`{"id":%q}`, nearObjectSourceID))
		require.Nil(t, apiErr)
		nearObject := searcher.lastParams.NearObject
		require.NotNil(t, nearObject)
		assert.Equal(t, nearObjectSourceID, nearObject.ID)
		assert.Empty(t, nearObject.Beacon)
		assert.Empty(t, searcher.lastParams.ModuleParams)
		assert.Nil(t, searcher.lastParams.KeywordRanking)
		assert.Nil(t, searcher.lastParams.HybridSearch)
	})

	// swagger's required validation rejects an absent or null id with 422 and
	// its uuid format rejects a structurally invalid one; the handler's own
	// 400 covers the direct-call path
	for name, body := range map[string]string{
		"empty string": `{"id":""}`,
		"missing":      `{}`,
		"null":         `{"id":null}`,
	} {
		t.Run(name+" id is a 400", func(t *testing.T) {
			_, apiErr := buildNearObject(t, movieClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "id")
		})
	}
}

// TestNearObjectCertaintyAndDistance mirrors the near-text handling on the
// near-object body: mutual exclusion (gRPC parity), the certainty range
// check, and the deterministic cosine-only 422.
func TestNearObjectCertaintyAndDistance(t *testing.T) {
	body := func(fields string) string {
		return fmt.Sprintf(`{"id":%q%s}`, nearObjectSourceID, fields)
	}

	t.Run("distance sets the cutoff", func(t *testing.T) {
		searcher, apiErr := buildNearObject(t, movieClass(), body(`,"distance":0.4`))
		require.Nil(t, apiErr)
		nearObject := searcher.lastParams.NearObject
		assert.Equal(t, 0.4, nearObject.Distance)
		assert.True(t, nearObject.WithDistance)
	})

	t.Run("certainty on a cosine index", func(t *testing.T) {
		searcher, apiErr := buildNearObject(t, movieClass(), body(`,"certainty":0.8`))
		require.Nil(t, apiErr)
		nearObject := searcher.lastParams.NearObject
		assert.Equal(t, 0.8, nearObject.Certainty)
		assert.False(t, nearObject.WithDistance)
	})

	t.Run("both certainty and distance is a 400", func(t *testing.T) {
		_, apiErr := buildNearObject(t, movieClass(), body(`,"certainty":0.8,"distance":0.4`))
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "certainty")
	})

	t.Run("certainty outside [0,1] is a 400", func(t *testing.T) {
		for _, fields := range []string{`,"certainty":-0.1`, `,"certainty":1.1`} {
			_, apiErr := buildNearObject(t, movieClass(), body(fields))
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
		}
	})

	t.Run("certainty on a non-cosine index is a 422", func(t *testing.T) {
		class := movieClass()
		class.VectorIndexConfig = hnsw.UserConfig{Distance: "l2-squared"}
		_, apiErr := buildNearObject(t, class, body(`,"certainty":0.8`))
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "certainty")
	})
}

// TestNearObjectNeedsNoVectorizer: the source object's stored vector anchors
// the search, so collections without any vectorizer module are fully
// searchable (unlike near-text, and unlike hybrid above alpha 0).
func TestNearObjectNeedsNoVectorizer(t *testing.T) {
	class := movieClass()
	class.Vectorizer = "none"
	_, apiErr := buildNearObject(t, class, fmt.Sprintf(`{"id":%q}`, nearObjectSourceID))
	assert.Nil(t, apiErr)
}

func TestNearObjectTargetVectors(t *testing.T) {
	t.Run("sole named vector selected implicitly", func(t *testing.T) {
		searcher, apiErr := buildNearObject(t, namedVectorsClass("title_vec"),
			fmt.Sprintf(`{"id":%q}`, nearObjectSourceID))
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"title_vec"}, searcher.lastParams.NearObject.TargetVectors)
	})

	t.Run("multiple named vectors require targetVector", func(t *testing.T) {
		_, apiErr := buildNearObject(t, namedVectorsClass("title_vec", "summary_vec"),
			fmt.Sprintf(`{"id":%q}`, nearObjectSourceID))
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)

		searcher, apiErr := buildNearObject(t, namedVectorsClass("title_vec", "summary_vec"),
			fmt.Sprintf(`{"id":%q,"targetVector":"summary_vec"}`, nearObjectSourceID))
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"summary_vec"}, searcher.lastParams.NearObject.TargetVectors)
	})

	t.Run("unknown targetVector is a 400", func(t *testing.T) {
		_, apiErr := buildNearObject(t, namedVectorsClass("title_vec"),
			fmt.Sprintf(`{"id":%q,"targetVector":"nope"}`, nearObjectSourceID))
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})

	t.Run("targetVectors with a combination", func(t *testing.T) {
		searcher, apiErr := buildNearObject(t, namedVectorsClass("title_vec", "plot_vec"),
			fmt.Sprintf(`{"id":%q,"targetVectors":["plot_vec","title_vec"],"targetCombination":{"method":"average"}}`, nearObjectSourceID))
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"plot_vec", "title_vec"}, searcher.lastParams.NearObject.TargetVectors)
		assert.Equal(t, &dto.TargetCombination{Type: dto.Average, Weights: []float32{0.5, 0.5}}, searcher.lastParams.TargetVectorCombination)
	})

	for _, tt := range targetVectorListErrorCases() {
		t.Run(tt.name, func(t *testing.T) {
			_, apiErr := buildNearObject(t, namedVectorsClass("title_vec", "plot_vec"),
				fmt.Sprintf(`{"id":%q,%s}`, nearObjectSourceID, tt.fields))
			require.NotNil(t, apiErr)
			assert.Equal(t, tt.status, apiErr.Status)
			assert.Contains(t, apiErr.Error(), tt.want)
		})
	}
}

func TestNearObjectReturnMetadata(t *testing.T) {
	t.Run("certainty stays requested on a cosine index", func(t *testing.T) {
		// near-object is a vector search: the certainty flag is NOT
		// force-cleared (gRPC parity), subject only to the
		// cosine-compatibility silent drop
		searcher, apiErr := buildNearObject(t, movieClass(),
			fmt.Sprintf(`{"id":%q,"returnMetadata":["distance","certainty"]}`, nearObjectSourceID))
		require.Nil(t, apiErr)
		addl := searcher.lastParams.AdditionalProperties
		assert.True(t, addl.Certainty)
		assert.True(t, addl.Distance)
	})

	t.Run("certainty silently dropped on a non-cosine index", func(t *testing.T) {
		class := movieClass()
		class.VectorIndexConfig = hnsw.UserConfig{Distance: "l2-squared"}
		searcher, apiErr := buildNearObject(t, class,
			fmt.Sprintf(`{"id":%q,"returnMetadata":["distance","certainty"]}`, nearObjectSourceID))
		require.Nil(t, apiErr)
		addl := searcher.lastParams.AdditionalProperties
		assert.False(t, addl.Certainty)
		assert.True(t, addl.Distance)
	})
}

// TestNearObjectSharedFields smoke-tests that the SearchCommon fields flow
// through the shared parsers for near-object exactly as for the other
// search types.
func TestNearObjectSharedFields(t *testing.T) {
	assertSharedFieldsFlow(t, fmt.Sprintf(`"id":%q`, nearObjectSourceID), buildNearObject)
}

// decodeNearVectorModel unmarshals a JSON body into the typed near-vector
// request model, the way the swagger JSON consumer does (unknown fields
// ignored, type mismatches fail). A decode failure maps to the 400 the
// consumer returns live.
func decodeNearVectorModel(body string) (*models.SearchNearVectorRequest, *APIError) {
	var req models.SearchNearVectorRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		return nil, newAPIError(http.StatusBadRequest, "invalid request body: %v", err)
	}
	return &req, nil
}

// buildNearVector runs the full near-vector body -> dto.GetParams conversion
// against the fixture schema, including the reserved-field 422 check that the
// handler runs before buildNearVectorParams.
func buildNearVector(t *testing.T, class *models.Class, body string) (*fakeSearcher, *APIError) {
	t.Helper()
	deps := newTestHandlerWithClass(t, class)

	parsed, apiErr := decodeNearVectorModel(body)
	if apiErr != nil {
		return nil, apiErr
	}
	if apiErr := checkReservedFields(&parsed.SearchCommon); apiErr != nil {
		return nil, apiErr
	}

	params, apiErr := deps.handler.buildNearVectorParams(class, class.Class, parsed, fixtureGetClass(deps), nil)
	if apiErr != nil {
		return nil, apiErr
	}
	deps.searcher.lastParams = params
	return deps.searcher, nil
}

func TestNearVectorParams(t *testing.T) {
	t.Run("vector maps to NearVector, not module or keyword params", func(t *testing.T) {
		searcher, apiErr := buildNearVector(t, movieClass(), `{"vector":[0.1,-0.2,0.3]}`)
		require.Nil(t, apiErr)
		nearVector := searcher.lastParams.NearVector
		require.NotNil(t, nearVector)
		require.Len(t, nearVector.Vectors, 1)
		assert.Equal(t, []float32{0.1, -0.2, 0.3}, nearVector.Vectors[0])
		assert.Empty(t, searcher.lastParams.ModuleParams)
		assert.Nil(t, searcher.lastParams.KeywordRanking)
		assert.Nil(t, searcher.lastParams.HybridSearch)
	})

	t.Run("whole numbers are read as a vector", func(t *testing.T) {
		searcher, apiErr := buildNearVector(t, movieClass(), `{"vector":[1,0,-2]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []float32{1, 0, -2}, searcher.lastParams.NearVector.Vectors[0])
	})
}

// TestNearVectorShape: the spec leaves `vector` untyped (a vector and a
// multi-vector share the field), so the handler checks the shape. `vector` is
// not required by the spec (vectorPerTarget is its alternative), so the
// handler rejects an absent or null vector with the 422 v1.41.0 returned.
func TestNearVectorShape(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		wantStatus int
		want       string
	}{
		{"missing", `{}`, http.StatusUnprocessableEntity, errVectorXorVectorPerTarget},
		{"null", `{"vector":null}`, http.StatusUnprocessableEntity, errVectorXorVectorPerTarget},
		{"empty array", `{"vector":[]}`, http.StatusBadRequest, errVectorNotNumbers},
		{"string entry", `{"vector":["0.1"]}`, http.StatusBadRequest, errVectorNotNumbers},
		{"null entry", `{"vector":[0.1,null]}`, http.StatusBadRequest, errVectorNotNumbers},
		{"boolean entry", `{"vector":[true]}`, http.StatusBadRequest, errVectorNotNumbers},
		{"bare number", `{"vector":0.5}`, http.StatusBadRequest, errVectorNotNumbers},
		{"object", `{"vector":{"title_vec":[0.1]}}`, http.StatusBadRequest, errVectorNotNumbers},
		{"outside float32 range", `{"vector":[0.1,1e39]}`, http.StatusBadRequest, "vector[1] does not fit a 32-bit float"},
		{"array of vectors", `{"vector":[[0.1,0.2],[0.3,0.4]]}`, http.StatusUnprocessableEntity, "multi-vector"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, apiErr := buildNearVector(t, movieClass(), tt.body)
			require.NotNil(t, apiErr)
			assert.Equal(t, tt.wantStatus, apiErr.Status)
			assert.Contains(t, apiErr.Error(), tt.want)
		})
	}
}

// TestNearVectorCertaintyAndDistance: the cutoffs reach the near-vector
// params; their rules are pinned on near-object, through the shared
// parseCertaintyDistance.
func TestNearVectorCertaintyAndDistance(t *testing.T) {
	body := func(fields string) string {
		return fmt.Sprintf(`{"vector":[0.1,0.2]%s}`, fields)
	}

	t.Run("distance sets the cutoff", func(t *testing.T) {
		searcher, apiErr := buildNearVector(t, movieClass(), body(`,"distance":0.4`))
		require.Nil(t, apiErr)
		nearVector := searcher.lastParams.NearVector
		assert.Equal(t, 0.4, nearVector.Distance)
		assert.True(t, nearVector.WithDistance)
	})

	t.Run("certainty on a cosine index", func(t *testing.T) {
		searcher, apiErr := buildNearVector(t, movieClass(), body(`,"certainty":0.8`))
		require.Nil(t, apiErr)
		nearVector := searcher.lastParams.NearVector
		assert.Equal(t, 0.8, nearVector.Certainty)
		assert.False(t, nearVector.WithDistance)
	})
}

// TestNearVectorNeedsNoVectorizer: the caller brings the query vector, so
// collections without any vectorizer module — the endpoint's main audience —
// are fully searchable.
func TestNearVectorNeedsNoVectorizer(t *testing.T) {
	class := movieClass()
	class.Vectorizer = "none"
	_, apiErr := buildNearVector(t, class, `{"vector":[0.1,0.2]}`)
	assert.Nil(t, apiErr)
}

func TestNearVectorTargetVectors(t *testing.T) {
	t.Run("sole named vector selected implicitly", func(t *testing.T) {
		searcher, apiErr := buildNearVector(t, namedVectorsClass("title_vec"), `{"vector":[0.1,0.2]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"title_vec"}, searcher.lastParams.NearVector.TargetVectors)
	})

	t.Run("multiple named vectors require targetVector", func(t *testing.T) {
		_, apiErr := buildNearVector(t, namedVectorsClass("title_vec", "summary_vec"), `{"vector":[0.1,0.2]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)

		searcher, apiErr := buildNearVector(t, namedVectorsClass("title_vec", "summary_vec"),
			`{"vector":[0.1,0.2],"targetVector":"summary_vec"}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"summary_vec"}, searcher.lastParams.NearVector.TargetVectors)
	})

	t.Run("unknown targetVector is a 400", func(t *testing.T) {
		_, apiErr := buildNearVector(t, namedVectorsClass("title_vec"),
			`{"vector":[0.1,0.2],"targetVector":"nope"}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})

	// a flat vector cannot search a multi-vector index; gRPC rejects the same
	// direction, so the endpoint must not fall through to the engine
	t.Run("multi-vector target is a 422", func(t *testing.T) {
		tests := []struct {
			name  string
			class *models.Class
			body  string
		}{
			{
				name:  "sole named vector, selected implicitly",
				class: multiVectorClass(namedVectorsClass("colbert_vec"), "colbert_vec"),
				body:  `{"vector":[0.1,0.2]}`,
			},
			{
				name:  "named explicitly beside a regular vector",
				class: multiVectorClass(namedVectorsClass("title_vec", "colbert_vec"), "colbert_vec"),
				body:  `{"vector":[0.1,0.2],"targetVector":"colbert_vec"}`,
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				_, apiErr := buildNearVector(t, tt.class, tt.body)
				require.NotNil(t, apiErr)
				assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
				assert.Contains(t, apiErr.Error(), `target vector "colbert_vec" is a multi-vector index`)
			})
		}
	})

	t.Run("regular target beside a multi-vector one is searchable", func(t *testing.T) {
		searcher, apiErr := buildNearVector(t, multiVectorClass(namedVectorsClass("title_vec", "colbert_vec"), "colbert_vec"),
			`{"vector":[0.1,0.2],"targetVector":"title_vec"}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"title_vec"}, searcher.lastParams.NearVector.TargetVectors)
	})

	t.Run("multi-vector index in targetVectors is a 422", func(t *testing.T) {
		_, apiErr := buildNearVector(t, multiVectorClass(namedVectorsClass("title_vec", "colbert_vec"), "colbert_vec"),
			`{"vector":[0.1,0.2],"targetVectors":["title_vec","colbert_vec"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
		assert.Contains(t, apiErr.Error(), `target vector "colbert_vec" is a multi-vector index`)
	})

	for _, tt := range targetVectorListErrorCases() {
		t.Run(tt.name, func(t *testing.T) {
			_, apiErr := buildNearVector(t, namedVectorsClass("title_vec", "plot_vec"), `{"vector":[0.1,0.2],`+tt.fields+`}`)
			require.NotNil(t, apiErr)
			assert.Equal(t, tt.status, apiErr.Status)
			assert.Contains(t, apiErr.Error(), tt.want)
		})
	}
}

func TestNearVectorPerTarget(t *testing.T) {
	class := func() *models.Class { return namedVectorsClass("title_vec", "plot_vec") }

	t.Run("one vector per target, in targetVectors order", func(t *testing.T) {
		searcher, apiErr := buildNearVector(t, class(),
			`{"vectorPerTarget":{"title_vec":[0.1,0.2],"plot_vec":[0.3,0.4,0.5]},"targetVectors":["plot_vec","title_vec"]}`)
		require.Nil(t, apiErr)
		nearVector := searcher.lastParams.NearVector
		assert.Equal(t, []string{"plot_vec", "title_vec"}, nearVector.TargetVectors)
		assert.Equal(t, []models.Vector{[]float32{0.3, 0.4, 0.5}, []float32{0.1, 0.2}}, nearVector.Vectors)
		assert.Equal(t, &dto.TargetCombination{Type: dto.Minimum}, searcher.lastParams.TargetVectorCombination)
	})

	t.Run("single target via targetVector", func(t *testing.T) {
		searcher, apiErr := buildNearVector(t, class(), `{"vectorPerTarget":{"title_vec":[0.1,0.2]},"targetVector":"title_vec"}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []models.Vector{[]float32{0.1, 0.2}}, searcher.lastParams.NearVector.Vectors)
		assert.Nil(t, searcher.lastParams.TargetVectorCombination)
	})

	t.Run("single vector fans out to every target", func(t *testing.T) {
		searcher, apiErr := buildNearVector(t, class(), `{"vector":[0.1,0.2],"targetVectors":["title_vec","plot_vec"]}`)
		require.Nil(t, apiErr)
		nearVector := searcher.lastParams.NearVector
		assert.Equal(t, []string{"title_vec", "plot_vec"}, nearVector.TargetVectors)
		assert.Equal(t, []models.Vector{[]float32{0.1, 0.2}, []float32{0.1, 0.2}}, nearVector.Vectors)
	})

	tests := []struct {
		name   string
		body   string
		status int
		want   string
	}{
		{
			name: "both vector and vectorPerTarget", body: `{"vector":[0.1],"vectorPerTarget":{"title_vec":[0.1]},"targetVector":"title_vec"}`,
			status: http.StatusUnprocessableEntity, want: errVectorXorVectorPerTarget,
		},
		{
			name: "missing target", body: `{"vectorPerTarget":{"title_vec":[0.1]},"targetVectors":["title_vec","plot_vec"]}`,
			status: http.StatusUnprocessableEntity, want: `vector for target "plot_vec" is required`,
		},
		{
			name: "extra key", body: `{"vectorPerTarget":{"title_vec":[0.1],"plot_vec":[0.2]},"targetVector":"title_vec"}`,
			status: http.StatusUnprocessableEntity, want: "vectorPerTarget[plot_vec]: not a target vector of this request",
		},
		{
			name: "empty object", body: `{"vectorPerTarget":{},"targetVector":"title_vec"}`,
			status: http.StatusBadRequest, want: "vectorPerTarget must be a non-empty object",
		},
		{
			// the model types the field as a map, so the body decoder rejects it
			name: "not an object", body: `{"vectorPerTarget":[0.1],"targetVector":"title_vec"}`,
			status: http.StatusBadRequest, want: "cannot unmarshal array",
		},
		{
			name: "bad vector value names the target", body: `{"vectorPerTarget":{"title_vec":["x"]},"targetVector":"title_vec"}`,
			status: http.StatusBadRequest, want: "vectorPerTarget[title_vec]: " + errVectorNotNumbers,
		},
		{
			name: "multi-vector value", body: `{"vectorPerTarget":{"title_vec":[[0.1],[0.2]]},"targetVector":"title_vec"}`,
			status: http.StatusUnprocessableEntity, want: "multi-vector search is not yet supported",
		},
		{
			name: "no target resolved: several named vectors", body: `{"vectorPerTarget":{"title_vec":[0.1]}}`,
			status: http.StatusUnprocessableEntity, want: "multiple vectors, but no target vectors were provided",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, apiErr := buildNearVector(t, class(), tt.body)
			require.NotNil(t, apiErr)
			assert.Equal(t, tt.status, apiErr.Status)
			assert.Contains(t, apiErr.Error(), tt.want)
		})
	}

	t.Run("legacy collection rejects vectorPerTarget", func(t *testing.T) {
		_, apiErr := buildNearVector(t, movieClass(), `{"vectorPerTarget":{"title_vec":[0.1]}}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "vectorPerTarget requires named target vectors")
	})

	t.Run("sole named vector selected implicitly", func(t *testing.T) {
		searcher, apiErr := buildNearVector(t, namedVectorsClass("title_vec"), `{"vectorPerTarget":{"title_vec":[0.1]}}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []models.Vector{[]float32{0.1}}, searcher.lastParams.NearVector.Vectors)
	})
}

// TestNearVectorSharedFields smoke-tests that the SearchCommon fields flow
// through the shared parsers for near-vector exactly as for the other search
// types.
func TestNearVectorSharedFields(t *testing.T) {
	assertSharedFieldsFlow(t, `"vector":[0.1,0.2]`, buildNearVector)
}

// decodeHybridModel unmarshals a JSON body into the typed hybrid request
// model, the way the swagger JSON consumer does (unknown fields ignored, type
// mismatches fail). A decode failure maps to the 400 the consumer returns
// live.
func decodeHybridModel(body string) (*models.SearchHybridRequest, *APIError) {
	var req models.SearchHybridRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		return nil, newAPIError(http.StatusBadRequest, "invalid request body: %v", err)
	}
	return &req, nil
}

// buildHybrid runs the full hybrid body -> dto.GetParams conversion against
// the fixture schema, including the reserved-field 422 check that the handler
// runs before buildHybridParams.
func buildHybrid(t *testing.T, class *models.Class, body string) (*fakeSearcher, *APIError) {
	t.Helper()
	deps := newTestHandlerWithClass(t, class)

	parsed, apiErr := decodeHybridModel(body)
	if apiErr != nil {
		return nil, apiErr
	}
	if apiErr := checkReservedFields(&parsed.SearchCommon); apiErr != nil {
		return nil, apiErr
	}

	params, apiErr := deps.handler.buildHybridParams(class, class.Class, parsed, fixtureGetClass(deps), nil)
	if apiErr != nil {
		return nil, apiErr
	}
	deps.searcher.lastParams = params
	return deps.searcher, nil
}

func TestHybridParams(t *testing.T) {
	t.Run("query maps to HybridSearch, not module or keyword params", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, movieClass(), `{"query":"space opera"}`)
		require.Nil(t, apiErr)
		hybrid := searcher.lastParams.HybridSearch
		require.NotNil(t, hybrid)
		assert.Equal(t, "space opera", hybrid.Query)
		assert.Empty(t, hybrid.Properties)
		assert.Empty(t, searcher.lastParams.ModuleParams)
		assert.Nil(t, searcher.lastParams.KeywordRanking)
	})

	// swagger's required validation rejects an absent or null query with 422
	// before the handler; the handler's own 400 covers the explicit empty
	// string (which passes bind) and the direct-call path
	for name, body := range map[string]string{
		"empty string": `{"query":""}`,
		"missing":      `{}`,
		"null":         `{"query":null}`,
	} {
		t.Run(name+" query is a 400", func(t *testing.T) {
			_, apiErr := buildHybrid(t, movieClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "query")
		})
	}

	t.Run("query is string-only: the array form fails decode", func(t *testing.T) {
		_, apiErr := buildHybrid(t, movieClass(), `{"query":["space"]}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})
}

// TestHybridAlpha pins the gRPC/GraphQL-parity alpha semantics: omitted
// defaults to the shared 0.75, 0 and 1 are valid endpoints of the range, and
// anything outside [0, 1] is the GraphQL parser's rejection.
func TestHybridAlpha(t *testing.T) {
	t.Run("omitted defaults to 0.75", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, movieClass(), `{"query":"space"}`)
		require.Nil(t, apiErr)
		assert.Equal(t, 0.75, searcher.lastParams.HybridSearch.Alpha)
	})

	for body, want := range map[string]float64{
		`{"query":"space","alpha":0}`:    0,
		`{"query":"space","alpha":0.3}`:  0.3,
		`{"query":"space","alpha":1}`:    1,
		`{"query":"space","alpha":null}`: 0.75,
	} {
		t.Run(body, func(t *testing.T) {
			searcher, apiErr := buildHybrid(t, movieClass(), body)
			require.Nil(t, apiErr)
			assert.Equal(t, want, searcher.lastParams.HybridSearch.Alpha)
		})
	}

	for _, body := range []string{
		`{"query":"space","alpha":-0.1}`,
		`{"query":"space","alpha":1.1}`,
	} {
		t.Run(body+" is a 400", func(t *testing.T) {
			_, apiErr := buildHybrid(t, movieClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "alpha")
		})
	}
}

// TestHybridFusionType pins the fusion mapping and the shared default:
// omitted means relativeScore (common_filters.HybridFusionDefault, the same
// default gRPC and GraphQL apply).
func TestHybridFusionType(t *testing.T) {
	tests := []struct {
		name string
		body string
		want int
	}{
		{"omitted defaults to relativeScore", `{"query":"space"}`, common_filters.HybridRelativeScoreFusion},
		{"ranked", `{"query":"space","fusionType":"ranked"}`, common_filters.HybridRankedFusion},
		{"relativeScore", `{"query":"space","fusionType":"relativeScore"}`, common_filters.HybridRelativeScoreFusion},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			searcher, apiErr := buildHybrid(t, movieClass(), tt.body)
			require.Nil(t, apiErr)
			assert.Equal(t, tt.want, searcher.lastParams.HybridSearch.FusionAlgorithm)
		})
	}

	t.Run("unknown value is a 400", func(t *testing.T) {
		// the swagger enum rejects it with 422 before the handler; the
		// handler's 400 is the defensive fallback for the direct-call path
		_, apiErr := buildHybrid(t, movieClass(), `{"query":"space","fusionType":"best"}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "fusionType")
	})
}

func TestHybridMaxVectorDistance(t *testing.T) {
	t.Run("sets the distance cutoff", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, movieClass(), `{"query":"space","maxVectorDistance":0.4}`)
		require.Nil(t, apiErr)
		hybrid := searcher.lastParams.HybridSearch
		assert.Equal(t, float32(0.4), hybrid.Distance)
		assert.True(t, hybrid.WithDistance)
	})

	t.Run("omitted leaves the cutoff off", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, movieClass(), `{"query":"space"}`)
		require.Nil(t, apiErr)
		assert.False(t, searcher.lastParams.HybridSearch.WithDistance)
	})

	t.Run("alpha 0 rejects the cutoff", func(t *testing.T) {
		// at alpha 0 the vector part never runs, so the cutoff would be
		// silently ignored rather than applied
		_, apiErr := buildHybrid(t, movieClass(), `{"query":"space","alpha":0,"maxVectorDistance":0.4}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "maxVectorDistance requires alpha > 0")
	})

	t.Run("any alpha above 0 accepts the cutoff", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, movieClass(), `{"query":"space","alpha":0.5,"maxVectorDistance":0.4}`)
		require.Nil(t, apiErr)
		assert.True(t, searcher.lastParams.HybridSearch.WithDistance)
	})
}

func TestHybridQueryProperties(t *testing.T) {
	assertQueryPropertiesParsing(t, buildHybrid, func(p dto.GetParams) []string {
		return p.HybridSearch.Properties
	})
}

// TestHybridVectorizerOnlyAboveAlphaZero: the vector part is skipped entirely
// at alpha 0 (engine behavior), so a pure keyword hybrid search runs on
// collections without any vectorizer module; any alpha above 0 needs one.
func TestHybridVectorizerOnlyAboveAlphaZero(t *testing.T) {
	noVectorizer := movieClass()
	noVectorizer.Vectorizer = "none"

	t.Run("alpha 0 needs no vectorizer", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, noVectorizer, `{"query":"space","alpha":0}`)
		require.Nil(t, apiErr)
		assert.Equal(t, float64(0), searcher.lastParams.HybridSearch.Alpha)
	})

	t.Run("above 0 without a vectorizer is a 422", func(t *testing.T) {
		_, apiErr := buildHybrid(t, noVectorizer, `{"query":"space"}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
		assert.Contains(t, apiErr.Error(), "vectorizer")
		assert.Contains(t, apiErr.Error(), "alpha")
	})
}

// TestHybridVector: a supplied vector replaces the vectorized query for the
// vector part, so no vectorizer module is needed and none is called.
func TestHybridVector(t *testing.T) {
	noVectorizer := movieClass()
	noVectorizer.Vectorizer = "none"

	t.Run("accepted", func(t *testing.T) {
		tests := []struct {
			name         string
			class        *models.Class
			body         string
			wantAlpha    float64
			wantFusion   int
			wantProps    []string
			wantDistance bool
			wantTargets  []string
		}{
			{
				name:       "collection without a vectorizer",
				class:      noVectorizer,
				body:       `{"query":"space","alpha":0.6,"fusionType":"ranked","queryProperties":["title"],"vector":[0.1,-0.2,0.3]}`,
				wantAlpha:  0.6,
				wantFusion: common_filters.HybridRankedFusion,
				wantProps:  []string{"title"},
			},
			{
				name:       "supplied vector wins over the vectorizer",
				class:      movieClass(),
				body:       `{"query":"space","vector":[0.1,-0.2,0.3]}`,
				wantAlpha:  common_filters.DefaultAlpha,
				wantFusion: common_filters.HybridFusionDefault,
			},
			{
				name:         "with maxVectorDistance",
				class:        noVectorizer,
				body:         `{"query":"space","alpha":1,"maxVectorDistance":0.4,"vector":[0.1,-0.2,0.3]}`,
				wantAlpha:    1,
				wantFusion:   common_filters.HybridFusionDefault,
				wantDistance: true,
			},
			{
				name:        "sole named vector",
				class:       namedVectorsClass("title_vec"),
				body:        `{"query":"space","vector":[0.1,-0.2,0.3]}`,
				wantAlpha:   common_filters.DefaultAlpha,
				wantFusion:  common_filters.HybridFusionDefault,
				wantTargets: []string{"title_vec"},
			},
			{
				name:        "explicit targetVector among several named vectors",
				class:       namedVectorsClass("title_vec", "summary_vec"),
				body:        `{"query":"space","targetVector":"summary_vec","vector":[0.1,-0.2,0.3]}`,
				wantAlpha:   common_filters.DefaultAlpha,
				wantFusion:  common_filters.HybridFusionDefault,
				wantTargets: []string{"summary_vec"},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				searcher, apiErr := buildHybrid(t, tt.class, tt.body)
				require.Nil(t, apiErr)
				hybrid := searcher.lastParams.HybridSearch
				require.NotNil(t, hybrid)
				assert.Equal(t, []float32{0.1, -0.2, 0.3}, hybrid.Vector)
				assert.Equal(t, "space", hybrid.Query)
				assert.Equal(t, tt.wantAlpha, hybrid.Alpha)
				assert.Equal(t, tt.wantFusion, hybrid.FusionAlgorithm)
				assert.Equal(t, tt.wantProps, hybrid.Properties)
				assert.Equal(t, tt.wantDistance, hybrid.WithDistance)
				assert.Equal(t, tt.wantTargets, hybrid.TargetVectors)
				if tt.wantDistance {
					assert.Equal(t, float32(0.4), hybrid.Distance)
				}
			})
		}
	})

	t.Run("omitted leaves the vector unset", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, movieClass(), `{"query":"space"}`)
		require.Nil(t, apiErr)
		assert.Nil(t, searcher.lastParams.HybridSearch.Vector)
	})

	t.Run("rejected", func(t *testing.T) {
		tests := []struct {
			name       string
			class      *models.Class
			body       string
			wantStatus int
			want       string
		}{
			{"alpha 0", movieClass(), `{"query":"space","alpha":0,"vector":[0.1,0.2]}`, http.StatusBadRequest, "vector requires alpha > 0"},
			// null counts as absent, so the missing vectorizer still matters
			{"null without a vectorizer", noVectorizer, `{"query":"space","vector":null}`, http.StatusUnprocessableEntity, "vectorizer"},
			{"empty query", noVectorizer, `{"query":"","alpha":1,"vector":[0.1,0.2]}`, http.StatusBadRequest, errQueryEmpty},
			{"empty array", noVectorizer, `{"query":"space","vector":[]}`, http.StatusBadRequest, errVectorNotNumbers},
			{"array of vectors", noVectorizer, `{"query":"space","vector":[[0.1,0.2],[0.3,0.4]]}`, http.StatusUnprocessableEntity, "multi-vector"},
			{
				"multi-vector target", multiVectorClass(namedVectorsClass("colbert_vec"), "colbert_vec"),
				`{"query":"space","vector":[0.1,0.2]}`, http.StatusUnprocessableEntity, `target vector "colbert_vec" is a multi-vector index`,
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				_, apiErr := buildHybrid(t, tt.class, tt.body)
				require.NotNil(t, apiErr)
				assert.Equal(t, tt.wantStatus, apiErr.Status)
				assert.Contains(t, apiErr.Error(), tt.want)
			})
		}
	})
}

func TestHybridNoSearchableProperties(t *testing.T) {
	// the keyword part expands empty queryProperties to all searchable
	// properties; below alpha 1 a collection with none is a 422, at alpha 1
	// the keyword part is skipped and the search is legitimately pure-vector
	for name, body := range map[string]string{
		"default alpha": `{"query":"space"}`,
		"alpha 0":       `{"query":"space","alpha":0}`,
		"alpha 0.5":     `{"query":"space","alpha":0.5}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, apiErr := buildHybrid(t, unsearchableClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "no searchable properties")
			assert.Contains(t, apiErr.Error(), "Enable indexSearchable on a text property")
			assert.NotContains(t, apiErr.Error(), "search properties")
		})
	}

	t.Run("alpha 1 skips the keyword part", func(t *testing.T) {
		_, apiErr := buildHybrid(t, unsearchableClass(), `{"query":"space","alpha":1}`)
		assert.Nil(t, apiErr)
	})

	// the searchability of an explicit property is checked at every alpha:
	// the searcher only ever sees the keyword part below alpha 1
	for name, body := range map[string]string{
		"alpha 0":   `{"query":"space","alpha":0,"queryProperties":["code"]}`,
		"alpha 0.5": `{"query":"space","alpha":0.5,"queryProperties":["code"]}`,
		"alpha 1":   `{"query":"space","alpha":1,"queryProperties":["code"]}`,
	} {
		t.Run("explicit non-searchable queryProperties are a 422 at "+name, func(t *testing.T) {
			_, apiErr := buildHybrid(t, unsearchableClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
		})
	}
}

func TestHybridUnknownQueryProperty(t *testing.T) {
	// same contract as bm25: an entry naming no schema property is a 400;
	// an existing property without a searchable index is a 422
	for name, body := range map[string]string{
		"unknown":            `{"query":"space","queryProperties":["titel"]}`,
		"unknown with boost": `{"query":"space","queryProperties":["titel^2"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, apiErr := buildHybrid(t, movieClass(), body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Status)
			assert.Contains(t, apiErr.Error(), "no such prop")
		})
	}
}

func TestHybridTargetVectors(t *testing.T) {
	t.Run("legacy vector collection needs no target", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, movieClass(), `{"query":"space"}`)
		require.Nil(t, apiErr)
		assert.Empty(t, searcher.lastParams.HybridSearch.TargetVectors)
	})

	t.Run("sole named vector selected implicitly", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, namedVectorsClass("title_vec"), `{"query":"space"}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"title_vec"}, searcher.lastParams.HybridSearch.TargetVectors)
	})

	t.Run("multiple named vectors require targetVector", func(t *testing.T) {
		_, apiErr := buildHybrid(t, namedVectorsClass("title_vec", "summary_vec"), `{"query":"space"}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)

		searcher, apiErr := buildHybrid(t, namedVectorsClass("title_vec", "summary_vec"),
			`{"query":"space","targetVector":"summary_vec"}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"summary_vec"}, searcher.lastParams.HybridSearch.TargetVectors)
	})

	t.Run("unknown targetVector is a 400", func(t *testing.T) {
		_, apiErr := buildHybrid(t, namedVectorsClass("title_vec"), `{"query":"space","targetVector":"nope"}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})

	// the hybrid engine fans HybridSearch.Vector out to every target itself
	// (explorer_hybrid.go), so the single vector stays as is
	t.Run("targetVectors with a vector and a combination", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, namedVectorsClass("title_vec", "plot_vec"),
			`{"query":"space","vector":[0.1,0.2],"targetVectors":["plot_vec","title_vec"],`+
				`"targetCombination":{"method":"relativeScore","weights":{"title_vec":0.3,"plot_vec":0.7}}}`)
		require.Nil(t, apiErr)
		hybrid := searcher.lastParams.HybridSearch
		assert.Equal(t, []string{"plot_vec", "title_vec"}, hybrid.TargetVectors)
		assert.Equal(t, []float32{0.1, 0.2}, hybrid.Vector)
		assert.Equal(t, &dto.TargetCombination{Type: dto.RelativeScore, Weights: []float32{0.7, 0.3}},
			searcher.lastParams.TargetVectorCombination)
	})

	t.Run("targetVectors without a vector default to minimum", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, namedVectorsClass("title_vec", "plot_vec"),
			`{"query":"space","targetVectors":["title_vec","plot_vec"]}`)
		require.Nil(t, apiErr)
		assert.Equal(t, []string{"title_vec", "plot_vec"}, searcher.lastParams.HybridSearch.TargetVectors)
		assert.Equal(t, &dto.TargetCombination{Type: dto.Minimum}, searcher.lastParams.TargetVectorCombination)
	})

	for _, tt := range targetVectorListErrorCases() {
		t.Run(tt.name, func(t *testing.T) {
			_, apiErr := buildHybrid(t, namedVectorsClass("title_vec", "plot_vec"), `{"query":"space",`+tt.fields+`}`)
			require.NotNil(t, apiErr)
			assert.Equal(t, tt.status, apiErr.Status)
			assert.Contains(t, apiErr.Error(), tt.want)
		})
	}
}

func TestHybridReturnMetadata(t *testing.T) {
	t.Run("score and explainScore", func(t *testing.T) {
		searcher, apiErr := buildHybrid(t, movieClass(),
			`{"query":"space","returnMetadata":["score","explainScore"]}`)
		require.Nil(t, apiErr)
		addl := searcher.lastParams.AdditionalProperties
		assert.True(t, addl.ID)
		assert.True(t, addl.Score)
		assert.True(t, addl.ExplainScore)
	})

	t.Run("certainty stays requested on a cosine index", func(t *testing.T) {
		// unlike bm25, hybrid does not force-clear certainty (gRPC parity)
		searcher, apiErr := buildHybrid(t, movieClass(),
			`{"query":"space","returnMetadata":["distance","certainty"]}`)
		require.Nil(t, apiErr)
		addl := searcher.lastParams.AdditionalProperties
		assert.True(t, addl.Certainty)
		assert.True(t, addl.Distance)
	})

	t.Run("certainty silently dropped on a non-cosine index", func(t *testing.T) {
		class := movieClass()
		class.VectorIndexConfig = hnsw.UserConfig{Distance: "l2-squared"}
		searcher, apiErr := buildHybrid(t, class,
			`{"query":"space","returnMetadata":["distance","certainty"]}`)
		require.Nil(t, apiErr)
		addl := searcher.lastParams.AdditionalProperties
		assert.False(t, addl.Certainty)
		assert.True(t, addl.Distance)
	})
}

func TestHybridSharedFields(t *testing.T) {
	assertSharedFieldsFlow(t, `"query":"space"`, buildHybrid)
}

func TestParseConsistencyLevel(t *testing.T) {
	// the swagger enum rejects lowercase/unknown values (422) before the
	// handler; the handler's tolerant ToUpper + 400 is the defensive
	// fallback covered here.
	t.Run("valid levels", func(t *testing.T) {
		for _, level := range []string{"ONE", "QUORUM", "ALL", "quorum"} {
			searcher, apiErr := buildParams(t, movieClass(),
				fmt.Sprintf(`{"query":["space"],"consistencyLevel":"%s"}`, level))
			require.Nil(t, apiErr)
			require.NotNil(t, searcher.lastParams.ReplicationProperties)
			assert.Equal(t, strings.ToUpper(level), searcher.lastParams.ReplicationProperties.ConsistencyLevel)
		}
	})

	t.Run("omitted", func(t *testing.T) {
		searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"]}`)
		require.Nil(t, apiErr)
		assert.Nil(t, searcher.lastParams.ReplicationProperties)
	})

	t.Run("invalid is a 400", func(t *testing.T) {
		_, apiErr := buildParams(t, movieClass(), `{"query":["space"],"consistencyLevel":"MOST"}`)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Status)
	})
}

func ptrInt64(v int64) *int64 { return &v }

func TestParseVectorIndexParams(t *testing.T) {
	h := &Handler{maxSearchEF: 10000, maxSearchProbe: 500}
	type vsp = searchparams.VectorIndexParams
	tests := []struct {
		name     string
		in       *models.SearchVectorIndexParams
		expected vsp
		status   int // 0 = ok
		errMsg   string
	}{
		{"absent", nil, vsp{}, 0, ""},
		{"empty object", &models.SearchVectorIndexParams{}, vsp{}, 0, ""},
		{"ef zero", &models.SearchVectorIndexParams{Ef: ptrInt64(0)}, vsp{}, 0, ""},
		{"ef 800", &models.SearchVectorIndexParams{Ef: ptrInt64(800)}, vsp{EF: 800}, 0, ""},
		{"ef equals cap", &models.SearchVectorIndexParams{Ef: ptrInt64(10000)}, vsp{EF: 10000}, 0, ""},
		{
			"ef above cap", &models.SearchVectorIndexParams{Ef: ptrInt64(10001)},
			vsp{},
			http.StatusUnprocessableEntity,
			"vectorIndexParams.ef 10001 exceeds HNSW_MAX_SEARCH_EF (10000)",
		},
		{
			"ef negative", &models.SearchVectorIndexParams{Ef: ptrInt64(-1)},
			vsp{},
			http.StatusUnprocessableEntity,
			"vectorIndexParams.ef must be >= 0, got -1",
		},
		{"searchProbe zero", &models.SearchVectorIndexParams{SearchProbe: ptrInt64(0)}, vsp{}, 0, ""},
		{"searchProbe 64", &models.SearchVectorIndexParams{SearchProbe: ptrInt64(64)}, vsp{SearchProbe: 64}, 0, ""},
		{"searchProbe equals cap", &models.SearchVectorIndexParams{SearchProbe: ptrInt64(500)}, vsp{SearchProbe: 500}, 0, ""},
		{
			"searchProbe above cap", &models.SearchVectorIndexParams{SearchProbe: ptrInt64(501)},
			vsp{},
			http.StatusUnprocessableEntity,
			"vectorIndexParams.searchProbe 501 exceeds HFRESH_MAX_SEARCH_PROBE (500)",
		},
		{
			"searchProbe negative", &models.SearchVectorIndexParams{SearchProbe: ptrInt64(-3)},
			vsp{},
			http.StatusUnprocessableEntity,
			"vectorIndexParams.searchProbe must be >= 0, got -3",
		},
		{"filterStrategy sweeping", &models.SearchVectorIndexParams{FilterStrategy: "sweeping"}, vsp{FilterStrategy: "sweeping"}, 0, ""},
		{"filterStrategy acorn", &models.SearchVectorIndexParams{FilterStrategy: "acorn"}, vsp{FilterStrategy: "acorn"}, 0, ""},
		{"filterStrategy pathseer", &models.SearchVectorIndexParams{FilterStrategy: "pathseer"}, vsp{FilterStrategy: "pathseer"}, 0, ""},
		{
			"filterStrategy unknown", &models.SearchVectorIndexParams{FilterStrategy: "ACORN"},
			vsp{},
			http.StatusUnprocessableEntity,
			`vectorIndexParams.filterStrategy must be one of sweeping, acorn, pathseer, got "ACORN"`,
		},
		{
			"all fields", &models.SearchVectorIndexParams{Ef: ptrInt64(64), SearchProbe: ptrInt64(32), FilterStrategy: "acorn"},
			vsp{EF: 64, SearchProbe: 32, FilterStrategy: "acorn"},
			0, "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, apiErr := h.parseVectorIndexParamsEntry(tt.in, "vectorIndexParams.")
			if tt.status != 0 {
				require.NotNil(t, apiErr)
				assert.Equal(t, tt.status, apiErr.Status)
				assert.Equal(t, tt.errMsg, apiErr.Err.Error())
				assert.True(t, got.IsZero())
				return
			}
			require.Nil(t, apiErr)
			assert.Equal(t, tt.expected, got)
		})
	}
}

func TestBm25RejectsVectorIndexParams(t *testing.T) {
	tests := []struct {
		name, body, want string
	}{
		{"with ef", `{"query":"space","vectorIndexParams":{"ef":10}}`, "vectorIndexParams is not applicable to bm25 search"},
		{"with searchProbe", `{"query":"space","vectorIndexParams":{"searchProbe":10}}`, "vectorIndexParams is not applicable to bm25 search"},
		{"empty object", `{"query":"space","vectorIndexParams":{}}`, "vectorIndexParams is not applicable to bm25 search"},
		{
			"targetVectorIndexParams", `{"query":"space","targetVectorIndexParams":{"title_vec":{"ef":10}}}`,
			"targetVectorIndexParams is not applicable to bm25 search",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, apiErr := buildBm25(t, movieClass(), tt.body)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
			assert.Equal(t, tt.want, apiErr.Err.Error())
		})
	}

	// An empty map carries no entry, so it is indistinguishable from an
	// absent field, as an empty repeated field is on gRPC.
	t.Run("empty targetVectorIndexParams is accepted", func(t *testing.T) {
		_, apiErr := buildBm25(t, movieClass(), `{"query":"space","targetVectorIndexParams":{}}`)
		require.Nil(t, apiErr)
	})
}

func TestBaseParamsMapsVectorIndexParams(t *testing.T) {
	tests := []struct {
		name string
		vsp  string
		want *searchparams.VectorIndexParams
	}{
		{"ef", `{"ef":42}`, &searchparams.VectorIndexParams{EF: 42}},
		{"searchProbe only", `{"searchProbe":7}`, &searchparams.VectorIndexParams{SearchProbe: 7}},
		{"filterStrategy only", `{"filterStrategy":"pathseer"}`, &searchparams.VectorIndexParams{FilterStrategy: "pathseer"}},
		{
			"all fields", `{"ef":42,"searchProbe":7,"filterStrategy":"sweeping"}`,
			&searchparams.VectorIndexParams{EF: 42, SearchProbe: 7, FilterStrategy: "sweeping"},
		},
		{"ef zero alone is nil", `{"ef":0}`, nil},
		{"all zero is nil", `{"ef":0,"searchProbe":0}`, nil},
		{"empty object is nil", `{}`, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			searcher, apiErr := buildParams(t, movieClass(), `{"query":["space"],"vectorIndexParams":`+tt.vsp+`}`)
			require.Nil(t, apiErr)
			assert.Equal(t, tt.want, searcher.lastParams.VectorIndexParams)
		})
	}
}

func TestTargetVectorIndexParams(t *testing.T) {
	class := func() *models.Class { return namedVectorsClass("title_vec", "plot_vec") }
	twoTargets := `"targetVectors":["title_vec","plot_vec"]`

	t.Run("entries on two targets beside request-wide values", func(t *testing.T) {
		searcher, apiErr := buildParams(t, class(), `{"query":["space"],`+twoTargets+`,`+
			`"vectorIndexParams":{"ef":100},`+
			`"targetVectorIndexParams":{"title_vec":{"ef":300},"plot_vec":{"searchProbe":20,"filterStrategy":"acorn"}}}`)
		require.Nil(t, apiErr)
		assert.Equal(t, &searchparams.VectorIndexParams{
			EF: 100,
			PerTarget: map[string]searchparams.VectorIndexParams{
				"title_vec": {EF: 300},
				"plot_vec":  {SearchProbe: 20, FilterStrategy: "acorn"},
			},
		}, searcher.lastParams.VectorIndexParams)
	})

	t.Run("per-target only allocates the params", func(t *testing.T) {
		searcher, apiErr := buildParams(t, class(), `{"query":["space"],`+twoTargets+`,"targetVectorIndexParams":{"plot_vec":{"ef":50}}}`)
		require.Nil(t, apiErr)
		assert.Equal(t, &searchparams.VectorIndexParams{
			PerTarget: map[string]searchparams.VectorIndexParams{"plot_vec": {EF: 50}},
		}, searcher.lastParams.VectorIndexParams)
	})

	t.Run("single targetVector takes an entry", func(t *testing.T) {
		searcher, apiErr := buildParams(t, class(), `{"query":["space"],"targetVector":"plot_vec","targetVectorIndexParams":{"plot_vec":{"ef":50}}}`)
		require.Nil(t, apiErr)
		assert.Equal(t, map[string]searchparams.VectorIndexParams{"plot_vec": {EF: 50}}, searcher.lastParams.VectorIndexParams.PerTarget)
	})

	t.Run("all-zero entries leave the params nil", func(t *testing.T) {
		searcher, apiErr := buildParams(t, class(), `{"query":["space"],`+twoTargets+`,"targetVectorIndexParams":{"plot_vec":{"ef":0},"title_vec":{}}}`)
		require.Nil(t, apiErr)
		assert.Nil(t, searcher.lastParams.VectorIndexParams)
	})

	tests := []struct {
		name   string
		class  *models.Class
		fields string
		want   string
	}{
		{
			name: "key that is not a target of the request", class: class(),
			fields: `"targetVector":"title_vec","targetVectorIndexParams":{"plot_vec":{"ef":10}}`,
			want:   "targetVectorIndexParams[plot_vec]: not a target vector of this request",
		},
		{
			name: "key that is not a named vector", class: class(),
			fields: twoTargets + `,"targetVectorIndexParams":{"nope":{"ef":10}}`,
			want:   "targetVectorIndexParams[nope]: not a target vector of this request",
		},
		{
			name: "negative ef", class: class(),
			fields: twoTargets + `,"targetVectorIndexParams":{"plot_vec":{"ef":-1}}`,
			want:   "targetVectorIndexParams[plot_vec].ef must be >= 0, got -1",
		},
		{
			name: "ef above cap", class: class(),
			fields: twoTargets + `,"targetVectorIndexParams":{"plot_vec":{"ef":10001}}`,
			want:   "targetVectorIndexParams[plot_vec].ef 10001 exceeds HNSW_MAX_SEARCH_EF (10000)",
		},
		{
			name: "negative searchProbe", class: class(),
			fields: twoTargets + `,"targetVectorIndexParams":{"title_vec":{"searchProbe":-2}}`,
			want:   "targetVectorIndexParams[title_vec].searchProbe must be >= 0, got -2",
		},
		{
			name: "searchProbe above cap", class: class(),
			fields: twoTargets + `,"targetVectorIndexParams":{"title_vec":{"searchProbe":10001}}`,
			want:   "targetVectorIndexParams[title_vec].searchProbe 10001 exceeds HFRESH_MAX_SEARCH_PROBE (10000)",
		},
		{
			name: "unknown filterStrategy", class: class(),
			fields: twoTargets + `,"targetVectorIndexParams":{"title_vec":{"filterStrategy":"flat"}}`,
			want:   `targetVectorIndexParams[title_vec].filterStrategy must be one of sweeping, acorn, pathseer, got "flat"`,
		},
		{
			name: "legacy collection", class: movieClass(),
			fields: `"targetVectorIndexParams":{"default":{"ef":10}}`,
			want:   "targetVectorIndexParams requires named target vectors",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, apiErr := buildParams(t, tt.class, `{"query":["space"],`+tt.fields+`}`)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
			assert.Contains(t, apiErr.Err.Error(), tt.want)
		})
	}

	t.Run("applied on every vector search type", func(t *testing.T) {
		const tvsp = `"targetVectorIndexParams":{"plot_vec":{"ef":77}}`
		want := map[string]searchparams.VectorIndexParams{"plot_vec": {EF: 77}}
		builders := []struct {
			name  string
			build func(t *testing.T, class *models.Class, body string) (*fakeSearcher, *APIError)
			body  string
		}{
			{"near-text", buildParams, `{"query":["space"],` + twoTargets + `,` + tvsp + `}`},
			{"near-object", buildNearObject, fmt.Sprintf(`{"id":%q,%s,%s}`, nearObjectSourceID, twoTargets, tvsp)},
			{"near-vector", buildNearVector, `{"vector":[0.1,0.2],` + twoTargets + `,` + tvsp + `}`},
			{"hybrid", buildHybrid, `{"query":"space",` + twoTargets + `,` + tvsp + `}`},
		}
		for _, b := range builders {
			t.Run(b.name, func(t *testing.T) {
				searcher, apiErr := b.build(t, class(), b.body)
				require.Nil(t, apiErr)
				require.NotNil(t, searcher.lastParams.VectorIndexParams)
				assert.Equal(t, want, searcher.lastParams.VectorIndexParams.PerTarget)

				_, apiErr = b.build(t, class(), strings.Replace(b.body, `"plot_vec":{"ef":77}`, `"other":{"ef":77}`, 1))
				require.NotNil(t, apiErr)
				assert.Equal(t, http.StatusUnprocessableEntity, apiErr.Status)
			})
		}
	})
}

func TestParseVectorIndexParamsUnsetCaps(t *testing.T) {
	// a handler built without resolved caps falls back to the caps' own
	// defaults instead of rejecting every ef and searchProbe
	h := &Handler{}
	got, apiErr := h.parseVectorIndexParamsEntry(&models.SearchVectorIndexParams{
		Ef: ptrInt64(500), SearchProbe: ptrInt64(64),
	}, "vectorIndexParams.")
	require.Nil(t, apiErr)
	assert.Equal(t, searchparams.VectorIndexParams{EF: 500, SearchProbe: 64}, got)

	_, apiErr = h.parseVectorIndexParamsEntry(&models.SearchVectorIndexParams{Ef: ptrInt64(10001)}, "vectorIndexParams.")
	require.NotNil(t, apiErr)
	assert.Equal(t, "vectorIndexParams.ef 10001 exceeds HNSW_MAX_SEARCH_EF (10000)", apiErr.Err.Error())
}
