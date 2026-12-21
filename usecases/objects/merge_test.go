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

package objects

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/config"
)

type stage int

const (
	stageInit = iota
	// stageInputValidation
	stageAuthorization
	stageUpdateValidation
	stageObjectExists
	// stageVectorization
	// stageMerge
	stageCount
)

func Test_MergeObject(t *testing.T) {
	t.Parallel()
	var (
		uuid           = strfmt.UUID("dd59815b-142b-4c54-9b12-482434bd54ca")
		cls            = "ZooAction"
		lastTime int64 = 12345
		errAny         = errors.New("any error")
	)

	tests := []struct {
		name string
		// inputs
		previous             *models.Object
		updated              *models.Object
		vectorizerCalledWith *models.Object

		// outputs
		expectedOutput *MergeDocument
		wantCode       int

		// control return errors
		errMerge        error
		errUpdateObject error
		errGetObject    error
		errExists       error
		stage
	}{
		{
			name:     "empty class",
			previous: nil,
			updated: &models.Object{
				ID: uuid,
			},
			wantCode: StatusBadRequest,
			stage:    stageInit,
		},
		{
			name:     "empty uuid",
			previous: nil,
			updated: &models.Object{
				Class: cls,
			},
			wantCode: StatusBadRequest,
			stage:    stageInit,
		},
		{
			name:     "empty updates",
			previous: nil,
			wantCode: StatusBadRequest,
			stage:    stageInit,
		},
		{
			name:     "object not found",
			previous: nil,
			updated: &models.Object{
				Class: cls,
				ID:    uuid,
				Properties: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
			},
			wantCode: StatusNotFound,
			stage:    stageObjectExists,
		},
		{
			name:     "object failure",
			previous: nil,
			updated: &models.Object{
				Class: cls,
				ID:    uuid,
				Properties: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
			},
			wantCode:     StatusInternalServerError,
			errGetObject: errAny,
			stage:        stageObjectExists,
		},
		{
			name:     "cross-ref not found",
			previous: nil,
			updated: &models.Object{
				Class: cls,
				ID:    uuid,
				Properties: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
					"hasAnimals": []interface{}{
						map[string]interface{}{
							"beacon": "weaviate://localhost/a8ffc82c-9845-4014-876c-11369353c33c",
						},
					},
				},
			},
			wantCode:  StatusNotFound,
			errExists: errAny,
			stage:     stageAuthorization,
		},
		{
			name: "merge failure",
			previous: &models.Object{
				Class:      cls,
				Properties: map[string]interface{}{},
				Vectors:    map[string]models.Vector{},
			},
			updated: &models.Object{
				Class: cls,
				ID:    uuid,
				Properties: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
			},
			vectorizerCalledWith: &models.Object{
				Class: cls,
				Properties: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
			},
			expectedOutput: &MergeDocument{
				UpdateTime: lastTime,
				Class:      cls,
				ID:         uuid,
				Vector:     []float32{1, 2, 3},
				PrimitiveSchema: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
				Vectors: nil, // nil because named vectors haven't changed
			},
			errMerge: errAny,
			wantCode: StatusInternalServerError,
			stage:    stageCount,
		},
		{
			name: "vectorization failure",
			previous: &models.Object{
				Class:      cls,
				Properties: map[string]interface{}{},
			},
			updated: &models.Object{
				Class: cls,
				ID:    uuid,
				Properties: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
			},
			vectorizerCalledWith: &models.Object{
				Class: cls,
				Properties: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
			},
			errUpdateObject: errAny,
			wantCode:        StatusInternalServerError,
			stage:           stageCount,
		},
		{
			name: "add property",
			previous: &models.Object{
				Class:      cls,
				Properties: map[string]interface{}{},
			},
			updated: &models.Object{
				Class: cls,
				ID:    uuid,
				Properties: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
			},
			vectorizerCalledWith: &models.Object{
				Class: cls,
				Properties: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
			},
			expectedOutput: &MergeDocument{
				UpdateTime: lastTime,
				Class:      cls,
				ID:         uuid,
				Vector:     []float32{1, 2, 3},
				PrimitiveSchema: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
				Vectors: nil, // nil because named vectors haven't changed
			},
			stage: stageCount,
		},
		{
			name: "update property",
			previous: &models.Object{
				Class:      cls,
				Properties: map[string]interface{}{"name": "this name"},
				Vector:     []float32{0.7, 0.3},
			},
			updated: &models.Object{
				Class: cls,
				ID:    uuid,
				Properties: map[string]interface{}{
					"name": "another name",
				},
			},
			vectorizerCalledWith: &models.Object{
				Class: cls,
				Properties: map[string]interface{}{
					"name": "another name",
				},
			},
			expectedOutput: &MergeDocument{
				UpdateTime: lastTime,
				Class:      cls,
				ID:         uuid,
				Vector:     []float32{1, 2, 3},
				PrimitiveSchema: map[string]interface{}{
					"name": "another name",
				},
				Vectors: nil, // nil because named vectors haven't changed
			},
			stage: stageCount,
		},
		{
			name: "without properties",
			previous: &models.Object{
				Class: cls,
			},
			updated: &models.Object{
				Class: cls,
				ID:    uuid,
			},
			vectorizerCalledWith: &models.Object{
				Class:      cls,
				Properties: map[string]interface{}{},
			},
			expectedOutput: &MergeDocument{
				UpdateTime:      lastTime,
				Class:           cls,
				ID:              uuid,
				Vector:          []float32{1, 2, 3},
				PrimitiveSchema: map[string]interface{}{},
				Vectors:         nil, // nil because named vectors haven't changed
			},
			stage: stageCount,
		},
		{
			name: "add primitive properties of different types",
			previous: &models.Object{
				Class:      cls,
				Properties: map[string]interface{}{},
			},
			updated: &models.Object{
				Class: cls,
				ID:    uuid,
				Properties: map[string]interface{}{
					"name":      "My little pony zoo with extra sparkles",
					"area":      3.222,
					"employees": json.Number("70"),
					"located": map[string]interface{}{
						"latitude":  30.2,
						"longitude": 60.2,
					},
					"foundedIn": "2002-10-02T15:00:00Z",
				},
			},
			vectorizerCalledWith: &models.Object{
				Class: cls,
				Properties: map[string]interface{}{
					"name":      "My little pony zoo with extra sparkles",
					"area":      3.222,
					"employees": int64(70),
					"located": &models.GeoCoordinates{
						Latitude:  ptFloat32(30.2),
						Longitude: ptFloat32(60.2),
					},
					"foundedIn": timeMustParse(time.RFC3339, "2002-10-02T15:00:00Z"),
				},
			},
			expectedOutput: &MergeDocument{
				UpdateTime: lastTime,
				Class:      cls,
				ID:         uuid,
				Vector:     []float32{1, 2, 3},
				PrimitiveSchema: map[string]interface{}{
					"name":      "My little pony zoo with extra sparkles",
					"area":      3.222,
					"employees": float64(70),
					"located": &models.GeoCoordinates{
						Latitude:  ptFloat32(30.2),
						Longitude: ptFloat32(60.2),
					},
					"foundedIn": timeMustParse(time.RFC3339, "2002-10-02T15:00:00Z"),
				},
				Vectors: nil, // nil because named vectors haven't changed
			},
			stage: stageCount,
		},
		{
			name: "add primitive and ref properties",
			previous: &models.Object{
				Class:      cls,
				Properties: map[string]interface{}{},
			},
			updated: &models.Object{
				Class: cls,
				ID:    uuid,
				Properties: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
					"hasAnimals": []interface{}{
						map[string]interface{}{
							"beacon": "weaviate://localhost/AnimalAction/a8ffc82c-9845-4014-876c-11369353c33c",
						},
					},
				},
			},
			vectorizerCalledWith: &models.Object{
				Class: cls,
				Properties: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
			},
			expectedOutput: &MergeDocument{
				UpdateTime: lastTime,
				Class:      cls,
				ID:         uuid,
				PrimitiveSchema: map[string]interface{}{
					"name": "My little pony zoo with extra sparkles",
				},
				Vector: []float32{1, 2, 3},
				References: BatchReferences{
					BatchReference{
						From: crossrefMustParseSource("weaviate://localhost/ZooAction/dd59815b-142b-4c54-9b12-482434bd54ca/hasAnimals"),
						To:   crossrefMustParse("weaviate://localhost/AnimalAction/a8ffc82c-9845-4014-876c-11369353c33c"),
					},
				},
				Vectors: nil, // nil because named vectors haven't changed
			},
			stage: stageCount,
		},
		{
			name: "update vector non-vectorized class",
			previous: &models.Object{
				Class: "NotVectorized",
				Properties: map[string]interface{}{
					"description": "this description was set initially",
				},
				Vector: []float32{0.7, 0.3},
			},
			updated: &models.Object{
				Class:  "NotVectorized",
				ID:     uuid,
				Vector: []float32{0.66, 0.22},
			},
			vectorizerCalledWith: nil,
			expectedOutput: &MergeDocument{
				UpdateTime:      lastTime,
				Class:           "NotVectorized",
				ID:              uuid,
				Vector:          []float32{0.66, 0.22},
				PrimitiveSchema: map[string]interface{}{},
				Vectors:         nil, // nil because named vectors haven't changed
			},
			stage: stageCount,
		},
		{
			name: "do not update vector non-vectorized class",
			previous: &models.Object{
				Class: "NotVectorized",
				Properties: map[string]interface{}{
					"description": "this description was set initially",
				},
				Vector: []float32{0.7, 0.3},
			},
			updated: &models.Object{
				Class: "NotVectorized",
				ID:    uuid,
				Properties: map[string]interface{}{
					"description": "this description was updated",
				},
			},
			// vectorizerCalledWith is set to ensure the mock is configured even though
			// no new vector is computed (the mock returns nil, keeping previous vector)
			vectorizerCalledWith: &models.Object{
				Class: "NotVectorized",
				Properties: map[string]interface{}{
					"description": "this description was updated",
				},
			},
			// Vector is nil because the vector hasn't changed - this optimization
			// reduces network bandwidth when replicating patches. The replica-side
			// code preserves the existing vector when Vector is nil.
			expectedOutput: &MergeDocument{
				UpdateTime: lastTime,
				Class:      "NotVectorized",
				ID:         uuid,
				Vector:     nil,
				PrimitiveSchema: map[string]interface{}{
					"description": "this description was updated",
				},
				Vectors: nil, // nil because named vectors haven't changed
			},
			stage: stageCount,
		},
		// Test cases for vector optimization in MergeDocument
		{
			name: "legacy vector explicitly changed in update",
			previous: &models.Object{
				Class: "NotVectorized",
				Properties: map[string]interface{}{
					"description": "original description",
				},
				Vector: []float32{0.7, 0.8},
			},
			updated: &models.Object{
				Class: "NotVectorized",
				ID:    uuid,
				Properties: map[string]interface{}{
					"description": "updated description",
				},
				// Explicitly providing new legacy vector
				Vector: []float32{0.9, 1.0},
			},
			vectorizerCalledWith: &models.Object{
				Class: "NotVectorized",
				Properties: map[string]interface{}{
					"description": "updated description",
				},
			},
			// Legacy vector included because it changed
			expectedOutput: &MergeDocument{
				UpdateTime: lastTime,
				Class:      "NotVectorized",
				ID:         uuid,
				Vector:     []float32{0.9, 1.0},
				PrimitiveSchema: map[string]interface{}{
					"description": "updated description",
				},
				Vectors: nil,
			},
			stage: stageCount,
		},
		{
			name: "same vector explicitly provided is still omitted",
			previous: &models.Object{
				Class: "NotVectorized",
				Properties: map[string]interface{}{
					"description": "original description",
				},
				Vector: []float32{0.7, 0.8},
			},
			updated: &models.Object{
				Class: "NotVectorized",
				ID:    uuid,
				Properties: map[string]interface{}{
					"description": "updated description",
				},
				// Explicitly providing same vector as previous
				Vector: []float32{0.7, 0.8},
			},
			vectorizerCalledWith: &models.Object{
				Class: "NotVectorized",
				Properties: map[string]interface{}{
					"description": "updated description",
				},
			},
			// Vector omitted because it's the same as previous (optimization)
			expectedOutput: &MergeDocument{
				UpdateTime: lastTime,
				Class:      "NotVectorized",
				ID:         uuid,
				Vector:     nil,
				PrimitiveSchema: map[string]interface{}{
					"description": "updated description",
				},
				Vectors: nil,
			},
			stage: stageCount,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newFakeGetManager(zooAnimalSchemaForTest())
			m.timeSource = fakeTimeSource{}
			cls := ""
			if tc.updated != nil {
				cls = tc.updated.Class
			}
			if tc.previous != nil {
				m.repo.On("Object", cls, uuid, search.SelectProperties(nil), additional.Properties{}, "").
					Return(&search.Result{
						Schema:    tc.previous.Properties,
						ClassName: tc.previous.Class,
						Vector:    tc.previous.Vector,
						Vectors:   tc.previous.Vectors,
					}, nil)
			} else if tc.stage >= stageAuthorization {
				m.repo.On("Object", cls, uuid, search.SelectProperties(nil), additional.Properties{}, "").
					Return((*search.Result)(nil), tc.errGetObject)
			}

			if tc.expectedOutput != nil {
				m.repo.On("Merge", *tc.expectedOutput).Return(tc.errMerge)
			}

			if tc.vectorizerCalledWith != nil {
				if tc.errUpdateObject != nil {
					m.modulesProvider.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).
						Return(nil, tc.errUpdateObject)
				} else {
					m.modulesProvider.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).
						Return(tc.expectedOutput.Vector, nil)
				}
			}

			if tc.expectedOutput != nil && tc.expectedOutput.Vector != nil {
				m.modulesProvider.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).
					Return(tc.expectedOutput.Vector, tc.errUpdateObject)
			}

			// called during validation of cross-refs only.
			m.repo.On("Exists", mock.Anything, mock.Anything).Maybe().Return(true, tc.errExists)

			err := m.MergeObject(context.Background(), nil, tc.updated, nil)
			code := 0
			if err != nil {
				code = err.Code
			}
			if tc.wantCode != code {
				t.Fatalf("status code want: %v got: %v", tc.wantCode, code)
			} else if code == 0 && err != nil {
				t.Fatal(err)
			}

			m.repo.AssertExpectations(t)
			m.modulesProvider.AssertExpectations(t)
		})
	}
}

// Test_MergeObject_TenantReachesVectorizer is a regression test for
// https://github.com/weaviate/weaviate/issues/13344. PATCH hands the
// merged object to the vectorizer, which looks up the stored object to decide
// whether a source property changed (usecases/modules/compare.go). Without the
// tenant on that object the lookup fails on a multi-tenant class, and every
// PATCH re-vectorizes even when nothing changed.
func Test_MergeObject_TenantReachesVectorizer(t *testing.T) {
	t.Parallel()
	var (
		uuid        = strfmt.UUID("dd59815b-142b-4c54-9b12-482434bd54ca")
		errNoTenant = NewErrMultiTenancy(errors.New("has multi-tenancy enabled, but request was without tenant"))
	)

	tests := []struct {
		name   string
		class  *models.Class
		tenant string
		// vectors the stored object already has
		vector  []float32
		vectors models.Vectors
	}{
		{
			name: "multi-tenant class",
			class: &models.Class{
				Class:              "MultiTenantZoo",
				Vectorizer:         config.VectorizerModuleText2VecContextionary,
				VectorIndexConfig:  hnsw.UserConfig{},
				MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
				Properties: []*models.Property{
					{Name: "name", DataType: schema.DataTypeText.PropString()},
				},
			},
			tenant: "tenantA",
			vector: []float32{1, 2, 3},
		},
		{
			name: "multi-tenant class with named vectors",
			class: &models.Class{
				Class: "MultiTenantNamedVectorZoo",
				VectorConfig: map[string]models.VectorConfig{
					"description": {
						Vectorizer: map[string]interface{}{
							config.VectorizerModuleText2VecContextionary: map[string]interface{}{},
						},
						VectorIndexType:   "hnsw",
						VectorIndexConfig: hnsw.UserConfig{},
					},
				},
				MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
				Properties: []*models.Property{
					{Name: "name", DataType: schema.DataTypeText.PropString()},
				},
			},
			tenant:  "tenantA",
			vectors: models.Vectors{"description": []float32{1, 2, 3}},
		},
		{
			name: "single-tenant class",
			class: &models.Class{
				Class:             "SingleTenantZoo",
				Vectorizer:        config.VectorizerModuleText2VecContextionary,
				VectorIndexConfig: hnsw.UserConfig{},
				Properties: []*models.Property{
					{Name: "name", DataType: schema.DataTypeText.PropString()},
				},
			},
			tenant: "",
			vector: []float32{1, 2, 3},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newFakeGetManager(schema.Schema{Objects: &models.Schema{Classes: []*models.Class{tc.class}}})
			m.timeSource = fakeTimeSource{}
			cls := tc.class.Class

			// The stored object lives in the tenant's shard. Like the real repo,
			// a lookup without a tenant fails on a multi-tenant class.
			m.repo.On("Object", cls, uuid, search.SelectProperties(nil), additional.Properties{}, tc.tenant).
				Return(&search.Result{
					ClassName: cls,
					ID:        uuid,
					Tenant:    tc.tenant,
					Schema:    map[string]interface{}{"name": "Unchanged zoo"},
					Vector:    tc.vector,
					Vectors:   tc.vectors,
				}, nil)
			if tc.tenant != "" {
				m.repo.On("Object", cls, uuid, search.SelectProperties(nil), additional.Properties{}, "").
					Maybe().Return(nil, errNoTenant)
			}
			m.repo.On("Merge", mock.Anything).Return(nil)

			var (
				vectorized *models.Object
				lookupErr  error
			)
			m.modulesProvider.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).
				Run(func(args mock.Arguments) {
					vectorized = args.Get(0).(*models.Object)
					// look up the stored object the way the re-vectorize check does
					findObject := args.Get(1).(modulecapabilities.FindObjectFn)
					_, lookupErr = findObject(context.Background(), cls, "", vectorized.ID,
						nil, additional.Properties{}, vectorized.Tenant)
				}).
				Return(nil, nil)

			err := m.MergeObject(context.Background(), nil, &models.Object{
				Class:      cls,
				ID:         uuid,
				Tenant:     tc.tenant,
				Properties: map[string]interface{}{"name": "Unchanged zoo"},
			}, nil)
			require.Nil(t, err)

			require.NotNil(t, vectorized)
			assert.Equal(t, tc.tenant, vectorized.Tenant, "vectorizer must get the request tenant")
			assert.NoError(t, lookupErr, "stored-object lookup failed, so the vectorizer would re-vectorize")
			m.repo.AssertExpectations(t)
			m.modulesProvider.AssertExpectations(t)
		})
	}
}

func Test_MergeObject_ReferencesReachVectorizer(t *testing.T) {
	t.Parallel()
	var (
		uuid     = strfmt.UUID("dd59815b-142b-4c54-9b12-482434bd54ca")
		beaconA  = "weaviate://localhost/Paragraph/494a2fe5-3e4c-4e9a-a47e-afcd9814f5ea"
		beaconB  = "weaviate://localhost/Paragraph/7a1e2fa0-fb3a-4a7a-9b6f-1d2a4a1e5c11"
		prevVec  = []float32{1, 1, 1}
		computed = []float32{2, 4, 6}
	)
	refsOf := func(beacons ...string) models.MultipleRef {
		out := make(models.MultipleRef, len(beacons))
		for i, b := range beacons {
			out[i] = &models.SingleRef{Beacon: strfmt.URI(b)}
		}
		return out
	}
	patchRefs := func(beacons ...string) []interface{} {
		out := make([]interface{}, len(beacons))
		for i, b := range beacons {
			out[i] = map[string]interface{}{"beacon": b}
		}
		return out
	}

	tests := []struct {
		name         string
		prevRefs     models.MultipleRef
		noDuplicates bool
		patch        map[string]interface{}
		// beacons of the reference property handed to the vectorizer, in order
		wantVectorized []string
		wantMergeRefs  int
	}{
		{
			name:           "patch appends to the previous references",
			prevRefs:       refsOf(beaconA),
			patch:          map[string]interface{}{"hasParagraphs": patchRefs(beaconB)},
			wantVectorized: []string{beaconA, beaconB},
			wantMergeRefs:  1,
		},
		{
			name:           "previous object without the property",
			patch:          map[string]interface{}{"hasParagraphs": patchRefs(beaconB)},
			wantVectorized: []string{beaconB},
			wantMergeRefs:  1,
		},
		{
			name:           "duplicates are kept by default",
			prevRefs:       refsOf(beaconA),
			patch:          map[string]interface{}{"hasParagraphs": patchRefs(beaconA)},
			wantVectorized: []string{beaconA, beaconA},
			wantMergeRefs:  1,
		},
		{
			name:           "duplicates are dropped when the property disallows them",
			prevRefs:       refsOf(beaconA),
			noDuplicates:   true,
			patch:          map[string]interface{}{"hasParagraphs": patchRefs(beaconA)},
			wantVectorized: []string{beaconA},
			wantMergeRefs:  1,
		},
		{
			name:           "several references in one patch",
			prevRefs:       refsOf(beaconA),
			patch:          map[string]interface{}{"hasParagraphs": patchRefs(beaconB, beaconA)},
			wantVectorized: []string{beaconA, beaconB, beaconA},
			wantMergeRefs:  2,
		},
		{
			name:           "patch without references leaves the previous list",
			prevRefs:       refsOf(beaconA),
			patch:          map[string]interface{}{"title": "new title"},
			wantVectorized: []string{beaconA},
			wantMergeRefs:  0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			class := &models.Class{
				Class:             "Article",
				Vectorizer:        "ref2vec-centroid",
				VectorIndexConfig: hnsw.UserConfig{},
				Properties: []*models.Property{
					{Name: "title", DataType: schema.DataTypeText.PropString()},
					{
						Name: "hasParagraphs", DataType: []string{"Paragraph"},
						DisableDuplicatedReferences: &tc.noDuplicates,
					},
				},
			}
			paragraph := &models.Class{Class: "Paragraph", VectorIndexConfig: hnsw.UserConfig{}}
			m := newFakeGetManager(schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class, paragraph}}})
			m.timeSource = fakeTimeSource{}

			prevProps := map[string]interface{}{"title": "old title"}
			if tc.prevRefs != nil {
				prevProps["hasParagraphs"] = tc.prevRefs
			}
			prevLen := len(tc.prevRefs)
			m.repo.On("Object", "Article", uuid, search.SelectProperties(nil), additional.Properties{}, "").
				Return(&search.Result{ClassName: "Article", ID: uuid, Schema: prevProps, Vector: prevVec}, nil).Once()
			m.repo.On("Exists", mock.Anything, mock.Anything).Maybe().Return(true, nil)

			var vectorized *models.Object
			m.modulesProvider.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).
				Run(func(args mock.Arguments) { vectorized = args.Get(0).(*models.Object) }).
				Return(computed, nil).Once()

			var merged MergeDocument
			m.repo.On("Merge", mock.Anything).
				Run(func(args mock.Arguments) { merged = args.Get(0).(MergeDocument) }).
				Return(nil).Once()

			err := m.MergeObject(context.Background(), nil, &models.Object{
				Class: "Article", ID: uuid, Properties: tc.patch,
			}, nil)
			require.Nil(t, err)

			require.NotNil(t, vectorized)
			handed, _ := vectorized.Properties.(map[string]interface{})["hasParagraphs"].(models.MultipleRef)
			var gotBeacons []string
			for _, r := range handed {
				gotBeacons = append(gotBeacons, r.Beacon.String())
			}
			assert.Equal(t, tc.wantVectorized, gotBeacons)

			assert.Equal(t, computed, merged.Vector, "references and their vector go in one write")
			assert.Len(t, merged.References, tc.wantMergeRefs)
			assert.NotContains(t, merged.PrimitiveSchema, "hasParagraphs")
			assert.Len(t, tc.prevRefs, prevLen, "stored references must not be modified")

			m.repo.AssertNumberOfCalls(t, "Object", 1)
			m.repo.AssertNumberOfCalls(t, "Merge", 1)
			m.repo.AssertNotCalled(t, "PutObject", mock.Anything, mock.Anything)
		})
	}
}

func TestDedupReferences(t *testing.T) {
	t.Parallel()
	ref := func(class, beacon string) *models.SingleRef {
		return &models.SingleRef{Class: strfmt.URI(class), Beacon: strfmt.URI(beacon)}
	}
	a, b := ref("Paragraph", "weaviate://localhost/Paragraph/a"), ref("Paragraph", "weaviate://localhost/Paragraph/b")

	tests := []struct {
		name string
		in   models.MultipleRef
		want models.MultipleRef
	}{
		{name: "nil", in: nil, want: nil},
		{name: "no duplicates", in: models.MultipleRef{a, b}, want: models.MultipleRef{a, b}},
		{name: "first occurrence wins", in: models.MultipleRef{a, b, a, b, a}, want: models.MultipleRef{a, b}},
		{
			name: "same beacon, different class",
			in:   models.MultipleRef{a, ref("Other", "weaviate://localhost/Paragraph/a")},
			want: models.MultipleRef{a, ref("Other", "weaviate://localhost/Paragraph/a")},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, DedupReferences(tc.in))
		})
	}
}

func timeMustParse(layout, value string) time.Time {
	t, err := time.Parse(layout, value)
	if err != nil {
		panic(err)
	}
	return t
}

func crossrefMustParse(in string) *crossref.Ref {
	ref, err := crossref.Parse(in)
	if err != nil {
		panic(err)
	}

	return ref
}

func crossrefMustParseSource(in string) *crossref.RefSource {
	ref, err := crossref.ParseSource(in)
	if err != nil {
		panic(err)
	}

	return ref
}

type fakeTimeSource struct{}

func (f fakeTimeSource) Now() int64 {
	return 12345
}

func ptFloat32(in float32) *float32 {
	return &in
}

func Test_namedVectorsEqual(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		prev     models.Vectors
		next     models.Vectors
		expected bool
	}{
		{
			name:     "both nil",
			prev:     nil,
			next:     nil,
			expected: true,
		},
		{
			name:     "both empty",
			prev:     models.Vectors{},
			next:     models.Vectors{},
			expected: true,
		},
		{
			name:     "nil vs empty",
			prev:     nil,
			next:     models.Vectors{},
			expected: true,
		},
		{
			name:     "empty vs nil",
			prev:     models.Vectors{},
			next:     nil,
			expected: true,
		},
		{
			name: "single vector equal",
			prev: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
			},
			next: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
			},
			expected: true,
		},
		{
			name: "single vector different values",
			prev: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
			},
			next: models.Vectors{
				"vec1": []float32{1.0, 2.0, 4.0},
			},
			expected: false,
		},
		{
			name: "single vector different lengths",
			prev: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
			},
			next: models.Vectors{
				"vec1": []float32{1.0, 2.0},
			},
			expected: false,
		},
		{
			name: "different number of vectors",
			prev: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
			},
			next: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
				"vec2": []float32{4.0, 5.0, 6.0},
			},
			expected: false,
		},
		{
			name: "different vector names",
			prev: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
			},
			next: models.Vectors{
				"vec2": []float32{1.0, 2.0, 3.0},
			},
			expected: false,
		},
		{
			name: "multiple vectors equal",
			prev: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
				"vec2": []float32{4.0, 5.0, 6.0},
			},
			next: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
				"vec2": []float32{4.0, 5.0, 6.0},
			},
			expected: true,
		},
		{
			name: "multiple vectors one different",
			prev: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
				"vec2": []float32{4.0, 5.0, 6.0},
			},
			next: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
				"vec2": []float32{4.0, 5.0, 7.0},
			},
			expected: false,
		},
		{
			name: "multi-vectors equal",
			prev: models.Vectors{
				"vec1": [][]float32{{1.0, 2.0}, {3.0, 4.0}},
			},
			next: models.Vectors{
				"vec1": [][]float32{{1.0, 2.0}, {3.0, 4.0}},
			},
			expected: true,
		},
		{
			name: "multi-vectors different",
			prev: models.Vectors{
				"vec1": [][]float32{{1.0, 2.0}, {3.0, 4.0}},
			},
			next: models.Vectors{
				"vec1": [][]float32{{1.0, 2.0}, {3.0, 5.0}},
			},
			expected: false,
		},
		{
			name: "multi-vectors different length",
			prev: models.Vectors{
				"vec1": [][]float32{{1.0, 2.0}, {3.0, 4.0}},
			},
			next: models.Vectors{
				"vec1": [][]float32{{1.0, 2.0}},
			},
			expected: false,
		},
		{
			name: "mixed single and multi vectors equal",
			prev: models.Vectors{
				"single": []float32{1.0, 2.0, 3.0},
				"multi":  [][]float32{{1.0, 2.0}, {3.0, 4.0}},
			},
			next: models.Vectors{
				"single": []float32{1.0, 2.0, 3.0},
				"multi":  [][]float32{{1.0, 2.0}, {3.0, 4.0}},
			},
			expected: true,
		},
		{
			name: "type mismatch single vs multi",
			prev: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
			},
			next: models.Vectors{
				"vec1": [][]float32{{1.0, 2.0, 3.0}},
			},
			expected: false,
		},
		{
			name: "prev has vector next is empty",
			prev: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
			},
			next:     models.Vectors{},
			expected: false,
		},
		{
			name: "prev is empty next has vector",
			prev: models.Vectors{},
			next: models.Vectors{
				"vec1": []float32{1.0, 2.0, 3.0},
			},
			expected: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result := namedVectorsEqual(tc.prev, tc.next)
			if result != tc.expected {
				t.Errorf("namedVectorsEqual() = %v, want %v", result, tc.expected)
			}
		})
	}
}

func Test_vectorEqual(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		prev     models.Vector
		next     models.Vector
		expected bool
	}{
		{
			name:     "both nil",
			prev:     nil,
			next:     nil,
			expected: true,
		},
		{
			name:     "single vectors equal",
			prev:     []float32{1.0, 2.0, 3.0},
			next:     []float32{1.0, 2.0, 3.0},
			expected: true,
		},
		{
			name:     "single vectors different",
			prev:     []float32{1.0, 2.0, 3.0},
			next:     []float32{1.0, 2.0, 4.0},
			expected: false,
		},
		{
			name:     "single vectors different length",
			prev:     []float32{1.0, 2.0, 3.0},
			next:     []float32{1.0, 2.0},
			expected: false,
		},
		{
			name:     "multi vectors equal",
			prev:     [][]float32{{1.0, 2.0}, {3.0, 4.0}},
			next:     [][]float32{{1.0, 2.0}, {3.0, 4.0}},
			expected: true,
		},
		{
			name:     "multi vectors different",
			prev:     [][]float32{{1.0, 2.0}, {3.0, 4.0}},
			next:     [][]float32{{1.0, 2.0}, {3.0, 5.0}},
			expected: false,
		},
		{
			name:     "multi vectors different outer length",
			prev:     [][]float32{{1.0, 2.0}, {3.0, 4.0}},
			next:     [][]float32{{1.0, 2.0}},
			expected: false,
		},
		{
			name:     "type mismatch single vs multi",
			prev:     []float32{1.0, 2.0, 3.0},
			next:     [][]float32{{1.0, 2.0, 3.0}},
			expected: false,
		},
		{
			name:     "type mismatch multi vs single",
			prev:     [][]float32{{1.0, 2.0, 3.0}},
			next:     []float32{1.0, 2.0, 3.0},
			expected: false,
		},
		{
			name:     "single vector vs nil",
			prev:     []float32{1.0, 2.0, 3.0},
			next:     nil,
			expected: false,
		},
		{
			name:     "nil vs single vector",
			prev:     nil,
			next:     []float32{1.0, 2.0, 3.0},
			expected: false,
		},
		{
			name:     "empty single vectors",
			prev:     []float32{},
			next:     []float32{},
			expected: true,
		},
		{
			name:     "empty multi vectors",
			prev:     [][]float32{},
			next:     [][]float32{},
			expected: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result := vectorEqual(tc.prev, tc.next)
			if result != tc.expected {
				t.Errorf("vectorEqual() = %v, want %v", result, tc.expected)
			}
		})
	}
}

// A stored object can carry a vector whose name has no index. No module
// computes it, so a PATCH must send the stored vector along unchanged,
// whatever its vectorizer; the shard stores it without indexing it.
func Test_MergeObject_KeepsVectorWithoutIndex(t *testing.T) {
	t.Parallel()
	const (
		cls         = "PoisonedZoo"
		unindexable = "../../../escaped"
	)
	uuid := strfmt.UUID("dd59815b-142b-4c54-9b12-482434bd54cb")
	noneVectorizer := map[string]interface{}{config.VectorizerModuleNone: map[string]interface{}{}}
	moduleVectorizer := map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}}

	tests := []struct {
		name       string
		vectorizer map[string]interface{}
		update     *models.Object
		// nil keeps the stored vectors as they are
		wantVectors models.Vectors
	}{
		{
			name:        "none vectorizer, sibling vector updated",
			vectorizer:  noneVectorizer,
			update:      &models.Object{Class: cls, ID: uuid, Vectors: models.Vectors{"good": []float32{7, 8, 9}}},
			wantVectors: models.Vectors{"good": []float32{7, 8, 9}, unindexable: []float32{4, 5, 6}},
		},
		{
			name:        "module vectorizer, sibling vector updated",
			vectorizer:  moduleVectorizer,
			update:      &models.Object{Class: cls, ID: uuid, Vectors: models.Vectors{"good": []float32{7, 8, 9}}},
			wantVectors: models.Vectors{"good": []float32{7, 8, 9}, unindexable: []float32{4, 5, 6}},
		},
		{
			name:       "module vectorizer, only a property updated",
			vectorizer: moduleVectorizer,
			update:     &models.Object{Class: cls, ID: uuid, Properties: map[string]interface{}{"name": "zoo2"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			class := &models.Class{
				Class: cls,
				VectorConfig: map[string]models.VectorConfig{
					"good":      {Vectorizer: noneVectorizer, VectorIndexType: "hnsw", VectorIndexConfig: hnsw.UserConfig{}},
					unindexable: {Vectorizer: tt.vectorizer, VectorIndexType: "hnsw", VectorIndexConfig: hnsw.UserConfig{}},
				},
				Properties: []*models.Property{{Name: "name", DataType: schema.DataTypeText.PropString()}},
			}
			m := newFakeGetManager(schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}})
			m.timeSource = fakeTimeSource{}
			m.repo.On("Object", cls, uuid, search.SelectProperties(nil), additional.Properties{}, "").
				Return(&search.Result{
					ClassName: cls,
					ID:        uuid,
					Schema:    map[string]interface{}{"name": "zoo"},
					Vectors:   models.Vectors{"good": []float32{1, 2, 3}, unindexable: []float32{4, 5, 6}},
				}, nil)
			var merged MergeDocument
			m.repo.On("Merge", mock.Anything).Run(func(args mock.Arguments) {
				merged = args.Get(0).(MergeDocument)
			}).Return(nil)
			// The module provider skips a target without an index.
			m.modulesProvider.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).Maybe().Return(nil, nil)

			err := m.MergeObject(context.Background(), nil, tt.update, nil)
			require.Nil(t, err)
			assert.Equal(t, tt.wantVectors, merged.Vectors)
		})
	}
}
