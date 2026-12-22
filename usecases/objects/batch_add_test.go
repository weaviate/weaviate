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
	"errors"
	"fmt"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

func Test_BatchManager_AddObjects_WithNoVectorizerModule(t *testing.T) {
	var (
		objectFinder    *fakeObjectFinder
		modulesProvider *fakeModulesProvider
		manager         *BatchManager
	)

	schema := schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{
				{
					Vectorizer:        config.VectorizerModuleNone,
					Class:             "Foo",
					VectorIndexConfig: hnsw.UserConfig{},
				},
				{
					Vectorizer: config.VectorizerModuleNone,
					Class:      "FooSkipped",
					VectorIndexConfig: hnsw.UserConfig{
						Skip: true,
					},
				},
			},
		},
	}

	resetAutoSchema := func(autoSchema bool) {
		objectFinder = &fakeObjectFinder{}
		config := &config.WeaviateConfig{
			Config: config.Config{
				AutoSchema: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(autoSchema),
				},
				TrackVectorDimensions: true,
			},
		}
		schemaManager := &fakeSchemaManager{
			GetSchemaResponse: schema,
		}
		logger, _ := test.NewNullLogger()
		authorizer := mocks.NewMockAuthorizer()
		modulesProvider = getFakeModulesProvider()
		manager = NewBatchManager(objectFinder, modulesProvider, schemaManager, config, logger, authorizer, nil,
			NewAutoSchemaManager(schemaManager, objectFinder, config, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)
	}

	reset := func() {
		resetAutoSchema(false)
	}
	ctx := context.Background()

	t.Run("without any objects", func(t *testing.T) {
		reset()
		expectedErr := NewErrInvalidUserInput("invalid param 'objects': cannot be empty, need at least" +
			" one object for batching")

		_, err := manager.AddObjects(ctx, nil, []*models.Object{}, []*string{}, nil)

		assert.Equal(t, expectedErr, err)
	})

	t.Run("with objects without IDs", func(t *testing.T) {
		reset()
		objectFinder.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		objects := []*models.Object{
			{
				Class:  "Foo",
				Vector: []float32{0.1, 0.1, 0.1111},
			},
			{
				Class:  "Foo",
				Vector: []float32{0.2, 0.2, 0.2222},
			},
		}

		for range objects {
			modulesProvider.On("BatchUpdateVector").
				Return(nil, nil)
		}

		_, err := manager.AddObjects(ctx, nil, objects, []*string{}, nil)
		repoCalledWithObjects := objectFinder.Calls[0].Arguments[0].(BatchObjects)

		assert.Nil(t, err)
		require.Len(t, repoCalledWithObjects, 2)
		assert.Len(t, repoCalledWithObjects[0].UUID, 36,
			"a uuid was set for the first object")
		assert.Len(t, repoCalledWithObjects[1].UUID, 36,
			"a uuid was set for the second object")
		assert.Nil(t, repoCalledWithObjects[0].Err)
		assert.Nil(t, repoCalledWithObjects[1].Err)
		assert.Equal(t, models.C11yVector{0.1, 0.1, 0.1111}, repoCalledWithObjects[0].Object.Vector,
			"the correct vector was used")
		assert.Equal(t, models.C11yVector{0.2, 0.2, 0.2222}, repoCalledWithObjects[1].Object.Vector,
			"the correct vector was used")
	})

	t.Run("object without class", func(t *testing.T) {
		ids := []strfmt.UUID{"8d5a3aa2-3c8c-4f4e-9a3c-7d6f2bfa0c11", "8d5a3aa2-3c8c-4f4e-9a3c-7d6f2bfa0c12"}
		namespaced := &models.Principal{Username: "u", Namespace: "customer1"}
		operator := &models.Principal{Username: "admin", IsGlobalOperator: true}
		tests := []struct {
			name          string
			principal     *models.Principal
			nsEnabled     bool
			class         string
			firstClass    string
			secondClass   string
			denyAll       bool
			wantActivated map[string][]string
		}{
			{name: "namespaces off", class: "Foo", secondClass: "Foo", wantActivated: map[string][]string{"Foo": {"t1"}}},
			{
				name: "namespaced caller", principal: namespaced, nsEnabled: true, class: "customer1:Foo", secondClass: "Foo",
				wantActivated: map[string][]string{"customer1:Foo": {"t1"}},
			},
			{name: "every object, caller denied everything", class: "Foo", denyAll: true},
			{
				name: "global operator, bare namespace prefix", principal: operator, nsEnabled: true, firstClass: "customer1:",
				class: "customer1:Foo", secondClass: "customer1:Foo", wantActivated: map[string][]string{"customer1:Foo": {"t1"}},
			},
			{
				name: "global operator, separator alone", principal: operator, nsEnabled: true, firstClass: ":",
				class: "customer1:Foo", secondClass: "customer1:Foo", wantActivated: map[string][]string{"customer1:Foo": {"t1"}},
			},
			{
				name: "namespaced caller, bare namespace prefix", principal: namespaced, nsEnabled: true, firstClass: "customer1:",
				class: "customer1:Foo", secondClass: "Foo", wantActivated: map[string][]string{"customer1:Foo": {"t1"}},
			},
			{
				name: "namespaces off, bare namespace prefix", firstClass: "customer1:", class: "Foo", secondClass: "Foo",
				wantActivated: map[string][]string{"Foo": {"t1"}},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				classes := []*models.Class{{
					Class: tt.class, Vectorizer: config.VectorizerModuleNone, VectorIndexConfig: hnsw.UserConfig{},
					MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
				}}
				var sm *fakeSchemaManager
				_, b, repo, mp, authz := newNSManagers(t, classes, tt.nsEnabled, func(_ *config.WeaviateConfig, s *fakeSchemaManager) { sm = s })
				// Deny every resource authorizing the first object could check, as RBAC does for a
				// caller scoped to named collections.
				authz.Deny(authorization.ShardsData(tt.firstClass, "", "t2")...)
				if tt.denyAll {
					authz.SetErr(errors.New("forbidden"))
				}
				repo.On("BatchPutObjects", mock.Anything).Return(nil).Once()
				mp.On("BatchUpdateVector").Return(nil, nil)

				objs := []*models.Object{
					{Class: tt.firstClass, ID: ids[0], Tenant: "t2", Vector: []float32{0.1, 0.1, 0.1111}},
					{Class: tt.secondClass, ID: ids[1], Tenant: "t1", Vector: []float32{0.2, 0.2, 0.2222}},
				}
				resp, err := b.AddObjects(ctx, tt.principal, objs, []*string{}, nil)
				require.NoError(t, err)
				require.Len(t, resp, 2)

				for i, entry := range resp {
					if objs[i].Class != tt.firstClass {
						require.NoError(t, entry.Err)
						require.Equal(t, tt.class, entry.Object.Class)
						continue
					}
					require.ErrorIs(t, entry.Err, ErrEmptyClass)
					require.Same(t, objs[i], entry.Object)
					require.Equal(t, ids[i], entry.UUID)
				}
				if tt.denyAll {
					require.Empty(t, authz.Calls())
				}
				// BatchPutObjects writes no failed entry, so its tenant stays inactive.
				require.Equal(t, tt.wantActivated, sm.ActivatedTenants)
			})
		}
	})

	t.Run("with objects without IDs and nonexistent class and auto schema enabled", func(t *testing.T) {
		resetAutoSchema(true)
		objectFinder.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		objects := []*models.Object{
			{
				Class:  "NonExistentFoo",
				Vector: []float32{0.1, 0.1, 0.1111},
			},
			{
				Class:  "NonExistentFoo",
				Vector: []float32{0.2, 0.2, 0.2222},
			},
		}

		for range objects {
			modulesProvider.On("BatchUpdateVector").
				Return(nil, nil)
		}

		_, err := manager.AddObjects(ctx, nil, objects, []*string{}, nil)
		repoCalledWithObjects := objectFinder.Calls[0].Arguments[0].(BatchObjects)

		assert.Nil(t, err)
		require.Len(t, repoCalledWithObjects, 2)
		assert.Len(t, repoCalledWithObjects[0].UUID, 36,
			"a uuid was set for the first object")
		assert.Len(t, repoCalledWithObjects[1].UUID, 36,
			"a uuid was set for the second object")
		assert.Nil(t, repoCalledWithObjects[0].Err)
		assert.Nil(t, repoCalledWithObjects[1].Err)
		// auto-schema creates a "default" named vector rather than a legacy one,
		// so the incoming legacy vector is carried over to it
		assert.Empty(t, repoCalledWithObjects[0].Object.Vector)
		assert.Empty(t, repoCalledWithObjects[1].Object.Vector)
		assert.Equal(t, models.Vector([]float32{0.1, 0.1, 0.1111}),
			repoCalledWithObjects[0].Object.Vectors[modelsext.DefaultNamedVectorName],
			"the correct vector was used")
		assert.Equal(t, models.Vector([]float32{0.2, 0.2, 0.2222}),
			repoCalledWithObjects[1].Object.Vectors[modelsext.DefaultNamedVectorName],
			"the correct vector was used")
	})

	t.Run("with user-specified IDs", func(t *testing.T) {
		reset()
		objectFinder.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		id1 := strfmt.UUID("2d3942c3-b412-4d80-9dfa-99a646629cd2")
		id2 := strfmt.UUID("cf918366-3d3b-4b90-9bc6-bc5ea8762ff6")
		objects := []*models.Object{
			{
				ID:     id1,
				Class:  "Foo",
				Vector: []float32{0.1, 0.1, 0.1111},
			},
			{
				ID:     id2,
				Class:  "Foo",
				Vector: []float32{0.2, 0.2, 0.2222},
			},
		}

		for range objects {
			modulesProvider.On("BatchUpdateVector").
				Return(nil, nil)
		}

		_, err := manager.AddObjects(ctx, nil, objects, []*string{}, nil)
		repoCalledWithObjects := objectFinder.Calls[0].Arguments[0].(BatchObjects)

		assert.Nil(t, err)
		require.Len(t, repoCalledWithObjects, 2)
		assert.Equal(t, id1, repoCalledWithObjects[0].UUID, "the user-specified uuid was used")
		assert.Equal(t, id2, repoCalledWithObjects[1].UUID, "the user-specified uuid was used")
		assert.Nil(t, repoCalledWithObjects[0].Err)
		assert.Nil(t, repoCalledWithObjects[1].Err)
		assert.Equal(t, models.C11yVector{0.1, 0.1, 0.1111}, repoCalledWithObjects[0].Object.Vector,
			"the correct vector was used")
		assert.Equal(t, models.C11yVector{0.2, 0.2, 0.2222}, repoCalledWithObjects[1].Object.Vector,
			"the correct vector was used")
	})

	t.Run("with an invalid user-specified IDs", func(t *testing.T) {
		reset()
		objectFinder.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		id1 := strfmt.UUID("invalid")
		id2 := strfmt.UUID("cf918366-3d3b-4b90-9bc6-bc5ea8762ff6")
		objects := []*models.Object{
			{
				ID:     id1,
				Class:  "Foo",
				Vector: []float32{0.1, 0.1, 0.1111},
			},
			{
				ID:     id2,
				Class:  "Foo",
				Vector: []float32{0.2, 0.2, 0.2222},
			},
		}

		for range objects {
			modulesProvider.On("BatchUpdateVector").
				Return(nil, nil)
		}

		_, err := manager.AddObjects(ctx, nil, objects, []*string{}, nil)
		repoCalledWithObjects := objectFinder.Calls[0].Arguments[0].(BatchObjects)

		assert.Nil(t, err)
		require.Len(t, repoCalledWithObjects, 2)
		assert.Equal(t, repoCalledWithObjects[0].Err.Error(), fmt.Sprintf("invalid UUID length: %d", len(id1)))
		assert.Equal(t, id2, repoCalledWithObjects[1].UUID, "the user-specified uuid was used")
	})

	t.Run("with duplicate user-specified IDs in one batch", func(t *testing.T) {
		reset()
		objectFinder.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		duplicate := strfmt.UUID("2d3942c3-b412-4d80-9dfa-99a646629cd2")
		unique := strfmt.UUID("cf918366-3d3b-4b90-9bc6-bc5ea8762ff6")
		objects := []*models.Object{
			{
				ID:     duplicate,
				Class:  "Foo",
				Vector: []float32{0.1, 0.1, 0.1111},
			},
			{
				ID:     unique,
				Class:  "Foo",
				Vector: []float32{0.2, 0.2, 0.2222},
			},
			{
				ID:     duplicate,
				Class:  "Foo",
				Vector: []float32{0.3, 0.3, 0.3333},
			},
		}

		for range objects {
			modulesProvider.On("BatchUpdateVector").
				Return(nil, nil)
		}

		_, err := manager.AddObjects(ctx, nil, objects, []*string{}, nil)
		repoCalledWithObjects := objectFinder.Calls[0].Arguments[0].(BatchObjects)

		assert.Nil(t, err)
		require.Len(t, repoCalledWithObjects, 3)
		require.Error(t, repoCalledWithObjects[0].Err)
		assert.Contains(t, repoCalledWithObjects[0].Err.Error(), "duplicate object id")
		assert.Nil(t, repoCalledWithObjects[1].Err, "the object with a unique ID is unaffected")
		require.Error(t, repoCalledWithObjects[2].Err)
		assert.Contains(t, repoCalledWithObjects[2].Err.Error(), "duplicate object id")
	})

	t.Run("without any vectors", func(t *testing.T) {
		// prior to v1.10 this was the desired behavior:
		// note that this should fail on class Foo, but be accepted on class
		// FooSkipped
		//
		// However, since v1.10, it is acceptable to exclude a vector, even if
		// indexing is not skipped. In this case only the individual element is
		// skipped. See https://github.com/weaviate/weaviate/issues/1800
		reset()
		objectFinder.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		objects := []*models.Object{
			{
				Class: "Foo",
			},
			{
				Class: "FooSkipped",
			},
		}

		for range objects {
			modulesProvider.On("BatchUpdateVector").
				Return(nil, nil)
		}

		_, err := manager.AddObjects(ctx, nil, objects, []*string{}, nil)
		repoCalledWithObjects := objectFinder.Calls[0].Arguments[0].(BatchObjects)

		assert.Nil(t, err)
		require.Len(t, repoCalledWithObjects, 2)
		assert.Nil(t, repoCalledWithObjects[0].Err)
		assert.Nil(t, repoCalledWithObjects[1].Err)
	})
}

func Test_BatchManager_AddObjects_WithExternalVectorizerModule(t *testing.T) {
	var (
		objectFinder    *fakeObjectFinder
		modulesProvider *fakeModulesProvider
		manager         *BatchManager
	)

	schema := schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{
				{
					Vectorizer:        config.VectorizerModuleText2VecContextionary,
					VectorIndexConfig: hnsw.UserConfig{},
					Class:             "Foo",
				},
			},
		},
	}

	reset := func() {
		objectFinder = &fakeObjectFinder{}
		config := &config.WeaviateConfig{}
		schemaManager := &fakeSchemaManager{
			GetSchemaResponse: schema,
		}
		logger, _ := test.NewNullLogger()
		authorizer := mocks.NewMockAuthorizer()
		modulesProvider = getFakeModulesProvider()
		manager = NewBatchManager(objectFinder, modulesProvider, schemaManager, config, logger, authorizer, nil,
			NewAutoSchemaManager(schemaManager, objectFinder, config, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)
	}

	ctx := context.Background()

	t.Run("without any objects", func(t *testing.T) {
		reset()
		expectedErr := NewErrInvalidUserInput("invalid param 'objects': cannot be empty, need at least" +
			" one object for batching")

		_, err := manager.AddObjects(ctx, nil, []*models.Object{}, []*string{}, nil)

		assert.Equal(t, expectedErr, err)
	})

	t.Run("with objects without IDs", func(t *testing.T) {
		reset()
		objectFinder.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		expectedVector := models.C11yVector{0, 1, 2}
		objects := []*models.Object{
			{
				Class: "Foo",
			},
			{
				Class: "Foo",
			},
		}

		for range objects {
			modulesProvider.On("BatchUpdateVector").
				Return(expectedVector, nil)
		}

		_, err := manager.AddObjects(ctx, nil, objects, []*string{}, nil)
		repoCalledWithObjects := objectFinder.Calls[0].Arguments[0].(BatchObjects)

		assert.Nil(t, err)
		require.Len(t, repoCalledWithObjects, 2)
		assert.Len(t, repoCalledWithObjects[0].UUID, 36, "a uuid was set for the first object")
		assert.Len(t, repoCalledWithObjects[1].UUID, 36, "a uuid was set for the second object")
		assert.Nil(t, repoCalledWithObjects[0].Err)
		assert.Nil(t, repoCalledWithObjects[1].Err)
		assert.Equal(t, expectedVector, repoCalledWithObjects[0].Object.Vector,
			"the correct vector was used")
		assert.Equal(t, expectedVector, repoCalledWithObjects[1].Object.Vector,
			"the correct vector was used")
	})

	t.Run("with user-specified IDs", func(t *testing.T) {
		reset()
		objectFinder.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		id1 := strfmt.UUID("2d3942c3-b412-4d80-9dfa-99a646629cd2")
		id2 := strfmt.UUID("cf918366-3d3b-4b90-9bc6-bc5ea8762ff6")
		objects := []*models.Object{
			{
				ID:    id1,
				Class: "Foo",
			},
			{
				ID:    id2,
				Class: "Foo",
			},
		}

		for range objects {
			modulesProvider.On("BatchUpdateVector").
				Return(nil, nil)
		}

		_, err := manager.AddObjects(ctx, nil, objects, []*string{}, nil)
		repoCalledWithObjects := objectFinder.Calls[0].Arguments[0].(BatchObjects)

		assert.Nil(t, err)
		require.Len(t, repoCalledWithObjects, 2)
		assert.Equal(t, id1, repoCalledWithObjects[0].UUID, "the user-specified uuid was used")
		assert.Equal(t, id2, repoCalledWithObjects[1].UUID, "the user-specified uuid was used")
	})

	t.Run("with an invalid user-specified IDs", func(t *testing.T) {
		reset()
		objectFinder.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		id1 := strfmt.UUID("invalid")
		id2 := strfmt.UUID("cf918366-3d3b-4b90-9bc6-bc5ea8762ff6")
		objects := []*models.Object{
			{
				ID:    id1,
				Class: "Foo",
			},
			{
				ID:    id2,
				Class: "Foo",
			},
		}

		for range objects {
			modulesProvider.On("BatchUpdateVector").
				Return(nil, nil)
		}

		_, err := manager.AddObjects(ctx, nil, objects, []*string{}, nil)
		repoCalledWithObjects := objectFinder.Calls[0].Arguments[0].(BatchObjects)

		assert.Nil(t, err)
		require.Len(t, repoCalledWithObjects, 2)
		assert.Equal(t, repoCalledWithObjects[0].Err.Error(), fmt.Sprintf("invalid UUID length: %d", len(id1)))
		assert.Equal(t, id2, repoCalledWithObjects[1].UUID, "the user-specified uuid was used")
	})
}

func Test_BatchManager_AddObjectsEmptyProperties(t *testing.T) {
	var (
		objectFinder    *fakeObjectFinder
		modulesProvider *fakeModulesProvider
		manager         *BatchManager
	)
	schema := schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{
				{
					Class:             "TestClass",
					VectorIndexConfig: hnsw.UserConfig{},

					Properties: []*models.Property{
						{
							Name:         "strings",
							DataType:     schema.DataTypeTextArray.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
					},
				},
			},
		},
	}
	reset := func() {
		objectFinder = &fakeObjectFinder{}
		objectFinder.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		config := &config.WeaviateConfig{}
		schemaManager := &fakeSchemaManager{
			GetSchemaResponse: schema,
		}
		logger, _ := test.NewNullLogger()
		authorizer := mocks.NewMockAuthorizer()
		modulesProvider = getFakeModulesProvider()
		manager = NewBatchManager(objectFinder, modulesProvider, schemaManager, config, logger, authorizer, nil,
			NewAutoSchemaManager(schemaManager, objectFinder, config, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)
	}
	reset()
	objects := []*models.Object{
		{
			ID:    strfmt.UUID("cf918366-3d3b-4b90-9bc6-bc5ea8762ff6"),
			Class: "TestClass",
		},
		{
			ID:    strfmt.UUID("cf918366-3d3b-4b90-9bc6-bc5ea8762ff3"),
			Class: "TestClass",
			Properties: map[string]interface{}{
				"name": "testName",
			},
		},
	}
	require.Nil(t, objects[0].Properties)
	require.NotNil(t, objects[1].Properties)

	ctx := context.Background()
	for range objects {
		modulesProvider.On("BatchUpdateVector").
			Return(nil, nil)
	}
	addedObjects, err := manager.AddObjects(ctx, nil, objects, []*string{}, nil)
	assert.Nil(t, err)
	require.Len(t, addedObjects, 2)
	require.NotNil(t, addedObjects[0].Object.Properties)
	require.NotNil(t, addedObjects[1].Object.Properties)
}

// Test_BatchManager_AddObjects_KeepsAutoSchemaError pins that a batch entry
// keeps the error auto-schema recorded for it. An object without a UUID gets
// one generated, and that step must not overwrite an error already recorded.
func Test_BatchManager_AddObjects_KeepsAutoSchemaError(t *testing.T) {
	cases := []struct {
		name string
		id   strfmt.UUID
	}{
		{name: "uuid generated for the caller"},
		{name: "uuid supplied by the caller", id: strfmt.UUID("cf918366-3d3b-4b90-9bc6-bc5ea8762ff6")},
	}
	sch := schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{{Class: "TestClass", VectorIndexConfig: hnsw.UserConfig{}}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			objectFinder := &fakeObjectFinder{}
			objectFinder.On("BatchPutObjects", mock.Anything).Return(nil)
			cfg := &config.WeaviateConfig{Config: config.Config{AutoSchema: config.AutoSchema{
				Enabled:       runtime.NewDynamicValue(true),
				DefaultNumber: schema.DataTypeNumber.String(),
				DefaultString: schema.DataTypeText.String(),
				DefaultDate:   schema.DataTypeDate.String(),
			}}}
			schemaManager := &fakeSchemaManager{GetSchemaResponse: sch}
			logger, _ := test.NewNullLogger()
			modulesProvider := getFakeModulesProvider()
			modulesProvider.On("BatchUpdateVector").Return(nil, nil)
			manager := NewBatchManager(objectFinder, modulesProvider, schemaManager, cfg, logger,
				mocks.NewMockAuthorizer(), nil,
				NewAutoSchemaManager(schemaManager, objectFinder, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)

			// A value determineType does not recognize makes getProperties fail.
			added, err := manager.AddObjects(context.Background(), nil, []*models.Object{{
				ID:         tc.id,
				Class:      "TestClass",
				Properties: map[string]interface{}{"broken": struct{}{}},
			}}, []*string{}, nil)
			require.NoError(t, err)
			require.Len(t, added, 1)
			require.Error(t, added[0].Err)
			assert.ErrorContains(t, added[0].Err, "unrecognized data type")
		})
	}
}

// caseVariantSchemaManager refuses property names that differ only in case from
// an existing one, as the real schema handler does.
type caseVariantSchemaManager struct {
	*fakeSchemaManager
}

func (m caseVariantSchemaManager) AddClassProperty(ctx context.Context, principal *models.Principal,
	className string, merge bool, props ...*models.Property,
) (*models.Class, uint64, error) {
	var existing, incoming []string
	for _, c := range m.GetSchemaResponse.Objects.Classes {
		if c.Class == className {
			for _, p := range c.Properties {
				existing = append(existing, p.Name)
			}
		}
	}
	for _, p := range props {
		incoming = append(incoming, p.Name)
	}
	if err := schema.CaseVariantConflict(className, existing, incoming); err != nil {
		return nil, 0, err
	}
	return m.fakeSchemaManager.AddClassProperty(ctx, principal, className, merge, props...)
}

// A batch entry whose property name is refused by auto-schema fails alone: the
// entries around it still land.
func Test_BatchManager_AddObjects_CaseVariantFailsOnlyItsEntry(t *testing.T) {
	class := &models.Class{
		Class:             "Movie",
		VectorIndexConfig: hnsw.UserConfig{},
		Properties:        []*models.Property{{Name: "title", DataType: schema.DataTypeText.PropString()}},
	}
	objectFinder := &fakeObjectFinder{}
	objectFinder.On("BatchPutObjects", mock.Anything).Return(nil)
	cfg := &config.WeaviateConfig{Config: config.Config{AutoSchema: config.AutoSchema{
		Enabled:       runtime.NewDynamicValue(true),
		DefaultString: schema.DataTypeText.String(),
	}}}
	fake := &fakeSchemaManager{
		GetSchemaResponse: schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}},
	}
	schemaManager := caseVariantSchemaManager{fake}
	logger, _ := test.NewNullLogger()
	modulesProvider := getFakeModulesProvider()
	modulesProvider.On("BatchUpdateVector").Return(nil, nil)
	manager := NewBatchManager(objectFinder, modulesProvider, schemaManager, cfg, logger,
		mocks.NewMockAuthorizer(), nil,
		NewAutoSchemaManager(schemaManager, objectFinder, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)

	added, err := manager.AddObjects(context.Background(), nil, []*models.Object{
		{Class: "Movie", Properties: map[string]interface{}{"title": "Heat"}},
		{Class: "Movie", Properties: map[string]interface{}{"tITLE": "Ronin"}},
		{Class: "Movie", Properties: map[string]interface{}{"title": "Alien", "studio": "Fox"}},
	}, []*string{}, nil)
	require.NoError(t, err)
	require.Len(t, added, 3)
	require.NoError(t, added[0].Err)
	require.ErrorContains(t, added[1].Err, `differs only in letter case from existing property "title"`)
	require.NoError(t, added[2].Err)
}

// An object with two new keys differing only in case is refused before either
// reaches the schema.
func Test_BatchManager_AddObjects_NewCaseVariantPairLeavesSchemaAlone(t *testing.T) {
	class := &models.Class{
		Class:             "Movie",
		VectorIndexConfig: hnsw.UserConfig{},
		Properties:        []*models.Property{{Name: "title", DataType: schema.DataTypeText.PropString()}},
	}
	objectFinder := &fakeObjectFinder{}
	objectFinder.On("BatchPutObjects", mock.Anything).Return(nil)
	cfg := &config.WeaviateConfig{Config: config.Config{AutoSchema: config.AutoSchema{
		Enabled:       runtime.NewDynamicValue(true),
		DefaultString: schema.DataTypeText.String(),
	}}}
	schemaManager := caseVariantSchemaManager{&fakeSchemaManager{
		GetSchemaResponse: schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}},
	}}
	logger, _ := test.NewNullLogger()
	modulesProvider := getFakeModulesProvider()
	modulesProvider.On("BatchUpdateVector").Return(nil, nil)
	manager := NewBatchManager(objectFinder, modulesProvider, schemaManager, cfg, logger,
		mocks.NewMockAuthorizer(), nil,
		NewAutoSchemaManager(schemaManager, objectFinder, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)

	added, err := manager.AddObjects(context.Background(), nil, []*models.Object{
		{Class: "Movie", Properties: map[string]interface{}{"bazQux": "one", "bazqux": "two"}},
	}, []*string{}, nil)
	require.NoError(t, err)
	require.Len(t, added, 1)
	require.ErrorContains(t, added[0].Err, "differs only in letter case")
	require.Len(t, schemaManager.GetSchemaResponse.Objects.Classes[0].Properties, 1)
}

// Test_BatchManager_AddObjects_LocalSchemaBehind pins that a batch on a node
// whose schema stays behind the fetched collection fails once, before
// auto-schema runs, instead of waiting again for every object.
func Test_BatchManager_AddObjects_LocalSchemaBehind(t *testing.T) {
	const classVersion = 40
	errBehind := errors.New("deadline exceeded")
	tests := []struct {
		name string
		add  func(*BatchManager, []*models.Object, map[string]versioned.Class) (BatchObjects, error)
	}{
		{
			name: "REST",
			add: func(m *BatchManager, objs []*models.Object, _ map[string]versioned.Class) (BatchObjects, error) {
				return m.AddObjects(context.Background(), nil, objs, []*string{}, nil)
			},
		},
		{
			name: "gRPC",
			add: func(m *BatchManager, objs []*models.Object, classes map[string]versioned.Class) (BatchObjects, error) {
				return m.AddObjectsGRPCAfterAuth(context.Background(), nil, objs, nil, classes)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			class := &models.Class{
				Class:             "Movie",
				VectorIndexConfig: hnsw.UserConfig{},
				Properties:        []*models.Property{{Name: "title", DataType: schema.DataTypeText.PropString()}},
			}
			objectFinder := &fakeObjectFinder{}
			objectFinder.On("BatchPutObjects", mock.Anything).Return(nil)
			cfg := &config.WeaviateConfig{Config: config.Config{AutoSchema: config.AutoSchema{
				Enabled:       runtime.NewDynamicValue(true),
				DefaultString: schema.DataTypeText.String(),
			}}}
			schemaManager := &fakeSchemaManager{
				GetSchemaResponse: schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}},
				ClassVersion:      classVersion,
				WaitForUpdateErr:  errBehind,
			}
			logger, _ := test.NewNullLogger()
			manager := NewBatchManager(objectFinder, getFakeModulesProvider(), schemaManager, cfg, logger,
				mocks.NewMockAuthorizer(), nil,
				NewAutoSchemaManager(schemaManager, objectFinder, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)

			// Every object carries a property the collection does not have yet.
			objs := []*models.Object{
				{Class: "Movie", Properties: map[string]interface{}{"title": "Heat", "director": "Mann"}},
				{Class: "Movie", Properties: map[string]interface{}{"title": "Ronin", "genre": "thriller"}},
				{Class: "Movie", Properties: map[string]interface{}{"title": "Alien", "studio": "Fox"}},
			}
			_, err := tt.add(manager, objs, map[string]versioned.Class{"Movie": {Class: class, Version: classVersion}})
			require.ErrorIs(t, err, errBehind)
			assert.ErrorContains(t, err, "error waiting for local schema to catch up to version 40")
			assert.Equal(t, []uint64{classVersion}, schemaManager.WaitedVersions, "the batch waits once")
			assert.Len(t, class.Properties, 1, "no property is added")
			objectFinder.AssertNotCalled(t, "BatchPutObjects", mock.Anything)
		})
	}
}

func Test_BatchManager_AddObjects_AuthorizesSharedReferenceTargetOnce(t *testing.T) {
	const (
		targetA = "weaviate://localhost/Target/5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc"
		targetB = "weaviate://localhost/Other/8b1fc0c1-1a1c-4bd4-9a0b-9f4b7b1f0c2d"
	)
	tests := []struct {
		name    string
		beacons []string
		want    [][]string
	}{
		{
			name:    "same target",
			beacons: []string{targetA, targetA},
			want:    [][]string{authorization.ShardsData("Target", "")},
		},
		{
			name:    "different targets",
			beacons: []string{targetA, targetB},
			want: [][]string{
				authorization.ShardsData("Target", ""),
				authorization.ShardsData("Other", ""),
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sch := schema.Schema{Objects: &models.Schema{Classes: []*models.Class{
				{
					Class: "Source", VectorIndexConfig: hnsw.UserConfig{},
					Properties: []*models.Property{{Name: "friend", DataType: []string{"Target", "Other"}}},
				},
				{Class: "Target", VectorIndexConfig: hnsw.UserConfig{}},
				{Class: "Other", VectorIndexConfig: hnsw.UserConfig{}},
			}}}
			objectFinder := &fakeObjectFinder{}
			objectFinder.On("Exists", mock.Anything, mock.Anything).Return(true, nil)
			objectFinder.On("BatchPutObjects", mock.Anything).Return(nil)
			cfg := &config.WeaviateConfig{}
			schemaManager := &fakeSchemaManager{GetSchemaResponse: sch}
			logger, _ := test.NewNullLogger()
			modulesProvider := getFakeModulesProvider()
			modulesProvider.On("BatchUpdateVector").Return(nil, nil)
			authorizer := mocks.NewMockAuthorizer()
			manager := NewBatchManager(objectFinder, modulesProvider, schemaManager, cfg, logger, authorizer, nil,
				NewAutoSchemaManager(schemaManager, objectFinder, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)

			objs := make([]*models.Object, len(tc.beacons))
			for i, beacon := range tc.beacons {
				objs[i] = &models.Object{Class: "Source", Properties: map[string]any{
					"friend": []any{map[string]any{"beacon": beacon}},
				}}
			}
			added, err := manager.AddObjects(context.Background(), nil, objs, []*string{}, nil)
			require.NoError(t, err)
			for _, a := range added {
				require.NoError(t, a.Err)
			}

			var got [][]string
			for _, call := range authorizer.Calls() {
				if call.Verb == authorization.READ {
					got = append(got, call.Resources)
				}
			}
			require.Equal(t, tc.want, got)
		})
	}
}
