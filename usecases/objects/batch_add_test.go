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
	"slices"
	"strings"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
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
			NewAutoSchemaManager(schemaManager, objectFinder, config, logger, prometheus.NewPedanticRegistry()))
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
		reset()
		objectFinder.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		objects := []*models.Object{
			{
				Class:  "",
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

		resp, err := manager.AddObjects(ctx, nil, objects, []*string{}, nil)
		repoCalledWithObjects := objectFinder.Calls[0].Arguments[0].(BatchObjects)
		assert.Nil(t, err)
		assert.NotNil(t, resp)
		require.Len(t, repoCalledWithObjects, 2)

		require.NotNil(t, resp[0].Err)
		require.Equal(t, resp[0].Err.Error(), "object has an empty class")
		require.Nil(t, resp[1].Err)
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
			NewAutoSchemaManager(schemaManager, objectFinder, config, logger, prometheus.NewPedanticRegistry()))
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
			NewAutoSchemaManager(schemaManager, objectFinder, config, logger, prometheus.NewPedanticRegistry()))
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
				NewAutoSchemaManager(schemaManager, objectFinder, cfg, logger, prometheus.NewPedanticRegistry()))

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
		NewAutoSchemaManager(schemaManager, objectFinder, cfg, logger, prometheus.NewPedanticRegistry()))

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

// Batch entries whose tenant is refused, as an invalid name or by the leader, fail alone while the other entries are written.
func Test_BatchManager_AddObjects_CaseVariantTenantFailsOnlyItsEntries(t *testing.T) {
	class := &models.Class{
		Class: "Books", VectorIndexConfig: hnsw.UserConfig{},
		MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true, AutoTenantCreation: true},
	}
	leaderErr := errors.New("leader unavailable")
	namelessRefusal := NewErrInvalidUserInput("tenant name at index 0: invalid")
	foreignRefusal := &schema.RefusedTenantsError{Refused: []schema.RefusedTenant{{Name: "Zed", Reason: "refused"}}, Err: errors.New("refused Zed")}
	tests := []struct {
		name               string
		tenants            []string
		leaderRefuses      []string
		leaderRefusesLater []string
		leaderListsAtMost  int
		invalid            []string
		badID              []int // entries failing validation on their UUID
		addTenantsErr      error
		transientFor       []string
		wantRefused        []bool
		wantAdded          []string
		wantAddCalls       int // 0 skips the check
		wantFirstRequest   []string
		wantErr            error
	}{
		{
			name: "mixed batch", tenants: []string{"Bob", "alice", "Carol", "alice", "Bob"}, leaderRefuses: []string{"alice"},
			wantRefused: []bool{false, true, false, true, false}, wantAdded: []string{"Bob", "Carol"}, wantAddCalls: 2,
		},
		{
			name: "leader refuses every name", tenants: []string{"Acme", "Bert"}, leaderRefuses: []string{"Acme", "Bert"},
			wantRefused: []bool{true, true}, wantAddCalls: 1,
		},
		{
			name: "leader refuses another name on the retry", tenants: []string{"Acme", "Bert", "Carol"},
			leaderRefuses: []string{"Acme"}, leaderRefusesLater: []string{"Bert"},
			wantRefused: []bool{true, true, false}, wantAdded: []string{"Carol"}, wantAddCalls: 3,
		},
		{
			name: "refusals past the leader's list are refused on the retry", tenants: []string{"Acme", "Bert", "Carol", "Dan"},
			leaderRefuses: []string{"Acme", "Bert", "Carol"}, leaderListsAtMost: 2,
			wantRefused: []bool{true, true, true, false}, wantAdded: []string{"Dan"}, wantAddCalls: 3,
		},
		{
			name: "invalid name is refused without asking the leader", tenants: []string{"Bob", "bad name", "Carol"},
			invalid:     []string{"bad name"},
			wantRefused: []bool{false, true, false}, wantAdded: []string{"Bob", "Carol"},
			wantAddCalls: 1,
		},
		{
			name: "entry failing validation neither creates its tenant nor claims the spelling", tenants: []string{"Alice", "alice"},
			badID: []int{0}, wantRefused: []bool{false, false}, wantAdded: []string{"alice"}, wantAddCalls: 1,
		},
		{
			name: "entry failing validation does not order a spelling a later entry repeats", tenants: []string{"Alice", "alice", "Alice"},
			badID: []int{0}, leaderRefuses: []string{"Alice"}, wantFirstRequest: []string{"alice", "Alice"},
			wantRefused: []bool{false, false, true}, wantAdded: []string{"alice"}, wantAddCalls: 2,
		},
		{name: "batch failing validation creates no tenant", tenants: []string{"Alice", "Bob"}, badID: []int{0, 1}, wantRefused: []bool{false, false}},
		{
			name: "tenant named by a passing and a failing entry is created", tenants: []string{"Bob", "Bob"},
			badID: []int{1}, wantRefused: []bool{false, false}, wantAdded: []string{"Bob"}, wantAddCalls: 1,
		},
		{name: "leader error that is not user input fails the batch", tenants: []string{"Bob"}, addTenantsErr: leaderErr, wantErr: leaderErr},
		{name: "refusal naming no tenant fails the batch", tenants: []string{"Bob"}, addTenantsErr: namelessRefusal, wantErr: namelessRefusal},
		{name: "refusal naming another tenant fails the batch", tenants: []string{"Bob"}, addTenantsErr: foreignRefusal, wantErr: foreignRefusal},
		{
			name: "leader error on the retry fails the batch", tenants: []string{"Acme", "Bert"},
			leaderRefuses: []string{"Acme"}, transientFor: []string{"Bert"}, addTenantsErr: leaderErr, wantErr: leaderErr,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			objectFinder := &fakeObjectFinder{}
			objectFinder.On("BatchPutObjects", mock.Anything).Return(nil)
			cfg := &config.WeaviateConfig{}
			schemaManager := &fakeSchemaManager{
				GetSchemaResponse:  schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}},
				LeaderRefuses:      tc.leaderRefuses,
				LeaderRefusesLater: tc.leaderRefusesLater,
				LeaderListsAtMost:  tc.leaderListsAtMost,
				AddTenantsErr:      tc.addTenantsErr,
				TransientFor:       tc.transientFor,
			}
			logger, _ := test.NewNullLogger()
			modulesProvider := getFakeModulesProvider()
			modulesProvider.On("BatchUpdateVector").Return(nil, nil)
			authorizer := mocks.NewMockAuthorizer()
			autoSchema := NewAutoSchemaManager(schemaManager, objectFinder, cfg, logger, prometheus.NewPedanticRegistry())
			manager := NewBatchManager(objectFinder, modulesProvider, schemaManager, cfg, logger,
				authorizer, nil, autoSchema)

			objects := make([]*models.Object, len(tc.tenants))
			for i, tenant := range tc.tenants {
				objects[i] = &models.Object{Class: "Books", Tenant: tenant}
				if slices.Contains(tc.badID, i) {
					objects[i].ID = "not-a-uuid"
				}
			}
			defer func() {
				var tenantAuthz [][]string
				for _, call := range authorizer.Calls() {
					if call.Verb == authorization.CREATE && strings.HasPrefix(call.Resources[0], authorization.SchemaDomain+"/") {
						tenantAuthz = append(tenantAuthz, call.Resources)
					}
				}
				require.Empty(t, tenantAuthz, "tenant creation is authorized by the schema handler, not again by the batch")
			}()
			added, err := manager.AddObjects(context.Background(), nil, objects, []*string{}, nil)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Len(t, added, len(tc.tenants))
			for i, refused := range tc.wantRefused {
				if slices.Contains(tc.badID, i) {
					require.ErrorContains(t, added[i].Err, "invalid UUID", "entry %d", i)
					continue
				}
				if !refused {
					require.NoError(t, added[i].Err, "entry %d", i)
				} else if tenant := tc.tenants[i]; slices.Contains(tc.leaderRefuses, tenant) || slices.Contains(tc.leaderRefusesLater, tenant) {
					require.ErrorIs(t, added[i].Err, leaderRefusal(tenant), "entry %d", i)
				} else {
					require.True(t, slices.Contains(tc.invalid, tenant), "entry %d refused for no reason", i)
					var inputErr ErrInvalidUserInput
					require.ErrorAs(t, added[i].Err, &inputErr, "entry %d", i)
					require.ErrorContains(t, added[i].Err, tenant, "entry %d", i)
				}
			}
			if tc.wantAddCalls > 0 {
				require.Equal(t, tc.wantAddCalls, schemaManager.AddTenantsCalls, "the rest is retried once per round of refusals")
			}
			if tc.wantFirstRequest != nil {
				require.Equal(t, tc.wantFirstRequest, schemaManager.AddTenantsRequests[0], "a name is queued at its first entry that passed validation")
			}
			require.Equal(t, tc.wantAdded, schemaManager.AddedTenants)
			require.Equal(t, float64(len(tc.wantAdded)), testutil.ToFloat64(autoSchema.tenantsCount), "refused tenants counted as created")
			for i, refused := range tc.wantRefused {
				if refused || (slices.Contains(tc.badID, i) && !slices.Contains(tc.wantAdded, tc.tenants[i])) {
					require.NotContains(t, schemaManager.ActivatedTenants, tc.tenants[i])
				}
			}
		})
	}
}

// A class whose every tenant is refused does not stop the tenants of the classes after it from being created.
func Test_BatchManager_AddObjects_RefusedClassDoesNotStopOthers(t *testing.T) {
	refusedClasses := []string{"Books", "Movies", "Songs", "Games"}
	var classes []*models.Class
	var objects []*models.Object
	for _, name := range append(slices.Clone(refusedClasses), "Shows") {
		classes = append(classes, &models.Class{
			Class: name, VectorIndexConfig: hnsw.UserConfig{},
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true, AutoTenantCreation: true},
		})
	}
	for _, name := range refusedClasses {
		objects = append(objects, &models.Object{Class: name, Tenant: "alice"})
	}
	objects = append(objects, &models.Object{Class: "Shows", Tenant: "Bob"})

	objectFinder := &fakeObjectFinder{}
	objectFinder.On("BatchPutObjects", mock.Anything).Return(nil)
	cfg := &config.WeaviateConfig{}
	schemaManager := &fakeSchemaManager{
		GetSchemaResponse: schema.Schema{Objects: &models.Schema{Classes: classes}},
		LeaderRefuses:     []string{"alice"},
	}
	logger, _ := test.NewNullLogger()
	modulesProvider := getFakeModulesProvider()
	modulesProvider.On("BatchUpdateVector").Return(nil, nil)
	manager := NewBatchManager(objectFinder, modulesProvider, schemaManager, cfg, logger,
		mocks.NewMockAuthorizer(), nil,
		NewAutoSchemaManager(schemaManager, objectFinder, cfg, logger, prometheus.NewPedanticRegistry()))

	added, err := manager.AddObjects(context.Background(), nil, objects, []*string{}, nil)
	require.NoError(t, err)
	require.NoError(t, added[len(added)-1].Err)
	require.Equal(t, []string{"Bob"}, schemaManager.AddedTenants)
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
				NewAutoSchemaManager(schemaManager, objectFinder, cfg, logger, prometheus.NewPedanticRegistry()))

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
