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

package schema

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	command "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/tokenizer"
	"github.com/weaviate/weaviate/entities/vectorindex"
	"github.com/weaviate/weaviate/entities/versioned"

	"github.com/weaviate/weaviate/adapters/repos/db/inverted/stopwords"
	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/replication"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	"github.com/weaviate/weaviate/entities/vectorindex/flat"
	"github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/sharding"
	shardingConfig "github.com/weaviate/weaviate/usecases/sharding/config"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

func Test_AddClass_ObjectTTL_InvertedIndex(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
	handler.config.ObjectsTTLDeleteSchedule = runtime.NewDynamicValue("@every 1h")

	class := &models.Class{
		Class:      "TTLClass",
		Vectorizer: "none",
		ObjectTTLConfig: &models.ObjectTTLConfig{
			Enabled:    true,
			DeleteOn:   filters.InternalPropCreationTimeUnix,
			DefaultTTL: 3600,
		},
		ReplicationConfig: &models.ReplicationConfig{Factor: 1},
	}
	fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)

	classValidated, _, err := handler.AddClass(ctx, nil, class)
	assert.NoError(t, err)
	assert.NotNil(t, classValidated.InvertedIndexConfig)
	expectedInvertedConfig := models.InvertedIndexConfig{
		Bm25:                   &models.BM25Config{K1: config.DefaultBM25k1, B: config.DefaultBM25b},
		CleanupIntervalSeconds: 60,
		Stopwords:              &models.StopwordConfig{Preset: stopwords.EnglishPreset},
		UsingBlockMaxWAND:      config.DefaultUsingBlockMaxWAND,
		IndexTimestamps:        true,
	}
	assert.Equal(t, expectedInvertedConfig, *classValidated.InvertedIndexConfig)
}

func Test_AddClass(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("happy path", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

		class := &models.Class{
			Class: "NewClass",
			Properties: []*models.Property{
				{DataType: []string{"text"}, Name: "textProp"},
				{DataType: []string{"int"}, Name: "intProp"},
			},
			Vectorizer:        "none",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}
		fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)

		_, _, err := handler.AddClass(ctx, nil, class)
		assert.Nil(t, err)

		fakeSchemaManager.AssertExpectations(t)
	})

	t.Run("happy path, named vectors", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

		class := &models.Class{
			Class: "NewClass",
			Properties: []*models.Property{
				{DataType: []string{"text"}, Name: "textProp"},
			},
			VectorConfig: map[string]models.VectorConfig{
				"vec1": {
					VectorIndexType: hnswT,
					Vectorizer: map[string]interface{}{
						"text2vec-contextionary": map[string]interface{}{},
					},
				},
			},
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}
		fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)

		_, _, err := handler.AddClass(ctx, nil, class)
		require.NoError(t, err)

		fakeSchemaManager.AssertExpectations(t)
	})

	t.Run("mixed vector schema creation", func(t *testing.T) {
		handler, _ := newTestHandler(t, &fakeDB{})

		class := &models.Class{
			Class: "NewClass",
			Properties: []*models.Property{
				{DataType: []string{"text"}, Name: "textProp"},
			},
			Vectorizer:      "text2vec-contextionary",
			VectorIndexType: hnswT,
			VectorConfig: map[string]models.VectorConfig{
				"vec1": {
					VectorIndexType: hnswT,
					Vectorizer: map[string]interface{}{
						"text2vec-contextionary": map[string]interface{}{},
					},
				},
			},
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		_, _, err := handler.AddClass(ctx, nil, class)
		require.ErrorContains(t, err, "creating a class with both a class level vector index and named vectors is forbidden")
	})

	t.Run("reject none vector index type on new class", func(t *testing.T) {
		handler, _ := newTestHandler(t, &fakeDB{})

		class := &models.Class{
			Class: "NewClass",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": {
					VectorIndexType: vectorindex.VectorIndexTypeNone,
					Vectorizer: map[string]interface{}{
						"text2vec-contextionary": map[string]interface{}{},
					},
				},
			},
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		_, _, err := handler.AddClass(ctx, nil, class)
		require.Error(t, err)
		require.ErrorContains(t, err, "internal sentinel for dropped indexes")
	})

	t.Run("with empty class name", func(t *testing.T) {
		handler, _ := newTestHandler(t, &fakeDB{})
		class := models.Class{ReplicationConfig: &models.ReplicationConfig{Factor: 1}}
		_, _, err := handler.AddClass(ctx, nil, &class)
		assert.EqualError(t, err, "'' is not a valid class name")
	})

	t.Run("with reserved class name", func(t *testing.T) {
		handler, _ := newTestHandler(t, &fakeDB{})
		class := models.Class{Class: config.DefaultRaftDir, ReplicationConfig: &models.ReplicationConfig{Factor: 1}}
		_, _, err := handler.AddClass(ctx, nil, &class)
		assert.EqualError(t, err, fmt.Sprintf("parse class name: class name `%s` is reserved", config.DefaultRaftDir))

		class = models.Class{Class: "rAFT", ReplicationConfig: &models.ReplicationConfig{Factor: 1}}
		_, _, err = handler.AddClass(ctx, nil, &class)
		assert.EqualError(t, err, fmt.Sprintf("parse class name: class name `%s` is reserved", config.DefaultRaftDir))

		class = models.Class{Class: "rAfT", ReplicationConfig: &models.ReplicationConfig{Factor: 1}}
		_, _, err = handler.AddClass(ctx, nil, &class)
		assert.EqualError(t, err, fmt.Sprintf("parse class name: class name `%s` is reserved", config.DefaultRaftDir))

		class = models.Class{Class: "RaFT", ReplicationConfig: &models.ReplicationConfig{Factor: 1}}
		_, _, err = handler.AddClass(ctx, nil, &class)
		assert.EqualError(t, err, fmt.Sprintf("parse class name: class name `%s` is reserved", config.DefaultRaftDir))

		class = models.Class{Class: "RAFT", ReplicationConfig: &models.ReplicationConfig{Factor: 1}}
		_, _, err = handler.AddClass(ctx, nil, &class)
		assert.EqualError(t, err, fmt.Sprintf("parse class name: class name `%s` is reserved", config.DefaultRaftDir))
	})

	t.Run("with reserved property name or suffix", func(t *testing.T) {
		for _, tt := range []struct{ propName, wantErr string }{
			{propName: "foo_searchable", wantErr: "reserved for internal indices"},
			{propName: "foo_rangeable", wantErr: "reserved for internal indices"},
			{propName: "foo_temp", wantErr: "reserved for internal indices"},
			{propName: "foo__meta_count", wantErr: "reserved for internal indices"},
			{propName: "foo_propertyLength", wantErr: "reserved for internal indices"},
			{propName: "foo_nullState", wantErr: "reserved for internal indices"},
			{propName: "_ID", wantErr: "'_ID' is a reserved property name"},
		} {
			t.Run(tt.propName, func(t *testing.T) {
				handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
				class := &models.Class{
					Class: "NewClass",
					Properties: []*models.Property{
						{DataType: []string{"text"}, Name: tt.propName},
					},
					Vectorizer:        "none",
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				}
				_, _, err := handler.AddClass(ctx, nil, class)
				require.ErrorContains(t, err, tt.wantErr)
				fakeSchemaManager.AssertNotCalled(t, "AddClass", mock.Anything, mock.Anything)
			})
		}
	})

	t.Run("with default params", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
		class := models.Class{
			Class:             "NewClass",
			Vectorizer:        "none",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		expectedBM25Config := &models.BM25Config{
			K1: config.DefaultBM25k1,
			B:  config.DefaultBM25b,
		}
		expectedStopwordConfig := &models.StopwordConfig{
			Preset: stopwords.EnglishPreset,
		}
		expectedClass := &class
		expectedClass.InvertedIndexConfig = &models.InvertedIndexConfig{
			Bm25:                   expectedBM25Config,
			CleanupIntervalSeconds: 60,
			Stopwords:              expectedStopwordConfig,
			UsingBlockMaxWAND:      config.DefaultUsingBlockMaxWAND,
		}
		fakeSchemaManager.On("AddClass", expectedClass, mock.Anything).Return(nil)
		_, _, err := handler.AddClass(ctx, nil, &class)
		require.Nil(t, err)
		fakeSchemaManager.AssertExpectations(t)
	})

	t.Run("with customized params", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
		expectedBM25Config := &models.BM25Config{
			K1: 1.88,
			B:  0.44,
		}
		class := models.Class{
			Class: "NewClass",
			InvertedIndexConfig: &models.InvertedIndexConfig{
				Bm25:              expectedBM25Config,
				UsingBlockMaxWAND: config.DefaultUsingBlockMaxWAND,
			},
			Vectorizer:        "none",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		expectedStopwordConfig := &models.StopwordConfig{
			Preset:    "none",
			Additions: []string{"monkey", "zebra", "octopus"},
			Removals:  []string{"are"},
		}
		expectedClass := &class
		expectedClass.InvertedIndexConfig = &models.InvertedIndexConfig{
			Bm25:                   expectedBM25Config,
			CleanupIntervalSeconds: 60,
			Stopwords:              expectedStopwordConfig,
			UsingBlockMaxWAND:      config.DefaultUsingBlockMaxWAND,
		}
		fakeSchemaManager.On("AddClass", expectedClass, mock.Anything).Return(nil)
		_, _, err := handler.AddClass(ctx, nil, &class)
		require.Nil(t, err)
		fakeSchemaManager.AssertExpectations(t)
	})

	t.Run("with tokenizations", func(t *testing.T) {
		type testCase struct {
			propName       string
			dataType       []string
			tokenization   string
			expectedErrMsg string
			callReadOnly   bool
		}

		propName := func(dataType schema.DataType, tokenization string) string {
			dtStr := strings.ReplaceAll(string(dataType), "[]", "Array")
			tStr := "empty"
			if tokenization != "" {
				tStr = tokenization
			}
			return fmt.Sprintf("%s_%s", dtStr, tStr)
		}

		// These classes are necessary for tests using references
		classes := map[string]models.Class{
			"SomeClass":       {Class: "SomeClass", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
			"SomeOtherClass":  {Class: "SomeOtherClass", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
			"YetAnotherClass": {Class: "YetAnotherClass", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
		}

		runTestCases := func(t *testing.T, testCases []testCase) {
			for i, tc := range testCases {
				t.Run(tc.propName, func(t *testing.T) {
					handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

					class := &models.Class{
						Class: fmt.Sprintf("NewClass_%d", i),
						Properties: []*models.Property{
							{
								Name:         tc.propName,
								DataType:     tc.dataType,
								Tokenization: tc.tokenization,
							},
						},
						Vectorizer:        "none",
						ReplicationConfig: &models.ReplicationConfig{Factor: 1},
					}
					classes[class.Class] = *class

					if tc.callReadOnly {
						call := fakeSchemaManager.On("ReadOnlyClass", mock.Anything, mock.Anything).Return(nil)
						call.RunFn = func(a mock.Arguments) {
							existedClass := classes[a.Get(0).(string)]
							call.ReturnArguments = mock.Arguments{&existedClass}
						}
					}

					// fakeSchemaManager.On("ReadOnlyClass", mock.Anything).Return(&models.Class{Class: classes[tc.dataType[0]].Class, Vectorizer: classes[tc.dataType[0]].Vectorizer})
					if tc.expectedErrMsg == "" {
						fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
					}

					_, _, err := handler.AddClass(context.Background(), nil, class)
					if tc.expectedErrMsg == "" {
						require.Nil(t, err)
					} else {
						require.EqualError(t, err, tc.expectedErrMsg)
					}
					fakeSchemaManager.AssertExpectations(t)
				})
			}
		}

		t.Run("text/textArray and all tokenizations", func(t *testing.T) {
			var testCases []testCase
			for _, dataType := range []schema.DataType{
				schema.DataTypeText, schema.DataTypeTextArray,
			} {
				for _, tokenization := range append(tokenizer.Tokenizations, "") {
					testCases = append(testCases, testCase{
						propName:       propName(dataType, tokenization),
						dataType:       dataType.PropString(),
						tokenization:   tokenization,
						expectedErrMsg: "",
					})
				}

				tokenization := "non_existing"
				testCases = append(testCases, testCase{
					propName:       propName(dataType, tokenization),
					dataType:       dataType.PropString(),
					tokenization:   tokenization,
					expectedErrMsg: fmt.Sprintf("tokenization '%s' is not allowed for data type '%s'", tokenization, dataType),
				})
			}

			runTestCases(t, testCases)
		})

		t.Run("non text/textArray and all tokenizations", func(t *testing.T) {
			var testCases []testCase
			for _, dataType := range schema.PrimitiveDataTypes {
				switch dataType {
				case schema.DataTypeText, schema.DataTypeTextArray:
					continue
				default:
					tokenization := ""
					testCases = append(testCases, testCase{
						propName:       propName(dataType, tokenization),
						dataType:       dataType.PropString(),
						tokenization:   tokenization,
						expectedErrMsg: "",
					})

					for _, tokenization := range append(tokenizer.Tokenizations, "non_existing") {
						testCases = append(testCases, testCase{
							propName:       propName(dataType, tokenization),
							dataType:       dataType.PropString(),
							tokenization:   tokenization,
							expectedErrMsg: fmt.Sprintf("tokenization is not allowed for data type '%s'", dataType),
						})
					}
				}
			}

			runTestCases(t, testCases)
		})

		t.Run("non text/textArray and all tokenizations", func(t *testing.T) {
			var testCases []testCase
			for i, dataType := range [][]string{
				{"SomeClass"},
				{"SomeOtherClass", "YetAnotherClass"},
			} {
				testCases = append(testCases, testCase{
					propName:       fmt.Sprintf("RefProp_%d_empty", i),
					dataType:       dataType,
					tokenization:   "",
					expectedErrMsg: "",
					callReadOnly:   true,
				})

				for _, tokenization := range append(tokenizer.Tokenizations, "non_existing") {
					testCases = append(testCases, testCase{
						propName:       fmt.Sprintf("RefProp_%d_%s", i, tokenization),
						dataType:       dataType,
						tokenization:   tokenization,
						expectedErrMsg: "tokenization is not allowed for reference data type",
						callReadOnly:   true,
					})
				}
			}

			runTestCases(t, testCases)
		})

		t.Run("[deprecated string] string/stringArray and all tokenizations", func(t *testing.T) {
			var testCases []testCase
			for _, dataType := range []schema.DataType{
				schema.DataTypeString, schema.DataTypeStringArray,
			} {
				for _, tokenization := range []string{
					models.PropertyTokenizationWord, models.PropertyTokenizationField, "",
				} {
					testCases = append(testCases, testCase{
						propName:       propName(dataType, tokenization),
						dataType:       dataType.PropString(),
						tokenization:   tokenization,
						expectedErrMsg: "",
					})
				}

				for _, tokenization := range append(tokenizer.Tokenizations, "non_existing") {
					switch tokenization {
					case models.PropertyTokenizationWord, models.PropertyTokenizationField:
						continue
					default:
						testCases = append(testCases, testCase{
							propName:       propName(dataType, tokenization),
							dataType:       dataType.PropString(),
							tokenization:   tokenization,
							expectedErrMsg: fmt.Sprintf("tokenization '%s' is not allowed for data type '%s'", tokenization, dataType),
						})
					}
				}
			}

			runTestCases(t, testCases)
		})
	})

	t.Run("with invalid settings", func(t *testing.T) {
		handler, _ := newTestHandler(t, &fakeDB{})

		_, _, err := handler.AddClass(ctx, nil, &models.Class{
			Class:             "NewClass",
			VectorIndexType:   "invalid",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		})
		assert.EqualError(t, err, `unrecognized or unsupported vectorIndexType "invalid"`)

		// VectorConfig is invalid VectorIndexType
		_, _, err = handler.AddClass(ctx, nil, &models.Class{
			Class: "NewClass",
			VectorConfig: map[string]models.VectorConfig{
				"custom": {
					VectorIndexType:   "invalid",
					VectorIndexConfig: hnsw.UserConfig{},
					Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
				},
			},
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		})
		assert.EqualError(t, err, `target vector "custom": unrecognized or unsupported vectorIndexType "invalid"`)

		// VectorConfig is invalid Vectorizer
		_, _, err = handler.AddClass(ctx, nil, &models.Class{
			Class: "NewClass",
			VectorConfig: map[string]models.VectorConfig{
				"custom": {
					VectorIndexType:   "flat",
					VectorIndexConfig: hnsw.UserConfig{},
					Vectorizer:        map[string]interface{}{"invalid": nil},
				},
			},
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		})
		assert.EqualError(t, err, `target vector "custom": vectorizer: invalid vectorizer "invalid"`)
	})
}

func Test_AddClassWithLimits(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("with max collections limit", func(t *testing.T) {
		// Asserts the typed *usagelimits.LimitExceededError on miss; the
		// REST/gRPC layer maps it to HTTP 429 / RESOURCE_EXHAUSTED.
		tests := []struct {
			name          string
			existingCount int
			maxAllowed    int
			expectExceed  bool
		}{
			{name: "under the limit", existingCount: 5, maxAllowed: 10, expectExceed: false},
			{name: "at the limit", existingCount: 10, maxAllowed: 10, expectExceed: true},
			{name: "over the limit", existingCount: 11, maxAllowed: 10, expectExceed: true},
			{name: "no limit set", existingCount: 100, maxAllowed: -1, expectExceed: false},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

				// An unlimited cap skips the count, so the expectation is only
				// set where the cap is on.
				if tt.maxAllowed != config.DefaultMaximumAllowedCollectionsCount {
					fakeSchemaManager.On("CollectionsCount", "").Return(tt.existingCount)
				}

				// Set the max collections limit in config
				handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(tt.maxAllowed)

				class := &models.Class{
					Class:             "NewClass",
					Vectorizer:        "none",
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				}

				if !tt.expectExceed {
					fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
				}

				_, _, err := handler.AddClass(ctx, nil, class)
				if tt.expectExceed {
					require.NotNil(t, err)
					le, ok := usagelimits.AsLimitExceeded(err)
					require.True(t, ok, "expected *LimitExceededError, got %T: %v", err, err)
					assert.Equal(t, usagelimits.LimitCollections, le.Limit)
					assert.Equal(t, int64(tt.maxAllowed), le.Value)
					assert.NotEmpty(t, le.RenderedMessage)
				} else {
					require.Nil(t, err)
				}
				if tt.maxAllowed == config.DefaultMaximumAllowedCollectionsCount {
					fakeSchemaManager.AssertNotCalled(t, "CollectionsCount", "")
				}
				fakeSchemaManager.AssertExpectations(t)
			})
		}
	})

	t.Run("adding dynamic index", func(t *testing.T) {
		for _, tt := range []struct {
			name                 string
			asyncIndexingEnabled bool

			expectError string
		}{
			{
				name:                 "async indexing disabled",
				asyncIndexingEnabled: false,

				expectError: "the dynamic index can only be created when async indexing is enabled",
			},
			{
				name:                 "async indexing enabled",
				asyncIndexingEnabled: true,
			},
		} {
			t.Run(tt.name, func(t *testing.T) {
				handler, schemaManager := newTestHandler(t, &fakeDB{})
				handler.asyncIndexingEnabled = tt.asyncIndexingEnabled

				if tt.expectError == "" {
					schemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
					defer schemaManager.AssertExpectations(t)
				}

				assertError := func(err error) {
					if tt.expectError != "" {
						require.ErrorContains(t, err, tt.expectError)
					} else {
						require.NoError(t, err)
					}
				}

				_, _, err := handler.AddClass(ctx, nil, &models.Class{
					Class:             "NewClass",
					VectorIndexType:   "dynamic",
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				})
				assertError(err)

				_, _, err = handler.AddClass(ctx, nil, &models.Class{
					Class: "NewClass",
					VectorConfig: map[string]models.VectorConfig{
						"vec1": {
							VectorIndexType: "dynamic",
							Vectorizer:      map[string]any{"text2vec-contextionary": map[string]any{}},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				})
				assertError(err)
			})
		}
	})
}

func Test_AddClass_DefaultsAndMigration(t *testing.T) {
	t.Parallel()

	t.Run("set defaults and migrate string|stringArray datatype and tokenization", func(t *testing.T) {
		type testCase struct {
			propName     string
			dataType     schema.DataType
			tokenization string

			expectedDataType     schema.DataType
			expectedTokenization string
		}

		propName := func(dataType schema.DataType, tokenization string) string {
			return strings.ReplaceAll(fmt.Sprintf("%s_%s", dataType, tokenization), "[]", "Array")
		}

		ctx := context.Background()
		className := "MigrationClass"

		var testCases []testCase
		for _, dataType := range []schema.DataType{
			schema.DataTypeText, schema.DataTypeTextArray,
		} {
			for _, tokenization := range tokenizer.Tokenizations {
				testCases = append(testCases, testCase{
					propName:             propName(dataType, tokenization),
					dataType:             dataType,
					tokenization:         tokenization,
					expectedDataType:     dataType,
					expectedTokenization: tokenization,
				})
			}
			tokenization := ""
			testCases = append(testCases, testCase{
				propName:             propName(dataType, tokenization),
				dataType:             dataType,
				tokenization:         tokenization,
				expectedDataType:     dataType,
				expectedTokenization: models.PropertyTokenizationWord,
			})
		}
		for _, dataType := range []schema.DataType{
			schema.DataTypeString, schema.DataTypeStringArray,
		} {
			for _, tokenization := range []string{
				models.PropertyTokenizationWord, models.PropertyTokenizationField, "",
			} {
				var expectedDataType schema.DataType
				switch dataType {
				case schema.DataTypeStringArray:
					expectedDataType = schema.DataTypeTextArray
				default:
					expectedDataType = schema.DataTypeText
				}

				var expectedTokenization string
				switch tokenization {
				case models.PropertyTokenizationField:
					expectedTokenization = models.PropertyTokenizationField
				default:
					expectedTokenization = models.PropertyTokenizationWhitespace
				}

				testCases = append(testCases, testCase{
					propName:             propName(dataType, tokenization),
					dataType:             dataType,
					tokenization:         tokenization,
					expectedDataType:     expectedDataType,
					expectedTokenization: expectedTokenization,
				})
			}
		}

		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
		var properties []*models.Property
		for _, tc := range testCases {
			properties = append(properties, &models.Property{
				Name:         "created_" + tc.propName,
				DataType:     tc.dataType.PropString(),
				Tokenization: tc.tokenization,
			})
		}

		class := models.Class{
			Class:             className,
			Properties:        properties,
			Vectorizer:        "none",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		t.Run("create class with all properties", func(t *testing.T) {
			fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
			handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)
			_, _, err := handler.AddClass(ctx, nil, &class)
			require.Nil(t, err)
		})

		t.Run("add properties to existing class", func(t *testing.T) {
			fakeSchemaManager.On("ReadOnlyClass", class.Class).Return(&class)
			for _, tc := range testCases {
				fakeSchemaManager.On("AddProperty", mock.Anything, mock.Anything).Return(nil)
				t.Run("added_"+tc.propName, func(t *testing.T) {
					_, _, err := handler.AddClassProperty(ctx, nil, class.Class, false, &models.Property{
						Name:         "added_" + tc.propName,
						DataType:     tc.dataType.PropString(),
						Tokenization: tc.tokenization,
					})

					require.Nil(t, err)
				})
			}
		})
	})

	t.Run("set defaults and migrate IndexInverted to IndexFilterable + IndexSearchable", func(t *testing.T) {
		vFalse := false
		vTrue := true
		allBoolPtrs := []*bool{nil, &vFalse, &vTrue}

		type testCase struct {
			propName        string
			dataType        schema.DataType
			indexInverted   *bool
			indexFilterable *bool
			indexSearchable *bool

			expectedInverted   *bool
			expectedFilterable *bool
			expectedSearchable *bool
		}

		boolPtrToStr := func(ptr *bool) string {
			if ptr == nil {
				return "nil"
			}
			return fmt.Sprintf("%v", *ptr)
		}
		propName := func(dt schema.DataType, inverted, filterable, searchable *bool) string {
			return fmt.Sprintf("%s_inverted_%s_filterable_%s_searchable_%s",
				dt.String(), boolPtrToStr(inverted), boolPtrToStr(filterable), boolPtrToStr(searchable))
		}

		ctx := context.Background()
		className := "MigrationClass"

		var testCases []testCase

		for _, dataType := range []schema.DataType{schema.DataTypeText, schema.DataTypeInt} {
			for _, inverted := range allBoolPtrs {
				for _, filterable := range allBoolPtrs {
					for _, searchable := range allBoolPtrs {
						if inverted != nil {
							if filterable != nil || searchable != nil {
								// invalid combination, indexInverted can not be set
								// together with indexFilterable or indexSearchable
								continue
							}
						}

						if searchable != nil && *searchable {
							if dataType != schema.DataTypeText {
								// invalid combination, indexSearchable can not be enabled
								// for non text/text[] data type
								continue
							}
						}

						switch dataType {
						case schema.DataTypeText:
							if inverted != nil {
								testCases = append(testCases, testCase{
									propName:           propName(dataType, inverted, filterable, searchable),
									dataType:           dataType,
									indexInverted:      inverted,
									indexFilterable:    filterable,
									indexSearchable:    searchable,
									expectedInverted:   nil,
									expectedFilterable: inverted,
									expectedSearchable: inverted,
								})
							} else {
								expectedFilterable := filterable
								if filterable == nil {
									expectedFilterable = &vTrue
								}
								expectedSearchable := searchable
								if searchable == nil {
									expectedSearchable = &vTrue
								}
								testCases = append(testCases, testCase{
									propName:           propName(dataType, inverted, filterable, searchable),
									dataType:           dataType,
									indexInverted:      inverted,
									indexFilterable:    filterable,
									indexSearchable:    searchable,
									expectedInverted:   nil,
									expectedFilterable: expectedFilterable,
									expectedSearchable: expectedSearchable,
								})
							}
						default:
							if inverted != nil {
								testCases = append(testCases, testCase{
									propName:           propName(dataType, inverted, filterable, searchable),
									dataType:           dataType,
									indexInverted:      inverted,
									indexFilterable:    filterable,
									indexSearchable:    searchable,
									expectedInverted:   nil,
									expectedFilterable: inverted,
									expectedSearchable: &vFalse,
								})
							} else {
								expectedFilterable := filterable
								if filterable == nil {
									expectedFilterable = &vTrue
								}
								expectedSearchable := searchable
								if searchable == nil {
									expectedSearchable = &vFalse
								}
								testCases = append(testCases, testCase{
									propName:           propName(dataType, inverted, filterable, searchable),
									dataType:           dataType,
									indexInverted:      inverted,
									indexFilterable:    filterable,
									indexSearchable:    searchable,
									expectedInverted:   nil,
									expectedFilterable: expectedFilterable,
									expectedSearchable: expectedSearchable,
								})
							}
						}
					}
				}
			}
		}

		var properties []*models.Property
		for _, tc := range testCases {
			properties = append(properties, &models.Property{
				Name:            "created_" + tc.propName,
				DataType:        tc.dataType.PropString(),
				IndexInverted:   tc.indexInverted,
				IndexFilterable: tc.indexFilterable,
				IndexSearchable: tc.indexSearchable,
			})
		}

		class := models.Class{
			Class:             className,
			Properties:        properties,
			Vectorizer:        "none",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}
		t.Run("create class with all properties", func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
			_, _, err := handler.AddClass(ctx, nil, &class)
			require.Nil(t, err)
			fakeSchemaManager.AssertExpectations(t)
		})

		t.Run("add properties to existing class", func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			fakeSchemaManager.On("ReadOnlyClass", class.Class).Return(&class)
			for _, tc := range testCases {
				t.Run("added_"+tc.propName, func(t *testing.T) {
					prop := &models.Property{
						Name:            "added_" + tc.propName,
						DataType:        tc.dataType.PropString(),
						IndexInverted:   tc.indexInverted,
						IndexFilterable: tc.indexFilterable,
						IndexSearchable: tc.indexSearchable,
					}
					fakeSchemaManager.On("AddProperty", className, []*models.Property{prop}).Return(nil)
					_, _, err := handler.AddClassProperty(ctx, nil, class.Class, false, prop)

					require.Nil(t, err)
				})
			}
			fakeSchemaManager.AssertExpectations(t)
		})
	})
}

func Test_AddClass_ObjectTTLConfig(t *testing.T) {
	vFalse := false
	vTrue := true

	createCollection := func() *models.Class {
		return &models.Class{
			Class: "CollectionWithTTL",
			ObjectTTLConfig: &models.ObjectTTLConfig{
				Enabled:    true,
				DeleteOn:   filters.InternalPropCreationTimeUnix,
				DefaultTTL: 3600,
			},
			InvertedIndexConfig: &models.InvertedIndexConfig{
				IndexTimestamps: true,
			},
			Properties: []*models.Property{
				{
					Name:     "customPropertyDate",
					DataType: schema.DataTypeDate.PropString(),
				},
				{
					Name:              "customPropertyDateRangeable",
					DataType:          schema.DataTypeDate.PropString(),
					IndexFilterable:   &vFalse,
					IndexRangeFilters: &vTrue,
				},
				{
					Name:            "customPropertyDateNoIndex",
					DataType:        schema.DataTypeDate.PropString(),
					IndexFilterable: &vFalse,
				},
				{
					Name:     "customPropertyInt",
					DataType: schema.DataTypeInt.PropString(),
				},
			},
			Vectorizer:        "none",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}
	}

	t.Run("valid config", func(t *testing.T) {
		testCases := []struct {
			name        string
			reconfigure func(c *models.Class)
		}{
			{
				name:        "deleteOn creation time",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = filters.InternalPropCreationTimeUnix },
			},
			{
				name:        "deleteOn update time",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = filters.InternalPropLastUpdateTimeUnix },
			},
			{
				name:        "deleteOn custom property (implicit filterable)",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = "customPropertyDate" },
			},
			{
				name:        "deleteOn custom property (explicit rangeable)",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = "customPropertyDateRangeable" },
			},
			{
				name:        "no ttl config",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig = nil },
			},
			{
				name:        "ttl disabled",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.Enabled = false },
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				collection := createCollection()
				tc.reconfigure(collection)
				handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
				handler.config.ObjectsTTLDeleteSchedule = runtime.NewDynamicValue("@every 1h")
				fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)

				_, _, err := handler.AddClass(context.Background(), nil, collection)

				assert.NoError(t, err)
				fakeSchemaManager.AssertExpectations(t)
			})
		}
	})

	t.Run("invalid config returns error", func(t *testing.T) {
		testCases := []struct {
			name        string
			reconfigure func(c *models.Class)
		}{
			{
				name:        "non existing property",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = "customPropertyNotExistent" },
			},
			{
				name:        "property without index",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = "customPropertyDateNoIndex" },
			},
			{
				name:        "property invalid datatype",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = "customPropertyInt" },
			},
			{
				name:        "ttl too small",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DefaultTTL = 42 },
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				collection := createCollection()
				tc.reconfigure(collection)
				handler, _ := newTestHandler(t, &fakeDB{})

				_, _, err := handler.AddClass(context.Background(), nil, collection)

				assert.ErrorContains(t, err, "ObjectTTLConfig")
			})
		}
	})
}

func Test_Defaults_NestedProperties(t *testing.T) {
	t.Parallel()

	for _, pdt := range schema.PrimitiveDataTypes {
		t.Run(pdt.String(), func(t *testing.T) {
			nestedProperties := []*models.NestedProperty{
				{
					Name:     "nested_" + pdt.String(),
					DataType: pdt.PropString(),
				},
			}

			for _, ndt := range schema.NestedDataTypes {
				t.Run(ndt.String(), func(t *testing.T) {
					propPrimitives := &models.Property{
						Name:             "objectProp",
						DataType:         ndt.PropString(),
						NestedProperties: nestedProperties,
					}
					propLvl2Primitives := &models.Property{
						Name:     "objectPropLvl2",
						DataType: ndt.PropString(),
						NestedProperties: []*models.NestedProperty{
							{
								Name:             "nested_object",
								DataType:         ndt.PropString(),
								NestedProperties: nestedProperties,
							},
						},
					}

					setPropertyDefaults(propPrimitives)
					setPropertyDefaults(propLvl2Primitives)

					t.Run("primitive data types", func(t *testing.T) {
						for _, np := range []*models.NestedProperty{
							propPrimitives.NestedProperties[0],
							propLvl2Primitives.NestedProperties[0].NestedProperties[0],
						} {
							switch pdt {
							case schema.DataTypeText, schema.DataTypeTextArray:
								require.NotNil(t, np.IndexFilterable)
								assert.True(t, *np.IndexFilterable)
								require.NotNil(t, np.IndexSearchable)
								assert.True(t, *np.IndexSearchable)
								assert.Equal(t, models.PropertyTokenizationWord, np.Tokenization)
							case schema.DataTypeBlob, schema.DataTypeBlobHash:
								require.NotNil(t, np.IndexFilterable)
								assert.False(t, *np.IndexFilterable)
								require.NotNil(t, np.IndexSearchable)
								assert.False(t, *np.IndexSearchable)
								assert.Equal(t, "", np.Tokenization)
							default:
								require.NotNil(t, np.IndexFilterable)
								assert.True(t, *np.IndexFilterable)
								require.NotNil(t, np.IndexSearchable)
								assert.False(t, *np.IndexSearchable)
								assert.Equal(t, "", np.Tokenization)
							}
						}
					})

					t.Run("nested data types", func(t *testing.T) {
						for _, indexFilterable := range []*bool{
							propPrimitives.IndexFilterable,
							propLvl2Primitives.IndexFilterable,
							propLvl2Primitives.NestedProperties[0].IndexFilterable,
						} {
							require.NotNil(t, indexFilterable)
							assert.True(t, *indexFilterable)
						}
						for _, indexSearchable := range []*bool{
							propPrimitives.IndexSearchable,
							propLvl2Primitives.IndexSearchable,
							propLvl2Primitives.NestedProperties[0].IndexSearchable,
						} {
							require.NotNil(t, indexSearchable)
							assert.False(t, *indexSearchable)
						}
						for _, tokenization := range []string{
							propPrimitives.Tokenization,
							propLvl2Primitives.Tokenization,
							propLvl2Primitives.NestedProperties[0].Tokenization,
						} {
							assert.Equal(t, "", tokenization)
						}
					})
				})
			}
		})
	}
}

func Test_Validation_ClassNames(t *testing.T) {
	t.Parallel()

	type testCase struct {
		input    string
		valid    bool
		storedAs string
		name     string
	}

	// all inputs represent class names (!)
	tests := []testCase{
		// valid names
		{
			name:     "Single uppercase word",
			input:    "Car",
			valid:    true,
			storedAs: "Car",
		},
		{
			name:     "Single lowercase word, stored as uppercase",
			input:    "car",
			valid:    true,
			storedAs: "Car",
		},
		{
			name:  "empty class",
			input: "",
			valid: false,
		},
	}

	t.Run("adding a class", func(t *testing.T) {
		t.Run("different class names without keywords or properties", func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name+" as thing class", func(t *testing.T) {
					handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
					class := &models.Class{
						Vectorizer:        "none",
						Class:             test.input,
						ReplicationConfig: &models.ReplicationConfig{Factor: 1},
					}

					if test.valid {
						fakeSchemaManager.On("AddClass", class, mock.Anything).Return(nil)
					}
					_, _, err := handler.AddClass(context.Background(), nil, class)
					t.Log(err)
					assert.Equal(t, test.valid, err == nil)
					fakeSchemaManager.AssertExpectations(t)
				})
			}
		})

		t.Run("different class names with valid keywords", func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name+" as thing class", func(t *testing.T) {
					handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
					class := &models.Class{
						Vectorizer:        "none",
						Class:             test.input,
						ReplicationConfig: &models.ReplicationConfig{Factor: 1},
					}

					if test.valid {
						fakeSchemaManager.On("AddClass", class, mock.Anything).Return(nil)
					}
					_, _, err := handler.AddClass(context.Background(), nil, class)
					t.Log(err)
					assert.Equal(t, test.valid, err == nil)
					fakeSchemaManager.AssertExpectations(t)
				})
			}
		})
	})
}

func Test_Validation_PropertyNames(t *testing.T) {
	t.Parallel()
	type testCase struct {
		input    string
		valid    bool
		storedAs string
		name     string
	}

	// for all test cases keep in mind that the word "carrot" is not present in
	// the fake c11y, but every other word is
	//
	// all inputs represent property names (!)
	tests := []testCase{
		// valid names
		{
			name:     "Single uppercase word, stored as lowercase",
			input:    "Brand",
			valid:    true,
			storedAs: "brand",
		},
		{
			name:     "Single lowercase word",
			input:    "brand",
			valid:    true,
			storedAs: "brand",
		},
		{
			name:     "Property with underscores",
			input:    "property_name",
			valid:    true,
			storedAs: "property_name",
		},
		{
			name:     "Property with underscores and numbers",
			input:    "property_name_2",
			valid:    true,
			storedAs: "property_name_2",
		},
		{
			name:     "Property starting with underscores",
			input:    "_property_name",
			valid:    true,
			storedAs: "_property_name",
		},
		{
			name:  "empty prop name",
			input: "",
			valid: false,
		},
		{
			name:  "reserved prop name: id",
			input: "id",
			valid: false,
		},
		{
			name:  "reserved prop name: _id",
			input: "_id",
			valid: false,
		},
		{
			name:  "reserved prop name: _additional",
			input: "_additional",
			valid: false,
		},
	}

	ctx := context.Background()

	t.Run("when adding a new class", func(t *testing.T) {
		t.Run("different property names without keywords for the prop", func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name+" as thing class", func(t *testing.T) {
					handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
					class := &models.Class{
						Vectorizer: "none",
						Class:      "ValidName",
						Properties: []*models.Property{{
							DataType: schema.DataTypeText.PropString(),
							Name:     test.input,
						}},
						ReplicationConfig: &models.ReplicationConfig{Factor: 1},
					}

					if test.valid {
						fakeSchemaManager.On("AddClass", class, mock.Anything).Return(nil)
					}
					handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)
					_, _, err := handler.AddClass(context.Background(), nil, class)
					assert.Equal(t, test.valid, err == nil)
					fakeSchemaManager.AssertExpectations(t)
				})
			}
		})

		t.Run("different property names  with valid keywords for the prop", func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name+" as thing class", func(t *testing.T) {
					handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
					class := &models.Class{
						Vectorizer: "none",
						Class:      "ValidName",
						Properties: []*models.Property{{
							DataType: schema.DataTypeText.PropString(),
							Name:     test.input,
						}},
						ReplicationConfig: &models.ReplicationConfig{Factor: 1},
					}

					if test.valid {
						fakeSchemaManager.On("AddClass", class, mock.Anything).Return(nil)
					}
					_, _, err := handler.AddClass(context.Background(), nil, class)
					t.Log(err)
					assert.Equal(t, test.valid, err == nil)
					fakeSchemaManager.AssertExpectations(t)
				})
			}
		})
	})

	t.Run("when updating an existing class with a new property", func(t *testing.T) {
		t.Run("different property names without keywords for the prop", func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name+" as thing class", func(t *testing.T) {
					handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
					class := &models.Class{
						Vectorizer: "none",
						Class:      "ValidName",
						Properties: []*models.Property{
							{
								Name:     "dummyPropSoWeDontRunIntoAllNoindexedError",
								DataType: schema.DataTypeText.PropString(),
							},
						},
						ReplicationConfig: &models.ReplicationConfig{Factor: 1},
					}

					fakeSchemaManager.On("AddClass", class, mock.Anything).Return(nil)
					fakeSchemaManager.On("ReadOnlyClass", class.Class).Return(class)
					_, _, err := handler.AddClass(context.Background(), nil, class)
					require.Nil(t, err)

					property := &models.Property{
						DataType: schema.DataTypeText.PropString(),
						Name:     test.input,
					}
					if test.valid {
						fakeSchemaManager.On("AddProperty", class.Class, []*models.Property{property}).Return(nil)
					}
					_, _, err = handler.AddClassProperty(context.Background(), nil, class.Class, false, property)
					t.Log(err)
					require.Equal(t, test.valid, err == nil)
					fakeSchemaManager.AssertExpectations(t)
				})
			}
		})

		t.Run("different property names  with valid keywords for the prop", func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name+" as thing class", func(t *testing.T) {
					handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
					class := &models.Class{
						Vectorizer: "none",
						Class:      "ValidName",
						Properties: []*models.Property{{
							DataType: schema.DataTypeText.PropString(),
							Name:     test.input,
						}},
						ReplicationConfig: &models.ReplicationConfig{Factor: 1},
					}

					if test.valid {
						fakeSchemaManager.On("AddClass", class, mock.Anything).Return(nil)
					}
					_, _, err := handler.AddClass(ctx, nil, class)
					t.Log(err)
					assert.Equal(t, test.valid, err == nil)
					fakeSchemaManager.AssertExpectations(t)
				})
			}
		})
	})
}

// As of now, most class settings are immutable, but we need to allow some
// specific updates, such as the vector index config
func Test_UpdateClass(t *testing.T) {
	t.Run("class not found", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
		fakeSchemaManager.On("ReadOnlyClass", "WrongClass", mock.Anything).Return(nil)

		err := handler.UpdateClass(context.Background(), nil, "WrongClass", &models.Class{ReplicationConfig: &models.ReplicationConfig{Factor: 1}})
		require.ErrorIs(t, err, ErrNotFound)
		fakeSchemaManager.AssertExpectations(t)
	})

	t.Run("class name in body differs from path", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
		initial := &models.Class{Class: "Original", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}}
		fakeSchemaManager.On("ReadOnlyClass", "Original", mock.Anything).Return(initial).Once()
		fakeSchemaManager.On("ReadOnlyClass", "Original", mock.Anything).Return(nil)
		fakeSchemaManager.On("ReadOnlyClassesFromLeader", mock.Anything).Return(nil, nil).Maybe()
		fakeSchemaManager.On("ReplaceClass", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

		updated := &models.Class{Class: "Other", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}}
		err := handler.UpdateClass(context.Background(), nil, "Original", updated)
		require.EqualError(t, err, `class name is immutable: attempted change from "Original" to "Other"`)
		fakeSchemaManager.AssertNotCalled(t, "ReplaceClass", mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("immutable vectorizer properties", func(t *testing.T) {
		deepCopy := func(t *testing.T, vc *models.Class) *models.Class {
			t.Helper()

			b, err := json.Marshal(vc)
			require.NoError(t, err, "deep copy %+v", vc)

			var dest models.Class
			err = json.Unmarshal(b, &dest)
			require.NoError(t, err, "deep copy %s", string(b))

			return &dest
		}

		for _, tt := range []struct {
			indexType                string
			initial, updated         any
			skipDefaultQuantization  func(cfg any) bool
			trackDefaultQuantization func(cfg any) bool
		}{
			{
				indexType: "hnsw",
				initial: hnsw.UserConfig{
					SkipDefaultQuantization:  true,
					TrackDefaultQuantization: true,
				},
				updated: *new(hnsw.UserConfig),
				skipDefaultQuantization: func(cfg any) bool {
					return cfg.(hnsw.UserConfig).SkipDefaultQuantization
				},
				trackDefaultQuantization: func(cfg any) bool {
					return cfg.(hnsw.UserConfig).TrackDefaultQuantization
				},
			},
			{
				indexType: "flat",
				initial: flat.UserConfig{
					SkipDefaultQuantization:  true,
					TrackDefaultQuantization: true,
				},
				updated: *new(flat.UserConfig),
				skipDefaultQuantization: func(cfg any) bool {
					return cfg.(flat.UserConfig).SkipDefaultQuantization
				},
				trackDefaultQuantization: func(cfg any) bool {
					return cfg.(flat.UserConfig).TrackDefaultQuantization
				},
			},
			{
				indexType: "dynamic hnsw",
				initial: dynamic.UserConfig{
					HnswUC: hnsw.UserConfig{
						SkipDefaultQuantization:  true,
						TrackDefaultQuantization: true,
					},
				},
				updated: *new(dynamic.UserConfig),
				skipDefaultQuantization: func(cfg any) bool {
					return cfg.(dynamic.UserConfig).HnswUC.SkipDefaultQuantization
				},
				trackDefaultQuantization: func(cfg any) bool {
					return cfg.(dynamic.UserConfig).HnswUC.TrackDefaultQuantization
				},
			},
			{
				indexType: "dynamic flat",
				initial: dynamic.UserConfig{
					FlatUC: flat.UserConfig{
						SkipDefaultQuantization:  true,
						TrackDefaultQuantization: true,
					},
				},
				updated: *new(dynamic.UserConfig),
				skipDefaultQuantization: func(cfg any) bool {
					return cfg.(dynamic.UserConfig).FlatUC.SkipDefaultQuantization
				},
				trackDefaultQuantization: func(cfg any) bool {
					return cfg.(dynamic.UserConfig).FlatUC.TrackDefaultQuantization
				},
			},
		} {
			t.Run(tt.indexType, func(t *testing.T) {
				initial := &models.Class{
					Class: "Immutable",
					ReplicationConfig: &models.ReplicationConfig{
						Factor: 1,
					},
					VectorConfig: map[string]models.VectorConfig{
						"example": {
							VectorIndexType:   tt.indexType,
							VectorIndexConfig: tt.initial,
							Vectorizer: map[string]any{
								"none": map[string]any{},
							},
						},
					},
				}

				updated := deepCopy(t, initial)
				updated.VectorConfig["example"] = models.VectorConfig{
					VectorIndexType:   tt.indexType,
					VectorIndexConfig: tt.updated,
					Vectorizer: map[string]any{
						"none": map[string]any{},
					},
				}

				err := validateImmutableFields(initial, updated, nil, nil)
				require.NoError(t, err, "validate immutable fields")

				assert.Equal(t,
					tt.skipDefaultQuantization(updated.VectorConfig["example"].VectorIndexConfig),
					tt.skipDefaultQuantization(initial.VectorConfig["example"].VectorIndexConfig),
					"skipDefaultQuantization")

				assert.Equal(t,
					tt.trackDefaultQuantization(updated.VectorConfig["example"].VectorIndexConfig),
					tt.trackDefaultQuantization(initial.VectorConfig["example"].VectorIndexConfig),
					"trackDefaultQuantization")
			})
		}
	})

	t.Run("changing the vector index type of a named vector is rejected", func(t *testing.T) {
		configs := map[string]any{
			"hnsw":    hnsw.NewDefaultUserConfig(),
			"flat":    flat.NewDefaultUserConfig(),
			"dynamic": dynamic.NewDefaultUserConfig(),
			"hfresh":  hfresh.NewDefaultUserConfig(),
		}
		for _, tt := range []struct{ from, to string }{
			{from: "hnsw", to: "flat"},
			{from: "hnsw", to: "dynamic"},
			{from: "flat", to: "hnsw"},
			{from: "flat", to: "dynamic"},
			{from: "dynamic", to: "hnsw"},
			{from: "dynamic", to: "flat"},
			{from: "hfresh", to: "hnsw"},
			{from: "hfresh", to: "flat"},
			{from: "hfresh", to: "dynamic"},
		} {
			t.Run(tt.from+" to "+tt.to, func(t *testing.T) {
				vectorConfig := func(indexType string) map[string]models.VectorConfig {
					return map[string]models.VectorConfig{"example": {
						VectorIndexType:   indexType,
						VectorIndexConfig: configs[indexType],
						Vectorizer:        map[string]any{"none": map[string]any{}},
					}}
				}
				initial := &models.Class{Class: "Immutable", VectorConfig: vectorConfig(tt.from)}
				updated := &models.Class{Class: "Immutable", VectorConfig: vectorConfig(tt.to)}

				var err error
				require.NotPanics(t, func() { err = validateImmutableFields(initial, updated, nil, nil) })
				require.Error(t, err, "validation should fail")
			})
		}
	})

	t.Run("fields validation", func(t *testing.T) {
		tests := []struct {
			name          string
			initial       *models.Class
			update        *models.Class
			expectedError error
		}{
			{
				name:    "ChangeName",
				initial: &models.Class{Class: "InitialName", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				update:  &models.Class{Class: "UpdatedName", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				expectedError: fmt.Errorf(
					"class name is immutable: " +
						"attempted change from \"InitialName\" to \"UpdatedName\""),
			},
			{
				name:    "ModifyVectorizer",
				initial: &models.Class{Class: "InitialName", Vectorizer: "model1", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				update:  &models.Class{Class: "InitialName", Vectorizer: "model2", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				expectedError: fmt.Errorf(
					"vectorizer is immutable: " +
						"attempted change from \"model1\" to \"model2\""),
			},
			{
				name:    "ModifyVectorIndexType",
				initial: &models.Class{Class: "InitialName", VectorIndexType: "hnsw", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				update:  &models.Class{Class: "InitialName", VectorIndexType: "flat", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				expectedError: fmt.Errorf(
					"vector index type is immutable: " +
						"attempted change from \"hnsw\" to \"flat\""),
			},
			{
				name:          "UnsupportedVectorIndex",
				initial:       &models.Class{Class: "InitialName", VectorIndexType: "hnsw", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				update:        &models.Class{Class: "InitialName", VectorIndexType: "lsh", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				expectedError: fmt.Errorf("unsupported vector"),
			},
			{
				name:    "add property to an empty class",
				initial: &models.Class{Class: "InitialName", Vectorizer: "none", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name: "newProp",
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: errPropertiesUpdatedInClassUpdate,
			},
			{
				name: "updating second property",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "prop1",
							DataType: schema.DataTypeText.PropString(),
						},
						{
							Name:     "prop2",
							DataType: schema.DataTypeText.PropString(),
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "prop1",
							DataType: schema.DataTypeText.PropString(),
						},
						{
							Name:     "prop2",
							DataType: schema.DataTypeInt.PropString(),
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: errPropertiesUpdatedInClassUpdate,
			},
			{
				name: "properties order should not matter",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "prop1",
							DataType: schema.DataTypeText.PropString(),
						},
						{
							Name:     "prop2",
							DataType: schema.DataTypeInt.PropString(),
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "prop2",
							DataType: schema.DataTypeInt.PropString(),
						},
						{
							Name:     "prop1",
							DataType: schema.DataTypeText.PropString(),
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: nil,
			},
			{
				name: "leaving properties unchanged",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "aProp",
							DataType: schema.DataTypeText.PropString(),
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "aProp",
							DataType: schema.DataTypeText.PropString(),
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: nil,
			},
			{
				name: "attempting to rename a property",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "aProp",
							DataType: schema.DataTypeText.PropString(),
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "changedProp",
							DataType: schema.DataTypeText.PropString(),
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf(
					"property fields other than description cannot be updated through updating the class. Use the add " +
						"property feature (e.g. \"POST /v1/schema/{className}/properties\") " +
						"to add additional properties"),
			},
			{
				name: "attempting to update the inverted index cleanup interval",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						CleanupIntervalSeconds: 17,
						UsingBlockMaxWAND:      config.DefaultUsingBlockMaxWAND,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						CleanupIntervalSeconds: 18,
						Bm25: &models.BM25Config{
							K1: config.DefaultBM25k1,
							B:  config.DefaultBM25b,
						},
						UsingBlockMaxWAND: config.DefaultUsingBlockMaxWAND,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
			},
			{
				name: "attempting to update the inverted index BM25 config",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						CleanupIntervalSeconds: 18,
						Bm25: &models.BM25Config{
							K1: 1.012,
							B:  0.125,
						},
						UsingBlockMaxWAND: config.DefaultUsingBlockMaxWAND,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						CleanupIntervalSeconds: 18,
						Bm25: &models.BM25Config{
							K1: 1.012,
							B:  0.125,
						},
						UsingBlockMaxWAND: config.DefaultUsingBlockMaxWAND,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
			},
			{
				name: "attempting to update the inverted index Stopwords config",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						CleanupIntervalSeconds: 18,
						Stopwords: &models.StopwordConfig{
							Preset: "en",
						},
						UsingBlockMaxWAND: config.DefaultUsingBlockMaxWAND,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						CleanupIntervalSeconds: 18,
						Stopwords: &models.StopwordConfig{
							Preset:    "none",
							Additions: []string{"banana", "passionfruit", "kiwi"},
							Removals:  []string{"a", "the"},
						},
						UsingBlockMaxWAND: config.DefaultUsingBlockMaxWAND,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
			},

			{
				name: "attempting to update the inverted IndexTimestamps true->false",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexTimestamps: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexTimestamps: false,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("\"indexTimestamp\" setting is immutable. Value changed from \"true\" to \"false\""),
			},
			{
				name: "attempting to update the inverted IndexTimestamps false->true",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexTimestamps: false,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexTimestamps: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("\"indexTimestamp\" setting is immutable. Value changed from \"false\" to \"true\""),
			},
			{
				name: "attempting to update the inverted IndexNullState true->false",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexNullState: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexNullState: false,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("\"indexNullState\" setting is immutable. Value changed from \"true\" to \"false\""),
			},
			{
				name: "attempting to update the inverted IndexNullState false->true",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexNullState: false,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexNullState: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("\"indexNullState\" setting is immutable. Value changed from \"false\" to \"true\""),
			},
			{
				name: "attempting to update the inverted IndexPropertyLength true->false",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexPropertyLength: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexPropertyLength: false,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("\"indexPropertyLength\" setting is immutable. Value changed from \"true\" to \"false\""),
			},
			{
				name: "attempting to update the inverted IndexPropertyLength false->true",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexPropertyLength: false,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					InvertedIndexConfig: &models.InvertedIndexConfig{
						IndexPropertyLength: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("\"indexPropertyLength\" setting is immutable. Value changed from \"false\" to \"true\""),
			},

			{
				name: "attempting to update module config",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					ModuleConfig: map[string]interface{}{
						"my-module1": map[string]interface{}{
							"my-setting": "some-value",
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					ModuleConfig: map[string]interface{}{
						"my-module1": map[string]interface{}{
							"my-setting": "updated-value",
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("can only update generative and reranker module configs"),
			},
			{
				name: "adding new module configuration",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					ModuleConfig: map[string]interface{}{
						"my-module1": map[string]interface{}{
							"my-setting": "some-value",
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					ModuleConfig: map[string]interface{}{
						"my-module1": map[string]interface{}{
							"my-setting": "some-value",
						},
						"my-module2": map[string]interface{}{
							"my-setting": "some-value",
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: nil,
			},
			{
				name: "adding new module configuration for a property",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "text",
							DataType: schema.DataTypeText.PropString(),
							ModuleConfig: map[string]interface{}{
								"my-module1": map[string]interface{}{
									"my-setting": "some-value",
								},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "text",
							DataType: schema.DataTypeText.PropString(),
							ModuleConfig: map[string]interface{}{
								"my-module1": map[string]interface{}{
									"my-setting": "some-value",
								},
								"my-module2": map[string]interface{}{
									"my-setting": "some-value",
								},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: nil,
			},
			{
				name: "updating existing module configuration for a property",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "text",
							DataType: schema.DataTypeText.PropString(),
							ModuleConfig: map[string]interface{}{
								"my-module1": map[string]interface{}{
									"my-setting": "some-value",
								},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "text",
							DataType: schema.DataTypeText.PropString(),
							ModuleConfig: map[string]interface{}{
								"my-module1": map[string]interface{}{
									"my-setting": "new-value",
								},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: errors.New(`module "my-module1" configuration cannot be updated`),
			},
			{
				name: "removing existing module configuration for a property",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "text",
							DataType: schema.DataTypeText.PropString(),
							ModuleConfig: map[string]interface{}{
								"my-module1": map[string]interface{}{
									"my-setting": "some-value",
								},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					Properties: []*models.Property{
						{
							Name:     "text",
							DataType: schema.DataTypeText.PropString(),
							ModuleConfig: map[string]interface{}{
								"my-module2": map[string]interface{}{
									"my-setting": "new-value",
								},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: errors.New(`module "my-module1" configuration was removed`),
			},
			{
				name: "updating vector index config",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					VectorIndexConfig: map[string]interface{}{
						"some-setting": "old-value",
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					VectorIndexConfig: map[string]interface{}{
						"some-setting": "new-value",
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: nil,
			},
			{
				name: "try to turn MT on when it was previously off",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					MultiTenancyConfig: &models.MultiTenancyConfig{
						Enabled: false,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					MultiTenancyConfig: &models.MultiTenancyConfig{
						Enabled: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("enabling multi-tenancy for an existing class is not supported"),
			},
			{
				name: "try to turn MT off when it was previously on",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					MultiTenancyConfig: &models.MultiTenancyConfig{
						Enabled: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					MultiTenancyConfig: &models.MultiTenancyConfig{
						Enabled: false,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("disabling multi-tenancy for an existing class is not supported"),
			},
			{
				name: "change auto tenant creation after creating the class",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					MultiTenancyConfig: &models.MultiTenancyConfig{
						Enabled: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					MultiTenancyConfig: &models.MultiTenancyConfig{
						Enabled:            true,
						AutoTenantCreation: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: nil,
			},
			{
				name: "change auto tenant activation after creating the class",
				initial: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					MultiTenancyConfig: &models.MultiTenancyConfig{
						Enabled: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:      "InitialName",
					Vectorizer: "none",
					MultiTenancyConfig: &models.MultiTenancyConfig{
						Enabled:              true,
						AutoTenantActivation: true,
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: nil,
			},
			{
				name: "adding named vector on a class with legacy index",
				initial: &models.Class{
					Class:             "InitialName",
					Vectorizer:        "text2vec-contextionary",
					VectorIndexType:   hnswT,
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:           "InitialName",
					Vectorizer:      "text2vec-contextionary",
					VectorIndexType: hnswT,
					VectorConfig: map[string]models.VectorConfig{
						"vec1": {
							VectorIndexType: hnswT,
							Vectorizer: map[string]interface{}{
								"text2vec-contextionary": map[string]interface{}{},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: nil,
			},
			{
				name: "adding new vector to a class with named vectors",
				initial: &models.Class{
					Class: "InitialName",
					VectorConfig: map[string]models.VectorConfig{
						"initial": {
							VectorIndexType: hnswT,
							Vectorizer: map[string]interface{}{
								"text2vec-contextionary": map[string]interface{}{},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class: "InitialName",
					VectorConfig: map[string]models.VectorConfig{
						"initial": {
							VectorIndexType: hnswT,
							Vectorizer: map[string]interface{}{
								"text2vec-contextionary": map[string]interface{}{},
							},
						},
						"new": {
							VectorIndexType: hnswT,
							Vectorizer: map[string]interface{}{
								"text2vec-contextionary": map[string]interface{}{},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
			},
			{
				name: "adding legacy vector to a class with named vectors",
				initial: &models.Class{
					Class: "InitialName",
					VectorConfig: map[string]models.VectorConfig{
						"initial": {
							VectorIndexType: hnswT,
							Vectorizer: map[string]interface{}{
								"text2vec-contextionary": map[string]interface{}{},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:           "InitialName",
					Vectorizer:      "text2vec-contextionary",
					VectorIndexType: hnswT,
					VectorConfig: map[string]models.VectorConfig{
						"initial": {
							VectorIndexType: hnswT,
							Vectorizer: map[string]interface{}{
								"text2vec-contextionary": map[string]interface{}{},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("vectorizer is immutable"),
			},
			{
				name: "removing existing named vector",
				initial: &models.Class{
					Class: "InitialName",
					VectorConfig: map[string]models.VectorConfig{
						"first": {
							VectorIndexType: hnswT,
							Vectorizer: map[string]interface{}{
								"text2vec-contextionary": map[string]interface{}{},
							},
						},
						"second": {
							VectorIndexType: hnswT,
							Vectorizer: map[string]interface{}{
								"text2vec-contextionary": map[string]interface{}{},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class: "InitialName",
					VectorConfig: map[string]models.VectorConfig{
						"first": {
							VectorIndexType: hnswT,
							Vectorizer: map[string]interface{}{
								"text2vec-contextionary": map[string]interface{}{},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf(`missing config for vector "second"`),
			},
			{
				name:    "adding a vectorizer to a collection created without vectors",
				initial: &models.Class{Class: "InitialName", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				update: &models.Class{
					Class:             "InitialName",
					Vectorizer:        "text2vec-contextionary",
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("has no vector index"),
			},
			{
				name:    "adding a vector index type to a collection created without vectors",
				initial: &models.Class{Class: "InitialName", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				update: &models.Class{
					Class:             "InitialName",
					VectorIndexType:   hnswT,
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("has no vector index"),
			},
			{
				name:    "adding a vector index config to a collection created without vectors",
				initial: &models.Class{Class: "InitialName", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				update: &models.Class{
					Class:             "InitialName",
					VectorIndexConfig: map[string]interface{}{"distance": "dot"},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("has no vector index"),
			},
			{
				name:    "updating a collection created without vectors keeps it vector-less",
				initial: &models.Class{Class: "InitialName", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				update: &models.Class{
					Class:             "InitialName",
					Description:       "still no vectors",
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
			},
			{
				name:    "adding a named vector to a collection created without vectors",
				initial: &models.Class{Class: "InitialName", ReplicationConfig: &models.ReplicationConfig{Factor: 1}},
				update: &models.Class{
					Class: "InitialName",
					VectorConfig: map[string]models.VectorConfig{
						"added": {
							VectorIndexType: hnswT,
							Vectorizer: map[string]interface{}{
								"text2vec-contextionary": map[string]interface{}{},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
			},
			{
				name: "removing existing legacy vector",
				initial: &models.Class{
					Class:             "InitialName",
					Vectorizer:        "text2vec-contextionary",
					VectorIndexType:   hnswT,
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:             "InitialName",
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("vectorizer is immutable"),
			},
			{
				name: "adding named vector with reserved named on a collection with legacy index",
				initial: &models.Class{
					Class:             "InitialName",
					Vectorizer:        "text2vec-contextionary",
					VectorIndexType:   hnswT,
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				update: &models.Class{
					Class:           "InitialName",
					Vectorizer:      "text2vec-contextionary",
					VectorIndexType: hnswT,
					VectorConfig: map[string]models.VectorConfig{
						modelsext.DefaultNamedVectorName: {
							VectorIndexType: hnswT,
							Vectorizer: map[string]interface{}{
								"text2vec-contextionary": map[string]interface{}{},
							},
						},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				},
				expectedError: fmt.Errorf("vector named %s cannot be created when collection level vector index is configured", modelsext.DefaultNamedVectorName),
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
				ctx := context.Background()

				store := NewFakeStore()
				store.parser = handler.parser

				fakeSchemaManager.On("AddClass", test.initial, mock.Anything).Return(nil)
				fakeSchemaManager.On("ReplaceClass", mock.Anything, mock.Anything, command.ClassUpdateOriginUser).Return(nil)
				fakeSchemaManager.On("ReadOnlyClassesFromLeader", mock.Anything).Return(map[string]versioned.Class{}, nil).Maybe()
				fakeSchemaManager.On("ReadOnlyClass", test.initial.Class, mock.Anything).Return(test.initial)
				fakeSchemaManager.On("CopyShardingState", mock.Anything).Return(&sharding.State{}, nil)
				if len(test.initial.Properties) > 0 {
					fakeSchemaManager.On("ReadOnlyClass", test.initial.Class, mock.Anything).Return(test.initial)
				}
				handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)
				_, _, err := handler.AddClass(ctx, nil, test.initial)
				assert.Nil(t, err)
				store.AddClass(test.initial)

				fakeSchemaManager.On("ReplaceClass", mock.Anything, mock.Anything, command.ClassUpdateOriginUser).Return(nil)
				fakeSchemaManager.On("ReadOnlyClassesFromLeader", mock.Anything).Return(map[string]versioned.Class{}, nil).Maybe()
				err = handler.UpdateClass(ctx, nil, test.initial.Class, test.update)
				if err == nil {
					err = store.UpdateClass(test.update)
				}

				if test.expectedError == nil {
					assert.NoError(t, err)
				} else {
					assert.ErrorContains(t, err, test.expectedError.Error())
				}
			})
		}
	})
}

func Test_UpdateClass_ObjectTTLConfig(t *testing.T) {
	vFalse := false

	createCollection := func() *models.Class {
		return &models.Class{
			Class: "CollectionWithTTL",
			ObjectTTLConfig: &models.ObjectTTLConfig{
				Enabled:    true,
				DeleteOn:   filters.InternalPropCreationTimeUnix,
				DefaultTTL: 3600,
			},
			InvertedIndexConfig: &models.InvertedIndexConfig{
				IndexTimestamps: true,
			},
			Properties: []*models.Property{
				{
					Name:     "customPropertyDate",
					DataType: schema.DataTypeDate.PropString(),
				},
				{
					Name:            "customPropertyDateNoIndex",
					DataType:        schema.DataTypeDate.PropString(),
					IndexFilterable: &vFalse,
				},
				{
					Name:     "customPropertyInt",
					DataType: schema.DataTypeInt.PropString(),
				},
			},
			Vectorizer:        "none",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}
	}

	t.Run("valid config", func(t *testing.T) {
		testCases := []struct {
			name        string
			reconfigure func(c *models.Class)
		}{
			{
				name:        "deleteOn creation time",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = filters.InternalPropCreationTimeUnix },
			},
			{
				name:        "deleteOn update time",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = filters.InternalPropLastUpdateTimeUnix },
			},
			{
				name:        "deleteOn custom property",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = "customPropertyDate" },
			},
			{
				name:        "no ttl config",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig = nil },
			},
			{
				name:        "ttl disabled",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.Enabled = false },
			},
		}

		run := func(t *testing.T, initial, updated *models.Class) {
			t.Helper()

			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			handler.config.ObjectsTTLDeleteSchedule = runtime.NewDynamicValue("@every 1h")

			store := NewFakeStore()
			store.parser = handler.parser

			fakeSchemaManager.On("AddClass", initial, mock.Anything).Return(nil)
			fakeSchemaManager.On("ReplaceClass", mock.Anything, mock.Anything, command.ClassUpdateOriginUser).Return(nil)
			fakeSchemaManager.On("ReadOnlyClassesFromLeader", mock.Anything).Return(map[string]versioned.Class{}, nil).Maybe()
			fakeSchemaManager.On("ReadOnlyClass", initial.Class, mock.Anything).Return(initial)

			handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)
			_, _, err := handler.AddClass(context.Background(), nil, initial)
			assert.NoError(t, err)
			store.AddClass(initial)

			err = handler.UpdateClass(context.Background(), nil, initial.Class, updated)

			assert.NoError(t, err)
			fakeSchemaManager.AssertExpectations(t)
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				t.Run("reconfigured initial", func(t *testing.T) {
					initial := createCollection()
					tc.reconfigure(initial)
					updated := createCollection()

					run(t, initial, updated)
				})
				t.Run("reconfigured updated", func(t *testing.T) {
					initial := createCollection()
					updated := createCollection()
					tc.reconfigure(updated)

					run(t, initial, updated)
				})
			})
		}
	})

	t.Run("invalid config returns error", func(t *testing.T) {
		testCases := []struct {
			name        string
			reconfigure func(c *models.Class)
		}{
			{
				name:        "non existing property",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = "customPropertyNotExistent" },
			},
			{
				name:        "property without index",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = "customPropertyNoIndex" },
			},
			{
				name:        "property invalid datatype",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DeleteOn = "customPropertyInt" },
			},
			{
				name:        "ttl too small",
				reconfigure: func(c *models.Class) { c.ObjectTTLConfig.DefaultTTL = 42 },
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				initial := createCollection()
				updated := createCollection()
				tc.reconfigure(updated)

				handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
				handler.config.ObjectsTTLDeleteSchedule = runtime.NewDynamicValue("@every 1h")

				store := NewFakeStore()
				store.parser = handler.parser

				fakeSchemaManager.On("AddClass", initial, mock.Anything).Return(nil)
				fakeSchemaManager.On("ReadOnlyClassesFromLeader", mock.Anything).Return(map[string]versioned.Class{}, nil).Maybe()
				fakeSchemaManager.On("ReadOnlyClass", initial.Class, mock.Anything).Return(initial)

				handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)
				_, _, err := handler.AddClass(context.Background(), nil, initial)
				assert.NoError(t, err)
				store.AddClass(initial)

				err = handler.UpdateClass(context.Background(), nil, initial.Class, updated)

				assert.ErrorContains(t, err, "ObjectTTLConfig")
				fakeSchemaManager.AssertExpectations(t)
			})
		}
	})
}

func TestRestoreClass_WithCircularRefs(t *testing.T) {
	// When restoring a class, there could be circular refs between the classes,
	// thus any validation that checks if linked classes exist would fail on the
	// first class to import. Since we have no control over the order of imports
	// when restoring, we need to relax this validation.

	t.Parallel()
	handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

	classes := []*models.Class{
		{
			Class: "Class_A",
			Properties: []*models.Property{{
				Name:     "to_Class_B",
				DataType: []string{"Class_B"},
			}, {
				Name:     "to_Class_C",
				DataType: []string{"Class_C"},
			}},
			Vectorizer: "none",
		},

		{
			Class: "Class_B",
			Properties: []*models.Property{{
				Name:     "to_Class_A",
				DataType: []string{"Class_A"},
			}, {
				Name:     "to_Class_C",
				DataType: []string{"Class_C"},
			}},
			Vectorizer: "none",
		},

		{
			Class: "Class_C",
			Properties: []*models.Property{{
				Name:     "to_Class_A",
				DataType: []string{"Class_A"},
			}, {
				Name:     "to_Class_B",
				DataType: []string{"Class_B"},
			}},
			Vectorizer: "none",
		},
	}

	fakeSchemaManager.On("ReadOnlyClass", "Class_A").Return(classes[0]).Maybe()
	fakeSchemaManager.On("ReadOnlyClass", "Class_B").Return(classes[1]).Maybe()
	fakeSchemaManager.On("ReadOnlyClass", "Class_C").Return(classes[2]).Maybe()
	for _, classRaw := range classes {
		schemaBytes, err := json.Marshal(classRaw)
		require.Nil(t, err)

		// for this particular test the sharding state does not matter, so we can
		// initiate any new sharding state
		shardingConfig, err := shardingConfig.ParseConfig(nil, 1)
		require.Nil(t, err)

		nodes := mocks.NewMockNodeSelector("node1", "node2")
		shardingState, err := sharding.InitState(classRaw.Class, shardingConfig, nodes.LocalName(), nodes.StorageCandidates(), 1, false)
		require.Nil(t, err)

		shardingBytes, err := shardingState.JSON()
		require.Nil(t, err)

		descriptor := backup.ClassDescriptor{Name: classRaw.Class, Schema: schemaBytes, ShardingState: shardingBytes}
		fakeSchemaManager.On("RestoreClass", mock.Anything, mock.Anything).Return(nil)
		err = handler.RestoreClass(context.Background(), &descriptor, map[string]string{}, false, false)
		assert.Nil(t, err, "class passes validation")
		fakeSchemaManager.AssertExpectations(t)
	}
}

// TestRestoreClass_KeepsBackedUpVectorConfig pins that a restore reproduces the
// vector configuration held in the backup. A vector-less collection must not
// come back with an index the global defaults invented for it.
func TestRestoreClass_KeepsBackedUpVectorConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		backedUp        *models.Class
		wantVectorizer  string
		wantIndexType   string
		wantIndexConfig bool
	}{
		{
			name:     "vector-less collection stays vector-less",
			backedUp: &models.Class{Class: "Movies"},
		},
		{
			name: "legacy collection keeps its own settings",
			backedUp: &models.Class{
				Class:           "Movies",
				Vectorizer:      "text2vec-contextionary",
				VectorIndexType: vectorindex.VectorIndexTypeFLAT,
			},
			wantVectorizer:  "text2vec-contextionary",
			wantIndexType:   vectorindex.VectorIndexTypeFLAT,
			wantIndexConfig: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

			schemaBytes, err := json.Marshal(tt.backedUp)
			require.Nil(t, err)

			shardingCfg, err := shardingConfig.ParseConfig(nil, 1)
			require.Nil(t, err)
			nodes := mocks.NewMockNodeSelector("node1", "node2")
			shardingState, err := sharding.InitState(tt.backedUp.Class, shardingCfg, nodes.LocalName(), nodes.StorageCandidates(), 1, false)
			require.Nil(t, err)
			shardingBytes, err := shardingState.JSON()
			require.Nil(t, err)

			fakeSchemaManager.On("ReadOnlyClass", mock.Anything).Return((*models.Class)(nil)).Maybe()

			var applied *models.Class
			fakeSchemaManager.On("RestoreClass", mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) {
					applied = args.Get(0).(*models.Class)
				}).
				Return(nil)

			descriptor := backup.ClassDescriptor{
				Name: tt.backedUp.Class, Schema: schemaBytes, ShardingState: shardingBytes,
			}
			require.NoError(t, handler.RestoreClass(context.Background(), &descriptor, map[string]string{}, false, false))

			require.NotNil(t, applied)
			assert.Equal(t, tt.wantVectorizer, applied.Vectorizer)
			assert.Equal(t, tt.wantIndexType, applied.VectorIndexType)
			if tt.wantIndexConfig {
				assert.NotNil(t, applied.VectorIndexConfig)
			} else {
				assert.Nil(t, applied.VectorIndexConfig)
			}
		})
	}
}

// A backed-up property differing from a reserved name only in case still restores.
func TestRestoreClass_KeepsReservedNameInOtherCase(t *testing.T) {
	handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
	backedUp := &models.Class{
		Class:      "Movies",
		Properties: []*models.Property{{Name: "_ID", DataType: schema.DataTypeText.PropString()}},
	}
	schemaBytes, err := json.Marshal(backedUp)
	require.NoError(t, err)
	shardingCfg, err := shardingConfig.ParseConfig(nil, 1)
	require.NoError(t, err)
	nodes := mocks.NewMockNodeSelector("node1")
	shardingState, err := sharding.InitState(backedUp.Class, shardingCfg, nodes.LocalName(), nodes.StorageCandidates(), 1, false)
	require.NoError(t, err)
	shardingBytes, err := shardingState.JSON()
	require.NoError(t, err)

	fakeSchemaManager.On("ReadOnlyClass", mock.Anything).Return((*models.Class)(nil)).Maybe()
	fakeSchemaManager.On("RestoreClass", mock.Anything, mock.Anything).Return(nil)

	descriptor := backup.ClassDescriptor{Name: backedUp.Class, Schema: schemaBytes, ShardingState: shardingBytes}
	require.NoError(t, handler.RestoreClass(context.Background(), &descriptor, map[string]string{}, false, false))
	fakeSchemaManager.AssertCalled(t, "RestoreClass", mock.Anything, mock.Anything)
}

// TestRestoreClass_StripNamespaces asserts graduation restore strips cross-ref
// DataTypes, not just the class name. The assertion captures the class handed
// to schemaManager.RestoreClass, so the call wiring is pinned too.
func TestRestoreClass_StripNamespaces(t *testing.T) {
	t.Parallel()
	handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

	classRaw := &models.Class{
		Class: "ns1:Movies",
		Properties: []*models.Property{
			{Name: "title", DataType: []string{"text"}},
			{Name: "directedBy", DataType: []string{"ns1:Directors"}},
			{Name: "related", DataType: []string{"ns1:Directors", "ns1:Movies"}},
		},
		Vectorizer: "none",
	}

	schemaBytes, err := json.Marshal(classRaw)
	require.Nil(t, err)

	shardingConfig, err := shardingConfig.ParseConfig(nil, 1)
	require.Nil(t, err)
	nodes := mocks.NewMockNodeSelector("node1", "node2")
	shardingState, err := sharding.InitState(classRaw.Class, shardingConfig, nodes.LocalName(), nodes.StorageCandidates(), 1, false)
	require.Nil(t, err)
	shardingBytes, err := shardingState.JSON()
	require.Nil(t, err)

	fakeSchemaManager.On("ReadOnlyClass", mock.Anything).Return((*models.Class)(nil)).Maybe()

	var applied *models.Class
	var appliedState *sharding.State
	fakeSchemaManager.On("RestoreClass", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			applied = args.Get(0).(*models.Class)
			appliedState = args.Get(1).(*sharding.State)
		}).
		Return(nil)

	descriptor := backup.ClassDescriptor{Name: classRaw.Class, Schema: schemaBytes, ShardingState: shardingBytes}
	err = handler.RestoreClass(context.Background(), &descriptor, map[string]string{}, false, true)
	require.NoError(t, err)
	fakeSchemaManager.AssertExpectations(t)

	require.NotNil(t, applied)
	assert.Equal(t, "Movies", applied.Class, "class name must be stripped")
	require.NotNil(t, appliedState)
	assert.Equal(t, "Movies", appliedState.IndexID, "sharding-state IndexID must be re-pointed to the stripped class name")
	byName := map[string][]string{}
	for _, p := range applied.Properties {
		byName[p.Name] = p.DataType
	}
	assert.Equal(t, []string{"text"}, byName["title"], "primitive DataType untouched")
	assert.Equal(t, []string{"Directors"}, byName["directedBy"], "cross-ref DataType stripped")
	assert.Equal(t, []string{"Directors", "Movies"}, byName["related"], "every entry of a multi-target ref stripped")
}

// TestRestoreClass_StripNamespaces_StripsAlias pins the alias-strip branch of
// RestoreClass: a graduated restore must create the alias under its bare name,
// not the namespaced name carried in the backup artefact. Without the strip the
// alias would be created as "ns1:MoviesAlias" and dangle against the now-bare
// class on the target.
func TestRestoreClass_StripNamespaces_StripsAlias(t *testing.T) {
	t.Parallel()
	handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

	classRaw := &models.Class{Class: "ns1:Movies", Vectorizer: "none"}
	schemaBytes, err := json.Marshal(classRaw)
	require.Nil(t, err)

	shardingConfig, err := shardingConfig.ParseConfig(nil, 1)
	require.Nil(t, err)
	nodes := mocks.NewMockNodeSelector("node1", "node2")
	shardingState, err := sharding.InitState(classRaw.Class, shardingConfig, nodes.LocalName(), nodes.StorageCandidates(), 1, false)
	require.Nil(t, err)
	shardingBytes, err := shardingState.JSON()
	require.Nil(t, err)

	aliasBytes, err := json.Marshal([]*models.Alias{{Alias: "ns1:MoviesAlias", Class: "ns1:Movies"}})
	require.Nil(t, err)

	fakeSchemaManager.On("ReadOnlyClass", mock.Anything).Return((*models.Class)(nil)).Maybe()
	fakeSchemaManager.On("RestoreClass", mock.Anything, mock.Anything).Return(nil)

	// ResolveAlias returns "" (fake default), so restore takes the create path.
	var createdAlias string
	var aliasClass *models.Class
	fakeSchemaManager.On("CreateAlias", mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			createdAlias = args.Get(1).(string)
			aliasClass = args.Get(2).(*models.Class)
		}).
		Return(nil)

	descriptor := backup.ClassDescriptor{
		Name:            classRaw.Class,
		Schema:          schemaBytes,
		ShardingState:   shardingBytes,
		AliasesIncluded: true,
		Aliases:         aliasBytes,
	}
	err = handler.RestoreClass(context.Background(), &descriptor, map[string]string{}, false, true)
	require.NoError(t, err)
	fakeSchemaManager.AssertExpectations(t)

	assert.Equal(t, "MoviesAlias", createdAlias, "alias name must be stripped on graduation restore")
	require.NotNil(t, aliasClass)
	assert.Equal(t, "Movies", aliasClass.Class, "restored alias must target the stripped class")
}

func TestRestoreClass_CrossNamespaceAlias(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name            string
		stripNamespaces bool
		wantAlias       string // "" means the restore is refused before the class commits
	}{
		{name: "refused before the class commits", stripNamespaces: false},
		{name: "stripping puts both in one namespace", stripNamespaces: true, wantAlias: "Films"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

			classRaw := &models.Class{Class: "ns2:Secret", Vectorizer: "none"}
			schemaBytes, err := json.Marshal(classRaw)
			require.NoError(t, err)
			shardingConfig, err := shardingConfig.ParseConfig(nil, 1)
			require.NoError(t, err)
			nodes := mocks.NewMockNodeSelector("node1", "node2")
			shardingState, err := sharding.InitState(classRaw.Class, shardingConfig, nodes.LocalName(), nodes.StorageCandidates(), 1, false)
			require.NoError(t, err)
			shardingBytes, err := shardingState.JSON()
			require.NoError(t, err)
			aliasBytes, err := json.Marshal([]*models.Alias{{Alias: "ns1:Films", Class: "ns2:Secret"}})
			require.NoError(t, err)

			fakeSchemaManager.On("ReadOnlyClass", mock.Anything).Return((*models.Class)(nil)).Maybe()
			fakeSchemaManager.On("RestoreClass", mock.Anything, mock.Anything).Return(nil)
			fakeSchemaManager.On("CreateAlias", mock.Anything, mock.Anything, mock.Anything).Return(nil)

			descriptor := backup.ClassDescriptor{
				Name:            classRaw.Class,
				Schema:          schemaBytes,
				ShardingState:   shardingBytes,
				AliasesIncluded: true,
				Aliases:         aliasBytes,
			}
			err = handler.RestoreClass(context.Background(), &descriptor, map[string]string{}, true, tt.stripNamespaces)
			if tt.wantAlias == "" {
				require.ErrorContains(t, err, "are in different namespaces")
				fakeSchemaManager.AssertNotCalled(t, "RestoreClass", mock.Anything, mock.Anything)
				fakeSchemaManager.AssertNotCalled(t, "CreateAlias", mock.Anything, mock.Anything, mock.Anything)
				return
			}
			require.NoError(t, err)
			fakeSchemaManager.AssertCalled(t, "CreateAlias", mock.Anything, tt.wantAlias, mock.Anything)
		})
	}
}

func TestRestoreClass_RejectsShardNameOutsideIndexDir(t *testing.T) {
	t.Parallel()
	handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
	fakeSchemaManager.On("RestoreClass", mock.Anything, mock.Anything).Return(nil).Maybe()

	schemaBytes, err := json.Marshal(&models.Class{Class: "Class_A", Vectorizer: "none"})
	require.NoError(t, err)
	shardingBytes, err := json.Marshal(&sharding.State{
		Physical: map[string]sharding.Physical{
			"../../../../bin": {Name: "../../../../bin", BelongsToNodes: []string{"node1"}},
		},
	})
	require.NoError(t, err)

	descriptor := backup.ClassDescriptor{Name: "Class_A", Schema: schemaBytes, ShardingState: shardingBytes}
	err = handler.RestoreClass(context.Background(), &descriptor, map[string]string{}, false, false)
	require.ErrorContains(t, err, "not a valid tenant name")
	fakeSchemaManager.AssertNotCalled(t, "RestoreClass", mock.Anything, mock.Anything)
}

func TestRestoreClass_WithNodeMapping(t *testing.T) {
	classes := []*models.Class{{
		Class:      "Class_A",
		Vectorizer: "none",
	}}

	handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

	for _, classRaw := range classes {
		schemaBytes, err := json.Marshal(classRaw)
		require.Nil(t, err)

		shardingConfig, err := shardingConfig.ParseConfig(nil, 2)
		require.Nil(t, err)

		nodes := mocks.NewMockNodeSelector("node1", "node2")
		shardingState, err := sharding.InitState(classRaw.Class, shardingConfig, nodes.LocalName(), nodes.StorageCandidates(), 2, false)
		require.Nil(t, err)

		shardingBytes, err := shardingState.JSON()
		require.Nil(t, err)

		descriptor := backup.ClassDescriptor{Name: classRaw.Class, Schema: schemaBytes, ShardingState: shardingBytes}
		expectedShardingState := shardingState
		expectedShardingState.ApplyNodeMapping(map[string]string{"node1": "new-node1"})
		expectedShardingState.SetLocalName("")
		fakeSchemaManager.On("RestoreClass", mock.Anything, shardingState).Return(nil)
		err = handler.RestoreClass(context.Background(), &descriptor, map[string]string{"node1": "new-node1"}, false, false)
		assert.NoError(t, err)
	}
}

func Test_DeleteClass(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	tests := []struct {
		name              string
		namespacesEnabled bool
		principal         *models.Principal
		classToDelete     string
		expErr            bool
		expErrMsg         string
		existing          []*models.Class
		expected          []*models.Class
	}{
		{
			name:          "class exists",
			classToDelete: "C1",
			existing: []*models.Class{
				{Class: "C1", VectorIndexType: "hnsw"},
				{Class: "OtherClass", VectorIndexType: "hnsw"},
			},
			expected: []*models.Class{
				classWithDefaultsSet(t, "OtherClass"),
			},
			expErr: false,
		},
		{
			name:          "class does not exist",
			classToDelete: "C1",
			existing: []*models.Class{
				{Class: "OtherClass", VectorIndexType: "hnsw"},
			},
			expected: []*models.Class{
				classWithDefaultsSet(t, "OtherClass"),
			},
			expErr: false,
		},
		{
			name:          "class delete should auto transform to GQL convention",
			classToDelete: "c1", // all lower case form
			existing: []*models.Class{
				{Class: "C1", VectorIndexType: "hnsw"}, // GQL form
				{Class: "OtherClass", VectorIndexType: "hnsw"},
			},
			expected: []*models.Class{
				classWithDefaultsSet(t, "OtherClass"), // should still delete `C1` class name
			},
			expErr: false,
		},
		{
			name:              "operator's bare namespace prefix is refused",
			namespacesEnabled: true,
			principal:         globalPrincipal(),
			classToDelete:     "customer1:",
			expErr:            true,
			expErrMsg:         "empty class name",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandlerWithNamespaces(t, test.namespacesEnabled)

			// NOTE: mocking schema manager's `DeleteClass` (not handler's)
			// underlying schemaManager should still work with canonical class name.
			canonical := schema.UppercaseClassName(test.classToDelete)
			if !test.expErr {
				fakeSchemaManager.On("DeleteClass", canonical).Return(nil)
			}

			// but layer above like handler's `DeleteClass` should work independent of case sensitivity.
			err := handler.DeleteClass(ctx, test.principal, test.classToDelete)
			if test.expErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), test.expErrMsg)
				fakeSchemaManager.AssertNotCalled(t, "DeleteClass", mock.Anything)
			} else {
				require.NoError(t, err)
			}
			fakeSchemaManager.AssertExpectations(t)
		})
	}
}

func Test_GetConsistentClass(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	tests := []struct {
		name       string
		classToGet string
		expErr     bool
		expErrMsg  string
		existing   []*models.Class
		expected   *models.Class
	}{
		{
			name:       "class exists",
			classToGet: "C1",
			existing: []*models.Class{
				{Class: "C1", VectorIndexType: "hnsw"},
				{Class: "OtherClass", VectorIndexType: "hnsw"},
			},
			expected: classWithDefaultsSet(t, "C1"),
			expErr:   false,
		},
		{
			name:       "class does not exist",
			classToGet: "C1",
			existing: []*models.Class{
				{Class: "OtherClass", VectorIndexType: "hnsw"},
			},
			expected: &models.Class{}, // empty
			expErr:   false,
		},
		{
			name:       "class get should auto transform to GQL convention",
			classToGet: "c1", // lowercase
			existing: []*models.Class{
				{Class: "C1", VectorIndexType: "hnsw"}, // original class is GQL form
				{Class: "OtherClass", VectorIndexType: "hnsw"},
			},
			expected: classWithDefaultsSet(t, "C1"),
			expErr:   false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

			// underlying schemaManager should still work with canonical class name.
			canonical := schema.UppercaseClassName(test.classToGet)
			fakeSchemaManager.On("ReadOnlyClassWithVersion", mock.Anything, canonical, mock.Anything).Return(test.expected, nil)

			// but layer above like `GetConsistentClass` should work independent of case sensitivity.
			got, _, err := handler.GetConsistentClass(ctx, nil, test.classToGet, false)
			if test.expErr {
				require.NotNil(t, err)
				assert.Contains(t, err.Error(), test.expErrMsg)
			} else {
				require.Nil(t, err)
				assert.Equal(t, got, test.expected)
			}
			fakeSchemaManager.AssertExpectations(t)
		})
	}
}

func classWithDefaultsSet(t *testing.T, name string) *models.Class {
	class := &models.Class{Class: name, VectorIndexType: "hnsw"}

	sc, err := shardingConfig.ParseConfig(map[string]interface{}{}, 1)
	require.Nil(t, err)

	class.ShardingConfig = sc

	class.VectorIndexConfig = fakeVectorConfig{}
	class.ReplicationConfig = &models.ReplicationConfig{Factor: 1}

	return class
}

func Test_AddClass_MultiTenancy(t *testing.T) {
	ctx := context.Background()

	t.Run("with MT enabled and no optional settings", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
		class := models.Class{
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
			Class:              "NewClass",
			Vectorizer:         "none",
			ReplicationConfig:  &models.ReplicationConfig{Factor: 1},
		}

		fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
		handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)
		c, _, err := handler.AddClass(ctx, nil, &class)
		require.Nil(t, err)
		assert.False(t, schema.AutoTenantCreationEnabled(c))
		assert.False(t, schema.AutoTenantActivationEnabled(c))
	})

	t.Run("with MT enabled and all optional settings", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
		class := models.Class{
			MultiTenancyConfig: &models.MultiTenancyConfig{
				Enabled:              true,
				AutoTenantCreation:   true,
				AutoTenantActivation: true,
			},
			Class:             "NewClass",
			Vectorizer:        "none",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
		handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)
		c, _, err := handler.AddClass(ctx, nil, &class)
		require.Nil(t, err)
		assert.True(t, schema.AutoTenantCreationEnabled(c))
		assert.True(t, schema.AutoTenantActivationEnabled(c))
	})

	t.Run("with MT disabled, but auto tenant creation on", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
		class := models.Class{
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: false, AutoTenantCreation: true},
			Class:              "NewClass",
			Vectorizer:         "none",
			ReplicationConfig:  &models.ReplicationConfig{Factor: 1},
		}

		fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
		handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)
		_, _, err := handler.AddClass(ctx, nil, &class)
		require.NotNil(t, err)
	})

	t.Run("with MT disabled, but auto tenant activation on", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
		class := models.Class{
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: false, AutoTenantActivation: true},
			Class:              "NewClass",
			Vectorizer:         "none",
			ReplicationConfig:  &models.ReplicationConfig{Factor: 1},
		}

		fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
		handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)
		_, _, err := handler.AddClass(ctx, nil, &class)
		require.NotNil(t, err)
	})
}

func Test_SetClassDefaults(t *testing.T) {
	globalCfg := replication.GlobalConfig{MinimumFactor: 3}
	tests := []struct {
		name           string
		class          *models.Class
		expectedError  string
		expectedFactor int64
	}{
		{
			name:           "ReplicationConfig is nil",
			class:          &models.Class{},
			expectedError:  "",
			expectedFactor: 3,
		},
		{
			name: "ReplicationConfig factor less than MinimumFactor",
			class: &models.Class{
				ReplicationConfig: &models.ReplicationConfig{
					Factor: 2,
				},
			},
			expectedError:  "invalid replication factor: setup requires a minimum replication factor of 3: got 2",
			expectedFactor: 2,
		},
		{
			name: "ReplicationConfig factor less than 1",
			class: &models.Class{
				ReplicationConfig: &models.ReplicationConfig{
					Factor: 0,
				},
			},
			expectedError:  "",
			expectedFactor: 3,
		},
		{
			name: "ReplicationConfig factor greater than or equal to MinimumFactor",
			class: &models.Class{
				ReplicationConfig: &models.ReplicationConfig{
					Factor: 4,
				},
			},
			expectedError:  "",
			expectedFactor: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, _ := newTestHandler(t, &fakeDB{})
			err := handler.setClassDefaults(tt.class, globalCfg)
			if tt.expectedError != "" {
				assert.EqualError(t, err, tt.expectedError)
			} else {
				assert.NoError(t, err)
			}
			assert.Equal(t, tt.expectedFactor, tt.class.ReplicationConfig.Factor)
		})
	}
}

func Test_AddClass_NoImplicitLegacyVectorIndex(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	tests := []struct {
		name                string
		defaultIndexType    string
		defaultQuantization string
		class               *models.Class
		wantVectorizer      string
		wantIndexType       string
		wantIndexConfig     bool
	}{
		{
			name:  "class asking for no vector stays vector-less",
			class: &models.Class{Class: "NewClass"},
		},
		{
			name:             "default index type does not create an index",
			defaultIndexType: vectorindex.VectorIndexTypeFLAT,
			class:            &models.Class{Class: "NewClass"},
		},
		{
			name:                "default quantization does not create an index",
			defaultQuantization: "bq",
			class:               &models.Class{Class: "NewClass"},
		},
		{
			name:            "explicit vectorizer keeps the legacy index",
			class:           &models.Class{Class: "NewClass", Vectorizer: "none"},
			wantVectorizer:  "none",
			wantIndexType:   hnswT,
			wantIndexConfig: true,
		},
		{
			name:             "explicit index type keeps the legacy index",
			defaultIndexType: vectorindex.VectorIndexTypeFLAT,
			class:            &models.Class{Class: "NewClass", VectorIndexType: hnswT},
			wantVectorizer:   config.VectorizerModuleNone,
			wantIndexType:    hnswT,
			wantIndexConfig:  true,
		},
		{
			name:            "explicit index config keeps the legacy index without a vectorizer",
			class:           &models.Class{Class: "NewClass", VectorIndexConfig: map[string]interface{}{"distance": "dot"}},
			wantVectorizer:  config.VectorizerModuleNone,
			wantIndexType:   hnswT,
			wantIndexConfig: true,
		},
		{
			name: "named vectors leave the legacy fields empty",
			class: &models.Class{Class: "NewClass", VectorConfig: map[string]models.VectorConfig{
				"vec1": {
					VectorIndexType: hnswT,
					Vectorizer: map[string]interface{}{
						"text2vec-contextionary": map[string]interface{}{},
					},
				},
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			handler.config.DefaultVectorIndexType = runtime.NewDynamicValue(tt.defaultIndexType)
			handler.config.DefaultQuantization = runtime.NewDynamicValue(tt.defaultQuantization)
			fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)

			tt.class.ReplicationConfig = &models.ReplicationConfig{Factor: 1}
			got, _, err := handler.AddClass(ctx, nil, tt.class)
			require.NoError(t, err)

			assert.Equal(t, tt.wantVectorizer, got.Vectorizer)
			assert.Equal(t, tt.wantIndexType, got.VectorIndexType)
			if tt.wantIndexConfig {
				assert.NotNil(t, got.VectorIndexConfig)
			} else {
				assert.Nil(t, got.VectorIndexConfig)
			}
		})
	}
}

func Test_SetClassDefaults_DefaultVectorIndexType(t *testing.T) {
	t.Parallel()
	globalCfg := replication.GlobalConfig{MinimumFactor: 1}

	tests := []struct {
		name               string
		defaultIndexType   string
		classVectorizer    string
		classIndexType     string
		expectedIndexType  string
		expectedVectorizer string
	}{
		{
			name:               "no env, class asks for no vector => stays vector-less",
			defaultIndexType:   "",
			expectedIndexType:  "",
			expectedVectorizer: "",
		},
		{
			name:               "env set to flat, class asks for no vector => stays vector-less",
			defaultIndexType:   vectorindex.VectorIndexTypeFLAT,
			expectedIndexType:  "",
			expectedVectorizer: "",
		},
		{
			name:               "no env, vectorizer set, no class type => hnsw default",
			defaultIndexType:   "",
			classVectorizer:    "none",
			expectedIndexType:  vectorindex.VectorIndexTypeHNSW,
			expectedVectorizer: "none",
		},
		{
			name:               "env set to flat, vectorizer set, no class type => flat",
			defaultIndexType:   vectorindex.VectorIndexTypeFLAT,
			classVectorizer:    "none",
			expectedIndexType:  vectorindex.VectorIndexTypeFLAT,
			expectedVectorizer: "none",
		},
		{
			name:               "env set to dynamic, vectorizer set, no class type => dynamic",
			defaultIndexType:   vectorindex.VectorIndexTypeDYNAMIC,
			classVectorizer:    "none",
			expectedIndexType:  vectorindex.VectorIndexTypeDYNAMIC,
			expectedVectorizer: "none",
		},
		{
			name:               "env set to hfresh, vectorizer set, no class type => hfresh",
			defaultIndexType:   vectorindex.VectorIndexTypeHFresh,
			classVectorizer:    "none",
			expectedIndexType:  vectorindex.VectorIndexTypeHFresh,
			expectedVectorizer: "none",
		},
		{
			name:               "env set to hnsw, vectorizer set, no class type => hnsw",
			defaultIndexType:   vectorindex.VectorIndexTypeHNSW,
			classVectorizer:    "none",
			expectedIndexType:  vectorindex.VectorIndexTypeHNSW,
			expectedVectorizer: "none",
		},
		{
			name:               "env set to flat, class explicitly hnsw => hnsw preserved",
			defaultIndexType:   vectorindex.VectorIndexTypeFLAT,
			classIndexType:     vectorindex.VectorIndexTypeHNSW,
			expectedIndexType:  vectorindex.VectorIndexTypeHNSW,
			expectedVectorizer: config.VectorizerModuleNone,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, _ := newTestHandler(t, &fakeDB{})
			handler.config.DefaultVectorIndexType = runtime.NewDynamicValue(tt.defaultIndexType)

			class := &models.Class{
				Vectorizer:        tt.classVectorizer,
				VectorIndexType:   tt.classIndexType,
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			err := handler.setClassDefaults(class, globalCfg)
			require.NoError(t, err)
			assert.Equal(t, tt.expectedIndexType, class.VectorIndexType)
			assert.Equal(t, tt.expectedVectorizer, class.Vectorizer)
			if tt.expectedIndexType == "" {
				assert.Nil(t, class.VectorIndexConfig)
			}
		})
	}
}

func Test_SetClassDefaults_DefaultVectorIndexType_NamedVectors(t *testing.T) {
	t.Parallel()
	globalCfg := replication.GlobalConfig{MinimumFactor: 1}

	tests := []struct {
		name              string
		defaultIndexType  string
		vectorIndexType   string
		expectedIndexType string
	}{
		{
			name:              "no env, no vector type => hnsw default",
			defaultIndexType:  "",
			vectorIndexType:   "",
			expectedIndexType: vectorindex.VectorIndexTypeHNSW,
		},
		{
			name:              "env set to hfresh, no vector type => hfresh",
			defaultIndexType:  vectorindex.VectorIndexTypeHFresh,
			vectorIndexType:   "",
			expectedIndexType: vectorindex.VectorIndexTypeHFresh,
		},
		{
			name:              "env set to flat, no vector type => flat",
			defaultIndexType:  vectorindex.VectorIndexTypeFLAT,
			vectorIndexType:   "",
			expectedIndexType: vectorindex.VectorIndexTypeFLAT,
		},
		{
			name:              "env set to flat, vector explicitly hnsw => hnsw preserved",
			defaultIndexType:  vectorindex.VectorIndexTypeFLAT,
			vectorIndexType:   vectorindex.VectorIndexTypeHNSW,
			expectedIndexType: vectorindex.VectorIndexTypeHNSW,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, _ := newTestHandler(t, &fakeDB{})
			handler.config.DefaultVectorIndexType = runtime.NewDynamicValue(tt.defaultIndexType)

			class := &models.Class{
				VectorConfig: map[string]models.VectorConfig{
					"my_vector": {
						VectorIndexType: tt.vectorIndexType,
						Vectorizer:      map[string]interface{}{"none": map[string]interface{}{}},
					},
				},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			err := handler.setClassDefaults(class, globalCfg)
			require.NoError(t, err)
			assert.Equal(t, tt.expectedIndexType, class.VectorConfig["my_vector"].VectorIndexType)
		})
	}
}

func Test_GetConsistentClass_WithAlias(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("get class via alias - alias resolves to existing class", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

		className := "RealClass"
		aliasName := "TestAlias"
		expectedClass := &models.Class{
			Class:             className,
			VectorIndexType:   "hnsw",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		// Mock the alias resolution and class retrieval
		fakeSchemaManager.On("ReadOnlyClassWithVersion", mock.Anything, className, mock.Anything).Return(expectedClass, nil)

		// Create a custom fakeSchemaManager with alias support
		fakeSchemaManagerWithAlias := &fakeSchemaManagerWithAlias{
			fakeSchemaManager: fakeSchemaManager,
			aliasMap:          map[string]string{aliasName: className},
		}
		handler.schemaReader = fakeSchemaManagerWithAlias

		class, _, err := handler.GetConsistentClass(ctx, nil, aliasName, false)
		require.NoError(t, err)
		assert.Equal(t, expectedClass, class)
		fakeSchemaManager.AssertExpectations(t)
	})

	t.Run("get class via alias - alias resolves to empty (class not found via alias)", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

		aliasName := "NonExistentAlias"

		// Mock the class retrieval with the alias name (will be called since alias doesn't resolve)
		fakeSchemaManager.On("ReadOnlyClassWithVersion", mock.Anything, "NonExistentAlias", mock.Anything).Return(nil, nil)

		// Create a custom fakeSchemaManager with empty alias resolution
		fakeSchemaManagerWithAlias := &fakeSchemaManagerWithAlias{
			fakeSchemaManager: fakeSchemaManager,
			aliasMap:          map[string]string{}, // empty map
		}
		handler.schemaReader = fakeSchemaManagerWithAlias

		class, _, err := handler.GetConsistentClass(ctx, nil, aliasName, false)
		require.NoError(t, err)
		assert.Nil(t, class)
		fakeSchemaManager.AssertExpectations(t)
	})

	t.Run("get class via direct name - no alias resolution needed", func(t *testing.T) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})

		className := "RealClass"
		expectedClass := &models.Class{
			Class:             className,
			VectorIndexType:   "hnsw",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		// Mock the direct class retrieval
		fakeSchemaManager.On("ReadOnlyClassWithVersion", mock.Anything, className, mock.Anything).Return(expectedClass, nil)

		// Create a custom fakeSchemaManager (alias resolution returns empty for direct class names)
		fakeSchemaManagerWithAlias := &fakeSchemaManagerWithAlias{
			fakeSchemaManager: fakeSchemaManager,
			aliasMap:          map[string]string{}, // empty map
		}
		handler.schemaReader = fakeSchemaManagerWithAlias

		class, _, err := handler.GetConsistentClass(ctx, nil, className, false)
		require.NoError(t, err)
		assert.Equal(t, expectedClass, class)
		fakeSchemaManager.AssertExpectations(t)
	})
}

func Test_deepEqualVectorizerSettings(t *testing.T) {
	tests := []struct {
		name    string
		initial any
		updated any
		want    bool
	}{
		{
			name: "all empty",
			want: true,
		},
		{
			name: "initial is empty, updated is not empty",
			updated: map[string]any{
				"model": "name",
			},
			want: false,
		},
		{
			name: "initial is not empty, updated is empty",
			initial: map[string]any{
				"model": "name",
			},
			want: false,
		},
		{
			name: "both are equal",
			initial: map[string]any{
				"model":      "name",
				"dimensions": 1024,
			},
			updated: map[string]any{
				"model":      "name",
				"dimensions": 1024,
			},
			want: true,
		},
		{
			name: "both are equal, but dimensions is json.Number type",
			initial: map[string]any{
				"model":      "name",
				"dimensions": 1024,
			},
			updated: map[string]any{
				"model":      "name",
				"dimensions": json.Number("1024"),
			},
			want: true,
		},
		{
			name: "both are equal, but weights ares of json.Number type",
			initial: map[string]any{
				"model":      "name",
				"dimensions": 1024,
				"weights": map[string]any{
					"image": 0.9,
				},
			},
			updated: map[string]any{
				"model":      "name",
				"dimensions": 1024,
				"weights": map[string]any{
					"image": json.Number("0.9"),
				},
			},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, deepEqualVectorizerSettings(tt.initial, tt.updated))
		})
	}
}

func TestValidatePropertyProcessing_EmptyConfigNormalized(t *testing.T) {
	searchable := true
	intPDT := newFakePrimitivePDT(schema.DataTypeInt)
	textPDT := newFakePrimitivePDT(schema.DataTypeText)

	t.Run("empty textAnalyzer on non-text property is accepted", func(t *testing.T) {
		prop := &models.Property{
			Name:            "count",
			IndexSearchable: &searchable,
			TextAnalyzer:    &models.TextAnalyzerConfig{},
		}
		err := validatePropertyProcessing(prop, intPDT, nil)
		require.NoError(t, err)
		assert.Nil(t, prop.TextAnalyzer, "empty config should be normalized to nil")
	})

	t.Run("empty textAnalyzer on text property is accepted", func(t *testing.T) {
		prop := &models.Property{
			Name:            "title",
			IndexSearchable: &searchable,
			TextAnalyzer:    &models.TextAnalyzerConfig{},
		}
		err := validatePropertyProcessing(prop, textPDT, nil)
		require.NoError(t, err)
		assert.Nil(t, prop.TextAnalyzer, "empty config should be normalized to nil")
	})

	t.Run("empty ignore list with asciiFold=false is normalized", func(t *testing.T) {
		prop := &models.Property{
			Name:            "title",
			IndexSearchable: &searchable,
			TextAnalyzer: &models.TextAnalyzerConfig{
				ASCIIFold:       false,
				ASCIIFoldIgnore: []string{},
			},
		}
		err := validatePropertyProcessing(prop, textPDT, nil)
		require.NoError(t, err)
		assert.Nil(t, prop.TextAnalyzer, "zero-value config should be normalized to nil")
	})

	t.Run("non-empty config is NOT normalized", func(t *testing.T) {
		prop := &models.Property{
			Name:            "title",
			IndexSearchable: &searchable,
			TextAnalyzer: &models.TextAnalyzerConfig{
				ASCIIFold: true,
			},
		}
		err := validatePropertyProcessing(prop, textPDT, nil)
		require.NoError(t, err)
		assert.NotNil(t, prop.TextAnalyzer, "active config should be preserved")
	})
}

func TestValidatePropertyProcessing_Tokenization(t *testing.T) {
	searchable := true
	pdt := newFakePrimitivePDT(schema.DataTypeText)

	tests := []struct {
		name         string
		tokenization string
		expectError  bool
	}{
		{
			name:         "word tokenization accepted",
			tokenization: models.PropertyTokenizationWord,
			expectError:  false,
		},
		{
			name:         "lowercase tokenization accepted",
			tokenization: models.PropertyTokenizationLowercase,
			expectError:  false,
		},
		{
			name:         "whitespace tokenization accepted",
			tokenization: models.PropertyTokenizationWhitespace,
			expectError:  false,
		},
		{
			name:         "field tokenization accepted",
			tokenization: models.PropertyTokenizationField,
			expectError:  false,
		},
		{
			name:         "trigram tokenization accepted",
			tokenization: models.PropertyTokenizationTrigram,
			expectError:  false,
		},
		{
			name:         "empty tokenization accepted",
			tokenization: "",
			expectError:  false,
		},
		{
			name:         "gse tokenization rejected",
			tokenization: models.PropertyTokenizationGse,
			expectError:  true,
		},
		{
			name:         "kagome_kr tokenization rejected",
			tokenization: models.PropertyTokenizationKagomeKr,
			expectError:  true,
		},
		{
			name:         "kagome_ja tokenization rejected",
			tokenization: models.PropertyTokenizationKagomeJa,
			expectError:  true,
		},
		{
			name:         "gse_ch tokenization rejected",
			tokenization: models.PropertyTokenizationGseCh,
			expectError:  true,
		},
		{
			name:         "unknown tokenization rejected",
			tokenization: "unknown",
			expectError:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prop := &models.Property{
				Name:            "test",
				Tokenization:    tt.tokenization,
				IndexSearchable: &searchable,
				TextAnalyzer: &models.TextAnalyzerConfig{
					ASCIIFold: true,
				},
			}
			err := validatePropertyProcessing(prop, pdt, nil)
			if tt.expectError {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "unsupported tokenization")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidatePropertyProcessing_ASCIIFoldIgnore(t *testing.T) {
	searchable := true
	pdt := newFakePrimitivePDT(schema.DataTypeText)

	tests := []struct {
		name        string
		ignore      []string
		expectError bool
	}{
		{
			name:        "single NFC character accepted",
			ignore:      []string{"é"},
			expectError: false,
		},
		{
			name:        "multiple single characters accepted",
			ignore:      []string{"é", "ñ", "ü"},
			expectError: false,
		},
		{
			name:        "NFD character normalized to single codepoint accepted",
			ignore:      []string{"e\u0301"}, // é in NFD form
			expectError: false,
		},
		{
			name:        "multi-character string rejected",
			ignore:      []string{"ab"},
			expectError: true,
		},
		{
			name:        "empty ignore list accepted",
			ignore:      nil,
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prop := &models.Property{
				Name:            "test",
				IndexSearchable: &searchable,
				TextAnalyzer: &models.TextAnalyzerConfig{
					ASCIIFold:       true,
					ASCIIFoldIgnore: tt.ignore,
				},
			}
			err := validatePropertyProcessing(prop, pdt, nil)
			if tt.expectError {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "single character")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidatePropertyProcessing_StopwordPreset(t *testing.T) {
	searchable := true
	pdt := newFakePrimitivePDT(schema.DataTypeText)

	t.Run("valid preset en is accepted", func(t *testing.T) {
		prop := &models.Property{
			Name:            "test",
			IndexSearchable: &searchable,
			Tokenization:    models.PropertyTokenizationWord,
			TextAnalyzer: &models.TextAnalyzerConfig{
				StopwordPreset: "en",
			},
		}
		err := validatePropertyProcessing(prop, pdt, nil)
		require.NoError(t, err)
	})

	t.Run("valid preset none is accepted", func(t *testing.T) {
		prop := &models.Property{
			Name:            "test",
			IndexSearchable: &searchable,
			Tokenization:    models.PropertyTokenizationWord,
			TextAnalyzer: &models.TextAnalyzerConfig{
				StopwordPreset: "none",
			},
		}
		err := validatePropertyProcessing(prop, pdt, nil)
		require.NoError(t, err)
	})

	t.Run("invalid preset is rejected", func(t *testing.T) {
		prop := &models.Property{
			Name:            "test",
			IndexSearchable: &searchable,
			Tokenization:    models.PropertyTokenizationWord,
			TextAnalyzer: &models.TextAnalyzerConfig{
				StopwordPreset: "invalid_language",
			},
		}
		err := validatePropertyProcessing(prop, pdt, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown stopword preset")
		assert.Contains(t, err.Error(), "invalid_language")
	})

	t.Run("empty preset is accepted and config normalized to nil", func(t *testing.T) {
		prop := &models.Property{
			Name:            "test",
			IndexSearchable: &searchable,
			Tokenization:    models.PropertyTokenizationWord,
			TextAnalyzer: &models.TextAnalyzerConfig{
				StopwordPreset: "",
			},
		}
		err := validatePropertyProcessing(prop, pdt, nil)
		require.NoError(t, err)
		assert.Nil(t, prop.TextAnalyzer, "empty stopwordPreset means empty config -> normalized to nil")
	})

	t.Run("stopwordPreset combined with asciiFold is accepted", func(t *testing.T) {
		prop := &models.Property{
			Name:            "test",
			IndexSearchable: &searchable,
			Tokenization:    models.PropertyTokenizationWord,
			TextAnalyzer: &models.TextAnalyzerConfig{
				ASCIIFold:      true,
				StopwordPreset: "en",
			},
		}
		err := validatePropertyProcessing(prop, pdt, nil)
		require.NoError(t, err)
	})

	t.Run("stopwordPreset only keeps config non-nil", func(t *testing.T) {
		prop := &models.Property{
			Name:            "test",
			IndexSearchable: &searchable,
			Tokenization:    models.PropertyTokenizationWord,
			TextAnalyzer: &models.TextAnalyzerConfig{
				StopwordPreset: "none",
			},
		}
		err := validatePropertyProcessing(prop, pdt, nil)
		require.NoError(t, err)
		require.NotNil(t, prop.TextAnalyzer, "config with stopwordPreset should not be normalized to nil")
		assert.Equal(t, "none", prop.TextAnalyzer.StopwordPreset)
	})

	t.Run("user-defined preset is accepted", func(t *testing.T) {
		userPresets := map[string][]string{
			"medical": {"patient", "diagnosis", "treatment"},
		}
		prop := &models.Property{
			Name:            "test",
			IndexSearchable: &searchable,
			Tokenization:    models.PropertyTokenizationWord,
			TextAnalyzer: &models.TextAnalyzerConfig{
				StopwordPreset: "medical",
			},
		}
		err := validatePropertyProcessing(prop, pdt, userPresets)
		require.NoError(t, err)
	})

	t.Run("unknown preset rejected even with user presets", func(t *testing.T) {
		userPresets := map[string][]string{
			"medical": {"patient", "diagnosis"},
		}
		prop := &models.Property{
			Name:            "test",
			IndexSearchable: &searchable,
			Tokenization:    models.PropertyTokenizationWord,
			TextAnalyzer: &models.TextAnalyzerConfig{
				StopwordPreset: "nonexistent",
			},
		}
		err := validatePropertyProcessing(prop, pdt, userPresets)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown stopword preset")
	})

	t.Run("stopwordPreset with non-word tokenization is rejected", func(t *testing.T) {
		for _, tok := range []string{
			models.PropertyTokenizationLowercase,
			models.PropertyTokenizationWhitespace,
			models.PropertyTokenizationField,
			models.PropertyTokenizationTrigram,
		} {
			t.Run(tok, func(t *testing.T) {
				prop := &models.Property{
					Name:            "test",
					IndexSearchable: &searchable,
					Tokenization:    tok,
					TextAnalyzer: &models.TextAnalyzerConfig{
						StopwordPreset: "en",
					},
				}
				err := validatePropertyProcessing(prop, pdt, nil)
				require.Error(t, err)
				assert.Contains(t, err.Error(), "stopwordPreset is only supported with tokenization")
			})
		}
	})
}

func TestValidateStopwordPresetsStillReferenced(t *testing.T) {
	propWithPreset := func(name, preset string) *models.Property {
		return &models.Property{
			Name:         name,
			Tokenization: models.PropertyTokenizationWord,
			TextAnalyzer: &models.TextAnalyzerConfig{StopwordPreset: preset},
		}
	}

	t.Run("removed preset still referenced by top-level property is rejected", func(t *testing.T) {
		props := []*models.Property{propWithPreset("title", "fr")}
		err := validateStopwordPresetsStillReferenced(props, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), `cannot remove preset "fr"`)
		assert.Contains(t, err.Error(), `property "title"`)
	})

	t.Run("removed preset replaced by built-in is rejected", func(t *testing.T) {
		// 'en' is built-in so even an empty updated map should be fine for it.
		props := []*models.Property{propWithPreset("title", "en")}
		err := validateStopwordPresetsStillReferenced(props, nil)
		require.NoError(t, err)
	})

	t.Run("preset still present in updated config is accepted", func(t *testing.T) {
		props := []*models.Property{propWithPreset("title", "fr")}
		updated := map[string][]string{"fr": {"le", "la"}}
		err := validateStopwordPresetsStillReferenced(props, updated)
		require.NoError(t, err)
	})

	t.Run("property with no stopwordPreset is ignored", func(t *testing.T) {
		props := []*models.Property{
			{Name: "title", Tokenization: models.PropertyTokenizationWord},
		}
		err := validateStopwordPresetsStillReferenced(props, nil)
		require.NoError(t, err)
	})

	t.Run("removed preset still referenced by nested property is rejected", func(t *testing.T) {
		props := []*models.Property{
			{
				Name: "doc",
				NestedProperties: []*models.NestedProperty{
					{
						Name:         "body",
						Tokenization: models.PropertyTokenizationWord,
						TextAnalyzer: &models.TextAnalyzerConfig{StopwordPreset: "fr"},
					},
				},
			},
		}
		err := validateStopwordPresetsStillReferenced(props, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), `cannot remove preset "fr"`)
		assert.Contains(t, err.Error(), `property "doc.body"`)
	})

	t.Run("removed preset still referenced by deeply nested property is rejected", func(t *testing.T) {
		props := []*models.Property{
			{
				Name: "doc",
				NestedProperties: []*models.NestedProperty{
					{
						Name: "section",
						NestedProperties: []*models.NestedProperty{
							{
								Name:         "title",
								Tokenization: models.PropertyTokenizationWord,
								TextAnalyzer: &models.TextAnalyzerConfig{StopwordPreset: "fr"},
							},
						},
					},
				},
			},
		}
		err := validateStopwordPresetsStillReferenced(props, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), `property "doc.section.title"`)
	})
}

func TestValidatePropertyProcessing_ASCIIFoldIgnoreRequiresFold(t *testing.T) {
	searchable := true
	pdt := newFakePrimitivePDT(schema.DataTypeText)

	t.Run("ignore with fold disabled is rejected", func(t *testing.T) {
		prop := &models.Property{
			Name:            "test",
			IndexSearchable: &searchable,
			TextAnalyzer: &models.TextAnalyzerConfig{
				ASCIIFold:       false,
				ASCIIFoldIgnore: []string{"é"},
			},
		}
		err := validatePropertyProcessing(prop, pdt, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "asciiFoldIgnore requires asciiFold to be enabled")
	})

	t.Run("ignore with fold enabled is accepted", func(t *testing.T) {
		prop := &models.Property{
			Name:            "test",
			IndexSearchable: &searchable,
			TextAnalyzer: &models.TextAnalyzerConfig{
				ASCIIFold:       true,
				ASCIIFoldIgnore: []string{"é"},
			},
		}
		err := validatePropertyProcessing(prop, pdt, nil)
		require.NoError(t, err)
	})
}

func TestManagerInternalClassWrites_ProposeOrigin(t *testing.T) {
	const origin = command.ClassUpdateOriginDropVectorFinalize
	newClass := func() *models.Class {
		return &models.Class{
			Class:             "C",
			Vectorizer:        "none",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}
	}
	tests := []struct {
		name   string
		method string
		args   []any
		write  func(m *Manager) error
	}{
		{
			name:   "update",
			method: "UpdateClass",
			args:   []any{mock.Anything, mock.Anything, origin, []string{command.ClassFieldUsingBlockMaxWAND}},
			write: func(m *Manager) error {
				return m.UpdateClassInternal(context.Background(), "C", newClass(), origin, command.ClassFieldUsingBlockMaxWAND)
			},
		},
		{
			name:   "replace",
			method: "ReplaceClass",
			args:   []any{mock.Anything, mock.Anything, origin},
			write: func(m *Manager) error {
				return m.ReplaceClassInternal(context.Background(), "C", newClass(), origin)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			initial := newClass()
			fakeSchemaManager.On("AddClass", initial, mock.Anything).Return(nil)
			fakeSchemaManager.On("ReadOnlyClass", initial.Class, mock.Anything).Return(initial)
			fakeSchemaManager.On(tt.method, tt.args...).Return(nil)
			_, _, err := handler.AddClass(context.Background(), nil, initial)
			require.NoError(t, err)

			require.NoError(t, tt.write(&Manager{Handler: *handler}))
			fakeSchemaManager.AssertExpectations(t)
		})
	}
}

func TestAddClass_ShardingConfigBounds(t *testing.T) {
	tests := []struct {
		name           string
		shardingConfig map[string]interface{}
		multiTenancy   bool
		wantErr        string
		wantVirtual    int
	}{
		{name: "defaults", wantVirtual: 128},
		{name: "virtualPerPhysical at max", shardingConfig: map[string]interface{}{"virtualPerPhysical": float64(1024)}, wantVirtual: 1024},
		{name: "total at max", shardingConfig: map[string]interface{}{"desiredCount": float64(512)}, wantVirtual: 1 << 16},
		{name: "multi-tenant", multiTenancy: true},
		{name: "virtualPerPhysical from the report", shardingConfig: map[string]interface{}{"virtualPerPhysical": float64(400_000)}, wantErr: "virtualPerPhysical must be between 1 and 1024"},
		{name: "virtualPerPhysical over max", shardingConfig: map[string]interface{}{"virtualPerPhysical": float64(1025)}, wantErr: "virtualPerPhysical must be between 1 and 1024"},
		{name: "virtualPerPhysical 0", shardingConfig: map[string]interface{}{"virtualPerPhysical": float64(0)}, wantErr: "virtualPerPhysical must be between 1 and 1024"},
		{name: "virtualPerPhysical negative", shardingConfig: map[string]interface{}{"virtualPerPhysical": float64(-1)}, wantErr: "virtualPerPhysical must be between 1 and 1024"},
		{name: "desiredCount 0", shardingConfig: map[string]interface{}{"desiredCount": float64(0)}, wantErr: "desiredCount must be between 1 and 512"},
		{name: "desiredCount over max", shardingConfig: map[string]interface{}{"desiredCount": float64(513), "virtualPerPhysical": float64(1)}, wantErr: "desiredCount must be between 1 and 512"},
		{name: "huge desiredCount", shardingConfig: map[string]interface{}{"desiredCount": float64(1e12)}, wantErr: "desiredCount must be between 1 and 512"},
		{name: "total over max", shardingConfig: map[string]interface{}{"desiredCount": float64(512), "virtualPerPhysical": float64(129)}, wantErr: "must not exceed 65536"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, fakeMgr := newTestHandler(t, &fakeDB{})
			handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)

			var state *sharding.State
			fakeMgr.On("AddClass", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				state = args.Get(1).(*sharding.State)
			}).Return(nil).Maybe()

			class := &models.Class{
				Class:             "ShardingBounds",
				Vectorizer:        "none",
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			if tt.shardingConfig != nil {
				class.ShardingConfig = tt.shardingConfig
			}
			if tt.multiTenancy {
				class.MultiTenancyConfig = &models.MultiTenancyConfig{Enabled: true}
			}

			_, _, err := handler.AddClass(context.Background(), nil, class)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				fakeMgr.AssertNotCalled(t, "AddClass", mock.Anything, mock.Anything)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, state)
			assert.Len(t, state.Virtual, tt.wantVirtual)
		})
	}
}

func Test_UpdateClass_ValidatesClassLevelModuleSettings(t *testing.T) {
	const hnswT = vectorindex.VectorIndexTypeHNSW
	moduleSettings := func(module string, baseURL any) map[string]any {
		return map[string]any{module: map[string]any{"baseURL": baseURL}}
	}
	withModuleConfig := func(class *models.Class, moduleConfig map[string]any) *models.Class {
		class.ModuleConfig = moduleConfig
		return class
	}
	withDescription := func(class *models.Class, description string) *models.Class {
		class.Description = description
		return class
	}
	noneVectorizer := func() *models.Class {
		return &models.Class{
			Class: "Doc", Vectorizer: "none", VectorIndexType: hnswT,
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}
	}
	vectorizer := func() *models.Class {
		return &models.Class{
			Class: "Doc", Vectorizer: "text2vec-a", VectorIndexType: hnswT,
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}
	}
	vectorless := func() *models.Class {
		return &models.Class{Class: "Doc", ReplicationConfig: &models.ReplicationConfig{Factor: 1}}
	}
	namedVectors := func() *models.Class {
		return &models.Class{
			Class: "Doc",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": {Vectorizer: map[string]any{"none": map[string]any{}}, VectorIndexType: hnswT},
			},
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}
	}

	tests := []struct {
		name    string
		initial *models.Class
		// skipCreate stores initial without AddClass, which would reject its module settings.
		skipCreate    bool
		update        *models.Class
		expectedError string
		wantValidated []string
	}{
		{
			name:          "none vectorizer, invalid generative settings",
			initial:       withModuleConfig(noneVectorizer(), moduleSettings("generative-a", "https://a.example.com")),
			update:        withModuleConfig(noneVectorizer(), moduleSettings("generative-a", 42)),
			expectedError: "module 'generative-a': baseURL must be a string, got int",
			wantValidated: []string{"generative-a/"},
		},
		{
			name:          "none vectorizer, added reranker with invalid settings",
			initial:       withModuleConfig(noneVectorizer(), moduleSettings("generative-a", "https://a.example.com")),
			update:        withModuleConfig(noneVectorizer(), moduleSettings("reranker-a", 42)),
			expectedError: "module 'reranker-a': baseURL must be a string, got int",
			wantValidated: []string{"reranker-a/"},
		},
		{
			name:          "vector-less class, invalid generative settings",
			initial:       withModuleConfig(vectorless(), moduleSettings("generative-a", "https://a.example.com")),
			update:        withModuleConfig(vectorless(), moduleSettings("generative-a", 42)),
			expectedError: "module 'generative-a': baseURL must be a string, got int",
			wantValidated: []string{"generative-a/"},
		},
		{
			name:          "named vectors, invalid generative settings",
			initial:       withModuleConfig(namedVectors(), moduleSettings("generative-a", "https://a.example.com")),
			update:        withModuleConfig(namedVectors(), moduleSettings("generative-a", 42)),
			expectedError: "module 'generative-a': baseURL must be a string, got int",
			wantValidated: []string{"generative-a/"},
		},
		{
			name:          "named vectors, valid generative settings",
			initial:       withModuleConfig(namedVectors(), moduleSettings("generative-a", "https://a.example.com")),
			update:        withModuleConfig(namedVectors(), moduleSettings("generative-a", "https://b.example.com")),
			wantValidated: []string{"generative-a/"},
		},
		{
			name:          "none vectorizer, valid reranker settings changed",
			initial:       withModuleConfig(noneVectorizer(), moduleSettings("reranker-a", "https://a.example.com")),
			update:        withModuleConfig(noneVectorizer(), moduleSettings("reranker-a", "https://b.example.com")),
			wantValidated: []string{"reranker-a/"},
		},
		{
			name:          "none vectorizer, generative module replaced by one with invalid settings",
			initial:       withModuleConfig(noneVectorizer(), moduleSettings("generative-a", "https://a.example.com")),
			update:        withModuleConfig(noneVectorizer(), moduleSettings("generative-b", 42)),
			expectedError: "module 'generative-b': baseURL must be a string, got int",
			wantValidated: []string{"generative-b/"},
		},
		{
			name:    "none vectorizer, update removes the generative settings",
			initial: withModuleConfig(noneVectorizer(), moduleSettings("generative-a", "https://a.example.com")),
			update:  noneVectorizer(),
		},
		{
			name:       "stored invalid generative settings, update changes only the description",
			initial:    withModuleConfig(vectorless(), moduleSettings("generative-a", 42)),
			skipCreate: true,
			update:     withDescription(withModuleConfig(vectorless(), moduleSettings("generative-a", 42)), "changed"),
		},
		{
			name: "stored invalid reranker settings, update changes only the generative settings",
			initial: withModuleConfig(vectorless(), map[string]any{
				"generative-a": map[string]any{"baseURL": "https://a.example.com"},
				"reranker-a":   map[string]any{"baseURL": 42},
			}),
			skipCreate: true,
			update: withModuleConfig(vectorless(), map[string]any{
				"generative-a": map[string]any{"baseURL": "https://b.example.com"},
				"reranker-a":   map[string]any{"baseURL": 42},
			}),
			wantValidated: []string{"generative-a/"},
		},
		{
			name:          "stored invalid generative settings, update replaces them with valid ones",
			initial:       withModuleConfig(vectorless(), moduleSettings("generative-a", 42)),
			skipCreate:    true,
			update:        withModuleConfig(vectorless(), moduleSettings("generative-a", "https://b.example.com")),
			wantValidated: []string{"generative-a/"},
		},
		{
			name: "stored invalid generative baseURL, update changes another setting of the module",
			initial: withModuleConfig(vectorless(), map[string]any{
				"generative-a": map[string]any{"baseURL": 42, "model": "m1"},
			}),
			skipCreate: true,
			update: withModuleConfig(vectorless(), map[string]any{
				"generative-a": map[string]any{"baseURL": 42, "model": "m2"},
			}),
			expectedError: "module 'generative-a': baseURL must be a string, got int",
			wantValidated: []string{"generative-a/"},
		},
		{
			name: "vectorizer settings unchanged, only the generative settings are validated",
			initial: withModuleConfig(vectorizer(), map[string]any{
				"text2vec-a":   map[string]any{"baseURL": "https://a.example.com"},
				"generative-a": map[string]any{"baseURL": "https://a.example.com"},
			}),
			update: withModuleConfig(vectorizer(), map[string]any{
				"text2vec-a":   map[string]any{"baseURL": "https://a.example.com"},
				"generative-a": map[string]any{"baseURL": "https://b.example.com"},
			}),
			wantValidated: []string{"generative-a/"},
		},
		{
			name:    "vectorizer settings changed, not validated here and rejected as immutable",
			initial: withModuleConfig(vectorizer(), moduleSettings("text2vec-a", "https://a.example.com")),
			update:  withModuleConfig(vectorizer(), moduleSettings("text2vec-a", 42)),
			expectedError: "parse class update: can only update generative and reranker module configs, " +
				"or settings the module allows to change. Got: text2vec-a for class: Doc",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			moduleConfig := &baseURLCheckingModuleConfig{}
			handler, fakeSchemaManager := newTestHandlerWithModules(t, &fakeDB{}, fakeModulesProvider{},
				moduleConfig, &fakeVectorizerValidator{valid: []string{"text2vec-a"}})
			store := NewFakeStore()
			store.parser = handler.parser

			fakeSchemaManager.On("AddClass", test.initial, mock.Anything).Return(nil)
			fakeSchemaManager.On("UpdateClass", mock.Anything, mock.Anything, command.ClassUpdateOriginUser).Return(nil)
			fakeSchemaManager.On("ReadOnlyClassesFromLeader", mock.Anything).Return(map[string]versioned.Class{}, nil).Maybe()
			fakeSchemaManager.On("ReadOnlyClass", test.initial.Class, mock.Anything).Return(test.initial)
			fakeSchemaManager.On("CopyShardingState", mock.Anything).Return(&sharding.State{}, nil).Maybe()
			if test.skipCreate {
				require.NoError(t, handler.parser.ParseClass(test.initial))
			} else {
				_, _, err := handler.AddClass(ctx, nil, test.initial)
				require.NoError(t, err)
			}
			store.AddClass(test.initial)

			err := handler.UpdateClass(ctx, nil, test.initial.Class, test.update)
			if err == nil {
				err = store.UpdateClass(test.update)
			}
			require.Equal(t, test.wantValidated, moduleConfig.validated)
			if test.expectedError == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, test.expectedError)
		})
	}
}

// baseURLCheckingModuleConfig rejects a class-level module setting baseURL that is not a string.
type baseURLCheckingModuleConfig struct {
	fakeModuleConfig
	// validated lists the ValidateModuleConfig calls as "module/targetVector".
	validated []string
}

func (f *baseURLCheckingModuleConfig) SetClassDefaults(class *models.Class) {}

func (f *baseURLCheckingModuleConfig) ValidateClass(ctx context.Context, class *models.Class) error {
	moduleConfig, _ := class.ModuleConfig.(map[string]any)
	for module := range moduleConfig {
		if err := checkBaseURL(class, module); err != nil {
			return err
		}
	}
	return nil
}

func (f *baseURLCheckingModuleConfig) ValidateModuleConfig(ctx context.Context, class *models.Class,
	moduleName, targetVector string,
) error {
	f.validated = append(f.validated, moduleName+"/"+targetVector)
	if targetVector != "" {
		return nil
	}
	return checkBaseURL(class, moduleName)
}

func checkBaseURL(class *models.Class, moduleName string) error {
	moduleConfig, _ := class.ModuleConfig.(map[string]any)
	settings, _ := moduleConfig[moduleName].(map[string]any)
	if baseURL, ok := settings["baseURL"]; ok {
		if _, ok := baseURL.(string); !ok {
			return fmt.Errorf("module '%s': baseURL must be a string, got %T", moduleName, baseURL)
		}
	}
	return nil
}
