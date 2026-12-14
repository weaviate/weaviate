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
	"math"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/models"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	clustermocks "github.com/weaviate/weaviate/usecases/cluster/mocks"
	"github.com/weaviate/weaviate/usecases/sharding"
	shardingConfig "github.com/weaviate/weaviate/usecases/sharding/config"
)

var hnswBoundsShapes = []struct {
	name  string
	class func(hnswConfig map[string]interface{}) *models.Class
}{
	{
		name: "named vector",
		class: func(cfg map[string]interface{}) *models.Class {
			return &models.Class{
				Class: "HnswBounds",
				VectorConfig: map[string]models.VectorConfig{
					"vec": {
						VectorIndexType:   "hnsw",
						Vectorizer:        map[string]interface{}{"none": nil},
						VectorIndexConfig: cfg,
					},
				},
			}
		},
	},
	{
		name: "legacy config",
		class: func(cfg map[string]interface{}) *models.Class {
			return &models.Class{
				Class:             "HnswBounds",
				Vectorizer:        "none",
				VectorIndexType:   "hnsw",
				VectorIndexConfig: cfg,
			}
		},
	},
	{
		name: "dynamic hnsw arm",
		class: func(cfg map[string]interface{}) *models.Class {
			return &models.Class{
				Class: "HnswBounds",
				VectorConfig: map[string]models.VectorConfig{
					"vec": {
						VectorIndexType:   "dynamic",
						Vectorizer:        map[string]interface{}{"none": nil},
						VectorIndexConfig: map[string]interface{}{"hnsw": cfg},
					},
				},
			}
		},
	},
}

// the placeholder keeps the legacy shape from counting as "no config given"
func hnswBoundsCfg(fields map[string]interface{}) map[string]interface{} {
	cfg := map[string]interface{}{"maxConnections": float64(32)}
	for k, v := range fields {
		cfg[k] = v
	}
	return cfg
}

func newHnswBoundsHandler(t *testing.T) *Handler {
	t.Helper()
	handler := newTestHandlerWithRealVectorConfigParser(t)
	handler.asyncIndexingEnabled = true // the dynamic index requires it
	return handler
}

func TestHnswSearchAndBuildBoundsOnSchemaWrites(t *testing.T) {
	maxEF := float64(enthnsw.MaximumEF)
	maxEFC := float64(enthnsw.MaximumEFConstruction)

	tests := []struct {
		name       string
		fields     map[string]interface{}
		wantErr    string
		createOnly bool // immutable field
	}{
		{name: "defaults", fields: nil},
		{name: "ef auto", fields: map[string]interface{}{"ef": float64(-1)}},
		{name: "ef at the limit", fields: map[string]interface{}{"ef": maxEF}},
		{name: "ef above the limit", fields: map[string]interface{}{"ef": maxEF + 1}, wantErr: "ef is"},
		{name: "ef one hundred million", fields: map[string]interface{}{"ef": float64(100_000_000)}, wantErr: "ef is"},
		{name: "ef INT_MAX", fields: map[string]interface{}{"ef": float64(math.MaxInt32)}, wantErr: "ef is"},
		{name: "dynamicEfMin at the limit", fields: map[string]interface{}{"dynamicEfMin": maxEF, "dynamicEfMax": maxEF}},
		{name: "dynamicEfMin above the limit", fields: map[string]interface{}{"dynamicEfMin": maxEF + 1}, wantErr: "dynamicEfMin"},
		{name: "dynamicEfMax at the limit", fields: map[string]interface{}{"dynamicEfMax": maxEF}},
		{name: "dynamicEfMax above the limit", fields: map[string]interface{}{"dynamicEfMax": maxEF + 1}, wantErr: "dynamicEfMax"},
		{
			name:    "huge dynamicEfFactor with huge dynamicEfMax",
			fields:  map[string]interface{}{"dynamicEfFactor": float64(1_000_000), "dynamicEfMax": float64(1e12)},
			wantErr: "dynamicEfMax",
		},
		{name: "huge dynamicEfFactor alone is clamped by dynamicEfMax", fields: map[string]interface{}{"dynamicEfFactor": float64(1_000_000)}},
		{name: "efConstruction at the limit", fields: map[string]interface{}{"efConstruction": maxEFC}, createOnly: true},
		{name: "efConstruction above the limit", fields: map[string]interface{}{"efConstruction": maxEFC + 1}, wantErr: "efConstruction", createOnly: true},
		{name: "efConstruction one hundred million", fields: map[string]interface{}{"efConstruction": float64(100_000_000)}, wantErr: "efConstruction", createOnly: true},
		{
			name: "every field at once names every field",
			fields: map[string]interface{}{
				"ef": float64(100_000_000), "dynamicEfMin": float64(100_000_000), "dynamicEfMax": float64(100_000_000),
			},
			wantErr: "dynamicEfMin",
		},
	}

	for _, shape := range hnswBoundsShapes {
		for _, tt := range tests {
			t.Run(shape.name+"/"+tt.name, func(t *testing.T) {
				handler := newHnswBoundsHandler(t)
				class := shape.class(hnswBoundsCfg(tt.fields))

				check := func(t *testing.T, err error) {
					t.Helper()
					if tt.wantErr != "" {
						require.ErrorContains(t, err, tt.wantErr)
						return
					}
					require.NoError(t, err)
				}

				t.Run("create", func(t *testing.T) {
					check(t, handler.validateVectorSettingsAgainst(class, nil))
				})

				if !tt.createOnly {
					t.Run("update", func(t *testing.T) {
						initial := shape.class(hnswBoundsCfg(nil))
						check(t, handler.validateVectorSettingsAgainst(class, initial))
					})
				}

				t.Run("restore accepts persisted state", func(t *testing.T) {
					require.NoError(t, handler.validateVectorSettingsFor(class, nil, true))
				})
			})
		}
	}
}

func TestHnswBoundsErrorNamesEveryField(t *testing.T) {
	handler := newHnswBoundsHandler(t)
	class := hnswBoundsShapes[0].class(hnswBoundsCfg(map[string]interface{}{
		"ef":             float64(100_000_000),
		"efConstruction": float64(100_000_000),
		"dynamicEfMin":   float64(100_000_000),
		"dynamicEfMax":   float64(100_000_000),
	}))
	err := handler.validateVectorSettingsAgainst(class, nil)
	require.Error(t, err)
	for _, field := range []string{"ef is", "efConstruction is", "dynamicEfMin is", "dynamicEfMax is", `target vector "vec"`} {
		require.ErrorContains(t, err, field)
	}
}

func TestHnswBoundsGrandfatherExistingClass(t *testing.T) {
	const stored = float64(100_000_000)

	tests := []struct {
		name    string
		initial map[string]interface{}
		updated map[string]interface{}
		wantErr string
	}{
		{
			name:    "unchanged oversized ef with an unrelated edit",
			initial: map[string]interface{}{"ef": stored},
			updated: map[string]interface{}{"ef": stored, "flatSearchCutoff": float64(1)},
		},
		{
			name:    "oversized ef lowered but still above the limit",
			initial: map[string]interface{}{"ef": stored},
			updated: map[string]interface{}{"ef": stored / 2},
		},
		{
			name:    "oversized ef lowered into range",
			initial: map[string]interface{}{"ef": stored},
			updated: map[string]interface{}{"ef": float64(200)},
		},
		{
			name:    "oversized ef raised further",
			initial: map[string]interface{}{"ef": stored},
			updated: map[string]interface{}{"ef": stored + 1},
			wantErr: "ef is",
		},
		{
			name:    "oversized ef kept, dynamicEfMax newly oversized",
			initial: map[string]interface{}{"ef": stored},
			updated: map[string]interface{}{"ef": stored, "dynamicEfMax": stored},
			wantErr: "dynamicEfMax",
		},
		{
			name:    "oversized dynamicEfMin and dynamicEfMax unchanged",
			initial: map[string]interface{}{"dynamicEfMin": stored, "dynamicEfMax": stored},
			updated: map[string]interface{}{"dynamicEfMin": stored, "dynamicEfMax": stored, "ef": float64(64)},
		},
		{
			name:    "oversized immutable efConstruction does not block an ef edit",
			initial: map[string]interface{}{"efConstruction": stored},
			updated: map[string]interface{}{"efConstruction": stored, "ef": float64(64)},
		},
		{
			name:    "oversized efConstruction does not excuse a new oversized ef",
			initial: map[string]interface{}{"efConstruction": stored},
			updated: map[string]interface{}{"efConstruction": stored, "ef": stored},
			wantErr: "ef is",
		},
	}

	for _, shape := range hnswBoundsShapes {
		for _, tt := range tests {
			t.Run(shape.name+"/"+tt.name, func(t *testing.T) {
				handler := newHnswBoundsHandler(t)
				initial := shape.class(hnswBoundsCfg(tt.initial))
				updated := shape.class(hnswBoundsCfg(tt.updated))

				require.Error(t, handler.validateVectorSettingsAgainst(initial, nil),
					"the stored class must be one that create now refuses")

				err := handler.validateVectorSettingsAgainst(updated, initial)
				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr)
					return
				}
				require.NoError(t, err)
			})
		}
	}

	t.Run("a vector added next to a grandfathered one is judged as new", func(t *testing.T) {
		handler := newHnswBoundsHandler(t)
		named := func(cfg map[string]interface{}) models.VectorConfig {
			return models.VectorConfig{
				VectorIndexType:   "hnsw",
				Vectorizer:        map[string]interface{}{"none": nil},
				VectorIndexConfig: cfg,
			}
		}
		oversized := hnswBoundsCfg(map[string]interface{}{"ef": stored})
		initial := &models.Class{Class: "HnswBounds", VectorConfig: map[string]models.VectorConfig{"old": named(oversized)}}
		updated := &models.Class{Class: "HnswBounds", VectorConfig: map[string]models.VectorConfig{
			"old": named(oversized), "added": named(oversized),
		}}
		err := handler.validateVectorSettingsAgainst(updated, initial)
		require.ErrorContains(t, err, `target vector "added"`)
		require.NotContains(t, err.Error(), `target vector "old"`)
	})
}

func TestRestoreClassSkipsHnswBounds(t *testing.T) {
	for _, shape := range hnswBoundsShapes {
		t.Run(shape.name, func(t *testing.T) {
			class := shape.class(hnswBoundsCfg(map[string]interface{}{
				"ef": float64(100_000_000), "efConstruction": float64(100_000_000),
			}))
			handler := newHnswBoundsHandler(t)
			require.ErrorContains(t, handler.validateVectorSettingsAgainst(class, nil), "efConstruction")

			schemaBytes, err := json.Marshal(class)
			require.NoError(t, err)
			shardingCfg, err := shardingConfig.ParseConfig(nil, 1)
			require.NoError(t, err)
			nodes := clustermocks.NewMockNodeSelector("node1")
			shardingState, err := sharding.InitState(class.Class, shardingCfg, nodes.LocalName(), nodes.StorageCandidates(), 1, false)
			require.NoError(t, err)
			shardingBytes, err := shardingState.JSON()
			require.NoError(t, err)

			manager := handler.schemaManager.(*fakeSchemaManager)
			expectRestoreTargetFree(manager)
			manager.On("RestoreClass", mock.Anything, mock.Anything).Return(nil)
			descriptor := backup.ClassDescriptor{Name: class.Class, Schema: schemaBytes, ShardingState: shardingBytes}
			require.NoError(t, handler.RestoreClass(context.Background(), &descriptor, map[string]string{}, false, false))
			manager.AssertExpectations(t)
		})
	}
}
