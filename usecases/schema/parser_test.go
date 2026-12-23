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
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/vectorindex"
	enthfresh "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/fakes"
	"github.com/weaviate/weaviate/usecases/sharding/config"
)

const hnswT = vectorindex.VectorIndexTypeHNSW

func TestParser(t *testing.T) {
	cs := fakes.NewFakeClusterState()
	p := NewParser(cs, dummyParseVectorConfig, fakeValidator{}, fakeModulesProvider{}, nil, nil)

	sc := config.Config{DesiredCount: 1, VirtualPerPhysical: 128, ActualCount: 1, DesiredVirtualCount: 128, Key: "_id", Strategy: "hash", Function: "murmur3"}
	vic := enthnsw.NewDefaultUserConfig()
	emptyMap := map[string]interface{}{}
	valueMap := map[string]interface{}{"something": emptyMap}

	testCases := []struct {
		name     string
		old      *models.Class
		update   *models.Class
		expected *models.Class
		error    bool
	}{
		{
			name:     "update description",
			old:      &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: enthnsw.NewDefaultUserConfig(), ShardingConfig: sc},
			update:   &models.Class{Class: "Test", Description: "NEW", VectorIndexType: hnswT, VectorIndexConfig: enthnsw.NewDefaultUserConfig()},
			expected: &models.Class{Class: "Test", Description: "NEW", VectorIndexType: hnswT, VectorIndexConfig: enthnsw.NewDefaultUserConfig(), ShardingConfig: sc},
			error:    false,
		},
		{
			name:     "update generative module - previously not configured",
			old:      &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc},
			update:   &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ModuleConfig: map[string]interface{}{"generative-madeup": emptyMap}},
			expected: &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"generative-madeup": emptyMap}},
			error:    false,
		},
		{
			name:     "update generative module - previously not configured, other modules present",
			old:      &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"text2vec-random": emptyMap}},
			update:   &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ModuleConfig: map[string]interface{}{"generative-madeup": emptyMap}},
			expected: &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"generative-madeup": emptyMap, "text2vec-random": emptyMap}},
			error:    false,
		},
		{
			name:     "update generative module - previously not configured, other generative module present",
			old:      &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"generative-random": emptyMap}},
			update:   &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ModuleConfig: map[string]interface{}{"generative-madeup": emptyMap}},
			expected: &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"generative-madeup": emptyMap}},
			error:    false,
		},
		{
			name:     "update reranker module - previously not configured",
			old:      &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc},
			update:   &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ModuleConfig: map[string]interface{}{"reranker-madeup": emptyMap}},
			expected: &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"reranker-madeup": emptyMap}},
			error:    false,
		},
		{
			name:     "update reranker module - previously not configured, other modules present",
			old:      &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"text2vec-random": emptyMap}},
			update:   &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ModuleConfig: map[string]interface{}{"reranker-madeup": emptyMap}},
			expected: &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"reranker-madeup": emptyMap, "text2vec-random": emptyMap}},
			error:    false,
		},
		{
			name:     "update reranker module - previously not configured, other generative module present",
			old:      &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"reranker-random": emptyMap, "generative-random": emptyMap}},
			update:   &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ModuleConfig: map[string]interface{}{"reranker-madeup": emptyMap}},
			expected: &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"reranker-madeup": emptyMap, "generative-random": emptyMap}},
			error:    false,
		},
		{
			name:     "update reranker and generative module - previously not configured, other text2vec module present",
			old:      &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"reranker-random": emptyMap, "generative-random": emptyMap, "text2vec-random": emptyMap}},
			update:   &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ModuleConfig: map[string]interface{}{"reranker-madeup": emptyMap, "generative-madeup": emptyMap}},
			expected: &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"reranker-madeup": emptyMap, "generative-madeup": emptyMap, "text2vec-random": emptyMap}},
			error:    false,
		},
		{
			name:     "update text2vec - previously not configured, add a new vector index",
			old:      &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc},
			update:   &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ModuleConfig: map[string]interface{}{"text2vec-random": emptyMap}},
			expected: &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"text2vec-random": emptyMap}},
			error:    false,
		},
		{
			name:   "update text2vec - previously differently configured => error",
			old:    &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"text2vec-random": valueMap}},
			update: &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ModuleConfig: map[string]interface{}{"text2vec-random": emptyMap}},
			error:  true,
		},
		{
			name:     "update text2vec - other modules present => error",
			old:      &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"generative-random": valueMap}},
			update:   &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ModuleConfig: map[string]interface{}{"text2vec-random": emptyMap, "generative-random": valueMap}},
			expected: &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"text2vec-random": emptyMap, "generative-random": valueMap}},
			error:    false,
		},
		{
			name:     "update with same text2vec config",
			old:      &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"text2vec-random": valueMap}},
			update:   &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ModuleConfig: map[string]interface{}{"text2vec-random": valueMap}},
			expected: &models.Class{Class: "Test", VectorIndexType: hnswT, VectorIndexConfig: vic, ShardingConfig: sc, ModuleConfig: map[string]interface{}{"text2vec-random": valueMap}},
			error:    false,
		},
	}

	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			update, err := p.ParseClassUpdate(test.old, test.update)
			if test.error {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, test.expected.Description, update.Description)
				require.Equal(t, test.expected.ModuleConfig, update.ModuleConfig)
			}
		})
	}
}

func TestPropertyProcessingImmutability(t *testing.T) {
	vTrue := true
	p := NewParser(fakes.NewFakeClusterState(), dummyParseVectorConfig, fakeValidator{}, fakeModulesProvider{}, nil, nil)

	baseProp := func(proc *models.TextAnalyzerConfig) *models.Property {
		return &models.Property{
			Name:            "title",
			DataType:        []string{"text"},
			Tokenization:    "word",
			IndexFilterable: &vTrue,
			IndexSearchable: &vTrue,
			TextAnalyzer:    proc,
		}
	}

	sc := config.Config{DesiredCount: 1, VirtualPerPhysical: 128, ActualCount: 1, DesiredVirtualCount: 128, Key: "_id", Strategy: "hash", Function: "murmur3"}
	vic := enthnsw.NewDefaultUserConfig()

	tests := []struct {
		name        string
		existing    *models.TextAnalyzerConfig
		updated     *models.TextAnalyzerConfig
		expectError bool
	}{
		{
			name:        "no change - both nil",
			existing:    nil,
			updated:     nil,
			expectError: false,
		},
		{
			name:        "no change - both asciiFold true",
			existing:    &models.TextAnalyzerConfig{ASCIIFold: true},
			updated:     &models.TextAnalyzerConfig{ASCIIFold: true},
			expectError: false,
		},
		{
			name:        "no change - both asciiFold false",
			existing:    &models.TextAnalyzerConfig{ASCIIFold: false},
			updated:     &models.TextAnalyzerConfig{ASCIIFold: false},
			expectError: false,
		},
		{
			name:        "change asciiFold false to true",
			existing:    &models.TextAnalyzerConfig{ASCIIFold: false},
			updated:     &models.TextAnalyzerConfig{ASCIIFold: true},
			expectError: true,
		},
		{
			name:        "change asciiFold true to false",
			existing:    &models.TextAnalyzerConfig{ASCIIFold: true},
			updated:     &models.TextAnalyzerConfig{ASCIIFold: false},
			expectError: true,
		},
		{
			name:        "add processing where none existed",
			existing:    nil,
			updated:     &models.TextAnalyzerConfig{ASCIIFold: true},
			expectError: true,
		},
		{
			name:        "remove processing",
			existing:    &models.TextAnalyzerConfig{ASCIIFold: true},
			updated:     nil,
			expectError: true,
		},
		{
			name:        "update asciiFoldIgnore is blocked",
			existing:    &models.TextAnalyzerConfig{ASCIIFold: true, ASCIIFoldIgnore: []string{"é"}},
			updated:     &models.TextAnalyzerConfig{ASCIIFold: true, ASCIIFoldIgnore: []string{"é", "ñ"}},
			expectError: true,
		},
		{
			name:        "add asciiFoldIgnore is blocked",
			existing:    &models.TextAnalyzerConfig{ASCIIFold: true},
			updated:     &models.TextAnalyzerConfig{ASCIIFold: true, ASCIIFoldIgnore: []string{"é"}},
			expectError: true,
		},
		{
			name:        "remove asciiFoldIgnore is blocked",
			existing:    &models.TextAnalyzerConfig{ASCIIFold: true, ASCIIFoldIgnore: []string{"é"}},
			updated:     &models.TextAnalyzerConfig{ASCIIFold: true},
			expectError: true,
		},
		{
			name:        "change asciiFold while changing ignore is still blocked",
			existing:    &models.TextAnalyzerConfig{ASCIIFold: true, ASCIIFoldIgnore: []string{"é"}},
			updated:     &models.TextAnalyzerConfig{ASCIIFold: false, ASCIIFoldIgnore: []string{"é"}},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			old := &models.Class{
				Class:             "Test",
				VectorIndexType:   hnswT,
				VectorIndexConfig: vic,
				ShardingConfig:    sc,
				Properties:        []*models.Property{baseProp(tt.existing)},
			}
			update := &models.Class{
				Class:             "Test",
				VectorIndexType:   hnswT,
				VectorIndexConfig: vic,
				Properties:        []*models.Property{baseProp(tt.updated)},
			}
			_, err := p.ParseClassUpdate(old, update)
			if tt.expectError {
				require.Error(t, err, "expected error for: %s", tt.name)
				require.ErrorIs(t, err, errPropertiesUpdatedInClassUpdate)
			} else {
				require.NoError(t, err, "unexpected error for: %s", tt.name)
			}
		})
	}
}

func Test_asMap(t *testing.T) {
	t.Run("not nil", func(t *testing.T) {
		m, err := propertyAsMap(&models.Property{
			Name:        "name",
			Description: "description",
			DataType:    []string{"object"},
			NestedProperties: []*models.NestedProperty{{
				Name:        "nested",
				Description: "nested description",
				DataType:    []string{"text"},
			}},
		})
		require.NotNil(t, m)
		require.Nil(t, err)

		_, ok := m["description"]
		require.False(t, ok)

		nps, ok := m["nestedProperties"].([]map[string]any)
		require.True(t, ok)
		require.Len(t, nps, 1)

		_, ok = nps[0]["description"]
		require.False(t, ok)
	})
}

type fakeModulesProvider struct{}

func (m fakeModulesProvider) IsReranker(name string) bool {
	return strings.Contains(name, "reranker")
}

func (m fakeModulesProvider) IsGenerative(name string) bool {
	return strings.Contains(name, "generative")
}

func (m fakeModulesProvider) IsMultiVector(name string) bool {
	return strings.Contains(name, "colbert")
}

func (m fakeModulesProvider) HasModule(name string) bool {
	return name == "none" || strings.Contains(name, "colbert") || strings.Contains(name, "text2vec") || strings.Contains(name, "multi2vec") ||
		m.IsGenerative(name) || m.IsReranker(name) || strings.HasPrefix(name, "my-module")
}

func (m fakeModulesProvider) MigrateVectorizerSettings(any, any) bool {
	return false
}

func (m fakeModulesProvider) MutableSettings(string, map[string]any, map[string]any) bool {
	return false
}

func TestParserDefaultShardingCount(t *testing.T) {
	t.Run("zero means use node count", func(t *testing.T) {
		cs := fakes.NewFakeClusterState()
		dsc := configRuntime.NewDynamicValue(0)
		p := NewParser(cs, dummyParseVectorConfig, fakeValidator{}, fakeModulesProvider{}, nil, dsc)

		class := &models.Class{Class: "Test", VectorIndexType: hnswT}
		err := p.ParseClass(class)
		require.NoError(t, err)

		sc := class.ShardingConfig.(config.Config)
		require.Equal(t, cs.NodeCount(), sc.DesiredCount)
	})

	t.Run("override with 12", func(t *testing.T) {
		cs := fakes.NewFakeClusterState()
		dsc := configRuntime.NewDynamicValue(12)
		p := NewParser(cs, dummyParseVectorConfig, fakeValidator{}, fakeModulesProvider{}, nil, dsc)

		class := &models.Class{Class: "Test", VectorIndexType: hnswT}
		err := p.ParseClass(class)
		require.NoError(t, err)

		sc := class.ShardingConfig.(config.Config)
		require.Equal(t, 12, sc.DesiredCount)
	})

	t.Run("user explicit desiredCount wins over override", func(t *testing.T) {
		cs := fakes.NewFakeClusterState()
		dsc := configRuntime.NewDynamicValue(12)
		p := NewParser(cs, dummyParseVectorConfig, fakeValidator{}, fakeModulesProvider{}, nil, dsc)

		class := &models.Class{
			Class:           "Test",
			VectorIndexType: hnswT,
			ShardingConfig:  map[string]interface{}{"desiredCount": 5},
		}
		err := p.ParseClass(class)
		require.NoError(t, err)

		sc := class.ShardingConfig.(config.Config)
		require.Equal(t, 5, sc.DesiredCount)
	})

	t.Run("nil defaultShardingCount uses node count", func(t *testing.T) {
		cs := fakes.NewFakeClusterState()
		p := NewParser(cs, dummyParseVectorConfig, fakeValidator{}, fakeModulesProvider{}, nil, nil)

		class := &models.Class{Class: "Test", VectorIndexType: hnswT}
		err := p.ParseClass(class)
		require.NoError(t, err)

		sc := class.ShardingConfig.(config.Config)
		require.Equal(t, cs.NodeCount(), sc.DesiredCount)
	})

	t.Run("multi-tenancy unaffected by override", func(t *testing.T) {
		cs := fakes.NewFakeClusterState()
		dsc := configRuntime.NewDynamicValue(12)
		p := NewParser(cs, dummyParseVectorConfig, fakeValidator{}, fakeModulesProvider{}, nil, dsc)

		class := &models.Class{
			Class:              "Test",
			VectorIndexType:    hnswT,
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
		}
		err := p.ParseClass(class)
		require.NoError(t, err)

		sc := class.ShardingConfig.(config.Config)
		require.Equal(t, 0, sc.DesiredCount)
	})
}

func TestParseTargetVectorsIndexConfigErrors(t *testing.T) {
	// parseVectorConfig that returns a multi-vector index config regardless of input
	multiVecParseConfig := func(in interface{}, vectorIndexType string, isMultiVector bool) (schemaConfig.VectorIndexConfig, error) {
		m := schemaConfig.NewMockVectorIndexConfig(t)
		m.EXPECT().IsMultiVector().Return(true).Maybe()
		m.EXPECT().IndexType().Return("fake").Maybe()
		m.EXPECT().DistanceName().Return("cosine").Maybe()
		return m, nil
	}

	cs := fakes.NewFakeClusterState()

	makeClass := func(vectorizerName string) *models.Class {
		return &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"target": {
					VectorIndexType: hnswT,
					Vectorizer: map[string]interface{}{
						vectorizerName: map[string]interface{}{},
					},
				},
			},
		}
	}

	t.Run("module not registered suggests downgrade", func(t *testing.T) {
		dsc := configRuntime.NewDynamicValue(12)
		p := NewParser(cs, multiVecParseConfig, fakeValidator{}, fakeModulesProvider{}, nil, dsc)
		// "new-module-v2" is not returned by HasModule on fakeModulesProvider
		err := p.ParseClass(makeClass("new-module-v2"))
		require.Error(t, err)
		require.ErrorContains(t, err, "not found with name")
	})

	t.Run("module registered but does not support multi vectors", func(t *testing.T) {
		dsc := configRuntime.NewDynamicValue(12)
		p := NewParser(cs, multiVecParseConfig, fakeValidator{}, fakeModulesProvider{}, nil, dsc)
		// "text2vec-contextionary" is returned by HasModule but not by IsMultiVector
		err := p.ParseClass(makeClass("text2vec-contextionary"))
		require.Error(t, err)
		require.ErrorContains(t, err, "doesn't support multi vectors")
	})

	t.Run("multi vector module succeeds", func(t *testing.T) {
		dsc := configRuntime.NewDynamicValue(12)
		p := NewParser(cs, multiVecParseConfig, fakeValidator{}, fakeModulesProvider{}, nil, dsc)
		// "colbert" satisfies both HasModule and IsMultiVector on fakeModulesProvider
		err := p.ParseClass(makeClass("colbert"))
		require.NoError(t, err)
	})

	t.Run(`vectorizer "none" succeeds for multi vector index`, func(t *testing.T) {
		dsc := configRuntime.NewDynamicValue(12)
		p := NewParser(cs, multiVecParseConfig, fakeValidator{}, fakeModulesProvider{}, nil, dsc)
		err := p.ParseClass(makeClass("none"))
		require.NoError(t, err)
	})
}

func TestParseGivenVectorIndexConfig_RejectsNone(t *testing.T) {
	cs := fakes.NewFakeClusterState()
	p := NewParser(cs, dummyParseVectorConfig, fakeValidator{}, fakeModulesProvider{}, nil, nil)

	_, err := p.parseGivenVectorIndexConfig(
		vectorindex.VectorIndexTypeNone, nil, false, nil,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "internal sentinel for dropped indexes")
}

func TestParseTargetVectorsIndexConfig_SkipsDroppedEntry(t *testing.T) {
	cs := fakes.NewFakeClusterState()
	p := NewParser(cs, dummyParseVectorConfig, fakeValidator{}, fakeModulesProvider{}, nil, nil)

	class := &models.Class{
		Class: "Test",
		VectorConfig: map[string]models.VectorConfig{
			"active": {
				VectorIndexType: hnswT,
				Vectorizer: map[string]interface{}{
					"text2vec-contextionary": map[string]interface{}{},
				},
			},
			"dropped": {
				VectorIndexType: vectorindex.VectorIndexTypeNone,
				Vectorizer: map[string]interface{}{
					"text2vec-contextionary": map[string]interface{}{},
				},
			},
		},
	}

	err := p.parseTargetVectorsIndexConfig(class)
	require.NoError(t, err)

	// The active vector should have been parsed (VectorIndexConfig populated).
	require.NotNil(t, class.VectorConfig["active"].VectorIndexConfig)
	// The dropped vector should be left untouched — no VectorIndexConfig set.
	require.Nil(t, class.VectorConfig["dropped"].VectorIndexConfig)
}

func TestValidateNamedVectorConfigsParityAndImmutables_DroppedEntries(t *testing.T) {
	cs := fakes.NewFakeClusterState()
	p := NewParser(cs, dummyParseVectorConfig, fakeValidator{}, fakeModulesProvider{}, nil, nil)

	makeVecCfg := func(indexType string) models.VectorConfig {
		return models.VectorConfig{
			VectorIndexType: indexType,
			Vectorizer: map[string]interface{}{
				"text2vec-contextionary": map[string]interface{}{},
			},
		}
	}

	t.Run("both sides dropped — no error", func(t *testing.T) {
		initial := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg(vectorindex.VectorIndexTypeNone),
			},
		}
		updated := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg(vectorindex.VectorIndexTypeNone),
			},
		}
		err := p.validateNamedVectorConfigsParityAndImmutables(initial, updated)
		require.NoError(t, err)
	})

	t.Run("initial dropped, updated active — reject re-creation", func(t *testing.T) {
		initial := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg(vectorindex.VectorIndexTypeNone),
			},
		}
		updated := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg(hnswT),
			},
		}
		err := p.validateNamedVectorConfigsParityAndImmutables(initial, updated)
		require.Error(t, err)
		require.Contains(t, err.Error(), "cannot re-create a dropped vector index")
	})

	t.Run("finalize removing the last dropped entry — allowed (vector-less flip)", func(t *testing.T) {
		initial := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"going": makeVecCfg(vectorindex.VectorIndexTypeNone),
			},
		}
		updated := &models.Class{Class: "Test", VectorConfig: map[string]models.VectorConfig{}}
		err := p.validateNamedVectorConfigsParityAndImmutables(initial, updated)
		require.NoError(t, err)
	})

	t.Run("initial active, updated dropped — allowed (drop path, incl. the last vector)", func(t *testing.T) {
		initial := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg(hnswT),
			},
		}
		updated := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg(vectorindex.VectorIndexTypeNone),
			},
		}
		err := p.validateNamedVectorConfigsParityAndImmutables(initial, updated)
		require.NoError(t, err)
	})

	t.Run("initial dropped, updated removed — allowed (drop exit transition)", func(t *testing.T) {
		initial := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg(vectorindex.VectorIndexTypeNone),
			},
		}
		updated := &models.Class{
			Class:        "Test",
			VectorConfig: map[string]models.VectorConfig{},
		}
		err := p.validateNamedVectorConfigsParityAndImmutables(initial, updated)
		require.NoError(t, err, "removing a dropped entry is the drop exit transition; the FSM gate decides completion")
	})

	t.Run("initial active, updated removed — reject (missing config)", func(t *testing.T) {
		initial := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg(hnswT),
			},
		}
		updated := &models.Class{
			Class:        "Test",
			VectorConfig: map[string]models.VectorConfig{},
		}
		err := p.validateNamedVectorConfigsParityAndImmutables(initial, updated)
		require.Error(t, err, "removing a live (non-dropped) entry must still be rejected")
		require.Contains(t, err.Error(), "missing config for vector")
	})

	t.Run("both active, same type — allowed", func(t *testing.T) {
		initial := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg(hnswT),
			},
		}
		updated := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg(hnswT),
			},
		}
		err := p.validateNamedVectorConfigsParityAndImmutables(initial, updated)
		require.NoError(t, err)
	})

	t.Run("both active, different type — reject", func(t *testing.T) {
		initial := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg(hnswT),
			},
		}
		updated := &models.Class{
			Class: "Test",
			VectorConfig: map[string]models.VectorConfig{
				"vec1": makeVecCfg("flat"),
			},
		}
		err := p.validateNamedVectorConfigsParityAndImmutables(initial, updated)
		require.Error(t, err)
		require.Contains(t, err.Error(), "vector index type of vector")
	})
}

// TestParseClassUpdate_VectorlessFlip pins the named-vectors → vector-less
// transition: removing the last (all-dropped) entries lands on the inert
// legacy shape (vectorizer "none") — the same shape creating a collection
// without any vector config produces — and ONLY that shape: a real
// vectorizer appearing through this flip would silently start vectorizing a
// collection that just shed its vectors.
func TestParseClassUpdate_VectorlessFlip(t *testing.T) {
	cs := fakes.NewFakeClusterState()
	p := NewParser(cs, dummyParseVectorConfig, fakeValidator{}, fakeModulesProvider{}, nil, nil)

	sc := config.Config{DesiredCount: 1, VirtualPerPhysical: 128, ActualCount: 1, DesiredVirtualCount: 128, Key: "_id", Strategy: "hash", Function: "murmur3"}
	dropped := map[string]models.VectorConfig{
		"going": {
			VectorIndexType: vectorindex.VectorIndexTypeNone,
			Vectorizer:      map[string]interface{}{"none": map[string]interface{}{}},
		},
	}

	t.Run("the flip parses with a cleared body", func(t *testing.T) {
		// The defaults never fill legacy fields into a vector-less body and
		// UpdateClassInternal rejects a caller who sets them, so the update
		// reaching this parse carries the stored shape and the immutability
		// checks pass naturally ("" == "").
		initial := &models.Class{Class: "C", VectorConfig: dropped, ShardingConfig: sc}
		updated := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{}}
		_, err := p.ParseClassUpdate(initial, updated)
		require.NoError(t, err)
	})

	t.Run("a body that smuggles a vectorizer into the flip is rejected", func(t *testing.T) {
		// Defense in depth: only UpdateClassInternal's cleared bodies are
		// legitimate — anything carrying legacy fields for a vector-less
		// class trips plain immutability.
		initial := &models.Class{Class: "C", VectorConfig: dropped, ShardingConfig: sc}
		updated := &models.Class{
			Class: "C", VectorConfig: map[string]models.VectorConfig{},
			Vectorizer: "text2vec-contextionary", VectorIndexType: vectorindex.DefaultVectorIndexType,
		}
		_, err := p.ParseClassUpdate(initial, updated)
		require.Error(t, err)
		require.Contains(t, err.Error(), "vectorizer is immutable")
	})

	t.Run("ParseClass accepts the vector-less shape", func(t *testing.T) {
		// Readers parse classes on fetch; erroring on the empty legacy type
		// would make every getter treat a vector-less class as absent (the
		// write path then tries to re-create it).
		cls := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{}}
		require.NoError(t, p.ParseClass(cls))
		require.Nil(t, cls.VectorIndexConfig, "no legacy config may be synthesized")
	})

	t.Run("steady state: updating an already vector-less class parses", func(t *testing.T) {
		initial := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{}, ShardingConfig: sc}
		updated := &models.Class{Class: "C", Description: "changed", VectorConfig: map[string]models.VectorConfig{}}
		_, err := p.ParseClassUpdate(initial, updated)
		require.NoError(t, err)
	})

	t.Run("a live entry blocks the flip (missing config)", func(t *testing.T) {
		initial := &models.Class{Class: "C", ShardingConfig: sc, VectorConfig: map[string]models.VectorConfig{
			"live": {
				VectorIndexType: hnswT,
				Vectorizer:      map[string]interface{}{"none": map[string]interface{}{}},
			},
		}}
		updated := &models.Class{
			Class: "C", VectorConfig: map[string]models.VectorConfig{},
			Vectorizer: "none", VectorIndexType: vectorindex.DefaultVectorIndexType,
		}
		_, err := p.ParseClassUpdate(initial, updated)
		require.Error(t, err)
		require.Contains(t, err.Error(), "missing config for vector")
	})
}

// recordingValidator captures what the vector config validator is handed and
// refuses when told to, standing in for the migrator's collision check.
type recordingValidator struct {
	fakeValidator
	old, updated map[string]schemaConfig.VectorIndexConfig
	refuse       error
}

func (v *recordingValidator) ValidateVectorIndexConfigsUpdate(old, updated map[string]schemaConfig.VectorIndexConfig) error {
	v.old, v.updated = old, updated
	return v.refuse
}

// A named vector added to a class with a legacy vector is validated with the
// legacy vector present under "", and the validator's refusal aborts the
// parse, so nothing reaches the schema.
func TestParseClassUpdate_LegacyVectorReachesTheValidator(t *testing.T) {
	sc := config.Config{DesiredCount: 1, VirtualPerPhysical: 128, ActualCount: 1, DesiredVirtualCount: 128, Key: "_id", Strategy: "hash", Function: "murmur3"}
	legacy := enthnsw.NewDefaultUserConfig()
	named := map[string]models.VectorConfig{
		"compressed": {VectorIndexType: "hnsw", VectorIndexConfig: enthnsw.NewDefaultUserConfig(), Vectorizer: map[string]interface{}{"none": map[string]interface{}{}}},
	}
	// the parse mutates its inputs, so each call gets fresh ones
	classes := func() (initial, updated *models.Class) {
		initial = &models.Class{Class: "C", VectorIndexType: "hnsw", VectorIndexConfig: legacy, Vectorizer: "none", ShardingConfig: sc}
		updated = &models.Class{Class: "C", VectorIndexType: "hnsw", VectorIndexConfig: legacy, Vectorizer: "none", VectorConfig: named}
		return initial, updated
	}

	v := &recordingValidator{}
	p := NewParser(fakes.NewFakeClusterState(), dummyParseVectorConfig, v, fakeModulesProvider{}, nil, nil)
	initial, updated := classes()
	_, err := p.ParseClassUpdate(initial, updated)
	require.NoError(t, err)
	assert.Contains(t, v.old, "")
	assert.Contains(t, v.updated, "")
	assert.Contains(t, v.updated, "compressed")
	assert.NotContains(t, v.old, "compressed")

	v = &recordingValidator{refuse: errors.New("vectors \"\" and \"compressed\" share \"vectors_compressed\"")}
	p = NewParser(fakes.NewFakeClusterState(), dummyParseVectorConfig, v, fakeModulesProvider{}, nil, nil)
	initial, updated = classes()
	_, err = p.ParseClassUpdate(initial, updated)
	require.ErrorContains(t, err, `share "vectors_compressed"`)
}

func TestParseGivenVectorIndexConfig_MultiVectorIndexTypes(t *testing.T) {
	cs := fakes.NewFakeClusterState()
	p := NewParser(cs, vectorindex.ParseAndValidateConfig, fakeValidator{}, fakeModulesProvider{}, nil, nil)

	tests := []struct {
		indexType string
		wantErr   string
	}{
		{indexType: vectorindex.VectorIndexTypeHNSW},
		{indexType: vectorindex.VectorIndexTypeHFresh},
		{indexType: vectorindex.VectorIndexTypeFLAT, wantErr: `multi vector index is not supported for vector index type: "flat"`},
		{indexType: vectorindex.VectorIndexTypeDYNAMIC, wantErr: `multi vector index is not supported for vector index type: "dynamic"`},
	}

	for _, tt := range tests {
		t.Run(tt.indexType, func(t *testing.T) {
			parsed, err := p.parseGivenVectorIndexConfig(tt.indexType, nil, true, nil)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.True(t, parsed.IsMultiVector(), "a multi-vector module must yield a multi-vector index config")
		})
	}
}

func TestParseClass_MultiVectorModuleWithHFresh(t *testing.T) {
	cs := fakes.NewFakeClusterState()
	p := NewParser(cs, vectorindex.ParseAndValidateConfig, fakeValidator{}, fakeModulesProvider{}, nil, nil)

	class := &models.Class{
		Class: "Test",
		VectorConfig: map[string]models.VectorConfig{
			"colbert": {
				VectorIndexType: vectorindex.VectorIndexTypeHFresh,
				Vectorizer:      map[string]interface{}{"text2multivec-colbert": map[string]interface{}{}},
			},
		},
	}
	require.NoError(t, p.ParseClass(class))

	uc, ok := class.VectorConfig["colbert"].VectorIndexConfig.(enthfresh.UserConfig)
	require.True(t, ok, "expected a parsed hfresh config, got %T", class.VectorConfig["colbert"].VectorIndexConfig)
	require.True(t, uc.Multivector.Enabled)
	require.True(t, uc.Multivector.MuveraConfig.Enabled)
	require.True(t, uc.IsMultiVector())
}

// TestValidatePropertiesForUpdateGeoIndexType pins that a class update is not
// refused over a geoIndexType it leaves out or spells as the default, and that
// the stored type survives such an update.
func TestValidatePropertiesForUpdateGeoIndexType(t *testing.T) {
	const hnsw, bkd = models.PropertyGeoIndexTypeHnsw, models.PropertyGeoIndexTypeBkd
	tests := []struct {
		name            string
		stored, update  string
		wantErr         bool
		wantAfterUpdate string
	}{
		{name: "unset stays unset", stored: "", update: "", wantAfterUpdate: ""},
		{name: "unset to hnsw is the same index", stored: "", update: hnsw, wantAfterUpdate: ""},
		{name: "hnsw to unset keeps hnsw", stored: hnsw, update: "", wantAfterUpdate: hnsw},
		{name: "hnsw stays hnsw", stored: hnsw, update: hnsw, wantAfterUpdate: hnsw},
		{name: "bkd stays bkd", stored: bkd, update: bkd, wantAfterUpdate: bkd},
		{name: "bkd omitted by the update keeps bkd", stored: bkd, update: "", wantAfterUpdate: bkd},
		{name: "unset to bkd is refused", stored: "", update: bkd, wantErr: true},
		{name: "hnsw to bkd is refused", stored: hnsw, update: bkd, wantErr: true},
		{name: "bkd to hnsw is refused", stored: bkd, update: hnsw, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			prop := func(geoIndexType string) []*models.Property {
				return []*models.Property{
					{Name: "name", DataType: schema.DataTypeText.PropString()},
					{Name: "location", DataType: schema.DataTypeGeoCoordinates.PropString(), GeoIndexType: geoIndexType},
				}
			}
			stored, update := prop(test.stored), prop(test.update)
			err := (&Parser{}).validatePropertiesForUpdate(stored, update)
			if test.wantErr {
				require.ErrorIs(t, err, errPropertiesUpdatedInClassUpdate)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.wantAfterUpdate, update[0].GeoIndexType)
			assert.Equal(t, test.stored, stored[0].GeoIndexType, "the stored class must not change")
			assert.Empty(t, update[1].GeoIndexType, "a text property gets no geo index type")
		})
	}
}
