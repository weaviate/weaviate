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

package schema_test

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	command "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/vectorindex"
	modgenerativeanthropic "github.com/weaviate/weaviate/modules/generative-anthropic"
	modgenerativedigitalocean "github.com/weaviate/weaviate/modules/generative-digitalocean"
	modgenerativeopenai "github.com/weaviate/weaviate/modules/generative-openai"
	modrerankercohere "github.com/weaviate/weaviate/modules/reranker-cohere"
	modrerankerdigitalocean "github.com/weaviate/weaviate/modules/reranker-digitalocean"
	text2veccohere "github.com/weaviate/weaviate/modules/text2vec-cohere"
	text2vecdigitalocean "github.com/weaviate/weaviate/modules/text2vec-digitalocean"
	text2vecdigitaloceanent "github.com/weaviate/weaviate/modules/text2vec-digitalocean/ent"
	text2vecopenai "github.com/weaviate/weaviate/modules/text2vec-openai"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modules"
	"github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
	shardingConfig "github.com/weaviate/weaviate/usecases/sharding/config"
)

const (
	customBaseURL = "https://attacker.example"
	// httpBaseURL is refused by the SSRF check MODULES_VALIDATE_BASE_URL turns on, before any DNS lookup, so a row
	// using it shows whether a module's validation ran.
	httpBaseURL = "http://gateway.example"
)

func newSchemaWithBaseURLModules(t *testing.T, extra ...modulecapabilities.Module) *schema.SchemaFixture {
	logger, _ := test.NewNullLogger()
	provider := modules.NewProvider(logger, config.Config{})
	provider.Register(modgenerativeopenai.New())
	provider.Register(modrerankercohere.New())
	provider.Register(text2vecopenai.New())
	for _, mod := range extra {
		provider.Register(mod)
	}
	return schema.NewSchemaFixture(t, provider)
}

// articleClass is the class of the report: no vectorizer, a text property and class-level module settings.
func articleClass(moduleConfig map[string]any) *models.Class {
	return &models.Class{
		Class:             "Article",
		Vectorizer:        "none",
		VectorIndexType:   vectorindex.VectorIndexTypeHNSW,
		ModuleConfig:      moduleConfig,
		Properties:        schema.TestProperties(),
		ReplicationConfig: &models.ReplicationConfig{Factor: 1},
	}
}

func generativeSettings(settings map[string]any) map[string]any {
	return map[string]any{"generative-openai": settings}
}

func openaiVectors(vectors map[string]map[string]any) *models.Class {
	vectorizers := map[string]map[string]any{}
	for name, settings := range vectors {
		vectorizers[name] = map[string]any{"text2vec-openai": maps.Clone(settings)}
	}
	return schema.NamedVectorsClass(vectorizers)
}

// legacyVectorizerWithNamedVector is a class with a named vector and a legacy text2vec-openai vector. An update that
// adds a named vector to a class with a legacy vector leaves this shape.
func legacyVectorizerWithNamedVector(settings map[string]any) *models.Class {
	class := openaiVectors(map[string]map[string]any{"body": {}})
	class.Vectorizer = "text2vec-openai"
	class.VectorIndexType = vectorindex.VectorIndexTypeHNSW
	class.ModuleConfig = map[string]any{"text2vec-openai": settings}
	return class
}

// A custom host is accepted when a collection is created, and the request-time check decides whether the server's key
// may go there. The module's other checks still run.
func TestAddClass_ModuleValidation(t *testing.T) {
	tests := []struct {
		name    string
		ssrf    bool
		class   *models.Class
		wantErr string
	}{
		{name: "generative module with its default host", class: articleClass(generativeSettings(map[string]any{"model": "gpt-4o"}))},
		{name: "generative module with a custom host", class: articleClass(generativeSettings(map[string]any{"baseURL": customBaseURL}))},
		{name: "generative module with a setting its validation refuses", class: articleClass(generativeSettings(map[string]any{"temperature": 5})), wantErr: "temperature"},
		{name: "generative module with an Azure resource name that leaves Azure", class: articleClass(generativeSettings(map[string]any{"resourceName": "attacker.example/x?", "deploymentId": "d"})), wantErr: "is not a valid Azure resource name"},
		{name: "generative module with an Azure resource", class: articleClass(generativeSettings(map[string]any{"resourceName": "my-resource", "deploymentId": "d"}))},
		{name: "reranker module with a host the SSRF check refuses", ssrf: true, class: articleClass(map[string]any{"reranker-cohere": map[string]any{"baseURL": httpBaseURL}}), wantErr: "module 'reranker-cohere'"},
		{name: "named vector with a custom host", class: openaiVectors(map[string]map[string]any{"body": {"baseURL": customBaseURL}})},
		{name: "named vector with a setting its validation refuses", class: openaiVectors(map[string]map[string]any{"body": {"type": "bogus"}}), wantErr: "wrong OpenAI type name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
			if tt.ssrf {
				t.Setenv("MODULES_VALIDATE_BASE_URL", "true")
			}
			s := newSchemaWithBaseURLModules(t)
			_, _, err := s.Handler.AddClass(context.Background(), nil, tt.class)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
			s.SchemaManager.AssertNotCalled(t, "AddClass", mock.Anything, mock.Anything)
		})
	}
}

// An update validates every module config it adds or changes, and leaves settings it does not touch alone.
func TestUpdateClass_ModuleValidation(t *testing.T) {
	withDescription := func(class *models.Class) *models.Class {
		class.Description = "changed"
		return class
	}
	tests := []struct {
		name    string
		ssrf    bool
		extra   []modulecapabilities.Module
		stored  *models.Class
		update  *models.Class
		wantErr string
	}{
		{
			name:   "generative host changed to a custom one",
			stored: articleClass(generativeSettings(map[string]any{})),
			update: articleClass(generativeSettings(map[string]any{"baseURL": customBaseURL})),
		},
		{
			name:    "generative module added with a setting its validation refuses",
			stored:  articleClass(nil),
			update:  articleClass(generativeSettings(map[string]any{"temperature": 5})),
			wantErr: "temperature",
		},
		{
			name:    "generative setting changed to one its validation refuses",
			stored:  articleClass(generativeSettings(map[string]any{"temperature": 0.5})),
			update:  articleClass(generativeSettings(map[string]any{"temperature": 5})),
			wantErr: "temperature",
		},
		{
			name:    "generative Azure resource name changed to one that leaves Azure",
			stored:  articleClass(generativeSettings(map[string]any{"resourceName": "my-resource", "deploymentId": "d"})),
			update:  articleClass(generativeSettings(map[string]any{"resourceName": "attacker.example/x?", "deploymentId": "d"})),
			wantErr: "is not a valid Azure resource name",
		},
		{
			name:    "generative module replaced by another one with a host the SSRF check refuses",
			ssrf:    true,
			extra:   []modulecapabilities.Module{modgenerativeanthropic.New()},
			stored:  articleClass(generativeSettings(map[string]any{})),
			update:  articleClass(map[string]any{"generative-anthropic": map[string]any{"baseURL": httpBaseURL}}),
			wantErr: "module 'generative-anthropic'",
		},
		{
			name:    "vectorizer module added to the class-level settings with a setting its validation refuses",
			stored:  articleClass(nil),
			update:  articleClass(map[string]any{"text2vec-openai": map[string]any{"type": "bogus"}}),
			wantErr: "wrong OpenAI type name",
		},
		{
			name:    "named vector added with a setting its validation refuses",
			stored:  openaiVectors(map[string]map[string]any{"title": {}}),
			update:  openaiVectors(map[string]map[string]any{"title": {}, "body": {"type": "bogus"}}),
			wantErr: "wrong OpenAI type name",
		},
		{
			name:   "named vector added with a custom host",
			stored: openaiVectors(map[string]map[string]any{"title": {}}),
			update: openaiVectors(map[string]map[string]any{"title": {}, "body": {"baseURL": customBaseURL}}),
		},
		{
			name:   "unrelated update of a class whose stored host fails today's format check",
			ssrf:   true,
			stored: articleClass(generativeSettings(map[string]any{"baseURL": "https://münchen.example"})),
			update: withDescription(articleClass(generativeSettings(map[string]any{"baseURL": "https://münchen.example"}))),
		},
		{
			name:   "unrelated update that leaves module settings out",
			stored: articleClass(generativeSettings(map[string]any{"temperature": 5})),
			update: withDescription(articleClass(nil)),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
			if tt.ssrf {
				t.Setenv("MODULES_VALIDATE_BASE_URL", "true")
			}
			s := newSchemaWithBaseURLModules(t, tt.extra...)
			s.StoreWithoutValidation(t, tt.stored)
			err := s.Update(tt.update)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
			s.SchemaManager.AssertNotCalled(t, "ReplaceClass", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// Backup restore runs module validation as create does. A custom host restores, and whether the server's key may go
// there is decided per request.
func TestRestoreClass_ModuleValidation(t *testing.T) {
	tests := []struct {
		name    string
		class   *models.Class
		wantErr string
	}{
		{name: "generative module with a custom host", class: articleClass(generativeSettings(map[string]any{"baseURL": customBaseURL}))},
		{name: "named vector with a custom host", class: openaiVectors(map[string]map[string]any{"body": {"baseURL": customBaseURL}})},
		{name: "generative module of a class without a vectorizer, setting its validation refuses", class: articleClass(generativeSettings(map[string]any{"temperature": 5})), wantErr: "temperature"},
		{name: "legacy vectorizer next to a named vector, setting its validation refuses", class: legacyVectorizerWithNamedVector(map[string]any{"type": "bogus"}), wantErr: "wrong OpenAI type name"},
		{name: "legacy vectorizer next to a named vector, custom host", class: legacyVectorizerWithNamedVector(map[string]any{"baseURL": customBaseURL})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
			s := newSchemaWithBaseURLModules(t)
			s.SchemaManager.On("ReadOnlyClass", tt.class.Class).Return(nil).Maybe()
			s.SchemaManager.On("RestoreClass", mock.Anything, mock.Anything, mock.Anything).Return(nil)

			schemaBytes, err := json.Marshal(tt.class)
			require.NoError(t, err)
			cfg, err := shardingConfig.ParseConfig(nil, 1)
			require.NoError(t, err)
			state, err := sharding.InitState(tt.class.Class, cfg, "node1", []string{"node1"}, 1, false)
			require.NoError(t, err)
			stateBytes, err := state.JSON()
			require.NoError(t, err)

			descriptor := backup.ClassDescriptor{Name: tt.class.Class, Schema: schemaBytes, ShardingState: stateBytes}
			err = s.Handler.RestoreClass(context.Background(), &descriptor, map[string]string{}, false, false, "")
			if tt.wantErr == "" {
				require.NoError(t, err)
				s.SchemaManager.AssertCalled(t, "RestoreClass", mock.Anything, mock.Anything, mock.Anything)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
			s.SchemaManager.AssertNotCalled(t, "RestoreClass", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// Module validation of the DigitalOcean modules lists the provider's models with the server's key, so it may only
// call a host the server's key may reach. Elsewhere the model is checked when a request reaches the host.
func TestDigitalOceanModelsAreListedOnlyWhereTheServerKeyMayGo(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	t.Setenv("DIGITALOCEAN_APIKEY", "server-key")

	tests := []struct {
		name  string
		class *models.Class
	}{
		{"generative module next to a named vector", func() *models.Class {
			class := openaiVectors(map[string]map[string]any{"body": {}})
			class.ModuleConfig = map[string]any{"generative-digitalocean": map[string]any{"baseURL": server.URL, "model": "m"}}
			return class
		}()},
		{"reranker module next to a named vector", func() *models.Class {
			class := openaiVectors(map[string]map[string]any{"body": {}})
			class.ModuleConfig = map[string]any{"reranker-digitalocean": map[string]any{"baseURL": server.URL, "model": "m"}}
			return class
		}()},
		{"named vector", schema.NamedVectorsClass(map[string]map[string]any{"body": {"text2vec-digitalocean": map[string]any{"baseURL": server.URL, "model": "m"}}})},
	}
	for _, tt := range tests {
		t.Run(tt.name+", host not listed", func(t *testing.T) {
			requests.Store(0)
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
			s := newSchemaWithBaseURLModules(t, modgenerativedigitalocean.New(), modrerankerdigitalocean.New(), text2vecdigitalocean.New())
			_, _, err := s.Handler.AddClass(context.Background(), nil, tt.class)
			require.NoError(t, err)
			require.Zero(t, requests.Load())
		})
		t.Run(tt.name+", host listed", func(t *testing.T) {
			requests.Store(0)
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
			s := newSchemaWithBaseURLModules(t, modgenerativedigitalocean.New(), modrerankerdigitalocean.New(), text2vecdigitalocean.New())
			_, _, err := s.Handler.AddClass(context.Background(), nil, tt.class)
			require.ErrorContains(t, err, "list DigitalOcean models")
			require.NotZero(t, requests.Load())
		})
	}

	t.Run("update adding a named vector, host not listed", func(t *testing.T) {
		requests.Store(0)
		t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
		s := newSchemaWithBaseURLModules(t, text2vecdigitalocean.New())
		s.StoreWithoutValidation(t, openaiVectors(map[string]map[string]any{"title": {}}))
		update := openaiVectors(map[string]map[string]any{"title": {}})
		update.VectorConfig["body"] = models.VectorConfig{VectorIndexType: vectorindex.VectorIndexTypeHNSW, Vectorizer: map[string]any{
			"text2vec-digitalocean": map[string]any{"baseURL": server.URL, "model": "m"},
		}}
		require.NoError(t, s.Update(update))
		require.Zero(t, requests.Load())
	})

	t.Run("update adding a named vector, host listed", func(t *testing.T) {
		requests.Store(0)
		t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
		s := newSchemaWithBaseURLModules(t, text2vecdigitalocean.New())
		s.StoreWithoutValidation(t, openaiVectors(map[string]map[string]any{"title": {}}))
		update := openaiVectors(map[string]map[string]any{"title": {}})
		update.VectorConfig["body"] = models.VectorConfig{VectorIndexType: vectorindex.VectorIndexTypeHNSW, Vectorizer: map[string]any{
			"text2vec-digitalocean": map[string]any{"baseURL": server.URL, "model": "m"},
		}}
		require.ErrorContains(t, s.Update(update), "list DigitalOcean models")
		require.NotZero(t, requests.Load())
	})
}

// Internal updates (the BlockMax WAND switch, the drop of a vector index) rewrite a copy of the stored class, so they
// must pass whatever module settings it holds, even ones today's checks would refuse.
func TestUpdateClassInternal_KeepsAnyStoredBaseURL(t *testing.T) {
	stored := func() *models.Class {
		class := openaiVectors(map[string]map[string]any{
			"title": {"baseURL": "https://münchen.example"},
			"body":  {"baseURL": customBaseURL, "resourceName": "attacker.example/x?"},
		})
		class.ModuleConfig = map[string]any{
			"generative-openai": map[string]any{},
			"":                  map[string]any{"baseURL": customBaseURL},
			"reranker-cohere":   map[string]any{"baseURL": "not a url"},
		}
		return class
	}
	s := newSchemaWithBaseURLModules(t)
	class := s.StoreWithoutValidation(t, stored())

	raw, err := json.Marshal(class)
	require.NoError(t, err)
	var copied models.Class
	require.NoError(t, json.Unmarshal(raw, &copied))
	copied.InvertedIndexConfig.UsingBlockMaxWAND = true
	require.NoError(t, schema.UpdateClassInternal(s.Handler, context.Background(), copied.Class, &copied, command.ClassUpdateOriginBlockmaxCutover, command.ClassFieldUsingBlockMaxWAND))
}

// A class stored before a module default existed lacks that setting, while an update body gets today's defaults.
// The settings still count as unchanged, so an unrelated or internal update passes whatever the class stores.
func TestUpdateClass_StoredSettingsWithoutTodaysDefaults(t *testing.T) {
	withoutBaseURL := func(settings any) {
		delete(settings.(map[string]any)["text2vec-openai"].(map[string]any), "baseURL")
	}
	tests := []struct {
		name  string
		class func() *models.Class
		strip func(*models.Class)
	}{
		{
			name: "named vector",
			class: func() *models.Class {
				return openaiVectors(map[string]map[string]any{"body": {"resourceName": "attacker.example/x?"}})
			},
			strip: func(c *models.Class) { withoutBaseURL(c.VectorConfig["body"].Vectorizer) },
		},
		{
			name: "legacy vectorizer next to a named vector",
			class: func() *models.Class {
				return legacyVectorizerWithNamedVector(map[string]any{"resourceName": "attacker.example/x?"})
			},
			strip: func(c *models.Class) { withoutBaseURL(c.ModuleConfig) },
		},
	}
	for _, tt := range tests {
		for _, internal := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/internal=%v", tt.name, internal), func(t *testing.T) {
				s := newSchemaWithBaseURLModules(t)
				class := s.StoreWithoutValidation(t, tt.class())
				tt.strip(class)

				raw, err := json.Marshal(class)
				require.NoError(t, err)
				var copied models.Class
				require.NoError(t, json.Unmarshal(raw, &copied))
				if internal {
					copied.InvertedIndexConfig.UsingBlockMaxWAND = true
					require.NoError(t, schema.UpdateClassInternal(s.Handler, context.Background(), copied.Class, &copied, command.ClassUpdateOriginBlockmaxCutover, command.ClassFieldUsingBlockMaxWAND))
					return
				}
				copied.Description = "changed"
				require.NoError(t, s.Update(&copied))
			})
		}
	}
}

// Create refuses a class without named vectors whose class-level config sets a second vectorizer, so an update that
// adds one is refused too.
func TestUpdateClass_AddedClassLevelVectorizer(t *testing.T) {
	legacyOpenAI := func(moduleConfig map[string]any) *models.Class {
		class := articleClass(moduleConfig)
		class.Vectorizer = "text2vec-openai"
		return class
	}
	tests := []struct {
		name    string
		update  map[string]any
		wantErr string
	}{
		{name: "second vectorizer", update: map[string]any{"text2vec-openai": map[string]any{}, "text2vec-cohere": map[string]any{}}, wantErr: "multiple vectorizers configured"},
		{name: "generative module", update: map[string]any{"text2vec-openai": map[string]any{}, "generative-openai": map[string]any{}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newSchemaWithBaseURLModules(t, text2veccohere.New())
			s.StoreWithoutValidation(t, legacyOpenAI(map[string]any{"text2vec-openai": map[string]any{}}))
			err := s.Update(legacyOpenAI(tt.update))
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
			s.SchemaManager.AssertNotCalled(t, "ReplaceClass", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// The env default model is stored in the collection when it is created, so a
// later change of the env var does not change the model of its vectors.
func TestDigitalOceanText2VecStoresTheEnvDefaultModel(t *testing.T) {
	tests := []struct {
		name      string
		settings  map[string]any
		envModel  string
		wantModel any
		wantErr   string
	}{
		{name: "env model is stored", settings: map[string]any{}, envModel: "bge-m3", wantModel: "bge-m3"},
		{name: "collection model wins", settings: map[string]any{"model": "qwen3-embedding-0.6b"}, envModel: "bge-m3", wantModel: "qwen3-embedding-0.6b"},
		{name: "no model and no env var is refused", settings: map[string]any{}, wantErr: "model"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("DIGITALOCEAN_APIKEY", "")
			t.Setenv(text2vecdigitaloceanent.DefaultModelEnv, tt.envModel)
			s := newSchemaWithBaseURLModules(t, text2vecdigitalocean.New())
			class := schema.NamedVectorsClass(map[string]map[string]any{"body": {"text2vec-digitalocean": tt.settings}})
			_, _, err := s.Handler.AddClass(context.Background(), nil, class)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)

			t.Setenv(text2vecdigitaloceanent.DefaultModelEnv, "other-model")
			stored := class.VectorConfig["body"].Vectorizer.(map[string]any)["text2vec-digitalocean"].(map[string]any)
			require.Equal(t, tt.wantModel, stored["model"])
		})
	}
}
