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
	"maps"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	modgenerativedigitalocean "github.com/weaviate/weaviate/modules/generative-digitalocean"
	modrerankerdigitalocean "github.com/weaviate/weaviate/modules/reranker-digitalocean"
	text2vecdigitalocean "github.com/weaviate/weaviate/modules/text2vec-digitalocean"
	text2vecdigitaloceanent "github.com/weaviate/weaviate/modules/text2vec-digitalocean/ent"
	text2vecopenai "github.com/weaviate/weaviate/modules/text2vec-openai"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modules"
)

func newSchemaWithBaseURLModules(t *testing.T, extra ...modulecapabilities.Module) *schemaWithModules {
	logger, _ := test.NewNullLogger()
	provider := modules.NewProvider(logger, config.Config{})
	provider.Register(text2vecopenai.New())
	for _, mod := range extra {
		provider.Register(mod)
	}
	handler, schemaManager := newTestHandlerWithModules(t, provider, provider, provider)
	schemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
	schemaManager.On("UpdateClass", mock.Anything, mock.Anything).Return(nil)
	store := NewFakeStore()
	store.parser = handler.parser
	return &schemaWithModules{handler: handler, schemaManager: schemaManager, store: store}
}

func openaiVectors(vectors map[string]map[string]any) *models.Class {
	vectorizers := map[string]map[string]any{}
	for name, settings := range vectors {
		vectorizers[name] = map[string]any{"text2vec-openai": maps.Clone(settings)}
	}
	return namedVectorsClass(vectorizers)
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
		{"named vector", namedVectorsClass(map[string]map[string]any{"body": {"text2vec-digitalocean": map[string]any{"baseURL": server.URL, "model": "m"}}})},
	}
	for _, tt := range tests {
		t.Run(tt.name+", host not listed", func(t *testing.T) {
			requests.Store(0)
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
			s := newSchemaWithBaseURLModules(t, modgenerativedigitalocean.New(), modrerankerdigitalocean.New(), text2vecdigitalocean.New())
			_, _, err := s.handler.AddClass(context.Background(), nil, tt.class)
			require.NoError(t, err)
			require.Zero(t, requests.Load())
		})
		t.Run(tt.name+", host listed", func(t *testing.T) {
			requests.Store(0)
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
			s := newSchemaWithBaseURLModules(t, modgenerativedigitalocean.New(), modrerankerdigitalocean.New(), text2vecdigitalocean.New())
			_, _, err := s.handler.AddClass(context.Background(), nil, tt.class)
			require.ErrorContains(t, err, "list DigitalOcean models")
			require.NotZero(t, requests.Load())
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
			class := namedVectorsClass(map[string]map[string]any{"body": {"text2vec-digitalocean": tt.settings}})
			_, _, err := s.handler.AddClass(context.Background(), nil, class)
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
