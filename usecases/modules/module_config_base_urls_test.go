//	_       _
//
// __      _____  __ ___   ___  __ _| |_ ___
//
//	\ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//	 \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//	  \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//	 Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//	 CONTACT: hello@weaviate.io
package modules

import (
	"context"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	modgenerativeollama "github.com/weaviate/weaviate/modules/generative-ollama"
	modgenerativeopenai "github.com/weaviate/weaviate/modules/generative-openai"
	modrerankercohere "github.com/weaviate/weaviate/modules/reranker-cohere"
	modollama "github.com/weaviate/weaviate/modules/text2vec-ollama"
	modopenai "github.com/weaviate/weaviate/modules/text2vec-openai"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
)

func baseURLProvider(mods ...modulecapabilities.Module) *Provider {
	logger, _ := test.NewNullLogger()
	p := NewProvider(logger, config.Config{})
	for _, mod := range mods {
		p.Register(mod)
	}
	return p
}

func classLevelSettings(module string, settings map[string]any) *models.Class {
	return &models.Class{Class: "Article", ModuleConfig: map[string]any{module: settings}}
}

// A custom host is accepted when a collection is written. Whether the server's key may go there is decided per
// request, so a setup that sends no server key, such as Ollama, needs no listing.
func TestValidateModuleConfig_AcceptsCustomHosts(t *testing.T) {
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
	tests := []struct {
		module   modulecapabilities.Module
		settings map[string]any
	}{
		{modollama.New(), map[string]any{"apiEndpoint": "http://host.docker.internal:11434"}},
		{modgenerativeollama.New(), map[string]any{"apiEndpoint": "http://host.docker.internal:11434"}},
		{modgenerativeopenai.New(), map[string]any{"baseURL": "https://proxy.example"}},
		{modopenai.New(), map[string]any{"baseURL": "https://proxy.example"}},
		{modrerankercohere.New(), map[string]any{"baseURL": "https://proxy.example"}},
	}
	for _, tt := range tests {
		t.Run(tt.module.Name(), func(t *testing.T) {
			p := baseURLProvider(tt.module)
			require.NoError(t, p.ValidateModuleConfig(context.Background(), classLevelSettings(tt.module.Name(), tt.settings), tt.module.Name(), ""))
		})
	}
}
