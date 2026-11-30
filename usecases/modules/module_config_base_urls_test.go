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
	modgenerativeaws "github.com/weaviate/weaviate/modules/generative-aws"
	modgenerativeollama "github.com/weaviate/weaviate/modules/generative-ollama"
	modgenerativeopenai "github.com/weaviate/weaviate/modules/generative-openai"
	modmulti2vecaws "github.com/weaviate/weaviate/modules/multi2vec-aws"
	modqnaopenai "github.com/weaviate/weaviate/modules/qna-openai"
	modrerankercohere "github.com/weaviate/weaviate/modules/reranker-cohere"
	modtext2vecaws "github.com/weaviate/weaviate/modules/text2vec-aws"
	modollama "github.com/weaviate/weaviate/modules/text2vec-ollama"
	modopenai "github.com/weaviate/weaviate/modules/text2vec-openai"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
)

// blockedURL is refused by the SSRF check that MODULES_VALIDATE_BASE_URL turns on, so a row using it shows whether
// a module's validation ran at all.
const blockedURL = "https://localhost"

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

func namedVectorSettings(module string, settings map[string]any) *models.Class {
	return &models.Class{Class: "Article", VectorConfig: map[string]models.VectorConfig{
		"body": {Vectorizer: map[string]any{module: settings}},
	}}
}

var settingsShapes = []struct {
	name         string
	targetVector string
	build        func(module string, settings map[string]any) *models.Class
}{
	{"class level", "", classLevelSettings},
	{"named vector", "body", namedVectorSettings},
}

// An Azure resource name or an AWS region becomes part of the request host. One that is not a single DNS label would
// move the request off the provider's domain.
func TestValidateModuleConfig_HostNames(t *testing.T) {
	tests := []struct {
		module   modulecapabilities.Module
		settings map[string]any
		wantErr  string
	}{
		{modgenerativeopenai.New(), map[string]any{"resourceName": "attacker.example/x?", "deploymentId": "d"}, "is not a valid Azure resource name"},
		{modqnaopenai.New(), map[string]any{"resourceName": "attacker.example/x?", "deploymentId": "d"}, "is not a valid Azure resource name"},
		{modopenai.New(), map[string]any{"resourceName": "attacker.example/x?", "deploymentId": "d"}, "is not a valid Azure resource name"},
		// Not Azure without a deploymentId, but a request header can supply one.
		{modgenerativeopenai.New(), map[string]any{"resourceName": "attacker.example/x?"}, "is not a valid Azure resource name"},
		{modgenerativeaws.New(), map[string]any{"service": "sagemaker", "region": "attacker.example/", "endpoint": "e"}, "is not a valid AWS region name"},
		{modgenerativeaws.New(), map[string]any{"service": "bedrock", "region": "x@attacker.example#"}, "is not a valid AWS region name"},
		{modtext2vecaws.New(), map[string]any{"region": "attacker.example/"}, "is not a valid AWS region name"},
		{modmulti2vecaws.New(), map[string]any{"region": "attacker.example/"}, "is not a valid AWS region name"},
		{modgenerativeopenai.New(), map[string]any{"resourceName": "my-resource", "deploymentId": "d"}, ""},
		{modtext2vecaws.New(), map[string]any{"region": "eu-central-1"}, ""},
	}
	for _, tt := range tests {
		for _, shape := range settingsShapes {
			t.Run(tt.module.Name()+"/"+shape.name, func(t *testing.T) {
				p := baseURLProvider(tt.module)
				err := p.ValidateModuleConfig(context.Background(), shape.build(tt.module.Name(), tt.settings), tt.module.Name(), shape.targetVector)
				if tt.wantErr == "" {
					if err != nil {
						require.NotContains(t, err.Error(), "is not a valid")
					}
					return
				}
				require.ErrorContains(t, err, tt.wantErr)
				require.ErrorContains(t, err, tt.module.Name())
			})
		}
	}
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

// A class without a vectorizer still reads the settings of its generative and reranker modules. A class with named
// vectors and a legacy vector reads its vectorizer's class-level settings.
func TestValidateClass_ValidatesClassLevelModules(t *testing.T) {
	t.Setenv("MODULES_VALIDATE_BASE_URL", "true")
	withoutVectorizer := func(moduleConfig map[string]any) *models.Class {
		return &models.Class{Class: "Article", Vectorizer: "none", ModuleConfig: moduleConfig}
	}
	legacyAndNamed := func(vectorizer string, moduleConfig map[string]any) *models.Class {
		class := namedVectorSettings("text2vec-openai", map[string]any{})
		class.Vectorizer = vectorizer
		class.ModuleConfig = moduleConfig
		return class
	}
	tests := []struct {
		name    string
		class   *models.Class
		wantErr string
	}{
		{name: "generative module with a blocked host", class: withoutVectorizer(map[string]any{"generative-openai": map[string]any{"baseURL": blockedURL}}), wantErr: "module 'generative-openai'"},
		{name: "reranker module with a blocked host", class: withoutVectorizer(map[string]any{"reranker-cohere": map[string]any{"baseURL": blockedURL}}), wantErr: "module 'reranker-cohere'"},
		{name: "generative module with its default host", class: withoutVectorizer(map[string]any{"generative-openai": map[string]any{}})},
		{name: "vectorizer settings the class never reads", class: withoutVectorizer(map[string]any{"text2vec-openai": map[string]any{"baseURL": blockedURL}})},
		{name: "module that is not enabled", class: withoutVectorizer(map[string]any{"generative-anthropic": map[string]any{"model": "m"}})},
		{name: "legacy vectorizer next to named vectors, blocked host", class: legacyAndNamed("text2vec-openai", map[string]any{"text2vec-openai": map[string]any{"baseURL": blockedURL}}), wantErr: "module 'text2vec-openai'"},
		{name: "legacy vectorizer next to named vectors, default host", class: legacyAndNamed("text2vec-openai", map[string]any{"text2vec-openai": map[string]any{}})},
		{name: "legacy vectorizer with an empty vector config", class: &models.Class{
			Class: "Article", Vectorizer: "text2vec-openai", VectorConfig: map[string]models.VectorConfig{},
			ModuleConfig: map[string]any{"text2vec-openai": map[string]any{}},
		}},
		{name: "named vectors without a legacy vectorizer", class: legacyAndNamed("none", map[string]any{"text2vec-openai": map[string]any{"baseURL": blockedURL}})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := baseURLProvider(modgenerativeopenai.New(), modrerankercohere.New(), modopenai.New())
			err := p.ValidateClass(context.Background(), tt.class)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
