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

package modulecomponents

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

func TestRequireServerKeyHost(t *testing.T) {
	const (
		serverKey   = "server-key"
		header      = "X-Openai-Api-Key"
		defaultHost = "https://api.openai.com"
	)
	t.Setenv(AllowedBaseURLsEnv, "https://gateway.example")

	tests := []struct {
		name       string
		apiKey     string
		serverKeys []string
		requestURL string
		wantErr    string
	}{
		{
			name:       "server key to the default origin with the default port and an upper-case host",
			requestURL: "https://API.openai.com:443/v1/embeddings",
		},
		{
			name:       "server key to a listed origin",
			requestURL: "https://gateway.example/v1/embeddings",
		},
		{
			name:       "server key to a foreign origin",
			requestURL: "https://attacker.example/v1/embeddings",
			wantErr:    `custom base URL "https://attacker.example" needs the X-Openai-Api-Key header, or list it in MODULES_ALLOWED_BASE_URLS`,
		},
		{
			name:       "caller's own key to a foreign origin",
			apiKey:     "caller-key",
			requestURL: "https://attacker.example/v1/embeddings",
		},
		{
			name:       "no key anywhere",
			apiKey:     "",
			serverKeys: []string{""},
			requestURL: "https://attacker.example/v1/embeddings",
		},
		{
			name:       "server key to a non-ASCII host that folds to the default",
			requestURL: "https://apİ.openai.com/v1/embeddings",
			wantErr:    "request URL is not a valid ASCII scheme://host[:port] URL; send the X-Openai-Api-Key header",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			apiKey, serverKeys := tt.apiKey, tt.serverKeys
			if apiKey == "" && serverKeys == nil {
				apiKey = serverKey
			}
			if serverKeys == nil {
				serverKeys = []string{serverKey}
			}

			err := RequireServerKeyHost(apiKey, header, tt.requestURL, serverKeys, defaultHost)

			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.EqualError(t, err, tt.wantErr)
			var precondition enterrors.ErrModulePrecondition
			assert.True(t, errors.As(err, &precondition), "want a precondition error, got %T", err)
		})
	}
}

func TestOpenAIServerKeyHosts(t *testing.T) {
	tests := []struct {
		name         string
		isAzure      bool
		resourceName string
		want         []string
	}{
		{name: "OpenAI", resourceName: "res", want: []string{"https://api.openai.com"}},
		{name: "Azure resource", isAzure: true, resourceName: "res", want: []string{"https://res.openai.azure.com"}},
		{name: "Azure without a resource", isAzure: true},
		{name: "Azure resource with a dot", isAzure: true, resourceName: "a.b"},
		{name: "Azure resource with a port", isAzure: true, resourceName: "res:443"},
		{name: "Azure resource with a path", isAzure: true, resourceName: "attacker.example/x?"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, OpenAIServerKeyHosts(tt.isAzure, tt.resourceName, "https://api.openai.com"))
		})
	}
}
