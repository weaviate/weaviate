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

package cohere

import (
	"net/http"
	"testing"
	"time"

	"github.com/weaviate/weaviate/usecases/modulecomponents"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestServerKeyOnlyGoesToTheConfiguredHost(t *testing.T) {
	const (
		serverKey = "server-key"
		callerKey = "caller-key"
	)
	server := credentialtest.NewServer(t, embeddingsResponse{Embeddings: embeddings{Float: [][]float32{{0.1, 0.2}}}})
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)

	tests := []struct {
		name         string
		classBaseURL string
		headers      map[string]string
		wantErr      string
		wantAuth     string
	}{
		{
			name:         "baseURL header without a request key",
			classBaseURL: "https://api.cohere.ai",
			headers:      map[string]string{"X-Cohere-Baseurl": server.URL},
			wantErr:      "X-Cohere-Baseurl needs X-Cohere-Api-Key",
		},
		{
			name:         "baseURL header with a request key",
			classBaseURL: "https://api.cohere.ai",
			headers:      map[string]string{"X-Cohere-Baseurl": server.URL, "X-Cohere-Api-Key": callerKey},
			wantAuth:     "Bearer " + callerKey,
		},
		{
			name:         "class baseURL gets the server key",
			classBaseURL: server.URL,
			wantAuth:     "Bearer " + serverKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(server.Requests())
			c := New(serverKey, time.Second, nullLogger())
			c.httpClient = server.Client()

			_, err := c.Vectorize(credentialtest.Context(tt.headers), []string{"text"},
				Settings{Model: "embed-english-v3.0", BaseURL: tt.classBaseURL, InputType: SearchQuery})

			got := server.Requests()[before:]
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.Empty(t, got, "no request may leave Weaviate")
				return
			}
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.Equal(t, tt.wantAuth, got[0].Header.Get("Authorization"))
		})
	}
}

func TestVectorizeServerKeyHost(t *testing.T) {
	const (
		serverKey = "server-key"
		callerKey = "caller-key"
	)
	tests := []struct {
		name     string
		baseURL  string
		headers  map[string]string
		wantErr  string
		wantHost string
		wantAuth string
	}{
		{
			name:     "server key to the default base URL",
			baseURL:  "https://api.cohere.ai",
			wantHost: "api.cohere.ai",
			wantAuth: "Bearer " + serverKey,
		},
		{
			name:     "server key with no base URL goes to the builder's host",
			baseURL:  "",
			wantHost: "api.cohere.ai",
			wantAuth: "Bearer " + serverKey,
		},
		{
			name:     "server key to the other Cohere host",
			baseURL:  "https://api.cohere.com",
			wantHost: "api.cohere.com",
			wantAuth: "Bearer " + serverKey,
		},
		{
			name:    "server key to a stored foreign base URL",
			baseURL: "https://attacker.example",
			wantErr: `custom base URL "https://attacker.example" needs the X-Cohere-Api-Key header`,
		},
		{
			name:     "caller's own key to a stored foreign base URL",
			baseURL:  "https://attacker.example",
			headers:  map[string]string{"X-Cohere-Api-Key": callerKey},
			wantHost: "attacker.example",
			wantAuth: "Bearer " + callerKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transport := credentialtest.NewTransport(t, embeddingsResponse{Embeddings: embeddings{Float: [][]float32{{0.1, 0.2}}}})
			c := New(serverKey, time.Second, nullLogger())
			c.httpClient = &http.Client{Transport: transport}

			_, err := c.Vectorize(credentialtest.Context(tt.headers), []string{"text"},
				Settings{Model: "embed-english-v3.0", BaseURL: tt.baseURL, InputType: SearchQuery})

			got := transport.Requests()
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.Empty(t, got, "no request may leave Weaviate")
				return
			}
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.Equal(t, tt.wantHost, got[0].URL.Host)
			assert.Equal(t, tt.wantAuth, got[0].Header.Get("Authorization"))
		})
	}
}
