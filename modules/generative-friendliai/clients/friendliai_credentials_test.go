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

package clients

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	friendliparams "github.com/weaviate/weaviate/modules/generative-friendliai/parameters"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestServerKeyOnlyGoesToTheConfiguredHost(t *testing.T) {
	const (
		serverKey = "server-key"
		callerKey = "caller-key"
	)
	server := credentialtest.NewServer(t, generateResponse{Choices: []Choice{{Message: Message{Content: "ok"}}}})
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
	props := &modulecapabilities.GenerateProperties{Text: map[string]string{"prop": "John"}}

	tests := []struct {
		name        string
		classConfig credentialtest.ClassConfig
		options     *friendliparams.Params
		headers     map[string]string
		wantErr     string
		wantKey     string
	}{
		{
			name:    "query baseURL without a request key",
			options: &friendliparams.Params{BaseURL: server.URL},
			wantErr: "a baseURL or endpoint set in the query needs X-Friendli-Token",
		},
		{
			name:    "baseURL header without a request key",
			headers: map[string]string{"X-Friendli-Baseurl": server.URL},
			wantErr: "X-Friendli-Baseurl needs X-Friendli-Token",
		},
		{
			name:    "query baseURL with a request key",
			options: &friendliparams.Params{BaseURL: server.URL},
			headers: map[string]string{"X-Friendli-Token": callerKey},
			wantKey: callerKey,
		},
		{
			name:        "class baseURL gets the server key",
			classConfig: credentialtest.ClassConfig{"baseURL": server.URL},
			wantKey:     serverKey,
		},
		{
			name:        "class X-Friendli-Baseurl setting gets the server key",
			classConfig: credentialtest.ClassConfig{"X-Friendli-Baseurl": server.URL},
			wantKey:     serverKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(server.Requests())
			c := New(serverKey, 0, nullLogger())
			c.httpClient = server.Client()
			var options any
			if tt.options != nil {
				options = *tt.options
			}

			_, err := c.GenerateSingleResult(credentialtest.Context(tt.headers), props, "What is my name?", options, false, tt.classConfig)

			got := server.Requests()[before:]
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.Empty(t, got, "no request may leave Weaviate")
				return
			}
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.Equal(t, "Bearer "+tt.wantKey, got[0].Header.Get("Authorization"))
		})
	}
}

func TestGenerateServerKeyHost(t *testing.T) {
	const (
		serverKey = "server-key"
		callerKey = "caller-key"
	)
	props := &modulecapabilities.GenerateProperties{Text: map[string]string{"prop": "John"}}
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
			wantHost: "inference.friendli.ai",
			wantAuth: "Bearer " + serverKey,
		},
		{
			name:    "server key to a stored foreign base URL",
			baseURL: "https://attacker.example",
			wantErr: `custom base URL "https://attacker.example" needs the X-Friendli-Token header`,
		},
		{
			name:     "caller's own key to a stored foreign base URL",
			baseURL:  "https://attacker.example",
			headers:  map[string]string{"X-Friendli-Token": callerKey},
			wantHost: "attacker.example",
			wantAuth: "Bearer " + callerKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
			transport := credentialtest.NewTransport(t, generateResponse{Choices: []Choice{{Message: Message{Content: "ok"}}}})
			c := New(serverKey, 0, nullLogger())
			c.httpClient = &http.Client{Transport: transport}
			cfg := credentialtest.ClassConfig{}
			if tt.baseURL != "" {
				cfg["baseURL"] = tt.baseURL
			}

			_, err := c.GenerateSingleResult(credentialtest.Context(tt.headers), props, "What is my name?", nil, false, cfg)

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
