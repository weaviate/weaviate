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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	databricksparams "github.com/weaviate/weaviate/modules/generative-databricks/parameters"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestServerKeyOnlyGoesToTheConfiguredHost(t *testing.T) {
	const (
		serverToken   = "server-token"
		callerToken   = "caller-token"
		classEndpoint = "https://dbc-0000.cloud.databricks.com/serving-endpoints/chat/invocations"
	)
	server := credentialtest.NewServer(t, generateResponse{Choices: []choice{{Text: "ok"}}})
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
	props := &modulecapabilities.GenerateProperties{Text: map[string]string{"prop": "John"}}
	serverEndpoint := server.URL + "/serving-endpoints/chat/invocations"

	tests := []struct {
		name        string
		classConfig credentialtest.ClassConfig
		options     *databricksparams.Params
		headers     map[string]string
		wantErr     string
		wantToken   string
	}{
		{
			name:        "query endpoint without a request token",
			classConfig: credentialtest.ClassConfig{"endpoint": classEndpoint},
			options:     &databricksparams.Params{Endpoint: serverEndpoint},
			wantErr:     "a baseURL or endpoint set in the query needs X-Databricks-Token",
		},
		{
			name:        "endpoint header without a request token",
			classConfig: credentialtest.ClassConfig{"endpoint": classEndpoint},
			headers:     map[string]string{"X-Databricks-Endpoint": serverEndpoint},
			wantErr:     "X-Databricks-Endpoint needs X-Databricks-Token",
		},
		{
			name:        "query endpoint with a request token",
			classConfig: credentialtest.ClassConfig{"endpoint": classEndpoint},
			options:     &databricksparams.Params{Endpoint: serverEndpoint},
			headers:     map[string]string{"X-Databricks-Token": callerToken},
			wantToken:   callerToken,
		},
		{
			name:        "class endpoint gets the server token",
			classConfig: credentialtest.ClassConfig{"endpoint": serverEndpoint},
			wantToken:   serverToken,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(server.Requests())
			c := New(serverToken, 0, nullLogger())
			c.httpClient = server.Client()
			var options any
			if tt.options != nil {
				options = *tt.options
			}

			_, err := c.GenerateSingleResult(credentialtest.Context(tt.headers), props, "What is my name?", options, false, tt.classConfig)

			got := server.Requests()[before:]
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.True(t, strings.HasPrefix(err.Error(), tt.wantErr), "the error must start with the reason, got: %s", err.Error())
				assert.Empty(t, got, "no request may leave Weaviate")
				return
			}
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.Equal(t, "Bearer "+tt.wantToken, got[0].Header.Get("Authorization"))
			assert.Equal(t, "/serving-endpoints/chat/invocations", got[0].URL.Path)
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
			name:    "server key to a stored foreign base URL",
			baseURL: "https://attacker.example/serving-endpoints/chat/invocations",
			wantErr: `custom base URL "https://attacker.example" needs the X-Databricks-Token header`,
		},
		{
			name:     "caller's own key to a stored foreign base URL",
			baseURL:  "https://attacker.example/serving-endpoints/chat/invocations",
			headers:  map[string]string{"X-Databricks-Token": callerKey},
			wantHost: "attacker.example",
			wantAuth: "Bearer " + callerKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
			transport := credentialtest.NewTransport(t, generateResponse{Choices: []choice{{Text: "ok"}}})
			c := New(serverKey, 0, nullLogger())
			c.httpClient = &http.Client{Transport: transport}
			cfg := credentialtest.ClassConfig{}
			if tt.baseURL != "" {
				cfg["endpoint"] = tt.baseURL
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
