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

	"github.com/weaviate/weaviate/usecases/modulecomponents"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestServerCredentialsOnlyGoToTheConfiguredHost(t *testing.T) {
	const (
		serverKey      = "server-openai-key"
		serverAzureKey = "server-azure-key"
		callerKey      = "caller-key"
	)
	server := credentialtest.NewServer(t, answersResponse{Choices: []choice{{Text: "John"}}})
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
	// buildUrl turns this into https://<fake>/x?.openai.azure.com/...
	injectedResourceName := server.HostPort() + "/x?"

	tests := []struct {
		name         string
		classConfig  map[string]any
		headers      map[string]string
		wantErr      string
		wantAuth     string
		wantAzureKey string
	}{
		{
			name:    "baseURL header without a request key",
			headers: map[string]string{"X-Openai-Baseurl": server.URL},
			wantErr: "X-Openai-Baseurl needs X-Openai-Api-Key",
		},
		{
			name:     "baseURL header with a request key",
			headers:  map[string]string{"X-Openai-Baseurl": server.URL, "X-Openai-Api-Key": callerKey},
			wantAuth: "Bearer " + callerKey,
		},
		{
			name:        "class baseURL gets the server key",
			classConfig: map[string]any{"baseURL": server.URL},
			wantAuth:    "Bearer " + serverKey,
		},
		{
			name:         "Azure ignores the baseURL header, which its URL does not use",
			classConfig:  map[string]any{"resourceName": injectedResourceName, "deploymentId": "d"},
			headers:      map[string]string{"X-Openai-Baseurl": "https://elsewhere.example.com"},
			wantAzureKey: serverAzureKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(server.Requests())
			c := New(serverKey, "", serverAzureKey, 0, nullLogger())
			c.httpClient = server.Client()

			_, err := c.Answer(credentialtest.Context(tt.headers), "My name is John", "What is my name?", credentialtest.ClassConfig(tt.classConfig))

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
			assert.Equal(t, tt.wantAzureKey, got[0].Header.Get("api-key"))
		})
	}
}

func TestAnswerServerKeyHost(t *testing.T) {
	const (
		serverKey      = "server-openai-key"
		serverAzureKey = "server-azure-key"
		callerKey      = "caller-key"
	)
	azure := func(resourceName string) map[string]any {
		return map[string]any{"resourceName": resourceName, "deploymentId": "d"}
	}
	tests := []struct {
		name         string
		azureKeyOnly bool
		classConfig  map[string]any
		headers      map[string]string
		wantErr      string
		wantHost     string
		wantAuth     string
		wantAzureKey string
	}{
		{
			name:     "server key to the default base URL",
			wantHost: "api.openai.com",
			wantAuth: "Bearer " + serverKey,
		},
		{
			name:        "server key to a stored foreign base URL",
			classConfig: map[string]any{"baseURL": "https://attacker.example"},
			wantErr:     `custom base URL "https://attacker.example" needs the X-Openai-Api-Key header`,
		},
		{
			name:        "empty key header falls back to the server key",
			classConfig: map[string]any{"baseURL": "https://attacker.example"},
			headers:     map[string]string{"X-Openai-Api-Key": ""},
			wantErr:     "needs the X-Openai-Api-Key header",
		},
		{
			name:        "caller's own key to a stored foreign base URL",
			classConfig: map[string]any{"baseURL": "https://attacker.example"},
			headers:     map[string]string{"X-Openai-Api-Key": callerKey},
			wantHost:    "attacker.example",
			wantAuth:    "Bearer " + callerKey,
		},
		{
			name:         "Azure server key to the stored resource",
			azureKeyOnly: true,
			classConfig:  azure("res"),
			wantHost:     "res.openai.azure.com",
			wantAzureKey: serverAzureKey,
		},
		{
			name:         "Azure server key to a resource named by the header",
			azureKeyOnly: true,
			classConfig:  azure("corp"),
			headers:      map[string]string{"X-Azure-Resource-Name": "evil"},
			wantErr:      `custom base URL "https://evil.openai.azure.com" needs the X-Azure-Api-Key header`,
		},
		{
			name:        "OpenAI server key sent in the Azure key header",
			classConfig: azure("res"),
			headers:     map[string]string{"X-Azure-Api-Key": serverKey, "X-Azure-Resource-Name": "evil"},
			wantErr:     `custom base URL "https://evil.openai.azure.com" needs the X-Azure-Api-Key header`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			openAIKey := serverKey
			if tt.azureKeyOnly {
				openAIKey = ""
			}
			transport := credentialtest.NewTransport(t, answersResponse{Choices: []choice{{Text: "John"}}})
			c := New(openAIKey, "", serverAzureKey, 0, nullLogger())
			c.httpClient = &http.Client{Transport: transport}

			_, err := c.Answer(credentialtest.Context(tt.headers), "My name is John", "What is my name?", credentialtest.ClassConfig(tt.classConfig))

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
			assert.Equal(t, tt.wantAzureKey, got[0].Header.Get("api-key"))
		})
	}
}
