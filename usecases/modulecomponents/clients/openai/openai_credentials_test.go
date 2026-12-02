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

package openai

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestServerCredentialsOnlyGoToTheConfiguredHost(t *testing.T) {
	const (
		serverKey      = "server-openai-key"
		serverAzureKey = "server-azure-key"
		callerKey      = "caller-key"
	)
	server := credentialtest.NewServer(t, embedding{Data: []embeddingData{{Embedding: []float32{0.1, 0.2}}}})
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)

	tests := []struct {
		name         string
		settings     Settings
		headers      map[string]string
		wantErr      string
		wantAuth     string
		wantAzureKey string
	}{
		{
			name:     "baseURL header without a request key",
			settings: Settings{BaseURL: "https://api.openai.com"},
			headers:  map[string]string{"X-Openai-Baseurl": server.URL},
			wantErr:  "X-Openai-Baseurl needs X-Openai-Api-Key",
		},
		{
			name:     "baseURL header with a request key",
			settings: Settings{BaseURL: "https://api.openai.com"},
			headers:  map[string]string{"X-Openai-Baseurl": server.URL, "X-Openai-Api-Key": callerKey},
			wantAuth: "Bearer " + callerKey,
		},
		{
			name:     "class baseURL gets the server key",
			settings: Settings{BaseURL: server.URL},
			wantAuth: "Bearer " + serverKey,
		},
		{
			name:     "Azure baseURL header without a request key",
			settings: Settings{IsAzure: true, DeploymentID: "d"},
			headers:  map[string]string{"X-Openai-Baseurl": server.URL},
			wantErr:  "X-Openai-Baseurl needs X-Azure-Api-Key",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(server.Requests())
			c := New(serverKey, "", serverAzureKey, "", 0, nullLogger())
			c.httpClient = server.Client()
			settings := tt.settings
			settings.Model, settings.Type = "ada", "text"

			_, _, _, err := c.Vectorize(credentialtest.Context(tt.headers), []string{"text"}, settings)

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

// The Azure host comes from the resource name only when the base URL is the
// OpenAI default, so a variant of the default must not move the request to
// api.openai.com with the server's Azure key.
func TestAzureDefaultBaseURLVariantsKeepTheResourceHost(t *testing.T) {
	settings := Settings{
		BaseURL: "https://api.openai.com", ResourceName: "corp", DeploymentID: "d", ApiVersion: "v", IsAzure: true,
	}
	tests := []struct {
		name    string
		header  string
		wantErr string
	}{
		{name: "trailing slash", header: "https://api.openai.com/"},
		{name: "upper-case host", header: "https://API.openai.com"},
		{name: "path", header: "https://api.openai.com/v1", wantErr: "X-Openai-Baseurl needs X-Azure-Api-Key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := New("server-openai-key", "", "server-azure-key", "", 0, nullLogger())

			endpoint, err := c.buildURL(credentialtest.Context(map[string]string{"X-Openai-Baseurl": tt.header}), settings)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.True(t, strings.HasPrefix(endpoint, "https://corp.openai.azure.com/"), endpoint)
		})
	}
}

func TestVectorizeServerKeyHost(t *testing.T) {
	const (
		serverKey      = "server-openai-key"
		serverAzureKey = "server-azure-key"
		callerKey      = "caller-key"
	)
	azure := func(resourceName string) Settings {
		return Settings{IsAzure: true, ResourceName: resourceName, DeploymentID: "d", ApiVersion: "v"}
	}
	tests := []struct {
		name         string
		azureKeyOnly bool
		settings     Settings
		headers      map[string]string
		wantErr      string
		wantHost     string
		wantAuth     string
		wantAzureKey string
	}{
		{
			name:     "server key to the default base URL",
			settings: Settings{BaseURL: "https://api.openai.com"},
			wantHost: "api.openai.com",
			wantAuth: "Bearer " + serverKey,
		},
		{
			name:     "server key to a stored foreign base URL",
			settings: Settings{BaseURL: "https://attacker.example"},
			wantErr:  `custom base URL "https://attacker.example" needs the X-Openai-Api-Key header`,
		},
		{
			name:     "empty key header falls back to the server key",
			settings: Settings{BaseURL: "https://attacker.example"},
			headers:  map[string]string{"X-Openai-Api-Key": ""},
			wantErr:  "needs the X-Openai-Api-Key header",
		},
		{
			name:     "caller's own key to a stored foreign base URL",
			settings: Settings{BaseURL: "https://attacker.example"},
			headers:  map[string]string{"X-Openai-Api-Key": callerKey},
			wantHost: "attacker.example",
			wantAuth: "Bearer " + callerKey,
		},
		{
			name:         "Azure server key to the stored resource",
			azureKeyOnly: true,
			settings:     azure("res"),
			wantHost:     "res.openai.azure.com",
			wantAzureKey: serverAzureKey,
		},
		{
			name:         "Azure server key to a resource named by the header",
			azureKeyOnly: true,
			settings:     azure("corp"),
			headers:      map[string]string{"X-Azure-Resource-Name": "evil"},
			wantErr:      `custom base URL "https://evil.openai.azure.com" needs the X-Azure-Api-Key header`,
		},
		{
			name:         "Azure server key with no stored resource",
			azureKeyOnly: true,
			settings:     azure(""),
			headers:      map[string]string{"X-Azure-Resource-Name": "evil", "X-Azure-Deployment-Id": "d"},
			wantErr:      `custom base URL "https://evil.openai.azure.com" needs the X-Azure-Api-Key header`,
		},
		{
			name:         "Azure server key to the OpenAI base URL",
			azureKeyOnly: true,
			settings:     Settings{IsAzure: true, BaseURL: "https://api.openai.com/v1", ResourceName: "res", DeploymentID: "d", ApiVersion: "v"},
			wantErr:      `custom base URL "https://api.openai.com" needs the X-Azure-Api-Key header`,
		},
		{
			name:     "OpenAI server key sent in the Azure key header",
			settings: azure("res"),
			headers:  map[string]string{"X-Azure-Api-Key": serverKey, "X-Azure-Resource-Name": "evil"},
			wantErr:  `custom base URL "https://evil.openai.azure.com" needs the X-Azure-Api-Key header`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			openAIKey := serverKey
			if tt.azureKeyOnly {
				openAIKey = ""
			}
			transport := credentialtest.NewTransport(t, embedding{Data: []embeddingData{{Embedding: []float32{0.1, 0.2}}}})
			c := New(openAIKey, "", serverAzureKey, "https://api.openai.com", 0, nullLogger())
			c.httpClient = &http.Client{Transport: transport}
			settings := tt.settings
			settings.Model, settings.Type = "ada", "text"

			_, _, _, err := c.Vectorize(credentialtest.Context(tt.headers), []string{"text"}, settings)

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

func TestResourceNameThatIsNotAHostLabelSendsNoRequest(t *testing.T) {
	server := credentialtest.NewServer(t, embedding{Data: []embeddingData{{Embedding: []float32{0.1, 0.2}}}})

	for _, resourceName := range []string{"attacker.example#", "attacker.example/", "attacker.example?", "10.0.0.5:8443/x#"} {
		tests := []struct {
			name     string
			settings Settings
			headers  map[string]string
		}{
			{
				name:     "class resourceName",
				settings: Settings{IsAzure: true, ResourceName: resourceName, DeploymentID: "d"},
			},
			{
				name:     "resourceName header with a request key",
				settings: Settings{IsAzure: true, ResourceName: "corp", DeploymentID: "d"},
				headers:  map[string]string{"X-Azure-Resource-Name": resourceName, "X-Azure-Api-Key": "caller-key"},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name+" "+resourceName, func(t *testing.T) {
				before := len(server.Requests())
				c := New("server-openai-key", "", "server-azure-key", "", 0, nullLogger())
				c.httpClient = server.ClientForAnyHost()
				settings := tt.settings
				settings.Model, settings.Type = "ada", "text"

				_, _, _, err := c.Vectorize(credentialtest.Context(tt.headers), []string{"text"}, settings)

				require.Error(t, err)
				assert.Contains(t, err.Error(), "is not a valid Azure resource name")
				var precondition enterrors.ErrModulePrecondition
				assert.ErrorAs(t, err, &precondition, "REST search returns the reason with a 422 only for this type")
				assert.Empty(t, server.Requests()[before:], "no request may leave Weaviate")
			})
		}
	}
}

// With an Azure gateway base URL such as https://gw.example/team-a, a
// deployment ID of ../team-b would reach another team's path with the server's
// Azure key.
func TestDeploymentIDThatIsNotOnePathSegmentSendsNoRequest(t *testing.T) {
	server := credentialtest.NewServer(t, embedding{Data: []embeddingData{{Embedding: []float32{0.1, 0.2}}}})
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
	gateway := server.URL + "/team-a"

	for _, deploymentID := range []string{"gpt-4.1-mini", "../../../team-b/x", "%2e%2e/%2e%2e/%2e%2e/team-b/x", "..", "..;/team-b", "d?x"} {
		valid := deploymentID == "gpt-4.1-mini"
		tests := []struct {
			name     string
			settings Settings
			headers  map[string]string
		}{
			{
				name:     "class deploymentId",
				settings: Settings{IsAzure: true, BaseURL: gateway, DeploymentID: deploymentID},
			},
			{
				name:     "deployment header",
				settings: Settings{IsAzure: true, BaseURL: gateway, DeploymentID: "d"},
				headers:  map[string]string{"X-Azure-Deployment-Id": deploymentID},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name+" "+deploymentID, func(t *testing.T) {
				before := len(server.Requests())
				c := New("server-openai-key", "", "server-azure-key", "", 0, nullLogger())
				c.httpClient = server.ClientForAnyHost()
				settings := tt.settings
				settings.Model, settings.Type, settings.ApiVersion = "ada", "text", "v"

				_, _, _, err := c.Vectorize(credentialtest.Context(tt.headers), []string{"text"}, settings)

				got := server.Requests()[before:]
				if valid {
					require.NoError(t, err)
					require.Len(t, got, 1)
					assert.Equal(t, "/team-a/openai/deployments/"+deploymentID+"/embeddings", got[0].URL.Path)
					return
				}
				require.Error(t, err)
				assert.Contains(t, err.Error(), "deploymentId must be letters, digits, hyphens, underscores, periods or tildes")
				var precondition enterrors.ErrModulePrecondition
				assert.ErrorAs(t, err, &precondition, "REST search returns the reason with a 422 only for this type")
				assert.Empty(t, got, "no request may leave Weaviate")
			})
		}
	}
}
