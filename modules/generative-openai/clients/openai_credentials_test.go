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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/weaviate/weaviate/usecases/modulecomponents"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/modules/generative-openai/config"
	openaiparams "github.com/weaviate/weaviate/modules/generative-openai/parameters"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestServerCredentialsOnlyGoToTheConfiguredHost(t *testing.T) {
	const (
		serverKey      = "server-openai-key"
		serverAzureKey = "server-azure-key"
		callerKey      = "caller-key"
		gateway        = "https://gw.example"
	)
	props := &modulecapabilities.GenerateProperties{Text: map[string]string{"prop": "John"}}
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, gateway)

	tests := []struct {
		name         string
		classConfig  map[string]any
		options      *openaiparams.Params
		headers      map[string]string
		wantErr      string
		wantHost     string
		wantAuth     string
		wantAzureKey string
	}{
		{
			name:    "query baseURL without a request key",
			options: &openaiparams.Params{BaseURL: gateway},
			wantErr: "a baseURL or endpoint set in the query needs X-Openai-Api-Key",
		},
		{
			name:     "query baseURL with a request key",
			wantHost: "gw.example",
			options:  &openaiparams.Params{BaseURL: gateway},
			headers:  map[string]string{"X-Openai-Api-Key": callerKey},
			wantAuth: "Bearer " + callerKey,
		},
		{
			name:    "baseURL header without a request key",
			headers: map[string]string{"X-Openai-Baseurl": gateway},
			wantErr: "X-Openai-Baseurl needs X-Openai-Api-Key",
		},
		{
			name:        "class baseURL gets the server key",
			wantHost:    "gw.example",
			classConfig: map[string]any{"baseURL": gateway},
			wantAuth:    "Bearer " + serverKey,
		},
		{
			name:    "Azure query baseURL without a request key",
			options: &openaiparams.Params{IsAzure: true, DeploymentID: "d", BaseURL: gateway},
			wantErr: "a baseURL or endpoint set in the query needs X-Azure-Api-Key",
		},
		{
			name:     "Azure from headers alone uses the Azure request key",
			wantHost: "callers-resource.openai.azure.com",
			headers: map[string]string{
				"X-Azure-Resource-Name": "callers-resource", "X-Azure-Deployment-Id": "d", "X-Azure-Api-Key": callerKey,
			},
			wantAzureKey: callerKey,
		},
		{
			name:        "Azure headers on a non-Azure class without a request key",
			classConfig: map[string]any{"baseURL": gateway},
			headers:     map[string]string{"X-Azure-Resource-Name": "r", "X-Azure-Deployment-Id": "d"},
			wantErr:     "a request that turns on Azure needs X-Azure-Api-Key",
		},
		{
			name:        "query isAzure on a non-Azure class without a request key",
			classConfig: map[string]any{"baseURL": gateway},
			options:     &openaiparams.Params{IsAzure: true},
			wantErr:     "a request that turns on Azure needs X-Azure-Api-Key",
		},
		{
			name:        "Azure deployment header on a class with only a resourceName without a request key",
			classConfig: map[string]any{"baseURL": gateway, "resourceName": "corp"},
			headers:     map[string]string{"X-Azure-Deployment-Id": "d"},
			wantErr:     "a request that turns on Azure needs X-Azure-Api-Key",
		},
		{
			name:         "Azure class with a baseURL gets the server key",
			wantHost:     "gw.example",
			classConfig:  map[string]any{"baseURL": gateway, "isAzure": true, "deploymentId": "d"},
			wantAzureKey: serverAzureKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transport := credentialtest.NewTransport(t, generateResponse{
				Choices: []choice{{Message: &responseMessage{Role: "assistant", Content: "ok"}}},
			})
			c := New(serverKey, "", serverAzureKey, 0, nullLogger())
			c.httpClient = &http.Client{Transport: transport}

			classConfig := credentialtest.ClassConfig{"model": "test-model"}
			for k, v := range tt.classConfig {
				classConfig[k] = v
			}
			var options any
			if tt.options != nil {
				options = *tt.options
			}

			_, err := c.GenerateSingleResult(credentialtest.Context(tt.headers), props, "What is my name?", options, false, classConfig)

			requests := transport.Requests()
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.True(t, strings.HasPrefix(err.Error(), tt.wantErr), "the error must start with the reason, got: %s", err.Error())
				assert.Empty(t, requests, "no request may leave Weaviate")
				return
			}
			require.NoError(t, err)
			require.Len(t, requests, 1)
			assert.Equal(t, tt.wantHost, requests[0].URL.Host)
			assert.Equal(t, tt.wantAuth, requests[0].Header.Get("Authorization"))
			assert.Equal(t, tt.wantAzureKey, requests[0].Header.Get("api-key"))
		})
	}
}

// The Azure host comes from the resource name only when the base URL is the
// OpenAI default, so a variant of the default must not move the request to
// api.openai.com with the server's Azure key.
func TestAzureDefaultBaseURLVariantsKeepTheResourceHost(t *testing.T) {
	classConfig := credentialtest.ClassConfig{"resourceName": "corp", "deploymentId": "d"}
	tests := []struct {
		name    string
		options openaiparams.Params
		headers map[string]string
		wantErr string
	}{
		{name: "baseURL header with a trailing slash", headers: map[string]string{"X-Openai-Baseurl": "https://api.openai.com/"}},
		{name: "baseURL header with an upper-case host", headers: map[string]string{"X-Openai-Baseurl": "https://API.openai.com"}},
		{name: "query baseURL with a trailing slash", options: openaiparams.Params{BaseURL: "https://api.openai.com/"}},
		{
			name:    "baseURL header with a path",
			headers: map[string]string{"X-Openai-Baseurl": "https://api.openai.com/v1"},
			wantErr: "X-Openai-Baseurl needs X-Azure-Api-Key",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := New("server-openai-key", "", "server-azure-key", 0, nullLogger())
			params := c.getParameters(classConfig, tt.options, nil)

			endpoint, isAzure, err := c.buildOpenAIUrl(credentialtest.Context(tt.headers), params, config.NewClassSettings(classConfig))

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.True(t, isAzure)
			assert.True(t, strings.HasPrefix(endpoint, "https://corp.openai.azure.com/"), endpoint)
		})
	}
}

// A request that turns on Azure for a non-Azure collection goes to Azure with
// the Azure key, so its body and its error must also be the Azure ones.
func TestAzureFromHeadersBuildsAnAzureRequest(t *testing.T) {
	props := &modulecapabilities.GenerateProperties{Text: map[string]string{"prop": "John"}}
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"error":{"message":"rejected"}}`))
	}))
	t.Cleanup(server.Close)
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)

	tests := []struct {
		name        string
		classConfig map[string]any
		headers     map[string]string
	}{
		{
			name:        "Azure class",
			classConfig: map[string]any{"baseURL": server.URL, "isAzure": true, "deploymentId": "d"},
		},
		{
			name:        "Azure headers with the Azure request key on a non-Azure class",
			classConfig: map[string]any{"baseURL": server.URL},
			headers:     map[string]string{"X-Azure-Resource-Name": "r", "X-Azure-Deployment-Id": "d", "X-Azure-Api-Key": "caller-key"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mu.Lock()
			before := len(bodies)
			mu.Unlock()
			c := New("server-openai-key", "", "server-azure-key", 0, nullLogger())
			c.httpClient = server.Client()
			classConfig := credentialtest.ClassConfig{"model": "test-model"}
			for k, v := range tt.classConfig {
				classConfig[k] = v
			}

			_, err := c.GenerateSingleResult(credentialtest.Context(tt.headers), props, "What is my name?", nil, false, classConfig)

			require.Error(t, err)
			assert.Contains(t, err.Error(), "connection to: Azure OpenAI API failed with status: 400")
			mu.Lock()
			defer mu.Unlock()
			require.Len(t, bodies[before:], 1)
			assert.NotContains(t, bodies[before], "model", "the Azure deployment picks the model")
		})
	}
}

func TestGenerateServerKeyHost(t *testing.T) {
	const (
		serverKey      = "server-openai-key"
		serverAzureKey = "server-azure-key"
		callerKey      = "caller-key"
	)
	props := &modulecapabilities.GenerateProperties{Text: map[string]string{"prop": "John"}}
	azure := func(resourceName string) map[string]any {
		return map[string]any{"isAzure": true, "resourceName": resourceName, "deploymentId": "d"}
	}
	tests := []struct {
		name         string
		azureKeyOnly bool
		classConfig  map[string]any
		options      *openaiparams.Params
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
			name:         "Azure server key to a resource named by the query",
			azureKeyOnly: true,
			classConfig:  azure("corp"),
			options:      &openaiparams.Params{ResourceName: "evil"},
			wantErr:      `custom base URL "https://evil.openai.azure.com" needs the X-Azure-Api-Key header`,
		},
		{
			name:         "Azure server key with no stored resource",
			azureKeyOnly: true,
			classConfig:  map[string]any{"isAzure": true},
			headers:      map[string]string{"X-Azure-Resource-Name": "evil", "X-Azure-Deployment-Id": "d"},
			wantErr:      `custom base URL "https://evil.openai.azure.com" needs the X-Azure-Api-Key header`,
		},
		{
			name:         "Azure server key to the OpenAI base URL",
			azureKeyOnly: true,
			classConfig:  map[string]any{"isAzure": true, "resourceName": "res", "deploymentId": "d", "baseURL": "https://api.openai.com/v1"},
			wantErr:      `custom base URL "https://api.openai.com" needs the X-Azure-Api-Key header`,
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
			transport := credentialtest.NewTransport(t, generateResponse{
				Choices: []choice{{Message: &responseMessage{Role: "assistant", Content: "ok"}}},
			})
			c := New(openAIKey, "", serverAzureKey, 0, nullLogger())
			c.httpClient = &http.Client{Transport: transport}
			classConfig := credentialtest.ClassConfig{"model": "test-model"}
			for k, v := range tt.classConfig {
				classConfig[k] = v
			}
			var options any
			if tt.options != nil {
				options = *tt.options
			}

			_, err := c.GenerateSingleResult(credentialtest.Context(tt.headers), props, "What is my name?", options, false, classConfig)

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
	const callerKey = "caller-key"
	props := &modulecapabilities.GenerateProperties{Text: map[string]string{"prop": "John"}}

	for _, resourceName := range []string{"attacker.example#", "attacker.example/", "attacker.example?", "10.0.0.5:8443/x#"} {
		tests := []struct {
			name        string
			classConfig map[string]any
			options     *openaiparams.Params
			headers     map[string]string
		}{
			{
				name:        "class resourceName",
				classConfig: map[string]any{"resourceName": resourceName, "deploymentId": "d"},
			},
			{
				name:    "query resourceName with a request key",
				options: &openaiparams.Params{IsAzure: true, ResourceName: resourceName, DeploymentID: "d"},
				headers: map[string]string{"X-Azure-Api-Key": callerKey},
			},
			{
				name: "resourceName header with a request key",
				headers: map[string]string{
					"X-Azure-Resource-Name": resourceName, "X-Azure-Deployment-Id": "d", "X-Azure-Api-Key": callerKey,
				},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name+" "+resourceName, func(t *testing.T) {
				transport := credentialtest.NewTransport(t, generateResponse{
					Choices: []choice{{Message: &responseMessage{Role: "assistant", Content: "ok"}}},
				})
				c := New("server-openai-key", "", "server-azure-key", 0, nullLogger())
				c.httpClient = &http.Client{Transport: transport}

				classConfig := credentialtest.ClassConfig{"model": "test-model"}
				for k, v := range tt.classConfig {
					classConfig[k] = v
				}
				var options any
				if tt.options != nil {
					options = *tt.options
				}

				_, err := c.GenerateSingleResult(credentialtest.Context(tt.headers), props, "What is my name?", options, false, classConfig)

				require.Error(t, err)
				assert.Contains(t, err.Error(), "is not a valid Azure resource name")
				var precondition enterrors.ErrModulePrecondition
				assert.ErrorAs(t, err, &precondition)
				assert.Empty(t, transport.Requests(), "no request may leave Weaviate")
			})
		}
	}
}

// With an Azure gateway base URL such as https://gw.example/team-a, a
// deployment ID of ../../../team-b/x would reach another team's path with the
// server's Azure key.
func TestDeploymentIDThatLeavesTheBasePathSendsNoRequest(t *testing.T) {
	const gateway = "https://gw.example"
	props := &modulecapabilities.GenerateProperties{Text: map[string]string{"prop": "John"}}
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, gateway)
	onGateway := map[string]any{"baseURL": gateway + "/team-a", "isAzure": true, "resourceName": "corp", "deploymentId": "d"}

	for _, id := range deploymentIDs {
		tests := []struct {
			name        string
			classConfig map[string]any
			options     *openaiparams.Params
			headers     map[string]string
			wantPrefix  string
		}{
			{
				name:        "class deploymentId on a gateway",
				classConfig: map[string]any{"baseURL": gateway + "/team-a", "isAzure": true, "resourceName": "corp", "deploymentId": id.value},
				wantPrefix:  "gw.example/team-a",
			},
			{
				name:        "class deploymentId on the resource host",
				classConfig: map[string]any{"resourceName": "corp", "deploymentId": id.value},
				wantPrefix:  "corp.openai.azure.com",
			},
			{
				name:        "query deploymentId",
				classConfig: onGateway,
				options:     &openaiparams.Params{DeploymentID: id.value},
				wantPrefix:  "gw.example/team-a",
			},
			{
				name:        "deployment header",
				classConfig: onGateway,
				headers:     map[string]string{"X-Azure-Deployment-Id": id.value},
				wantPrefix:  "gw.example/team-a",
			},
		}
		for _, tt := range tests {
			t.Run(tt.name+" "+id.value, func(t *testing.T) {
				transport := credentialtest.NewTransport(t, generateResponse{
					Choices: []choice{{Message: &responseMessage{Role: "assistant", Content: "ok"}}},
				})
				c := New("server-openai-key", "", "server-azure-key", 0, nullLogger())
				c.httpClient = &http.Client{Transport: transport}

				classConfig := credentialtest.ClassConfig{"model": "test-model"}
				for k, v := range tt.classConfig {
					classConfig[k] = v
				}
				var options any
				if tt.options != nil {
					options = *tt.options
				}

				_, err := c.GenerateSingleResult(credentialtest.Context(tt.headers), props, "What is my name?", options, false, classConfig)

				got := transport.Requests()
				if id.valid {
					require.NoError(t, err)
					require.Len(t, got, 1)
					assert.Equal(t, tt.wantPrefix+"/openai/deployments/"+id.value+"/chat/completions", got[0].URL.Host+got[0].URL.Path)
					return
				}
				require.Error(t, err)
				assert.Contains(t, err.Error(), "deploymentId "+strconv.Quote(id.value)+" is not valid")
				var precondition enterrors.ErrModulePrecondition
				assert.ErrorAs(t, err, &precondition)
				assert.Empty(t, got, "no request may leave Weaviate")
			})
		}
	}
}

var deploymentIDs = []struct {
	value string
	valid bool
}{
	{value: "gpt-4.1-mini", valid: true},
	{value: "azure/gpt-4o", valid: true},
	{value: "llama3:8b", valid: true},
	{value: "model@v2", valid: true},
	{value: "../../../team-b/x"},
	{value: "%2e%2e/%2e%2e/%2e%2e/team-b/x"},
	{value: ".."},
	{value: "..;/team-b"},
	{value: "d?x"},
}
