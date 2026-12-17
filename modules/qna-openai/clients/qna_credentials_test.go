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
	"strconv"
	"testing"

	"github.com/weaviate/weaviate/usecases/modulecomponents"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestServerCredentialsOnlyGoToTheConfiguredHost(t *testing.T) {
	const (
		serverKey      = "server-openai-key"
		serverAzureKey = "server-azure-key"
		callerKey      = "caller-key"
		gateway        = "https://gw.example"
	)
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, gateway)

	tests := []struct {
		name         string
		classConfig  map[string]any
		headers      map[string]string
		wantErr      string
		wantHost     string
		wantAuth     string
		wantAzureKey string
	}{
		{
			name:    "baseURL header without a request key",
			headers: map[string]string{"X-Openai-Baseurl": gateway},
			wantErr: "X-Openai-Baseurl needs X-Openai-Api-Key",
		},
		{
			name:     "baseURL header with a request key",
			wantHost: "gw.example",
			headers:  map[string]string{"X-Openai-Baseurl": gateway, "X-Openai-Api-Key": callerKey},
			wantAuth: "Bearer " + callerKey,
		},
		{
			name:        "class baseURL gets the server key",
			wantHost:    "gw.example",
			classConfig: map[string]any{"baseURL": gateway},
			wantAuth:    "Bearer " + serverKey,
		},
		{
			name:         "Azure ignores the baseURL header, which its URL does not use",
			wantHost:     "corp.openai.azure.com",
			classConfig:  map[string]any{"resourceName": "corp", "deploymentId": "d"},
			headers:      map[string]string{"X-Openai-Baseurl": "https://elsewhere.example.com"},
			wantAzureKey: serverAzureKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transport := credentialtest.NewTransport(t, answersResponse{Choices: []choice{{Text: "John"}}})
			c := New(serverKey, "", serverAzureKey, 0, nullLogger())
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

func TestResourceNameThatIsNotAHostLabelSendsNoRequest(t *testing.T) {
	for _, resourceName := range []string{"attacker.example#", "attacker.example/", "attacker.example?", "10.0.0.5:8443/x#"} {
		tests := []struct {
			name        string
			classConfig map[string]any
			headers     map[string]string
		}{
			{
				name:        "class resourceName",
				classConfig: map[string]any{"resourceName": resourceName, "deploymentId": "d"},
			},
			{
				name:        "resourceName header with a request key",
				classConfig: map[string]any{"resourceName": "corp", "deploymentId": "d"},
				headers:     map[string]string{"X-Azure-Resource-Name": resourceName, "X-Azure-Api-Key": "caller-key"},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name+" "+resourceName, func(t *testing.T) {
				transport := credentialtest.NewTransport(t, answersResponse{Choices: []choice{{Text: "John"}}})
				c := New("server-openai-key", "", "server-azure-key", 0, nullLogger())
				c.httpClient = &http.Client{Transport: transport}

				_, err := c.Answer(credentialtest.Context(tt.headers), "My name is John", "What is my name?", credentialtest.ClassConfig(tt.classConfig))

				require.Error(t, err)
				assert.Contains(t, err.Error(), "is not a valid Azure resource name")
				var precondition enterrors.ErrModulePrecondition
				assert.ErrorAs(t, err, &precondition)
				assert.Empty(t, transport.Requests(), "no request may leave Weaviate")
			})
		}
	}
}

// The qna-openai Azure URL always uses <resourceName>.openai.azure.com, so a
// deployment ID that leaves the deployments path stays on the resource that
// owns the key. It is rejected like in the other OpenAI clients.
func TestDeploymentIDThatLeavesTheBasePathSendsNoRequest(t *testing.T) {
	for _, id := range deploymentIDs {
		tests := []struct {
			name        string
			classConfig map[string]any
			headers     map[string]string
		}{
			{
				name:        "class deploymentId",
				classConfig: map[string]any{"resourceName": "corp", "deploymentId": id.value},
			},
			{
				name:        "deployment header",
				classConfig: map[string]any{"resourceName": "corp", "deploymentId": "d"},
				headers:     map[string]string{"X-Azure-Deployment-Id": id.value},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name+" "+id.value, func(t *testing.T) {
				transport := credentialtest.NewTransport(t, answersResponse{Choices: []choice{{Text: "John"}}})
				c := New("server-openai-key", "", "server-azure-key", 0, nullLogger())
				c.httpClient = &http.Client{Transport: transport}

				_, err := c.Answer(credentialtest.Context(tt.headers), "My name is John", "What is my name?", credentialtest.ClassConfig(tt.classConfig))

				got := transport.Requests()
				if id.valid {
					require.NoError(t, err)
					require.Len(t, got, 1)
					assert.Equal(t, "corp.openai.azure.com/openai/deployments/"+id.value+"/completions", got[0].URL.Host+got[0].URL.Path)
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
