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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	awsparams "github.com/weaviate/weaviate/modules/generative-aws/parameters"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func nullLogger() logrus.FieldLogger {
	l, _ := test.NewNullLogger()
	return l
}

func TestAWS_ModelChecks(t *testing.T) {
	c := &awsClient{}
	// Amazon
	assert.True(t, c.isAmazonNovaModel("amazon.nova-micro-v1:0"))
	assert.True(t, c.isAmazonNovaModel("us.amazon.nova-micro-v1:0"))
	assert.False(t, c.isAmazonTitanModel("us.amazon.nova-micro-v1:0"))
	assert.False(t, c.isAmazonTitanModel("amazon.nova-micro-v1:0"))
	assert.True(t, c.isAmazonTitanModel("us.amazon.titan-text-lite-v1"))
	assert.True(t, c.isAmazonTitanModel("amazon.titan-text-lite-v1"))
	// Anthropic — Messages API models (Claude 3.x, 4.x, future families)
	assert.True(t, c.isAnthropicModel("anthropic.claude-3-7-sonnet-20250219-v1:0"))
	assert.True(t, c.isAnthropicModel("us.anthropic.claude-3-7-sonnet-20250219-v1:0"))
	assert.False(t, c.isAnthropicLegacyModel("anthropic.claude-3-7-sonnet-20250219-v1:0"))
	assert.False(t, c.isAnthropicLegacyModel("us.anthropic.claude-3-7-sonnet-20250219-v1:0"))
	assert.False(t, c.isAmazonTitanModel("anthropic.claude-3-7-sonnet-20250219-v1:0"))
	assert.True(t, c.isAnthropicModel("anthropic.claude-sonnet-4-5-20250929-v1:0"))
	assert.True(t, c.isAnthropicModel("us.anthropic.claude-sonnet-4-5-20250929-v1:0"))
	assert.False(t, c.isAnthropicLegacyModel("anthropic.claude-sonnet-4-5-20250929-v1:0"))
	assert.False(t, c.isAnthropicLegacyModel("anthropic.claude-sonnet-4-20250514-v1:0"))
	assert.False(t, c.isAnthropicLegacyModel("anthropic.claude-haiku-4-5-20251001-v1:0"))
	assert.False(t, c.isAnthropicLegacyModel("anthropic.claude-opus-4-1-20250805-v1:0"))
	// Anthropic — legacy text-completion API (claude-v1, claude-v2, claude-instant)
	assert.True(t, c.isAnthropicModel("anthropic.claude-v2"))
	assert.True(t, c.isAnthropicModel("anthropic.claude-instant-v1"))
	assert.True(t, c.isAnthropicLegacyModel("anthropic.claude-v2"))
	assert.True(t, c.isAnthropicLegacyModel("anthropic.claude-v2:1"))
	assert.True(t, c.isAnthropicLegacyModel("anthropic.claude-instant-v1"))
	// Cohere
	assert.True(t, c.isCohereCommandRModel("cohere.command-r-v1:0"))
	assert.True(t, c.isCohereCommandRModel("us.cohere.command-r-v1:0"))
	assert.True(t, c.isCohereModel("cohere.command-r-v1:0"))
	assert.True(t, c.isCohereModel("us.cohere.command-r-v1:0"))
	// Meta
	assert.True(t, c.isMetaModel("meta.llama3-70b-instruct-v1:0"))
	assert.True(t, c.isMetaModel("us.meta.llama3-70b-instruct-v1:0"))
	// Mistral
	assert.True(t, c.isMistralAIModel("mistral.mistral-large-2402-v1:0"))
	assert.True(t, c.isMistralAIModel("us.mistral.mistral-large-2402-v1:0"))
}

func TestBedrockClaudeMessagesImageMediaType(t *testing.T) {
	png := "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYGAAAAAEAAH2FzhVAAAAAElFTkSuQmCC"
	client := &awsClient{}
	request, err := client.createRequestBody("Describe the image", awsparams.Params{
		Service: "bedrock",
		Model:   "anthropic.claude-3-7-sonnet-20250219-v1:0",
		Images:  []*string{&png},
	}, nil)
	require.NoError(t, err)
	body, err := json.Marshal(request)
	require.NoError(t, err)
	assert.JSONEq(t, fmt.Sprintf(`{
		"anthropic_version":"bedrock-2023-05-31",
		"messages":[{"role":"user","content":[
			{"type":"text","text":"Image 1:"},
			{"type":"image","source":{"type":"base64","media_type":"image/png","data":%q}},
			{"type":"text","text":"Describe the image"}
		]}]
	}`, png), string(body))
}

func TestAWS_GetAnswer(t *testing.T) {
	t.Run("when the server has a successful answer ", func(t *testing.T) {
		t.Skip("Skipping this test for now")
		handler := &testAnswerHandler{
			t: t,
		}
		server := httptest.NewServer(handler)
		defer server.Close()

		c := &awsClient{
			httpClient:   &http.Client{},
			logger:       nullLogger(),
			awsAccessKey: "123",
			awsSecretKey: "123",
			buildBedrockUrlFn: func(service, region, model string) string {
				return server.URL
			},
			buildSagemakerUrlFn: func(service, region, endpoint string) string {
				return server.URL
			},
		}

		props := []*modulecapabilities.GenerateProperties{{Text: map[string]string{"prop": "My name is john"}}}
		expected := modulecapabilities.GenerateResponse{
			Result: ptString("John"),
		}

		res, err := c.GenerateAllResults(context.Background(), props, "What is my name?", nil, false, nil)

		assert.Nil(t, err)
		assert.Equal(t, expected, res)
	})

	t.Run("when the server has a an error", func(t *testing.T) {
		t.Skip("Skipping this test for now")
		server := httptest.NewServer(&testAnswerHandler{
			t: t,
		})
		defer server.Close()

		c := &awsClient{
			httpClient:   &http.Client{},
			logger:       nullLogger(),
			awsAccessKey: "123",
			awsSecretKey: "123",
			buildBedrockUrlFn: func(service, region, model string) string {
				return server.URL
			},
			buildSagemakerUrlFn: func(service, region, endpoint string) string {
				return server.URL
			},
		}

		props := []*modulecapabilities.GenerateProperties{{Text: map[string]string{"prop": "My name is john"}}}

		_, err := c.GenerateAllResults(context.Background(), props, "What is my name?", nil, false, nil)

		require.NotNil(t, err)
		assert.EqualError(t, err, "connection to AWS failed with status: 200 error: some error from the server")
	})
}

type testAnswerHandler struct {
	t *testing.T
}

func (f *testAnswerHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	assert.Equal(f.t, http.MethodPost, r.Method)

	bodyBytes, err := io.ReadAll(r.Body)
	require.Nil(f.t, err)
	defer r.Body.Close()

	var outBytes []byte
	authHeader := r.Header["Authorization"][0]
	if strings.Contains(authHeader, "bedrock") {
		var request bedrockAmazonGenerateRequest
		require.Nil(f.t, json.Unmarshal(bodyBytes, &request))

		outBytes, err = json.Marshal(request)
		require.Nil(f.t, err)
	}

	w.Write(outBytes)
}

func ptString(in string) *string {
	return &in
}

func TestGenerateRefusesInvalidRegion(t *testing.T) {
	headerCredentials := map[string]string{"X-Aws-Access-Key": "caller-access", "X-Aws-Secret-Key": "caller-secret"}
	tests := []struct {
		name            string
		envCredentials  bool
		headers         map[string]string
		region          string
		options         any
		wantRefused     bool
		wantRequestSent bool
	}{
		{
			name:        "header credentials with an invalid stored region",
			headers:     headerCredentials,
			region:      "attacker.example/",
			wantRefused: true,
		},
		{
			name:            "env credentials with a valid stored region",
			envCredentials:  true,
			region:          "us-east-1",
			wantRequestSent: true,
		},
		{
			name:           "query-time region option overrides a valid stored region",
			envCredentials: true,
			region:         "us-east-1",
			options:        awsparams.Params{Region: "attacker.example/"},
			wantRefused:    true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := credentialtest.NewServer(t, sagemakerGenerateResponse{
				Generations: []Generation{{Id: "1", Text: "John"}},
			})
			c := New("", "", "", 0, nullLogger())
			if tt.envCredentials {
				c = New("server-access", "server-secret", "", 0, nullLogger())
			}
			c.httpClient = server.Client()
			c.buildSagemakerUrlFn = func(service, region, endpoint string) string { return server.URL }
			cfg := credentialtest.ClassConfig{"service": "sagemaker", "region": tt.region, "endpoint": "e"}

			_, err := c.Generate(credentialtest.Context(tt.headers), cfg, "What is my name?", nil, tt.options, false)

			var precondition enterrors.ErrModulePrecondition
			assert.Equal(t, tt.wantRefused, errors.As(err, &precondition), "err: %v", err)
			if tt.wantRequestSent {
				require.NoError(t, err)
				assert.Len(t, server.Requests(), 1)
			} else {
				assert.Empty(t, server.Requests(), "no request may leave Weaviate")
			}
		})
	}
}
