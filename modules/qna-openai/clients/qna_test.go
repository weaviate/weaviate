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
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/weaviate/weaviate/usecases/modulecomponents"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/modules/qna-openai/ent"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

func nullLogger() logrus.FieldLogger {
	l, _ := test.NewNullLogger()
	return l
}

func TestGetAnswer(t *testing.T) {
	t.Run("when the server has a successful answer ", func(t *testing.T) {
		handler := &testAnswerHandler{
			t: t,
			answer: answersResponse{
				Choices: []choice{{
					FinishReason: "test",
					Index:        0,
					Logprobs:     "",
					Text:         "John",
				}},
				Error: nil,
			},
		}
		server := httptest.NewServer(handler)
		defer server.Close()
		t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)

		c := New("openAIApiKey", "", "", 0, nullLogger())
		c.buildUrlFn = func(baseURL, resourceName, deploymentID string, isAzure bool) (string, error) {
			return buildUrl(server.URL, resourceName, deploymentID, isAzure)
		}

		expected := ent.AnswerResult{
			Text:     "My name is John",
			Question: "What is my name?",
			Answer:   ptString("John"),
		}

		res, err := c.Answer(context.Background(), "My name is John", "What is my name?", nil)

		assert.Nil(t, err)
		assert.Equal(t, expected, *res)
	})

	t.Run("when the server has a an error", func(t *testing.T) {
		server := httptest.NewServer(&testAnswerHandler{
			t: t,
			answer: answersResponse{
				Error: &openAIApiError{
					Message: "some error from the server",
				},
			},
		})
		defer server.Close()
		t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)

		c := New("openAIApiKey", "", "", 0, nullLogger())
		c.buildUrlFn = func(baseURL, resourceName, deploymentID string, isAzure bool) (string, error) {
			return buildUrl(server.URL, resourceName, deploymentID, isAzure)
		}

		_, err := c.Answer(context.Background(), "My name is John", "What is my name?", nil)

		require.NotNil(t, err)
		assert.Error(t, err, "connection to OpenAI failed with status: 500 error: some error from the server")
	})

	t.Run("when the server has a an error and request id header", func(t *testing.T) {
		server := httptest.NewServer(&testAnswerHandler{
			t: t,
			answer: answersResponse{
				Error: &openAIApiError{
					Message: "some error from the server",
				},
			},
			headerRequestID: "some-request-id",
		})
		defer server.Close()
		t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)

		c := New("openAIApiKey", "", "", 0, nullLogger())
		c.buildUrlFn = func(baseURL, resourceName, deploymentID string, isAzure bool) (string, error) {
			return buildUrl(server.URL, resourceName, deploymentID, isAzure)
		}

		_, err := c.Answer(context.Background(), "My name is John", "What is my name?", nil)

		require.NotNil(t, err)
		assert.Error(t, err, "connection to OpenAI failed with status: 500 request-id: some-request-id error: some error from the server")
	})

	t.Run("when X-OpenAI-BaseURL header is passed", func(t *testing.T) {
		c := New("openAIApiKey", "", "", 0, nullLogger())

		ctxWithValue := context.WithValue(context.Background(),
			"X-Openai-Baseurl", []string{"http://base-url-passed-in-header.com"})
		ctxWithValue = context.WithValue(ctxWithValue, "X-Openai-Api-Key", []string{"callerKey"})

		buildURL, err := c.buildOpenAIUrl(ctxWithValue, "http://default-url.com", "", "", false)
		require.NoError(t, err)
		assert.Equal(t, "http://base-url-passed-in-header.com/v1/completions", buildURL)

		buildURL, err = c.buildOpenAIUrl(context.TODO(), "http://default-url.com", "", "", false)
		require.NoError(t, err)
		assert.Equal(t, "http://default-url.com/v1/completions", buildURL)
	})

	t.Run("when X-Azure-DeploymentId is passed", func(t *testing.T) {
		c := New("", "", "", 0, nullLogger())

		ctxWithValue := context.WithValue(context.Background(),
			"X-Azure-Deployment-Id", []string{"headerDeploymentId"})
		ctxWithValue = context.WithValue(ctxWithValue,
			"X-Azure-Resource-Name", []string{"headerResourceName"})

		buildURL, err := c.buildOpenAIUrl(ctxWithValue, "", "", "", true)
		require.NoError(t, err)
		assert.Equal(t, "https://headerResourceName.openai.azure.com/openai/deployments/headerDeploymentId/completions?api-version=2022-12-01", buildURL)
	})
}

func TestAnswerTransportError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.Close()
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)

	c := New("openAIApiKey", "", "", 0, nullLogger())
	c.buildUrlFn = func(baseURL, resourceName, deploymentID string, isAzure bool) (string, error) {
		return buildUrl(server.URL, resourceName, deploymentID, isAzure)
	}

	vec := monitoring.GetMetrics().ModuleExternalError
	series := vec.WithLabelValues("qna", "openai", "OpenAI API", "-1")
	before := testutil.ToFloat64(series)

	_, err := c.Answer(context.Background(), "My name is John", "What is my name?", nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "send POST request")
	assert.Equal(t, before+1, testutil.ToFloat64(series))
}

func TestAnswerResponseStatusCountedOnce(t *testing.T) {
	server := httptest.NewServer(&testAnswerHandler{
		t:      t,
		answer: answersResponse{Choices: []choice{{Text: "John"}}},
	})
	defer server.Close()
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)

	c := New("openAIApiKey", "", "", 0, nullLogger())
	c.buildUrlFn = func(baseURL, resourceName, deploymentID string, isAzure bool) (string, error) {
		return buildUrl(server.URL, resourceName, deploymentID, isAzure)
	}

	vec := monitoring.GetMetrics().ModuleExternalResponseStatus
	series := vec.WithLabelValues("qna", server.URL+"/v1/completions", "200")
	before := testutil.ToFloat64(series)

	_, err := c.Answer(context.Background(), "My name is John", "What is my name?", nil)

	require.NoError(t, err)
	assert.Equal(t, before+1, testutil.ToFloat64(series))
}

type testAnswerHandler struct {
	t *testing.T
	// the test handler will report as not ready before the time has passed
	answer          answersResponse
	headerRequestID string
}

func (f *testAnswerHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	assert.Equal(f.t, "/v1/completions", r.URL.String())
	assert.Equal(f.t, http.MethodPost, r.Method)

	if f.answer.Error != nil && f.answer.Error.Message != "" {
		outBytes, err := json.Marshal(f.answer)
		require.Nil(f.t, err)

		if f.headerRequestID != "" {
			w.Header().Add("x-request-id", f.headerRequestID)
		}
		w.WriteHeader(http.StatusInternalServerError)
		w.Write(outBytes)
		return
	}

	bodyBytes, err := io.ReadAll(r.Body)
	require.Nil(f.t, err)
	defer r.Body.Close()

	var b map[string]interface{}
	require.Nil(f.t, json.Unmarshal(bodyBytes, &b))

	outBytes, err := json.Marshal(f.answer)
	require.Nil(f.t, err)

	w.Write(outBytes)
}

func TestOpenAIApiErrorDecode(t *testing.T) {
	t.Run("getModelStringQuery", func(t *testing.T) {
		type args struct {
			response []byte
		}
		tests := []struct {
			name string
			args args
			want string
		}{
			{
				name: "Error code: missing property",
				args: args{
					response: []byte(`{"message": "failed", "type": "error", "param": "arg..."}`),
				},
				want: "",
			},
			{
				name: "Error code: as int",
				args: args{
					response: []byte(`{"message": "failed", "type": "error", "param": "arg...", "code": 500}`),
				},
				want: "500",
			},
			{
				name: "Error code as string number",
				args: args{
					response: []byte(`{"message": "failed", "type": "error", "param": "arg...", "code": "500"}`),
				},
				want: "500",
			},
			{
				name: "Error code as string text",
				args: args{
					response: []byte(`{"message": "failed", "type": "error", "param": "arg...", "code": "invalid_api_key"}`),
				},
				want: "invalid_api_key",
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				var got *openAIApiError
				err := json.Unmarshal(tt.args.response, &got)
				require.NoError(t, err)

				if got.Code.String() != tt.want {
					t.Errorf("OpenAIerror.code = %v, want %v", got.Code, tt.want)
				}
			})
		}
	})
}

func ptString(in string) *string {
	return &in
}

func TestBuildUrlAzureResourceName(t *testing.T) {
	tests := []struct {
		name         string
		resourceName string
		wantErr      bool
	}{
		{name: "resource name", resourceName: "corp"},
		{name: "digits and hyphens", resourceName: "my-resource-01"},
		{name: "fragment", resourceName: "attacker.example#", wantErr: true},
		{name: "path", resourceName: "attacker.example/", wantErr: true},
		{name: "query", resourceName: "attacker.example?", wantErr: true},
		{name: "address with a port and a path", resourceName: "10.0.0.5:8443/x#", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			endpoint, err := buildUrl("https://api.openai.com", tt.resourceName, "d", true)
			if tt.wantErr {
				assert.ErrorContains(t, err, "is not a valid Azure resource name")
				return
			}
			require.NoError(t, err)
			u, err := url.Parse(endpoint)
			require.NoError(t, err)
			assert.Equal(t, tt.resourceName+".openai.azure.com", u.Host)
		})
	}
}
