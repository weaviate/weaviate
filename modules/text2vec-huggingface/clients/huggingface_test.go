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
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/modules/text2vec-huggingface/ent"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestClient(t *testing.T) {
	t.Run("when all is fine", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
		c := &vectorizer{
			apiKey:     "apiKey",
			httpClient: &http.Client{},
			logger:     nullLogger(),
		}
		expected := &modulecomponents.VectorizationResult[[]float32]{
			Text:       []string{"This is my text"},
			Vector:     [][]float32{{0.1, 0.2, 0.3}},
			Dimensions: 3,
		}
		res, _, _, err := c.Vectorize(context.Background(), []string{"This is my text"},
			fakeClassConfig{classConfig: map[string]interface{}{
				"Model":        "sentence-transformers/gtr-t5-xxl",
				"endpointURL":  server.URL,
				"WaitForModel": false,
				"UseGPU":       false,
				"UseCache":     true,
			}})

		assert.Nil(t, err)
		assert.Equal(t, expected, res)
	})

	t.Run("when the context is expired", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
		c := &vectorizer{
			apiKey:     "apiKey",
			httpClient: &http.Client{},
			logger:     nullLogger(),
		}
		ctx, cancel := context.WithDeadline(context.Background(), time.Now())
		defer cancel()
		_, _, _, err := c.Vectorize(ctx, []string{"This is my text"},
			fakeClassConfig{classConfig: map[string]interface{}{"endpointURL": server.URL}})

		require.NotNil(t, err)
		assert.Contains(t, err.Error(), "context deadline exceeded")
	})

	t.Run("when the server returns an error", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{
			t:           t,
			serverError: errors.Errorf("nope, not gonna happen"),
		})
		defer server.Close()
		t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
		c := &vectorizer{
			apiKey:     "apiKey",
			httpClient: &http.Client{},
			logger:     nullLogger(),
		}
		_, _, _, err := c.Vectorize(context.Background(), []string{"This is my text"},
			fakeClassConfig{classConfig: map[string]interface{}{"endpointURL": server.URL}})

		require.NotNil(t, err)
		assert.Equal(t, err.Error(), "connection to HuggingFace failed with status: 500 error: nope, not gonna happen estimated time: 20")
	})

	t.Run("when HuggingFace key is passed using X-Huggingface-Api-Key header", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
		c := &vectorizer{
			apiKey:     "",
			httpClient: &http.Client{},
			logger:     nullLogger(),
		}
		ctxWithValue := context.WithValue(context.Background(),
			"X-Huggingface-Api-Key", []string{"some-key"})

		expected := &modulecomponents.VectorizationResult[[]float32]{
			Text:       []string{"This is my text"},
			Vector:     [][]float32{{0.1, 0.2, 0.3}},
			Dimensions: 3,
		}

		res, _, _, err := c.Vectorize(ctxWithValue, []string{"This is my text"},
			fakeClassConfig{classConfig: map[string]interface{}{
				"Model":        "sentence-transformers/gtr-t5-xxl",
				"endpointURL":  server.URL,
				"WaitForModel": true,
				"UseGPU":       false,
				"UseCache":     true,
			}})

		require.Nil(t, err)
		assert.Equal(t, expected, res)
	})

	t.Run("when a request requires an API KEY", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{
			t:           t,
			serverError: errors.Errorf("A valid user or organization token is required"),
		})
		defer server.Close()
		t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
		c := &vectorizer{
			apiKey:     "",
			httpClient: &http.Client{},
			logger:     nullLogger(),
		}
		ctxWithValue := context.WithValue(context.Background(),
			"X-Huggingface-Api-Key", []string{""})

		_, _, _, err := c.Vectorize(ctxWithValue, []string{"This is my text"},
			fakeClassConfig{classConfig: map[string]interface{}{
				"Model":       "sentence-transformers/gtr-t5-xxl",
				"endpointURL": server.URL,
			}})
		require.NotNil(t, err)
		assert.Equal(t, err.Error(), "failed with status: 401 error: A valid user or organization token is required")
	})

	t.Run("when the server returns an error with warnings", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{
			t:           t,
			serverError: errors.Errorf("with warnings"),
		})
		defer server.Close()
		t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
		c := &vectorizer{
			apiKey:     "apiKey",
			httpClient: &http.Client{},
			logger:     nullLogger(),
		}
		_, _, _, err := c.Vectorize(context.Background(), []string{"This is my text"},
			fakeClassConfig{classConfig: map[string]interface{}{"endpointURL": server.URL}})

		require.NotNil(t, err)
		assert.Equal(t, err.Error(), "connection to HuggingFace failed with status: 500 error: with warnings "+
			"warnings: [There was an inference error: CUDA error: all CUDA-capable devices are busy or unavailable\n"+
			"CUDA kernel errors might be asynchronously reported at some other API call,so the stacktrace below might be incorrect.\n"+
			"For debugging consider passing CUDA_LAUNCH_BLOCKING=1.]")
	})
}

type fakeHandler struct {
	t           *testing.T
	serverError error
}

func (f *fakeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	assert.Equal(f.t, http.MethodPost, r.Method)

	if f.serverError != nil {
		switch f.serverError.Error() {
		case "with warnings":
			embeddingError := map[string]interface{}{
				"error": f.serverError.Error(),
				"warnings": []string{
					"There was an inference error: CUDA error: all CUDA-capable devices are busy or unavailable\n" +
						"CUDA kernel errors might be asynchronously reported at some other API call,so the stacktrace below might be incorrect.\n" +
						"For debugging consider passing CUDA_LAUNCH_BLOCKING=1.",
				},
			}
			outBytes, err := json.Marshal(embeddingError)
			require.Nil(f.t, err)

			w.WriteHeader(http.StatusInternalServerError)
			w.Write(outBytes)
			return
		case "A valid user or organization token is required":
			embeddingError := map[string]interface{}{
				"error": "A valid user or organization token is required",
			}
			outBytes, err := json.Marshal(embeddingError)
			require.Nil(f.t, err)

			w.WriteHeader(http.StatusUnauthorized)
			w.Write(outBytes)
			return
		default:
			embeddingError := map[string]interface{}{
				"error":          f.serverError.Error(),
				"estimated_time": 20.0,
			}
			outBytes, err := json.Marshal(embeddingError)
			require.Nil(f.t, err)

			w.WriteHeader(http.StatusInternalServerError)
			w.Write(outBytes)
			return
		}
	}

	bodyBytes, err := io.ReadAll(r.Body)
	require.Nil(f.t, err)
	defer r.Body.Close()

	var b map[string]interface{}
	require.Nil(f.t, json.Unmarshal(bodyBytes, &b))

	textInputs := b["inputs"].([]interface{})
	assert.Greater(f.t, len(textInputs), 0)
	textInput := textInputs[0].(string)
	assert.Greater(f.t, len(textInput), 0)

	// TODO: fix this
	embedding := [][]float32{{0.1, 0.2, 0.3}}
	outBytes, err := json.Marshal(embedding)
	require.Nil(f.t, err)

	w.Write(outBytes)
}

func nullLogger() logrus.FieldLogger {
	l, _ := test.NewNullLogger()
	return l
}

func Test_getURL(t *testing.T) {
	v := &vectorizer{}

	tests := []struct {
		name   string
		config ent.VectorizationConfig
		want   string
	}{
		{
			name: "Facebook DPR model",
			config: ent.VectorizationConfig{
				Model: "sentence-transformers/facebook-dpr-ctx_encoder-multiset-base",
			},
			want: "https://router.huggingface.co/hf-inference/models/sentence-transformers/facebook-dpr-ctx_encoder-multiset-base/pipeline/feature-extraction",
		},
		{
			name: "BERT base model (uncased)",
			config: ent.VectorizationConfig{
				Model: "bert-base-uncased",
			},
			want: "https://router.huggingface.co/hf-inference/models/bert-base-uncased/pipeline/feature-extraction",
		},
		{
			name: "BERT base model (uncased)",
			config: ent.VectorizationConfig{
				EndpointURL: "https://self-hosted-instance.com/bert-base-uncased",
			},
			want: "https://self-hosted-instance.com/bert-base-uncased",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, v.getURL(tt.config))
		})
	}
}

func TestVectorizeServerKeyHost(t *testing.T) {
	const (
		serverKey = "server-key"
		callerKey = "caller-key"
		foreign   = "https://attacker.example/embed"
	)
	tests := []struct {
		name      string
		serverKey string
		endpoint  string
		headers   map[string]string
		wantErr   string
		wantHost  string
		wantAuth  string
	}{
		{
			name:      "server key to the default endpoint",
			serverKey: serverKey,
			wantHost:  "router.huggingface.co",
			wantAuth:  "Bearer " + serverKey,
		},
		{
			name:      "server key to a stored foreign endpoint",
			serverKey: serverKey,
			endpoint:  foreign,
			wantErr:   `custom base URL "https://attacker.example" needs the X-Huggingface-Api-Key header`,
		},
		{
			name:      "caller's own key to a stored foreign endpoint",
			serverKey: serverKey,
			endpoint:  foreign,
			headers:   map[string]string{"X-Huggingface-Api-Key": callerKey},
			wantHost:  "attacker.example",
			wantAuth:  "Bearer " + callerKey,
		},
		{
			name:     "no key to a stored foreign endpoint",
			endpoint: foreign,
			wantHost: "attacker.example",
		},
		{
			name:      "server key to an Inference Endpoint",
			serverKey: serverKey,
			endpoint:  "https://abc123.us-east-1.aws.endpoints.huggingface.cloud/embed",
			wantHost:  "abc123.us-east-1.aws.endpoints.huggingface.cloud",
			wantAuth:  "Bearer " + serverKey,
		},
		{
			name:      "server key to a lookalike of an Inference Endpoint",
			serverKey: serverKey,
			endpoint:  "https://abc123.endpoints.huggingface.cloud.attacker.example/embed",
			wantErr:   "needs the X-Huggingface-Api-Key header",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
			transport := credentialtest.NewTransport(t, [][]float32{{0.1, 0.2, 0.3}})
			c := New(tt.serverKey, 0, nullLogger())
			c.httpClient = &http.Client{Transport: transport}
			classConfig := credentialtest.ClassConfig{}
			if tt.endpoint != "" {
				classConfig["endpointURL"] = tt.endpoint
			}

			_, _, _, err := c.Vectorize(credentialtest.Context(tt.headers), []string{"This is my text"}, classConfig)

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

// Hugging Face's own hosts and Inference Endpoints may receive the server's key without a listing.
func TestServerKeyHosts(t *testing.T) {
	tests := []struct {
		name     string
		url      string
		accepted bool
	}{
		{name: "inference endpoint", url: "https://abc123.us-east-1.aws.endpoints.huggingface.cloud", accepted: true},
		{name: "inference endpoint with a path", url: "https://abc123.us-east-1.aws.endpoints.huggingface.cloud/embed", accepted: true},
		{name: "router", url: "https://router.huggingface.co/hf-inference/models/m/pipeline/feature-extraction", accepted: true},
		{name: "huggingface.co", url: "https://huggingface.co/x", accepted: true},
		{name: "api-inference", url: "https://api-inference.huggingface.co/x", accepted: true},
		{name: "upper case inference endpoint", url: "HTTPS://ABC123.ENDPOINTS.HUGGINGFACE.CLOUD/x", accepted: true},
		{name: "foreign host", url: "https://attacker.example/e"},
		{name: "plaintext inference endpoint", url: "http://abc123.endpoints.huggingface.cloud"},
		{name: "huggingface.co as a prefix of another domain", url: "https://huggingface.co.attacker.example"},
		{name: "huggingface.co as a suffix of another label", url: "https://attackerhuggingface.co"},
		{name: "huggingface.cloud outside endpoints", url: "https://x.huggingface.cloud"},
		{name: "huggingface host as userinfo", url: "https://router.huggingface.co@attacker.example/e"},
		{name: "backslash before a huggingface host", url: `https://attacker.example\@router.huggingface.co`},
		{name: "huggingface host in the path", url: "https://attacker.example/router.huggingface.co"},
		{name: "huggingface host in the fragment", url: "https://attacker.example#.huggingface.co"},
		{name: "other huggingface.co subdomain", url: "https://x.huggingface.co/e"},
		{name: "inference endpoint with the default https port", url: "https://abc123.endpoints.huggingface.cloud:443/embed", accepted: true},
		{name: "port on a huggingface host", url: "https://router.huggingface.co:8443/e"},
		{name: "trailing dot on a huggingface host", url: "https://router.huggingface.co./e"},
		{name: "sub-delimiter in an inference endpoint host", url: "https://attacker.example;.endpoints.huggingface.cloud/e"},
		{name: "bare endpoints.huggingface.cloud", url: "https://endpoints.huggingface.cloud/e"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
			err := modulecomponents.RequireServerKeyHost("server-key", "X-Huggingface-Api-Key", tt.url, []string{"server-key"}, serverKeyHosts(tt.url)...)
			if tt.accepted {
				assert.NoError(t, err)
				return
			}
			assert.Error(t, err)
		})
	}
}
