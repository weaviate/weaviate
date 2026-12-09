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
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/build"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modulecomponents/apikey"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

func TestBuildURL(t *testing.T) {
	tests := []struct {
		name            string
		useGenerativeAI bool
		apiEndpoint     string
		projectID       string
		modelID         string
		location        string
		expectedURL     string
	}{
		{
			name:            "Vertex AI with location",
			useGenerativeAI: false,
			apiEndpoint:     "europe-west1-aiplatform.googleapis.com",
			projectID:       "my-project",
			modelID:         "gemini-embedding-001",
			location:        "europe-west1",
			expectedURL:     "https://europe-west1-aiplatform.googleapis.com/v1/projects/my-project/locations/europe-west1/publishers/google/models/gemini-embedding-001:predict",
		},
		{
			name:            "Generative AI endpoint ignores location",
			useGenerativeAI: true,
			apiEndpoint:     "generativelanguage.googleapis.com",
			projectID:       "",
			modelID:         "gemini-embedding-001",
			location:        "europe-west1",
			expectedURL:     "https://generativelanguage.googleapis.com/v1beta/models/gemini-embedding-001:batchEmbedContents",
		},
		{
			name:            "Legacy PaLM model ignores location",
			useGenerativeAI: true,
			apiEndpoint:     "generativelanguage.googleapis.com",
			projectID:       "",
			modelID:         "embedding-gecko-001",
			location:        "europe-west1",
			expectedURL:     "https://generativelanguage.googleapis.com/v1beta3/models/embedding-gecko-001:batchEmbedText",
		},
		{
			name:            "Vertex AI escapes model",
			useGenerativeAI: false,
			apiEndpoint:     "us-central1-aiplatform.googleapis.com",
			projectID:       "my-project",
			modelID:         "m/../x?y#z",
			location:        "us-central1",
			expectedURL:     "https://us-central1-aiplatform.googleapis.com/v1/projects/my-project/locations/us-central1/publishers/google/models/m%2F..%2Fx%3Fy%23z:predict",
		},
		{
			name:            "Generative AI endpoint escapes model",
			useGenerativeAI: true,
			apiEndpoint:     "generativelanguage.googleapis.com",
			modelID:         "m/../x?y#z",
			expectedURL:     "https://generativelanguage.googleapis.com/v1beta/models/m%2F..%2Fx%3Fy%23z:batchEmbedContents",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := buildURL(tt.useGenerativeAI, tt.apiEndpoint, tt.projectID, tt.modelID, tt.location)
			assert.Equal(t, tt.expectedURL, url)
		})
	}
}

func TestVectorizeRejectsUnsafeURLSettings(t *testing.T) {
	tests := []struct {
		name   string
		config settings
	}{
		{
			name:   "apiEndpoint outside the Google API domain",
			config: settings{ApiEndpoint: "attacker.example.com", ProjectID: "project", Model: "model", Location: "us-central1"},
		},
		{
			name:   "location carrying a host",
			config: settings{ApiEndpoint: "us-central1-aiplatform.googleapis.com", ProjectID: "project", Model: "model", Location: "attacker.example.com/"},
		},
		{
			name:   "projectId carrying path segments",
			config: settings{ApiEndpoint: "us-central1-aiplatform.googleapis.com", ProjectID: "a/../../other", Model: "model", Location: "us-central1"},
		},
		{
			name:   "Vertex AI model that is a dot segment",
			config: settings{ApiEndpoint: "us-central1-aiplatform.googleapis.com", ProjectID: "project", Model: "..", Location: "us-central1"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &google{
				apiKey:       "apiKey",
				httpClient:   &http.Client{},
				googleApiKey: apikey.NewGoogleApiKey(),
				urlBuilderFn: func(useGenerativeAI bool, apiEndpoint, projectID, modelID, location string) string {
					t.Fatal("must not build a request URL for rejected settings")
					return ""
				},
				logger: nullLogger(),
			}

			_, err := c.vectorize(context.Background(), []string{"This is my text"}, retrievalDocument, "", tt.config)

			require.Error(t, err)
		})
	}
}

func TestClient(t *testing.T) {
	t.Run("when all is fine", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		c := &google{
			apiKey:       "apiKey",
			httpClient:   &http.Client{},
			googleApiKey: apikey.NewGoogleApiKey(),
			urlBuilderFn: func(useGenerativeAI bool, apiEndpoint, projectID, modelID, location string) string {
				assert.Equal(t, "us-central1-aiplatform.googleapis.com", apiEndpoint)
				assert.Equal(t, "project", projectID)
				assert.Equal(t, "model", modelID)
				assert.Equal(t, "us-central1", location)
				return server.URL
			},
			logger: nullLogger(),
		}
		expected := expectedTextVectorization("This is my text")
		res, err := c.vectorize(context.Background(), []string{"This is my text"}, retrievalDocument, "",
			settings{
				ApiEndpoint: "us-central1-aiplatform.googleapis.com",
				ProjectID:   "project",
				Model:       "model",
				Location:    "us-central1",
			})

		assert.Nil(t, err)
		assert.Equal(t, expected, res)
	})

	t.Run("when the context is expired", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		c := &google{
			apiKey:       "apiKey",
			httpClient:   &http.Client{},
			googleApiKey: apikey.NewGoogleApiKey(),
			urlBuilderFn: staticURLBuilder(server.URL),
			logger:       nullLogger(),
		}
		ctx, cancel := context.WithDeadline(context.Background(), time.Now())
		defer cancel()

		_, err := c.vectorize(ctx, []string{"This is my text"}, retrievalDocument, "", settings{})

		require.NotNil(t, err)
		assert.Contains(t, err.Error(), "context deadline exceeded")
	})

	t.Run("when the server returns an error", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{
			t:           t,
			serverError: errors.Errorf("nope, not gonna happen"),
		})
		defer server.Close()
		c := &google{
			apiKey:       "apiKey",
			httpClient:   &http.Client{},
			googleApiKey: apikey.NewGoogleApiKey(),
			urlBuilderFn: staticURLBuilder(server.URL),
			logger:       nullLogger(),
		}
		_, err := c.vectorize(context.Background(), []string{"This is my text"}, retrievalDocument, "", settings{})

		require.NotNil(t, err)
		assert.EqualError(t, err, "connection to Google failed with status: 500 error: nope, not gonna happen")
	})

	t.Run("when Palm key is passed using X-Palm-Api-Key header", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		c := &google{
			apiKey:       "",
			httpClient:   &http.Client{},
			googleApiKey: apikey.NewGoogleApiKey(),
			urlBuilderFn: staticURLBuilder(server.URL),
			logger:       nullLogger(),
		}
		ctxWithValue := context.WithValue(context.Background(),
			"X-Palm-Api-Key", []string{"some-key"})

		expected := expectedTextVectorization("This is my text")
		res, err := c.vectorize(ctxWithValue, []string{"This is my text"}, retrievalDocument, "", settings{})

		require.Nil(t, err)
		assert.Equal(t, expected, res)
	})

	t.Run("when Palm key is empty", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		c := &google{
			apiKey:       "",
			httpClient:   &http.Client{},
			googleApiKey: apikey.NewGoogleApiKey(),
			urlBuilderFn: staticURLBuilder(server.URL),
			logger:       nullLogger(),
		}
		ctx, cancel := context.WithDeadline(context.Background(), time.Now())
		defer cancel()

		_, err := c.vectorize(ctx, []string{"This is my text"}, retrievalDocument, "", settings{})

		require.NotNil(t, err)
		assert.Equal(t, err.Error(), "Google API Key: no api key found "+
			"neither in request header: X-Palm-Api-Key or X-Goog-Api-Key or X-Goog-Vertex-Api-Key or X-Goog-Studio-Api-Key "+
			"nor in environment variable under PALM_APIKEY or GOOGLE_APIKEY")
	})

	t.Run("when X-Palm-Api-Key header is passed but empty", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		c := &google{
			apiKey:       "",
			googleApiKey: apikey.NewGoogleApiKey(),
			httpClient:   &http.Client{},
			urlBuilderFn: buildURL,
			logger:       nullLogger(),
		}
		ctxWithValue := context.WithValue(context.Background(),
			"X-Palm-Api-Key", []string{""})

		_, err := c.vectorize(ctxWithValue, []string{"This is my text"}, retrievalDocument, "", settings{})

		require.NotNil(t, err)
		assert.Equal(t, "Google API Key: no api key found "+
			"neither in request header: X-Palm-Api-Key or X-Goog-Api-Key or X-Goog-Vertex-Api-Key or X-Goog-Studio-Api-Key "+
			"nor in environment variable under PALM_APIKEY or GOOGLE_APIKEY", err.Error())
	})
}

func staticURLBuilder(url string) func(bool, string, string, string, string) string {
	return func(bool, string, string, string, string) string {
		return url
	}
}

func expectedTextVectorization(input string) *modulecomponents.VectorizationResult[[]float32] {
	return &modulecomponents.VectorizationResult[[]float32]{
		Text:       []string{input},
		Vector:     [][]float32{{0.1, 0.2, 0.3}},
		Dimensions: 3,
	}
}

type fakeHandler struct {
	t           *testing.T
	serverError error
}

func (f *fakeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	assert.Equal(f.t, http.MethodPost, r.Method)
	assert.Equal(f.t, "weaviate", r.Header.Get("x-goog-api-client"))

	if f.writeError(w) {
		return
	}

	req := f.readRequest(r)
	assert.Greater(f.t, len(req.Instances[0].Content), 0)
	writeJSON(f.t, w, f.successResponse())
}

func (f *fakeHandler) writeError(w http.ResponseWriter) bool {
	if f.serverError == nil {
		return false
	}

	w.WriteHeader(http.StatusInternalServerError)
	writeJSON(f.t, w, &embeddingsResponse{
		Error: &googleApiError{
			Code:    http.StatusInternalServerError,
			Status:  "error",
			Message: f.serverError.Error(),
		},
	})

	return true
}

func (f *fakeHandler) readRequest(r *http.Request) embeddingsRequest {
	bodyBytes, err := io.ReadAll(r.Body)
	require.Nil(f.t, err)
	defer r.Body.Close()

	var req embeddingsRequest
	require.Nil(f.t, json.Unmarshal(bodyBytes, &req))

	require.NotNil(f.t, req)
	require.Len(f.t, req.Instances, 1)
	return req
}

func (f *fakeHandler) successResponse() *embeddingsResponse {
	return &embeddingsResponse{
		Predictions: []prediction{
			{
				Embeddings: embeddings{
					Values: []float32{0.1, 0.2, 0.3},
				},
			},
		},
	}
}

func writeJSON(t *testing.T, w http.ResponseWriter, body interface{}) {
	outBytes, err := json.Marshal(body)
	require.Nil(t, err)

	w.Write(outBytes)
}

func nullLogger() logrus.FieldLogger {
	l, _ := test.NewNullLogger()
	return l
}

func TestVectorizeRecordsRequestDuration(t *testing.T) {
	aiStudioHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, batchEmbedTextResponse{Embeddings: []embedding{{Values: []float32{0.1, 0.2}}}})
	})
	vertexAI := settings{ApiEndpoint: "aiplatform.googleapis.com", Location: "global", Model: "gemini-embedding-001", Operation: operationInsert}
	aiStudio := settings{ApiEndpoint: "generativelanguage.googleapis.com", Location: "global", Model: "gemini-embedding-001", Operation: operationQuery}
	tests := []struct {
		name         string
		settings     settings
		handler      http.Handler
		closed       bool
		noAPIKey     bool
		wantErr      bool
		wantOp       string
		wantEndpoint string
		wantSamples  uint64
	}{
		{name: "Vertex AI successful request", settings: vertexAI, handler: &fakeHandler{t: t}, wantOp: "text2vec-google:insert", wantEndpoint: "vertex_ai:global:gemini-embedding-001", wantSamples: 1},
		{name: "Vertex AI server error", settings: vertexAI, handler: &fakeHandler{t: t, serverError: errors.New("nope")}, wantErr: true, wantOp: "text2vec-google:insert", wantEndpoint: "vertex_ai:global:gemini-embedding-001", wantSamples: 1},
		{name: "Vertex AI transport error", settings: vertexAI, handler: &fakeHandler{t: t}, closed: true, wantErr: true, wantOp: "text2vec-google:insert", wantEndpoint: "vertex_ai:global:gemini-embedding-001", wantSamples: 1},
		{name: "AI Studio successful request", settings: aiStudio, handler: aiStudioHandler, wantOp: "text2vec-google:query", wantEndpoint: "ai_studio:gemini-embedding-001", wantSamples: 1},
		{name: "missing API key sends no request", settings: vertexAI, handler: &fakeHandler{t: t}, noAPIKey: true, wantErr: true, wantOp: "text2vec-google:insert", wantEndpoint: "vertex_ai:global:gemini-embedding-001"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(tt.handler)
			defer server.Close()
			if tt.closed {
				server.Close()
			}
			c := newMetricsTestClient(server.URL)
			if tt.noAPIKey {
				c.apiKey = ""
			}
			before := requestDurationSampleCount(t, tt.wantOp, tt.wantEndpoint)

			_, err := c.vectorize(context.Background(), []string{"This is my text"}, retrievalDocument, "", tt.settings)

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, before+tt.wantSamples, requestDurationSampleCount(t, tt.wantOp, tt.wantEndpoint))
		})
	}
}

func TestVectorizeRecordsOperation(t *testing.T) {
	cfg := fakeClassConfig{
		"apiEndpoint": "aiplatform.googleapis.com",
		"location":    "global",
		"modelId":     "gemini-embedding-001",
		"projectId":   "project",
	}
	tests := []struct {
		name      string
		vectorize func(c *google) error
		wantOp    string
	}{
		{
			name: "query",
			vectorize: func(c *google) error {
				_, err := c.VectorizeQuery(context.Background(), []string{"This is my text"}, cfg)
				return err
			},
			wantOp: "text2vec-google:query",
		},
		{
			name: "object",
			vectorize: func(c *google) error {
				_, _, _, err := c.Vectorize(context.Background(), []string{"This is my text"}, cfg)
				return err
			},
			wantOp: "text2vec-google:insert",
		},
		{
			name: "object with title property",
			vectorize: func(c *google) error {
				_, err := c.VectorizeWithTitleProperty(context.Background(), []string{"This is my text"}, "title", cfg)
				return err
			},
			wantOp: "text2vec-google:insert",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(&fakeHandler{t: t})
			defer server.Close()
			c := newMetricsTestClient(server.URL)
			endpoint := "vertex_ai:global:gemini-embedding-001"
			before := requestDurationSampleCount(t, tt.wantOp, endpoint)

			require.NoError(t, tt.vectorize(c))

			assert.Equal(t, before+1, requestDurationSampleCount(t, tt.wantOp, endpoint))
		})
	}
}

func newMetricsTestClient(url string) *google {
	return &google{
		apiKey:       "apiKey",
		httpClient:   &http.Client{},
		googleApiKey: apikey.NewGoogleApiKey(),
		urlBuilderFn: staticURLBuilder(url),
		logger:       nullLogger(),
	}
}

func requestDurationSampleCount(t *testing.T, op, endpoint string) uint64 {
	t.Helper()
	observer := monitoring.GetMetrics().ModuleExternalRequestDuration.WithLabelValues(op, endpoint)
	var m dto.Metric
	require.NoError(t, observer.(prometheus.Metric).Write(&m))
	return m.GetHistogram().GetSampleCount()
}

type fakeClassConfig map[string]any

func (f fakeClassConfig) Class() map[string]any                           { return f }
func (f fakeClassConfig) ClassByModuleName(string) map[string]any         { return f }
func (f fakeClassConfig) Property(string) map[string]any                  { return nil }
func (f fakeClassConfig) Tenant() string                                  { return "" }
func (f fakeClassConfig) TargetVector() string                            { return "" }
func (f fakeClassConfig) PropertiesDataTypes() map[string]schema.DataType { return nil }
func (f fakeClassConfig) Config() *config.Config                          { return nil }

func TestGoogleAPIClientHeader(t *testing.T) {
	orig := build.Version
	t.Cleanup(func() { build.Version = orig })

	tests := []struct {
		name    string
		version string
		want    string
	}{
		{name: "empty version", version: "", want: "weaviate"},
		{name: "nonempty version", version: "1.2.3", want: "weaviate/1.2.3"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			build.Version = tt.version
			assert.Equal(t, tt.want, googleAPIClientHeader())
		})
	}
}
