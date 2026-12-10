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

package weaviateembed

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/entities/moduletools"
	"github.com/weaviate/weaviate/usecases/modulecomponents"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClient(t *testing.T) {
	t.Run("when all is fine", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		t.Setenv(AllowedBaseURLsEnv, server.URL)
		c := New[[]float32](0, 0, 0)
		expected := &embeddingsResponse[[]float32]{
			Embeddings: [][]float32{{0.1, 0.2, 0.3}},
			Metadata: metadata{
				Model:                 "model",
				TimeTakenInference:    0.1,
				NumEmbeddingsInferred: 1,
				Usage: &modulecomponents.Usage{
					CompletionTokens: 0,
					PromptTokens:     0,
					TotalTokens:      1,
				},
			},
		}
		ctx := context.WithValue(context.Background(), "Authorization", []string{"token"})
		ctx = context.WithValue(ctx, "X-Weaviate-Cluster-Url", []string{server.URL})
		res, err := c.Vectorize(ctx, []string{"input"}, false, nil, "model", server.URL)

		assert.Nil(t, err)
		assert.Equal(t, expected.Embeddings, res.Embeddings)
		assert.Equal(t, expected.Metadata, res.Metadata)
		assert.Nil(t, res.RateLimits)
	})

	t.Run("when the context is expired", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		t.Setenv(AllowedBaseURLsEnv, server.URL)
		c := New[[]float32](0, 0, 0)

		ctx, cancel := context.WithDeadline(context.Background(), time.Now())
		ctx = context.WithValue(ctx, "Authorization", []string{"token"})
		ctx = context.WithValue(ctx, "X-Weaviate-Cluster-Url", []string{server.URL})
		defer cancel()

		_, err := c.Vectorize(ctx, []string{"input"}, false, nil, "model", server.URL)

		require.NotNil(t, err)
		assert.Contains(t, err.Error(), "context deadline exceeded")
	})

	t.Run("when the server returns an error", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{
			t:           t,
			serverError: errors.Errorf("nope, not gonna happen"),
		})
		defer server.Close()
		t.Setenv(AllowedBaseURLsEnv, server.URL)
		c := New[[]float32](0, 0, 0)

		ctx := context.WithValue(context.Background(), "Authorization", []string{"token"})
		ctx = context.WithValue(ctx, "X-Weaviate-Cluster-Url", []string{server.URL})
		_, err := c.Vectorize(ctx, []string{"input"}, false, nil, "model", server.URL)

		require.NotNil(t, err)
		assert.Equal(t, err.Error(), "Weaviate embed API error: 500 ")
	})

	t.Run("when Authorization header is passed but empty", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		t.Setenv(AllowedBaseURLsEnv, server.URL)
		c := New[[]float32](0, 0, 0)
		ctx := context.WithValue(context.Background(), "Authorization", []string{""})

		_, err := c.Vectorize(ctx, []string{"input"}, false, nil, "model", server.URL)

		require.NotNil(t, err)
		assert.Equal(t, "authentication token: no authentication token found in request header: Authorization", err.Error())
	})

	t.Run("get embed URL", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		t.Setenv(AllowedBaseURLsEnv, server.URL)
		c := New[[]float32](0, 0, 0)

		url, _ := c.getWeaviateEmbedURL("")
		assert.Equal(t, "https://api.embedding.weaviate.io/v1/embeddings/embed", url)

		t.Setenv(AllowedBaseURLsEnv, "http://override-url.com")
		c = New[[]float32](0, 0, 0)
		url, _ = c.getWeaviateEmbedURL("http://override-url.com")
		assert.Equal(t, "http://override-url.com/v1/embeddings/embed", url)
	})

	t.Run("pass rate limit headers requests", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		t.Setenv(AllowedBaseURLsEnv, server.URL)
		c := New[[]float32](0, 0, 0)

		ctxWithValue := context.WithValue(context.Background(),
			"X-Weaviate-Ratelimit-RequestPM-Embedding", []string{"50"})

		var cfg moduletools.ClassConfig
		rl := c.GetVectorizerRateLimit(ctxWithValue, cfg)
		assert.Equal(t, 50, rl.LimitRequests)
		assert.Equal(t, 50, rl.RemainingRequests)
	})

	t.Run("rate limits from response headers", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t, headers: map[string]string{
			"x-ratelimit-limit-tokens":     "6000000",
			"x-ratelimit-remaining-tokens": "4200000",
			"x-ratelimit-reset-tokens":     "37s",
		}})
		defer server.Close()
		t.Setenv(AllowedBaseURLsEnv, server.URL)
		c := New[[]float32](0, 10000, 6000000)
		ctx := context.WithValue(context.Background(), "Authorization", []string{"token"})
		ctx = context.WithValue(ctx, "X-Weaviate-Cluster-Url", []string{server.URL})

		res, err := c.Vectorize(ctx, []string{"input"}, false, nil, "model", server.URL)

		require.Nil(t, err)
		require.NotNil(t, res.RateLimits)
		assert.Equal(t, 6000000, res.RateLimits.LimitTokens)
		assert.Equal(t, 4200000, res.RateLimits.RemainingTokens)
		assert.WithinDuration(t, time.Now().Add(37*time.Second), res.RateLimits.ResetTokens, time.Second)
		// the service does not limit requests, so the defaults stand in
		assert.Equal(t, 10000, res.RateLimits.LimitRequests)
		assert.Equal(t, 10000, res.RateLimits.RemainingRequests)
	})

	t.Run("no rate limits without token headers", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t, headers: map[string]string{
			"x-ratelimit-limit-tokens": "6000000",
		}})
		defer server.Close()
		t.Setenv(AllowedBaseURLsEnv, server.URL)
		c := New[[]float32](0, 10000, 6000000)
		ctx := context.WithValue(context.Background(), "Authorization", []string{"token"})
		ctx = context.WithValue(ctx, "X-Weaviate-Cluster-Url", []string{server.URL})

		res, err := c.Vectorize(ctx, []string{"input"}, false, nil, "model", server.URL)

		require.Nil(t, err)
		assert.Nil(t, res.RateLimits)
	})

	t.Run("when X-Weaviate-Cluster-URL header is missing", func(t *testing.T) {
		server := httptest.NewServer(&fakeHandler{t: t})
		defer server.Close()
		t.Setenv(AllowedBaseURLsEnv, server.URL)
		c := New[[]float32](0, 0, 0)
		ctx := context.WithValue(context.Background(), "Authorization", []string{"token"})

		_, err := c.Vectorize(ctx, []string{"input"}, false, nil, "model", server.URL)

		require.NotNil(t, err)
		assert.Equal(t, "cluster URL: no cluster URL found in request header: X-Weaviate-Cluster-Url", err.Error())
	})
}

type fakeHandler struct {
	t           *testing.T
	serverError error
	headers     map[string]string
}

func (f *fakeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	assert.Equal(f.t, http.MethodPost, r.Method)
	assert.Equal(f.t, "application/json", r.Header.Get("Content-Type"))
	assert.Equal(f.t, "token", r.Header.Get("Authorization"))
	assert.NotEmpty(f.t, r.Header.Get("X-Weaviate-Cluster-Url"))

	if f.serverError != nil {
		embeddingError := map[string]interface{}{
			"message": f.serverError.Error(),
			"type":    "invalid_request_error",
		}
		embeddingResponse := map[string]interface{}{
			"message": embeddingError["message"],
		}
		outBytes, err := json.Marshal(embeddingResponse)
		require.Nil(f.t, err)

		w.WriteHeader(http.StatusInternalServerError)
		w.Write(outBytes)
		return
	}

	bodyBytes, err := io.ReadAll(r.Body)
	require.Nil(f.t, err)
	defer r.Body.Close()

	var b map[string]interface{}
	require.Nil(f.t, json.Unmarshal(bodyBytes, &b))

	embeddingResponse := map[string]interface{}{
		"embeddings": [][]float32{{0.1, 0.2, 0.3}},
		"metadata": metadata{
			Model:                 "model",
			TimeTakenInference:    0.1,
			NumEmbeddingsInferred: 1,
			Usage: &modulecomponents.Usage{
				CompletionTokens: 0,
				PromptTokens:     0,
				TotalTokens:      1,
			},
		},
	}
	outBytes, err := json.Marshal(embeddingResponse)
	require.Nil(f.t, err)

	for key, value := range f.headers {
		w.Header().Set(key, value)
	}
	w.Write(outBytes)
}
