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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/entities/dto"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/moduletools"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
)

const (
	DefaultBaseURL = "https://api.embedding.weaviate.io"
	URLPath        = "/v1/embeddings/embed"
)

type Client[T dto.Embedding] struct {
	httpClient     *http.Client
	defaultRPM     int
	defaultTPM     int
	allowedOrigins []string
}

type embeddingsRequest struct {
	Input         []string `json:"input"`
	IsSearchQuery bool     `json:"is_search_query,omitempty"`
	Model         string   `json:"model"`
	Dimensions    *int64   `json:"dimensions,omitempty"`
}

type embeddingsResponseError struct {
	Detail string `json:"detail"`
}

type embeddingsResponse[T dto.Embedding] struct {
	Embeddings []T      `json:"embeddings,omitempty"`
	Metadata   metadata `json:"metadata,omitempty"`
	// parsed from the response headers, nil when the service sent none
	RateLimits *modulecomponents.RateLimits `json:"-"`
}

type metadata struct {
	Model                 string                  `json:"model,omitempty"`
	TimeTakenInference    float32                 `json:"time_taken_inference,omitempty"`
	NumEmbeddingsInferred int                     `json:"num_embeddings_inferred,omitempty"`
	Usage                 *modulecomponents.Usage `json:"usage,omitempty"`
}

func New[T dto.Embedding](timeout time.Duration, defaultRPM, defaultTPM int) *Client[T] {
	allowedOrigins, _ := parseAllowlist()
	return &Client[T]{
		httpClient:     modulecomponents.NewBaseHttpClient(timeout),
		defaultRPM:     defaultRPM,
		defaultTPM:     defaultTPM,
		allowedOrigins: allowedOrigins,
	}
}

func (c *Client[T]) Vectorize(ctx context.Context, input []string, query bool, dimensions *int64, model, baseURL string) (*embeddingsResponse[T], error) {
	request := embeddingsRequest{Input: input, IsSearchQuery: query, Model: model, Dimensions: dimensions}
	body, err := json.Marshal(request)
	if err != nil {
		return nil, errors.Wrap(err, "marshal body")
	}

	url, err := c.getWeaviateEmbedURL(baseURL)
	if err != nil {
		return nil, errors.Wrap(err, "embedding service URL")
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return nil, errors.Wrap(err, "create POST request")
	}

	token, err := getToken(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "authentication token")
	}

	clusterURL, err := getClusterURL(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "cluster URL")
	}

	req.Header.Set("Authorization", token)
	req.Header.Add("X-Weaviate-Cluster-Url", clusterURL)
	req.Header.Set("Content-Type", "application/json")

	res, err := c.httpClient.Do(req)
	if err != nil {
		return nil, errors.Wrap(err, "send POST request")
	}

	defer res.Body.Close()
	bodyBytes, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, errors.Wrap(err, "read response body")
	}

	if res.StatusCode > 200 {
		errorMessage := getErrorMessage(res.StatusCode, string(bodyBytes), "Weaviate embed API error: %d %s")
		return nil, errors.New(errorMessage)
	}

	var resBody embeddingsResponse[T]
	if err := json.Unmarshal(bodyBytes, &resBody); err != nil {
		return nil, errors.Wrap(err, fmt.Sprintf("unmarshal response body. Got: %v", string(bodyBytes)))
	}

	if len(resBody.Embeddings) == 0 {
		return nil, errors.Errorf("empty embeddings response")
	}

	resBody.RateLimits = c.rateLimitsFromHeaders(res.Header)
	return &resBody, nil
}

func (c *Client[T]) rateLimitsFromHeaders(header http.Header) *modulecomponents.RateLimits {
	limitTokens, limitErr := strconv.Atoi(header.Get("x-ratelimit-limit-tokens"))
	remainingTokens, remainingErr := strconv.Atoi(header.Get("x-ratelimit-remaining-tokens"))
	resetTokens, resetErr := time.ParseDuration(header.Get("x-ratelimit-reset-tokens"))
	if limitErr != nil || remainingErr != nil || resetErr != nil {
		return nil
	}

	return &modulecomponents.RateLimits{
		LimitTokens:       limitTokens,
		RemainingTokens:   remainingTokens,
		ResetTokens:       time.Now().Add(resetTokens),
		LimitRequests:     c.defaultRPM,
		RemainingRequests: c.defaultRPM,
		ResetRequests:     time.Now().Add(time.Minute),
	}
}

func (c *Client[T]) getWeaviateEmbedURL(baseURL string) (string, error) {
	origin, err := resolveOrigin(baseURL, c.allowedOrigins)
	if err != nil {
		return "", err
	}
	return url.JoinPath(origin, URLPath)
}

func getToken(ctx context.Context) (string, error) {
	if token := modulecomponents.GetValueFromContext(ctx, "Authorization"); token != "" {
		return token, nil
	}
	return "", enterrors.NewErrModulePrecondition(errors.New("no authentication token found in request header: Authorization"))
}

func getClusterURL(ctx context.Context) (string, error) {
	clusterURL := modulecomponents.GetValueFromContext(ctx, "X-Weaviate-Cluster-Url")
	if clusterURL == "" {
		return "", enterrors.NewErrModulePrecondition(errors.New("no cluster URL found in request header: X-Weaviate-Cluster-Url"))
	}
	if err := modulecomponents.ValidateBaseURL(clusterURL); err != nil {
		return "", err
	}
	return clusterURL, nil
}

func getErrorMessage(statusCode int, resBodyError string, errorTemplate string) string {
	var errResp embeddingsResponseError
	if err := json.Unmarshal([]byte(resBodyError), &errResp); err != nil {
		return fmt.Sprintf(errorTemplate, statusCode, resBodyError)
	}
	return fmt.Sprintf(errorTemplate, statusCode, errResp.Detail)
}

func (c *Client[T]) GetApiKeyHash(ctx context.Context, config moduletools.ClassConfig) [32]byte {
	key, err := getToken(ctx)
	if err != nil {
		return [32]byte{}
	}
	return sha256.Sum256([]byte(key))
}

func (c *Client[T]) GetVectorizerRateLimit(ctx context.Context, cfg moduletools.ClassConfig) *modulecomponents.RateLimits {
	rpm, tpm := modulecomponents.GetRateLimitFromContext(ctx, "Weaviate", c.defaultRPM, c.defaultTPM)

	execAfterRequestFunction := func(limits *modulecomponents.RateLimits, tokensUsed int, deductRequest bool) {
		// refresh is after 60 seconds but leave a bit of room for errors. Otherwise, we only deduct the request that just happened
		if limits.LastOverwrite.Add(61 * time.Second).After(time.Now()) {
			if deductRequest {
				limits.RemainingRequests--
			}
			return
		}

		limits.RemainingRequests = rpm
		limits.ResetRequests = time.Now().Add(time.Duration(61) * time.Second)
		limits.LimitRequests = rpm
		limits.LastOverwrite = time.Now()

		limits.RemainingTokens = tpm
		limits.LimitTokens = tpm
		limits.ResetTokens = time.Now().Add(time.Duration(1) * time.Second)
	}

	initialRL := &modulecomponents.RateLimits{AfterRequestFunction: execAfterRequestFunction, LastOverwrite: time.Now().Add(-61 * time.Minute)}
	initialRL.ResetAfterRequestFunction(0) // set initial values

	return initialRL
}
