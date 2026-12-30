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

package rest

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-openapi/loads"
	"github.com/go-openapi/runtime/middleware"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	restCtx "github.com/weaviate/weaviate/adapters/handlers/rest/context"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication/anonymous"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

func Test_staticRoute(t *testing.T) {
	spec, err := loads.Embedded(SwaggerJSON, FlatSwaggerJSON)
	require.NoError(t, err)

	api := operations.NewWeaviateAPI(spec)
	api.Init()

	router := middleware.DefaultRouter(spec, api)
	ctx := middleware.NewRoutableContext(spec, api, router)

	cases := []struct {
		name     string
		req      *http.Request
		expected string
	}{
		{
			name:     "unmatched route",
			req:      newRequest(t, "/foo"), // un-matched route
			expected: "/foo",
		},
		{
			name:     "matched route",
			req:      newRequest(t, "/v1/schema"), // matched route
			expected: "/v1/schema",
		},
		{
			name:     "matched route with dynamic path",
			req:      newRequest(t, "/v1/schema/Movies/"), // matched route.
			expected: "/v1/schema/{className}",            // yay!
		},
		{
			name:     "matched route with dynamic path 2",
			req:      newRequest(t, "/v1/schema/Movies/shards"), // matched route.
			expected: "/v1/schema/{className}/shards",           // yay!
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, got := staticRoute(ctx)(tc.req)
			assert.Equal(t, tc.expected, got)
		})
	}
}

func newRequest(t *testing.T, path string) *http.Request {
	t.Helper()

	r, err := http.NewRequest("GET", path, nil)
	require.NoError(t, err)
	return r
}

// newBatchMetrics builds the two vecs makeAddMonitoring writes, standalone so
// a subtest cannot see another's samples.
func newBatchMetrics(group bool) *monitoring.PrometheusMetrics {
	return &monitoring.PrometheusMetrics{
		Group: group,
		BatchTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "batch_durations_ms",
		}, []string{"operation", "class_name", "shard_name"}),
		BatchSizeBytes: prometheus.NewSummaryVec(prometheus.SummaryOpts{
			Name: "batch_size_bytes",
		}, []string{"api", "collection_namespace"}),
	}
}

func batchSizeSamples(t *testing.T, metrics *monitoring.PrometheusMetrics, namespace string) (count uint64, sum float64) {
	t.Helper()
	obs, err := metrics.BatchSizeBytes.GetMetricWithLabelValues("rest", namespace)
	require.NoError(t, err)
	var m dto.Metric
	require.NoError(t, obs.(prometheus.Metric).Write(&m))
	return m.GetSummary().GetSampleCount(), m.GetSummary().GetSampleSum()
}

// drainingHandler reads the whole body, as go-swagger does before it reaches
// a batch handler, and records namespace in the monitoring slot when it is
// not empty.
func drainingHandler(t *testing.T, namespace string) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		if namespace != "" {
			restCtx.SetBatchNamespace(r.Context(), namespace)
		}
	})
}

// instrumented wraps next the way makeSetupGlobalMiddleware does: the byte
// counter is installed outside the monitoring middleware and removed only
// after it returns.
func instrumented(next http.Handler) http.Handler {
	return monitoring.InstrumentHTTP(next,
		func(r *http.Request) (*http.Request, string) { return r, "/v1/batch/objects" },
		prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "inflight"}, []string{"method", "route"}),
		prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "duration"}, []string{"method", "route", "status"}),
		prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "req_size"}, []string{"method", "route"}),
		prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "resp_size"}, []string{"method", "route"}),
	)
}

func TestMakeAddMonitoring(t *testing.T) {
	const body = `{"objects":[]}`
	routes := routableContext(t)
	monitored := func(metrics *monitoring.PrometheusMetrics, next http.Handler) http.Handler {
		return addRouteInfoToContext(routes, addMonitoring(next, metrics))
	}

	t.Run("content length is observed with the handler's namespace", func(t *testing.T) {
		metrics := newBatchMetrics(false)
		r := httptest.NewRequest(http.MethodPost, "/v1/batch/objects", strings.NewReader(body))

		monitored(metrics, drainingHandler(t, "ns_a")).ServeHTTP(httptest.NewRecorder(), r)

		count, sum := batchSizeSamples(t, metrics, "ns_a")
		assert.Equal(t, uint64(1), count)
		assert.Equal(t, float64(len(body)), sum)

		count, _ = batchSizeSamples(t, metrics, "")
		assert.Zero(t, count, "the namespaced sample must not also land on the empty label")
	})

	t.Run("chunked request observes the instrumented byte count", func(t *testing.T) {
		metrics := newBatchMetrics(false)
		r := httptest.NewRequest(http.MethodPost, "/v1/batch/objects", strings.NewReader(body))
		r.ContentLength = -1

		instrumented(monitored(metrics, drainingHandler(t, "ns_a"))).
			ServeHTTP(httptest.NewRecorder(), r)

		count, sum := batchSizeSamples(t, metrics, "ns_a")
		assert.Equal(t, uint64(1), count)
		assert.Equal(t, float64(len(body)), sum, "a chunked body is sized by the counter, never by -1")
	})

	t.Run("chunked request without instrumentation observes nothing", func(t *testing.T) {
		metrics := newBatchMetrics(false)
		r := httptest.NewRequest(http.MethodPost, "/v1/batch/objects", strings.NewReader(body))
		r.ContentLength = -1

		monitored(metrics, drainingHandler(t, "ns_a")).ServeHTTP(httptest.NewRecorder(), r)

		count, _ := batchSizeSamples(t, metrics, "ns_a")
		assert.Zero(t, count, "skipping beats recording -1")
	})

	t.Run("handler that sets no namespace yields empty label", func(t *testing.T) {
		metrics := newBatchMetrics(false)
		r := httptest.NewRequest(http.MethodPost, "/v1/batch/objects", strings.NewReader(body))

		monitored(metrics, drainingHandler(t, "")).ServeHTTP(httptest.NewRecorder(), r)

		count, _ := batchSizeSamples(t, metrics, "")
		assert.Equal(t, uint64(1), count)
	})

	t.Run("grouped mode carries the handler's namespace", func(t *testing.T) {
		metrics := newBatchMetrics(true)
		r := httptest.NewRequest(http.MethodPost, "/v1/batch/objects", strings.NewReader(body))

		monitored(metrics, drainingHandler(t, "ns_a")).ServeHTTP(httptest.NewRecorder(), r)

		count, _ := batchSizeSamples(t, metrics, "ns_a")
		assert.Equal(t, uint64(1), count, "grouping collapses classes, never principals")
		count, _ = batchSizeSamples(t, metrics, "")
		assert.Zero(t, count)
	})

	t.Run("non-batch routes observe nothing", func(t *testing.T) {
		tests := []struct {
			name   string
			method string
			path   string
		}{
			// GET matches no route, so the DELETE row is the one that tests
			// the method check
			{name: "GET on the batch route", method: http.MethodGet, path: "/v1/batch/objects"},
			{name: "DELETE on the batch route", method: http.MethodDelete, path: "/v1/batch/objects"},
			{name: "POST on another route", method: http.MethodPost, path: "/v1/objects"},
			{name: "POST on batch references", method: http.MethodPost, path: "/v1/batch/references"},
			{name: "unmatched batch-prefixed path", method: http.MethodPost, path: "/v1/batch/objectsX"},
			{name: "unmatched path below the batch route", method: http.MethodPost, path: "/v1/batch/objects/x"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				metrics := newBatchMetrics(false)
				r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(body))

				monitored(metrics, drainingHandler(t, "ns_a")).ServeHTTP(httptest.NewRecorder(), r)

				count, _ := batchSizeSamples(t, metrics, "ns_a")
				assert.Zero(t, count)
				count, _ = batchSizeSamples(t, metrics, "")
				assert.Zero(t, count)
			})
		}
	})

	t.Run("batch spellings are counted exactly once", func(t *testing.T) {
		tests := []struct{ method, target string }{
			{http.MethodPost, "/v1/batch/objects"},
			{http.MethodPost, "//v1/batch/objects"},
			{http.MethodPost, "/./v1/batch/objects"},
			// the router upper-cases the method before matching
			{"post", "/v1/batch/objects"},
		}
		for _, tc := range tests {
			t.Run(tc.method+" "+tc.target, func(t *testing.T) {
				metrics := newBatchMetrics(false)
				r := httptest.NewRequest(tc.method, tc.target, strings.NewReader(body))

				monitored(metrics, drainingHandler(t, "ns_a")).ServeHTTP(httptest.NewRecorder(), r)

				count, _ := batchSizeSamples(t, metrics, "ns_a")
				assert.Equal(t, uint64(1), count)
			})
		}
	})
}

func TestMakeSetupMiddlewares(t *testing.T) {
	routes := routableContext(t)
	appState := &state.State{AnonymousAccess: anonymous.New(config.Config{})}

	t.Run("anonymous bypass follows the matched route", func(t *testing.T) {
		tests := []struct {
			target   string
			wantNext bool
		}{
			{"/v1", true},
			{"//v1", true},
			{"/v1?x=y", true},
			{"/v1/.well-known/openid-configuration", true},
			{"//v1/.well-known/openid-configuration", true},
			{"/v1/objects", false},
		}
		for _, tc := range tests {
			t.Run(tc.target, func(t *testing.T) {
				_, routed, ok := routes.RouteInfo(httptest.NewRequest(http.MethodGet, tc.target, nil))
				require.True(t, ok, "route must match")
				next := &nextRecorder{}
				rec := httptest.NewRecorder()

				makeSetupMiddlewares(appState)(next).ServeHTTP(rec, routed)

				assert.Equal(t, tc.wantNext, next.called)
				if !tc.wantNext {
					assert.Equal(t, http.StatusUnauthorized, rec.Code)
				}
			})
		}
	})
}

func TestConsistencyLevelMetric(t *testing.T) {
	spec, err := loads.Embedded(SwaggerJSON, FlatSwaggerJSON)
	require.NoError(t, err)
	api := operations.NewWeaviateAPI(spec)
	api.Init()
	ctx := middleware.NewRoutableContext(spec, api, middleware.DefaultRouter(spec, api))

	const id = "8c29da7a-600a-43dc-85fb-83ab2b08c294"
	cases := []struct {
		name      string
		method    string
		path      string
		operation string // empty when nothing may be counted
		level     string
	}{
		{"get with ALL", http.MethodGet, "/v1/objects/C/" + id + "?consistency_level=ALL", "read", "ALL"},
		{"head with ONE", http.MethodHead, "/v1/objects/C/" + id + "?consistency_level=ONE", "read", "ONE"},
		{"create with ALL", http.MethodPost, "/v1/objects?consistency_level=ALL", "write", "ALL"},
		{"deprecated delete with QUORUM", http.MethodDelete, "/v1/objects/" + id + "?consistency_level=QUORUM", "write", "QUORUM"},
		{"reference add with ALL", http.MethodPost, "/v1/objects/C/" + id + "/references/p?consistency_level=ALL", "write", "ALL"},
		{"batch objects without level", http.MethodPost, "/v1/batch/objects", "write", "UNSET"},
		{"batch objects with empty level", http.MethodPost, "/v1/batch/objects?consistency_level=", "write", "UNSET"},
		{"batch delete with ALL", http.MethodDelete, "/v1/batch/objects?consistency_level=ALL", "write", "ALL"},
		{"batch references with ALL", http.MethodPost, "/v1/batch/references?consistency_level=ALL", "write", "ALL"},
		{"invalid level", http.MethodGet, "/v1/objects/C/" + id + "?consistency_level=bogus", "", ""},
		{"route without the parameter", http.MethodGet, "/v1/objects?consistency_level=ALL", "", ""},
		{"unrelated route", http.MethodGet, "/v1/schema", "", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, tc.path, nil)
			require.NoError(t, err)
			_, routed, ok := ctx.RouteInfo(req)
			require.True(t, ok, "route must match")

			totalBefore := consistencyLevelRequestsTotal(t)
			var labelBefore float64
			if tc.operation != "" {
				labelBefore = consistencyLevelRequests(t, tc.operation, tc.level)
			}

			called := false
			next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true })
			addConsistencyLevelMetric(next).ServeHTTP(httptest.NewRecorder(), routed)
			require.True(t, called)

			if tc.operation == "" {
				assert.Equal(t, totalBefore, consistencyLevelRequestsTotal(t))
				return
			}
			assert.Equal(t, labelBefore+1, consistencyLevelRequests(t, tc.operation, tc.level))
			assert.Equal(t, totalBefore+1, consistencyLevelRequestsTotal(t))
		})
	}
}

func TestWriteOperationalModeErrorResponseCarriesCode(t *testing.T) {
	rec := httptest.NewRecorder()
	writeOperationalModeErrorResponse(rec, config.ErrReadOnlyModeEnabled)

	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))

	var body models.ErrorResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Len(t, body.Error, 1)
	assert.Equal(t, int64(http.StatusServiceUnavailable), body.Error[0].Code)
	assert.Contains(t, body.Error[0].Message, "read-only mode")
	assert.NotContains(t, rec.Body.String(), `"code":0`)
}

func consistencyLevelRequests(t *testing.T, operation, level string) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, monitoring.GetMetrics().ConsistencyLevelRequests.WithLabelValues(operation, level).Write(&m))
	return m.GetCounter().GetValue()
}

func consistencyLevelRequestsTotal(t *testing.T) float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 64)
	monitoring.GetMetrics().ConsistencyLevelRequests.Collect(ch)
	close(ch)
	var total float64
	for c := range ch {
		var m dto.Metric
		require.NoError(t, c.Write(&m))
		total += m.GetCounter().GetValue()
	}
	return total
}

// A browser does not send a request whose preflight refuses one of its headers.
func TestCORSAllowsAcceptBackupPrincipalsHeader(t *testing.T) {
	appState := &state.State{ServerConfig: &config.WeaviateConfig{Config: config.Config{
		CORS: config.CORS{
			AllowOrigins: config.DefaultCORSAllowOrigin,
			AllowMethods: config.DefaultCORSAllowMethods,
			AllowHeaders: config.DefaultCORSAllowHeaders,
		},
	}}}
	req := httptest.NewRequest(http.MethodOptions, "/v1/authz/roles", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	req.Header.Set("Access-Control-Request-Method", http.MethodGet)
	req.Header.Set("Access-Control-Request-Headers", conv.AcceptBackupPrincipalsHeader)
	rec := httptest.NewRecorder()

	addCORS(&nextRecorder{}, appState).ServeHTTP(rec, req)

	require.NotEmpty(t, rec.Header().Get("Access-Control-Allow-Origin"))
}

func TestRejectSimplePOST(t *testing.T) {
	h := addRejectSimplePOST(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	)

	t.Run("OPTIONS for POST", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodOptions, "http://example.com", nil)
		req.Header.Set("Origin", "http://foo.bar")
		req.Header.Set("Access-Control-Request-Method", http.MethodPost)
		resp := httptest.NewRecorder()

		h.ServeHTTP(resp, req)

		require.Equal(t, http.StatusOK, resp.Code, "status code")
		accept := resp.Header().Values("Accept-Post")
		require.Contains(t, accept, "application/json", "Accept-Post response header")
		require.Contains(t, accept, "application/yaml", "Accept-Post response header")
	})

	t.Run("simple POST", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://example.com", nil)
		req.Header.Set("Origin", "http://foo.bar")
		req.Header.Set("Content-Type", "text/plain")
		resp := httptest.NewRecorder()

		h.ServeHTTP(resp, req)

		require.Equal(t, http.StatusUnsupportedMediaType, resp.Code, "status code")
		accept := resp.Header().Values("Accept-Post")
		require.Contains(t, accept, "application/json", "Accept-Post response header")
		require.Contains(t, accept, "application/yaml", "Accept-Post response header")
	})

	t.Run("POST not browser", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://example.com", nil)
		resp := httptest.NewRecorder()

		h.ServeHTTP(resp, req)

		require.Equal(t, http.StatusOK, resp.Code, "status code")
	})

	t.Run("POST with JSON body", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://example.com", strings.NewReader(`{}`))
		req.Header.Set("Origin", "http://foo.bar")
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
		resp := httptest.NewRecorder()

		h.ServeHTTP(resp, req)

		require.Equal(t, http.StatusOK, resp.Code, "status code")
	})

	t.Run("POST with YAML body", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://example.com", strings.NewReader(`{}`))
		req.Header.Set("Origin", "http://foo.bar")
		req.Header.Set("Content-Type", "application/yaml")
		resp := httptest.NewRecorder()

		h.ServeHTTP(resp, req)

		require.Equal(t, http.StatusOK, resp.Code, "status code")
	})

	t.Run("GET request", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com", nil)
		req.Header.Set("Origin", "http://foo.bar")
		resp := httptest.NewRecorder()

		h.ServeHTTP(resp, req)

		require.Equal(t, http.StatusOK, resp.Code, "status code")
	})
}
