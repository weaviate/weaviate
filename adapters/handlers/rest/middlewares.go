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
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	sentryhttp "github.com/getsentry/sentry-go/http"
	"github.com/go-openapi/runtime/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/cors"
	"github.com/sirupsen/logrus"

	restCtx "github.com/weaviate/weaviate/adapters/handlers/rest/context"
	restsearch "github.com/weaviate/weaviate/adapters/handlers/rest/search"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/adapters/handlers/rest/swagger_middleware"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/telemetry"
)

// The middleware configuration is for the handler executors. These do not apply to the swagger.json document.
// The middleware executes after routing but before authentication, binding and validation
//
// we are setting the middlewares from within configureAPI, as we need access
// to some resources which are not exposed
func makeSetupMiddlewares(appState *state.State) func(http.Handler) http.Handler {
	return func(handler http.Handler) http.Handler {
		return addConsistencyLevelMetric(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if route := middleware.MatchedRouteFrom(r); route != nil &&
				(route.PathPattern == "/v1/.well-known/openid-configuration" || route.PathPattern == "/v1") {
				handler.ServeHTTP(w, r)
				return
			}
			appState.AnonymousAccess.Middleware(handler).ServeHTTP(w, r)
		}))
	}
}

// addConsistencyLevelMetric counts each request to a route that declares the
// consistency_level query parameter. It relies on running after routing, so
// the matched route is in the request context, and before authentication, so
// rejected requests are counted too. Invalid levels are not counted; the
// handler rejects them with 422.
func addConsistencyLevelMetric(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if route := middleware.MatchedRouteFrom(r); route != nil && acceptsConsistencyLevel(route) {
			countConsistencyLevel(r)
		}
		next.ServeHTTP(w, r)
	})
}

func countConsistencyLevel(r *http.Request) {
	level := r.URL.Query().Get("consistency_level")
	if level != "" {
		if _, err := getConsistencyLevel(&level); err != nil {
			return
		}
	}
	operation := monitoring.ConsistencyLevelWrite
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		operation = monitoring.ConsistencyLevelRead
	}
	monitoring.GetMetrics().IncConsistencyLevelRequest(operation, level)
}

// acceptsConsistencyLevel iterates because route.Parameters is keyed by the Go
// field name, not the query parameter name.
func acceptsConsistencyLevel(route *middleware.MatchedRoute) bool {
	for _, p := range route.Parameters {
		if p.In == "query" && p.Name == "consistency_level" {
			return true
		}
	}
	return false
}

func addHandleRoot(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.String() == "/" {
			w.Header().Add("Location", "/v1")
			w.WriteHeader(http.StatusMovedPermanently)
			w.Write([]byte(`{"links":{"href":"/v1","name":"api v1","documentationHref":` +
				`"https://docs.weaviate.io/weaviate"}}`))
			return
		}

		next.ServeHTTP(w, r)
	})
}

// The middleware configuration happens before anything, this middleware also applies to serving the swagger.json document.
// So this is a good place to plug in a panic handling middleware, logging and metrics
// Contains "x-api-key", "x-api-token" for legacy reasons, older interfaces might need these headers.
func makeSetupGlobalMiddleware(appState *state.State, context *middleware.Context, telemeter *telemetry.Telemeter) func(http.Handler) http.Handler {
	return func(handler http.Handler) http.Handler {
		handleCORS := cors.New(cors.Options{
			OptionsPassthrough: true,
			AllowedMethods:     strings.Split(appState.ServerConfig.Config.CORS.AllowMethods, ","),
			AllowedHeaders:     strings.Split(appState.ServerConfig.Config.CORS.AllowHeaders, ","),
			AllowedOrigins:     strings.Split(appState.ServerConfig.Config.CORS.AllowOrigin, ","),
		}).Handler
		handler = handleCORS(handler)
		handler = verifyHost(handler, appState)
		handler = swagger_middleware.AddMiddleware([]byte(SwaggerJSON), handler)
		handler = makeAddLogging(appState.Logger)(handler)
		if appState.ServerConfig.Config.Monitoring.Enabled {
			handler = makeAddMonitoring(appState.Metrics)(handler)
		}
		// NOTE(dyma): cors.Handler has OPTIONS handling built in, can we remove this here?
		handler = addPreflight(handler, appState.ServerConfig.Config.CORS)
		handler = addLiveAndReadyness(appState, handler)
		handler = addHandleRoot(handler)
		// Add client tracking middleware early in the chain to capture all requests
		if telemeter != nil {
			handler = telemetry.ClientTrackingMiddleware(telemeter.GetClientTracker(), telemeter.GetIntegrationTracker())(handler)
		}
		handler = addInjectHeadersIntoContext(handler)
		handler = makeCatchPanics(appState.Logger, newPanicsRequestsTotal(appState.Metrics, appState.Logger))(handler)
		handler = addSourceIpToContext(handler)
		handler = addClientIdentifierToContext(handler)
		handler = addOperationalMode(appState, handler)
		handler = addSearchBodyLimit(handler)
		handler = addMatchedRoute(context, handler)
		// Add OpenTelemetry tracing middleware (only has an effect if tracing is enabled)
		handler = monitoring.AddTracingToHTTPMiddleware(handler, appState.Logger)
		if appState.ServerConfig.Config.Monitoring.Enabled {
			handler = monitoring.InstrumentHTTP(
				handler,
				staticRoute(context),
				appState.HTTPServerMetrics.InflightRequests,
				appState.HTTPServerMetrics.RequestDuration,
				appState.HTTPServerMetrics.RequestBodySize,
				appState.HTTPServerMetrics.ResponseBodySize,
			)
		}
		if appState.ServerConfig.Config.Sentry.Enabled {
			handler = addSentryHandler(handler)
		}

		return handler
	}
}

// verityHost checks that the Host header matches the server's host,
// or one of the allowed hosts. Requests with invalid Host are rejected
// with HTTP 400.
func verifyHost(next http.Handler, appState *state.State) http.Handler {
	allowAll := appState.ServerConfig.Config.AllowHosts == "*"
	allowHosts := strings.Split(",", appState.ServerConfig.Config.AllowHosts)
	serverHostname := appState.ServerConfig.Hostname
	serverHost, _, _ := net.SplitHostPort(serverHostname)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allowAll && r.Host != serverHostname && r.Host != serverHost {
			for _, h := range allowHosts {
				if r.Host == h {
					break
				}
			}
			http.Error(w, "invalid host", http.StatusBadRequest)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// staticRoute is used to convert routes in our main http server into static routes
// by removing all the dynamic variables in the route. Useful for instrumentation
// where "route cardinality" matters.

// Example:
// `/schema/Movies/properties` -> `/schema/{className}`
func staticRoute(context *middleware.Context) monitoring.StaticRouteLabel {
	return func(r *http.Request) (*http.Request, string) {
		route := r.URL.String()
		req := r

		matched, rr, ok := context.RouteInfo(r)
		if ok {
			// convert dynamic route to static route.
			// `/api/v1/schema/Question/tenant1` -> `/api/v1/schema/{class}/{tenant}`
			route = matched.PathPattern
			req = rr
		}
		return req, route
	}
}

func addSentryHandler(next http.Handler) http.Handler {
	return sentryhttp.New(sentryhttp.Options{}).Handle(next)
}

func makeAddLogging(logger logrus.FieldLogger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			logger.
				WithField("action", "restapi_request").
				WithField("method", r.Method).
				WithField("url", r.URL).
				Debug("received HTTP request")
			next.ServeHTTP(w, r)
		})
	}
}

func makeAddMonitoring(metrics *monitoring.PrometheusMetrics) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			before := time.Now()
			route := middleware.MatchedRouteFrom(r)
			isBatch := strings.ToUpper(r.Method) == http.MethodPost && route != nil && route.PathPattern == "/v1/batch/objects"

			var batchNamespace *restCtx.BatchNamespace
			if isBatch {
				var ctx context.Context
				ctx, batchNamespace = restCtx.WithBatchNamespaceSlot(r.Context())
				r = r.WithContext(ctx)
			}

			next.ServeHTTP(w, r)

			if isBatch {
				metrics.BatchTime.With(prometheus.Labels{
					"operation":  "total_api_level",
					"class_name": "n/a",
					"shard_name": "n/a",
				}).
					Observe(float64(time.Since(before) / time.Millisecond))

				size, ok := batchRequestSize(r)
				if !ok {
					return
				}
				metrics.BatchSizeBytes.WithLabelValues("rest", batchNamespace.Namespace).
					Observe(float64(size))
			}
		})
	}
}

// batchRequestSize reports the body size to record as batch_size_bytes.
// A chunked request declares a ContentLength of -1. Its size instead comes
// from the byte counter that monitoring.InstrumentHandler wraps the body in.
// That handler wraps this one, and it restores the original body only after
// its own ServeHTTP returns. The counter is therefore still in place here.
//
// ok is false when the request is chunked and the counter is absent. The
// caller must then skip the observation rather than record -1.
func batchRequestSize(r *http.Request) (int64, bool) {
	if r.ContentLength >= 0 {
		return r.ContentLength, true
	}
	return monitoring.BytesRead(r)
}

func addPreflight(next http.Handler, cfg config.CORS) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", cfg.AllowOrigin)
		w.Header().Set("Access-Control-Allow-Methods", cfg.AllowMethods)
		w.Header().Set("Access-Control-Allow-Headers", cfg.AllowHeaders)

		if r.Method == "OPTIONS" {
			return
		}

		next.ServeHTTP(w, r)
	})
}

func addInjectHeadersIntoContext(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		changed := false
		for k, v := range r.Header {
			if strings.HasPrefix(k, "X-") || k == "Authorization" {
				ctx = context.WithValue(ctx, k, v)
				changed = true
			}
		}

		if changed {
			next.ServeHTTP(w, r.Clone(ctx))
		} else {
			next.ServeHTTP(w, r)
		}
	})
}

func addLiveAndReadyness(state *state.State, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.String() == "/v1/.well-known/live" {
			w.WriteHeader(http.StatusOK)
			return
		}

		if r.URL.String() == "/v1/.well-known/ready" {
			code := http.StatusOK
			if !nodeReady(state) {
				code = http.StatusServiceUnavailable
			}
			w.WriteHeader(code)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// nodeReady is the check behind /v1/.well-known/ready; the startup metrics poll it too.
func nodeReady(state *state.State) bool {
	// in maintenance mode the node is live but not ready
	if state.Cluster.MaintenanceModeEnabledForLocalhost() {
		return false
	}
	if !state.ClusterService.Ready() || state.Cluster.ClusterHealthScore() != 0 {
		return false
	}
	if state.Modules != nil {
		if _, err := state.Modules.GetMeta(); err != nil {
			return false
		}
	}
	return true
}

// readyPollInterval paces the readiness polling; GetMeta may call module sidecars.
const readyPollInterval = time.Second

// addMatchedRoute stores the route the router will dispatch to in the request
// context. The operational-mode gate, the search body cap, the batch metrics
// and the anonymous-access bypass classify the request by that route's
// PathPattern. The router reuses a route it finds in the context. An
// unmatched request passes through unchanged.
func addMatchedRoute(context *middleware.Context, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, routed, ok := context.RouteInfo(r); ok {
			r = routed
		}
		next.ServeHTTP(w, r)
	})
}

// addSearchBodyLimit caps search and aggregate request bodies: an announced
// oversize body is refused here, a streamed one is cut off by MaxBytesReader
// and surfaces as a bind error that ServeError maps to 413. A request with no
// matched route is not capped.
func addSearchBodyLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if route := middleware.MatchedRouteFrom(r); route != nil &&
			(restsearch.IsSearchRoute(route.PathPattern) || restsearch.IsAggregateRoute(route.PathPattern)) {
			if r.ContentLength > restsearch.MaxBodyBytes {
				resp := models.ErrorResponse{Error: []*models.ErrorResponseErrorItems0{{
					Message: fmt.Sprintf("request body exceeds the %d byte limit", restsearch.MaxBodyBytes),
				}}}
				data, _ := json.Marshal(resp)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				w.Write(data)
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, restsearch.MaxBodyBytes)
		}
		next.ServeHTTP(w, r)
	})
}

func addOperationalMode(state *state.State, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// no matched route: pass the request on. The router, or a handler
		// between this gate and the router, answers it.
		route := middleware.MatchedRouteFrom(r)
		if route == nil {
			next.ServeHTTP(w, r)
			return
		}
		pattern := route.PathPattern
		// search and aggregate requests are POSTs (an HTTP write method) but
		// are semantically reads
		isSearch := restsearch.IsSearchRoute(pattern) || restsearch.IsAggregateRoute(pattern)
		// the router upper-cases the method before it matches the route
		method := strings.ToUpper(r.Method)
		switch state.ServerConfig.Config.OperationalMode.Get() {
		case config.READ_ONLY:
			if config.IsHTTPWrite(method) && !whitelist(pattern, config.ReadOnlyWhitelist) && !isSearch {
				writeOperationalModeErrorResponse(w, config.ErrReadOnlyModeEnabled)
				return
			}
		case config.SCALE_OUT:
			if config.IsHTTPWrite(method) && !whitelist(pattern, config.ScaleOutWhitelist) && !isSearch {
				writeOperationalModeErrorResponse(w, config.ErrScaleOutModeEnabled)
				return
			}
		case config.WRITE_ONLY:
			if (config.IsHTTPRead(method) && !whitelist(pattern, config.WriteOnlyWhitelist)) || isSearch {
				writeOperationalModeErrorResponse(w, config.ErrWriteOnlyModeEnabled)
				return
			}
		default:
			// all good
		}
		next.ServeHTTP(w, r)
	})
}

func writeOperationalModeErrorResponse(w http.ResponseWriter, err error) {
	resp := models.ErrorResponse{Error: []*models.ErrorResponseErrorItems0{{Message: err.Error()}}}
	data, marshalErr := json.Marshal(resp)
	if marshalErr != nil {
		http.Error(w, "error when marshalling errorResponse in operational mode middleware", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	w.Write(data)
}

// whitelist allows a path with no namespace segment, such as the root /v1.
func whitelist(path string, whitelist map[string]struct{}) bool {
	split := strings.Split(path, "/")
	if len(split) < 3 {
		return true
	}
	root := split[1]
	if root != "v1" {
		return true
	}
	namespace := split[2]
	if _, ok := whitelist[namespace]; ok {
		return true
	}
	return false
}
