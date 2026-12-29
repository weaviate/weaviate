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

// Package grpcweb exposes the gRPC API over grpc-web/Connect so browsers can
// reach it directly. The transcoder is mounted on the existing REST port under
// a path prefix (see Mount) instead of a dedicated listener, so operators do
// not have to expose a second port.
package grpcweb

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/vanguard"
	"connectrpc.com/vanguard/vanguardgrpc"
	"github.com/rs/cors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/weaviate/weaviate/adapters/handlers/grpc/v1/auth"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/config"
)

// NewHandler transcodes grpc-web/Connect requests into calls against the
// existing gRPC server. It carries its own CORS layer (grpc-web is routed
// outside the REST middleware chain; see Mount) and exposes the gRPC trailer
// headers so browsers can read the RPC status. tracker sits under the CORS
// layer, so the 503 it returns while draining carries CORS headers. Requests
// are authenticated before the transcoder reads their body. The client's
// timeout starts before authentication (see withClientTimeout), and a query is
// bounded by the server's write timeout (see withQueryDeadline).
func NewHandler(grpcServer *grpc.Server, state *state.State, tracker *Tracker) (http.Handler, error) {
	return newHandler(grpcServer, state, tracker, auth.NewHandlerFromState(state))
}

func newHandler(grpcServer *grpc.Server, state *state.State, tracker *Tracker, authHandler *auth.Handler) (http.Handler, error) {
	opts := []vanguard.ServiceOption{}
	opts = append(opts, vanguard.WithMaxMessageBufferBytes(msgBufferLimit(state.ServerConfig.Config.GRPC.MaxMsgSize)))
	transcoder, err := vanguardgrpc.NewTranscoder(grpcServer, vanguard.WithDefaultServiceOptions(opts...))
	if err != nil {
		return nil, fmt.Errorf("build grpc-web transcoder: %w", err)
	}
	return cors.New(corsOptions(state.ServerConfig.Config.CORS)).Handler(tracker.wrap(withQueryDeadline(withClientTimeout(withAuth(authHandler, transcoder))))), nil
}

// withAuth rejects unauthenticated requests before the transcoder buffers and
// decodes the body. It sits under CORS so preflights need no credentials, and
// under withQueryDeadline and withClientTimeout so credential checks count
// against both.
func withAuth(authHandler *auth.Handler, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if config.IsGPRCHealthCheck(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		ctx, err := authHandler.Authenticate(r.Context(), r.Header.Values("Authorization"))
		if err != nil {
			writeError(w, r, auth.Code(ctx, err), err)
			return
		}
		// A deadline that ended during the credential check fails the call
		// before the transcoder buffers and decodes its body.
		if err := ctx.Err(); err != nil {
			writeError(w, r, status.FromContextError(err).Code(), err)
			return
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// writeError answers in the client's protocol without reading the request body.
func writeError(w http.ResponseWriter, r *http.Request, code codes.Code, err error) {
	// Connect's codes share gRPC's numbering.
	if werr := connect.NewErrorWriter().Write(w, r, connect.NewError(connect.Code(code), err)); werr != nil {
		httpStatus := http.StatusUnauthorized
		if code == codes.Unavailable {
			httpStatus = http.StatusServiceUnavailable
		} else if code != codes.Unauthenticated {
			httpStatus = http.StatusGatewayTimeout
		}
		http.Error(w, err.Error(), httpStatus)
	}
}

// withQueryDeadline bounds a Search or Aggregate request by the write timeout
// of the server that accepted it, as a response that takes longer cannot be
// written. A browser client often sets no timeout of its own, and a remote
// aggregation without a deadline is cut off by the cluster's per-request query
// timeout instead; under a deadline it can use all the time the response has.
// A client timeout shorter than the write timeout still applies.
func withQueryDeadline(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srv, ok := r.Context().Value(http.ServerContextKey).(*http.Server)
		if !ok || srv.WriteTimeout <= 0 || !isQueryMethod(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), srv.WriteTimeout)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// withClientTimeout bounds the request by the timeout the client sent. The
// transcoder and grpc-go only start that timeout once they run, which is after
// authentication; a missing or malformed header is left for the transcoder to
// report.
func withClientTimeout(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timeout, ok := clientTimeout(r.Header)
		if !ok {
			next.ServeHTTP(w, r)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// clientTimeout reads the timeout header the transcoder would honour for the
// request: Grpc-Timeout for gRPC and grpc-web, Connect-Timeout-Ms otherwise.
// Values that overflow a duration are clamped.
func clientTimeout(h http.Header) (time.Duration, bool) {
	if strings.HasPrefix(h.Get("Content-Type"), "application/grpc") {
		return parseGrpcTimeout(h.Get("Grpc-Timeout"))
	}
	return parseConnectTimeout(h.Get("Connect-Timeout-Ms"))
}

func parseGrpcTimeout(s string) (time.Duration, bool) {
	if len(s) < 2 || len(s) > 9 {
		return 0, false
	}
	var unit time.Duration
	switch s[len(s)-1] {
	case 'H':
		unit = time.Hour
	case 'M':
		unit = time.Minute
	case 'S':
		unit = time.Second
	case 'm':
		unit = time.Millisecond
	case 'u':
		unit = time.Microsecond
	case 'n':
		unit = time.Nanosecond
	default:
		return 0, false
	}
	n, err := strconv.ParseUint(s[:len(s)-1], 10, 64)
	if err != nil {
		return 0, false
	}
	if n > uint64(math.MaxInt64/unit) {
		return time.Duration(math.MaxInt64), true
	}
	return unit * time.Duration(n), true
}

func parseConnectTimeout(s string) (time.Duration, bool) {
	ms, err := strconv.ParseInt(s, 10, 64)
	if err != nil || ms < 0 {
		return 0, false
	}
	if ms > math.MaxInt64/int64(time.Millisecond) {
		return time.Duration(math.MaxInt64), true
	}
	return time.Duration(ms) * time.Millisecond, true
}

func isQueryMethod(urlPath string) bool {
	return urlPath == pb.Weaviate_Search_FullMethodName || urlPath == pb.Weaviate_Aggregate_FullMethodName
}

// corsOptions builds the CORS config for the grpc-web handler: the
// operator-configured allowlists plus the grpc-web protocol headers browsers
// send, with the gRPC trailers exposed so the browser can read the RPC status.
func corsOptions(cfg config.CORS) cors.Options {
	// grpc-web/Connect protocol headers not present in the general REST
	// allowlist. Connect-Protocol-Version is mandatory for Connect-JSON clients
	headers := append([]string{
		"X-Grpc-Web", "X-User-Agent", "Grpc-Timeout",
		"Connect-Protocol-Version", "Connect-Timeout-Ms",
		"X-Weaviate-Client",
	}, splitTrim(cfg.AllowHeaders)...)
	return cors.Options{
		AllowedOrigins: splitTrim(cfg.AllowOrigin),
		AllowedMethods: []string{http.MethodPost}, // grpc-web is POST-only
		AllowedHeaders: headers,
		ExposedHeaders: []string{"Grpc-Status", "Grpc-Message", "Grpc-Status-Details-Bin"},
		// No CORS credentials mode: Weaviate auth is a bearer token in the
		// Authorization header (not cookies), so it buys nothing, and
		// Allow-Credentials:true with a wildcard Allow-Origin is a combo
		// browsers reject. Matches the REST handler's posture.
		AllowCredentials: false,
	}
}

func msgBufferLimit(maxMsgSize int) uint32 {
	if maxMsgSize <= 0 || uint64(maxMsgSize) > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(maxMsgSize)
}

// splitTrim splits a comma-separated config value and trims each element.
// The trim is critical: DefaultCORSAllowHeaders is ", "-separated and
// rs/cors matches header names verbatim, so a leading space on " Authorization"
// would silently fail the browser's preflight and block authenticated requests.
func splitTrim(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Mount routes requests under prefix to grpcWeb (with prefix stripped, so the
// transcoder sees the canonical /<pkg>.<Service>/<Method> path) and everything
// else to next. The grpc-web branch deliberately sits outside the REST
// middleware chain: the gRPC server's interceptors enforce auth and maintenance
// mode, whereas the REST operational-mode gate would misclassify /weaviate.v1.*
// paths.
//
// enabled is consulted per request, but only for prefix-matching paths, so a
// runtime toggle changes routing without a restart while plain REST requests pay
// nothing for the check. When it returns false, grpc-web paths fall through to
// next (the REST handler) instead of being served.
func Mount(prefix string, grpcWeb, next http.Handler, enabled func() bool) http.Handler {
	stripped := http.StripPrefix(prefix, grpcWeb)
	prefixSlash := prefix + "/"
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == prefix || strings.HasPrefix(r.URL.Path, prefixSlash) {
			if enabled() {
				stripped.ServeHTTP(w, r)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
