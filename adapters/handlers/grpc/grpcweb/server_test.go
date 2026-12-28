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

package grpcweb

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/config/runtime"
)

func TestMount(t *testing.T) {
	const prefix = "/v1/grpc-web"
	tests := []struct {
		name      string
		path      string
		wantRoute string // "grpcweb" or "next"
		wantPath  string // path the grpc-web handler observes after prefix strip
	}{
		{"service method", "/v1/grpc-web/weaviate.v1.Weaviate/Search", "grpcweb", "/weaviate.v1.Weaviate/Search"},
		{"bare prefix", "/v1/grpc-web", "grpcweb", ""},
		{"prefix root slash", "/v1/grpc-web/", "grpcweb", "/"},
		{"rest path", "/v1/objects", "next", ""},
		{"root", "/", "next", ""},
		{"prefix lookalike not stolen", "/v1/grpc-web-extra", "next", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotRoute, gotPath string
			grpcWeb := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				gotRoute, gotPath = "grpcweb", r.URL.Path
			})
			next := http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
				gotRoute = "next"
			})

			Mount(prefix, grpcWeb, next, func() bool { return true }).ServeHTTP(
				httptest.NewRecorder(),
				httptest.NewRequest(http.MethodPost, tt.path, nil),
			)

			if gotRoute != tt.wantRoute {
				t.Fatalf("path %q routed to %q, want %q", tt.path, gotRoute, tt.wantRoute)
			}
			if tt.wantRoute == "grpcweb" && gotPath != tt.wantPath {
				t.Fatalf("path %q: grpc-web handler saw %q, want %q", tt.path, gotPath, tt.wantPath)
			}
		})
	}
}

// TestMountRuntimeToggle pins the genuinely-dynamic behaviour: the enable switch
// is read per request off a live DynamicValue (as the grpc_web_enabled runtime
// override would be), so flipping it changes routing on a single already-built
// handler without a restart. Disabling must route grpc-web paths to next (REST)
// rather than 500/hang, and plain REST paths must be unaffected in every state.
func TestMountRuntimeToggle(t *testing.T) {
	enabled := runtime.NewDynamicValue(true)

	var gotRoute string
	grpcWeb := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { gotRoute = "grpcweb" })
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { gotRoute = "next" })
	handler := Mount("/v1/grpc-web", grpcWeb, next, enabled.Get)

	route := func(path string) string {
		gotRoute = ""
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, path, nil))
		return gotRoute
	}

	const grpcPath = "/v1/grpc-web/weaviate.v1.Weaviate/Search"
	const restPath = "/v1/objects"

	// default (enabled): grpc-web served, REST untouched
	require.Equal(t, "grpcweb", route(grpcPath))
	require.Equal(t, "next", route(restPath))

	// flip off on the live handler: grpc-web now falls through to REST
	require.NoError(t, enabled.SetValue(false))
	require.Equal(t, "next", route(grpcPath))
	require.Equal(t, "next", route(restPath), "plain REST unaffected while disabled")

	// flip back on: grpc-web served again, no rebuild
	require.NoError(t, enabled.SetValue(true))
	require.Equal(t, "grpcweb", route(grpcPath))
	require.Equal(t, "next", route(restPath))
}
