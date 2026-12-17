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

package internal_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/handlers/internal"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/usecases/config"
)

func TestVerifyHost(t *testing.T) {
	logger, _ := test.NewNullLogger()
	for _, tt := range []struct {
		name        string
		requestHost string // Value of the Host header.
		allowHosts  string // AllowHosts config value.
		wantCode    int    // Expected status code.
	}{
		{
			name:        "on the local network",
			requestHost: "127.0.0.1",
			allowHosts:  "localhost,127.0.0.1,::1",
			wantCode:    http.StatusOK,
		},
		{
			name:        "localhost with port",
			requestHost: "127.0.0.1:80",
			allowHosts:  "localhost,127.0.0.1,::1",
			wantCode:    http.StatusOK,
		},
		{
			name:        "allow all",
			requestHost: "example.com",
			allowHosts:  "*",
			wantCode:    http.StatusOK,
		},
		{
			name:        "IPv6 address without a port",
			requestHost: "[::1]",
			allowHosts:  "localhost,127.0.0.1,::1",
			wantCode:    http.StatusOK,
		},
		{
			name:        "cAsE sEnsiTivitY",
			requestHost: "LOCALHOST:8080",
			allowHosts:  "localhost,127.0.0.1,::1",
			wantCode:    http.StatusOK,
		},
		{
			name:        "glob pattern",
			requestHost: "app.example.com:80",
			allowHosts:  "locahost,*.example.com",
			wantCode:    http.StatusOK,
		},
		{
			name:        "single-label hostname",
			requestHost: "weaviate:80",
			allowHosts:  "locahost,127.0.0.1",
			wantCode:    http.StatusOK,
		},
		{
			name:        "IP address",
			requestHost: "105.46.0.13",
			allowHosts:  "localhost",
			wantCode:    http.StatusOK,
		},
		{
			name:        ".local host",
			requestHost: "app.local",
			allowHosts:  "foo.bar",
			wantCode:    http.StatusOK,
		},
		{
			name:        ".localhost",
			requestHost: "app.localhost",
			allowHosts:  "foo.bar",
			wantCode:    http.StatusOK,
		},
		{
			name:        ".internal host",
			requestHost: "app.internal",
			allowHosts:  "foo.bar",
			wantCode:    http.StatusOK,
		},
		{
			name:        "unknown host",
			requestHost: "example.com",
			allowHosts:  "foo.bar",
			wantCode:    http.StatusBadRequest,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			handler := internal.VerifyHost(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.wantCode != http.StatusOK {
					require.Failf(t, "request reached the server",
						"expected error code %d", tt.wantCode,
					)
				}
			}), &state.State{
				Logger: logger,
				ServerConfig: &config.WeaviateConfig{
					Config: config.Config{
						Authentication: config.Authentication{
							AnonymousAccess: config.AnonymousAccess{
								Enabled: true,
							},
						},
						AllowHosts: tt.allowHosts,
					},
				},
			})

			req := httptest.NewRequest(http.MethodGet, "/v1/schema", nil)
			req.Host = tt.requestHost

			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, req)

			require.Equal(t, tt.wantCode, resp.Code, "unexpected status")
		})
	}
}
