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
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	openapierrors "github.com/go-openapi/errors"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/weaviate/weaviate/adapters/handlers/grpc/v1/auth"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/config"
)

type authProbeSvc struct {
	pb.UnimplementedWeaviateServer
	ran atomic.Int32
}

func (s *authProbeSvc) TenantsGet(context.Context, *pb.TenantsGetRequest) (*pb.TenantsGetReply, error) {
	s.ran.Add(1)
	return &pb.TenantsGetReply{}, nil
}

type noNamespaces struct{}

func (noNamespaces) GetNamespace(string) (cmd.Namespace, bool) { return cmd.Namespace{}, false }

type readRecorder struct {
	io.ReadCloser
	reads *atomic.Int32
}

func (b readRecorder) Read(p []byte) (int, error) {
	b.reads.Add(1)
	return b.ReadCloser.Read(p)
}

func TestGrpcWebAuthenticatesBeforeReadingBody(t *testing.T) {
	const key = "secret-key"
	cfg := config.Config{
		Authentication: config.Authentication{
			APIKey: config.StaticAPIKey{Enabled: true, Users: []string{"alice"}, AllowedKeys: []string{key}},
		},
		Persistence: config.Persistence{DataPath: t.TempDir()},
		CORS: config.CORS{
			AllowOrigins: config.DefaultCORSAllowOrigin,
			AllowMethods: config.DefaultCORSAllowMethods,
			AllowHeaders: config.DefaultCORSAllowHeaders,
		},
	}
	logger := logrus.New()
	apiKey, err := apikey.New(cfg, logger, noNamespaces{})
	require.NoError(t, err)

	svc := &authProbeSvc{}
	grpcServer := grpc.NewServer()
	pb.RegisterWeaviateServer(grpcServer, svc)
	grpc_health_v1.RegisterHealthServer(grpcServer, health.NewServer())
	handler, err := NewHandler(grpcServer, &state.State{
		ServerConfig: &config.WeaviateConfig{Config: cfg},
		APIKey:       apiKey,
		Logger:       logger,
	}, &Tracker{})
	require.NoError(t, err)
	mounted := Mount("/v1/grpc-web", handler, http.NotFoundHandler(), func() bool { return true })
	var serverReads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = readRecorder{ReadCloser: r.Body, reads: &serverReads}
		mounted.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	connectJSON := map[string]string{"Content-Type": "application/json", "Connect-Protocol-Version": "1"}
	grpcWeb := map[string]string{"Content-Type": "application/grpc-web+proto"}
	tenants := "/weaviate.v1.Weaviate/TenantsGet"
	health := "/grpc.health.v1.Health/Check"

	tests := []struct {
		name        string
		method      string
		path        string
		headers     map[string]string
		body        string
		wantStatus  int
		wantRan     bool
		wantCode    string // connect error code
		wantGRPCSt  string // grpc-status header
		wantNoReads bool
		wantCORS    bool
	}{
		{
			name: "connect json without credentials", method: http.MethodPost, path: tenants, headers: connectJSON,
			body: "{}", wantStatus: http.StatusUnauthorized, wantCode: "unauthenticated", wantNoReads: true,
		},
		{
			name: "connect json with a bogus token", method: http.MethodPost, path: tenants,
			headers: map[string]string{"Content-Type": "application/json", "Connect-Protocol-Version": "1", "Authorization": "Bearer bogus"},
			body:    "{}", wantStatus: http.StatusUnauthorized, wantCode: "unauthenticated", wantNoReads: true,
		},
		{
			name: "grpc-web without credentials", method: http.MethodPost, path: tenants, headers: grpcWeb,
			body: "\x00\x00\x00\x00\x00", wantStatus: http.StatusOK, wantGRPCSt: "16", wantNoReads: true,
		},
		{
			name: "valid bearer", method: http.MethodPost, path: tenants,
			headers: map[string]string{"Content-Type": "application/json", "Connect-Protocol-Version": "1", "Authorization": "Bearer " + key},
			body:    "{}", wantStatus: http.StatusOK, wantRan: true,
		},
		{
			name: "health check without credentials", method: http.MethodPost, path: health, headers: connectJSON,
			body: "{}", wantStatus: http.StatusOK,
		},
		{
			name: "cors preflight without credentials", method: http.MethodOptions, path: tenants,
			headers: map[string]string{
				"Origin": "http://localhost:3000", "Access-Control-Request-Method": http.MethodPost,
				"Access-Control-Request-Headers": "authorization,content-type,connect-protocol-version",
			},
			wantStatus: http.StatusOK, wantCORS: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc.ran.Store(0)
			serverReads.Store(0)
			var rdr io.Reader
			if tt.body != "" {
				rdr = strings.NewReader(tt.body)
			}
			req, err := http.NewRequest(tt.method, srv.URL+"/v1/grpc-web"+tt.path, rdr)
			require.NoError(t, err)
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}
			res, err := srv.Client().Do(req)
			require.NoError(t, err)
			defer res.Body.Close()
			resBody, err := io.ReadAll(res.Body)
			require.NoError(t, err)

			require.Equal(t, tt.wantStatus, res.StatusCode, string(resBody))
			require.Equal(t, tt.wantRan, svc.ran.Load() == 1)
			if tt.wantCode != "" {
				var e struct {
					Code string `json:"code"`
				}
				require.NoError(t, json.Unmarshal(resBody, &e), string(resBody))
				require.Equal(t, tt.wantCode, e.Code)
			}
			if tt.wantGRPCSt != "" {
				// grpc-web puts the status in the trailers frame of the body or in the headers
				got := res.Header.Get("Grpc-Status")
				if got == "" {
					require.Contains(t, string(resBody), "grpc-status: "+tt.wantGRPCSt)
				} else {
					require.Equal(t, tt.wantGRPCSt, got)
				}
			}
			if tt.wantCORS {
				require.NotEmpty(t, res.Header.Get("Access-Control-Allow-Origin"))
			}
			if tt.wantNoReads {
				require.Zero(t, serverReads.Load(), "request body must not be read before authentication")
			}
		})
	}
}

func TestWithAuthMapsCredentialCheckFailures(t *testing.T) {
	tests := []struct {
		name            string
		clientTimeoutMs string // when set, the credential check waits until it ends
		err             error
		wantStatus      int
		wantCode        string
	}{
		{
			name:       "provider keys unavailable",
			err:        openapierrors.New(http.StatusServiceUnavailable, "timed out waiting for keys"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "unavailable",
		},
		{
			name:            "client timeout ends while waiting for provider keys",
			clientTimeoutMs: "50",
			err:             openapierrors.New(http.StatusServiceUnavailable, "timed out waiting for keys"),
			wantStatus:      http.StatusGatewayTimeout,
			wantCode:        "deadline_exceeded",
		},
		{
			name:       "unauthorized",
			err:        openapierrors.New(http.StatusUnauthorized, "unauthorized"),
			wantStatus: http.StatusUnauthorized,
			wantCode:   "unauthenticated",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authHandler := auth.NewHandler(false, func(ctx context.Context, _ string, _ []string) (*models.Principal, error) {
				if tt.clientTimeoutMs != "" {
					<-ctx.Done()
				}
				return nil, tt.err
			})
			next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Error("next must not run when authentication fails")
			})
			srv := httptest.NewServer(withClientTimeout(withAuth(authHandler, next)))
			t.Cleanup(srv.Close)

			req, err := http.NewRequest(http.MethodPost, srv.URL+"/weaviate.v1.Weaviate/TenantsGet", strings.NewReader("{}"))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Connect-Protocol-Version", "1")
			req.Header.Set("Authorization", "Bearer token")
			if tt.clientTimeoutMs != "" {
				req.Header.Set("Connect-Timeout-Ms", tt.clientTimeoutMs)
			}
			res, err := srv.Client().Do(req)
			require.NoError(t, err)
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			require.NoError(t, err)

			require.Equal(t, tt.wantStatus, res.StatusCode, string(body))
			var e struct {
				Code string `json:"code"`
			}
			require.NoError(t, json.Unmarshal(body, &e), string(body))
			require.Equal(t, tt.wantCode, e.Code)
		})
	}
}
