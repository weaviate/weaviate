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
	"bytes"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/go-openapi/errors"
	"github.com/go-openapi/loads"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication/anonymous"
	"github.com/weaviate/weaviate/usecases/config"
)

const validTestToken = "valid-token"

// tokenRecorder stands in for the API-key/OIDC validator.
type tokenRecorder struct {
	mu     sync.Mutex
	tokens []string
}

func (tr *tokenRecorder) auth(token string, _ []string) (*models.Principal, error) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.tokens = append(tr.tokens, token)
	if token != validTestToken {
		return nil, errors.New(http.StatusUnauthorized, "invalid token")
	}
	return &models.Principal{Username: "user"}, nil
}

func (tr *tokenRecorder) seen() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return append([]string(nil), tr.tokens...)
}

// newAuthServer serves the REST router with the production authentication
// wiring and setup middlewares behind a real HTTP server.
func newAuthServer(t *testing.T, spec *loads.Document, anonymousEnabled bool) (*httptest.Server, *tokenRecorder) {
	t.Helper()
	cfg := config.Config{Authentication: config.Authentication{
		AnonymousAccess: config.AnonymousAccess{Enabled: anonymousEnabled},
		APIKey:          config.StaticAPIKey{Enabled: true},
	}}
	appState := searchTestAppState(config.READ_WRITE)
	appState.ServerConfig.Config.Authentication = cfg.Authentication
	appState.AnonymousAccess = anonymous.New(cfg)

	api := operations.NewWeaviateAPI(spec)
	configureAuthentication(api, appState)
	recorder := &tokenRecorder{}
	api.OidcAuth = recorder.auth

	srv := httptest.NewServer(addSourceIpToContext(api.Serve(makeSetupMiddlewares(appState))))
	t.Cleanup(srv.Close)
	return srv, recorder
}

func multipartBody(t *testing.T, partSize int, fields map[string]string) (io.Reader, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for k, v := range fields {
		require.NoError(t, mw.WriteField(k, v))
	}
	part, err := mw.CreateFormFile("file", "big.bin")
	require.NoError(t, err)
	_, err = part.Write(make([]byte, partSize))
	require.NoError(t, err)
	require.NoError(t, mw.Close())
	return &buf, mw.FormDataContentType()
}

func TestBearerTokenLookupNeverReadsBody(t *testing.T) {
	// larger than the 32 MiB ParseMultipartForm keeps in memory
	const bigPart = 40 << 20

	spec, err := loads.Embedded(SwaggerJSON, FlatSwaggerJSON)
	require.NoError(t, err)

	type request struct {
		method, target, authorization string
		body                          func(t *testing.T) (io.Reader, string)
		large                         bool
	}
	multipartReq := func(fields map[string]string) func(t *testing.T) (io.Reader, string) {
		return func(t *testing.T) (io.Reader, string) { return multipartBody(t, bigPart, fields) }
	}
	multipartPost := func(target, authorization string, fields map[string]string) request {
		return request{method: http.MethodPost, target: target, authorization: authorization, body: multipartReq(fields), large: true}
	}
	formReq := func(t *testing.T) (io.Reader, string) {
		return strings.NewReader(url.Values{"access_token": {validTestToken}}.Encode()), "application/x-www-form-urlencoded"
	}

	tests := []struct {
		name string
		req  request
		// wantTokens is what the bearer authenticator passes to the validator.
		wantTokens []string
		// with anonymous access on, an unauthenticated request passes
		// authentication and is rejected by content-type validation instead
		wantStatusAnonOff, wantStatusAnonOn int
	}{
		{
			name:              "multipart without credentials",
			req:               multipartPost("/v1/objects", "", nil),
			wantStatusAnonOff: http.StatusUnauthorized,
			wantStatusAnonOn:  http.StatusUnsupportedMediaType,
		},
		{
			name:              "multipart with access_token form field",
			req:               multipartPost("/v1/objects", "", map[string]string{"access_token": validTestToken}),
			wantStatusAnonOff: http.StatusUnauthorized,
			wantStatusAnonOn:  http.StatusUnsupportedMediaType,
		},
		{
			name:              "urlencoded access_token form field",
			req:               request{method: http.MethodPost, target: "/v1/objects", body: formReq},
			wantStatusAnonOff: http.StatusUnauthorized,
			wantStatusAnonOn:  http.StatusUnsupportedMediaType,
		},
		{
			name:              "bearer header",
			req:               request{method: http.MethodGet, target: "/v1/meta", authorization: "Bearer " + validTestToken},
			wantTokens:        []string{validTestToken},
			wantStatusAnonOff: http.StatusNotImplemented,
			wantStatusAnonOn:  http.StatusNotImplemented,
		},
		{
			name:              "invalid bearer header",
			req:               request{method: http.MethodGet, target: "/v1/meta", authorization: "Bearer wrong"},
			wantTokens:        []string{"wrong"},
			wantStatusAnonOff: http.StatusUnauthorized,
			wantStatusAnonOn:  http.StatusUnauthorized,
		},
		{
			name:              "access_token query parameter",
			req:               request{method: http.MethodGet, target: "/v1/meta?access_token=" + validTestToken},
			wantTokens:        []string{validTestToken},
			wantStatusAnonOff: http.StatusNotImplemented,
			wantStatusAnonOn:  http.StatusNotImplemented,
		},
	}

	for _, anonymousEnabled := range []bool{false, true} {
		for _, tc := range tests {
			name, wantStatus := "anonymous_off/"+tc.name, tc.wantStatusAnonOff
			if anonymousEnabled {
				name, wantStatus = "anonymous_on/"+tc.name, tc.wantStatusAnonOn
			}
			t.Run(name, func(t *testing.T) {
				tmp := t.TempDir()
				t.Setenv("TMPDIR", tmp)

				srv, recorder := newAuthServer(t, spec, anonymousEnabled)

				var body io.Reader
				var contentType string
				if tc.req.body != nil {
					body, contentType = tc.req.body(t)
				}
				req, err := http.NewRequest(tc.req.method, srv.URL+tc.req.target, body)
				require.NoError(t, err)
				if contentType != "" {
					req.Header.Set("Content-Type", contentType)
				}
				if tc.req.authorization != "" {
					req.Header.Set("Authorization", tc.req.authorization)
				}

				res, err := srv.Client().Do(req)
				// The server answers without reading a large body and may close
				// the connection before the client finished sending it.
				if err == nil {
					_, _ = io.Copy(io.Discard, res.Body)
					res.Body.Close()
					assert.Equal(t, wantStatus, res.StatusCode)
				} else {
					require.True(t, tc.req.large, "request failed: %v", err)
				}

				// waits for in-flight handlers and the server's own cleanup
				srv.Close()

				assert.Equal(t, tc.wantTokens, recorder.seen())
				leftover, err := filepath.Glob(filepath.Join(tmp, "multipart-*"))
				require.NoError(t, err)
				assert.Empty(t, leftover, "request left multipart temp files")

				entries, err := os.ReadDir(tmp)
				require.NoError(t, err)
				assert.Empty(t, entries)
			})
		}
	}
}
