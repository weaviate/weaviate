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

package anonymous

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/weaviate/weaviate/usecases/config"
)

func Test_AnonymousMiddleware_Enabled(t *testing.T) {
	// when anonymous access is enabled, we don't need to do anything and can
	// safely call the next next handler

	r := httptest.NewRequest("GET", "/foo", nil)
	w := httptest.NewRecorder()

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(900)
	})

	cfg := config.Config{
		Authentication: config.Authentication{
			AnonymousAccess: config.AnonymousAccess{
				Enabled: true,
			},
		},
	}

	New(cfg).Middleware(next).ServeHTTP(w, r)
	response := w.Result()
	defer response.Body.Close()

	assert.Equal(t, response.StatusCode, 900)
}

func Test_AnonymousMiddleware_Disabled(t *testing.T) {
	t.Run("when OIDC is enabled, but no token provided", func(t *testing.T) {
		r := httptest.NewRequest("GET", "/foo", nil)
		w := httptest.NewRecorder()

		next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(900)
		})

		cfg := config.Config{
			Authentication: config.Authentication{
				AnonymousAccess: config.AnonymousAccess{
					Enabled: false,
				},
				OIDC: config.OIDC{
					Enabled: true,
				},
			},
		}

		New(cfg).Middleware(next).ServeHTTP(w, r)
		response := w.Result()
		defer response.Body.Close()

		assert.Equal(t, response.StatusCode, 401)
	})

	t.Run("when OIDC is enabled, and a Bearer Header provided", func(t *testing.T) {
		r := httptest.NewRequest("GET", "/foo", nil)
		r.Header.Add("Authorization", "Bearer foo")
		w := httptest.NewRecorder()

		next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(900)
		})

		cfg := config.Config{
			Authentication: config.Authentication{
				AnonymousAccess: config.AnonymousAccess{
					Enabled: false,
				},
				OIDC: config.OIDC{
					Enabled: true,
				},
			},
		}

		New(cfg).Middleware(next).ServeHTTP(w, r)
		response := w.Result()
		defer response.Body.Close()

		assert.Equal(t, response.StatusCode, 900)
	})
}

// readTracker records whether the request body was read.
type readTracker struct{ read bool }

func (rt *readTracker) Read([]byte) (int, error) {
	rt.read = true
	return 0, io.EOF
}

func Test_AnonymousMiddleware_Disabled_TokenLookup(t *testing.T) {
	tests := []struct {
		name          string
		target        string
		authorization string
		contentType   string
		wantStatus    int
	}{
		{name: "bearer header", target: "/foo", authorization: "Bearer foo", wantStatus: 900},
		{name: "access_token query", target: "/foo?access_token=foo", wantStatus: 900},
		{name: "empty bearer header", target: "/foo", authorization: "Bearer ", wantStatus: 401},
		{name: "empty bearer header with query token", target: "/foo?access_token=foo", authorization: "Bearer ", wantStatus: 900},
		{name: "basic auth header", target: "/foo", authorization: "Basic Zm9vOmJhcg==", wantStatus: 401},
		{name: "urlencoded body", target: "/foo", contentType: "application/x-www-form-urlencoded", wantStatus: 401},
		{name: "multipart body", target: "/foo", contentType: "multipart/form-data; boundary=x", wantStatus: 401},
	}

	cfg := config.Config{Authentication: config.Authentication{
		AnonymousAccess: config.AnonymousAccess{Enabled: false},
		OIDC:            config.OIDC{Enabled: true},
	}}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(900)
	})

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body := &readTracker{}
			r := httptest.NewRequest(http.MethodPost, tc.target, body)
			if tc.authorization != "" {
				r.Header.Set("Authorization", tc.authorization)
			}
			if tc.contentType != "" {
				r.Header.Set("Content-Type", tc.contentType)
			}
			w := httptest.NewRecorder()

			New(cfg).Middleware(next).ServeHTTP(w, r)

			assert.Equal(t, tc.wantStatus, w.Code)
			assert.False(t, body.read, "token lookup must not read the body")
			assert.Nil(t, r.MultipartForm)
		})
	}
}
