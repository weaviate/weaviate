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
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/license"
)

func TestSetupRaftDebugHandlers(t *testing.T) {
	logger, _ := logrustest.NewNullLogger()
	for _, sr := range []struct {
		name string
		mode license.Mode
	}{
		{"off", license.FeatureOff},
		{"unlicensed", license.FeatureUnlicensed},
		{"licensed", license.FeatureLicensed},
	} {
		for _, enabled := range []bool{false, true} {
			mode := sr.mode
			mux := http.NewServeMux()
			setupRaftDebugHandlers(mux, mode, nil, func() (uint32, uint32, uint32, bool) { return 0, 0, 2, enabled }, logger)
			serve := func(method, path string) int {
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
				return rec.Code
			}

			t.Run(fmt.Sprintf("self-recovery %s, secret set %t", sr.name, enabled), func(t *testing.T) {
				wantAuth := http.StatusNotFound
				if enabled {
					wantAuth = http.StatusOK
				}
				require.Equal(t, wantAuth, serve(http.MethodGet, "/debug/raft/auth"),
					"/debug/raft/auth is registered exactly when a secret is set")

				// With no Raft node the registered snapshot handler answers 503.
				wantSnapshot := http.StatusServiceUnavailable
				if mode == license.FeatureOff {
					wantSnapshot = http.StatusNotFound
				}
				require.Equal(t, wantSnapshot, serve(http.MethodPost, "/debug/raft/snapshot"),
					"/debug/raft/snapshot is registered exactly when self-recovery is not off")
			})
		}
	}
}

func TestSetupRaftAuthDebugHandler(t *testing.T) {
	logger, _ := logrustest.NewNullLogger()
	serve := func(enabled bool, method string) *httptest.ResponseRecorder {
		mux := http.NewServeMux()
		// Three distinct levels, so a field mix-up in the body shows.
		setupRaftAuthDebugHandler(mux, func() (uint32, uint32, uint32, bool) { return 2, 0, 1, enabled }, logger)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(method, "/debug/raft/auth", nil))
		return rec
	}

	t.Run("with a secret, GET returns the agreed, working and max levels and whether a secret is set", func(t *testing.T) {
		rec := serve(true, http.MethodGet)

		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
		require.JSONEq(t, `{"agreed_level":2,"working_level":0,"max_level":1,"secret_configured":true}`, rec.Body.String())
	})

	t.Run("with a secret, another method is refused", func(t *testing.T) {
		require.Equal(t, http.StatusMethodNotAllowed, serve(true, http.MethodPost).Code)
	})

	t.Run("with no secret, the path is not registered", func(t *testing.T) {
		require.Equal(t, http.StatusNotFound, serve(false, http.MethodGet).Code)
	})
}
