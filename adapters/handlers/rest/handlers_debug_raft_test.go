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
			setupRaftDebugHandlers(mux, mode, nil, func() (uint32, uint32, bool, bool) { return 0, 0, false, enabled }, logger)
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
	serveStatus := func(working uint32, enforcementDisabled, enabled bool, method string) *httptest.ResponseRecorder {
		mux := http.NewServeMux()
		setupRaftAuthDebugHandler(mux, func() (uint32, uint32, bool, bool) { return 1, working, enforcementDisabled, enabled }, logger)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(method, "/debug/raft/auth", nil))
		return rec
	}

	// The two rows differ in working level and in the setting, so a mix-up
	// of the two levels or of the two flags shows in one of them.
	for _, tc := range []struct {
		name                string
		working             uint32
		enforcementDisabled bool
		want                string
	}{
		{
			name:                "with a secret and enforcement disabled, GET returns the levels, the setting and whether a secret is set",
			enforcementDisabled: true,
			want:                `{"agreed_level":1,"working_level":0,"enforcement_disabled":true,"secret_configured":true}`,
		},
		{
			name:    "with a secret and enforcement on, GET returns the levels, the setting and whether a secret is set",
			working: 1,
			want:    `{"agreed_level":1,"working_level":1,"enforcement_disabled":false,"secret_configured":true}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveStatus(tc.working, tc.enforcementDisabled, true, http.MethodGet)

			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
			require.JSONEq(t, tc.want, rec.Body.String())
		})
	}

	t.Run("with a secret, another method is refused", func(t *testing.T) {
		require.Equal(t, http.StatusMethodNotAllowed, serveStatus(1, false, true, http.MethodPost).Code)
	})

	t.Run("with no secret, the path is not registered", func(t *testing.T) {
		require.Equal(t, http.StatusNotFound, serveStatus(0, false, false, http.MethodGet).Code)
	})
}
