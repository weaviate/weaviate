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

package oidc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v4"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
)

type discoveryTestIdP struct {
	*httptest.Server
	failDiscovery atomic.Bool
	hangKeys      atomic.Bool
	release       chan struct{}
}

func newDiscoveryTestIdP(t *testing.T) *discoveryTestIdP {
	t.Helper()
	publicKey, err := jwt.ParseRSAPublicKeyFromPEM([]byte(testingPublicKey))
	require.NoError(t, err)

	idp := &discoveryTestIdP{release: make(chan struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		if idp.failDiscovery.Load() {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		w.Header().Add("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(oidcDiscovery{Issuer: idp.URL, JWKSUri: idp.URL + "/.well-known/jwks"})
	})
	mux.HandleFunc("/.well-known/jwks", func(w http.ResponseWriter, r *http.Request) {
		if idp.hangKeys.Load() {
			select {
			case <-idp.release:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Add("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(jwksResponse{Keys: []jose.JSONWebKey{{
			Key: publicKey, Use: "sig", Algorithm: string(jose.RS256), KeyID: "my-key",
		}}})
	})
	idp.Server = httptest.NewServer(mux)
	// Registered after the server, so it runs first: hung handlers must be
	// released before Close waits for them.
	t.Cleanup(idp.Close)
	t.Cleanup(func() { close(idp.release) })
	return idp
}

func newDiscoveryTestClient(t *testing.T, issuer string) *Client {
	t.Helper()
	logger, _ := logrustest.NewNullLogger()
	c := &Client{
		Config: config.OIDC{
			Enabled:           true,
			Issuer:            runtime.NewDynamicValue(issuer),
			ClientID:          runtime.NewDynamicValue(keyTestClientID),
			SkipClientIDCheck: runtime.NewDynamicValue(false),
			UsernameClaim:     runtime.NewDynamicValue("sub"),
		},
		logger: logger,
	}
	require.NoError(t, c.Init())
	return c
}

func discoveryTestToken(t *testing.T, issuer, kid string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.RegisteredClaims{
		Subject:   "best-user",
		Issuer:    issuer,
		Audience:  jwt.ClaimStrings{keyTestClientID},
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
	})
	tok.Header["kid"] = kid
	key, err := jwt.ParseRSAPrivateKeyFromPEM([]byte(testingPrivateKey))
	require.NoError(t, err)
	signed, err := tok.SignedString(key)
	require.NoError(t, err)
	return signed
}

func TestOIDCKeyReload_FailedReloadKeepsKeySource(t *testing.T) {
	tests := []struct {
		name         string
		failedReload bool
	}{
		{name: "no reload", failedReload: false},
		{name: "failed reload", failedReload: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idp := newDiscoveryTestIdP(t)
			c := newDiscoveryTestClient(t, idp.URL)
			var skew atomic.Int64
			c.keys.Load().fetches.now = func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }
			before := c.keys.Load()

			if tt.failedReload {
				idp.failDiscovery.Store(true)
				require.Error(t, c.Init())
				require.Same(t, before, c.keys.Load())
			}

			idp.hangKeys.Store(true)
			tok := discoveryTestToken(t, idp.URL, "unknown-kid")

			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			_, err := c.ValidateAndExtract(ctx, tok, nil)
			cancel()
			requireCode(t, err, http.StatusServiceUnavailable)

			skew.Store(int64(time.Hour))
			ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			start := time.Now()
			_, err = c.ValidateAndExtract(ctx, tok, nil)
			require.Less(t, time.Since(start), 2*time.Second, "a later caller must share the budget of the fetch already running")
			requireCode(t, err, http.StatusServiceUnavailable)
		})
	}
}

func TestOIDCKeyReload_SucceedsAndReplacesKeySource(t *testing.T) {
	idp := newDiscoveryTestIdP(t)
	c := newDiscoveryTestClient(t, idp.URL)
	before := c.keys.Load()

	require.NoError(t, c.Init())
	require.NotSame(t, before, c.keys.Load())

	principal, err := c.ValidateAndExtract(context.Background(), discoveryTestToken(t, idp.URL, "my-key"), nil)
	require.NoError(t, err)
	require.Equal(t, "best-user", principal.Username)
}

func TestOIDCKeyReload_ConcurrentWithValidation(t *testing.T) {
	idp := newDiscoveryTestIdP(t)
	c := newDiscoveryTestClient(t, idp.URL)
	tok := discoveryTestToken(t, idp.URL, "my-key")
	_, err := c.ValidateAndExtract(context.Background(), tok, nil)
	require.NoError(t, err)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = c.ValidateAndExtract(context.Background(), tok, nil)
			}
		}
	}()
	for range 20 {
		require.NoError(t, c.Init())
	}
	close(stop)
	wg.Wait()
}
