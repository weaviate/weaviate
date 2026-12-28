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
	openapierrors "github.com/go-openapi/errors"
	"github.com/golang-jwt/jwt/v4"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
)

const (
	keyTestIssuer   = "https://issuer.test"
	keyTestClientID = "best_client"
)

type jwksTestServer struct {
	*httptest.Server
	hits    atomic.Int32
	hang    atomic.Bool
	kid     atomic.Value
	release chan struct{}
	once    sync.Once
}

func (s *jwksTestServer) releaseHung() { s.once.Do(func() { close(s.release) }) }

func newJWKSTestServer(t *testing.T) *jwksTestServer {
	t.Helper()
	publicKey, err := jwt.ParseRSAPublicKeyFromPEM([]byte(testingPublicKey))
	require.NoError(t, err)

	s := &jwksTestServer{release: make(chan struct{})}
	s.kid.Store("my-key")
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.hits.Add(1)
		if s.hang.Load() {
			select {
			case <-s.release:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Add("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(jwksResponse{Keys: []jose.JSONWebKey{{
			Key:       publicKey,
			Use:       "sig",
			Algorithm: string(jose.RS256),
			KeyID:     s.kid.Load().(string),
		}}})
	}))
	t.Cleanup(func() {
		s.releaseHung()
		s.Close()
	})
	return s
}

func newKeyTestClient(t *testing.T, jwksURL string, configure func(*Client)) *Client {
	t.Helper()
	logger, _ := logrustest.NewNullLogger()
	c := &Client{
		Config: config.OIDC{
			Enabled:           true,
			Issuer:            runtime.NewDynamicValue(keyTestIssuer),
			ClientID:          runtime.NewDynamicValue(keyTestClientID),
			SkipClientIDCheck: runtime.NewDynamicValue(false),
			UsernameClaim:     runtime.NewDynamicValue("sub"),
			JWKSUrl:           runtime.NewDynamicValue(jwksURL),
		},
		logger: logger,
	}
	if configure != nil {
		configure(c)
	}
	require.NoError(t, c.Init())
	return c
}

func signedWithKid(t *testing.T, kid, audience string, expiresIn time.Duration) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.RegisteredClaims{
		Subject:   "best-user",
		Issuer:    keyTestIssuer,
		Audience:  jwt.ClaimStrings{audience},
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(expiresIn)),
	})
	tok.Header["kid"] = kid
	key, err := jwt.ParseRSAPrivateKeyFromPEM([]byte(testingPrivateKey))
	require.NoError(t, err)
	signed, err := tok.SignedString(key)
	require.NoError(t, err)
	return signed
}

func requireCode(t *testing.T, err error, code int32) {
	t.Helper()
	var apiErr openapierrors.Error
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, code, apiErr.Code(), "%v", err)
}

func TestOIDCKeyFetch_CachedKeysNeverWait(t *testing.T) {
	srv := newJWKSTestServer(t)
	c := newKeyTestClient(t, srv.URL, nil)
	tok := signedWithKid(t, "my-key", keyTestClientID, time.Minute)

	_, err := c.ValidateAndExtract(context.Background(), tok, nil)
	require.NoError(t, err)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	principal, err := c.ValidateAndExtract(cancelled, tok, nil)
	require.NoError(t, err)
	require.Equal(t, "best-user", principal.Username)
}

func TestOIDCKeyFetch_HungEndpointBoundsTheWait(t *testing.T) {
	srv := newJWKSTestServer(t)
	srv.hang.Store(true)
	c := newKeyTestClient(t, srv.URL, nil)
	var skew atomic.Int64
	c.keys.Load().fetches.now = func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }
	tok := signedWithKid(t, "unknown-kid", keyTestClientID, time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.ValidateAndExtract(ctx, tok, nil)
	require.Less(t, time.Since(start), time.Second)
	requireCode(t, err, http.StatusServiceUnavailable)
	require.Equal(t, int32(1), srv.hits.Load())

	// The fetch looks older than any budget, so the margin below does not
	// depend on scheduling.
	skew.Store(int64(time.Hour))
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start = time.Now()
	_, err = c.ValidateAndExtract(ctx, tok, nil)
	require.Less(t, time.Since(start), 2*time.Second, "the budget of a later caller is already spent")
	requireCode(t, err, http.StatusServiceUnavailable)
	require.Equal(t, int32(1), srv.hits.Load())
}

func TestOIDCKeyFetch_ClientTimeoutBoundsAnUnboundedCaller(t *testing.T) {
	srv := newJWKSTestServer(t)
	srv.hang.Store(true)
	c := newKeyTestClient(t, srv.URL, func(c *Client) { c.keyFetchTimeout = 300 * time.Millisecond })
	tok := signedWithKid(t, "unknown-kid", keyTestClientID, time.Minute)

	start := time.Now()
	_, err := c.ValidateAndExtract(context.Background(), tok, nil)
	require.Less(t, time.Since(start), 2*time.Second)
	requireCode(t, err, http.StatusUnauthorized)
}

func TestOIDCKeyFetch_RefetchIsRateLimited(t *testing.T) {
	srv := newJWKSTestServer(t)
	c := newKeyTestClient(t, srv.URL, func(c *Client) { c.keyRefetchInterval = time.Minute })

	_, err := c.ValidateAndExtract(context.Background(), signedWithKid(t, "my-key", keyTestClientID, time.Minute), nil)
	require.NoError(t, err)
	before := srv.hits.Load()

	for range 2 {
		_, err = c.ValidateAndExtract(context.Background(), signedWithKid(t, "unknown-kid", keyTestClientID, time.Minute), nil)
		requireCode(t, err, http.StatusUnauthorized)
	}
	require.Equal(t, before, srv.hits.Load())
}

func TestOIDCKeyFetch_KeyRotationIsPickedUp(t *testing.T) {
	srv := newJWKSTestServer(t)
	c := newKeyTestClient(t, srv.URL, func(c *Client) { c.keyRefetchInterval = 50 * time.Millisecond })

	_, err := c.ValidateAndExtract(context.Background(), signedWithKid(t, "my-key", keyTestClientID, time.Minute), nil)
	require.NoError(t, err)

	srv.kid.Store("rotated")
	rotated := signedWithKid(t, "rotated", keyTestClientID, time.Minute)
	require.Eventually(t, func() bool {
		_, err := c.ValidateAndExtract(context.Background(), rotated, nil)
		return err == nil
	}, 3*time.Second, 20*time.Millisecond)
}

func TestOIDCKeyFetch_ClaimFailureIsNotAKeyTimeout(t *testing.T) {
	srv := newJWKSTestServer(t)
	c := newKeyTestClient(t, srv.URL, nil)

	tests := []struct {
		name  string
		token string
	}{
		{name: "wrong audience", token: signedWithKid(t, "my-key", "someone-else", time.Minute)},
		{name: "expired", token: signedWithKid(t, "my-key", keyTestClientID, -time.Minute)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer cancel()
			_, err := c.ValidateAndExtract(ctx, tt.token, nil)
			requireCode(t, err, http.StatusUnauthorized)
		})
	}
}
