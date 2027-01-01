//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package auth

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	openapierrors "github.com/go-openapi/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
)

func TestAuth(t *testing.T) {
	tests := []struct {
		name        string
		buildCtx    func() context.Context
		shouldErr   bool
		expectedOut *models.Principal
		allowAnon   bool
	}{
		{
			name: "nothing provided, anon allowed",
			buildCtx: func() context.Context {
				return context.Background()
			},
			allowAnon: true,
			shouldErr: false,
		},
		{
			name: "nothing provided, anon forbidden",
			buildCtx: func() context.Context {
				return context.Background()
			},
			allowAnon: false,
			shouldErr: true,
		},
		{
			name: "with md, but nothing usable, anon allowed",
			buildCtx: func() context.Context {
				md := metadata.Pairs("unrelated", "unrelated")
				return metadata.NewIncomingContext(context.Background(), md)
			},
			allowAnon: true,
			shouldErr: false,
		},
		{
			name: "with md, but nothing usable, anon forbidden",
			buildCtx: func() context.Context {
				md := metadata.Pairs("unrelated", "unrelated")
				return metadata.NewIncomingContext(context.Background(), md)
			},
			allowAnon: false,
			shouldErr: true,
		},
		{
			name: "with md, but nothing usable, anon allowed",
			buildCtx: func() context.Context {
				md := metadata.Pairs("authorization", "wrong-format")
				return metadata.NewIncomingContext(context.Background(), md)
			},
			allowAnon: true,
			shouldErr: false,
		},
		{
			name: "with md, but nothing usable, anon forbidden",
			buildCtx: func() context.Context {
				md := metadata.Pairs("authorization", "wrong-format")
				return metadata.NewIncomingContext(context.Background(), md)
			},
			allowAnon: false,
			shouldErr: true,
		},
		{
			name: "with md, and a token",
			buildCtx: func() context.Context {
				md := metadata.Pairs("authorization", "Bearer Foo")
				return metadata.NewIncomingContext(context.Background(), md)
			},
			shouldErr:   false,
			expectedOut: &models.Principal{Username: "Foo"},
		},
		{
			name: "with a token that makes extraction error",
			buildCtx: func() context.Context {
				md := metadata.Pairs("authorization", "Bearer err")
				return metadata.NewIncomingContext(context.Background(), md)
			},
			shouldErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			a := &Handler{
				allowAnonymousAccess: test.allowAnon,
				authComposer: func(_ context.Context, token string, scopes []string) (*models.Principal, error) {
					if token == "" {
						return nil, fmt.Errorf("not allowed")
					}
					if token == "err" {
						return nil, fmt.Errorf("other error")
					}
					return &models.Principal{Username: token}, nil
				},
			}

			p, err := a.PrincipalFromContext(test.buildCtx())
			if test.shouldErr {
				require.NotNil(t, err)
			} else {
				require.Nil(t, err)
				assert.Equal(t, test.expectedOut, p)
			}
		})
	}
}

func TestAuthenticate(t *testing.T) {
	alice := &models.Principal{Username: "alice"}
	tests := []struct {
		name          string
		allowAnon     bool
		header        []string
		wantErr       bool
		wantPrincipal *models.Principal
		wantCalls     int
	}{
		{name: "no header, anonymous allowed", allowAnon: true},
		{name: "no header, anonymous forbidden", wantErr: true, wantCalls: 1},
		{name: "non-bearer, anonymous allowed", allowAnon: true, header: []string{"Basic x"}},
		{name: "non-bearer, anonymous forbidden", header: []string{"Basic x"}, wantErr: true, wantCalls: 1},
		{name: "bogus token, anonymous allowed", allowAnon: true, header: []string{"Bearer bogus"}, wantErr: true, wantCalls: 1},
		{name: "valid token", header: []string{"Bearer valid"}, wantPrincipal: alice, wantCalls: 1},
		{name: "only the first header value counts", header: []string{"Bearer valid", "Bearer bogus"}, wantPrincipal: alice, wantCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			h := NewHandler(tt.allowAnon, func(_ context.Context, token string, _ []string) (*models.Principal, error) {
				calls++
				if token == "valid" {
					return alice, nil
				}
				return nil, fmt.Errorf("invalid token %q", token)
			})

			ctx, err := h.Authenticate(context.Background(), tt.header)
			if tt.wantErr {
				require.Error(t, err)
				_, cached := ctx.Value(principalKey{}).(authenticated)
				require.False(t, cached)
				require.Equal(t, tt.wantCalls, calls)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantCalls, calls)

			// the cached principal is reused, even when the context carries other metadata
			ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer bogus"))
			p, err := h.PrincipalFromContext(ctx)
			require.NoError(t, err)
			require.Equal(t, tt.wantPrincipal, p)
			require.Equal(t, tt.wantCalls, calls, "cached principal must not call the composer")
		})
	}
}

func TestPrincipalFromContextWithoutCache(t *testing.T) {
	calls := 0
	h := NewHandler(false, func(_ context.Context, token string, _ []string) (*models.Principal, error) {
		calls++
		return &models.Principal{Username: token}, nil
	})
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer bob"))
	for range 2 {
		p, err := h.PrincipalFromContext(ctx)
		require.NoError(t, err)
		require.Equal(t, "bob", p.Username)
	}
	require.Equal(t, 2, calls)
}

func TestComposerReceivesBoundedContext(t *testing.T) {
	const bearer = "Bearer valid"
	tests := []struct {
		name        string
		callerWait  time.Duration // 0: the caller's ctx has no deadline
		wantAtMost  time.Duration
		wantAtLeast time.Duration
	}{
		{name: "no caller deadline", wantAtMost: validationTimeout, wantAtLeast: validationTimeout - time.Second},
		{name: "longer caller deadline", callerWait: time.Hour, wantAtMost: validationTimeout, wantAtLeast: validationTimeout - time.Second},
		{name: "shorter caller deadline is kept", callerWait: 500 * time.Millisecond, wantAtMost: 500 * time.Millisecond, wantAtLeast: 100 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var remaining time.Duration
			var hasDeadline bool
			h := NewHandler(false, func(ctx context.Context, _ string, _ []string) (*models.Principal, error) {
				var deadline time.Time
				deadline, hasDeadline = ctx.Deadline()
				remaining = time.Until(deadline)
				return &models.Principal{Username: "u"}, nil
			})

			ctx := context.Background()
			if tt.callerWait > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tt.callerWait)
				defer cancel()
			}
			_, err := h.Authenticate(ctx, []string{bearer})
			require.NoError(t, err)
			require.True(t, hasDeadline)
			require.LessOrEqual(t, remaining, tt.wantAtMost)
			require.GreaterOrEqual(t, remaining, tt.wantAtLeast)
		})
	}

	t.Run("anonymous check is bounded too", func(t *testing.T) {
		var hasDeadline bool
		h := NewHandler(false, func(ctx context.Context, _ string, _ []string) (*models.Principal, error) {
			_, hasDeadline = ctx.Deadline()
			return nil, fmt.Errorf("denied")
		})
		_, err := h.Authenticate(context.Background(), nil)
		require.Error(t, err)
		require.True(t, hasDeadline)
	})

	t.Run("PrincipalFromContext is bounded too", func(t *testing.T) {
		var hasDeadline bool
		h := NewHandler(false, func(ctx context.Context, _ string, _ []string) (*models.Principal, error) {
			_, hasDeadline = ctx.Deadline()
			return &models.Principal{Username: "u"}, nil
		})
		md := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", bearer))
		_, err := h.PrincipalFromContext(md)
		require.NoError(t, err)
		require.True(t, hasDeadline)
	})
}

func TestAuthenticatedContextOutlivesTheCheck(t *testing.T) {
	calls := 0
	h := NewHandler(false, func(context.Context, string, []string) (*models.Principal, error) {
		calls++
		return &models.Principal{Username: "alice"}, nil
	})

	ctx, err := h.Authenticate(context.Background(), []string{"Bearer valid"})
	require.NoError(t, err)
	_, hasDeadline := ctx.Deadline()
	require.False(t, hasDeadline)
	require.NoError(t, ctx.Err())

	p, err := h.PrincipalFromContext(ctx)
	require.NoError(t, err)
	require.Equal(t, "alice", p.Username)
	require.Equal(t, 1, calls)
}

func TestCode(t *testing.T) {
	unavailable := openapierrors.New(http.StatusServiceUnavailable, "keys unavailable")
	unauthorized := openapierrors.New(http.StatusUnauthorized, "nope")

	expired, cancelExpired := context.WithTimeout(context.Background(), 0)
	defer cancelExpired()

	tests := []struct {
		name string
		ctx  context.Context // nil: a context without a deadline
		err  error
		want codes.Code
	}{
		{name: "503", err: unavailable, want: codes.Unavailable},
		{name: "wrapped 503", err: fmt.Errorf("check failed: %w", unavailable), want: codes.Unavailable},
		{name: "401 after the deadline", ctx: expired, err: unauthorized, want: codes.Unauthenticated},
		{name: "plain error", err: fmt.Errorf("nope"), want: codes.Unauthenticated},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := tt.ctx
			if ctx == nil {
				ctx = context.Background()
			}
			require.Equal(t, tt.want, Code(ctx, tt.err))
		})
	}
}
