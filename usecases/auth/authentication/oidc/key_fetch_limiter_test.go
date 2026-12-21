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
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

type fakeTransport struct {
	calls atomic.Int32
	err   error
}

func (f *fakeTransport) RoundTrip(*http.Request) (*http.Response, error) {
	f.calls.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
}

func newTestLimiter(t *testing.T, interval time.Duration) (*keyFetchLimiter, *fakeTransport, *fakeClock) {
	t.Helper()
	next := &fakeTransport{}
	clock := &fakeClock{t: time.Now()}
	l := newKeyFetchLimiter(next, interval)
	l.now = clock.now
	return l, next, clock
}

func get(t *testing.T, l *keyFetchLimiter, url string) (*http.Response, error) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)
	return l.RoundTrip(req)
}

func TestKeyFetchLimiter_RoundTrip(t *testing.T) {
	const interval = 10 * time.Second
	tests := []struct {
		name      string
		interval  time.Duration
		firstURL  string
		wait      time.Duration
		secondURL string
		wantErr   bool
		wantCalls int32
	}{
		{name: "same url inside the interval", interval: interval, firstURL: "http://a/keys", wait: interval - time.Nanosecond, secondURL: "http://a/keys", wantErr: true, wantCalls: 1},
		{name: "different url inside the interval", interval: interval, firstURL: "http://a/keys", wait: time.Second, secondURL: "http://b/keys", wantCalls: 2},
		{name: "same url after the interval", interval: interval, firstURL: "http://a/keys", wait: interval, secondURL: "http://a/keys", wantCalls: 2},
		{name: "interval 0 never refuses", interval: 0, firstURL: "http://a/keys", secondURL: "http://a/keys", wantCalls: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l, next, clock := newTestLimiter(t, tt.interval)

			resp, err := get(t, l, tt.firstURL)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			clock.advance(tt.wait)
			resp, err = get(t, l, tt.secondURL)
			if tt.wantErr {
				require.ErrorContains(t, err, "refusing to refetch")
			} else {
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
			}
			require.Equal(t, tt.wantCalls, next.calls.Load())
		})
	}
}

func TestKeyFetchLimiter_WaitContext(t *testing.T) {
	const budget = 2 * time.Second
	tests := []struct {
		name string
		// run sets up the limiter state and returns the ctx to pass in.
		run         func(t *testing.T, l *keyFetchLimiter, clock *fakeClock, next *fakeTransport) context.Context
		wantSame    bool
		wantShorter time.Duration
	}{
		{
			name: "no deadline",
			run: func(t *testing.T, l *keyFetchLimiter, _ *fakeClock, _ *fakeTransport) context.Context {
				startFetch(t, l)
				return context.Background()
			},
			wantSame: true,
		},
		{
			name: "no fetch in flight",
			run: func(t *testing.T, l *keyFetchLimiter, _ *fakeClock, _ *fakeTransport) context.Context {
				return deadlineCtx(t, l.now().Add(budget))
			},
			wantSame: true,
		},
		{
			name: "fetch older than the budget",
			run: func(t *testing.T, l *keyFetchLimiter, clock *fakeClock, _ *fakeTransport) context.Context {
				startFetch(t, l)
				ctx := deadlineCtx(t, clock.now().Add(budget))
				clock.advance(budget + time.Second)
				return ctx
			},
			wantShorter: budget + time.Second,
		},
		{
			name: "fetch running for part of the budget",
			run: func(t *testing.T, l *keyFetchLimiter, clock *fakeClock, _ *fakeTransport) context.Context {
				startFetch(t, l)
				clock.advance(500 * time.Millisecond)
				return deadlineCtx(t, clock.now().Add(budget))
			},
			wantShorter: 500 * time.Millisecond,
		},
		{
			name: "body closed",
			run: func(t *testing.T, l *keyFetchLimiter, clock *fakeClock, _ *fakeTransport) context.Context {
				resp, err := get(t, l, "http://a/keys")
				require.NoError(t, err)
				clock.advance(time.Second)
				require.NoError(t, resp.Body.Close())
				require.NoError(t, resp.Body.Close())
				return deadlineCtx(t, clock.now().Add(budget))
			},
			wantSame: true,
		},
		{
			name: "failed fetch",
			run: func(t *testing.T, l *keyFetchLimiter, clock *fakeClock, next *fakeTransport) context.Context {
				next.err = errors.New("boom")
				resp, err := get(t, l, "http://a/keys")
				if resp != nil {
					resp.Body.Close()
				}
				require.ErrorContains(t, err, "boom")
				clock.advance(time.Second)
				return deadlineCtx(t, clock.now().Add(budget))
			},
			wantSame: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l, next, clock := newTestLimiter(t, 0)
			ctx := tt.run(t, l, clock, next)
			want, hasWant := ctx.Deadline()

			got, cancel := l.waitContext(ctx)
			defer cancel()

			if tt.wantSame {
				require.Equal(t, ctx, got)
				return
			}
			deadline, ok := got.Deadline()
			require.True(t, ok)
			require.True(t, hasWant)
			require.True(t, want.Add(-tt.wantShorter).Equal(deadline), "deadline %v, want %v", deadline, want.Add(-tt.wantShorter))
			require.Equal(t, tt.wantShorter >= budget, got.Err() != nil)
		})
	}
}

// startFetch leaves a fetch in flight until the test ends.
func startFetch(t *testing.T, l *keyFetchLimiter) {
	t.Helper()
	resp, err := get(t, l, "http://a/keys")
	require.NoError(t, err)
	t.Cleanup(func() { resp.Body.Close() })
}

func deadlineCtx(t *testing.T, deadline time.Time) context.Context {
	t.Helper()
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	t.Cleanup(cancel)
	return ctx
}
