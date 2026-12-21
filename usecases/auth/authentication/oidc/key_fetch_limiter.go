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
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// keyFetchLimiter refuses to start a fetch of a URL that was fetched less than
// minInterval ago, and tracks the oldest running fetch so that callers waiting
// on it can share one wait budget.
type keyFetchLimiter struct {
	next        http.RoundTripper
	minInterval time.Duration
	now         func() time.Time

	mu        sync.Mutex
	lastStart map[string]time.Time
	inFlight  int

	// inFlightSince is the unix nanos of the start of the oldest running
	// fetch, 0 when none. Written under mu, read without it.
	inFlightSince atomic.Int64
}

func newKeyFetchLimiter(next http.RoundTripper, minInterval time.Duration) *keyFetchLimiter {
	return &keyFetchLimiter{
		next:        next,
		minInterval: minInterval,
		now:         time.Now,
		lastStart:   map[string]time.Time{},
	}
}

func (l *keyFetchLimiter) RoundTrip(req *http.Request) (*http.Response, error) {
	url := req.URL.String()

	l.mu.Lock()
	now := l.now()
	if last, ok := l.lastStart[url]; ok && l.minInterval > 0 && now.Sub(last) < l.minInterval {
		l.mu.Unlock()
		return nil, fmt.Errorf("refusing to refetch: last fetched less than %s ago", l.minInterval)
	}
	l.lastStart[url] = now
	if l.inFlight == 0 {
		l.inFlightSince.Store(now.UnixNano())
	}
	l.inFlight++
	l.mu.Unlock()

	resp, err := l.next.RoundTrip(req)
	if err != nil {
		l.done()
		return nil, err
	}
	resp.Body = &fetchBody{ReadCloser: resp.Body, done: sync.OnceFunc(l.done)}
	return resp, nil
}

func (l *keyFetchLimiter) done() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.inFlight--
	if l.inFlight == 0 {
		l.inFlightSince.Store(0)
	}
}

// waitContext shortens ctx's deadline by the age of the oldest running fetch,
// so a caller's wait budget counts from when the fetch started.
func (l *keyFetchLimiter) waitContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	since := l.inFlightSince.Load()
	if !ok || since == 0 {
		return ctx, func() {}
	}
	age := l.now().Sub(time.Unix(0, since))
	return context.WithDeadline(ctx, deadline.Add(-age))
}

type fetchBody struct {
	io.ReadCloser
	done func()
}

func (b *fetchBody) Close() error {
	err := b.ReadCloser.Close()
	b.done()
	return err
}
