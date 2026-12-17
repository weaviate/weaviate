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

package cyclemanager

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

// expiresOnceAwaitedCtx reads as expired once an op waits on it, so the op times out on a running callback only.
type expiresOnceAwaitedCtx struct {
	context.Context
	awaited atomic.Bool
	done    chan struct{}
}

func newExpiresOnceAwaitedCtx() *expiresOnceAwaitedCtx {
	done := make(chan struct{})
	close(done)
	return &expiresOnceAwaitedCtx{Context: context.Background(), done: done}
}

func (c *expiresOnceAwaitedCtx) Done() <-chan struct{} {
	c.awaited.Store(true)
	return c.done
}

func (c *expiresOnceAwaitedCtx) Err() error {
	if c.awaited.Load() {
		return context.Canceled
	}
	return nil
}

func noAbort() bool { return false }

// fencedNesting is a shard-like layout: inner holds the callbacks, outer runs inner through ctrl.
type fencedNesting struct {
	outer, inner CycleCallbackGroup
	ctrl         CycleCallbackCtrl
	started      chan struct{}
	release      chan struct{}
	tickDone     chan struct{}
	runs         atomic.Int32
	abortSeen    atomic.Bool
}

func newFencedNesting(t *testing.T, options ...RegisterOption) *fencedNesting {
	t.Helper()
	logger, _ := test.NewNullLogger()
	n := &fencedNesting{
		outer:    NewCallbackGroup("outer", logger, 1),
		inner:    NewCallbackGroup("inner", logger, 1),
		started:  make(chan struct{}),
		release:  make(chan struct{}),
		tickDone: make(chan struct{}),
	}
	n.ctrl = n.outer.Register("inner", n.inner.CycleCallback, options...)
	n.inner.Register("slow", func(shouldAbort ShouldAbortCallback) bool {
		if n.runs.Add(1) == 1 {
			close(n.started)
			<-n.release
			n.abortSeen.Store(shouldAbort())
		}
		return true
	})
	go func() {
		n.outer.CycleCallback(noAbort)
		close(n.tickDone)
	}()
	<-n.started
	return n
}

func (n *fencedNesting) finishRun() {
	close(n.release)
	<-n.tickDone
}

func (n *fencedNesting) outerMetas() int {
	g := n.outer.(*cycleCallbackGroup)
	g.Lock()
	defer g.Unlock()
	return len(g.metas)
}

func TestCycleCallback_FailedOpOnARunningCallback(t *testing.T) {
	unregister := func(c CycleCallbackCtrl, ctx context.Context) error { return c.Unregister(ctx) }
	deactivate := func(c CycleCallbackCtrl, ctx context.Context) error { return c.Deactivate(ctx) }
	tests := []struct {
		name       string
		options    []RegisterOption
		op         func(CycleCallbackCtrl, context.Context) error
		ctx        func() context.Context
		wantFenced bool
	}{
		{name: "unregister rolls back", op: unregister},
		{name: "deactivate rolls back", op: deactivate},
		{name: "deactivate of a fenceable callback rolls back", options: []RegisterOption{FenceOnFailedUnregister()}, op: deactivate},
		{name: "unregister of a fenceable callback fences it", options: []RegisterOption{FenceOnFailedUnregister()}, op: unregister, wantFenced: true},
		{name: "unregister with an expired context leaves it registered", op: unregister, ctx: expiredCtx},
		{name: "unregister of a fenceable callback with an expired context fences it", options: []RegisterOption{FenceOnFailedUnregister()}, op: unregister, ctx: expiredCtx, wantFenced: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newFencedNesting(t, tt.options...)
			ctx := context.Context(newExpiresOnceAwaitedCtx())
			if tt.ctx != nil {
				ctx = tt.ctx()
			}

			require.ErrorIs(t, tt.op(n.ctrl, ctx), context.Canceled)
			require.Equal(t, !tt.wantFenced, n.ctrl.IsActive())
			n.finishRun()
			require.Equal(t, tt.wantFenced, n.abortSeen.Load())

			n.outer.CycleCallback(noAbort)
			if !tt.wantFenced {
				require.Equal(t, int32(2), n.runs.Load())
				require.Equal(t, 1, n.outerMetas())
				return
			}
			require.Equal(t, int32(1), n.runs.Load())
			require.Zero(t, n.outerMetas())
			require.ErrorIs(t, n.ctrl.Activate(), ErrorCallbackNotFound)
			require.NoError(t, n.ctrl.Unregister(context.Background()))
		})
	}
}

func TestCycleCallback_FencedCallbackStaysFenced(t *testing.T) {
	tests := []struct {
		name  string
		after func(t *testing.T, n *fencedNesting)
	}{
		{name: "a retried unregister waits for the run and succeeds", after: func(t *testing.T, n *fencedNesting) {
			errCh := make(chan error, 1)
			go func() { errCh <- n.ctrl.Unregister(context.Background()) }()
			n.finishRun()
			require.NoError(t, <-errCh)
		}},
		{name: "a retried unregister that times out again keeps the fence", after: func(t *testing.T, n *fencedNesting) {
			require.ErrorIs(t, n.ctrl.Unregister(newExpiresOnceAwaitedCtx()), context.Canceled)
			n.finishRun()
		}},
		{name: "a deactivate that times out keeps the fence", after: func(t *testing.T, n *fencedNesting) {
			require.ErrorIs(t, n.ctrl.Deactivate(newExpiresOnceAwaitedCtx()), context.Canceled)
			n.finishRun()
		}},
		{name: "activate is refused", after: func(t *testing.T, n *fencedNesting) {
			require.ErrorIs(t, n.ctrl.Activate(), ErrorCallbackNotFound)
			n.finishRun()
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newFencedNesting(t, FenceOnFailedUnregister())
			require.ErrorIs(t, n.ctrl.Unregister(newExpiresOnceAwaitedCtx()), context.Canceled)

			tt.after(t, n)

			require.True(t, n.abortSeen.Load())
			n.outer.CycleCallback(noAbort)
			require.Equal(t, int32(1), n.runs.Load())
			require.Zero(t, n.outerMetas())
		})
	}
}

// A deactivate parked before the fence must not clear the fence's abort mark when it times out.
func TestCycleCallback_FenceSurvivesAnEarlierDeactivateTimingOut(t *testing.T) {
	n := newFencedNesting(t, FenceOnFailedUnregister())
	g := n.outer.(*cycleCallbackGroup)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- n.ctrl.Deactivate(ctx) }()
	require.Eventually(t, func() bool {
		g.Lock()
		defer g.Unlock()
		return g.metas[0].done != nil
	}, 5*time.Second, time.Millisecond)

	require.ErrorIs(t, n.ctrl.Unregister(newExpiresOnceAwaitedCtx()), context.Canceled)
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
	n.finishRun()

	require.True(t, n.abortSeen.Load())
	n.outer.CycleCallback(noAbort)
	require.Equal(t, int32(1), n.runs.Load())
	require.Zero(t, n.outerMetas())
}

func TestCycleCallback_FenceOfAFinishedRunRemovesIt(t *testing.T) {
	logger, _ := test.NewNullLogger()
	g := NewCallbackGroup("id", logger, 1).(*cycleCallbackGroup)
	ctrl := g.Register("c", func(ShouldAbortCallback) bool { return true }, FenceOnFailedUnregister())

	require.True(t, g.fence(0))
	require.False(t, ctrl.IsActive())
	require.False(t, g.CycleCallback(noAbort))
	require.Empty(t, g.metas)
}

func expiredCtx() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestCycleCallback_UnregisterOfAnIdleCallbackWithAnExpiredContext(t *testing.T) {
	tests := []struct {
		name      string
		options   []RegisterOption
		wantErr   error
		wantRuns  int32
		wantMetas int
	}{
		{name: "keeps it registered", wantErr: context.Canceled, wantRuns: 1, wantMetas: 1},
		{name: "removes a fenceable callback", options: []RegisterOption{FenceOnFailedUnregister()}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			outer := NewCallbackGroup("outer", logger, 1).(*cycleCallbackGroup)
			var runs atomic.Int32
			ctrl := outer.Register("c", func(ShouldAbortCallback) bool { runs.Add(1); return true }, tt.options...)

			err := ctrl.Unregister(expiredCtx())
			outer.CycleCallback(noAbort)

			require.ErrorIs(t, err, tt.wantErr)
			require.Equal(t, tt.wantRuns, runs.Load())
			require.Len(t, outer.metas, tt.wantMetas)
		})
	}
}
