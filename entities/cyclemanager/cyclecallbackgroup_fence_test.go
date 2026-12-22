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
	"errors"
	"sync/atomic"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

// awaitedCtx reads as cancelled once an op waits on it, so the op times out on a running callback only; onAwait runs first.
type awaitedCtx struct {
	context.Context
	awaited atomic.Bool
	onAwait func()
}

func newAwaitedCtx(onAwait func()) *awaitedCtx {
	return &awaitedCtx{Context: context.Background(), onAwait: onAwait}
}

func (c *awaitedCtx) Done() <-chan struct{} {
	if !c.awaited.Swap(true) && c.onAwait != nil {
		c.onAwait()
	}
	done := make(chan struct{})
	close(done)
	return done
}

func (c *awaitedCtx) Err() error {
	if c.awaited.Load() {
		return context.Canceled
	}
	return nil
}

func expiredCtx() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func noAbort() bool { return false }

func TestCycleCallback_FailedOpOnARunningCallbackRollsBackOrFences(t *testing.T) {
	unregister := func(c CycleCallbackCtrl) error { return c.Unregister(newAwaitedCtx(nil)) }
	deactivate := func(c CycleCallbackCtrl) error { return c.Deactivate(newAwaitedCtx(nil)) }
	unregisterExpired := func(c CycleCallbackCtrl) error { return c.Unregister(expiredCtx()) }
	fenceable := []RegisterOption{FenceOnFailedUnregister()}
	tests := []struct {
		name       string
		options    []RegisterOption
		op         func(CycleCallbackCtrl) error
		wantFenced bool
	}{
		{name: "unregister rolls back", op: unregister},
		{name: "deactivate rolls back", op: deactivate},
		{name: "deactivate of a fenceable callback rolls back", options: fenceable, op: deactivate},
		{name: "unregister of a fenceable callback fences it", options: fenceable, op: unregister, wantFenced: true},
		{name: "unregister with an expired context leaves it registered", op: unregisterExpired},
		{name: "unregister of a fenceable callback with an expired context fences it", options: fenceable, op: unregisterExpired, wantFenced: true},
		{name: "a deactivate waiting when the fence lands keeps it when it times out", options: fenceable, wantFenced: true, op: func(c CycleCallbackCtrl) error {
			var fenceErr error
			err := c.Deactivate(newAwaitedCtx(func() { fenceErr = unregister(c) }))
			return errors.Join(err, fenceErr)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			outer := NewCallbackGroup("outer", logger, 1).(*cycleCallbackGroup)
			inner := NewCallbackGroup("inner", logger, 1)
			ctrl := outer.Register("inner", inner.CycleCallback, tt.options...)
			started, release, tickDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var runs atomic.Int32
			var abortSeen atomic.Bool
			inner.Register("slow", func(shouldAbort ShouldAbortCallback) bool {
				if runs.Add(1) == 1 {
					close(started)
					<-release
					abortSeen.Store(shouldAbort())
				}
				return true
			})
			go func() {
				outer.CycleCallback(noAbort)
				close(tickDone)
			}()
			<-started

			require.ErrorIs(t, tt.op(ctrl), context.Canceled)
			require.Equal(t, !tt.wantFenced, ctrl.IsActive())
			if tt.wantFenced {
				require.ErrorIs(t, ctrl.Activate(), ErrorCallbackNotFound)
			}
			close(release)
			<-tickDone
			require.Equal(t, tt.wantFenced, abortSeen.Load())

			outer.CycleCallback(noAbort)
			if !tt.wantFenced {
				require.Equal(t, int32(2), runs.Load())
				return
			}
			require.Empty(t, outer.metas)
			require.NoError(t, ctrl.Unregister(context.Background()))
		})
	}
}

func TestCycleCallback_UnregisterWithAnExpiredContextRemovesAnIdleFenceableCallback(t *testing.T) {
	logger, _ := test.NewNullLogger()
	g := NewCallbackGroup("outer", logger, 1).(*cycleCallbackGroup)
	ctrl := g.Register("c", func(ShouldAbortCallback) bool { return true }, FenceOnFailedUnregister())

	require.NoError(t, ctrl.Unregister(expiredCtx()))
	require.Empty(t, g.metas)
}
