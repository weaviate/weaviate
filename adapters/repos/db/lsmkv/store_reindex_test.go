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

package lsmkv

import (
	"context"
	"sync"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

// newTestStoreWithObjectsBucket spins up a noop-cycled store with a real
// objects bucket.
func newTestStoreWithObjectsBucket(t *testing.T) (*Store, *Bucket) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	logger, _ := test.NewNullLogger()

	store, err := New(dir, dir, logger, nil, nil,
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Shutdown(ctx) })

	require.NoError(t, store.CreateOrLoadBucket(ctx, helpers.ObjectsBucketLSM,
		WithStrategy(StrategyReplace)))
	b := store.bucketsByName[helpers.ObjectsBucketLSM]
	require.NotNil(t, b)
	return store, b
}

// TestDoStartStopPauseTimer_RefCount pins ref-counted timer behavior:
// overlapping pause sources (backup + reindex) must not overwrite a live
// timer (weaviate/weaviate#11486 Copilot review).
func TestDoStartStopPauseTimer_RefCount(t *testing.T) {
	_, b := newTestStoreWithObjectsBucket(t)

	b.doStartPauseTimer()
	outer := b.pauseTimer
	require.NotNil(t, outer, "outer Start must allocate a timer")

	b.doStartPauseTimer()
	require.Same(t, outer, b.pauseTimer, "inner Start must not overwrite the outer timer")

	b.doStopPauseTimer()
	require.NotNil(t, b.pauseTimer, "inner Stop must not clear timer while outer holds")

	b.doStopPauseTimer()
	require.Nil(t, b.pauseTimer, "outer Stop must clear the timer")

	// Extra Stop must be a no-op (ref-count guard).
	b.doStopPauseTimer()
	require.Nil(t, b.pauseTimer)
}

// TestDoStartStopPauseTimer_RaceFree pins the race surfaced on
// weaviate/weaviate#11486: b.pauseTimer is touched by both the backup path
// (Store.Pause/ResumeCompaction) and the bucket's own pause path
// (Bucket.pauseCompaction, used by snapshots and the rangeable rebuild), both
// via doStartPauseTimer / doStopPauseTimer. Without a shared mutex these race
// on b.pauseTimer (assignment vs ObserveDuration); -race fails the test under the bug.
func TestDoStartStopPauseTimer_RaceFree(t *testing.T) {
	_, b := newTestStoreWithObjectsBucket(t)

	const (
		goroutines = 50
		iters      = 200
	)

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				b.doStartPauseTimer()
				b.doStopPauseTimer()
			}
		}()
	}
	wg.Wait()
}
