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
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

// The flush cycle and a FlushAndSwitch called from elsewhere, as by a shard
// halted for a backup, run on the same bucket at the same time. Run with -race.
func TestBucket_FlushCycleConcurrentWithFlushAndSwitch(t *testing.T) {
	ctx := context.Background()
	logger, _ := test.NewNullLogger()
	b, err := NewBucketCreator().NewBucket(ctx, t.TempDir(), "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
		WithStrategy(StrategyReplace), WithMemtableThreshold(1), WithMinWalThreshold(0))
	require.NoError(t, err)
	defer b.Shutdown(ctx)

	for i := range 200 {
		require.NoError(t, b.Put([]byte{byte(i)}, []byte{byte(i)}))
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			b.flushAndSwitchIfThresholdsMet(func() bool { return false })
		}()
		go func() {
			defer wg.Done()
			require.NoError(t, b.FlushAndSwitch())
		}()
		wg.Wait()
	}
}

// The flush cycle fsyncs a small commit log without flushLock, so a FlushAndSwitch
// called meanwhile does not make reads and writes of the bucket wait for the disk.
func TestBucket_FlushAndSwitchDuringPeriodicSync(t *testing.T) {
	ctx := context.Background()
	logger, _ := test.NewNullLogger()
	b, err := NewBucketCreator().NewBucket(ctx, t.TempDir(), "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
		WithStrategy(StrategyReplace))
	require.NoError(t, err)
	defer b.Shutdown(ctx)
	require.NoError(t, b.Put([]byte("key1"), []byte("value1")))

	flushed := make(chan error, 1)
	active := b.active.(*Memtable)
	active.commitlog = &commitLogWithSyncHooks{
		memtableCommitLogger: active.commitlog,
		onSync: func() error {
			go func() { flushed <- b.FlushAndSwitch() }()
			require.Eventually(t, func() bool {
				if !b.flushLock.TryRLock() {
					return false
				}
				defer b.flushLock.RUnlock()
				return b.flushing != nil
			}, 5*time.Second, time.Millisecond, "flushLock is held during the fsync")

			require.NoError(t, b.Put([]byte("key2"), []byte("value2")))
			value, err := b.Get([]byte("key1"))
			require.NoError(t, err)
			require.Equal(t, []byte("value1"), value)

			select {
			case err := <-flushed:
				t.Errorf("the flush closed the commit log during the fsync: %v", err)
			case <-time.After(300 * time.Millisecond):
			}
			return nil
		},
	}

	require.True(t, b.flushAndSwitchIfThresholdsMet(func() bool { return false }))
	require.NoError(t, <-flushed)
}
