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

//go:build integrationTest

package db

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/storagestate"
)

func TestLazyLoadShard_StatusReadsNeverErrOnAnIdleUnload(t *testing.T) {
	prev := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	f := newUnloadFixture(t)
	f.put(t)
	ctx := context.Background()
	ready := func(op, status string, err error) error {
		if err == nil && status != storagestate.StatusReady.String() {
			return fmt.Errorf("%s: status %q", op, status)
		}
		return err
	}
	reads := []func() error{
		func() error {
			s, err := f.index.IncomingGetShardStatus(ctx, f.name)
			return ready("remote status", s, err)
		},
		func() error { _, err := f.index.IncomingGetShardQueueSize(ctx, f.name); return err },
		func() error { s, err := f.index.localShardStatus(ctx, f.name); return ready("local status", s, err) },
	}
	var failure atomic.Pointer[error]
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if f.lazy.unloadPhase.Load() != unloadPhaseTearing {
					time.Sleep(20 * time.Microsecond)
					continue
				}
				if err := reads[i%len(reads)](); err != nil {
					failure.CompareAndSwap(nil, &err)
				}
			}
		}, f.index.logger)
	}
	cycles := 0
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline) && failure.Load() == nil; {
		if f.lazy.TryUnload(ctx, UnloadRequest{}) {
			cycles++
		}
		_, release, err := f.index.getOrInitShard(ctx, f.name)
		release()
		require.NoError(t, err)
	}
	close(stop)
	wg.Wait()
	require.Positive(t, cycles)
	if err := failure.Load(); err != nil {
		require.NoError(t, *err, "a status read failed on an idle unload")
	}
}
