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

package db

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

type funcHook func(*logrus.Entry)

func (funcHook) Levels() []logrus.Level { return logrus.AllLevels }

func (h funcHook) Fire(e *logrus.Entry) error { h(e); return nil }

func rootLogger(t *testing.T, l logrus.FieldLogger) *logrus.Logger {
	t.Helper()
	switch v := l.(type) {
	case *logrus.Logger:
		return v
	case *logrus.Entry:
		return v.Logger
	default:
		require.FailNow(t, "unexpected logger", "%T", l)
		return nil
	}
}

func TestStalePartialReindexSweepHoldsTheShardItCleans(t *testing.T) {
	tests := []struct {
		name     string
		unloaded bool
	}{
		{name: "loaded idle shard"},
		{name: "idle-unloaded shard with stale state", unloaded: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newUnloadFixture(t)
			id := f.put(t)
			if tt.unloaded {
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
				mkSidecarDir(t, f.lazy.pathLSM(), "property_warm__enable_filterable_ingest_1")
			}
			var once sync.Once
			var unloadedMidSweep, fired atomic.Bool
			rootLogger(t, f.index.logger).AddHook(funcHook(func(e *logrus.Entry) {
				if e.Message != "partial-reindex cleanup: sidecar buckets shut down" {
					return
				}
				once.Do(func() {
					fired.Store(true)
					unloadedMidSweep.Store(f.lazy.TryUnload(context.Background(), UnloadRequest{}))
				})
			}))

			require.NoError(t, f.index.cleanStalePartialReindexState(testCtx(), "warm", "filterable", nil, nil))
			require.True(t, fired.Load(), "the sweep reached the shard")
			require.False(t, unloadedMidSweep.Load(), "an idle unload tore down the shard the sweep was cleaning")
			loaded := f.lazy.currentShard()
			require.NotNil(t, loaded)
			require.False(t, loaded.shut.Load())
			require.Zero(t, loaded.inUseCounter.Load(), "the sweep releases its pin")
			require.True(t, f.exists(t, id))
		})
	}
}

func TestStalePartialReindexSweepSkipsAWrapperThatLeftTheMap(t *testing.T) {
	const sidecar = "property_warm__enable_filterable_ingest_1"
	f := newUnloadFixture(t)
	f.put(t)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	mkSidecarDir(t, f.lazy.pathLSM(), sidecar)
	var once sync.Once
	rootLogger(t, f.index.logger).AddHook(funcHook(func(e *logrus.Entry) {
		if !strings.HasPrefix(e.Message, "Completed loading shard") {
			return
		}
		once.Do(func() {
			f.index.shardCreateLocks.Lock(f.name)
			f.index.shards.LoadAndDelete(f.name)
			f.index.shardCreateLocks.Unlock(f.name)
		})
	}))
	t.Cleanup(func() { require.NoError(t, f.lazy.Shutdown(context.Background())) })

	require.NoError(t, f.index.cleanStalePartialReindexState(testCtx(), "warm", "filterable", nil, nil))
	require.True(t, dirExistsAt(t, f.lazy.pathLSM(), sidecar), "a wrapper that left the map is not swept")
	loaded := f.lazy.currentShard()
	require.NotNil(t, loaded)
	require.Zero(t, loaded.inUseCounter.Load())
}
