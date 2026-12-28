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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/loadlimiter"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

// compressedProbe runs onCompressed whenever a status read asks the index whether it is compressed.
type compressedProbe struct {
	VectorIndex
	onCompressed func()
}

func (p compressedProbe) Compressed() bool {
	p.onCompressed()
	return p.VectorIndex.Compressed()
}

// collectorOffShard returns the only shard of an index built without a shard unloader.
func collectorOffShard(t *testing.T, lazy bool) (*Index, string, ShardLike) {
	t.Helper()
	f := newAddPropertyLazyFixture(t, "StatusPin", singleShardState(),
		func(c *Config) { c.EnableLazyLoadShards = boolPtr(lazy) })
	require.Nil(t, f.index.Config.ShardUnloader)
	var name string
	var shard ShardLike
	require.NoError(t, f.index.shards.Range(func(n string, s ShardLike) error {
		name, shard = n, s
		return nil
	}))
	require.NotNil(t, shard)
	return f.index, name, shard
}

// loadedInner loads shard and returns the *Shard a status read works on.
func loadedInner(t *testing.T, shard ShardLike) *Shard {
	t.Helper()
	lazy, ok := shard.(*LazyLoadShard)
	if !ok {
		inner, ok := shard.(*Shard)
		require.True(t, ok)
		return inner
	}
	_, _, err := lazy.loadIfCold(testCtx())
	require.NoError(t, err)
	return lazy.currentShard()
}

// probeCompressed records the inner shard's pins each time a status read reaches its vector index.
func probeCompressed(t *testing.T, inner *Shard) *[]int64 {
	t.Helper()
	pins := &[]int64{}
	t.Cleanup(replaceLegacyVectorIndex(t, inner, func(v VectorIndex) VectorIndex {
		return compressedProbe{VectorIndex: v, onCompressed: func() {
			*pins = append(*pins, inner.inUseCounter.Load())
		}}
	}))
	return pins
}

// statusShardConfig is one way an index holds its shards.
type statusShardConfig struct {
	name            string
	lazy, collector bool
}

var statusShardConfigs = []statusShardConfig{
	{name: "bare shard"},
	{name: "lazy shard, collector off", lazy: true},
	{name: "lazy shard, collector on", lazy: true, collector: true},
}

// nodeStatusFixture returns the only shard of an index built as c says, cold when lazy.
func nodeStatusFixture(t *testing.T, c statusShardConfig) (*Index, string, ShardLike) {
	t.Helper()
	if c.collector {
		f := newUnloadFixture(t)
		return f.index, f.name, f.lazy
	}
	return collectorOffShard(t, c.lazy)
}

// putFlushed loads the shard and writes n objects it flushes to segments.
func putFlushed(t *testing.T, index *Index, name string, n int) {
	t.Helper()
	shard, release, err := index.GetShard(testCtx(), name)
	require.NoError(t, err)
	defer release()
	for range n {
		require.NoError(t, shard.PutObject(testCtx(), testObject(index.Config.ClassName.String())))
	}
	require.NoError(t, shard.Store().FlushMemtables(testCtx()))
}

// parkedLoad runs load on a goroutine until it waits for the only permit of lazy's load limiter, holding the load mutex.
func parkedLoad(t *testing.T, lazy *LazyLoadShard, load func() error) (release func()) {
	t.Helper()
	permit := loadlimiter.NewLoadLimiter(prometheus.NewRegistry(), "status_pin", 1)
	require.NoError(t, permit.Acquire(context.Background()))
	lazy.shardLoadLimiter = permit
	done := make(chan error, 1)
	enterrors.GoWrapper(func() { done <- load() }, lazy.shardOpts.index.logger)
	awaitGoroutines(1, "(*LoadLimiter).Acquire(", "db.parkedLoad.func")
	release = sync.OnceFunc(func() {
		permit.Release()
		assert.NoError(t, <-done)
	})
	t.Cleanup(release)
	return release
}

// readNodeStatusOf scans the index as a node status read does and returns its only shard.
func readNodeStatusOf(t *testing.T, index *Index) *models.NodeShardStatus {
	t.Helper()
	var statuses []*models.NodeShardStatus
	_, count, err := scanIndexShards(context.Background(), index, &statuses, "")
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	require.Len(t, statuses, 1)
	return statuses[0]
}

func TestShardNodeStatusNeverWaits(t *testing.T) {
	type holder func(t *testing.T, index *Index, name string, lazy *LazyLoadShard, inner *Shard) func()
	for _, tt := range []struct {
		name           string
		load, lazyOnly bool
		recovering     bool
		listedBefore   bool
		hold           holder
		wantLoaded     bool
		want           storagestate.Status
	}{
		{
			name: "create lock held on a loaded shard", load: true, wantLoaded: true, want: storagestate.StatusReady,
			hold: func(t *testing.T, index *Index, name string, _ *LazyLoadShard, _ *Shard) func() {
				index.shardCreateLocks.Lock(name)
				return func() { index.shardCreateLocks.Unlock(name) }
			},
		},
		{
			name: "create lock held on a never loaded shard", lazyOnly: true, want: storagestate.StatusLazyLoading,
			hold: func(t *testing.T, index *Index, name string, _ *LazyLoadShard, _ *Shard) func() {
				index.shardCreateLocks.Lock(name)
				return func() { index.shardCreateLocks.Unlock(name) }
			},
		},
		{
			name: "warm-up load in flight", lazyOnly: true, want: storagestate.StatusLazyLoading,
			hold: func(t *testing.T, index *Index, name string, lazy *LazyLoadShard, _ *Shard) func() {
				return parkedLoad(t, lazy, func() error {
					outcome, err := index.loadLocalShardIfActive(name)
					if err == nil && outcome != monitoring.WarmupLoaded {
						err = fmt.Errorf("warm-up outcome %q", outcome)
					}
					return err
				})
			},
		},
		{
			name: "recovering shard with a load in flight", lazyOnly: true, recovering: true, want: storagestate.StatusRecovering,
			hold: func(t *testing.T, _ *Index, _ string, lazy *LazyLoadShard, _ *Shard) func() {
				return parkedLoad(t, lazy, func() error {
					_, _, err := lazy.loadIfCold(context.Background())
					return err
				})
			},
		},
		{
			name: "shard turned recovering after the scan listed it", lazyOnly: true, recovering: true, listedBefore: true,
			want: storagestate.StatusRecovering,
			hold: func(t *testing.T, _ *Index, _ string, lazy *LazyLoadShard, _ *Shard) func() {
				return parkedLoad(t, lazy, func() error {
					_, _, err := lazy.loadIfCold(context.Background())
					return err
				})
			},
		},
		{
			name: "loaded recovering shard with its load mutex held", load: true, lazyOnly: true, recovering: true,
			wantLoaded: true, want: storagestate.StatusReady,
			hold: func(t *testing.T, _ *Index, _ string, lazy *LazyLoadShard, _ *Shard) func() {
				return lazy.blockLoading()
			},
		},
		{
			name: "shutdown lock held", load: true, wantLoaded: true, want: storagestate.StatusReady,
			hold: func(t *testing.T, _ *Index, _ string, _ *LazyLoadShard, inner *Shard) func() {
				inner.shutdownLock.Lock()
				return inner.shutdownLock.Unlock
			},
		},
	} {
		for _, c := range statusShardConfigs {
			if tt.lazyOnly && !c.lazy {
				continue
			}
			t.Run(tt.name+", "+c.name, func(t *testing.T) {
				index, name, shard := nodeStatusFixture(t, c)
				lazy, _ := shard.(*LazyLoadShard)
				var inner *Shard
				if tt.load {
					inner = loadedInner(t, shard)
				}
				if tt.recovering {
					index.shards.Store(name, &RecoveringShard{LazyLoadShard: lazy})
					t.Cleanup(func() { index.shards.Store(name, lazy) })
				}
				release := sync.OnceFunc(tt.hold(t, index, name, lazy, inner))
				t.Cleanup(release)

				var status *models.NodeShardStatus
				if tt.listedBefore {
					status, _ = index.shardNodeStatus(context.Background(), name, shard, 1, 1)
				} else {
					status = readNodeStatusOf(t, index)
				}

				require.Equal(t, tt.wantLoaded, status.Loaded)
				require.Equal(t, tt.want.String(), status.VectorIndexingStatus)
				if lazy != nil {
					require.Equal(t, tt.load, lazy.currentShard() != nil)
				}
				release()
				if inner != nil {
					require.Zero(t, inner.inUseCounter.Load())
				}
			})
		}
	}
}

func TestShardNodeStatusDoesNotPinTheShard(t *testing.T) {
	for _, c := range statusShardConfigs {
		t.Run(c.name, func(t *testing.T) {
			index, name, shard := nodeStatusFixture(t, c)
			putFlushed(t, index, name, 2)
			inner := loadedInner(t, shard)
			pins := probeCompressed(t, inner)

			status, total := index.shardNodeStatus(testCtx(), name, shard, 1, 1)

			require.True(t, status.Loaded)
			require.EqualValues(t, 2, status.ObjectCount)
			require.EqualValues(t, 2, total)
			require.Equal(t, storagestate.StatusReady.String(), status.VectorIndexingStatus)
			require.NotEmpty(t, *pins)
			for _, held := range *pins {
				require.Zero(t, held)
			}
		})
	}
}

func TestShardNodeStatusDiscardsAShardShutDuringTheRead(t *testing.T) {
	type closer func(t *testing.T, lazy *LazyLoadShard, inner *Shard) func()
	flag := func(f func(*Shard) *atomic.Bool) closer {
		return func(t *testing.T, _ *LazyLoadShard, inner *Shard) func() {
			t.Cleanup(func() { f(inner).Store(false) })
			return func() { f(inner).Store(true) }
		}
	}
	for _, tt := range []struct {
		name          string
		collectorOnly bool
		close         closer
		wantCount     int64
	}{
		{name: "shut", close: flag(func(s *Shard) *atomic.Bool { return &s.shut })},
		{name: "drop requested", close: flag(func(s *Shard) *atomic.Bool { return &s.dropRequested })},
		{
			name: "idle unloaded", collectorOnly: true, wantCount: 2,
			close: func(t *testing.T, lazy *LazyLoadShard, _ *Shard) func() {
				var once atomic.Bool
				return func() {
					if once.CompareAndSwap(false, true) {
						require.True(t, lazy.TryUnload(testCtx(), UnloadRequest{}))
					}
				}
			},
		},
	} {
		for _, c := range statusShardConfigs {
			if tt.collectorOnly && !c.collector {
				continue
			}
			t.Run(tt.name+", "+c.name, func(t *testing.T) {
				index, name, shard := nodeStatusFixture(t, c)
				putFlushed(t, index, name, 2)
				inner := loadedInner(t, shard)
				lazy, _ := shard.(*LazyLoadShard)
				onRead := tt.close(t, lazy, inner)
				t.Cleanup(replaceLegacyVectorIndex(t, inner, func(v VectorIndex) VectorIndex {
					return compressedProbe{VectorIndex: v, onCompressed: onRead}
				}))

				status, total := index.shardNodeStatus(testCtx(), name, shard, 1, 1)

				require.False(t, status.Loaded)
				require.Equal(t, tt.wantCount, status.ObjectCount)
				require.Equal(t, tt.wantCount, total)
				if tt.collectorOnly {
					require.False(t, lazy.isLoaded())
				}
			})
		}
	}
}

func TestShardNodeStatusDoesNotReadAShardGoneFromTheShardMap(t *testing.T) {
	for _, tt := range []struct {
		name string
		load bool
	}{
		{name: "loaded", load: true},
		{name: "cold"},
	} {
		for _, c := range statusShardConfigs {
			if !tt.load && !c.lazy {
				continue
			}
			t.Run(tt.name+", "+c.name, func(t *testing.T) {
				index, name, shard := nodeStatusFixture(t, c)
				pins := &[]int64{}
				var inner *Shard
				if tt.load {
					inner = loadedInner(t, shard)
					pins = probeCompressed(t, inner)
				}
				stale, ok := index.shards.LoadAndDelete(name)
				require.True(t, ok)
				require.Same(t, shard, stale)
				t.Cleanup(func() { index.shards.Store(name, stale) })

				status, _ := index.shardNodeStatus(testCtx(), name, shard, 1, 1)

				require.Empty(t, *pins, "a shard gone from the map is not read")
				require.False(t, status.Loaded)
				if lazy, ok := shard.(*LazyLoadShard); ok {
					require.Equal(t, tt.load, lazy.currentShard() != nil)
				}
				if inner != nil {
					require.Zero(t, inner.inUseCounter.Load())
				}
			})
		}
	}
}

func TestNodeStatusReportsAnUnloadedShardWithoutLoadingIt(t *testing.T) {
	for _, tt := range []struct {
		name       string
		recovering bool
		want       storagestate.Status
	}{
		{name: "never loaded lazy shard", want: storagestate.StatusLazyLoading},
		{name: "recovering shard", recovering: true, want: storagestate.StatusRecovering},
	} {
		t.Run(tt.name, func(t *testing.T) {
			index, name, shard := collectorOffShard(t, true)
			lazy, ok := shard.(*LazyLoadShard)
			require.True(t, ok)
			if tt.recovering {
				index.shards.Store(name, &RecoveringShard{LazyLoadShard: lazy})
				t.Cleanup(func() { index.shards.Store(name, lazy) })
			}

			var statuses []*models.NodeShardStatus
			_, shardCount, err := index.getShardsNodeStatus(testCtx(), &statuses, "")

			require.NoError(t, err)
			require.EqualValues(t, 1, shardCount)
			require.Len(t, statuses, 1)
			require.False(t, statuses[0].Loaded)
			require.Equal(t, tt.want.String(), statuses[0].VectorIndexingStatus)
			require.False(t, lazy.isLoaded())
		})
	}
}
