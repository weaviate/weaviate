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

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/dynamic"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/loadlimiter"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storagestate"
	dynamicent "github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

var _ = func(cfg dynamic.Config, uc dynamicent.UserConfig, store *lsmkv.Store) (compressedNoWaiter, error) {
	return dynamic.New(cfg, uc, store)
}

// compressedProbe runs onCompressed whenever a status read asks the index whether it is compressed.
type compressedProbe struct {
	VectorIndex
	onCompressed func()
}

func (p compressedProbe) Compressed() bool {
	p.onCompressed()
	return p.VectorIndex.Compressed()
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

// nodeStatusFixture returns the only shard of an index built as c says, cold when lazy, with a dynamic vector index, compressed at load, if asked.
func nodeStatusFixture(t *testing.T, c statusShardConfig, dynamicIndex, compressed bool) (*Index, string, ShardLike) {
	t.Helper()
	opts := []func(*Config){func(cfg *Config) {
		cfg.EnableLazyLoadShards = boolPtr(c.lazy)
		cfg.AsyncIndexingEnabled = dynamicIndex
	}}
	if c.collector {
		opts = append(opts, withShardUnloader(newFakeShardUnloader()))
	}
	f := newClassLazyFixture(t, func() *models.Class {
		class := newClassWithWarmProp("StatusPin")
		if dynamicIndex {
			uc := dynamicent.NewDefaultUserConfig()
			uc.FlatUC.BQ.Enabled = compressed
			class.VectorIndexType, class.VectorIndexConfig = "dynamic", uc
		}
		return class
	}, singleShardState(), opts...)
	require.Equal(t, c.collector, f.index.Config.ShardUnloader != nil)
	var name string
	var shard ShardLike
	require.NoError(t, f.index.shards.Range(func(n string, s ShardLike) error {
		name, shard = n, s
		return nil
	}))
	return f.index, name, shard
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

func TestShardNodeStatusNeverWaits(t *testing.T) {
	type holder func(t *testing.T, index *Index, name string, lazy *LazyLoadShard) func()
	parkedColdLoad := func(t *testing.T, _ *Index, _ string, lazy *LazyLoadShard) func() {
		return parkedLoad(t, lazy, func() error {
			_, _, err := lazy.loadIfCold(context.Background())
			return err
		})
	}
	for _, tt := range []struct {
		name                                                          string
		load, lazyOnly, recovering, listedBefore, dynamic, compressed bool
		hold                                                          holder
		wantLoaded, wantCompressed                                    bool
		wantCount                                                     int64
		want                                                          storagestate.Status
	}{
		{
			name: "create lock held on a loaded shard", load: true, wantLoaded: true, want: storagestate.StatusReady,
			hold: func(t *testing.T, index *Index, name string, _ *LazyLoadShard) func() {
				index.shardCreateLocks.Lock(name)
				return func() { index.shardCreateLocks.Unlock(name) }
			},
		},
		{
			name: "compressed dynamic index with its lock free on a loaded shard", load: true, dynamic: true, compressed: true,
			wantLoaded: true, wantCompressed: true, want: storagestate.StatusReady,
			hold: func(*testing.T, *Index, string, *LazyLoadShard) func() { return func() {} },
		},
		{
			name: "compressed dynamic index write lock held on a loaded shard", load: true, dynamic: true, compressed: true,
			wantLoaded: true, wantCount: 2, want: storagestate.StatusReady,
			hold: func(t *testing.T, index *Index, name string, _ *LazyLoadShard) func() {
				putFlushed(t, index, name, 2)
				var locker sync.Locker
				require.NoError(t, loadedInner(t, index.shards.Load(name)).ForEachVectorIndex(func(_ string, v VectorIndex) error {
					require.True(t, common.IsDynamic(v.Type()))
					locker = v.(sync.Locker)
					return nil
				}))
				locker.Lock()
				return locker.Unlock
			},
		},
		{
			name: "warm-up load in flight", lazyOnly: true, want: storagestate.StatusLazyLoading,
			hold: func(t *testing.T, index *Index, name string, lazy *LazyLoadShard) func() {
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
			hold: parkedColdLoad,
		},
		{
			name: "shard turned recovering after the scan listed it", lazyOnly: true, recovering: true, listedBefore: true,
			want: storagestate.StatusRecovering,
			hold: parkedColdLoad,
		},
		{
			name: "recovering shard promoted after the scan listed it", lazyOnly: true, recovering: true,
			want: storagestate.StatusLazyLoading,
			hold: func(t *testing.T, index *Index, name string, _ *LazyLoadShard) func() {
				prev := index.schemaReader
				index.schemaReader = &retryingSchemaReader{
					class: &models.Class{Class: index.Config.ClassName.String()}, state: singleShardState(),
					onRead: func() {
						if rec, ok := index.shards.Load(name).(*RecoveringShard); ok {
							index.shards.Store(name, rec.unblock())
						}
					},
				}
				return func() { index.schemaReader = prev }
			},
		},
		{
			name: "loaded recovering shard with its load mutex held", load: true, lazyOnly: true, recovering: true,
			wantLoaded: true, want: storagestate.StatusReady,
			hold: func(t *testing.T, _ *Index, _ string, lazy *LazyLoadShard) func() {
				return lazy.blockLoading()
			},
		},
	} {
		for _, c := range statusShardConfigs {
			if tt.lazyOnly && !c.lazy {
				continue
			}
			t.Run(tt.name+", "+c.name, func(t *testing.T) {
				index, name, shard := nodeStatusFixture(t, c, tt.dynamic, tt.compressed)
				lazy, _ := shard.(*LazyLoadShard)
				if tt.load {
					loadedInner(t, shard)
				}
				if tt.recovering {
					index.shards.Store(name, &RecoveringShard{LazyLoadShard: lazy})
					t.Cleanup(func() { index.shards.Store(name, lazy) })
				}
				t.Cleanup(tt.hold(t, index, name, lazy))

				var status *models.NodeShardStatus
				if tt.listedBefore {
					status, _ = index.shardNodeStatus(context.Background(), name, shard, 1, 1)
				} else {
					var statuses []*models.NodeShardStatus
					_, _, err := scanIndexShards(context.Background(), index, &statuses, "")
					require.NoError(t, err)
					require.Len(t, statuses, 1)
					status = statuses[0]
				}

				require.Equal(t, tt.wantLoaded, status.Loaded)
				require.Equal(t, tt.wantCount, status.ObjectCount)
				require.Equal(t, tt.wantCompressed, status.Compressed)
				require.Equal(t, tt.want.String(), status.VectorIndexingStatus)
				if lazy != nil {
					require.Equal(t, tt.load, lazy.currentShard() != nil)
				}
			})
		}
	}
}

func TestShardNodeStatusReadsTheLiveShardUnpinned(t *testing.T) {
	type duringRead func(t *testing.T, index *Index, name string, lazy *LazyLoadShard, inner *Shard) func()
	shut := func(s *Shard) *atomic.Bool { return &s.shut }
	dropRequested := func(s *Shard) *atomic.Bool { return &s.dropRequested }
	flag := func(before bool, f func(*Shard) *atomic.Bool) duringRead {
		return func(t *testing.T, _ *Index, _ string, _ *LazyLoadShard, inner *Shard) func() {
			t.Cleanup(func() { f(inner).Store(false) })
			if before {
				f(inner).Store(true)
				return func() { t.Error("read a shut or drop-requested shard") }
			}
			return func() { f(inner).Store(true) }
		}
	}
	once := func(f func()) func() {
		var done atomic.Bool
		return func() {
			if done.CompareAndSwap(false, true) {
				f()
			}
		}
	}
	shutWhileDeciding := func(publish func(lazy *LazyLoadShard)) duringRead {
		return func(t *testing.T, _ *Index, _ string, lazy *LazyLoadShard, inner *Shard) func() {
			count := lazy.coldCount.Load()
			t.Cleanup(func() {
				inner.shut.Store(false)
				lazy.unloadPhase.Store(unloadPhaseNone)
				lazy.idleUnloaded.Store(false)
				lazy.coldCount.Store(count)
			})
			return once(func() {
				lazy.unloadPhase.Store(unloadPhaseDeciding)
				inner.shut.Store(true)
				if publish == nil {
					return
				}
				enterrors.GoWrapper(func() {
					awaitGoroutines(1, "runtime.Gosched(", "(*Index).shardNodeStatus(",
						"db.TestShardNodeStatusReadsTheLiveShardUnpinned.func")
					publish(lazy)
				}, inner.index.logger)
			})
		}
	}
	idleUnloadedAndGone := func(t *testing.T, index *Index, name string, lazy *LazyLoadShard) {
		require.True(t, lazy.TryUnload(testCtx(), UnloadRequest{}))
		stale, ok := index.shards.LoadAndDelete(name)
		require.True(t, ok)
		t.Cleanup(func() { index.shards.Store(name, stale) })
	}
	for _, tt := range []struct {
		name                        string
		collectorOnly, cancel, gone bool
		during                      duringRead
		after                       func(t *testing.T, index *Index, name string, lazy *LazyLoadShard)
		wantLoaded                  bool
		wantCount                   int64
	}{
		{
			name: "open", wantLoaded: true, wantCount: 2,
			during: func(*testing.T, *Index, string, *LazyLoadShard, *Shard) func() { return func() {} },
		},
		{name: "shut", during: flag(false, shut)},
		{name: "drop requested", during: flag(false, dropRequested)},
		{name: "shut before the read", during: flag(true, shut)},
		{name: "drop requested before the read", during: flag(true, dropRequested)},
		{
			name: "idle unloaded", collectorOnly: true, wantCount: 2,
			during: func(t *testing.T, _ *Index, _ string, lazy *LazyLoadShard, _ *Shard) func() {
				return once(func() { require.True(t, lazy.TryUnload(testCtx(), UnloadRequest{})) })
			},
		},
		{
			name: "idle unloaded, then gone from the map", collectorOnly: true, gone: true,
			during: func(t *testing.T, index *Index, name string, lazy *LazyLoadShard, _ *Shard) func() {
				return once(func() { idleUnloadedAndGone(t, index, name, lazy) })
			},
		},
		{
			name: "idle unloaded and gone from the map before the read", collectorOnly: true, gone: true,
			during: func(t *testing.T, index *Index, name string, lazy *LazyLoadShard, _ *Shard) func() {
				idleUnloadedAndGone(t, index, name, lazy)
				return func() { t.Error("read a shard gone from the map") }
			},
		},
		{
			name: "shut by an unload that then publishes it idle unloaded", collectorOnly: true, wantCount: 2,
			during: shutWhileDeciding(func(lazy *LazyLoadShard) {
				lazy.coldCount.Store(2)
				lazy.idleUnloaded.Store(true)
				lazy.unloadPhase.Store(unloadPhaseTearing)
			}),
		},
		{
			name: "shut by an unload that then ends without publishing it", collectorOnly: true,
			during: shutWhileDeciding(func(lazy *LazyLoadShard) { lazy.unloadPhase.Store(unloadPhaseNone) }),
		},
		{name: "shut by an unload that never ends, read cancelled", collectorOnly: true, cancel: true, during: shutWhileDeciding(nil)},
		{
			name: "gone from the map with its status lock held", gone: true,
			during: func(t *testing.T, index *Index, name string, _ *LazyLoadShard, inner *Shard) func() {
				stale, ok := index.shards.LoadAndDelete(name)
				require.True(t, ok)
				t.Cleanup(func() { index.shards.Store(name, stale) })
				inner.statusLock.Lock()
				t.Cleanup(inner.statusLock.Unlock)
				return func() { t.Error("read a shard gone from the map") }
			},
		},
		{
			name: "deactivated", gone: true,
			during: func(t *testing.T, index *Index, name string, _ *LazyLoadShard, _ *Shard) func() {
				return once(func() {
					_, err := index.UnloadLocalShard(testCtx(), name)
					require.NoError(t, err)
				})
			},
			after: func(t *testing.T, index *Index, name string, lazy *LazyLoadShard) {
				if lazy != nil {
					require.Nil(t, lazy.currentShard())
				}
				shard, release, err := index.getOrInitShard(testCtx(), name)
				require.NoError(t, err)
				defer release()
				count, err := shard.ObjectCount(testCtx())
				require.NoError(t, err)
				require.Equal(t, 2, count)
			},
		},
		{
			name: "deactivated and re-created", wantLoaded: true, wantCount: 2,
			during: func(t *testing.T, index *Index, name string, _ *LazyLoadShard, _ *Shard) func() {
				return once(func() {
					_, err := index.UnloadLocalShard(testCtx(), name)
					require.NoError(t, err)
					_, release, err := index.getOrInitShard(testCtx(), name)
					require.NoError(t, err)
					release()
				})
			},
		},
	} {
		for _, c := range statusShardConfigs {
			if tt.collectorOnly && !c.collector {
				continue
			}
			t.Run(tt.name+", "+c.name, func(t *testing.T) {
				index, name, shard := nodeStatusFixture(t, c, false, false)
				putFlushed(t, index, name, 2)
				inner := loadedInner(t, shard)
				lazy, _ := shard.(*LazyLoadShard)
				ctx, cancel := context.WithCancel(testCtx())
				defer cancel()
				onRead := tt.during(t, index, name, lazy, inner)
				t.Cleanup(replaceLegacyVectorIndex(t, inner, func(v VectorIndex) VectorIndex {
					return compressedProbe{VectorIndex: v, onCompressed: func() {
						require.Zero(t, inner.inUseCounter.Load())
						onRead()
						if tt.cancel {
							cancel()
						}
					}}
				}))

				status, _ := index.shardNodeStatus(ctx, name, shard, 1, 1)

				want := storagestate.StatusReady
				if tt.gone {
					want = storagestate.StatusShutdown
				}
				require.Equal(t, tt.wantLoaded, status.Loaded)
				require.Equal(t, tt.wantCount, status.ObjectCount)
				require.False(t, status.Compressed)
				require.Equal(t, want.String(), status.VectorIndexingStatus)
				if tt.after != nil {
					tt.after(t, index, name, lazy)
				}
			})
		}
	}
}
