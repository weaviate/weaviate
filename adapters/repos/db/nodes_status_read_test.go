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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/loadlimiter"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storagestate"
	dynamicent "github.com/weaviate/weaviate/entities/vectorindex/dynamic"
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

// loadedInner loads shard and returns the *Shard a status read works on.
func loadedInner(t *testing.T, shard ShardLike) *Shard {
	t.Helper()
	lazy, ok := shard.(*LazyLoadShard)
	if !ok {
		return shard.(*Shard)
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

// nodeStatusFixture returns the only shard of an index built as c says, cold when lazy, with a dynamic vector index compressed at load if asked.
func nodeStatusFixture(t *testing.T, c statusShardConfig, compressed bool) (*Index, string, ShardLike) {
	t.Helper()
	opts := []func(*Config){func(cfg *Config) {
		cfg.EnableLazyLoadShards = boolPtr(c.lazy)
		cfg.AsyncIndexingEnabled = compressed
	}}
	if c.collector {
		opts = append(opts, withShardUnloader(newFakeShardUnloader()))
	}
	state := singleShardState()
	repo, migrator, schemaGetter := newLazyLoadRepo(t, state, opts...)
	t.Cleanup(func() { require.NoError(t, repo.Shutdown(context.Background())) })
	class := newClassWithWarmProp("StatusPin")
	if compressed {
		uc := dynamicent.NewDefaultUserConfig()
		uc.FlatUC.BQ.Enabled = true
		class.VectorIndexType, class.VectorIndexConfig = "dynamic", uc
	}
	require.NoError(t, migrator.AddClass(testCtx(), class))
	schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}}
	index := repo.GetIndex(testCtx(), schema.ClassName(class.Class))
	name := state.AllPhysicalShards()[0]
	return index, name, index.shards.Load(name)
}

func TestShardNodeStatusNeverWaits(t *testing.T) {
	parkLoad := func(t *testing.T, _ *Index, _ string, lazy *LazyLoadShard) func() {
		permit := loadlimiter.NewLoadLimiter(prometheus.NewRegistry(), "status_pin", 1)
		require.NoError(t, permit.Acquire(context.Background()))
		lazy.shardLoadLimiter = permit
		done := make(chan error, 1)
		enterrors.GoWrapper(func() {
			_, _, err := lazy.loadIfCold(context.Background())
			done <- err
		}, lazy.shardOpts.index.logger)
		awaitGoroutines(1, "(*LoadLimiter).Acquire(", "db.TestShardNodeStatusNeverWaits.func")
		return func() {
			permit.Release()
			require.NoError(t, <-done)
		}
	}
	for _, tt := range []struct {
		name                                       string
		cold, recovering, listedBefore, compressed bool
		hold                                       func(t *testing.T, index *Index, name string, lazy *LazyLoadShard) func()
		wantCompressed                             bool
		want                                       storagestate.Status
	}{
		{
			name: "create lock held on a loaded shard", want: storagestate.StatusReady,
			hold: func(t *testing.T, index *Index, name string, _ *LazyLoadShard) func() {
				index.shardCreateLocks.Lock(name)
				return func() { index.shardCreateLocks.Unlock(name) }
			},
		},
		{
			name: "compressed dynamic index with its lock free on a loaded shard", compressed: true,
			wantCompressed: true, want: storagestate.StatusReady,
			hold: func(*testing.T, *Index, string, *LazyLoadShard) func() { return func() {} },
		},
		{
			name: "compressed dynamic index write lock held on a loaded shard", compressed: true,
			want: storagestate.StatusReady,
			hold: func(t *testing.T, index *Index, name string, _ *LazyLoadShard) func() {
				var locker sync.Locker
				require.NoError(t, loadedInner(t, index.shards.Load(name)).ForEachVectorIndex(func(_ string, v VectorIndex) error {
					locker = v.(sync.Locker)
					return nil
				}))
				locker.Lock()
				return locker.Unlock
			},
		},
		{name: "warm-up load in flight", cold: true, want: storagestate.StatusLazyLoading, hold: parkLoad},
		{
			name: "shard turned recovering after the scan listed it", recovering: true, listedBefore: true,
			want: storagestate.StatusRecovering, hold: parkLoad,
		},
		{
			name: "recovering shard promoted after the scan listed it", recovering: true,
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
	} {
		for _, c := range statusShardConfigs {
			cold := tt.cold || tt.recovering
			if cold && !c.lazy {
				continue
			}
			t.Run(tt.name+", "+c.name, func(t *testing.T) {
				index, name, shard := nodeStatusFixture(t, c, tt.compressed)
				lazy, _ := shard.(*LazyLoadShard)
				if tt.recovering {
					index.shards.Store(name, &RecoveringShard{LazyLoadShard: lazy})
					t.Cleanup(func() { index.shards.Store(name, lazy) })
				} else if !cold {
					loadedInner(t, shard)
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

				require.Equal(t, !cold, status.Loaded)
				require.Equal(t, tt.wantCompressed, status.Compressed)
				require.Equal(t, tt.want.String(), status.VectorIndexingStatus)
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
	for _, tt := range []struct {
		name                        string
		collectorOnly, cancel, gone bool
		during                      duringRead
		wantLoaded                  bool
		wantCount                   int64
	}{
		{name: "drop requested", during: flag(false, dropRequested)},
		{name: "shut before the read", during: flag(true, shut)},
		{name: "drop requested before the read", during: flag(true, dropRequested)},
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
				index, name, shard := nodeStatusFixture(t, c, false)
				inner := loadedInner(t, shard)
				for range 2 {
					require.NoError(t, inner.PutObject(testCtx(), testObject(index.Config.ClassName.String())))
				}
				require.NoError(t, inner.Store().FlushMemtables(testCtx()))
				lazy, _ := shard.(*LazyLoadShard)
				ctx, cancel := context.WithCancel(context.Background())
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
				require.Equal(t, want.String(), status.VectorIndexingStatus)
			})
		}
	}
}
