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
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

// gaugeUntouched is a value the sum can never produce, so a test that pre-sets
// the gauge to it can tell "published this total" from "published nothing".
const gaugeUntouched = -1

// newObjectCountTestIndex builds an index observeObjectCount can walk. It
// creates no shard folder, so a shard is counted only if nothing checks its
// folder first.
func newObjectCountTestIndex(t *testing.T, className string, shards map[string]ShardLike) *Index {
	t.Helper()

	logger, _ := test.NewNullLogger()
	index := newActivityTestIndex(className, true)
	index.logger = logger
	index.Config.RootPath = t.TempDir()
	index.closeRequestedCtx, index.signalCloseRequested = context.WithCancelCause(context.Background())
	index.allShardsReady.Store(true)

	for name, shard := range shards {
		index.shards.Store(name, shard)
	}
	return index
}

// newObjectCountObserver returns an observer over the given indices, the DB it
// reads them from, and the gauge observeObjectCount publishes into, pre-set to
// gaugeUntouched.
func newObjectCountObserver(indices ...*Index) (*nodeWideMetricsObserver, *DB, prometheus.Gauge) {
	logger, _ := test.NewNullLogger()
	gaugeVec := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "object_count"},
		[]string{"class_name", "shard_name", "collection_namespace"})
	gauge := gaugeVec.WithLabelValues("n/a", "n/a", "")
	gauge.Set(gaugeUntouched)

	byName := make(map[string]*Index, len(indices))
	for _, index := range indices {
		byName[index.ID()] = index
	}
	db := &DB{
		localNodeName: "node1",
		logger:        logger,
		indices:       byName,
		promMetrics:   &monitoring.PrometheusMetrics{ObjectCount: gaugeVec},
	}
	return newNodeWideMetricsObserver(db), db, gauge
}

// countingShard reports count and never fails. Its expectation is Maybe(),
// because a walk that stops early leaves the shards behind it uncounted.
func countingShard(t *testing.T, count int64) *MockShardLike {
	t.Helper()

	shard := NewMockShardLike(t)
	shard.EXPECT().ObjectCountAsync(mock.Anything).Return(count, nil).Maybe()
	return shard
}

// untouchedShard fails the test if anything asks it for a count. An expectation
// cannot do that, because testify caps a call count from above, never at zero.
func untouchedShard(t *testing.T) *MockShardLike {
	t.Helper()

	return NewMockShardLike(t)
}

// requireCountWarnings asserts that hook holds exactly want warnings, each about
// a failed object count.
func requireCountWarnings(t *testing.T, hook *test.Hook, want int) {
	t.Helper()

	warnings := 0
	for _, entry := range hook.AllEntries() {
		if entry.Level != logrus.WarnLevel {
			continue
		}
		require.True(t, strings.HasPrefix(entry.Message, "error while getting object count for shard"),
			"unexpected warning: %s", entry.Message)
		warnings++
	}
	require.Equal(t, want, warnings)
}

func TestObserveObjectCount(t *testing.T) {
	tests := []struct {
		name    string
		indices func(t *testing.T) []*Index
		want    float64
	}{
		{
			name: "sums every shard of every index",
			indices: func(t *testing.T) []*Index {
				return []*Index{
					newObjectCountTestIndex(t, "Col1", map[string]ShardLike{
						"tenant-0": countingShard(t, 3),
						"tenant-1": countingShard(t, 4),
					}),
					newObjectCountTestIndex(t, "Col2", map[string]ShardLike{
						"tenant-0": countingShard(t, 5),
					}),
				}
			},
			want: 12,
		},
		{
			name: "no index at all publishes zero",
			indices: func(t *testing.T) []*Index {
				return nil
			},
			want: 0,
		},
		{
			name: "an index with no shards publishes zero",
			indices: func(t *testing.T) []*Index {
				return []*Index{newObjectCountTestIndex(t, "Col1", nil)}
			},
			want: 0,
		},
		{
			name: "one index short of ready leaves every shard unread",
			indices: func(t *testing.T) []*Index {
				pending := newObjectCountTestIndex(t, "Col2", map[string]ShardLike{
					"tenant-0": untouchedShard(t),
				})
				pending.allShardsReady.Store(false)
				return []*Index{
					newObjectCountTestIndex(t, "Col1", map[string]ShardLike{
						"tenant-0": untouchedShard(t),
					}),
					pending,
				}
			},
			want: gaugeUntouched,
		},
		{
			name: "a collection closed with no recorded cause skips the tick",
			indices: func(t *testing.T) []*Index {
				closed := newObjectCountTestIndex(t, "Col2", map[string]ShardLike{
					"tenant-0": untouchedShard(t),
				})
				closed.closed = true
				return []*Index{
					newObjectCountTestIndex(t, "Col1", map[string]ShardLike{
						"tenant-0": countingShard(t, 3),
					}),
					closed,
				}
			},
			want: gaugeUntouched,
		},
		{
			name: "a collection closed by a delete counts zero, the rest still count",
			indices: func(t *testing.T) []*Index {
				deleted := newObjectCountTestIndex(t, "Col2", map[string]ShardLike{
					"tenant-0": untouchedShard(t),
				})
				deleted.signalCloseRequested(errIndexDropped)
				deleted.closed = true
				return []*Index{
					newObjectCountTestIndex(t, "Col1", map[string]ShardLike{
						"tenant-0": countingShard(t, 3),
					}),
					deleted,
				}
			},
			want: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o, _, gauge := newObjectCountObserver(tt.indices(t)...)

			o.observeObjectCount()

			require.Equal(t, tt.want, testutil.ToFloat64(gauge))
		})
	}
}

func TestObserveObjectCountReleasesIndexLock(t *testing.T) {
	counting := make(chan struct{})
	release := make(chan struct{})
	// releaseOnce is deferred as well as called, so a failed assertion below
	// still lets the walk finish instead of leaving it parked on release.
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer releaseOnce()

	shard := NewMockShardLike(t)
	shard.EXPECT().ObjectCountAsync(mock.Anything).RunAndReturn(
		func(context.Context) (int64, error) {
			close(counting)
			<-release
			return 3, nil
		})

	index := newObjectCountTestIndex(t, "Col1", map[string]ShardLike{"tenant-0": shard})
	o, db, gauge := newObjectCountObserver(index)

	observed := make(chan struct{})
	go func() {
		defer close(observed)
		o.observeObjectCount()
	}()

	select {
	case <-counting:
	case <-observed:
		t.Fatal("the walk finished without asking the shard for its count")
	}
	// The walk takes longer the more tenants the node has, because a cold shard
	// reads its count off disk. Every index lookup takes indexLock for read and
	// DeleteIndex takes it for write.
	require.True(t, db.indexLock.TryLock(), "indexLock must be free while shards are counted")
	db.indexLock.Unlock()

	releaseOnce()
	<-observed
	require.Equal(t, float64(3), testutil.ToFloat64(gauge))
}

func TestObserveObjectCountWalkStoppedByCloseRequest(t *testing.T) {
	tests := []struct {
		name   string
		cause  error
		shards []string
		// countAwaitsCancel holds the shard's count open until closeRequestedCtx
		// reaches walkCtx, as a shard honouring its context would. Both real
		// ObjectCountAsync implementations ignore it and return at once, which is
		// the shape the one-shard rows below use.
		countAwaitsCancel bool
		want              float64
	}{
		{
			name:              "a collection being deleted counts zero, the rest still publish",
			cause:             errIndexDropped,
			shards:            []string{"tenant-0", "tenant-1"},
			countAwaitsCancel: true,
			want:              100,
		},
		{
			name:              "a collection shutting down skips the whole tick",
			cause:             errIndexShutdown,
			shards:            []string{"tenant-0", "tenant-1"},
			countAwaitsCancel: true,
			want:              gaugeUntouched,
		},
		// A close during the last shard leaves no callback to observe it, so the
		// walk checks the close request again after ForEachShard returns.
		{
			name:   "a delete during the only shard still counts that collection zero",
			cause:  errIndexDropped,
			shards: []string{"tenant-0"},
			want:   100,
		},
		{
			name:   "a shutdown during the only shard still skips the whole tick",
			cause:  errIndexShutdown,
			shards: []string{"tenant-0"},
			want:   gaugeUntouched,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stopping *Index
			var once sync.Once
			var counted atomic.Int32

			// Whichever shard the walk reaches first requests the close, so no shard
			// behind it is counted, whatever order the shards come in.
			requestClose := func(ctx context.Context) (int64, error) {
				counted.Add(1)
				once.Do(func() { stopping.signalCloseRequested(tt.cause) })
				if !tt.countAwaitsCancel {
					return 5, nil
				}
				select {
				case <-ctx.Done():
					return 5, nil
				case <-time.After(2 * time.Second):
					t.Error("walk context outlived the close request")
					return 0, errors.New("walk context outlived the close request")
				}
			}

			shards := map[string]ShardLike{}
			for _, name := range tt.shards {
				shard := NewMockShardLike(t)
				shard.EXPECT().ObjectCountAsync(mock.Anything).RunAndReturn(requestClose).Maybe()
				shards[name] = shard
			}
			stopping = newObjectCountTestIndex(t, "Col2", shards)

			healthy := newObjectCountTestIndex(t, "Col1", map[string]ShardLike{
				"tenant-0": countingShard(t, 100),
			})
			o, _, gauge := newObjectCountObserver(healthy, stopping)

			o.observeObjectCount()

			require.Equal(t, int32(1), counted.Load(),
				"the walk must count exactly the shards ahead of the close request")
			require.Equal(t, tt.want, testutil.ToFloat64(gauge))
		})
	}
}

func TestObservedShardObjectCount(t *testing.T) {
	const name = "tenant-0"

	tests := []struct {
		name  string
		shard func(t *testing.T) ShardLike
		// removedDuringWait takes the shard out of the map while the call waits
		// for the shard's create lock.
		removedDuringWait bool
		want              int64
		wantWarnings      int
	}{
		{
			name:              "a shard taken out of the map during the wait for its lock contributes zero",
			shard:             func(t *testing.T) ShardLike { return countingShard(t, 5) },
			removedDuringWait: true,
		},
		{
			name: "a cold shard contributes its cached count",
			shard: func(t *testing.T) ShardLike {
				count := int64(7)
				return &LazyLoadShard{shardOpts: &deferredShardOpts{name: name}, unloadedCount: &count}
			},
			want: 7,
		},
		{
			name: "a failed count contributes zero and is logged",
			shard: func(t *testing.T) ShardLike {
				failing := NewMockShardLike(t)
				failing.EXPECT().ObjectCountAsync(mock.Anything).
					Return(0, errors.New("segment metadata unreadable"))
				return failing
			},
			wantWarnings: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			shard := tt.shard(t)
			index := newObjectCountTestIndex(t, "Col1", map[string]ShardLike{name: shard})
			if cold, ok := shard.(*LazyLoadShard); ok {
				cold.shardOpts.index = index
			}
			o, db, _ := newObjectCountObserver(index)
			hook := test.NewLocal(db.logger.(*logrus.Logger))

			var got int64
			if tt.removedDuringWait {
				index.shardCreateLocks.Lock(name)
				result := make(chan int64, 1)
				go func() { result <- o.observedShardObjectCount(context.Background(), index, name) }()

				select {
				case <-result:
					index.shardCreateLocks.Unlock(name)
					t.Fatal("the call returned without waiting for the shard's create lock")
				case <-time.After(50 * time.Millisecond):
				}
				index.shards.LoadAndDelete(name)
				index.shardCreateLocks.Unlock(name)
				got = <-result
			} else {
				got = o.observedShardObjectCount(context.Background(), index, name)
			}

			require.Equal(t, tt.want, got)
			requireCountWarnings(t, hook, tt.wantWarnings)
		})
	}
}

func TestObservedShardObjectCountWithoutObjectsFolder(t *testing.T) {
	const name = "tenant-0"
	// Every initialized shard writes this file.
	const initializedShardMarker = "version"

	tests := []struct {
		name string
		// prepareFolder puts the shard's folder in the state under test. Without
		// it the folder is missing.
		prepareFolder func(t *testing.T, dir string)
		recovering    bool
		// wantFailure expects a warning and no cached count. Otherwise the zero is
		// cached and nothing is logged.
		wantFailure bool
	}{
		{
			name: "an empty folder is cached as zero",
			prepareFolder: func(t *testing.T, dir string) {
				require.NoError(t, os.MkdirAll(dir, 0o755))
			},
		},
		{
			name:       "a recovering shard whose folder is missing is cached as zero",
			recovering: true,
		},
		{
			name: "a folder holding other files is a failed count",
			prepareFolder: func(t *testing.T, dir string) {
				require.NoError(t, os.MkdirAll(dir, 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(dir, initializedShardMarker), nil, 0o644))
			},
			wantFailure: true,
		},
		{
			name: "a folder that cannot be listed is a failed count",
			prepareFolder: func(t *testing.T, dir string) {
				if os.Geteuid() == 0 {
					t.Skip("root can list any folder")
				}
				require.NoError(t, os.MkdirAll(dir, 0o755))
				require.NoError(t, os.Chmod(dir, 0o300))
				t.Cleanup(func() { require.NoError(t, os.Chmod(dir, 0o755)) })
			},
			wantFailure: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cold := &LazyLoadShard{shardOpts: &deferredShardOpts{name: name}}
			var shard ShardLike = cold
			if tt.recovering {
				shard = &RecoveringShard{LazyLoadShard: cold}
			}
			index := newObjectCountTestIndex(t, "Col1", map[string]ShardLike{name: shard})
			cold.shardOpts.index = index
			if tt.prepareFolder != nil {
				tt.prepareFolder(t, shardPath(index.path(), name))
			}
			o, db, _ := newObjectCountObserver(index)
			hook := test.NewLocal(db.logger.(*logrus.Logger))

			require.Zero(t, o.observedShardObjectCount(context.Background(), index, name))

			later, err := shard.ObjectCountAsync(context.Background())
			require.Zero(t, later)
			if tt.wantFailure {
				require.ErrorIs(t, err, fs.ErrNotExist)
				requireCountWarnings(t, hook, 1)
			} else {
				require.NoError(t, err)
				requireCountWarnings(t, hook, 0)
			}
		})
	}
}
