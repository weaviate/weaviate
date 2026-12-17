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
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/compact"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
)

type recreatableShard struct {
	migrator *Migrator
	index    *Index
	class    *models.Class
	name     string
	shard    *Shard
}

// newRecreatableShard returns the eagerly loaded single shard of a fresh hnsw class.
func newRecreatableShard(t *testing.T) recreatableShard {
	t.Helper()
	repo, migrator, schemaGetter, _ := newLazyLoadRepoWithConfig(t, singleShardState(), false, -1)
	t.Cleanup(func() {
		if err := repo.Shutdown(context.Background()); err != nil {
			t.Logf("repo shutdown: %v", err)
		}
	})
	f := recreatableShard{migrator: migrator, class: newClassWithWarmProp("Recreatable")}
	require.NoError(t, migrator.AddClass(testCtx(), f.class))
	schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{f.class}}}
	f.index = repo.GetIndex(testCtx(), schema.ClassName(f.class.Class))
	require.NotNil(t, f.index)
	require.NoError(t, f.index.shards.Range(func(name string, s ShardLike) error {
		shard, ok := s.(*Shard)
		require.True(t, ok)
		f.name, f.shard = name, shard
		return nil
	}))
	require.NotNil(t, f.shard)
	return f
}

func hnswCommitLogDir(t *testing.T, s *Shard) string {
	t.Helper()
	dirs, err := filepath.Glob(filepath.Join(s.path(), "*.hnsw.commitlog.d"))
	require.NoError(t, err)
	require.Len(t, dirs, 1)
	return dirs[0]
}

func TestShard_DropWhoseUnregisterTimesOutNeverRunsItsCallbacksOnTheRecreatedShard(t *testing.T) {
	f := newRecreatableShard(t)
	dir := hnswCommitLogDir(t, f.shard)

	started, release := make(chan struct{}), make(chan struct{})
	first := true
	var laterRuns atomic.Int32
	f.shard.cycleCallbacks.vectorCommitLoggerCallbacks.Register("long-running maintenance", func(shouldAbort cyclemanager.ShouldAbortCallback) bool {
		if first {
			first = false
			close(started)
			<-release
			return true
		}
		laterRuns.Add(1)
		_, err := compact.NewCompactor(compact.DefaultCompactorConfig(dir), f.index.logger).RunCycle(shouldAbort)
		return err == nil
	})
	<-started

	require.Error(t, f.index.DropLocalShard(f.name))

	recreatedLike, releaseRecreated, err := f.index.getOrInitShard(testCtx(), f.name)
	require.NoError(t, err)
	defer releaseRecreated()
	recreated, ok := recreatedLike.(*Shard)
	require.True(t, ok)
	require.Equal(t, dir, hnswCommitLogDir(t, recreated))
	require.NoError(t, recreated.cycleCallbacks.vectorCombinedCallbacksCtrl.Deactivate(testCtx()))
	defer func() { require.NoError(t, recreated.cycleCallbacks.vectorCombinedCallbacksCtrl.Activate()) }()
	inFlight := filepath.Join(dir, "1.sorted.tmp")
	require.NoError(t, os.WriteFile(inFlight, []byte("in-flight"), 0o600))

	cycle := f.index.cycleCallbacks.vectorCommitLoggerCycle
	close(release)
	require.NoError(t, cyclemanager.WaitForStop(testCtx(), cycle.Stop(testCtx())))
	defer cycle.Start()
	f.index.cycleCallbacks.vectorCommitLoggerCallbacks.CycleCallback(func() bool { return false })

	require.FileExists(t, inFlight)
	require.Zero(t, laterRuns.Load())
}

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

func TestShard_CycleCallbacksStayStoppedWhenTheirUnregisterTimesOut(t *testing.T) {
	type groups struct {
		inner, outer cyclemanager.CycleCallbackGroup
		ctrl         cyclemanager.CycleCallbackCtrl
	}
	rows := []struct {
		name     string
		separate bool
		groups   func(s *Shard) groups
	}{
		{name: "compaction", groups: func(s *Shard) groups {
			return groups{s.cycleCallbacks.compactionCallbacks, s.index.cycleCallbacks.compactionCallbacks, s.cycleCallbacks.compactionCallbacksCtrl}
		}},
		{name: "separate non-objects compaction", separate: true, groups: func(s *Shard) groups {
			return groups{s.cycleCallbacks.compactionCallbacks, s.index.cycleCallbacks.compactionCallbacks, s.cycleCallbacks.compactionCallbacksCtrl}
		}},
		{name: "separate objects compaction", separate: true, groups: func(s *Shard) groups {
			return groups{s.cycleCallbacks.compactionAuxCallbacks, s.index.cycleCallbacks.compactionAuxCallbacks, s.cycleCallbacks.compactionAuxCallbacksCtrl}
		}},
		{name: "flush", groups: func(s *Shard) groups {
			return groups{s.cycleCallbacks.flushCallbacks, s.index.cycleCallbacks.flushCallbacks, s.cycleCallbacks.flushCallbacksCtrl}
		}},
		{name: "vector commit logger", groups: func(s *Shard) groups {
			return groups{s.cycleCallbacks.vectorCommitLoggerCallbacks, s.index.cycleCallbacks.vectorCommitLoggerCallbacks, s.cycleCallbacks.vectorCombinedCallbacksCtrl}
		}},
		{name: "vector tombstone cleanup", groups: func(s *Shard) groups {
			return groups{s.cycleCallbacks.vectorTombstoneCleanupCallbacks, s.index.cycleCallbacks.vectorTombstoneCleanupCallbacks, s.cycleCallbacks.vectorCombinedCallbacksCtrl}
		}},
		{name: "geo commit logger", groups: func(s *Shard) groups {
			return groups{s.cycleCallbacks.geoPropsCommitLoggerCallbacks, s.index.cycleCallbacks.geoPropsCommitLoggerCallbacks, s.cycleCallbacks.geoPropsCombinedCallbacksCtrl}
		}},
		{name: "geo tombstone cleanup", groups: func(s *Shard) groups {
			return groups{s.cycleCallbacks.geoPropsTombstoneCleanupCallbacks, s.index.cycleCallbacks.geoPropsTombstoneCleanupCallbacks, s.cycleCallbacks.geoPropsCombinedCallbacksCtrl}
		}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			logger, _ := logrustest.NewNullLogger()
			idx := &Index{Config: IndexConfig{ClassName: "Fenced", SeparateObjectsCompactions: row.separate}, logger: logger}
			idx.initCycleCallbacks()
			s := &Shard{index: idx, name: "shard"}
			s.initCycleCallbacks()
			g := row.groups(s)

			started, release, tickDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var runs atomic.Int32
			var abortSeen atomic.Bool
			g.inner.Register("long-running", func(shouldAbort cyclemanager.ShouldAbortCallback) bool {
				if runs.Add(1) == 1 {
					close(started)
					<-release
					abortSeen.Store(shouldAbort())
				}
				return true
			})
			go func() {
				g.outer.CycleCallback(func() bool { return false })
				close(tickDone)
			}()
			<-started

			require.ErrorIs(t, g.ctrl.Unregister(newExpiresOnceAwaitedCtx()), context.Canceled)
			close(release)
			<-tickDone
			g.outer.CycleCallback(func() bool { return false })

			require.True(t, abortSeen.Load())
			require.Equal(t, int32(1), runs.Load())
		})
	}
}

// failingDropVectorIndex drops the wrapped index, then fails as a drop whose own cycle unregister timed out does.
type failingDropVectorIndex struct {
	VectorIndex
	exhaustDeadline bool
}

func (f failingDropVectorIndex) Drop(ctx context.Context) error {
	if err := f.VectorIndex.Drop(ctx); err != nil {
		return err
	}
	if f.exhaustDeadline {
		<-ctx.Done()
		return ctx.Err()
	}
	return errors.New("injected vector index drop failure")
}

func TestShard_DropFailingBeforeItsUnregisterNeverRunsItsCallbacksAgain(t *testing.T) {
	tests := []struct {
		name            string
		exhaustDeadline bool
	}{
		{name: "vector index drop fails"},
		{name: "vector index drop exhausts the drop deadline", exhaustDeadline: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRecreatableShard(t)
			cycle := f.index.cycleCallbacks.vectorCommitLoggerCycle
			require.NoError(t, cyclemanager.WaitForStop(testCtx(), cycle.Stop(testCtx())))
			defer cycle.Start()

			var runs atomic.Int32
			f.shard.cycleCallbacks.vectorCommitLoggerCallbacks.Register("maintenance", func(cyclemanager.ShouldAbortCallback) bool {
				runs.Add(1)
				return true
			})
			replaceLegacyVectorIndex(t, f.shard, func(v VectorIndex) VectorIndex {
				return failingDropVectorIndex{VectorIndex: v, exhaustDeadline: tt.exhaustDeadline}
			})

			require.Error(t, f.index.DropLocalShard(f.name))
			f.index.cycleCallbacks.vectorCommitLoggerCallbacks.CycleCallback(func() bool { return false })

			require.Zero(t, runs.Load())
		})
	}
}
