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
	"path/filepath"
	"sync/atomic"
	"testing"

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/compact"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

func hnswCommitLogDir(t *testing.T, s *Shard) string {
	t.Helper()
	dirs, err := filepath.Glob(filepath.Join(s.path(), "*.hnsw.commitlog.d"))
	require.NoError(t, err)
	require.Len(t, dirs, 1)
	return dirs[0]
}

func TestShard_CycleCallbacksAreFencedOnAFailedUnregister(t *testing.T) {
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
			var runs atomic.Int32
			g.inner.Register("maintenance", func(cyclemanager.ShouldAbortCallback) bool { runs.Add(1); return true })
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			require.NoError(t, g.ctrl.Unregister(ctx))
			g.outer.CycleCallback(func() bool { return false })

			require.Zero(t, runs.Load())
		})
	}
}

// failingDropVectorIndex drops the wrapped index, then fails.
type failingDropVectorIndex struct{ VectorIndex }

func (f failingDropVectorIndex) Drop(ctx context.Context) error {
	if err := f.VectorIndex.Drop(ctx); err != nil {
		return err
	}
	return errors.New("injected vector index drop failure")
}

func TestShard_RecreateIsRefusedWhileAFailedDropsCallbackIsStillRunning(t *testing.T) {
	dropLocal := func(_ *testing.T, f recreatableShard) error { return f.index.DropLocalShard(f.name) }
	recreateLocal := func(f recreatableShard) error {
		_, release, err := f.index.getOrInitShard(testCtx(), f.name)
		if err == nil {
			release()
		}
		return err
	}
	tests := []struct {
		name        string
		drop        func(t *testing.T, f recreatableShard) error
		wantDropErr bool
		recreate    func(f recreatableShard) error
	}{
		{name: "drop local shard", drop: dropLocal, wantDropErr: true, recreate: recreateLocal},
		{name: "vector index drop fails", drop: func(t *testing.T, f recreatableShard) error {
			replaceLegacyVectorIndex(t, f.shard, func(v VectorIndex) VectorIndex { return failingDropVectorIndex{VectorIndex: v} })
			return dropLocal(t, f)
		}, wantDropErr: true, recreate: recreateLocal},
		{name: "class drop", drop: func(_ *testing.T, f recreatableShard) error {
			return f.migrator.DropClass(testCtx(), f.class.Class, false)
		}, recreate: func(f recreatableShard) error { return f.migrator.AddClass(testCtx(), f.class) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRecreatableShard(t)
			dir := hnswCommitLogDir(t, f.shard)

			started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
			first := true
			f.shard.cycleCallbacks.vectorCommitLoggerCallbacks.Register("long-running maintenance", func(cyclemanager.ShouldAbortCallback) bool {
				if !first {
					return false
				}
				first = false
				close(started)
				<-release
				_, err := compact.NewCompactor(compact.DefaultCompactorConfig(dir), f.index.logger).RunCycle(func() bool { return false })
				close(finished)
				return err == nil
			})
			<-started
			dropErr := tt.drop(t, f)

			err := tt.recreate(f)
			claimed := inFlightTeardowns.done(f.shard.path())
			close(release)
			<-finished
			require.NotNil(t, claimed)
			<-claimed

			require.Equal(t, tt.wantDropErr, dropErr != nil, dropErr)
			require.ErrorIs(t, err, errShardTeardownInFlight)
			require.NoError(t, tt.recreate(f))
		})
	}
}
