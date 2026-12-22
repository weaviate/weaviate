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
	"sync"
	"testing"

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/cyclemanager"
)

func TestShard_CycleCallbacksAreFencedOnAFailedUnregister(t *testing.T) {
	rows := []struct {
		name     string
		separate bool
		ctrl     func(c *shardCycleCallbacks) cyclemanager.CycleCallbackCtrl
	}{
		{name: "compaction", ctrl: func(c *shardCycleCallbacks) cyclemanager.CycleCallbackCtrl { return c.compactionCallbacksCtrl }},
		{name: "separate non-objects compaction", separate: true, ctrl: func(c *shardCycleCallbacks) cyclemanager.CycleCallbackCtrl { return c.compactionCallbacksCtrl }},
		{name: "separate objects compaction", separate: true, ctrl: func(c *shardCycleCallbacks) cyclemanager.CycleCallbackCtrl { return c.compactionAuxCallbacksCtrl }},
		{name: "flush", ctrl: func(c *shardCycleCallbacks) cyclemanager.CycleCallbackCtrl { return c.flushCallbacksCtrl }},
		{name: "vector commit logger and tombstone cleanup", ctrl: func(c *shardCycleCallbacks) cyclemanager.CycleCallbackCtrl { return c.vectorCombinedCallbacksCtrl }},
		{name: "geo commit logger and tombstone cleanup", ctrl: func(c *shardCycleCallbacks) cyclemanager.CycleCallbackCtrl { return c.geoPropsCombinedCallbacksCtrl }},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			logger, _ := logrustest.NewNullLogger()
			idx := &Index{Config: IndexConfig{ClassName: "Fenced", SeparateObjectsCompactions: row.separate}, logger: logger}
			idx.initCycleCallbacks()
			s := &Shard{index: idx, name: "shard"}
			s.initCycleCallbacks()
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			require.NoError(t, row.ctrl(s.cycleCallbacks).Unregister(ctx))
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
			started, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			f.shard.cycleCallbacks.vectorCommitLoggerCallbacks.Register("long-running maintenance", func(cyclemanager.ShouldAbortCallback) bool {
				once.Do(func() {
					close(started)
					<-release
				})
				return false
			})
			<-started
			dropErr := tt.drop(t, f)

			err := tt.recreate(f)
			claimed := inFlightTeardowns.done(f.shard.path())
			close(release)
			require.Equal(t, tt.wantDropErr, dropErr != nil, dropErr)
			require.ErrorIs(t, err, errShardTeardownInFlight)
			<-claimed
			require.NoError(t, tt.recreate(f))
		})
	}
}
