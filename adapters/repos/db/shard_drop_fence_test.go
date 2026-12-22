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
	"sync/atomic"
	"testing"

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/cyclemanager"
)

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
