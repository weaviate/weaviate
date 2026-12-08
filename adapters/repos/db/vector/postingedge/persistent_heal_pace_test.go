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

package postingedge

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// healPaceFixture opens an index that heals by blocks with nothing in the
// background, whose workers flush no more often than every pace, and adds its
// base.
func healPaceFixture(t *testing.T, total int, pace time.Duration) *persistentFixture {
	t.Helper()
	f := newHealFixture(t, total, healConfig{}, func(cfg *PersistentConfig) {
		cfg.healFlushPace = pace
	})
	f.add(t, 0, persistentBase)
	_, err := f.index.healAll(persistentCtx())
	require.NoError(t, err)
	return f
}

func (f *persistentFixture) healCounts() healWorkerStats {
	s, _ := f.index.healStats()
	return s.Workers
}

// dirtyNow tells whether the index has written since its last flush, and
// journalNow how many bytes its journal holds.
func (f *persistentFixture) dirtyNow() (dirty bool, journal int64) {
	f.index.writeMu.Lock()
	defer f.index.writeMu.Unlock()
	if j := f.index.g.journal; j != nil {
		journal = j.size
	}
	return f.index.dirty, journal
}

// A worker whose run of blocks ends within a pace of the last flush skips its
// flush and counts it: of many short runs, one syncs.
func TestPersistentHealWorkersFlushOnceAPace(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	for _, test := range []struct {
		name                 string
		pace                 time.Duration
		maxSyncs, minSkipped int64
		noSkips              bool
	}{
		{name: "a long pace", pace: time.Hour, maxSyncs: 1, minSkipped: 5},
		{name: "a pace that has passed", pace: time.Nanosecond, noSkips: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			const runs, per = 6, 20
			f := healPaceFixture(t, persistentBase+runs*per, test.pace)
			before := f.healCounts()
			for r := range runs {
				from := persistentBase + r*per
				f.add(t, from, from+per)
				blocks, err := f.index.healAllClocked(ctx, nil, healFlushWorkers)
				require.NoError(t, err)
				require.Positive(t, blocks, "run %d crosses blocks", r)
			}
			w := f.healCounts()
			require.Equal(t, int64(runs), w.FlushesWorkers-before.FlushesWorkers+w.FlushesSkipped-before.FlushesSkipped-int64(0)*0,
				"every run ends in a flush or a skip")
			if test.noSkips {
				require.Zero(t, w.FlushesSkipped-before.FlushesSkipped)
				require.Positive(t, w.SyncsWorkers-before.SyncsWorkers)
				return
			}
			require.LessOrEqual(t, w.SyncsWorkers-before.SyncsWorkers, test.maxSyncs)
			require.GreaterOrEqual(t, w.FlushesSkipped-before.FlushesSkipped, test.minSkipped)
			require.True(t, f.index.flushOwed.Load(), "the skipped flush is owed")
		})
	}
}

// Once the backlog is empty and every worker idle, the flush they skipped is
// made: the index is clean and its journal empty.
func TestPersistentHealOwedFlushIsMade(t *testing.T) {
	t.Parallel()
	const total = brakeBase + 400
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.BaseSize = brakeBase
		cfg.blockHeal = &healConfig{brakeEvery: 2, workers: 4}
		cfg.healFlushPace = 100 * time.Millisecond
	})
	f.add(t, 0, brakeBase)
	errs, _ := f.addConcurrently(concurrentCtx(), brakeBase, total, 4, 10, nil)
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		s, _ := f.index.healStats()
		dirty, journal := f.dirtyNow()
		return s.RecentVectors == 0 && s.CompletionsWaiting == 0 && !dirty && journal == 0 &&
			!f.index.flushOwed.Load()
	}, time.Minute, 20*time.Millisecond, "the owed flush is made once the workers idle")
	require.Positive(t, f.healCounts().FlushesSkipped, "the pace skipped some flushes")
}

// A flush by anyone counts for the pace, and a caller that heals itself
// flushes whatever the pace.
func TestPersistentHealFlushOfOthersPacesTheWorkers(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const per = 40
	f := healPaceFixture(t, persistentBase+3*per, time.Hour)

	f.add(t, persistentBase, persistentBase+per)
	require.NoError(t, f.index.Flush())
	before := f.healCounts()
	blocks, err := f.index.healAllClocked(ctx, nil, healFlushWorkers)
	require.NoError(t, err)
	require.Positive(t, blocks)
	w := f.healCounts()
	require.Equal(t, int64(1), w.FlushesSkipped-before.FlushesSkipped, "the worker skips after a Flush")
	require.Equal(t, before.SyncsWorkers, w.SyncsWorkers)
	require.True(t, f.index.flushOwed.Load())

	f.add(t, persistentBase+per, persistentBase+2*per)
	before = f.healCounts()
	blocks, err = f.index.healAll(ctx)
	require.NoError(t, err)
	require.Positive(t, blocks)
	w = f.healCounts()
	require.Equal(t, before.FlushesSkipped, w.FlushesSkipped, "a caller is never paced")
	require.Equal(t, before.SyncsOther+1, w.SyncsOther, "it syncs when it ends")
	dirty, journal := f.dirtyNow()
	require.False(t, dirty)
	require.Zero(t, journal)
	require.False(t, f.index.flushOwed.Load(), "the sync paid what was owed")
}
