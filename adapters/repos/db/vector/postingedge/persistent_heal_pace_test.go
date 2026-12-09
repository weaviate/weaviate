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
	"os"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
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

// dirtyNow tells whether the index has written since its last flush, and how
// many bytes its journal holds.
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
				require.Less(t, blocks, healFlushEvery, "run %d ends in the one flush of its end", r)
			}
			w := f.healCounts()
			require.Equal(t, int64(runs), w.FlushesWorkers-before.FlushesWorkers+w.FlushesSkipped-before.FlushesSkipped,
				"every run ends in a flush or a skip")
			if test.noSkips {
				require.Zero(t, w.FlushesSkipped-before.FlushesSkipped)
				require.Positive(t, w.SyncsWorkers-before.SyncsWorkers)
				return
			}
			require.LessOrEqual(t, w.SyncsWorkers-before.SyncsWorkers, test.maxSyncs)
			require.GreaterOrEqual(t, w.FlushesSkipped-before.FlushesSkipped, test.minSkipped)
			dirty, _ := f.dirtyNow()
			require.True(t, dirty, "the skipped flush leaves the index dirty")
		})
	}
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
}

// skippedBehind leaves the index dirty with a worker flush skipped for a long
// pace, the pace over once the caller has made it short. It returns how many
// records the journal holds since the flush.
func skippedBehind(t *testing.T) (*persistentFixture, int64) {
	t.Helper()
	const per = 40
	f := healPaceFixture(t, persistentBase+per, time.Hour)
	f.add(t, persistentBase, persistentBase+per)
	require.NoError(t, f.index.Flush())
	before, flushed := f.healCounts(), f.journalRecords()
	blocks, err := f.index.healAllClocked(persistentCtx(), nil, healFlushWorkers)
	require.NoError(t, err)
	require.Positive(t, blocks)
	require.Equal(t, int64(1), f.healCounts().FlushesSkipped-before.FlushesSkipped)
	dirty, journal := f.dirtyNow()
	require.True(t, dirty)
	require.Positive(t, journal)
	return f, f.journalRecords() - flushed
}

// A worker that wakes with nothing to cross makes up for a flush it skipped
// once the pace is over, and not before, with no worker running.
func TestPersistentHealIdleWorkerMakesUpTheFlush(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	f, _ := skippedBehind(t)
	before := f.healCounts()

	f.index.flushWhenIdle(ctx, nil)
	w := f.healCounts()
	require.Equal(t, before.SyncsWorkers, w.SyncsWorkers, "the pace is not over")
	require.Equal(t, before.FlushesSkipped, w.FlushesSkipped, "an idle step within the pace skips nothing it counts")
	dirty, _ := f.dirtyNow()
	require.True(t, dirty)

	f.index.cfg.healFlushPace = time.Nanosecond
	f.index.flushWhenIdle(ctx, nil)
	w = f.healCounts()
	require.Equal(t, before.SyncsWorkers+1, w.SyncsWorkers, "one sync")
	require.Equal(t, before.FlushesWorkers+1, w.FlushesWorkers)
	dirty, journal := f.dirtyNow()
	require.False(t, dirty)
	require.Zero(t, journal)

	f.index.flushWhenIdle(ctx, nil)
	f.index.flushWhenIdle(ctx, nil)
	w2 := f.healCounts()
	require.Equal(t, w.SyncsWorkers, w2.SyncsWorkers, "a clean index is not synced")
	require.Equal(t, w.FlushesWorkers, w2.FlushesWorkers, "and its probes are not counted")
}

// Several workers that read the pace as over before any took writeMu sync
// once between them, whatever the inserts wrote in between.
func TestPersistentHealWorkersPastThePaceTogetherSyncOnce(t *testing.T) {
	t.Parallel()
	const workers = 6
	f := healPaceFixture(t, persistentBase+40, time.Hour)
	f.index.lastFlush.Store(0)
	before := f.healCounts()
	for range workers {
		f.index.writeMu.Lock()
		f.index.dirty = true
		f.index.writeMu.Unlock()
		require.NoError(t, f.index.flush(healFlushWorkers, nil))
	}
	w := f.healCounts()
	require.Equal(t, int64(1), w.SyncsWorkers-before.SyncsWorkers)
	require.Equal(t, int64(1), w.FlushesWorkers-before.FlushesWorkers)
	require.Equal(t, int64(workers-1), w.FlushesSkipped-before.FlushesSkipped)
	dirty, _ := f.dirtyNow()
	require.True(t, dirty, "what the skipped ones would have synced waits for the pace")
}

// A sync that fails leaves the index dirty and is tried again by the next
// flush of a worker, and the failure is logged as a flush, not as a worker
// that stopped.
func TestPersistentHealFailedSyncIsRetriedByAWorker(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	f, _ := skippedBehind(t)
	logger, hook := logrustest.NewNullLogger()
	f.index.logger = logger
	f.index.cfg.healFlushPace = time.Nanosecond

	dir := f.index.g.dir
	require.NoError(t, os.Rename(dir, dir+".gone"))
	before := f.healCounts()
	f.index.flushWhenIdle(ctx, nil)
	require.NoError(t, os.Rename(dir+".gone", dir))
	dirty, journal := f.dirtyNow()
	require.True(t, dirty, "a failed sync leaves the index dirty")
	require.Positive(t, journal)
	require.Nil(t, f.index.failed)
	require.Equal(t, before.SyncsWorkers+1, f.healCounts().SyncsWorkers)
	require.Len(t, hook.AllEntries(), 1)
	entry := hook.LastEntry()
	require.Equal(t, logrus.ErrorLevel, entry.Level)
	require.Contains(t, entry.Message, "could not flush the index")
	require.NotContains(t, entry.Message, "stopped")

	f.index.flushWhenIdle(ctx, nil)
	dirty, journal = f.dirtyNow()
	require.False(t, dirty, "the next flush of a worker syncs what failed")
	require.Zero(t, journal)
	require.Len(t, hook.AllEntries(), 1)
}

// A run that fails and a flush that fails after it are each logged.
func TestPersistentHealLogsAFailedRunAndAFailedFlushApart(t *testing.T) {
	t.Parallel()
	f := healPaceFixture(t, persistentBase+40, time.Hour)
	logger, hook := logrustest.NewNullLogger()
	f.index.logger = logger
	ctx := persistentCtx()
	f.index.logHealError(ctx, errors.New("a step failed"))
	f.index.logHealError(ctx, &workerFlushError{errors.New("sync failed")})
	f.index.logHealError(ctx, nil)
	entries := hook.AllEntries()
	require.Len(t, entries, 2)
	require.Contains(t, entries[0].Message, "stopped before it ended: a step failed")
	require.Contains(t, entries[1].Message, "could not flush the index: sync failed")
}

// What an index leaves when it dies, or is shut down, after a worker skipped
// its flush reopens with every step of its journal replayed.
func TestPersistentHealOpensWhatASkippedFlushLeft(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		replayed bool
		stop     func(t *testing.T, f *persistentFixture) *persistentFixture
	}{
		{name: "killed", replayed: true, stop: func(t *testing.T, f *persistentFixture) *persistentFixture { return f.crashed(t) }},
		{name: "shut down", stop: func(t *testing.T, f *persistentFixture) *persistentFixture {
			f.restart(t)
			return f
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			f, records := skippedBehind(t)
			require.Positive(t, records)
			view := f.healView(t)
			c := test.stop(t, f)
			require.Equal(t, view, c.healView(t))
			if test.replayed {
				require.Equal(t, int(records), c.index.g.recovered.Records, "every step since the last sync is replayed")
			}
			c.healChecked(t, test.name)
			c.covered(t, test.name)
		})
	}
}

// Settle returns with the index synced, whatever the workers skipped for
// their pace.
func TestPersistentSettleReturnsSynced(t *testing.T) {
	t.Parallel()
	f, _ := skippedBehind(t)
	require.NoError(t, f.index.Settle(persistentCtx()))
	dirty, journal := f.dirtyNow()
	require.False(t, dirty)
	require.Zero(t, journal)
}
