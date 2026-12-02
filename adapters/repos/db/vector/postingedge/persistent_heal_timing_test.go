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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// healWorkCounted checks the counts of the blocks against one another: the
// reads by kind add up to the reads, the exact distances by where to the
// exact distances, the blocks dropped by kind to the blocks dropped.
func healWorkCounted(t *testing.T, s growHealStats) {
	t.Helper()
	assert.Equal(t, s.RowsRead.N, s.MemberRowReads.N+s.EdgeRowReads.N, "rows read")
	assert.Equal(t, s.RowsRead.Bytes, s.MemberRowReads.Bytes+s.EdgeRowReads.Bytes, "bytes of the rows read")
	byWhat := s.VectorReadsRank.N + s.VectorReadsOffer.N + s.VectorReadsFlush.N + s.VectorReadsDetect.N
	assert.Equal(t, s.VectorsRead.N, byWhat, "exact vectors read")
	byWhat = s.VectorReadsRank.Bytes + s.VectorReadsOffer.Bytes + s.VectorReadsFlush.Bytes + s.VectorReadsDetect.Bytes
	assert.Equal(t, s.VectorsRead.Bytes, byWhat, "bytes of the exact vectors read")
	assert.LessOrEqual(t, s.VectorReadsDetect.N, s.CompleteVectorReads.N, "the completions read what they detect with")
	assert.LessOrEqual(t, s.CompleteVectorReads.N, s.VectorsRead.N)
	assert.LessOrEqual(t, s.CompleteDistReads.N, s.DistsRead.N)
	assert.Equal(t, s.ExactDistances, s.OfferExact+s.FlushExact+s.CompleteExact, "exact distances")
	assert.Equal(t, s.BlocksAborted, s.AbortedSeedBlocks+s.AbortedCompletions, "blocks dropped")
	assert.LessOrEqual(t, s.AbortedAtApply, s.BlocksAborted)
	assert.LessOrEqual(t, s.CompleteCodeDistances, s.CodeDistances)
	assert.LessOrEqual(t, s.SeedPostingsLoaded, s.PostingsLoaded)
	assert.LessOrEqual(t, s.SeedRankedOfSeed, s.SeedRanked)
	assert.LessOrEqual(t, s.SeedRankedApplied, s.SeedRanked)
	assert.LessOrEqual(t, s.CompleteRanked, s.CompleteBad)
}

// With workers in the background and callers that add at once, the blocks
// count what they read, compared, kept and wrote, by kind, whether the
// healing is timed or not; the workers count their wakes, their steps and
// their flushes. Timed, the wall time of the workers is split into its
// buckets, every one of which they spent time in, and the buckets add up to
// the workers × the time since they started, short of the stretch each is in
// when the stats are read. Not timed, nothing is.
func TestPersistentHealTimingSplitsTheWorkers(t *testing.T) {
	t.Parallel()
	for _, timing := range []bool{false, true} {
		name := "not timed"
		if timing {
			name = "timed"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const total = brakeBase + 400
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
				cfg.BaseSize = brakeBase
				cfg.blockHeal = &healConfig{brakeEvery: 2, workers: 2, timing: timing}
			})
			f.add(t, 0, brakeBase)
			errs, _ := f.addConcurrently(concurrentCtx(), brakeBase, total, 4, 10, nil)
			for _, err := range errs {
				require.NoError(t, err)
			}
			// Healed by the workers alone, and one of them woke since with
			// nothing to cross.
			require.Eventually(t, func() bool {
				s, _ := f.index.healStats()
				return s.RecentVectors == 0 && s.CompletionsWaiting == 0 && s.Workers.WokeEmpty > 0
			}, time.Minute, 10*time.Millisecond, "the workers heal the index")
			stats, on := f.index.healStats()
			require.True(t, on)

			healWorkCounted(t, stats)
			for name, n := range map[string]int64{
				"seeds picked": stats.SeedPicks, "postings of the seeds loaded": stats.SeedPostingsLoaded,
				"members of the seeds loaded": stats.SeedMembersLoaded, "ranked": stats.SeedRanked,
				"ranked of the seed": stats.SeedRankedOfSeed, "ranked and applied": stats.SeedRankedApplied,
				"kept": stats.Kept, "estimators made": stats.EstimatorsMade, "estimators kept": stats.EstimatorsReused,
				"member rows": stats.MemberRowReads.N, "edge rows": stats.EdgeRowReads.N,
				"vectors read to rank": stats.VectorReadsRank.N, "vectors read to flush": stats.VectorReadsFlush.N,
				"flushed exactly": stats.FlushExact, "edges written": stats.EdgesWritten, "rows of the votes": stats.VoteRows.N,
				"lists taken": stats.ListsTaken,
			} {
				assert.Positive(t, n, name)
			}
			assert.Greater(t, stats.SeedMembersLoaded, stats.SeedPostingsLoaded, "members by posting")
			w := stats.Workers
			assert.Positive(t, w.Wakes+w.Ticks, "wakes")
			assert.Positive(t, w.Steps, "steps")
			assert.Positive(t, w.EmptySteps, "steps that found nothing")
			assert.Positive(t, w.FlushesWorkers, "flushes of the workers")
			assert.Positive(t, w.SyncsWorkers, "syncs of the workers")
			assert.LessOrEqual(t, w.SyncsWorkers, w.FlushesWorkers)
			if !timing {
				assert.Nil(t, w.Timing)
				return
			}

			tm := w.Timing
			require.NotNil(t, tm)
			assert.Equal(t, 2, tm.Workers)
			var sum time.Duration
			for _, bucket := range healBucketNames {
				sum += tm.ByWorkers.Ns[bucket]
				assert.Positive(t, tm.ByWorkers.Ns[bucket], bucket)
				assert.Positive(t, tm.ByWorkers.N[bucket], bucket)
			}
			assert.Equal(t, tm.ByWorkers.Total, sum)
			assert.GreaterOrEqual(t, tm.Unaccounted, time.Duration(0), "the split holds no more than the wall")
			// A worker that waits is told of work, or looks, every
			// healCheckEvery: its stretch since its last commit.
			assert.LessOrEqual(t, tm.Unaccounted, time.Duration(tm.Workers)*3*healCheckEvery,
				"the split holds %s of a wall of %s", tm.ByWorkers.Total, tm.WorkerWall)
			assert.LessOrEqual(t, tm.EmptyLockWait, tm.ByWorkers.Ns["idleEmptyStep"]+tm.ByCallers.Ns["idleEmptyStep"])
			t.Logf("workers × wall %s, split %s, unaccounted %s", tm.WorkerWall, tm.ByWorkers.Total, tm.Unaccounted)
		})
	}
}

// With nothing in the background, the callers that cross blocks themselves
// while they wait for the brake have their wall time split, and the workers,
// none, have none.
func TestPersistentHealTimingSplitsTheCallers(t *testing.T) {
	t.Parallel()
	const total = brakeBase + 120
	f := newHealFixture(t, total, healConfig{brakeEvery: 2, timing: true}, func(cfg *PersistentConfig) {
		cfg.BaseSize = brakeBase
	})
	f.add(t, 0, brakeBase)
	errs, _ := f.addConcurrently(persistentCtx(), brakeBase, total, 2, 10, nil)
	for _, err := range errs {
		require.NoError(t, err)
	}
	stats, on := f.index.healStats()
	require.True(t, on)
	healWorkCounted(t, stats)
	assert.Positive(t, stats.BrakeHelped, "the callers crossed blocks")
	w := stats.Workers
	assert.Positive(t, w.Steps)
	assert.Zero(t, w.Wakes+w.Ticks+w.WokeEmpty+w.FlushesWorkers, "no worker")
	tm := w.Timing
	require.NotNil(t, tm)
	assert.Zero(t, tm.Workers)
	assert.Zero(t, tm.WorkerWall)
	assert.Zero(t, tm.ByWorkers.Total)
	for _, bucket := range []string{
		"waitReadLock", "waitWriteMu", "waitWriteLock", "storeRows", "storeVoteRows", "storeVectors", "storeDists",
		"computeHeld", "computeFree", "writeStore", "writeRest",
	} {
		assert.Positive(t, tm.ByCallers.Ns[bucket], bucket)
		assert.Positive(t, tm.ByCallers.N[bucket], bucket)
	}
	assert.Zero(t, tm.ByCallers.Ns["idleWait"], "a caller waits for the brake, not on the clock")
	var sum time.Duration
	for _, bucket := range healBucketNames {
		sum += tm.ByCallers.Ns[bucket]
	}
	assert.Equal(t, tm.ByCallers.Total, sum)
}
