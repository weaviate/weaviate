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
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// A large delete whose cleanup merges several postings, through the index,
// with the brake at its default B, of a few: the cleanup never waits for the
// brake, since it runs with the locks the workers, and the callers that help,
// need to heal the backlog (the user's order of 3 December). The members the
// merges make recent again count in the backlog at once, past B; a caller
// that comes then is held until the backlog is under B, and the backlog falls
// back under B. Nothing blocks. By journey: workers in the background, held
// while the cleanup runs and the caller comes; and nothing in the background,
// where the caller crosses blocks itself until there is room.
func TestPersistentHealMergesPastTheBrakeWithNoWait(t *testing.T) {
	t.Parallel()
	const total = brakeBase + 12
	tests := []struct {
		name string
		// held has workers in the background, held before they apply.
		held bool
	}{
		{name: "workers in the background, held", held: true},
		{name: "nothing in the background: the caller crosses in line"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx := concurrentCtx()
			var (
				f       *persistentFixture
				workers *heldWorkers
			)
			if test.held {
				f, workers = newHeldFixture(t, total)
				defer func() {
					if workers.held.Load() {
						workers.let()
					}
				}()
			} else {
				f = newHealFixture(t, total, healConfig{}, func(cfg *PersistentConfig) { cfg.BaseSize = brakeBase })
				f.add(t, 0, brakeBase)
			}
			before, on := f.index.healStats()
			require.True(t, on)
			require.Zero(t, before.RecentVectors, "the base is old")

			// Two of every five vectors of the base go: the delete and the
			// cleanup it brings end, with the workers held.
			var gone []uint64
			for docID := uint64(0); docID < brakeBase; docID += 5 {
				gone = append(gone, docID, docID+1)
			}
			f.index.mu.RLock()
			merged := f.index.g.cleaned.Merges
			f.index.mu.RUnlock()
			cleaned := make(chan error, 1)
			enterrors.GoWrapper(func() {
				if err := f.index.Delete(gone...); err != nil {
					cleaned <- err
					return
				}
				cleaned <- f.index.clean(ctx)
			}, testLogger())
			select {
			case err := <-cleaned:
				require.NoError(t, err)
			case <-time.After(time.Minute):
				require.Fail(t, "the delete and its cleanup waited")
			}
			f.index.mu.RLock()
			merged = f.index.g.cleaned.Merges - merged
			f.index.mu.RUnlock()
			require.GreaterOrEqual(t, merged, 2, "several merges")
			stats, _ := f.index.healStats()
			require.Positive(t, stats.Requeued-before.Requeued, "members made recent again")
			require.Equal(t, int(stats.Requeued-before.Requeued), stats.RecentVectors,
				"every member made recent again counts in the backlog")
			require.Greater(t, stats.BrakeBacklog, stats.BrakeCap, "the merges took the backlog past B")
			require.Positive(t, stats.BrakeMergesPastB-before.BrakeMergesPastB)
			t.Logf("%d merges, %d of them past B, made %d members recent again: a backlog of %d with B %d",
				merged, stats.BrakeMergesPastB-before.BrakeMergesPastB, stats.Requeued-before.Requeued,
				stats.BrakeBacklog, stats.BrakeCap)

			// A caller comes: it is let in only once the backlog is under B.
			added := make(chan error, 1)
			enterrors.GoWrapper(func() {
				added <- f.index.AddBatch(ctx, sequentialIDs(total-brakeBase, brakeBase), f.vectors[brakeBase:total])
			}, testLogger())
			if test.held {
				select {
				case err := <-added:
					require.Failf(t, "the caller came in with the backlog past B", "%v", err)
				case <-time.After(200 * time.Millisecond):
				}
				for id := uint64(brakeBase); id < total; id++ {
					require.False(t, f.index.ContainsDoc(id), "doc %d came in with the backlog past B", id)
				}
				workers.let()
			}
			select {
			case err := <-added:
				require.NoError(t, err)
			case <-time.After(time.Minute):
				require.Fail(t, "the caller never came in")
			}
			if test.held {
				// The workers heal it all.
				require.Eventually(t, func() bool {
					stats, _ := f.index.healStats()
					return stats.BrakeBacklog < stats.BrakeCap
				}, time.Minute, time.Millisecond, "the backlog falls under B")
			}
			stats, _ = f.index.healStats()
			assert.Positive(t, stats.BrakeWaits-before.BrakeWaits, "the caller waited")
			if !test.held {
				// Nobody else heals: the caller crossed blocks until the backlog
				// was under B, a window at a time, and what it let in left it at
				// B at most.
				assert.Positive(t, stats.BrakeHelped-before.BrakeHelped, "the caller crossed blocks itself")
				assert.LessOrEqual(t, stats.BrakeBacklog, stats.BrakeCap, "the backlog is back at B at most")
			}
			assert.Zero(t, stats.BrakeOver, "arrivals that left more recent vectors than B, but for what the merges "+
				"brought")
			assert.Zero(t, stats.BrakeGaveWay)
			assert.Zero(t, stats.BrakeAdmitted)

			require.NoError(t, f.index.Settle(persistentCtx()))
			stats, _ = f.index.healStats()
			require.Zero(t, stats.RecentVectors)
			assert.Equal(t, stats.Requeued, stats.RequeuedHealed, "every member made recent again became old")
			f.healChecked(t, "settled")
			deleted := make(map[uint64]bool, len(gone))
			for _, id := range gone {
				deleted[id] = true
			}
			for id := range uint64(total) {
				require.Equal(t, !deleted[id], f.index.ContainsDoc(id), "doc %d", id)
			}
		})
	}
}

// The same large delete with the ingest full: callers add without a pause,
// held at B, while the cleanup merges, and the workers heal in the
// background. The members the merges made recent again go first (the user's
// order of 3 December): they are in the backlog at once, the callers are held
// until it is under B, and the seeds take their postings first
// (growHeal.seedBefore). They are all healed while the callers still wait to
// add, never after the ingest ends, and the ingest goes on after them; the
// brake takes nobody in past B.
func TestPersistentHealMergedVectorsDrainWithTheIngestFull(t *testing.T) {
	t.Parallel()
	ctx := concurrentCtx()
	const total = brakeBase + 4000
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.BaseSize = brakeBase
		cfg.blockHeal = &healConfig{brakeEvery: 2, workers: 2}
	})
	f.add(t, 0, brakeBase)

	var stop atomic.Bool
	var added atomic.Int64
	added.Store(brakeBase)
	adding := make(chan error, 1)
	enterrors.GoWrapper(func() {
		for from := brakeBase; from < total && !stop.Load(); from += 10 {
			to := min(from+10, total)
			if err := f.index.AddBatch(ctx, sequentialIDs(to-from, uint64(from)), f.vectors[from:to]); err != nil {
				adding <- errors.Wrapf(err, "add docs [%d, %d)", from, to)
				return
			}
			added.Store(int64(to))
		}
		adding <- nil
	}, testLogger())
	defer stop.Store(true)
	require.Eventually(t, func() bool {
		stats, _ := f.index.healStats()
		return stats.BrakeWaits > 0
	}, time.Minute, time.Millisecond, "the ingest reaches B")

	before, _ := f.index.healStats()
	var gone []uint64
	for docID := uint64(0); docID < brakeBase; docID += 5 {
		gone = append(gone, docID, docID+1)
	}
	f.index.mu.RLock()
	merged := f.index.g.cleaned.Merges
	f.index.mu.RUnlock()
	cleaned := make(chan error, 1)
	enterrors.GoWrapper(func() {
		if err := f.index.Delete(gone...); err != nil {
			cleaned <- err
			return
		}
		cleaned <- f.index.clean(ctx)
	}, testLogger())
	select {
	case err := <-cleaned:
		require.NoError(t, err)
	case <-time.After(time.Minute):
		require.Fail(t, "the delete and its cleanup waited")
	}
	f.index.mu.RLock()
	merged = f.index.g.cleaned.Merges - merged
	f.index.mu.RUnlock()
	require.GreaterOrEqual(t, merged, 2, "several merges")
	stats, _ := f.index.healStats()
	requeued := stats.Requeued - before.Requeued
	require.Positive(t, requeued, "members made recent again")
	at := added.Load()

	// They are all healed with the callers still there, held at B.
	require.Eventually(t, func() bool {
		stats, _ := f.index.healStats()
		return stats.RequeuedHealed-before.RequeuedHealed >= requeued
	}, time.Minute, time.Millisecond, "every member made recent again is healed")
	healed := added.Load()
	select {
	case err := <-adding:
		require.NoError(t, err)
		require.Fail(t, "the arrivals ran out before the members made recent again were healed")
	default:
	}
	// And the ingest goes on after them: a wait is counted when it ends.
	require.Eventually(t, func() bool { return added.Load() > healed }, time.Minute, time.Millisecond,
		"the ingest goes on")
	stats, _ = f.index.healStats()
	assert.Greater(t, stats.BrakeWaits, before.BrakeWaits, "the callers were held at B meanwhile")
	t.Logf("%d merges made %d members recent again with B %d: %d vectors were in when the cleanup ended, %d when "+
		"they were all healed", merged, requeued, stats.BrakeCap, at-brakeBase, healed-brakeBase)

	stop.Store(true)
	require.NoError(t, <-adding)
	stats, _ = f.index.healStats()
	assert.Zero(t, stats.BrakeOver, "arrivals that left more recent vectors than B, but for what the merges brought")
	assert.Zero(t, stats.BrakeGaveWay)
	assert.Zero(t, stats.BrakeAdmitted)
	require.NoError(t, f.index.Settle(persistentCtx()))
	stats, _ = f.index.healStats()
	require.Zero(t, stats.RecentVectors)
	f.healChecked(t, "settled")
	deleted := make(map[uint64]bool, len(gone))
	for _, id := range gone {
		deleted[id] = true
	}
	for id := range uint64(added.Load()) {
		require.Equal(t, !deleted[id], f.index.ContainsDoc(id), "doc %d", id)
	}
}
