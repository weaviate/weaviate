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
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// The members the healing keeps of the postings it read (growHeal.kept), with
// their scan codes, are let go once the backlog is empty, as the blocks kept
// for the next ones are (letGoOfBlocks): an index healed to the end keeps
// none. While recent vectors wait it keeps them, and the most it kept stays
// counted. A burst healed to the end leaves none, and so does the next one,
// which keeps them again first.
func TestPersistentHealKeptLetGoWhenHealed(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total, more = persistentBase + 400, 200
	f := newHealFixture(t, total+more, healConfig{}, func(cfg *PersistentConfig) {
		cfg.noMaintenance = true
	})
	f.add(t, 0, total)
	for burst, at := range []string{"the first burst", "the next burst"} {
		worked, err := f.index.healStep(ctx)
		require.NoError(t, err, at)
		require.True(t, worked, at)
		stats, _ := f.index.healStats()
		require.Positive(t, stats.RecentVectors, at)
		require.Positive(t, stats.KeptPostings, "%s: the members of the postings read are kept while recent vectors wait", at)
		require.Positive(t, stats.KeptBytes, at)

		stats = f.healed(t, at)
		require.Zero(t, stats.KeptPostings, "%s: postings kept once healed, %d bytes", at, stats.KeptBytes)
		require.Zero(t, stats.KeptBytes, at)
		require.Positive(t, stats.KeptPeakBytes, "%s: the most kept stays counted", at)
		if burst == 0 {
			f.add(t, total, total+more)
		}
	}
}

// distsReads counts, by doc id, the reads of the distances of the edges from
// their bucket by the blocks (healConfig.distsRead).
type distsReads struct {
	mu sync.Mutex
	by map[uint64]int
}

func (r *distsReads) read(docID uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.by[docID]++
}

// take returns the reads counted since the last take, and forgets them.
func (r *distsReads) take() map[uint64]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	by := r.by
	r.by = map[uint64]int{}
	return by
}

// The distances of the lists the blocks take are read from their bucket once
// a doc at most while the healing has a backlog, as in an import, where the
// blocks take the list of a member as often as they cross its posting: those
// a write gives a doc are kept in memory as it writes them (growHeal.dists),
// and those read are kept once read. The inserts come between the steps of
// the healing, which never runs out of recent vectors until the end, and the
// rows of edges are written as they go, as those of a large index are. The
// docs inserted, whose rows were written while their vectors were recent, are
// never read from the bucket; those of the base, once at most. Every read from
// memory is checked against the bucket (verifyDists).
func TestPersistentHealDistsReadOnce(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const rounds, round, steps = 12, 40, 3
	const total = persistentBase + rounds*round
	reads := &distsReads{by: map[uint64]int{}}
	f := newHealFixture(t, total, healConfig{distsRead: reads.read}, func(cfg *PersistentConfig) {
		cfg.noMaintenance = true
		cfg.pendingBudget = 32 << 10
	})
	f.add(t, 0, persistentBase)
	for r := range rounds {
		from := persistentBase + r*round
		f.add(t, from, from+round)
		for range steps {
			_, err := f.index.healStep(ctx)
			require.NoError(t, err)
		}
		stats, _ := f.index.healStats()
		require.Positive(t, stats.RecentVectors, "round %d: the backlog has to last to the end", r)
	}
	stats := f.healed(t, "healed")
	read := reads.take()
	var again int
	for docID, n := range read {
		require.Less(t, docID, uint64(persistentBase), "doc %d inserted read from the bucket", docID)
		again += n - 1
	}
	t.Logf("lists taken %d, from memory %d, read from the bucket %d of %d docs, again %d",
		stats.ListsTaken, stats.DistsKept.N, stats.DistsRead.N, len(read), again)
	require.Zero(t, again, "distances read from the bucket again")
	require.Greater(t, stats.DistsKept.N, int64(total), "the test wants lists taken more than once")
	require.Equal(t, stats.DistsKept.N, stats.DistsVerified)
}

// The distances kept in memory are let go once the backlog is empty, as the
// blocks kept for the next ones are (letGoOfBlocks): an index healed to the
// end keeps none, and the most it kept stays counted. While recent vectors
// wait it keeps them. A burst healed to the end leaves none, and so does the
// next one, which keeps them again first.
func TestPersistentHealDistsLetGoWhenHealed(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total, more = persistentBase + 400, 200
	f := newHealFixture(t, total+more, healConfig{}, func(cfg *PersistentConfig) {
		cfg.noMaintenance = true
	})
	f.add(t, 0, total)
	for burst, at := range []string{"the first burst", "the next burst"} {
		worked, err := f.index.healStep(ctx)
		require.NoError(t, err, at)
		require.True(t, worked, at)
		stats, _ := f.index.healStats()
		require.Positive(t, stats.RecentVectors, at)
		require.Positive(t, stats.DistsBytes, "%s: the distances are kept while recent vectors wait", at)

		stats = f.healed(t, at)
		require.Zero(t, stats.DistsBytes, "%s: distances kept once healed", at)
		require.Positive(t, stats.DistsPeakBytes, "%s: the most kept stays counted", at)
		require.EqualValues(t, burst+1, stats.LetGoes, "%s: the backlog emptied once a burst", at)
		if burst == 0 {
			f.add(t, total, total+more)
		}
	}
}

// An index that opens in the middle of an import, with recent vectors, keeps
// no distance in memory: its blocks read those of each doc from the bucket the
// first time they take its list, once at most, and keep them, as do the writes
// of the inserts that come after. Every read from memory is checked against
// the bucket (verifyDists).
func TestPersistentHealDistsAfterRestart(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const rounds, round, steps = 12, 40, 3
	const total = persistentBase + rounds*round
	reads := &distsReads{by: map[uint64]int{}}
	f := newHealFixture(t, total, healConfig{distsRead: reads.read}, func(cfg *PersistentConfig) {
		cfg.noMaintenance = true
		cfg.pendingBudget = 32 << 10
	})
	f.add(t, 0, persistentBase)
	for r := range rounds {
		if r == rounds/2 {
			f.restart(t)
			stats, _ := f.index.healStats()
			require.Positive(t, stats.RecentVectors, "the restart has to come with recent vectors")
			require.Zero(t, stats.DistsBytes, "distances in memory at the opening")
			reads.take()
		}
		from := persistentBase + r*round
		f.add(t, from, from+round)
		for range steps {
			_, err := f.index.healStep(ctx)
			require.NoError(t, err)
		}
		stats, _ := f.index.healStats()
		require.Positive(t, stats.RecentVectors, "round %d: the backlog has to last to the end", r)
	}
	stats := f.healed(t, "healed")
	read := reads.take()
	require.NotEmpty(t, read, "the docs written before the restart are read from their bucket")
	for docID, n := range read {
		require.Equal(t, 1, n, "the distances of doc %d read from their bucket", docID)
		require.Less(t, docID, uint64(persistentBase+rounds/2*round), "doc %d inserted after the restart read from the bucket", docID)
	}
	require.Greater(t, stats.DistsKept.N, int64(len(read)), "the test wants lists taken more than once")
	require.Equal(t, stats.DistsKept.N, stats.DistsVerified)
}

// A doc the cleanup takes out leaves no distance in memory, nor do those of
// the docs whose lists it changes stay as they were: memory has what the
// bucket has, or nothing (grow_heal_dists.go). In the middle of an import,
// with the distances of old docs in memory, some of them are deleted and the
// cleanup takes them out; their doc ids are given to new vectors, and the
// import goes on to the end. Every read from memory is checked against the
// bucket (verifyDists).
func TestPersistentHealDistsOfDocsTakenOut(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const rounds, round, steps, victims = 12, 40, 3, 6
	const total = persistentBase + rounds*round
	f := newHealFixture(t, total, healConfig{}, func(cfg *PersistentConfig) {
		cfg.noMaintenance = true
		cfg.pendingBudget = 32 << 10
	})
	f.add(t, 0, persistentBase)
	inMemory := func(docID uint64) bool {
		f.index.mu.RLock()
		defer f.index.mu.RUnlock()
		d := f.index.g.heal.dists.Load()
		if d == nil {
			return false
		}
		_, found := d.get(docID, nil)
		return found
	}
	for r := range rounds {
		if r == rounds/2 {
			var gone []uint64
			for docID := uint64(0); docID < persistentBase && len(gone) < victims; docID++ {
				if inMemory(docID) {
					gone = append(gone, docID)
				}
			}
			require.Len(t, gone, victims, "old docs with their distances in memory")
			require.NoError(t, f.index.Delete(gone...))
			require.NoError(t, f.index.clean(ctx))
			require.Zero(t, f.marked())
			stats, _ := f.index.healStats()
			require.Positive(t, stats.DistsBytes, "the distances are kept while recent vectors wait")
			for _, docID := range gone {
				require.False(t, inMemory(docID), "doc %d taken out has distances in memory", docID)
			}
			// Their doc ids, given to new vectors next to where they were.
			given := make([][]float32, len(gone))
			for i, docID := range gone {
				given[i] = near(f.vectors[docID], 1, docID+1000)[0]
			}
			require.NoError(t, f.index.AddBatch(ctx, gone, given))
		}
		from := persistentBase + r*round
		f.add(t, from, from+round)
		for range steps {
			_, err := f.index.healStep(ctx)
			require.NoError(t, err)
		}
		stats, _ := f.index.healStats()
		require.Positive(t, stats.RecentVectors, "round %d: the backlog has to last to the end", r)
	}
	stats := f.healed(t, "healed")
	require.Positive(t, stats.DistsKept.N)
	require.Equal(t, stats.DistsKept.N, stats.DistsVerified)
}
