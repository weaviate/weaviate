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
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newVotesFixture opens an empty index that heals by the form that worked,
// with a base of the given size and nothing in the background, and with no
// brake unless the config asks for one: the tests cross its blocks
// themselves.
func newVotesFixture(t *testing.T, n, base int, heal healConfig) *persistentFixture {
	t.Helper()
	if heal.brakeEvery == 0 {
		heal.brakeEvery = -1
	}
	return newHealFixture(t, n, heal, func(cfg *PersistentConfig) { cfg.BaseSize = base })
}

// exactLists checks the lists of the vectors the view holds from doc id from
// on: every distance is the exact one, nearest first, at most as many as a
// list holds, and no edge leads to a vector of its own posting or to one the
// index does not hold. Of the vectors a test added past those of the fixture
// it checks none, and no distance to them.
func (f *persistentFixture) exactLists(t *testing.T, at string, view healView, from uint64) {
	t.Helper()
	limit := f.index.g.meta.Neighbors
	for docID, edges := range view.edges {
		if docID < from || docID >= uint64(len(f.normalized)) {
			continue
		}
		require.LessOrEqual(t, len(edges), limit, "%s: doc %d", at, docID)
		require.True(t, slices.IsSorted(view.dists[docID]), "%s: doc %d, nearest first: %v", at, docID, view.dists[docID])
		for i, u := range edges {
			require.True(t, f.index.ContainsDoc(uint64(u)), "%s: doc %d has an edge to doc %d, which is not held", at, docID, u)
			require.NotEqual(t, view.posting[docID], view.posting[uint64(u)], "%s: doc %d has an edge to doc %d, of its posting",
				at, docID, u)
			if int(u) >= len(f.normalized) {
				continue
			}
			dist, err := f.provider.SingleDist(f.normalized[docID], f.normalized[u])
			require.NoError(t, err)
			require.InDelta(t, dist, view.dists[docID][i], 1e-5, "%s: the distance of the edge from doc %d to doc %d", at,
				docID, u)
		}
	}
}

// The form that worked heals every arrival to the end: the blocks of the
// seeds by their votes, crossing by code into deposits that are read exactly
// only when their posting settles, the threshold 0, and the completion of the
// badly covered. Every posting settles only after a block of its own whose
// pairs put no entry at all, or with nobody left to cross with. Every list of
// an arrival is then exact, nearest first, of vectors of other postings; the
// old lists that took an arrival keep it at its exact distance; and nothing is
// left in memory.
func TestPersistentHealsByVotes(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 150
	const total = base + arrivals
	// At this size every block of the threshold 0 puts entries, and a posting
	// settles once it has crossed with every other: the stop rule settles none
	// by itself. A cap of one posting a seed, and a threshold nothing reaches,
	// settle postings before that, whose vectors are then completed.
	tests := []struct {
		name string
		heal healConfig
		// early tells that the postings settle before they crossed with every
		// other, and byRule that the rule settles them.
		early, byRule bool
	}{
		{name: "the defaults, blocks of 16 over fewer postings"},
		{name: "blocks of 2", heal: healConfig{blockPostings: 2}},
		{name: "blocks of 2, one posting a seed at most", heal: healConfig{blockPostings: 2, maxPairs: 1}, early: true},
		{name: "blocks of 3, a threshold nothing reaches", heal: healConfig{blockPostings: 3, threshold: 1e9}, early: true, byRule: true},
		{name: "exact, with no deposit nor completion", heal: healConfig{deposit: -1, completeNearest: -1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var (
				mu      sync.Mutex
				bySeeds []int
			)
			heal := test.heal
			heal.settled = func(entered, recent, pairs int, threshold float64) bool {
				settled := healSettled(entered, recent, pairs, threshold)
				if settled {
					mu.Lock()
					bySeeds = append(bySeeds, entered)
					mu.Unlock()
				}
				return settled
			}
			f := newVotesFixture(t, total, base, heal)
			f.add(t, 0, total)
			before := f.healView(t)
			stats := f.healed(t, "healed")
			assert.Zero(t, stats.Deposits, "deposits left")
			assert.Zero(t, stats.KeptEstimators, "estimators left")
			assert.Zero(t, stats.CompletionsWaiting, "completions left")
			assert.EqualValues(t, arrivals, stats.SettledVectors)
			if test.heal.threshold == 0 {
				for _, entered := range bySeeds {
					require.Zero(t, entered, "a seed settled by a block whose pairs put %d entries", entered)
				}
			}
			assert.Equal(t, test.byRule, len(bySeeds) > 0, "postings settled by the rule: %d", len(bySeeds))
			assert.Positive(t, stats.VoteRecounts, "the seeds counted their votes")
			assert.Positive(t, stats.VoteFirstHop)
			assert.Positive(t, stats.EnteredRecent, "deposits, or the nearest of recent vectors, took offers")
			assert.Positive(t, stats.EnteredOld, "old lists took inverse edges")
			if test.heal.deposit < 0 {
				assert.Zero(t, stats.SettleReads, "no deposit")
				assert.Zero(t, stats.CompleteChecked, "no completion")
				assert.Zero(t, stats.InverseReads)
			} else {
				assert.Positive(t, stats.SettleReads, "the deposits were read exactly")
				assert.Positive(t, stats.CompleteChecked, "the vectors of the postings settled were checked")
			}
			if test.early {
				assert.Positive(t, stats.CompleteBad, "vectors of postings that settled before they crossed every other")
				assert.Positive(t, stats.Completions)
				assert.Positive(t, stats.CompleteEntered)
			} else {
				assert.Zero(t, stats.CompleteBad, "every posting crossed with every other, or none is completed")
			}
			t.Logf("%d blocks, %d dropped; %d recounts of votes (%d and %d entries, %d rows), %d seeds waited; %d settled, "+
				"%d by the rule; %d entries (%d into deposits, %d into old lists after %d exact reads), %d exact reads at "+
				"the settling; %d vectors checked for completion, %d badly covered, %d completions, %d entries", stats.Blocks,
				stats.BlocksAborted, stats.VoteRecounts, stats.VoteFirstHop, stats.VoteSecondHop, stats.VoteRows.N,
				stats.VoteWaits, stats.Settled, len(bySeeds), stats.Entered, stats.EnteredRecent, stats.EnteredOld,
				stats.InverseReads, stats.SettleReads, stats.CompleteChecked, stats.CompleteBad, stats.Completions,
				stats.CompleteEntered)

			after := f.healView(t)
			require.Equal(t, before.posting, after.posting, "no vector moves")
			require.Empty(t, after.state, "every vector is old, with no hole")
			f.exactLists(t, "healed", after, base)
			assert.Positive(t, f.inverseExact(t, "healed", after, base), "inverse edges the old vectors took")
			assert.Greater(t, f.recall(t, total, 10, nil), 0.8)
		})
	}
}

// inverseExact checks the entries the lists of the vectors under doc id base
// took of those from base on: each at its exact distance, of another posting.
// It tells how many there are.
func (f *persistentFixture) inverseExact(t *testing.T, at string, view healView, base uint64) int {
	t.Helper()
	entered := 0
	for u := range base {
		for i, x := range view.edges[u] {
			if uint64(x) < base {
				continue
			}
			entered++
			require.NotEqual(t, view.posting[u], view.posting[uint64(x)], "%s: doc %d took doc %d, of its posting", at, u, x)
			dist, err := f.provider.SingleDist(f.normalized[u], f.normalized[x])
			require.NoError(t, err)
			require.InDelta(t, dist, view.dists[u][i], 1e-5, "%s: the inverse edge from doc %d to doc %d", at, u, x)
		}
	}
	return entered
}

// The first crossing of a recent vector by code: its provisional list and its
// notices go, its list is written empty, and what is offered to it waits in
// its deposit, by code, with its estimator kept. Nothing is read exactly for
// it until its posting settles; an old list that takes it keeps it at its
// exact distance.
func TestPersistentHealVotesFirstCrossing(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 120
	const total = base + arrivals
	f := newVotesFixture(t, total, base, healConfig{})
	f.add(t, 0, total)
	before := f.healView(t)
	worked, err := f.index.healStep(persistentCtx())
	require.NoError(t, err)
	require.True(t, worked)
	f.healChecked(t, "after a block")
	stats, _ := f.index.healStats()
	require.EqualValues(t, 1, stats.Blocks)
	require.Zero(t, stats.Settled, "no posting settles by its first block: it put entries")
	require.Positive(t, stats.Deposits)
	require.Equal(t, stats.Deposits, stats.KeptEstimators, "every recent vector that crossed keeps its estimator")
	require.Zero(t, stats.SettleReads)
	require.Equal(t, arrivals, stats.RecentVectors)

	after := f.healView(t)
	h := f.index.g.heal
	crossed := 0
	for docID := uint64(base); docID < total; docID++ {
		r := h.recents[uint32(docID)]
		require.NotNil(t, r, "doc %d is recent", docID)
		if r.dep == nil {
			require.Equal(t, before.edges[docID], after.edges[docID], "doc %d did not cross: its provisional list", docID)
			continue
		}
		crossed++
		require.Empty(t, after.edges[docID], "doc %d crossed by code: its list is empty until it settles", docID)
		require.Nil(t, r.left, "doc %d left its notices", docID)
		require.NotNil(t, r.est)
		require.Len(t, r.vec, f.index.g.meta.Dims)
		require.LessOrEqual(t, len(r.dep.ids), f.index.g.heal.cfg.deposit)
	}
	require.Positive(t, crossed)
	assert.Positive(t, f.inverseExact(t, "after a block", after, base), "old lists that took an offer by code")
	f.healed(t, "healed")
}

// An index that heals by votes stops in the middle and comes back with what
// was written: the lists of the blocks applied, the vectors that were recent,
// recent, and their deposits gone with what else was only in memory; the
// recent vectors that had crossed have their empty lists, and start again from
// nothing. It heals to the end from there.
func TestPersistentHealVotesRestartsInTheMiddle(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 120
	const total = base + arrivals
	f := newVotesFixture(t, total, base, healConfig{})
	f.add(t, 0, total)
	for block := range 2 {
		worked, err := f.index.healStep(persistentCtx())
		require.NoError(t, err)
		require.True(t, worked, "block %d", block)
	}
	stats, _ := f.index.healStats()
	require.Positive(t, stats.Deposits, "deposits half full")
	view := f.healView(t)

	f.restart(t)
	f.covered(t, "restarted")
	f.healChecked(t, "restarted")
	again := f.healView(t)
	require.Equal(t, view.edges, again.edges)
	require.Equal(t, view.dists, again.dists)
	require.Equal(t, view.state, again.state)
	opened, _ := f.index.healStats()
	assert.Equal(t, stats.RecentVectors, opened.RecentVectors)
	assert.Zero(t, opened.Deposits, "the deposits are not kept")
	assert.Zero(t, opened.KeptEstimators)
	f.healed(t, "healed after the restart")
	f.exactLists(t, "healed after the restart", f.healView(t), base)
	assert.Greater(t, f.recall(t, total, 10, nil), 0.8)
}
