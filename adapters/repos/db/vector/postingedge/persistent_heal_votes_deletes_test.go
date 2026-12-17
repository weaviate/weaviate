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
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// depositsHolding returns the doc ids the deposits of the recent vectors hold,
// each once, those of the given posting's recent vectors aside, lowest first.
func depositsHolding(h *growHeal, aside uint32) []uint64 {
	var out []uint64
	for v, r := range h.recents {
		if r.dep == nil || h.g.st.side.postingOf[v] == aside {
			continue
		}
		for _, u := range r.dep.ids {
			if !slices.Contains(out, uint64(u)) {
				out = append(out, uint64(u))
			}
		}
	}
	slices.Sort(out)
	return out
}

// Deletes, splits and arrivals between the crossing of a block of the votes
// and its apply, with the deposits half full: a block crossed before has left
// what it offered recent vectors in their deposits. A block the index changed
// under is dropped whole, and its postings are crossed again as they are:
// when one of its members was marked deleted, when the cleanup took vectors
// out, those the deposits of other recent vectors hold among them, which
// leave the deposits, when the cleanup merged what was left of its seed, when
// its seed was split. A vector that arrives in its seed does not drop it: the
// block is applied, and the seed, which has changed, is neither settled nor
// noted as crossed. The index is whole after each, and heals to the end.
func TestPersistentHealVotesNextToDeletesAndSplits(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const base, arrivals = 900, 120
	const total = base + arrivals
	members := func(f *persistentFixture, p uint32, recent bool) []uint64 {
		g := f.index.g
		var out []uint64
		for docID := range g.live {
			if g.holds(uint64(docID)) && g.st.side.postingOf[docID] == p &&
				(g.heal.state[docID]&healRecentBit != 0) == recent {
				out = append(out, uint64(docID))
			}
		}
		return out
	}
	arrive := func(t *testing.T, f *persistentFixture, next uint64, like []uint64) {
		more := make([][]float32, len(like))
		for i, docID := range like {
			more[i] = near(f.vectors[docID], 1, next+uint64(i))[0]
		}
		require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(len(more), next), more))
	}
	tests := []struct {
		name    string
		between func(t *testing.T, f *persistentFixture, seed uint32) uint64
		check   func(t *testing.T, f *persistentFixture, seed uint32, docID uint64)
		aborted bool
	}{
		{
			name: "an old member is marked deleted", aborted: true,
			between: func(t *testing.T, f *persistentFixture, seed uint32) uint64 {
				victim := members(f, seed, false)[0]
				require.NoError(t, f.index.Delete(victim))
				return victim
			},
		},
		{
			name: "a recent member is marked deleted", aborted: true,
			between: func(t *testing.T, f *persistentFixture, seed uint32) uint64 {
				victim := members(f, seed, true)[0]
				require.NoError(t, f.index.Delete(victim))
				return victim
			},
			check: func(t *testing.T, f *persistentFixture, _ uint32, victim uint64) {
				require.Zero(t, f.index.g.heal.state[victim], "a recent vector that is marked deleted is old at once")
				require.Nil(t, f.index.g.heal.recents[uint32(victim)], "and keeps no deposit")
			},
		},
		{
			name: "the cleanup takes out vectors the deposits hold", aborted: true,
			between: func(t *testing.T, f *persistentFixture, seed uint32) uint64 {
				held := depositsHolding(f.index.g.heal, seed)
				require.GreaterOrEqual(t, len(held), 3, "vectors in the deposits of recent vectors outside the seed")
				victims := []uint64{held[0], held[len(held)/2], members(f, seed, false)[0]}
				require.NoError(t, f.index.Delete(victims...))
				require.NoError(t, f.index.clean(ctx))
				require.Zero(t, f.marked())
				return held[0]
			},
			check: func(t *testing.T, f *persistentFixture, seed uint32, gone uint64) {
				require.False(t, f.index.g.live[gone], "doc %d was taken out", gone)
				require.NotContains(t, depositsHolding(f.index.g.heal, seed), gone, "a deposit holds doc %d, which left", gone)
			},
		},
		{
			name: "the cleanup merges what is left of the seed into another posting", aborted: true,
			between: func(t *testing.T, f *persistentFixture, seed uint32) uint64 {
				recent := members(f, seed, true)[0]
				require.NoError(t, f.index.Delete(members(f, seed, false)...))
				require.NoError(t, f.index.clean(ctx))
				return recent
			},
			check: func(t *testing.T, f *persistentFixture, seed uint32, recent uint64) {
				g := f.index.g
				require.Positive(t, g.cleaned.Merges, "postings merged")
				require.True(t, g.retired[seed], "the seed is retired")
				into := g.st.side.postingOf[recent]
				require.NotEqual(t, seed, into)
				require.EqualValues(t, healRecentBit, g.heal.state[recent], "a recent vector that moved is still recent")
				hp := g.heal.postings[into]
				require.NotNil(t, hp, "the posting that received recent vectors is open")
				require.Empty(t, hp.crossed, "and has crossed with nobody since")
			},
		},
		{
			name: "the seed is split", aborted: true,
			between: func(t *testing.T, f *persistentFixture, seed uint32) uint64 {
				g := f.index.g
				old := members(f, seed, false)
				next := uint64(total)
				for round := 0; !g.retired[seed]; round++ {
					require.Less(t, round, 40, "the seed does not split")
					like := make([]uint64, 10)
					for i := range like {
						like[i] = old[(10*round+i)%len(old)]
					}
					arrive(t, f, next, like)
					next += uint64(len(like))
				}
				return 0
			},
		},
		{
			name: "a vector arrives in the seed",
			between: func(t *testing.T, f *persistentFixture, seed uint32) uint64 {
				g := f.index.g
				old := members(f, seed, false)
				for try := range uint64(8) {
					require.Less(t, int(g.size[seed])+1, g.meta.Threshold, "room in the seed")
					docID := total + try
					arrive(t, f, docID, old[try:try+1])
					if g.st.side.postingOf[docID] == seed {
						return docID
					}
				}
				require.Fail(t, "no vector next to a member of the seed went to the seed")
				return 0
			},
			check: func(t *testing.T, f *persistentFixture, seed uint32, arrived uint64) {
				h := f.index.g.heal
				hp := h.postings[seed]
				require.NotNil(t, hp, "the seed is still open")
				require.Empty(t, hp.crossed, "what the block crossed is not noted of a posting that changed under it")
				require.False(t, hp.self)
				require.EqualValues(t, healRecentBit, h.state[arrived], "the vector that arrived is recent")
				require.Nil(t, h.recents[uint32(arrived)].dep, "and has not entered a crossing")
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			f := newVotesFixture(t, total, base, healConfig{})
			f.add(t, 0, total)
			p, h := f.index, f.index.g.heal
			// A block first: the deposits are half full.
			worked, err := p.healStep(ctx)
			require.NoError(t, err)
			require.True(t, worked)
			was, _ := p.healStats()
			require.Positive(t, was.Deposits)
			seed, hp := h.bestSeed(nil)
			require.NotNil(t, hp, "a seed")
			before := f.healView(t)
			var docID uint64
			write := func(do func() error) error {
				docID = test.between(t, f, seed)
				p.lockWrites()
				defer p.unlockWrites()
				p.mu.Lock()
				defer p.mu.Unlock()
				return do()
			}
			worked, err = h.run(ctx, healDirect, write)
			require.NoError(t, err)
			require.True(t, worked)
			stats, _ := p.healStats()
			if test.aborted {
				require.EqualValues(t, 1, stats.BlocksAborted-was.BlocksAborted, "the block was dropped")
				require.Equal(t, was.Blocks, stats.Blocks)
				if p.g.cleaned.Passes == 0 {
					after := f.healView(t)
					for docID, edges := range before.edges {
						require.Equal(t, edges, after.edges[docID], "the edges of doc %d", docID)
					}
				}
			} else {
				require.Equal(t, was.BlocksAborted, stats.BlocksAborted)
				require.EqualValues(t, 1, stats.Blocks-was.Blocks, "the block was applied")
			}
			if test.check != nil {
				test.check(t, f, seed, docID)
			}
			f.covered(t, "after the block")
			f.healChecked(t, "after the block")
			f.healed(t, "healed")
			f.exactLists(t, "healed", f.healView(t), base)
		})
	}
}

// The deposits of the recent vectors, which are only in memory, may hold a
// vector the cleanup then takes out, whose doc id is free to be given again:
// they lose it when it leaves. So with vectors that deposits hold taken out,
// and the doc id of one of them given to another vector: no deposit and no
// list holds a vector that left, and every edge to the doc id that was given
// again is an edge to the vector that has it now, at its distance.
func TestPersistentHealVotesForgetsTheVectorsThatLeave(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const base, arrivals = 900, 90
	const total = base + arrivals
	f := newVotesFixture(t, total, base, healConfig{blockPostings: 2})
	f.add(t, 0, total)
	for block := range 2 {
		worked, err := f.index.healStep(ctx)
		require.NoError(t, err)
		require.True(t, worked, "block %d", block)
	}
	h := f.index.g.heal
	held := depositsHolding(h, ^uint32(0))
	require.GreaterOrEqual(t, len(held), 6, "vectors the deposits hold")
	var leaving []uint64
	for i := 0; len(leaving) < 6; i++ {
		leaving = append(leaving, held[i*len(held)/6])
	}
	require.NoError(t, f.index.Delete(leaving...))
	require.NoError(t, f.index.clean(ctx))
	require.Zero(t, f.marked())
	for _, docID := range leaving {
		require.False(t, f.index.ContainsDoc(docID), "doc %d", docID)
		require.NotContains(t, depositsHolding(h, ^uint32(0)), docID, "a deposit holds doc %d, which left", docID)
	}
	f.covered(t, "with vectors gone")
	f.healChecked(t, "with vectors gone")
	stats, _ := f.index.healStats()
	require.Positive(t, stats.Deposits, "recent vectors that keep their deposits")

	reused := leaving[0]
	given := near(f.vectors[held[1]], 1, 11)
	require.NoError(t, f.index.AddBatch(ctx, []uint64{reused}, given))
	require.EqualValues(t, healRecentBit, h.state[reused], "the vector that has the doc id now is recent")
	now := distancer.Normalize(given[0])

	f.healed(t, "healed")
	view := f.healView(t)
	for docID, edges := range view.edges {
		for i, endpoint := range edges {
			require.NotContains(t, leaving[1:], uint64(endpoint), "doc %d has an edge to doc %d, which left", docID, endpoint)
			if uint64(endpoint) != reused || docID >= total {
				continue
			}
			dist, err := f.provider.SingleDist(f.normalized[docID], now)
			require.NoError(t, err)
			require.InDelta(t, dist, view.dists[docID][i], 1e-5, "the edge from doc %d to doc %d is at the distance of "+
				"the vector that has the doc id now", docID, reused)
		}
	}
}

// A recent vector that has not entered a crossing keeps the vectors it left
// a notice with (healRecent.left): its votes read them, and its first
// crossing takes its notices back by them. When the cleanup takes one of
// those out for good (growHeal.forget), the notices it held go, and so must
// its doc id from those lists: given again, it is another vector, which the
// recent vector never noticed, and whose posting its votes would count. Found
// next to the merge fix of the block-healing investigation.
func TestPersistentHealForgetsTheNoticedVectorsThatLeave(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const base, arrivals = 900, 60
	const total = base + arrivals
	f := newVotesFixture(t, total, base, healConfig{})
	f.add(t, 0, total)
	h := f.index.g.heal
	// A recent vector, and an old one of another posting it noticed.
	var recent uint32
	var noticed uint32
	found := false
	for docID := uint32(base); docID < total && !found; docID++ {
		r := h.recents[docID]
		if r == nil || r.entered() {
			continue
		}
		for _, u := range r.left {
			if u < base && h.state[u] == 0 {
				recent, noticed, found = docID, u, true
				break
			}
		}
	}
	require.True(t, found, "a recent vector with a notice left with an old one")
	require.NoError(t, f.index.Delete(uint64(noticed)))
	require.NoError(t, f.index.clean(ctx))
	require.False(t, f.index.ContainsDoc(uint64(noticed)), "doc %d was taken out", noticed)
	r := h.recents[recent]
	require.NotNil(t, r, "doc %d is still recent", recent)
	require.False(t, r.entered())
	assert.NotContains(t, r.left, noticed, "doc %d keeps doc %d, which left, among those it noticed", recent, noticed)

	// The doc id is given again, to a vector next to another one.
	require.NoError(t, f.index.AddBatch(ctx, []uint64{uint64(noticed)}, near(f.vectors[1], 1, 3)))
	f.healChecked(t, "the doc id given again")
	assert.NotContains(t, h.notices[noticed], recent)
	f.healed(t, "healed")
}

// The form that worked heals next to everything else, with its defaults but
// for the blocks, of 3: callers that add at once through the brake, deletes
// with the cleanup they bring, and queries, with workers crossing blocks of
// the votes and completions in the background. It ends with nothing left to
// heal, whole, and answering; and the backlog never passed B.
func TestPersistentHealsByVotesNextToEverything(t *testing.T) {
	t.Parallel()
	ctx := concurrentCtx()
	const total = brakeBase + 400
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.BaseSize = brakeBase
		cfg.blockHeal = &healConfig{workers: 4, blockPostings: 3, brakeEvery: 2}
	})
	f.add(t, 0, brakeBase)

	var gone sync.Map
	var stop atomic.Bool
	var searches atomic.Int64
	eg := enterrors.NewErrorGroupWrapper(testLogger())
	for reader := range 2 {
		eg.Go(func() error {
			for i := reader; !stop.Load(); i++ {
				ids, _, err := f.index.SearchByVector(ctx, f.queries[i%len(f.queries)], 10, nil, nil)
				if err != nil {
					return errors.Wrap(err, "search")
				}
				if len(ids) == 0 {
					return errors.New("a search returned nothing")
				}
				searches.Add(1)
				time.Sleep(readerPause)
			}
			return nil
		})
	}
	writers := enterrors.NewErrorGroupWrapper(testLogger())
	for writer := range 2 {
		writers.Go(func() error {
			for from := brakeBase + 20*writer; from < total; from += 40 {
				to := min(from+20, total)
				if err := f.index.AddBatch(ctx, sequentialIDs(to-from, uint64(from)), f.vectors[from:to]); err != nil {
					return errors.Wrapf(err, "add docs [%d, %d)", from, to)
				}
				for _, id := range []uint64{uint64(from), uint64(from-brakeBase) / 2} {
					if err := f.index.Delete(id); err != nil {
						return errors.Wrapf(err, "delete doc %d", id)
					}
					gone.Store(id, true)
				}
			}
			return nil
		})
	}
	require.NoError(t, writers.Wait())
	stop.Store(true)
	require.NoError(t, eg.Wait())
	assert.Positive(t, searches.Load())

	require.NoError(t, f.index.Settle(persistentCtx()))
	stats, on := f.index.healStats()
	require.True(t, on)
	require.Zero(t, stats.RecentVectors, "recent vectors left")
	require.Zero(t, stats.OpenPostings, "open postings left")
	require.Zero(t, stats.CompletionsWaiting, "completions left")
	assert.Zero(t, stats.BrakeOver, "arrivals that left more recent vectors than B")
	assert.Zero(t, stats.BrakeGaveWay)
	assert.Zero(t, stats.BrakeAdmitted)
	f.covered(t, "settled")
	f.healChecked(t, "settled")
	held := func(id uint64) bool {
		_, deleted := gone.Load(id)
		return !deleted
	}
	for id := range uint64(total) {
		require.Equal(t, held(id), f.index.ContainsDoc(id), "doc %d", id)
	}
	assert.Greater(t, f.recall(t, total, 10, held), 0.8)
	t.Logf("%d searches next to %d arrivals; %d blocks, %d dropped, %d seeds waited; %d settled, %d completions; "+
		"%d waits for the brake (B %d, the most %d), %d cleanups", searches.Load(), stats.Arrivals, stats.Blocks,
		stats.BlocksAborted, stats.VoteWaits, stats.Settled, stats.Completions, stats.BrakeWaits, stats.BrakeCap,
		stats.BrakeMostRecent, f.index.g.cleaned.Passes)

	f.restart(t)
	f.covered(t, "restarted")
	require.NoError(t, f.index.Settle(persistentCtx()))
	f.healChecked(t, "restarted")
	stats, _ = f.index.healStats()
	require.Zero(t, stats.RecentVectors, "recent vectors after the restart")
}
