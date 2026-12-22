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

// A process that dies in the middle of a pass leaves an index: nothing is
// lost and no edge dangles. A copy of the files is taken at the points of the
// apply of a block a process can die at: before its record is in the journal,
// where the block never happened; after it, with nothing handed to the store;
// and with half of its writes handed. Each opens as an index that holds every
// vector, with the lists of before the block or of after it, whole, and the
// recent vectors recent; and heals to the end from there.
func TestPersistentHealOpensWhatACrashLeft(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 80
	f := newHealFixture(t, total, healConfig{form: healFormCentroids, blockPostings: 2}, nil)
	f.add(t, 0, total)
	require.NoError(t, f.index.Flush())
	before := f.healView(t)

	type crash struct{ root, point string }
	var crashes []crash
	f.index.mu.Lock()
	f.index.g.journal.crash = func(point string, written int) {
		switch point {
		case "before its record", "after its record":
		case "after a write":
			if written != (len(f.index.g.journal.entries)+1)/2 {
				return
			}
		default:
			return
		}
		root := t.TempDir()
		require.NoError(t, os.CopyFS(root, os.DirFS(f.root)))
		crashes = append(crashes, crash{root: root, point: point})
	}
	f.index.mu.Unlock()
	worked, err := f.index.healStep(ctx)
	require.NoError(t, err)
	require.True(t, worked)
	f.index.mu.Lock()
	f.index.g.journal.crash = nil
	f.index.mu.Unlock()
	require.Len(t, crashes, 3, "the points of the apply of one block")
	stats, _ := f.index.healStats()
	require.EqualValues(t, 1, stats.Blocks)
	after := f.healView(t)
	require.NotEqual(t, before.edges, after.edges, "the block changed lists")

	for _, cr := range crashes {
		t.Run(cr.point, func(t *testing.T) {
			t.Parallel()
			c := f.openedAt(t, cr.root)
			defer func() {
				c.close(t)
				require.NoError(t, os.RemoveAll(cr.root))
			}()
			c.covered(t, cr.point)
			c.vectorsIntact(t, cr.point)
			c.healChecked(t, cr.point)
			for id := range uint64(total) {
				require.True(t, c.index.ContainsDoc(id), "doc %d", id)
			}
			want := after
			if cr.point == "before its record" {
				want = before
			}
			view := c.healView(t)
			require.Equal(t, want.edges, view.edges, "the lists of edges")
			require.Equal(t, want.dists, view.dists, "the distances of the edges")
			require.Equal(t, want.state, view.state, "who is recent")
			require.Equal(t, want.posting, view.posting)
			opened, on := c.index.healStats()
			require.True(t, on)
			require.Equal(t, len(want.state), opened.RecentVectors)
			for q, query := range f.queries[:6] {
				ids, _, err := c.index.SearchByVector(ctx, query, 10, nil, nil)
				require.NoError(t, err, "query %d", q)
				require.Len(t, ids, 10, "query %d", q)
			}
			c.healed(t, cr.point+", healed")
		})
	}
}

// Deletes, splits and arrivals between the crossing of a block and its
// apply. A block the index changed under is dropped whole, and its postings
// are crossed again as they are: when one of its members was marked deleted,
// when the cleanup took vectors out, when its seed was split. A vector that
// arrives in one of its postings does not drop it: the block is applied, and
// the posting, which has changed, is neither settled nor noted as crossed.
// The index is whole after each, and heals to the end.
func TestPersistentHealNextToDeletesAndSplits(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 60
	// members returns the members of a posting that are, or are not, recent.
	members := func(f *persistentFixture, p uint32, recent bool) []uint64 {
		g := f.index.g
		var out []uint64
		for docID, held := range g.live {
			if held && g.st.side.postingOf[docID] == p && (g.heal.state[docID]&healRecentBit != 0) == recent {
				out = append(out, uint64(docID))
			}
		}
		return out
	}
	// arrive adds a vector next to each of the given ones, under the doc ids
	// from next on: a vector next to a member of a posting goes to that
	// posting, but for one at its edge.
	arrive := func(t *testing.T, f *persistentFixture, next uint64, like []uint64) {
		more := make([][]float32, len(like))
		for i, docID := range like {
			more[i] = near(f.vectors[docID], 1, next+uint64(i))[0]
		}
		require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(len(more), next), more))
	}
	tests := []struct {
		name string
		// between runs once a block is crossed and before it is applied, with
		// the seed of the block, and returns a doc id for check, which runs
		// right after the block.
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
				require.Nil(t, f.index.g.heal.recents[uint32(victim)])
			},
		},
		{
			name: "the cleanup takes vectors out", aborted: true,
			between: func(t *testing.T, f *persistentFixture, seed uint32) uint64 {
				old := members(f, seed, false)
				require.NoError(t, f.index.Delete(old[0], old[1], members(f, seed, true)[0]))
				require.NoError(t, f.index.clean(ctx))
				require.Zero(t, f.marked())
				return old[0]
			},
			check: func(t *testing.T, f *persistentFixture, _ uint32, gone uint64) {
				require.False(t, f.index.g.live[gone], "doc %d was taken out", gone)
			},
		},
		{
			name: "the cleanup merges what is left of the seed into another posting", aborted: true,
			between: func(t *testing.T, f *persistentFixture, seed uint32) uint64 {
				// Every old member of the seed goes: its recent vectors are too
				// few for a posting, and join the nearest one.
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
				require.Nil(t, h.recents[uint32(arrived)].cand, "and has not entered a crossing")
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			f := newHealFixture(t, total, healConfig{form: healFormCentroids}, nil)
			f.add(t, 0, total)
			p, h := f.index, f.index.g.heal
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
			worked, err := h.run(ctx, healDirect, write)
			require.NoError(t, err)
			require.True(t, worked)
			stats, _ := p.healStats()
			if test.aborted {
				require.EqualValues(t, 1, stats.BlocksAborted, "the block was dropped")
				require.Zero(t, stats.Blocks)
				if p.g.cleaned.Passes == 0 {
					// Nothing of it was written: every vector there was has the
					// list it had. The cleanup writes lists of its own.
					after := f.healView(t)
					for docID, was := range before.edges {
						require.Equal(t, was, after.edges[docID], "the edges of doc %d", docID)
					}
				}
			} else {
				require.Zero(t, stats.BlocksAborted)
				require.EqualValues(t, 1, stats.Blocks, "the block was applied")
			}
			if test.check != nil {
				test.check(t, f, seed, docID)
			}
			f.covered(t, "after the block")
			f.healChecked(t, "after the block")
			f.healed(t, "healed")
		})
	}
}

// An index that stops in the middle of its healing comes back with what was
// written: the lists every block left, and the vectors that were recent,
// recent. What the healing kept only in memory starts again: every recent
// vector has a notice for every edge of the list it has on disk, none has
// its nearest kept, and the open postings have crossed with nobody. It heals
// to the end from there.
func TestPersistentHealRestartsInTheMiddle(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const base, arrivals, blocks = 900, 120, 2
	const total = base + arrivals
	f := newHealFixture(t, total, healConfig{form: healFormCentroids, blockPostings: 2, threshold: -1}, func(cfg *PersistentConfig) {
		cfg.BaseSize = base
	})
	f.add(t, 0, total)
	// Two blocks of two postings: three postings of the index, of more, have
	// been in a block.
	for block := range blocks {
		worked, err := f.index.healStep(ctx)
		require.NoError(t, err)
		require.True(t, worked, "block %d", block)
	}
	stats, _ := f.index.healStats()
	require.EqualValues(t, blocks, stats.Blocks)
	require.Greater(t, stats.OpenPostings, 3, "open postings")
	require.Equal(t, arrivals, stats.RecentVectors, "no posting is settled before it has crossed with every other")
	require.Positive(t, stats.CandidateLists, "recent vectors that entered a block")
	require.Positive(t, stats.NoticesHeld, "recent vectors that have not")
	f.healChecked(t, "in the middle")
	view := f.healView(t)

	f.restart(t)
	f.covered(t, "restarted in the middle")
	f.healChecked(t, "restarted in the middle")
	again := f.healView(t)
	require.Equal(t, view.edges, again.edges, "the lists of edges")
	require.Equal(t, view.dists, again.dists, "their distances")
	require.Equal(t, view.state, again.state, "who is recent")
	edges := 0
	for docID := range again.state {
		edges += len(again.edges[docID])
	}
	opened, _ := f.index.healStats()
	assert.Equal(t, arrivals, opened.RecentVectors)
	assert.Equal(t, stats.OpenPostings, opened.OpenPostings)
	assert.Zero(t, opened.CandidateLists, "the nearest of the recent vectors are not kept")
	assert.Equal(t, edges, opened.NoticesHeld, "a notice for every edge of the list a recent vector has on disk")
	for _, hp := range f.index.g.heal.postings {
		require.Empty(t, hp.crossed, "an open posting has crossed with nobody")
		require.False(t, hp.self)
	}

	healed := f.healed(t, "healed after the restart")
	assert.EqualValues(t, arrivals, healed.SettledVectors)
	assert.Greater(t, f.recall(t, total, 10, nil), 0.8)
}

// The nearest that the recent vectors keep in memory may name a vector the
// cleanup then takes out, whose doc id is free to be given again. Once a
// vector has left the index they are built again from the lists on disk,
// which the cleanup left without it. So with vectors that recent ones had
// among their nearest taken out, and the doc id of one of them given to
// another vector: no list leads to a vector that left, and every edge to the
// doc id that was given again is an edge to the vector that has it now, at
// its distance.
func TestPersistentHealForgetsTheVectorsThatLeave(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const base, arrivals = 600, 90
	const total = base + arrivals
	f := newHealFixture(t, total, healConfig{form: healFormCentroids, blockPostings: 2, threshold: -1}, func(cfg *PersistentConfig) {
		cfg.BaseSize = base
	})
	f.add(t, 0, total)
	for block := range 2 {
		worked, err := f.index.healStep(ctx)
		require.NoError(t, err)
		require.True(t, worked, "block %d", block)
	}
	h := f.index.g.heal
	// The nearest of the first recent vectors that entered a block leave.
	var leaving []uint64
	for docID := uint32(base); docID < total && len(leaving) < 6; docID++ {
		r := h.recents[docID]
		if r == nil || r.cand == nil || len(r.cand.ids) == 0 {
			continue
		}
		if nearest := uint64(r.cand.ids[0]); !slices.Contains(leaving, nearest) {
			leaving = append(leaving, nearest)
		}
	}
	require.Len(t, leaving, 6, "vectors that recent ones keep among their nearest")
	require.NoError(t, f.index.Delete(leaving...))
	require.NoError(t, f.index.clean(ctx))
	require.Zero(t, f.marked())
	for _, docID := range leaving {
		require.False(t, f.index.ContainsDoc(docID), "doc %d", docID)
		require.Zero(t, h.state[docID], "the byte of doc %d, which left", docID)
	}
	f.covered(t, "with vectors gone")
	f.healChecked(t, "with vectors gone")
	stats, _ := f.index.healStats()
	require.Positive(t, stats.CandidateLists, "recent vectors that keep their nearest in memory")

	// The doc id of one of them is given again, to another vector: one next
	// to the vector most edges lead to, so that edges lead to it too.
	reused := leaving[0]
	inbound := map[uint32]int{}
	for _, edges := range f.healView(t).edges {
		for _, endpoint := range edges {
			inbound[endpoint]++
		}
	}
	popular := uint32(0)
	for docID := range uint32(total) {
		if inbound[docID] > inbound[popular] {
			popular = docID
		}
	}
	require.Positive(t, inbound[popular])
	given := near(f.vectors[popular], 1, 11)
	require.NoError(t, f.index.AddBatch(ctx, []uint64{reused}, given))
	require.EqualValues(t, healRecentBit, h.state[reused], "the vector that has the doc id now is recent")
	now := distancer.Normalize(given[0])

	f.healed(t, "healed")
	view := f.healView(t)
	leads := 0
	for docID, edges := range view.edges {
		for i, endpoint := range edges {
			require.NotContains(t, leaving[1:], uint64(endpoint), "doc %d has an edge to doc %d, which left", docID, endpoint)
			if uint64(endpoint) != reused || docID >= total {
				continue
			}
			leads++
			dist, err := f.provider.SingleDist(f.normalized[docID], now)
			require.NoError(t, err)
			require.InDelta(t, dist, view.dists[docID][i], 1e-6, "the edge from doc %d to doc %d is at the distance of the vector "+
				"that has the doc id now", docID, reused)
		}
	}
	require.Positive(t, leads, "edges to the vector that has the doc id now")
	t.Logf("%d vectors left, the doc id of one was given again, next to doc %d, and %d edges lead to the vector that has it now",
		len(leaving), popular, leads)
}

// The index heals next to everything else: callers that add at once, deletes
// with the cleanup they bring, and queries, which hand over what they
// loaded, with two workers crossing blocks of every kind in the background.
// It ends with nothing left to heal, whole, and answering.
func TestPersistentHealsNextToEverything(t *testing.T) {
	t.Parallel()
	ctx := concurrentCtx()
	const total = persistentBase + 500
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.blockHeal = &healConfig{
			form: healFormCentroids, workers: 2, blockPostings: 4, demandQueries: true, demandSearches: true,
		}
	})
	f.add(t, 0, persistentBase)

	var gone sync.Map
	var stop atomic.Bool
	var searches atomic.Int64
	eg := enterrors.NewErrorGroupWrapper(testLogger())
	for worker := range 2 {
		eg.Go(func() error {
			for i := worker; !stop.Load(); i++ {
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
			for from := persistentBase + 20*writer; from < total; from += 40 {
				to := min(from+20, total)
				if err := f.index.AddBatch(ctx, sequentialIDs(to-from, uint64(from)), f.vectors[from:to]); err != nil {
					return errors.Wrapf(err, "add docs [%d, %d)", from, to)
				}
				// One of every batch goes, and one of the base.
				for _, id := range []uint64{uint64(from), uint64(from-persistentBase) / 5} {
					if err := f.index.Delete(id); err != nil {
						return errors.Wrapf(err, "delete doc %d", id)
					}
					gone.Store(id, true)
				}
				if writer == 0 {
					if err := f.index.Flush(); err != nil {
						return errors.Wrap(err, "flush")
					}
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
	assert.Positive(t, stats.Blocks)
	t.Logf("%d searches next to %d arrivals; %d blocks (%d of the centroids, %d of queries, %d of searches of the worker), "+
		"%d dropped; %d records queued, %d dropped, %d taken, %d with nobody to heal; %d healed by demand, %d postings settled",
		searches.Load(), stats.Arrivals, stats.Blocks, stats.CentroidBlocks, stats.QueryBlocks, stats.OwnBlocks,
		stats.BlocksAborted, stats.RecordsQueued, stats.RecordsDropped, stats.RecordsTaken, stats.RecordsEmpty,
		stats.DemandHealed, stats.Settled)

	f.restart(t)
	f.covered(t, "restarted")
	f.healChecked(t, "restarted")
	stats, _ = f.index.healStats()
	require.Zero(t, stats.RecentVectors, "recent vectors after the restart")
}
