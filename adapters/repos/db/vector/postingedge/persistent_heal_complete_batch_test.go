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
	"fmt"
	"slices"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// healCompletionSeen is what a block of a completion told the test of one
// vector it ranked (healConfig.onComplete).
type healCompletionSeen struct {
	doc     uint32
	scanned []uint32
	kept    []uint32
	dists   []float32
}

// The completion with the rule of the batch, told by hand. Every vector a
// completion ranks was found badly covered (complete=16/1), and then:
//   - it ranks the members of its completeReach nearest postings by the
//     centroid graph, its own left out: with 256, more than the fixture has,
//     every live posting but its own;
//   - it keeps by code the completeKeep best of them, by the estimator of the
//     scan codes over its exact vector, those the test finds by going through
//     every member of those postings itself;
//   - it compares each exactly, and its list, old by then, takes the best:
//     each candidate nearer than the farthest edge it ends with is an edge.
//
// No edge leads into its own posting, every distance is exact, and the old
// lists took inverse edges from it.
func TestPersistentHealCompletesByTheBatch(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 150
	const total = base + arrivals
	tests := []struct {
		name        string
		reach, keep int
	}{
		{name: "the defaults, 256 postings and 64 kept"},
		{name: "3 postings and 5 kept", reach: 3, keep: 5},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var (
				mu   sync.Mutex
				seen []healCompletionSeen
			)
			// A cap of one posting a seed settles postings before they crossed
			// with every other: their vectors are then completed
			// (TestPersistentHealsByVotes).
			heal := healConfig{
				blockPostings: 2, maxPairs: 1, completeForm: healCompleteBatch, completeReach: test.reach,
				completeKeep: test.keep, markCompletions: true,
				onComplete: func(doc uint32, scanned, kept []uint32, dists []float32) {
					mu.Lock()
					defer mu.Unlock()
					seen = append(seen, healCompletionSeen{
						doc: doc, scanned: slices.Clone(scanned), kept: slices.Clone(kept), dists: slices.Clone(dists),
					})
				},
			}
			f := newVotesFixture(t, total, base, heal)
			f.add(t, 0, total)
			stats := f.healed(t, "healed")
			cfg := f.index.g.heal.cfg
			reach, keep := DefaultHealCompleteReach, DefaultHealCompleteKeep
			if test.reach > 0 {
				reach, keep = test.reach, test.keep
			}
			require.Equal(t, reach, cfg.completeReach)
			require.Equal(t, keep, cfg.completeKeep)
			require.Positive(t, stats.CompleteBad, "the fixture has badly covered vectors")
			require.Positive(t, stats.Completions)
			require.Equal(t, stats.CompleteBad, stats.CompleteReachGraph, "one search of its reach a badly covered vector")
			require.NotEmpty(t, seen)
			bad, _, on := f.index.healCompletionMarks()
			require.True(t, on)

			view := f.healView(t)
			f.exactLists(t, "healed", view, base)
			live := f.livePostings(t)
			require.Less(t, len(live), DefaultHealCompleteReach, "the fixture has fewer postings than the reach of the defaults")
			inverse, entered := 0, 0
			for _, s := range seen {
				at := fmt.Sprintf("doc %d", s.doc)
				_, found := slices.BinarySearch(bad, s.doc)
				require.True(t, found, "%s ranked and was never found badly covered", at)
				own := view.posting[uint64(s.doc)]

				// Its postings: its reach by the graph, its own left out.
				want := f.reachOf(t, s.doc, reach, own)
				if test.reach == 0 {
					all := slices.DeleteFunc(slices.Clone(live), func(p uint32) bool { return p == own })
					require.ElementsMatch(t, all, want, "%s: every live posting but its own is in a reach of 256", at)
				}
				require.ElementsMatch(t, want, s.scanned, "%s: the postings it ranked", at)
				require.NotContains(t, s.scanned, own, "%s ranked its own posting", at)

				// By code: the keep best of every member of those postings, by
				// the estimator over its exact vector, ties at the last place
				// either way.
				codeOf := f.rankByCode(t, s.doc, s.scanned)
				require.NotEmpty(t, codeOf, "%s: nobody to rank", at)
				require.Len(t, s.kept, min(keep, len(codeOf)), "%s: kept by code", at)
				dists := make([]float32, 0, len(codeOf))
				for _, d := range codeOf {
					dists = append(dists, d)
				}
				sort.Slice(dists, func(i, j int) bool { return dists[i] < dists[j] })
				last := dists[len(s.kept)-1]
				for _, u := range s.kept {
					d, member := codeOf[u]
					require.True(t, member, "%s kept doc %d, of no posting it ranked", at, u)
					require.LessOrEqual(t, d, last, "%s kept doc %d by code at %v, past the %d best (%v)", at, u, d, keep, last)
				}
				for u, d := range codeOf {
					if d < last {
						require.Contains(t, s.kept, u, "%s left doc %d at %v by code, among the %d best (%v)", at, u, d, keep, last)
					}
				}

				// Exactly, and the best into its list.
				edges, edgeDists := view.edges[uint64(s.doc)], view.dists[uint64(s.doc)]
				for i, u := range s.kept {
					exact, err := f.provider.SingleDist(f.normalized[s.doc], f.normalized[u])
					require.NoError(t, err)
					require.InDelta(t, exact, s.dists[i], 1e-5, "%s: the exact distance to doc %d", at, u)
					require.NotEqual(t, own, view.posting[uint64(u)], "%s kept doc %d, of its posting", at, u)
					if len(edges) > 0 && exact < edgeDists[len(edgeDists)-1] {
						require.Contains(t, edges, u, "%s: doc %d at %v is nearer than its farthest edge (%v)", at, u, exact,
							edgeDists[len(edgeDists)-1])
					}
					if slices.Contains(edges, u) {
						entered++
					}
					if slices.Contains(view.edges[uint64(u)], s.doc) {
						inverse++
					}
				}
			}
			assert.Positive(t, entered, "the lists of the completed took candidates")
			assert.Positive(t, inverse, "the lists of the candidates took the completed as an inverse edge")
			t.Logf("%d live postings, %d checked, %d badly covered, %d completions, %d ranked; %d candidates in the lists of "+
				"the completed, %d inverse edges; %d distances by code, %d exact", len(live), stats.CompleteChecked,
				stats.CompleteBad, stats.Completions, len(seen), entered, inverse, stats.CompleteCodeDistances,
				stats.CompleteExact)
		})
	}
}

// livePostings returns the postings of the index that are not retired.
func (f *persistentFixture) livePostings(t *testing.T) []uint32 {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	var live []uint32
	for p := range uint32(g.meta.Postings) {
		if !g.retired[p] {
			live = append(live, p)
		}
	}
	return live
}

// reachOf returns the postings a vector ranks with the rule of the batch:
// of the reach nearest the centroid graph gives its exact vector, the live
// ones but its own.
func (f *persistentFixture) reachOf(t *testing.T, doc uint32, reach int, own uint32) []uint32 {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	_, vector, err := g.exact(uint64(doc), nil, nil)
	require.NoError(t, err)
	nearest, err := g.st.centroids.nearest(persistentCtx(), vector, reach)
	require.NoError(t, err)
	var out []uint32
	for _, e := range nearest {
		q := uint32(e)
		if q != own && !g.retired[q] && !slices.Contains(out, q) {
			out = append(out, q)
		}
	}
	return out
}

// rankByCode returns the distance by code from a vector to every other member
// of the given postings, by the estimator of the scan codes over its exact
// vector: what a block of a completion ranks them by.
func (f *persistentFixture) rankByCode(t *testing.T, doc uint32, posts []uint32) map[uint32]float32 {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	_, vector, err := g.exact(uint64(doc), nil, nil)
	require.NoError(t, err)
	estimator := scanCodec(g.st).NewEstimator(vector)
	words := g.meta.ScanCodeWords
	out := make(map[uint32]float32)
	var dp diskPosting
	for _, p := range posts {
		require.NoError(t, g.fetchMembers(p, &dp))
		for i, u := range dp.docIDs {
			if uint32(u) == doc || !g.holds(u) {
				continue
			}
			d, err := estimator.Distance(dp.codes[i*words : (i+1)*words])
			require.NoError(t, err)
			out[uint32(u)] = d
		}
	}
	return out
}

// A completion of the batch form that finds its postings taken holds them:
// no new block of a seed takes one of them, and once the block in flight on
// them is applied it takes them, and holds nothing. What is found of it found
// again lets go of what it held, and holds it again once found. In today's
// form, a completion that waits holds nothing, and the blocks of the seeds go
// on next to it.
func TestPersistentHealBatchCompletionHoldsItsPostings(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 150
	const total = base + arrivals
	for _, form := range []healCompleteForm{healCompleteBatch, healCompleteMissing} {
		batch := form == healCompleteBatch
		name := "today's form"
		if batch {
			name = "the batch form"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newVotesFixture(t, total, base, healConfig{blockPostings: 2, maxPairs: 1, completeForm: form})
			f.add(t, 0, total)
			ctx := persistentCtx()
			h := f.index.g.heal
			postingOf := f.index.g.st.side.postingOf
			stats := func() growHealStats {
				s, _ := f.index.healStats()
				return s
			}
			step := func(at string) bool {
				worked, err := f.index.healStep(ctx)
				require.NoError(t, err, at)
				return worked
			}

			// The next completion in line that finds badly covered vectors,
			// with a block in flight (a posting busy by hand) on the posting of
			// its vectors, which its block takes.
			var (
				waiting *healCompletion
				busy    uint32
			)
			for range 1000 {
				h.pickMu.Lock()
				var next *healCompletion
				if len(h.completions) > 0 {
					next = h.completions[0]
					busy = postingOf[next.docs[0]]
					h.busy[busy] = struct{}{}
				}
				h.pickMu.Unlock()
				if next == nil {
					require.True(t, step("to a completion"), "no completion waits")
					continue
				}
				requeued := stats().CompleteRequeued
				require.True(t, step("its detection"))
				if stats().CompleteRequeued > requeued {
					waiting = next
					break
				}
				// Nobody of it is badly covered: the next one.
				h.pickMu.Lock()
				delete(h.busy, busy)
				h.pickMu.Unlock()
			}
			require.NotNil(t, waiting, "a completion waits for its postings")
			h.pickMu.Lock()
			require.True(t, waiting.detected)
			require.Contains(t, waiting.posts, busy)
			require.Equal(t, batch, waiting.reserving)
			if batch {
				require.Len(t, h.reserved, len(waiting.posts), "it holds its postings")
				for _, p := range waiting.posts {
					require.EqualValues(t, 1, h.reserved[p], "posting %d", p)
				}
			} else {
				require.Empty(t, h.reserved, "today's form holds nothing")
			}
			h.pickMu.Unlock()

			// Meanwhile. In the batch form at this size its reach is every live
			// posting: no block of a seed can be picked, and the index heals
			// nothing but other completions, which wait and hold too, until
			// the block in flight is applied. In today's form the blocks of the
			// seeds go on.
			picks, blocks := stats().SeedPicks, stats().CentroidBlocks
			if batch {
				require.Len(t, waiting.posts, len(f.livePostings(t)), "it holds every live posting")
			}
			for range 1000 {
				if !step("next to the completion that waits") {
					break
				}
			}
			if batch {
				require.Equal(t, picks, stats().SeedPicks, "a seed was picked")
				require.Equal(t, blocks, stats().CentroidBlocks)
				require.Positive(t, stats().RecentVectors, "nothing healed")
			} else {
				require.Greater(t, stats().CentroidBlocks, blocks, "the blocks of the seeds go on")
			}

			if batch {
				// What is found of it found again lets go of what it held: a
				// vector of it leaves (forgetCompleting, as the writer calls
				// it). One that was not badly covered if there is one, or one of
				// two badly covered or more, for others to be found again.
				h.pickMu.Lock()
				leaves := -1
				for at := range waiting.docs {
					if !slices.Contains(waiting.bad, int32(at)) {
						leaves = at
						break
					}
				}
				if leaves < 0 && len(waiting.bad) >= 2 {
					leaves = int(waiting.bad[0])
				}
				h.pickMu.Unlock()
				if leaves < 0 {
					t.Logf("the completion has one vector, badly covered: none leaves")
				} else {
					docID := waiting.docs[leaves]
					f.index.writeMu.Lock()
					f.index.mu.Lock()
					h.forgetCompleting(docID)
					f.index.mu.Unlock()
					f.index.writeMu.Unlock()
					h.pickMu.Lock()
					require.False(t, waiting.reserving, "found again, it holds nothing")
					require.False(t, waiting.detected)
					for p, n := range h.reserved {
						require.NotContains(t, waiting.posts, p, "posting %d is held %d times, by nothing", p, n)
					}
					h.pickMu.Unlock()
					// Found again, it waits and holds again.
					for range 100 {
						h.pickMu.Lock()
						again := waiting.reserving
						h.pickMu.Unlock()
						if again || !step("found again") {
							break
						}
					}
					h.pickMu.Lock()
					require.True(t, waiting.reserving, "found again, it waits for its postings and holds them")
					require.NotContains(t, waiting.docs, docID)
					h.pickMu.Unlock()
				}
			}

			// The block in flight is applied: the completion takes its
			// postings, and holds nothing.
			h.pickMu.Lock()
			delete(h.busy, busy)
			h.pickMu.Unlock()
			completions := stats().Completions
			f.healed(t, "healed")
			h.pickMu.Lock()
			require.Empty(t, h.reserved)
			require.Empty(t, h.completions)
			require.False(t, waiting.reserving)
			h.pickMu.Unlock()
			require.Greater(t, stats().Completions, completions, "the completion that waited is applied")
		})
	}
}

// The postings a badly covered vector ranks with the rule of the batch: of
// its nearest by the centroid graph, every live one but its own, crossed or
// not, each once.
func TestHealReach(t *testing.T) {
	t.Parallel()
	live := func(q uint32) bool { return q != 13 }
	tests := []struct {
		name    string
		nearest []uint64
		own     uint32
		reach   []uint32
	}{
		{name: "all but its own", nearest: []uint64{10, 11, 14, 12}, own: 10, reach: []uint32{11, 14, 12}},
		{name: "retired ones are not ranked", nearest: []uint64{13, 12, 15}, own: 10, reach: []uint32{12, 15}},
		{name: "each once", nearest: []uint64{20, 12, 12, 10}, own: 20, reach: []uint32{12, 10}},
		{name: "its own alone", nearest: []uint64{10}, own: 10},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.reach, healReach(test.nearest, test.own, live, nil))
		})
	}
}
