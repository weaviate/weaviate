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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A pass settles a posting, and the lists are what the rules say. With a
// kernel that keeps every member and a stop that waits until a seed has
// crossed with every posting, every vector that arrived has ranked every
// other: its list is, of its 16 nearest among all the vectors the index
// holds, those outside its posting, nearest first, with their exact
// distances. An old vector took the recent ones as inverse edges: its list
// is as long as it was, and no recent vector outside its posting is nearer
// than its worst edge without being in it.
func TestPersistentHealSettlesByTheRules(t *testing.T) {
	t.Parallel()
	const arrivals = 60
	const total = persistentBase + arrivals
	tests := []struct {
		name string
		heal healConfig
	}{
		{name: "the estimator, blocks of 8", heal: healConfig{form: healFormCentroids, keep: 4096, threshold: -1}},
		{name: "the estimator, blocks of 2", heal: healConfig{form: healFormCentroids, keep: 4096, threshold: -1, blockPostings: 2}},
		{name: "the prefilter, blocks of 8", heal: healConfig{form: healFormCentroids, keep: 4096, threshold: -1, kernel: healPrefilter{}}},
		{name: "the prefilter, blocks of 3, the oldest first", heal: healConfig{
			form: healFormCentroids, keep: 4096, threshold: -1, kernel: healPrefilter{}, blockPostings: 3, seed: healSeedOldest{},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			settled := map[uint32]int{}
			heal := test.heal
			heal.onSettle = func(posting uint32, pairs, _, _ int) { settled[posting] = pairs }
			f := newHealFixture(t, total, heal, nil)
			f.add(t, 0, total)
			before := f.healView(t)
			postings := map[uint32]bool{}
			for _, p := range before.posting {
				postings[p] = true
			}
			stats := f.healed(t, "healed")
			after := f.healView(t)
			require.Equal(t, before.posting, after.posting, "no vector moves")
			require.Empty(t, after.state, "every vector is old, with no hole")
			assert.Positive(t, stats.Settled)
			assert.EqualValues(t, arrivals, stats.SettledVectors)
			for p, pairs := range settled {
				assert.Equal(t, len(postings)-1, pairs, "posting %d crossed with every other before it settled", p)
			}
			t.Logf("%d postings, %d blocks, %d pairs and %d postings with themselves, %d entries into lists of other postings "+
				"(%d of recent vectors, %d of old ones), %d code distances, %d exact ones, %d lists written", len(postings),
				stats.Blocks, stats.Pairs, stats.SelfCrossings, stats.Entered, stats.EnteredRecent, stats.EnteredOld,
				stats.CodeDistances, stats.ExactDistances, stats.ListsWritten.N)

			distance := func(a, b uint64) float32 {
				dist, err := f.provider.SingleDist(f.normalized[a], f.normalized[b])
				require.NoError(t, err)
				return dist
			}
			limit := f.index.g.meta.Neighbors
			for v := uint64(persistentBase); v < total; v++ {
				var all []scored
				for u := range uint64(total) {
					if u != v {
						all = append(all, scored{id: u, dist: distance(v, u)})
					}
				}
				slices.SortFunc(all, func(a, b scored) int {
					switch {
					case worse(b, a):
						return -1
					case worse(a, b):
						return 1
					}
					return 0
				})
				var want []uint32
				for _, nearest := range all[:limit] {
					if after.posting[nearest.id] != after.posting[v] {
						want = append(want, uint32(nearest.id))
					}
				}
				got := after.edges[v]
				require.ElementsMatch(t, want, got, "the edges of doc %d, which arrived: of its %d nearest, those outside its posting",
					v, limit)
				require.True(t, slices.IsSorted(after.dists[v]), "doc %d: nearest first, %v", v, after.dists[v])
				for i, u := range got {
					require.InDelta(t, distance(v, uint64(u)), after.dists[v][i], 1e-6, "the distance of the edge from doc %d to doc %d", v, u)
				}
			}
			checked, entered := 0, 0
			for u := range uint64(persistentBase) {
				was, is := before.edges[u], after.edges[u]
				require.Len(t, is, len(was), "doc %d, of the base: a list with no hole neither grows nor shrinks", u)
				for i, x := range is {
					if x >= persistentBase {
						entered++
						require.InDelta(t, distance(u, uint64(x)), after.dists[u][i], 1e-6, "the distance of the edge from doc %d to doc %d", u, x)
						require.NotEqual(t, after.posting[u], after.posting[uint64(x)], "doc %d took doc %d, of its own posting", u, x)
					} else {
						require.Contains(t, was, x, "doc %d, of the base, has an edge to doc %d, of the base, that it did not have", u, x)
					}
				}
				if len(was) == 0 || !slices.IsSorted(before.dists[u]) {
					continue
				}
				checked++
				worst := after.dists[u][len(is)-1]
				for v := uint64(persistentBase); v < total; v++ {
					if after.posting[v] == after.posting[u] || slices.Contains(is, uint32(v)) {
						continue
					}
					require.GreaterOrEqual(t, distance(u, v), worst, "doc %d, which arrived, is nearer to doc %d than its worst edge, and "+
						"is not among its edges", v, u)
				}
			}
			assert.Positive(t, checked, "old lists checked against every recent vector")
			assert.Positive(t, entered, "inverse edges the old vectors took")
			assert.GreaterOrEqual(t, stats.EnteredOld, int64(entered), "the blocks counted every inverse edge an old vector took, "+
				"those a nearer one pushed out since too")
		})
	}
}

// The stop by entries changed: after every block of a seed, the entries its
// pairs put into lists, by recent vector and pair, decide whether it is
// settled. With a threshold nothing reaches, every seed is settled by its
// first block; with one that is never met, only once it has crossed with
// every other posting; with the default, somewhere between.
func TestPersistentHealStopsByEntriesChanged(t *testing.T) {
	t.Parallel()
	const base, arrivals = 600, 90
	const total = base + arrivals
	tests := []struct {
		name string
		heal healConfig
		// first tells that every seed is settled by its first block, all that
		// none is before it has crossed with every other posting, and capped
		// that they are settled for having crossed with as many as a seed may.
		first, all, capped bool
	}{
		{name: "a threshold nothing reaches, blocks of 2", heal: healConfig{form: healFormCentroids, blockPostings: 2, threshold: 1e9}, first: true},
		{name: "a threshold nothing reaches, blocks of 8", heal: healConfig{form: healFormCentroids, threshold: 1e9}, first: true},
		{name: "never by entries, blocks of 2", heal: healConfig{form: healFormCentroids, blockPostings: 2, threshold: -1}, all: true},
		{name: "never by entries, blocks of 4", heal: healConfig{form: healFormCentroids, blockPostings: 4, threshold: -1}, all: true},
		{name: "the default, blocks of 2", heal: healConfig{form: healFormCentroids, blockPostings: 2}},
		{
			name: "never by entries, and one posting a seed at most", first: true, capped: true,
			heal: healConfig{form: healFormCentroids, blockPostings: 2, threshold: -1, maxPairs: 1},
		},
		{name: "the default", heal: healConfig{form: healFormCentroids}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			type settling struct{ pairs, blocks, recent int }
			var settled []settling
			heal := test.heal
			heal.onSettle = func(_ uint32, pairs, blocks, recent int) {
				settled = append(settled, settling{pairs, blocks, recent})
			}
			f := newHealFixture(t, total, heal, func(cfg *PersistentConfig) { cfg.BaseSize = base })
			f.add(t, 0, total)
			live := 0
			for _, retired := range f.index.g.retired {
				if !retired {
					live++
				}
			}
			require.Greater(t, live, 2, "postings")
			stats := f.healed(t, "healed")
			require.NotEmpty(t, settled)
			healed := 0
			for _, s := range settled {
				healed += s.recent
				require.Positive(t, s.blocks)
				if test.first {
					require.Equal(t, 1, s.blocks, "settled by its first block")
				}
				if test.all {
					require.Equal(t, live-1, s.pairs, "settled once it crossed with every other posting")
				}
				require.LessOrEqual(t, s.pairs, live-1)
			}
			assert.Equal(t, arrivals, healed, "every arrival became old with its posting")
			assert.EqualValues(t, len(settled), stats.Settled)
			assert.Equal(t, test.capped, stats.SettledByCap > 0, "settled by the cap: %d", stats.SettledByCap)
			assert.Greater(t, f.recall(t, total, 10, nil), 0.8)
			t.Logf("%d postings, %d settled in %d blocks with %d pairs: %d entries, %d code distances, %d exact ones, %d graph queries",
				live, stats.Settled, stats.Blocks, stats.Pairs, stats.Entered, stats.CodeDistances, stats.ExactDistances,
				stats.GraphQueries)
		})
	}
}
