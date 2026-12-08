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

// edgeView is what an index holds of the lists of edges of its vectors, by
// doc id: the list of every vector in a posting, marked ones too, and the
// distances the index keeps for its edges.
type edgeView struct {
	edges map[uint64][]uint32
	dists map[uint64][]float32
}

// edgeView reads the list of every vector of the index, with nothing running
// next to it.
func (f *persistentFixture) edgeView(t *testing.T) edgeView {
	t.Helper()
	f.index.writeMu.Lock()
	defer f.index.writeMu.Unlock()
	f.index.mu.Lock()
	defer f.index.mu.Unlock()
	g := f.index.g
	require.NotNil(t, g)
	view := edgeView{edges: map[uint64][]uint32{}, dists: map[uint64][]float32{}}
	for p := range uint32(g.meta.Postings) {
		if g.retired[p] {
			continue
		}
		_, ids, lists, err := g.readEdges(p)
		require.NoError(t, err, "posting %d", p)
		for i, docID := range ids {
			dists, _, err := g.distsOf(p, docID)
			require.NoError(t, err, "doc %d", docID)
			view.edges[docID], view.dists[docID] = slices.Clone(lists[i]), slices.Clone(dists)
		}
	}
	return view
}

// The cleanup of the deleted vectors keeps the lists of edges nearest first.
// Whoever offers an inverse edge to a list afterwards takes its last entry for
// its worst (growIndex.enterNeighbors): a list that is not nearest first loses
// the wrong edge when an offer goes in, and the offer is placed among entries
// out of order. The cleanup gives the edges that led to the vectors that
// leave their substitutes, at their exact distances, and a list that was
// nearest first before it must be nearest first after it, with the distance
// of every edge the one from the vector to its endpoint. The index inserts
// with a search, and it is cleaned twice, with inserts in between that offer
// their inverse edges to the lists the first pass left.
//
// Found by fix 3 of the diagnosis of the block healing
// (heal1m/diag/agent-report-fix4.md): the pass appended the substitutes after
// the edges a list kept, with no sort, and left 50 of the 502 lists it changed
// out of order in this index.
func TestPersistentCleanupKeepsListsNearestFirst(t *testing.T) {
	t.Parallel()
	const base, arrivals, later = 900, 150, 60
	const total = base + arrivals + later
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.noBackground = true
		cfg.BaseSize = base
	})
	f.add(t, 0, base+arrivals)

	// checked compares the lists before and after a pass: every list the pass
	// changed, of those that were nearest first before it, has a distance for
	// each of its edges, the exact one, and is nearest first.
	checked := func(at string, before, after edgeView) {
		t.Helper()
		var unsorted []uint64
		changed := 0
		for docID, edges := range after.edges {
			was, held := before.edges[docID]
			if !held || slices.Equal(was, edges) || !slices.IsSorted(before.dists[docID]) {
				continue
			}
			changed++
			dists := after.dists[docID]
			require.Len(t, dists, len(edges), "%s: doc %d has %d edges", at, docID, len(edges))
			for e, endpoint := range edges {
				exact, err := f.provider.SingleDist(f.normalized[docID], f.normalized[endpoint])
				require.NoError(t, err)
				require.InDelta(t, exact, dists[e], 1e-5, "%s: doc %d, the distance of its edge to doc %d, at %d of %v",
					at, docID, endpoint, e, edges)
			}
			if !slices.IsSorted(dists) {
				unsorted = append(unsorted, docID)
			}
		}
		slices.Sort(unsorted)
		require.Positive(t, changed, "%s: the pass changed lists", at)
		for _, docID := range unsorted[:min(3, len(unsorted))] {
			t.Logf("%s: doc %d: before %v, after %v", at, docID, before.dists[docID], after.dists[docID])
		}
		assert.Empty(t, unsorted, "%s: %d lists of the %d the pass changed are not nearest first any more", at,
			len(unsorted), changed)
	}

	// cleaned deletes the held vectors whose doc id is the given one modulo 9,
	// one in nine, and takes them out with a pass.
	cleaned := func(at string, rest uint64, upTo int) {
		t.Helper()
		before := f.edgeView(t)
		var victims []uint64
		for docID := uint64(0); docID < uint64(upTo); docID++ {
			if _, held := before.edges[docID]; held && docID%9 == rest {
				victims = append(victims, docID)
			}
		}
		require.NotEmpty(t, victims, at)
		require.NoError(t, f.index.Delete(victims...), at)
		require.NoError(t, f.index.clean(persistentCtx()), at)
		require.Zero(t, f.marked(), "%s: the deleted vectors are out", at)
		after := f.edgeView(t)
		for _, docID := range victims {
			require.NotContains(t, after.edges, docID, "%s: doc %d left", at, docID)
		}
		checked(at, before, after)
	}

	cleaned("the first pass", 0, base+arrivals)
	// Inserts that offer their inverse edges to the lists the pass left.
	f.add(t, base+arrivals, total)
	cleaned("the second pass", 4, total)
	f.covered(t, "at the end")
}

// An index whose class asks for no rescore (rq.rescoreLimit 0, which the
// config allows and can be changed to at any time) keeps the lists of its
// inserts nearest first. The search of an insert then returns its neighbors
// ranked by the estimate of their 1-bit codes, with the estimated distances.
// Before the fix growIndex.applyWrites stored the edges of the vector in that
// order with their exact distances, and growIndex.enterNeighbors compared the
// estimate of the new vector against the exact distance of the last entry of
// a neighbor's list, and placed it among exact distances by its estimate: a
// list whose stored distances are not nearest first loses the wrong edge at
// the next offer, as after the cleanup above. Now the own list is laid out
// by its exact distances and every offer is decided by the exact distance,
// the one of the own edge to the neighbor. With the searches rescored, as by
// default, the distances are the exact ones and nothing of that runs: no own
// list is sorted, no offer is decided by anything but the search, no vector
// is read for it (TestGrowInsertsDecideInverseEdgesByExactDistances checks
// those inserts edge by edge against the twin in memory). An entry counts as
// out of order when it is nearer than the one before it by more than the
// noise of a distance to a vector normalized twice (the rescore normalizes
// what it reads). The test logs, by insert, what the inserts read and how
// many offers the exact distances decided.
func TestPersistentInsertsKeepListsNearestFirst(t *testing.T) {
	t.Parallel()
	// A base of 400 built in one go and 150 arrivals: the order of the lists
	// is what the inserts keep, whatever the size of the base, and with the
	// race detector and the coverage of the CI the base of 900 was most of
	// what the two cases cost.
	const base, arrivals = 400, 150
	const total = base + arrivals
	const noise = 1e-5
	tests := []struct {
		name    string
		rescore int
	}{
		{name: "the searches rescored", rescore: 20},
		{name: "no rescore", rescore: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
				cfg.noBackground = true
				cfg.BaseSize = base
			})
			// The base is built by exact distances whatever the rescore: what
			// the class asks for counts from the inserts on.
			f.add(t, 0, base)
			uc := f.uc
			uc.RQ.RescoreLimit = test.rescore
			require.NoError(t, f.index.UpdateUserConfig(uc, func() {}))
			f.uc = uc
			f.add(t, base, total)
			view := f.edgeView(t)
			var outOfOrder []uint64
			for docID, dists := range view.dists {
				require.Len(t, dists, len(view.edges[docID]), "doc %d", docID)
				for e := 1; e < len(dists); e++ {
					if dists[e] < dists[e-1]-noise {
						outOfOrder = append(outOfOrder, docID)
						break
					}
				}
			}
			slices.Sort(outOfOrder)
			for _, docID := range outOfOrder[:min(3, len(outOfOrder))] {
				t.Logf("doc %d: %v", docID, view.dists[docID])
			}
			assert.Empty(t, outOfOrder, "%d lists of %d are not nearest first", len(outOfOrder), len(view.dists))

			// What the inserts did for it, by insert.
			f.index.writeMu.Lock()
			f.index.mu.RLock()
			stats := f.index.g.stats
			f.index.mu.RUnlock()
			f.index.writeMu.Unlock()
			require.Positive(t, stats.Inserted, "the vectors after the base went in as inserts")
			per := func(n int64) float64 { return float64(n) / float64(stats.Inserted) }
			t.Logf("rescoreLimit %d, %d inserts: own lists sorted %d (%.3f an insert), offers checked %.2f an insert, "+
				"decided by the exact distance %.2f an insert, vectors read for those %.3f an insert (%d), vectors of "+
				"neighbors read by the writes of the inserts %.2f an insert", test.rescore, stats.Inserted, stats.OwnSorted,
				per(int64(stats.OwnSorted)), per(int64(stats.InverseChecks)), per(int64(stats.InverseExact)),
				per(stats.InverseExactReads.N), stats.InverseExactReads.N, per(stats.InverseVectors.N))
			if test.rescore > 0 {
				require.Zero(t, stats.OwnSorted, "a search that rescored ranks the own list by the exact distances")
				require.Zero(t, stats.InverseExact, "a search that rescored decides its offers by its own distances")
				require.Zero(t, stats.InverseExactReads.N, "nor reads a vector for them")
			} else {
				require.Positive(t, stats.OwnSorted, "the estimates ranked own lists out of order: what the sort is for")
				require.Positive(t, stats.InverseExact, "the offers were decided by the exact distance")
			}
		})
	}
}
