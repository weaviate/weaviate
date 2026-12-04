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
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// An insert whose search did not rescore (rescoreLimit 0) has the estimates
// of the codes for distances. Its own list is laid out nearest first by the
// exact distances it keeps, and every offer of an inverse edge is decided,
// and placed, by the exact distance: the one its own list keeps for its edge
// to the neighbor, which every neighbor offered an edge has, so no vector is
// read for it. Every list of the index stays nearest first.
//
// An insert whose search rescored, as by default, does none of that. The
// index is its twin in memory insert by insert (the posting of the vector,
// its own edges in their order, the inverse edges checked and entered) and
// list by list at the end, with no own list sorted, no offer decided by the
// exact distance and no vector read for it. The twin is the streaming index
// of v2.x, which the fix does not touch: it inserts as the index did before
// it, so its lists are the lists of before.
func TestGrowInsertsDecideInverseEdgesByExactDistances(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const total, base, dims, threshold = 400, 300, 32, 25
	tests := []struct {
		name    string
		rescore int
	}{
		{name: "rescored, as by default", rescore: fewRescored},
		{name: "no rescore", rescore: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newSmallGrowFixture(t, total, base, dims, false, 0, threshold, shardFormat(8))
			f.rescoring(tt.rescore)
			g := f.g
			if tt.rescore > 0 {
				f.growAll(t, total)
				f.same(t, "grown")
			} else {
				// The twin ranks by the estimates and offers by them, as the
				// index did before the fix: it is left behind.
				for docID := base; docID < total; docID++ {
					require.NoError(t, g.insert(ctx, uint64(docID), f.all[docID]), "doc %d", docID)
				}
				f.inserted = total
				require.NoError(t, g.cleanCentroidGraph())
				require.NoError(t, g.checkCoverage())
			}

			// Every list is nearest first by the distances it keeps.
			var dp diskPosting
			lists := 0
			for p := range uint32(g.meta.Postings) {
				if g.retired[p] {
					continue
				}
				require.NoError(t, g.fetchMembers(p, &dp))
				require.NoError(t, g.fetchLists(p, &dp))
				require.NoError(t, g.joinLists(p, &dp))
				for i, docID := range dp.docIDs {
					edges := dp.edgesOfMember(i)
					dists, _, err := g.distsOf(p, docID, len(edges))
					require.NoError(t, err)
					require.Len(t, dists, len(edges), "doc %d", docID)
					require.True(t, slices.IsSorted(dists), "doc %d has the edges %v at %v", docID, edges, dists)
					lists++
				}
			}
			require.Equal(t, total, lists, "a list for every vector")

			stats := g.stats
			require.Equal(t, total-base, stats.Inserted)
			require.Positive(t, stats.InverseChecks, "the inserts offered inverse edges")
			inserts := float64(stats.Inserted)
			t.Logf("rescoreLimit %d, %d inserts: own lists sorted %d, offers checked %.2f an insert and entered %.2f, "+
				"decided by the exact distance %.2f an insert, vectors read for those %d, vectors of neighbors read by "+
				"the writes of the inserts %.2f an insert", tt.rescore, stats.Inserted, stats.OwnSorted,
				float64(stats.InverseChecks)/inserts, float64(stats.InverseEdges)/inserts,
				float64(stats.InverseExact)/inserts, stats.InverseExactReads.N, float64(stats.InverseVectors.N)/inserts)
			if tt.rescore > 0 {
				require.Zero(t, stats.OwnSorted, "a search that rescored ranks the own list by the exact distances")
				require.Zero(t, stats.InverseExact, "a search that rescored decides its offers by its own distances")
				require.Zero(t, stats.InverseExactReads.N, "nor reads a vector for them")
				return
			}
			require.Positive(t, stats.OwnSorted, "the estimates ranked own lists out of order: what the sort is for")
			require.Equal(t, stats.InverseChecks, stats.InverseExact, "every offer checked is decided by the exact distance")
			require.Zero(t, stats.InverseExactReads.N, "the own list has an edge to every neighbor offered one")
		})
	}
}
