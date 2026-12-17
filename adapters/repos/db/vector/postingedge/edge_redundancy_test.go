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

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// edgeRedundancy tells how the edges of the vectors spread over the postings
// they lead to. A search scores an endpoint only to rank the posting it lives
// in, by the nearest endpoint that leads there, so an edge whose target
// posting a nearer edge of the same vector already leads to adds an endpoint
// to score and no posting to rank. Such an edge is shared here.
type edgeRedundancy struct {
	Vectors int `json:"vectors"`
	Edges   int `json:"edges"`
	// Targets is the distinct target postings of each vector, summed.
	Targets int `json:"targets"`
	// Shared is the edges whose target posting a nearer edge of the same
	// vector leads to: Edges - Targets.
	Shared int `json:"shared"`
	// VectorsWithShared is the vectors with at least one shared edge.
	VectorsWithShared int `json:"vectorsWithShared"`
	// ByRank[r] is about the edges of rank r of their vector, 0 the nearest.
	ByRank []edgeRankRow `json:"byRank"`
	// ByDegree[d] is about the vectors with d edges.
	ByDegree []edgeDegreeRow `json:"byDegree"`
	// TargetsHist[n] is the vectors whose edges lead to n distinct postings.
	TargetsHist []int `json:"targetsHist"`
	// SharedHist[n] is the vectors with n shared edges.
	SharedHist []int `json:"sharedHist"`
	// LargestHist[n] is the vectors whose most targeted posting takes n of
	// their edges.
	LargestHist []int `json:"largestHist"`
}

type edgeRankRow struct {
	Edges  int `json:"edges"`
	Shared int `json:"shared"`
}

type edgeDegreeRow struct {
	Vectors int `json:"vectors"`
	Targets int `json:"targets"`
}

// edgeRedundancyOf reads the edges in the form of the posting store (rows
// nearest first) against the posting of every slot.
func edgeRedundancyOf(edgeStart, edges, postingOf []uint32) edgeRedundancy {
	r := edgeRedundancy{Edges: len(edges)}
	if len(edgeStart) == 0 {
		return r
	}
	r.Vectors = len(edgeStart) - 1
	count := func(hist []int, n int) []int {
		for len(hist) <= n {
			hist = append(hist, 0)
		}
		hist[n]++
		return hist
	}
	var targets []uint32 // the distinct target postings of a vector, in order
	var taken []int      // how many of its edges each of them takes
	for slot := 0; slot < r.Vectors; slot++ {
		row := edges[edgeStart[slot]:edgeStart[slot+1]]
		targets, taken = targets[:0], taken[:0]
		for rank, endpoint := range row {
			for len(r.ByRank) <= rank {
				r.ByRank = append(r.ByRank, edgeRankRow{})
			}
			r.ByRank[rank].Edges++
			target := postingOf[endpoint]
			if at := slices.Index(targets, target); at >= 0 {
				taken[at]++
				r.ByRank[rank].Shared++
				continue
			}
			targets = append(targets, target)
			taken = append(taken, 1)
		}
		shared := len(row) - len(targets)
		r.Targets += len(targets)
		r.Shared += shared
		if shared > 0 {
			r.VectorsWithShared++
		}
		for len(r.ByDegree) <= len(row) {
			r.ByDegree = append(r.ByDegree, edgeDegreeRow{})
		}
		r.ByDegree[len(row)].Vectors++
		r.ByDegree[len(row)].Targets += len(targets)
		r.TargetsHist = count(r.TargetsHist, len(targets))
		r.SharedHist = count(r.SharedHist, shared)
		largest := 0
		for _, n := range taken {
			largest = max(largest, n)
		}
		r.LargestHist = count(r.LargestHist, largest)
	}
	return r
}

func TestEdgeRedundancyOf(t *testing.T) {
	t.Parallel()
	// Slots 0..7 live in postings 0,0,1,1,2,2,3,3.
	postingOf := []uint32{0, 0, 1, 1, 2, 2, 3, 3}
	tests := []struct {
		name      string
		edgeStart []uint32
		edges     []uint32
		want      edgeRedundancy
	}{
		{
			name: "no index",
			want: edgeRedundancy{},
		},
		{
			name:      "vectors without edges",
			edgeStart: []uint32{0, 0, 0},
			want: edgeRedundancy{
				Vectors: 2, ByDegree: []edgeDegreeRow{{Vectors: 2}},
				TargetsHist: []int{2}, SharedHist: []int{2}, LargestHist: []int{2},
			},
		},
		{
			name: "every edge into a posting of its own",
			// slot 0 -> slots 2, 4, 6 (postings 1, 2, 3)
			edgeStart: []uint32{0, 3},
			edges:     []uint32{2, 4, 6},
			want: edgeRedundancy{
				Vectors: 1, Edges: 3, Targets: 3,
				ByRank:      []edgeRankRow{{Edges: 1}, {Edges: 1}, {Edges: 1}},
				ByDegree:    []edgeDegreeRow{{}, {}, {}, {Vectors: 1, Targets: 3}},
				TargetsHist: []int{0, 0, 0, 1}, SharedHist: []int{1}, LargestHist: []int{0, 1},
			},
		},
		{
			name: "a nearer edge already leads to the posting",
			// slot 0 -> slots 2, 3, 4 (postings 1, 1, 2): the second is shared.
			// slot 1 -> slots 6, 4, 7, 5 (postings 3, 2, 3, 2): the third and
			// the fourth are shared, two postings take two edges each.
			// slot 2 -> nothing.
			edgeStart: []uint32{0, 3, 7, 7},
			edges:     []uint32{2, 3, 4, 6, 4, 7, 5},
			want: edgeRedundancy{
				Vectors: 3, Edges: 7, Targets: 4, Shared: 3, VectorsWithShared: 2,
				ByRank:      []edgeRankRow{{Edges: 2}, {Edges: 2, Shared: 1}, {Edges: 2, Shared: 1}, {Edges: 1, Shared: 1}},
				ByDegree:    []edgeDegreeRow{{Vectors: 1}, {}, {}, {Vectors: 1, Targets: 2}, {Vectors: 1, Targets: 2}},
				TargetsHist: []int{1, 0, 2}, SharedHist: []int{1, 1, 1}, LargestHist: []int{1, 0, 2},
			},
		},
		{
			name: "every edge into one posting",
			// slot 4 -> slots 0, 1 (posting 0), slot 5 -> slot 0
			edgeStart: []uint32{0, 0, 0, 0, 0, 2, 3},
			edges:     []uint32{0, 1, 0},
			want: edgeRedundancy{
				Vectors: 6, Edges: 3, Targets: 2, Shared: 1, VectorsWithShared: 1,
				ByRank:      []edgeRankRow{{Edges: 2}, {Edges: 1, Shared: 1}},
				ByDegree:    []edgeDegreeRow{{Vectors: 4}, {Vectors: 1, Targets: 1}, {Vectors: 1, Targets: 1}},
				TargetsHist: []int{4, 2}, SharedHist: []int{5, 1}, LargestHist: []int{4, 1, 1},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := edgeRedundancyOf(tt.edgeStart, tt.edges, postingOf)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, got.Edges-got.Targets, got.Shared)
		})
	}
}

// On a build, the redundancy agrees with the edges it reads: every edge is
// counted once by rank and once by degree, and the shared edges are what is
// left over the distinct targets.
func TestEdgeRedundancyOfABuild(t *testing.T) {
	t.Parallel()
	vectors := clusteredVectors(200, 24, 4, 914)
	uc := smallConfig()
	uc.Distance = "l2-squared"
	index := buildTestIndex(t, vectors, distancer.NewL2SquaredProvider(), uc)
	st := index.state.Load()
	r := edgeRedundancyOf(st.postings.edgeStart, st.postings.edges, st.side.postingOf)

	assert.Equal(t, st.postings.vectors(), r.Vectors)
	assert.Equal(t, len(st.postings.edges), r.Edges)
	byRank, byDegree, targets := 0, 0, 0
	for _, row := range r.ByRank {
		byRank += row.Edges
	}
	for d, row := range r.ByDegree {
		byDegree += d * row.Vectors
		targets += row.Targets
	}
	assert.Equal(t, r.Edges, byRank)
	assert.Equal(t, r.Edges, byDegree)
	assert.Equal(t, r.Targets, targets)
	assert.Equal(t, r.Edges-r.Targets, r.Shared)
	// No edge leads into the posting of its own source.
	for slot := 0; slot < r.Vectors; slot++ {
		for _, endpoint := range st.postings.edgesOf(uint32(slot)) {
			assert.NotEqual(t, st.side.postingOf[slot], st.side.postingOf[endpoint])
		}
	}
}
