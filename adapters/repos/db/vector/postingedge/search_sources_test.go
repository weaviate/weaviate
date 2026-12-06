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
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// nthSmallest returns, for every position, the value a sort leaves there,
// and leaves the values it was given, in another order.
func TestNthSmallestIsWhatASortLeavesThere(t *testing.T) {
	t.Parallel()
	type row struct {
		name   string
		values []float32
	}
	tests := []row{
		{name: "one value", values: []float32{3}},
		{name: "two in order", values: []float32{1, 2}},
		{name: "two out of order", values: []float32{2, 1}},
		{name: "all the same", values: []float32{5, 5, 5, 5, 5}},
		{name: "in order", values: []float32{1, 2, 3, 4, 5, 6, 7}},
		{name: "in the opposite order", values: []float32{7, 6, 5, 4, 3, 2, 1}},
		{name: "with repeats", values: []float32{3, 1, 3, 2, 1, 3, 2, 2}},
		{name: "with one that is infinite", values: []float32{inf32, 1, 0, 2}},
		{name: "with negative ones", values: []float32{-0.5, 0.25, -1, 0, 0.25}},
	}
	rng := rand.New(rand.NewPCG(41, 7))
	for _, size := range []int{3, 16, 17, 64, 65, 260, 300} {
		drawn := make([]float32, size)
		for i := range drawn {
			drawn[i] = rng.Float32()
		}
		tests = append(tests, row{name: fmt.Sprintf("%d drawn at random", size), values: drawn})
		// Estimates of a code repeat: a few values, many times each.
		few := make([]float32, size)
		for i := range few {
			few[i] = float32(rng.IntN(5)) / 4
		}
		tests = append(tests, row{name: fmt.Sprintf("%d of five values", size), values: few})
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sorted := slices.Clone(tt.values)
			slices.Sort(sorted)
			for n := range tt.values {
				values := slices.Clone(tt.values)
				require.Equal(t, sorted[n], nthSmallest(values, n), "position %d", n)
				slices.Sort(values)
				require.Equal(t, sorted, values, "position %d: the values it was given", n)
			}
		})
	}
}

// The limit of sources lowers the source cut of a posting to the estimate of
// the limit-th nearest of the members within it, and leaves it where it was
// while no more members than the limit are within it. A deleted member, whose
// estimate is not a number, is no source and takes no place of one.
func TestLimitSourcesKeepsTheNearestWithinTheCut(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		dists []float32
		cut   float32
		limit int
		// want is the cut it returns, and sources how many members are
		// within it.
		want    float32
		sources int
	}{
		{name: "fewer members within the cut than the limit", dists: []float32{0.1, 0.5, 0.3}, cut: 1, limit: 4, want: 1, sources: 3},
		{name: "as many as the limit", dists: []float32{0.1, 0.5, 0.3}, cut: 1, limit: 3, want: 1, sources: 3},
		{name: "more than the limit", dists: []float32{0.4, 0.1, 0.5, 0.3, 0.2}, cut: 1, limit: 2, want: 0.2, sources: 2},
		{name: "a limit of one", dists: []float32{0.4, 0.1, 0.5}, cut: 1, limit: 1, want: 0.1, sources: 1},
		{
			name:  "those beyond the cut take no place",
			dists: []float32{0.4, 2, 0.1, 3, 0.3}, cut: 1, limit: 3, want: 1, sources: 3,
		},
		{
			name:  "those beyond the cut are left out before the nearest are counted",
			dists: []float32{0.4, 2, 0.1, 3, 0.3}, cut: 1, limit: 2, want: 0.3, sources: 2,
		},
		{name: "with no cut yet", dists: []float32{0.4, 0.1, 0.5}, cut: inf32, limit: 2, want: 0.4, sources: 2},
		{
			name:  "a deleted member is no source",
			dists: []float32{deletedDist, 0.2, 0.1, deletedDist, 0.3}, cut: inf32, limit: 2, want: 0.2, sources: 2,
		},
		{
			name:  "deleted members take no place",
			dists: []float32{deletedDist, 0.2, 0.1, deletedDist}, cut: inf32, limit: 2, want: inf32, sources: 2,
		},
		{
			name:  "members at the estimate of the last one are sources too",
			dists: []float32{0.2, 0.1, 0.2, 0.2, 0.5}, cut: 1, limit: 2, want: 0.2, sources: 4,
		},
		{name: "a posting with no member", cut: 1, limit: 2, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sc := &searchScratch{memberDist: slices.Clone(tt.dists)}
			got := sc.limitSources(tt.cut, tt.limit)
			require.Equal(t, tt.want, got, "the cut")
			sources := 0
			for i, dist := range sc.memberDist {
				// The estimates of the members stay as they were, in their
				// order: the edges are followed by them.
				if !math.IsNaN(float64(tt.dists[i])) {
					require.Equal(t, tt.dists[i], dist, "the estimate of member %d", i)
				}
				if dist <= got {
					sources++
				}
			}
			require.Equal(t, tt.sources, sources, "the members within it")
		})
	}
}

// A search with a limit of sources follows, of a loaded posting, the edges
// of the members of the best estimates within its source margin, as many as
// the limit, and scores the endpoints of those alone; without the limit, or
// with one no posting reaches, those of every member within the margin, as
// always. This drives one posting load by hand and checks it against the
// rule, member by member.
func TestSourceLimitFollowsTheEdgesOfTheNearestMembers(t *testing.T) {
	t.Parallel()
	provider := distancer.NewL2SquaredProvider()
	all := clusteredVectors(206, 24, 1, 301)
	vectors, queries := all[:200], all[200:]
	uc := smallConfig()
	uc.Distance = "l2-squared"
	index := buildTestIndex(t, vectors, provider, uc)
	st := index.state.Load()

	tests := []struct {
		name   string
		margin float32
		limit  int
		// limits tells that the limit leaves out a member within the margin
		// in some posting of the fixture.
		limits bool
	}{
		{name: "no limit and no margin", margin: 0, limit: 0},
		{name: "no limit, a margin", margin: 1, limit: 0},
		{name: "a limit no posting reaches", margin: 0, limit: 1 << 20},
		{name: "a limit of eight, no margin", margin: 0, limit: 8, limits: true},
		{name: "a limit of eight, a margin", margin: 1, limit: 8, limits: true},
		{name: "a limit of one", margin: 0, limit: 1, limits: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limited := false
			const ef = 10
			for qi, query := range queries {
				p := uint32(qi * 7 % st.postings.postings())
				post := st.postings.load(p)

				sc := st.borrowScratch()
				sc.pool.reset(uc.RescoreLimit)
				sc.stop.reset(ef)
				var stats SearchStats
				search := st.newPostingSearch(sc, query, &sc.stop, tt.margin, &stats)
				search.sourceLimit = tt.limit
				sc.markLoaded(p)
				require.NoError(t, search.load(p))
				scored := len(sc.unscored)
				st.returnScratch(sc)

				// The rule, from scratch: the members within the margin of
				// the ef-th best estimate, and of those, the limit of the
				// best estimates, with those at the estimate of the last.
				estimator := st.quantizer.NewEstimator(query)
				estimates := make([]float32, len(post.docIDs))
				var best topK
				best.reset(ef)
				for i := range post.docIDs {
					dist, err := estimator.Distance(post.codes[i*st.postings.codeWords : (i+1)*st.postings.codeWords])
					require.NoError(t, err)
					estimates[i] = dist
					best.push(uint64(i), dist)
				}
				cut := inf32
				if tt.margin > 0 {
					cut = best.worst() + tt.margin
				}
				var within []float32
				for _, dist := range estimates {
					if dist <= cut {
						within = append(within, dist)
					}
				}
				if tt.limit > 0 && len(within) > tt.limit {
					slices.Sort(within)
					cut = within[tt.limit-1]
					limited = true
				}
				wantCut, wantEdgesCut, wantFollowed := 0, 0, 0
				for i, dist := range estimates {
					if dist > cut {
						wantCut++
						wantEdgesCut += len(post.edgesOf(i))
					} else {
						wantFollowed += len(post.edgesOf(i))
					}
				}

				require.Equal(t, wantCut, stats.SourcesCut, "query %d: the members whose edges are not followed", qi)
				require.Equal(t, wantEdgesCut, stats.EdgesCut, "query %d", qi)
				require.Equal(t, wantFollowed, stats.EdgesFollowed, "query %d", qi)
				require.Equal(t, len(post.edges), stats.EdgesCut+stats.EdgesFollowed, "every edge is cut or followed")
				require.Equal(t, scored, stats.EndpointsScored)
			}
			assert.Equal(t, tt.limits, limited, "the limit leaves out a member within the margin in this fixture")
		})
	}
}
