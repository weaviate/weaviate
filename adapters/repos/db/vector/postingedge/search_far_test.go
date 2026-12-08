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
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// manifoldVectors draws n vectors that lean one shared way and spread over a
// subspace of m dimensions, as real embeddings do: a vector drawn the same
// way has neighbors much nearer than the rest, and a vector drawn at random
// in the whole space is about as far from every one of them.
func manifoldVectors(n, dims, m int, noise float64, seed uint64) [][]float32 {
	rng := rand.New(rand.NewPCG(seed, 29))
	shared := make([]float64, dims)
	for j := range shared {
		shared[j] = rng.NormFloat64()
	}
	basis := make([][]float64, m)
	for c := range basis {
		basis[c] = make([]float64, dims)
		for j := range basis[c] {
			basis[c][j] = rng.NormFloat64() / math.Sqrt(float64(m))
		}
	}
	vectors := make([][]float32, n)
	z := make([]float64, m)
	for i := range vectors {
		for c := range z {
			z[c] = rng.NormFloat64()
		}
		vectors[i] = make([]float32, dims)
		for j := range vectors[i] {
			x := shared[j] + noise*rng.NormFloat64()
			for c := range z {
				x += z[c] * basis[c][j]
			}
			vectors[i][j] = float32(x)
		}
	}
	return vectors
}

// The searches of a vector or a query far from everything else, over one
// index: most of the time of the test is the build, whose exact assignment
// of every vector to its nearest centroid costs vectors × postings, and
// both need some 2 000 postings.
//
// A far vector. A vector of the index nearly orthogonal to all the others is
// far from every centroid, its own posting's included, and no edge leads to
// it: no other vector has it among its neighbors. A search of that very
// vector reaches its posting only if it loads most of the index, and with the
// limit of loads (searchLoadLimit) it may never get there: a vector of the
// index that a search of itself does not find.
//
// Found at 1M (bench-report.md of feat/posting-edge-index, 2026-12-01): over
// the index of dbpedia-openai-1000k with routing codes of 512 bits, of the 63
// vectors far from everything, 61 find themselves at ef 21 without the limit
// and 58 with it; 63 and 60 at ef 160. The two that never do at ef 21 are at
// a cosine distance of 0.99 to 1.01 of every centroid; their own posting's
// is the 121st and the 691st nearest.
//
// The list of far vectors (far.go) fixes it: every search scores the vectors
// far from the centroid of their posting, whatever it loads, nothing past its
// entry postings too.
//
// A far query. A query far from every vector of the index, nearly orthogonal
// to all of them, sees every distance in a narrow band. When the endpoints of
// the edges are ranked by a routing code that errs by more than the band is
// wide, some unloaded posting keeps seeming to hold an endpoint closer than
// the ef-th candidate, and the search would not stop until it had loaded most
// of the index. With the full code the same queries load what a near one
// does.
//
// Found at 1M (bench-report.md of feat/posting-edge-index, 2026-12-01): over
// the index of dbpedia-openai-1000k with routing codes of 512 bits, 63 of its
// vectors and one of its queries, far from everything (their nearest at a
// cosine distance of 0.87 to 0.98, with some 200 coordinates at exactly 0),
// load 1 509 to 2 925 of 4 107 postings at ef 20, where every other search of
// the 1 000 000 loads 245 at most. A garbage query, or the insert of a
// garbage vector, then reads most of the index.
//
// The fix bounds such a search (searchLoadLimit) without changing any search
// that stops by itself: a far query loads at most the limit, a near one stays
// under it, so the limit never cut it. It does not make a far query as cheap
// as a near one: the routing code cannot tell its candidates apart.
//
// Here, in an index of 8 000 vectors of 768 dimensions in postings of about
// 4, some 2 000 postings, built with a probe of 32, with the fixes taken out
// (15 runs of each):
//
//   - without the list of far vectors, 1 to 8 of the 40 far vectors do not
//     find themselves, as many with the limit as without it: their searches
//     stop by themselves before they reach their posting; with no load past
//     the entry postings, 3 to 12;
//   - without the limit, a far query loads 945 postings with routing codes
//     of 128 bits, past the 745 the limit lets it, and a near one 161 at
//     most.
//
// Smaller does not hold (with the default probe of 256): with 6 000 vectors
// in postings of 3, in 2 of 10 runs every far vector found itself but in the
// search with no load past its entry postings, and with 4 000 in postings of
// 2 no far query passed the limit. Under some 2 000 postings a search loads most of the index and
// every far vector finds itself. The routing code of 512 bits of the far
// vectors needs more than 512 dimensions, and at 768 a far query runs away
// only with a routing code narrower than those 512 bits, whose error is then
// as wide against the band of its distances. The same searches at the size
// they were found at, 20 000 vectors of 1 536 dimensions, are under the slow
// tag (search_far_slow_test.go).
//
// In the unit tests the index is of searchFarUnitVectors vectors in postings
// of about 4, some 750 postings, and the query of the second search is held
// to a limit of loads of the test, searchFarUnitLimit, under what a far query
// loads without one: what the default limit, of 600 and more, lets a search
// load is past most of such an index. The build of the index of 8 000 vectors
// was most of what the package cost with the race detector and the coverage
// of the CI (380 s of CPU, its exact assignment of every vector to its
// nearest centroid alone 200 s), and its searches are under the slow tag
// (TestSearchFarFromEverythingAtItsSize, search_far_slow_test.go). The search
// with no load past the entry postings is what the list of far vectors is
// pinned by at this size: without the list, far vectors are lost there.
func TestSearchFarFromEverything(t *testing.T) {
	t.Parallel()
	searchFarFromEverything(t, searchFarUnitVectors, searchFarUnitLimit)
}

const (
	// searchFarUnitVectors is the size of the index of the unit test of the
	// searches far from everything, and searchFarUnitLimit the limit of
	// loads the far query of its second search is held to.
	searchFarUnitVectors = 3000
	searchFarUnitLimit   = 150
)

// searchFarFromEverything runs the two searches of TestSearchFarFromEverything
// over an index of n vectors in postings of about 4. queryLimit is the limit
// of loads of the second search, 0 for the default one.
func searchFarFromEverything(t *testing.T, n, queryLimit int) {
	const (
		k          = 10
		dims       = 768
		far        = 40
		near       = 50
		farQueries = 20
	)
	provider := distancer.NewCosineDistanceProvider()
	all := manifoldVectors(n+near, dims, 16, 0.1, 7)
	vectors, nearQueries := all[:n:n], all[n:]
	rng := rand.New(rand.NewPCG(13, 13))
	for range far {
		vec := make([]float32, dims)
		for j := range vec {
			vec[j] = float32(rng.NormFloat64())
		}
		vectors = append(vectors, vec)
	}
	for i := range vectors {
		vectors[i] = distancer.Normalize(vectors[i])
	}
	rng = rand.New(rand.NewPCG(9, 9))
	farQueryVectors := make([][]float32, farQueries)
	for i := range farQueryVectors {
		farQueryVectors[i] = make([]float32, dims)
		for j := range farQueryVectors[i] {
			farQueryVectors[i][j] = float32(rng.NormFloat64())
		}
	}

	uc := NewDefaultUserConfig()
	// Postings of about 4 vectors: an index of about 2 000 postings, more
	// than a far query is let load.
	uc.TargetPostingSize = 4
	// A build probe of 32 in place of 256: the exact assignment keeps the
	// nearest probe centroids of every vector in a heap, the heaviest part
	// of the build with the race detector and atomic coverage (52 s against
	// 131 s for the test), and both failures stay.
	uc.BuildProbe = 32
	index := buildTestIndex(t, vectors, provider, uc)
	built := index.state.Load()
	postings := built.postings.postings()
	// withRouting stores the state of the index built, with the endpoints
	// of its edges ranked by routing codes of the given bits.
	withRouting := func(t *testing.T, bits int) {
		t.Helper()
		routing, err := built.quantizer.withBits(bits)
		require.NoError(t, err)
		st, err := haloState(context.Background(), testLogger(), built, routing,
			func(id uint64) []float32 { return vectors[id] })
		require.NoError(t, err)
		index.state.Store(st)
	}

	t.Run("a vector far from every other finds itself", func(t *testing.T) {
		withRouting(t, 512)
		t.Cleanup(func() { index.setSearchLoadLimit(nil) })
		tests := []struct {
			name  string
			limit func(ef int) int
		}{
			{name: "without the limit of loads", limit: func(int) int { return 1 << 30 }},
			{name: "with the limit of loads", limit: nil}, // the default
			{name: "with no load past the entry postings", limit: func(int) int { return 0 }},
		}
		for _, tt := range tests {
			index.setSearchLoadLimit(tt.limit)
			var lost []int
			most := 0
			for id := n; id < n+far; id++ {
				found, _, stats, err := index.SearchByVectorWithStats(context.Background(), vectors[id], k, nil)
				require.NoError(t, err)
				most = max(most, stats.PostingsLoaded)
				if !slices.Contains(found, uint64(id)) {
					lost = append(lost, id)
				}
			}
			t.Logf("%s: %d of %d vectors far from every other do not find themselves (%d postings loaded at most, of %d)",
				tt.name, len(lost), far, most, postings)
			assert.Emptyf(t, lost, "%s: vectors of the index that a search of themselves does not find", tt.name)
		}
	})

	t.Run("a query far from every vector loads at most the limit", func(t *testing.T) {
		ef := max(int(index.ef.Load()), k)
		entries, batch := int(index.entryPostings.Load()), int(index.loadBatch.Load())
		if queryLimit > 0 {
			index.setSearchLoadLimit(func(int) int { return queryLimit })
			t.Cleanup(func() { index.setSearchLoadLimit(nil) })
		}
		limit := index.searchLoadLimit(ef)
		require.Greater(t, postings, entries+limit+batch, "the index must hold more postings than a search is let load")

		// most is the most postings any of the queries loads.
		most := func(queries [][]float32) int {
			out := 0
			for _, query := range queries {
				_, _, stats, err := index.SearchByVectorWithStats(context.Background(), query, k, nil)
				require.NoError(t, err)
				out = max(out, stats.PostingsLoaded)
			}
			return out
		}
		tests := []struct {
			name string
			bits int // the routing code of the endpoints, 0 for the full code
		}{
			{name: "full code", bits: 0},
			{name: "routing code of 128 bits", bits: 128},
		}
		for _, tt := range tests {
			if tt.bits > 0 {
				withRouting(t, tt.bits)
			} else {
				index.state.Store(built)
			}
			nearMost, farMost := most(nearQueries), most(farQueryVectors)
			t.Logf("%s: of %d postings, with a limit of %d past %d entries, a near query loads %d at most, a far one %d",
				tt.name, postings, limit, entries, nearMost, farMost)
			require.Lessf(t, nearMost, entries+limit,
				"%s: a near query loads %d postings: the limit of %d past %d entries may have cut it", tt.name, nearMost, limit, entries)
			require.LessOrEqualf(t, farMost, entries+limit+batch,
				"%s: a query far from every vector loads %d of %d postings, past the limit of %d (with %d entries and a round of %d)",
				tt.name, farMost, postings, limit, entries, batch)
		}
		// Without a limit the far queries run away past it, with the routing
		// code of 128 bits: the limit is what held them.
		set := index.loadLimit.Load()
		index.setSearchLoadLimit(func(int) int { return 1 << 30 })
		unlimited := most(farQueryVectors)
		if set != nil {
			index.loadLimit.Store(set)
		} else {
			index.setSearchLoadLimit(nil)
		}
		t.Logf("routing code of 128 bits, without a limit: a far query loads %d at most", unlimited)
		require.Greater(t, unlimited, entries+limit+batch,
			"without a limit a far query loads %d postings, within the limit of %d past %d entries and a round of %d: "+
				"the index does not show a search that runs away", unlimited, limit, entries, batch)
	})
}
