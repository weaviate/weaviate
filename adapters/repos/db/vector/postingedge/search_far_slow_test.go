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

//go:build integrationTestSlow

package postingedge

import (
	"context"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// The two searches of TestSearchFarFromEverything (search_far_test.go) at
// the size they were found at in the unit tests first: 20 000 vectors of
// 1 536 dimensions in postings of 10, with the routing code of 512 bits of
// the 1M index. The unit test reaches the same failures without its fixes on
// one index of 8 000 vectors of 768 dimensions in postings of 4; what only
// this size shows is that a far query runs away past the limit with the
// routing code of 512 bits, the width of the index at 1M: at 768 dimensions
// it does only with 128 bits.
//
// And the two searches of TestSearchFarFromEverything as the unit tests had
// them until the unit job of the CI ran out of time
// (TestSearchOfAFarVectorOrQueryIn8000): over one index of 8 000 vectors of
// 768 dimensions in postings of 4, some 2 000 postings, with the default
// limit of loads, which a far query passes there without it. The unit test
// keeps both searches on an index of 2 400 with a limit of its own.
//
// # How to run them
//
// They are under the tag of the slow integration tests, integrationTestSlow,
// which no job of the CI runs with this package: they run by hand, from the
// root of the repository, and whoever changes the far list, the limit of
// loads of a search or the routing code runs them before the change goes in:
//
//	go test -count 1 -tags integrationTestSlow -run TestSearchOfAFar ./adapters/repos/db/vector/postingedge/
//
// The tag adds these three tests to those of the package and takes none
// away, so -run is what keeps the rest from running. The three take 6 to 12
// seconds together on a laptop of 10 cores, the third one of them, and none
// needs the race detector: what they pin is how many postings a search loads
// and what it returns, with one caller.
//
// Why not the plain integration tag: under integrationTest the job of the
// integration tests of the vector packages would run this whole package, as
// it runs every package whose test files change with the tag, with the race
// detector and the coverage of all of adapters/repos. These two take 44
// minutes each there on a laptop, where the job has 50 for every package.

// A vector of the index nearly orthogonal to all the others is far from
// every centroid, its own posting's included, and no edge leads to it: no
// other vector has it among its neighbors. A search of that very vector
// reaches its posting only if it loads most of the index, and with the limit
// of loads (searchLoadLimit) it may never get there: a vector of the index
// that a search of itself does not find.
//
// Found at 1M (bench-report.md of feat/posting-edge-index, 2026-12-01): over
// the index of dbpedia-openai-1000k with routing codes of 512 bits, of the 63
// vectors far from everything, 61 find themselves at ef 21 without the limit
// and 58 with it; 63 and 60 at ef 160. The two that never do at ef 21 are at
// a cosine distance of 0.99 to 1.01 of every centroid; their own posting's
// is the 121st and the 691st nearest.
//
// Here, in an index of some 2 000 postings, the own posting of a far vector
// ranks from about the 20th to about the 1 800th nearest centroid to it, and
// 23 to 35 of the 40 do not find themselves (the build is not deterministic),
// as many with the limit as without it: their searches stop by themselves
// before they reach it.
//
// The list of far vectors (far.go) fixes it: every search scores the vectors
// far from the centroid of their posting, whatever it loads.
func TestSearchOfAFarVectorFindsItself(t *testing.T) {
	t.Parallel()
	const (
		k    = 10
		n    = 20000
		far  = 40
		dims = 1536
	)
	provider := distancer.NewCosineDistanceProvider()
	vectors := manifoldVectors(n, dims, 16, 0.1, 7)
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

	uc := NewDefaultUserConfig()
	uc.TargetPostingSize = 10
	index := buildTestIndex(t, vectors, provider, uc)
	st := index.state.Load()
	routing, err := st.quantizer.withBits(512)
	require.NoError(t, err)
	st, err = haloState(context.Background(), testLogger(), st, routing,
		func(id uint64) []float32 { return vectors[id] })
	require.NoError(t, err)
	index.state.Store(st)

	t.Cleanup(func() { index.setSearchLoadLimit(nil) })
	tests := []struct {
		name  string
		limit func(ef int) int
	}{
		{name: "without the limit of loads", limit: func(int) int { return 1 << 30 }},
		{name: "with the limit of loads", limit: nil}, // the default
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
			tt.name, len(lost), far, most, index.state.Load().postings.postings())
		assert.Emptyf(t, lost, "%s: vectors of the index that a search of themselves does not find", tt.name)
	}
}

// A query far from every vector of the index, nearly orthogonal to all of
// them, sees every distance in a narrow band. When the endpoints of the edges
// are ranked by a routing code that errs by more than the band is wide, some
// unloaded posting keeps seeming to hold an endpoint closer than the ef-th
// candidate, and the search would not stop until it had loaded most of the
// index. With the full code the same queries load what a near one does.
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
func TestSearchOfAFarQueryLoadsAtMostTheLimit(t *testing.T) {
	t.Parallel()
	const (
		k    = 10
		n    = 20000
		dims = 1536
	)
	provider := distancer.NewCosineDistanceProvider()
	all := manifoldVectors(n+50, dims, 16, 0.1, 7)
	vectors, near := all[:n], all[n:]
	for i := range vectors {
		vectors[i] = distancer.Normalize(vectors[i])
	}
	rng := rand.New(rand.NewPCG(9, 9))
	far := make([][]float32, 20)
	for i := range far {
		far[i] = make([]float32, dims)
		for j := range far[i] {
			far[i][j] = float32(rng.NormFloat64())
		}
	}

	uc := NewDefaultUserConfig()
	// Postings of about 10 vectors: an index of about 2 000 postings, more
	// than a far query is let load.
	uc.TargetPostingSize = 10
	index := buildTestIndex(t, vectors, provider, uc)
	postings := index.state.Load().postings.postings()
	ef := max(int(index.ef.Load()), k)
	entries, batch := int(index.entryPostings.Load()), int(index.loadBatch.Load())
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
		{name: "routing code of 512 bits", bits: 512},
	}
	for _, tt := range tests {
		if tt.bits > 0 {
			st := index.state.Load()
			routing, err := st.quantizer.withBits(tt.bits)
			require.NoError(t, err)
			st, err = haloState(context.Background(), testLogger(), st, routing,
				func(id uint64) []float32 { return vectors[id] })
			require.NoError(t, err)
			index.state.Store(st)
		}
		nearMost, farMost := most(near), most(far)
		t.Logf("%s: of %d postings, with a limit of %d past %d entries, a near query loads %d at most, a far one %d",
			tt.name, postings, limit, entries, nearMost, farMost)
		require.Lessf(t, nearMost, entries+limit,
			"%s: a near query loads %d postings: the limit of %d past %d entries may have cut it", tt.name, nearMost, limit, entries)
		require.LessOrEqualf(t, farMost, entries+limit+batch,
			"%s: a query far from every vector loads %d of %d postings, past the limit of %d (with %d entries and a round of %d)",
			tt.name, farMost, postings, limit, entries, batch)
	}
}

// The two searches of TestSearchFarFromEverything over the index of 8 000
// vectors in postings of 4 it had in the unit tests, with the default limit
// of loads.
func TestSearchOfAFarVectorOrQueryIn8000(t *testing.T) {
	t.Parallel()
	searchFarFromEverything(t, 8000, 0)
}
