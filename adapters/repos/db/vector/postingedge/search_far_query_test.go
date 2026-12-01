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
	"testing"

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
	limit := searchLoadLimit(ef)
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
