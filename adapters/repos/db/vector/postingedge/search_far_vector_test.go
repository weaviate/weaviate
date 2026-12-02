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
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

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

	limit := searchLoadLimit
	t.Cleanup(func() { searchLoadLimit = limit })
	tests := []struct {
		name  string
		limit func(ef int) int
	}{
		{name: "without the limit of loads", limit: func(int) int { return 1 << 30 }},
		{name: "with the limit of loads", limit: limit},
	}
	for _, tt := range tests {
		searchLoadLimit = tt.limit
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
