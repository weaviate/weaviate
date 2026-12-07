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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// The limit of loads set on an index is the limit of its searches and of no
// other index's: two indexes over the same vectors, one with no load past its
// entry postings, search as their own limits say, and once the limit is
// taken off the first loads past its entry postings again.
func TestSearchLoadLimitIsOfItsIndex(t *testing.T) {
	t.Parallel()
	const k = 10
	provider := distancer.NewCosineDistanceProvider()
	// 1 000 vectors in postings of 10: some 100 postings, past what a query
	// loads from its entry postings. The two builds are the whole cost of the
	// test (2 000 took 74 s of CPU with the race detector and atomic
	// coverage).
	all := normalizedCopy(manifoldVectors(1020, 64, 8, 0.1, 5))
	vectors, queries := all[:1000], all[1000:]
	uc := NewDefaultUserConfig()
	uc.TargetPostingSize = 10
	uc.BuildProbe = 32
	limited := buildTestIndex(t, vectors, provider, uc)
	other := buildTestIndex(t, vectors, provider, uc)
	ef := max(int(limited.ef.Load()), k)
	entries := int(limited.entryPostings.Load())

	// most is the most postings a query loads in the index.
	most := func(index *Index) int {
		out := 0
		for _, query := range queries {
			_, _, stats, err := index.SearchByVectorWithStats(context.Background(), query, k, nil)
			require.NoError(t, err)
			out = max(out, stats.PostingsLoaded)
		}
		return out
	}

	limited.setSearchLoadLimit(func(int) int { return 0 })
	require.Zero(t, limited.searchLoadLimit(ef))
	require.Equal(t, defaultSearchLoadLimit(ef), other.searchLoadLimit(ef))
	require.Equal(t, entries, most(limited), "no load past the entry postings")
	require.Greater(t, most(other), entries, "the other index loads past its entry postings")

	limited.setSearchLoadLimit(nil)
	require.Equal(t, defaultSearchLoadLimit(ef), limited.searchLoadLimit(ef))
	require.Greater(t, most(limited), entries, "the default limit again")
}
