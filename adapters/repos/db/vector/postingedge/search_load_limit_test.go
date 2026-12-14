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
	all := normalizedCopy(manifoldVectors(2020, 64, 8, 0.1, 5))
	vectors, queries := all[:2000], all[2000:]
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
