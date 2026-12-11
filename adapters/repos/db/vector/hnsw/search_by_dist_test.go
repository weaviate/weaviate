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

package hnsw

import (
	"context"
	"fmt"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
)

func TestSearchByDistParams(t *testing.T) {
	t.Run("param iteration", func(t *testing.T) {
		params := newSearchByDistParams(-1)
		assert.Equal(t, 0, params.offset)
		assert.Equal(t, DefaultSearchByDistInitialLimit, params.limit)
		assert.Equal(t, 100, params.totalLimit)

		params.iterate()
		assert.Equal(t, 100, params.offset)
		assert.Equal(t, 1000, params.limit)
		assert.Equal(t, 1100, params.totalLimit)
		assert.False(t, params.maxLimitReached())
	})

	t.Run("last page stops at the maximum", func(t *testing.T) {
		params := newSearchByDistParams(1000)

		params.iterate()
		assert.Equal(t, 100, params.offset)
		assert.Equal(t, 1000, params.totalLimit)
		assert.False(t, params.maxLimitReached())

		params.iterate()
		assert.True(t, params.maxLimitReached())
	})
}

// Paging stops at the maximum, not before it, and never returns an id twice
// although a larger search orders tied results differently.
func TestSearchByVectorDistancePages(t *testing.T) {
	const matching, nonMatching = 1500, 500

	// returns min(k, total) results: the matching ids at distance 0, in an
	// order that depends on k, then the non-matching ones at distance 1
	search := func(_ context.Context, _ []float32, k int, _ helpers.AllowList) ([]uint64, []float32, error) {
		n := min(k, matching+nonMatching)
		ids, dists := make([]uint64, n), make([]float32, n)
		for i := range n {
			ids[i] = uint64(i)
			if i < matching {
				ids[i] = uint64((i + k) % matching)
			} else {
				dists[i] = 1
			}
		}
		return ids, dists, nil
	}
	logger, _ := test.NewNullLogger()

	for _, tc := range []struct {
		maxLimit int64
		want     int
	}{
		{maxLimit: -1, want: matching},
		{maxLimit: 10_000, want: matching},
		{maxLimit: 1000, want: 1000},
		{maxLimit: 50, want: 50},
		{maxLimit: 0, want: 0},
	} {
		t.Run(fmt.Sprintf("maxLimit=%d", tc.maxLimit), func(t *testing.T) {
			ids, _, err := searchByVectorDistance(t.Context(), []float32{1}, 0.5, tc.maxLimit, nil, search, logger)
			require.NoError(t, err)
			require.Len(t, ids, tc.want)
			seen := make(map[uint64]struct{}, len(ids))
			for _, id := range ids {
				require.Less(t, id, uint64(matching))
				require.NotContains(t, seen, id, "duplicate id")
				seen[id] = struct{}{}
			}
		})
	}
}

func TestSearchByVectorDistanceUniqueResults(t *testing.T) {
	vectors, queries := testinghelpers.RandomVecs(5000, 1, 32)
	index := createEmptyHnswIndexForTests(t, func(ctx context.Context, id uint64) ([]float32, error) {
		return vectors[id], nil
	})
	for i, vec := range vectors {
		require.NoError(t, index.Add(t.Context(), uint64(i), vec))
	}

	_, all, err := index.SearchByVector(t.Context(), queries[0], len(vectors), nil)
	require.NoError(t, err)
	threshold := all[1499]

	ids, dists, err := index.SearchByVectorDistance(t.Context(), queries[0], threshold, -1, nil)
	require.NoError(t, err)
	require.NotEmpty(t, ids)
	seen := make(map[uint64]struct{}, len(ids))
	for i, id := range ids {
		require.NotContains(t, seen, id, "duplicate id")
		seen[id] = struct{}{}
		require.LessOrEqual(t, dists[i], threshold+1e-6)
	}

	ids, _, err = index.SearchByVectorDistance(t.Context(), queries[0], threshold, 0, nil)
	require.NoError(t, err)
	require.Empty(t, ids)
}
