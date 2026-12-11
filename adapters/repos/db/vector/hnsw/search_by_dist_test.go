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
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
)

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
