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

package hfresh

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
)

// TestFlatSearchTieOrderAcrossK pins that the filtered brute-force fallback
// returns tied candidates in ascending id order and that a search for k hits
// is a prefix of a search for k+1 hits, so a paged search never repeats or
// skips a tied object.
func TestFlatSearchTieOrderAcrossK(t *testing.T) {
	const n = 40
	vectors, queries := testinghelpers.RandomVecs(n, 1, 32)
	testinghelpers.Normalize(vectors)
	testinghelpers.Normalize(queries)
	query := queries[0]
	tied := []uint64{3, 9, 15, 21, 27, 33}
	for i := len(tied) - 1; i >= 0; i-- {
		vectors[tied[i]] = query
	}

	index := newSearchTestIndex(t, vectors, nil)

	allowIDs := make([]uint64, n)
	for i := range allowIDs {
		allowIDs[i] = uint64(i)
	}
	allowList := helpers.NewAllowList(allowIDs...)

	previous := []uint64{}
	for k := 1; k <= len(tied); k++ {
		ids, _, err := index.SearchByVector(t.Context(), query, k, allowList, nil)
		require.NoError(t, err)
		require.Len(t, ids, k)
		assert.Equal(t, previous, ids[:len(previous)], "k=%d does not extend k=%d", k, k-1)
		assert.Equal(t, tied[:k], ids, "tied ids are not in ascending id order at k=%d", k)
		previous = ids
	}
}
