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

// Paging stops at the maximum, not before it.
func TestSearchByVectorDistancePages(t *testing.T) {
	const matching, nonMatching = 1500, 500

	// returns the k nearest of matching ids at distance 0 and nonMatching at 1
	search := func(_ context.Context, _ []float32, k int, _ helpers.AllowList) ([]uint64, []float32, error) {
		n := min(k, matching+nonMatching)
		ids, dists := make([]uint64, n), make([]float32, n)
		for i := range n {
			ids[i] = uint64(i)
			if i >= matching {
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
	} {
		t.Run(fmt.Sprintf("maxLimit=%d", tc.maxLimit), func(t *testing.T) {
			ids, _, err := searchByVectorDistance(t.Context(), []float32{1}, 0.5, tc.maxLimit, nil, search, logger)
			require.NoError(t, err)
			require.Len(t, ids, tc.want)
		})
	}
}
