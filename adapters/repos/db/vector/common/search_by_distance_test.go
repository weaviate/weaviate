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

package common

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
)

func TestSearchByDistance(t *testing.T) {
	const matching, nonMatching = 1500, 500

	// returns min(k, total) results: the matching ids at distance 0, in an
	// order that depends on k like tied results of a real search, then the
	// non-matching ones at distance 1
	newSearch := func(ks *[]int) SearchByVectorFunc[[]float32] {
		return func(_ context.Context, _ []float32, k int, _ helpers.AllowList) ([]uint64, []float32, error) {
			*ks = append(*ks, k)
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
	}
	logger, _ := test.NewNullLogger()

	for _, tc := range []struct {
		maxLimit int64
		want     int
		wantKs   []int
	}{
		{maxLimit: -1, want: matching, wantKs: []int{100, 1000, 10_000}},
		{maxLimit: 10_000, want: matching, wantKs: []int{100, 1000, 10_000}},
		{maxLimit: 1000, want: 1000, wantKs: []int{100, 1000}},
		{maxLimit: 50, want: 50, wantKs: []int{50}},
		{maxLimit: 0, want: 0, wantKs: nil},
	} {
		t.Run(fmt.Sprintf("maxLimit=%d", tc.maxLimit), func(t *testing.T) {
			var ks []int
			ids, dists, err := SearchByDistance(t.Context(), []float32{1}, 0.5, tc.maxLimit, nil, newSearch(&ks), logger)
			require.NoError(t, err)
			require.Equal(t, tc.wantKs, ks)
			require.Len(t, ids, tc.want)
			require.Len(t, dists, tc.want)
			seen := make(map[uint64]struct{}, len(ids))
			for _, id := range ids {
				require.Less(t, id, uint64(matching))
				require.NotContains(t, seen, id, "duplicate id")
				seen[id] = struct{}{}
			}
		})
	}

	t.Run("NaN distances and threshold match nothing", func(t *testing.T) {
		nan := float32(math.NaN())
		for _, tc := range []struct {
			name      string
			dist      float32
			threshold float32
		}{
			{name: "NaN distance", dist: nan, threshold: 0.5},
			{name: "NaN threshold", dist: 0, threshold: nan},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var ks []int
				search := func(_ context.Context, _ []float32, k int, _ helpers.AllowList) ([]uint64, []float32, error) {
					ks = append(ks, k)
					n := min(k, 10_000)
					ids, dists := make([]uint64, n), make([]float32, n)
					for i := range n {
						ids[i], dists[i] = uint64(i), tc.dist
					}
					return ids, dists, nil
				}
				ids, dists, err := SearchByDistance(t.Context(), []float32{1}, tc.threshold, -1, nil, search, logger)
				require.NoError(t, err)
				require.Empty(t, ids)
				require.Empty(t, dists)
				require.Equal(t, []int{DefaultSearchByDistInitialLimit}, ks)
			})
		}
	})

	t.Run("canceled context", func(t *testing.T) {
		var ks []int
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, _, err := SearchByDistance(ctx, []float32{1}, 0.5, -1, nil, newSearch(&ks), logger)
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, ks)
	})
}
