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

package db

import (
	"errors"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sortedHits returns a search over a fixed distance-ordered hit list, and a
// pointer to the k values it was asked for.
func sortedHits(dists []float32) (func(k int) ([]uint64, []float32, error), *[]int) {
	asked := &[]int{}
	return func(k int) ([]uint64, []float32, error) {
		*asked = append(*asked, k)
		n := min(k, len(dists))
		ids := make([]uint64, n)
		for i := range ids {
			ids[i] = uint64(i)
		}
		return ids, dists[:n], nil
	}, asked
}

func TestSearchWholeTies(t *testing.T) {
	tests := []struct {
		name      string
		dists     []float32
		limit     int
		wantLen   int
		wantAsked []int
	}{
		{
			name:  "no tie at the limit reads one extra hit and drops it",
			dists: []float32{0.1, 0.2, 0.3, 0.4}, limit: 2,
			wantLen: 2, wantAsked: []int{3},
		},
		{
			name:  "tie group filling the first read is read again before a hit past it shows",
			dists: []float32{0.1, 0.2, 0.2, 0.2, 0.3}, limit: 2,
			wantLen: 4, wantAsked: []int{3, 6},
		},
		{
			name:  "tie group longer than the first read doubles until a hit past it",
			dists: []float32{0.1, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.3}, limit: 2,
			wantLen: 9, wantAsked: []int{3, 6, 12},
		},
		{
			name:  "tie group runs to the end of the index",
			dists: []float32{0.2, 0.2, 0.2, 0.2, 0.2}, limit: 1,
			wantLen: 5, wantAsked: []int{2, 4, 8},
		},
		{
			name:  "fewer hits than the limit",
			dists: []float32{0.1, 0.2}, limit: 5,
			wantLen: 2, wantAsked: []int{6},
		},
		{
			name:  "limit equals the hit count with no tie",
			dists: []float32{0.1, 0.2}, limit: 2,
			wantLen: 2, wantAsked: []int{3},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			search, asked := sortedHits(tt.dists)
			ids, dists, err := searchWholeTies(tt.limit, search)
			require.NoError(t, err)
			assert.Len(t, ids, tt.wantLen)
			assert.Equal(t, tt.dists[:tt.wantLen], dists)
			assert.Equal(t, tt.wantAsked, *asked)
		})
	}

	t.Run("depth is capped", func(t *testing.T) {
		dists := make([]float32, maxTieDepth+5)
		search, asked := sortedHits(dists)
		ids, _, err := searchWholeTies(2, search)
		require.NoError(t, err)
		assert.Len(t, ids, maxTieDepth)
		assert.Equal(t, maxTieDepth, (*asked)[len(*asked)-1])
	})

	t.Run("search error is returned", func(t *testing.T) {
		boom := errors.New("boom")
		_, _, err := searchWholeTies(2, func(int) ([]uint64, []float32, error) { return nil, nil, boom })
		require.ErrorIs(t, err, boom)
	})
}

func TestCutBoundaryTie(t *testing.T) {
	uuidOf := map[uint64]strfmt.UUID{
		1: "a1", 2: "d4", 3: "b2", 4: "c3", 5: "", 6: "e5",
	}
	lookup := func(ids []uint64) ([]strfmt.UUID, error) {
		out := make([]strfmt.UUID, len(ids))
		for i, id := range ids {
			out[i] = uuidOf[id]
		}
		return out, nil
	}
	tests := []struct {
		name  string
		ids   []uint64
		dists []float32
		limit int
		want  []uint64
	}{
		{
			name: "nothing past the limit is untouched",
			ids:  []uint64{2, 1}, dists: []float32{0.1, 0.2}, limit: 2,
			want: []uint64{2, 1},
		},
		{
			name: "no tie at the limit cuts in place",
			ids:  []uint64{2, 1, 3}, dists: []float32{0.1, 0.2, 0.3}, limit: 2,
			want: []uint64{2, 1},
		},
		{
			name: "tie group at the limit is cut by uuid",
			ids:  []uint64{1, 2, 3, 4}, dists: []float32{0.1, 0.2, 0.2, 0.2}, limit: 2,
			want: []uint64{1, 3},
		},
		{
			name: "tie group starting before the limit is reordered whole",
			ids:  []uint64{2, 3, 4, 1, 6}, dists: []float32{0.2, 0.2, 0.2, 0.2, 0.3}, limit: 3,
			want: []uint64{1, 3, 4},
		},
		{
			name: "doc id without an object sorts last",
			ids:  []uint64{5, 2, 4}, dists: []float32{0.2, 0.2, 0.2}, limit: 2,
			want: []uint64{4, 2},
		},
		{
			name: "hits before the tie group keep their order",
			ids:  []uint64{6, 2, 4, 3}, dists: []float32{0.1, 0.2, 0.2, 0.2}, limit: 2,
			want: []uint64{6, 3},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ids, dists, err := cutBoundaryTie(tt.ids, tt.dists, tt.limit, lookup)
			require.NoError(t, err)
			assert.Equal(t, tt.want, ids)
			assert.Equal(t, tt.dists[:len(tt.want)], dists)
		})
	}

	t.Run("lookup error is returned", func(t *testing.T) {
		boom := errors.New("boom")
		_, _, err := cutBoundaryTie([]uint64{1, 2, 3}, []float32{0.2, 0.2, 0.2}, 2,
			func([]uint64) ([]strfmt.UUID, error) { return nil, boom })
		require.ErrorIs(t, err, boom)
	})
}
