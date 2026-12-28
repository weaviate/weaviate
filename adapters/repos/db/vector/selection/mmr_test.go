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

package selection

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/entities/searchparams"
)

func TestNew_MMRBalanceValidation(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()
	distFn := provider.SingleDist
	vecForID := makeVecForID(nil)

	tests := []struct {
		name    string
		balance float32
		wantErr bool
	}{
		{"below range", -0.1, true},
		{"above range", 1.1, true},
		{"lower bound", 0, false},
		{"upper bound", 1, false},
		{"midpoint", 0.5, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sel := &searchparams.Selection{MMR: &searchparams.SelectionMMR{Limit: 5, Balance: tt.balance}}
			s, err := New(sel, distFn, vecForID, 5)
			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, s)
			} else {
				require.NoError(t, err)
				assert.NotNil(t, s)
			}
		})
	}
}

// makeVecForID builds a simple vecForID backed by an in-memory map.
func makeVecForID(vecs map[uint64][]float32) func(ctx context.Context, id uint64) ([]float32, error) {
	return func(_ context.Context, id uint64) ([]float32, error) {
		v, ok := vecs[id]
		if !ok {
			return nil, fmt.Errorf("vector not found for id %d", id)
		}
		return v, nil
	}
}

func mmrSelect(provider distancer.Provider, vecs map[uint64][]float32, ids []uint64, queryDistances []float32, k int, lambda float32) ([]uint64, []float32, error) {
	distFn := provider.SingleDist
	vecForID := makeVecForID(vecs)
	return newMMRSelector(distFn, vecForID, k, lambda, 0).Select(context.Background(), ids, queryDistances)
}

func TestMMR_EmptyInput(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()

	ids, dists, err := mmrSelect(provider, nil, nil, nil, 5, 0.5)
	require.NoError(t, err)
	assert.Nil(t, ids)
	assert.Nil(t, dists)
}

func TestMMR_ZeroK(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()
	vecs := map[uint64][]float32{1: {1, 0}}

	ids, dists, err := mmrSelect(provider, vecs, []uint64{1}, []float32{0.1}, 0, 0.5)
	require.NoError(t, err)
	assert.Nil(t, ids)
	assert.Nil(t, dists)
}

func TestMMR_SingleCandidate(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()
	vecs := map[uint64][]float32{10: {1, 2, 3}}

	ids, dists, err := mmrSelect(provider, vecs, []uint64{10}, []float32{0.5}, 5, 0.5)
	require.NoError(t, err)
	assert.Equal(t, []uint64{10}, ids)
	assert.Equal(t, []float32{0.5}, dists)
}

func TestMMR_KEqualsN(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()
	vecs := map[uint64][]float32{
		1: {0, 0},
		2: {1, 0},
		3: {0, 1},
	}
	queryDists := []float32{0.1, 0.2, 0.3}

	ids, dists, err := mmrSelect(provider, vecs, []uint64{1, 2, 3}, queryDists, 3, 0.5)
	require.NoError(t, err)
	assert.Len(t, ids, 3)
	assert.Len(t, dists, 3)
	// First selected must be most relevant (lowest query distance).
	assert.Equal(t, uint64(1), ids[0])
	assert.Equal(t, float32(0.1), dists[0])
}

// TestMMR_NilVectorsExcluded: candidates with an empty vector must be excluded, not crash.
func TestMMR_NilVectorsExcluded(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()

	t.Run("some candidates have no vector", func(t *testing.T) {
		vecs := map[uint64][]float32{
			1: {1, 0},
			2: nil, // missing object
			3: {0, 1},
			4: {}, // empty vector
		}
		ids, dists, err := mmrSelect(provider, vecs, []uint64{1, 2, 3, 4}, []float32{0.1, 0.2, 0.3, 0.4}, 4, 0)
		require.NoError(t, err)
		assert.ElementsMatch(t, []uint64{1, 3}, ids)
		assert.Len(t, dists, 2)
	})

	t.Run("all candidates have no vector", func(t *testing.T) {
		vecs := map[uint64][]float32{1: nil, 2: {}}
		ids, dists, err := mmrSelect(provider, vecs, []uint64{1, 2}, []float32{0.1, 0.2}, 2, 0.5)
		require.NoError(t, err)
		assert.Nil(t, ids)
		assert.Nil(t, dists)
	})

	t.Run("most relevant candidate has no vector", func(t *testing.T) {
		// id 1 is most relevant but has no vector — must not become the seed.
		vecs := map[uint64][]float32{1: nil, 2: {1, 0}, 3: {0, 1}}
		ids, _, err := mmrSelect(provider, vecs, []uint64{1, 2, 3}, []float32{0.1, 0.2, 0.3}, 3, 0.5)
		require.NoError(t, err)
		assert.ElementsMatch(t, []uint64{2, 3}, ids)
		assert.NotContains(t, ids, uint64(1))
	})
}

func TestMMR_KGreaterThanN(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()
	vecs := map[uint64][]float32{
		1: {1, 0},
		2: {0, 1},
	}

	ids, dists, err := mmrSelect(provider, vecs, []uint64{1, 2}, []float32{0.1, 0.2}, 10, 0.5)
	require.NoError(t, err)
	// Should clamp to n=2.
	assert.Len(t, ids, 2)
	assert.Len(t, dists, 2)
}

func TestMMR_PureRelevance(t *testing.T) {
	// lambda=1: ignore diversity, return in order of query distance.
	provider := distancer.NewL2SquaredProvider()
	vecs := map[uint64][]float32{
		1: {0, 0},
		2: {10, 10},
		3: {5, 5},
	}
	queryDists := []float32{0.1, 0.9, 0.5}

	ids, dists, err := mmrSelect(provider, vecs, []uint64{1, 2, 3}, queryDists, 3, 1.0)
	require.NoError(t, err)
	// Pure relevance: sorted by ascending query distance.
	assert.Equal(t, []uint64{1, 3, 2}, ids)
	assert.Equal(t, []float32{0.1, 0.5, 0.9}, dists)
}

func TestMMR_PureDiversity(t *testing.T) {
	// lambda=0: ignore relevance, maximize diversity.
	provider := distancer.NewL2SquaredProvider()
	// Three vectors: two are identical (no diversity), one is far away.
	vecs := map[uint64][]float32{
		1: {0, 0},
		2: {0, 0.01},
		3: {10, 10},
	}
	// All have similar query distances so relevance doesn't matter.
	queryDists := []float32{0.5, 0.5, 0.5}

	ids, _, err := mmrSelect(provider, vecs, []uint64{1, 2, 3}, queryDists, 3, 0.0)
	require.NoError(t, err)
	// First pick: id 1 (or 2, tied by query dist, picks first encountered).
	assert.Equal(t, uint64(1), ids[0])
	// Second pick should be id 3 (farthest from id 1).
	assert.Equal(t, uint64(3), ids[1])
	// Third: id 2 (only one left).
	assert.Equal(t, uint64(2), ids[2])
}

func TestMMR_DiversityChangesOrder(t *testing.T) {
	// With two clusters near the query, MMR should pick one from each cluster
	// before picking the second from the same cluster.
	provider := distancer.NewL2SquaredProvider()

	// Cluster A: ids 1,2 near each other, slightly closer to query.
	// Cluster B: ids 3,4 near each other, slightly farther from query.
	vecs := map[uint64][]float32{
		1: {1, 0},
		2: {1.1, 0},
		3: {0, 10},
		4: {0, 10.1},
	}
	// Query distances: cluster A is closer.
	queryDists := []float32{0.1, 0.15, 0.5, 0.55}

	ids, _, err := mmrSelect(provider, vecs, []uint64{1, 2, 3, 4}, queryDists, 4, 0.5)
	require.NoError(t, err)
	// First: id 1 (most relevant).
	assert.Equal(t, uint64(1), ids[0])
	// Second: should be from cluster B (diverse from id 1), i.e. id 3 or 4.
	assert.Contains(t, []uint64{3, 4}, ids[1],
		"second pick should be from the other cluster for diversity")
}

func TestMMR_VecLoadError(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()
	failVecForID := func(_ context.Context, id uint64) ([]float32, error) {
		return nil, fmt.Errorf("disk read error for id %d", id)
	}

	sel := newMMRSelector(provider.SingleDist, failVecForID, 1, 0.5, 0)
	_, _, err := sel.Select(context.Background(), []uint64{1}, []float32{0.1})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "disk read error")
}

func TestMMR_ReturnsCorrectDistances(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()
	vecs := map[uint64][]float32{
		1: {0, 0},
		2: {5, 5},
		3: {10, 10},
	}
	queryDists := []float32{0.2, 0.8, 1.5}

	ids, dists, err := mmrSelect(provider, vecs, []uint64{1, 2, 3}, queryDists, 3, 0.7)
	require.NoError(t, err)
	require.Len(t, ids, 3)
	// Verify each returned distance matches the query distance for that id.
	idToDist := map[uint64]float32{1: 0.2, 2: 0.8, 3: 1.5}
	for i, id := range ids {
		assert.Equal(t, idToDist[id], dists[i],
			"distance for id %d should match input query distance", id)
	}
}

func TestMMR_LambdaZeroVsOne(t *testing.T) {
	// Verify that lambda=0 and lambda=1 produce different orderings when
	// relevance and diversity disagree.
	provider := distancer.NewL2SquaredProvider()
	vecs := map[uint64][]float32{
		1: {0, 0},   // very close to query
		2: {0.1, 0}, // also close to query and close to id 1
		3: {10, 10}, // far from query but diverse
	}
	queryDists := []float32{0.01, 0.02, 5.0}

	idsRelevance, _, err := mmrSelect(provider, vecs, []uint64{1, 2, 3}, queryDists, 3, 1.0)
	require.NoError(t, err)

	idsDiversity, _, err := mmrSelect(provider, vecs, []uint64{1, 2, 3}, queryDists, 3, 0.0)
	require.NoError(t, err)

	// With pure relevance, order should be 1,2,3 (by query distance).
	assert.Equal(t, []uint64{1, 2, 3}, idsRelevance)
	// With pure diversity, second pick should be 3 (farthest from 1), not 2.
	assert.Equal(t, uint64(1), idsDiversity[0])
	assert.Equal(t, uint64(3), idsDiversity[1])
}

func TestNew_MMRMinDistanceValidation(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()

	tests := []struct {
		name        string
		minDistance float32
		wantErr     bool
	}{
		{"negative", -0.1, true},
		{"NaN", float32(math.NaN()), true},
		{"infinite", float32(math.Inf(1)), true},
		{"zero disables it", 0, false},
		{"positive", 0.5, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sel := &searchparams.Selection{MMR: &searchparams.SelectionMMR{Limit: 5, MinDistance: tt.minDistance}}
			s, err := New(sel, provider.SingleDist, makeVecForID(nil), 5)
			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, s)
			} else {
				require.NoError(t, err)
				assert.NotNil(t, s)
			}
		})
	}
}

func TestMMR_MinDistance(t *testing.T) {
	l2 := distancer.NewL2SquaredProvider()
	// Squared L2: 1-2 and 2-3 are 0.01 apart, 1-3 is 0.04, 4-5 is 0.01, the
	// three groups {1,2,3}, {4,5} and {6} are at least 23 apart.
	vecs := map[uint64][]float32{
		1: {0, 0},
		2: {0.1, 0},
		3: {0.2, 0},
		4: {5, 0},
		5: {5.1, 0},
		6: {10, 0},
		7: {12, 0},
	}
	all := []uint64{1, 2, 3, 4, 5, 6}
	// ids are listed in relevance order
	queryDists := func(ids []uint64) []float32 {
		out := make([]float32, len(ids))
		for i := range ids {
			out[i] = float32(i+1) / 10
		}
		return out
	}

	tests := []struct {
		name        string
		provider    distancer.Provider
		ids         []uint64
		k           int
		lambda      float32
		minDistance float32
		want        []uint64
	}{
		{"zero keeps every candidate", l2, all, 6, 1, 0, []uint64{1, 2, 3, 4, 5, 6}},
		{"relevance order with near results skipped", l2, all, 6, 1, 0.05, []uint64{1, 4, 6}},
		{"page is filled from deeper candidates", l2, all, 3, 1, 0.05, []uint64{1, 4, 6}},
		{"k below the number of distinct candidates", l2, all, 2, 1, 0.05, []uint64{1, 4}},
		{"only the selected set counts, not dropped candidates", l2, all, 6, 1, 0.02, []uint64{1, 3, 4, 6}},
		{"two groups cannot fill three slots", l2, []uint64{1, 2, 4, 5}, 3, 0, 0.05, []uint64{1, 5}},
		{"pure diversity still honors the threshold", l2, all, 6, 0, 0.05, []uint64{1, 6, 4}},
		{"distance equal to the threshold is kept", l2, []uint64{6, 7}, 2, 1, 4, []uint64{6, 7}},
		{"distance just below the threshold is dropped", l2, []uint64{6, 7}, 2, 1, 4.5, []uint64{6}},
		{"threshold above every distance keeps only the first", l2, all, 6, 0.5, 1000, []uint64{1}},
		{"zero does not drop negative dot distances", distancer.NewDotProductProvider(), []uint64{4, 5, 6}, 3, 1, 0, []uint64{4, 5, 6}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dists := queryDists(tt.ids)
			sel := newMMRSelector(tt.provider.SingleDist, makeVecForID(vecs), tt.k, tt.lambda, tt.minDistance)
			got, gotDists, err := sel.Select(context.Background(), tt.ids, dists)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			require.Len(t, gotDists, len(got))

			if tt.minDistance > 0 {
				for i := range got {
					for j := i + 1; j < len(got); j++ {
						d, err := tt.provider.SingleDist(vecs[got[i]], vecs[got[j]])
						require.NoError(t, err)
						assert.GreaterOrEqual(t, d, tt.minDistance, "ids %d and %d", got[i], got[j])
					}
				}
			}
		})
	}
}

func TestMMR_MinDistanceVectorlessExcluded(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()
	vecs := map[uint64][]float32{1: {0, 0}, 2: nil, 3: {0.1, 0}, 4: {5, 0}}
	sel := newMMRSelector(provider.SingleDist, makeVecForID(vecs), 4, 1, 0.05)
	got, _, err := sel.Select(context.Background(), []uint64{1, 2, 3, 4}, []float32{0.1, 0.2, 0.3, 0.4})
	require.NoError(t, err)
	assert.Equal(t, []uint64{1, 4}, got)
}

func TestMMR_NonFiniteDistances(t *testing.T) {
	provider := distancer.NewL2SquaredProvider()
	nan := float32(math.NaN())
	good := map[uint64][]float32{1: {0, 0}, 3: {5, 0}, 4: {0, 9}}
	finite := []float32{0.1, 0.2, 0.3, 0.4}

	tests := []struct {
		name       string
		bad        []float32
		queryDists []float32
		lambda     float32
		want       []uint64
	}{
		{"NaN vector, pure relevance", []float32{nan, 0}, finite, 1, []uint64{1, 3, 4, 2}},
		{"overflowing vector, pure relevance", []float32{1e20, 0}, finite, 1, []uint64{1, 3, 4, 2}},
		{"NaN query distance, pure relevance", []float32{nan, 0}, []float32{0.1, nan, 0.3, 0.4}, 1, []uint64{1, 3, 4, 2}},
		{"NaN query distance, balanced", []float32{nan, 0}, []float32{0.1, nan, 0.3, 0.4}, 0.5, []uint64{1, 4, 3, 2}},
		{"NaN query distance, pure diversity", []float32{nan, 0}, []float32{0.1, nan, 0.3, 0.4}, 0, []uint64{1, 4, 3, 2}},
	}
	for _, tt := range tests {
		// The threshold must not change which results come back, only near ones are dropped.
		for _, minDistance := range []float32{0, 0.05} {
			t.Run(fmt.Sprintf("%s minDistance=%v", tt.name, minDistance), func(t *testing.T) {
				vecs := map[uint64][]float32{2: tt.bad}
				for id, v := range good {
					vecs[id] = v
				}
				sel := newMMRSelector(provider.SingleDist, makeVecForID(vecs), 4, tt.lambda, minDistance)
				got, _, err := sel.Select(context.Background(), []uint64{1, 2, 3, 4}, tt.queryDists)
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			})
		}
	}
}
