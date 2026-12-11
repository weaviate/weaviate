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
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/searchparams"
)

func strfmtUUID(i int) strfmt.UUID {
	return strfmt.UUID(fmt.Sprintf("00000000-0000-0000-0000-%012d", i))
}

// resultsFromVecs builds a fused result set sorted by descending score (earlier = more relevant).
func resultsFromVecs(targetVector string, vecs [][]float32) []search.Result {
	out := make([]search.Result, len(vecs))
	for i, v := range vecs {
		out[i] = search.Result{
			ID:    strfmtUUID(i),
			Score: float32(len(vecs) - i),
		}
		if v == nil {
			continue
		}
		if targetVector == "" {
			out[i].Vector = v
		} else {
			out[i].Vectors = models.Vectors{targetVector: v}
		}
	}
	return out
}

func ids(results []search.Result) []string {
	out := make([]string, len(results))
	for i, r := range results {
		out[i] = string(r.ID)
	}
	return out
}

func mmrSelection(limit uint32, balance float32) *searchparams.Selection {
	return &searchparams.Selection{MMR: &searchparams.SelectionMMR{Limit: limit, Balance: balance}}
}

func TestDiversifyResults(t *testing.T) {
	ctx := context.Background()
	prov := distancer.NewCosineDistanceProvider()

	// Three tight cluster-A vectors and one far cluster-B vector.
	clusterA1 := []float32{1, 0, 0}
	clusterA2 := []float32{0.99, 0.01, 0}
	clusterA3 := []float32{0.98, 0.02, 0}
	clusterB := []float32{0, 0, 1}

	// diversifyResults returns the full ordering, so output length always == input length.
	t.Run("balance=0 pulls the diverse far candidate into the top results", func(t *testing.T) {
		results := resultsFromVecs("", [][]float32{clusterA1, clusterA2, clusterA3, clusterB})
		out, err := diversifyResults(ctx, mmrSelection(2, 0), "", prov, results, false)
		require.NoError(t, err)
		require.Len(t, out, 4)
		// Second slot should be far cluster-B, not the near-duplicate A2.
		assert.Equal(t, strfmtUUID(0), out[0].ID)
		assert.Equal(t, strfmtUUID(3), out[1].ID, "expected diverse candidate, got %v", ids(out))
	})

	t.Run("balance=1 preserves fused relevance order", func(t *testing.T) {
		results := resultsFromVecs("", [][]float32{clusterA1, clusterA2, clusterA3, clusterB})
		out, err := diversifyResults(ctx, mmrSelection(3, 1), "", prov, results, false)
		require.NoError(t, err)
		require.Len(t, out, 4)
		assert.Equal(t, []string{
			string(strfmtUUID(0)), string(strfmtUUID(1)),
			string(strfmtUUID(2)), string(strfmtUUID(3)),
		}, ids(out))
	})

	t.Run("vectorless candidate keeps its fused rank", func(t *testing.T) {
		// Position 1 has no vector — a BM25-only hit that must keep its rank.
		results := resultsFromVecs("", [][]float32{clusterA1, nil, clusterA2, clusterB})
		out, err := diversifyResults(ctx, mmrSelection(4, 0), "", prov, results, false)
		require.NoError(t, err)
		require.Len(t, out, 4)
		assert.Equal(t, strfmtUUID(1), out[1].ID, "vectorless hit lost its rank: %v", ids(out))
	})

	t.Run("all candidates vectorless keeps fused order", func(t *testing.T) {
		results := resultsFromVecs("", [][]float32{nil, nil, nil})
		out, err := diversifyResults(ctx, mmrSelection(2, 0), "", prov, results, false)
		require.NoError(t, err)
		require.Len(t, out, 3)
		assert.Equal(t, []string{string(strfmtUUID(0)), string(strfmtUUID(1)), string(strfmtUUID(2))}, ids(out))
	})

	t.Run("named target vector is read from Result.Vectors", func(t *testing.T) {
		results := resultsFromVecs("my_vec", [][]float32{clusterA1, clusterA2, clusterA3, clusterB})
		out, err := diversifyResults(ctx, mmrSelection(2, 0), "my_vec", prov, results, false)
		require.NoError(t, err)
		require.Len(t, out, 4)
		assert.Equal(t, strfmtUUID(3), out[1].ID)
	})

	t.Run("nil selection is a no-op", func(t *testing.T) {
		results := resultsFromVecs("", [][]float32{clusterA1, clusterB})
		out, err := diversifyResults(ctx, nil, "", prov, results, false)
		require.NoError(t, err)
		assert.Equal(t, results, out)
	})

	t.Run("empty input", func(t *testing.T) {
		out, err := diversifyResults(ctx, mmrSelection(5, 0), "", prov, nil, false)
		require.NoError(t, err)
		assert.Empty(t, out)
	})

	t.Run("slots past the page keep relevance order", func(t *testing.T) {
		// limit=2 means only the first two slots need MMR order; the rest must
		// be the unselected candidates in their original relevance order.
		results := resultsFromVecs("", [][]float32{clusterA1, clusterA2, clusterA3, clusterB})
		out, err := diversifyResults(ctx, mmrSelection(2, 0), "", prov, results, false)
		require.NoError(t, err)
		require.Len(t, out, 4)
		assert.Equal(t, strfmtUUID(0), out[0].ID)
		assert.Equal(t, strfmtUUID(3), out[1].ID, "page slots must be MMR-ordered")
		assert.Equal(t, []string{string(strfmtUUID(1)), string(strfmtUUID(2))},
			ids(out[2:]), "tail must keep relevance order")
	})

	t.Run("vectorless slot inside the page still gets enough MMR candidates", func(t *testing.T) {
		// Positions 1 and 3 are vectorless and keep their slots, so a page of 3
		// only consumes two diversified candidates.
		results := resultsFromVecs("", [][]float32{clusterA1, nil, clusterA2, nil, clusterA3, clusterB})
		out, err := diversifyResults(ctx, mmrSelection(3, 0), "", prov, results, false)
		require.NoError(t, err)
		require.Len(t, out, 6)
		assert.Equal(t, strfmtUUID(0), out[0].ID)
		assert.Equal(t, strfmtUUID(1), out[1].ID, "vectorless hit lost its rank: %v", ids(out))
		assert.Equal(t, strfmtUUID(5), out[2].ID, "expected the diverse candidate in the page: %v", ids(out))
		assert.Equal(t, strfmtUUID(3), out[3].ID, "vectorless hit lost its rank: %v", ids(out))
	})
}

// countingDistProvider wraps a distancer.Provider and counts SingleDist calls.
type countingDistProvider struct {
	distancer.Provider
	calls *int
}

func (c countingDistProvider) SingleDist(a, b []float32) (float32, error) {
	*c.calls++
	return c.Provider.SingleDist(a, b)
}

// TestDiversifyResultsBoundedWork pins that MMR only orders the page, not the
// whole window: a full ordering of a window of n candidates costs O(n²)
// distance evaluations, page-bounded selection costs O(page × n).
func TestDiversifyResultsBoundedWork(t *testing.T) {
	const window, page = 200, 10

	vecs := make([][]float32, window)
	for i := range vecs {
		theta := float64(i) / float64(window) * 2 * math.Pi
		vecs[i] = []float32{float32(math.Cos(theta)), float32(math.Sin(theta))}
	}
	results := resultsFromVecs("", vecs)

	calls := 0
	prov := countingDistProvider{Provider: distancer.NewCosineDistanceProvider(), calls: &calls}

	out, err := diversifyResults(context.Background(), mmrSelection(page, 0.5), "", prov, results, false)
	require.NoError(t, err)
	require.Len(t, out, window, "full-length output contract must hold")
	assert.Equal(t, strfmtUUID(0), out[0].ID, "most relevant candidate leads the page")

	// page-bounded: ≤ (page-1) rounds × window scans. A full ordering would
	// need ~window²/2 ≈ 20000 evaluations.
	assert.LessOrEqual(t, calls, page*window,
		"MMR must not compute a full ordering of the window")
}

func TestDiversifyResultsUnnormalizedCosine(t *testing.T) {
	ctx := context.Background()

	clusterA1 := []float32{5, 0, 0}
	clusterA2 := []float32{4.95, 0.05, 0}
	clusterA3 := []float32{7.84, 0.16, 0}
	clusterB := []float32{1, 0, 10}

	tests := []struct {
		name         string
		targetVector string
		prov         distancer.Provider
		wantSecond   strfmt.UUID
	}{
		{
			name:       "cosine: legacy vector, far candidate takes slot two",
			prov:       distancer.NewCosineDistanceProvider(),
			wantSecond: strfmtUUID(3),
		},
		{
			name:         "cosine: named vector, far candidate takes slot two",
			targetVector: "my_vec",
			prov:         distancer.NewCosineDistanceProvider(),
			wantSecond:   strfmtUUID(3),
		},
		{
			name:       "l2-squared: raw magnitudes are honored, B is still the far candidate",
			prov:       distancer.NewL2SquaredProvider(),
			wantSecond: strfmtUUID(3),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vecs := [][]float32{clusterA1, clusterA2, clusterA3, clusterB}
			results := resultsFromVecs(tt.targetVector, vecs)
			orig := make([][]float32, len(vecs))
			for i, v := range vecs {
				orig[i] = append([]float32(nil), v...)
			}

			out, err := diversifyResults(ctx, mmrSelection(2, 0), tt.targetVector, tt.prov, results, false)
			require.NoError(t, err)
			require.Len(t, out, 4)
			assert.Equal(t, strfmtUUID(0), out[0].ID)
			assert.Equal(t, tt.wantSecond, out[1].ID, "expected diverse candidate, got %v", ids(out))

			for i, v := range vecs {
				assert.Equal(t, orig[i], v, "result vector %d must not be mutated", i)
			}
		})
	}
}

func TestDiversifyResultsUnnormalizedCosineSmallNorm(t *testing.T) {
	ctx := context.Background()
	prov := distancer.NewCosineDistanceProvider()

	clusterA1 := []float32{0.1, 0, 0}
	clusterA2 := []float32{0.099, 0.001, 0}
	clusterA3 := []float32{0.098, 0.002, 0}
	clusterB := []float32{0, 0, 0.1}

	results := resultsFromVecs("", [][]float32{clusterA1, clusterA2, clusterA3, clusterB})
	out, err := diversifyResults(ctx, mmrSelection(2, 0), "", prov, results, false)
	require.NoError(t, err)
	require.Len(t, out, 4)
	assert.Equal(t, strfmtUUID(0), out[0].ID)
	assert.Equal(t, strfmtUUID(3), out[1].ID, "expected diverse candidate, got %v", ids(out))
}

func TestDiversifyResultsMinDistance(t *testing.T) {
	ctx := context.Background()
	prov := distancer.NewCosineDistanceProvider()

	// The three cluster-A vectors are within 0.001 cosine distance of each other.
	clusterA1 := []float32{1, 0, 0}
	clusterA2 := []float32{0.99, 0.01, 0}
	clusterA3 := []float32{0.98, 0.02, 0}
	clusterB := []float32{0, 0, 1}
	clusterC := []float32{0, 1, 0}

	tests := []struct {
		name        string
		vecs        [][]float32
		limit       uint32
		balance     float32
		minDistance float32
		want        []int
	}{
		{
			name: "zero keeps the full-length output",
			vecs: [][]float32{clusterA1, clusterA2, clusterA3, clusterB}, limit: 2, balance: 1,
			want: []int{0, 1, 2, 3},
		},
		{
			name: "short page is not backfilled with the dropped results",
			vecs: [][]float32{clusterA1, clusterA2, clusterA3, clusterB}, limit: 3, balance: 1, minDistance: 0.01,
			want: []int{0, 3},
		},
		{
			name: "page is filled from deeper in the window",
			vecs: [][]float32{clusterA1, clusterA2, clusterA3, clusterB, clusterC}, limit: 3, balance: 1, minDistance: 0.01,
			want: []int{0, 3, 4},
		},
		{
			name: "full page drops the tail past the page",
			vecs: [][]float32{clusterA1, clusterB, clusterC, clusterA2}, limit: 2, balance: 1, minDistance: 0.01,
			want: []int{0, 1},
		},
		{
			name: "window of near results returns one",
			vecs: [][]float32{clusterA1, clusterA2, clusterA3}, limit: 3, balance: 0, minDistance: 0.01,
			want: []int{0},
		},
		{
			name: "limit above the window size",
			vecs: [][]float32{clusterA1, clusterA2, clusterB}, limit: 10, balance: 1, minDistance: 0.01,
			want: []int{0, 2},
		},
		{
			name: "vectorless result inside the page keeps its slot",
			vecs: [][]float32{clusterA1, nil, clusterA2, clusterB}, limit: 3, balance: 1, minDistance: 0.01,
			want: []int{0, 1, 3},
		},
		{
			name: "vectorless result past the page is not pulled in",
			vecs: [][]float32{clusterA1, clusterA2, clusterA3, nil}, limit: 3, balance: 1, minDistance: 0.01,
			want: []int{0},
		},
		{
			name: "all vectorless keeps fused order",
			vecs: [][]float32{nil, nil, nil}, limit: 2, balance: 1, minDistance: 0.01,
			want: []int{0, 1, 2},
		},
	}
	for _, tt := range tests {
		for _, targetVector := range []string{"", "my_vec"} {
			t.Run(tt.name+" target="+targetVector, func(t *testing.T) {
				sel := mmrSelection(tt.limit, tt.balance)
				sel.MMR.MinDistance = tt.minDistance
				out, err := diversifyResults(ctx, sel, targetVector, prov, resultsFromVecs(targetVector, tt.vecs), false)
				require.NoError(t, err)

				want := make([]string, len(tt.want))
				for i, id := range tt.want {
					want[i] = string(strfmtUUID(id))
				}
				assert.Equal(t, want, ids(out))
			})
		}
	}
}

func TestDiversifyResultsMinDistanceFromDist(t *testing.T) {
	prov := distancer.NewL2SquaredProvider()
	results := []search.Result{
		resultFromVecDist(0, []float32{0, 0}, 0.1),
		resultFromVecDist(1, []float32{0.1, 0}, 0.2),
		resultFromVecDist(2, []float32{5, 0}, 0.3),
	}
	sel := mmrSelection(3, 1)
	sel.MMR.MinDistance = 0.05
	out, err := diversifyResults(context.Background(), sel, "", prov, results, true)
	require.NoError(t, err)
	assert.Equal(t, []string{string(strfmtUUID(0)), string(strfmtUUID(2))}, ids(out))
}

func TestDiversifyResultsMinDistanceNonFinite(t *testing.T) {
	prov := distancer.NewL2SquaredProvider()

	tests := []struct {
		name string
		bad  []float32
	}{
		{"NaN vector", []float32{float32(math.NaN()), 0}},
		{"overflowing vector", []float32{1e20, 0}},
	}
	for _, tt := range tests {
		for _, minDistance := range []float32{0, 0.05} {
			t.Run(fmt.Sprintf("%s minDistance=%v", tt.name, minDistance), func(t *testing.T) {
				results := []search.Result{
					resultFromVecDist(0, []float32{0, 0}, 0.1),
					resultFromVecDist(1, tt.bad, 0.2),
					resultFromVecDist(2, []float32{5, 0}, 0.3),
					resultFromVecDist(3, []float32{0, 9}, 0.4),
				}
				sel := mmrSelection(4, 1)
				sel.MMR.MinDistance = minDistance
				out, err := diversifyResults(context.Background(), sel, "", prov, results, true)
				require.NoError(t, err)
				assert.Equal(t, []string{
					string(strfmtUUID(0)), string(strfmtUUID(2)),
					string(strfmtUUID(3)), string(strfmtUUID(1)),
				}, ids(out))
			})
		}
	}
}
