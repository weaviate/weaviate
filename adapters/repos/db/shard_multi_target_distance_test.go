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
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/dto"
	vectorIndexCommon "github.com/weaviate/weaviate/entities/vectorindex/common"
)

func TestPerTargetDistanceBounds(t *testing.T) {
	inf := float32(math.Inf(1))
	cosine := distanceRangeOf(vectorIndexCommon.DistanceCosine, false)
	l2 := distanceRangeOf(vectorIndexCommon.DistanceL2Squared, false)
	dot := distanceRangeOf(vectorIndexCommon.DistanceDot, false)
	multi := distanceRangeOf(vectorIndexCommon.DistanceCosine, true)

	cases := []struct {
		name        string
		targetDist  float32
		combination *dto.TargetCombination
		ranges      []distanceRange
		want        []float32
	}{
		{
			name:        "nil combination keeps the threshold",
			targetDist:  0.4,
			combination: nil,
			ranges:      []distanceRange{cosine, cosine},
			want:        []float32{0.4, 0.4},
		},
		{
			name:        "minimum is exact with the threshold",
			targetDist:  -0.5,
			combination: &dto.TargetCombination{Type: dto.Minimum},
			ranges:      []distanceRange{dot, dot},
			want:        []float32{-0.5, -0.5},
		},
		{
			name:        "relative score keeps the threshold",
			targetDist:  0.3,
			combination: &dto.TargetCombination{Type: dto.RelativeScore, Weights: []float32{0.5, 0.5}},
			ranges:      []distanceRange{cosine, cosine},
			want:        []float32{0.3, 0.3},
		},
		{
			name:        "single target keeps the threshold",
			targetDist:  0.3,
			combination: &dto.TargetCombination{Type: dto.Sum, Weights: []float32{1}},
			ranges:      []distanceRange{cosine},
			want:        []float32{0.3},
		},
		{
			name:        "sum over non-negative metrics bounds each target by the threshold",
			targetDist:  0.4,
			combination: &dto.TargetCombination{Type: dto.Sum, Weights: []float32{1, 1}},
			ranges:      []distanceRange{cosine, l2},
			want:        []float32{0.4, 0.4},
		},
		{
			name:        "average divides by the weight",
			targetDist:  0.4,
			combination: &dto.TargetCombination{Type: dto.Average, Weights: []float32{0.5, 0.5}},
			ranges:      []distanceRange{cosine, cosine},
			want:        []float32{0.8, 0.8},
		},
		{
			name:        "manual weights below 1 loosen the bound",
			targetDist:  0.3,
			combination: &dto.TargetCombination{Type: dto.ManualWeights, Weights: []float32{0.2, 0.3}},
			ranges:      []distanceRange{cosine, cosine},
			want:        []float32{1.5, 1},
		},
		{
			name:        "dot product leaves every target unbounded",
			targetDist:  -0.5,
			combination: &dto.TargetCombination{Type: dto.Sum, Weights: []float32{1, 1}},
			ranges:      []distanceRange{dot, dot},
			want:        []float32{inf, inf},
		},
		{
			name:        "a dot target leaves the other target unbounded, but is bounded itself",
			targetDist:  -0.5,
			combination: &dto.TargetCombination{Type: dto.Sum, Weights: []float32{1, 1}},
			ranges:      []distanceRange{dot, cosine},
			want:        []float32{-0.5, inf},
		},
		{
			name:        "zero weight leaves that target unbounded",
			targetDist:  0.4,
			combination: &dto.TargetCombination{Type: dto.ManualWeights, Weights: []float32{0, 1}},
			ranges:      []distanceRange{cosine, cosine},
			want:        []float32{inf, 0.4},
		},
		{
			name:        "negative weight uses the other target's highest distance",
			targetDist:  0.4,
			combination: &dto.TargetCombination{Type: dto.ManualWeights, Weights: []float32{-0.5, 1}},
			ranges:      []distanceRange{cosine, cosine},
			want:        []float32{inf, 1.4},
		},
		{
			name:        "negative weight on an unbounded metric leaves the others unbounded",
			targetDist:  0.4,
			combination: &dto.TargetCombination{Type: dto.ManualWeights, Weights: []float32{-0.5, 1}},
			ranges:      []distanceRange{l2, cosine},
			want:        []float32{inf, inf},
		},
		{
			name:        "multi-vector targets are unbounded",
			targetDist:  0.4,
			combination: &dto.TargetCombination{Type: dto.Sum, Weights: []float32{1, 1}},
			ranges:      []distanceRange{multi, cosine},
			want:        []float32{0.4, inf},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := perTargetDistanceBounds(tc.targetDist, tc.combination, tc.ranges)
			require.Len(t, got, len(tc.want))
			for i := range tc.want {
				if math.IsInf(float64(tc.want[i]), 1) {
					assert.True(t, math.IsInf(float64(got[i]), 1), "target %d: want unbounded, got %v", i, got[i])
					continue
				}
				// the bound carries a small slack for float rounding
				assert.GreaterOrEqual(t, got[i], tc.want[i], "target %d", i)
				assert.InDelta(t, tc.want[i], got[i], 1e-4, "target %d", i)
			}
		})
	}
}
