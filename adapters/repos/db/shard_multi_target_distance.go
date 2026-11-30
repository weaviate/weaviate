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

	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/models"
	vectorIndexCommon "github.com/weaviate/weaviate/entities/vectorindex/common"
)

// distanceRange is the range of distances a vector index can report.
type distanceRange struct {
	min, max float64
}

var unboundedDistances = distanceRange{min: math.Inf(-1), max: math.Inf(1)}

// distanceRangeOf returns the range of distances an index with the given
// metric can report. Multi-vector (late interaction) distances are sums over
// query tokens and are treated as unbounded, as is an unknown metric.
func distanceRangeOf(metric string, multiVector bool) distanceRange {
	if multiVector {
		return unboundedDistances
	}
	switch metric {
	case vectorIndexCommon.DistanceCosine:
		return distanceRange{min: 0, max: 2}
	case vectorIndexCommon.DistanceL2Squared, vectorIndexCommon.DistanceManhattan,
		vectorIndexCommon.DistanceHamming:
		return distanceRange{min: 0, max: math.Inf(1)}
	default:
		// dot product distances (the negative dot product) are unbounded both ways
		return unboundedDistances
	}
}

// perTargetSearchDistances returns the distance threshold for each target's
// own search in a multi-target search by distance, where targetDist bounds the
// COMBINED distance (weaviate/weaviate#13834).
func (s *Shard) perTargetSearchDistances(targetDist float32, targetVectors []string,
	searchVectors []models.Vector, combination *dto.TargetCombination,
) []float32 {
	ranges := make([]distanceRange, len(targetVectors))
	for i, target := range targetVectors {
		_, multiVector := searchVectors[i].([][]float32)
		metric := ""
		if cfg := s.index.GetVectorIndexConfig(target); cfg != nil {
			metric = cfg.DistanceName()
		}
		ranges[i] = distanceRangeOf(metric, multiVector)
	}
	return perTargetDistanceBounds(targetDist, combination, ranges)
}

// perTargetDistanceBounds returns, for each target j, a distance bound that
// every object within the combined threshold satisfies on target j, so a
// per-target search with that bound cannot drop it.
//
// For a weighted sum C = Σ w_i·d_i ≤ T and w_j > 0:
//
//	d_j ≤ (T − Σ_{i≠j} min(w_i·d_i)) / w_j
//
// where min(w_i·d_i) is w_i times the lowest distance target i can report for
// w_i > 0, times the highest for w_i < 0, and 0 for w_i = 0. Without a finite
// bound (w_j ≤ 0, or another target's term is unbounded below, as for the dot
// product) target j is searched without a threshold, up to the maximum number
// of results.
//
// Minimum is exact with the combined threshold (min d_i ≤ T iff some d_i ≤ T).
// RelativeScore fuses per-target scores, which a distance cannot bound, so its
// threshold keeps applying to each target's distance.
func perTargetDistanceBounds(targetDist float32, combination *dto.TargetCombination,
	ranges []distanceRange,
) []float32 {
	out := make([]float32, len(ranges))
	weighted := combination != nil && len(ranges) > 1 &&
		len(combination.Weights) == len(ranges) &&
		(combination.Type == dto.Sum || combination.Type == dto.Average ||
			combination.Type == dto.ManualWeights)
	if !weighted {
		for j := range out {
			out[j] = targetDist
		}
		return out
	}

	unlimited := float32(math.Inf(1))
	for j := range ranges {
		wj := float64(combination.Weights[j])
		if wj <= 0 {
			out[j] = unlimited
			continue
		}

		rest := 0.0
		for i, r := range ranges {
			if i == j {
				continue
			}
			switch wi := float64(combination.Weights[i]); {
			case wi > 0:
				rest += wi * r.min
			case wi < 0:
				rest += wi * r.max
			}
		}
		if math.IsInf(rest, 0) || math.IsNaN(rest) {
			out[j] = unlimited
			continue
		}

		bound := (float64(targetDist) - rest) / wj
		// slack for float rounding of reported distances (e.g. a cosine
		// distance of -1e-7); a looser bound only adds candidates that the
		// combined threshold removes again
		bound += 1e-5 * math.Max(1, math.Abs(bound))
		if bound >= math.MaxFloat32 {
			out[j] = unlimited
			continue
		}
		out[j] = float32(bound)
	}
	return out
}
