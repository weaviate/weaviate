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
	"math"
)

// Scoring formula:
//
//	score = -lambda * queryDist + (1-lambda) * minDistToSelected
//
// lambda=1 pure relevance ranking, lambda=0 pure diversity.
//
// minDistance > 0 additionally drops every candidate closer than minDistance to
// an already-selected one, so Select can return fewer than k results.
type MMRSelection struct {
	distFn      func(a, b []float32) (float32, error)
	vecForID    func(ctx context.Context, id uint64) ([]float32, error)
	k           int
	lambda      float32
	minDistance float32
}

func newMMRSelector(distFn func(a, b []float32) (float32, error), vecForID func(ctx context.Context, id uint64) ([]float32, error), k int, lambda, minDistance float32) *MMRSelection {
	return &MMRSelection{distFn: distFn, vecForID: vecForID, k: k, lambda: lambda, minDistance: minDistance}
}

func (s *MMRSelection) Select(ctx context.Context, ids []uint64, queryDistances []float32) ([]uint64, []float32, error) {
	n := len(ids)
	k := s.k
	if n == 0 || k <= 0 {
		return nil, nil, nil
	}
	if k > n {
		k = n
	}

	vectors := make([][]float32, n)
	eligible := make([]bool, n)
	eligibleCount := 0
	for i := 0; i < n; i++ {
		vec, err := s.vecForID(ctx, ids[i])
		if err != nil {
			return nil, nil, err
		}
		vectors[i] = vec
		if len(vec) > 0 {
			eligible[i] = true
			eligibleCount++
		}
	}

	// Vectorless candidates are excluded so the distancer is never handed a nil vector.
	if eligibleCount == 0 {
		return nil, nil, nil
	}
	if k > eligibleCount {
		k = eligibleCount
	}

	bestIdx := -1
	for i := 0; i < n; i++ {
		if !eligible[i] {
			continue
		}
		if bestIdx == -1 || queryDistances[i] < queryDistances[bestIdx] {
			bestIdx = i
		}
	}

	selected := make([]uint64, 1, k)
	selectedDists := make([]float32, 1, k)
	selected[0] = ids[bestIdx]
	selectedDists[0] = queryDistances[bestIdx]

	if k == 1 {
		return selected, selectedDists, nil
	}

	removed := make([]bool, n)
	for i := 0; i < n; i++ {
		if !eligible[i] {
			removed[i] = true
		}
	}
	removed[bestIdx] = true

	// minDist[i] tracks the minimum distance from candidate i to any
	// already-selected candidate. Initialized to +Inf so the first update
	// is a simple overwrite.
	minDist := make([]float32, n)
	for i := range minDist {
		minDist[i] = float32(math.Inf(1))
	}

	lastSelectedVec := vectors[bestIdx]

	// Greedily select k-1 more candidates
	for round := 1; round < k; round++ {
		bestScore := -float32(math.MaxFloat32)
		bestIdx = -1

		for i := 0; i < n; i++ {
			if removed[i] {
				continue
			}

			dist, err := s.distFn(lastSelectedVec, vectors[i])
			if err != nil {
				return nil, nil, err
			}
			if dist < minDist[i] {
				minDist[i] = dist
			}
			// minDist only shrinks, so a candidate below the threshold never recovers.
			if s.minDistance > 0 && minDist[i] < s.minDistance {
				removed[i] = true
				continue
			}

			// MMR score: prefer low query distance (relevant) and high min
			// distance to selected set (diverse).
			score := -s.lambda*queryDistances[i] + (1-s.lambda)*minDist[i]
			// A NaN score (NaN or overflowing distance) ranks last but stays selectable.
			if bestIdx == -1 || score > bestScore || (math.IsNaN(float64(bestScore)) && !math.IsNaN(float64(score))) {
				bestScore = score
				bestIdx = i
			}
		}

		if bestIdx == -1 {
			break
		}

		selected = append(selected, ids[bestIdx])
		selectedDists = append(selectedDists, queryDistances[bestIdx])
		removed[bestIdx] = true
		lastSelectedVec = vectors[bestIdx]
	}

	return selected, selectedDists, nil
}
