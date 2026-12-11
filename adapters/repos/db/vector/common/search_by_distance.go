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

	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/usecases/floatcomp"
)

const (
	// DefaultSearchByDistInitialLimit is the size of the first search.
	DefaultSearchByDistInitialLimit = 100

	// DefaultSearchByDistLimitMultiplier grows the search size between passes.
	DefaultSearchByDistLimitMultiplier = 10
)

// SearchByVectorFunc returns the k nearest results, sorted by distance.
type SearchByVectorFunc[T any] func(ctx context.Context, vector T, k int,
	allow helpers.AllowList) ([]uint64, []float32, error)

// SearchByDistance returns the results of search within targetDistance, at
// most maxLimit of them, or all of them if maxLimit is negative. It searches
// again with a larger k while every result is within the distance. The
// results come from the last search alone: a larger search can order or pick
// its results differently, so results of different searches never mix.
func SearchByDistance[T any](ctx context.Context, vector T,
	targetDistance float32, maxLimit int64, allow helpers.AllowList,
	search SearchByVectorFunc[T], logger logrus.FieldLogger,
) ([]uint64, []float32, error) {
	if maxLimit == 0 {
		return nil, nil, nil
	}

	k := capLimit(DefaultSearchByDistInitialLimit, maxLimit)
	for {
		err := ctx.Err()
		if err != nil {
			return nil, nil, err
		}

		ids, dists, err := search(ctx, vector, k, allow)
		if err != nil {
			return nil, nil, fmt.Errorf("vector search: %w", err)
		}

		n := countWithinDistance(dists, targetDistance)
		if n < len(ids) || len(ids) < k {
			return ids[:n], dists[:n], nil
		}

		if maxLimit > 0 && int64(k) >= maxLimit {
			logger.
				WithField("action", "unlimited_vector_search").
				Warnf("maximum search limit of %d results has been reached", maxLimit)
			return ids[:n], dists[:n], nil
		}

		if k > math.MaxInt/DefaultSearchByDistLimitMultiplier {
			k = math.MaxInt
		} else {
			k *= DefaultSearchByDistLimitMultiplier
		}
		k = capLimit(k, maxLimit)
	}
}

func capLimit(k int, maxLimit int64) int {
	if maxLimit >= 0 && int64(k) > maxLimit {
		return int(maxLimit)
	}
	return k
}

// countWithinDistance returns how many of the sorted dists, from the start,
// are within targetDistance.
func countWithinDistance(dists []float32, targetDistance float32) int {
	for i, dist := range dists {
		within := dist <= targetDistance ||
			floatcomp.InDelta(float64(dist), float64(targetDistance), 1e-6)
		if !within {
			return i
		}
	}
	return len(dists)
}
