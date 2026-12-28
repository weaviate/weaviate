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

	"github.com/weaviate/weaviate/entities/searchparams"
)

// Selection post-processes a candidate set of (ids, distances) into a final
// result. Implementations encode all algorithm-specific parameters at
// construction time so that the call site stays uniform regardless of which
// strategy is active.
type Selection interface {
	Select(ctx context.Context, ids []uint64, queryDistances []float32) ([]uint64, []float32, error)
}

// New returns the Selection described by sel, wired up with the provided distance
// and vector-fetch functions. k is how many candidates to emit; callers paginate.
// Returns nil when sel is nil or no known strategy is set.
func New(
	sel *searchparams.Selection,
	distFn func(a, b []float32) (float32, error),
	vecForID func(ctx context.Context, id uint64) ([]float32, error),
	k int,
) (Selection, error) {
	if sel == nil {
		return nil, nil
	}
	if sel.MMR != nil {
		if sel.MMR.Balance < 0 || sel.MMR.Balance > 1 {
			return nil, fmt.Errorf("MMR balance must be between 0 and 1")
		}
		// the negated form also rejects NaN
		if !(sel.MMR.MinDistance >= 0) || math.IsInf(float64(sel.MMR.MinDistance), 1) {
			return nil, fmt.Errorf("MMR min distance must be a finite number of at least 0")
		}
		return newMMRSelector(distFn, vecForID, k, sel.MMR.Balance, sel.MMR.MinDistance), nil
	}
	return nil, nil
}
