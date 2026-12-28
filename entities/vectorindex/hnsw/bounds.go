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
	"errors"
	"fmt"
)

const (
	// MaximumEF caps ef, dynamicEfMin and dynamicEfMax.
	MaximumEF             = 10_000
	MaximumEFConstruction = 10_000
)

// ValidateUpperBounds is for schema create (initial == nil) and update only, never the parser.
// A stored value already above its bound may stay or drop, but not grow.
func ValidateUpperBounds(uc UserConfig, initial *UserConfig) error {
	var errs []error
	exceeds := func(value, limit int, stored func(UserConfig) int) bool {
		if value <= limit {
			return false
		}
		return initial == nil || value > stored(*initial)
	}

	if exceeds(uc.EF, MaximumEF, func(c UserConfig) int { return c.EF }) {
		errs = append(errs, fmt.Errorf("ef is %d but must be at most %d", uc.EF, MaximumEF))
	}
	if exceeds(uc.DynamicEFMin, MaximumEF, func(c UserConfig) int { return c.DynamicEFMin }) {
		errs = append(errs, fmt.Errorf("dynamicEfMin is %d but must be at most %d", uc.DynamicEFMin, MaximumEF))
	}
	if exceeds(uc.DynamicEFMax, MaximumEF, func(c UserConfig) int { return c.DynamicEFMax }) {
		errs = append(errs, fmt.Errorf("dynamicEfMax is %d but must be at most %d", uc.DynamicEFMax, MaximumEF))
	}
	if exceeds(uc.EFConstruction, MaximumEFConstruction, func(c UserConfig) int { return c.EFConstruction }) {
		errs = append(errs, fmt.Errorf("efConstruction is %d but must be at most %d", uc.EFConstruction, MaximumEFConstruction))
	}

	if len(errs) > 0 {
		return fmt.Errorf("invalid hnsw config: %w", errors.Join(errs...))
	}
	return nil
}
