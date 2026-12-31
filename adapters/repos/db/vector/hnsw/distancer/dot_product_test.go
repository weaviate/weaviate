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

package distancer

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDotDistancer(t *testing.T) {
	t.Run("identical vectors", func(t *testing.T) {
		vec1 := []float32{3, 4, 5}
		vec2 := []float32{3, 4, 5}
		expectedDistance := float32(-50)

		dist, err := NewDotProductProvider().New(vec1).Distance(vec2)
		require.Nil(t, err)

		control, err := NewDotProductProvider().SingleDist(vec1, vec2)
		require.Nil(t, err)
		assert.Equal(t, control, dist)
		assert.Equal(t, expectedDistance, dist)
	})

	t.Run("without matching dimensions", func(t *testing.T) {
		vec1 := []float32{0, 1, 0, 2, 0, 3}
		vec2 := []float32{1, 0, 2, 0, 3, 0}
		expectedDistance := float32(0)

		dist, err := NewDotProductProvider().New(vec1).Distance(vec2)
		require.Nil(t, err)

		control, err := NewDotProductProvider().SingleDist(vec1, vec2)
		require.Nil(t, err)
		assert.Equal(t, control, dist)
		assert.Equal(t, expectedDistance, dist)
	})

	t.Run("very different vectors", func(t *testing.T) {
		vec1 := []float32{3, 4, 5}
		vec2 := []float32{-3, -4, -5}
		expectedDistance := float32(+50)

		dist, err := NewDotProductProvider().New(vec1).Distance(vec2)
		require.Nil(t, err)

		control, err := NewDotProductProvider().SingleDist(vec1, vec2)
		require.Nil(t, err)
		assert.Equal(t, control, dist)
		assert.Equal(t, expectedDistance, dist)
	})
}

func TestDotDistancerHighDynamicRange(t *testing.T) {
	// The large products cancel exactly, so the score is the middle term
	// for every x. Accumulating in float32 rounds the large partial sum
	// before cancellation and loses part of that term.
	a := []float32{16777216, 3, -16777216}
	b := []float32{0, 2.5, 0}

	for i := range 9 {
		x := float32(1) + float32(i)*float32(1.0/(1<<23))
		query := []float32{x, 1, x}

		distA, err := NewDotProductProvider().SingleDist(query, a)
		require.NoError(t, err)
		assert.Equal(t, float32(-3), distA, "x index %d", i)

		distB, err := NewDotProductProvider().SingleDist(query, b)
		require.NoError(t, err)
		assert.Equal(t, float32(-2.5), distB, "x index %d", i)
		assert.Less(t, distA, distB, "x index %d", i)
	}

	// The same cancellation padded to just below the SIMD threshold must
	// agree with the 3-dimensional case.
	paddedA := make([]float32, dotProductFloat64Threshold-1)
	copy(paddedA, a)
	paddedQuery := make([]float32, dotProductFloat64Threshold-1)
	copy(paddedQuery, []float32{1, 1, 1})

	dist, err := NewDotProductProvider().SingleDist(paddedQuery, paddedA)
	require.NoError(t, err)
	assert.Equal(t, float32(-3), dist)

	dist, err = NewDotProductProvider().SingleDist(nil, nil)
	require.NoError(t, err)
	assert.Equal(t, float32(0), dist)
}

func TestDotDistancerStepbyStep(t *testing.T) {
	t.Run("step by step equals SingleDist", func(t *testing.T) {
		vec1 := []float32{3, 4, 5}
		vec2 := []float32{-3, -4, -5}

		expectedDistance, err := NewDotProductProvider().New(vec1).Distance(vec2)
		require.Nil(t, err)

		distanceProvider := NewDotProductProvider()
		sum := float32(0.0)
		for i := range vec1 {
			sum += distanceProvider.Step([]float32{vec1[i]}, []float32{vec2[i]})
		}
		control := distanceProvider.Wrap(sum)

		assert.Equal(t, control, expectedDistance)
	})
}
