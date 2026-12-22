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
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestL2Distancer(t *testing.T) {
	t.Run("identical vectors", func(t *testing.T) {
		vec1 := []float32{3, 4, 5}
		vec2 := []float32{3, 4, 5}
		expectedDistance := float32(0)

		dist, err := NewL2SquaredProvider().New(vec1).Distance(vec2)
		require.Nil(t, err)
		control, err := NewL2SquaredProvider().SingleDist(vec1, vec2)
		require.Nil(t, err)
		assert.Equal(t, control, dist)
		assert.Equal(t, expectedDistance, dist)
	})

	t.Run("same angle, different euclidean position", func(t *testing.T) {
		vec1 := []float32{3, 4, 5}
		vec2 := []float32{1.5, 2, 2.5}
		expectedDistance := float32(12.5)

		dist, err := NewL2SquaredProvider().New(vec1).Distance(vec2)
		require.Nil(t, err)

		control, err := NewL2SquaredProvider().SingleDist(vec1, vec2)
		require.Nil(t, err)
		assert.Equal(t, control, dist)
		assert.Equal(t, expectedDistance, dist)
	})

	t.Run("different vectors", func(t *testing.T) {
		vec1 := []float32{10, 11}
		vec2 := []float32{13, 15}
		expectedDistance := float32(25)

		dist, err := NewL2SquaredProvider().New(vec1).Distance(vec2)
		require.Nil(t, err)
		control, err := NewL2SquaredProvider().SingleDist(vec1, vec2)
		require.Nil(t, err)
		assert.Equal(t, control, dist)
		assert.Equal(t, expectedDistance, dist)
	})
}

func TestL2SquaredOverflow(t *testing.T) {
	provider := NewL2SquaredProvider()
	zero := []float32{0, 0}
	for _, tc := range []struct {
		name string
		v    []float32
		want float32
	}{
		{"below limit", []float32{1.84e19, 0}, float32(1.84e19) * float32(1.84e19)},
		{"sum overflows", []float32{1.4e19, 1.4e19}, math.MaxFloat32},
		{"square overflows", []float32{1.85e19, 0}, math.MaxFloat32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dist, err := provider.New(tc.v).Distance(zero)
			require.NoError(t, err)
			assert.Equal(t, tc.want, dist)

			single, err := provider.SingleDist(zero, tc.v)
			require.NoError(t, err)
			assert.Equal(t, tc.want, single)

			sum := provider.Step(tc.v[:1], zero[:1]) + provider.Step(tc.v[1:], zero[1:])
			assert.Equal(t, tc.want, provider.Wrap(sum))
		})
	}
}

func TestL2DistancerStepbyStep(t *testing.T) {
	t.Run("step by step equals SingleDist", func(t *testing.T) {
		vec1 := []float32{3, 4, 5}
		vec2 := []float32{1.5, 2, 2.5}

		expectedDistance, err := NewL2SquaredProvider().New(vec1).Distance(vec2)
		require.Nil(t, err)

		distanceProvider := NewL2SquaredProvider()
		sum := float32(0.0)
		for i := range vec1 {
			sum += distanceProvider.Step([]float32{vec1[i]}, []float32{vec2[i]})
		}
		control := distanceProvider.Wrap(sum)

		assert.Equal(t, control, expectedDistance)
	})
}
