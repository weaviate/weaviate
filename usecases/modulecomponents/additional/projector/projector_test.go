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

package projector

import (
	"context"
	"encoding/json"
	"math/rand"
	"testing"
	"time"

	"github.com/danaugrs/go-tsne/tsne"
	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/search"
	"gonum.org/v1/gonum/mat"
)

func TestProjector(t *testing.T) {
	p := New()

	t.Run("with multiple results", func(t *testing.T) {
		vectors := [][]float32{
			{1, 0, 0, 0, 0},
			{0, 0, 1, 0, 0},
			{1, 1, 1, 0, 0},
		}

		testData := []search.Result{
			{
				Schema: map[string]interface{}{"name": "item1"},
				Vector: vectors[0],
			},
			{
				Schema: map[string]interface{}{"name": "item2"},
				Vector: vectors[1],
			},
			{
				Schema: map[string]interface{}{"name": "item3"},
				Vector: vectors[2],
				AdditionalProperties: map[string]interface{}{
					"classification": &additional.Classification{ // verify it doesn't remove existing additional props
						ID: strfmt.UUID("123"),
					},
				},
			},
		}

		res, err := p.Reduce(context.Background(), testData, &Params{})
		require.Nil(t, err)
		assert.Len(t, res, len(testData))
		classification, classificationOK := res[2].AdditionalProperties["classification"]
		assert.True(t, classificationOK)
		classificationElement, classificationElementOK := classification.(*additional.Classification)
		assert.True(t, classificationElementOK)
		assert.Equal(t, classificationElement.ID, strfmt.UUID("123"),
			"existing additionals should not be removed")
		for i := 0; i < 3; i++ {
			featureProjection, featureProjectionOK := res[i].AdditionalProperties["featureProjection"]
			assert.True(t, featureProjectionOK)
			fpElement, fpElementOK := featureProjection.(*FeatureProjection)
			assert.True(t, fpElementOK)
			assert.Len(t, fpElement.Vector, 2)
		}
	})

	t.Run("with a single result", func(t *testing.T) {
		testData := []search.Result{{Vector: []float32{1, 0, 0, 0, 0}}}

		res, err := p.Reduce(context.Background(), testData, &Params{})
		require.NoError(t, err)
		require.Len(t, res, 1)
		fp, ok := res[0].AdditionalProperties["featureProjection"].(*FeatureProjection)
		require.True(t, ok)
		assert.Equal(t, []float32{0, 0}, fp.Vector)
		_, err = json.Marshal(res[0].AdditionalProperties)
		require.NoError(t, err)
	})

	t.Run("with a context already cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		for _, n := range []int{1, 10} {
			_, err := p.Reduce(ctx, randomResults(n, 5), &Params{})
			require.ErrorIs(t, err, context.Canceled, "results: %d", n)
		}
	})

	t.Run("stops iterating when the context expires", func(t *testing.T) {
		// 1000 iterations over 500 results take tens of seconds without cancellation.
		iterations := 1000
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		start := time.Now()
		_, err := p.Reduce(ctx, randomResults(500, 64), &Params{Iterations: &iterations})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Less(t, time.Since(start), 5*time.Second)
	})
}

func randomResults(n, dims int) []search.Result {
	r := rand.New(rand.NewSource(1))
	out := make([]search.Result, n)
	for i := range out {
		vec := make([]float32, dims)
		for j := range vec {
			vec[j] = r.Float32()
		}
		out[i] = search.Result{Vector: vec}
	}
	return out
}

func TestSquaredDistances(t *testing.T) {
	p := New()
	in := randomResults(150, 32) // more rows than one block
	matrix, err := p.vectorsToMatrix(in, 32, nil)
	require.NoError(t, err)

	t.Run("matches the t-SNE library", func(t *testing.T) {
		got, err := p.squaredDistances(context.Background(), matrix)
		require.NoError(t, err)
		want := tsne.SquaredDistanceMatrix(matrix)
		assert.True(t, mat.EqualApprox(want, got, 1e-9))
	})

	t.Run("stops when the context is cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := p.squaredDistances(ctx, matrix)
		require.ErrorIs(t, err, context.Canceled)
	})
}
