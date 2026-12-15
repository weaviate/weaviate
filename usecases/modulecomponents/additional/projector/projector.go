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
	"fmt"
	"time"

	"github.com/danaugrs/go-tsne/tsne"
	"github.com/pkg/errors"
	"github.com/tailor-platform/graphql/language/ast"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/moduletools"
	"github.com/weaviate/weaviate/entities/search"
	"gonum.org/v1/gonum/floats"
	"gonum.org/v1/gonum/mat"
)

type FeatureProjection struct {
	Vector []float32 `json:"vector"`
}

func New() *FeatureProjector {
	return &FeatureProjector{
		fixedSeed: time.Now().UnixNano(),
	}
}

type FeatureProjector struct {
	fixedSeed int64
}

func (f *FeatureProjector) AdditionalPropertyDefaultValue() interface{} {
	return &Params{}
}

func (f *FeatureProjector) AdditionalPropertyFn(ctx context.Context,
	in []search.Result, params interface{}, limit *int,
	argumentModuleParams map[string]interface{}, cfg moduletools.ClassConfig,
) ([]search.Result, error) {
	requestsTotal.Inc()
	if parameters, ok := params.(*Params); ok {
		return f.Reduce(ctx, in, parameters)
	}
	return nil, errors.New("unknown params")
}

func (f *FeatureProjector) ExtractAdditionalFn(param []*ast.Argument, class *models.Class) interface{} {
	return parseFeatureProjectionArguments(param)
}

func (f *FeatureProjector) Reduce(ctx context.Context, in []search.Result, params *Params) ([]search.Result, error) {
	if len(in) == 0 {
		return nil, nil
	}

	if err := ctx.Err(); err != nil {
		return nil, errors.Wrap(err, "feature projection")
	}

	if params == nil {
		return nil, fmt.Errorf("no params provided")
	}

	if len(in[0].Vector) == 0 && len(in[0].Vectors) > 0 {
		return nil, fmt.Errorf("feature projection doesn't work for multiple vectors")
	}

	dims := len(in[0].Vector)

	if err := params.SetDefaultsAndValidate(len(in), dims); err != nil {
		return nil, errors.Wrap(err, "invalid params")
	}

	// t-SNE returns NaN for a single point, which JSON cannot encode. Its
	// output is centred on the origin, so a lone point projects to it.
	if len(in) == 1 {
		f.setProjection(&in[0], make([]float32, *params.Dimensions))
		return in, nil
	}

	matrix, err := f.vectorsToMatrix(in, dims, params)
	if err != nil {
		return nil, err
	}
	distances, err := f.squaredDistances(ctx, matrix)
	if err != nil {
		return nil, errors.Wrap(err, "feature projection")
	}
	t := tsne.NewTSNE(*params.Dimensions, float64(*params.Perplexity),
		float64(*params.LearningRate), *params.Iterations, false)
	t.EmbedDistances(distances, func(int, float64, mat.Matrix) bool {
		return ctx.Err() != nil
	})
	if err := ctx.Err(); err != nil {
		return nil, errors.Wrap(err, "feature projection")
	}
	rows, cols := t.Y.Dims()
	if rows != len(in) {
		return nil, fmt.Errorf("incorrect matrix dimensions after t-SNE len %d != %d", len(in), rows)
	}

	for i := 0; i < rows; i++ {
		vector := make([]float32, cols)
		for j := range vector {
			vector[j] = float32(t.Y.At(i, j))
		}
		f.setProjection(&in[i], vector)
	}

	return in, nil
}

func (f *FeatureProjector) setProjection(res *search.Result, vector []float32) {
	up := res.AdditionalProperties
	if up == nil {
		up = models.AdditionalProperties{}
	}
	up["featureProjection"] = &FeatureProjection{Vector: vector}
	res.AdditionalProperties = up
}

func (f *FeatureProjector) vectorsToMatrix(in []search.Result, dims int, params *Params) (*mat.Dense, error) {
	items := len(in)

	// concat all vectors to build gonum dense matrix
	mergedVectors := make([]float64, items*dims)
	for i, obj := range in {
		if l := len(obj.Vector); l != dims {
			return nil, fmt.Errorf("inconsistent vector lengths found: %d and %d", dims, l)
		}

		for j, dim := range obj.Vector {
			mergedVectors[i*dims+j] = float64(dim)
		}
	}

	return mat.NewDense(len(in), dims, mergedVectors), nil
}

// squaredDistances computes the same matrix as tsne.SquaredDistanceMatrix,
// ||x||² + ||y||² - 2x·y, a block of rows at a time so that a cancelled
// request stops between blocks. This step scales with the source dimensions.
func (f *FeatureProjector) squaredDistances(ctx context.Context, x *mat.Dense) (*mat.Dense, error) {
	const blockRows = 64
	n, dims := x.Dims()
	norms := make([]float64, n)
	for i := range norms {
		row := x.RawRowView(i)
		norms[i] = floats.Dot(row, row)
	}

	out := mat.NewDense(n, n, nil)
	var xy mat.Dense
	for start := 0; start < n; start += blockRows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(start+blockRows, n)
		xy.Reset()
		xy.Mul(x.Slice(start, end, 0, dims), x.T())
		for i := start; i < end; i++ {
			for j := 0; j < n; j++ {
				out.Set(i, j, norms[i]+norms[j]-2*xy.At(i-start, j))
			}
		}
	}
	return out, nil
}
