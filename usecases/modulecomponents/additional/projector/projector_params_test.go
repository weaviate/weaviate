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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParams_validate(t *testing.T) {
	type args struct {
		inputSize int
		dims      int
	}
	tests := []struct {
		name        string
		param       *Params
		args        args
		wantErr     bool
		errContains []string
	}{
		{
			name:  "Should validate properly with default Params",
			param: generateParamWithDefaultValues(1, 3),
			args: args{
				inputSize: 1,
				dims:      3,
			},
			wantErr: false,
		},
		{
			name:  "Should validate properly with default Params with higher inputs",
			param: generateParamWithDefaultValues(100, 50),
			args: args{
				inputSize: 100,
				dims:      50,
			},
			wantErr: false,
		},
		{
			name:  "Should not validate - dimensions must be higher then 2",
			param: generateParamWithDefaultValues(100, 2),
			args: args{
				inputSize: 100,
				dims:      2,
			},
			wantErr: true,
		},
		{
			name:  "Should not validate - with dimensions equal to 0",
			param: generateParamWithValues(true, "tsne", 0, 5, 100, 25, true),
			args: args{
				inputSize: 100,
				dims:      2,
			},
			wantErr: true,
			errContains: []string{
				"dimensions must be between 1 and 3, got: 0",
			},
		},
		{
			name:  "Should not validate - with all wrong values",
			param: generateParamWithValues(true, "unknown", 5, 5, 0, 0, true),
			args: args{
				inputSize: 4,
				dims:      2,
			},
			wantErr: true,
			errContains: []string{
				"algorithm unknown is not supported: must be one of: tsne",
				"perplexity must be smaller than amount of items: 5 >= 4",
				"iterations must be between 1 and 1000, got: 0",
				"learningRate must be at least 1, got: 0",
				"dimensions must be smaller than source dimensions: 5 >= 2",
			},
		},
		{
			name:    "Should validate - every capped value at its limit",
			param:   generateParamWithValues(true, "tsne", 3, 5, 1000, 25, false),
			args:    args{inputSize: 1000, dims: 768},
			wantErr: false,
		},
		{
			name:        "Should not validate - more results than allowed",
			param:       generateParamWithValues(true, "tsne", 2, 5, 100, 25, false),
			args:        args{inputSize: 1001, dims: 768},
			wantErr:     true,
			errContains: []string{"featureProjection supports at most 1000 results, got: 1001"},
		},
		{
			name:        "Should not validate - too many iterations",
			param:       generateParamWithValues(true, "tsne", 2, 5, 1001, 25, false),
			args:        args{inputSize: 100, dims: 768},
			wantErr:     true,
			errContains: []string{"iterations must be between 1 and 1000, got: 1001"},
		},
		{
			name:        "Should not validate - too many dimensions",
			param:       generateParamWithValues(true, "tsne", 4, 5, 100, 25, false),
			args:        args{inputSize: 100, dims: 768},
			wantErr:     true,
			errContains: []string{"dimensions must be between 1 and 3, got: 4"},
		},
		{
			name:        "Should not validate - perplexity of 0 with several results",
			param:       generateParamWithValues(true, "tsne", 2, 0, 100, 25, false),
			args:        args{inputSize: 100, dims: 768},
			wantErr:     true,
			errContains: []string{"perplexity must be at least 1, got: 0"},
		},
		{
			name:        "Should not validate - negative perplexity",
			param:       generateParamWithValues(true, "tsne", 2, -1, 100, 25, false),
			args:        args{inputSize: 100, dims: 768},
			wantErr:     true,
			errContains: []string{"perplexity must be at least 1, got: -1"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := tt.param
			err := p.validate(tt.args.inputSize, tt.args.dims)
			if !tt.wantErr {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, containsString := range tt.errContains {
				assert.Contains(t, err.Error(), containsString)
			}
		})
	}
}

func generateParamWithDefaultValues(inputSize, dims int) *Params {
	p := &Params{}
	p.setDefaults(inputSize, dims)
	return p
}

func generateParamWithValues(
	enabled bool,
	algorithm string,
	dims, perplexity, iterations, learningRate int,
	includeNeighbors bool,
) *Params {
	p := &Params{
		Enabled:          enabled,
		Algorithm:        &algorithm,
		Dimensions:       &dims,
		Perplexity:       &perplexity,
		Iterations:       &iterations,
		LearningRate:     &learningRate,
		IncludeNeighbors: includeNeighbors,
	}
	return p
}
