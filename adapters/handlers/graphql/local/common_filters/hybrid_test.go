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

package common_filters

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/searchparams"
)

func TestHybrid(t *testing.T) {
	var nilweights []float32
	var ss []searchparams.WeightedSearchResult
	cases := []struct {
		name              string
		input             map[string]interface{}
		output            *searchparams.HybridSearch
		outputCombination *dto.TargetCombination
		error             bool
		errorMsg          string
	}{
		{
			name:              "plain vector",
			input:             map[string]interface{}{"vector": []float32{1.0, 2.0, 3.0}},
			output:            &searchparams.HybridSearch{Vector: []float32{1.0, 2.0, 3.0}, SubSearches: ss, Type: "hybrid", Alpha: 0.75, FusionAlgorithm: 1},
			outputCombination: nil,
		},
		{
			name:              "vector with target vectors",
			input:             map[string]interface{}{"vector": []float32{1.0, 2.0, 3.0}, "targetVectors": []interface{}{"target1", "target2"}},
			output:            &searchparams.HybridSearch{Vector: []float32{1.0, 2.0, 3.0}, TargetVectors: []string{"target1", "target2"}, SubSearches: ss, Type: "hybrid", Alpha: 0.75, FusionAlgorithm: 1},
			outputCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: nilweights},
		},
		{
			name:              "named nearVector search",
			input:             map[string]interface{}{"targetVectors": []interface{}{"target1", "target2"}, "searches": []interface{}{map[string]interface{}{"nearVector": map[string]interface{}{"vector": []float32{float32(1.0), float32(2.0), float32(3.0)}}}}},
			output:            &searchparams.HybridSearch{NearVectorParams: &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{1, 2, 3}}}, TargetVectors: []string{"target1", "target2"}, SubSearches: ss, Type: "hybrid", Alpha: 0.75, FusionAlgorithm: 1},
			outputCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: nilweights},
		},
		{
			name:              "named nearVector search with vectorPerTarget",
			input:             map[string]interface{}{"targetVectors": []interface{}{"target1", "target2"}, "searches": []interface{}{map[string]interface{}{"nearVector": map[string]interface{}{"vectorPerTarget": map[string]interface{}{"target1": []float32{1.0, 2.0, 3.0}, "target2": []float32{1.0, 2.0}}}}}},
			output:            &searchparams.HybridSearch{NearVectorParams: &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{1, 2}}}, TargetVectors: []string{"target1", "target2"}, SubSearches: ss, Type: "hybrid", Alpha: 0.75, FusionAlgorithm: 1},
			outputCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: nilweights},
		},
		{
			name: "named nearVector search rejects out-of-range certainty",
			input: map[string]interface{}{"searches": []interface{}{map[string]interface{}{
				"nearVector": map[string]interface{}{
					"vector":    []float32{1.0, 2.0, 3.0},
					"certainty": float64(1.01),
				},
			}}},
			error:    true,
			errorMsg: "certainty must be between 0 and 1",
		},
		{
			name: "nearVector subsearch rejects out-of-range certainty",
			input: map[string]interface{}{"operands": []interface{}{map[string]interface{}{
				"nearVector": map[string]interface{}{
					"vector":    []float32{1.0, 2.0, 3.0},
					"certainty": float64(-0.01),
				},
				"weight": float64(1),
			}}},
			error:    true,
			errorMsg: "certainty must be between 0 and 1",
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			hybrid, outputCombination, err := ExtractHybridSearch(tt.input, false)
			if tt.error {
				require.ErrorContains(t, err, tt.errorMsg)
			} else {
				require.Nil(t, err)
				require.Equal(t, tt.output, hybrid)
				require.Equal(t, tt.outputCombination, outputCombination)
			}
		})
	}
}
