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
		input             map[string]interface{}
		output            *searchparams.HybridSearch
		outputCombination *dto.TargetCombination
		error             bool
	}{
		{
			input:             map[string]interface{}{"vector": []float32{1.0, 2.0, 3.0}},
			output:            &searchparams.HybridSearch{Vector: []float32{1.0, 2.0, 3.0}, SubSearches: ss, Type: "hybrid", Alpha: 0.75, FusionAlgorithm: 1},
			outputCombination: nil,
		},
		{
			input:             map[string]interface{}{"vector": []float32{1.0, 2.0, 3.0}, "targetVectors": []interface{}{"target1", "target2"}},
			output:            &searchparams.HybridSearch{Vector: []float32{1.0, 2.0, 3.0}, TargetVectors: []string{"target1", "target2"}, SubSearches: ss, Type: "hybrid", Alpha: 0.75, FusionAlgorithm: 1},
			outputCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: nilweights},
		},
		{
			input:             map[string]interface{}{"targetVectors": []interface{}{"target1", "target2"}, "searches": []interface{}{map[string]interface{}{"nearVector": map[string]interface{}{"vector": []float32{float32(1.0), float32(2.0), float32(3.0)}}}}},
			output:            &searchparams.HybridSearch{NearVectorParams: &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{1, 2, 3}}}, TargetVectors: []string{"target1", "target2"}, SubSearches: ss, Type: "hybrid", Alpha: 0.75, FusionAlgorithm: 1},
			outputCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: nilweights},
		},
		{
			input:             map[string]interface{}{"targetVectors": []interface{}{"target1", "target2"}, "searches": []interface{}{map[string]interface{}{"nearVector": map[string]interface{}{"vectorPerTarget": map[string]interface{}{"target1": []float32{1.0, 2.0, 3.0}, "target2": []float32{1.0, 2.0}}}}}},
			output:            &searchparams.HybridSearch{NearVectorParams: &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{1, 2}}}, TargetVectors: []string{"target1", "target2"}, SubSearches: ss, Type: "hybrid", Alpha: 0.75, FusionAlgorithm: 1},
			outputCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: nilweights},
		},
	}

	for _, tt := range cases {
		t.Run("near vector", func(t *testing.T) {
			hybrid, outputCombination, err := ExtractHybridSearch(tt.input, false)
			if tt.error {
				require.NotNil(t, err)
			} else {
				require.Nil(t, err)
				require.Equal(t, tt.output, hybrid)
				require.Equal(t, tt.outputCombination, outputCombination)
			}
		})
	}
}

func TestHybridRejectsNegativeMinimumOrTokensMatch(t *testing.T) {
	for _, minimum := range []int{-1, -5} {
		_, _, err := ExtractHybridSearch(map[string]interface{}{
			"bm25SearchOperator": map[string]interface{}{
				"operator":             SearchOperatorOr,
				"minimumOrTokensMatch": minimum,
			},
		}, false)
		require.EqualError(t, err, "minimumOrTokensMatch must be greater than or equal to 0")
	}
}

func TestHybridSparseSearchMinimumOrTokensMatch(t *testing.T) {
	tests := []struct {
		name    string
		minima  []int
		wantErr bool
	}{
		{name: "negative first operand", minima: []int{-1, 2}, wantErr: true},
		{name: "negative later operand", minima: []int{0, -1}, wantErr: true},
		{name: "zero and positive operands", minima: []int{0, 2}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			operands := make([]interface{}, 0, len(tt.minima))
			for _, minimum := range tt.minima {
				operands = append(operands, map[string]interface{}{
					"weight": float64(1),
					"sparseSearch": map[string]interface{}{
						"query": "apple banana",
						"searchOperator": map[string]interface{}{
							"operator":             SearchOperatorOr,
							"minimumOrTokensMatch": minimum,
						},
					},
				})
			}

			hybrid, _, err := ExtractHybridSearch(map[string]interface{}{
				"operands": operands,
			}, false)
			if tt.wantErr {
				require.EqualError(t, err, "minimumOrTokensMatch must be greater than or equal to 0")
				require.Nil(t, hybrid)
				return
			}

			require.NoError(t, err)
			require.NotNil(t, hybrid)
			searches, ok := hybrid.SubSearches.([]searchparams.WeightedSearchResult)
			require.True(t, ok)
			require.Len(t, searches, len(tt.minima))
			for i, minimum := range tt.minima {
				ranking, ok := searches[i].SearchParams.(searchparams.KeywordRanking)
				require.True(t, ok)
				require.Equal(t, minimum, ranking.MinimumOrTokensMatch)
				require.Equal(t, SearchOperatorOr, ranking.SearchOperator)
			}
		})
	}
}
