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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExtractBM25MinimumOrTokensMatch(t *testing.T) {
	tests := []struct {
		name     string
		operator map[string]interface{}
		want     int
		wantErr  bool
	}{
		{
			name:     "operator without minimumOrTokensMatch",
			operator: map[string]interface{}{"operator": SearchOperatorOr},
		},
		{
			name:     "zero is accepted",
			operator: map[string]interface{}{"operator": SearchOperatorOr, "minimumOrTokensMatch": 0},
			want:     0,
		},
		{
			name:     "positive value is kept",
			operator: map[string]interface{}{"operator": SearchOperatorOr, "minimumOrTokensMatch": 2},
			want:     2,
		},
		{
			name:     "negative value is rejected",
			operator: map[string]interface{}{"operator": SearchOperatorOr, "minimumOrTokensMatch": -1},
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := map[string]interface{}{
				"query":          "wire transfer",
				"searchOperator": tt.operator,
			}

			args, err := ExtractBM25(source, false)
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "minimumOrTokensMatch")
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, args.MinimumOrTokensMatch)
		})
	}
}

func TestExtractHybridSearchMinimumOrTokensMatch(t *testing.T) {
	tests := []struct {
		name     string
		operator map[string]interface{}
		want     int
		wantErr  bool
	}{
		{
			name:     "operator without minimumOrTokensMatch",
			operator: map[string]interface{}{"operator": SearchOperatorOr},
		},
		{
			name:     "positive value is kept",
			operator: map[string]interface{}{"operator": SearchOperatorOr, "minimumOrTokensMatch": 1},
			want:     1,
		},
		{
			name:     "negative value is rejected",
			operator: map[string]interface{}{"operator": SearchOperatorOr, "minimumOrTokensMatch": -2},
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := map[string]interface{}{
				"query":              "wire transfer",
				"vector":             []float32{1, 2, 3},
				"bm25SearchOperator": tt.operator,
			}

			args, _, err := ExtractHybridSearch(source, false)
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "minimumOrTokensMatch")
				return
			}

			require.NoError(t, err)
			require.NotNil(t, args)
			assert.Equal(t, tt.want, args.MinimumOrTokensMatch)
		})
	}
}
