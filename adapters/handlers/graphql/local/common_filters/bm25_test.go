//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \/\ / / _ \/ _` \\ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V  V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_|\_/\_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io

package common_filters

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExtractBM25RejectsNegativeMinimumOrTokensMatch(t *testing.T) {
	for _, minimum := range []int{-1, -5} {
		t.Run(fmt.Sprintf("minimum=%d", minimum), func(t *testing.T) {
			_, err := ExtractBM25(map[string]interface{}{
				"query": "apple banana",
				"searchOperator": map[string]interface{}{
					"operator":             SearchOperatorOr,
					"minimumOrTokensMatch": minimum,
				},
			}, false)
			require.EqualError(t, err, "minimumOrTokensMatch must be greater than or equal to 0")
		})
	}
}

func TestExtractBM25AllowsNonNegativeMinimumOrTokensMatch(t *testing.T) {
	for _, minimum := range []int{0, 2} {
		args, err := ExtractBM25(map[string]interface{}{
			"query": "apple banana",
			"searchOperator": map[string]interface{}{
				"operator":             SearchOperatorOr,
				"minimumOrTokensMatch": minimum,
			},
		}, false)
		require.NoError(t, err)
		require.Equal(t, minimum, args.MinimumOrTokensMatch)
	}
}
