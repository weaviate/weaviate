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

package traverser

import (
	"context"
	"testing"

	testLogger "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/searchparams"
)

func Test_Explorer_GetClass_RejectsNegativeGroupByCounts(t *testing.T) {
	tests := []struct {
		name    string
		groupBy searchparams.GroupBy
		wantErr string
	}{
		{
			name:    "negative groups",
			groupBy: searchparams.GroupBy{Property: "category", Groups: -1, ObjectsPerGroup: 2},
			wantErr: "invalid 'groupBy' parameter: groups must not be negative, got -1",
		},
		{
			name:    "negative objectsPerGroup",
			groupBy: searchparams.GroupBy{Property: "category", Groups: 3, ObjectsPerGroup: -1},
			wantErr: "invalid 'groupBy' parameter: objectsPerGroup must not be negative, got -1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The searcher has no expectations: reaching it would fail the test.
			searcher := &fakeVectorSearcher{}
			log, _ := testLogger.NewNullLogger()
			explorer := NewExplorer(searcher, log, getFakeModulesProvider(), &fakeMetrics{}, defaultConfig)

			groupBy := tt.groupBy
			_, err := explorer.GetClass(context.Background(), dto.GetParams{
				ClassName:  "BestClass",
				NearVector: &searchparams.NearVector{Vectors: []models.Vector{[]float32{0.8, 0.2, 0.7}}},
				GroupBy:    &groupBy,
			})
			require.Error(t, err)
			assert.Equal(t, tt.wantErr, err.Error())
		})
	}
}

func Test_validateGroupBy(t *testing.T) {
	assert.NoError(t, validateGroupBy(nil))
	assert.NoError(t, validateGroupBy(&searchparams.GroupBy{Groups: 3, ObjectsPerGroup: 2}))
	assert.NoError(t, validateGroupBy(&searchparams.GroupBy{Groups: 0, ObjectsPerGroup: 0}))
	assert.Error(t, validateGroupBy(&searchparams.GroupBy{Groups: -1, ObjectsPerGroup: 2}))
	assert.Error(t, validateGroupBy(&searchparams.GroupBy{Groups: 3, ObjectsPerGroup: -1}))
}
