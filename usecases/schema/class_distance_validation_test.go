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

package schema

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/vectorindex"
)

func TestAddClassValidatesVectorIndexDistance(t *testing.T) {
	indexTypes := []string{
		vectorindex.VectorIndexTypeHNSW,
		vectorindex.VectorIndexTypeFLAT,
		vectorindex.VectorIndexTypeDYNAMIC,
	}

	type testCase struct {
		name      string
		indexType string
		named     bool
		distance  string
		wantErr   bool
	}
	tests := make([]testCase, 0, len(indexTypes)*4)
	for _, indexType := range indexTypes {
		tests = append(tests,
			testCase{fmt.Sprintf("legacy %s unknown distance", indexType), indexType, false, "cosin", true},
			testCase{fmt.Sprintf("legacy %s valid distance", indexType), indexType, false, "cosine", false},
			testCase{fmt.Sprintf("named %s unknown distance", indexType), indexType, true, "cosin", true},
			testCase{fmt.Sprintf("named %s valid distance", indexType), indexType, true, "cosine", false},
		)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, schemaManager := newTestHandlerAndManagerWithRealVectorConfigParser(t)
			handler.asyncIndexingEnabled = true
			if !tt.wantErr {
				schemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
			}

			class := &models.Class{
				Class:             "DistanceValidation",
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			if tt.named {
				class.VectorConfig = map[string]models.VectorConfig{
					"target": {
						VectorIndexType:   tt.indexType,
						VectorIndexConfig: map[string]interface{}{"distance": tt.distance},
						Vectorizer:        map[string]interface{}{"none": nil},
					},
				}
			} else {
				class.Vectorizer = "none"
				class.VectorIndexType = tt.indexType
				class.VectorIndexConfig = map[string]interface{}{"distance": tt.distance}
			}

			_, _, err := handler.AddClass(context.Background(), nil, class)
			if tt.wantErr {
				require.Error(t, err)
				require.ErrorContains(t, err, `init vector index: unrecognized distance metric "cosin"`)
				schemaManager.AssertNotCalled(t, "AddClass", mock.Anything, mock.Anything)
				return
			}
			require.NoError(t, err)
			schemaManager.AssertCalled(t, "AddClass", mock.Anything, mock.Anything)
		})
	}
}
