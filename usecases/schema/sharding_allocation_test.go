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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/config/runtime"
)

func TestAddClass_ShardingAllocationCap(t *testing.T) {
	tests := []struct {
		name           string
		shardingConfig map[string]interface{}
		expectedErr    string
	}{
		{
			name:           "default sharding config",
			shardingConfig: map[string]interface{}{"desiredCount": 1},
		},
		{
			name: "desired virtual count at the limit",
			shardingConfig: map[string]interface{}{
				"desiredCount": 8192, "virtualPerPhysical": 128,
			},
		},
		{
			name: "desired virtual count above the limit",
			shardingConfig: map[string]interface{}{
				"desiredCount": 65536, "virtualPerPhysical": 32768,
			},
			expectedErr: "sharding config: desiredCount * virtualPerPhysical " +
				"must not exceed 1048576, got: 65536 * 32768",
		},
		{
			name: "desired count above the limit without virtual shards",
			shardingConfig: map[string]interface{}{
				"desiredCount": 2147483648, "virtualPerPhysical": 0,
			},
			expectedErr: "sharding config: desiredCount must not exceed 1048576, " +
				"got: 2147483648",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handler, fakeMgr := newTestHandler(t, &fakeDB{})
			handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)
			if test.expectedErr == "" {
				fakeMgr.On("AddClass", mock.Anything, mock.Anything).Return(nil)
			}

			class := &models.Class{
				Class:             "ShardingAllocationTest",
				Vectorizer:        "none",
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				ShardingConfig:    test.shardingConfig,
			}

			_, _, err := handler.AddClass(context.Background(), nil, class)
			if test.expectedErr == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Equal(t, test.expectedErr, err.Error())
				fakeMgr.AssertNotCalled(t, "AddClass", mock.Anything, mock.Anything)
			}
		})
	}
}

func TestParseClass_ShardingAboveAllocationCap(t *testing.T) {
	handler, _ := newTestHandler(t, &fakeDB{})
	class := &models.Class{
		Class:           "PersistedAboveCap",
		Vectorizer:      "none",
		VectorIndexType: "hnsw",
		ShardingConfig: map[string]interface{}{
			"desiredCount": 2, "virtualPerPhysical": 524289,
		},
	}

	require.NoError(t, handler.parser.ParseClass(class))
}
