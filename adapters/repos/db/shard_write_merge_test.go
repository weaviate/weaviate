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

package db

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
)

func TestMergeProps_AdditionalProperties(t *testing.T) {
	tests := []struct {
		name     string
		previous models.AdditionalProperties
		merge    models.AdditionalProperties
		expected models.AdditionalProperties
	}{
		{
			name:     "no additional on merge keeps previous",
			previous: models.AdditionalProperties{"interpretation": "a"},
			merge:    nil,
			expected: models.AdditionalProperties{"interpretation": "a"},
		},
		{
			name:     "no additional anywhere stays empty",
			previous: nil,
			merge:    nil,
			expected: nil,
		},
		{
			name:     "additional on object with none",
			previous: nil,
			merge:    models.AdditionalProperties{"classification": "c1"},
			expected: models.AdditionalProperties{"classification": "c1"},
		},
		{
			name:     "overlay keeps unrelated keys and replaces same-named ones",
			previous: models.AdditionalProperties{"interpretation": "a", "classification": "old"},
			merge:    models.AdditionalProperties{"classification": "new"},
			expected: models.AdditionalProperties{"interpretation": "a", "classification": "new"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previous := &storobj.Object{Object: models.Object{
				Class:      "Thing",
				Properties: map[string]interface{}{"title": "t"},
				Additional: tt.previous,
			}}
			var before models.AdditionalProperties
			if tt.previous != nil {
				before = models.AdditionalProperties{}
				for k, v := range tt.previous {
					before[k] = v
				}
			}

			next := mergeProps(previous, objects.MergeDocument{
				AdditionalProperties: tt.merge,
				UpdateTime:           42,
			}, nil)

			assert.Equal(t, tt.expected, next.Object.Additional)
			assert.Equal(t, int64(42), next.Object.LastUpdateTimeUnix)
			assert.Equal(t, before, previous.Object.Additional, "previous must not be mutated")
			require.Equal(t, "t", next.Properties().(map[string]interface{})["title"])
		})
	}
}
