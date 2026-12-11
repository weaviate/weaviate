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

package validation

import (
	"context"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
)

func TestVectors(t *testing.T) {
	specs := map[string]struct {
		class  *models.Class
		obj    *models.Object
		objNew *models.Object
		expErr bool
	}{
		"multiple named vectors with 'old' vector": {
			class: &models.Class{
				VectorConfig: map[string]models.VectorConfig{"first": {}, "second": {}, "third": {}}, // content does not matter
			},
			obj:    &models.Object{Vector: []float32{1, 2, 3}},
			expErr: true,
		},
		"multiple named vectors with vectors": {
			class: &models.Class{
				VectorConfig: map[string]models.VectorConfig{"first": {}, "second": {}, "third": {}}, // content does not matter
			},
			obj: &models.Object{
				Vectors: models.Vectors{"first": []float32{1, 2, 3}},
			},
			expErr: false,
		},
		"single named vectors with vector": {
			class: &models.Class{
				VectorConfig: map[string]models.VectorConfig{"first": {}}, // content does not matter
			},
			obj: &models.Object{Vector: []float32{1, 2, 3}},
			objNew: &models.Object{
				Vectors: models.Vectors{"first": []float32{1, 2, 3}},
			},
			expErr: false,
		},
		"old vector with named vectors": {
			class: &models.Class{
				VectorIndexConfig: models.VectorConfig{}, // content does not matter
			},
			obj: &models.Object{
				Vectors: models.Vectors{"first": []float32{1, 2, 3}},
			},
			expErr: true,
		},
		"named vector without an index because its name escapes the shard is rejected": {
			class: &models.Class{
				VectorConfig: map[string]models.VectorConfig{
					"first":            {VectorIndexType: "hnsw"},
					"../../../escaped": {VectorIndexType: "hnsw"},
				},
			},
			obj: &models.Object{
				Vectors: models.Vectors{"first": []float32{1, 2, 3}, "../../../escaped": []float32{1, 2, 3}},
			},
			expErr: true,
		},
		"named vector with an invalid name that is safe on disk is accepted": {
			class: &models.Class{
				VectorConfig: map[string]models.VectorConfig{
					"first":  {VectorIndexType: "hnsw"},
					"my-vec": {VectorIndexType: "hnsw"},
				},
			},
			obj: &models.Object{
				Vectors: models.Vectors{"my-vec": []float32{1, 2, 3}},
			},
			expErr: false,
		},
		"legacy vector for the only named vector, which has no index, is rejected": {
			class: &models.Class{
				VectorConfig: map[string]models.VectorConfig{"../../../escaped": {VectorIndexType: "hnsw"}},
			},
			obj:    &models.Object{Vector: []float32{1, 2, 3}},
			expErr: true,
		},
		"legacy vector for the only named vector, which was dropped, is rejected": {
			class: &models.Class{
				VectorConfig: map[string]models.VectorConfig{"dropped": {VectorIndexType: "none"}},
			},
			obj:    &models.Object{Vector: []float32{1, 2, 3}},
			expErr: true,
		},
		"dropped named vector target is rejected": {
			// The receiving node must reject dropped targets itself: the
			// shard-level reject runs on the owner, whose schema view can trail
			// during finalize propagation.
			class: &models.Class{
				VectorConfig: map[string]models.VectorConfig{
					"first":   {VectorIndexType: "hnsw"},
					"dropped": {VectorIndexType: "none"},
				},
			},
			obj: &models.Object{
				Vectors: models.Vectors{"dropped": []float32{1, 2, 3}},
			},
			expErr: true,
		},
		"live sibling of a dropped vector is accepted": {
			class: &models.Class{
				VectorConfig: map[string]models.VectorConfig{
					"first":   {VectorIndexType: "hnsw"},
					"dropped": {VectorIndexType: "none"},
				},
			},
			obj: &models.Object{
				Vectors: models.Vectors{"first": []float32{1, 2, 3}},
			},
			expErr: false,
		},
		"non existent named vectors": {
			class: &models.Class{
				VectorConfig: map[string]models.VectorConfig{"first": {}, "second": {}},
			},
			obj: &models.Object{
				Vectors: models.Vectors{"third": []float32{1, 2, 3}},
			},
			expErr: true,
		},
		"mixed vectors": {
			class: &models.Class{
				Vectorizer:      "legacy",
				VectorIndexType: "hnsw",
				VectorConfig:    map[string]models.VectorConfig{"first": {}, "second": {}},
			},
			obj: &models.Object{
				Vector:  []float32{1, 2, 3},
				Vectors: models.Vectors{"first": []float32{1, 2, 3}, "second": []float32{4, 5, 6}},
			},
			expErr: false,
		},
		"default vector set to legacy in mixed vector class": {
			class: &models.Class{
				Vectorizer:      "legacy",
				VectorIndexType: "hnsw",
				VectorConfig:    map[string]models.VectorConfig{"first": {}, "second": {}},
			},
			obj: &models.Object{
				Vectors: models.Vectors{"first": []float32{1, 2, 3}, "second": []float32{4, 5, 6}, modelsext.DefaultNamedVectorName: []float32{7, 8, 9}},
			},
			objNew: &models.Object{
				Vectors: models.Vectors{"first": []float32{1, 2, 3}, "second": []float32{4, 5, 6}},
				Vector:  []float32{7, 8, 9},
			},
		},
		"default vector not touched in named vector class": {
			class: &models.Class{
				VectorConfig: map[string]models.VectorConfig{modelsext.DefaultNamedVectorName: {}},
			},
			obj: &models.Object{
				Vectors: models.Vectors{modelsext.DefaultNamedVectorName: []float32{1, 2, 3}},
			},
			objNew: &models.Object{
				Vectors: models.Vectors{modelsext.DefaultNamedVectorName: []float32{1, 2, 3}},
			},
		},
	}
	for name, spec := range specs {
		t.Run(name, func(t *testing.T) {
			validator := &Validator{exists: func(_ context.Context, class string, _ strfmt.UUID, _ *additional.ReplicationProperties, _ string) (bool, error) {
				return true, nil
			}}
			gotErr := validator.vector(context.Background(), spec.class, spec.obj)

			if spec.objNew != nil {
				require.Equal(t, spec.objNew, spec.obj)
			}

			if spec.expErr {
				require.Error(t, gotErr)
				return
			}
			require.NoError(t, gotErr)
		})
	}
}
