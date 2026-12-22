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

package test

import (
	"encoding/json"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
)

func TestLargeFiniteVectors(t *testing.T) {
	for _, index := range []string{"hnsw", "flat"} {
		for _, tc := range []struct {
			class, metric string
			crossDistance float32
		}{
			{"LargeCosine", "cosine", 0},
			{"LargeL2", "l2-squared", math.MaxFloat32},
		} {
			t.Run(index+"/"+tc.metric, func(t *testing.T) {
				class := tc.class + index
				createObjectClass(t, &models.Class{
					Class:             class,
					Vectorizer:        "none",
					VectorIndexType:   index,
					VectorIndexConfig: map[string]interface{}{"distance": tc.metric},
				})
				t.Cleanup(func() { deleteObjectClass(t, class) })

				for _, x := range []float32{1.4, 1.4e19} {
					createObject(t, &models.Object{Class: class, Vector: []float32{x, x}})
				}

				// Exercise both a large stored vector and a large query vector.
				for _, query := range []string{"[1.4, 1.4]", "[1.4e19, 1.4e19]"} {
					res := AssertGraphQL(t, nil, fmt.Sprintf(`{
						Get { %s(nearVector: {vector: %s}, limit: 2) { _additional { distance } } }
					}`, class, query))
					hits := res.Get("Get", class).AsSlice()
					require.Len(t, hits, 2)
					for i, want := range []float32{0, tc.crossDistance} {
						additional := hits[i].(map[string]interface{})["_additional"].(map[string]interface{})
						got, err := additional["distance"].(json.Number).Float64()
						require.NoError(t, err)
						assert.InDelta(t, want, float32(got), 1e-6, "query %s, hit %d", query, i)
					}
				}
			})
		}
	}
}
