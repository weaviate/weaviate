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

package flat

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	flatent "github.com/weaviate/weaviate/entities/vectorindex/flat"
)

// TestFlatTieOrderIsStableAcrossK pins that a search for k hits is a prefix
// of a search for k+1 hits when several vectors sit at exactly the same
// distance from the query, and that such ties come back in ascending id
// order. Offset pagination re-runs the search with a larger k, so a tie
// order that depends on k returns one object twice and skips another.
func TestFlatTieOrderIsStableAcrossK(t *testing.T) {
	configs := []struct {
		name      string
		configure func(uc *flatent.UserConfig)
	}{
		{"uncompressed", func(uc *flatent.UserConfig) {}},
		{"bq", func(uc *flatent.UserConfig) { uc.BQ.Enabled = true }},
		{"rq-8", func(uc *flatent.UserConfig) {
			uc.RQ.Enabled = true
			uc.RQ.Bits = 8
		}},
	}

	// five identical vectors, written with ids out of order, plus two others
	// that are farther from the query
	tied := []float32{1, 0, 0, 0}
	query := []float32{1, 0, 0, 0}
	vectors := map[uint64][]float32{
		40: tied, 10: tied, 30: tied, 50: tied, 20: tied,
		60: {0, 1, 0, 0}, 70: {0, 0, 1, 0},
	}
	insertOrder := []uint64{40, 10, 60, 30, 50, 70, 20}
	expectedTied := []uint64{10, 20, 30, 40, 50}

	for _, c := range configs {
		t.Run(c.name, func(t *testing.T) {
			uc := flatent.NewDefaultUserConfig()
			c.configure(&uc)
			index, err := New(Config{
				ID:                "tie-order",
				RootPath:          t.TempDir(),
				DistanceProvider:  distancer.NewCosineDistanceProvider(),
				MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
			}, uc, testinghelpers.NewDummyStore(t))
			require.NoError(t, err)
			defer index.Shutdown(context.Background())

			for _, id := range insertOrder {
				require.NoError(t, index.Add(context.Background(), id, vectors[id]))
			}

			previous := []uint64{}
			for k := 1; k <= len(vectors); k++ {
				t.Run(fmt.Sprintf("k=%d", k), func(t *testing.T) {
					ids, dists, err := index.SearchByVector(context.Background(), query, k, nil, nil)
					require.NoError(t, err)
					require.Len(t, ids, k)
					require.Len(t, dists, k)
					assert.Equal(t, previous, ids[:len(previous)], "k=%d is not an extension of k=%d", k, k-1)
					n := min(k, len(expectedTied))
					assert.Equal(t, expectedTied[:n], ids[:n], "tied ids are not in ascending id order")
					previous = ids
				})
			}
		})
	}
}
