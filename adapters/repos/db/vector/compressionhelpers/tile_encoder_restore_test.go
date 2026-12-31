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

package compressionhelpers_test

import (
	"encoding/binary"
	"math"
	"math/rand"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/entities/vectorindex/compression"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// restoreTileEncoder reads an encoder back from the bytes it writes to the
// commit log, the way the commit log readers do.
func restoreTileEncoder(written *compressionhelpers.TileEncoder) *compressionhelpers.TileEncoder {
	data := written.ExposeDataForRestore()
	float := func(offset int) float64 {
		return math.Float64frombits(binary.LittleEndian.Uint64(data[offset : offset+8]))
	}
	return compressionhelpers.RestoreTileEncoder(float(0), float(8), float(16), float(24), float(32), float(40),
		binary.LittleEndian.Uint16(data[48:50]), data[50])
}

// A PQ index that uses the tile encoder is restored from its commit log on
// every restart. The restored encoders had no room to memoize a centroid, so
// building the quantizer from them panicked.
func TestRestoreTileEncoder(t *testing.T) {
	const (
		segments  = 4
		centroids = 256
	)
	distributions := map[string]compressionhelpers.EncoderDistribution{
		ent.PQEncoderDistributionNormal:    compressionhelpers.NormalEncoderDistribution,
		ent.PQEncoderDistributionLogNormal: compressionhelpers.LogNormalEncoderDistribution,
	}

	for name, distribution := range distributions {
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(1))
			written := make([]*compressionhelpers.TileEncoder, segments)
			restored := make([]compression.PQSegmentEncoder, segments)
			for segment := range written {
				written[segment] = compressionhelpers.NewTileEncoder(8, segment, distribution)
				for i := 0; i < 1000; i++ {
					vector := make([]float32, segments)
					vector[segment] = float32(rng.NormFloat64() + 100)
					written[segment].Add(vector)
				}
				require.NoError(t, written[segment].Fit(nil))
				restored[segment] = restoreTileEncoder(written[segment])
			}

			for segment := range written {
				for code := 0; code < centroids; code++ {
					require.Equal(t, written[segment].Centroid(byte(code)), restored[segment].Centroid(byte(code)),
						"segment %d, code %d", segment, code)
				}
			}

			logger, _ := test.NewNullLogger()
			cfg := ent.PQConfig{
				Enabled:   true,
				Centroids: centroids,
				Encoder:   ent.PQEncoder{Type: ent.PQEncoderTypeTile, Distribution: name},
			}
			require.NotPanics(t, func() {
				_, err := compressionhelpers.NewProductQuantizerWithEncoders(cfg,
					distancer.NewL2SquaredProvider(), segments, restored, logger)
				require.NoError(t, err)
			})
		})
	}
}
