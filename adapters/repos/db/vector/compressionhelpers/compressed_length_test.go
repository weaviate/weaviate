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

package compressionhelpers

import (
	"fmt"
	"math/rand"
	"testing"

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// TestCompressedLenMatchesEncodedCodes pins the length every quantizer
// announces for its codes to the length of the codes it actually writes. The
// prefill skips compressed vectors of any other length, so a quantizer that
// announced a wrong length would lose its whole prefill.
func TestCompressedLenMatchesEncodedCodes(t *testing.T) {
	distance := distancer.NewL2SquaredProvider()
	logger, _ := logrustest.NewNullLogger()
	rnd := rand.New(rand.NewSource(42))

	randomVecs := func(n, dim int) [][]float32 {
		vecs := make([][]float32, n)
		for i := range vecs {
			vecs[i] = make([]float32, dim)
			for j := range vecs[i] {
				vecs[i][j] = rnd.Float32()*2 - 1
			}
		}
		return vecs
	}

	// 4160 rotated dimensions exceed what the compact layout of the centered
	// 4-bit codes can address, so they exercise the wide layout
	for _, dim := range []int{64, 100, 256, 768, 1536, 4160} {
		t.Run(fmt.Sprintf("%d dimensions", dim), func(t *testing.T) {
			vecs := randomVecs(64, dim)

			t.Run("pq", func(t *testing.T) {
				for _, segments := range []int{dim, dim / 4} {
					q, err := NewProductQuantizer(ent.PQConfig{
						Enabled: true,
						Encoder: ent.PQEncoder{
							Type:         ent.PQEncoderTypeKMeans,
							Distribution: ent.PQEncoderDistributionLogNormal,
						},
						Centroids: 16,
						Segments:  segments,
					}, distance, dim, logger)
					require.NoError(t, err)
					require.NoError(t, q.Fit(vecs))
					requireCompressedLenOfCodes[byte](t, q, vecs[0])
				}
			})

			t.Run("sq", func(t *testing.T) {
				requireCompressedLenOfCodes[byte](t, NewScalarQuantizer(vecs, distance), vecs[0])

				restored, err := RestoreScalarQuantizer(1, -1, uint16(dim), distance)
				require.NoError(t, err)
				requireCompressedLenOfCodes[byte](t, restored, vecs[0])
			})

			t.Run("rq 8 bits", func(t *testing.T) {
				q := NewRotationalQuantizer(dim, DefaultFastRotationSeed, 8, distance)
				requireCompressedLenOfCodes[byte](t, q, vecs[0])
			})

			t.Run("rq 4 bits", func(t *testing.T) {
				q := NewFourBitRotationalQuantizer(dim, DefaultFastRotationSeed, distance)
				requireCompressedLenOfCodes[byte](t, q, vecs[0])
			})

			t.Run("rq 4 bits centered", func(t *testing.T) {
				q, err := NewCenteredFourBitRotationalQuantizer(dim, DefaultFastRotationSeed, distance,
					MeanVector(vecs, dim))
				require.NoError(t, err)
				requireCompressedLenOfCodes[byte](t, q, vecs[0])
			})

			t.Run("rq 1 bit", func(t *testing.T) {
				q, err := NewBinaryRotationalQuantizer(dim, DefaultFastRotationSeed, distance)
				require.NoError(t, err)
				requireCompressedLenOfCodes[uint64](t, q, vecs[0])
			})
		})
	}
}

func requireCompressedLenOfCodes[T byte | uint64](t *testing.T, q quantizer[T], vec []float32) {
	t.Helper()

	fixed, ok := q.(fixedLengthQuantizer)
	require.True(t, ok, "%T does not announce the length of its codes", q)
	require.Positive(t, fixed.compressedLen())
	require.Equal(t, len(q.CompressedBytes(q.Encode(vec))), fixed.compressedLen())

	// the compressor is what hands the length to the prefill
	compressor := &quantizedVectorsCompressor[T]{quantizer: q}
	require.Equal(t, fixed.compressedLen(), compressor.expectedCompressedLen())
}

// A quantizer that can not tell the length of its codes must report zero,
// which turns the length check of the prefill off instead of skipping every
// compressed vector.
func TestCompressedLenUnknown(t *testing.T) {
	t.Run("bq keeps no state to derive a length from", func(t *testing.T) {
		bq := NewBinaryQuantizer(distancer.NewL2SquaredProvider())
		compressor := &quantizedVectorsCompressor[uint64]{quantizer: &bq}
		require.Zero(t, compressor.expectedCompressedLen())
	})

	t.Run("nil and zero value quantizers", func(t *testing.T) {
		for _, q := range []fixedLengthQuantizer{
			(*ProductQuantizer)(nil), &ProductQuantizer{},
			(*ScalarQuantizer)(nil), &ScalarQuantizer{},
			(*RotationalQuantizer)(nil), &RotationalQuantizer{},
			(*FourBitRotationalQuantizer)(nil), &FourBitRotationalQuantizer{},
			(*BinaryRotationalQuantizer)(nil), &BinaryRotationalQuantizer{},
		} {
			require.Zero(t, q.compressedLen(), "%T", q)
		}
	})
}
