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

package multivector

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

func TestMuveraEncodeSparseMultiVectors(t *testing.T) {
	config := ent.MuveraConfig{
		KSim:         3,
		DProjections: 8,
		Repetitions:  5,
	}

	encoder := NewMuveraEncoder(config, nil)
	encoder.InitEncoder(64)

	t.Run("single token multi-vector", func(t *testing.T) {
		singleToken := [][]float32{
			make([]float32, 64),
		}
		for i := range singleToken[0] {
			singleToken[0][i] = float32(i) * 0.1
		}

		docEncoded := encoder.EncodeDoc(singleToken)
		require.NotNil(t, docEncoded)
		assertAllFinite(t, docEncoded, "EncodeDoc single token")

		queryEncoded := encoder.EncodeQuery(singleToken)
		require.NotNil(t, queryEncoded)
		assertAllFinite(t, queryEncoded, "EncodeQuery single token")
	})

	t.Run("two token multi-vector", func(t *testing.T) {
		twoTokens := [][]float32{
			make([]float32, 64),
			make([]float32, 64),
		}
		for i := range twoTokens[0] {
			twoTokens[0][i] = float32(i) * 0.1
			twoTokens[1][i] = float32(64-i) * 0.1
		}

		docEncoded := encoder.EncodeDoc(twoTokens)
		require.NotNil(t, docEncoded)
		assertAllFinite(t, docEncoded, "EncodeDoc two tokens")

		queryEncoded := encoder.EncodeQuery(twoTokens)
		require.NotNil(t, queryEncoded)
		assertAllFinite(t, queryEncoded, "EncodeQuery two tokens")
	})

	t.Run("many tokens filling few clusters", func(t *testing.T) {
		// With KSim=3, we have 8 clusters. Create vectors that will
		// likely hash to the same clusters (similar vectors)
		similarTokens := make([][]float32, 10)
		for i := range similarTokens {
			similarTokens[i] = make([]float32, 64)
			for j := range similarTokens[i] {
				similarTokens[i][j] = 1.0 + float32(i)*0.01
			}
		}

		docEncoded := encoder.EncodeDoc(similarTokens)
		require.NotNil(t, docEncoded)
		assertAllFinite(t, docEncoded, "EncodeDoc similar tokens")

		queryEncoded := encoder.EncodeQuery(similarTokens)
		require.NotNil(t, queryEncoded)
		assertAllFinite(t, queryEncoded, "EncodeQuery similar tokens")
	})

	t.Run("zero vectors", func(t *testing.T) {
		zeroTokens := [][]float32{
			make([]float32, 64),
			make([]float32, 64),
		}

		docEncoded := encoder.EncodeDoc(zeroTokens)
		require.NotNil(t, docEncoded)
		assertAllFinite(t, docEncoded, "EncodeDoc zero tokens")

		queryEncoded := encoder.EncodeQuery(zeroTokens)
		require.NotNil(t, queryEncoded)
		assertAllFinite(t, queryEncoded, "EncodeQuery zero tokens")
	})
}

func assertAllFinite(t *testing.T, vec []float32, context string) {
	t.Helper()
	for i, v := range vec {
		require.False(t, math.IsNaN(float64(v)), "%s: NaN at index %d", context, i)
		require.False(t, math.IsInf(float64(v), 0), "%s: Inf at index %d", context, i)
	}
}

// MuveraConfig.EncodedDimensions() computes the encoded length independently of the encoder,
// pin that the two cannot drift.
func TestEncodedVectorMatchesConfiguredDimensions(t *testing.T) {
	tests := []struct {
		name       string
		config     ent.MuveraConfig
		dimensions int
		tokens     int
	}{
		{
			name: "defaults",
			config: ent.MuveraConfig{
				KSim:         ent.DefaultMultivectorKSim,
				DProjections: ent.DefaultMultivectorDProjections,
				Repetitions:  ent.DefaultMultivectorRepetitions,
			},
			dimensions: 128,
			tokens:     7,
		},
		{
			name: "single repetition",
			config: ent.MuveraConfig{
				KSim:         3,
				DProjections: 8,
				Repetitions:  1,
			},
			dimensions: 64,
			tokens:     1,
		},
		{
			name: "ksim at the validated upper bound",
			config: ent.MuveraConfig{
				KSim:         10,
				DProjections: 4,
				Repetitions:  2,
			},
			dimensions: 32,
			tokens:     3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoder := NewMuveraEncoder(tt.config, nil)
			require.NoError(t, encoder.InitEncoder(tt.dimensions))

			tokens := make([][]float32, tt.tokens)
			for i := range tokens {
				tokens[i] = make([]float32, tt.dimensions)
				for j := range tokens[i] {
					tokens[i][j] = float32(i+1) / float32(j+1)
				}
			}

			expected := tt.config.EncodedDimensions()
			assert.Positive(t, expected)
			assert.Len(t, encoder.EncodeDoc(tokens), expected)
			assert.Len(t, encoder.EncodeQuery(tokens), expected)
		})
	}
}

// A config the parser let through must fail the initialization instead of panicking on a
// negative allocation or yielding zero-length encodings.
func TestInitEncoderRejectsInvalidConfig(t *testing.T) {
	tests := []struct {
		name         string
		config       ent.MuveraConfig
		dimensions   int
		expectErrMsg string
	}{
		{name: "negative ksim", config: ent.MuveraConfig{KSim: -1, DProjections: 16, Repetitions: 10}, dimensions: 32, expectErrMsg: "ksim must be between"},
		{name: "zero dprojections", config: ent.MuveraConfig{KSim: 4, DProjections: 0, Repetitions: 10}, dimensions: 32, expectErrMsg: "dprojections must be between"},
		{name: "negative dprojections", config: ent.MuveraConfig{KSim: 4, DProjections: -1, Repetitions: 10}, dimensions: 32, expectErrMsg: "dprojections must be between"},
		{name: "zero repetitions", config: ent.MuveraConfig{KSim: 4, DProjections: 16, Repetitions: 0}, dimensions: 32, expectErrMsg: "repetitions must be between"},
		{name: "negative repetitions", config: ent.MuveraConfig{KSim: 4, DProjections: 16, Repetitions: -1}, dimensions: 32, expectErrMsg: "repetitions must be between"},
		{name: "unbounded repetitions", config: ent.MuveraConfig{KSim: 4, DProjections: 16, Repetitions: 1 << 40}, dimensions: 32, expectErrMsg: "repetitions must be between"},
		{name: "encoded dimensions above the cap", config: ent.MuveraConfig{KSim: 10, DProjections: 64, Repetitions: 32}, dimensions: 32, expectErrMsg: "must be at most"},
		{name: "zero dimensions", config: ent.MuveraConfig{KSim: 4, DProjections: 16, Repetitions: 10}, dimensions: 0, expectErrMsg: "at least one dimension"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoder := NewMuveraEncoder(tt.config, nil)
			require.ErrorContains(t, encoder.InitEncoder(tt.dimensions), tt.expectErrMsg)
		})
	}
}

// An index that already runs an encoder outside the bounds keeps it, only a fresh one is held to them.
func TestLoadedEncoderIsNotRevalidated(t *testing.T) {
	source := NewMuveraEncoder(ent.MuveraConfig{KSim: 2, DProjections: 3, Repetitions: 5}, nil)
	require.NoError(t, source.InitEncoder(8))
	var persisted MuveraData
	require.NoError(t, source.PersistMuvera(commitLoggerFunc(func(data MuveraData) error {
		persisted = data
		return nil
	})))

	encoder := NewMuveraEncoder(ent.MuveraConfig{KSim: -1, DProjections: 3, Repetitions: 5}, nil)
	require.ErrorContains(t, encoder.ConfigError(), "ksim must be between")

	encoder.LoadMuveraConfig(persisted)
	require.NoError(t, encoder.ConfigError())
	assert.Equal(t, 8, encoder.Dimensions())
	tokens := [][]float32{{1, 2, 3, 4, 5, 6, 7, 8}}
	assert.Equal(t, source.EncodeDoc(tokens), encoder.EncodeDoc(tokens))
}

type commitLoggerFunc func(MuveraData) error

func (f commitLoggerFunc) AddMuvera(data MuveraData) error { return f(data) }
