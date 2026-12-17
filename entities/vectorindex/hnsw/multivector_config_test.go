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

package hnsw

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMuveraConfigEncodedDimensions(t *testing.T) {
	tests := []struct {
		name     string
		config   MuveraConfig
		expected int
	}{
		{
			name: "defaults",
			config: MuveraConfig{
				KSim:         DefaultMultivectorKSim,
				DProjections: DefaultMultivectorDProjections,
				Repetitions:  DefaultMultivectorRepetitions,
			},
			expected: 10 * 16 * 16, // repetitions × 2^ksim × dprojections
		},
		{
			name: "custom values",
			config: MuveraConfig{
				KSim:         3,
				DProjections: 8,
				Repetitions:  5,
			},
			expected: 5 * 8 * 8,
		},
		{
			name: "ksim at the validated upper bound",
			config: MuveraConfig{
				KSim:         10,
				DProjections: DefaultMultivectorDProjections,
				Repetitions:  DefaultMultivectorRepetitions,
			},
			expected: 10 * 1024 * 16,
		},
		{
			name: "negative ksim does not panic",
			config: MuveraConfig{
				KSim:         -1,
				DProjections: 16,
				Repetitions:  10,
			},
			expected: 0,
		},
		{
			name: "zero repetitions",
			config: MuveraConfig{
				KSim:         DefaultMultivectorKSim,
				DProjections: DefaultMultivectorDProjections,
				Repetitions:  0,
			},
			expected: 0,
		},
		{
			name: "negative repetitions",
			config: MuveraConfig{
				KSim:         DefaultMultivectorKSim,
				DProjections: DefaultMultivectorDProjections,
				Repetitions:  -1,
			},
			expected: 0,
		},
		{
			name: "zero dprojections",
			config: MuveraConfig{
				KSim:         DefaultMultivectorKSim,
				DProjections: 0,
				Repetitions:  DefaultMultivectorRepetitions,
			},
			expected: 0,
		},
		{
			name: "negative dprojections",
			config: MuveraConfig{
				KSim:         DefaultMultivectorKSim,
				DProjections: -1,
				Repetitions:  DefaultMultivectorRepetitions,
			},
			expected: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, tt.config.EncodedDimensions())
		})
	}
}

func TestMuveraConfigValidate(t *testing.T) {
	tests := []struct {
		name         string
		config       MuveraConfig
		expectErrMsg string
	}{
		{
			name: "defaults",
			config: MuveraConfig{
				KSim:         DefaultMultivectorKSim,
				DProjections: DefaultMultivectorDProjections,
				Repetitions:  DefaultMultivectorRepetitions,
			},
		},
		{name: "lower bounds", config: MuveraConfig{KSim: 0, DProjections: 1, Repetitions: 1}},
		{name: "ksim at the upper bound", config: MuveraConfig{KSim: MaxMultivectorKSim, DProjections: 16, Repetitions: 10}},
		{name: "encoded dimensions at the cap", config: MuveraConfig{KSim: 10, DProjections: 32, Repetitions: 32}},
		{
			name:         "encoded dimensions above the cap",
			config:       MuveraConfig{KSim: 10, DProjections: 32, Repetitions: 33},
			expectErrMsg: "repetitions × 2^ksim × dprojections must be at most 1048576, got 1081344",
		},
		{
			name:         "encoded dimensions that would overflow an int",
			config:       MuveraConfig{KSim: 10, DProjections: 1 << 20, Repetitions: 1 << 20},
			expectErrMsg: "repetitions × 2^ksim × dprojections must be at most 1048576",
		},
		{
			name:         "negative ksim",
			config:       MuveraConfig{KSim: -1, DProjections: 16, Repetitions: 10},
			expectErrMsg: "ksim must be between 0 and 10, got -1",
		},
		{
			name:         "ksim above the upper bound",
			config:       MuveraConfig{KSim: 11, DProjections: 16, Repetitions: 10},
			expectErrMsg: "ksim must be between 0 and 10, got 11",
		},
		{
			name:         "zero dprojections",
			config:       MuveraConfig{KSim: 4, DProjections: 0, Repetitions: 10},
			expectErrMsg: "dprojections must be between 1 and 1048576, got 0",
		},
		{
			name:         "negative dprojections",
			config:       MuveraConfig{KSim: 4, DProjections: -1, Repetitions: 10},
			expectErrMsg: "dprojections must be between 1 and 1048576, got -1",
		},
		{
			name:         "unbounded dprojections",
			config:       MuveraConfig{KSim: 4, DProjections: 1<<20 + 1, Repetitions: 10},
			expectErrMsg: "dprojections must be between 1 and 1048576",
		},
		{
			name:         "zero repetitions",
			config:       MuveraConfig{KSim: 4, DProjections: 16, Repetitions: 0},
			expectErrMsg: "repetitions must be between 1 and 1048576, got 0",
		},
		{
			name:         "negative repetitions",
			config:       MuveraConfig{KSim: 4, DProjections: 16, Repetitions: -1},
			expectErrMsg: "repetitions must be between 1 and 1048576, got -1",
		},
		{
			name:         "unbounded repetitions",
			config:       MuveraConfig{KSim: 4, DProjections: 16, Repetitions: 1 << 40},
			expectErrMsg: "repetitions must be between 1 and 1048576",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			if tt.expectErrMsg != "" {
				require.ErrorContains(t, err, tt.expectErrMsg)
				return
			}
			require.NoError(t, err)
			assert.Positive(t, tt.config.EncodedDimensions())
		})
	}
}

func TestMultivectorConfigMuveraEnabled(t *testing.T) {
	tests := []struct {
		name        string
		multivector bool
		muvera      bool
		expected    bool
	}{
		{name: "both", multivector: true, muvera: true, expected: true},
		{name: "multivector only", multivector: true},
		{name: "muvera on a single-vector index", muvera: true},
		{name: "neither"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := MultivectorConfig{Enabled: tt.multivector, MuveraConfig: MuveraConfig{Enabled: tt.muvera}}
			assert.Equal(t, tt.expected, config.MuveraEnabled())
		})
	}
}

// A multivector vectorizer forces the index flag, the handler validates the muvera parameters
// against this first parse and must not see the flag as unset when the request omits it.
func TestParseMultivectorForcedByVectorizer(t *testing.T) {
	tests := []struct {
		name          string
		input         map[string]interface{}
		isMultiVector bool
		expected      bool
	}{
		{name: "no multivector block", input: map[string]interface{}{}, isMultiVector: true, expected: true},
		{
			name:          "block without the flag",
			input:         map[string]interface{}{"multivector": map[string]interface{}{"muvera": map[string]interface{}{"enabled": true}}},
			isMultiVector: true,
			expected:      true,
		},
		{
			name:          "flag explicitly off",
			input:         map[string]interface{}{"multivector": map[string]interface{}{"enabled": false}},
			isMultiVector: true,
			expected:      true,
		},
		{name: "single-vector vectorizer without block", input: map[string]interface{}{}},
		{
			name:     "single-vector vectorizer with the flag",
			input:    map[string]interface{}{"multivector": map[string]interface{}{"enabled": true}},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parsed, err := ParseAndValidateConfig(tt.input, tt.isMultiVector)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, parsed.(UserConfig).Multivector.Enabled)
		})
	}
}
