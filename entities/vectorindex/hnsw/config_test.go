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
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/vectorindex/common"
)

func Test_UserConfig(t *testing.T) {
	type test struct {
		name         string
		input        interface{}
		expected     UserConfig
		expectErr    bool
		expectErrMsg string
	}

	tests := []test{
		{
			name:  "nothing specified, all defaults",
			input: nil,
			expected: UserConfig{
				CleanupIntervalSeconds: DefaultCleanupIntervalSeconds,
				MaxConnections:         DefaultMaxConnections,
				EFConstruction:         DefaultEFConstruction,
				VectorCacheMaxObjects:  common.DefaultVectorCacheMaxObjects,
				EF:                     DefaultEF,
				Skip:                   DefaultSkip,
				FlatSearchCutoff:       DefaultFlatSearchCutoff,
				DynamicEFMin:           DefaultDynamicEFMin,
				DynamicEFMax:           DefaultDynamicEFMax,
				DynamicEFFactor:        DefaultDynamicEFFactor,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},

		{
			name: "with maximum connections",
			input: map[string]interface{}{
				"maxConnections": json.Number("100"),
			},
			expected: UserConfig{
				CleanupIntervalSeconds: DefaultCleanupIntervalSeconds,
				MaxConnections:         100,
				EFConstruction:         DefaultEFConstruction,
				VectorCacheMaxObjects:  common.DefaultVectorCacheMaxObjects,
				EF:                     DefaultEF,
				FlatSearchCutoff:       DefaultFlatSearchCutoff,
				DynamicEFMin:           DefaultDynamicEFMin,
				DynamicEFMax:           DefaultDynamicEFMax,
				DynamicEFFactor:        DefaultDynamicEFFactor,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},

		{
			name: "with all optional fields",
			input: map[string]interface{}{
				"cleanupIntervalSeconds": json.Number("11"),
				"maxConnections":         json.Number("12"),
				"efConstruction":         json.Number("13"),
				"vectorCacheMaxObjects":  json.Number("14"),
				"ef":                     json.Number("15"),
				"flatSearchCutoff":       json.Number("16"),
				"dynamicEfMin":           json.Number("17"),
				"dynamicEfMax":           json.Number("18"),
				"dynamicEfFactor":        json.Number("19"),
				"skip":                   true,
				"distance":               "l2-squared",
			},
			expected: UserConfig{
				CleanupIntervalSeconds: 11,
				MaxConnections:         12,
				EFConstruction:         13,
				VectorCacheMaxObjects:  14,
				EF:                     15,
				FlatSearchCutoff:       16,
				DynamicEFMin:           17,
				DynamicEFMax:           18,
				DynamicEFFactor:        19,
				Skip:                   true,
				Distance:               "l2-squared",
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},

		{
			name: "with all optional fields",
			input: map[string]interface{}{
				"cleanupIntervalSeconds": json.Number("11"),
				"maxConnections":         json.Number("12"),
				"efConstruction":         json.Number("13"),
				"vectorCacheMaxObjects":  json.Number("14"),
				"ef":                     json.Number("15"),
				"flatSearchCutoff":       json.Number("16"),
				"dynamicEfMin":           json.Number("17"),
				"dynamicEfMax":           json.Number("18"),
				"dynamicEfFactor":        json.Number("19"),
				"skip":                   true,
				"distance":               "manhattan",
			},
			expected: UserConfig{
				CleanupIntervalSeconds: 11,
				MaxConnections:         12,
				EFConstruction:         13,
				VectorCacheMaxObjects:  14,
				EF:                     15,
				FlatSearchCutoff:       16,
				DynamicEFMin:           17,
				DynamicEFMax:           18,
				DynamicEFFactor:        19,
				Skip:                   true,
				Distance:               "manhattan",
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},

		{
			name: "with all optional fields",
			input: map[string]interface{}{
				"cleanupIntervalSeconds": json.Number("11"),
				"maxConnections":         json.Number("12"),
				"efConstruction":         json.Number("13"),
				"vectorCacheMaxObjects":  json.Number("14"),
				"ef":                     json.Number("15"),
				"flatSearchCutoff":       json.Number("16"),
				"dynamicEfMin":           json.Number("17"),
				"dynamicEfMax":           json.Number("18"),
				"dynamicEfFactor":        json.Number("19"),
				"skip":                   true,
				"distance":               "hamming",
				"filterStrategy":         "sweeping",
			},
			expected: UserConfig{
				CleanupIntervalSeconds: 11,
				MaxConnections:         12,
				EFConstruction:         13,
				VectorCacheMaxObjects:  14,
				EF:                     15,
				FlatSearchCutoff:       16,
				DynamicEFMin:           17,
				DynamicEFMax:           18,
				DynamicEFFactor:        19,
				Skip:                   true,
				Distance:               "hamming",
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: FilterStrategySweeping,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},

		{
			// opposed to from the API
			name: "with raw data as floats",
			input: map[string]interface{}{
				"cleanupIntervalSeconds": float64(11),
				"maxConnections":         float64(12),
				"efConstruction":         float64(13),
				"vectorCacheMaxObjects":  float64(14),
				"ef":                     float64(15),
				"flatSearchCutoff":       float64(16),
				"dynamicEfMin":           float64(17),
				"dynamicEfMax":           float64(18),
				"dynamicEfFactor":        float64(19),
			},
			expected: UserConfig{
				CleanupIntervalSeconds: 11,
				MaxConnections:         12,
				EFConstruction:         13,
				VectorCacheMaxObjects:  14,
				EF:                     15,
				FlatSearchCutoff:       16,
				DynamicEFMin:           17,
				DynamicEFMax:           18,
				DynamicEFFactor:        19,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},

		{
			name: "with pq tile normal encoder",
			input: map[string]interface{}{
				"cleanupIntervalSeconds": float64(11),
				"maxConnections":         float64(12),
				"efConstruction":         float64(13),
				"vectorCacheMaxObjects":  float64(14),
				"ef":                     float64(15),
				"flatSearchCutoff":       float64(16),
				"dynamicEfMin":           float64(17),
				"dynamicEfMax":           float64(18),
				"dynamicEfFactor":        float64(19),
				"pq": map[string]interface{}{
					"enabled":        true,
					"bitCompression": false,
					"segments":       float64(64),
					"centroids":      float64(DefaultPQCentroids),
					"trainingLimit":  float64(DefaultPQTrainingLimit),
					"encoder": map[string]interface{}{
						"type":         "tile",
						"distribution": "normal",
					},
				},
			},
			expected: UserConfig{
				CleanupIntervalSeconds: 11,
				MaxConnections:         12,
				EFConstruction:         13,
				VectorCacheMaxObjects:  14,
				EF:                     15,
				FlatSearchCutoff:       16,
				DynamicEFMin:           17,
				DynamicEFMax:           18,
				DynamicEFFactor:        19,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:       true,
					Segments:      64,
					Centroids:     DefaultPQCentroids,
					TrainingLimit: DefaultPQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         "tile",
						Distribution: "normal",
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},

		{
			name: "with pq kmeans normal encoder",
			input: map[string]interface{}{
				"cleanupIntervalSeconds": float64(11),
				"maxConnections":         float64(12),
				"efConstruction":         float64(13),
				"vectorCacheMaxObjects":  float64(14),
				"ef":                     float64(15),
				"flatSearchCutoff":       float64(16),
				"dynamicEfMin":           float64(17),
				"dynamicEfMax":           float64(18),
				"dynamicEfFactor":        float64(19),
				"pq": map[string]interface{}{
					"enabled":        true,
					"bitCompression": false,
					"segments":       float64(64),
					"centroids":      float64(DefaultPQCentroids),
					"trainingLimit":  float64(DefaultPQTrainingLimit),
					"encoder": map[string]interface{}{
						"type": PQEncoderTypeKMeans,
					},
				},
			},
			expected: UserConfig{
				CleanupIntervalSeconds: 11,
				MaxConnections:         12,
				EFConstruction:         13,
				VectorCacheMaxObjects:  14,
				EF:                     15,
				FlatSearchCutoff:       16,
				DynamicEFMin:           17,
				DynamicEFMax:           18,
				DynamicEFFactor:        19,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:       true,
					Segments:      64,
					Centroids:     DefaultPQCentroids,
					TrainingLimit: DefaultPQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},

		{
			name: "with invalid encoder",
			input: map[string]interface{}{
				"pq": map[string]interface{}{
					"enabled": true,
					"encoder": map[string]interface{}{
						"type": "bernoulli",
					},
				},
			},
			expectErr:    true,
			expectErrMsg: "invalid encoder type bernoulli",
		},

		{
			name: "with invalid distribution",
			input: map[string]interface{}{
				"pq": map[string]interface{}{
					"enabled": true,
					"encoder": map[string]interface{}{
						"distribution": "lognormal",
					},
				},
			},
			expectErr:    true,
			expectErrMsg: "invalid encoder distribution lognormal",
		},

		{
			name: "with string instead of bool for pq bitCompression",
			input: map[string]interface{}{
				"pq": map[string]interface{}{
					"enabled":        true,
					"bitCompression": "true",
				},
			},
			expectErr:    true,
			expectErrMsg: `invalid type for "bitCompression": expected bool, got string`,
		},

		{
			name: "with negative pq segments",
			input: map[string]interface{}{
				"pq": map[string]interface{}{
					"enabled":  true,
					"segments": float64(-1),
				},
			},
			expectErr:    true,
			expectErrMsg: "pq segments must be non-negative",
		},

		{
			// opposed to from the API
			name: "with rounded vectorCacheMaxObjects that would otherwise overflow",
			input: map[string]interface{}{
				"cleanupIntervalSeconds": json.Number("11"),
				"maxConnections":         json.Number("12"),
				"efConstruction":         json.Number("13"),
				"vectorCacheMaxObjects":  json.Number("9223372036854776000"),
				"ef":                     json.Number("15"),
				"flatSearchCutoff":       json.Number("16"),
				"dynamicEfMin":           json.Number("17"),
				"dynamicEfMax":           json.Number("18"),
				"dynamicEfFactor":        json.Number("19"),
			},
			expected: UserConfig{
				CleanupIntervalSeconds: 11,
				MaxConnections:         12,
				EFConstruction:         13,
				VectorCacheMaxObjects:  math.MaxInt64,
				EF:                     15,
				FlatSearchCutoff:       16,
				DynamicEFMin:           17,
				DynamicEFMax:           18,
				DynamicEFFactor:        19,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},
		{
			name: "invalid max connections (json)",
			input: map[string]interface{}{
				"maxConnections": json.Number("0"),
			},
			expectErr: true,
			expectErrMsg: "maxConnections must be a positive integer " +
				"with a minimum of 4",
		},
		{
			name: "invalid max connections (float)",
			input: map[string]interface{}{
				"maxConnections": float64(3),
			},
			expectErr: true,
			expectErrMsg: "maxConnections must be a positive integer " +
				"with a minimum of 4",
		},
		{
			name: "invalid efConstruction (json)",
			input: map[string]interface{}{
				"efConstruction": json.Number("0"),
			},
			expectErr: true,
			expectErrMsg: "efConstruction must be a positive integer " +
				"with a minimum of 4",
		},
		{
			name: "invalid efConstruction (float)",
			input: map[string]interface{}{
				"efConstruction": float64(3),
			},
			expectErr: true,
			expectErrMsg: "efConstruction must be a positive integer " +
				"with a minimum of 4",
		},
		{
			name: "with bq",
			input: map[string]interface{}{
				"cleanupIntervalSeconds": float64(11),
				"maxConnections":         float64(12),
				"efConstruction":         float64(13),
				"vectorCacheMaxObjects":  float64(14),
				"ef":                     float64(15),
				"flatSearchCutoff":       float64(16),
				"dynamicEfMin":           float64(17),
				"dynamicEfMax":           float64(18),
				"dynamicEfFactor":        float64(19),
				"bq": map[string]interface{}{
					"enabled": true,
				},
			},
			expected: UserConfig{
				CleanupIntervalSeconds: 11,
				MaxConnections:         12,
				EFConstruction:         13,
				VectorCacheMaxObjects:  14,
				EF:                     15,
				FlatSearchCutoff:       16,
				DynamicEFMin:           17,
				DynamicEFMax:           18,
				DynamicEFFactor:        19,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:       false,
					Segments:      0,
					Centroids:     DefaultPQCentroids,
					TrainingLimit: DefaultPQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					Enabled:       true,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},
		{
			name: "with sq",
			input: map[string]interface{}{
				"cleanupIntervalSeconds": float64(11),
				"maxConnections":         float64(12),
				"efConstruction":         float64(13),
				"vectorCacheMaxObjects":  float64(14),
				"ef":                     float64(15),
				"flatSearchCutoff":       float64(16),
				"dynamicEfMin":           float64(17),
				"dynamicEfMax":           float64(18),
				"dynamicEfFactor":        float64(19),
				"sq": map[string]interface{}{
					"enabled": true,
				},
			},
			expected: UserConfig{
				CleanupIntervalSeconds: 11,
				MaxConnections:         12,
				EFConstruction:         13,
				VectorCacheMaxObjects:  14,
				EF:                     15,
				FlatSearchCutoff:       16,
				DynamicEFMin:           17,
				DynamicEFMax:           18,
				DynamicEFFactor:        19,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:       false,
					Segments:      0,
					Centroids:     DefaultPQCentroids,
					TrainingLimit: DefaultPQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       true,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},
		{
			name: "with invalid compression",
			input: map[string]interface{}{
				"pq": map[string]interface{}{
					"enabled": true,
					"encoder": map[string]interface{}{
						"type": "kmeans",
					},
				},
				"bq": map[string]interface{}{
					"enabled": true,
				},
			},
			expectErr:    true,
			expectErrMsg: "invalid hnsw config: more than a single compression methods enabled",
		},
		{
			name: "with invalid filter strategy",
			input: map[string]interface{}{
				"filterStrategy": "chestnut",
			},
			expectErr:    true,
			expectErrMsg: "invalid hnsw config: filterStrategy must be either 'sweeping' or 'acorn'",
		},
		{
			name: "acorn enabled, all defaults",
			input: map[string]interface{}{
				"filterStrategy": "acorn",
			},
			expected: UserConfig{
				CleanupIntervalSeconds: DefaultCleanupIntervalSeconds,
				MaxConnections:         DefaultMaxConnections,
				EFConstruction:         DefaultEFConstruction,
				VectorCacheMaxObjects:  common.DefaultVectorCacheMaxObjects,
				EF:                     DefaultEF,
				Skip:                   DefaultSkip,
				FlatSearchCutoff:       DefaultFlatSearchCutoff,
				DynamicEFMin:           DefaultDynamicEFMin,
				DynamicEFMax:           DefaultDynamicEFMax,
				DynamicEFFactor:        DefaultDynamicEFFactor,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: FilterStrategyAcorn,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},
		{
			name: "pathseer enabled, all defaults",
			input: map[string]interface{}{
				"filterStrategy": "pathseer",
			},
			expected: UserConfig{
				CleanupIntervalSeconds: DefaultCleanupIntervalSeconds,
				MaxConnections:         DefaultMaxConnections,
				EFConstruction:         DefaultEFConstruction,
				VectorCacheMaxObjects:  common.DefaultVectorCacheMaxObjects,
				EF:                     DefaultEF,
				Skip:                   DefaultSkip,
				FlatSearchCutoff:       DefaultFlatSearchCutoff,
				DynamicEFMin:           DefaultDynamicEFMin,
				DynamicEFMax:           DefaultDynamicEFMax,
				DynamicEFFactor:        DefaultDynamicEFFactor,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: FilterStrategyPathseer,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},
		{
			name: "max connections at maximum allowed value (2047)",
			input: map[string]interface{}{
				"maxConnections": json.Number("2047"),
			},
			expected: UserConfig{
				CleanupIntervalSeconds: DefaultCleanupIntervalSeconds,
				MaxConnections:         2047,
				EFConstruction:         DefaultEFConstruction,
				VectorCacheMaxObjects:  common.DefaultVectorCacheMaxObjects,
				EF:                     DefaultEF,
				Skip:                   DefaultSkip,
				FlatSearchCutoff:       DefaultFlatSearchCutoff,
				DynamicEFMin:           DefaultDynamicEFMin,
				DynamicEFMax:           DefaultDynamicEFMax,
				DynamicEFFactor:        DefaultDynamicEFFactor,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       DefaultRQEnabled,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},
		{
			name: "max connections exceeds maximum allowed value (2048)",
			input: map[string]interface{}{
				"maxConnections": json.Number("2048"),
			},
			expectErr:    true,
			expectErrMsg: "maxConnections must be less than 2048",
		},
		{
			name: "with rq defaults",
			input: map[string]interface{}{
				"rq": map[string]interface{}{
					"enabled": true,
				},
			},
			expected: UserConfig{
				CleanupIntervalSeconds: DefaultCleanupIntervalSeconds,
				MaxConnections:         DefaultMaxConnections,
				EFConstruction:         DefaultEFConstruction,
				VectorCacheMaxObjects:  common.DefaultVectorCacheMaxObjects,
				EF:                     DefaultEF,
				Skip:                   DefaultSkip,
				FlatSearchCutoff:       DefaultFlatSearchCutoff,
				DynamicEFMin:           DefaultDynamicEFMin,
				DynamicEFMax:           DefaultDynamicEFMax,
				DynamicEFFactor:        DefaultDynamicEFFactor,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       true,
					Bits:          DefaultRQBits,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},
		{
			name: "with rq 8 and rescore limit 0",
			input: map[string]interface{}{
				"rq": map[string]interface{}{
					"enabled":      true,
					"bits":         float64(8),
					"rescoreLimit": float64(0),
				},
			},
			expected: UserConfig{
				CleanupIntervalSeconds: DefaultCleanupIntervalSeconds,
				MaxConnections:         DefaultMaxConnections,
				EFConstruction:         DefaultEFConstruction,
				VectorCacheMaxObjects:  common.DefaultVectorCacheMaxObjects,
				EF:                     DefaultEF,
				Skip:                   DefaultSkip,
				FlatSearchCutoff:       DefaultFlatSearchCutoff,
				DynamicEFMin:           DefaultDynamicEFMin,
				DynamicEFMax:           DefaultDynamicEFMax,
				DynamicEFFactor:        DefaultDynamicEFFactor,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       true,
					Bits:          DefaultRQBits,
					RescoreLimit:  0,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},
		{
			name: "with rq 1",
			input: map[string]interface{}{
				"rq": map[string]interface{}{
					"enabled": true,
					"bits":    float64(1),
				},
			},
			expected: UserConfig{
				CleanupIntervalSeconds: DefaultCleanupIntervalSeconds,
				MaxConnections:         DefaultMaxConnections,
				EFConstruction:         DefaultEFConstruction,
				VectorCacheMaxObjects:  common.DefaultVectorCacheMaxObjects,
				EF:                     DefaultEF,
				Skip:                   DefaultSkip,
				FlatSearchCutoff:       DefaultFlatSearchCutoff,
				DynamicEFMin:           DefaultDynamicEFMin,
				DynamicEFMax:           DefaultDynamicEFMax,
				DynamicEFFactor:        DefaultDynamicEFFactor,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       true,
					Bits:          1,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},
		{
			name: "with rq 1 and rescore limit 100",
			input: map[string]interface{}{
				"rq": map[string]interface{}{
					"enabled":      true,
					"bits":         float64(1),
					"rescoreLimit": float64(100),
				},
			},
			expected: UserConfig{
				CleanupIntervalSeconds: DefaultCleanupIntervalSeconds,
				MaxConnections:         DefaultMaxConnections,
				EFConstruction:         DefaultEFConstruction,
				VectorCacheMaxObjects:  common.DefaultVectorCacheMaxObjects,
				EF:                     DefaultEF,
				Skip:                   DefaultSkip,
				FlatSearchCutoff:       DefaultFlatSearchCutoff,
				DynamicEFMin:           DefaultDynamicEFMin,
				DynamicEFMax:           DefaultDynamicEFMax,
				DynamicEFFactor:        DefaultDynamicEFFactor,
				Distance:               common.DefaultDistanceMetric,
				PQ: PQConfig{
					Enabled:        DefaultPQEnabled,
					BitCompression: DefaultPQBitCompression,
					Segments:       DefaultPQSegments,
					Centroids:      DefaultPQCentroids,
					TrainingLimit:  DefaultPQTrainingLimit,
					RescoreLimit:   RescoreLimitAuto,
					RescoreFactor:  RescoreFactorAuto,
					Encoder: PQEncoder{
						Type:         DefaultPQEncoderType,
						Distribution: DefaultPQEncoderDistribution,
					},
				},
				BQ: BQConfig{
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				SQ: SQConfig{
					Enabled:       DefaultSQEnabled,
					TrainingLimit: DefaultSQTrainingLimit,
					RescoreLimit:  RescoreLimitAuto,
					RescoreFactor: RescoreFactorAuto,
				},
				RQ: RQConfig{
					Enabled:       true,
					Bits:          1,
					RescoreLimit:  100,
					RescoreFactor: RescoreFactorAuto,
					TrainingLimit: DefaultRQTrainingLimit,
				},
				FilterStrategy: DefaultFilterStrategy,
				Multivector: MultivectorConfig{
					Enabled:     DefaultMultivectorEnabled,
					Aggregation: DefaultMultivectorAggregation,
					MuveraConfig: MuveraConfig{
						Enabled:      DefaultMultivectorMuveraEnabled,
						KSim:         DefaultMultivectorKSim,
						DProjections: DefaultMultivectorDProjections,
						Repetitions:  DefaultMultivectorRepetitions,
					},
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg, err := ParseAndValidateConfig(test.input, false)
			if test.expectErr {
				require.NotNil(t, err)
				assert.Contains(t, err.Error(), test.expectErrMsg)
				return
			} else {
				assert.Nil(t, err)
				assert.Equal(t, test.expected, cfg)
			}
		})
	}
}

func Test_ParseDefaultQuantization(t *testing.T) {
	tests := []struct {
		name        string
		compression string
		expectErr   bool
		expectPQ    bool
		expectSQ    bool
		expectBQ    bool
		expectRQ    bool
	}{
		{name: "empty string is no-op", compression: "", expectErr: false},
		{name: "none is no-op", compression: "none", expectErr: false},
		{name: "pq enables PQ", compression: "pq", expectPQ: true},
		{name: "sq enables SQ", compression: "sq", expectSQ: true},
		{name: "bq enables BQ", compression: "bq", expectBQ: true},
		{name: "rq-1 enables RQ", compression: "rq-1", expectRQ: true},
		{name: "rq-8 enables RQ", compression: "rq-8", expectRQ: true},
		{name: "invalid compression", compression: "invalid", expectErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uc := NewDefaultUserConfig()
			result, err := ParseDefaultQuantization(uc, tt.compression)
			if tt.expectErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			cfg := result.(UserConfig)
			assert.Equal(t, tt.expectPQ, cfg.PQ.Enabled, "PQ.Enabled")
			assert.Equal(t, tt.expectSQ, cfg.SQ.Enabled, "SQ.Enabled")
			assert.Equal(t, tt.expectBQ, cfg.BQ.Enabled, "BQ.Enabled")
			assert.Equal(t, tt.expectRQ, cfg.RQ.Enabled, "RQ.Enabled")
			// a default quantizer keeps the automatic rescore limit, which
			// resolves to its own default rather than to disabled
			assert.Equal(t, RescoreLimitAuto, cfg.PQ.RescoreLimit, "PQ.RescoreLimit")
			assert.Equal(t, RescoreLimitAuto, cfg.BQ.RescoreLimit, "BQ.RescoreLimit")
			assert.Equal(t, RescoreLimitAuto, cfg.SQ.RescoreLimit, "SQ.RescoreLimit")
			assert.Equal(t, RescoreLimitAuto, cfg.RQ.RescoreLimit, "RQ.RescoreLimit")
			if tt.compression == "rq-1" {
				assert.Equal(t, DefaultBRQRescoreLimit, cfg.RQ.EffectiveRescoreLimit(), "RQ effective")
			} else {
				assert.Equal(t, DefaultRQRescoreLimit, cfg.RQ.EffectiveRescoreLimit(), "RQ effective")
			}
		})
	}
}

// Test_QuantizerRescoreLimit pins the rescoreLimit contract shared by every
// hnsw quantizer: an absent key and -1 are automatic and resolve to the
// quantizer's default, 0 disables rescoring, a positive value is kept verbatim
// and anything below -1 is rejected.
func Test_QuantizerRescoreLimit(t *testing.T) {
	type test struct {
		name      string
		quantizer string
		extra     map[string]interface{}
		input     interface{}
		stored    int
		effective int
		expectErr string
	}

	limitsOf := func(cfg UserConfig, quantizer string) (int, int) {
		switch quantizer {
		case "pq":
			return cfg.PQ.RescoreLimit, cfg.PQ.EffectiveRescoreLimit()
		case "bq":
			return cfg.BQ.RescoreLimit, cfg.BQ.EffectiveRescoreLimit()
		case "sq":
			return cfg.SQ.RescoreLimit, cfg.SQ.EffectiveRescoreLimit()
		case "rq":
			return cfg.RQ.RescoreLimit, cfg.RQ.EffectiveRescoreLimit()
		}
		t.Fatalf("unknown quantizer %q", quantizer)
		return 0, 0
	}

	var tests []test
	for _, q := range []struct {
		name  string
		extra map[string]interface{}
		auto  int
	}{
		{name: "pq", auto: DefaultPQRescoreLimit},
		{name: "bq", auto: DefaultBQRescoreLimit},
		{name: "sq", auto: DefaultSQRescoreLimit},
		{name: "rq", auto: DefaultRQRescoreLimit},
		{name: "rq", extra: map[string]interface{}{"bits": float64(4)}, auto: DefaultRQRescoreLimit},
		{name: "rq", extra: map[string]interface{}{"bits": float64(1)}, auto: DefaultBRQRescoreLimit},
	} {
		label := q.name
		if bits, ok := q.extra["bits"]; ok {
			label = fmt.Sprintf("%s %v bit", q.name, bits)
		}
		tests = append(tests,
			test{name: label + " absent is automatic", quantizer: q.name, extra: q.extra, stored: RescoreLimitAuto, effective: q.auto},
			test{name: label + " -1 is automatic", quantizer: q.name, extra: q.extra, input: float64(-1), stored: RescoreLimitAuto, effective: q.auto},
			test{name: label + " 0 disables", quantizer: q.name, extra: q.extra, input: float64(0), stored: 0, effective: 0},
			test{name: label + " explicit is kept", quantizer: q.name, extra: q.extra, input: float64(100), stored: 100, effective: 100},
			test{name: label + " below -1 is rejected", quantizer: q.name, extra: q.extra, input: float64(-2), expectErr: q.name + " rescoreLimit must be -1 (automatic), 0 (disabled) or positive, got -2"},
		)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			quantizerMap := map[string]interface{}{"enabled": true}
			for k, v := range test.extra {
				quantizerMap[k] = v
			}
			if test.input != nil {
				quantizerMap["rescoreLimit"] = test.input
			}
			cfg, err := ParseAndValidateConfig(map[string]interface{}{test.quantizer: quantizerMap}, false)
			if test.expectErr != "" {
				require.ErrorContains(t, err, test.expectErr)
				return
			}
			require.NoError(t, err)
			stored, effective := limitsOf(cfg.(UserConfig), test.quantizer)
			assert.Equal(t, test.stored, stored, "stored")
			assert.Equal(t, test.effective, effective, "effective")
		})
	}
}

func Test_QuantizerRescoreFactor(t *testing.T) {
	type test struct {
		name      string
		quantizer string
		extra     map[string]interface{}
		input     interface{}
		stored    float64
		effective float64
		expectErr string
	}

	factorsOf := func(cfg UserConfig, quantizer string) (float64, float64) {
		switch quantizer {
		case "pq":
			return cfg.PQ.RescoreFactor, cfg.PQ.RescorePolicy().Factor
		case "bq":
			return cfg.BQ.RescoreFactor, cfg.BQ.RescorePolicy().Factor
		case "sq":
			return cfg.SQ.RescoreFactor, cfg.SQ.RescorePolicy().Factor
		case "rq":
			return cfg.RQ.RescoreFactor, cfg.RQ.RescorePolicy().Factor
		}
		t.Fatalf("unknown quantizer %q", quantizer)
		return 0, 0
	}

	var tests []test
	for _, q := range []struct {
		name  string
		extra map[string]interface{}
		auto  float64
	}{
		{name: "pq", auto: DefaultPQRescoreFactor},
		{name: "bq", auto: DefaultBQRescoreFactor},
		{name: "sq", auto: DefaultSQRescoreFactor},
		{name: "rq", auto: DefaultRQRescoreFactor},
		{name: "rq", extra: map[string]interface{}{"bits": float64(4)}, auto: DefaultRQRescoreFactor},
		{name: "rq", extra: map[string]interface{}{"bits": float64(1)}, auto: DefaultBRQRescoreFactor},
	} {
		label := q.name
		if bits, ok := q.extra["bits"]; ok {
			label = fmt.Sprintf("%s %v bit", q.name, bits)
		}
		mustBe := q.name + " rescoreFactor must be -1 (automatic) or a number of at least 1"
		tests = append(tests,
			test{name: label + " absent is automatic", quantizer: q.name, extra: q.extra, stored: RescoreFactorAuto, effective: q.auto},
			test{name: label + " -1 is automatic", quantizer: q.name, extra: q.extra, input: float64(-1), stored: RescoreFactorAuto, effective: q.auto},
			test{name: label + " 1 is kept", quantizer: q.name, extra: q.extra, input: float64(1), stored: 1, effective: 1},
			test{name: label + " fraction is kept", quantizer: q.name, extra: q.extra, input: 1.5, stored: 1.5, effective: 1.5},
			test{name: label + " json number is kept", quantizer: q.name, extra: q.extra, input: json.Number("3"), stored: 3, effective: 3},
			test{name: label + " 0 is automatic", quantizer: q.name, extra: q.extra, input: float64(0), stored: 0, effective: q.auto},
			test{name: label + " below 1 is rejected", quantizer: q.name, extra: q.extra, input: 0.5, expectErr: mustBe + ", got 0.5"},
			test{name: label + " below -1 is rejected", quantizer: q.name, extra: q.extra, input: float64(-2), expectErr: mustBe + ", got -2"},
			test{name: label + " overflow is rejected", quantizer: q.name, extra: q.extra, input: json.Number("1e400"), expectErr: q.name + " rescoreFactor:"},
			test{name: label + " string is rejected", quantizer: q.name, extra: q.extra, input: "2", expectErr: q.name + " rescoreFactor must be a number, got string"},
		)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			quantizerMap := map[string]interface{}{"enabled": true}
			for k, v := range test.extra {
				quantizerMap[k] = v
			}
			if test.input != nil {
				quantizerMap["rescoreFactor"] = test.input
			}
			cfg, err := ParseAndValidateConfig(map[string]interface{}{test.quantizer: quantizerMap}, false)
			if test.expectErr != "" {
				require.ErrorContains(t, err, test.expectErr)
				return
			}
			require.NoError(t, err)
			stored, effective := factorsOf(cfg.(UserConfig), test.quantizer)
			assert.Equal(t, test.stored, stored, "stored")
			assert.Equal(t, test.effective, effective, "effective")
		})
	}
}

// Test_RescoreFactorRoundTrip stores a config the way the schema does and
// reads it back: the factor must survive, automatic included.
func Test_RescoreFactorRoundTrip(t *testing.T) {
	for _, factor := range []float64{RescoreFactorAuto, 0, 1, 2.5} {
		t.Run(fmt.Sprintf("factor %v", factor), func(t *testing.T) {
			uc := NewDefaultUserConfig()
			uc.SQ.Enabled = true
			uc.SQ.RescoreFactor = factor
			uc.RQ.RescoreFactor = factor
			uc.PQ.RescoreFactor = factor
			uc.BQ.RescoreFactor = factor

			raw, err := json.Marshal(uc)
			require.NoError(t, err)
			var asMap map[string]interface{}
			require.NoError(t, json.Unmarshal(raw, &asMap))

			parsed, err := ParseAndValidateConfig(asMap, false)
			require.NoError(t, err)
			got := parsed.(UserConfig)
			assert.Equal(t, factor, got.SQ.RescoreFactor)
			assert.Equal(t, factor, got.RQ.RescoreFactor)
			assert.Equal(t, factor, got.PQ.RescoreFactor)
			assert.Equal(t, factor, got.BQ.RescoreFactor)
		})
	}
}

func Test_RescorePolicyCandidates(t *testing.T) {
	tests := []struct {
		name     string
		policy   RescorePolicy
		k        int
		expected int
	}{
		{name: "limit is the minimum", policy: RescorePolicy{Limit: 20, Factor: 2}, k: 10, expected: 20},
		{name: "factor scales past the limit", policy: RescorePolicy{Limit: 20, Factor: 2}, k: 100, expected: 200},
		{name: "fraction rounds up", policy: RescorePolicy{Limit: 1, Factor: 1.5}, k: 15, expected: 23},
		{name: "never below k", policy: RescorePolicy{Limit: 1, Factor: 1}, k: 30, expected: 30},
		{name: "huge factor does not overflow", policy: RescorePolicy{Limit: 1, Factor: 1e300}, k: 10, expected: math.MaxInt32},
		{name: "keep all", policy: RescorePolicy{Limit: math.MaxInt, Factor: 1}, k: 10, expected: math.MaxInt},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.expected, test.policy.Candidates(test.k))
		})
	}
}

// Test_RescoreLimitLegacyConfig feeds the exact JSON older versions stored
// for each quantizer. PQ and BQ never had a rescoreLimit, so an upgraded
// index must land on automatic and not on the disabled zero value, while SQ
// and RQ keep the number that was frozen into their schema at creation.
func Test_RescoreLimitLegacyConfig(t *testing.T) {
	type test struct {
		name      string
		legacy    string
		stored    func(cfg UserConfig) int
		effective func(cfg UserConfig) int
		expect    int
		expectEff int
	}

	tests := []test{
		{
			name:      "pq stored without rescoreLimit",
			legacy:    `{"pq":{"enabled":true,"bitCompression":false,"segments":0,"centroids":256,"trainingLimit":100000,"encoder":{"type":"kmeans","distribution":"log-normal"}}}`,
			stored:    func(cfg UserConfig) int { return cfg.PQ.RescoreLimit },
			effective: func(cfg UserConfig) int { return cfg.PQ.EffectiveRescoreLimit() },
			expect:    RescoreLimitAuto,
			expectEff: DefaultPQRescoreLimit,
		},
		{
			name:      "bq stored without rescoreLimit",
			legacy:    `{"bq":{"enabled":true}}`,
			stored:    func(cfg UserConfig) int { return cfg.BQ.RescoreLimit },
			effective: func(cfg UserConfig) int { return cfg.BQ.EffectiveRescoreLimit() },
			expect:    RescoreLimitAuto,
			expectEff: DefaultBQRescoreLimit,
		},
		{
			name:      "sq stored with its old default",
			legacy:    `{"sq":{"enabled":true,"trainingLimit":100000,"rescoreLimit":20}}`,
			stored:    func(cfg UserConfig) int { return cfg.SQ.RescoreLimit },
			effective: func(cfg UserConfig) int { return cfg.SQ.EffectiveRescoreLimit() },
			expect:    20,
			expectEff: 20,
		},
		{
			name:      "rq 1 bit stored with its old default",
			legacy:    `{"rq":{"enabled":true,"bits":1,"rescoreLimit":512,"centering":false,"trainingLimit":10000}}`,
			stored:    func(cfg UserConfig) int { return cfg.RQ.RescoreLimit },
			effective: func(cfg UserConfig) int { return cfg.RQ.EffectiveRescoreLimit() },
			expect:    512,
			expectEff: 512,
		},
		{
			name:      "rq 8 bit stored with rescoring disabled",
			legacy:    `{"rq":{"enabled":true,"bits":8,"rescoreLimit":0,"centering":false,"trainingLimit":10000}}`,
			stored:    func(cfg UserConfig) int { return cfg.RQ.RescoreLimit },
			effective: func(cfg UserConfig) int { return cfg.RQ.EffectiveRescoreLimit() },
			expect:    0,
			expectEff: 0,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var asMap map[string]interface{}
			require.NoError(t, json.Unmarshal([]byte(test.legacy), &asMap))
			cfg, err := ParseAndValidateConfig(asMap, false)
			require.NoError(t, err)
			assert.Equal(t, test.expect, test.stored(cfg.(UserConfig)), "stored")
			assert.Equal(t, test.expectEff, test.effective(cfg.(UserConfig)), "effective")
		})
	}
}

func Test_UserConfigFilterStrategy(t *testing.T) {
	t.Run("default filter strategy is sweeping", func(t *testing.T) {
		cfg := UserConfig{}
		cfg.SetDefaults()
		assert.Equal(t, FilterStrategyAcorn, cfg.FilterStrategy)
	})

	t.Run("can override default strategy", func(t *testing.T) {
		os.Setenv("HNSW_DEFAULT_FILTER_STRATEGY", FilterStrategySweeping)
		cfg := UserConfig{}
		cfg.SetDefaults()
		assert.Equal(t, FilterStrategySweeping, cfg.FilterStrategy)
		assert.Nil(t, os.Unsetenv("HNSW_DEFAULT_FILTER_STRATEGY"))
	})
}

// The ksim bound is an upper bound only, a degenerate value must stay parseable so that restore
// and log replay, which run the same validation, cannot fail on an already persisted class.
// New classes are held to MuveraConfig.Validate by the schema handler.
func TestUserConfigMuveraKSimBound(t *testing.T) {
	tests := []struct {
		name         string
		ksim         int
		expectErrMsg string
	}{
		{name: "default", ksim: DefaultMultivectorKSim},
		{name: "at the upper bound", ksim: 10},
		{name: "above the upper bound", ksim: 11, expectErrMsg: "ksim must be at most 10"},
		{name: "negative is not rejected", ksim: -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parsed, err := ParseAndValidateConfig(map[string]interface{}{
				"multivector": map[string]interface{}{
					"enabled": true,
					"muvera": map[string]interface{}{
						"enabled": true,
						"ksim":    json.Number(strconv.Itoa(tt.ksim)),
					},
				},
			}, true)
			if tt.expectErrMsg != "" {
				require.ErrorContains(t, err, tt.expectErrMsg)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.ksim, parsed.(UserConfig).Multivector.MuveraConfig.KSim)
		})
	}
}

func TestParseAndValidateConfig_MultiVectorModuleWithoutBlock(t *testing.T) {
	tests := []struct {
		name          string
		input         interface{}
		isMultiVector bool
		want          bool
	}{
		{name: "module, nil config", input: nil, isMultiVector: true, want: true},
		{name: "module, empty config", input: map[string]interface{}{}, isMultiVector: true, want: true},
		{name: "module, unrelated keys only", input: map[string]interface{}{"ef": float64(64)}, isMultiVector: true, want: true},
		{name: "module, explicit false is overridden", input: map[string]interface{}{"multivector": map[string]interface{}{"enabled": false}}, isMultiVector: true, want: true},
		{name: "no module, nil config", input: nil, isMultiVector: false, want: false},
		{name: "no module, empty config", input: map[string]interface{}{}, isMultiVector: false, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := ParseAndValidateConfig(tt.input, tt.isMultiVector)
			require.NoError(t, err)
			require.Equal(t, tt.want, cfg.IsMultiVector())
		})
	}
}
