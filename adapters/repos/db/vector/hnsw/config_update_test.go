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

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

func TestUserConfigUpdates(t *testing.T) {
	t.Run("various immutable and mutable fields", func(t *testing.T) {
		type test struct {
			name          string
			initial       schemaConfig.VectorIndexConfig
			update        schemaConfig.VectorIndexConfig
			expectedError error
		}

		tests := []test{
			{
				name:    "attempting to change ef construction",
				initial: ent.UserConfig{EFConstruction: 64},
				update:  ent.UserConfig{EFConstruction: 128},
				expectedError: errors.Errorf(
					"efConstruction is immutable: " +
						"attempted change from \"64\" to \"128\""),
			},
			{
				name:    "attempting to change max connections",
				initial: ent.UserConfig{MaxConnections: 10},
				update:  ent.UserConfig{MaxConnections: 15},
				expectedError: errors.Errorf(
					"maxConnections is immutable: " +
						"attempted change from \"10\" to \"15\""),
			},
			{
				name:    "attempting to change cleanup interval seconds",
				initial: ent.UserConfig{CleanupIntervalSeconds: 60},
				update:  ent.UserConfig{CleanupIntervalSeconds: 90},
				expectedError: errors.Errorf(
					"cleanupIntervalSeconds is immutable: " +
						"attempted change from \"60\" to \"90\""),
			},
			{
				name:    "attempting to change distance",
				initial: ent.UserConfig{Distance: "cosine"},
				update:  ent.UserConfig{Distance: "l2-squared"},
				expectedError: errors.Errorf(
					"distance is immutable: " +
						"attempted change from \"cosine\" to \"l2-squared\""),
			},
			{
				name:          "attempting to change skipDefaultQuantization",
				initial:       ent.UserConfig{SkipDefaultQuantization: true},
				update:        ent.UserConfig{SkipDefaultQuantization: false},
				expectedError: nil,
			},
			{
				name:          "attempting to change trackDefaultQuantization",
				initial:       ent.UserConfig{TrackDefaultQuantization: true},
				update:        ent.UserConfig{TrackDefaultQuantization: false},
				expectedError: nil,
			},
			{
				name: "attempting to change multivector",
				initial: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: false,
				}},
				update: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: true,
				}},
				expectedError: errors.Errorf(
					"multivector enabled is immutable: " +
						"attempted change from \"false\" to \"true\""),
			},
			{
				name: "attempting to change muvera",
				initial: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: true,
				}},
				update: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: true,
					MuveraConfig: ent.MuveraConfig{
						Enabled: true,
					},
				}},
				expectedError: errors.Errorf(
					"muvera enabled is immutable: " +
						"attempted change from \"false\" to \"true\""),
			},
			{
				name: "attempting to change muvera ksim",
				initial: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: true,
					MuveraConfig: ent.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 5,
					},
				}},
				update: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: true,
					MuveraConfig: ent.MuveraConfig{
						Enabled: true, KSim: 5, DProjections: 16, Repetitions: 5,
					},
				}},
				expectedError: errors.Errorf(
					"muvera ksim is immutable: " +
						"attempted change from \"4\" to \"5\""),
			},
			{
				name: "attempting to change muvera dprojections",
				initial: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: true,
					MuveraConfig: ent.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 5,
					},
				}},
				update: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: true,
					MuveraConfig: ent.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 32, Repetitions: 5,
					},
				}},
				expectedError: errors.Errorf(
					"muvera dprojections is immutable: " +
						"attempted change from \"16\" to \"32\""),
			},
			{
				name: "attempting to change muvera repetitions",
				initial: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: true,
					MuveraConfig: ent.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 5,
					},
				}},
				update: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: true,
					MuveraConfig: ent.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 7,
					},
				}},
				expectedError: errors.Errorf(
					"muvera repetitions is immutable: " +
						"attempted change from \"5\" to \"7\""),
			},
			{
				name: "keeping muvera encoding parameters unchanged",
				initial: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: true,
					MuveraConfig: ent.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 5,
					},
				}},
				update: ent.UserConfig{Multivector: ent.MultivectorConfig{
					Enabled: true,
					MuveraConfig: ent.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 5,
					},
				}},
				expectedError: nil,
			},
			{
				name:          "changing ef",
				initial:       ent.UserConfig{EF: 100},
				update:        ent.UserConfig{EF: -1},
				expectedError: nil,
			},
			{
				name: "changing other mutable settings",
				initial: ent.UserConfig{
					VectorCacheMaxObjects: 700,
					FlatSearchCutoff:      800,
				},
				update: ent.UserConfig{
					VectorCacheMaxObjects: 730,
					FlatSearchCutoff:      830,
				},
				expectedError: nil,
			},
			{
				name: "attempting to change dynamic ef settings",
				initial: ent.UserConfig{
					DynamicEFMin:    100,
					DynamicEFMax:    200,
					DynamicEFFactor: 5,
				},
				update: ent.UserConfig{
					DynamicEFMin:    101,
					DynamicEFMax:    201,
					DynamicEFFactor: 6,
				},
				expectedError: nil,
			},
			{
				name: "attempting to change rq bits",
				initial: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled: true,
						Bits:    8,
					},
				},
				update: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled: true,
						Bits:    4,
					},
				},
				expectedError: errors.Errorf(
					"rq bits is immutable: " +
						"attempted change from \"8\" to \"4\""),
			},
			{
				name: "attempting to enable rq centering after the fact",
				initial: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled: true,
						Bits:    4,
					},
				},
				update: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled:   true,
						Bits:      4,
						Centering: true,
					},
				},
				expectedError: errors.Errorf(
					"rq centering is immutable: " +
						"attempted change from \"false\" to \"true\""),
			},
			{
				name: "attempting to disable rq centering after the fact",
				initial: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled:   true,
						Bits:      4,
						Centering: true,
					},
				},
				update: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled: true,
						Bits:    4,
					},
				},
				expectedError: errors.Errorf(
					"rq centering is immutable: " +
						"attempted change from \"true\" to \"false\""),
			},
			{
				name: "unchanged rq centering is accepted",
				initial: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled:   true,
						Bits:      4,
						Centering: true,
					},
				},
				update: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled:      true,
						Bits:         4,
						Centering:    true,
						RescoreLimit: 100,
					},
				},
				expectedError: nil,
			},
			{
				name: "enabling rq with bits set",
				initial: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled: false,
					},
				},
				update: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled: true,
						Bits:    4,
					},
				},
				expectedError: nil,
			},
			{
				name: "rq enabled with unchanged bits",
				initial: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled: true,
						Bits:    4,
					},
				},
				update: ent.UserConfig{
					RQ: ent.RQConfig{
						Enabled: true,
						Bits:    4,
					},
				},
				expectedError: nil,
			},
			{
				name: "setting bq compression on",
				initial: ent.UserConfig{
					BQ: ent.BQConfig{
						Enabled: false,
					},
				},
				update: ent.UserConfig{
					BQ: ent.BQConfig{
						Enabled: true,
					},
				},
				expectedError: nil,
			},
			{
				name:          "changing pq rescore limit is accepted",
				initial:       ent.UserConfig{PQ: ent.PQConfig{Enabled: true, RescoreLimit: ent.DefaultPQRescoreLimit}},
				update:        ent.UserConfig{PQ: ent.PQConfig{Enabled: true, RescoreLimit: 50}},
				expectedError: nil,
			},
			{
				name:          "changing bq rescore limit is accepted",
				initial:       ent.UserConfig{BQ: ent.BQConfig{Enabled: true, RescoreLimit: ent.DefaultBQRescoreLimit}},
				update:        ent.UserConfig{BQ: ent.BQConfig{Enabled: true, RescoreLimit: 0}},
				expectedError: nil,
			},
			{
				name:          "changing sq rescore limit is accepted",
				initial:       ent.UserConfig{SQ: ent.SQConfig{Enabled: true, RescoreLimit: ent.DefaultSQRescoreLimit}},
				update:        ent.UserConfig{SQ: ent.SQConfig{Enabled: true, RescoreLimit: 200}},
				expectedError: nil,
			},
			{
				name:          "changing sq rescore factor is accepted",
				initial:       ent.UserConfig{SQ: ent.SQConfig{Enabled: true, RescoreFactor: ent.RescoreFactorAuto}},
				update:        ent.UserConfig{SQ: ent.SQConfig{Enabled: true, RescoreFactor: 3}},
				expectedError: nil,
			},
			{
				name:          "changing rq rescore factor is accepted",
				initial:       ent.UserConfig{RQ: ent.RQConfig{Enabled: true, Bits: 8, RescoreFactor: 2}},
				update:        ent.UserConfig{RQ: ent.RQConfig{Enabled: true, Bits: 8, RescoreFactor: ent.RescoreFactorAuto}},
				expectedError: nil,
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				err := ValidateUserConfigUpdate(test.initial, test.update)
				if test.expectedError == nil {
					assert.Nil(t, err)
				} else {
					require.NotNil(t, err, "update validation must error")
					assert.Equal(t, test.expectedError.Error(), err.Error())
				}
			})
		}
	})
}
