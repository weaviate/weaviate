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

package hfresh

import (
	"strings"
	"testing"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/schema/config"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

func TestHFreshUserConfigUpdates(t *testing.T) {
	t.Run("various immutable and mutable fields", func(t *testing.T) {
		type test struct {
			name          string
			initial       config.VectorIndexConfig
			update        config.VectorIndexConfig
			expectedError error
		}

		tests := []test{
			{
				name:    "attempting to change distance",
				initial: ent.UserConfig{Distance: "cosine"},
				update:  ent.UserConfig{Distance: "l2-squared"},
				expectedError: errors.Errorf(
					"distance is immutable: " +
						"attempted change from \"cosine\" to \"l2-squared\""),
			},
			{
				name:    "attempting to change replicas",
				initial: ent.UserConfig{Replicas: 4},
				update:  ent.UserConfig{Replicas: 8},
				expectedError: errors.Errorf(
					"replicas is immutable: " +
						"attempted change from \"4\" to \"8\""),
			},
			{
				name: "attempting to change muvera ksim",
				initial: ent.UserConfig{Multivector: hnsw.MultivectorConfig{
					Enabled: true,
					MuveraConfig: hnsw.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 5,
					},
				}},
				update: ent.UserConfig{Multivector: hnsw.MultivectorConfig{
					Enabled: true,
					MuveraConfig: hnsw.MuveraConfig{
						Enabled: true, KSim: 5, DProjections: 16, Repetitions: 5,
					},
				}},
				expectedError: errors.Errorf(
					"multivector.muvera.ksim is immutable: " +
						"attempted change from \"4\" to \"5\""),
			},
			{
				name: "attempting to change muvera dprojections",
				initial: ent.UserConfig{Multivector: hnsw.MultivectorConfig{
					Enabled: true,
					MuveraConfig: hnsw.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 5,
					},
				}},
				update: ent.UserConfig{Multivector: hnsw.MultivectorConfig{
					Enabled: true,
					MuveraConfig: hnsw.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 32, Repetitions: 5,
					},
				}},
				expectedError: errors.Errorf(
					"multivector.muvera.dprojections is immutable: " +
						"attempted change from \"16\" to \"32\""),
			},
			{
				name: "attempting to change muvera repetitions",
				initial: ent.UserConfig{Multivector: hnsw.MultivectorConfig{
					Enabled: true,
					MuveraConfig: hnsw.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 5,
					},
				}},
				update: ent.UserConfig{Multivector: hnsw.MultivectorConfig{
					Enabled: true,
					MuveraConfig: hnsw.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 7,
					},
				}},
				expectedError: errors.Errorf(
					"multivector.muvera.repetitions is immutable: " +
						"attempted change from \"5\" to \"7\""),
			},
			{
				name: "keeping muvera encoding parameters unchanged",
				initial: ent.UserConfig{Multivector: hnsw.MultivectorConfig{
					Enabled: true,
					MuveraConfig: hnsw.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 5,
					},
				}},
				update: ent.UserConfig{Multivector: hnsw.MultivectorConfig{
					Enabled: true,
					MuveraConfig: hnsw.MuveraConfig{
						Enabled: true, KSim: 4, DProjections: 16, Repetitions: 5,
					},
				}},
				expectedError: nil,
			},
			{
				name:          "changing maxPostingSize",
				initial:       ent.UserConfig{MaxPostingSizeKB: 50},
				update:        ent.UserConfig{MaxPostingSizeKB: 100},
				expectedError: nil,
			},
			{
				name:          "changing searchProbe",
				initial:       ent.UserConfig{SearchProbe: 64},
				update:        ent.UserConfig{SearchProbe: 128},
				expectedError: nil,
			},
			{
				name:          "changing rescoreLimit",
				initial:       ent.UserConfig{RQ: hnsw.RQConfig{Enabled: true, Bits: 1, RescoreLimit: 350}},
				update:        ent.UserConfig{RQ: hnsw.RQConfig{Enabled: true, Bits: 1, RescoreLimit: 500}},
				expectedError: nil,
			},
			{
				name:          "changing multiple mutable fields",
				initial:       ent.UserConfig{MaxPostingSizeKB: 50, RQ: hnsw.RQConfig{Enabled: true, Bits: 1, RescoreLimit: 350}},
				update:        ent.UserConfig{MaxPostingSizeKB: 100, RQ: hnsw.RQConfig{Enabled: true, Bits: 1, RescoreLimit: 500}},
				expectedError: nil,
			},
			{
				name:          "keeping immutable fields unchanged",
				initial:       ent.UserConfig{Distance: "cosine", Replicas: 4, MaxPostingSizeKB: 50},
				update:        ent.UserConfig{Distance: "cosine", Replicas: 4, MaxPostingSizeKB: 100},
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

func TestComputeMaxPostingSize(t *testing.T) {
	tests := []struct {
		name     string
		dims     int
		expected uint32
	}{
		{name: "zero dims", dims: 0, expected: 1967},
		{name: "single dim", dims: 1, expected: 1957},
		{name: "small dims", dims: 8, expected: 1891},
		{name: "typical dims 768", dims: 768, expected: 407},
		{name: "odd dims 769", dims: 769, expected: 406},
		{name: "typical dims 1024", dims: 1024, expected: 322},
		{name: "typical dims 2048", dims: 2048, expected: 175},
		{name: "typical dims 3072", dims: 3072, expected: 121},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := &HFresh{maxPostingSizeKB: 48}
			got := h.computeMaxPostingSize(tt.dims)
			require.Equal(t, tt.expected, got)
		})
	}
}

// TestOutOfBoundsMuveraConfigStillLoads pins the startup-safety half of the
// muvera parameter bounds: ValidateMuveraUpperBounds runs on schema
// create/update only. A class persisted before the bounds existed may exceed
// them, and loading it must not fail — the node has to start. (New logs a
// warning in that case, but the guarantee under test is the successful
// load, not the log line.)
func TestOutOfBoundsMuveraConfigStillLoads(t *testing.T) {
	uc := muveraUserConfig()
	uc.Multivector.MuveraConfig.Repetitions = ent.MaximumAllowedMuveraRepetitions + 1

	// newTestIndex fails the test if New returns an error
	tf := newTestIndex(t, uc, newMuveraTestStore())
	require.NotNil(t, tf.Index)
}

func TestSinglePostingThresholdFromSize(t *testing.T) {
	const tenMiB = 10 * 1024 * 1024
	tests := []struct {
		name     string
		size     uint64
		dims     uint32
		expected uint32
	}{
		// each entry takes dims/8 + 25 bytes
		{"8 dims", tenMiB, 8, 403_298},
		{"256 dims", tenMiB, 256, 183_960},
		{"1536 dims", tenMiB, 1536, 48_321},
		{"3072 dims", tenMiB, 3072, 25_637},
		{"disabled", 0, 1536, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := HFresh{
				logger:               logrus.New(),
				singlePostingMaxSize: tt.size,
				maxPostingSizeKB:     ent.DefaultMaxPostingSizeKB,
			}
			require.NoError(t, h.setMaxPostingSize(tt.dims))
			require.Equal(t, tt.expected, h.bootstrapThreshold)
		})
	}
}

func TestSinglePostingLimitLogged(t *testing.T) {
	tests := []struct {
		name        string
		size        uint64
		mode        bool
		wantWarning bool
		// expected logged limit; 0 stands for the normal posting size
		limit uint32
	}{
		{"disabled", 0, false, false, 0},
		{"10MiB", 10 * 1024 * 1024, true, false, 48_321},
		{"smaller than one vector", 10, true, true, 0},
		{"smaller than a normal posting", 4096, true, true, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, hook := test.NewNullLogger()
			h := HFresh{
				logger:               logger,
				singlePostingMaxSize: tt.size,
				maxPostingSizeKB:     ent.DefaultMaxPostingSizeKB,
			}
			require.NoError(t, h.setMaxPostingSize(1536))

			limit := tt.limit
			if tt.mode && limit == 0 {
				limit = h.maxPostingSize
			}

			var configured *logrus.Entry
			var warned bool
			for _, e := range hook.AllEntries() {
				switch {
				case e.Message == "hfresh posting sizes configured":
					configured = e
				case strings.Contains(e.Message, singlePostingMaxSizeEnv):
					warned = true
				}
			}
			require.NotNil(t, configured)
			require.Equal(t, tt.mode, configured.Data["singlePostingMode"])
			require.Equal(t, tt.size, configured.Data["singlePostingMaxSize"])
			require.Equal(t, limit, configured.Data["singlePostingMax"])
			require.Equal(t, tt.wantWarning, warned)
		})
	}
}

func TestSinglePostingMaxSizeFromEnv(t *testing.T) {
	tests := []struct {
		name     string
		value    *string
		expected uint64
	}{
		{"unset disables", nil, 0},
		{"zero disables", ptr("0"), 0},
		{"bytes", ptr("1048576"), 1 << 20},
		{"binary unit", ptr("10MiB"), 10 * 1024 * 1024},
		{"decimal unit", ptr("10MB"), 10 * 1000 * 1000},
		{"invalid disables", ptr("ten megabytes"), 0},
		{"negative disables", ptr("-1"), 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.value != nil {
				t.Setenv("EXPERIMENTAL_HFRESH_SINGLE_POSTING_MAX_SIZE", *tt.value)
			}
			require.Equal(t, tt.expected, singlePostingMaxSizeFromEnv(logrus.New()))
		})
	}
}

func ptr(s string) *string {
	return &s
}
