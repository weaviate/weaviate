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

package config

import (
	"encoding/json"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_Config(t *testing.T) {
	type test struct {
		name        string
		input       interface{}
		expected    Config
		expectedErr error
	}

	tests := []test{
		{
			name:  "nothing specified, all defaults",
			input: nil,
			expected: Config{
				VirtualPerPhysical:  DefaultVirtualPerPhysical,
				DesiredCount:        7, // cluster size
				DesiredVirtualCount: DefaultVirtualPerPhysical * 7,
				ActualCount:         7, // cluster size
				ActualVirtualCount:  DefaultVirtualPerPhysical * 7,
				Key:                 DefaultKey,
				Strategy:            DefaultStrategy,
				Function:            DefaultFunction,
			},
		},

		{
			name: "everything specified, everything legal",
			input: map[string]interface{}{
				"virtualPerPhysical":  json.Number("64"),
				"desiredCount":        json.Number("3"),
				"desiredVirtualCount": json.Number("192"),
				"replicas":            json.Number("3"),
				"key":                 "_id",
				"strategy":            "hash",
				"function":            "murmur3",
			},
			expected: Config{
				VirtualPerPhysical:  64,
				DesiredCount:        3,
				DesiredVirtualCount: 192,
				ActualCount:         3,
				ActualVirtualCount:  192,
				Key:                 "_id",
				Strategy:            "hash",
				Function:            "murmur3",
			},
		},

		{
			name: "everything specified, everything legal, from disk using floats for numbers",
			input: map[string]interface{}{
				"virtualPerPhysical":  float64(64),
				"desiredCount":        float64(3),
				"desiredVirtualCount": float64(192),
				"replicas":            float64(4),
				"key":                 "_id",
				"strategy":            "hash",
				"function":            "murmur3",
			},
			expected: Config{
				VirtualPerPhysical:  64,
				DesiredCount:        3,
				DesiredVirtualCount: 192,
				ActualCount:         3,
				ActualVirtualCount:  192,
				Key:                 "_id",
				Strategy:            "hash",
				Function:            "murmur3",
			},
		},

		{
			name: "unsupported sharding key",
			input: map[string]interface{}{
				"key":      "myCustomField",
				"strategy": "hash",
				"function": "murmur3",
			},
			expectedErr: errors.New("sharding only supported on key '_id' " +
				"for now, got: myCustomField"),
		},

		{
			name: "unsupported sharding strategy",
			input: map[string]interface{}{
				"key":      "_id",
				"strategy": "range",
				"function": "murmur3",
			},
			expectedErr: errors.New("sharding only supported with strategy 'hash' " +
				"for now, got: range"),
		},

		{
			name: "unsupported sharding function",
			input: map[string]interface{}{
				"key":      "_id",
				"strategy": "hash",
				"function": "md5",
			},
			expectedErr: errors.New("sharding only supported with function 'murmur3' " +
				"for now, got: md5"),
		},

		{
			name: "negative desiredCount",
			input: map[string]interface{}{
				"desiredCount": json.Number("-1"),
				"key":          "_id",
				"strategy":     "hash",
				"function":     "murmur3",
			},
			expectedErr: errors.New("sharding config: desiredCount must not be " +
				"negative, got: -1"),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg, err := ParseConfig(test.input, 7) // pretend cluster size is 7

			if test.expectedErr == nil {
				assert.Nil(t, err)
				assert.Equal(t, test.expected, cfg)
			} else {
				require.NotNil(t, err, "should have error'd")
				assert.Equal(t, test.expectedErr.Error(), err.Error())
			}
		})
	}
}

func Test_ValidateForCreate(t *testing.T) {
	tests := []struct {
		name               string
		desiredCount       int
		virtualPerPhysical int
		wantErr            string
	}{
		{name: "defaults", desiredCount: 3, virtualPerPhysical: DefaultVirtualPerPhysical},
		{name: "virtualPerPhysical at max", desiredCount: 1, virtualPerPhysical: MaxVirtualPerPhysical},
		{name: "desiredCount at max", desiredCount: MaxDesiredCount, virtualPerPhysical: 1},
		{name: "total at max", desiredCount: MaxDesiredCount, virtualPerPhysical: MaxVirtualCount / MaxDesiredCount},
		{name: "desiredCount 0", desiredCount: 0, virtualPerPhysical: DefaultVirtualPerPhysical, wantErr: "desiredCount must be between 1 and 512"},
		{name: "desiredCount over max", desiredCount: MaxDesiredCount + 1, virtualPerPhysical: 1, wantErr: "desiredCount must be between 1 and 512"},
		{name: "desiredCount huge", desiredCount: math.MaxInt / 2, virtualPerPhysical: MaxVirtualPerPhysical, wantErr: "desiredCount must be between 1 and 512"},
		{name: "virtualPerPhysical 0", desiredCount: 1, virtualPerPhysical: 0, wantErr: "virtualPerPhysical must be between 1 and 4096"},
		{name: "virtualPerPhysical negative", desiredCount: 1, virtualPerPhysical: -1, wantErr: "virtualPerPhysical must be between 1 and 4096"},
		{name: "virtualPerPhysical over max", desiredCount: 1, virtualPerPhysical: MaxVirtualPerPhysical + 1, wantErr: "virtualPerPhysical must be between 1 and 4096"},
		{name: "virtualPerPhysical from the report", desiredCount: 1, virtualPerPhysical: 400_000, wantErr: "virtualPerPhysical must be between 1 and 4096"},
		{name: "total over max", desiredCount: MaxDesiredCount, virtualPerPhysical: MaxVirtualCount/MaxDesiredCount + 1, wantErr: "must not exceed 65536"},
		{name: "total over max at max virtualPerPhysical", desiredCount: MaxVirtualCount/MaxVirtualPerPhysical + 1, virtualPerPhysical: MaxVirtualPerPhysical, wantErr: "must not exceed 65536"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := Config{
				DesiredCount:        tt.desiredCount,
				VirtualPerPhysical:  tt.virtualPerPhysical,
				DesiredVirtualCount: tt.desiredCount * tt.virtualPerPhysical,
				Key:                 DefaultKey,
				Strategy:            DefaultStrategy,
				Function:            DefaultFunction,
			}
			err := cfg.ValidateForCreate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// ParseConfig runs on RAFT apply and snapshot restore, so it must keep
// accepting collections created before ValidateForCreate existed.
func Test_ParseConfigAcceptsOutOfBoundsStoredConfig(t *testing.T) {
	tests := []struct {
		name  string
		input map[string]interface{}
	}{
		{name: "virtualPerPhysical over max", input: map[string]interface{}{"virtualPerPhysical": json.Number("400000"), "desiredCount": json.Number("1")}},
		{name: "virtualPerPhysical 0", input: map[string]interface{}{"virtualPerPhysical": float64(0), "desiredCount": float64(1)}},
		{name: "desiredCount 0", input: map[string]interface{}{"desiredCount": float64(0)}},
		{name: "total over max", input: map[string]interface{}{"desiredCount": float64(MaxVirtualCount)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := ParseConfig(tt.input, 1)
			require.NoError(t, err)
			require.Error(t, cfg.ValidateForCreate())
		})
	}
}
