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

		{
			name: "negative virtualPerPhysical",
			input: map[string]interface{}{
				"virtualPerPhysical": json.Number("-1"),
			},
			expectedErr: errors.New("sharding config: virtualPerPhysical must not be " +
				"negative, got: -1"),
		},

		{
			name: "desired virtual count at the limit",
			input: map[string]interface{}{
				"virtualPerPhysical": json.Number("128"),
				"desiredCount":       json.Number("8192"),
			},
			expected: Config{
				VirtualPerPhysical:  128,
				DesiredCount:        8192,
				DesiredVirtualCount: MaxDesiredVirtualCount,
				ActualCount:         8192,
				ActualVirtualCount:  MaxDesiredVirtualCount,
				Key:                 DefaultKey,
				Strategy:            DefaultStrategy,
				Function:            DefaultFunction,
			},
		},

		{
			name: "desired virtual count above the limit still parses",
			input: map[string]interface{}{
				"virtualPerPhysical": json.Number("524289"),
				"desiredCount":       json.Number("2"),
			},
			expected: Config{
				VirtualPerPhysical:  524289,
				DesiredCount:        2,
				DesiredVirtualCount: 1048578,
				ActualCount:         2,
				ActualVirtualCount:  1048578,
				Key:                 DefaultKey,
				Strategy:            DefaultStrategy,
				Function:            DefaultFunction,
			},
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

func Test_ValidateAllocation(t *testing.T) {
	tests := []struct {
		name        string
		cfg         Config
		expectedErr string
	}{
		{
			name: "default config",
			cfg:  Config{VirtualPerPhysical: DefaultVirtualPerPhysical, DesiredCount: 3},
		},
		{
			name: "multi tenant config",
			cfg:  Config{DesiredCount: 0},
		},
		{
			name: "desired virtual count at the limit",
			cfg:  Config{VirtualPerPhysical: 128, DesiredCount: 8192},
		},
		{
			name: "desired virtual count above the limit",
			cfg:  Config{VirtualPerPhysical: 32768, DesiredCount: 65536},
			expectedErr: "sharding config: desiredCount * virtualPerPhysical " +
				"must not exceed 1048576, got: 65536 * 32768",
		},
		{
			name: "desired virtual count would overflow int",
			cfg:  Config{VirtualPerPhysical: 4611686018427387904, DesiredCount: 4},
			expectedErr: "sharding config: desiredCount * virtualPerPhysical " +
				"must not exceed 1048576, got: 4 * 4611686018427387904",
		},
		{
			name: "desired count at the limit without virtual shards",
			cfg:  Config{VirtualPerPhysical: 0, DesiredCount: MaxDesiredVirtualCount},
		},
		{
			name: "desired count above the limit without virtual shards",
			cfg:  Config{VirtualPerPhysical: 0, DesiredCount: 2147483648},
			expectedErr: "sharding config: desiredCount must not exceed 1048576, " +
				"got: 2147483648",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.cfg.ValidateAllocation()
			if test.expectedErr == "" {
				assert.Nil(t, err)
			} else {
				require.NotNil(t, err, "should have error'd")
				assert.Equal(t, test.expectedErr, err.Error())
			}
		})
	}
}
