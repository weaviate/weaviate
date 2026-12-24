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

package runtime

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// The cases decode through DynamicValue, so they also pin that its UnmarshalYAML reaches ByteSize.UnmarshalYAML.
func TestByteSize_UnmarshalYAML(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		want    ByteSize
		wantErr string
	}{
		{name: "binary unit", yaml: `size: 10GiB`, want: 10 << 30},
		{name: "decimal unit", yaml: `size: 500MB`, want: 500e6},
		{name: "quoted with unit", yaml: `size: "2 KiB"`, want: 2 << 10},
		{name: "plain integer", yaml: `size: 1024`, want: 1024},
		{name: "quoted integer", yaml: `size: "1024"`, want: 1024},
		{name: "unlimited", yaml: `size: unlimited`, want: math.MaxInt64},
		{name: "unknown unit", yaml: `size: 10XB`, wantErr: `parse byte size "10XB"`},
		{name: "not a number", yaml: `size: tenGiB`, wantErr: `parse byte size "tenGiB"`},
		{name: "negative", yaml: `size: -5`, wantErr: `"-5" is negative`},
		{name: "underscores", yaml: `size: 1_000`, want: 1000},
		{name: "quoted underscores", yaml: `size: "1_000"`, want: 1000},
		{name: "fraction with exponent", yaml: `size: 1.5e9`, want: 1.5e9},
		{name: "hex", yaml: `size: 0x10`, wantErr: `parse byte size "0x10"`},
		{name: "fraction rounds to nearest", yaml: `size: 1.5`, want: 2},
		{name: "overflow", yaml: `size: 16777217TiB`, wantErr: `parse byte size "16777217TiB"`},
		{name: "sequence", yaml: `size: [1, 2]`, wantErr: "must be a scalar, got !!seq"},
		{name: "mapping", yaml: `size: {a: 1}`, wantErr: "must be a scalar, got !!map"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var val struct {
				Size *DynamicValue[ByteSize] `yaml:"size"`
			}
			err := yaml.Unmarshal([]byte(tc.yaml), &val)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, val.Size.Get())
		})
	}
}

// The cases decode through DynamicValue, so they also pin that its UnmarshalJSON reaches ByteSize.UnmarshalJSON.
func TestByteSize_UnmarshalJSON(t *testing.T) {
	tests := []struct {
		name    string
		json    string
		want    ByteSize
		wantErr string
	}{
		{name: "integer", json: `{"size": 1024}`, want: 1024},
		{name: "exponent", json: `{"size": 1.5e9}`, want: 1.5e9},
		{name: "string with unit", json: `{"size": "10GiB"}`, want: 10 << 30},
		{name: "unlimited", json: `{"size": "unlimited"}`, want: math.MaxInt64},
		{name: "negative", json: `{"size": -1}`, wantErr: "parse byte size -1"},
		{name: "fraction rounds to nearest", json: `{"size": 1.5}`, want: 2},
		{name: "unknown unit", json: `{"size": "10XB"}`, wantErr: `parse byte size "10XB"`},
		{name: "boolean", json: `{"size": true}`, wantErr: "parse byte size true"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var val struct {
				Size *DynamicValue[ByteSize] `json:"size"`
			}
			err := json.Unmarshal([]byte(tc.json), &val)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, val.Size.Get())
		})
	}
}

func TestByteSize_String(t *testing.T) {
	tests := []struct {
		in   ByteSize
		want string
	}{
		{0, "0 B"},
		{1023, "1023 B"},
		{1 << 10, "1.0 KiB (1024 B)"},
		{10 << 30, "10 GiB (10737418240 B)"},
		{10<<30 + 400<<20, "10 GiB (11156848640 B)"},
		{math.MaxInt64 - 1, "8.0 EiB (9223372036854775806 B)"},
		{math.MaxInt64, "unlimited"},
	}
	for _, tc := range tests {
		assert.Equal(t, tc.want, tc.in.String())
	}
}
