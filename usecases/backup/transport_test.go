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

package backup

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTransportAttemptIDWire(t *testing.T) {
	tests := []struct {
		name      string
		value     interface{}
		wantField map[string]bool
		decode    func([]byte) (interface{}, error)
	}{
		{
			name:      "request with attempt",
			value:     Request{Method: OpRestore, ID: "b1", AttemptID: "a1"},
			wantField: map[string]bool{"attemptId": true},
			decode:    func(b []byte) (interface{}, error) { var r Request; err := json.Unmarshal(b, &r); return r, err },
		},
		{
			name:      "legacy request",
			value:     Request{Method: OpRestore, ID: "b1"},
			wantField: map[string]bool{"attemptId": false},
			decode:    func(b []byte) (interface{}, error) { var r Request; err := json.Unmarshal(b, &r); return r, err },
		},
		{
			name:      "abort with attempt",
			value:     AbortRequest{Method: OpRestore, ID: "b1", AttemptID: "a1"},
			wantField: map[string]bool{"attemptId": true},
			decode:    func(b []byte) (interface{}, error) { var r AbortRequest; err := json.Unmarshal(b, &r); return r, err },
		},
		{
			name:      "abort releasing classes",
			value:     AbortRequest{Method: OpRestore, ID: "b1", AttemptID: "a1", ReleaseClasses: []string{"A", "B"}},
			wantField: map[string]bool{"attemptId": true, "releaseClasses": true},
			decode:    func(b []byte) (interface{}, error) { var r AbortRequest; err := json.Unmarshal(b, &r); return r, err },
		},
		{
			name:      "legacy abort",
			value:     AbortRequest{Method: OpRestore, ID: "b1"},
			wantField: map[string]bool{"attemptId": false, "releaseClasses": false},
			decode:    func(b []byte) (interface{}, error) { var r AbortRequest; err := json.Unmarshal(b, &r); return r, err },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.value)
			require.NoError(t, err)
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(raw, &fields))
			for name, want := range tc.wantField {
				_, present := fields[name]
				assert.Equal(t, want, present, name)
			}
			got, err := tc.decode(raw)
			require.NoError(t, err)
			assert.Equal(t, tc.value, got)
		})
	}
}
