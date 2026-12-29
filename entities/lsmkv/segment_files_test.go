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

package lsmkv

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInterruptedCompactions(t *testing.T) {
	tests := []struct {
		name  string
		names []string
		want  map[string]bool
	}{
		{
			name:  "left segment marked, right present",
			names: []string{"segment-1.db.7.deleteme", "segment-2.db", "segment-1_2.db.tmp"},
			want:  map[string]bool{"segment-1_2.db.tmp": true},
		},
		{
			name:  "both marked",
			names: []string{"segment-1.db.7.deleteme", "segment-2.db.8.deleteme", "segment-1_2.l1.s0.db.tmp"},
			want:  map[string]bool{"segment-1_2.l1.s0.db.tmp": true},
		},
		{
			name:  "left segment's sidecars only",
			names: []string{"segment-1.bloom", "segment-1_2.db.tmp"},
			want:  map[string]bool{"segment-1_2.db.tmp": true},
		},
		{
			name:  "another segment's id starts with the left one's",
			names: []string{"segment-10.db", "segment-1_2.db.tmp"},
			want:  map[string]bool{"segment-1_2.db.tmp": true},
		},
		{
			name:  "left segment present",
			names: []string{"segment-1.db", "segment-2.db", "segment-1_2.db.tmp"},
			want:  map[string]bool{},
		},
		{
			name:  "left segment present with level and strategy",
			names: []string{"segment-1.l0.s0.db", "segment-1_2.l1.s0.db.tmp"},
			want:  map[string]bool{},
		},
		{
			name:  "left segment present, right merged away",
			names: []string{"segment-1.db", "segment-3.db", "segment-1_2.db.tmp"},
			want:  map[string]bool{},
		},
		{
			name:  "not a merged segment",
			names: []string{"segment-3.db.tmp", "segment-2.bloom.tmp", "segment-1_2.l1.s0.metadata.tmp", "segment-1_2_3.db.tmp"},
			want:  map[string]bool{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, InterruptedCompactions(tt.names))
		})
	}
}
