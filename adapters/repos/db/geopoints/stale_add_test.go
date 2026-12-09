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

package geopoints

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestStaleAddStaysHiddenOnceItsRemovalIsCompacted pins that an earlier removal
// keeps hiding a later add after the merge into the oldest segment. It fails
// until that merge's discarding of deletions is settled.
func TestStaleAddStaysHiddenOnceItsRemovalIsCompacted(t *testing.T) {
	tests := []struct {
		name string
		segs []string // oldest first
	}{
		{"oldest holds the doc, middle removes it, newest adds it again", []string{"a7", "r7", "a7"}},
		{"middle removes a doc never added before, newest adds it", []string{"a1", "r7", "a7"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			forEachMergeOrder(t, segmentsOf(t, tc.segs), true, func(t *testing.T, segs []*SegmentReader) {
				assert.NotContains(t, delVisible(t, segs), docX)
			})
		})
	}
}
