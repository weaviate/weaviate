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

package schema

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A class update that changes pq.centroids while PQ is enabled is refused
// before anything is proposed. PQ keeps the centers it was trained with, and
// older versions accepted the change and then failed to load the index, or to
// search it, after the next restart. The count can be chosen freely when PQ is
// enabled.
func TestUpdateClass_PQCentroidsAreImmutableOnceEnabled(t *testing.T) {
	pq := func(centroids int) map[string]any { return map[string]any{"centroids": float64(centroids)} }
	tests := []struct {
		name           string
		from, to       string
		stored, update map[string]any
		wantErr        string
	}{
		{
			name: "lowered", from: "pq", stored: pq(256), to: "pq", update: pq(16),
			wantErr: `pq centroids is immutable once pq is enabled: attempted change from "256" to "16"`,
		},
		{
			name: "raised", from: "pq", stored: pq(16), to: "pq", update: pq(256),
			wantErr: `pq centroids is immutable once pq is enabled: attempted change from "16" to "256"`,
		},
		{
			// a setting the body leaves out is at its default
			name: "left out, stored count is not the default", from: "pq", stored: pq(128), to: "pq",
			wantErr: `pq centroids is immutable once pq is enabled: attempted change from "128" to "256"`,
		},
		{name: "left out, stored count is the default", from: "pq", stored: pq(256), to: "pq"},
		{name: "unchanged", from: "pq", stored: pq(128), to: "pq", update: pq(128)},
		{name: "enabling pq with fewer than the default", from: "none", to: "pq", update: pq(16)},
		{name: "enabling pq with the default", from: "none", to: "pq", update: pq(256)},
		{name: "correcting a count pq cannot be trained with", from: "pq", stored: pq(512), to: "pq", update: pq(256)},
	}
	for _, shape := range quantizerClassShapes {
		for _, tt := range tests {
			t.Run(shape.name+"/"+tt.name, func(t *testing.T) {
				u, stored := newQuantizerUpdate(t, shape.class(quantizerIndexConfig(shape.indexType, tt.from, tt.stored)))
				u.leaderHolds(asSentByLeader(t, stored), nil)

				err := u.update(t, shape.class(quantizerIndexConfig(shape.indexType, tt.to, tt.update)))

				if tt.wantErr == "" {
					require.NoError(t, err)
					require.NotNil(t, u.proposed, "the update must be proposed")
					return
				}
				require.EqualError(t, err, shape.errPrefix+tt.wantErr)
				require.Nil(t, u.proposed, "a refused update must not be proposed")
			})
		}
	}
}
