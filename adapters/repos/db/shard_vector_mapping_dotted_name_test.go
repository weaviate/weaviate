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

package db

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A stored vector name can start with "." and still be indexed (see
// helpers.TargetVectorIndexable), so its record must survive a reload.
func TestVectorIndexMapping_DottedNameRoundTrip(t *testing.T) {
	for _, name := range []string{".", "..", ".hidden", "a.b"} {
		t.Run(name, func(t *testing.T) {
			m, _ := newTestVectorIndexMapping(t)
			require.NoError(t, m.Initialize(map[string]vectorIndexRecord{}))
			id := vectorIndexID(name)
			require.NoError(t, m.Put(name, vectorIndexRecord{PhysicalID: id, IndexType: "hnsw", State: "ready", QueueID: id}))

			records, _, err := m.Load()
			require.NoError(t, err)
			require.Contains(t, records, name)
		})
	}
}
