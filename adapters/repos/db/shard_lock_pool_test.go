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
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestUUIDToIdLockPoolIdSpreadsStructuredUUIDs(t *testing.T) {
	const n = 100_000
	tests := []struct {
		name string
		gen  func(i int) uuid.UUID
	}{
		{"sequential hex", func(i int) uuid.UUID { return uuid.MustParse(fmt.Sprintf("%032x", i)) }},
		{"sequential high half", func(i int) uuid.UUID { return uuid.MustParse(fmt.Sprintf("%016x%016x", i, 0)) }},
		{"v4", func(int) uuid.UUID { return uuid.New() }},
		{"v5", func(i int) uuid.UUID { return uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprint(i))) }},
		{"v7", func(int) uuid.UUID { return uuid.Must(uuid.NewV7()) }},
	}

	s := &Shard{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			counts := make([]int, IdLockPoolSize)
			for i := 0; i < n; i++ {
				b, err := tt.gen(i).MarshalBinary()
				require.NoError(t, err)
				counts[s.uuidToIdLockPoolId(b)]++
			}

			used, maxCount := 0, 0
			for _, c := range counts {
				if c > 0 {
					used++
				}
				maxCount = max(maxCount, c)
			}
			mean := n / int(IdLockPoolSize)
			require.Equal(t, int(IdLockPoolSize), used, "slots used")
			require.Less(t, maxCount, 2*mean, "busiest slot")
		})
	}
}
