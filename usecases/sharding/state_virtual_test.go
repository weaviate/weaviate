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

package sharding

import (
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/sharding/config"
)

func newVirtualTestState(t *testing.T, desiredCount, virtualPerPhysical int) *State {
	t.Helper()
	cfg := config.Config{
		DesiredCount:        desiredCount,
		VirtualPerPhysical:  virtualPerPhysical,
		DesiredVirtualCount: desiredCount * virtualPerPhysical,
		Key:                 config.DefaultKey,
		Strategy:            config.DefaultStrategy,
		Function:            config.DefaultFunction,
	}
	s, err := InitState("idx", cfg, "node1", []string{"node1", "node2", "node3"}, 1, false)
	require.NoError(t, err)
	return s
}

// virtualByTokenLinear is the lookup before the binary search: routing
// must not change for any state already on disk.
func virtualByTokenLinear(s *State, token uint64) *Virtual {
	for i := range s.Virtual {
		if token > s.Virtual[i].Upper {
			continue
		}
		return &s.Virtual[i]
	}
	return &s.Virtual[0]
}

func TestVirtualByTokenMatchesLinearScan(t *testing.T) {
	for _, tc := range []struct{ desiredCount, virtualPerPhysical int }{
		{1, 1}, {1, 2}, {3, 128}, {7, 100},
	} {
		s := newVirtualTestState(t, tc.desiredCount, tc.virtualPerPhysical)

		tokens := []uint64{0, 1, math.MaxUint64 - 1, math.MaxUint64}
		for _, v := range s.Virtual {
			tokens = append(tokens, v.Upper, v.Upper-1, v.Upper+1)
		}
		for range 10_000 {
			tokens = append(tokens, rand.Uint64())
		}

		for _, token := range tokens {
			require.Same(t, virtualByTokenLinear(s, token), s.virtualByToken(token),
				"desiredCount=%d virtualPerPhysical=%d token=%d", tc.desiredCount, tc.virtualPerPhysical, token)
		}
	}
}

func TestDistributeVirtualAmongPhysical(t *testing.T) {
	const desiredCount, virtualPerPhysical = 7, 100
	s := newVirtualTestState(t, desiredCount, virtualPerPhysical)
	require.Len(t, s.Physical, desiredCount)
	require.Len(t, s.Virtual, desiredCount*virtualPerPhysical)

	owner := map[string]string{}
	var total float64
	for name, p := range s.Physical {
		assert.Len(t, p.OwnsVirtual, virtualPerPhysical, "physical %q", name)
		var owns float64
		for _, vName := range p.OwnsVirtual {
			_, dup := owner[vName]
			require.False(t, dup, "virtual %q assigned twice", vName)
			owner[vName] = name
			owns += s.VirtualByName(vName).OwnsPercentage
		}
		assert.InDelta(t, owns, p.OwnsPercentage, 1e-9)
		total += p.OwnsPercentage
	}
	assert.InDelta(t, 1.0, total, 1e-9)

	for _, v := range s.Virtual {
		assert.Equal(t, owner[v.Name], v.AssignedToPhysical, "virtual %q", v.Name)
	}
}

// Assigning virtual shards used to look each one up by name with a linear
// scan, so this took minutes; it must stay roughly linear.
func TestInitStateManyVirtualShards(t *testing.T) {
	const virtualCount = 1 << 18

	start := time.Now()
	s := newVirtualTestState(t, 1, virtualCount)
	elapsed := time.Since(start)

	require.Len(t, s.Virtual, virtualCount)
	for _, p := range s.Physical {
		require.Len(t, p.OwnsVirtual, virtualCount)
	}
	require.Less(t, elapsed, 30*time.Second)
}
