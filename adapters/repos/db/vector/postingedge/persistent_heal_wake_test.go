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

package postingedge

import (
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Any number of wakes of the workers leave one token in the channel, and none
// waits.
func TestPersistentHealWakeHoldsOneCall(t *testing.T) {
	t.Parallel()
	f := newSmallParkFixture(t, 8, nil)
	p := f.index
	for _, calls := range []int{1, 2, 16} {
		t.Run(strconv.Itoa(calls), func(t *testing.T) {
			for len(p.healWake) > 0 {
				<-p.healWake
			}
			for range calls {
				p.wakeHeal()
			}
			assert.Equal(t, 1, cap(p.healWake))
			assert.Equal(t, 1, len(p.healWake))
		})
	}
}

// A worker that picks a block tells the next one, once; one that finds
// nothing to pick does not.
func TestPersistentHealPickedWakesTheNextWorker(t *testing.T) {
	t.Parallel()
	f := newSmallParkFixture(t, 8, nil)
	var picked atomic.Int64
	f.index.mu.Lock()
	f.index.g.heal.picked = func() { picked.Add(1) }
	f.index.mu.Unlock()

	worked := 0
	for range 10000 {
		ok, err := f.index.healStep(persistentCtx())
		require.NoError(t, err)
		if !ok {
			break
		}
		worked++
		require.EqualValues(t, worked, picked.Load(), "one call for each block picked")
	}
	require.Positive(t, worked, "there are blocks to cross")

	before := picked.Load()
	ok, err := f.index.healStep(persistentCtx())
	require.NoError(t, err)
	require.False(t, ok, "nothing is left to pick")
	require.Equal(t, before, picked.Load(), "a step that picks nothing tells nobody")
}

// The index of the healing by blocks tells the next worker when one picks.
func TestPersistentHealOpenWiresPicked(t *testing.T) {
	t.Parallel()
	f := newSmallParkFixture(t, 8, nil)
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	require.NotNil(t, f.index.g.heal.picked)
}
