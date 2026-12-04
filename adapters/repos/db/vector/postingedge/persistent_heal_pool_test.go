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
	"testing"

	"github.com/stretchr/testify/require"
)

// pool returns the blocks the healing keeps for the next ones and the heap of
// their buffers (growHeal.poolBytes).
func (f *persistentFixture) pool(t *testing.T) (blocks int, bytes int64) {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	require.NotNil(t, f.index.g.heal)
	return f.index.g.heal.poolBytes()
}

// The blocks the healing keeps for the next ones (growHeal.blockFree), with
// their buffers, are let go once the backlog is empty: no recent vector, and
// nothing left to cross for those that were (the user's order of 4
// December). While recent vectors wait, the pool keeps what the blocks used,
// for the next ones. A burst healed to the end leaves it with 0 bytes, and so
// does the next one, which fills it again first.
func TestPersistentHealPoolLetGoWhenHealed(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total, more = persistentBase + 400, 200
	for _, arm := range memArms {
		t.Run(arm.name, func(t *testing.T) {
			t.Parallel()
			f := newHealFixture(t, total+more, healConfig{}, func(cfg *PersistentConfig) {
				cfg.noMaintenance = true
				cfg.rowEdges = arm.rows
			})
			f.add(t, 0, total)
			for burst, at := range []string{"the first burst", "the next burst"} {
				worked, err := f.index.healStep(ctx)
				require.NoError(t, err, at)
				require.True(t, worked, at)
				stats, _ := f.index.healStats()
				require.Positive(t, stats.RecentVectors, at)
				blocks, bytes := f.pool(t)
				require.Positive(t, blocks, "%s: the pool keeps the block done while recent vectors wait", at)
				require.Positive(t, bytes, at)

				f.healed(t, at)
				blocks, bytes = f.pool(t)
				require.Zero(t, blocks, "%s: blocks kept once healed, %d bytes", at, bytes)
				require.Zero(t, bytes, at)
				if burst == 0 {
					f.add(t, total, total+more)
				}
			}
		})
	}
}
