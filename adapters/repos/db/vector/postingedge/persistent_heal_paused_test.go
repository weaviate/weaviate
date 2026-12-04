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
	"time"

	"github.com/stretchr/testify/require"
)

// An index opened with its healing paused (PersistentConfig.healPaused, the
// mass load of memedges-diag, measure 4) takes the vectors as one that heals
// takes them, recent, with their provisional lists and notices, and crosses
// no block: its workers do not start, whoever settles it does not heal it,
// and the arrivals meet no brake. Resumed, its brake is on and its workers
// heal everything; a second resume does nothing.
func TestPersistentHealPausedTillResumed(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 300
	for _, arm := range memArms {
		t.Run(arm.name, func(t *testing.T) {
			t.Parallel()
			f := newHealFixture(t, total, healConfig{workers: 2}, func(cfg *PersistentConfig) {
				cfg.noBackground = false
				cfg.healPaused = true
				cfg.rowEdges = arm.rows
			})
			f.add(t, 0, total)
			require.NoError(t, f.index.Settle(ctx))
			stats, on := f.index.healStats()
			require.True(t, on)
			require.Zero(t, stats.Blocks, "blocks crossed while paused")
			require.Positive(t, stats.Arrivals)
			require.Equal(t, int(stats.Arrivals), stats.RecentVectors, "every arrival is recent")
			require.Positive(t, stats.NoticesHeld, "the arrivals left their notices")
			require.Zero(t, stats.BrakeCap, "a brake while paused")
			require.Zero(t, stats.BrakeWaits)
			require.Zero(t, f.index.healWorkers.Load(), "workers while paused")
			require.Positive(t, f.index.healPending().total())
			f.healChecked(t, "paused")

			f.index.resumeHeal()
			deadline := time.Now().Add(time.Minute)
			for f.index.healPending().total() > 0 {
				require.True(t, time.Now().Before(deadline), "not healed a minute after the resume")
				time.Sleep(5 * time.Millisecond)
			}
			stats, _ = f.index.healStats()
			require.Positive(t, stats.Blocks, "no block crossed once resumed")
			require.Positive(t, stats.BrakeCap, "no brake once resumed")
			require.EqualValues(t, 2, f.index.healWorkers.Load())
			f.healed(t, "resumed")

			f.index.resumeHeal()
			require.EqualValues(t, 2, f.index.healWorkers.Load(), "a second resume started more workers")
		})
	}
}
