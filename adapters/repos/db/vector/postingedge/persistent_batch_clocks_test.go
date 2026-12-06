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

// The clocks of the batches add up where the time of the callers goes: their
// searches, their waits to start a window and for the plans they left to be
// applied, by what the batches were doing meanwhile, and how long the batches
// were gathering, waiting for the searches that run, and applying. An index
// has them only if its config asks for them. What they add up to fits in the
// time the callers had: no caller is counted in two places at once.
func TestPersistentBatchClocksAddUp(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		clocks  bool
		callers int
	}{
		{name: "an index opens without them", callers: 4},
		{name: "one caller", clocks: true, callers: 1},
		{name: "four callers", clocks: true, callers: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total = persistentBase + 240
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
				cfg.noMaintenance, cfg.batchClocks = true, tt.clocks
			})
			f.add(t, 0, persistentBase)
			before, has := f.index.batchClockTotals()
			require.Equal(t, tt.clocks, has, "the index has the clocks it was opened with")

			started := time.Now()
			errs, _ := f.addConcurrently(ctx, persistentBase, total, tt.callers, 20, nil)
			for c, err := range errs {
				require.NoError(t, err, "caller %d", c)
			}
			elapsed := int64(time.Since(started))
			f.covered(t, "grown")
			after, has := f.index.batchClockTotals()
			require.Equal(t, tt.clocks, has)
			if !tt.clocks {
				require.Zero(t, after)
				return
			}

			windows := after.Windows - before.Windows
			require.Equal(t, int64((total-persistentBase+insertWindow-1)/insertWindow), windows,
				"a window of %d inserts a search, and the last of a call what is left", insertWindow)
			batches := after.Batches - before.Batches
			require.Positive(t, batches, "the batches applied")
			require.LessOrEqual(t, batches, windows, "a batch has the plans of a window at least")
			f.index.batches.mu.Lock()
			applied := int64(f.index.batches.applied)
			f.index.batches.mu.Unlock()
			require.Equal(t, applied, after.Batches, "every batch the index applied")

			plans := after.PlansNs - before.PlansNs
			require.Positive(t, plans, "the searches of the windows")
			callerTime := plans
			var phases int64
			for phase := range batchPhases {
				enter := after.EnterWaitNs[phase] - before.EnterWaitNs[phase]
				left := after.AppliedWaitNs[phase] - before.AppliedWaitNs[phase]
				require.GreaterOrEqual(t, enter, int64(0), "phase %d: the wait to start a window", phase)
				require.GreaterOrEqual(t, left, int64(0), "phase %d: the wait for the plans left", phase)
				callerTime += enter + left
				spent := after.PhaseNs[phase] - before.PhaseNs[phase]
				require.GreaterOrEqual(t, spent, int64(0), "phase %d", phase)
				phases += spent
			}
			// A caller that waited to start a window is counted until it wakes,
			// which is after the batch it waited for was applied: what it
			// waits while the batches gather is how long it takes to wake.
			require.Positive(t, after.PhaseNs[batchApplies]-before.PhaseNs[batchApplies], "the batches applied took time")
			// The batches are in one phase at a time, from before the callers
			// started to after they ended.
			require.GreaterOrEqual(t, phases, elapsed, "the phases cover the time of the callers")
			// A caller searches, or waits to start a window, or waits for its
			// plans, or applies a batch, or is somewhere else: the three first
			// and the time of whoever applies fit in the time of the callers.
			applying := after.PhaseNs[batchDrains] - before.PhaseNs[batchDrains] +
				after.PhaseNs[batchApplies] - before.PhaseNs[batchApplies]
			since := int64(time.Since(started))
			require.LessOrEqual(t, callerTime+applying, int64(tt.callers)*since,
				"what the clocks add up to fits in the time the callers had")
		})
	}
}
