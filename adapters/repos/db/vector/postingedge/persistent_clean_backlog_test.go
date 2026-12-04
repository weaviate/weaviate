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

// D2 of the audit of the index in memory (memedges-diag/agent-report-audit.md
// §6.3), and the user's order of 4 December: the cleanup never waits on the
// brake. The brake keeps the recent vectors under B while vectors arrive; a
// merge past B, or an index in memory that opens with every vector recent,
// leaves many more. A pass that is due starts then all the same, and runs to
// its end with nothing to wait for, and what it takes out costs what names
// it (growHeal.forget looks at the recent vectors whose deposit or notices
// name a vector, TestHealForgetVisitsOnlyWhoHoldsIt), not every recent vector
// once for every vector it takes out.
func TestPersistentCleanStartsPastTheBacklog(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 120
	for _, arm := range memArms {
		t.Run(arm.name, func(t *testing.T) {
			t.Parallel()
			// Nothing heals by itself, nor in line, and the brake lets every
			// arrival in: the recent vectors pile up past B.
			f := newHealFixture(t, total, healConfig{}, func(cfg *PersistentConfig) {
				cfg.noMaintenance = true
				cfg.rowEdges = arm.rows
			})
			f.add(t, 0, total)
			p, g := f.index, f.index.g
			stats, on := p.healStats()
			require.True(t, on)
			require.Greater(t, stats.RecentVectors, stats.BrakeCap, "the recent vectors are past B")
			var gone []uint64
			set := map[uint32]bool{}
			for id := uint64(0); id < total; id += 20 {
				gone = append(gone, id)
				set[uint32(id)] = true
			}
			require.NoError(t, p.Delete(gone...))
			require.True(t, g.cleanDue(), "a pass is due")
			require.True(t, p.cleanOn(), "a pass is due with the recent vectors past B")
			holders, _, recents := forgetHolders(t, f, set)

			step := func(force bool) bool {
				p.writeMu.Lock()
				defer p.writeMu.Unlock()
				on, err := p.cleanStep(ctx, force)
				require.NoError(t, err)
				return on
			}
			require.True(t, step(false), "no pass started with the recent vectors past B")
			require.NotNil(t, p.cleaning)
			require.NoError(t, p.clean(ctx))
			f.covered(t, "cleaned")

			after, _ := p.healStats()
			require.Greater(t, after.RecentVectors, after.BrakeCap, "the pass ran with the recent vectors past B")
			require.EqualValues(t, len(gone), after.Forgotten)
			require.LessOrEqual(t, after.ForgetVisited, int64(holders),
				"forget looked at %d recent vectors for %d vectors taken out, which %d recent vectors name %d times",
				after.ForgetVisited, after.Forgotten, recents, holders)
			f.healed(t, "healed")
		})
	}
}
