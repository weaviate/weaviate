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
// §6.3): a vector the cleanup takes out of the index walks every recent vector
// (growHeal.forget), with the index held for writing. The brake keeps the
// recent vectors under B while vectors arrive; a merge past B, or an index in
// memory that opens with every vector recent, leaves many more, and a pass of
// the cleanup then costs the recent vectors times the vectors it takes out,
// with the searches kept out. So no pass that is merely due starts while the
// recent vectors are more than B: it starts once the healing has brought them
// under it. One asked for whatever (force) starts as ever.
func TestPersistentCleanWaitsForTheBacklog(t *testing.T) {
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
			for id := uint64(0); id < total; id += 20 {
				gone = append(gone, id)
			}
			require.NoError(t, p.Delete(gone...))
			require.GreaterOrEqual(t, float64(g.deletedCount), growCleanShare*float64(g.meta.Live),
				"enough vectors are marked for a pass")
			// Not due while the backlog lasts: what runs in the background, and
			// whoever settles the index, do not go round a pass that will not
			// start.
			require.False(t, p.cleanOn(), "a pass is due with the recent vectors past B")

			step := func(force bool) bool {
				p.writeMu.Lock()
				defer p.writeMu.Unlock()
				on, err := p.cleanStep(ctx, force)
				require.NoError(t, err)
				return on
			}
			require.False(t, step(false), "a pass started with the recent vectors past B")
			require.Nil(t, p.cleaning)

			// Healed, the pass starts.
			f.healed(t, "healed")
			require.True(t, p.cleanOn(), "a pass is due once the recent vectors are under B")
			require.True(t, step(false), "a pass starts once the recent vectors are under B")
			require.NotNil(t, p.cleaning)
			require.NoError(t, p.clean(ctx))
			f.covered(t, "cleaned")
		})
	}
}
