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

// The estimators the recent vectors keep, with their vectors, take at most a
// cap (healConfig.estimatorBudget), 1 GiB unless told otherwise, by the
// user's order of 4 December: past it, a ranked vector's estimator is made in
// every block it ranks in, as in the first form. A burst whose estimators
// would pass the cap keeps their peak at or under it, heals to the end as
// with no cap, and counts the estimators it did not keep.
func TestPersistentHealEstimatorCap(t *testing.T) {
	t.Parallel()
	cfg := healConfig{}
	require.NoError(t, cfg.validate())
	require.EqualValues(t, int64(1<<30), cfg.estimatorBudget, "the cap unless told otherwise")

	const total = persistentBase + 400
	for _, arm := range memArms {
		t.Run(arm.name, func(t *testing.T) {
			t.Parallel()
			burst := func(limit int64) (*persistentFixture, growHealStats) {
				f := newHealFixture(t, total, healConfig{estimatorBudget: limit}, func(cfg *PersistentConfig) {
					cfg.noMaintenance = true
					cfg.rowEdges = arm.rows
				})
				f.add(t, 0, total)
				return f, f.healed(t, "healed")
			}
			free, uncapped := burst(-1)
			require.Zero(t, uncapped.EstimatorsNotKept, "with no cap")
			require.Positive(t, uncapped.KeptEstimatorPeakBytes, "with no cap")

			limit := uncapped.KeptEstimatorPeakBytes / 3
			capped, stats := burst(limit)
			require.EqualValues(t, limit, stats.EstimatorBudget)
			require.Positive(t, stats.KeptEstimatorPeakBytes, "kept under the cap")
			require.LessOrEqual(t, stats.KeptEstimatorPeakBytes, limit, "the peak past the cap")
			require.Positive(t, stats.EstimatorsNotKept, "not kept past the cap")
			require.Zero(t, stats.KeptEstimatorBytes, "kept once healed")
			require.Equal(t, free.healView(t), capped.healView(t), "the cap changed what the healing did")
		})
	}
}
