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

// The apply of a block next to the searches takes the locks the healing
// shares with the workers, the lock of what it keeps in memory and pickMu,
// which queues the completion of a seed that settled, with no step held
// (growIndex.stepMu): the step of every other write next to the searches
// waits for the step of an apply, and so waited, behind the apply, for
// whoever held those (the user's order of 10 December: the picks, mostly).
// An index heals the vectors that arrived, by blocks applied next to the
// searches, its seeds settling with completions; whenever an apply is about
// to take one of those locks, the step is free.
func TestPersistentHealApplyTakesTheLocksOfTheHealingOutsideItsStep(t *testing.T) {
	t.Parallel()
	locks := []string{"pickMu", "growHeal.mu"}
	const total = brakeBase + 400
	var f *persistentFixture
	taking := make(map[string]int)
	inStep := make(map[string]int)
	heal := healConfig{}
	heal.applyTaking = func(lock string) {
		g := f.index.g
		if !g.sharedWrite() {
			return
		}
		taking[lock]++
		if g.stepMu.TryLock() {
			g.stepMu.Unlock()
		} else {
			inStep[lock]++
		}
	}
	f = newHealFixture(t, total, heal, func(cfg *PersistentConfig) { cfg.BaseSize = brakeBase })
	f.add(t, 0, total)
	f.healed(t, "healed")
	for _, lock := range locks {
		require.Positive(t, taking[lock], "an apply next to the searches takes %s", lock)
		require.Zero(t, inStep[lock], "of %d applies that took %s, with the step held", taking[lock], lock)
	}
}
