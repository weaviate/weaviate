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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// forgetHolders returns, with nothing of the index running, how many times
// the recent vectors name the given doc ids in their deposits and in their
// notices (healRecent.left), and how many of those are in deposits: what
// growHeal.forget of all of them may look at. And how many recent vectors
// there are.
func forgetHolders(t *testing.T, f *persistentFixture, gone map[uint32]bool) (holders, inDeposits, recents int) {
	t.Helper()
	f.index.writeMu.Lock()
	defer f.index.writeMu.Unlock()
	f.index.mu.Lock()
	defer f.index.mu.Unlock()
	h := f.index.g.heal
	require.NotNil(t, h)
	for _, r := range h.recents {
		if r.dep != nil {
			for _, u := range r.dep.ids {
				if gone[u] {
					holders++
					inDeposits++
				}
			}
		}
		for _, u := range r.left {
			if gone[u] {
				holders++
			}
		}
	}
	return holders, inDeposits, len(h.recents)
}

// forgetChoice returns doc ids to take out of the index: the first entry of
// the deposits of up to n recent vectors, by their doc ids, and every 41st
// vector of [from, to) next to them.
func forgetChoice(t *testing.T, f *persistentFixture, n int, from, to uint64) []uint64 {
	t.Helper()
	f.index.writeMu.Lock()
	defer f.index.writeMu.Unlock()
	f.index.mu.Lock()
	defer f.index.mu.Unlock()
	h := f.index.g.heal
	require.NotNil(t, h)
	held := make([]uint32, 0, len(h.recents))
	for docID, r := range h.recents {
		if r.dep != nil && len(r.dep.ids) > 0 {
			held = append(held, docID)
		}
	}
	slices.Sort(held)
	var gone []uint64
	for _, docID := range held {
		if len(gone) == n {
			break
		}
		if u := uint64(h.recents[docID].dep.ids[0]); !slices.Contains(gone, u) {
			gone = append(gone, u)
		}
	}
	for id := from; id < to; id += 41 {
		if !slices.Contains(gone, id) {
			gone = append(gone, id)
		}
	}
	slices.Sort(gone)
	return gone
}

// D2 of the audit of the index in memory (memedges-diag/agent-report-audit.md
// §6.3, the user's order of 4 December): growHeal.forget of a vector the
// cleanup takes out looks only at the recent vectors whose deposit or notices
// name it, not at every recent vector. With the recent vectors far past B, as
// an index in memory that opens has them, or a merge past the brake leaves
// them, a pass of the cleanup costs what holds the vectors it takes out, not
// the recent vectors times those vectors, with the index held for writing.
// Twice: over the vectors the index grew with, and over doc ids the first
// pass freed and new vectors took, which the deposits then hold anew.
func TestHealForgetVisitsOnlyWhoHoldsIt(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 400
	for _, arm := range memArms {
		t.Run(arm.name, func(t *testing.T) {
			t.Parallel()
			f := newHealFixture(t, total, healConfig{}, func(cfg *PersistentConfig) {
				cfg.noMaintenance = true
				cfg.rowEdges = arm.rows
			})
			f.add(t, 0, total)
			p := f.index

			round := func(at string) []uint64 {
				t.Helper()
				// A few blocks crossed: recent vectors that hold deposits, and
				// others that still hold the notices of their provisional lists.
				for range 4 {
					worked, err := p.healStep(ctx)
					require.NoError(t, err, at)
					require.True(t, worked, at)
				}
				gone := forgetChoice(t, f, 12, 0, total)
				set := make(map[uint32]bool, len(gone))
				for _, id := range gone {
					set[uint32(id)] = true
				}
				require.NoError(t, p.Delete(gone...), at)
				holders, inDeposits, recents := forgetHolders(t, f, set)
				require.Positive(t, inDeposits, "%s: no deposit holds a vector taken out", at)
				before, on := p.healStats()
				require.True(t, on, at)
				require.NoError(t, p.clean(ctx), at)
				after, _ := p.healStats()
				forgotten, visited := after.Forgotten-before.Forgotten, after.ForgetVisited-before.ForgetVisited
				require.EqualValues(t, len(gone), forgotten, at)
				require.LessOrEqual(t, visited, int64(holders),
					"%s: forget looked at %d recent vectors for %d vectors taken out, which %d recent vectors name %d times (%d in deposits)",
					at, visited, forgotten, recents, holders, inDeposits)
				f.covered(t, at)
				f.healChecked(t, at)
				return gone
			}
			freed := round("grown")

			// The doc ids the pass freed, given to new vectors: deposits hold
			// them anew, and others are taken out.
			require.NoError(t, p.AddBatch(ctx, freed, near(f.vectors[3], len(freed), 9)))
			round("doc ids given again")
			f.healed(t, "healed")
		})
	}
}
