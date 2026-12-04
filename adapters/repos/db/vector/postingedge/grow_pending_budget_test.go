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
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// What waits of the edges takes at most its budget of heap: past it, the
// rows of the postings with the most waiting are written before their share
// of changes. The index stays the twin it grows next to, insert by insert,
// and opened again. Without a budget the same inserts leave more waiting
// than it, so the budget is what holds it.
func TestGrowPendingStaysUnderItsBudget(t *testing.T) {
	t.Parallel()
	const total, base, dims = 420, 300, 32
	const budget = 16 << 10
	for _, capped := range []bool{false, true} {
		t.Run(fmt.Sprintf("capped %v", capped), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			f := newSmallGrowFixture(t, total, base, dims, false, 64, 25, growConfig{consolidate: DefaultConsolidate})
			if capped {
				f.how.pendingBudget = budget
				f.reopen(t)
			}
			peak := int64(0)
			for f.inserted < total {
				at := f.inserted
				difference, err := f.insert(ctx)
				require.NoError(t, err, "doc %d", at)
				require.Empty(t, difference, "doc %d", at)
				heap := f.g.pendingHeap()
				if capped {
					require.LessOrEqual(t, heap, int64(budget), "what waits after doc %d", at)
				}
				peak = max(peak, heap)
			}
			if !capped {
				require.Greater(t, peak, int64(budget), "without a budget more than it waits")
				assert.Zero(t, f.g.stats.RowWritesBudget)
				return
			}
			assert.Positive(t, f.g.stats.RowWritesBudget, "rows were written before their share of changes")
			assert.Positive(t, f.g.stats.InverseEdges, "inserts change the lists of their neighbors in other postings")
			f.same(t, "grown under the budget")
			require.NoError(t, f.g.checkWaiting())
			f.reopen(t)
			f.same(t, "opened again")
		})
	}
}

// With a quota of rows a hold (growOpen.budgetRows), what waits past its
// budget is written a few rows a hold, and not by the one insert that passed
// it: no hold writes more of them than its quota, the holds that follow go on,
// each with all of its quota, until what waits is down to nine tenths of the
// budget, and the index is the twin it grows next to all along. The list of
// every vector is left waiting first, as it is, with a budget of a quarter of
// that: the rows of most postings are due, more than several holds may write.
// Whether the holds get what waits down before the inserts end is not checked:
// with a row a hold they may add as much as they write. On the way the order the
// rows are taken in is left as if it had run out, and the next posting of it
// has its row written by something else: the holds go on all the same. An
// insert outside a hold writes by the budget as ever, every row that is due
// at once.
func TestGrowBudgetRowsAHold(t *testing.T) {
	t.Parallel()
	const total, base, dims = 420, 300, 32
	// hold is the inserts of a hold.
	const hold = 2
	tests := []struct {
		name  string
		quota int
	}{
		{name: "two rows a hold", quota: 2},
		{name: "a row a hold", quota: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			f := newSmallGrowFixture(t, total, base, dims, false, 64, 25, growConfig{consolidate: DefaultConsolidate})
			f.how.budgetRows = tt.quota
			f.reopen(t)
			g := f.g
			require.Equal(t, tt.quota, g.budgetRows, "the quota reaches the index")

			// waitAll leaves the list of every member of every posting
			// waiting, as it is, with its distances: nothing of the index
			// changes, and all of its lists wait. The budget is a quarter of
			// that.
			waitAll := func() {
				for p := range uint32(g.meta.Postings) {
					if g.retired[p] {
						continue
					}
					_, ids, lists, err := g.readEdges(p)
					require.NoError(t, err, "posting %d", p)
					for i, docID := range ids {
						dists, _, err := g.distsOf(p, docID, len(lists[i]))
						require.NoError(t, err, "doc %d", docID)
						g.keepPending(p, docID, lists[i], dists)
					}
				}
				g.pendingBudget = g.pendingHeap() / 4
			}
			insert := func() {
				at := f.inserted
				difference, err := f.insert(ctx)
				require.NoError(t, err, "doc %d", at)
				require.Empty(t, difference, "doc %d", at)
			}

			waitAll()
			budget := g.pendingBudget
			require.Positive(t, budget)
			// forced counts what was done to the order on the way, and longest
			// is the most holds in a row that left rows to the next.
			forced, run, longest := 0, 0, 0
			for f.inserted < total-1 {
				before := g.stats.RowWritesBudget
				g.beginHold()
				for i := 0; i < hold && f.inserted < total-1; i++ {
					insert()
				}
				g.endHold()
				wrote := g.stats.RowWritesBudget - before
				require.LessOrEqual(t, wrote, tt.quota, "the rows a hold wrote by the budget, with %d docs in", f.inserted)
				if !g.capping {
					require.LessOrEqual(t, g.pendingHeap(), budget, "nothing is left to the next hold, with %d docs in", f.inserted)
					run = 0
					continue
				}
				require.Equal(t, tt.quota, wrote, "a hold that leaves rows to the next wrote all it may, with %d docs in", f.inserted)
				run++
				longest = max(longest, run)
				switch {
				case forced == 0:
					// The order as if it had run out: the next hold takes it
					// again.
					g.capAt = len(g.capOrder)
					forced++
				case forced == 1 && g.capAt < len(g.capOrder):
					// The next posting of the order has its row written by
					// something else: the next hold passes it over.
					var other int
					require.NoError(t, g.writeRow(g.capOrder[g.capAt], &other))
					forced++
				}
			}
			require.Greater(t, longest, 1, "the rows that were due took several holds")
			require.Equal(t, 2, forced, "the order ran out, and a posting of it had its row written, under the holds")

			// Outside a hold, every row that is due is written at once.
			waitAll()
			before := g.stats.RowWritesBudget
			insert()
			require.Greater(t, g.stats.RowWritesBudget-before, tt.quota, "an insert outside a hold writes every row that is due")
			require.False(t, g.capping, "nothing is left to a hold")
			require.LessOrEqual(t, g.pendingHeap(), g.pendingBudget/10*9)

			f.same(t, "grown a few rows a hold")
			f.reopen(t)
			f.same(t, "opened again")
		})
	}
}

// An index opened with no table of when the edges of its vectors were built
// writes the file as ever: opened to refresh, it reads from the file the
// table an index that kept it in memory has, for the same inserts.
func TestGrowDropsTheTableOfWhenEdgesWereBuilt(t *testing.T) {
	t.Parallel()
	const total, base, dims = 360, 300, 32
	grow := func(drop bool) *growFixture {
		f := newSmallGrowFixture(t, total, base, dims, false, 64, 25, growConfig{consolidate: DefaultConsolidate})
		f.how.dropBuilt = drop
		f.reopen(t)
		f.growAll(t, total)
		return f
	}
	kept, dropped := grow(false), grow(true)
	require.NotNil(t, kept.g.builtAt)
	require.Nil(t, dropped.g.builtAt, "no table in memory")
	require.False(t, dropped.g.stale(0, 2*total), "an index that keeps no table refreshes nothing")
	require.NoError(t, dropped.g.checkBuilt(), "the file knows every vector held")

	dropped.how.dropBuilt = false
	dropped.reopen(t)
	require.Equal(t, kept.g.builtAt, dropped.g.builtAt, "the table read from the file")
	require.NoError(t, dropped.g.checkBuilt())
}

// The index a shard opens caps what waits of its edges at 128 MB, and keeps no
// table of when its edges were built while the refresh is off. With a budget
// small enough to hold, it answers as it does without one.
func TestPersistentCapsWhatWaitsOfItsEdges(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 200
	grow := func(budget int64) *persistentFixture {
		f := newPersistentFixtureMode(t, total, ent.CacheModeRouting, func(cfg *PersistentConfig) {
			cfg.noBackground = true
			cfg.pendingBudget = budget
		})
		f.add(t, 0, total)
		return f
	}
	byDefault := grow(0)
	byDefault.index.mu.RLock()
	assert.Equal(t, int64(DefaultPendingBudget), byDefault.index.g.pendingBudget)
	assert.Nil(t, byDefault.index.g.builtAt, "no table of when the edges were built while the refresh is off")
	byDefault.index.mu.RUnlock()

	const budget = 8 << 10
	capped, uncapped := grow(budget), grow(-1)
	capped.index.mu.RLock()
	assert.LessOrEqual(t, capped.index.g.pendingHeap(), int64(budget))
	assert.Positive(t, capped.index.g.stats.RowWritesBudget, "rows were written before their share of changes")
	capped.index.mu.RUnlock()
	uncapped.index.mu.RLock()
	assert.Zero(t, uncapped.index.g.pendingBudget)
	assert.Greater(t, uncapped.index.g.pendingHeap(), int64(budget), "without a budget more than it waits")
	uncapped.index.mu.RUnlock()
	capped.covered(t, "capped")
	assert.Equal(t, uncapped.answers(t, 10), capped.answers(t, 10), "the same answers")
}
