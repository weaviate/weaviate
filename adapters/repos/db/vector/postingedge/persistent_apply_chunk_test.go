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
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// copiedWith opens a copy of the files of the index as they are now, as
// crashed does, with the config of the copy changed before it opens: two
// copies of one index start as the same index, with the same graph over its
// centroids, whatever each is opened with.
func (f *persistentFixture) copiedWith(t *testing.T, change func(cfg *PersistentConfig)) *persistentFixture {
	t.Helper()
	root := t.TempDir()
	require.NoError(t, os.CopyFS(root, os.DirFS(f.root)))
	c := &persistentFixture{
		root: root, cfg: f.cfg, uc: f.uc, vectors: f.vectors, normalized: f.normalized, queries: f.queries,
		provider: f.provider,
	}
	c.cfg.RootPath = root
	change(&c.cfg)
	c.open(t)
	t.Cleanup(func() {
		if c.index != nil {
			c.close(t)
		}
	})
	return c
}

// planned returns the plans of the inserts of the doc ids [from, to), each
// searched over the index as it is, in their order: the batch that several
// callers who searched at once leave to be applied.
func (f *persistentFixture) planned(t *testing.T, from, to int) []*batchEntry {
	t.Helper()
	ctx := persistentCtx()
	p := f.index
	ids := sequentialIDs(to-from, uint64(from))
	p.writeMu.Lock()
	based, err := p.admit(ids, f.vectors[from:to])
	p.writeMu.Unlock()
	require.NoError(t, err)
	require.True(t, based, "the index has its base")

	batch := make([]*batchEntry, 0, len(ids))
	// Nothing fails the test while the index is held: what it does to end
	// takes the index for itself.
	p.mu.RLock()
	for i, id := range ids {
		plan := newGrowPlan()
		if err = p.g.plan(ctx, plan, id, distancer.Normalize(f.vectors[from+i])); err != nil {
			break
		}
		batch = append(batch, &batchEntry{id: id, plan: plan})
	}
	p.mu.RUnlock()
	require.NoError(t, err, "the searches of the docs [%d, %d)", from, to)
	return batch
}

// journalRecords is how many records the index has appended to its journal
// since it was opened: one for every step of its writes.
func (f *persistentFixture) journalRecords() int64 {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	return f.index.g.journal.records
}

// applyPlanned inserts the vectors of the doc ids [from, to) as one batch,
// applied as the batch of several callers is (applyBatch), and returns how
// many records it left in the journal: the times it held the index.
func (f *persistentFixture) applyPlanned(t *testing.T, from, to int) int64 {
	t.Helper()
	batch := f.planned(t, from, to)
	before := f.journalRecords()
	f.index.applyBatch(persistentCtx(), batch)
	for _, e := range batch {
		require.NoError(t, e.err, "doc %d", e.id)
	}
	return f.journalRecords() - before
}

// digest is the digest of the index (growIndex.digest): everything it holds.
// It reads the centroids in float32, which an index opened with
// float32Centroids has.
func (f *persistentFixture) digest(t *testing.T) string {
	t.Helper()
	f.index.mu.RLock()
	digest, err := f.index.g.digest()
	f.index.mu.RUnlock()
	require.NoError(t, err)
	return digest
}

// A batch applied a few inserts a hold (applyChunk), as the index applies it
// by default, leaves the index that a batch applied in one hold leaves: the
// same inserts in the same order, in more steps of the journal, with the
// index let go between two of them. Two copies of one index are given the
// same batches of twelve inserts, each searched over the index as the batch
// before left it, and one applies them in one hold, as an index opened with a
// negative applyChunk does, and the other in holds of a few, or of the eight
// of the default: they hold the same, to the
// last list of edges and its distances, they pass the checks of an index,
// and they answer the same, also once opened again. The batches go on until
// postings have split under them, with the plans of a batch that chose a
// posting an insert before them in the batch split.
func TestPersistentAppliesABatchInChunks(t *testing.T) {
	t.Parallel()
	const k = 10
	// batch is the inserts of a batch, and batches how many of them go in:
	// more vectors than two postings hold without one of them splitting.
	const batch, batches = 12, 20
	const total = persistentBase + batches*batch
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		// Nothing runs by itself, so that the copies are given the same writes
		// and no others, and the centroids are in float32, as the digest of an
		// index reads them.
		cfg.noMaintenance, cfg.float32Centroids = true, true
	})
	f.add(t, 0, persistentBase)
	require.NoError(t, f.index.Flush())

	// grow opens a copy of the base that applies so many inserts a hold (a
	// whole batch when negative, those of the default when zero), has it take
	// the batches, each in the given number of holds, and returns it with its
	// digest and its answers.
	grow := func(t *testing.T, chunk int, holds int64) (*persistentFixture, string, [][]uint64) {
		t.Helper()
		c := f.copiedWith(t, func(cfg *PersistentConfig) { cfg.applyChunk = chunk })
		for from := persistentBase; from < total; from += batch {
			require.Equal(t, holds, c.applyPlanned(t, from, from+batch),
				"the holds of the batch from doc %d, with %d inserts a hold", from, chunk)
		}
		require.NoError(t, c.index.Flush())
		at := fmt.Sprintf("grown with %d inserts a hold", chunk)
		c.covered(t, at)
		c.vectorsIntact(t, at)
		return c, c.digest(t), c.answers(t, k)
	}
	whole, wholeDigest, wholeAnswers := grow(t, -1, 1)
	whole.index.mu.RLock()
	splits := whole.index.g.meta.Splits
	whole.index.mu.RUnlock()
	require.Positive(t, splits, "postings split under the batches")

	tests := []struct {
		name  string
		chunk int
		// holds is how many times a batch of twelve inserts holds the index.
		holds int64
	}{
		{name: "four inserts a hold", chunk: 4, holds: 3},
		{name: "five inserts a hold, and what is left in the last", chunk: 5, holds: 3},
		{name: "as the index opens by default: eight inserts a hold", chunk: 0, holds: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, digest, answers := grow(t, tt.chunk, tt.holds)
			assert.Equal(t, wholeDigest, digest, "the index a batch applied in one hold leaves")
			require.Equal(t, wholeAnswers, answers, "the same answers")
			c.restart(t)
			c.covered(t, "opened again")
			assert.Equal(t, wholeAnswers, c.answers(t, k), "the same answers, opened again")
		})
	}
}

// A hold of a batch that fails to write fails for its inserts and for those
// of the holds after it, which are not applied: nothing of them reached the
// journal. The inserts of the holds before it went in, and are told so. The
// index stops, and opened again it holds them and none of the others.
func TestPersistentHoldThatFailsLeavesTheHoldsBeforeIt(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const chunk, inserts = 4, 12
	const total = persistentBase + inserts
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.noMaintenance, cfg.applyChunk = true, chunk
	})
	f.add(t, 0, persistentBase)
	require.NoError(t, f.index.Flush())
	batch := f.planned(t, persistentBase, total)

	// Once the first hold has its record in the journal, the file of the
	// vectors can no longer be written to: the second hold fails with its
	// first insert, when its vector is handed to the file.
	g := f.index.g
	readOnly, err := os.Open(filepath.Join(g.dir, growVectorsName(g.meta.VectorGen)))
	require.NoError(t, err)
	records := 0
	var closed error
	f.index.mu.Lock()
	g.journal.crash = func(point string, _ int) {
		if point != "after its record" {
			return
		}
		if records++; records == 1 {
			closed = g.vectors.Close()
			g.vectors = readOnly
		}
	}
	f.index.mu.Unlock()
	f.index.applyBatch(ctx, batch)
	require.NoError(t, closed)
	require.Equal(t, 1, records, "one hold reached the journal")
	for i, e := range batch {
		if i < chunk {
			require.NoError(t, e.err, "doc %d, of the hold before the one that failed", e.id)
			continue
		}
		require.Error(t, e.err, "doc %d, of the hold that failed or of one after it", e.id)
	}
	require.ErrorContains(t, f.index.Add(ctx, uint64(total), f.vectors[0]), "posting-edge index stopped")

	// It closes, writing nothing down as the index, and opens as what its
	// journal tells: the base and the first hold of the batch.
	require.NoError(t, f.index.Shutdown(ctx))
	require.NoError(t, f.store.Shutdown(ctx))
	f.index, f.store = nil, nil
	f.open(t)
	for id := range uint64(total) {
		require.Equal(t, id < persistentBase+chunk, f.index.ContainsDoc(id), "doc %d", id)
	}
	f.covered(t, "opened after a hold that failed")
	f.vectorsIntact(t, "opened after a hold that failed")
}

// The index a shard opens gives every hold of a batch its quota of the rows
// of edges that are written because what waits is past its budget
// (budgetRows): no hold writes more of them than its quota, whatever waits,
// and what waits ends within the budget and what the inserts of a hold add to
// it. What the quota does when more rows are due than several holds may
// write is in TestGrowBudgetRowsAHold: the index of the fixture has a few
// postings, and a row of one of them is most of what waits.
func TestPersistentBudgetRowsAHold(t *testing.T) {
	t.Parallel()
	const quota, chunk, batch = 1, 4, 12
	const budget = 8 << 10
	const total = persistentBase + 17*batch
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.noMaintenance = true
		cfg.pendingBudget, cfg.applyChunk, cfg.budgetRows = budget, chunk, quota
	})
	f.add(t, 0, persistentBase)

	g := f.index.g
	require.Equal(t, quota, g.budgetRows, "the quota reaches the index")
	// Every hold of a batch is a step of the journal: what it wrote by the
	// budget is read where its record is about to be written, with the index
	// still held.
	holds, most, unheld := 0, 0, 0
	f.index.mu.Lock()
	last := g.stats.RowWritesBudget
	g.journal.crash = func(point string, _ int) {
		if point != "before its record" {
			return
		}
		holds++
		most = max(most, g.stats.RowWritesBudget-last)
		last = g.stats.RowWritesBudget
		if !g.budgetHeld {
			unheld++
		}
	}
	f.index.mu.Unlock()
	for from := persistentBase; from < total; from += batch {
		require.Equal(t, int64(batch/chunk), f.applyPlanned(t, from, from+batch), "the holds of the batch from doc %d", from)
	}
	f.index.mu.Lock()
	g.journal.crash = nil
	wrote, heap, held, capping := g.stats.RowWritesBudget, g.pendingHeap(), g.budgetHeld, g.capping
	// What the inserts of a hold add at most to what waits: the list of each
	// and those of its neighbors, each in a posting nothing waited of.
	neighbors := int64(g.meta.Neighbors)
	adds := chunk * (neighbors + 1) * (8*neighbors + growPendingMemberHeap + growPendingPostingHeap)
	f.index.mu.Unlock()

	assert.Equal(t, (total-persistentBase)/chunk, holds)
	assert.Zero(t, unheld, "every hold of a batch is a hold of the index")
	assert.False(t, held, "no hold is left open")
	assert.LessOrEqual(t, most, quota, "no hold writes more rows by the budget than its quota")
	assert.Positive(t, wrote, "rows were written before their share of changes")
	assert.LessOrEqual(t, heap, budget+adds, "what waits is within its budget and what a hold adds")
	if !capping {
		assert.LessOrEqual(t, heap, int64(budget), "nothing is left to the next hold: what waits is within its budget")
	}
	f.covered(t, "grown with a quota of rows a hold")
}

// A process that dies while a batch is applied a few inserts a hold leaves
// the holds of the batch whose records reached the journal, the first so many
// of its inserts, and an index: the crashes of
// TestPersistentOpensWhatACrashLeft, with every step of inserts a part of a
// batch.
func TestPersistentOpensWhatACrashLeftOfABatchInChunks(t *testing.T) {
	t.Parallel()
	persistentOpensWhatACrashLeft(t, ent.CacheModeRouting, 2)
}

// And while a batch is applied in one hold, as an index opened with a
// negative applyChunk applies it: every step of inserts is a whole batch.
// TestPersistentOpensWhatACrashLeft has the holds of the default.
func TestPersistentOpensWhatACrashLeftOfABatchInOneHold(t *testing.T) {
	t.Parallel()
	persistentOpensWhatACrashLeft(t, ent.CacheModeRouting, -1)
}

// The index a shard opens has its four levers on: a batch applied in holds of
// DefaultApplyChunk inserts, each with a quota of DefaultBudgetRows rows
// written by the budget, the table of the postings that hold a marked vector,
// and the vectors of the splits read ahead of them. Each takes another value,
// or is turned off, by the config alone, and is what it was opened with once
// the index is opened again.
func TestPersistentOpensWithItsLeversOn(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		change func(cfg *PersistentConfig)
		// chunk is the inserts a hold applies, as the index has them once it
		// is open, and holds how many times a batch of twelve holds the index.
		chunk int
		holds int64
		// quota is the rows a hold writes by the budget, 0 for no quota.
		quota int
		// marks tells that the index keeps the table, and ahead that it reads
		// ahead of its splits.
		marks, ahead bool
	}{
		{
			name: "by default", change: func(*PersistentConfig) {},
			chunk: DefaultApplyChunk, holds: 2, quota: DefaultBudgetRows, marks: true, ahead: true,
		},
		{
			name:   "given other holds and another quota",
			change: func(cfg *PersistentConfig) { cfg.applyChunk, cfg.budgetRows = 3, 5 },
			chunk:  3, holds: 4, quota: 5, marks: true, ahead: true,
		},
		{
			name:   "with the holds and the quota off",
			change: func(cfg *PersistentConfig) { cfg.applyChunk, cfg.budgetRows = -1, -1 },
			chunk:  -1, holds: 1, marks: true, ahead: true,
		},
		{
			name:   "with the table off",
			change: func(cfg *PersistentConfig) { cfg.noPostingMarks = true },
			chunk:  DefaultApplyChunk, holds: 2, quota: DefaultBudgetRows, ahead: true,
		},
		{
			name:   "with the reads ahead off",
			change: func(cfg *PersistentConfig) { cfg.noSplitPrefetch = true },
			chunk:  DefaultApplyChunk, holds: 2, quota: DefaultBudgetRows, marks: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const batch = 12
			f := newPersistentFixtureWith(t, persistentBase+2*batch, func(cfg *PersistentConfig) {
				cfg.noMaintenance = true
				tt.change(cfg)
			})
			f.add(t, 0, persistentBase)
			check := func(at string, from int) {
				t.Helper()
				f.index.mu.RLock()
				g := f.index.g
				chunk, quota, marks, ahead := f.index.cfg.applyChunk, g.budgetRows, g.markedPostings != nil, g.splitPrefetch
				f.index.mu.RUnlock()
				require.Equal(t, tt.chunk, chunk, "%s: the inserts of a hold", at)
				require.Equal(t, tt.quota, quota, "%s: the rows a hold writes by the budget", at)
				require.Equal(t, tt.marks, marks, "%s: the table of the postings that hold a marked vector", at)
				require.Equal(t, tt.ahead, ahead, "%s: the vectors of the splits read ahead", at)
				require.Equal(t, tt.holds, f.applyPlanned(t, from, from+batch), "%s: the holds of a batch of twelve", at)
				f.covered(t, at)
			}
			check("opened", persistentBase)
			f.restart(t)
			check("opened again", persistentBase+batch)
			f.vectorsIntact(t, "at the end")
		})
	}
}
