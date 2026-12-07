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
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// The log of the changes to the lists of an index in memory laid out by
// posting, with checkpoints (grow_edgelog.go; the user's order of 5
// December: «recuperar tras matar el proceso; reabrir tras un cierre ordenado
// con respuestas idénticas; un punto de control a medio escribir»). An index
// opened again is the one it was after its last step, list by list, with
// nothing repaired by a search and no list written to the store.

// edgeLogFixture is an index in memory laid out by posting that keeps the log
// of its lists, which is what such an index does unless it is told to dump
// them to its rows (rowDump). Nothing runs in the background: the tests write
// the checkpoints themselves.
func edgeLogFixture(t *testing.T, n int, change func(cfg *PersistentConfig)) *persistentFixture {
	t.Helper()
	return memFixture(t, n, func(cfg *PersistentConfig) {
		// A posting a hold: the tests change the index between two postings
		// of a checkpoint.
		cfg.noBackground, cfg.edgeLogHold = true, 1
		if change != nil {
			change(cfg)
		}
	})
}

// edgeLogChurn grows the fixture's index with the doc ids [from, to), takes
// one in seven of the vectors it holds out, with a cleanup that merges
// postings, and gives their doc ids to other vectors: splits, merges,
// removals and doc ids given again, every one a change to the lists.
func edgeLogChurn(t *testing.T, f *persistentFixture, from, to int, seed uint64) {
	t.Helper()
	ctx := persistentCtx()
	f.add(t, from, to)
	var gone []uint64
	for id := seed % 7; id < uint64(to); id += 7 {
		gone = append(gone, id)
	}
	require.NoError(t, f.index.Delete(gone...))
	require.NoError(t, f.index.clean(ctx))
	require.NoError(t, f.index.AddBatch(ctx, gone, near(f.vectors[3], len(gone), seed)))
}

// edgeLogSame checks that the fixture's index is the one the view and the
// answers were taken of: every posting, list, distance and answer with its
// distance, with every list read from the checkpoint and the log, none
// dropped and none repaired with the search of the insert.
func (f *persistentFixture) edgeLogSame(t *testing.T, at string, view healView, ids [][]uint64, dists [][]float32) {
	t.Helper()
	_, load, _ := f.dumpState(t)
	require.Zero(t, load.Repaired, "%s: vectors repaired with the search of the insert", at)
	require.True(t, load.Valid, "%s: the lists are read from the checkpoint and the log", at)
	require.Zero(t, load.ListsDropped(), "%s: lists dropped", at)
	f.edgeLogUnchanged(t, at, view, ids, dists)
}

// edgeLogUnchanged is edgeLogSame of an index that may not have been opened
// from its log: the one that grew in this process.
func (f *persistentFixture) edgeLogUnchanged(t *testing.T, at string, view healView, ids [][]uint64, dists [][]float32) {
	t.Helper()
	f.covered(t, at)
	again := f.healView(t)
	require.Equal(t, view.posting, again.posting, "%s: the postings", at)
	require.Equal(t, view.edges, again.edges, "%s: the lists", at)
	require.Equal(t, view.dists, again.dists, "%s: the distances", at)
	// The answers, unless the graph over the centroids was built again: a
	// process that died after a split leaves it marked, and the index that
	// opens enters by other postings than the one that died did
	// (rebuildCentroidGraph). That is of the graph, whatever the lists.
	f.index.mu.RLock()
	rebuilt := f.index.g.recovered.GraphRebuilt
	f.index.mu.RUnlock()
	if rebuilt {
		t.Logf("%s: the graph over the centroids was built again, the answers are not compared", at)
	} else {
		gotIDs, gotDists := f.answersWithDists(t, 10)
		require.Equal(t, ids, gotIDs, "%s: the answers", at)
		require.Equal(t, dists, gotDists, "%s: the distances of the answers", at)
	}
	_, state, on := f.index.edgeLogCounts()
	require.True(t, on, "%s: the index keeps the log of its lists", at)
	require.Positive(t, state.Checkpoint, "%s: the index has a checkpoint", at)
	f.edgeLogNoRows(t, at)
}

// edgeLogNoRows checks that nothing of the lists went through the store: no
// posting has a dumped row of edges.
func (f *persistentFixture) edgeLogNoRows(t *testing.T, at string) {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	for p := range uint32(g.meta.Postings) {
		values, err := g.postings.Bucket.SetList(diskKey(p, diskBlockEdges))
		require.NoError(t, err)
		require.Empty(t, values, "%s: posting %d has a row of edges in the store", at, p)
	}
	require.False(t, g.meta.EdgesDumped, "%s: the meta says the rows of the store hold the lists", at)
}

// edgeLogFiles returns the names of the files of the log and of the
// checkpoints under the fixture's root, those half written among them.
func (f *persistentFixture) edgeLogFiles(t *testing.T) []string {
	t.Helper()
	var names []string
	require.NoError(t, filepath.WalkDir(f.root, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), "edges-") {
			names = append(names, entry.Name())
		}
		return nil
	}))
	return names
}

// Killed, with nothing flushed and nothing closed: the index that opens from
// the files as the process left them is the one it was after its last
// insert. Every list comes from the checkpoint and the log, in the order they
// were written, and none is repaired with a search. It goes on, and a second
// kill and a clean close leave it as it is each time.
func TestPersistentEdgeLogRecoversAfterKill(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// checkpoint is when the index writes a checkpoint besides the one it
		// starts its log with: never, in the middle of its growth, or last.
		checkpoint string
	}{
		{name: "the log since the first checkpoint"},
		{name: "a checkpoint in the middle of the growth", checkpoint: "middle"},
		{name: "a checkpoint and nothing after it", checkpoint: "last"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total = persistentBase + 520
			f := edgeLogFixture(t, total, nil)
			f.add(t, 0, persistentBase+160)
			if tt.checkpoint == "middle" {
				require.NoError(t, f.index.checkpointNow(ctx))
			}
			edgeLogChurn(t, f, persistentBase+160, persistentBase+400, 5)
			if tt.checkpoint == "last" {
				require.NoError(t, f.index.checkpointNow(ctx))
			}
			f.index.mu.RLock()
			splits, removed := f.index.g.meta.Splits, f.index.g.cleaned.Removed
			f.index.mu.RUnlock()
			require.Positive(t, splits, "the postings split")
			require.Positive(t, removed, "the cleanup took vectors out")
			f.covered(t, "grown")
			view := f.healView(t)
			ids, dists := f.answersWithDists(t, 10)

			c := f.crashed(t)
			c.edgeLogSame(t, "after the kill", view, ids, dists)

			edgeLogChurn(t, c, persistentBase+400, total, 3)
			view = c.healView(t)
			ids, dists = c.answersWithDists(t, 10)
			again := c.crashed(t)
			again.edgeLogSame(t, "after the second kill", view, ids, dists)
			again.restart(t)
			again.edgeLogSame(t, "closed in order after the second kill", view, ids, dists)
		})
	}
}

// Closed in order and opened again, the index is the one it was: every
// posting, list, distance and answer with its distance, nothing repaired, and
// no list written to the store, at the close or before it. A second close
// with nothing changed leaves it the same.
func TestPersistentEdgeLogReopensAsItWas(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// checkpoint tells whether a checkpoint is written before the close.
		checkpoint bool
	}{
		{name: "from the first checkpoint and the log"},
		{name: "from a checkpoint written before the close", checkpoint: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total = persistentBase + 400
			f := edgeLogFixture(t, total, nil)
			grownWithCleanup(t, f, total)
			if tt.checkpoint {
				require.NoError(t, f.index.checkpointNow(ctx))
			}
			f.covered(t, "grown")
			view := f.healView(t)
			ids, dists := f.answersWithDists(t, 10)
			stats, _, _ := f.index.edgeLogCounts()
			require.Positive(t, stats.Bytes, "the log of the lists was written to")

			f.restart(t)
			f.edgeLogSame(t, "opened again", view, ids, dists)
			dump, _, _ := f.dumpState(t)
			require.Zero(t, dump.Postings+dump.ClosePostings, "no posting is dumped to the store")

			f.restart(t)
			f.edgeLogSame(t, "opened again, with nothing changed", view, ids, dists)
			files := f.edgeLogFiles(t)
			require.Len(t, files, 2, "one checkpoint and one segment of the log: %v", files)
		})
	}
}

// A checkpoint that the process did not end: half written, written and not
// yet given its name, named and not yet the one of the index, or the one of
// the index with the files of the one before still there. The index that
// opens from the files as they were at that point is the one it was, from
// whichever checkpoint is whole and the log since it, with nothing repaired;
// it leaves no file of the checkpoint that did not end, writes its next one,
// and is killed again and comes back the same.
func TestPersistentEdgeLogCheckpointHalfWritten(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// point is where the process dies (PersistentConfig.edgeLogCrash), and
		// blocks, for a point that comes once a block, at which of them.
		point  string
		blocks int
		// done tells whether the checkpoint that was being written is the one
		// of the index that opens.
		done bool
	}{
		{name: "half written", point: "checkpoint block", blocks: 2},
		{name: "written, without its name", point: "checkpoint written"},
		{name: "named, and not the one of the index yet", point: "checkpoint renamed"},
		{name: "the one of the index, the one before still there", point: "checkpoint published", done: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total = persistentBase + 520
			var f *persistentFixture
			armed, copied := false, ""
			f = edgeLogFixture(t, total, func(cfg *PersistentConfig) {
				cfg.edgeLogCrash = func(point string, n int) {
					if !armed || copied != "" || point != tt.point || (tt.blocks > 0 && n != tt.blocks) {
						return
					}
					root := t.TempDir()
					require.NoError(t, os.CopyFS(root, os.DirFS(f.root)))
					copied = root
				}
			})
			f.add(t, 0, persistentBase+160)
			require.NoError(t, f.index.checkpointNow(ctx))
			edgeLogChurn(t, f, persistentBase+160, persistentBase+400, 5)
			_, before, _ := f.index.edgeLogCounts()
			view := f.healView(t)
			ids, dists := f.answersWithDists(t, 10)

			armed = true
			require.NoError(t, f.index.checkpointNow(ctx))
			armed = false
			require.NotEmpty(t, copied, "the checkpoint never reached %q", tt.point)
			_, after, _ := f.index.edgeLogCounts()
			require.Equal(t, before.Checkpoint+1, after.Checkpoint, "the checkpoint that was written is the next one")
			f.edgeLogUnchanged(t, "after the checkpoint, in the process that wrote it", view, ids, dists)

			c := f.openedFrom(t, copied)
			c.edgeLogSame(t, "after the kill", view, ids, dists)
			_, state, _ := c.index.edgeLogCounts()
			want := before.Checkpoint
			if tt.done {
				want = after.Checkpoint
			}
			require.Equal(t, want, state.Checkpoint, "the checkpoint the index opened from")
			for _, name := range c.edgeLogFiles(t) {
				require.NotContains(t, name, ".tmp", "a checkpoint that did not end is left: %s", name)
			}

			// It goes on: it writes the checkpoint again, grows, and is killed.
			require.NoError(t, c.index.checkpointNow(ctx))
			c.edgeLogSame(t, "after its next checkpoint", view, ids, dists)
			edgeLogChurn(t, c, persistentBase+400, total, 3)
			view = c.healView(t)
			ids, dists = c.answersWithDists(t, 10)
			again := c.crashed(t)
			again.edgeLogSame(t, "after the second kill", view, ids, dists)
			files := again.edgeLogFiles(t)
			require.Len(t, files, 2, "one checkpoint and one segment of the log: %v", files)
		})
	}
}

// A checkpoint is written next to the inserts, a posting at a time: the
// postings it has written already and those it has not yet change while it
// runs, with arrivals, inverse edges, splits, removals, merges that move
// members into postings written already, and doc ids given again. What the
// index opens with after a kill is the lists as they were at its last insert,
// whether the kill comes right after the checkpoint or after more inserts.
func TestPersistentEdgeLogCheckpointNextToInserts(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// more tells whether the index grows again after the checkpoint and
		// before the kill.
		more bool
	}{
		{name: "killed right after the checkpoint"},
		{name: "killed after more inserts", more: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total = persistentBase + 640
			var f *persistentFixture
			armed, steps := false, 0
			f = edgeLogFixture(t, total, func(cfg *PersistentConfig) {
				cfg.edgeLogCrash = func(point string, n int) {
					if !armed || point != "checkpoint block" {
						return
					}
					// Between two postings of the checkpoint, with nothing of
					// the index held: after its first posting, and after its
					// third.
					switch {
					case n == 1 && steps == 0:
						steps++
						edgeLogChurn(t, f, persistentBase+200, persistentBase+360, 2)
					case n == 3 && steps == 1:
						steps++
						edgeLogChurn(t, f, persistentBase+360, persistentBase+480, 4)
					}
				}
			})
			f.add(t, 0, persistentBase+200)
			armed = true
			require.NoError(t, f.index.checkpointNow(ctx))
			armed = false
			require.Equal(t, 2, steps, "the index changed twice while the checkpoint was written")
			if tt.more {
				edgeLogChurn(t, f, persistentBase+480, total, 6)
			}
			f.covered(t, "grown")
			view := f.healView(t)
			ids, dists := f.answersWithDists(t, 10)

			c := f.crashed(t)
			c.edgeLogSame(t, "after the kill", view, ids, dists)
			c.restart(t)
			c.edgeLogSame(t, "closed in order after the kill", view, ids, dists)
		})
	}
}

// A process that dies in the middle of a batch: with what the batch appended
// to the log of the lists in its file and its record not in the journal yet,
// the batch never happened, and what it left in the log is not read; with its
// record written, all of it did. Either way no list is repaired, and the
// index goes on over what the log holds.
func TestPersistentEdgeLogKilledInABatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// point is where the process dies at the end of the step
		// (growJournal.crash), and happened whether the batch is in the index
		// that opens.
		point    string
		happened bool
	}{
		{name: "the log written and no record", point: "before its record"},
		{name: "its record written", point: "after its record", happened: true},
		{name: "its record and its first write", point: "after a write", happened: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total = persistentBase + 360
			const first = persistentBase + 240
			// Nothing is owed in line and the batch is applied in one hold: it
			// is one step.
			f := edgeLogFixture(t, total, func(cfg *PersistentConfig) { cfg.noMaintenance, cfg.applyChunk = true, -1 })
			f.add(t, 0, first)
			require.NoError(t, f.index.Flush())
			before := f.healView(t)
			beforeIDs, beforeDists := f.answersWithDists(t, 10)
			batch := f.planned(t, first, first+40)

			copied := ""
			f.index.mu.Lock()
			g := f.index.g
			g.journal.crash = func(point string, _ int) {
				if copied != "" || point != tt.point {
					return
				}
				root := t.TempDir()
				require.NoError(t, os.CopyFS(root, os.DirFS(f.root)))
				copied = root
			}
			f.index.mu.Unlock()
			f.index.applyBatch(ctx, batch)
			f.index.mu.Lock()
			g.journal.crash = nil
			f.index.mu.Unlock()
			for _, e := range batch {
				require.NoError(t, e.err, "doc %d", e.id)
			}
			require.NotEmpty(t, copied, "the batch never reached %q", tt.point)
			view, ids, dists := before, beforeIDs, beforeDists
			if tt.happened {
				view = f.healView(t)
				ids, dists = f.answersWithDists(t, 10)
			}

			c := f.openedFrom(t, copied)
			for _, e := range batch {
				require.Equal(t, tt.happened, c.index.ContainsDoc(e.id), "doc %d", e.id)
			}
			c.edgeLogSame(t, "after the kill", view, ids, dists)

			// It goes on over the log as it is: what the batch that never
			// happened left in it is written over.
			c.add(t, first+40, total)
			view = c.healView(t)
			ids, dists = c.answersWithDists(t, 10)
			again := c.crashed(t)
			again.edgeLogSame(t, "after the second kill", view, ids, dists)
		})
	}
}

// An index that dumped its lists to the rows of its store, opened to keep
// their log instead: it reads the lists of its dump once, writes its first
// checkpoint before it takes an insert, and from then on is the index of the
// log. Opened again to dump to its rows, it trusts neither: every vector is
// repaired, and it goes on.
func TestPersistentEdgeLogFromADump(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 400
	f := dumpFixture(t, total, nil)
	f.add(t, 0, persistentBase+200)
	require.NoError(t, f.index.dumpNow(ctx))
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)
	f.close(t)

	f.cfg.rowDump = false
	f.open(t)
	_, load, _ := f.dumpState(t)
	require.Zero(t, load.Repaired, "the lists of the dump are read, with nothing to repair")
	_, state, on := f.index.edgeLogCounts()
	require.True(t, on, "the index keeps the log of its lists")
	require.Positive(t, state.Checkpoint, "the first checkpoint is written at the open")
	f.index.mu.RLock()
	require.False(t, f.index.g.meta.EdgesDumped, "the rows of the store are not the lists any more")
	f.index.mu.RUnlock()
	again := f.healView(t)
	require.Equal(t, view.edges, again.edges, "the lists")
	require.Equal(t, view.dists, again.dists, "the distances")
	gotIDs, gotDists := f.answersWithDists(t, 10)
	require.Equal(t, ids, gotIDs, "the answers")
	require.Equal(t, dists, gotDists, "the distances of the answers")

	f.add(t, persistentBase+200, persistentBase+300)
	view = f.healView(t)
	c := f.crashed(t)
	_, load, _ = c.dumpState(t)
	require.Zero(t, load.Repaired, "after a kill, the lists come from the checkpoint and the log")
	again = c.healView(t)
	require.Equal(t, view.edges, again.edges, "the lists after the kill")
	require.Equal(t, view.dists, again.dists, "the distances after the kill")

	c.close(t)
	c.cfg.rowDump = true
	c.open(t)
	c.covered(t, "opened to dump to its rows")
	_, load, _ = c.dumpState(t)
	c.index.mu.RLock()
	live := c.index.g.meta.Live
	c.index.mu.RUnlock()
	require.EqualValues(t, live, load.ListsLoaded+load.Repaired, "every live vector has a list, loaded or repaired")
	_, _, on = c.index.edgeLogCounts()
	require.False(t, on, "the index keeps no log of its lists")
	require.Empty(t, c.edgeLogFiles(t), "the files of the log are gone")
	c.add(t, persistentBase+300, total)
	c.covered(t, "grown, dumping to its rows")
}

// The switch to rows of an index that keeps the log of its lists: the rows of
// its store hold none of them until then, so the dump of the switch writes
// every posting, and the index in rows has every posting, list, distance and
// answer the index in memory had. The log ends there: its files go, and the
// index opens again as rows, after a kill as after a close.
func TestPersistentEdgeLogSwitchToRows(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 400
	f := edgeLogFixture(t, total, nil)
	grownWithCleanup(t, f, total)
	require.NoError(t, f.index.checkpointNow(ctx))
	// And changes the checkpoint does not have: vectors out, and their doc
	// ids given again.
	var gone []uint64
	for id := uint64(4); id < total; id += 9 {
		gone = append(gone, id)
	}
	require.NoError(t, f.index.Delete(gone...))
	require.NoError(t, f.index.clean(ctx))
	require.NoError(t, f.index.AddBatch(ctx, gone, near(f.vectors[5], len(gone), 13)))
	f.covered(t, "grown")
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)
	f.index.mu.RLock()
	postings := 0
	for _, b := range f.index.g.mem.blocks {
		if b != nil {
			postings++
		}
	}
	f.index.mu.RUnlock()

	stats, err := f.index.SwitchToRows(ctx)
	require.NoError(t, err)
	require.EqualValues(t, postings, stats.DumpPostings, "the dump of the switch writes every posting")
	same := func(t *testing.T, f *persistentFixture, at string) {
		t.Helper()
		require.False(t, f.isMem(t), "%s: the index is in rows", at)
		_, _, on := f.index.edgeLogCounts()
		require.False(t, on, "%s: no log of the lists is kept", at)
		require.Empty(t, f.edgeLogFiles(t), "%s: the files of the log are gone", at)
		f.covered(t, at)
		after := f.healView(t)
		require.Equal(t, view.posting, after.posting, "%s: the postings", at)
		require.Equal(t, view.edges, after.edges, "%s: the lists", at)
		require.Equal(t, view.dists, after.dists, "%s: the distances", at)
		gotIDs, gotDists := f.answersWithDists(t, 10)
		require.Equal(t, ids, gotIDs, "%s: the answers", at)
		require.Equal(t, dists, gotDists, "%s: the distances of the answers", at)
	}
	same(t, f, "switched")
	require.NoError(t, f.index.Flush())
	same(t, f.crashed(t), "killed after the switch")
	f.restart(t)
	same(t, f, "opened again")
}

// Under the race detector: checkpoints written one after another next to
// callers that insert at once and to searches. Each reads the postings with
// the index held for reading and starts and ends with it held for writing,
// between two batches. Killed after it, the index is the one it was.
func TestPersistentEdgeLogCheckpointsNextToCallers(t *testing.T) {
	t.Parallel()
	ctx := concurrentCtx()
	const total = persistentBase + 400
	f := memFixture(t, total, func(cfg *PersistentConfig) { cfg.noBackground = true })
	f.add(t, 0, persistentBase)
	var checkpoints atomic.Int64
	errs, watched := f.addConcurrently(ctx, persistentBase, total-40, 3, 5, func(stop *atomic.Bool) error {
		for !stop.Load() {
			if err := f.index.checkpointNow(ctx); err != nil {
				return err
			}
			checkpoints.Add(1)
			if _, _, err := f.index.SearchByVector(ctx, f.queries[0], 10, nil); err != nil {
				return err
			}
			time.Sleep(readerPause)
		}
		return nil
	})
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, watched)
	require.Positive(t, checkpoints.Load(), "checkpoints written next to the callers")
	f.add(t, total-40, total)
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)
	stats, state, on := f.index.edgeLogCounts()
	require.True(t, on)
	// The first one, of the open, and one for every time it was asked.
	require.EqualValues(t, state.Checkpoint, stats.Checkpoints, "every checkpoint that started ended")
	require.EqualValues(t, checkpoints.Load()+1, stats.Checkpoints)

	c := f.crashed(t)
	c.edgeLogSame(t, "after the kill", view, ids, dists)
}

// A log or a checkpoint that is not whole when the index opens: the end of
// the log that the system had not written yet when the machine went down, a
// file that is gone, a byte that changed. Nothing of it is trusted. The index
// opens all the same, with every list repaired with the search of the insert
// and every vector covered, leaves no file of the log it could not read,
// starts its log again with a checkpoint, and a kill after that loses
// nothing.
func TestPersistentEdgeLogDamaged(t *testing.T) {
	t.Parallel()
	cut := func(t *testing.T, path string) {
		t.Helper()
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Greater(t, info.Size(), int64(64), "%s holds something to cut", path)
		require.NoError(t, os.Truncate(path, info.Size()/2))
	}
	flip := func(t *testing.T, path string) {
		t.Helper()
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Greater(t, len(data), 64, "%s holds something to change", path)
		data[len(data)/2] ^= 0x40
		require.NoError(t, os.WriteFile(path, data, 0o644))
	}
	gone := func(t *testing.T, path string) {
		t.Helper()
		require.NoError(t, os.Remove(path))
	}
	tests := []struct {
		name string
		// ending is that of the file that is damaged, and damage what is done
		// to it.
		ending string
		damage func(t *testing.T, path string)
	}{
		{name: "the log cut short", ending: ".log", damage: cut},
		{name: "a byte of the log changed", ending: ".log", damage: flip},
		{name: "the log gone", ending: ".log", damage: gone},
		{name: "the checkpoint cut short", ending: ".ckpt", damage: cut},
		{name: "a byte of the checkpoint changed", ending: ".ckpt", damage: flip},
		{name: "the checkpoint gone", ending: ".ckpt", damage: gone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total = persistentBase + 520
			f := edgeLogFixture(t, total, nil)
			f.add(t, 0, persistentBase+160)
			require.NoError(t, f.index.checkpointNow(ctx))
			edgeLogChurn(t, f, persistentBase+160, persistentBase+400, 5)
			f.covered(t, "grown")
			f.index.mu.RLock()
			live := 0
			for _, in := range f.index.g.live {
				if in {
					live++
				}
			}
			f.index.mu.RUnlock()

			root := t.TempDir()
			require.NoError(t, os.CopyFS(root, os.DirFS(f.root)))
			var paths []string
			require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if !entry.IsDir() && strings.HasPrefix(entry.Name(), "edges-") && strings.HasSuffix(entry.Name(), tt.ending) {
					paths = append(paths, path)
				}
				return nil
			}))
			require.Len(t, paths, 1, "the file to damage: %v", paths)
			tt.damage(t, paths[0])

			c := f.openedFrom(t, root)
			_, load, _ := c.dumpState(t)
			require.False(t, load.Valid, "the lists are read from a log that is not whole")
			require.EqualValues(t, live, load.Repaired, "every vector is repaired with the search of the insert")
			c.covered(t, "opened from what was left")
			_, state, on := c.index.edgeLogCounts()
			require.True(t, on, "the index keeps the log of its lists again")
			require.Positive(t, state.Checkpoint, "the log starts again with a checkpoint")
			files := c.edgeLogFiles(t)
			require.Len(t, files, 2, "one checkpoint and one segment of the log, none of what could not be read: %v", files)
			c.edgeLogNoRows(t, "opened from what was left")
			found, _ := c.answersWithDists(t, 10)
			for q := range found {
				require.Len(t, found[q], 10, "the answers of query %d", q)
			}

			// It goes on, and a kill finds the log it started.
			edgeLogChurn(t, c, persistentBase+400, total, 3)
			view := c.healView(t)
			ids, dists := c.answersWithDists(t, 10)
			again := c.crashed(t)
			again.edgeLogSame(t, "after a kill of the index that started its log again", view, ids, dists)
		})
	}
}

// The checkpoints the index writes in the background, when the log since the
// last one is as long as it, next to everything: the inserts of several
// callers, searches, removals and the cleanup that merges postings. The
// index that settles is the one that opens after a close in order, and the
// one that opens after a kill, with nothing repaired either time.
func TestPersistentEdgeLogNextToEverything(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 400
	f := memFixture(t, total, func(cfg *PersistentConfig) {
		cfg.noBackground = false
		// A checkpoint every few kilobytes of log, looked for every few
		// milliseconds.
		cfg.edgeLogFloor, cfg.edgeLogCheckEvery = 4<<10, 5*time.Millisecond
	})
	f.add(t, 0, persistentBase)
	var searches atomic.Int64
	errs, watched := f.addConcurrently(ctx, persistentBase, total, 4, 20, func(stop *atomic.Bool) error {
		for !stop.Load() {
			for _, query := range f.queries[:4] {
				if _, _, err := f.index.SearchByVector(ctx, query, 10, nil); err != nil {
					return err
				}
				searches.Add(1)
			}
			var gone []uint64
			for id := uint64(searches.Load() % 7); id < persistentBase; id += 37 {
				if f.index.ContainsDoc(id) {
					gone = append(gone, id)
				}
			}
			if err := f.index.Delete(gone...); err != nil {
				return err
			}
			if err := f.index.clean(ctx); err != nil {
				return err
			}
		}
		return nil
	})
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, watched)
	require.Positive(t, searches.Load())
	require.NoError(t, f.index.Settle(ctx))
	stats, _, on := f.index.edgeLogCounts()
	require.True(t, on, "the index keeps the log of its lists")
	// The first one is of the open.
	require.Greater(t, stats.Checkpoints, int64(1), "checkpoints in the background")
	f.covered(t, "grown")
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)

	f.restart(t)
	f.edgeLogSame(t, "closed in order and opened again", view, ids, dists)

	// Killed: nobody writes to the files while they are copied, not whoever
	// writes the checkpoints in the background either.
	f.index.mu.RLock()
	g := f.index.g
	f.index.mu.RUnlock()
	g.ckptMu.Lock()
	f.index.writeMu.Lock()
	c := f.crashed(t)
	f.index.writeMu.Unlock()
	g.ckptMu.Unlock()
	c.edgeLogSame(t, "after the kill", view, ids, dists)
}

// An index that keeps the log of its lists and never dumped them to its rows
// keeps no list of the doc ids that left: no dump has anything of theirs to
// take out of the store, and nothing would let go of the list while the index
// dumps to no row. One that dumped to its rows before it kept the log keeps
// it, and the dump of its switch to rows takes their distances out.
func TestPersistentEdgeLogDocIDsGone(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		dumped bool
	}{
		{name: "an index that never dumped to its rows"},
		{name: "an index that dumped to its rows before", dumped: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total = persistentBase + 400
			const grown = persistentBase + 200
			var f *persistentFixture
			if tt.dumped {
				f = dumpFixture(t, total, nil)
				f.add(t, 0, grown)
				require.NoError(t, f.index.dumpNow(ctx))
				f.close(t)
				f.cfg.rowDump = false
				f.open(t)
			} else {
				f = edgeLogFixture(t, total, nil)
				f.add(t, 0, grown)
			}
			_, _, on := f.index.edgeLogCounts()
			require.True(t, on, "the index keeps the log of its lists")
			var gone []uint64
			for id := uint64(3); id < grown; id += 5 {
				gone = append(gone, id)
			}
			require.NoError(t, f.index.Delete(gone...))
			require.NoError(t, f.index.clean(ctx))
			f.index.mu.RLock()
			kept := len(f.index.g.mem.gone)
			f.index.mu.RUnlock()
			if tt.dumped {
				require.Equal(t, len(gone), kept, "the doc ids gone, for the dump that takes their distances out")
			} else {
				require.Zero(t, kept, "doc ids gone kept for a dump that has nothing of theirs to take out")
			}

			_, err := f.index.SwitchToRows(ctx)
			require.NoError(t, err)
			f.covered(t, "switched")
			f.index.mu.RLock()
			defer f.index.mu.RUnlock()
			g := f.index.g
			for _, id := range gone {
				value, err := g.dists.Bucket.Get(growDocKey(id))
				require.NoError(t, err)
				require.Nil(t, value, "the store has distances of doc %d, which left", id)
			}
			value, err := g.dists.Bucket.Get(growDocKey(0))
			require.NoError(t, err)
			require.NotNil(t, value, "the store has the distances of a doc that stayed")
		})
	}
}

// A switch to rows next to a checkpoint that is being written. The switch
// takes the files of the log away, and a checkpoint that got its name between
// the moment the switch listed them and the moment it removed them was left
// behind for good: an index in rows never looks for the files of a log again.
// The checkpoint ends first, and the switch after it leaves none.
func TestPersistentEdgeLogSwitchNextToACheckpoint(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 300
	var f *persistentFixture
	var armed atomic.Bool
	listed, release := make(chan struct{}), make(chan struct{})
	switched := make(chan error, 1)
	var start, list, free sync.Once
	f = edgeLogFixture(t, total, func(cfg *PersistentConfig) {
		cfg.edgeLogCrash = func(point string, _ int) {
			if !armed.Load() {
				return
			}
			switch point {
			case "checkpoint written":
				// Whole, under the name of one that has not ended. The switch
				// starts here, and the checkpoint goes on once the switch has
				// listed the files it will remove, or cannot get that far.
				start.Do(func() {
					enterrors.GoWrapper(func() {
						_, err := f.index.SwitchToRows(ctx)
						switched <- err
					}, f.index.logger)
					select {
					case <-listed:
					case <-time.After(500 * time.Millisecond):
					}
				})
			case "checkpoint renamed":
				free.Do(func() { close(release) })
			case "forget listed":
				list.Do(func() { close(listed) })
				<-release
			}
		}
	})
	f.add(t, 0, persistentBase+200)
	edgeLogChurn(t, f, persistentBase+200, total, 5)
	f.covered(t, "grown")
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)

	armed.Store(true)
	err := f.index.checkpointNow(ctx)
	require.NoError(t, <-switched, "the switch")
	armed.Store(false)
	if err != nil {
		require.ErrorIs(t, err, errDumpStopped, "a checkpoint the switch stopped")
	}
	require.False(t, f.isMem(t), "the index is in rows")
	require.Empty(t, f.edgeLogFiles(t), "files of the log left behind by the switch")
	f.covered(t, "switched")
	after := f.healView(t)
	require.Equal(t, view.posting, after.posting, "the postings")
	require.Equal(t, view.edges, after.edges, "the lists")
	require.Equal(t, view.dists, after.dists, "the distances")
	gotIDs, gotDists := f.answersWithDists(t, 10)
	require.Equal(t, ids, gotIDs, "the answers")
	require.Equal(t, dists, gotDists, "the distances of the answers")
}
