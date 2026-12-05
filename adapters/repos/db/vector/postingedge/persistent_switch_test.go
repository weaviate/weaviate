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
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// The switch of an index in memory to rows (persistent_switch.go,
// memedges-diag/design-switch.md, section 7).

// switched switches the fixture's index to rows, and checks that it is the
// index in rows next to its members of version growFormatRowsDumped: no list
// in memory, nothing of the dump, the buckets of the rows, and a row of edges
// for every live posting and none for a retired one (the dump took them out).
func (f *persistentFixture) switched(t *testing.T) growSwitchStats {
	t.Helper()
	stats, err := f.index.switchToRows(persistentCtx())
	require.NoError(t, err)
	f.isRows(t, "switched", true)
	return stats
}

// isRows checks that the fixture's index is in rows, switched from memory,
// with one row of edges for every live posting. justSwitched checks too that
// no retired posting has one: a posting the rows retire later keeps its row
// until a compaction skips it (dropRow, skipKey).
func (f *persistentFixture) isRows(t *testing.T, at string, justSwitched bool) {
	t.Helper()
	f.index.writeMu.Lock()
	defer f.index.writeMu.Unlock()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	require.Nil(t, g.mem, "%s: no list in memory", at)
	require.Equal(t, growFormatRowsDumped, g.meta.Version, at)
	require.False(t, g.meta.MemEdges, at)
	require.False(t, g.meta.EdgesDumped, at)
	require.Equal(t, DefaultConsolidate, g.meta.Consolidate, at)
	require.True(t, g.meta.RowsWithMembers, at)
	require.Nil(t, g.dumpDists, at)
	require.NotNil(t, g.dists, at)
	require.NotNil(t, g.waiting, "%s: the bucket of what waits", at)
	require.NotNil(t, g.pending, at)
	_, rows := g.edgeStore.(growRows)
	require.True(t, rows, at)
	require.Positive(t, g.pendingBudget, "%s: the budget of what waits, as the rows have it", at)
	for p := range uint32(g.meta.Postings) {
		values, err := g.postings.Bucket.SetList(diskKey(p, diskBlockEdges))
		require.NoError(t, err)
		if g.retired[p] {
			if justSwitched {
				require.Empty(t, values, "%s: retired posting %d has a row of edges", at, p)
			}
			continue
		}
		require.Len(t, values, 1, "%s: the row of edges of posting %d", at, p)
	}
}

// openedFrom opens, as the fixture's index, a copy of its files made into
// root, as copiedWith does.
func (f *persistentFixture) openedFrom(t *testing.T, root string) *persistentFixture {
	t.Helper()
	c := &persistentFixture{
		root: root, cfg: f.cfg, uc: f.uc, vectors: f.vectors, normalized: f.normalized, queries: f.queries,
		provider: f.provider,
	}
	c.cfg.RootPath = root
	c.cfg.switchHook = nil
	c.cfg.edgeLogCrash = nil
	c.open(t)
	t.Cleanup(func() {
		if c.index != nil {
			c.close(t)
		}
	})
	return c
}

// One caller, the switch next to nothing: the index in rows has every
// posting, every list and every distance the index in memory had, and gives
// every answer, with its distance, as it did. The index had grown through
// splits, a cleanup that took vectors out and merged postings, and doc ids
// given again, with postings dirty since their last dump: the final dump
// writes them.
func TestPersistentSwitchSameAnswers(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 400
	f := dumpFixture(t, total, nil)
	grownWithCleanup(t, f, total)
	f.covered(t, "grown")
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)
	_, _, dirty := f.dumpState(t)
	require.Positive(t, dirty, "postings dirty before the switch")
	released := f.index.memHeap().Mem

	stats := f.switched(t)
	require.Positive(t, stats.DumpPostings, "the final dump wrote the dirty postings")
	require.EqualValues(t, 1, stats.DumpRounds, "one round of the final dump")
	require.Equal(t, released.CodeBytes+released.ListBytes+released.MemberBytes+released.PlaceBytes, stats.Released)
	require.Zero(t, f.index.memHeap().Mem.CodeBytes, "the lists in memory let go")
	_, _, on := f.index.dumpCounts()
	require.False(t, on, "nothing dumps any more")

	f.covered(t, "switched")
	after := f.healView(t)
	require.Equal(t, view.posting, after.posting, "the postings")
	require.Equal(t, view.edges, after.edges, "the lists")
	require.Equal(t, view.dists, after.dists, "the distances")
	gotIDs, gotDists := f.answersWithDists(t, 10)
	require.Equal(t, ids, gotIDs, "the answers")
	require.Equal(t, dists, gotDists, "the distances of the answers")
}

// After the switch the index is the index in rows with the insert of always:
// inserts with their splits and the rows they consolidate, deletes and a
// pass of the cleanup over lists whose distances the dump wrote. Closed and
// opened again it opens as rows, of version growFormatRowsDumped, with
// nothing to repair and nothing of a dump to read, and is the index it was;
// and it takes more inserts after it.
func TestPersistentSwitchThenGrows(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 500
	f := dumpFixture(t, total, nil)
	f.add(t, 0, persistentBase+150)
	f.switched(t)
	f.index.mu.RLock()
	splits := f.index.g.meta.Splits
	f.index.mu.RUnlock()

	f.add(t, persistentBase+150, persistentBase+400)
	var gone []uint64
	for id := uint64(5); id < persistentBase+150; id += 11 {
		gone = append(gone, id)
	}
	require.NoError(t, f.index.Delete(gone...))
	require.NoError(t, f.index.clean(ctx))
	f.covered(t, "grown in rows")
	f.index.mu.RLock()
	g := f.index.g
	require.Greater(t, g.meta.Splits, splits, "the postings split in rows")
	require.Positive(t, g.stats.RowWrites.N, "rows of edges written whole in rows")
	require.Positive(t, g.cleaned.Removed, "the cleanup took vectors out")
	f.index.mu.RUnlock()
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)

	f.restart(t)
	f.isRows(t, "opened again", false)
	_, _, on := f.index.dumpCounts()
	require.False(t, on, "opened as rows: no dump read, nothing repaired")
	f.covered(t, "opened again")
	again := f.healView(t)
	require.Equal(t, view.edges, again.edges, "the lists")
	require.Equal(t, view.dists, again.dists, "the distances")
	gotIDs, gotDists := f.answersWithDists(t, 10)
	require.Equal(t, ids, gotIDs, "the answers")
	require.Equal(t, dists, gotDists, "the distances of the answers")

	f.add(t, persistentBase+400, total)
	f.covered(t, "grown after the reopen")
	held := func(id uint64) bool { return !slices.Contains(gone, id) }
	require.Greater(t, f.recall(t, total, 10, held), 0.85)
}

// A switch with nothing dumped yet: an index that dumps only at close, its
// base and every insert since in memory alone. The final dump writes every
// posting, and the index in rows is the index it was.
func TestPersistentSwitchAllDirty(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 250
	f := dumpFixture(t, total, func(cfg *PersistentConfig) { cfg.dumpEvery = -1 })
	f.add(t, 0, total)
	stats0, _, dirty := f.dumpState(t)
	require.Zero(t, stats0.Rounds, "nothing dumped")
	require.Positive(t, dirty)
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)
	f.index.mu.RLock()
	live := 0
	for p, retired := range f.index.g.retired {
		if !retired && f.index.g.size[p] > 0 {
			live++
		}
	}
	f.index.mu.RUnlock()

	stats := f.switched(t)
	require.EqualValues(t, live, stats.DumpPostings, "every live posting dumped by the switch")
	f.covered(t, "switched")
	after := f.healView(t)
	require.Equal(t, view.edges, after.edges)
	require.Equal(t, view.dists, after.dists)
	gotIDs, gotDists := f.answersWithDists(t, 10)
	require.Equal(t, ids, gotIDs)
	require.Equal(t, dists, gotDists)
}

// A process that dies during the switch, as its files are at each step: the
// final dump written and the meta not (dumped), the meta of memory written
// with every list dumped (synced), and the meta of rows written (turned).
// Before the turn the index opens in memory from its dump, with nothing to
// repair once the meta says every list is dumped; after it, in rows. Every
// copy is the index it was, with every answer.
func TestPersistentSwitchCrash(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 300
	var mu sync.Mutex
	copies := map[string]string{}
	var src string
	f := dumpFixture(t, total, func(cfg *PersistentConfig) {
		cfg.switchHook = func(step string) error {
			if step == "waited" {
				return nil
			}
			root, err := os.MkdirTemp(os.TempDir(), "switch-crash-")
			if err != nil {
				return err
			}
			if err := os.CopyFS(root, os.DirFS(src)); err != nil {
				return err
			}
			mu.Lock()
			copies[step] = root
			mu.Unlock()
			return nil
		}
	})
	src = f.root
	t.Cleanup(func() {
		for _, root := range copies {
			_ = os.RemoveAll(root)
		}
	})
	f.add(t, 0, persistentBase+150)
	require.NoError(t, f.index.dumpNow(persistentCtx()))
	require.NoError(t, f.index.Flush())
	// Postings dirty since the last dump, and the meta of the last sync says
	// the lists are dumped: the copy of the dumped step reads that dump with
	// the rows the final one wrote over it.
	f.add(t, persistentBase+150, total)
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)
	f.switched(t)
	require.Len(t, copies, 3, "a copy at each step")

	for _, step := range []string{"dumped", "synced", "turned"} {
		c := f.openedFrom(t, copies[step])
		c.covered(t, step)
		mem, _ := c.memLayout(t)
		require.Equal(t, step != "turned", mem, "%s: in memory before the turn, in rows after it", step)
		if mem {
			_, load, _ := c.dumpState(t)
			require.True(t, load.Valid, step)
			c.index.mu.RLock()
			live := c.index.g.meta.Live
			c.index.mu.RUnlock()
			require.EqualValues(t, live, load.ListsLoaded+load.Repaired, "%s: every live vector has its list", step)
			if step == "synced" {
				require.Zero(t, load.Repaired, "%s: nothing to repair", step)
			}
		} else {
			c.isRows(t, step, true)
		}
		if step != "dumped" {
			again := c.healView(t)
			require.Equal(t, view.edges, again.edges, "%s: the lists", step)
			require.Equal(t, view.dists, again.dists, "%s: the distances", step)
			gotIDs, gotDists := c.answersWithDists(t, 10)
			require.Equal(t, ids, gotIDs, "%s: the answers", step)
			require.Equal(t, dists, gotDists, "%s: the distances of the answers", step)
		} else {
			require.Greater(t, c.recall(t, total, 10, nil), 0.85, step)
		}
		// And it switches, if it is in memory, and closes.
		if mem {
			c.switched(t)
		}
		c.close(t)
	}
}

// What does not switch is refused, and left as it was: an index in rows, one
// that heals by blocks, one in pages, one with no base, one with a pass of
// the cleanup on, and one closed.
func TestPersistentSwitchRefused(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 150
	refused := func(t *testing.T, f *persistentFixture, why string) {
		t.Helper()
		_, err := f.index.switchToRows(ctx)
		require.ErrorIs(t, err, errSwitchRefused)
		require.ErrorContains(t, err, why)
	}

	t.Run("rows", func(t *testing.T) {
		t.Parallel()
		f := newPersistentFixtureWith(t, total, nil)
		f.add(t, 0, total)
		refused(t, f, "in rows already")
		f.covered(t, "refused")
	})
	t.Run("healing", func(t *testing.T) {
		t.Parallel()
		f := memHealFixture(t, total, healConfig{}, nil)
		f.add(t, 0, total)
		refused(t, f, "heals by blocks")
		mem, byPosting := f.memLayout(t)
		require.True(t, mem)
		require.False(t, byPosting)
	})
	t.Run("pages", func(t *testing.T) {
		t.Parallel()
		f := memFixture(t, total, func(cfg *PersistentConfig) { cfg.memPages = true })
		f.add(t, 0, total)
		refused(t, f, "pages")
		require.True(t, f.isMem(t))
	})
	t.Run("no base", func(t *testing.T) {
		t.Parallel()
		f := memFixture(t, total, nil)
		f.add(t, 0, persistentBase/2)
		refused(t, f, "no base")
	})
	t.Run("a pass of the cleanup on", func(t *testing.T) {
		t.Parallel()
		f := dumpFixture(t, total, func(cfg *PersistentConfig) { cfg.noMaintenance = true })
		f.add(t, 0, total)
		var gone []uint64
		for id := uint64(0); id < total; id += 3 {
			gone = append(gone, id)
		}
		require.NoError(t, f.index.Delete(gone...))
		p := f.index
		step := func() (bool, error) {
			p.writeMu.Lock()
			defer p.writeMu.Unlock()
			return p.cleanStep(ctx, false)
		}
		on, err := step()
		require.NoError(t, err)
		require.True(t, on, "a pass on after its first step")
		refused(t, f, "cleanup")
		require.True(t, f.isMem(t))
		require.NoError(t, p.clean(ctx))
		f.switched(t)
		f.covered(t, "switched once the pass ended")
	})
	t.Run("closed", func(t *testing.T) {
		t.Parallel()
		f := dumpFixture(t, total, nil)
		f.add(t, 0, total)
		index := f.index
		f.close(t)
		_, err := index.switchToRows(ctx)
		require.ErrorIs(t, err, errSwitchRefused)
	})
}

// A binary of before reads version 1 alone (growRowsVersions): it refuses a
// switched index at open, as it refuses a version it does not know, rather
// than open it and fail at the first insert on a value of the dump. This
// binary opens it. Not parallel: the readers of the other tests read
// growRowsVersions.
func TestPersistentSwitchedRefusedByAReaderOfBefore(t *testing.T) {
	const total = persistentBase + 100
	f := dumpFixture(t, total, nil)
	f.add(t, 0, total)
	f.switched(t)
	f.close(t)

	was := growRowsVersions
	growRowsVersions = []int{growFormatVersion}
	t.Cleanup(func() { growRowsVersions = was })
	store, err := lsmkv.New(filepath.Join(f.root, "lsm"), f.root, testLogger(), nil, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop())
	require.NoError(t, err)
	_, err = Open(f.cfg, f.uc, store)
	require.ErrorContains(t, err, "format version 3, this reader reads [1]")
	require.NoError(t, store.Shutdown(context.Background()))

	growRowsVersions = was
	f.open(t)
	f.isRows(t, "opened by this reader", true)
	f.covered(t, "opened by this reader")
}

// The switch next to everything, under the race detector: callers that insert,
// searches, and the dump in the background every few milliseconds. The switch
// starts next to the inserts of a first part, and the searches go on through
// it; the inserts of a second part go in rows. Nothing fails, the index is
// whole, and it opens again as rows.
func TestPersistentSwitchNextToEverything(t *testing.T) {
	t.Parallel()
	ctx := concurrentCtx()
	const (
		mid   = persistentBase + 300
		total = persistentBase + 600
	)
	f := memFixture(t, total, func(cfg *PersistentConfig) {
		cfg.noBackground, cfg.rowDump = false, true
		cfg.dumpEvery = 5 * time.Millisecond
	})
	f.add(t, 0, persistentBase)
	var searches atomic.Int64
	search := func(stop *atomic.Bool) error {
		for !stop.Load() {
			for _, query := range f.queries[:4] {
				if _, _, err := f.index.SearchByVector(ctx, query, 10, nil); err != nil {
					return errors.Wrap(err, "search")
				}
				searches.Add(1)
			}
			time.Sleep(readerPause)
		}
		return nil
	}
	// A searcher of its own, through all of it.
	var stopSearching atomic.Bool
	searched := make(chan error, 1)
	enterrors.GoWrapper(func() { searched <- search(&stopSearching) }, testLogger())

	var stats growSwitchStats
	errs, watched := f.addConcurrently(ctx, persistentBase, mid, 4, 5, func(stop *atomic.Bool) error {
		var err error
		if stats, err = f.index.switchToRows(ctx); err != nil {
			return errors.Wrap(err, "switch")
		}
		return search(stop)
	})
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, watched)
	t.Logf("the switch: final dump of %d postings in %s, the turn in %s after %s waiting for it; %s in all",
		stats.DumpPostings, stats.DumpTime, stats.Turn, stats.TurnWait, stats.Total)
	f.isRows(t, "switched next to the inserts", false)
	before := searches.Load()
	errs, watched = f.addConcurrently(ctx, mid, total, 4, 5, search)
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, watched)
	stopSearching.Store(true)
	require.NoError(t, <-searched)
	require.Greater(t, searches.Load(), before, "searches in rows")
	require.NoError(t, f.index.Settle(ctx))
	f.isRows(t, "after the inserts", false)
	f.covered(t, "after the inserts")
	f.index.mu.RLock()
	live := f.index.g.meta.Live
	f.index.mu.RUnlock()
	require.Equal(t, total, live, "every insert in")
	require.Greater(t, f.recall(t, total, 10, nil), 0.85)
	f.restart(t)
	f.isRows(t, "opened again", false)
	f.covered(t, "opened again")
}

// The dump in the background looks at how many postings are dirty with the
// index held for reading, and the other dumps, that of a backup (dumpNow) and
// the final one of a switch, clear the postings they write with the index
// held for reading too: the count is read and written at once. Under the
// race detector, a dump in the background every millisecond next to dumps of
// a backup, with inserts, and then next to a switch.
func TestPersistentDumpLoopNextToOtherDumps(t *testing.T) {
	t.Parallel()
	ctx := concurrentCtx()
	const total = persistentBase + 300
	f := memFixture(t, total, func(cfg *PersistentConfig) {
		cfg.noBackground, cfg.rowDump = false, true
		cfg.dumpEvery = time.Millisecond
	})
	f.add(t, 0, persistentBase)
	var backups atomic.Int64
	errs, watched := f.addConcurrently(ctx, persistentBase, total-40, 2, 5, func(stop *atomic.Bool) error {
		for !stop.Load() {
			if err := f.index.dumpNow(ctx); err != nil {
				return err
			}
			backups.Add(1)
			time.Sleep(readerPause)
		}
		return nil
	})
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, watched)
	require.Positive(t, backups.Load())
	// Postings dirty again, and the switch dumps them next to the dump in the
	// background.
	f.add(t, total-40, total)
	_, err := f.index.switchToRows(ctx)
	require.NoError(t, err)
	f.isRows(t, "switched", false)
	f.covered(t, "switched")
}

// A switch that stops at one of its steps leaves the index in memory, and a
// switch after it goes through: whatever the first one opened or wrote, the
// second takes it as it is.
func TestPersistentSwitchAgainAfterAStop(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 150
	for _, at := range []string{"waited", "dumped", "synced"} {
		t.Run(at, func(t *testing.T) {
			t.Parallel()
			var stopAt atomic.Value
			stopAt.Store(at)
			f := dumpFixture(t, total, func(cfg *PersistentConfig) {
				cfg.switchHook = func(step string) error {
					if step == stopAt.Load() {
						return errors.Errorf("stopped at %s", step)
					}
					return nil
				}
			})
			f.add(t, 0, total)
			ids, dists := f.answersWithDists(t, 10)
			_, err := f.index.switchToRows(persistentCtx())
			require.ErrorContains(t, err, "stopped at "+at)
			require.True(t, f.isMem(t), "still in memory")
			f.covered(t, "stopped")

			stopAt.Store("")
			f.switched(t)
			gotIDs, gotDists := f.answersWithDists(t, 10)
			require.Equal(t, ids, gotIDs)
			require.Equal(t, dists, gotDists)
			f.restart(t)
			f.isRows(t, "opened again", false)
		})
	}
}
