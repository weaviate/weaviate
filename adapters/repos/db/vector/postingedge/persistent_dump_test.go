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
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

// dumpFixture is an index in memory laid out by posting, with the insert of
// always: the control, whose lists are dumped to the rows of its store
// (grow_dump.go, rowDump). Nothing runs in the background unless change says
// so: the tests dump themselves.
func dumpFixture(t *testing.T, n int, change func(cfg *PersistentConfig)) *persistentFixture {
	t.Helper()
	return memFixture(t, n, func(cfg *PersistentConfig) {
		cfg.noBackground, cfg.rowDump = true, true
		if change != nil {
			change(cfg)
		}
	})
}

// dumpState is what the fixture's index read of its dump when it opened, the
// counts of its dumps, and how many postings are dirty.
func (f *persistentFixture) dumpState(t *testing.T) (growDumpStats, growDumpLoad, int) {
	t.Helper()
	stats, load, on := f.index.dumpCounts()
	require.True(t, on, "the index dumps its lists")
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	return stats, load, int(f.index.g.mem.dirtyN.Load())
}

// dumped checks that what the store holds of the dump is the index as it is,
// with no posting dirty: the row of edges of every live posting and the value
// of distances of every member as the dump encodes them now, and no row of
// edges for a retired posting.
func (f *persistentFixture) dumped(t *testing.T, at string) {
	t.Helper()
	f.index.writeMu.Lock()
	defer f.index.writeMu.Unlock()
	f.index.mu.Lock()
	defer f.index.mu.Unlock()
	g := f.index.g
	m := g.mem
	require.Zero(t, m.dirtyN.Load(), "%s: dirty postings", at)
	for p := range uint32(g.meta.Postings) {
		values, err := g.postings.Bucket.SetList(diskKey(p, diskBlockEdges))
		require.NoError(t, err)
		if g.retired[p] {
			require.Empty(t, values, "%s: retired posting %d has a dumped row of edges", at, p)
			continue
		}
		row, dists, err := m.blocks[p].dumpRows(m.codeWords, g.tagOf)
		require.NoError(t, err)
		require.Equal(t, [][]byte{row}, values, "%s: the dumped row of edges of posting %d", at, p)
		for i, docID := range m.blocks[p].docIDs {
			value, err := g.dumpDists.Get(growDocKey(docID))
			require.NoError(t, err)
			require.Equal(t, dists[i], value, "%s: the dumped distances of doc %d", at, docID)
		}
	}
}

// grownWithCleanup grows the fixture's index to total, with a cleanup that
// takes every 7th vector out and merges postings in the middle, and the doc
// ids it freed given to other vectors: splits, merges, removals and doc ids
// reused, all in memory.
func grownWithCleanup(t *testing.T, f *persistentFixture, total int) {
	t.Helper()
	ctx := persistentCtx()
	f.add(t, 0, total-80)
	var gone []uint64
	for id := uint64(0); id < uint64(total-80); id += 7 {
		gone = append(gone, id)
	}
	require.NoError(t, f.index.Delete(gone...))
	require.NoError(t, f.index.clean(ctx))
	require.NoError(t, f.index.AddBatch(ctx, gone, near(f.vectors[3], len(gone), 11)))
	f.add(t, total-80, total)
	f.index.mu.RLock()
	g := f.index.g
	splits, removed := g.meta.Splits, g.cleaned.Removed
	f.index.mu.RUnlock()
	require.Positive(t, splits, "the postings split")
	require.Positive(t, removed, "the cleanup took vectors out")
}

// The user's order of 4 December, the dump of the lists of the index in
// memory: closed in order and opened again, the index is the one it was, with
// nothing to rebuild. Every posting, list, distance and answer, with its
// distance, the same, every list loaded from the dump and none dropped or
// repaired, and what the store holds of the dump the index as it is. A second
// close with nothing changed dumps nothing.
func TestPersistentDumpReopensAsItWas(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 400
	f := dumpFixture(t, total, nil)
	grownWithCleanup(t, f, total)
	f.covered(t, "grown")
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)
	_, _, dirty := f.dumpState(t)
	require.Positive(t, dirty, "postings dirty before the close")

	f.restart(t)
	f.covered(t, "opened again")
	stats, load, dirty := f.dumpState(t)
	require.True(t, load.Valid, "the dump is read")
	require.Zero(t, load.ListsDropped(), "lists dropped")
	require.Zero(t, load.EdgesNotLive+load.EdgesStale, "edges dropped")
	require.Zero(t, load.Repaired, "vectors repaired")
	require.Zero(t, load.RowsInvalid)
	require.Zero(t, dirty, "postings dirty after the open")
	require.Zero(t, stats.Rounds, "nothing dumped since the open")
	f.index.mu.RLock()
	live := f.index.g.meta.Live
	require.True(t, f.index.g.meta.EdgesDumped)
	f.index.mu.RUnlock()
	require.EqualValues(t, live, load.ListsLoaded, "every list loaded")
	again := f.healView(t)
	require.Equal(t, view.posting, again.posting, "the postings")
	require.Equal(t, view.edges, again.edges, "the lists")
	require.Equal(t, view.dists, again.dists, "the distances")
	gotIDs, gotDists := f.answersWithDists(t, 10)
	require.Equal(t, ids, gotIDs, "the answers")
	require.Equal(t, dists, gotDists, "the distances of the answers")
	f.dumped(t, "opened again")

	f.restart(t)
	stats, load, _ = f.dumpState(t)
	require.Zero(t, load.Repaired)
	require.Equal(t, view.edges, f.healView(t).edges, "the lists, after a second close")
	f.index.mu.RLock()
	closeDump := f.index.g.dump
	f.index.mu.RUnlock()
	require.Zero(t, stats.Postings+closeDump.ClosePostings, "a close with nothing changed dumps nothing")
}

// A crash between two dumps: the index is left as its files are at that
// moment, with no close, and opened from a copy of them. What arrived after
// the dump of its posting has no list in the dump, nor has a vector of a
// posting split since; they are repaired with the search of the insert, and
// the lists of the old vectors that changed since come back as they were
// dumped. Every live vector has its list, loaded or repaired, no edge leads
// to a vector that is not live, the index is whole as its rows hold it
// (checkCoverage, checkMem, checkBlocks), it searches as well, and it goes
// on: it takes more vectors, and a clean close and open give it back as it
// is.
func TestPersistentDumpCrashRepairs(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 500
	f := dumpFixture(t, total, nil)
	f.add(t, 0, persistentBase+200)
	require.NoError(t, f.index.dumpNow(ctx))
	f.dumped(t, "dumped")
	stats, _, _ := f.dumpState(t)
	require.Positive(t, stats.Postings, "postings dumped")
	// Arrivals since the dump, which change old lists with their inverse
	// edges, and split postings.
	f.add(t, persistentBase+200, persistentBase+400)
	_, _, dirty := f.dumpState(t)
	require.Positive(t, dirty)
	require.NoError(t, f.index.Flush())

	c := f.copiedWith(t, func(*PersistentConfig) {})
	c.covered(t, "after the crash")
	_, load, _ := c.dumpState(t)
	require.True(t, load.Valid)
	c.index.mu.RLock()
	live := c.index.g.meta.Live
	c.index.mu.RUnlock()
	require.Equal(t, persistentBase+400, live, "every vector of a call that ended")
	require.GreaterOrEqual(t, load.Repaired, int64(200), "the arrivals since the dump repaired")
	require.EqualValues(t, live, load.ListsLoaded+load.Repaired, "every live vector has a list, loaded or repaired")
	recall := c.recall(t, persistentBase+400, 10, nil)
	require.Greater(t, recall, 0.85, "the recall after the repair")
	t.Logf("after the crash: %d lists loaded, %d dropped, %d edges dropped, %d repaired in %s; recall %.3f",
		load.ListsLoaded, load.ListsDropped(), load.EdgesNotLive+load.EdgesStale, load.Repaired, load.RepairTime, recall)

	c.add(t, persistentBase+400, total)
	c.covered(t, "grown after the crash")
	view := c.healView(t)
	ids, dists := c.answersWithDists(t, 10)
	c.restart(t)
	_, load, _ = c.dumpState(t)
	require.Zero(t, load.Repaired, "nothing to repair after a clean close")
	require.Equal(t, view.edges, c.healView(t).edges)
	require.Equal(t, view.dists, c.healView(t).dists)
	gotIDs, gotDists := c.answersWithDists(t, 10)
	require.Equal(t, ids, gotIDs)
	require.Equal(t, dists, gotDists)
}

// A doc id given to another vector after the dump, and a crash before the
// next: the list the dump holds of the vector that had it is not applied to
// the new one, which is repaired, and the edges other dumped lists hold to
// the old vector are dropped (their tags are of its routing code), not taken
// as edges to the new one.
func TestPersistentDumpReusedDocID(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 300
	f := dumpFixture(t, total+40, nil)
	f.add(t, 0, total)
	require.NoError(t, f.index.dumpNow(ctx))
	f.dumped(t, "dumped")
	// The vectors that most lists lead to, taken out and given again.
	f.index.mu.RLock()
	g := f.index.g
	in := make([]int, len(g.live))
	for _, b := range g.mem.blocks {
		if b == nil {
			continue
		}
		for i := range b.docIDs {
			list, _ := b.list(i)
			for _, u := range list {
				in[u]++
			}
		}
	}
	f.index.mu.RUnlock()
	var reused []uint64
	for id := uint64(persistentBase); id < total && len(reused) < 12; id++ {
		if in[id] >= 3 {
			reused = append(reused, id)
		}
	}
	require.Len(t, reused, 12)
	require.NoError(t, f.index.Delete(reused...))
	require.NoError(t, f.index.clean(ctx))
	require.NoError(t, f.index.AddBatch(ctx, reused, f.vectors[total:total+len(reused)]))
	require.NoError(t, f.index.Flush())

	c := f.copiedWith(t, func(*PersistentConfig) {})
	c.covered(t, "after the crash")
	_, load, _ := c.dumpState(t)
	require.GreaterOrEqual(t, load.BadOwner+load.NotMember, int64(len(reused)),
		"the dumped lists of the doc ids given again, not applied")
	require.Positive(t, load.EdgesStale, "edges to the vectors that had the doc ids, dropped")
	c.index.mu.RLock()
	cg := c.index.g
	for _, docID := range reused {
		require.True(t, cg.live[docID])
		require.Contains(t, load.repairedDocs(), uint32(docID), "doc %d, given again, repaired", docID)
	}
	c.index.mu.RUnlock()
}

// What a backup is prepared with: the index dumps its dirty postings before
// it refuses the backup, which this branch does not support.
func TestPersistentDumpBeforeBackup(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 150
	f := dumpFixture(t, total, nil)
	f.add(t, 0, total)
	_, _, dirty := f.dumpState(t)
	require.Positive(t, dirty)
	err := f.index.PrepareForBackup(persistentCtx())
	require.ErrorIs(t, err, ErrNotSupported)
	stats, _, dirty := f.dumpState(t)
	require.Zero(t, dirty, "dumped before the refusal")
	require.EqualValues(t, 1, stats.Dumps)
	f.dumped(t, "prepared for a backup")
}

// The dump in the background, every few milliseconds, next to inserts from
// several callers, searches, the splits they bring and passes of the
// cleanup, under the race detector: the index stays whole, the dump ends
// when the index closes, and the index opens again as it closed.
func TestPersistentDumpNextToEverything(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 400
	f := memFixture(t, total, func(cfg *PersistentConfig) {
		cfg.noBackground, cfg.rowDump = false, true
		cfg.dumpEvery = 5 * time.Millisecond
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
				return errors.Wrap(err, "delete")
			}
			if err := f.index.clean(ctx); err != nil {
				return errors.Wrap(err, "clean")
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
	stats, _, _ := f.dumpState(t)
	require.Greater(t, stats.Rounds, int64(1), "dumps in the background")
	f.covered(t, "grown")
	view := f.healView(t)
	f.restart(t)
	_, load, _ := f.dumpState(t)
	require.Zero(t, load.Repaired)
	require.Equal(t, view.edges, f.healView(t).edges)
	require.Equal(t, view.dists, f.healView(t).dists)
	f.covered(t, "opened again")
}

// repairedDocs is for the tests: the doc ids the open listed to repair.
func (l growDumpLoad) repairedDocs() []uint32 { return l.repair }

// A value of distances of another dump than the row of edges, with the same
// degree, as a crash between the two writes of a posting may leave, or a list
// whose edge changed and kept its degree: its owner hash, of the list too, is
// not that of the row, and the list is not taken with the distances of
// another. The vector is repaired.
func TestPersistentDumpSkewedDistances(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 200
	f := dumpFixture(t, total, nil)
	f.add(t, 0, total)
	require.NoError(t, f.index.dumpNow(ctx))
	// Two vectors of one posting with lists of the same degree: the value of
	// the one put under the other.
	f.index.mu.RLock()
	g := f.index.g
	var d, e uint64
	found := false
	for _, b := range g.mem.blocks {
		if b == nil || found {
			continue
		}
		for i := range b.docIDs {
			for j := i + 1; j < len(b.docIDs) && !found; j++ {
				li, _ := b.list(i)
				lj, _ := b.list(j)
				if len(li) > 0 && len(li) == len(lj) {
					d, e, found = b.docIDs[i], b.docIDs[j], true
				}
			}
		}
	}
	value, err := g.dumpDists.Get(growDocKey(e))
	require.NoError(t, err)
	f.index.mu.RUnlock()
	require.True(t, found)
	require.NoError(t, g.dumpDists.Put(growDocKey(d), value))
	require.NoError(t, f.index.Flush())

	c := f.copiedWith(t, func(*PersistentConfig) {})
	c.covered(t, "opened")
	_, load, _ := c.dumpState(t)
	require.EqualValues(t, 1, load.BadOwner, "the list with the distances of another")
	require.Equal(t, []uint32{uint32(d)}, load.repairedDocs())
	require.EqualValues(t, 1, load.Repaired)
}

// An index in memory that heals by blocks keeps its lists in pages and does
// not dump them: once it opened so, what was dumped before is not read again.
// Opened laid out by posting after it, the index has no dump it can trust:
// every vector is repaired, and none takes a list of before.
func TestPersistentDumpNotReadAfterHealing(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 150
	f := dumpFixture(t, total, nil)
	f.add(t, 0, total)
	f.close(t)
	f.cfg.blockHeal = &healConfig{}
	f.open(t)
	f.index.mu.RLock()
	require.False(t, f.index.g.mem.byPosting, "pages, to heal")
	require.False(t, f.index.g.meta.EdgesDumped, "the dump is not the index any more")
	f.index.mu.RUnlock()
	_, err := f.index.healAll(persistentCtx())
	require.NoError(t, err)
	f.close(t)
	f.cfg.blockHeal = nil
	f.open(t)
	f.covered(t, "opened by posting again")
	_, load, _ := f.dumpState(t)
	require.False(t, load.Valid)
	require.Zero(t, load.ListsLoaded)
	f.index.mu.RLock()
	live := f.index.g.meta.Live
	f.index.mu.RUnlock()
	require.EqualValues(t, live, load.Repaired, "every vector repaired")
	require.Greater(t, f.recall(t, total, 10, nil), 0.85)
}

// The dump can be read again once every posting the index had when it opened
// without one has been dumped since, whatever came after: under inserts that
// never stop, no dump ends with no posting dirty. A dump with a posting made
// dirty next to it, as an insert does, and a crash after: the dump is read.
func TestPersistentDumpWholeUnderInserts(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 200
	f := dumpFixture(t, total, nil)
	f.add(t, 0, total)
	f.index.mu.RLock()
	g := f.index.g
	f.index.mu.RUnlock()
	// The first dump of every posting, with a posting made dirty again next
	// to it, as an insert next to a dump in the background does.
	calls := 0
	g.dumpMu.Lock()
	_, _, err := g.dumpRound(ctx, func(fn func() error) error {
		f.index.mu.Lock()
		defer f.index.mu.Unlock()
		if calls++; calls == 3 {
			g.mem.touch(0)
		}
		return fn()
	})
	g.dumpMu.Unlock()
	require.NoError(t, err)
	_, _, dirty := f.dumpState(t)
	require.Positive(t, dirty, "a posting dirty again after the dump")
	require.NoError(t, f.index.Flush())

	c := f.copiedWith(t, func(*PersistentConfig) {})
	c.covered(t, "after the crash")
	_, load, _ := c.dumpState(t)
	require.True(t, load.Valid, "the dump is read: every posting was dumped since the open")
	require.Zero(t, load.Repaired)
}
