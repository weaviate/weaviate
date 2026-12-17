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
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// listsWhole reads the lists of the members of posting p with their
// distances, as whoever reads them next to the apply of a block reads them:
// with p locked for reading (grow_heal_locks.go), the caller holding the lock
// of the index for reading. It tells of the first that is not a list an apply
// wrote whole: a member with no list, a list and distances of other lengths,
// an edge twice, an edge to a vector the index does not hold or into its own
// posting, and, of the vectors from doc id from on, which arrived and are
// healed, more edges than a list holds or edges not nearest first. It returns
// how many lists it read.
func listsWhole(g *growIndex, p uint32, from uint64) (int, error) {
	h := g.heal
	h.stripes.rlockPosting(p)
	defer h.stripes.runlockPosting(p)
	if err := g.brokenErr(); err != nil {
		return 0, err
	}
	var dp diskPosting
	if err := g.fetchMembers(p, &dp); err != nil {
		return 0, err
	}
	if err := g.fetchLists(p, &dp); err != nil {
		return 0, err
	}
	if err := g.joinLists(p, &dp); err != nil {
		return 0, err
	}
	postingOf := g.st.side.postingOf
	for i, docID := range dp.docIDs {
		list := dp.edgesOfMember(i)
		dists, _, err := g.distsOf(p, docID)
		if err != nil {
			return i, err
		}
		if len(dists) != len(list) {
			return i, errors.Errorf("doc %d has %d edges and %d distances", docID, len(list), len(dists))
		}
		for e, u := range list {
			switch {
			case slices.Contains(list[:e], u):
				return i, errors.Errorf("doc %d has the edge to doc %d twice: %v", docID, u, list)
			case !g.holds(uint64(u)):
				return i, errors.Errorf("doc %d has an edge to doc %d, which the index does not hold", docID, u)
			case postingOf[u] == p:
				return i, errors.Errorf("doc %d has an edge into its own posting, to doc %d", docID, u)
			}
		}
		if docID < from {
			continue
		}
		if len(list) > g.meta.Neighbors {
			return i, errors.Errorf("doc %d has %d edges, a list holds %d", docID, len(list), g.meta.Neighbors)
		}
		if !slices.IsSorted(dists) {
			return i, errors.Errorf("doc %d has its edges not nearest first: %v", docID, dists)
		}
	}
	return len(dp.docIDs), nil
}

// listsAllWhole reads the lists of every live posting with listsWhole, each
// posting with the lock of the index held for reading, and adds how many it
// read.
func (f *persistentFixture) listsAllWhole(from uint64, read *atomic.Int64) error {
	f.index.mu.RLock()
	postings := f.index.g.meta.Postings
	f.index.mu.RUnlock()
	for p := range uint32(postings) {
		n, err := func() (int, error) {
			f.index.mu.RLock()
			defer f.index.mu.RUnlock()
			if err := f.index.usable(); err != nil {
				return 0, err
			}
			g := f.index.g
			if int(p) >= len(g.retired) || g.retired[p] {
				return 0, nil
			}
			return listsWhole(g, p, from)
		}()
		if err != nil {
			return errors.Wrapf(err, "posting %d", p)
		}
		read.Add(int64(n))
	}
	return nil
}

// The apply of a block runs next to the searches and to the reads of the
// other workers, with the postings it writes locked (grow_heal_locks.go):
// whoever reads the lists of a posting next to it reads each as an apply
// wrote it, whole. Workers heal in the background while vectors arrive, and
// readers read the lists of every posting with their distances, as the
// searches and the reads of a block read them, and search: none meets a
// member without a list, a list and distances of other lengths, an edge
// twice, an edge into its own posting, or a list of an arrival longer than a
// list holds or not nearest first. Without the locks of the postings a
// reader meets the writes of an apply halfway: what waits of a posting
// changing under it, or its row of edges written again and not yet handed to
// the store (bench-report.md, "Cerrojos por posting en el apply del sanado").
func TestPersistentHealAppliesNextToTheReaders(t *testing.T) {
	t.Parallel()
	const total = brakeBase + 400
	tests := []struct {
		name string
		heal healConfig
	}{
		{name: "by votes, crossing by code", heal: healConfig{workers: 4, brakeEvery: -1}},
		{name: "by the centroids, exactly", heal: healConfig{form: healFormCentroids, workers: 4, blockPostings: 3}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx := concurrentCtx()
			heal := test.heal
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
				cfg.BaseSize = brakeBase
				cfg.blockHeal = &heal
			})
			f.add(t, 0, brakeBase)

			const readers = 3
			var (
				stop     atomic.Bool
				lists    atomic.Int64
				searches atomic.Int64
				running  sync.WaitGroup
			)
			errs := make([]error, readers)
			for r := range readers {
				running.Add(1)
				enterrors.GoWrapper(func() {
					defer running.Done()
					rng := rand.New(rand.NewPCG(uint64(r), 3))
					for !stop.Load() {
						query := f.queries[rng.IntN(len(f.queries))]
						if _, _, err := f.index.SearchByVector(ctx, query, 10, nil, nil); err != nil {
							errs[r] = errors.Wrap(err, "a search next to the healing")
							return
						}
						searches.Add(1)
						if err := f.listsAllWhole(brakeBase, &lists); err != nil {
							errs[r] = err
							return
						}
						time.Sleep(readerPause)
					}
				}, testLogger())
			}
			var once sync.Once
			stopReaders := func() {
				once.Do(func() {
					stop.Store(true)
					running.Wait()
				})
			}
			defer stopReaders()

			f.add(t, brakeBase, total)
			require.NoError(t, f.index.Settle(persistentCtx()))
			stopReaders()
			for r, err := range errs {
				require.NoError(t, err, "reader %d", r)
			}
			stats, on := f.index.healStats()
			require.True(t, on)
			assert.Positive(t, stats.Blocks, "blocks applied")
			assert.Positive(t, lists.Load(), "lists read next to them")
			assert.Positive(t, searches.Load(), "searches next to them")
			t.Logf("%d blocks applied, %d lists read whole and %d searches next to them", stats.Blocks, lists.Load(),
				searches.Load())
			f.healed(t, "healed")
		})
	}
}

// The apply of a block locks its own postings, and only them, and the applies
// of two workers wait for each other only for their steps of the journal:
// while a worker is held with its postings locked, before it writes anything,
// another worker crosses a block of other postings and applies it; a posting
// of the second block is read; and a reader of a posting of the first waits
// until the first is applied. Both blocks are applied, and the index is
// whole. With writeMu held by every apply, as the one writer, the second
// worker crossed its block but waited for the first to apply it; with the
// apply holding the lock of the index for writing, as it did before the locks
// of the postings, it could not even pick its block.
func TestPersistentHealApplyLocksItsPostingsAlone(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = brakeBase + 160
	var first atomic.Bool
	held := make(chan []uint32, 1)
	second := make(chan []uint32, 1)
	release := make(chan struct{})
	applying := make(chan struct{}, 8)
	heal := healConfig{form: healFormCentroids, blockPostings: 2, loose: true}
	heal.beforeApply = func(context.Context) {
		// The blocks after the first two, which nobody waits for, go by.
		select {
		case applying <- struct{}{}:
		default:
		}
	}
	heal.holdingPostings = func(posts []uint32) {
		if first.CompareAndSwap(false, true) {
			held <- slices.Clone(posts)
			<-release
			return
		}
		select {
		case second <- slices.Clone(posts):
		default:
		}
	}
	f := newHealFixture(t, total, heal, func(cfg *PersistentConfig) { cfg.BaseSize = brakeBase })
	f.add(t, 0, total)
	stats, on := f.index.healStats()
	require.True(t, on)
	require.GreaterOrEqual(t, stats.OpenPostings, 3, "open postings for two blocks of two")
	var once sync.Once
	let := func() { once.Do(func() { close(release) }) }
	defer let()

	type stepped struct {
		worked bool
		err    error
	}
	steps := make(chan stepped, 2)
	step := func() {
		enterrors.GoWrapper(func() {
			worked, err := f.index.healStep(ctx)
			steps <- stepped{worked: worked, err: err}
		}, testLogger())
	}
	waitFor := func(c <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-c:
		case <-time.After(time.Minute):
			require.FailNow(t, what)
		}
	}

	// The first worker, held with the postings of its block locked.
	step()
	waitFor(applying, "the first worker reaches its apply")
	var posts []uint32
	select {
	case posts = <-held:
	case <-time.After(time.Minute):
		require.FailNow(t, "the first worker locks the postings of its block")
	}

	// The second crosses its block and applies it meanwhile.
	step()
	waitFor(applying, "the second worker crosses its block while the first is applied")
	var others []uint32
	select {
	case others = <-second:
	case <-time.After(time.Minute):
		require.FailNow(t, "the second worker locks the postings of its block while the first holds its own")
	}
	for _, q := range others {
		require.NotContains(t, posts, q, "the second block has postings of its own, none of the first")
	}
	select {
	case s := <-steps:
		require.NoError(t, s.err)
		require.True(t, s.worked)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the second worker did not apply its block while the first was held")
	}

	// A posting of the second block is read while the first is applied; one of
	// the first waits for it.
	read := func(p uint32) error {
		f.index.mu.RLock()
		defer f.index.mu.RUnlock()
		_, err := listsWhole(f.index.g, p, brakeBase)
		return err
	}
	require.NoError(t, read(others[0]))
	waited := make(chan error, 1)
	enterrors.GoWrapper(func() { waited <- read(posts[0]) }, testLogger())
	select {
	case err := <-waited:
		require.FailNow(t, "a posting of the block being applied was read", "%v", err)
	case <-time.After(100 * time.Millisecond):
	}

	let()
	select {
	case s := <-steps:
		require.NoError(t, s.err)
		require.True(t, s.worked)
	case <-time.After(time.Minute):
		require.FailNow(t, "the first worker did not end once it was let go")
	}
	select {
	case err := <-waited:
		require.NoError(t, err, "the posting of the first block, read once it was applied")
	case <-time.After(time.Minute):
		require.FailNow(t, "the reader of the first block still waits")
	}
	stats, _ = f.index.healStats()
	require.EqualValues(t, 2, stats.Blocks, "both blocks were applied")
	require.Zero(t, stats.BlocksAborted)
	f.covered(t, "both applied")
	f.healChecked(t, "both applied")
	f.healed(t, "healed")
}

// A write of the healing that fails halfway next to the searches stops the
// index before anybody reads what it left. A worker is held with the postings
// of its block locked, and its step then fails to append its record to the
// journal, once it has changed the lists of those postings in memory. A search
// from the centroid of each posting of the block, and the plan of an arrival
// that goes to its seed, wait meanwhile on those postings, and are told the
// index stopped once they get them: no search returns a result read from what
// the failed write left, and the arrival is not in the index. The step writes
// the row of edges of a posting again, or, with every row written before the
// block, changes the lists of its postings in memory only. The lock of the
// index the write held for reading let them all in; with nothing else, only
// the write's own failure, recorded once it let go of its postings, would
// have stopped the index, after they read what it left.
func TestPersistentHealFailedApplyStopsItsReaders(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		rowsFirst bool
	}{
		{name: "a row written again in the step"},
		{name: "lists changed in memory only", rowsFirst: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			failedApplyStopsItsReaders(t, test.rowsFirst)
		})
	}
}

// failedApplyStopsItsReaders is TestPersistentHealFailedApplyStopsItsReaders,
// with the row of every posting written before the block if rowsFirst.
func failedApplyStopsItsReaders(t *testing.T, rowsFirst bool) {
	ctx := persistentCtx()
	const total = brakeBase + 160
	var first atomic.Bool
	held := make(chan []uint32, 1)
	release := make(chan struct{})
	heal := healConfig{form: healFormCentroids, blockPostings: 2, loose: true}
	heal.holdingPostings = func(posts []uint32) {
		if first.CompareAndSwap(false, true) {
			held <- slices.Clone(posts)
			<-release
		}
	}
	f := newHealFixture(t, total+1, heal, func(cfg *PersistentConfig) { cfg.BaseSize = brakeBase })
	f.add(t, 0, total)
	var once sync.Once
	let := func() { once.Do(func() { close(release) }) }
	defer let()

	p, g, h := f.index, f.index.g, f.index.g.heal
	if rowsFirst {
		// Nothing of any posting waits: no row is due in the step.
		p.lockWrites()
		p.mu.Lock()
		err := g.step(g.flushPending)
		p.mu.Unlock()
		p.unlockWrites()
		require.NoError(t, err)
	}

	// The seed the worker will take, and its centroid, which the arrival goes
	// to first.
	p.mu.RLock()
	h.pickMu.Lock()
	h.mu.RLock()
	seed, hp := h.bestSeed(nil)
	h.mu.RUnlock()
	h.pickMu.Unlock()
	require.NotNil(t, hp, "a seed")
	query, err := g.centroidOf(seed)
	p.mu.RUnlock()
	require.NoError(t, err)

	// The arrival counts as searching before the worker takes the index, and
	// plans once the worker holds its postings.
	joined := make(chan struct{})
	plan := make(chan struct{})
	var joinedOnce atomic.Bool
	p.batches.joined = func() {
		if joinedOnce.CompareAndSwap(false, true) {
			close(joined)
			<-plan
		}
	}
	added := make(chan error, 1)
	enterrors.GoWrapper(func() {
		added <- p.AddBatch(ctx, []uint64{total}, [][]float32{query})
	}, testLogger())
	select {
	case <-joined:
	case err := <-added:
		require.FailNow(t, "the arrival ended before it searched", "%v", err)
	case <-time.After(time.Minute):
		require.FailNow(t, "the arrival counts as searching")
	}

	type stepped struct {
		worked bool
		err    error
	}
	steps := make(chan stepped, 1)
	enterrors.GoWrapper(func() {
		worked, err := p.healStep(ctx)
		steps <- stepped{worked: worked, err: err}
	}, testLogger())
	var posts []uint32
	select {
	case posts = <-held:
	case <-time.After(time.Minute):
		require.FailNow(t, "the worker locks the postings of its block")
	}
	require.Contains(t, posts, seed, "the worker took the seed")

	// The step will fail where a write fails: its record does not reach the
	// journal.
	journal := g.journal.file
	readOnly, err := os.Open(journal.Name())
	require.NoError(t, err)
	g.journal.file = readOnly
	defer func() {
		// The worker first, which holds healWrites while it is held.
		let()
		p.lockWrites()
		defer p.unlockWrites()
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.g != nil {
			p.g.journal.file = journal
		}
		require.NoError(t, readOnly.Close())
	}()

	// A search from the centroid of every posting of the block, which loads
	// that posting first.
	type searched struct {
		posting uint32
		ids     []uint64
		err     error
	}
	searches := make(chan searched, len(posts))
	for _, q := range posts {
		p.mu.RLock()
		from, err := g.centroidOf(q)
		p.mu.RUnlock()
		require.NoError(t, err)
		enterrors.GoWrapper(func() {
			ids, _, err := p.SearchByVector(ctx, from, 10, nil, nil)
			searches <- searched{posting: q, ids: ids, err: err}
		}, testLogger())
	}
	close(plan)
	select {
	case s := <-searches:
		require.FailNow(t, "a search read a posting of the block while the block was applied", "%+v", s)
	case err := <-added:
		require.FailNow(t, "an arrival planned on the seed while its block was applied", "%v", err)
	case <-time.After(100 * time.Millisecond):
	}

	let()
	select {
	case s := <-steps:
		require.Error(t, s.err, "the step of the block fails")
		require.ErrorContains(t, s.err, "append to the journal")
	case <-time.After(time.Minute):
		require.FailNow(t, "the worker did not end")
	}
	got := make([]searched, 0, len(posts))
	for range posts {
		select {
		case s := <-searches:
			got = append(got, s)
		case <-time.After(time.Minute):
			require.FailNow(t, "a search did not end")
		}
	}
	for _, s := range got {
		t.Logf("the search held on posting %d returned %d results, error: %v", s.posting, len(s.ids), s.err)
	}
	for _, s := range got {
		require.ErrorContains(t, s.err, "failed halfway", "the search held on posting %d returned %v", s.posting, s.ids)
		require.Empty(t, s.ids)
	}
	select {
	case err := <-added:
		require.ErrorContains(t, err, "failed halfway")
	case <-time.After(time.Minute):
		require.FailNow(t, "the arrival did not end")
	}
	require.False(t, p.ContainsDoc(total), "the arrival is not in the index")
	_, _, err = p.SearchByVector(ctx, query, 10, nil, nil)
	require.ErrorContains(t, err, "failed halfway", "the index stopped")
}
