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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// sharedBase is the base of the indexes of these tests: enough postings for
// an insert to go to one that is not near the one a block of the healing
// takes.
const sharedBase = 1200

// plannedFor returns the plans of the inserts of the given doc ids, with the
// given vectors, each searched over the index as it is: as planned does, for
// doc ids that are not those of the vectors of the fixture.
func (f *persistentFixture) plannedFor(t *testing.T, ids []uint64, vectors [][]float32) []*batchEntry {
	t.Helper()
	ctx := persistentCtx()
	p := f.index
	p.lockWrites()
	based, err := p.admit(ids, vectors)
	p.unlockWrites()
	require.NoError(t, err)
	require.True(t, based, "the index has its base")
	batch := make([]*batchEntry, 0, len(ids))
	p.mu.RLock()
	for i, id := range ids {
		plan := newGrowPlan()
		if err = p.g.plan(ctx, plan, id, distancer.Normalize(vectors[i])); err != nil {
			break
		}
		batch = append(batch, &batchEntry{id: id, plan: plan})
	}
	p.mu.RUnlock()
	require.NoError(t, err)
	return batch
}

// readMembersOf reads the rows of posting q as a search does, with the index
// held for reading and q locked for reading, and returns its members.
func (f *persistentFixture) readMembersOf(q uint32) ([]uint64, error) {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	var dp diskPosting
	if err := f.index.g.heal.readPosting(q, &dp, nil); err != nil {
		return nil, err
	}
	return slices.Clone(dp.docIDs), nil
}

// postingsNear returns posting q and the n postings whose centroids are
// nearest its own.
func (f *persistentFixture) postingsNear(t *testing.T, q uint32, n int) []uint64 {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	centroid, err := g.centroidOf(q)
	require.NoError(t, err)
	around, err := g.st.centroids.nearest(persistentCtx(), centroid, n+1)
	require.NoError(t, err)
	return append(around, uint64(q))
}

// otherPosting returns a live posting that is not p.
func (f *persistentFixture) otherPosting(t *testing.T, p uint32) uint32 {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	for q := range uint32(len(g.retired)) {
		if q != p && !g.retired[q] && g.size[q] > 0 {
			return q
		}
	}
	require.FailNow(t, "no posting but", "%d", p)
	return 0
}

// inBackground runs fn in a goroutine of its own, and returns the channel
// its error comes on.
func inBackground(fn func() error) chan error {
	done := make(chan error, 1)
	enterrors.GoWrapper(func() { done <- fn() }, testLogger())
	return done
}

// healedBase opens an index that heals by blocks, with nothing running in
// the background, and gives it its base, healed.
func healedBase(t *testing.T) *persistentFixture {
	t.Helper()
	f := newHealFixture(t, sharedBase+60, healConfig{form: healFormCentroids, blockPostings: 2, loose: true},
		func(cfg *PersistentConfig) { cfg.BaseSize = sharedBase })
	f.add(t, 0, sharedBase)
	f.healed(t, "the base")
	return f
}

// An insert of a batch that does not split its posting lets in, while it
// writes, the searches of the other postings and the apply of a block of the
// healing: the index is held for reading only, and its posting locked
// (grow_heal_locks.go). Here a reader of another posting, and a worker that
// crosses the block of the one recent vector of the index, far from the
// posting of the insert, both end while the insert waits in the middle of
// its writes. When every insert held the index for writing, both waited for
// it.
func TestPersistentInsertLetsReadersAndHealAppliesIn(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	f := healedBase(t)
	// One arrival opens its posting: the only block there is to cross.
	f.add(t, sharedBase, sharedBase+1)
	f.index.mu.RLock()
	opened := f.index.g.st.side.postingOf[sharedBase]
	f.index.mu.RUnlock()
	block := f.postingsNear(t, opened, 3)

	// An insert that goes to a posting outside the block.
	var batch []*batchEntry
	for id := sharedBase + 1; id < len(f.vectors) && batch == nil; id++ {
		planned := f.plannedFor(t, []uint64{uint64(id)}, f.vectors[id:id+1])
		if !slices.Contains(block, planned[0].plan.entry[0]) {
			batch = planned
		}
	}
	require.NotNil(t, batch, "an insert outside the postings near %d", opened)

	var reader, worker chan error
	var readDuring, workDuring atomic.Bool
	var readErr, workErr error
	worked := false
	// Nothing fails the test while the index is held: what it does to end
	// takes the index for itself.
	f.index.batches.onWrite = func(plan *growPlan) {
		reader = inBackground(func() error {
			_, err := f.readMembersOf(opened)
			return err
		})
		worker = inBackground(func() error {
			var err error
			worked, err = f.index.healStep(ctx)
			return err
		})
		deadline := time.After(10 * time.Second)
		for reader != nil || worker != nil {
			select {
			case readErr = <-reader:
				readDuring.Store(true)
				reader = nil
			case workErr = <-worker:
				workDuring.Store(true)
				worker = nil
			case <-deadline:
				return
			}
		}
	}
	f.index.applyBatch(ctx, batch)
	f.index.batches.onWrite = nil
	// What did not end meanwhile ends now, not to run past the test.
	for _, done := range []chan error{reader, worker} {
		if done != nil {
			select {
			case <-done:
			case <-time.After(time.Minute):
			}
		}
	}
	require.NoError(t, batch[0].err)
	require.True(t, batch[0].inserted)
	require.NoError(t, readErr, "the reader of posting %d", opened)
	require.NoError(t, workErr, "the worker")
	require.True(t, readDuring.Load(), "the reader of posting %d ended while the insert into posting %d wrote",
		opened, batch[0].plan.entry[0])
	require.True(t, workDuring.Load(), "the worker applied its block while the insert wrote")
	require.True(t, worked, "the worker crossed a block")
	f.covered(t, "after the insert")
	f.healChecked(t, "after the insert")
}

// A reader of the posting an insert writes waits for its writes, and then
// reads them all: the row of members as the index counts them, the new
// member in it. A reader of another posting does not wait. And many inserts
// into one posting, next to readers of it, never let one read a row whose
// members are not those the index counts.
func TestPersistentInsertAndAReaderOfItsPostingAgree(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	f := healedBase(t)
	batch := f.plannedFor(t, []uint64{sharedBase}, f.vectors[sharedBase:sharedBase+1])
	p := uint32(batch[0].plan.entry[0])
	other := f.otherPosting(t, p)

	var same, elsewhere chan error
	var members []uint64
	var otherErr error
	var otherDuring, samePending atomic.Bool
	f.index.batches.onWrite = func(plan *growPlan) {
		same = inBackground(func() error {
			var err error
			members, err = f.readMembersOf(p)
			return err
		})
		elsewhere = inBackground(func() error {
			_, err := f.readMembersOf(other)
			return err
		})
		select {
		case otherErr = <-elsewhere:
			otherDuring.Store(true)
			elsewhere = nil
		case <-time.After(10 * time.Second):
		}
		select {
		case <-same:
			// It read the posting in the middle of the writes.
		default:
			samePending.Store(true)
		}
	}
	f.index.applyBatch(ctx, batch)
	f.index.batches.onWrite = nil
	if elsewhere != nil {
		select {
		case <-elsewhere:
		case <-time.After(time.Minute):
		}
	}
	require.NoError(t, batch[0].err)
	require.NoError(t, otherErr, "the reader of posting %d", other)
	require.True(t, samePending.Load(), "the reader of posting %d waited for the insert into it", p)
	select {
	case err := <-same:
		require.NoError(t, err, "the reader of posting %d", p)
	case <-time.After(time.Minute):
		require.FailNow(t, "the reader of the posting of the insert never ended")
	}
	require.Contains(t, members, uint64(sharedBase), "the reader of posting %d read the new member", p)
	require.True(t, otherDuring.Load(), "the reader of posting %d ended while the insert into posting %d wrote", other, p)

	// Many inserts into p, next to readers of it, in batches of several
	// callers: as many as it holds before it would split.
	f.index.mu.RLock()
	room := f.index.g.meta.Threshold - int(f.index.g.size[p]) - 1
	f.index.mu.RUnlock()
	inserts := min(room, 48)
	require.Positive(t, inserts, "room in posting %d", p)
	var them []int
	for id := sharedBase + 1; id < len(f.vectors) && len(them) < inserts; id++ {
		if f.plannedFor(t, []uint64{uint64(id)}, f.vectors[id:id+1])[0].plan.entry[0] == uint64(p) {
			them = append(them, id)
		}
	}
	vectors := near(f.vectors[sharedBase], inserts-len(them), 31)
	var stop atomic.Bool
	var reads atomic.Int64
	readers := enterrors.NewErrorGroupWrapper(testLogger())
	for range 2 {
		readers.Go(func() error {
			for !stop.Load() {
				docIDs, err := f.readMembersOf(p)
				if err != nil {
					return err
				}
				sorted := slices.Clone(docIDs)
				slices.Sort(sorted)
				if len(slices.Compact(sorted)) != len(docIDs) {
					return errors.Errorf("a member twice in posting %d", p)
				}
				reads.Add(1)
			}
			return nil
		})
	}
	var mu sync.Mutex
	next := uint64(len(f.vectors))
	writers := enterrors.NewErrorGroupWrapper(testLogger())
	for w := range 2 {
		writers.Go(func() error {
			for i := w; i < inserts; i += 2 {
				var id uint64
				var vector []float32
				if i < len(them) {
					id, vector = uint64(them[i]), f.vectors[them[i]]
				} else {
					mu.Lock()
					id, next = next, next+1
					mu.Unlock()
					vector = vectors[i-len(them)]
				}
				if err := f.index.AddBatch(ctx, []uint64{id}, [][]float32{vector}); err != nil {
					return errors.Wrapf(err, "add doc %d", id)
				}
			}
			return nil
		})
	}
	require.NoError(t, writers.Wait())
	stop.Store(true)
	require.NoError(t, readers.Wait())
	require.Positive(t, reads.Load())
	f.covered(t, "after the inserts")
	f.healChecked(t, "after the inserts")
}

// The vector of a doc id the index took out since it opened may still be
// in what a reader holds in memory: its insert holds the index for writing,
// as every insert did. One with a doc id the index never held, in the same
// batch, holds it for reading.
func TestPersistentInsertOfADocIDGivenAgainHoldsTheIndex(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	f := healedBase(t)
	const again = 17
	require.NoError(t, f.index.Delete(again))
	require.NoError(t, f.index.clean(ctx))
	require.Zero(t, f.marked())
	require.False(t, f.index.ContainsDoc(again))

	fresh := uint64(sharedBase)
	batch := f.plannedFor(t, []uint64{fresh, again},
		[][]float32{f.vectors[fresh], near(f.vectors[again], 1, 5)[0]})
	shared := map[uint64]bool{}
	f.index.batches.onWrite = func(plan *growPlan) {
		// Nothing else takes the index meanwhile: a read lock that is not
		// had is a write lock held.
		if f.index.mu.TryRLock() {
			f.index.mu.RUnlock()
			shared[plan.docID] = true
			return
		}
		shared[plan.docID] = false
	}
	f.index.applyBatch(ctx, batch)
	f.index.batches.onWrite = nil
	for _, e := range batch {
		require.NoError(t, e.err, "doc %d", e.id)
		require.True(t, e.inserted, "doc %d", e.id)
	}
	require.Len(t, shared, 2)
	require.True(t, shared[fresh], "the insert of doc %d, which the index never held, holds it for reading", fresh)
	require.False(t, shared[again], "the insert of doc %d, given again, holds it for writing", again)
	require.True(t, f.index.ContainsDoc(again))
	f.covered(t, "after the inserts")
	f.healChecked(t, "after the inserts")
}

// The inserts of batches that write next to the searches, next to everything
// else that runs next to them: the searches, two workers of the healing, the
// readers of every doc id, the passes of the layout, the deletes and the
// cleanup, and the inserts of the doc ids it took out, given again; with a
// budget of what waits small enough for the inserts to leave rows owed, and a
// list of far vectors from the base on. What it leaves is the index: covered,
// healed as its healing counts it, every vector the one it was given, and the
// same once opened again.
func TestPersistentSharedInsertsNextToEverything(t *testing.T) {
	t.Parallel()
	ctx := concurrentCtx()
	const total = sharedBase + 400
	f := newHealFixture(t, total, healConfig{form: healFormCentroids, blockPostings: 4, loose: true},
		func(cfg *PersistentConfig) {
			cfg.BaseSize = sharedBase
			cfg.pendingBudget = 32 << 10
		})
	// Vectors of a manifold, and some of the inserts far from it: they enter
	// the list of far vectors.
	plantFar(f, persistentDims, 41, 4, sharedBase+5, sharedBase+105, sharedBase+205, sharedBase+305)
	// And queries of the manifold.
	for i := range f.queries {
		f.queries[i] = near(f.vectors[(13*i)%total], 1, uint64(i))[0]
	}
	f.add(t, 0, sharedBase)
	f.healed(t, "the base")
	f.index.mu.RLock()
	require.NotNil(t, f.index.g.far, "a list of far vectors")
	f.index.mu.RUnlock()

	var stop atomic.Bool
	var searches, docReads, blocks, layouts atomic.Int64
	readers := enterrors.NewErrorGroupWrapper(testLogger())
	for worker := range 2 {
		readers.Go(func() error {
			for !stop.Load() {
				worked, err := f.index.healStep(ctx)
				if err != nil {
					return errors.Wrapf(err, "worker %d", worker)
				}
				if worked {
					blocks.Add(1)
				} else {
					time.Sleep(readerPause)
				}
			}
			return nil
		})
	}
	for searcher := range 2 {
		readers.Go(func() error {
			for q := searcher; !stop.Load(); q++ {
				ids, _, err := f.index.SearchByVector(ctx, f.queries[q%len(f.queries)], 10, nil, nil)
				if err != nil {
					return errors.Wrapf(err, "query %d", q)
				}
				if len(ids) == 0 {
					return errors.Errorf("query %d found nothing", q)
				}
				searches.Add(1)
				time.Sleep(readerPause)
			}
			return nil
		})
	}
	readers.Go(func() error {
		for id := uint64(0); !stop.Load(); id = (id + 37) % total {
			f.index.ContainsDoc(id)
			if id%5 == 0 {
				n := 0
				f.index.Iterate(func(uint64) bool { n++; return true })
				if n < sharedBase/2 {
					return errors.Errorf("iterated %d doc ids", n)
				}
			}
			docReads.Add(1)
			time.Sleep(readerPause)
		}
		return nil
	})
	readers.Go(func() error {
		for !stop.Load() {
			if err := f.index.layOut(ctx); err != nil {
				return errors.Wrap(err, "lay out")
			}
			layouts.Add(1)
			time.Sleep(20 * readerPause)
		}
		return nil
	})

	writers := enterrors.NewErrorGroupWrapper(testLogger())
	for writer := range 2 {
		writers.Go(func() error {
			for round, from := 0, sharedBase+10*writer; from < total; round, from = round+1, from+20 {
				to := min(from+10, total)
				if err := f.index.AddBatch(ctx, sequentialIDs(to-from, uint64(from)), f.vectors[from:to]); err != nil {
					return errors.Wrapf(err, "add docs [%d, %d)", from, to)
				}
				if writer != 0 || round%3 != 0 {
					continue
				}
				// Two doc ids of the base leave, and are given new vectors.
				again := []uint64{uint64(7 * round), uint64(7*round + 3)}
				for _, id := range again {
					if err := f.index.Delete(id); err != nil {
						return errors.Wrapf(err, "delete doc %d", id)
					}
				}
				if err := f.index.clean(ctx); err != nil {
					return errors.Wrap(err, "clean")
				}
				vectors := near(f.vectors[again[0]+1], len(again), uint64(round))
				for i, id := range again {
					f.vectors[id], f.normalized[id] = vectors[i], distancer.Normalize(vectors[i])
				}
				if err := f.index.AddBatch(ctx, again, vectors); err != nil {
					return errors.Wrapf(err, "add docs %v again", again)
				}
			}
			return nil
		})
	}
	require.NoError(t, writers.Wait())
	stop.Store(true)
	require.NoError(t, readers.Wait())

	f.healed(t, "after the inserts")
	f.vectorsIntact(t, "after the inserts")
	for id := range uint64(total) {
		require.True(t, f.index.ContainsDoc(id), "doc %d", id)
	}
	f.index.mu.RLock()
	stats, owed := f.index.g.stats, f.index.g.farOwed
	f.index.mu.RUnlock()
	require.Positive(t, stats.SharedInserts, "inserts written next to the searches")
	require.Positive(t, stats.OwedRows, "rows past their budget written after them")
	require.Positive(t, stats.OwedFar, "lists of far vectors published after them")
	require.False(t, owed, "the list of far vectors left unpublished")
	assert.Greater(t, f.recall(t, total, 10, nil), 0.8)
	t.Logf("%d inserts next to the searches, %d holds after them for the rows, %d for the far vectors; "+
		"%d searches, %d reads of doc ids, %d blocks, %d passes of the layout", stats.SharedInserts, stats.OwedRows,
		stats.OwedFar, searches.Load(), docReads.Load(), blocks.Load(), layouts.Load())

	f.restart(t)
	f.covered(t, "opened again")
	f.healChecked(t, "opened again")
	f.vectorsIntact(t, "opened again")
}
