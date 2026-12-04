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
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// The index in memory (grow_mem.go), against the index with its edges in
// rows: the same writes leave the same lists, with the same distances, the
// same bytes of the healing and the same answers, whether the edges are on
// disk or in memory. Only what an index keeps across a restart differs.

// memFixture is newPersistentFixtureWith for the index in memory.
func memFixture(t *testing.T, n int, change func(cfg *PersistentConfig)) *persistentFixture {
	t.Helper()
	return newPersistentFixtureWith(t, n, func(cfg *PersistentConfig) {
		cfg.rowEdges = false
		if change != nil {
			change(cfg)
		}
	})
}

// memHealFixture is newHealFixture for the index in memory.
func memHealFixture(t *testing.T, n int, heal healConfig, change func(cfg *PersistentConfig)) *persistentFixture {
	t.Helper()
	return newHealFixture(t, n, heal, func(cfg *PersistentConfig) {
		cfg.rowEdges = false
		if change != nil {
			change(cfg)
		}
	})
}

// isMem tells whether the fixture's index keeps its edges in memory.
func (f *persistentFixture) isMem(t *testing.T) bool {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	require.NotNil(t, f.index.g)
	return f.index.g.mem != nil
}

// storeReads returns what the index read of its store so far.
func (f *persistentFixture) storeReads() (int64, int64) {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	return f.index.g.storeReadN.Load(), f.index.g.storeReadBytes.Load()
}

func TestMemEdgesPages(t *testing.T) {
	t.Parallel()
	const words = 3
	m := newMemEdges(memPageSlots+10, words)
	require.Len(t, m.dir.Load().pages, 2)
	// No page until a doc of it comes: nothing to read, nothing to write.
	edges, dists := m.list(5)
	assert.Nil(t, edges)
	assert.Nil(t, dists)
	assert.Zero(t, m.degree(5))
	require.Error(t, m.set(5, []uint32{1}, []float32{1}), "set never makes a page")
	require.Error(t, m.ensure(2*memPageSlots), "past the directory")

	require.NoError(t, m.ensure(5))
	first := m.dir.Load()
	require.NoError(t, m.ensure(6), "the same page")
	require.Same(t, first, m.dir.Load(), "nothing published for a page that is there")
	require.NoError(t, m.set(5, []uint32{7, 8}, []float32{0.1, 0.2}))
	edges, dists = m.list(5)
	assert.Equal(t, []uint32{7, 8}, edges)
	assert.Equal(t, []float32{0.1, 0.2}, dists)
	assert.Equal(t, 2, m.degree(5))
	assert.Empty(t, func() []uint32 { e, _ := m.list(6); return e }(), "a neighbor of the page has its own list")
	require.Error(t, m.set(5, make([]uint32, memDegree+1), make([]float32, memDegree+1)), "a list holds memDegree")
	require.Error(t, m.set(5, []uint32{1}, nil), "an edge needs its distance")
	edges, _ = m.list(5)
	assert.Equal(t, []uint32{7, 8}, edges, "a refused write leaves the list as it was")

	require.NoError(t, m.setCode(5, []uint64{1, 2, 3}))
	require.Error(t, m.setCode(5, []uint64{1}), "a code of the width of the index")
	assert.Equal(t, []uint64{1, 2, 3}, m.code(5))

	// Growing publishes another directory over the same pages.
	page, _ := m.page(5)
	m.grow(5 * memPageSlots)
	require.Len(t, m.dir.Load().pages, 5)
	again, _ := m.page(5)
	require.Same(t, page, again)
	require.Len(t, first.pages, 2, "the old directory is as it was, for whoever still reads it")

	m.clear(5)
	assert.Zero(t, m.degree(5))
	assert.Equal(t, []uint64{0, 0, 0}, m.code(5))

	// The members, in the order of the row.
	require.NoError(t, m.arrive(3, 9, []uint64{9, 9, 9}))
	require.NoError(t, m.arrive(3, 4, []uint64{4, 4, 4}))
	require.NoError(t, m.arrive(3, 11, []uint64{11, 11, 11}))
	assert.Equal(t, []uint32{9, 4, 11}, m.membersOf(3))
	assert.Equal(t, []uint64{4, 4, 4}, m.code(4))
	m.removeMember(3, 4)
	assert.Equal(t, []uint32{9, 11}, m.membersOf(3))
	m.setMembers(7, []uint64{2, 1})
	require.NoError(t, m.moveMembers(7, 3, []uint64{2, 1}))
	assert.Equal(t, []uint32{9, 11, 2, 1}, m.membersOf(3))
	assert.Empty(t, m.membersOf(7))
	m.retire(3)
	assert.Empty(t, m.membersOf(3))

	heap := m.heap()
	assert.Equal(t, 1, heap.Pages)
	assert.EqualValues(t, memListBytes, heap.ListBytes)
	assert.EqualValues(t, memPageSlots*8*words, heap.CodeBytes)
}

// The index in memory laid out by posting (memBlock): what the pages do by doc
// id, the blocks do by posting, with a doc found by its posting and its place
// in the block; a split and a merge copy the members that move, a member taken
// out moves those after it up, and a search reads a block as it is.
func TestMemEdgesBlocks(t *testing.T) {
	t.Parallel()
	const words = 3
	postingOf := make([]uint32, 40)
	for i := range postingOf {
		postingOf[i] = unplaced
	}
	m := newMemBlocks(20, words, func() []uint32 { return postingOf })
	code := func(docID uint64) []uint64 { return []uint64{docID, docID + 100, docID + 200} }
	arrive := func(p uint32, docIDs ...uint64) {
		for _, docID := range docIDs {
			require.NoError(t, m.arrive(p, uint32(docID), code(docID)))
			postingOf[docID] = p
		}
	}
	// Nothing for a doc in no block.
	edges, dists := m.list(5)
	assert.Nil(t, edges)
	assert.Nil(t, dists)
	assert.Zero(t, m.degree(5))
	require.Error(t, m.setIn(2, 5, []uint32{1}, []float32{1}), "a doc in no block has no list")

	// Past the step of the capacity, and past the places it has room for.
	var docs []uint64
	for d := range uint64(memBlockStep + 3) {
		docs = append(docs, d)
	}
	arrive(2, docs...)
	require.Equal(t, 2*memBlockStep, cap(m.block(2).docIDs), "the capacity grows by steps")
	require.Len(t, m.place, memBlockStep+3)
	for _, d := range docs {
		require.NoError(t, m.set(uint32(d), []uint32{uint32(d) + 1, uint32(d) + 2}, []float32{float32(d), 0.5}))
	}
	// The arrival gives its list by its posting, before the map has it.
	require.NoError(t, m.arrive(2, 36, code(36)))
	require.NoError(t, m.setIn(2, 36, []uint32{1}, []float32{0.25}))
	require.Error(t, m.set(36, []uint32{1}, []float32{0.25}), "not in the map yet")
	postingOf[36] = 2
	edges, dists = m.list(36)
	assert.Equal(t, []uint32{1}, edges)
	assert.Equal(t, []float32{0.25}, dists)
	require.Error(t, m.setIn(2, 7, make([]uint32, memDegree+1), make([]float32, memDegree+1)), "a list holds memDegree")
	require.Error(t, m.setIn(2, 7, []uint32{1}, nil), "an edge needs its distance")
	assert.Equal(t, code(7), m.code(7))

	// The view of the search is the block itself.
	var post posting
	require.NoError(t, m.view(2, len(docs)+1, &post))
	require.Error(t, m.view(2, 3, &post), "the size the index counts")
	require.NoError(t, m.view(2, len(docs)+1, &post))
	assert.Same(t, &m.block(2).docIDs[0], &post.docIDs[0], "no copy")
	assert.Equal(t, []uint32{8, 9}, post.edgesOf(7))
	assert.Equal(t, code(7), post.codes[7*words:8*words])

	// A member taken out: those after it move up a place, in the order of
	// the row.
	m.clear(4)
	m.removeMember(2, 4)
	postingOf[4] = unplaced
	assert.Nil(t, m.code(4))
	edges, _ = m.list(5)
	assert.Equal(t, []uint32{6, 7}, edges)
	assert.Equal(t, code(5), m.code(5))
	assert.Equal(t, []uint32{0, 1, 2, 3, 5}, m.membersOf(2)[:5])

	// A split: the halves get copies of the members, by their row.
	half := [2][]uint64{{0, 2, 36}, {1, 3, 5}}
	for c, ids := range half {
		require.NoError(t, m.splitMembers(2, 10+uint32(c), ids))
	}
	m.retire(2)
	for c, ids := range half {
		for _, d := range ids {
			postingOf[d] = 10 + uint32(c)
		}
	}
	assert.Equal(t, []uint32{0, 2, 36}, m.membersOf(10))
	assert.Equal(t, []uint32{1, 3, 5}, m.membersOf(11))
	edges, dists = m.list(3)
	assert.Equal(t, []uint32{4, 5}, edges)
	assert.Equal(t, []float32{3, 0.5}, dists)
	assert.Equal(t, code(36), m.code(36))
	require.Error(t, m.splitMembers(2, 12, []uint64{0}), "a retired posting has no member")

	// A merge: the members of 10 go last in 11, with their codes and lists.
	require.NoError(t, m.moveMembers(10, 11, []uint64{0, 2, 36}))
	for _, d := range []uint64{0, 2, 36} {
		postingOf[d] = 11
	}
	assert.Equal(t, []uint32{1, 3, 5, 0, 2, 36}, m.membersOf(11))
	assert.Empty(t, m.membersOf(10))
	edges, _ = m.list(36)
	assert.Equal(t, []uint32{1}, edges)
	assert.Equal(t, code(2), m.code(2))

	heap := m.heap()
	assert.True(t, heap.ByPosting)
	assert.Equal(t, 1, heap.Blocks)
	assert.EqualValues(t, 6, heap.Members)
	assert.EqualValues(t, memBlockStep, heap.BlockRoom)
}

// memArms are the indexes the tests of equivalence grow side by side: the
// edges in rows, and in memory.
var memArms = []struct {
	name string
	rows bool
}{{name: "rows", rows: true}, {name: "memory", rows: false}}

// The same writes leave the same index, in rows and in memory: the base, the
// inserts, a cleanup that takes vectors out, merges postings and gives doc
// ids that left to new vectors; with the inserts of always (the healing off)
// and with the healing by blocks, crossed in line. Every list, every
// distance, every byte of the healing, every posting and every answer.
func TestPersistentMemEqualsRows(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 260
	for _, heal := range []bool{false, true} {
		name := "inserts"
		if heal {
			name = "healing"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixtures := make([]*persistentFixture, len(memArms))
			for i, arm := range memArms {
				change := func(cfg *PersistentConfig) {
					cfg.noBackground = true
					cfg.rowEdges = arm.rows
					if heal {
						cfg.blockHeal = &healConfig{verifyKept: arm.rows}
					}
				}
				fixtures[i] = newPersistentFixtureWith(t, total, change)
			}
			same := func(at string) {
				t.Helper()
				var views []healView
				var answers [][][]uint64
				for i, f := range fixtures {
					require.Equal(t, !memArms[i].rows, f.isMem(t), at)
					if heal {
						f.healed(t, at)
					}
					f.covered(t, at)
					views = append(views, f.healView(t))
					answers = append(answers, f.answers(t, 10))
				}
				require.Equal(t, views[0].posting, views[1].posting, "%s: the postings", at)
				require.Equal(t, views[0].edges, views[1].edges, "%s: the lists", at)
				require.Equal(t, views[0].dists, views[1].dists, "%s: the distances", at)
				require.Equal(t, views[0].state, views[1].state, "%s: the bytes of the healing", at)
				require.Equal(t, answers[0], answers[1], "%s: the answers", at)
			}
			for _, f := range fixtures {
				f.add(t, 0, persistentBase)
			}
			same("the base")
			for _, f := range fixtures {
				f.add(t, persistentBase, total-60)
			}
			same("grown")
			// A tenth taken out, merges with them, and their doc ids given to
			// other vectors.
			var gone []uint64
			for id := uint64(0); id < total-60; id += 7 {
				gone = append(gone, id)
			}
			more := near(fixtures[0].vectors[3], len(gone), 11)
			for _, f := range fixtures {
				require.NoError(t, f.index.Delete(gone...))
				require.NoError(t, f.index.clean(persistentCtx()))
			}
			same("cleaned")
			for _, f := range fixtures {
				require.NoError(t, f.index.AddBatch(persistentCtx(), gone, more))
				f.add(t, total-60, total)
			}
			same("doc ids given again")
			for _, f := range fixtures {
				f.index.mu.RLock()
				cleaned := f.index.g.cleaned
				f.index.mu.RUnlock()
				require.Positive(t, cleaned.Removed, "the cleanup took vectors out")
			}
		})
	}
}

// The healing with a budget of kept estimators so small that nothing is kept
// heals the same as with the budget of always: an estimator made again is the
// estimator it would have kept. It counts the estimators it did not keep,
// and the budget of always keeps them all.
func TestPersistentMemEstimatorBudget(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 200
	budgets := []int64{0, 1}
	fixtures := make([]*persistentFixture, len(budgets))
	for i, budget := range budgets {
		fixtures[i] = memHealFixture(t, total, healConfig{estimatorBudget: budget}, nil)
		fixtures[i].add(t, 0, total)
	}
	var views []healView
	var stats []growHealStats
	for _, f := range fixtures {
		stats = append(stats, f.healed(t, "healed"))
		views = append(views, f.healView(t))
	}
	require.Equal(t, views[0], views[1])
	assert.Zero(t, stats[0].EstimatorsNotKept)
	assert.Positive(t, stats[0].KeptEstimatorPeakBytes)
	assert.EqualValues(t, DefaultHealEstimatorBudget, stats[0].EstimatorBudget)
	assert.Positive(t, stats[1].EstimatorsNotKept)
	assert.Zero(t, stats[1].KeptEstimatorPeakBytes)
	assert.Zero(t, stats[0].KeptEstimatorBytes, "nothing recent keeps one once healed")
}

// An index in memory reads nothing of its store once it is open: neither
// the arrivals, nor the healing, nor the searches, nor the deletes and the
// cleanup. What it reads is the exact vectors, from their file.
func TestPersistentMemReadsNoStore(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 250
	f := memHealFixture(t, total, healConfig{}, nil)
	f.add(t, 0, persistentBase)
	reads, bytes := f.storeReads()
	vectors := f.index.memHeap().VectorReads
	f.add(t, persistentBase, total)
	f.healed(t, "healed")
	f.answers(t, 10)
	var gone []uint64
	for id := uint64(1); id < total; id += 9 {
		gone = append(gone, id)
	}
	require.NoError(t, f.index.Delete(gone...))
	require.NoError(t, f.index.clean(ctx))
	f.healed(t, "cleaned and healed")
	f.answers(t, 10)
	afterReads, afterBytes := f.storeReads()
	assert.Equal(t, reads, afterReads, "reads of the store after the index opened")
	assert.Equal(t, bytes, afterBytes, "bytes read of the store after the index opened")
	assert.Greater(t, f.index.memHeap().VectorReads, vectors, "the exact vectors are read from their file")
	heap := f.index.memHeap()
	assert.Positive(t, heap.Mem.Pages)
	assert.EqualValues(t, heap.Live, heap.Mem.Members)
	// A header word, and a bit per rotated dimension: the dimensions rounded up
	// to 64, 256 at least.
	assert.EqualValues(t, 1+max(256, (persistentDims+63)/64*64)/64, heap.ScanCodeWords)
}

// An index in memory that opens again has every vector it holds recent, with
// no list, and heals them all: what is pending is every vector, and nothing
// once healed, with the recall of before. One opened without the healing is
// laid out by posting and, with no dump of its lists that it can read (the
// healing keeps none), repairs every vector with the search of the insert
// (grow_dump.go): it was refused before the dump. Closed so, it opens with
// the healing again as ever.
func TestPersistentMemReopenHealsEverything(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 300
	f := memHealFixture(t, total, healConfig{}, nil)
	f.add(t, 0, total)
	var gone []uint64
	for id := uint64(2); id < total; id += 40 {
		gone = append(gone, id)
	}
	require.NoError(t, f.index.Delete(gone...))
	f.healed(t, "grown")
	held := func(id uint64) bool { return f.index.ContainsDoc(id) }
	before := f.recall(t, total, 10, held)

	f.close(t)
	without := f.cfg
	without.blockHeal = nil
	noop := cyclemanager.NewCallbackGroupNoop()
	store, err := lsmkv.New(filepath.Join(f.root, "lsm"), f.root, testLogger(), nil, nil, noop, noop, noop)
	require.NoError(t, err)
	opened, err := Open(without, f.uc, store)
	require.NoError(t, err, "an index in memory opens without the healing")
	_, load, on := opened.dumpCounts()
	require.True(t, on, "laid out by posting")
	require.False(t, load.Valid, "no dump of the healing")
	// The vectors marked deleted too: until the cleanup takes them out they
	// lead to others.
	require.EqualValues(t, total, load.Repaired, "every vector repaired")
	require.NoError(t, opened.Shutdown(persistentCtx()))
	require.NoError(t, store.Shutdown(persistentCtx()))

	f.open(t)
	require.True(t, f.isMem(t))
	f.healChecked(t, "opened")
	stats, on := f.index.healStats()
	require.True(t, on)
	live := total - len(gone)
	assert.Equal(t, live, stats.RecentVectors, "every vector it holds is recent")
	assert.EqualValues(t, live, f.index.healPending().total())
	f.index.mu.RLock()
	for docID := range f.index.g.live {
		assert.Zero(t, f.index.g.mem.degree(uint32(docID)), "doc %d has a list", docID)
	}
	f.index.mu.RUnlock()
	f.healed(t, "healed again")
	assert.Zero(t, f.index.healPending().total())
	after := f.recall(t, total, 10, held)
	assert.InDelta(t, before, after, 0.08, "the recall of the index healed again")
	assert.Greater(t, after, 0.85)
}

// The index in memory heals with its workers next to inserts, deletes, the
// cleanup and searches: under the race detector, every read of a list next
// to the apply of a block is of a list whole.
func TestPersistentMemHealsNextToEverything(t *testing.T) {
	t.Parallel()
	ctx := concurrentCtx()
	const total = persistentBase + 400
	f := memFixture(t, total, func(cfg *PersistentConfig) { cfg.blockHeal = &healConfig{workers: 3} })
	f.add(t, 0, persistentBase)
	stop := make(chan struct{})
	var searches atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for r := range 2 {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if _, _, err := f.index.SearchByVector(ctx, f.queries[(i+r)%len(f.queries)], 10, nil); err != nil {
					errs <- err
					return
				}
				searches.Add(1)
				time.Sleep(readerPause)
			}
		}, testLogger())
	}
	for start := persistentBase; start < total; start += 40 {
		end := min(start+40, total)
		require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(end-start, uint64(start)), f.vectors[start:end]))
		if start%120 == 0 {
			require.NoError(t, f.index.Delete(uint64(start-100), uint64(start-99), uint64(start-98)))
		}
	}
	require.NoError(t, f.index.Settle(ctx))
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Positive(t, searches.Load())
	f.covered(t, "settled")
	f.healChecked(t, "settled")
}

// An index in memory is of its own format: version growFormatMemEdges, no
// bucket of distances nor of what waits, no file of the bytes of the
// healing, and a class with no codes in memory keeps its edges in rows.
func TestPersistentMemFormat(t *testing.T) {
	t.Parallel()
	f := memHealFixture(t, persistentBase+20, healConfig{}, nil)
	f.add(t, 0, persistentBase+20)
	g := f.index.g
	assert.True(t, g.meta.MemEdges)
	assert.Equal(t, growFormatMemEdges, g.meta.Version)
	assert.Nil(t, g.dists)
	assert.Nil(t, g.waiting)
	_, err := os.Stat(filepath.Join(g.dir, growHealFile))
	assert.True(t, os.IsNotExist(err), "no file of the bytes of the healing: %v", err)
	f.covered(t, "written")

	none := newPersistentFixtureMode(t, persistentBase+20, ent.CacheModeNone, func(cfg *PersistentConfig) {
		cfg.rowEdges = false
	})
	none.add(t, 0, persistentBase+20)
	assert.False(t, none.isMem(t), "no codes in memory: the edges in rows")
}
