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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// The step 2 of the windows (bench-report.md of feat/posting-edge-index, "El
// paso 2 de las ventanas: pre-registro"): a batch of inserts of an index in
// memory laid out by posting is delivered to the journal after it lets the
// index go (2a), and a posting it takes past its threshold is split by its
// applier afterwards, computed with no lock held and published a batch later
// (2b). The tests here are those of the pre-registration, in its order.

// The points of the late path a process can die at (growJournal.crash): the
// index let go with a batch applied in memory and not delivered, and the
// 2-means of a late split computed with no lock held, its posting given as
// the number.
const (
	lateLetGo         = "let go"
	lateSplitComputed = "split computed"
)

// lateFixture is the index the step applies to: in memory laid out by
// posting, with the log of its lists and its codes in memory, and nothing
// owed in line, so that every batch is one hold. It has the defaults of the
// step: the late delivery on, the late split off; the tests of the late split
// (2b) open lateSplitFixture.
func lateFixture(t *testing.T, n int, change func(cfg *PersistentConfig)) *persistentFixture {
	t.Helper()
	return edgeLogFixture(t, n, func(cfg *PersistentConfig) {
		cfg.noMaintenance = true
		if change != nil {
			change(cfg)
		}
	})
}

// lateSplitFixture is lateFixture with the late split turned on.
func lateSplitFixture(t *testing.T, n int) *persistentFixture {
	t.Helper()
	return lateFixture(t, n, func(cfg *PersistentConfig) { cfg.lateSplit = true })
}

// onCrash sets the points a process can die at of the fixture's index: called
// by the writer, with no lock of the index held for writing at the points of
// the late path. Nothing fails the test from there.
func (f *persistentFixture) onCrash(fn func(point string, n int)) {
	f.index.mu.Lock()
	f.index.g.journal.crash = fn
	f.index.mu.Unlock()
}

// copyFiles copies the files of the index as they are now: what a process
// that dies here leaves. For the hooks, which do not fail the test.
func copyFiles(t *testing.T, from string) (string, error) {
	root := t.TempDir()
	return root, os.CopyFS(root, os.DirFS(from))
}

// lateCallers starts callers that add, each, the next each doc ids from
// from, into one batch: the batch is due once all of them are in. wait
// returns their errors once all returned, and returned counts those that
// have: made before the callers start, for the hooks they run to read.
func (f *persistentFixture) lateCallers(t *testing.T, from, callers, each int, returned *atomic.Int32) (wait func() []error) {
	t.Helper()
	var joined sync.WaitGroup
	joined.Add(callers)
	b := &f.index.batches
	b.mu.Lock()
	b.size = callers * each
	b.joined = func() {
		joined.Done()
		joined.Wait()
	}
	b.mu.Unlock()
	errs := make([]error, callers)
	var done sync.WaitGroup
	done.Add(callers)
	for c := range callers {
		start := from + c*each
		enterrors.GoWrapper(func() {
			defer done.Done()
			errs[c] = f.index.AddBatch(context.Background(), sequentialIDs(each, uint64(start)), f.vectors[start:start+each])
			returned.Add(1)
		}, testLogger())
	}
	wait = func() []error {
		ended := make(chan struct{})
		enterrors.GoWrapper(func() {
			done.Wait()
			close(ended)
		}, testLogger())
		select {
		case <-ended:
		case <-time.After(batchTestPatience):
			require.FailNow(t, "the callers did not return")
		}
		b.mu.Lock()
		b.joined, b.size = nil, insertBatchSize
		b.mu.Unlock()
		return errs
	}
	return wait
}

// postingsOver returns the live postings past their threshold, with their
// members.
func (f *persistentFixture) postingsOver() map[uint32]int {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	over := make(map[uint32]int)
	for p, size := range g.size {
		if !g.retired[p] && int(size) > g.meta.Threshold {
			over[uint32(p)] = int(size)
		}
	}
	return over
}

// postingState is what the index holds of a posting.
type postingState struct {
	members   []uint64
	retired   bool
	threshold int
}

func (f *persistentFixture) postingState(p uint32) postingState {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	return postingState{
		members: slices.Clone(g.mem.block(p).docIDs), retired: g.retired[p], threshold: g.meta.Threshold,
	}
}

// meanOf is the mean of the vectors of the given docs, as the index holds
// them.
func (f *persistentFixture) meanOf(docs []uint64) []float32 {
	mean := make([]float32, len(f.normalized[0]))
	for _, d := range docs {
		for i, x := range f.normalized[d] {
			mean[i] += x / float32(len(docs))
		}
	}
	return mean
}

// giveVectors has the fixture's docs [from, from+len(vectors)) be the given
// vectors.
func (f *persistentFixture) giveVectors(from int, vectors [][]float32) {
	for i, v := range vectors {
		f.vectors[from+i] = v
		f.normalized[from+i] = distancer.Normalize(slices.Clone(v))
	}
}

// farApart returns two of the given docs far from each other: the first, and
// the one farthest from it.
func (f *persistentFixture) farApart(docs []uint64) (a, b uint64) {
	l2 := distancer.NewL2SquaredProvider()
	a, b = docs[0], docs[0]
	most := float32(-1)
	for _, d := range docs[1:] {
		if dist, err := l2.SingleDist(f.normalized[a], f.normalized[d]); err == nil && dist > most {
			b, most = d, dist
		}
	}
	return a, b
}

// nearerHalf reads, with the index held for reading, whether every doc of
// the given ones that has a vector is in the nearer of the two halves, by
// the distance a split places a member with (nearerMean) to the centroids as
// the index holds them, the half of the lower id where both are as near. It
// returns what it found wrong, empty for nothing.
func (f *persistentFixture) nearerHalf(docs []uint64, halves map[uint32]int) string {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	var ids []uint32
	for q := range halves {
		ids = append(ids, q)
	}
	slices.Sort(ids)
	if len(ids) != 2 {
		return fmt.Sprintf("%d halves", len(ids))
	}
	var means [2][]float32
	for c, q := range ids {
		mean, err := g.st.centroids.publishedVector(context.Background(), uint64(q))
		if err != nil {
			return fmt.Sprintf("the centroid of half %d: %v", q, err)
		}
		means[c] = mean
	}
	for _, d := range docs {
		if !g.live[d] {
			continue
		}
		_, vector, err := g.exact(d, nil, nil)
		if err != nil {
			return fmt.Sprintf("the vector of doc %d: %v", d, err)
		}
		side, err := nearerMean(g.l2, vector, means)
		if err != nil {
			return err.Error()
		}
		if q := g.st.side.postingOf[d]; q != ids[side] {
			return fmt.Sprintf("doc %d is in half %d, and the centroid of half %d is the nearer", d, q, ids[side])
		}
	}
	return ""
}

// splitCheck reads, with the index held for reading, whether every doc of
// interest the index holds is in one live posting, and in it once: what a
// search sees of a split. It returns what it found wrong, empty for nothing.
func (f *persistentFixture) splitCheck(docs []uint64) string {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	if g == nil {
		return ""
	}
	count := make(map[uint64]int, len(docs))
	for _, d := range docs {
		count[d] = 0
	}
	for p := range g.retired {
		if g.retired[p] {
			continue
		}
		for _, d := range g.mem.block(uint32(p)).docIDs {
			if _, in := count[d]; in {
				count[d]++
			}
		}
	}
	for _, d := range docs {
		if !g.live[d] {
			continue
		}
		q := g.st.side.postingOf[d]
		switch {
		case g.retired[q]:
			return fmt.Sprintf("doc %d is mapped to posting %d, which is retired", d, q)
		case count[d] != 1:
			return fmt.Sprintf("doc %d is in %d live postings", d, count[d])
		case !slices.Contains(g.mem.block(q).docIDs, d):
			return fmt.Sprintf("doc %d is mapped to posting %d, which does not hold it", d, q)
		}
	}
	return ""
}

// 1, the user's: the process dies between applying a batch in memory and
// writing its record. At that point the index is let go: a query finds a
// vector of the batch, and none of the callers of the batch has returned.
// Opened again, no vector of the batch is there, in the map or in any
// posting, no list has an edge to one of them, the batches before it are
// whole, and their doc ids can be given again.
func TestPersistentLateDiesBetweenTheBatchAndItsRecord(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const callers, each = 2, insertWindow
	const first = persistentBase + 60
	const total = first + callers*each
	f := lateFixture(t, total, nil)
	f.add(t, 0, first)
	require.NoError(t, f.index.Flush())
	before := f.healView(t)
	beforeIDs, beforeDists := f.answersWithDists(t, 10)

	var root string
	var copyErr, searchErr error
	fired, found, returnedThen := false, false, int32(-1)
	var returned atomic.Int32
	f.onCrash(func(point string, _ int) {
		if fired || point != lateLetGo {
			return
		}
		fired = true
		ids, _, err := f.index.SearchByVector(ctx, f.vectors[first], 10, nil)
		searchErr = err
		found = slices.Contains(ids, uint64(first))
		returnedThen = returned.Load()
		root, copyErr = copyFiles(t, f.root)
	})
	wait := f.lateCallers(t, first, callers, each, &returned)
	for c, err := range wait() {
		require.NoError(t, err, "caller %d", c)
	}
	f.onCrash(nil)
	require.True(t, fired, "the batch never reached the point where the index is released before its record")
	require.NoError(t, copyErr)
	require.NoError(t, searchErr, "the query in the window")
	require.True(t, found, "a query in the window finds a vector of the batch")
	require.Zero(t, returnedThen, "no caller of the batch had returned when the index was let go")

	c := f.openedFrom(t, root)
	batch := sequentialIDs(callers*each, first)
	for _, id := range batch {
		require.False(t, c.index.ContainsDoc(id), "doc %d, of the batch that never had its record", id)
	}
	view := c.healView(t)
	for _, id := range batch {
		_, in := view.posting[id]
		require.False(t, in, "doc %d is in a posting", id)
	}
	for docID, edges := range view.edges {
		for _, e := range edges {
			require.NotContains(t, batch, uint64(e), "the list of doc %d has an edge to doc %d of the batch", docID, e)
		}
	}
	c.edgeLogSame(t, "opened after the death in the window", before, beforeIDs, beforeDists)

	// Its doc ids are given again.
	require.NoError(t, c.index.AddBatch(ctx, batch, f.vectors[first:total]))
	for _, id := range batch {
		require.True(t, c.index.ContainsDoc(id), "doc %d, given again", id)
	}
	c.covered(t, "with the doc ids given again")
	c.vectorsIntact(t, "with the doc ids given again")
}

// lateSplitRun grows the fixture's index a window at a time from from, until
// a split is computed after its batch is delivered, and calls hold with the
// posting of that split before it is published, on the goroutine that
// applied the batch, which holds no lock of the index; then lets the split
// be published, and returns once it is. at has, at every point the index was
// let go, the live postings past their threshold, and next the first doc id
// it did not add.
func (f *persistentFixture) lateSplitRun(t *testing.T, from int, hold func(p uint32)) (p uint32, next int, at []map[uint32]int) {
	t.Helper()
	computed := make(chan uint32, 1)
	release := make(chan struct{})
	var once sync.Once
	var mu sync.Mutex
	f.onCrash(func(point string, n int) {
		switch point {
		case lateLetGo:
			over := f.postingsOver()
			mu.Lock()
			at = append(at, over)
			mu.Unlock()
		case lateSplitComputed:
			first := false
			once.Do(func() { first = true })
			if first {
				computed <- uint32(n)
				<-release
			}
		}
	})
	defer f.onCrash(nil)
	ended := make(chan error, 1)
	var added atomic.Int64
	added.Store(int64(from))
	enterrors.GoWrapper(func() {
		for id := from; id+insertWindow <= len(f.vectors); id += insertWindow {
			if err := f.index.AddBatch(context.Background(), sequentialIDs(insertWindow, uint64(id)),
				f.vectors[id:id+insertWindow]); err != nil {
				ended <- err
				return
			}
			added.Store(int64(id + insertWindow))
			select {
			case <-release:
				ended <- nil
				return
			default:
			}
		}
		ended <- nil
	}, testLogger())
	select {
	case p = <-computed:
	case err := <-ended:
		require.NoError(t, err)
		require.FailNow(t, "no split was computed after its batch was delivered",
			"the inserts up to doc %d split their postings in the holds of their batches, or none passed its threshold",
			added.Load())
	case <-time.After(batchTestPatience):
		require.FailNow(t, "no split was computed")
	}
	hold(p)
	close(release)
	select {
	case err := <-ended:
		require.NoError(t, err)
	case <-time.After(batchTestPatience):
		require.FailNow(t, "the caller that applied the split did not return")
	}
	mu.Lock()
	defer mu.Unlock()
	return p, int(added.Load()), at
}

// 2, the user's: the split published a batch later. A posting that passes
// its threshold in a batch is whole when the hold of its batch ends. With a
// batch applied between the computation of its split and its publication,
// which brings it new members, and a member deleted meanwhile: every member,
// those that came after included, is in one half and only one; the member
// deleted in between does not come back; no list changes with the split; and
// no search sees half of it.
func TestPersistentLateSplitIsPublishedABatchLater(t *testing.T) {
	t.Parallel()
	const newcomers = 6
	const total = persistentBase + 400
	f := lateSplitFixture(t, total)
	f.add(t, 0, persistentBase)

	var whole postingState
	var deleted uint64
	var came []uint64
	var viewBefore healView
	var checks atomic.Int64
	var halfSeen atomic.Value
	stop := make(chan struct{})
	checked := make(chan struct{})
	p, next, lettings := f.lateSplitRun(t, persistentBase, func(p uint32) {
		whole = f.postingState(p)
		require.False(t, whole.retired, "posting %d is whole once its batch is delivered", p)
		require.Greater(t, len(whole.members), whole.threshold, "posting %d is past its threshold", p)

		// A member deleted in between.
		deleted = whole.members[len(whole.members)/2]
		require.NoError(t, f.index.Delete(deleted))
		// And a batch in between, of vectors next to two members of the
		// posting far from each other, half next to each, which come into it
		// and do not fall on one side of its split by construction.
		from := total - newcomers
		a, b := f.farApart(whole.members)
		f.giveVectors(from, append(near(f.normalized[a], newcomers/2, 31), near(f.normalized[b], newcomers/2, 37)...))
		require.NoError(t, f.index.AddBatch(persistentCtx(), sequentialIDs(newcomers, uint64(from)),
			f.vectors[from:total]))
		f.index.mu.RLock()
		for id := uint64(from); id < total; id++ {
			if f.index.g.st.side.postingOf[id] == p {
				came = append(came, id)
			}
		}
		f.index.mu.RUnlock()
		require.NotEmpty(t, came, "a vector of the batch in between came into posting %d", p)
		viewBefore = f.healView(t)

		// What the searches see of the members, while the split is published.
		docs := append(slices.Clone(whole.members), came...)
		enterrors.GoWrapper(func() {
			defer close(checked)
			for {
				if wrong := f.splitCheck(docs); wrong != "" {
					halfSeen.CompareAndSwap(nil, wrong)
				}
				checks.Add(1)
				select {
				case <-stop:
					return
				default:
				}
			}
		}, testLogger())
	})
	close(stop)
	<-checked
	require.Less(t, next, total-newcomers, "the growth stayed clear of the docs of the batch in between")
	seen := false
	for _, over := range lettings {
		if _, in := over[p]; in {
			seen = true
		}
	}
	require.True(t, seen, "posting %d was past its threshold, whole, when the index was let go", p)
	require.Positive(t, checks.Load(), "the searches looked while the split was published")
	if wrong := halfSeen.Load(); wrong != nil {
		require.FailNow(t, "a search saw half of the split", "%v", wrong)
	}

	after := f.postingState(p)
	require.True(t, after.retired, "posting %d was split", p)
	viewAfter := f.healView(t)
	members := append(slices.Clone(whole.members), came...)
	halves := map[uint32]int{}
	for _, d := range members {
		q, in := viewAfter.posting[d]
		require.True(t, in, "doc %d, a member of posting %d, is in a posting", d, p)
		require.NotEqual(t, p, q, "doc %d", d)
		halves[q]++
	}
	require.Len(t, halves, 2, "the members are in the two halves: %v", halves)
	for q := range halves {
		require.False(t, f.postingState(q).retired, "half %d", q)
		require.Equal(t, halves[q], len(f.postingState(q).members), "half %d holds the members of posting %d alone", q, p)
	}
	// Every member with a vector is in the half whose centroid, as the index
	// holds it, is the nearer by the distance of the split (L2 squared; the
	// first half where both are as near): the members the 2-means placed,
	// and those that came since, which the publication placed. The members
	// that came since are in both halves.
	cameIn := map[uint32]int{}
	for _, d := range came {
		cameIn[viewAfter.posting[d]]++
	}
	require.Len(t, cameIn, 2, "the members that came since are in both halves: %v", cameIn)
	if wrong := f.nearerHalf(members, halves); wrong != "" {
		require.FailNow(t, "a member is not in the half of the nearer centroid", wrong)
	}
	require.False(t, f.index.ContainsDoc(deleted), "doc %d, deleted in between, does not come back", deleted)
	require.Equal(t, viewBefore.edges, viewAfter.edges, "the lists do not change with the split")
	require.Equal(t, viewBefore.dists, viewAfter.dists, "the distances do not change with the split")
	f.covered(t, "after the split published a batch later")
}

// 3: a caller that returned has its record: the process dies right after,
// and its vectors are there. Whoever applies the batch waits a while in the
// window before it delivers it; the copy is taken as soon as a caller of the
// batch returns.
func TestPersistentLateCallerThatReturnedHasItsRecord(t *testing.T) {
	t.Parallel()
	const callers, each = 2, insertWindow
	const first = persistentBase + 60
	const total = first + callers*each
	f := lateFixture(t, total, nil)
	f.add(t, 0, first)
	require.NoError(t, f.index.Flush())

	returnedFirst := make(chan struct{})
	var fired atomic.Bool
	f.onCrash(func(point string, _ int) {
		if point != lateLetGo || fired.Swap(true) {
			return
		}
		select {
		case <-returnedFirst:
		case <-time.After(300 * time.Millisecond):
		}
	})
	var returned atomic.Int32
	wait := f.lateCallers(t, first, callers, each, &returned)
	deadline := time.Now().Add(batchTestPatience)
	for returned.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	root, err := copyFiles(t, f.root)
	close(returnedFirst)
	require.NoError(t, err)
	errs := wait()
	f.onCrash(nil)
	for c, err := range errs {
		require.NoError(t, err, "caller %d", c)
	}
	require.True(t, fired.Load(), "the batch never reached the point where the index is released before its record")

	// Which caller returned first is not known: the copy holds the batch of
	// both, which is one.
	c := f.openedFrom(t, root)
	for _, id := range sequentialIDs(callers*each, first) {
		require.True(t, c.index.ContainsDoc(id), "doc %d, of a batch a caller returned from", id)
	}
	c.covered(t, "opened from the copy taken when a caller returned")
	c.vectorsIntact(t, "opened from the copy taken when a caller returned")
}

// 4: a write of a batch that fails stops the index and fails the inserts of
// the batch, those of every caller of it, in the late path and with the
// index held (noLateDelivery): the record of the journal that cannot be
// written, the frame of the log of the lists that cannot be written, and a
// write to a file handed over after the record that fails. No later flush, nor
// the shutdown, writes a meta or a record that counts what was not written:
// the meta and the journal on disk count the log as it was before the batch.
// Opened again, of the first two nothing of the batch is there, the lists and
// the answers are those of before it, and its doc ids are given again; of the
// third the record is in the journal, and the batch is there, whole.
func TestPersistentLateDeliveryThatFailsStopsTheIndex(t *testing.T) {
	t.Parallel()
	type fault struct {
		name string
		// point is where the file is made read-only (growJournal.crash), and
		// file which one; happened tells whether the batch is in the index
		// that opens again.
		point    string
		file     func(g *growIndex) **os.File
		happened bool
	}
	faults := []fault{
		{
			name: "the record of the journal", point: "before its record",
			file: func(g *growIndex) **os.File { return &g.journal.file },
		},
		{
			name: "the frame of the log of the lists", point: "after a vector",
			file: func(g *growIndex) **os.File { return &g.elog.file },
		},
		{
			name: "a write to a file after the record", point: "after its record", happened: true,
			file: func(g *growIndex) **os.File { return &g.slots },
		},
	}
	paths := []struct {
		name   string
		change func(cfg *PersistentConfig)
	}{
		{name: "late", change: nil},
		{name: "held", change: func(cfg *PersistentConfig) { cfg.noLateDelivery = true }},
	}
	for _, path := range paths {
		for _, tt := range faults {
			t.Run(path.name+", "+tt.name, func(t *testing.T) {
				t.Parallel()
				ctx := persistentCtx()
				const callers, each = 2, insertWindow
				const first = persistentBase + 60
				const total = first + callers*each
				f := lateFixture(t, total, path.change)
				f.add(t, 0, first)
				require.NoError(t, f.index.Flush())
				before := f.healView(t)
				beforeIDs, beforeDists := f.answersWithDists(t, 10)
				g := f.index.g
				f.index.mu.RLock()
				logged := g.meta.EdgeLog.Bytes
				target := tt.file(g)
				require.NotNil(t, *target, "the file %s writes to", tt.name)
				name := (*target).Name()
				f.index.mu.RUnlock()
				readOnly, err := os.Open(name)
				require.NoError(t, err)

				var writable *os.File
				f.onCrash(func(point string, _ int) {
					if point != tt.point || writable != nil {
						return
					}
					writable = *target
					*target = readOnly
				})
				wait := f.lateCallers(t, first, callers, each, &atomic.Int32{})
				errs := wait()
				require.NotNil(t, writable, "the batch never reached %q", tt.point)
				defer writable.Close()
				for c, err := range errs {
					require.Error(t, err, "caller %d, of the batch whose write failed", c)
				}
				require.ErrorContains(t, f.index.Add(ctx, uint64(total-1), f.vectors[0]), "posting-edge index stopped")
				_, _, err = f.index.SearchByVector(ctx, f.queries[0], 10, nil)
				require.ErrorContains(t, err, "posting-edge index stopped")

				// A flush and the shutdown write nothing down of what failed.
				require.NoError(t, f.index.Flush())
				require.NoError(t, f.index.Shutdown(ctx))
				require.NoError(t, f.store.Shutdown(ctx))
				f.index, f.store = nil, nil
				raw, err := os.ReadFile(filepath.Join(g.dir, diskMetaFile))
				require.NoError(t, err)
				var meta growMeta
				require.NoError(t, json.Unmarshal(raw, &meta))
				require.Equal(t, logged, meta.EdgeLog.Bytes, "the meta on disk counts the log as before the batch")
				records, err := readGrowJournal(filepath.Join(g.dir, growJournalFile))
				require.NoError(t, err)
				counted := logged
				for _, record := range records {
					require.NoError(t, json.Unmarshal(record.meta, &meta))
					counted = max(counted, meta.EdgeLog.Bytes)
				}
				if tt.happened {
					require.Greater(t, counted, logged, "the record of the batch, with its frame, is in the journal")
				} else {
					require.Equal(t, logged, counted, "no record in the journal counts the frame of the batch")
				}

				f.open(t)
				for id := range uint64(total) {
					require.Equal(t, id < first || tt.happened, f.index.ContainsDoc(id), "doc %d", id)
				}
				f.covered(t, "opened after a write that failed")
				f.vectorsIntact(t, "opened after a write that failed")
				if tt.happened {
					return
				}
				f.edgeLogSame(t, "opened after a write that failed", before, beforeIDs, beforeDists)
				batch := sequentialIDs(callers*each, first)
				require.NoError(t, f.index.AddBatch(ctx, batch, f.vectors[first:total]))
				for _, id := range batch {
					require.True(t, f.index.ContainsDoc(id), "doc %d, given again", id)
				}
				f.covered(t, "with the doc ids given again")
			})
		}
	}
}

// 5: a checkpoint of the lists, a dump of them or a sync asked for in the
// window does not run until the record of the batch is written: each is
// asked for once the index is let go, and the writer waits a while for it
// before it delivers.
func TestPersistentLateWindowKeepsOutCheckpointsDumpsAndSyncs(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		change func(cfg *PersistentConfig)
		run    func(p *Persistent) error
	}{
		{name: "a checkpoint of the lists", run: func(p *Persistent) error { return p.checkpointNow(persistentCtx()) }},
		{name: "a sync", run: func(p *Persistent) error { return p.Flush() }},
		{
			name:   "a dump of the lists",
			change: func(cfg *PersistentConfig) { cfg.rowDump, cfg.dumpEvery = true, -1 },
			run:    func(p *Persistent) error { return p.dumpNow(persistentCtx()) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const callers, each = 2, insertWindow
			const first = persistentBase + 60
			const total = first + callers*each
			f := lateFixture(t, total, tt.change)
			f.add(t, 0, first)
			require.NoError(t, f.index.Flush())

			var mu sync.Mutex
			var events []string
			event := func(what string) {
				mu.Lock()
				events = append(events, what)
				mu.Unlock()
			}
			ran := make(chan error, 1)
			asked := false
			f.onCrash(func(point string, _ int) {
				switch point {
				case "after its record":
					event("record")
				case lateLetGo:
					if asked {
						return
					}
					asked = true
					enterrors.GoWrapper(func() {
						err := tt.run(f.index)
						event("ran")
						ran <- err
					}, testLogger())
					select {
					case err := <-ran:
						ran <- err
					case <-time.After(300 * time.Millisecond):
					}
				}
			})
			wait := f.lateCallers(t, first, callers, each, &atomic.Int32{})
			for c, err := range wait() {
				require.NoError(t, err, "caller %d", c)
			}
			require.True(t, asked, "the batch never reached the point where the index is released before its record")
			select {
			case err := <-ran:
				require.NoError(t, err)
			case <-time.After(batchTestPatience):
				require.FailNow(t, "what was asked for in the window never ran")
			}
			f.onCrash(nil)
			mu.Lock()
			defer mu.Unlock()
			record, after := slices.Index(events, "record"), slices.Index(events, "ran")
			require.True(t, record >= 0 && record < after, "%s asked for in the window ran after the record: %v", tt.name, events)
			f.covered(t, "after")
		})
	}
}

// 6: the process dies between the record of a batch and that of its split:
// opened again, the posting is whole and past its threshold, and it splits
// with an insert that comes into it.
func TestPersistentLateDiesBetweenTheBatchAndItsSplit(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 400
	f := lateSplitFixture(t, total)
	f.add(t, 0, persistentBase)

	var root string
	var whole postingState
	p, _, _ := f.lateSplitRun(t, persistentBase, func(p uint32) {
		whole = f.postingState(p)
		var err error
		root, err = copyFiles(t, f.root)
		require.NoError(t, err)
	})
	require.True(t, f.postingState(p).retired, "posting %d was split in the index that did not die", p)

	c := f.openedFrom(t, root)
	again := c.postingState(p)
	require.False(t, again.retired, "posting %d is whole once opened again", p)
	require.Equal(t, whole.members, again.members, "posting %d has the members it had when its split was computed", p)
	require.Greater(t, len(again.members), again.threshold, "posting %d is past its threshold", p)
	c.covered(t, "opened between the batch and its split")

	// An insert into it splits it.
	id := total - 1
	c.giveVectors(id, near(c.meanOf(again.members), 1, 41))
	require.NoError(t, c.index.AddBatch(ctx, []uint64{uint64(id)}, c.vectors[id:id+1]))
	require.True(t, c.postingState(p).retired, "posting %d split with an insert after it was opened again", p)
	c.covered(t, "split after it was opened again")
}

// 7: a posting retired between the computation of its split and its
// publication, merged by the cleanup: the split is abandoned and leaves
// nothing, no posting, no count and no record.
func TestPersistentLateSplitOfARetiredPostingIsAbandoned(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 400
	f := lateSplitFixture(t, total)
	f.add(t, 0, persistentBase)

	type counts struct {
		postings, splits, failed int
		records                  int64
	}
	read := func() counts {
		f.index.mu.RLock()
		defer f.index.mu.RUnlock()
		g := f.index.g
		return counts{postings: g.meta.Postings, splits: g.meta.Splits, failed: g.meta.SplitsFailed, records: g.journal.records}
	}
	var before counts
	p, _, _ := f.lateSplitRun(t, persistentBase, func(p uint32) {
		members := f.postingState(p).members
		require.NoError(t, f.index.Delete(members[2:]...))
		require.NoError(t, f.index.clean(ctx))
		require.True(t, f.postingState(p).retired, "posting %d was merged by the cleanup", p)
		before = read()
	})
	require.Equal(t, before, read(), "the split of posting %d, retired meanwhile, left nothing", p)
	f.covered(t, "after the split abandoned")
}

// The defaults, by the user's rule evaluated on 2026-12-07 (bench-report.md
// of feat/posting-edge-index, "El split tardío: la regla"): an index opened
// as a node opens it delivers its batches late and splits its postings in the
// holds of their batches; the late split is on only where it is asked for
// (lateSplit), and never without the late delivery. Through a growth that
// splits postings, a split is computed after its batch only where it is on.
func TestPersistentLateSplitIsOffByDefault(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 300
	tests := []struct {
		name                    string
		change                  func(cfg *PersistentConfig)
		lateDelivery, lateSplit bool
	}{
		{name: "as a node opens it", lateDelivery: true},
		{
			name: "with the late split asked for", change: func(cfg *PersistentConfig) { cfg.lateSplit = true },
			lateDelivery: true, lateSplit: true,
		},
		{
			name: "with the late split asked for and the late delivery off",
			change: func(cfg *PersistentConfig) {
				cfg.lateSplit, cfg.noLateDelivery = true, true
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := memFixture(t, total, tt.change)
			f.add(t, 0, persistentBase)
			f.index.mu.RLock()
			g := f.index.g
			late, lateSplits, splits := g.late(), g.lateSplits, g.meta.Splits
			f.index.mu.RUnlock()
			require.Equal(t, tt.lateDelivery, late, "the late delivery")
			require.Equal(t, tt.lateSplit, late && lateSplits, "the late split")

			var computed atomic.Int64
			f.onCrash(func(point string, _ int) {
				if point == lateSplitComputed {
					computed.Add(1)
				}
			})
			f.add(t, persistentBase, total)
			f.onCrash(nil)
			f.index.mu.RLock()
			grown := f.index.g.meta.Splits - splits
			f.index.mu.RUnlock()
			require.Positive(t, grown, "postings split in the growth")
			if tt.lateSplit {
				require.Positive(t, computed.Load(), "splits computed after their batches")
			} else {
				require.Zero(t, computed.Load(), "no split computed after its batch")
			}
			f.covered(t, tt.name)
		})
	}
}

// 8: with both parts off, the index is the one of before: a batch holds the
// index in holds of applyChunk inserts and writes its records with it held,
// and a posting splits in the hold of the insert that takes it past its
// threshold. And the parts apply to the index in memory laid out by posting
// with its codes in memory and no healing alone: every other index lets go of
// nothing before its record. TestPersistentWindowOfACallerAloneBuildsTheSameIndex
// has the identity with both off.
func TestPersistentLateOnlyWhereItApplies(t *testing.T) {
	t.Parallel()
	const batch = 12
	tests := []struct {
		name    string
		fixture func(t *testing.T, n int) *persistentFixture
		toRows  bool
		// letGo is how many times a batch of twelve lets the index go before
		// its record.
		letGo int
	}{
		{name: "in memory by posting, by default", letGo: 1, fixture: func(t *testing.T, n int) *persistentFixture {
			return lateFixture(t, n, nil)
		}},
		{name: "in memory by posting, with the late split", letGo: 1, fixture: func(t *testing.T, n int) *persistentFixture {
			return lateSplitFixture(t, n)
		}},
		{name: "in memory by posting, with the late delivery off and the late split asked for", fixture: func(t *testing.T, n int) *persistentFixture {
			return lateFixture(t, n, func(cfg *PersistentConfig) { cfg.noLateDelivery, cfg.lateSplit = true, true })
		}},
		{name: "in memory by posting, with the late delivery off", fixture: func(t *testing.T, n int) *persistentFixture {
			return lateFixture(t, n, func(cfg *PersistentConfig) { cfg.noLateDelivery = true })
		}},
		{name: "in memory by posting, switched to rows", toRows: true, fixture: func(t *testing.T, n int) *persistentFixture {
			return lateFixture(t, n, nil)
		}},
		{name: "in memory in pages", fixture: func(t *testing.T, n int) *persistentFixture {
			return memFixture(t, n, func(cfg *PersistentConfig) { cfg.noMaintenance, cfg.memPages = true, true })
		}},
		{name: "in memory, healing by blocks", fixture: func(t *testing.T, n int) *persistentFixture {
			return memHealFixture(t, n, healConfig{}, func(cfg *PersistentConfig) { cfg.noMaintenance = true })
		}},
		{name: "in rows", fixture: func(t *testing.T, n int) *persistentFixture {
			return newPersistentFixtureWith(t, n, func(cfg *PersistentConfig) { cfg.noMaintenance = true })
		}},
		{name: "in rows, with no codes in memory", fixture: func(t *testing.T, n int) *persistentFixture {
			return newPersistentFixtureMode(t, n, ent.CacheModeNone, func(cfg *PersistentConfig) { cfg.noMaintenance = true })
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := tt.fixture(t, persistentBase+2*batch)
			f.add(t, 0, persistentBase)
			if tt.toRows {
				f.switched(t)
			}
			var lets atomic.Int64
			f.onCrash(func(point string, _ int) {
				if point == lateLetGo {
					lets.Add(1)
				}
			})
			for from := persistentBase; from < persistentBase+2*batch; from += batch {
				lets.Store(0)
				f.applyPlanned(t, from, from+batch)
				require.Equal(t, int64(tt.letGo), lets.Load(), "the batch from doc %d", from)
			}
			f.onCrash(nil)
			f.covered(t, tt.name)
		})
	}
}

// 9: inserts of several callers, queries, deletes, checkpoints and syncs, all
// at once: under -race, nothing of the window is read or written next to
// whoever writes it, and the index is whole after, and as whole opened from a
// copy of its files. With the defaults, and with the late split.
func TestPersistentLateNextToEverything(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		change func(cfg *PersistentConfig)
	}{
		{name: "by default"},
		{name: "with the late split", change: func(cfg *PersistentConfig) { cfg.lateSplit = true }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			lateNextToEverything(t, tt.change)
		})
	}
}

func lateNextToEverything(t *testing.T, change func(cfg *PersistentConfig)) {
	ctx := concurrentCtx()
	const callers, each = 4, 60
	const total = persistentBase + 40 + callers*each
	f := edgeLogFixture(t, total, change)
	f.add(t, 0, persistentBase+40)

	stop := make(chan struct{})
	eg := enterrors.NewErrorGroupWrapper(testLogger())
	var others sync.WaitGroup
	other := func(fn func() error) {
		others.Add(1)
		eg.Go(func() error {
			defer others.Done()
			for {
				select {
				case <-stop:
					return nil
				default:
				}
				if err := fn(); err != nil {
					return err
				}
			}
		})
	}
	var q atomic.Int64
	other(func() error {
		i := int(q.Add(1)) % len(f.queries)
		_, _, err := f.index.SearchByVector(ctx, f.queries[i], 10, nil)
		return err
	})
	other(func() error {
		i := int(q.Add(1)) % len(f.queries)
		_, _, err := f.index.SearchByVector(ctx, f.queries[i], 10, nil)
		return err
	})
	other(func() error { return f.index.checkpointNow(ctx) })
	other(func() error {
		time.Sleep(time.Millisecond)
		return f.index.Flush()
	})
	var deletedMu sync.Mutex
	deleted := map[uint64]bool{}
	var nextDelete atomic.Int64
	other(func() error {
		id := uint64(nextDelete.Add(7))
		if id >= persistentBase+40 {
			time.Sleep(time.Millisecond)
			return nil
		}
		if err := f.index.Delete(id); err != nil {
			return err
		}
		deletedMu.Lock()
		deleted[id] = true
		deletedMu.Unlock()
		return nil
	})
	var inserts sync.WaitGroup
	insertErrs := make([]error, callers)
	inserts.Add(callers)
	for c := range callers {
		from := persistentBase + 40 + c*each
		enterrors.GoWrapper(func() {
			defer inserts.Done()
			for id := from; id < from+each; id += 10 {
				if err := f.index.AddBatch(ctx, sequentialIDs(10, uint64(id)), f.vectors[id:id+10]); err != nil {
					insertErrs[c] = err
					return
				}
			}
		}, testLogger())
	}
	inserts.Wait()
	close(stop)
	require.NoError(t, eg.Wait())
	others.Wait()
	for c, err := range insertErrs {
		require.NoError(t, err, "caller %d", c)
	}
	require.NotEmpty(t, deleted, "deletes ran next to the inserts")
	for id := range uint64(total) {
		require.Equal(t, !deleted[id], f.index.ContainsDoc(id), "doc %d", id)
	}
	f.covered(t, "after everything at once")
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)
	c := f.crashed(t)
	c.edgeLogSame(t, "opened from a copy after everything at once", view, ids, dists)
}
