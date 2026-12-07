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
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// The window of an insert lets the index go plan by plan (searchWindow):
// whoever applies a batch waits for the plan that is being searched, and not
// for the rest of the window it is of. The tests here pin what that changes
// and what it does not.

// addAsAWindowWas adds the vectors of the doc ids [from, to) as a caller alone
// added them when a window held the index for all of its plans: the plans of
// a window searched one after another with the index held for reading once,
// and then applied as one batch. It is the control of the identity below, and
// uses nothing of the batches.
func (f *persistentFixture) addAsAWindowWas(t *testing.T, from, to int) {
	t.Helper()
	ctx := persistentCtx()
	p := f.index
	for start := from; start < to; start += insertWindow {
		end := min(start+insertWindow, to)
		batch := make([]*batchEntry, 0, insertWindow)
		p.mu.RLock()
		require.NoError(t, p.usable())
		for id := start; id < end; id++ {
			plan := p.plans.Get().(*growPlan)
			plan.work = nil
			require.NoError(t, p.g.plan(ctx, plan, uint64(id), distancer.Normalize(f.vectors[id])), "doc %d", id)
			batch = append(batch, &batchEntry{id: uint64(id), plan: plan})
		}
		p.mu.RUnlock()
		p.applyBatch(ctx, batch)
		for _, e := range batch {
			require.NoError(t, e.err, "doc %d", e.id)
			require.True(t, e.inserted, "doc %d", e.id)
		}
	}
}

// The identity: with one caller and the same order of arrival, the index is,
// posting for posting, list for list, distance for distance and answer for
// answer, the one a caller alone left when a window held the index for all of
// its plans. A caller alone searches the plans of a window over the same
// index, since no batch is applied between two of them, and they are applied
// together when the window ends: letting the index go between two plans
// changes nothing of what it builds. Through the splits of the growth, with
// the index in rows and in memory, and with windows that are not whole.
func TestPersistentWindowOfACallerAloneBuildsTheSameIndex(t *testing.T) {
	t.Parallel()
	const total, k = persistentBase + 403, 10
	tests := []struct {
		name string
		// fixture makes an index with nothing running in the background.
		fixture func(t *testing.T) *persistentFixture
	}{
		{name: "in rows", fixture: func(t *testing.T) *persistentFixture {
			return newPersistentFixtureMode(t, total, ent.CacheModeRouting, func(cfg *PersistentConfig) {
				cfg.noBackground = true
			})
		}},
		{name: "in rows, with no codes in memory", fixture: func(t *testing.T) *persistentFixture {
			return newPersistentFixtureMode(t, total, ent.CacheModeNone, func(cfg *PersistentConfig) {
				cfg.noBackground = true
			})
		}},
		{name: "in memory, with the log of its lists", fixture: func(t *testing.T) *persistentFixture {
			return edgeLogFixture(t, total, nil)
		}},
		// The step 2 of the windows off, both of its parts: the batches write
		// with the index held and split in their holds, as before it.
		{name: "in memory, with the log of its lists, with both parts of the step 2 off", fixture: func(t *testing.T) *persistentFixture {
			return edgeLogFixture(t, total, func(cfg *PersistentConfig) { cfg.noLateDelivery = true })
		}},
		// And with the late split, off by default, turned on.
		{name: "in memory, with the log of its lists, with the late split", fixture: func(t *testing.T) *persistentFixture {
			return edgeLogFixture(t, total, func(cfg *PersistentConfig) { cfg.lateSplit = true })
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			control, f := tt.fixture(t), tt.fixture(t)
			control.add(t, 0, persistentBase)
			f.add(t, 0, persistentBase)
			require.Equal(t, control.healView(t), f.healView(t), "the two bases")

			// Three calls of a caller, the second of a number of vectors that
			// is not a multiple of the window.
			splits := control.index.g.meta.Postings
			parts := [][2]int{
				{persistentBase, persistentBase + 200},
				{persistentBase + 200, persistentBase + 303},
				{persistentBase + 303, total},
			}
			for _, part := range parts {
				from, to := part[0], part[1]
				control.addAsAWindowWas(t, from, to)
				require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(to-from, uint64(from)), f.vectors[from:to]))

				at := "after the vectors up to " + strconv.Itoa(to)
				want, got := control.healView(t), f.healView(t)
				require.Equal(t, want.posting, got.posting, "%s: the posting of every vector", at)
				require.Equal(t, want.edges, got.edges, "%s: the lists", at)
				require.Equal(t, want.dists, got.dists, "%s: the distances", at)
				wantIDs, wantDists := control.answersWithDists(t, k)
				gotIDs, gotDists := f.answersWithDists(t, k)
				require.Equal(t, wantIDs, gotIDs, "%s: the answers", at)
				require.Equal(t, wantDists, gotDists, "%s: the distances of the answers", at)
			}
			require.Greater(t, control.index.g.meta.Postings, splits, "the index grew through splits")
			require.Equal(t, control.index.g.meta.Postings, f.index.g.meta.Postings)
			require.Equal(t, control.index.g.meta.Live, f.index.g.meta.Live)
			control.covered(t, "the control")
			f.covered(t, "the index")

			// And the batches of the caller alone were its windows.
			b := &f.index.batches
			b.mu.Lock()
			largest := b.largest
			b.mu.Unlock()
			require.Equal(t, insertWindow, largest, "a caller alone applies its window whole")
		})
	}
}

// Whoever applies a batch waits for the plans that are being searched, one a
// caller at most, and not for the windows they are of: with a batch due at
// two plans and three callers of a window each, no batch has more plans than
// the two it gathered and the one each of the other callers was searching,
// where a batch that waited for the windows had the twelve. Every plan of a
// batch searched the index as the batch before it left it, no plan is being
// searched while a batch is applied, every caller returns with its vectors
// in, and every vector is in once.
func TestPersistentBatchWaitsForThePlansBeingSearchedAndNotTheirWindows(t *testing.T) {
	t.Parallel()
	const callers, each, size = 3, insertWindow, 2
	const total = persistentBase + callers*each
	f := newPersistentFixtureMode(t, total, ent.CacheModeRouting, func(cfg *PersistentConfig) {
		cfg.noBackground = true
	})
	f.add(t, 0, persistentBase)

	var joined sync.WaitGroup
	joined.Add(callers)
	var mu sync.Mutex
	var batches, seqs [][]uint64
	var searchingAtApply []int
	b := &f.index.batches
	b.mu.Lock()
	b.size = size
	b.joined = func() {
		joined.Done()
		joined.Wait()
	}
	// With the lock of the batches held by whoever applies.
	b.onApply = func(batch []*batchEntry) {
		mu.Lock()
		defer mu.Unlock()
		ids, seq := make([]uint64, len(batch)), make([]uint64, len(batch))
		for i, e := range batch {
			ids[i], seq[i] = e.id, e.plan.seq
		}
		batches, seqs = append(batches, ids), append(seqs, seq)
		searchingAtApply = append(searchingAtApply, b.searching)
	}
	b.mu.Unlock()

	ctx := context.Background()
	eg := enterrors.NewErrorGroupWrapper(testLogger())
	for c := range callers {
		from := persistentBase + c*each
		eg.Go(func() error {
			return f.index.AddBatch(ctx, sequentialIDs(each, uint64(from)), f.vectors[from:from+each])
		})
	}
	returned := make(chan error, 1)
	enterrors.GoWrapper(func() { returned <- eg.Wait() }, testLogger())
	select {
	case err := <-returned:
		require.NoError(t, err, "every caller succeeds")
	case <-time.After(batchTestPatience):
		b.mu.Lock()
		ready, planning, searching, applying := len(b.ready), b.planning, b.searching, b.applying
		b.mu.Unlock()
		require.FailNowf(t, "the callers did not return",
			"after %s: %d plans left in a batch nobody applies (%d callers in a window, %d plans being searched, a "+
				"batch being applied: %v)", batchTestPatience, ready, planning, searching, applying)
	}

	mu.Lock()
	defer mu.Unlock()
	var all []uint64
	for i, batch := range batches {
		require.LessOrEqual(t, len(batch), size+callers-1,
			"batch %d has the plans it gathered and those that were being searched, not the windows: %v", i, batch)
		require.Zero(t, searchingAtApply[i], "batch %d: no plan is being searched while it is applied", i)
		for _, seq := range seqs[i] {
			require.Equal(t, seqs[i][0], seq, "batch %d: every plan searched the index as the batch before left it", i)
		}
		if i > 0 {
			require.Greater(t, seqs[i][0], seqs[i-1][0], "batch %d searched the index the batch before it left", i)
		}
		all = append(all, batch...)
	}
	require.GreaterOrEqual(t, len(batches), 3, "twelve plans in batches of four at most")
	slices.Sort(all)
	require.Equal(t, sequentialIDs(callers*each, uint64(persistentBase)), all, "every plan in one batch, once")
	for id := range uint64(total) {
		require.True(t, f.index.ContainsDoc(id), "doc %d", id)
	}
	f.covered(t, "after the batches")
}
