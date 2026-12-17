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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// postingMarks compares the table of the postings that hold a vector marked
// deleted with what the marks and the posting map say, posting by posting. It
// returns how many postings hold one, and how many the table tells of that
// hold none. A posting that holds one and is not in the table fails the test,
// and so does a table that is not the one the searches read.
func (f *persistentFixture) postingMarks(t *testing.T, at string) (holding, spare int) {
	t.Helper()
	f.index.mu.RLock()
	g := f.index.g
	want := make([]bool, g.meta.Postings)
	for docID, gone := range g.deleted {
		if p := g.st.side.postingOf[docID]; gone && int(p) < len(want) {
			want[p] = true
		}
	}
	got, read := slices.Clone(g.markedPostings), g.st.markedPostings
	shared := len(read) == len(got) && (len(got) == 0 || &read[0] == &g.markedPostings[0])
	f.index.mu.RUnlock()

	require.Len(t, got, len(want), "%s: an entry of the table for every posting", at)
	require.True(t, shared, "%s: the searches read the table the index keeps", at)
	for p := range want {
		switch {
		case want[p]:
			holding++
			require.True(t, got[p], "%s: posting %d holds a marked vector, and the table does not tell of it", at, p)
		case got[p]:
			spare++
		}
	}
	return holding, spare
}

// searchedWithDists returns what the index answers to every query of the fixture, with
// the distances, as it is: nothing of it is settled first.
func (f *persistentFixture) searchedWithDists(t *testing.T, at string, k int) (ids [][]uint64, dists [][]float32) {
	t.Helper()
	ctx := persistentCtx()
	for i, query := range f.queries {
		found, foundDists, err := f.index.SearchByVector(ctx, query, k, nil, nil)
		require.NoError(t, err, "%s: query %d", at, i)
		for _, id := range found {
			require.True(t, f.index.ContainsDoc(id), "%s: query %d returned doc %d, which the index does not hold", at, i, id)
		}
		ids, dists = append(ids, found), append(dists, foundDists)
	}
	return ids, dists
}

// searchedReadingEveryMark is searchedWithDists with the searches reading the mark of
// every member they score, as those of an index that does not keep which
// postings hold a marked vector do: the table is taken from the state the
// searches read, and given back.
func (f *persistentFixture) searchedReadingEveryMark(t *testing.T, at string, k int) (ids [][]uint64, dists [][]float32) {
	t.Helper()
	f.index.mu.Lock()
	st := f.index.g.st
	table := st.markedPostings
	st.markedPostings = nil
	f.index.mu.Unlock()
	defer func() {
		f.index.mu.Lock()
		st.markedPostings = table
		f.index.mu.Unlock()
	}()
	return f.searchedWithDists(t, at, k)
}

// An index that keeps which postings hold a vector marked deleted
// (postingMarks) tells of every posting that holds one, whatever happens to
// the marks and to the postings: vectors are marked, postings with marked
// vectors split, the index is opened again, the pass over the deleted vectors
// takes them out and merges the postings it leaves small, and vectors are
// marked after it. At every stage the table is compared with what the marks
// and the posting map say: it never misses a posting, and it tells of none
// that holds no marked vector. And the index answers every query as it does
// reading the mark of every member, with the same distances, and returns no
// deleted vector.
func TestPersistentKeepsWhichPostingsHoldMarkedVectors(t *testing.T) {
	t.Parallel()
	for _, cacheMode := range cacheModes {
		t.Run(cacheMode, func(t *testing.T) {
			t.Parallel()
			persistentKeepsWhichPostingsHoldMarkedVectors(t, cacheMode)
		})
	}
}

func persistentKeepsWhichPostingsHoldMarkedVectors(t *testing.T, cacheMode string) {
	ctx := persistentCtx()
	const k = 10
	// grown is the vectors the index holds when the first are deleted, and
	// total those it ends with: more than two postings hold without one of
	// them splitting.
	const grown = persistentBase + 40
	const total = persistentBase + 260
	// Nothing runs by itself: the pass over the deleted vectors starts when
	// the test calls it, and no insert pays a share of it.
	f := newPersistentFixtureMode(t, total, cacheMode, func(cfg *PersistentConfig) {
		cfg.noMaintenance = true
	})
	f.add(t, 0, grown)

	// check compares the table with the marks, and the answers of the index
	// with those it gives reading every mark. It returns how many postings
	// hold a marked vector.
	check := func(at string) int {
		t.Helper()
		f.covered(t, at)
		holding, spare := f.postingMarks(t, at)
		assert.Zero(t, spare, "%s: the table tells of no posting without a marked vector", at)
		ids, dists := f.searchedWithDists(t, at, k)
		plainIDs, plainDists := f.searchedReadingEveryMark(t, at, k)
		require.Equal(t, plainIDs, ids, "%s: the answers of the index, and those it gives reading every mark", at)
		require.Equal(t, plainDists, dists, "%s: the distances of those answers", at)
		return holding
	}
	splitsNow := func() int {
		f.index.mu.RLock()
		defer f.index.mu.RUnlock()
		return f.index.g.meta.Splits
	}
	remove := func(ids ...uint64) {
		t.Helper()
		require.NoError(t, f.index.Delete(ids...))
		for _, id := range ids {
			require.False(t, f.index.ContainsDoc(id), "doc %d was deleted", id)
		}
	}

	require.NotNil(t, f.index.g.markedPostings, "the index keeps the table")
	require.Zero(t, check("grown, with nothing deleted"), "no posting holds a marked vector")

	// A vector of every nine is marked: both postings of the base hold some.
	var first []uint64
	for id := uint64(4); id < grown; id += 9 {
		first = append(first, id)
	}
	remove(first...)
	require.Positive(t, check("with vectors marked"), "postings hold marked vectors")

	// The postings split under the inserts, with their marked vectors in them.
	splits := splitsNow()
	f.add(t, grown, total)
	require.Greater(t, splitsNow(), splits, "postings split, with marked vectors in them")
	require.Positive(t, check("after the postings split"))
	// More are marked, among those that came since.
	remove(uint64(grown+1), uint64(grown+17), uint64(total-2))
	holding := check("with more vectors marked")

	// A table that misses a posting is caught by the checks of the index.
	f.index.mu.Lock()
	g := f.index.g
	missed := g.st.side.postingOf[first[0]]
	g.markedPostings[missed] = false
	caught := g.checkMarkedPostings()
	g.markedPostings[missed] = true
	f.index.mu.Unlock()
	require.ErrorContains(t, caught, "the table does not tell of its posting")

	// Opened again, the table is the one the marks give.
	before, beforeDists := f.searchedWithDists(t, "before it is opened again", k)
	f.restart(t)
	require.NotNil(t, f.index.g.markedPostings, "the index keeps the table, opened again")
	require.Equal(t, holding, check("opened again"), "the postings that hold a marked vector")
	after, afterDists := f.searchedWithDists(t, "opened again", k)
	require.Equal(t, before, after, "the same answers, opened again")
	require.Equal(t, beforeDists, afterDists, "the same distances, opened again")

	// The pass takes every marked vector out, and merges the postings it left
	// small: no posting holds one.
	require.NoError(t, f.index.clean(ctx))
	require.Zero(t, f.marked())
	require.Zero(t, check("cleaned"), "no posting holds a marked vector")

	// And vectors are marked after it, in the postings as the pass left them.
	remove(uint64(1), uint64(grown+2), uint64(total-1))
	require.Positive(t, check("with vectors marked after the pass"))
	f.restart(t)
	require.Positive(t, check("opened again, after the pass"))
	f.vectorsIntact(t, "at the end")
}
