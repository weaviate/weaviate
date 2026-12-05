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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// splitReads is what the splits of an index did since it was opened: how
// many there were, and failed, the vectors they read themselves, those they
// took from the ones read ahead of them, and those that were read ahead.
type splitReads struct {
	splits, failed     int
	read, taken, ahead int64
}

func (f *persistentFixture) splitReads() splitReads {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	return splitReads{
		splits: g.meta.Splits, failed: g.meta.SplitsFailed,
		read: g.stats.SplitVectors.N, taken: g.stats.SplitPrefetched.N, ahead: g.stats.SplitPrefetchReads.N,
	}
}

// What the splits of a case of TestPersistentReadsAheadOfItsSplits must have
// taken from the vectors read ahead of them: all but the vectors that came
// with their batch, a part, or none.
const (
	takesMost = iota
	takesSome
	takesNone
)

// An index that reads the vectors of its splits ahead of them (splitPrefetch)
// is the index that reads them with the index taken: a split takes from the
// vectors its batch read ahead those that are there, reads the others, and
// leaves what it leaves without them. Copies of one index are given the same
// batches of twelve inserts, enough of them for postings to split under them.
// One reads as ever. The others read ahead, with a batch applied in one hold
// or in several, and with what was read ahead changed before the batch takes
// the index: emptied, so that every split reads as ever, as one the batch did
// not foresee does; with every other vector taken out; and with another
// vector put under the doc ids the batch brings, which the insert of each
// takes out again. All of them hold what the first holds, to the last list of
// edges and centroid, pass the checks of an index and answer the same; and
// their splits had as many vectors, read ahead or not.
func TestPersistentReadsAheadOfItsSplits(t *testing.T) {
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

	type grown struct {
		digest  string
		answers [][]uint64
		reads   splitReads
		// threshold is the size past which a posting of the index splits.
		threshold int
	}
	// grow opens a copy of the base with its config changed, has it take the
	// batches, and returns what it is then. onPrefetch, if set, runs with the
	// first doc id of every batch and the vectors the batch read ahead of its
	// splits, before the batch takes the index.
	grow := func(t *testing.T, at string, change func(cfg *PersistentConfig),
		onPrefetch func(from int, vectors map[uint64][]float32),
	) grown {
		t.Helper()
		c := f.copiedWith(t, change)
		from := persistentBase
		if onPrefetch != nil {
			c.index.batches.onPrefetch = func(vectors map[uint64][]float32) { onPrefetch(from, vectors) }
		}
		for ; from < total; from += batch {
			c.applyPlanned(t, from, from+batch)
		}
		require.NoError(t, c.index.Flush())
		c.covered(t, at)
		c.vectorsIntact(t, at)
		c.index.mu.RLock()
		kept, threshold := c.index.g.prefetched, c.index.g.meta.Threshold
		c.index.mu.RUnlock()
		require.Nil(t, kept, "%s: nothing read ahead is kept once its batch is applied", at)
		return grown{digest: c.digest(t), answers: c.answers(t, k), reads: c.splitReads(), threshold: threshold}
	}
	off := grow(t, "reading with the index taken", func(cfg *PersistentConfig) {
		cfg.noSplitPrefetch, cfg.applyChunk = true, -1
	}, nil)
	require.Positive(t, off.reads.splits, "postings split under the batches")
	require.Positive(t, off.reads.read, "the splits read the vectors of their postings")
	require.Zero(t, off.reads.taken, "nothing is read ahead unless the index is opened to")
	require.Zero(t, off.reads.ahead, "nothing is read ahead unless the index is opened to")

	// other is a vector no doc of the fixture has.
	other := make([]float32, persistentDims)
	other[0] = 1
	tests := []struct {
		name string
		// chunk is how many inserts of a batch a hold applies: negative for
		// all, 0 for those of the default.
		chunk int
		// change, if set, changes the vectors a batch read ahead, whose first
		// doc id is from, before the batch takes the index.
		change func(from int, vectors map[uint64][]float32)
		// taken is what the splits must have taken from the vectors read
		// ahead.
		taken int
	}{
		{name: "read ahead", chunk: -1, taken: takesMost},
		{name: "read ahead, a batch applied four inserts a hold", chunk: 4, taken: takesMost},
		{name: "read ahead, as the index opens by default", taken: takesMost},
		{
			name:   "read ahead and emptied: every split reads as one that was not foreseen",
			chunk:  -1,
			change: func(_ int, vectors map[uint64][]float32) { clear(vectors) },
			taken:  takesNone,
		},
		{
			name:  "read ahead, with every other vector taken out",
			chunk: -1,
			change: func(_ int, vectors map[uint64][]float32) {
				for docID := range vectors {
					if docID%2 == 1 {
						delete(vectors, docID)
					}
				}
			},
			taken: takesSome,
		},
		{
			name:  "read ahead, with another vector under the doc ids the batch brings",
			chunk: -1,
			change: func(from int, vectors map[uint64][]float32) {
				if vectors == nil {
					return
				}
				for id := from; id < from+batch; id++ {
					vectors[uint64(id)] = other
				}
			},
			taken: takesMost,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// seen counts the vectors the batches read ahead, as they read them.
			seen := 0
			on := grow(t, tt.name, func(cfg *PersistentConfig) {
				cfg.applyChunk = tt.chunk
			}, func(from int, vectors map[uint64][]float32) {
				seen += len(vectors)
				if tt.change != nil {
					tt.change(from, vectors)
				}
			})
			require.Positive(t, seen, "the batches read vectors ahead of their splits")
			assert.Equal(t, off.digest, on.digest, "the index that reads with the index taken")
			require.Equal(t, off.answers, on.answers, "the same answers")
			require.Equal(t, off.reads.splits, on.reads.splits, "the same splits")
			require.Equal(t, off.reads.failed, on.reads.failed, "the same splits that failed")
			require.Equal(t, off.reads.read, on.reads.read+on.reads.taken,
				"every split had the vectors it has reading them itself")
			switch tt.taken {
			case takesMost:
				// The first split of a batch is always foreseen: it had every
				// vector of its posting read ahead but those of the docs that
				// came with the batch, which are at most the batch.
				require.GreaterOrEqual(t, on.reads.taken, int64(on.threshold+1-batch),
					"a split it foresaw reads itself the vectors that came with its batch, and no other")
			case takesSome:
				require.Positive(t, on.reads.taken, "the splits took the vectors that were left")
				require.Less(t, on.reads.taken, off.reads.read, "and read those that were taken out")
			case takesNone:
				require.Zero(t, on.reads.taken, "nothing was left to take")
				require.Equal(t, off.reads.read, on.reads.read, "every split read as ever")
			}
		})
	}
}

// What a batch reads ahead is the vectors of the members of the postings its
// plans take past their threshold, as the index holds them, and of no other
// posting: one its plans leave at the threshold, or under it, is not read, nor
// is one the index never gave out, and an index that was not opened to read
// ahead reads nothing.
func TestGrowPrefetchSplitsForeseesTheSplits(t *testing.T) {
	t.Parallel()
	f := newPersistentFixtureWith(t, persistentBase, func(cfg *PersistentConfig) {
		cfg.noMaintenance = true
	})
	f.add(t, 0, persistentBase)

	// The first posting of the index and, if there is one, another: their
	// members, and how many inserts leave the first at its threshold.
	f.index.mu.RLock()
	g := f.index.g
	var live []uint64
	for p, size := range g.size {
		if size > 0 {
			live = append(live, uint64(p))
		}
	}
	never := uint64(g.meta.Postings + 5)
	threshold := g.meta.Threshold
	var first, second uint64
	var members []uint64
	short := 0
	if len(live) > 0 {
		first, second = live[0], live[len(live)-1]
		short = threshold - int(g.size[first])
		for docID, held := range g.live {
			if held && uint64(g.st.side.postingOf[docID]) == first {
				members = append(members, uint64(docID))
			}
		}
	}
	secondSize := 0
	if len(live) > 0 {
		secondSize = int(g.size[second])
	}
	f.index.mu.RUnlock()
	require.NotEmpty(t, live, "the index has postings")
	require.NotEmpty(t, members, "the first posting has members")
	require.GreaterOrEqual(t, short, 0, "the first posting is not past its threshold")
	if second != first {
		require.Less(t, secondSize+1, threshold, "one insert leaves the other posting under its threshold")
	}

	// plans is so many plans that chose a posting.
	plans := func(p uint64, n int) []uint64 {
		entries := make([]uint64, n)
		for i := range entries {
			entries[i] = p
		}
		return entries
	}
	tests := []struct {
		name    string
		entries []uint64
		// off has the index not read ahead.
		off bool
		// want tells that the vectors of the members of the first posting
		// come back, and no other.
		want bool
	}{
		{name: "no plan"},
		{name: "plans that leave the posting at its threshold", entries: plans(first, short)},
		{name: "plans that take the posting past its threshold", entries: plans(first, short+1), want: true},
		{
			name:    "those plans, after one for a posting that stays under its threshold",
			entries: append([]uint64{second}, plans(first, short+1)...),
			want:    true,
		},
		{name: "plans for a posting the index never gave out", entries: plans(never, short+1)},
		{name: "plans past the threshold, in an index that does not read ahead", entries: plans(first, short+1), off: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f.index.mu.Lock()
			g.splitPrefetch = !tt.off
			f.index.mu.Unlock()
			f.index.mu.RLock()
			got := g.prefetchSplits(tt.entries)
			f.index.mu.RUnlock()
			if !tt.want {
				require.Empty(t, got, "nothing is read ahead")
				return
			}
			require.Len(t, got, len(members), "the vector of every member of the posting, and no other")
			for _, docID := range members {
				require.Equal(t, f.normalized[docID], got[docID], "the vector of doc %d, as the index holds it", docID)
			}
		})
	}
}
