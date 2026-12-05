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

// crossedInMemory has the healing note a block of seed p that crossed it with
// the given postings and with itself, as the apply of the block does
// (noteCrossings), every posting of it as it is now.
func crossedInMemory(h *growHeal, p uint32, with ...uint32) {
	b := &healBlock{posts: append([]uint32{p}, with...), self: 1, seedPairs: len(with)}
	b.change = make([]uint64, len(b.posts))
	for j, q := range b.posts {
		if hp := h.postings[q]; hp != nil {
			b.change[j] = hp.change
		}
	}
	for j := 1; j < len(b.posts); j++ {
		b.pairs = append(b.pairs, healPair{a: 0, b: uint16(j)})
	}
	h.noteCrossings(b)
}

// cameInMemory has the healing note in memory a vector that arrives recent in
// posting p, as came does.
func cameInMemory(h *growHeal, p, docID uint32) {
	h.state[docID] = healRecentBit
	h.cameIn(p, docID, 1, nil)
}

// mergedInMemory has the healing note in memory a merge that moved the given
// members into posting target, of which those of requeue were old and held:
// their bytes are recent with their lists kept, as growHeal.merged writes
// them, and then what it keeps in memory (mergedIn). It returns how many were
// made recent again.
func mergedInMemory(h *growHeal, target uint32, moved []uint64, requeue ...uint64) int {
	for _, docID := range requeue {
		h.state[docID] = healRecentBit | healKeptBit
	}
	return h.mergedIn(target, moved, 1)
}

// What a half of a split takes of what its parent crossed, journey by journey
// (B3 of the code check of the diagnosis; the journey through the index is
// TestPersistentHealHalvesKeepWhatTheirParentCrossed). Posting 1 is split
// into the postings 10 and 11; the postings 2 and 3 are those it crosses
// with; its recent vectors are 5, 6 and 7, and 8 and 9 are old members of it.
// A half takes what its parent crossed since the last of its recent vectors
// came, and keeps what its parent crossed since the first of them came, with
// the change of each, for its own halves.
func TestHealHalvesTakeWhatHoldsForTheirRecentVectors(t *testing.T) {
	t.Parallel()
	const parent, q2, q3 = 1, 2, 3
	type half struct {
		crossed []uint32
		self    bool
	}
	tests := []struct {
		name string
		// do runs what happens to the healing before the split of posting 1,
		// and the members of its halves.
		do     func(h *growHeal)
		halves [2][]uint64
		want   [2]half
	}{
		{
			name: "it never crossed",
			do: func(h *growHeal) {
				cameInMemory(h, parent, 5)
				cameInMemory(h, parent, 6)
			},
			halves: [2][]uint64{{5, 8}, {6, 9}},
		},
		{
			name: "it crossed, then the split: both halves",
			do: func(h *growHeal) {
				cameInMemory(h, parent, 5)
				cameInMemory(h, parent, 6)
				crossedInMemory(h, parent, q2)
			},
			halves: [2][]uint64{{5, 8}, {6, 9}},
			want:   [2]half{{crossed: []uint32{q2}, self: true}, {crossed: []uint32{q2}, self: true}},
		},
		{
			name: "a vector came after it crossed: the half that has it took nothing",
			do: func(h *growHeal) {
				cameInMemory(h, parent, 5)
				cameInMemory(h, parent, 6)
				crossedInMemory(h, parent, q2)
				cameInMemory(h, parent, 7)
			},
			halves: [2][]uint64{{5, 8}, {6, 7, 9}},
			want:   [2]half{{crossed: []uint32{q2}, self: true}, {}},
		},
		{
			name: "a vector came after it crossed, and it crossed again",
			do: func(h *growHeal) {
				cameInMemory(h, parent, 5)
				crossedInMemory(h, parent, q2)
				cameInMemory(h, parent, 7)
				crossedInMemory(h, parent, q3)
			},
			halves: [2][]uint64{{5, 8}, {7, 9}},
			want:   [2]half{{crossed: []uint32{q2, q3}, self: true}, {crossed: []uint32{q3}, self: true}},
		},
		{
			name: "the half with no recent vector is not open",
			do: func(h *growHeal) {
				cameInMemory(h, parent, 5)
				crossedInMemory(h, parent, q2)
			},
			halves: [2][]uint64{{5}, {8, 9}},
			want:   [2]half{{crossed: []uint32{q2}, self: true}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			h := newMemoryHeal(16)
			h.live = 3
			test.do(h)
			h.split(parent, 10, &test.halves)
			for c, want := range test.want {
				hp := h.postings[10+uint32(c)]
				recent, _, _, _ := h.count(test.halves[c])
				if recent == 0 {
					require.Nil(t, hp, "half %d has no recent vector", c)
					continue
				}
				require.NotNil(t, hp, "half %d", c)
				if len(want.crossed) == 0 {
					assert.Empty(t, hp.crossed, "half %d", c)
				} else {
					assert.Equal(t, want.crossed, hp.crossed, "half %d", c)
				}
				assert.Equal(t, want.self, hp.self, "half %d", c)
			}
		})
	}
}

// Two splits in a row: a half keeps what its parent crossed since the first of
// its recent vectors came, so that its own halves take what holds for theirs.
// Posting 1 has vector 5, crosses with 2, has vector 6, crosses with 3; it is
// split with both in posting 10, which has crossed with 3 only, as vector 6
// came after it crossed with 2; then 10 is split, and the half with 5 alone
// has crossed with both.
func TestHealHalvesOfHalvesTakeWhatHoldsForThem(t *testing.T) {
	t.Parallel()
	h := newMemoryHeal(16)
	h.live = 3
	cameInMemory(h, 1, 5)
	crossedInMemory(h, 1, 2)
	cameInMemory(h, 1, 6)
	crossedInMemory(h, 1, 3)
	h.split(1, 10, &[2][]uint64{{5, 6, 8}, {9}})
	require.NotNil(t, h.postings[10])
	require.Nil(t, h.postings[11], "no recent vector in it")
	assert.Equal(t, []uint32{3}, h.postings[10].crossed)
	assert.True(t, h.postings[10].self)
	h.split(10, 12, &[2][]uint64{{5, 8}, {6}})
	assert.Equal(t, []uint32{2, 3}, h.postings[12].crossed, "the half with the vector that came first")
	assert.True(t, h.postings[12].self)
	assert.Equal(t, []uint32{3}, h.postings[13].crossed, "the half with the vector that came last")
	assert.True(t, h.postings[13].self)
}

// What a half takes names postings by the lineage of the splits: a posting
// its parent crossed with may have been split since, and the parent may be the
// only posting open when it is split itself. The halves of that one count as
// crossed for the half (crossedIn): the lineage is not forgotten before the
// half takes what its parent crossed.
func TestHealHalvesKeepTheLineageOfWhatTheyTook(t *testing.T) {
	t.Parallel()
	h := newMemoryHeal(32)
	h.live = 2
	cameInMemory(h, 1, 5)
	crossedInMemory(h, 1, 2)
	// Posting 2, with no recent vector, is split: 1 is open.
	h.split(2, 20, &[2][]uint64{{21}, {22}})
	// Posting 1 is split, the only one open, with no completion.
	h.split(1, 30, &[2][]uint64{{5}, {8}})
	hp := h.postings[30]
	require.NotNil(t, hp)
	assert.Equal(t, []uint32{2}, hp.crossed)
	for _, q := range []uint32{20, 21} {
		assert.True(t, h.crossedWith(hp, q), "posting %d, a half of the posting the parent crossed with", q)
	}
}

// A merge that brings recent vectors changes the posting that receives them:
// what it crossed before is not true of them. When it is split, the half that
// has them takes nothing of that; the half that has only its own takes it.
func TestHealHalvesAfterAMergeThatBroughtRecentVectors(t *testing.T) {
	t.Parallel()
	h := newMemoryHeal(16)
	h.live = 4
	cameInMemory(h, 1, 5)
	crossedInMemory(h, 1, 2)
	// Vector 6 was recent in posting 4, which the cleanup merges into 1; 7
	// was old there, and is made recent again.
	cameInMemory(h, 4, 6)
	crossedInMemory(h, 4, 2, 3)
	delete(h.postings, 4)
	require.Equal(t, 1, mergedInMemory(h, 1, []uint64{6, 7}, 7))
	require.Empty(t, h.postings[1].crossed, "the posting that received recent vectors has changed")
	h.split(1, 10, &[2][]uint64{{5, 8}, {6, 7}})
	assert.Equal(t, []uint32{2}, h.postings[10].crossed, "the half of its own recent vector")
	assert.True(t, h.postings[10].self)
	assert.Empty(t, h.postings[11].crossed, "the half of the vector the merge brought")
	assert.False(t, h.postings[11].self)
}
