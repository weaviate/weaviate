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

// A merge of the cleanup moves the members of a posting into another
// (growClean.join, growHeal.merged). Whoever had crossed with the posting
// that receives them, and not with the one they come from, had not met them:
// its recent vectors never ranked them, nor did they get those as inverse
// edges, and it still counts the receiving posting as crossed, directly or by
// the lineage of the splits, as a completion that waits does. Found while
// fixing B1-B3 of the code check of the diagnosis, pinned red by 2707a45d3e.
//
// The fix, by the user's order: the members that came old are made recent
// again, as an arrival is, keeping their lists, so the posting that receives
// them is open with them, has changed, and crosses from its own side against
// whatever its votes take, every pair offered both ways. Whoever had crossed
// with it meets them from there, as it meets any vector that arrives in it:
// it still counts the posting as crossed, as it would after an arrival. That
// it meets them is checked through the index
// (TestPersistentHealMergeMeetsWhoCrossedTheReceivingPosting).
//
// Posting 1 is open, its recent vector 5 has crossed with posting 2 and not
// with posting 3; a completion of posting 6 waits, having crossed with 2; and
// posting 4 was split into 40 and 41, which 1 crossed by crossing 4. Posting
// 3, of the old vectors 30 and 31, is merged into 2, and posting 9, of the old
// vector 60, into 40; then posting 8, of the old vector 80, into 2 again.
func TestHealMergeRequeuesWhatCameIntoACrossedPosting(t *testing.T) {
	t.Parallel()
	h := newMemoryHeal(96)
	h.live = 6
	h.state[5] = healRecentBit
	hp := h.open(1)
	hp.recent = 1
	h.recents[5] = &healRecent{since: hp.change}
	hp.cross(2)
	hp.cross(4)
	c := &healCompletion{p: 6, crossed: []uint32{2, 4}, docs: []uint32{7}}
	h.completions = append(h.completions, c)
	h.split(4, 40, &[2][]uint64{{42}, {43}})

	h.retired(3)
	require.Equal(t, 2, mergedInMemory(h, 2, []uint64{30, 31}, 30, 31))
	h.retired(9)
	require.Equal(t, 1, mergedInMemory(h, 40, []uint64{60}, 60))

	for _, into := range []struct {
		p     uint32
		moved []uint32
	}{{p: 2, moved: []uint32{30, 31}}, {p: 40, moved: []uint32{60}}} {
		q := h.postings[into.p]
		require.NotNil(t, q, "posting %d, which received old vectors, is open", into.p)
		assert.Equal(t, len(into.moved), q.recent, "posting %d: its recent vectors", into.p)
		assert.Empty(t, q.crossed, "posting %d has changed: it crosses again", into.p)
		assert.False(t, q.self, "posting %d crosses with itself again", into.p)
		for _, docID := range into.moved {
			r := h.recents[docID]
			require.NotNil(t, r, "doc %d, which came old into posting %d, is recent", docID, into.p)
			assert.True(t, r.keeps, "doc %d keeps the list it had", docID)
			assert.Equal(t, q.change, r.since, "doc %d came with the change of posting %d", docID, into.p)
			assert.False(t, r.entered(), "doc %d has entered no crossing yet", docID)
		}
		// It crosses from its own side, and nothing it has crossed keeps it
		// from the posting and the completion that had crossed with it (what
		// its votes and its nearest pass over, votedSkip and nextOf).
		assert.False(t, h.crossedWith(q, 1), "posting %d may cross with posting 1", into.p)
		assert.False(t, h.crossedWith(q, 6), "posting %d may cross with posting 6", into.p)
	}
	// As after a vector that arrives in it: what posting 1 and the completion
	// crossed stays, the receiving posting being the one that crosses again.
	assert.True(t, h.crossedWith(hp, 2))
	assert.True(t, h.crossedWith(hp, 40))
	assert.True(t, h.crossedIn(c.crossed, 2))
	assert.True(t, h.crossedIn(c.crossed, 40))

	// Another merge into posting 2 while it is open: what came first keeps the
	// change it came at, what came last comes at a later one.
	first := h.postings[2].change
	h.retired(8)
	require.Equal(t, 1, mergedInMemory(h, 2, []uint64{80}, 80))
	q := h.postings[2]
	assert.Equal(t, 3, q.recent)
	assert.Greater(t, q.change, first)
	assert.Equal(t, first, h.recents[30].since)
	assert.Equal(t, q.change, h.recents[80].since)
	assert.True(t, h.recents[80].keeps)
}

// A merge whose members are all marked deleted, or none, opens nothing: there
// is nobody to make recent, and nobody is given an edge to a marked vector.
// One that brings recent vectors only makes none recent again.
func TestHealMergeOfNothingToRequeue(t *testing.T) {
	t.Parallel()
	h := newMemoryHeal(32)
	h.live = 3
	assert.Zero(t, mergedInMemory(h, 2, []uint64{10, 11}))
	assert.Nil(t, h.postings[2], "no recent vector came")
	assert.Zero(t, mergedInMemory(h, 2, nil))
	assert.Nil(t, h.postings[2])

	cameInMemory(h, 3, 12)
	delete(h.postings, 3)
	assert.Zero(t, mergedInMemory(h, 2, []uint64{12, 13}))
	q := h.postings[2]
	require.NotNil(t, q, "a recent vector came")
	assert.Equal(t, 1, q.recent)
	assert.False(t, h.recents[12].keeps, "a vector that was recent keeps no list it did not have")
	assert.Nil(t, h.recents[13])
}

// The seeds take first an open posting that holds vectors a merge made
// recent again, ahead of the postings the arrivals keep filling (the user's
// order of 3 December: those vectors came into the backlog with no wait, and
// go first, and then the new arrivals); among such postings, and among the
// others, the policy decides. With the ingest at B, the arrivals keep opening
// postings with more recent vectors, or with lower numbers among equals, and
// a posting with few of them would otherwise wait for as long as the ingest
// lasts.
func TestHealSeedTakesWhatAMergeMadeRecentFirst(t *testing.T) {
	t.Parallel()
	h := newMemoryHeal(96)
	h.cfg.seed = healSeedMostRecent{}
	h.live = 10
	arrive := func(p uint32, docs ...uint32) {
		for _, docID := range docs {
			h.state[docID] = healRecentBit
			h.cameIn(p, docID, 1, nil)
		}
	}
	// Posting 3 has two arrivals and posting 1 one; posting 7 receives the old
	// vector 70 by a merge.
	arrive(3, 31, 32)
	arrive(1, 11)
	h.retired(9)
	require.Equal(t, 1, mergedInMemory(h, 7, []uint64{70}, 70))
	seed, _ := h.bestSeed(nil)
	assert.Equal(t, uint32(7), seed, "the posting with a vector a merge made recent again goes first")

	// More arrivals do not take its place, in another posting or in its own.
	arrive(2, 21, 22, 23)
	arrive(7, 71)
	seed, _ = h.bestSeed(nil)
	assert.Equal(t, uint32(7), seed)

	// While it is in a block in flight, the policy picks among the others.
	h.busy[7] = struct{}{}
	seed, _ = h.bestSeed(nil)
	assert.Equal(t, uint32(2), seed, "then the most recent vectors")
	delete(h.busy, 7)

	// Among two postings with such vectors the policy decides: two recent
	// vectors each, the lower number first.
	h.retired(8)
	require.Equal(t, 2, mergedInMemory(h, 5, []uint64{50, 51}, 50, 51))
	seed, _ = h.bestSeed(nil)
	assert.Equal(t, uint32(5), seed)
}
