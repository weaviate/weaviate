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

// The votes of the recent vectors of a seed, over a fixture whose count can
// be told by hand. Seed 0 has the recent vectors 1 and 2:
//
//	1 -> 10 (posting 1), 11 (posting 2)
//	2 -> 12 (posting 0, the seed), 13 (posting 1), 99 (not held)
//	10 -> 14 (posting 3), 15 (posting 1)
//	11 -> 16 (posting 0)
//	12 -> 17 (posting 2), 99
//	13 -> nothing
//
// The first hop: 10 votes for 1, 11 for 2, 12 for nobody (the seed), 13 for 1;
// the second: 14 for 3, 15 for 1, 16 for nobody, 17 for 2. So posting 1 has
// 3 votes, 2 has 2 and 3 has 1; four entries in each hop, 99 in none. The
// order of their first vote is 1, 3 (by 14, in the second hop of 10), 2.
func TestHealCountVotes(t *testing.T) {
	t.Parallel()
	lists := map[uint32][]uint32{
		1: {10, 11}, 2: {12, 13, 99},
		10: {14, 15}, 11: {16}, 12: {17, 99}, 13: {},
	}
	postingOf := map[uint32]uint32{1: 0, 2: 0, 10: 1, 11: 2, 12: 0, 13: 1, 14: 3, 15: 1, 16: 0, 17: 2}
	counts := map[uint32]uint32{}
	touched, first, second := healCountVotes(0, []uint32{1, 2},
		func(v uint32) []uint32 { return lists[v] },
		func(u uint32) uint32 { return postingOf[u] },
		func(u uint32) bool { return u != 99 },
		counts, nil)
	assert.Equal(t, []uint32{1, 3, 2}, touched)
	assert.Equal(t, map[uint32]uint32{1: 3, 2: 2, 3: 1}, counts)
	assert.Equal(t, 4, first)
	assert.Equal(t, 4, second)

	// A recent vector with nothing in its list votes for nobody.
	clear(counts)
	touched, first, second = healCountVotes(0, []uint32{13}, func(v uint32) []uint32 { return lists[v] },
		func(u uint32) uint32 { return postingOf[u] }, func(uint32) bool { return true }, counts, touched[:0])
	assert.Empty(t, touched)
	assert.Zero(t, first+second)
}

// The order of the postings voted for (simHeal.vote): the most voted first;
// among as many, the nearer by the centroid graph, one among the nearest of
// the seed before one that is not, and those by the distance of their
// centroids and then by their number.
func TestHealOrderVotes(t *testing.T) {
	t.Parallel()
	votes := []healVote{
		{p: 9, votes: 2, rank: -1, dist: 0.5},
		{p: 4, votes: 5, rank: 7},
		{p: 8, votes: 2, rank: -1, dist: 0.3},
		{p: 6, votes: 2, rank: 1},
		{p: 3, votes: 2, rank: -1, dist: 0.3},
		{p: 5, votes: 2, rank: 0},
		{p: 7, votes: 1, rank: 0},
	}
	healOrderVotes(votes)
	order := make([]uint32, len(votes))
	for i, v := range votes {
		order[i] = v.p
	}
	assert.Equal(t, []uint32{4, 5, 6, 3, 8, 9, 7}, order)
}

// The postings a seed takes by its votes: in their order, the first so many
// it has not crossed with, and not the seed nor one already taken.
func TestHealPickVoted(t *testing.T) {
	t.Parallel()
	voted := []healVote{{p: 4}, {p: 5}, {p: 6}, {p: 7}, {p: 8}}
	crossed := map[uint32]bool{5: true, 7: true}
	skip := func(q uint32) bool { return crossed[q] }
	tests := []struct {
		name string
		want int
		into []uint32
		got  []uint32
	}{
		{name: "the first two not crossed", want: 2, got: []uint32{4, 6}},
		{name: "all there are", want: 10, got: []uint32{4, 6, 8}},
		{name: "after those taken already", want: 3, into: []uint32{6}, got: []uint32{6, 4, 8}},
		{name: "none", want: 0, got: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.got, healPickVoted(voted, test.want, skip, slices.Clone(test.into)))
		})
	}
}

// The postings missing for a vector of a posting that settled: of its nearest,
// those that are not its own posting nor the one that settled, live, and not
// crossed with (complete=16/1's detection, simHeal.complete).
func TestHealMissing(t *testing.T) {
	t.Parallel()
	live := func(q uint32) bool { return q != 13 }
	crossed := func(q uint32) bool { return q == 11 || q == 14 }
	tests := []struct {
		name     string
		nearest  []uint64
		own, set uint32
		missing  []uint32
	}{
		{name: "all crossed", nearest: []uint64{10, 11, 14}, own: 10, set: 10},
		{name: "one missing", nearest: []uint64{10, 11, 12, 14}, own: 10, set: 10, missing: []uint32{12}},
		{name: "retired ones are not missing", nearest: []uint64{13, 12, 15}, own: 10, set: 10, missing: []uint32{12, 15}},
		{
			name: "moved: neither its posting now nor the one that settled", nearest: []uint64{20, 10, 12, 12}, own: 20, set: 10,
			missing: []uint32{12},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.missing, healMissing(test.nearest, test.own, test.set, live, crossed, nil))
		})
	}
}

// The count of the brake (simTimeEnterable and simTimeBrakeOf of the
// simulation): B is ceil(live postings / D); a caller is let in while the
// recent vectors and those let in are fewer than B, as many as there is room
// for; an arrival moves one let in to the recent ones; a heal and a vector
// given back make room, and wake whoever waits; B follows the postings.
func TestHealBrakeCount(t *testing.T) {
	t.Parallel()
	require.Equal(t, 1259, healBrakeCap(40284, 32), "B at 10M")
	require.Equal(t, 129, healBrakeCap(4107, 32), "B at 1M")
	require.Equal(t, 1, healBrakeCap(2, 32), "one at least")
	require.Equal(t, 1, healBrakeCap(0, 32))

	b := newHealBrake(4, 10, 1) // B = 3, one recent vector
	taken, changed, stopped := b.take(5)
	require.Equal(t, 2, taken, "room for two")
	require.Nil(t, changed)
	require.False(t, stopped)
	taken, changed, _ = b.take(1)
	require.Zero(t, taken, "full")
	require.NotNil(t, changed)

	// One of the two arrives: the backlog is the same.
	b.arrived(true, 2)
	taken, _, _ = b.take(1)
	require.Zero(t, taken)
	// The other is given back: room, and whoever waits is woken.
	b.release(1)
	select {
	case <-changed:
	default:
		require.Fail(t, "a vector given back wakes whoever waits")
	}
	taken, _, _ = b.take(3)
	require.Equal(t, 1, taken)
	b.arrived(true, 3)
	require.Zero(t, b.snapshot().over, "three recent vectors, B is 3")

	// A heal makes room; one more recent vector than before does not wake.
	_, changed, _ = b.take(1)
	require.NotNil(t, changed)
	b.healed(2)
	select {
	case <-changed:
	default:
		require.Fail(t, "a heal wakes whoever waits")
	}
	taken, _, _ = b.take(1)
	require.Equal(t, 1, taken)
	_, changed, _ = b.take(1)
	require.NotNil(t, changed, "full again: two recent vectors and one let in")
	b.healed(3)
	select {
	case <-changed:
		require.Fail(t, "more recent vectors make no room")
	default:
	}

	// B follows the postings: two more make it 4 (ceil(12 / 4) = 3, 13 / 4 is
	// 4), and wake.
	b.postings(13)
	select {
	case <-changed:
	default:
		require.Fail(t, "a larger B wakes whoever waits")
	}
	s := b.snapshot()
	require.Equal(t, 4, s.cap)
	require.Equal(t, 3, s.recent)
	require.Equal(t, 1, s.admitted)
	require.Equal(t, 3, s.mostSeen)

	// An arrival past B is counted; and once stopped nobody is let in.
	b.postings(4) // B = 1
	b.arrived(true, 4)
	require.EqualValues(t, 1, b.snapshot().over)
	require.Equal(t, 4, b.snapshot().mostSeen)
	_, changed, _ = b.take(1)
	require.NotNil(t, changed)
	b.stop()
	select {
	case <-changed:
	default:
		require.Fail(t, "closing wakes whoever waits")
	}
	_, _, stopped = b.take(1)
	require.True(t, stopped)
}

// A merge makes recent again the members that came old (growHeal.merged)
// with no wait: the cleanup that merges runs with the locks the workers, and
// the callers that help, need to heal the backlog (the user's order of 3
// December). They count in the backlog at once, past B if they are more, and
// nobody is let in until it is under B again. A vector let in before the
// merge, with room, that arrives after it is no arrival past B: what is past
// B is what the merge brought.
func TestHealBrakeArrivalLetInBeforeAMerge(t *testing.T) {
	t.Parallel()
	b := newHealBrake(4, 10, 1) // B = 3, one recent vector
	taken, _, _ := b.take(1)
	require.Equal(t, 1, taken)

	// A merge makes five members recent again: six recent vectors, and one
	// let in.
	b.requeued(6)
	taken, changed, _ := b.take(1)
	require.Zero(t, taken, "nobody is let in past B")
	require.NotNil(t, changed)

	// The one let in before arrives.
	b.arrived(true, 7)
	s := b.snapshot()
	assert.Zero(t, s.over, "the vector let in before the merge came with room")
	assert.Equal(t, 7, s.mostSeen)
	assert.Zero(t, s.admitted)

	// The backlog falls: nobody is let in until it is under B.
	for recent := 6; recent >= 3; recent-- {
		b.healed(recent)
		taken, _, _ = b.take(1)
		require.Zero(t, taken, "%d recent vectors, B is 3", recent)
	}
	b.healed(2)
	taken, _, _ = b.take(2)
	require.Equal(t, 1, taken, "under B: room for one")
	b.arrived(true, 3)
	assert.Zero(t, b.snapshot().over)

	// What a merge brought past B is not room for later arrivals: B shrinks
	// under one let in, which arrives past it, and is counted.
	taken, _, _ = b.take(1)
	require.Zero(t, taken)
	b.healed(2)
	taken, _, _ = b.take(1)
	require.Equal(t, 1, taken)
	b.postings(4) // B = 1
	b.arrived(true, 3)
	assert.EqualValues(t, 1, b.snapshot().over, "an arrival past B with no merge")
}
