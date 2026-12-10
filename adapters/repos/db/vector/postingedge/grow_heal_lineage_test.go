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

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// newMemoryHeal returns the healing of no index: what it keeps in memory of
// the postings, the recent vectors and the completions, for the tests of what
// it notes of the splits, the merges and the postings retired, which read and
// write no index. docs is how many doc ids have a byte.
func newMemoryHeal(docs int) *growHeal {
	return &growHeal{
		state:   make([]uint8, docs),
		recents: make(map[uint32]*healRecent), postings: make(map[uint32]*healPosting),
		notices: make(map[uint32][]uint32), noticedIn: make(map[uint32]int), holedIn: make(map[uint32]int),
		busy:       make(map[uint32]struct{}),
		completing: make(map[*healCompletion]struct{}),
	}
}

// The lineage of the splits (growHeal.parents) is what has a completion see
// the halves of a posting its posting crossed with as crossed (crossedIn, in
// detectSome). It may be forgotten only when nobody can ask for it: no posting
// is open, and no completion waits or is in flight. B1 of the code check of
// the diagnosis: it was forgotten with a completion in flight, whose block,
// once stale, is found again from the start (requeueCompletion with found =
// false), and whose second detection then took the halves for missing and
// crossed them again.
//
// Posting 1 settled having crossed with posting 2; its vector 5 is to be
// completed. Posting 2 has the members 20, 21 and 22, posting 3 the members
// 30 and 31, and posting 4 is never split. The detection is that of
// detectSome, over the nearest postings given, after what each journey does.
func TestHealLineageWhileACompletionNeedsIt(t *testing.T) {
	t.Parallel()
	const settled, crossedWith, other, never = 1, 2, 3, 4
	tests := []struct {
		name string
		// do runs what happens to the healing, with c the completion, and
		// notes the postings retired.
		do      func(h *growHeal, c *healCompletion, retired map[uint32]bool)
		nearest []uint64
		missing []uint32
		// forgotten are postings whose parent the healing must not keep any
		// more: nobody can ask for it.
		forgotten []uint32
	}{
		{
			name: "in flight; the posting it crossed splits, then another, with none open",
			do: func(h *growHeal, c *healCompletion, retired map[uint32]bool) {
				inFlight(h, c)
				splitTo(h, retired, crossedWith, 10, []uint64{20, 22}, []uint64{21})
				splitTo(h, retired, other, 12, []uint64{30}, []uint64{31})
				h.requeueCompletion(c, false)
			},
			nearest: []uint64{settled, 10, 11, 12, 13, never},
			missing: []uint32{12, 13, never},
		},
		{
			name: "in flight; a half of the posting it crossed splits again, with none open",
			do: func(h *growHeal, c *healCompletion, retired map[uint32]bool) {
				inFlight(h, c)
				splitTo(h, retired, crossedWith, 10, []uint64{20, 22}, []uint64{21})
				splitTo(h, retired, 10, 12, []uint64{20}, []uint64{22})
				h.requeueCompletion(c, false)
			},
			nearest: []uint64{settled, 11, 12, 13, never},
			missing: []uint32{never},
		},
		{
			name: "in flight; the posting it crossed splits, then another is retired, with none open",
			do: func(h *growHeal, c *healCompletion, retired map[uint32]bool) {
				inFlight(h, c)
				splitTo(h, retired, crossedWith, 10, []uint64{20, 22}, []uint64{21})
				retired[other] = true
				h.retired(other)
				h.requeueCompletion(c, false)
			},
			nearest: []uint64{settled, 10, 11, never},
			missing: []uint32{never},
		},
		{
			name: "waiting; the posting it crossed splits, then another",
			do: func(h *growHeal, c *healCompletion, retired map[uint32]bool) {
				h.completions = append(h.completions, c)
				splitTo(h, retired, crossedWith, 10, []uint64{20, 22}, []uint64{21})
				splitTo(h, retired, other, 12, []uint64{30}, []uint64{31})
			},
			nearest: []uint64{settled, 10, 11, 12, 13, never},
			missing: []uint32{12, 13, never},
		},
		{
			name: "in flight, then waiting again with what it found; then the splits",
			do: func(h *growHeal, c *healCompletion, retired map[uint32]bool) {
				inFlight(h, c)
				h.requeueCompletion(c, true)
				splitTo(h, retired, crossedWith, 10, []uint64{20, 22}, []uint64{21})
				splitTo(h, retired, other, 12, []uint64{30}, []uint64{31})
			},
			nearest: []uint64{settled, 10, 11, 12, 13, never},
			missing: []uint32{12, 13, never},
		},
		{
			name: "in flight, with a posting open; the splits",
			do: func(h *growHeal, c *healCompletion, retired map[uint32]bool) {
				inFlight(h, c)
				h.open(9).recent = 1
				splitTo(h, retired, crossedWith, 10, []uint64{20, 22}, []uint64{21})
				splitTo(h, retired, other, 12, []uint64{30}, []uint64{31})
				h.requeueCompletion(c, false)
			},
			nearest: []uint64{settled, 10, 11, 12, 13, never},
			missing: []uint32{12, 13, never},
		},
		{
			name: "done, with none open: the lineage of the halves goes with the next split",
			do: func(h *growHeal, c *healCompletion, retired map[uint32]bool) {
				inFlight(h, c)
				splitTo(h, retired, crossedWith, 10, []uint64{20, 22}, []uint64{21})
				h.completed(c)
				splitTo(h, retired, other, 12, []uint64{30}, []uint64{31})
			},
			forgotten: []uint32{10, 11},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			h := newMemoryHeal(64)
			h.live = 4
			c := &healCompletion{p: settled, crossed: []uint32{crossedWith}, docs: []uint32{5}}
			retired := map[uint32]bool{settled: false}
			test.do(h, c, retired)
			for _, q := range test.forgotten {
				_, kept := h.parentOf(q)
				assert.False(t, kept, "the parent of posting %d is kept, and nobody can ask for it", q)
			}
			if test.nearest == nil {
				return
			}
			live := func(q uint32) bool { return !retired[q] }
			// What detectSome finds missing for the vector, of posting 1.
			missing := healMissing(test.nearest, settled, c.p, live, func(q uint32) bool { return h.crossedIn(c.crossed, q) }, nil)
			assert.Equal(t, test.missing, missing, "the postings missing for the vector at its detection")
		})
	}
}

// inFlight has a worker take the completion: it no longer waits, and is in
// flight (pickCompletion).
func inFlight(h *growHeal, c *healCompletion) {
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	h.completions = slices.DeleteFunc(h.completions, func(x *healCompletion) bool { return x == c })
	h.completing[c] = struct{}{}
}

// splitTo has the healing note the split of posting p into the postings from
// first on, of the given members.
func splitTo(h *growHeal, retired map[uint32]bool, p, first uint32, a, b []uint64) {
	retired[p] = true
	h.split(p, first, &[2][]uint64{a, b})
}

// Whoever forgets a posting that is retired reads whether a completion waits
// or is in flight, as the workers change those with pickMu and nothing of the
// index held (requeueCompletion and completed, at the end of runClocked): it
// reads them under pickMu too. Next to a worker that requeues a completion,
// the postings a split or the cleanup retires are forgotten, with nothing
// open: a data race of the healing's own, which only the race detector sees.
// The completions are in flight, taken by workers (pickCompletion, with the
// index held for reading, before the writer took it): one worker lets go of
// them, half done and half to be found again, with nothing of the index held,
// while the writer, who holds the index alone, forgets postings.
func TestHealForgetsPostingsNextToTheWorkers(t *testing.T) {
	t.Parallel()
	h := newMemoryHeal(8)
	const completions, rounds = 50, 200
	for i := range completions {
		inFlight(h, &healCompletion{p: uint32(i), crossed: []uint32{2}, docs: []uint32{5}})
	}
	var flying []*healCompletion
	for c := range h.completing {
		flying = append(flying, c)
	}
	done := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(done)
		for i, c := range flying {
			if i%2 == 0 {
				h.requeueCompletion(c, false)
			} else {
				h.completed(c)
			}
		}
	}, testLogger())
	for p := range uint32(rounds) {
		h.dropPosting(100 + p)
	}
	<-done
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	require.Len(t, h.completions, completions/2)
	require.Empty(t, h.completing)
}

// The lineage remembers the parent of every posting born of a split (posting
// 0 among the parents) and nothing of a posting it was not told of, below or
// above the last one noted; crossedIn follows it to the postings crossed.
// Forgotten, it remembers none, and what it notes after has no trace of what
// it forgot.
func TestGrowHealLineageByPosting(t *testing.T) {
	h := newMemoryHeal(8)
	_, born := h.parentOf(3)
	assert.False(t, born, "nothing noted yet")
	h.setParent(5, 0)
	h.setParent(2, 7)
	h.setParent(40, 5)
	tests := []struct {
		q, parent uint32
		born      bool
	}{
		{q: 5, parent: 0, born: true},
		{q: 2, parent: 7, born: true},
		{q: 40, parent: 5, born: true},
		{q: 0},
		{q: 3},
		{q: 39},
		{q: 41},
		{q: 1 << 20},
	}
	for _, tt := range tests {
		parent, born := h.parentOf(tt.q)
		assert.Equal(t, tt.born, born, "posting %d", tt.q)
		if tt.born {
			assert.Equal(t, tt.parent, parent, "posting %d", tt.q)
		}
	}
	assert.True(t, h.crossedIn([]uint32{0}, 40), "40 was split from 5, split from 0")
	assert.True(t, h.crossedIn([]uint32{5, 9}, 40))
	assert.False(t, h.crossedIn([]uint32{7}, 40), "7 is the parent of 2, not of 40")
	assert.False(t, h.crossedIn([]uint32{1}, 3), "3 was never split")

	h.forgetLineage()
	for _, q := range []uint32{5, 2, 40} {
		_, born := h.parentOf(q)
		assert.False(t, born, "posting %d after the lineage was forgotten", q)
	}
	h.setParent(10, 3)
	parent, born := h.parentOf(10)
	require.True(t, born)
	assert.Equal(t, uint32(3), parent)
	for _, q := range []uint32{5, 2, 40, 9, 11} {
		_, born := h.parentOf(q)
		assert.False(t, born, "posting %d", q)
	}
	assert.False(t, h.crossedIn([]uint32{0}, 40))
}
