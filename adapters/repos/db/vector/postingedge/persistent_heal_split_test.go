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
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// healSeedFirst takes the given open posting first, when it is set, and the
// others as healSeedMostRecent does: for the tests that follow one seed.
type healSeedFirst struct {
	first *atomic.Int64
}

func (healSeedFirst) name() string { return "a given posting first" }

func (s healSeedFirst) before(p uint32, a *healPosting, q uint32, b *healPosting) bool {
	if first := s.first.Load(); first >= 0 {
		switch uint32(first) {
		case p:
			return true
		case q:
			return false
		}
	}
	return healSeedMostRecent{}.before(p, a, q, b)
}

// arriveInPosting adds vectors next to the old members of posting q, one at a time
// and from doc id next on, until one goes to q, and returns its doc id.
func arriveInPosting(t *testing.T, f *persistentFixture, q uint32, next uint64) uint64 {
	t.Helper()
	g := f.index.g
	var old []uint64
	for docID := range g.live {
		if g.holds(uint64(docID)) && g.st.side.postingOf[docID] == q && g.heal.state[docID]&healRecentBit == 0 {
			old = append(old, uint64(docID))
		}
	}
	require.NotEmpty(t, old, "old members of posting %d", q)
	for try := range uint64(8) {
		require.Less(t, int(g.size[q])+1, g.meta.Threshold, "room in posting %d", q)
		docID := next + try
		more := near(f.vectors[old[int(try)%len(old)]], 1, docID)
		require.NoError(t, f.index.AddBatch(persistentCtx(), sequentialIDs(1, docID), more))
		if g.st.side.postingOf[docID] == q {
			return docID
		}
	}
	require.Fail(t, "no vector next to a member of the posting went to it", "posting %d", q)
	return 0
}

// B3 of the code check of the diagnosis: the halves of a split start with what
// their parent crossed, as far as it holds for them. What a posting crossed is
// true of every vector that was in it when it crossed, and a vector that
// arrives changes the posting (growHeal.changed): what it crossed before is
// not true of that one. So a half takes, of what its parent crossed with and
// of whether it crossed with itself, what the parent crossed since the last
// of the half's recent vectors came; a half whose recent vectors all came
// before the parent crossed takes all of it, and goes to postings not yet
// crossed: it does not cross again, with nothing to put in any list, what is
// in its members' deposits and in the old lists already, which would settle
// it under the threshold 0 before it ever crossed a posting new to it.
//
// The posting is the seed of blocks of two postings; it crosses one block,
// and then, by journey, is split (as an arrival that fills it splits it, in
// the same step), or a vector arrives in it first, or a vector arrives and it
// crosses one more block before the split. The index is whole after each, and
// heals to the end.
func TestPersistentHealHalvesKeepWhatTheirParentCrossed(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const base, arrivals = 900, 120
	const total = base + arrivals
	// noArrival is the doc id of the vector that arrived, when none did.
	const noArrival = ^uint64(0)
	tests := []struct {
		name string
		// arrive tells that a vector arrives in the posting after its first
		// block, and again that the posting crosses a block more after it.
		arrive, again bool
	}{
		{name: "split after it crossed"},
		{name: "a vector arrived after it crossed, then the split", arrive: true},
		{name: "a vector arrived after it crossed, it crossed again, then the split", arrive: true, again: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var first atomic.Int64
			first.Store(-1)
			f := newVotesFixture(t, total, base, healConfig{blockPostings: 2, seed: healSeedFirst{first: &first}})
			f.add(t, 0, total)
			p, g := f.index, f.index.g
			h := g.heal
			// The seed: the open posting with the most recent vectors that has
			// room for those the journeys add.
			seed := int64(-1)
			var best *healPosting
			for q, hp := range h.postings {
				if int(g.size[q])+8 >= g.meta.Threshold {
					continue
				}
				if best == nil || (healSeedMostRecent{}).before(q, hp, uint32(seed), best) {
					seed, best = int64(q), hp
				}
			}
			require.NotNil(t, best, "an open posting with room")
			require.GreaterOrEqual(t, best.recent, 2, "recent vectors in the seed")
			first.Store(seed)
			s := uint32(seed)
			step := func(at string) []uint32 {
				t.Helper()
				worked, err := p.healStep(ctx)
				require.NoError(t, err, at)
				require.True(t, worked, at)
				hp := h.postings[s]
				require.NotNil(t, hp, "%s: the seed did not settle", at)
				require.NotEmpty(t, hp.crossed, at)
				require.True(t, hp.self, "%s: the seed crossed with itself", at)
				return slices.Clone(hp.crossed)
			}
			before := step("its first block")
			came := noArrival
			var after []uint32
			if test.arrive {
				came = arriveInPosting(t, f, s, total)
				require.Empty(t, h.postings[s].crossed, "the seed changed: what it crossed before is not true of what came")
				if test.again {
					after = step("its block after the arrival")
				}
			}
			var halves uint32
			func() {
				p.writeMu.Lock()
				defer p.writeMu.Unlock()
				p.mu.Lock()
				defer p.mu.Unlock()
				halves = splitNow(t, f, s)
			}()
			f.healChecked(t, "split")

			// What each half holds of what the seed crossed.
			inherited := 0
			for c := range uint32(2) {
				half := halves + c
				var recent []uint64
				for docID, b := range h.state {
					if b&healRecentBit != 0 && g.st.side.postingOf[docID] == half {
						recent = append(recent, uint64(docID))
					}
				}
				hp := h.postings[half]
				if len(recent) == 0 {
					require.Nil(t, hp, "half %d holds no recent vector, and is open", half)
					continue
				}
				require.NotNil(t, hp, "half %d holds %d recent vectors", half, len(recent))
				want, self := after, test.again
				if !slices.Contains(recent, came) {
					// Every recent vector of it was in the seed when it crossed.
					want, self = append(slices.Clone(before), after...), true
					slices.Sort(want)
					want = slices.Compact(want)
				}
				if len(want) == 0 {
					want = nil
				}
				crossed := hp.crossed
				if len(crossed) == 0 {
					crossed = nil
				}
				assert.Equal(t, want, crossed, "half %d: the postings it has crossed with (%d recent vectors, the vector "+
					"that arrived among them: %t)", half, len(recent), slices.Contains(recent, came))
				assert.Equal(t, self, hp.self, "half %d: whether it has crossed with itself", half)
				for _, q := range want {
					assert.True(t, h.crossedWith(hp, q), "half %d has crossed with posting %d", half, q)
					assert.True(t, h.votedSkip(half, hp, false)(q), "the votes of half %d do not take posting %d again", half, q)
				}
				if len(want) > 0 {
					inherited++
				}
			}
			require.Positive(t, inherited, "a half that holds what the seed crossed")

			f.healed(t, "healed")
			f.exactLists(t, "healed", f.healView(t), base)
		})
	}
}
