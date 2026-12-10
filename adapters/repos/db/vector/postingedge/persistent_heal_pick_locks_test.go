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

	"github.com/stretchr/testify/require"
)

// votedSeed has the next seed plan a block that waits, which counts its
// votes, and lets every posting go: the seed is the next one picked, with
// votes the pick works out what they would choose from.
func (f *parkFixture) votedSeed(t *testing.T) uint32 {
	t.Helper()
	seed, _ := f.parkSeed(t)
	f.releaseAll()
	require.Equal(t, seed, f.best(t), "with every posting free it is the seed again")
	return seed
}

// The pick of the votes works out what the votes of a seed would choose with
// neither pickMu nor the lock of the healing held: it takes them to look at
// the open postings and to claim the seed, not in between (the user's order
// of 10 December: the applies waited for the pick there).
func TestPersistentHealPickWorksOutTheVotesWithNothingHeld(t *testing.T) {
	t.Parallel()
	f := newParkFixture(t, 8, nil)
	seed := f.votedSeed(t)
	h := f.index.g.heal
	var looked []uint32
	var held []string
	h.cfg.pickingSeed = func(p uint32) {
		looked = append(looked, p)
		if h.pickMu.TryLock() {
			h.pickMu.Unlock()
		} else {
			held = append(held, "pickMu")
		}
		if h.mu.TryLock() {
			h.mu.Unlock()
		} else {
			held = append(held, "the lock of the healing")
		}
	}
	b := f.pickVotes(t)
	require.NotNil(t, b)
	require.Equal(t, seed, b.posts[0])
	require.Equal(t, []uint32{seed}, looked, "the votes of the seed are worked out once")
	require.Empty(t, held, "held while the votes of the seed were worked out")
	h.done(b)
}

// bestOrder is the seeds bestSeed finds one after the other, each left out
// of the search for the next, at most n.
func (f *parkFixture) bestOrder(n int) []uint32 {
	var order []uint32
	f.picking(func(h *growHeal) {
		for len(order) < n {
			p, hp := h.bestSeed(order)
			if hp == nil {
				break
			}
			order = append(order, p)
		}
	})
	return order
}

// The seeds a pick of the votes looks at are those bestSeed finds one after
// the other, in its order, with the postings taken and the seeds parked left
// out, and each with what it had when it was looked at.
func TestPersistentHealLookSeedsInTheOrderOfBestSeed(t *testing.T) {
	t.Parallel()
	f := newParkFixture(t, 8, nil)
	f.votedSeed(t)
	h := f.index.g.heal
	first := f.bestOrder(4)
	require.Len(t, first, 4)
	// The second is taken, and the third waits for it.
	f.take(first[1])
	f.picking(func(h *growHeal) { h.park(h.postings[first[2]], first[1], &growHealStats{}) })

	order := f.bestOrder(healPickTries)
	require.Len(t, order, healPickTries)
	require.NotContains(t, order, first[1], "taken")
	require.NotContains(t, order, first[2], "parked")

	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	looks := h.lookSeeds(nil)
	defer h.putSeedLooks(looks)
	looked := make([]uint32, 0, len(looks.seeds))
	f.picking(func(h *growHeal) {
		for _, l := range looks.seeds {
			looked = append(looked, l.p)
			hp := h.postings[l.p]
			require.Same(t, hp, l.hp)
			require.Equal(t, hp.change, l.change)
			require.Equal(t, len(hp.crossed), len(l.crossed))
			if len(hp.crossed) > 0 {
				require.Equal(t, hp.crossed, l.crossed)
			}
			require.True(t, sameVotes(hp.voted, l.voted))
		}
	})
	require.Equal(t, order, looked)
}

// A pick of the votes claims the seed it looked at only if the seed can
// still be one when it claims it: what changed while the votes were worked
// out, with nothing held, is looked at again under the locks.
func TestPersistentHealPickClaimsASeedOnlyIfItCanStillBeOne(t *testing.T) {
	t.Parallel()
	// votedFirst is the first posting the votes of the seed choose, but the
	// one its last block waited for: taking that one parks the seed again.
	votedFirst := func(t *testing.T, f *parkFixture, seed uint32) (q uint32) {
		found := false
		f.picking(func(h *growHeal) {
			hp := h.postings[seed]
			skip := h.votedSkip(seed, hp, false)
			for _, v := range hp.voted {
				if !skip(v.p) && (!hp.waits || v.p != hp.waitsFor) {
					q, found = v.p, true
					return
				}
			}
		})
		require.True(t, found, "the votes of the seed choose a posting it does not wait for")
		return q
	}
	tests := []struct {
		name string
		// change changes the healing while the pick works out the votes of
		// the seed.
		change func(t *testing.T, f *parkFixture, h *growHeal, seed uint32)
		// picked tells whether the pick takes the seed all the same.
		picked bool
		check  func(t *testing.T, f *parkFixture, b *healBlock)
	}{
		{
			name:   "nothing changes",
			picked: true,
		},
		{
			name:   "the seed is taken",
			change: func(_ *testing.T, f *parkFixture, _ *growHeal, seed uint32) { f.take(seed) },
		},
		{
			name: "a posting its votes choose is taken",
			change: func(t *testing.T, f *parkFixture, _ *growHeal, seed uint32) {
				f.take(votedFirst(t, f, seed))
			},
		},
		{
			name: "the seed waits for a posting that is taken",
			change: func(t *testing.T, f *parkFixture, _ *growHeal, seed uint32) {
				q := votedFirst(t, f, seed)
				f.take(q)
				f.picking(func(h *growHeal) { h.park(h.postings[seed], q, &growHealStats{}) })
			},
		},
		{
			name: "the seed is not open any more",
			change: func(_ *testing.T, _ *parkFixture, h *growHeal, seed uint32) {
				h.mu.Lock()
				delete(h.postings, seed)
				h.mu.Unlock()
			},
		},
		{
			name: "the seed is open again, anew",
			change: func(_ *testing.T, _ *parkFixture, h *growHeal, seed uint32) {
				h.mu.Lock()
				hp := *h.postings[seed]
				h.postings[seed] = &hp
				h.mu.Unlock()
			},
		},
		{
			name: "the seed changed",
			change: func(_ *testing.T, _ *parkFixture, h *growHeal, seed uint32) {
				h.mu.Lock()
				h.changed(h.postings[seed])
				h.mu.Unlock()
			},
			picked: true,
			check: func(t *testing.T, f *parkFixture, b *healBlock) {
				f.picking(func(h *growHeal) {
					require.Equal(t, h.postings[b.posts[0]].change, b.voteChange, "the change it has now")
				})
				require.False(t, b.votesKept, "its votes were counted before it changed")
			},
		},
		{
			// What its votes choose is worked out again: the one taken is
			// crossed with, and left out.
			name: "the seed crossed with a posting its votes choose, which is taken",
			change: func(t *testing.T, f *parkFixture, h *growHeal, seed uint32) {
				q := votedFirst(t, f, seed)
				f.take(q)
				h.mu.Lock()
				h.postings[seed].cross(q)
				h.mu.Unlock()
			},
			picked: true,
		},
		{
			name: "the seed counted new votes, the same",
			change: func(_ *testing.T, f *parkFixture, _ *growHeal, seed uint32) {
				f.picking(func(h *growHeal) {
					hp := h.postings[seed]
					hp.voted = append([]healVote(nil), hp.voted...)
				})
			},
			picked: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newParkFixture(t, 8, nil)
			seed := f.votedSeed(t)
			h := f.index.g.heal
			fired := 0
			h.cfg.pickingSeed = func(p uint32) {
				if p != seed {
					return
				}
				fired++
				if tt.change != nil && fired == 1 {
					tt.change(t, f, h, seed)
				}
			}
			b := f.pickVotes(t)
			require.Equal(t, 1, fired, "the votes of the seed are worked out once")
			if tt.picked {
				require.NotNil(t, b)
				require.Equal(t, seed, b.posts[0])
			} else if b != nil {
				require.NotEqual(t, seed, b.posts[0])
			}
			if b != nil {
				if tt.check != nil {
					tt.check(t, f, b)
				}
				h.done(b)
			}
		})
	}
}
