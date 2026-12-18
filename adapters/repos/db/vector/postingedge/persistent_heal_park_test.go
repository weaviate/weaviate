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
	"maps"
	"math"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// parkFixture is an index that heals by the votes, with blocks of the given
// size, no completion and 32 open postings, nothing in the background, and
// its wakes of the workers counted. midCount, when set, runs once in the
// next block of the votes, between the start of the count and its end.
type parkFixture struct {
	*persistentFixture
	wakes    atomic.Int64
	midCount func(b *healBlock)
}

// newParkFixture opens a parkFixture; hook, if set, runs right before a
// block is applied.
func newParkFixture(t *testing.T, block int, hook func(f *parkFixture)) *parkFixture {
	t.Helper()
	return newParkFixtureOf(t, 4000, 4300, block, hook)
}

// newSmallParkFixture is newParkFixture over a quarter of the base, which
// opens fewer postings: for the tests that need no more than one seed and a
// posting for it to wait for.
func newSmallParkFixture(t *testing.T, block int, hook func(f *parkFixture)) *parkFixture {
	t.Helper()
	return newParkFixtureOf(t, 1000, 1300, block, hook)
}

func newParkFixtureOf(t *testing.T, base, total, block int, hook func(f *parkFixture)) *parkFixture {
	t.Helper()
	pf := &parkFixture{}
	heal := healConfig{blockPostings: block, completeNearest: -1}
	if hook != nil {
		heal.beforeApply = func(context.Context) { hook(pf) }
	}
	heal.afterPrefetch = func(_ context.Context, b *healBlock) {
		if do := pf.midCount; do != nil && b.voting && b.voteStarted {
			pf.midCount = nil
			do(b)
		}
	}
	pf.persistentFixture = newVotesFixture(t, total, base, heal)
	pf.add(t, 0, total)
	pf.index.mu.Lock()
	pf.index.g.heal.wake = func() { pf.wakes.Add(1) }
	pf.index.mu.Unlock()
	return pf
}

// picking runs do with what a pick holds: the index held as a search holds
// it, pickMu and the lock of the healing for reading.
func (f *parkFixture) picking(do func(h *growHeal)) {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	h := f.index.g.heal
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	h.mu.RLock()
	defer h.mu.RUnlock()
	do(h)
}

// best is the seed the next pick takes.
func (f *parkFixture) best(t *testing.T) uint32 {
	t.Helper()
	var seed uint32
	f.picking(func(h *growHeal) {
		var hp *healPosting
		seed, hp = h.bestSeed(nil)
		require.NotNil(t, hp)
	})
	return seed
}

// pickVotes is the pick of a worker's next block of the votes, nil if none.
func (f *parkFixture) pickVotes(t *testing.T) *healBlock {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	b, err := f.index.g.heal.pickVotes(persistentCtx(), nil)
	require.NoError(t, err)
	return b
}

// take puts the postings in a block in flight.
func (f *parkFixture) take(posts ...uint32) {
	f.picking(func(h *growHeal) {
		for _, p := range posts {
			h.busy[p] = struct{}{}
		}
	})
}

// takeAllBut puts every live posting but the given one in a block in flight.
func (f *parkFixture) takeAllBut(t *testing.T, free uint32) {
	t.Helper()
	for _, p := range f.livePostings(t) {
		if p != free {
			f.take(p)
		}
	}
}

// release ends a block in flight with the given postings, as a worker does.
func (f *parkFixture) release(posts ...uint32) {
	f.index.mu.RLock()
	h := f.index.g.heal
	b := h.newBlock(healByCentroid)
	b.posts = append(b.posts, posts...)
	f.index.mu.RUnlock()
	h.done(b)
}

// releaseAll ends every block in flight.
func (f *parkFixture) releaseAll() {
	var busy []uint32
	f.picking(func(h *growHeal) { busy = slices.Collect(maps.Keys(h.busy)) })
	f.release(busy...)
}

// step crosses one block, as a worker does.
func (f *parkFixture) step(t *testing.T) {
	t.Helper()
	worked, err := f.index.healStep(persistentCtx())
	require.NoError(t, err)
	require.True(t, worked)
}

func (f *parkFixture) stats(t *testing.T) growHealStats {
	t.Helper()
	stats, on := f.index.healStats()
	require.True(t, on)
	return stats
}

// posting returns what the healing keeps of an open posting, and its mark.
func (f *parkFixture) posting(t *testing.T, p uint32) (hp *healPosting, waits bool, waitsFor uint32) {
	t.Helper()
	f.picking(func(h *growHeal) {
		hp = h.postings[p]
		require.NotNil(t, hp, "posting %d is open", p)
		waits, waitsFor = hp.waits, hp.waitsFor
	})
	return hp, waits, waitsFor
}

// parkSeed has the next seed plan its block with every other posting in a
// block in flight: it waits for the first posting its votes chose. It
// returns the seed and that posting, still taken.
func (f *parkFixture) parkSeed(t *testing.T) (seed, waitsFor uint32) {
	t.Helper()
	seed = f.best(t)
	f.takeAllBut(t, seed)
	f.step(t)
	stats := f.stats(t)
	require.EqualValues(t, 1, stats.VoteWaits)
	require.EqualValues(t, 1, stats.VoteParks)
	require.EqualValues(t, 1, stats.VoteRecounts)
	_, waits, q := f.posting(t, seed)
	require.True(t, waits, "the seed waits")
	return seed, q
}

// A seed whose block waited for a posting is not picked while that posting is
// taken, also when the posting is one of its nearest by the centroid graph,
// which the pick does not foresee from its votes; another seed is. Once the
// posting is free the seed is picked again.
func TestPersistentHealParkedSeedIsNotPickedWhileItsPostingIsTaken(t *testing.T) {
	t.Parallel()
	// Blocks of 32 postings: a seed votes for fewer, and the rest of its block
	// are its nearest by the centroid graph.
	f := newParkFixture(t, 32, nil)
	seed, _ := f.parkSeed(t)
	var fill uint32
	f.picking(func(h *growHeal) {
		hp := h.postings[seed]
		voted := make(map[uint32]bool)
		for _, v := range hp.voted {
			voted[v.p] = true
		}
		require.Less(t, len(voted), 31, "the seed votes for fewer postings than its block takes")
		for _, q := range hp.near {
			if q != seed && !voted[q] {
				fill = q
				break
			}
		}
	})
	require.NotEqual(t, seed, fill)
	f.releaseAll()
	require.Equal(t, seed, f.best(t), "with every posting free it is the seed again")

	// Its block waits for one of its nearest it has no vote for.
	f.take(fill)
	f.step(t)
	stats := f.stats(t)
	require.EqualValues(t, 2, stats.VoteWaits)
	require.EqualValues(t, 2, stats.VoteParks)
	_, waits, waitsFor := f.posting(t, seed)
	require.True(t, waits)
	require.Equal(t, fill, waitsFor)

	other := f.pickVotes(t)
	require.NotNil(t, other, "another seed is picked")
	require.NotEqual(t, seed, other.posts[0], "not the one that waits")
	f.index.g.heal.done(other)

	f.release(fill)
	again := f.pickVotes(t)
	require.NotNil(t, again)
	require.Equal(t, seed, again.posts[0], "the posting it waited for is free")
	_, waits, _ = f.posting(t, seed)
	require.False(t, waits, "picked, it waits no more")
	f.index.g.heal.done(again)
}

// With every other seed taken and the one left parked, the pick finds
// nothing: the worker goes idle. The workers are woken when the posting a
// seed waits for is let go, whatever held it, and only then.
func TestPersistentHealParkedSeedWakesTheWorkersOnItsRelease(t *testing.T) {
	t.Parallel()
	// reserve moves posting q from its block in flight to a completion that
	// waits for it.
	reserve := func(f *parkFixture, q uint32, c *healCompletion) {
		f.picking(func(h *growHeal) {
			delete(h.busy, q)
			h.reserved = map[uint32]int32{q: 1}
			if c != nil {
				h.completions = append(h.completions, c)
			}
		})
	}
	const gone = math.MaxUint32
	tests := []struct {
		name string
		// hold has the posting the seed waits for held as the case holds it,
		// and release lets it go.
		hold    func(f *parkFixture, q uint32)
		release func(t *testing.T, f *parkFixture, q uint32)
	}{
		{
			name:    "in a block in flight",
			hold:    func(*parkFixture, uint32) {},
			release: func(_ *testing.T, f *parkFixture, q uint32) { f.release(q) },
		},
		{
			name: "held for a completion that is found again",
			hold: func(f *parkFixture, q uint32) { reserve(f, q, nil) },
			release: func(_ *testing.T, f *parkFixture, q uint32) {
				f.index.g.heal.requeueCompletion(&healCompletion{posts: []uint32{q}, reserving: true}, false)
			},
		},
		{
			name: "in a block in flight and held for a completion",
			hold: func(f *parkFixture, q uint32) {
				f.picking(func(h *growHeal) { h.reserved = map[uint32]int32{q: 1} })
			},
			release: func(t *testing.T, f *parkFixture, q uint32) {
				f.release(q)
				require.Zero(t, f.wakes.Load(), "%d is still held for the completion", q)
				f.index.g.heal.requeueCompletion(&healCompletion{posts: []uint32{q}, reserving: true}, false)
			},
		},
		{
			name: "held for a completion whose vector left the index",
			hold: func(f *parkFixture, q uint32) {
				reserve(f, q, &healCompletion{
					docs: []uint32{gone}, vecs: make([][]float32, 1), ests: make([]codeEstimator, 1),
					posts: []uint32{q}, reserving: true,
				})
			},
			release: func(_ *testing.T, f *parkFixture, q uint32) {
				f.index.mu.Lock()
				defer f.index.mu.Unlock()
				f.index.g.heal.forgetCompleting(gone)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newParkFixture(t, 8, nil)
			seed, q := f.parkSeed(t)
			tt.hold(f, q)
			require.Nil(t, f.pickVotes(t), "nothing to pick")

			// Another posting let go: nobody waits for it.
			var other uint32
			for _, p := range f.livePostings(t) {
				if p != seed && p != q {
					other = p
					break
				}
			}
			f.release(other)
			require.Zero(t, f.wakes.Load(), "nobody waits for %d", other)

			tt.release(t, f, q)
			require.EqualValues(t, 1, f.wakes.Load(), "the seed waits for %d", q)
			f.picking(func(h *growHeal) {
				require.Empty(t, h.awaited)
				require.False(t, h.taken(q))
			})
			f.release(q)
			require.EqualValues(t, 1, f.wakes.Load(), "nobody waits for %d any more", q)
		})
	}

	// Two seeds wait for one posting. Once it is let go, another seed is
	// picked and its block takes it again: its next release wakes the
	// workers for the seed.
	t.Run("two seeds, the posting taken again by one of them", func(t *testing.T) {
		t.Parallel()
		f := newParkFixture(t, 8, nil)
		seed, q := f.parkSeed(t)
		other := uint32(math.MaxUint32)
		f.picking(func(h *growHeal) {
			for p, hp := range h.postings {
				if p != seed && p != q && hp.recent > 0 && hp.voted == nil {
					other = p
					break
				}
			}
			require.NotEqual(t, uint32(math.MaxUint32), other, "an open posting with no votes yet")
			delete(h.busy, other)
			h.park(h.postings[other], q, &growHealStats{})
		})
		require.Nil(t, f.pickVotes(t), "both wait for %d", q)

		f.release(q)
		require.EqualValues(t, 1, f.wakes.Load())
		// The seed's last votes foresee that its block waits: another is
		// picked, the other or q, and its block takes q.
		b := f.pickVotes(t)
		require.NotNil(t, b)
		require.NotEqual(t, seed, b.posts[0])
		f.take(q)
		require.Nil(t, f.pickVotes(t), "the seed waits for %d again", q)

		f.release(q)
		require.EqualValues(t, 2, f.wakes.Load(), "the seed waits for %d", q)
		f.index.g.heal.done(b)
		f.picking(func(h *growHeal) { require.False(t, h.parked(h.postings[seed])) })
	})
}

// A seed whose block waited plans its next one with the votes it counted,
// when nothing of it changed since: it reads no row for them, and its block
// has the postings a count afresh gives. A block made so leaves no votes for
// the next to keep.
func TestPersistentHealSeedThatWaitedKeepsItsVotes(t *testing.T) {
	t.Parallel()
	heal := func(t *testing.T, recount bool) (posts []uint32, before, after growHealStats) {
		t.Helper()
		var seed uint32
		f := newParkFixture(t, 8, func(f *parkFixture) {
			f.picking(func(h *growHeal) {
				posts = slices.Sorted(maps.Keys(h.busy))
				hp := h.postings[seed]
				require.Equal(t, hp.votedAt, hp.change)
				require.LessOrEqual(t, h.g.listSeq[seed], hp.votedSeq)
				require.False(t, h.votesHold(seed, hp), "the votes of a block made are not kept")
			})
		})
		seed, _ = f.parkSeed(t)
		if recount {
			f.picking(func(h *growHeal) { h.postings[seed].votesReusable = false })
		}
		f.releaseAll()
		require.Equal(t, seed, f.best(t))
		before = f.stats(t)
		f.step(t)
		after = f.stats(t)
		require.Contains(t, posts, seed)
		return posts, before, after
	}
	kept, before, after := heal(t, false)
	require.Equal(t, before.VoteRecounts, after.VoteRecounts, "not counted again")
	require.Equal(t, before.VoteRows, after.VoteRows, "no row read for the votes")
	require.Equal(t, before.KeptSeedHits, after.KeptSeedHits, "nor the members of the seed")
	require.EqualValues(t, 1, after.VoteKept)
	require.Equal(t, before.VoteWaits, after.VoteWaits)

	fresh, before, after := heal(t, true)
	require.Equal(t, before.VoteRecounts+1, after.VoteRecounts, "counted afresh")
	require.Positive(t, after.VoteRows.N-before.VoteRows.N, "with the rows of the old vectors of the first hop")
	require.Zero(t, after.VoteKept)
	require.Equal(t, fresh, kept, "the same block")
	require.Len(t, kept, 8)
}

// The votes a seed counted are counted again when the seed changed since
// the count started, or when a list of edges of it was written since.
func TestPersistentHealSeedCountsItsVotesAgain(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// midCount runs while the votes are counted, change after the block
		// made of them waited.
		midCount func(f *parkFixture, seed uint32)
		change   func(f *parkFixture, seed uint32)
	}{
		{
			name: "a vector came into the seed while its votes were counted",
			midCount: func(f *parkFixture, seed uint32) {
				p := f.index
				var vec []float32
				p.mu.RLock()
				for docID, posting := range p.g.st.side.postingOf[:len(f.vectors)] {
					if posting == seed {
						vec = slices.Clone(f.vectors[docID])
						break
					}
				}
				listSeq := p.g.listSeq[seed]
				p.mu.RUnlock()
				require.NotNil(t, vec)
				vec[0] += 0.01
				require.NoError(t, p.Add(persistentCtx(), uint64(len(f.vectors)), vec))
				p.mu.RLock()
				defer p.mu.RUnlock()
				require.Equal(t, seed, p.g.st.side.postingOf[len(f.vectors)], "it came into the seed")
				require.Equal(t, listSeq, p.g.listSeq[seed], "no list of the seed was written")
			},
		},
		{
			name: "the seed changed",
			change: func(f *parkFixture, seed uint32) {
				f.index.mu.Lock()
				defer f.index.mu.Unlock()
				h := f.index.g.heal
				h.mu.Lock()
				defer h.mu.Unlock()
				h.changed(h.postings[seed])
			},
		},
		{
			name: "a list of the seed was written",
			change: func(f *parkFixture, seed uint32) {
				f.index.mu.Lock()
				defer f.index.mu.Unlock()
				g := f.index.g
				g.listSeq[seed] = atomic.AddUint64(&g.seq, 1)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newParkFixture(t, 8, nil)
			counted := false
			if tt.midCount != nil {
				f.midCount = func(b *healBlock) {
					counted = true
					tt.midCount(f, b.posts[0])
				}
			}
			seed, _ := f.parkSeed(t)
			require.Equal(t, tt.midCount != nil, counted)
			if tt.change != nil {
				tt.change(f, seed)
			}
			f.releaseAll()
			require.Equal(t, seed, f.best(t))
			before := f.stats(t)
			f.step(t)
			after := f.stats(t)
			require.Equal(t, before.VoteRecounts+1, after.VoteRecounts, "counted again")
			require.Zero(t, after.VoteKept)
		})
	}
}

// The votes a seed counted are counted again when a recent vector of it
// crossed again in the block of another seed, which changes its list in
// memory whether or not a list of the posting is written.
func TestPersistentHealSeedCountsItsVotesAgainAfterItsVectorsCrossed(t *testing.T) {
	t.Parallel()
	f := newParkFixture(t, 8, nil)
	seed := f.best(t)
	f.step(t)
	require.EqualValues(t, 1, f.stats(t).Blocks)
	require.Equal(t, seed, f.best(t), "it crossed and is the seed again")

	// Without its last votes the pick does not foresee that its block waits.
	f.picking(func(h *growHeal) { h.postings[seed].voted = nil })
	f.takeAllBut(t, seed)
	f.step(t)
	hp, waits, q := f.posting(t, seed)
	require.True(t, waits)
	f.releaseAll()
	f.take(q)
	var crossed []uint32
	f.picking(func(h *growHeal) {
		require.True(t, h.votesHold(seed, hp))
		crossed = slices.Clone(hp.crossed)
	})

	// Other seeds cross until one crosses with it, while it waits.
	for steps := 0; ; steps++ {
		require.Less(t, steps, 40, "no block crossed with the seed")
		f.step(t)
		var again bool
		f.picking(func(h *growHeal) {
			require.Same(t, hp, h.postings[seed], "the seed is still open")
			again = !slices.Equal(crossed, hp.crossed)
		})
		if again {
			break
		}
	}
	f.picking(func(h *growHeal) {
		require.Equal(t, hp.votedAt, hp.change, "the seed did not change")
		require.False(t, hp.votesReusable, "its recent vectors crossed")
		require.False(t, h.votesHold(seed, hp))
	})
}

// The votes a seed counted are counted again when a vector was deleted since
// the count started: one of its recent vectors, whose votes they hold, or an
// old vector that a recent vector of it names, which a fresh count leaves out.
func TestPersistentHealSeedCountsItsVotesAgainAfterADelete(t *testing.T) {
	t.Parallel()
	// recentOf and firstHopOf pick the vector to delete, with the seed's lock
	// held as a pick holds it.
	recentOf := func(h *growHeal, seed uint32) (docs []uint64) {
		for docID := range h.recents {
			if h.g.st.side.postingOf[docID] == seed {
				docs = append(docs, uint64(docID))
			}
		}
		slices.Sort(docs)
		return docs
	}
	firstHopOf := func(h *growHeal, seed uint32) (docID uint64, ok bool) {
		for _, v := range recentOf(h, seed) {
			list, _ := h.voteList(uint32(v))
			for _, u := range list {
				if h.g.holds(uint64(u)) && h.state[u]&healRecentBit == 0 {
					return uint64(u), true
				}
			}
		}
		return 0, false
	}
	tests := []struct {
		name string
		// pick returns the vectors to delete; midCount deletes them while the
		// votes are counted, instead of after the block waited.
		pick     func(t *testing.T, h *growHeal, seed uint32) []uint64
		midCount bool
	}{
		{
			name: "a recent vector of the seed",
			pick: func(t *testing.T, h *growHeal, seed uint32) []uint64 {
				docs := recentOf(h, seed)
				require.GreaterOrEqual(t, len(docs), 2, "the seed keeps recent vectors after it")
				return docs[:1]
			},
		},
		{
			name: "an old vector of the seed",
			pick: func(t *testing.T, h *growHeal, seed uint32) []uint64 {
				for docID := range h.g.st.side.postingOf {
					if h.g.st.side.postingOf[docID] == seed && h.g.holds(uint64(docID)) && h.state[docID]&healRecentBit == 0 {
						return []uint64{uint64(docID)}
					}
				}
				require.Fail(t, "the seed has no old vector")
				return nil
			},
		},
		{
			name: "an old vector of the first hop of its recent vectors",
			pick: func(t *testing.T, h *growHeal, seed uint32) []uint64 {
				docID, ok := firstHopOf(h, seed)
				require.True(t, ok, "a recent vector of the seed names an old vector")
				return []uint64{docID}
			},
		},
		{
			name:     "a recent vector of the seed while its votes are counted",
			midCount: true,
			pick: func(t *testing.T, h *growHeal, seed uint32) []uint64 {
				docs := recentOf(h, seed)
				require.GreaterOrEqual(t, len(docs), 2)
				return docs[:1]
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newSmallParkFixture(t, 8, nil)
			deleteFrom := func(seed uint32) {
				var docs []uint64
				f.index.mu.RLock()
				h := f.index.g.heal
				h.mu.RLock()
				docs = tt.pick(t, h, seed)
				h.mu.RUnlock()
				f.index.mu.RUnlock()
				require.NoError(t, f.index.Delete(docs...))
			}
			if tt.midCount {
				f.midCount = func(b *healBlock) { deleteFrom(b.posts[0]) }
			}
			seed, _ := f.parkSeed(t)
			if !tt.midCount {
				deleteFrom(seed)
			}
			f.releaseAll()
			require.Equal(t, seed, f.best(t))
			before := f.stats(t)
			f.step(t)
			after := f.stats(t)
			require.Equal(t, before.VoteRecounts+1, after.VoteRecounts, "counted again")
			require.Zero(t, after.VoteKept)
		})
	}
}

// With its last recent vector deleted a parked seed is not open: nothing of
// its votes is picked, and the others go on.
func TestPersistentHealParkedSeedWithEveryRecentVectorDeletedIsNotPicked(t *testing.T) {
	t.Parallel()
	f := newSmallParkFixture(t, 8, nil)
	seed, _ := f.parkSeed(t)
	var docs []uint64
	f.picking(func(h *growHeal) {
		for docID := range h.recents {
			if h.g.st.side.postingOf[docID] == seed {
				docs = append(docs, uint64(docID))
			}
		}
	})
	require.NotEmpty(t, docs)
	for _, docID := range docs {
		require.NoError(t, f.index.Delete(docID))
	}
	f.releaseAll()
	f.picking(func(h *growHeal) { require.Nil(t, h.postings[seed], "the seed is not open") })
	b := f.pickVotes(t)
	require.NotNil(t, b, "another seed is picked")
	require.NotEqual(t, seed, b.posts[0])
	f.index.g.heal.done(b)
}

// A seed picked to keep its votes that changed before its block is made
// waits without being parked, and counts its votes again at its next pick.
func TestPersistentHealKeptVotesCheckedAgainAtTheCompose(t *testing.T) {
	t.Parallel()
	f := newParkFixture(t, 8, nil)
	seed, _ := f.parkSeed(t)
	f.releaseAll()
	ctx := persistentCtx()
	p := f.index
	h := p.g.heal
	b := f.pickVotes(t)
	require.NotNil(t, b)
	require.Equal(t, seed, b.posts[0])
	require.True(t, b.votesKept)

	p.mu.Lock()
	h.mu.Lock()
	h.changed(h.postings[seed])
	h.mu.Unlock()
	p.mu.Unlock()

	p.mu.RLock()
	err := h.compose(ctx, b)
	p.mu.RUnlock()
	require.NoError(t, err)
	require.True(t, b.waited)
	require.Equal(t, []uint32{seed}, b.posts, "nothing taken but the seed")
	require.Zero(t, b.stats.VoteParks, "not parked")
	h.done(b)
	hp, waits, _ := f.posting(t, seed)
	require.False(t, waits)
	f.picking(func(h *growHeal) { require.False(t, h.votesHold(seed, hp)) })
}

// hookedCtx is a context whose Err is that of its hook.
type hookedCtx struct {
	context.Context
	hook func() error
}

func (c hookedCtx) Err() error { return c.hook() }

// takeAllButIn has another block take every live posting but the seed, as
// a worker does, with pickMu held.
func (f *parkFixture) takeAllButIn(t *testing.T, seed uint32) (others []uint32) {
	t.Helper()
	h := f.index.g.heal
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	for _, p := range f.livePostings(t) {
		if p != seed {
			h.busy[p] = struct{}{}
			others = append(others, p)
		}
	}
	return others
}

// A block whose making fails after it chose its postings, while another block
// took them, lets go of its seed only: the marks of the other block stay.
func TestPersistentHealFailedComposeLeavesOtherBlocksTaken(t *testing.T) {
	t.Parallel()
	f := newParkFixture(t, 8, nil)
	seed, _ := f.parkSeed(t)
	f.releaseAll()
	var others []uint32
	// The kept votes read nothing: the first ask is that of the centroid
	// graph, with pickMu free, after the postings are chosen. Another block
	// takes every posting but the seed then, and the ask fails.
	ctx := hookedCtx{Context: persistentCtx(), hook: func() error {
		if others == nil {
			others = f.takeAllButIn(t, seed)
		}
		return context.Canceled
	}}
	_, err := f.index.healStep(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, others)
	f.picking(func(h *growHeal) {
		require.Len(t, h.busy, len(others), "the seed is let go, and nothing else")
		for _, p := range others {
			require.Contains(t, h.busy, p, "posting %d is in the other block", p)
		}
	})
}

// The votes of a seed are of the index as it was at the pick, also when
// its block is made in two tries: a list of the seed written while they were
// counted has them counted again for its next block.
func TestPersistentHealVotesAreOfThePickAcrossTries(t *testing.T) {
	t.Parallel()
	f := newParkFixture(t, 8, nil)
	// Its nearest by the centroid graph are known: the first ask of the
	// making is that of the near pairs, after the postings are chosen.
	seed, _ := f.parkSeed(t)
	f.releaseAll()
	f.picking(func(h *growHeal) { h.postings[seed].votesReusable = false })
	var counting *healBlock
	f.midCount = func(b *healBlock) {
		counting = b
		f.index.mu.Lock()
		defer f.index.mu.Unlock()
		g := f.index.g
		g.listSeq[seed] = atomic.AddUint64(&g.seq, 1)
	}
	var others []uint32
	ctx := hookedCtx{Context: persistentCtx(), hook: func() error {
		if counting != nil && counting.stats.VoteRecounts > 0 && others == nil {
			others = f.takeAllButIn(t, seed)
		}
		return nil
	}}
	worked, err := f.index.healStep(ctx)
	require.NoError(t, err)
	require.True(t, worked)
	require.NotNil(t, others, "the graph was asked between two tries")
	stats := f.stats(t)
	require.EqualValues(t, 2, stats.VoteWaits, "the second try waited")
	require.EqualValues(t, 2, stats.VoteRecounts)
	f.picking(func(h *growHeal) { require.False(t, h.votesHold(seed, h.postings[seed])) })
}

// A split ends a park. The halves of a parked seed are not parked and count
// their votes afresh, and a seed whose posting is split is a seed again,
// though that posting is still in a block in flight.
func TestPersistentHealSplitEndsThePark(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		splitSeed bool
	}{
		{name: "the seed is split", splitSeed: true},
		{name: "the posting it waits for is split"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newParkFixture(t, 8, nil)
			// Every posting but the seed is taken, the one it waits for too.
			seed, q := f.parkSeed(t)
			split := q
			if tt.splitSeed {
				split = seed
			}
			var first uint32
			func() {
				p := f.index
				p.lockWrites()
				defer p.unlockWrites()
				p.mu.Lock()
				defer p.mu.Unlock()
				first = splitNow(t, f.persistentFixture, split)
			}()
			if !tt.splitSeed {
				f.take(first, first+1)
				require.Equal(t, seed, f.best(t))
				return
			}
			best := f.best(t)
			require.Contains(t, []uint32{first, first + 1}, best, "a half is the seed")
			before := f.stats(t)
			f.step(t)
			after := f.stats(t)
			require.Equal(t, before.VoteRecounts+1, after.VoteRecounts, "its votes are counted")
			require.Equal(t, before.VoteKept, after.VoteKept)
		})
	}
}
