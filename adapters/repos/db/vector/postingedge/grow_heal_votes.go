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
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/pkg/errors"
)

// The blocks of the votes, the form (i) of the simulation (bench-report.md of
// feat/posting-edge-index, "Sanado por bloques, parte 2", b, and
// bench_sim_heal2_test.go: simHeal.vote, pickVotes, planVotes). The block of
// a seed is the seed and the G-1 postings its recent vectors vote most for,
// that it has not crossed with since it last changed, filled with its nearest
// by the centroid graph when fewer have votes. Every recent vector of the
// seed votes for the postings of the entries of its list (the first hop) and
// for those of the entries of their lists (the second); the seed takes no
// vote. The list of a recent vector is its deposit once it entered a
// crossing, its nearest where the blocks compare exactly, and its
// provisional list before; that of an old vector is its list of edges.
//
// The votes are counted again every time a seed plans a block, and only then
// (*mine*, as the simulation charges them to its clock, healVoteUsed): the
// seed is taken first, the lists of the old vectors of its first hop are read
// from the rows of their postings a few at a time, with the index held as a
// search holds it, and the block is made once they are counted (compose).
// The near pairs of two of its other postings are by their own votes, those
// they had the last time they were a seed since they last changed, or, with
// none, by their nearest by the centroid graph (*mine*: the simulation counts
// the votes of every open posting every round).

// healVote is a posting the recent vectors of a seed vote for: how many
// votes, its place among the nearest of the seed by the centroid graph, -1
// when it is not among those the seed holds, and, then, the squared distance
// of the two centroids.
type healVote struct {
	p     uint32
	votes uint32
	rank  int32
	dist  float32
}

// healCountVotes counts the votes of the given recent vectors of posting
// seed: each votes for the posting of every entry of its list that the index
// holds, and for that of every entry of the list of such an entry; the seed
// takes no vote. listOf gives the list of a vector as the votes read it, nil
// when it is not known, postingOf its posting and holds whether the index
// holds it. counts gathers the votes by posting, and the postings voted for
// are appended to touched in the order of their first vote. It tells the
// entries of the first hop and of the second it went through.
func healCountVotes(seed uint32, voters []uint32, listOf func(v uint32) []uint32, postingOf func(u uint32) uint32,
	holds func(u uint32) bool, counts map[uint32]uint32, touched []uint32,
) (out []uint32, first, second int) {
	vote := func(u uint32) {
		if q := postingOf(u); q != seed {
			if counts[q] == 0 {
				touched = append(touched, q)
			}
			counts[q]++
		}
	}
	for _, v := range voters {
		for _, u := range listOf(v) {
			if !holds(u) {
				continue
			}
			first++
			vote(u)
			for _, w := range listOf(u) {
				if !holds(w) {
					continue
				}
				second++
				vote(w)
			}
		}
	}
	return touched, first, second
}

// healOrderVotes orders the postings voted for: the most voted first; of two
// with as many, the nearer by the centroid graph of the seed, one among its
// nearest before one that is not, and of two that are not, the nearer by the
// distance of the centroids and then the lower number.
func healOrderVotes(votes []healVote) {
	slices.SortFunc(votes, func(x, y healVote) int {
		switch {
		case x.votes != y.votes:
			return cmp.Compare(y.votes, x.votes)
		case x.rank >= 0 && y.rank >= 0:
			return cmp.Compare(x.rank, y.rank)
		case x.rank >= 0:
			return -1
		case y.rank >= 0:
			return 1
		case x.dist != y.dist:
			return cmp.Compare(x.dist, y.dist)
		}
		return cmp.Compare(x.p, y.p)
	})
}

// healPickVoted appends to into, of the postings voted for in their order,
// the first want that skip does not leave out, and returns it.
func healPickVoted(voted []healVote, want int, skip func(q uint32) bool, into []uint32) []uint32 {
	for _, v := range voted {
		if len(into) >= want {
			break
		}
		if !skip(v.p) && !slices.Contains(into, v.p) {
			into = append(into, v.p)
		}
	}
	return into
}

// voteList is the list of a vector as the votes read it, if the healing
// keeps it in memory: that of a recent vector, nil for an old one. The
// caller holds what a search holds, and the lock of the healing for reading
// for as long as it reads the list.
func (h *growHeal) voteList(v uint32) ([]uint32, bool) {
	r := h.recents[v]
	switch {
	case r == nil:
		return nil, false
	case r.dep != nil:
		return r.dep.ids, true
	case r.cand != nil:
		return r.cand.ids, true
	}
	return r.left, true
}

// pickVotes returns the next block of the votes with its seed taken, nil if
// no open posting can be a seed now. The block is the seed alone until its
// votes are counted (healBlock.voteSome) and the block is made of them
// (compose). A seed whose last votes would choose a posting that is taken (in
// a block in flight, or held for a completion that waits for it) waits, and
// the next one by the policy is looked at; with loose, those are passed over
// instead. The caller holds what a search holds.
//
// It takes pickMu, and the lock of the healing for reading, only to look at
// the open postings (lookSeeds) and to claim a seed (claimSeed): the applies
// and the completions wait for both (the user's order of 10 December). What
// the votes of a seed would choose, most of a pick, it works out between the
// two with neither held, from what it kept of the seed when it looked; the
// claim takes the seed if it can still be one, and works that out again if
// the seed changed meanwhile.
func (h *growHeal) pickVotes(_ context.Context, timed *healClock) (*healBlock, error) {
	if h.cfg.noCentroidBlocks || !h.anyOpen() {
		return nil, nil
	}
	clock := time.Now()
	var stats growHealStats
	defer func() {
		stats.PickTime = time.Since(clock)
		timed.lap(healComputeHeld)
		h.statsMu.Lock()
		timed.lap(healWaitStats)
		h.stats.add(&stats)
		h.statsMu.Unlock()
	}()
	looks := h.lookSeeds(timed)
	defer h.putSeedLooks(looks)
	// The block is picked, and made, at the size the healing has now.
	size := h.blockSize()
	var predicted []uint32
	for i := range looks.seeds {
		l := &looks.seeds[i]
		predicted = predicted[:0]
		if !h.cfg.loose && l.voted != nil {
			if hook := h.cfg.pickingSeed; hook != nil {
				hook(l.p)
			}
			predicted = healPickVoted(l.voted, size-1, h.lookedSkip(l), predicted)
		}
		if b := h.claimSeed(l, predicted, size, timed, &stats); b != nil {
			return b, nil
		}
	}
	return nil, nil
}

// healSeedLook is a seed a pick of the votes looked at, and what it kept of
// it to work out with nothing held what its votes would choose
// (growHeal.pickVotes).
type healSeedLook struct {
	p  uint32
	hp *healPosting
	// change is the change the seed had, and crossed a copy of what it had
	// crossed with since: the apply of a block adds to the seed's own.
	change  uint64
	crossed []uint32
	// voted is the seed's last votes, which are never changed once counted:
	// a count gives the posting new ones.
	voted []healVote
}

// healSeedLooks are the seeds a pick of the votes looked at, in the order of
// the policy, kept for the next pick (growHeal.seedLooks).
type healSeedLooks struct {
	seeds []healSeedLook
	buf   [healPickTries]healSeedLook
}

// lookSeeds returns, in the order of the policy, the first healPickTries
// open postings that may be the seed of the next block, as bestSeed finds
// them one after the other: not taken nor parked. It holds pickMu, and the
// lock of the healing for reading, for one pass over the open postings. The
// caller holds what a search holds, and puts the seeds back
// (putSeedLooks).
func (h *growHeal) lookSeeds(timed *healClock) *healSeedLooks {
	looks, _ := h.seedLooks.Get().(*healSeedLooks)
	if looks == nil {
		looks = &healSeedLooks{}
	}
	looks.seeds = looks.buf[:0]
	timed.lap(healComputeHeld)
	h.pickMu.Lock()
	timed.lap(healWaitPick)
	h.mu.RLock()
	timed.lap(healWaitHealMu)
	defer func() {
		h.mu.RUnlock()
		h.pickMu.Unlock()
	}()
	for p, hp := range h.postings {
		if hp.recent <= 0 || h.taken(p) || h.parked(hp) {
			continue
		}
		n := len(looks.seeds)
		if n == healPickTries && !h.seedBefore(p, hp, looks.seeds[n-1].p, looks.seeds[n-1].hp) {
			continue
		}
		at := n
		for at > 0 && h.seedBefore(p, hp, looks.seeds[at-1].p, looks.seeds[at-1].hp) {
			at--
		}
		if n < healPickTries {
			looks.seeds = looks.seeds[:n+1]
		}
		// The one after the last kept, if any, falls off; its buffer of what
		// was crossed goes to the one put in.
		last := len(looks.seeds) - 1
		spare := looks.seeds[last].crossed
		copy(looks.seeds[at+1:], looks.seeds[at:last])
		looks.seeds[at] = healSeedLook{p: p, hp: hp, crossed: spare}
	}
	for i := range looks.seeds {
		l := &looks.seeds[i]
		l.change, l.voted = l.hp.change, l.hp.voted
		l.crossed = append(l.crossed[:0], l.hp.crossed...)
	}
	return looks
}

// putSeedLooks keeps the seeds of a pick for the next one, without what
// they point to.
func (h *growHeal) putSeedLooks(looks *healSeedLooks) {
	for i := range looks.buf {
		looks.buf[i].hp, looks.buf[i].voted = nil, nil
	}
	looks.seeds = nil
	h.seedLooks.Put(looks)
}

// lookedSkip is votedSkip of a seed a pick looked at, with what it kept of
// it: it is called with nothing held but what a search holds, under which
// the postings that are retired and those split from others do not change
// (the index writes them alone).
func (h *growHeal) lookedSkip(l *healSeedLook) func(q uint32) bool {
	g := h.g
	return func(q uint32) bool {
		return q == l.p || int(q) >= len(g.retired) || g.retired[q] || h.crossedIn(l.crossed, q)
	}
}

// claimSeed takes the seed a pick looked at, in a new block of the votes, if
// it can still be one: open, the same posting it looked at, not taken nor
// parked, and, unless loose, with none of the postings its votes choose
// (predicted, worked out with nothing held) taken. If the seed changed, or
// counted new votes, since it was looked at, what they choose is worked out
// again here. It returns nil if the seed cannot be taken. The caller holds
// what a search holds.
func (h *growHeal) claimSeed(l *healSeedLook, predicted []uint32, size int, timed *healClock,
	stats *growHealStats,
) *healBlock {
	timed.lap(healComputeHeld)
	h.pickMu.Lock()
	timed.lap(healWaitPick)
	h.mu.RLock()
	timed.lap(healWaitHealMu)
	defer func() {
		h.mu.RUnlock()
		h.pickMu.Unlock()
	}()
	seed := l.p
	hp := h.postings[seed]
	if hp != l.hp || hp.recent <= 0 || h.taken(seed) || h.parked(hp) {
		return nil
	}
	if !h.cfg.loose && hp.voted != nil {
		if hp.change != l.change || len(hp.crossed) != len(l.crossed) || !sameVotes(hp.voted, l.voted) {
			// Between two changes a posting only adds to what it crossed
			// with (healPosting.cross): the same change and as many crossed
			// is what it was looked at with.
			predicted = healPickVoted(hp.voted, size-1, h.votedSkip(seed, hp, false), predicted[:0])
		}
		if _, taken := h.firstTaken(predicted); taken {
			return nil
		}
	}
	b := h.newBlock(healByCentroid)
	b.size = size
	b.posts = append(b.posts, seed)
	b.voting = true
	b.votesKept, b.voteChange, b.voteDeletes = h.votesHold(seed, hp), hp.change, h.deletes
	hp.waits = false
	h.busy[seed] = struct{}{}
	stats.SeedPicks++
	return b
}

// sameVotes tells whether two votes of a posting are the same count: votes
// are not changed once counted.
func sameVotes(a, b []healVote) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}

// votedSkip is what the choice of the postings of a seed by its votes leaves
// out: the seed, a posting that is retired or that the seed has crossed with
// since it last changed, and with busy one that is taken (taken). The caller
// holds what a search holds, pickMu, and the lock of the healing for reading.
func (h *growHeal) votedSkip(p uint32, hp *healPosting, busy bool) func(q uint32) bool {
	g := h.g
	return func(q uint32) bool {
		if q == p || int(q) >= len(g.retired) || g.retired[q] || h.crossedWith(hp, q) {
			return true
		}
		return busy && h.taken(q)
	}
}

// votesHold tells whether the next block of an open posting as a seed may be
// made of the votes it has, not counted again: they were counted for its last
// block, which waited, and since the count started the posting has not
// changed, no list of it was written, none of its recent vectors crossed and
// no vector was deleted.
// The caller holds what a search holds, pickMu, and the lock of the healing
// for reading.
func (h *growHeal) votesHold(p uint32, hp *healPosting) bool {
	g := h.g
	return hp.votesReusable && hp.voted != nil && hp.votedAt == hp.change &&
		hp.votedDeletes == h.deletes && int(p) < len(g.listSeq) && g.listSeq[p] <= hp.votedSeq
}

// parked tells whether an open posting is not a seed now: its last block
// waited for a posting that is still live and taken, whose release then
// wakes the workers (freeAwaited), however often it was taken again. The
// caller holds pickMu, and the lock of the healing for reading.
func (h *growHeal) parked(hp *healPosting) bool {
	if !hp.waits {
		return false
	}
	g := h.g
	q := hp.waitsFor
	if int(q) >= len(g.retired) || g.retired[q] || !h.taken(q) {
		return false
	}
	h.await(q)
	return true
}

// park has the seed of a block that waited for posting q wait for it
// (parked), and its release wake the workers (freeAwaited). The caller holds
// pickMu.
func (h *growHeal) park(hp *healPosting, q uint32, stats *growHealStats) {
	hp.waits, hp.waitsFor = true, q
	h.await(q)
	stats.VoteParks++
}

// await has the release of posting q wake the workers. The caller holds
// pickMu.
func (h *growHeal) await(q uint32) {
	if h.awaited == nil {
		h.awaited = make(map[uint32]struct{})
	}
	h.awaited[q] = struct{}{}
}

// freeAwaited forgets, of the given postings, those a seed waits for that are
// not taken any more, and wakes the workers if there was one. The caller holds
// pickMu.
func (h *growHeal) freeAwaited(posts []uint32) {
	freed := false
	for _, p := range posts {
		if _, awaited := h.awaited[p]; awaited && !h.taken(p) {
			delete(h.awaited, p)
			freed = true
		}
	}
	if freed && h.wake != nil {
		// It never waits, and takes no lock.
		h.wake()
	}
}

// firstTaken returns the first of the postings that is taken. The caller
// holds pickMu.
func (h *growHeal) firstTaken(posts []uint32) (uint32, bool) {
	for _, q := range posts {
		if h.taken(q) {
			return q, true
		}
	}
	return 0, false
}

// anyBusy tells whether one of the postings is in a block in flight: what a
// completion waits for before it takes them. The caller holds pickMu.
func (h *growHeal) anyBusy(posts []uint32) bool {
	for _, q := range posts {
		if _, busy := h.busy[q]; busy {
			return true
		}
	}
	return false
}

// voteSome takes the votes of the seed of a block a step further, reading up
// to the given number of rows of edges, and tells whether they are counted:
// first the members of the seed, of which the recent vectors vote, and the
// postings of the old vectors of their first hop; then the rows of those, a
// few at a time; and with the last, the count. A row the block read with no
// lock held is taken if it is still that of the index (prefetched), with what
// waits in memory over it; the others are read here. Where the rows are read
// with no lock held, the hold that reads the members of the seed reads no row
// of edges: it does not know which before. The caller holds what a search
// holds. What the healing keeps is read under its lock, the members of the
// seed, which an insert of a batch may write, with the seed locked, and a row
// of the first hop, of a posting another block may be applying, with the
// posting locked (voteRow, grow_heal_locks.go).
func (b *healBlock) voteSome(rows int) (done bool, err error) {
	h := b.h
	g := h.g
	clock := time.Now()
	defer func() { b.stats.LoadTime += time.Since(clock) }()
	seed := b.posts[0]
	if !b.voteStarted {
		b.voteStarted = true
		// Its members, kept in memory if the healing keeps them as the row is
		// (grow_heal_kept.go), read with no lock held, or read here.
		dp := &b.dp
		var docIDs []uint64
		// With the seed locked for reading: no other block writes it, but an
		// insert of a batch may (grow_heal_locks.go).
		b.clock.lap(healComputeHeld)
		h.stripes.rlockPosting(seed)
		b.clock.lap(healWaitStripes)
		err = func() error {
			if err := g.brokenErr(); err != nil {
				return err
			}
			if k := h.keptOf(seed); k != nil {
				b.stats.KeptHits++
				b.stats.KeptSeedHits++
				docIDs = k.docIDs
				if h.cfg.verifyKept {
					return b.verifyKept(seed, k)
				}
				return nil
			}
			var pre *healPre
			if b.plannedFor(seed) || !h.cfg.prefetches() {
				pre = b.prefetched(seed, healPreMembers)
			} else {
				// Nothing planned: its members were kept when the hold before
				// planned, and their row was written since. A miss of what was
				// planned, read again under the lock.
				b.stats.PrefetchMisses++
			}
			if pre != nil {
				dp = &pre.dp
			}
			if _, _, err := b.membersOf(seed, dp, pre); err != nil {
				return err
			}
			docIDs = dp.docIDs
			b.stats.RowsRead.add(1, dp.bytes[diskBlockMembers])
			b.stats.MemberRowReads.add(1, dp.bytes[diskBlockMembers])
			return nil
		}()
		h.stripes.runlockPosting(seed)
		if err != nil {
			return false, err
		}
		h.mu.RLock()
		b.clock.lap(healWaitHealMu)
		b.voters = b.voters[:0]
		for _, docID := range docIDs {
			if g.holds(docID) && h.state[docID]&healRecentBit != 0 {
				b.voters = append(b.voters, uint32(docID))
			}
		}
		b.voteResetWanted()
		clear(b.voteSeen)
		b.voteSeenAt.reset(len(g.retired))
		b.voteRows, b.voteRead = b.voteRows[:0], 0
		postingOf := g.st.side.postingOf
		for _, v := range b.voters {
			list, _ := h.voteList(v)
			for _, u := range list {
				if !g.holds(uint64(u)) || h.state[u]&healRecentBit != 0 {
					continue
				}
				// An old vector of the first hop: its list is in the row of its
				// posting.
				b.voteWant(u)
				if q := postingOf[u]; !b.voteSeenHas(q) {
					b.voteSeeAdd(q)
					b.voteRows = append(b.voteRows, q)
				}
			}
		}
		h.mu.RUnlock()
		if h.cfg.prefetches() && len(b.voteRows) > 0 {
			// The rows of edges are read with nothing held before the next
			// hold, which this one plans.
			return false, nil
		}
	}
	// A row read here is timed with what little is done with it, and one
	// read with no lock held, taken with what waits over it, as the rest of
	// the hold: a mark a row, and one for the wait for the lock of its
	// posting.
	b.clock.lap(healComputeHeld)
	for ; rows > 0 && b.voteRead < len(b.voteRows); rows-- {
		q := b.voteRows[b.voteRead]
		b.voteRead++
		if int(q) >= len(g.retired) || g.retired[q] {
			continue
		}
		b.clock.lap(healComputeHeld)
		h.stripes.rlockPosting(q)
		b.clock.lap(healWaitStripes)
		err := g.brokenErr()
		if err == nil {
			err = b.voteRow(q)
		}
		h.stripes.runlockPosting(q)
		if err != nil {
			return false, err
		}
	}
	if b.voteRead < len(b.voteRows) {
		return false, nil
	}
	// The count, over what the healing keeps of the recent vectors now and
	// the lists read of the old ones.
	listOf := func(v uint32) []uint32 {
		if list, recent := h.voteList(v); recent {
			return list
		}
		return b.voteListOf(v)
	}
	var first, second int
	h.mu.RLock()
	b.clock.lap(healWaitHealMu)
	if h.cfg.noFastPath {
		clear(b.voteCounts)
		b.voteTouched, first, second = healCountVotes(seed, b.voters,
			listOf,
			func(u uint32) uint32 { return g.st.side.postingOf[u] },
			func(u uint32) bool { return g.holds(uint64(u)) },
			b.voteCounts, b.voteTouched[:0])
	} else {
		first, second = b.countVotes(seed, listOf)
	}
	h.mu.RUnlock()
	b.stats.VoteRecounts++
	b.stats.VoteFirstHop += int64(first)
	b.stats.VoteSecondHop += int64(second)
	return true, nil
}

// voteRow takes, of the row of edges of posting q with what waits in memory
// over it, the lists of the old vectors the votes of the block want: as read
// with no lock held, if that is still the row of the index (prefetched), or
// read here. The caller holds what a search holds, and q locked for reading:
// the apply of another block may write it (grow_heal_locks.go).
func (b *healBlock) voteRow(q uint32) error {
	h := b.h
	g := h.g
	if pre := b.prefetched(q, healPreRow); pre != nil {
		b.stats.VoteRows.add(1, pre.dp.bytes[diskBlockEdges])
		b.voteTake(q, &pre.dp.row)
		b.clock.lap(healComputeHeld)
		return nil
	}
	if !h.cfg.noFastPath {
		// Decoded into the block, as a row read with no lock held is.
		block, err := g.getRow(q)
		if err == nil {
			b.dp.block = block
			err = b.dp.decodeRow(q)
		}
		b.clock.lap(healStoreVoteRows)
		if err != nil {
			return errors.Wrapf(err, "read the row of edges of posting %d", q)
		}
		b.stats.VoteRows.add(1, len(block))
		b.voteTake(q, &b.dp.row)
		return nil
	}
	row, ids, lists, err := g.readEdges(q)
	b.clock.lap(healStoreVoteRows)
	if err != nil {
		return err
	}
	b.stats.VoteRows.add(1, len(row))
	for i, docID := range ids {
		if _, wanted := b.voteWanted[uint32(docID)]; wanted {
			b.voteWanted[uint32(docID)] = lists[i]
		}
	}
	return nil
}

// compose makes the block of a seed of its votes, once they are counted: the
// seed and the G-1 postings it votes most for that it has not crossed with
// since it last changed, filled with its nearest by the centroid graph; the
// seed with itself in its first block since it last changed; and the near
// pairs of two of the others. A seed one of whose postings is taken (in a
// block in flight, or held for a completion that waits for it) waits, without
// its block (waited); one that is not open any more is let go (gone). The
// caller holds what a search holds.
//
// pickMu is held only to decide (composeLocked), with the lock of the healing
// for reading: what takes long, the questions to the centroid graph and the
// centroids decoded to order the votes, is done with them released, between
// tries, and the block is made again with the answers. After
// healComposeTries tries the graph is asked with them held, as before, so
// that a block is always made.
func (h *growHeal) compose(ctx context.Context, b *healBlock) error {
	clock := time.Now()
	defer func() { b.stats.PickTime += time.Since(clock) }()
	// The distances of the centroids to the seed's, by posting: a map
	// without the fast path, as it was.
	var dists healDists
	if h.cfg.noFastPath {
		dists.byMap = map[uint32]float32{}
	} else {
		b.distAt.reset(len(h.g.retired))
		dists.byPosting = &b.distAt
	}
	for try := 0; ; try++ {
		var ask healNearQuery
		asking := &ask
		if try >= healComposeTries || h.cfg.askNearHeld {
			asking = nil
		}
		want, err := h.composeLocked(ctx, b, asking, dists)
		switch {
		case errors.Is(err, errHealNearQuery):
			b.clock.lap(healComputeHeld)
			if err := h.askNear(ctx, ask, &b.stats); err != nil {
				return err
			}
			b.clock.lap(healComputeHeld)
		case err != nil:
			return err
		case len(want) > 0:
			b.clock.lap(healComputeHeld)
			if err := h.voteDistances(b.posts[0], want, dists, &b.stats); err != nil {
				return err
			}
			b.clock.lap(healComputeHeld)
		default:
			return nil
		}
	}
}

// healComposeTries is how many times compose makes a block with the centroid
// graph asked with pickMu released before it asks it with pickMu held.
const healComposeTries = 2 * healNearAsks

// voteDistances decodes the centroid of the seed and of each of the postings
// it is given, and keeps their squared distance to the seed's in dists: how
// the votes for postings that are not among the seed's nearest are ordered.
// The caller holds what a search holds, and not pickMu.
func (h *growHeal) voteDistances(seed uint32, want []uint32, dists healDists, stats *growHealStats) error {
	centroid, err := h.centroidOf(seed)
	if err != nil {
		return errors.Wrapf(err, "the centroid of posting %d", seed)
	}
	for _, q := range want {
		other, err := h.centroidOf(q)
		if err != nil {
			return errors.Wrapf(err, "the centroid of posting %d", q)
		}
		dists.set(q, healSquaredL2(centroid, other))
		stats.VoteCentroidDistances++
	}
	return nil
}

// composeLocked is one try of compose, with pickMu held. With ask not nil,
// when the centroid graph has to be asked it fills ask and fails with
// errHealNearQuery; when a vote needs a distance dists does not have, it
// returns the postings whose distances are wanted. Either way it leaves
// nothing taken, and the try is made again. dists are the squared distances
// of the centroids of postings to the seed's.
func (h *growHeal) composeLocked(ctx context.Context, b *healBlock, ask *healNearQuery,
	dists healDists,
) (want []uint32, err error) {
	g := h.g
	b.clock.lap(healComputeHeld)
	h.pickMu.Lock()
	b.clock.lap(healWaitPick)
	h.mu.RLock()
	b.clock.lap(healWaitHealMu)
	defer func() {
		h.mu.RUnlock()
		h.pickMu.Unlock()
	}()
	seed := b.posts[0]
	hp := h.postings[seed]
	if hp == nil || hp.recent <= 0 || int(seed) >= len(g.retired) || g.retired[seed] {
		b.gone = true
		return nil, nil
	}
	if b.votesKept && !h.votesHold(seed, hp) {
		// It changed since its votes were counted: it waits, to count them
		// again at its next pick.
		hp.votesReusable = false
		b.waited = true
		return nil, nil
	}
	k := b.size - 1
	// Its nearest by the centroid graph, for the order of the votes and to
	// fill its block.
	if _, _, err := h.nextOfAsking(ctx, seed, hp, k, nil, &b.stats, ask); err != nil {
		return nil, err
	}
	votes := hp.voted
	if !b.votesKept {
		if votes, want = h.orderVotes(b, hp, dists); len(want) > 0 {
			return want, nil
		}
		hp.voted, hp.votedAt, hp.votedSeq, hp.votedDeletes = votes, b.voteChange, b.seq, b.voteDeletes
	}
	var picks []uint32
	if len(hp.crossed) < h.cfg.maxPairs {
		picks = healPickVoted(votes, k, h.votedSkip(seed, hp, h.cfg.loose), nil)
		if len(picks) < k {
			// One of them that is taken is found with the others below.
			more, _, err := h.nextOfAsking(ctx, seed, hp, k-len(picks), picks, &b.stats, ask)
			if err != nil {
				return nil, err
			}
			picks = append(picks, more...)
		}
	}
	if !h.cfg.loose {
		if q, taken := h.firstTaken(picks); taken {
			hp.votesReusable, b.waited = true, true
			h.park(hp, q, &b.stats)
			return nil, nil
		}
	}

	// What it chose is its own only once it is taken: done lets go of
	// b.posts, which another block may have taken while pickMu was free.
	posts := append(b.posts[:1], picks...)
	n := len(posts)
	b.cross = resized(b.cross, n)
	clear(b.cross)
	b.change = resized(b.change, n)
	b.self, b.pairs = 0, b.pairs[:0]
	var open [maxHealBlock]*healPosting
	for j, p := range posts {
		b.change[j] = 0
		if q := h.postings[p]; q != nil && q.recent > 0 {
			open[j], b.change[j] = q, q.change
		}
	}
	// The seed crosses with itself in its first block since it changed: the
	// others do not (simHeal.planVotes).
	if !hp.self {
		b.self = 1
	}
	for j := 1; j < n; j++ {
		b.pairs = append(b.pairs, healPair{a: 0, b: uint16(j)})
		b.cross[0] |= 1 << uint(j)
		b.cross[j] |= 1
	}
	b.seedPairs = n - 1
	// The near pairs: two of the others are crossed when one of them is open
	// and has the other among the next it would take by its own votes, the
	// seed left out, as if crossed already.
	var nexts [maxHealBlock][]uint32
	var asked [maxHealBlock]bool
	among := func(j int, q uint32) (bool, error) {
		x := open[j]
		if x == nil {
			return false, nil
		}
		if !asked[j] {
			asked[j] = true
			p := posts[j]
			skip := h.votedSkip(p, x, false)
			skipSeed := func(r uint32) bool { return r == seed || skip(r) }
			var next []uint32
			if x.votedAt == x.change && len(x.crossed) < h.cfg.maxPairs {
				next = healPickVoted(x.voted, k, skipSeed, nil)
			}
			if len(next) < k {
				more, _, err := h.nextOfAsking(ctx, p, x, k-len(next), append(next, seed), &b.stats, ask)
				if err != nil {
					return false, err
				}
				next = append(next, more...)
			}
			nexts[j] = next
		}
		return slices.Contains(nexts[j], q), nil
	}
	for a := 1; a < n; a++ {
		for c := a + 1; c < n; c++ {
			near, err := among(a, posts[c])
			if err == nil && !near {
				near, err = among(c, posts[a])
			}
			if err != nil {
				return nil, err
			}
			if !near {
				continue
			}
			b.pairs = append(b.pairs, healPair{a: uint16(a), b: uint16(c)})
			b.cross[a] |= 1 << uint(c)
			b.cross[c] |= 1 << uint(a)
		}
	}
	// Up to here b.seq is that of the pick, which the votes are stamped with.
	b.posts = posts
	if hook := h.cfg.formed; hook != nil {
		hook(b.size, b.posts)
	}
	b.seq, b.removed = g.seqNow(), g.removedSeq
	for _, p := range b.posts[1:] {
		h.busy[p] = struct{}{}
	}
	b.voting = false
	hp.votesReusable = false
	if b.votesKept {
		b.stats.VoteKept++
	}
	return nil, nil
}

// orderVotes returns the votes the block counted for its seed, in their
// order, without those for a retired posting; or, when a vote needs a
// distance dists does not have, the postings whose distances are wanted. The
// caller holds pickMu, and the lock of the healing for reading.
func (h *growHeal) orderVotes(b *healBlock, hp *healPosting, dists healDists) (votes []healVote, want []uint32) {
	g := h.g
	// The place of a posting among the nearest of the seed: a map without the
	// fast path, as it was.
	var rankOf map[uint32]int32
	if h.cfg.noFastPath {
		rankOf = make(map[uint32]int32, len(hp.near))
		for i, q := range hp.near {
			if _, twice := rankOf[q]; !twice {
				rankOf[q] = int32(i)
			}
		}
	} else {
		b.rankAt.reset(len(g.retired))
		for i, q := range hp.near {
			if _, twice := b.rankAt.get(q); !twice {
				b.rankAt.set(q, int32(i))
			}
		}
	}
	rankIn := func(q uint32) (int32, bool) {
		if rankOf != nil {
			rank, near := rankOf[q]
			return rank, near
		}
		return b.rankAt.get(q)
	}
	votes = make([]healVote, 0, len(b.voteTouched))
	for _, q := range b.voteTouched {
		if int(q) >= len(g.retired) || g.retired[q] {
			continue
		}
		v := healVote{p: q, votes: b.voteCountOf(q), rank: -1}
		if rank, near := rankIn(q); near {
			v.rank = rank
		} else if dist, known := dists.get(q); known {
			v.dist = dist
		} else {
			want = append(want, q)
			continue
		}
		votes = append(votes, v)
	}
	if len(want) > 0 {
		return nil, want
	}
	healOrderVotes(votes)
	return votes, nil
}

// healDists has the squared distances of centroids of postings to that of a
// seed, by posting: in a map without the fast path, as it was, or in an array
// of the block (healBlock.distAt).
type healDists struct {
	byMap     map[uint32]float32
	byPosting *healStamped[float32]
}

func (d healDists) get(q uint32) (float32, bool) {
	if d.byMap != nil {
		dist, known := d.byMap[q]
		return dist, known
	}
	return d.byPosting.get(q)
}

func (d healDists) set(q uint32, dist float32) {
	if d.byMap != nil {
		d.byMap[q] = dist
		return
	}
	d.byPosting.set(q, dist)
}

// healSquaredL2 is the squared distance of two vectors of the same length.
func healSquaredL2(a, b []float32) float32 {
	var sum float32
	for i, x := range a {
		d := x - b[i]
		sum += d * d
	}
	return sum
}
