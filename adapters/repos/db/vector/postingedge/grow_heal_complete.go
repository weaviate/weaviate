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
	"slices"
	"time"

	"github.com/pkg/errors"
)

// The completion of the badly covered (complete=N/m of the simulation,
// bench_sim_heal2_test.go, simHeal.complete; bench-report.md of
// feat/posting-edge-index, "Sanado por bloques, parte 2", c). When a posting
// settles, each of its recent vectors, old from then on, is checked: of the N
// postings nearest to it by the centroid graph (*mine*: the simulation finds
// them exactly, by the cosine of every centroid), those its posting has not
// crossed with since it last changed are missing, its own counting as
// crossed. A vector with m or more missing is badly covered, and ranks by
// code the members of those, keeps the best, compares them exactly, and every
// pair compared is offered to the lists of the two by the rules of the lists:
// the completed vector only improves its edges, and a recent vector still on
// its provisional list takes none. No pair of postings is noted as crossed.
//
// The badly covered of a posting go together, in one block of their own
// postings and of every posting missing for one of them (*mine*: the
// simulation completes them right after the round that settled them). A
// worker takes the completions before anything else: first it finds who is
// badly covered (detect), with the index held as a search holds it, a few
// vectors a hold; then the block takes its postings once they are all free,
// and goes as any block, from its load to its apply.
//
// A completion is only in memory (*mine*): a process that dies loses those
// that wait or are in flight, and their vectors are old with the lists they
// settled with. One whose block the index changes under is found again from
// the start.
//
// The second form, with the rule of the batch (healCompleteBatch, off by
// default; simHeal.completeBatch of the simulation, its badly covered as
// batch=16/1 finds them): who is badly covered is found as above, and each
// badly covered vector then ranks by code the members of its completeReach
// (256) nearest postings by the centroid graph, crossed or not (*mine*: the
// simulation finds them exactly, by the cosine of every centroid), its own
// posting left out, keeps the completeKeep (64) best and compares them
// exactly; every pair compared is offered as in the first form. Its own
// posting is left out (*mine*; the simulation ranks it too, and offers what
// it keeps of it to the list of the vector while it is still recent, which
// drops it when it settles): here the vector is old, and an edge never leads
// into its own posting. What goes into which list is as in the first form,
// inverse edges with it.
//
// A block of that form takes some 256 postings, where one of the first form
// takes a few: with the blocks of the seeds in flight next to it, they are
// all free almost never. So one that waits for its postings holds them
// (reserve, *mine*): no new block of a seed takes them, and it takes them
// once the blocks in flight on them are applied. It is the order of the
// first form, where a worker takes the completions before anything else,
// kept for blocks that wide.

// healDetectStep is how many vectors a completion checks in one hold of the
// index.
const healDetectStep = 4

// healCompletion is a posting that settled, whose vectors wait to be
// completed.
type healCompletion struct {
	// p is the posting that settled, and crossed what it had crossed with
	// then, in order.
	p       uint32
	crossed []uint32
	// docs are its vectors that became old, and vecs and ests the exact
	// vector and the estimator each kept, nil where it kept none.
	docs []uint32
	vecs [][]float32
	ests []codeEstimator
	// Once detected (detected, checked of docs so far): bad has the badly
	// covered vectors, by their place in docs, missing the postings each
	// ranks the members of (those missing for it, or with the rule of the
	// batch its reach), and posts the postings of its block, the postings of
	// the badly covered first and then those they rank.
	detected bool
	checked  int
	bad      []int32
	missing  [][]uint32
	posts    []uint32
	// reserving tells that it waits for its postings and holds them
	// (growHeal.reserve).
	reserving bool
}

// settledForCompletion queues the vectors of a posting that settled to be
// completed: the given ones, of posting p, which had crossed with crossed.
// The caller writes alone.
func (h *growHeal) settledForCompletion(p uint32, crossed []uint32, docs []uint32, vecs [][]float32, ests []codeEstimator) {
	h.queueCompletion(h.completionOf(p, crossed, docs, vecs, ests))
}

// completionOf returns the completion of the given vectors of posting p,
// which settled having crossed with crossed: nil where the index does not
// complete them, or there are none.
func (h *growHeal) completionOf(p uint32, crossed []uint32, docs []uint32, vecs [][]float32, ests []codeEstimator,
) *healCompletion {
	if !h.cfg.completes() || len(docs) == 0 {
		return nil
	}
	return &healCompletion{p: p, crossed: slices.Clone(crossed), docs: docs, vecs: vecs, ests: ests}
}

// queueCompletion puts a completion last in the line of those that wait,
// under pickMu: nil is none. The caller writes alone, and does not hold the
// lock of the healing (grow_heal_locks.go).
func (h *growHeal) queueCompletion(c *healCompletion) {
	if c == nil {
		return
	}
	h.pickMu.Lock()
	h.completions = append(h.completions, c)
	h.pickMu.Unlock()
}

// forgetCompleting takes a vector that leaves the index for good out of the
// completions that wait and of those in flight: whatever has its doc id next
// is another vector. The caller writes alone.
func (h *growHeal) forgetCompleting(docID uint32) {
	freed := false
	defer func() {
		if freed {
			h.wakeWorkers()
		}
	}()
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	drop := func(c *healCompletion) {
		at := slices.Index(c.docs, docID)
		if at < 0 {
			return
		}
		c.docs = slices.Delete(c.docs, at, at+1)
		c.vecs = slices.Delete(c.vecs, at, at+1)
		c.ests = slices.Delete(c.ests, at, at+1)
		// What was found of the others is found again, and what it held for
		// that is let go.
		h.unreserve(c)
		freed = h.freeAwaited(c.posts) || freed
		c.detected, c.checked, c.bad, c.missing, c.posts = false, 0, c.bad[:0], c.missing[:0], c.posts[:0]
	}
	for _, c := range h.completions {
		drop(c)
	}
	for c := range h.completing {
		drop(c)
	}
}

// pickCompletion returns the block of the next completion a worker takes,
// nil if none can be taken now: one that is not detected yet, which takes no
// posting until it is, or one whose postings are all free, which are taken.
// The caller holds what a search holds.
func (h *growHeal) pickCompletion(clock *healClock) *healBlock {
	if !h.cfg.completes() {
		return nil
	}
	clock.lap(healComputeHeld)
	h.pickMu.Lock()
	clock.lap(healWaitPick)
	defer h.pickMu.Unlock()
	for i, c := range h.completions {
		if c.detected && h.anyBusy(c.posts) {
			continue
		}
		h.completions = slices.Delete(h.completions, i, i+1)
		h.completing[c] = struct{}{}
		b := h.newBlock(healByCompletion)
		b.task = c
		if c.detected {
			h.claimCompletion(b)
		}
		return b
	}
	return nil
}

// claimCompletion has the block of a detected completion take its postings,
// which it holds no more. The caller holds pickMu, and the postings are free.
func (h *growHeal) claimCompletion(b *healBlock) {
	g := h.g
	h.unreserve(b.task)
	b.posts = append(b.posts[:0], b.task.posts...)
	b.change = resized(b.change, len(b.posts))
	clear(b.change)
	b.seq, b.removed = g.seqNow(), g.removedSeq
	for _, p := range b.posts {
		h.busy[p] = struct{}{}
	}
}

// requeue puts the completion of a block back in line, at its head: it was
// not done. found tells whether what was detected of it still holds: then,
// in the batch form, it waits for its postings holding them (reserve).
func (h *growHeal) requeueCompletion(c *healCompletion, found bool) {
	defer h.cfg.watch.poke()
	freed := false
	defer func() {
		if freed {
			h.wakeWorkers()
		}
	}()
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	delete(h.completing, c)
	if len(c.docs) == 0 || !found {
		h.unreserve(c)
		freed = h.freeAwaited(c.posts)
	}
	if len(c.docs) == 0 {
		return
	}
	if !found {
		c.detected, c.checked, c.bad, c.missing, c.posts = false, 0, c.bad[:0], c.missing[:0], c.posts[:0]
	} else if c.detected {
		h.reserve(c)
	}
	h.completions = slices.Insert(h.completions, 0, c)
}

// completed lets go of a completion that is done.
func (h *growHeal) completed(c *healCompletion) {
	defer h.cfg.watch.poke()
	freed := false
	defer func() {
		if freed {
			h.wakeWorkers()
		}
	}()
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	delete(h.completing, c)
	h.unreserve(c)
	freed = h.freeAwaited(c.posts)
}

// reserve has a detected completion of the batch form, which waits for its
// postings, hold them: no new block of a seed takes one of them (taken) until
// it takes them itself (claimCompletion), or lets them go because what was
// found of it is found again (requeueCompletion, forgetCompleting). In
// today's form it holds nothing. The caller holds pickMu.
func (h *growHeal) reserve(c *healCompletion) {
	if c.reserving || !h.cfg.completesByBatch() {
		return
	}
	if h.reserved == nil {
		h.reserved = make(map[uint32]int32)
	}
	c.reserving = true
	for _, p := range c.posts {
		h.reserved[p]++
	}
}

// unreserve lets go of what a completion holds, if anything. The caller
// holds pickMu.
func (h *growHeal) unreserve(c *healCompletion) {
	if !c.reserving {
		return
	}
	c.reserving = false
	for _, p := range c.posts {
		if n := h.reserved[p] - 1; n > 0 {
			h.reserved[p] = n
		} else {
			delete(h.reserved, p)
		}
	}
}

// taken tells whether a new block of a seed may not take posting q: it is in
// a block in flight, or held for a completion that waits for it. The caller
// holds pickMu.
func (h *growHeal) taken(q uint32) bool {
	if _, busy := h.busy[q]; busy {
		return true
	}
	_, held := h.reserved[q]
	return held
}

// anyTaken tells whether one of the postings is taken. The caller holds
// pickMu.
func (h *growHeal) anyTaken(posts []uint32) bool {
	for _, q := range posts {
		if h.taken(q) {
			return true
		}
	}
	return false
}

// healMissing returns, of the nearest postings of a vector, those missing:
// not its own posting nor the one that settled, live, and not crossed with.
func healMissing(nearest []uint64, own, settled uint32, live func(q uint32) bool, crossed func(q uint32) bool,
	into []uint32,
) []uint32 {
	for _, e := range nearest {
		q := uint32(e)
		if q == own || q == settled || !live(q) || crossed(q) || slices.Contains(into, q) {
			continue
		}
		into = append(into, q)
	}
	return into
}

// healReach returns, of the nearest postings of a vector, those whose members
// a badly covered vector ranks with the rule of the batch: every one that is
// live, crossed or not, but its own posting, each once.
func healReach(nearest []uint64, own uint32, live func(q uint32) bool, into []uint32) []uint32 {
	for _, e := range nearest {
		q := uint32(e)
		if q == own || !live(q) || slices.Contains(into, q) {
			continue
		}
		into = append(into, q)
	}
	return into
}

// detectSome checks up to the given number of the vectors of a completion
// that are not checked yet, and tells whether all are: its exact vector,
// kept or read, the nearest postings the centroid graph gives it, and those
// missing; with the rule of the batch, for one that is badly covered, its
// reach too. The caller holds what a search holds; the byte of a vector, which
// may be in a block being applied, is read under the lock of the healing.
func (b *healBlock) detectSome(ctx context.Context, vectors int) (done bool, err error) {
	h := b.h
	g := h.g
	c := b.task
	clock := time.Now()
	defer func() { b.stats.LoadTime += time.Since(clock) }()
	postingOf := g.st.side.postingOf
	live := func(q uint32) bool { return int(q) < len(g.retired) && !g.retired[q] }
	for ; vectors > 0 && c.checked < len(c.docs); vectors-- {
		at := c.checked
		c.checked++
		docID := c.docs[at]
		if !g.holds(uint64(docID)) || h.stateOf(uint64(docID), b.clock)&healRecentBit != 0 {
			// It was marked deleted, or the doc id is another vector's, which
			// arrived since.
			continue
		}
		if c.vecs[at] == nil {
			b.clock.lap(healComputeHeld)
			_, vector, err := g.exact(uint64(docID), nil, nil)
			b.clock.lap(healStoreVectors)
			if err != nil {
				return false, err
			}
			b.stats.VectorsRead.add(1, 4*len(vector))
			b.stats.VectorReadsDetect.add(1, 4*len(vector))
			b.stats.CompleteVectorReads.add(1, 4*len(vector))
			c.vecs[at] = vector
		}
		nearest, err := g.st.centroids.nearest(ctx, c.vecs[at], h.cfg.completeNearest)
		if err != nil {
			return false, errors.Wrapf(err, "the nearest postings of doc %d", docID)
		}
		b.stats.CompleteGraph++
		b.stats.CompleteChecked++
		own := postingOf[docID]
		missing := healMissing(nearest, own, c.p, live, func(q uint32) bool { return h.crossedIn(c.crossed, q) }, nil)
		if len(missing) < h.cfg.completeMissing {
			continue
		}
		b.stats.CompleteBad++
		h.markBad(docID)
		if h.cfg.completesByBatch() {
			// The rule of the batch: the members of its nearest postings,
			// crossed or not, but its own.
			reach, err := g.st.centroids.nearest(ctx, c.vecs[at], h.cfg.completeReach)
			if err != nil {
				return false, errors.Wrapf(err, "the %d nearest postings of doc %d", h.cfg.completeReach, docID)
			}
			b.stats.CompleteReachGraph++
			missing = healReach(reach, own, live, missing[:0])
		}
		c.bad = append(c.bad, int32(at))
		c.missing = append(c.missing, missing)
		if !slices.Contains(c.posts, own) {
			c.posts = append(c.posts, own)
		}
	}
	if c.checked < len(c.docs) {
		return false, nil
	}
	// The postings of the badly covered first, then those they rank.
	for _, missing := range c.missing {
		for _, q := range missing {
			if !slices.Contains(c.posts, q) {
				c.posts = append(c.posts, q)
			}
		}
	}
	c.detected = true
	return true, nil
}

// prepareCompletion tells who ranks in the block of a completion, once it is
// loaded, and whom: every badly covered vector that is still old and in its
// posting ranks the members of the postings missing for it. It asks for its
// exact vector, unless the completion kept it, and for its list with its
// distances. It reads nothing of the index.
func (b *healBlock) prepareCompletion() {
	c := b.task
	placeOf := make(map[uint32]int, len(b.posts))
	for j, p := range b.posts {
		placeOf[p] = j
	}
	b.scanStart = append(b.scanStart[:0], 0)
	b.scanPosts = b.scanPosts[:0]
	for i, at := range c.bad {
		docID := c.docs[at]
		la := int32(-1)
		for place := range b.doc {
			if b.doc[place] == docID {
				la = int32(place)
				break
			}
		}
		if la < 0 || b.flag[la]&(healIsGone|healIsRecent) != 0 {
			continue
		}
		b.flag[la] |= healRanks
		b.rankers = append(b.rankers, la)
		b.stats.CompleteRanked++
		for _, q := range c.missing[i] {
			if j, found := placeOf[q]; found {
				b.scanPosts = append(b.scanPosts, uint16(j))
			}
		}
		b.scanStart = append(b.scanStart, int32(len(b.scanPosts)))
		if vector := c.vecs[at]; vector != nil && b.vecAt[la] < 0 {
			at := len(b.vectors)
			b.vectors = append(b.vectors, vector...)
			b.vecAt[la] = int32(at)
			b.flag[la] |= healWantsVector
		}
		if est := c.ests[at]; est != nil {
			b.est[la] = est
		}
		if b.kernel.vectors() || b.est[la] == nil {
			b.wantVector(la)
		}
		b.wantList(la)
	}
}

// offerCompletion compares every badly covered vector exactly with each
// candidate it kept, and offers every pair to the lists of the two: the
// completed vector as an old one, which only improves its edges; a candidate
// that is old as an inverse edge; one that is recent and entered a crossing
// to its list, which takes as many as a list holds; and one still on its
// provisional list takes none. It reads nothing of the index.
func (b *healBlock) offerCompletion() error {
	clock := time.Now()
	defer func() { b.stats.OfferTime += time.Since(clock) }()
	hook := b.h.cfg.onComplete
	var (
		scanned, keptIDs []uint32
		keptDists        []float32
	)
	for r, la := range b.rankers {
		vector := b.vector(la)
		if hook != nil {
			scanned, keptIDs, keptDists = scanned[:0], keptIDs[:0], keptDists[:0]
			for _, t := range b.scanPosts[b.scanStart[r]:b.scanStart[r+1]] {
				scanned = append(scanned, b.posts[t])
			}
		}
		for _, lb := range b.kept[b.keptStart[r]:b.keptStart[r+1]] {
			dist, err := b.provider.SingleDist(vector, b.vector(lb))
			if err != nil {
				return errors.Wrapf(err, "the distance from doc %d to doc %d", b.doc[la], b.doc[lb])
			}
			if hook != nil {
				keptIDs, keptDists = append(keptIDs, b.doc[lb]), append(keptDists, dist)
			}
			b.stats.ExactDistances++
			b.stats.CompleteExact++
			for _, pair := range [2][2]int32{{la, lb}, {lb, la}} {
				to, from := pair[0], pair[1]
				work := b.work[to]
				if work == nil {
					continue
				}
				filled := work.filled
				if work.offer(b.doc[from], dist, b.limit) {
					b.stats.CompleteEntered++
					b.stats.Entered++
					if b.flag[to]&healIsRecent != 0 {
						b.stats.EnteredRecent++
					} else {
						b.stats.EnteredOld++
						b.stats.HolesFilled += int64(work.filled - filled)
					}
				}
			}
		}
		if hook != nil {
			hook(b.doc[la], scanned, keptIDs, keptDists)
		}
	}
	return nil
}
