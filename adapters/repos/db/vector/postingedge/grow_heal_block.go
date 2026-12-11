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
	"math/bits"
	"slices"
	"time"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// The blocks of the healing (grow_heal.go, block-healing-design.md): a block
// is a set of postings, who of their members ranks, and whom each of those
// ranks. Every vector that ranks orders the members it is given with the
// kernel, keeps the best, compares them exactly, and every pair compared is
// offered to the lists of both: a recent vector keeps the nearest of
// everything offered to it, an old one takes the offer as an inverse edge,
// and a list with holes takes it anyway.
//
// This file has what every kind of block shares, its steps and its apply, and
// the blocks the centroids choose: a seed, the open posting with the most
// recent vectors, and its nearest postings it has not crossed with yet, with
// the recent vectors ranking. The blocks a search chooses are in
// grow_heal_demand.go.
//
// A block goes by steps, so that whoever drives it holds the index only
// while the block reads it, and never for long (run): it is picked, loaded a
// few postings at a time, reads the exact vectors it needs a few hundred at a
// time, ranks and offers over its own copies with nothing held, and is
// applied in one step of the index. Whatever changes the index meanwhile in a
// way that matters to it shows in the counts of the index, and the block is
// then dropped (stale, marked), to be picked again as the index is.

const (
	// healLoadStep is how many postings a block loads in one hold of the
	// index, and healReadStep how many exact vectors, or lists of distances,
	// it reads in one.
	healLoadStep = 4
	healReadStep = 256
	// healPickTries is how many seeds a pick looks at when the ones before
	// have to wait for a block in flight.
	healPickTries = 8
	// healNearFirst is how many of its nearest postings an open posting first
	// asks the centroid graph for, at least, and healNearAsks how many times a
	// pick asks for twice as many.
	healNearFirst = 16
	healNearAsks  = 8
	// healLineage bounds the walk from a posting up the postings it was split
	// from.
	healLineage = 64
)

// What a block knows of a member, besides its byte.
const (
	// healIsRecent tells a recent vector, healIsGone one that is marked
	// deleted, which neither ranks nor is ranked, and healIsFirst a recent
	// vector that enters its first crossing here.
	healIsRecent = 1 << iota
	healIsGone
	healIsFirst
	// healRanks tells a vector that ranks in the block, and healIsBad one of
	// them that is old and badly connected.
	healRanks
	healIsBad
	// healWantsVector and healWantsList tell that its exact vector, or its
	// list with its distances, is asked for already.
	healWantsVector
	healWantsList
)

// healKind is who chose a block.
type healKind uint8

const (
	// healByCentroid is a block of a seed, its postings chosen by the
	// centroid graph or, in the form that worked, by votes.
	healByCentroid healKind = iota
	healByQuery
	healByOwn
	// healByCompletion is the block of the completion of the badly covered
	// vectors of a posting that settled (grow_heal_complete.go).
	healByCompletion
)

// healPair is a pair of postings a block of the centroids crosses, by their
// places in the block.
type healPair struct {
	a, b uint16
}

// healBlock is a block in flight, and the working memory of its crossing.
type healBlock struct {
	h    *growHeal
	kind healKind
	// seq and removed are the counts of the index when the block was picked
	// (growIndex.seq, growIndex.removedSeq), and what follows what the
	// crossing reads of the index, taken then: it runs with nothing held.
	seq, removed uint64
	scan         codec
	provider     distancer.Provider
	kernel       healKernel
	words, dims  int
	limit, keep  int

	// posts are its postings, the seed first in a block of the centroids,
	// change the change each had when the block was picked, 0 for one that
	// was not open, and loaded how many of them are loaded.
	posts  []uint32
	change []uint64
	loaded int
	// size is how many postings a block of the centroids, or of the votes,
	// may have, its seed with them: what the healing had when the block was
	// picked (growHeal.blockPostings), read once, so that a change of the
	// class in the middle of a pick leaves the block whole at the size it
	// was picked with, and the next one at the new size.
	size int
	// own is the recent vector whose search chose the block, if hasOwn.
	own    uint32
	hasOwn bool
	// Of a block of the centroids: cross has, by posting, a bit for each
	// posting it is crossed with in the block, self a bit for each posting
	// that crosses with itself, pairs the pairs, those of the seed first, and
	// seedPairs how many are of the seed.
	cross     []uint32
	self      uint32
	pairs     []healPair
	seedPairs int

	// The members, by place: those of posting j are start[j] to start[j+1].
	// doc is the doc id of each, post the place of its posting, flag what the
	// block knows of it, state its byte, and its scan code and its list of
	// edges as the index holds them are in codes and edges.
	start     []int32
	doc       []uint32
	post      []uint16
	flag      []uint8
	state     []uint8
	codes     []uint64
	edgeStart []uint32
	edges     []uint32
	// cand is, for a recent vector, the copy of its nearest the crossing
	// offers to; work, for an old one that may take an offer, the copy of its
	// list; took, how many entries the list of each took in the crossing.
	cand []*healList
	work []*healOld
	took []uint16
	// active is the places writeHeld acts on, recent or with a list copy, in
	// place order (findActive).
	active []int32
	// vectors has the exact vectors read, one after another, and vecAt where
	// that of each member starts, -1 for one not read.
	vecAt   []int32
	vectors []float32
	// wantVectors and wantLists are the members whose exact vector, and whose
	// list with its distances, the crossing asked for, and vectorsRead and
	// listsRead how many of them are read.
	wantVectors []int32
	wantLists   []int32
	vectorsRead int
	listsRead   int
	// rankers are the members that rank, and kept the candidates each kept,
	// those of ranker r from keptStart[r] to keptStart[r+1].
	rankers   []int32
	keptStart []int32
	kept      []int32
	// entered counts, in a block of the centroids, the entries that went into
	// the lists of the members of a posting with a vector of another: by the
	// place of the first times the postings of the block, plus that of the
	// second.
	entered []int32

	// Crossing by code (decide, offerByCode, flush): dep is, for a recent
	// vector, the copy of its deposit the crossing offers to; keptDist the
	// distance by code of every candidate kept; est the estimator of a vector
	// that ranks, kept or made here, and estVec the copy of the vector one
	// made here is made over. settling tells that the seed settles by this
	// block; flushed has then, for each of its recent vectors, its list read
	// exactly from its deposit. extraIDs are the vectors outside the block
	// whose exact vector its settling reads, extraAt where each is in
	// vectors, and extrasRead how many are read. memberAt is the place of
	// every member, by doc id.
	dep        []*healDeposit
	keptDist   []float32
	est        []codeEstimator
	estVec     [][]float32
	settling   bool
	flushed    []*healList
	extraIDs   []uint32
	extraAt    map[uint32]int32
	extrasRead int
	memberAt   map[uint32]int32

	// The votes of the seed (grow_heal_votes.go), while the block is its seed
	// alone (voting): voters are its recent vectors, voteRows the postings of
	// the old vectors of their first hop, voteRead how many of their rows are
	// read, voteWanted the lists of those vectors once read, voteSeen the
	// postings asked for, and voteCounts and voteTouched the votes. waited
	// tells that the block its votes chose had a posting in a block in
	// flight, and gone that the seed was not open any more. votesKept tells
	// that the block is made of the votes the seed has (votesHold), which
	// are not counted again, and voteChange is the change the seed had at
	// the pick, which its votes are of.
	voting      bool
	voteStarted bool
	votesKept   bool
	voteChange  uint64
	voteDeletes uint64
	waited      bool
	gone        bool
	voters      []uint32
	voteRows    []uint32
	voteRead    int
	voteWanted  map[uint32][]uint32
	voteSeen    map[uint32]struct{}
	voteCounts  map[uint32]uint32
	voteTouched []uint32

	// task is the completion of a block of a completion, and scanStart and
	// scanPosts the postings each vector that ranks ranks the members of:
	// those of ranker r are scanPosts[scanStart[r]:scanStart[r+1]].
	task      *healCompletion
	scanStart []int32
	scanPosts []uint16

	stats growHealStats
	dp    diskPosting
	raw   []byte
	top   topK
	// requeuedOnly tells a block of a seed, applied, whose recent vectors were
	// all made recent again by a merge (countRequeued).
	requeuedOnly bool

	// What the fast path keeps from block to block (grow_heal_kept.go), off
	// with healConfig.noFastPath: memberTable and extraTable are memberAt and
	// extraAt; voteWantAt, voteSpans and voteArena are voteWanted, voteSeenAt
	// voteSeen and voteCount voteCounts, by posting; olds are the copies of
	// the old lists (work), the first oldN of them in use; distBuf has the
	// distances of a list read last; depOwn tells, by member, that its
	// deposit is the block's own copy, not the one the healing keeps; takes
	// is decide's, by member; rankAt and distAt are compose's, by posting.
	memberTable healIDTable
	extraTable  healIDTable
	voteWantAt  healIDTable
	voteSpans   []healSpan
	voteArena   []uint32
	voteSeenAt  healStamped[struct{}]
	voteCount   []uint32
	olds        []*healOld
	oldN        int
	distBuf     []float32
	depOwn      []bool
	takes       []bool
	rankAt      healStamped[int32]
	distAt      healStamped[float32]

	// The rows it reads next with no lock of the index held
	// (grow_heal_prefetch.go): the first preN of pre, which keeps its
	// buffers from block to block. withMembers is growMeta.RowsWithMembers,
	// noted under the lock for those reads.
	pre         []healPre
	preN        int
	withMembers bool
	// stripes are the locks of its postings, which its apply holds next to
	// the searches (grow_heal_locks.go).
	stripes []uint32
	// writes, written and marks are what its apply writes in its step, worked
	// out before it with the lock of the healing held (growHeal.change): the
	// lists of its members that change, the postings whose lists those are,
	// and the bytes of the healing that change (growHeal.set).
	writes  []healListWrite
	written []uint32
	marks   []healMark

	// clock is the clock of whoever crosses the block, nil when the healing
	// is not timed (grow_heal_timing.go), and readFor what the exact vectors
	// readSome reads next are for (healReadFor).
	clock   *healClock
	readFor healReadFor
}

// healReadFor is what the exact vectors a block reads are for: its counts
// of them by what for.
type healReadFor uint8

const (
	// healReadToRank are the vectors of those that rank, read before they
	// rank; healReadToOffer those read once they ranked, for the exact
	// comparisons of the offers; healReadToFlush those of a seed that
	// settles and of its deposits.
	healReadToRank healReadFor = iota
	healReadToOffer
	healReadToFlush
)

// vectorReads returns the count of the exact vectors read for what readFor
// tells.
func (b *healBlock) vectorReads() *growIO {
	switch b.readFor {
	case healReadToOffer:
		return &b.stats.VectorReadsOffer
	case healReadToFlush:
		return &b.stats.VectorReadsFlush
	default:
		return &b.stats.VectorReadsRank
	}
}

// aborted counts the block as dropped, by its kind, and whether it was at
// its apply.
func (b *healBlock) aborted(atApply bool) {
	b.stats.BlocksAborted++
	switch b.kind {
	case healByCentroid:
		b.stats.AbortedSeedBlocks++
	case healByCompletion:
		b.stats.AbortedCompletions++
	case healByQuery, healByOwn:
	}
	if atApply {
		b.stats.AbortedAtApply++
	}
}

// reset empties the block for another crossing.
func (b *healBlock) reset() {
	b.posts, b.change, b.loaded, b.size = b.posts[:0], b.change[:0], 0, 0
	b.own, b.hasOwn = 0, false
	b.cross, b.self, b.pairs, b.seedPairs = b.cross[:0], 0, b.pairs[:0], 0
	b.start = append(b.start[:0], 0)
	b.doc, b.post, b.flag, b.state = b.doc[:0], b.post[:0], b.flag[:0], b.state[:0]
	b.codes, b.edges = b.codes[:0], b.edges[:0]
	b.edgeStart = append(b.edgeStart[:0], 0)
	clear(b.cand)
	clear(b.work)
	b.cand, b.work, b.took = b.cand[:0], b.work[:0], b.took[:0]
	b.active = b.active[:0]
	b.vecAt, b.vectors = b.vecAt[:0], b.vectors[:0]
	b.wantVectors, b.wantLists, b.vectorsRead, b.listsRead = b.wantVectors[:0], b.wantLists[:0], 0, 0
	b.rankers, b.keptStart, b.kept = b.rankers[:0], b.keptStart[:0], b.kept[:0]
	b.entered = b.entered[:0]
	clear(b.dep)
	clear(b.est)
	clear(b.estVec)
	clear(b.flushed)
	b.dep, b.keptDist, b.est, b.estVec, b.flushed = b.dep[:0], b.keptDist[:0], b.est[:0], b.estVec[:0], b.flushed[:0]
	b.settling = false
	b.extraIDs, b.extrasRead = b.extraIDs[:0], 0
	b.memberTable.reset()
	b.extraTable.reset()
	b.voteResetWanted()
	b.voteSeenAt.reset(0)
	for _, q := range b.voteTouched {
		if int(q) < len(b.voteCount) {
			b.voteCount[q] = 0
		}
	}
	for i := range b.oldN {
		b.olds[i].list, b.olds[i].dists = b.olds[i].list[:0], b.olds[i].dists[:0]
	}
	b.oldN = 0
	b.depOwn, b.takes = b.depOwn[:0], b.takes[:0]
	if b.extraAt == nil {
		b.extraAt, b.memberAt = make(map[uint32]int32), make(map[uint32]int32)
		b.voteWanted, b.voteSeen = make(map[uint32][]uint32), make(map[uint32]struct{})
		b.voteCounts = make(map[uint32]uint32)
	}
	clear(b.extraAt)
	clear(b.memberAt)
	b.voting, b.voteStarted, b.votesKept, b.waited, b.gone = false, false, false, false, false
	b.voters, b.voteRows, b.voteRead, b.voteTouched = b.voters[:0], b.voteRows[:0], 0, b.voteTouched[:0]
	clear(b.voteWanted)
	clear(b.voteSeen)
	clear(b.voteCounts)
	b.task = nil
	b.scanStart, b.scanPosts = b.scanStart[:0], b.scanPosts[:0]
	b.stats = growHealStats{}
	b.requeuedOnly = false
	clear(b.writes)
	b.writes, b.written, b.marks = b.writes[:0], b.written[:0], b.marks[:0]
	b.clock, b.readFor = nil, healReadToRank
	b.preN = 0
}

// newBlock returns an empty block of the given kind, with what its crossing
// reads of the index as it is now. The caller holds what a search holds.
func (h *growHeal) newBlock(kind healKind) *healBlock {
	g := h.g
	b := h.takeBlock()
	b.h = h
	b.reset()
	b.kind = kind
	b.seq, b.removed = g.seqNow(), g.removedSeq
	b.scan, b.provider, b.kernel = scanCodec(g.st), g.provider, h.cfg.kernel
	b.words, b.dims, b.limit = g.meta.ScanCodeWords, g.meta.Dims, g.meta.Neighbors
	b.withMembers = g.meta.RowsWithMembers
	b.keep = h.cfg.keep
	switch {
	case kind == healByQuery || kind == healByOwn:
		b.keep = h.cfg.demandKeep
	case kind == healByCompletion && h.cfg.completesByBatch():
		// The rule of the batch keeps its own number by code (64).
		b.keep = h.cfg.completeKeep
	}
	return b
}

// byCode tells whether the block crosses by code: a block of a seed of an
// index whose recent vectors have deposits.
func (b *healBlock) byCode() bool {
	return b.kind == healByCentroid && b.h.cfg.byCode()
}

// code returns the scan code of a member.
func (b *healBlock) code(place int32) []uint64 {
	return b.codes[int(place)*b.words : (int(place)+1)*b.words]
}

// list returns the edges of a member as the index held them when it was
// loaded.
func (b *healBlock) list(place int32) []uint32 {
	return b.edges[b.edgeStart[place]:b.edgeStart[place+1]]
}

// vector returns the exact vector of a member that was read.
func (b *healBlock) vector(place int32) []float32 {
	at := int(b.vecAt[place])
	return b.vectors[at : at+b.dims]
}

// wantVector asks for the exact vector of a member, once.
func (b *healBlock) wantVector(place int32) {
	if b.flag[place]&healWantsVector == 0 {
		b.flag[place] |= healWantsVector
		b.wantVectors = append(b.wantVectors, place)
	}
}

// wantList asks for the list of an old member with its distances, once.
func (b *healBlock) wantList(place int32) {
	if b.flag[place]&healWantsList == 0 {
		b.flag[place] |= healWantsList
		b.wantLists = append(b.wantLists, place)
	}
}

// bestSeed returns the open posting that is the seed of the next block by
// the policy, among those that are not taken (in no block in flight, nor
// held for a completion that waits for it), not parked (parked) and not among
// the given ones, and what is kept of it: nil if there is none. The caller
// holds pickMu, and the lock of the healing for reading: the apply of a block
// changes the open postings next to it.
func (h *growHeal) bestSeed(waiting []uint32) (uint32, *healPosting) {
	var (
		best   uint32
		bestHP *healPosting
	)
	for p, hp := range h.postings {
		if hp.recent <= 0 || slices.Contains(waiting, p) {
			continue
		}
		if h.taken(p) || h.parked(hp) {
			continue
		}
		if bestHP == nil || h.seedBefore(p, hp, best, bestHP) {
			best, bestHP = p, hp
		}
	}
	return best, bestHP
}

// seedBefore tells whether open posting p goes before open posting q as the
// seed of a block: one that holds vectors a merge made recent again goes
// first, and then the policy. Those vectors came into the backlog with no
// wait, ahead of every arrival the brake holds; with the ingest at B, a
// posting with one of them and few other recent vectors would otherwise wait
// behind the postings the arrivals keep filling (the user's order of 3
// December: they go first, and then the new arrivals).
func (h *growHeal) seedBefore(p uint32, a *healPosting, q uint32, b *healPosting) bool {
	if (a.kept > 0) != (b.kept > 0) {
		return a.kept > 0
	}
	return h.cfg.seed.before(p, a, q, b)
}

// crossedWith tells whether an open posting has crossed with posting q since
// its last change: with q itself, or with a posting q was split from, whose
// members q's were then.
func (h *growHeal) crossedWith(hp *healPosting, q uint32) bool {
	return h.crossedIn(hp.crossed, q)
}

// crossedIn tells whether posting q, or a posting it was split from, is among
// the given ones, in order.
func (h *growHeal) crossedIn(crossed []uint32, q uint32) bool {
	for range healLineage {
		if _, found := slices.BinarySearch(crossed, q); found {
			return true
		}
		parent, born := h.parentOf(q)
		if !born {
			return false
		}
		q = parent
	}
	return false
}

// nextOf returns the next postings open posting p crosses with: of its
// nearest by the centroid graph, nearest first, the first k it has not
// crossed with since its last change, and that are not among exclude. taken
// tells that one of them is taken (growHeal.taken); with loose those are
// passed over instead. The nearest of a posting are kept with it, and asked
// of the graph again, twice as many, when they run out, or when one of them
// was retired since. The caller holds what a search holds, pickMu, and the
// lock of the healing for reading.
func (h *growHeal) nextOf(ctx context.Context, p uint32, hp *healPosting, k int, exclude []uint32,
	stats *growHealStats,
) (next []uint32, taken bool, err error) {
	return h.nextOfAsking(ctx, p, hp, k, exclude, stats, nil)
}

// healNearQuery is a question to the centroid graph that nextOfAsking was told
// not to ask with pickMu held: the nearest postings of posting p, as many as
// limit, for hp as it was at nearSeq. compose asks it with pickMu released
// (askNear) and starts again.
type healNearQuery struct {
	p       uint32
	hp      *healPosting
	limit   int
	nearSeq uint64
}

// errHealNearQuery is nextOfAsking telling that it needs the answer of the
// centroid graph to a healNearQuery.
var errHealNearQuery = errors.New("the nearest postings of a posting are needed from the centroid graph")

// nextOfAsking is nextOf, but with ask not nil it does not ask the centroid
// graph itself: it fills ask with the question and fails with
// errHealNearQuery. The caller holds what a search holds, and pickMu.
func (h *growHeal) nextOfAsking(ctx context.Context, p uint32, hp *healPosting, k int, exclude []uint32,
	stats *growHealStats, ask *healNearQuery,
) (next []uint32, taken bool, err error) {
	g := h.g
	if len(hp.crossed) >= h.cfg.maxPairs || k <= 0 {
		return nil, false, nil
	}
	for asks := 0; ; asks++ {
		next, taken = next[:0], false
		gone := false
		for _, q := range hp.near {
			if q == p || slices.Contains(exclude, q) {
				continue
			}
			if int(q) >= len(g.retired) || g.retired[q] {
				gone = true
				continue
			}
			if h.crossedWith(hp, q) {
				continue
			}
			if h.taken(q) {
				if h.cfg.loose {
					continue
				}
				taken = true
			}
			if next = append(next, q); len(next) == k {
				return next, taken, nil
			}
		}
		if (hp.whole && !gone) || asks >= healNearAsks {
			return next, taken, nil
		}
		limit := hp.asked
		if !gone || limit == 0 {
			limit = max(2*limit, 2*(k+1), healNearFirst)
		}
		if ask != nil {
			*ask = healNearQuery{p: p, hp: hp, limit: limit, nearSeq: hp.nearSeq}
			return nil, false, errHealNearQuery
		}
		ids, err := h.nearPostings(ctx, p, limit)
		if err != nil {
			return nil, false, err
		}
		stats.GraphQueries++
		hp.setNear(ids, limit)
	}
}

// nearPostings asks the centroid graph for the limit nearest postings of
// posting p. The caller holds what a search holds; pickMu or not.
func (h *growHeal) nearPostings(ctx context.Context, p uint32, limit int) ([]uint64, error) {
	centroid, err := h.centroidOf(p)
	if err != nil {
		return nil, errors.Wrapf(err, "the centroid of posting %d", p)
	}
	// A copy: the graph may normalize its query in place, and the decoded
	// centroid is shared (centroidOf).
	ids, err := h.g.st.centroids.nearest(ctx, slices.Clone(centroid), limit)
	if err != nil {
		return nil, errors.Wrapf(err, "the nearest postings of %d", p)
	}
	return ids, nil
}

// setNear keeps what the centroid graph answered for the limit nearest
// postings of the posting. The caller holds pickMu.
func (hp *healPosting) setNear(ids []uint64, limit int) {
	hp.near = hp.near[:0]
	for _, id := range ids {
		hp.near = append(hp.near, uint32(id))
	}
	hp.asked, hp.whole = limit, len(ids) < limit
	hp.nearSeq++
}

// askNear asks the centroid graph the question of a healNearQuery with
// pickMu released, and keeps the answer if the posting is still the one asked
// for and its nearest have not been set since; otherwise the next try asks
// again. The caller holds what a search holds, and not pickMu.
func (h *growHeal) askNear(ctx context.Context, ask healNearQuery, stats *growHealStats) error {
	ids, err := h.nearPostings(ctx, ask.p, ask.limit)
	if err != nil {
		return err
	}
	stats.GraphQueries++
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	// The open postings, under the lock of the healing (grow_heal_locks.go).
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.postings[ask.p] == ask.hp && ask.hp.nearSeq == ask.nearSeq {
		ask.hp.setNear(ids, ask.limit)
	}
	return nil
}

// pick returns the next block of the centroids, with its postings taken, or
// nil if no open posting can be the seed of one now: there is none, or each
// waits for a block in flight. The seed is the first open posting by the
// policy, and its block the seed and the next postings it crosses with. The
// caller holds what a search holds; the pick holds pickMu, and the lock of
// the healing for reading.
func (h *growHeal) pick(ctx context.Context, timed *healClock) (*healBlock, error) {
	if h.cfg.noCentroidBlocks || !h.anyOpen() {
		return nil, nil
	}
	clock := time.Now()
	var stats growHealStats
	timed.lap(healComputeHeld)
	h.pickMu.Lock()
	timed.lap(healWaitPick)
	h.mu.RLock()
	timed.lap(healWaitHealMu)
	defer func() {
		h.mu.RUnlock()
		h.pickMu.Unlock()
		stats.PickTime = time.Since(clock)
		timed.lap(healComputeHeld)
		h.statsMu.Lock()
		timed.lap(healWaitStats)
		h.stats.add(&stats)
		h.statsMu.Unlock()
	}()
	var waiting []uint32
	size := h.blockSize()
	for range healPickTries {
		seed, hp := h.bestSeed(waiting)
		if hp == nil {
			return nil, nil
		}
		next, taken, err := h.nextOf(ctx, seed, hp, size-1, nil, &stats)
		if err != nil {
			return nil, err
		}
		if taken {
			// One of the postings of its block is in a block in flight: it
			// waits, and the next seed is looked at.
			waiting = append(waiting, seed)
			continue
		}
		b := h.newBlock(healByCentroid)
		b.size = size
		b.posts = append(append(b.posts, seed), next...)
		if err := h.pairsOf(ctx, b, &stats); err != nil {
			h.putBlock(b)
			return nil, err
		}
		for _, p := range b.posts {
			h.busy[p] = struct{}{}
		}
		if hook := h.cfg.formed; hook != nil {
			hook(b.size, b.posts)
		}
		stats.SeedPicks++
		return b, nil
	}
	return nil, nil
}

// pairsOf tells what a block of the centroids crosses. Every posting is
// crossed with the seed; with itself, in the first block it is in since its
// last change, if it has recent vectors; and with another that is not the
// seed only when one of the two is open and the other is among the next
// postings it would cross with. The caller holds what a search holds, pickMu,
// and the lock of the healing for reading.
func (h *growHeal) pairsOf(ctx context.Context, b *healBlock, stats *growHealStats) error {
	n := len(b.posts)
	k := b.size - 1
	b.cross = resized(b.cross, n)
	clear(b.cross)
	b.change = resized(b.change, n)
	var (
		open  [maxHealBlock]*healPosting
		nexts [maxHealBlock][]uint32
		asked [maxHealBlock]bool
	)
	for j, p := range b.posts {
		b.change[j] = 0
		if hp := h.postings[p]; hp != nil && hp.recent > 0 {
			open[j], b.change[j] = hp, hp.change
			if !hp.self {
				b.self |= 1 << uint(j)
			}
		}
	}
	for j := 1; j < n; j++ {
		b.pairs = append(b.pairs, healPair{a: 0, b: uint16(j)})
		b.cross[0] |= 1 << uint(j)
		b.cross[j] |= 1
	}
	b.seedPairs = n - 1
	among := func(j int, q uint32) (bool, error) {
		if open[j] == nil {
			return false, nil
		}
		if !asked[j] {
			next, _, err := h.nextOf(ctx, b.posts[j], open[j], k, nil, stats)
			if err != nil {
				return false, err
			}
			nexts[j], asked[j] = next, true
		}
		return slices.Contains(nexts[j], q), nil
	}
	for a := 1; a < n; a++ {
		for c := a + 1; c < n; c++ {
			near, err := among(a, b.posts[c])
			if err == nil && !near {
				near, err = among(c, b.posts[a])
			}
			if err != nil {
				return err
			}
			if !near {
				continue
			}
			b.pairs = append(b.pairs, healPair{a: uint16(a), b: uint16(c)})
			b.cross[a] |= 1 << uint(c)
			b.cross[c] |= 1 << uint(a)
		}
	}
	return nil
}

// stale tells whether the index changed since the block was picked in a way
// that takes the ground from under it: a vector left the index, one of its
// postings was retired, or a list of one of them was written; or, of a block
// of a completion, the completion was emptied to be found again
// (forgetCompleting). The caller holds what a search holds.
func (b *healBlock) stale() bool {
	g := b.h.g
	if b.voting {
		// A seed alone, whose votes are being counted: its block is not made
		// yet, and what the votes read is only a guide.
		seed := b.posts[0]
		return int(seed) >= len(g.retired) || g.retired[seed]
	}
	if g.removedSeq != b.removed || (b.task != nil && !b.task.detected) {
		return true
	}
	for _, p := range b.posts {
		if int(p) >= len(g.retired) || g.retired[p] || g.listSeq[p] > b.seq {
			return true
		}
	}
	return false
}

// marked tells whether a member of the block was marked deleted since it was
// loaded: the crossing may have offered it. The caller holds what a search
// holds.
func (b *healBlock) marked() bool {
	g := b.h.g
	for place, docID := range b.doc {
		if (b.flag[place]&healIsGone != 0) == g.holds(uint64(docID)) {
			return true
		}
	}
	return false
}

// fromDisk builds the nearest of a recent vector again from the list the
// index holds of it, with the distances stored with it: what is left of them
// once a vector that left the index, and whose doc id may have been given
// again, can be among those kept in memory.
func (b *healBlock) fromDisk(p uint32, docID uint64, list []uint32) (*healList, error) {
	g := b.h.g
	dists, read, err := b.distsOf(p, docID)
	if err != nil {
		return nil, err
	}
	if len(dists) != len(list) {
		return nil, errors.Errorf("doc %d has %d edges and %d distances", docID, len(list), len(dists))
	}
	if read > 0 {
		b.stats.DistsRead.add(1, read)
	}
	cand := &healList{ids: make([]uint32, 0, b.limit), dists: make([]float32, 0, b.limit), seq: g.removedSeq}
	for i, endpoint := range list {
		cand.offer(endpoint, dists[i], b.limit)
	}
	return cand, nil
}

// loadSome loads up to the given number of the postings of the block that
// are not loaded yet, and tells whether all are: the two rows of each, and of
// every member a copy of what the crossing reads of it. The rows of a posting
// the block read with no lock held are taken if they are still those of the
// index (prefetched), with what waits in memory over them; the others are
// read here, all of them with the posting locked (loadRows). The caller holds
// what a search holds. What the healing keeps of a recent member is looked up
// under its lock: the block's postings are its own, and only its apply writes
// them and what the healing keeps of their members, but the apply of another
// block changes the map that holds it.
func (b *healBlock) loadSome(postings int) (done bool, err error) {
	h := b.h
	g := h.g
	clock := time.Now()
	defer func() { b.stats.LoadTime += time.Since(clock) }()
	for ; postings > 0 && b.loaded < len(b.posts); postings-- {
		j, p := b.loaded, b.posts[b.loaded]
		b.clock.lap(healComputeHeld)
		dp, codes, membersRead, err := b.loadRows(p)
		if err != nil {
			return false, err
		}
		b.stats.PostingsLoaded++
		rows := 1
		if membersRead {
			rows = 2
			b.stats.MemberRowReads.add(1, dp.bytes[diskBlockMembers])
		}
		b.stats.RowsRead.add(rows, dp.bytes[diskBlockMembers]+dp.bytes[diskBlockEdges])
		b.stats.EdgeRowReads.add(1, dp.bytes[diskBlockEdges])
		switch b.kind {
		case healByCentroid:
			b.stats.SeedPostingsLoaded++
			b.stats.SeedMembersLoaded += int64(len(dp.docIDs))
		case healByCompletion:
			b.stats.CompleteMembersLoaded += int64(len(dp.docIDs))
		case healByQuery, healByOwn:
		}
		b.codes = append(b.codes, codes...)
		fast := !h.cfg.noFastPath
		first := b.addMembers(dp)
		for i, docID := range dp.docIDs {
			state := h.state[docID]
			flag := uint8(0)
			var (
				cand *healList
				dep  *healDeposit
				est  codeEstimator
				kept []float32
				// own tells that dep is the block's, not the one the healing
				// keeps (ownDeposit).
				own = true
			)
			if !g.holds(docID) {
				flag = healIsGone
			} else if state&healRecentBit != 0 {
				flag = healIsRecent
				r := h.recentOf(uint32(docID), b.clock)
				if r != nil {
					est, kept = r.est, r.vec
				}
				switch {
				case b.kind == healByCompletion:
					// It ranks in no completion: whether it takes an offer is told
					// by whether it entered a crossing (healIsFirst), or keeps the
					// list it had as an old vector.
					if r == nil || (!r.entered() && !r.keeps) {
						flag |= healIsFirst
					}
				case b.byCode():
					if r == nil || r.dep == nil {
						// Its first crossing: its deposit starts from nothing,
						// and the provisional list of an arrival goes. The list a
						// vector made recent again by a merge keeps stays, and is
						// read with its deposit when its posting settles.
						if r == nil || !r.keeps {
							flag |= healIsFirst
						}
						dep = &healDeposit{ids: make([]uint32, 0, h.cfg.deposit), dists: make([]float32, 0, h.cfg.deposit)}
					} else if fast {
						// Copied when the crossing changes it, if it does.
						dep, own = r.dep, false
					} else {
						dep = r.dep.clone(h.cfg.deposit)
					}
				case r != nil && r.keeps && r.cand == nil:
					// The first crossing of a vector a merge made recent again:
					// its nearest start from the list it kept.
					if cand, err = b.fromDisk(p, docID, dp.edgesOfMember(i)); err != nil {
						return false, err
					}
				case r == nil || r.cand == nil:
					// Its first crossing: it starts from nothing, and its
					// provisional list goes.
					flag |= healIsFirst
					cand = &healList{ids: make([]uint32, 0, b.limit), dists: make([]float32, 0, b.limit), seq: g.removedSeq}
				case r.cand.seq == g.removedSeq:
					cand = r.cand.clone(b.limit)
				default:
					if cand, err = b.fromDisk(p, docID, dp.edgesOfMember(i)); err != nil {
						return false, err
					}
					// Those of its own posting it had among its nearest are
					// not in its list: its posting crosses with itself again.
					if b.kind == healByCentroid {
						b.self |= 1 << uint(j)
					}
				}
			}
			place := first + int32(i)
			b.setMemberAt(uint32(docID), place)
			b.depOwn[place] = own
			b.doc[place], b.post[place] = uint32(docID), uint16(j)
			b.flag[place], b.state[place] = flag, state
			b.cand[place], b.dep[place], b.est[place] = cand, dep, est
			if kept != nil {
				// The vector it keeps is not read again.
				at := len(b.vectors)
				b.vectors = append(b.vectors, kept...)
				b.vecAt[place] = int32(at)
				b.flag[place] |= healWantsVector
			}
		}
		b.start = append(b.start, int32(len(b.doc)))
		b.loaded++
	}
	return b.loaded == len(b.posts), nil
}

// addMembers gives the members of a posting being loaded their places in
// the block, after those it has, and returns the first: in every slice of
// the members at once. The ones loadSome sets of each member hold anything
// until it does; the others start empty (no work, nothing took, nothing
// flushed, no estimate's vector, no vector read). Their edges are copied
// with those of the whole posting, laid out as they are in dp. It used to
// append to the fourteen slices member by member, and each member's edges
// one list at a time: 12 % of the CPU of the healing in an import at 300k,
// more than the merge of its rows (the user's order of the night of 10
// December).
func (b *healBlock) addMembers(dp *diskPosting) int32 {
	n := len(dp.docIDs)
	at := len(b.doc)
	to := at + n
	b.doc, b.post, b.flag, b.state = extend(b.doc, n), extend(b.post, n), extend(b.flag, n), extend(b.state, n)
	b.cand, b.dep, b.est, b.depOwn = extend(b.cand, n), extend(b.dep, n), extend(b.est, n), extend(b.depOwn, n)
	b.work, b.took, b.flushed, b.estVec = extend(b.work, n), extend(b.took, n), extend(b.flushed, n), extend(b.estVec, n)
	clear(b.work[at:to])
	clear(b.took[at:to])
	clear(b.flushed[at:to])
	clear(b.estVec[at:to])
	b.vecAt = extend(b.vecAt, n)
	for i := at; i < to; i++ {
		b.vecAt[i] = -1
	}
	from, end := dp.edgeStart[0], dp.edgeStart[n]
	shift := uint32(len(b.edges)) - from
	b.edges = append(b.edges, dp.edges[from:end]...)
	b.edgeStart = extend(b.edgeStart, n)
	for i := range n {
		b.edgeStart[at+1+i] = dp.edgeStart[i+1] + shift
	}
	return int32(at)
}

// extend returns s with n more elements after its own, which hold whatever
// its array held there.
func extend[T any](s []T, n int) []T {
	return slices.Grow(s, n)[:len(s)+n]
}

// loadRows reads the rows of posting p of the block, its members and its
// edges with what waits of them in memory, with the posting locked for
// reading (grow_heal_locks.go): those read with no lock held if they are
// still those of the index (prefetched), the members the healing keeps
// (membersOf), or read here. It returns where they are, the codes of the
// members, and whether the row of members was read. The caller holds what a
// search holds, and no stripe.
func (b *healBlock) loadRows(p uint32) (dp *diskPosting, codes []uint64, membersRead bool, err error) {
	g := b.h.g
	b.h.stripes.rlockPosting(p)
	defer b.h.stripes.runlockPosting(p)
	b.clock.lap(healWaitStripes)
	if err := g.brokenErr(); err != nil {
		return nil, nil, false, err
	}
	dp = &b.dp
	// Its members, kept in memory if the healing keeps them as the row is
	// (grow_heal_kept.go), read with no lock held, or read here.
	pre := b.prefetched(p, healPreMembers|healPreRow)
	if pre != nil {
		dp = &pre.dp
	} else {
		dp.bytes = [3]int{}
	}
	if codes, membersRead, err = b.membersOf(p, dp, pre); err != nil {
		return nil, nil, false, err
	}
	if pre != nil {
		// Read with no lock held: what waits in memory goes over its row of
		// edges, as the rest of the hold.
		if err := g.mergeRow(p, dp); err != nil {
			return nil, nil, false, err
		}
		return dp, codes, membersRead, nil
	}
	b.clock.lap(healComputeHeld)
	if err := g.fetchLists(p, dp); err != nil {
		return nil, nil, false, err
	}
	if err := g.joinLists(p, dp); err != nil {
		return nil, nil, false, err
	}
	b.clock.lap(healStoreRows)
	return dp, codes, membersRead, nil
}

// prepare tells who ranks in the block, once it is loaded, and asks for the
// exact vectors the kernel ranks from. In a block of the centroids, the
// recent vectors of every posting that is crossed with another or with
// itself. In a block a search chose, the recent vectors and the old ones that
// are badly connected and that no crossing tried in vain. It reads nothing of
// the index.
func (b *healBlock) prepare() {
	centroid := b.kind == healByCentroid
	if centroid {
		b.entered = resized(b.entered, len(b.posts)*len(b.posts))
		clear(b.entered)
	}
	for j := range b.posts {
		if centroid && b.cross[j] == 0 && b.self&(1<<uint(j)) == 0 {
			continue
		}
		for place := b.start[j]; place < b.start[j+1]; place++ {
			flag, state := b.flag[place], b.state[place]
			switch {
			case flag&healIsGone != 0:
				continue
			case flag&healIsRecent != 0:
				b.flag[place] |= healRanks
				switch {
				case !centroid:
					b.stats.DemandRecent++
				case j == 0:
					b.stats.SeedRanked++
					b.stats.SeedRankedOfSeed++
				default:
					b.stats.SeedRanked++
				}
			case !centroid && state&healTriedBit == 0 && healBadly(len(b.list(place)), healHoles(state)):
				b.flag[place] |= healRanks | healIsBad
				b.stats.DemandBad++
			default:
				continue
			}
			b.rankers = append(b.rankers, place)
			if b.kernel.vectors() {
				b.wantVector(place)
			}
		}
	}
}

// readSome reads up to the given number of the exact vectors, and of the
// lists with their distances, that the crossing asked for and are not read
// yet, and tells whether all are. The caller holds what a search holds; the
// distances of a list are read with its posting locked (growHeal.distsOf).
func (b *healBlock) readSome(reads int) (done bool, err error) {
	g := b.h.g
	clock := time.Now()
	// The reads are timed by kind, with what little it does next to them: a
	// mark a kind, not one a vector. The exact vectors outside the block are
	// the last mark, on the way out.
	b.clock.lap(healComputeHeld)
	defer func() {
		b.stats.LoadTime += time.Since(clock)
		b.clock.lap(healStoreVectors)
	}()
	counted := b.vectorReads()
	completion := b.kind == healByCompletion
	for ; reads > 0 && b.vectorsRead < len(b.wantVectors); reads-- {
		place := b.wantVectors[b.vectorsRead]
		at := len(b.vectors)
		b.vectors = slices.Grow(b.vectors, b.dims)[:at+b.dims]
		if b.raw, _, err = g.exact(uint64(b.doc[place]), b.raw, b.vectors[at:at+b.dims:at+b.dims]); err != nil {
			return false, err
		}
		b.vecAt[place] = int32(at)
		b.vectorsRead++
		b.stats.VectorsRead.add(1, 4*b.dims)
		counted.add(1, 4*b.dims)
		if completion {
			b.stats.CompleteVectorReads.add(1, 4*b.dims)
		}
	}
	b.clock.lap(healStoreVectors)
	for ; reads > 0 && b.listsRead < len(b.wantLists); reads-- {
		place := b.wantLists[b.listsRead]
		list := b.list(place)
		dists, read, err := b.distsOf(b.posts[b.post[place]], uint64(b.doc[place]))
		if err != nil {
			return false, err
		}
		if len(dists) != len(list) {
			return false, errors.Errorf("doc %d has %d edges and %d distances", b.doc[place], len(list), len(dists))
		}
		b.stats.ListsTaken++
		if read > 0 {
			b.stats.DistsRead.add(1, read)
			if completion {
				b.stats.CompleteDistReads.add(1, read)
			}
		}
		room := max(b.limit, len(list))
		holes := healHoles(b.state[place])
		if b.flag[place]&healIsRecent != 0 {
			// The list of a recent vector that entered a crossing, which a
			// completion offers to: it takes as many as a list holds
			// (simHeal.enter gives it the capacity of 16).
			holes = max(b.limit-len(list), 0)
		}
		b.work[place] = b.newOld(list, dists, room, holes)
		b.listsRead++
	}
	b.clock.lap(healStoreDists)
	for ; reads > 0 && b.extrasRead < len(b.extraIDs); reads-- {
		docID := b.extraIDs[b.extrasRead]
		at := len(b.vectors)
		b.vectors = slices.Grow(b.vectors, b.dims)[:at+b.dims]
		if b.raw, _, err = g.exact(uint64(docID), b.raw, b.vectors[at:at+b.dims:at+b.dims]); err != nil {
			return false, err
		}
		b.setExtra(docID, int32(at))
		b.extrasRead++
		b.stats.VectorsRead.add(1, 4*b.dims)
		b.stats.VectorReadsFlush.add(1, 4*b.dims)
	}
	return b.vectorsRead == len(b.wantVectors) && b.listsRead == len(b.wantLists) && b.extrasRead == len(b.extraIDs), nil
}

// wantExact asks for the exact vector of a vector the index holds, once: a
// member's as wantVector does, and that of one outside the block apart.
func (b *healBlock) wantExact(docID uint32) {
	if place, member := b.memberPlace(docID); member {
		b.wantVector(place)
		return
	}
	if _, asked := b.extraOf(docID); asked {
		return
	}
	b.setExtra(docID, -1)
	b.extraIDs = append(b.extraIDs, docID)
}

// exactOf returns the exact vector of a vector the block read, nil if it read
// none.
func (b *healBlock) exactOf(docID uint32) []float32 {
	if place, member := b.memberPlace(docID); member {
		if b.vecAt[place] < 0 {
			return nil
		}
		return b.vector(place)
	}
	at, asked := b.extraOf(docID)
	if !asked || at < 0 {
		return nil
	}
	return b.vectors[at : int(at)+b.dims]
}

// scanPosting ranks the members of posting t of the block for the vector at
// place la, into the best the block keeps for it.
func (b *healBlock) scanPosting(ranker codeEstimator, la int32, t int) error {
	worst := b.top.worst()
	from, to := b.start[t], b.start[t+1]
	for lb := from; lb < to; lb++ {
		if lb == la || b.flag[lb]&healIsGone != 0 {
			continue
		}
		dist, err := ranker.Distance(b.code(lb))
		if err != nil {
			return errors.Wrapf(err, "rank doc %d for doc %d", b.doc[lb], b.doc[la])
		}
		if dist <= worst {
			b.top.push(uint64(lb), dist)
			worst = b.top.worst()
		}
	}
	b.stats.CodeDistances += int64(to - from)
	return nil
}

// rank has every vector that ranks order with the kernel the members it is
// given and keep the best of them: in a block of the centroids, those of the
// postings its own is crossed with, and of its own when it crosses with
// itself; in a block a search chose, all of them. It asks for the exact
// vectors of those kept, and for the lists of the old vectors an offer may
// go to. It reads nothing of the index.
func (b *healBlock) rank() error {
	clock := time.Now()
	codeDistances := b.stats.CodeDistances
	defer func() {
		b.stats.RankTime += time.Since(clock)
		if b.kind == healByCompletion {
			b.stats.CompleteCodeDistances += b.stats.CodeDistances - codeDistances
		}
	}()
	centroid := b.kind == healByCentroid
	byCode := b.byCode()
	keeps := b.h.cfg.keeps()
	b.keptStart = append(b.keptStart[:0], 0)
	for r, la := range b.rankers {
		j := int(b.post[la])
		ranker := b.est[la]
		if ranker == nil {
			b.stats.EstimatorsMade++
			var vector []float32
			if b.kernel.vectors() {
				vector = b.vector(la)
			}
			if keeps && b.kernel.vectors() && b.flag[la]&healIsRecent != 0 {
				// Kept from here to its settling (healConfig.keepEstimators),
				// with a vector of its own: the block's are read again by the
				// next block.
				vector = slices.Clone(vector)
				ranker = b.kernel.ranker(b.scan, vector, b.code(la))
				b.est[la], b.estVec[la] = ranker, vector
			} else {
				ranker = b.kernel.ranker(b.scan, vector, b.code(la))
			}
		} else {
			b.stats.EstimatorsReused++
		}
		b.top.reset(b.keep)
		switch {
		case centroid:
			mask := b.cross[j] | b.self&(1<<uint(j))
			for ; mask != 0; mask &= mask - 1 {
				if err := b.scanPosting(ranker, la, bits.TrailingZeros32(mask)); err != nil {
					return err
				}
			}
		case b.kind == healByCompletion:
			for _, t := range b.scanPosts[b.scanStart[r]:b.scanStart[r+1]] {
				if err := b.scanPosting(ranker, la, int(t)); err != nil {
					return err
				}
			}
		default:
			for t := range b.posts {
				if err := b.scanPosting(ranker, la, t); err != nil {
					return err
				}
			}
		}
		b.stats.Kept += int64(len(b.top.items))
		for _, candidate := range b.top.items {
			lb := int32(candidate.id)
			b.kept = append(b.kept, lb)
			b.keptDist = append(b.keptDist, candidate.dist)
			switch {
			case byCode:
				// Crossing by code: an old vector of another posting decides
				// by code, and its list with its distances is what it decides
				// against; no vector is read yet (decide).
				if b.flag[lb]&healIsRecent == 0 && int(b.post[lb]) != j {
					b.wantList(lb)
				}
			case b.kind == healByCompletion:
				b.wantVector(lb)
				// An old vector, and a recent one that entered a crossing, take
				// the offer in their list; one still on its provisional list
				// takes none.
				if b.flag[lb]&healIsFirst == 0 {
					b.wantList(lb)
				}
			default:
				b.wantVector(lb)
				// An old vector of another posting takes the offer in its list.
				if b.flag[lb]&healIsRecent == 0 && int(b.post[lb]) != j {
					b.wantList(lb)
				}
			}
		}
		if !byCode {
			b.wantVector(la)
			if b.flag[la]&healIsRecent == 0 {
				b.wantList(la)
			}
		}
		b.keptStart = append(b.keptStart, int32(len(b.kept)))
	}
	return nil
}

// decide is the first half of the offers of a block that crosses by code: of
// every old vector of another posting a vector that ranks kept, whether its
// list takes one of the offers it is given, decided by the distance by code
// against the exact distances of its list. Its list changes only by an offer
// it takes, so whether it takes any is told by the list as it was loaded,
// whatever the order of the offers. The exact vector of those that take one
// is asked for, with those of every vector that ranks and offers to them: an
// entry an old list takes is kept with its exact distance. It reads nothing of
// the index.
func (b *healBlock) decide() {
	clock := time.Now()
	defer func() { b.stats.OfferTime += time.Since(clock) }()
	// takes is by member: a map without the fast path, as it was.
	var (
		byPlace []bool
		byMap   map[int32]bool
	)
	if b.h.cfg.noFastPath {
		byMap = make(map[int32]bool)
	} else {
		b.takes = resized(b.takes, len(b.doc))
		clear(b.takes)
		byPlace = b.takes
	}
	taking := func(lb int32) bool {
		if byMap != nil {
			return byMap[lb]
		}
		return byPlace[lb]
	}
	taken := false
	for r, la := range b.rankers {
		j := b.post[la]
		for i, lb := range b.kept[b.keptStart[r]:b.keptStart[r+1]] {
			if b.flag[lb]&healIsRecent != 0 || b.post[lb] == j {
				continue
			}
			if work := b.work[lb]; work != nil && !taking(lb) &&
				work.accepts(b.doc[la], b.keptDist[int(b.keptStart[r])+i], b.limit) {
				if byMap != nil {
					byMap[lb] = true
				} else {
					byPlace[lb] = true
				}
				taken = true
				if b.flag[lb]&healWantsVector == 0 {
					b.stats.InverseReads++
				}
				b.wantVector(lb)
			}
		}
	}
	if !taken {
		return
	}
	for r, la := range b.rankers {
		for _, lb := range b.kept[b.keptStart[r]:b.keptStart[r+1]] {
			if taking(lb) {
				b.wantVector(la)
				break
			}
		}
	}
}

// offerByCode is the second half: every vector that ranks offers each
// candidate it kept, with the distance by code, to its deposit, and itself to
// the deposit of a recent candidate or, read exactly once it takes it, to the
// list of an old one of another posting; a candidate of its own posting goes
// only to the deposits (simHeal.crossByCode). It reads nothing of the index.
func (b *healBlock) offerByCode() error {
	clock := time.Now()
	defer func() { b.stats.OfferTime += time.Since(clock) }()
	n := len(b.posts)
	k := b.h.cfg.deposit
	enter := func(to, from int32, same bool) {
		b.took[to]++
		if same {
			b.stats.EnteredSelf++
			return
		}
		b.stats.Entered++
		b.entered[int(b.post[to])*n+int(b.post[from])]++
	}
	for r, la := range b.rankers {
		j := b.post[la]
		for i, lb := range b.kept[b.keptStart[r]:b.keptStart[r+1]] {
			dc := b.keptDist[int(b.keptStart[r])+i]
			same := b.post[lb] == j
			if b.offerDeposit(la, b.doc[lb], dc, k) {
				if !same {
					b.stats.EnteredRecent++
				}
				enter(la, lb, same)
			}
			switch {
			case b.flag[lb]&healIsRecent != 0:
				if b.offerDeposit(lb, b.doc[la], dc, k) {
					if !same {
						b.stats.EnteredRecent++
					}
					enter(lb, la, same)
				}
			case same:
			default:
				work := b.work[lb]
				if work == nil || !work.accepts(b.doc[la], dc, b.limit) {
					continue
				}
				dist, err := b.provider.SingleDist(b.vector(lb), b.vector(la))
				if err != nil {
					return errors.Wrapf(err, "the distance from doc %d to doc %d", b.doc[lb], b.doc[la])
				}
				b.stats.ExactDistances++
				b.stats.OfferExact++
				filled := work.filled
				if work.offerAt(b.doc[la], dc, dist, b.limit) {
					b.stats.EnteredOld++
					b.stats.HolesFilled += int64(work.filled - filled)
					enter(lb, la, false)
				}
			}
		}
	}
	return nil
}

// settles tells whether the seed of a block of a seed settles by it, as the
// apply would find it: unchanged since the block was picked, and by the stop
// rule, or with as many postings crossed as a seed may, or with nobody left
// to cross with (exhausted). The caller holds what a search holds; the seed
// is looked up under the lock of the healing.
func (h *growHeal) settles(b *healBlock) bool {
	b.clock.lap(healComputeHeld)
	h.mu.RLock()
	b.clock.lap(healWaitHealMu)
	defer h.mu.RUnlock()
	seed := h.postings[b.posts[0]]
	if seed == nil || seed.change != b.change[0] {
		return false
	}
	crossed := len(seed.crossed)
	for _, pair := range b.pairs[:b.seedPairs] {
		if !slices.Contains(seed.crossed, b.posts[pair.b]) {
			crossed++
		}
	}
	return b.exhausted() || crossed >= h.cfg.maxPairs || h.settledBy(b)
}

// exhausted tells that a block of a seed crosses nothing: no pair of the
// seed, and not the seed with itself. Its seed has nobody left to cross
// with.
func (b *healBlock) exhausted() bool {
	return b.seedPairs == 0 && b.self&1 == 0
}

// settledBy is the stop rule over what a block put into the lists by the
// pairs of its seed, in both directions.
func (h *growHeal) settledBy(b *healBlock) bool {
	n := len(b.posts)
	entered, recent := 0, 0
	for t := 1; t < n; t++ {
		entered += int(b.entered[t]) + int(b.entered[t*n])
	}
	for place := b.start[0]; place < b.start[1]; place++ {
		if b.flag[place]&healIsRecent != 0 {
			recent++
		}
	}
	return h.cfg.settled(entered, recent, b.seedPairs, h.cfg.threshold)
}

// wantFlush asks, for a seed that settles, for what reading the deposits of
// its recent vectors exactly takes: the exact vector of every recent vector
// of the seed, and of every vector of its deposit the index holds, and its
// list with its distances, which may hold what completions offered it. The
// list of one that enters its first crossing in this block is its
// provisional list, which goes, with the distances its codes told: it is not
// read. The caller holds what a search holds.
func (b *healBlock) wantFlush() {
	g := b.h.g
	for place := b.start[0]; place < b.start[1]; place++ {
		if b.flag[place]&(healIsRecent|healIsGone) != healIsRecent || b.dep[place] == nil {
			continue
		}
		b.wantVector(place)
		if len(b.list(place)) > 0 && b.flag[place]&healIsFirst == 0 {
			b.wantList(place)
		}
		for _, u := range b.dep[place].ids {
			if g.holds(uint64(u)) {
				// A read an entry, as the simulation counts them: a vector of
				// the block, or of two deposits, is read once.
				b.stats.SettleReads++
				b.wantExact(u)
			}
		}
	}
}

// flush reads the deposit of every recent vector of a seed that settles
// exactly into its list (simHeal.flushPool): its list, with what it holds,
// takes every vector of its deposit that was read, at its exact distance, and
// keeps the nearest as many as a list holds. It runs with no lock of the index
// held, and reads nothing of it: those of the list that are of its own posting
// are no edges, and the apply, which holds the index, leaves them out (apply),
// as the posting map tells then.
func (b *healBlock) flush() error {
	clock := time.Now()
	defer func() { b.stats.OfferTime += time.Since(clock) }()
	for place := b.start[0]; place < b.start[1]; place++ {
		if b.flag[place]&(healIsRecent|healIsGone) != healIsRecent || b.dep[place] == nil {
			continue
		}
		list := &healList{ids: make([]uint32, 0, b.limit), dists: make([]float32, 0, b.limit)}
		if work := b.work[place]; work != nil && b.flag[place]&healIsFirst == 0 {
			for i, u := range work.list {
				list.offer(u, work.dists[i], b.limit)
			}
		}
		vector := b.vector(place)
		for _, u := range b.dep[place].ids {
			other := b.exactOf(u)
			if other == nil {
				// Not held when its deposit was read: no edge goes to it.
				continue
			}
			dist, err := b.provider.SingleDist(vector, other)
			if err != nil {
				return errors.Wrapf(err, "the distance from doc %d to doc %d", b.doc[place], u)
			}
			b.stats.ExactDistances++
			b.stats.FlushExact++
			list.offer(u, dist, b.limit)
		}
		b.flushed[place] = list
	}
	return nil
}

// give offers the vector at place from, at an exact distance, to the list of
// the one at place to, by the rule of that list: a recent vector keeps the
// nearest of everything offered to it; an old one takes the offer as an
// inverse edge, and only of a vector of another posting. same tells that the
// two are of one posting.
func (b *healBlock) give(to, from int32, dist float32, same bool) {
	entered := false
	if b.flag[to]&healIsRecent != 0 {
		if entered = b.cand[to].offer(b.doc[from], dist, b.limit); entered && !same {
			b.stats.EnteredRecent++
		}
	} else if work := b.work[to]; !same && work != nil {
		filled := work.filled
		if entered = work.offer(b.doc[from], dist, b.limit); entered {
			b.stats.EnteredOld++
			b.stats.HolesFilled += int64(work.filled - filled)
		}
	}
	if !entered {
		return
	}
	b.took[to]++
	if same {
		b.stats.EnteredSelf++
		return
	}
	b.stats.Entered++
	if b.kind == healByCentroid {
		b.entered[int(b.post[to])*len(b.posts)+int(b.post[from])]++
	} else {
		b.stats.DemandEntered++
	}
}

// offer compares every vector that ranks exactly with each candidate it
// kept, and offers every pair compared to the lists of the two, over the
// copies of the lists the block holds. It reads nothing of the index.
func (b *healBlock) offer() error {
	clock := time.Now()
	defer func() { b.stats.OfferTime += time.Since(clock) }()
	for r, la := range b.rankers {
		j := b.post[la]
		vector := b.vector(la)
		for _, lb := range b.kept[b.keptStart[r]:b.keptStart[r+1]] {
			dist, err := b.provider.SingleDist(vector, b.vector(lb))
			if err != nil {
				return errors.Wrapf(err, "the distance from doc %d to doc %d", b.doc[la], b.doc[lb])
			}
			b.stats.ExactDistances++
			b.stats.OfferExact++
			same := b.post[lb] == j
			b.give(la, lb, dist, same)
			b.give(lb, la, dist, same)
		}
	}
	return nil
}

// findActive fills active with the places writeHeld acts on: recent members
// and those with a copy of their list.
func (b *healBlock) findActive() {
	b.active = b.active[:0]
	for place, flag := range b.flag {
		if flag&healIsRecent != 0 || (place < len(b.work) && b.work[place] != nil) {
			b.active = append(b.active, int32(place))
		}
	}
}

// apply writes what a block changed, in one step of the index, and notes
// what it did. A block the index changed under is dropped instead, and
// applied tells which. Next to the searches (sharedWrite) the postings of the
// block are locked for writing from here to the end of the step, its writes
// handed to the store: whoever reads one of them waits for that, and nobody
// else does; and the step, with what only the writer keeps, runs under stepMu,
// one apply at a time (grow_heal_locks.go). Otherwise the caller writes
// alone, with the index held for writing. What the healing keeps in memory
// changes before the step, under the lock of the healing (change), and the
// completion of a seed that settled is queued once the step is over, under
// pickMu, with the postings still held: the step, which every other write
// next to the searches waits for, waits for neither lock, which the workers
// take for every pick (the user's order of 10 December).
func (h *growHeal) apply(b *healBlock) (applied bool, err error) {
	g := h.g
	clock := time.Now()
	defer func() { b.stats.ApplyTime += time.Since(clock) }()
	if b.stale() || b.marked() {
		b.aborted(true)
		return false, nil
	}
	b.findActive()
	stepHeld := false
	if g.sharedWrite() {
		b.clock.lap(healWriteRest)
		b.stripes = healStripesOf(append(b.stripes[:0], b.posts...))
		h.stripes.lock(b.stripes)
		b.clock.lap(healWaitStripes)
		defer h.stripes.unlock(b.stripes)
		if hook := h.cfg.holdingPostings; hook != nil {
			hook(b.posts)
		}
	}
	completion, err := h.change(b)
	if err != nil {
		return false, err
	}
	if g.sharedWrite() {
		g.stepMu.Lock()
		b.clock.lap(healWaitStep)
		stepHeld = true
		// Let go before the postings, if a failure returns with it held: the
		// deferred calls run last first.
		defer func() {
			if stepHeld {
				g.stepMu.Unlock()
			}
		}()
	}
	pending, rows, rowDists := g.stats.PendingLog, g.stats.RowWrites, g.stats.RowDists
	var records, journaled int64
	if g.journal != nil {
		records, journaled = g.journal.records, g.journal.bytes
	}
	// A hold of the index, as that of a batch of inserts: the rows it writes
	// because what waits is past its budget have the quota of one. Next to the
	// searches it writes none, and the hold writes them after it (capOwed).
	g.beginHold()
	err = g.step(func() error { return h.write(b) })
	// From the rows written once due (write) to the end of the step: its
	// record in the journal and its writes handed to the store.
	b.clock.lap(healWriteStore)
	g.endHold()
	if err != nil {
		if g.sharedWrite() {
			// Before its postings are let go: whoever waits for one of them
			// finds the index stopped, and reads nothing of what it left.
			g.breakOff(err)
		}
		return false, err
	}
	// What the step wrote, from the counts of the index, which the writers
	// keep under stepMu: read before it is let go.
	b.stats.BlockPending.add(int(g.stats.PendingLog.N-pending.N), int(g.stats.PendingLog.Bytes-pending.Bytes))
	b.stats.BlockRows.add(int(g.stats.RowWrites.N-rows.N),
		int(g.stats.RowWrites.Bytes-rows.Bytes+g.stats.RowDists.Bytes-rowDists.Bytes))
	if g.journal != nil {
		b.stats.BlockJournal.add(int(g.journal.records-records), int(g.journal.bytes-journaled))
	}
	if stepHeld {
		stepHeld = false
		g.stepMu.Unlock()
	}
	if hook := h.cfg.applyTaking; hook != nil && completion != nil {
		hook("pickMu")
	}
	h.queueCompletion(completion)
	b.clock.lap(healWriteRest)
	h.progress.Add(1)
	b.stats.Blocks++
	switch b.kind {
	case healByCentroid:
		b.stats.CentroidBlocks++
		b.stats.SeedRankedApplied += int64(len(b.rankers))
	case healByQuery:
		b.stats.QueryBlocks++
	case healByOwn:
		b.stats.OwnBlocks++
	case healByCompletion:
		b.stats.Completions++
	}
	return true, nil
}

// change is the apply of a block before its step: what writeHeld changes of
// what the healing keeps in memory, with the lock of the healing held for
// writing, and what the step writes worked out, the lists in b.writes and
// the bytes of the healing in b.marks. Next to the searches it runs with the
// postings of the block held and no step. It returns the completion of the
// seed that settled, nil if none did, for apply to queue once the step is
// over.
func (h *growHeal) change(b *healBlock) (*healCompletion, error) {
	b.clock.lap(healWriteRest)
	if hook := h.cfg.applyTaking; hook != nil {
		hook("growHeal.mu")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	b.clock.lap(healWaitHealMu)
	h.marksOut = &b.marks
	completion, err := h.writeHeld(b)
	h.marksOut = nil
	if err != nil && h.g.sharedWrite() {
		// Before what it changed of the healing halfway is let go.
		h.g.breakOff(err)
	}
	b.clock.lap(healWriteRest)
	return completion, err
}

// write is apply, inside its step: the lists and the bytes of the healing
// change worked out (b.writes, b.marks), and then the rows of edges that are
// due. It holds no lock of the healing: the lists are of the postings of the
// block, which it holds, and the bytes of the healing are of their members,
// which no other write next to the searches writes (an insert writes the byte
// of the doc id it gives a vector, which is in no posting yet).
func (h *growHeal) write(b *healBlock) error {
	g := h.g
	b.clock.lap(healWriteRest)
	g.wrote()
	g.touched = g.touched[:0]
	for _, w := range b.writes {
		if err := g.edgeStore.replace(w.p, w.docID, w.held, w.list, w.dists); err != nil {
			return err
		}
		b.stats.ListsWritten.add(1, 1+8*len(w.list))
		b.stats.EdgesWritten += int64(len(w.list))
	}
	for _, p := range b.written {
		g.listSeq[p] = g.seq
	}
	for _, m := range b.marks {
		if err := g.writeFile(growTargetHeal, []byte{m.b}, int64(m.docID)); err != nil {
			return errors.Wrapf(err, "write the mark of the healing of doc %d", m.docID)
		}
	}
	return g.edgeStore.settle()
}

// healListWrite is the list of a member the apply of a block writes in its
// step (growHeal.write): held is the one the index held when the block was
// loaded.
type healListWrite struct {
	p          uint32
	docID      uint64
	held, list []uint32
	dists      []float32
}

// healMark is a byte of the healing the apply of a block writes in its step
// (growHeal.set, growHeal.write).
type healMark struct {
	docID uint32
	b     uint8
}

// writeHeld is change, with the lock of the healing held: what the healing
// keeps in memory, and, for the step to write (write), the lists that
// changed and the bytes of the healing that changed. It returns the
// completion of the seed that settles, nil if none does.
//
// A block of a seed first notes what it crossed, and decides whether its seed
// settles: crossing by code, the lists of the recent vectors of a seed that
// settles are those its deposits were read into (flush), and are written
// with the others. The list of a recent vector that enters its first
// crossing by code is written empty: its provisional list and its notices go,
// and its deposit takes their place until it settles (simHeal.enter).
func (h *growHeal) writeHeld(b *healBlock) (*healCompletion, error) {
	g := h.g
	side := g.st.side
	byCode := b.byCode()
	settle := false
	if b.kind == healByCentroid {
		h.noteCrossings(b)
		// Crossing by code a seed settles only by a block that read its
		// deposits: what the apply finds it to settle by, it found before.
		settle = h.settleDecision(b) && (!byCode || b.settling)
	}
	next := 0
	for j, p := range b.posts {
		written := false
		for ; next < len(b.active) && b.active[next] < b.start[j+1]; next++ {
			place := b.active[next]
			var (
				list  []uint32
				dists []float32
				// exact tells that the list goes with exact distances where
				// the one the index holds may have the estimates of a
				// provisional list: it is written even with the same edges.
				exact bool
			)
			flag := b.flag[place]
			first := flag&healIsFirst != 0
			switch {
			case byCode && j == 0 && settle && flag&(healIsRecent|healIsGone) == healIsRecent:
				exact = first
				// A recent vector of a seed that settles, whether it ranked in
				// this block or not: its deposit, read exactly, is its list.
				flushed := b.flushed[place]
				if flushed == nil {
					flushed = &healList{}
				}
				list, dists = make([]uint32, 0, len(flushed.ids)), make([]float32, 0, len(flushed.ids))
				for i, u := range flushed.ids {
					if side.postingOf[u] != p && g.holds(uint64(u)) {
						list, dists = append(list, u), append(dists, flushed.dists[i])
					}
				}
			case byCode && flag&(healIsRecent|healRanks) == healIsRecent|healRanks:
				if flag&healIsFirst == 0 {
					continue
				}
				// Its first crossing: its provisional list goes.
				list, dists = []uint32{}, []float32{}
			case flag&(healIsRecent|healRanks) == healIsRecent|healRanks:
				// Of its nearest, those outside its posting are its edges:
				// its list is written if it is not the one the index holds.
				exact = first
				cand := b.cand[place]
				list, dists = make([]uint32, 0, len(cand.ids)), make([]float32, 0, len(cand.ids))
				for i, u := range cand.ids {
					if side.postingOf[u] != p && g.holds(uint64(u)) {
						list, dists = append(list, u), append(dists, cand.dists[i])
					}
				}
			default:
				work := b.work[place]
				if work == nil || !work.changed {
					continue
				}
				list, dists = work.list, work.dists
			}
			held := b.list(place)
			if slices.Equal(held, list) && !exact {
				// The list it has.
				continue
			}
			b.writes = append(b.writes, healListWrite{p: p, docID: uint64(b.doc[place]), held: held, list: list, dists: dists})
			written = true
		}
		if written {
			b.written = append(b.written, p)
		}
	}
	h.countRequeued(b)
	keeps := h.cfg.keeps()
	for _, place := range b.active {
		docID := b.doc[place]
		flag := b.flag[place]
		switch {
		case flag&(healIsRecent|healRanks) == healIsRecent|healRanks:
			r := h.recents[docID]
			if r == nil {
				continue
			}
			// It entered a crossing: its notices go, and its nearest, or its
			// deposit, are those the crossing left.
			h.dropNotices(docID, r)
			if byCode {
				// Its deposit, in the index by member as it is now.
				h.holders.set(docID, r, b.dep[place])
				r.dep = b.dep[place]
			} else {
				r.cand = b.cand[place]
			}
			if hp := h.postings[b.posts[b.post[place]]]; hp != nil {
				// Its posting's votes were counted with its list as it was.
				hp.votesReusable = false
			}
			if keeps && r.est == nil && b.estVec[place] != nil {
				size := healEstimatorBytes(len(b.estVec[place]), b.words)
				if budget := h.cfg.estimatorBudget; budget > 0 && h.estBytes+size > budget {
					// Past the cap: made again in every block it ranks in.
					b.stats.EstimatorsNotKept++
				} else {
					r.est, r.vec, r.estBytes = b.est[place], b.estVec[place], size
					h.estBytes += size
					h.estPeak = max(h.estPeak, h.estBytes)
				}
			}
		case flag&healIsRecent == 0:
			if work := b.work[place]; work != nil && work.filled > 0 {
				state := h.state[docID]
				if err := h.set(docID, state&(healRecentBit|healTriedBit)|uint8(work.holes)<<healHolesShift); err != nil {
					return nil, err
				}
			}
		}
	}
	var (
		completion *healCompletion
		err        error
	)
	switch b.kind {
	case healByCentroid:
		if settle {
			completion, err = h.settleSeed(b)
		}
	case healByCompletion:
	default:
		err = h.demanded(b)
	}
	return completion, err
}

// countRequeued counts, of a block applied, the vectors a merge made recent
// again that ranked in it (growHeal.merged), and whether its seed held only
// such recent vectors: a block only the merges brought. The caller writes
// alone, before the block settles anything.
func (h *growHeal) countRequeued(b *healBlock) {
	ranked := 0
	for _, place := range b.rankers {
		if r := h.recents[b.doc[place]]; r != nil && r.keeps && b.flag[place]&healIsRecent != 0 {
			ranked++
		}
	}
	if ranked > 0 {
		b.stats.RequeuedBlocks++
		b.stats.RequeuedRanked += int64(ranked)
	}
	if b.kind != healByCentroid {
		return
	}
	recent := 0
	for place := b.start[0]; place < b.start[1]; place++ {
		if b.flag[place]&(healIsRecent|healIsGone) != healIsRecent {
			continue
		}
		if r := h.recents[b.doc[place]]; r == nil || !r.keeps {
			return
		}
		recent++
	}
	if recent > 0 {
		b.requeuedOnly = true
		b.stats.RequeuedOnlyBlocks++
	}
}

// cross notes that the posting crossed with posting q, at the change it has.
func (hp *healPosting) cross(q uint32) {
	if at, found := slices.BinarySearch(hp.crossed, q); !found {
		hp.crossed = slices.Insert(hp.crossed, at, q)
	}
	if hp.crossedAt == nil {
		hp.crossedAt = make(map[uint32]uint64)
	}
	hp.crossedAt[q] = hp.change
}

// unchanged returns what the healing keeps of the posting at place j of a
// block, if it is open and has not changed since the block was picked.
func (h *growHeal) unchanged(b *healBlock, j int) *healPosting {
	hp := h.postings[b.posts[j]]
	if hp == nil || hp.change != b.change[j] {
		return nil
	}
	return hp
}

// noteCrossings notes what a block of a seed crossed, on the side of every
// posting of it that has not changed since the block was picked.
func (h *growHeal) noteCrossings(b *healBlock) {
	n := len(b.posts)
	for _, pair := range b.pairs {
		if hp := h.unchanged(b, int(pair.a)); hp != nil {
			hp.cross(b.posts[pair.b])
		}
		if hp := h.unchanged(b, int(pair.b)); hp != nil {
			hp.cross(b.posts[pair.a])
		}
	}
	for j := range n {
		if b.self&(1<<uint(j)) == 0 {
			continue
		}
		b.stats.SelfCrossings++
		if hp := h.unchanged(b, j); hp != nil {
			hp.self, hp.selfAt = true, hp.change
		}
	}
	b.stats.Pairs += int64(len(b.pairs))
	b.stats.SeedPairs += int64(b.seedPairs)
	b.stats.NearPairs += int64(len(b.pairs) - b.seedPairs)
}

// settleDecision tells whether the seed of a block settles, once what the
// block crossed is noted: by the stop rule, for having crossed with as many
// postings as a seed may, or for having nobody left to cross with. A seed
// that received vectors since the block was picked, or is not open any more,
// is decided nothing of by it.
func (h *growHeal) settleDecision(b *healBlock) bool {
	seed := h.unchanged(b, 0)
	if seed == nil {
		return false
	}
	seed.blocks++
	return b.exhausted() || len(seed.crossed) >= h.cfg.maxPairs || h.settledBy(b)
}

// settleSeed settles the seed of a block: its recent vectors become old, and
// it gets no block until it changes. Comparing exactly, what the nearest of a
// recent vector lack to be as many as a list holds are its holes; crossing by
// code, its list is its edges and has no hole (simHealHolesEdges of the
// simulation: the capacity of a list is the edges it has when it settles).
// Where the vectors of a posting that settles are completed, they wait for
// it, with the exact vector and the estimator each kept, or the block read:
// it returns their completion, nil for none, for whoever writes to queue it
// (write).
func (h *growHeal) settleSeed(b *healBlock) (*healCompletion, error) {
	seed := h.unchanged(b, 0)
	p, pairs, blocks := b.posts[0], len(seed.crossed), seed.blocks
	capped := len(seed.crossed) >= h.cfg.maxPairs
	crossed := slices.Clone(seed.crossed)
	byCode, completes := b.byCode(), h.cfg.completes()
	var (
		docs []uint32
		vecs [][]float32
		ests []codeEstimator
	)
	recent := 0
	for place := b.start[0]; place < b.start[1]; place++ {
		if b.flag[place]&healIsRecent == 0 {
			continue
		}
		recent++
		docID := b.doc[place]
		holes := 0
		if !byCode {
			holes = b.limit - len(b.cand[place].ids)
		}
		if completes {
			var (
				vector []float32
				est    codeEstimator
			)
			if r := h.recents[docID]; r != nil && r.vec != nil {
				vector, est = r.vec, r.est
			} else if b.vecAt[place] >= 0 {
				vector = slices.Clone(b.vector(place))
			}
			docs, vecs, ests = append(docs, docID), append(vecs, vector), append(ests, est)
		}
		if err := h.heal(docID, holes); err != nil {
			return nil, err
		}
	}
	delete(h.postings, p)
	completion := h.completionOf(p, crossed, docs, vecs, ests)
	b.stats.Settled++
	b.stats.SettledVectors += int64(recent)
	b.stats.SettledPairs += int64(pairs)
	b.stats.SettledPairsMax = max(b.stats.SettledPairsMax, int64(pairs))
	b.stats.SettledBlocks += int64(blocks)
	if capped {
		b.stats.SettledByCap++
	}
	if h.cfg.onSettle != nil {
		h.cfg.onSettle(p, pairs, blocks, recent)
	}
	return completion, nil
}

// demanded notes what a block a search chose did to those that ranked in it:
// a recent vector whose list took fewer entries than it takes to stay recent
// is healed, and old; a badly connected one whose list took none is not tried
// again until it has another hole. The holes it filled are written with the
// lists (write).
func (h *growHeal) demanded(b *healBlock) error {
	for _, place := range b.rankers {
		docID := b.doc[place]
		if b.flag[place]&healIsRecent != 0 {
			if int(b.took[place]) >= h.cfg.demandHealed {
				continue
			}
			if err := h.heal(docID, b.limit-len(b.cand[place].ids)); err != nil {
				return err
			}
			b.stats.DemandHealed++
			continue
		}
		if b.took[place] == 0 {
			if err := h.set(docID, h.state[docID]|healTriedBit); err != nil {
				return err
			}
			b.stats.DemandTried++
		}
	}
	if b.kind == healByQuery && len(b.rankers) > 0 {
		b.stats.QueriesCrossed++
	}
	return nil
}

// done lets go of a block: its postings are free for another, the recent
// vector whose search chose it goes to the end of the line of those that
// wait, where one that is healed is passed over, and what the block counted
// is added to the counts.
func (h *growHeal) done(b *healBlock) {
	clock := b.clock
	clock.lap(healComputeFree)
	h.pickMu.Lock()
	clock.lap(healWaitPick)
	for _, p := range b.posts {
		delete(h.busy, p)
	}
	h.freeAwaited(b.posts)
	if b.hasOwn {
		h.line = append(h.line, b.own)
	}
	h.pickMu.Unlock()
	// What it read with no lock held and did not come to use.
	b.dropPlan()
	if b.requeuedOnly {
		s := &b.stats
		s.RequeuedOnlyTime = s.PickTime + s.LoadTime + s.RankTime + s.OfferTime + s.ApplyTime
	}
	clock.lap(healComputeFree)
	h.statsMu.Lock()
	clock.lap(healWaitStats)
	h.stats.add(&b.stats)
	h.statsMu.Unlock()
	h.putBlock(b)
	h.letGoOfBlocks()
	// Its postings are free: what waits may have ended with it.
	h.cfg.watch.poke()
}

// healHold runs what a block does with the index, with the index held as
// that needs.
type healHold func(do func() error) error

// healDirect is the hold of whoever has the index to itself: the experiments
// and the tests, which run a block with nothing next to it.
func healDirect(do func() error) error { return do() }

// pickAny returns the next block a worker crosses, nil if there is nothing
// to cross now. What a query handed over goes first. Otherwise a block of the
// centroids, or a search of the worker's own where those are on: in turns,
// each taking the place of the other when it has nothing. The caller holds
// what a search holds.
func (h *growHeal) pickAny(ctx context.Context, clock *healClock) (*healBlock, error) {
	if b := h.pickCompletion(clock); b != nil {
		return b, nil
	}
	if b := h.pickRecord(); b != nil {
		return b, nil
	}
	if !h.cfg.demandSearches {
		return h.pickSeed(ctx, clock)
	}
	h.pickMu.Lock()
	h.turn++
	own := h.turn%2 == 1
	h.pickMu.Unlock()
	if own {
		if b, err := h.pickOwn(ctx); b != nil || err != nil {
			return b, err
		}
		return h.pickSeed(ctx, clock)
	}
	if b, err := h.pickSeed(ctx, clock); b != nil || err != nil {
		return b, err
	}
	return h.pickOwn(ctx)
}

// pickSeed returns the next block of a seed: of the votes in the form that
// worked, of the centroids in the first one.
func (h *growHeal) pickSeed(ctx context.Context, clock *healClock) (*healBlock, error) {
	if h.cfg.votes() {
		return h.pickVotes(ctx, clock)
	}
	return h.pick(ctx, clock)
}

// run takes one block from its pick to its apply, and tells whether there
// was one. read runs what reads the index, with the index held as a search
// holds it, and write what writes to it, alone: the block is loaded and read
// in several short holds, ranks and offers with nothing held, and is applied
// in one. A block that finds the index changed under it is dropped, and so is
// one whose hold fails; a completion dropped so waits in line again, to be
// found from the start.
func (h *growHeal) run(ctx context.Context, read, write healHold) (worked bool, err error) {
	return h.runClocked(ctx, read, write, nil)
}

// runClocked is run, with what the block does between and within its holds
// on the given clock (grow_heal_timing.go): nil measures nothing.
func (h *growHeal) runClocked(ctx context.Context, read, write healHold, clock *healClock) (worked bool, err error) {
	var b *healBlock
	err = read(func() (err error) {
		if b, err = h.pickAny(ctx, clock); b != nil && err == nil {
			// What its first piece reads, it reads with nothing held before
			// the next hold (grow_heal_prefetch.go).
			b.planNext()
		}
		return err
	})
	if err != nil || b == nil {
		return false, err
	}
	if h.picked != nil {
		h.picked()
	}
	b.clock = clock
	task, completed := b.task, false
	defer func() {
		if task != nil {
			clock.lap(healComputeFree)
			if completed {
				h.markCompleted(b)
				h.completed(task)
			} else {
				// Not done, whatever stopped it: found again from the start.
				h.requeueCompletion(task, false)
			}
			clock.lap(healWaitPick)
		}
		h.done(b)
	}()
	// reading runs a step of the block that reads the index, a piece a hold,
	// until it is done or the block is stale. Before every hold the rows the
	// hold before planned are read with nothing held, and every hold plans
	// those of the next.
	reading := func(piece func() (bool, error)) (stale bool, err error) {
		for done := false; !done; {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			b.prefetch(ctx)
			err := read(func() (err error) {
				if stale = b.stale(); !stale {
					if done, err = piece(); err == nil {
						b.planNext()
					}
				}
				return err
			})
			if err != nil || stale {
				return stale, err
			}
		}
		return false, nil
	}

	if b.voting {
		// The votes of the seed, and its block made of them.
		var stale bool
		if !b.votesKept {
			stale, err = reading(func() (bool, error) { return b.voteSome(healLoadStep) })
		}
		if err == nil && !stale {
			err = read(func() error {
				if err := h.compose(ctx, b); err != nil {
					return err
				}
				// The first postings it loads, if it was made.
				b.planNext()
				return nil
			})
		}
		if err != nil {
			return false, err
		}
		if stale || b.gone || b.waited {
			switch {
			case stale:
				b.stats.VoteStale++
			case b.gone:
				b.stats.VoteGone++
			default:
				b.stats.VoteWaits++
			}
			return true, nil
		}
	}
	if task != nil && !task.detected {
		// Who of a completion is badly covered, and its block once its
		// postings are free. What was found is read in the hold that takes
		// them: a vector of it that left the index between two holds
		// (forgetCompleting, with the index held for writing) emptied it, to
		// be found again from the start.
		for found := false; !found; {
			for done := false; !done; {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				if err := read(func() (err error) {
					done, err = b.detectSome(ctx, healDetectStep)
					return err
				}); err != nil {
					return false, err
				}
			}
			none, claimed := false, false
			if err := read(func() error {
				clock.lap(healComputeHeld)
				h.pickMu.Lock()
				clock.lap(healWaitPick)
				found = task.detected
				none = found && len(task.bad) == 0
				if claimed = found && !none && !h.anyBusy(task.posts); claimed {
					h.claimCompletion(b)
				}
				h.pickMu.Unlock()
				if claimed {
					// The first postings it loads, planned with pickMu let go:
					// it locks them.
					b.planNext()
				}
				return nil
			}); err != nil {
				return false, err
			}
			switch {
			case !found:
				// Emptied since its detection ended: found again.
				b.stats.CompleteFoundAgain++
			case none:
				// Nobody of it is badly covered.
				b.stats.CompleteNoneBad++
				completed = true
				return true, nil
			case !claimed:
				// It waits in line, with what was found, for its postings.
				b.stats.CompleteRequeued++
				clock.lap(healComputeFree)
				h.requeueCompletion(task, true)
				clock.lap(healWaitPick)
				task = nil
				return true, nil
			}
		}
	}

	stale, err := reading(func() (bool, error) { return b.loadSome(healLoadStep) })
	if err == nil && !stale {
		if b.kind == healByCompletion {
			// What it reads of the completion changes only with the index
			// held for writing (forgetCompleting): one emptied since its
			// block took its postings is stale (healBlock.stale), and found
			// again, not let go with nobody to rank.
			stale, err = reading(func() (bool, error) {
				b.prepareCompletion()
				return true, nil
			})
			b.stats.CompleteLoads += int64(len(b.posts))
		} else {
			b.prepare()
		}
		if err == nil && !stale && b.kind != healByCentroid && len(b.rankers) == 0 {
			// Nobody of what the search loaded is left to heal.
			if b.kind == healByQuery {
				b.stats.RecordsEmpty++
			}
			completed = true
			return true, nil
		}
		if err == nil && !stale {
			b.readFor = healReadToRank
			stale, err = reading(func() (bool, error) { return b.readSome(healReadStep) })
		}
	}
	if err == nil && !stale {
		if err = b.rank(); err == nil {
			b.readFor = healReadToOffer
			stale, err = reading(func() (bool, error) { return b.readSome(healReadStep) })
		}
	}
	byCode := b.byCode()
	if err == nil && !stale && byCode {
		// Which old lists take an offer by code, and their exact vectors.
		b.decide()
		b.readFor = healReadToOffer
		stale, err = reading(func() (bool, error) { return b.readSome(healReadStep) })
	}
	if err != nil {
		return false, err
	}
	if stale {
		b.aborted(false)
		return true, nil
	}
	switch {
	case byCode:
		err = b.offerByCode()
	case b.kind == healByCompletion:
		err = b.offerCompletion()
	default:
		err = b.offer()
	}
	if err != nil {
		return false, err
	}
	if byCode {
		// A seed that settles by this block reads its deposits exactly now,
		// with the index held as a search holds it.
		stale, err = reading(func() (bool, error) {
			if b.settling = h.settles(b); b.settling {
				b.wantFlush()
			}
			return true, nil
		})
		if err == nil && !stale && b.settling {
			b.readFor = healReadToFlush
			if stale, err = reading(func() (bool, error) { return b.readSome(healReadStep) }); err == nil && !stale {
				if hook := h.cfg.beforeFlush; hook != nil {
					hook(ctx)
				}
				err = b.flush()
			}
		}
		if err != nil {
			return false, err
		}
		if stale {
			b.aborted(false)
			return true, nil
		}
	}
	if hook := h.cfg.beforeApply; hook != nil {
		hook(ctx)
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	applied := false
	err = write(func() (err error) {
		applied, err = h.apply(b)
		return err
	})
	completed = applied && err == nil
	return true, err
}
