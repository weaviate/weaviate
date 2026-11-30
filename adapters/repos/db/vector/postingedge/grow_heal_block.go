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
	healByCentroid healKind = iota
	healByQuery
	healByOwn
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

	stats growHealStats
	dp    diskPosting
	raw   []byte
	top   topK
}

// reset empties the block for another crossing.
func (b *healBlock) reset() {
	b.posts, b.change, b.loaded = b.posts[:0], b.change[:0], 0
	b.own, b.hasOwn = 0, false
	b.cross, b.self, b.pairs, b.seedPairs = b.cross[:0], 0, b.pairs[:0], 0
	b.start = append(b.start[:0], 0)
	b.doc, b.post, b.flag, b.state = b.doc[:0], b.post[:0], b.flag[:0], b.state[:0]
	b.codes, b.edges = b.codes[:0], b.edges[:0]
	b.edgeStart = append(b.edgeStart[:0], 0)
	clear(b.cand)
	clear(b.work)
	b.cand, b.work, b.took = b.cand[:0], b.work[:0], b.took[:0]
	b.vecAt, b.vectors = b.vecAt[:0], b.vectors[:0]
	b.wantVectors, b.wantLists, b.vectorsRead, b.listsRead = b.wantVectors[:0], b.wantLists[:0], 0, 0
	b.rankers, b.keptStart, b.kept = b.rankers[:0], b.keptStart[:0], b.kept[:0]
	b.entered = b.entered[:0]
	b.stats = growHealStats{}
}

// newBlock returns an empty block of the given kind, with what its crossing
// reads of the index as it is now. The caller holds what a search holds.
func (h *growHeal) newBlock(kind healKind) *healBlock {
	g := h.g
	b, _ := h.blocks.Get().(*healBlock)
	if b == nil {
		b = &healBlock{}
	}
	b.reset()
	b.h, b.kind = h, kind
	b.seq, b.removed = g.seq, g.removedSeq
	b.scan, b.provider, b.kernel = scanCodec(g.st), g.provider, h.cfg.kernel
	b.words, b.dims, b.limit = g.meta.ScanCodeWords, g.meta.Dims, g.meta.Neighbors
	b.keep = h.cfg.keep
	if kind != healByCentroid {
		b.keep = h.cfg.demandKeep
	}
	return b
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
// the policy, among those that are in no block in flight and not among the
// given ones, and what is kept of it: nil if there is none. The caller holds
// pickMu.
func (h *growHeal) bestSeed(waiting []uint32) (uint32, *healPosting) {
	var (
		best   uint32
		bestHP *healPosting
	)
	for p, hp := range h.postings {
		if hp.recent <= 0 || slices.Contains(waiting, p) {
			continue
		}
		if _, busy := h.busy[p]; busy {
			continue
		}
		if bestHP == nil || h.cfg.seed.before(p, hp, best, bestHP) {
			best, bestHP = p, hp
		}
	}
	return best, bestHP
}

// crossedWith tells whether an open posting has crossed with posting q since
// its last change: with q itself, or with a posting q was split from, whose
// members q's were then.
func (h *growHeal) crossedWith(hp *healPosting, q uint32) bool {
	for range healLineage {
		if _, found := slices.BinarySearch(hp.crossed, q); found {
			return true
		}
		parent, born := h.parent[q]
		if !born {
			return false
		}
		q = parent
	}
	return false
}

// nextOf returns the next postings open posting p crosses with: of its
// nearest by the centroid graph, nearest first, the first k it has not
// crossed with since its last change. taken tells that one of them is in a
// block in flight; with loose those are passed over instead. The nearest of a
// posting are kept with it, and asked of the graph again, twice as many, when
// they run out, or when one of them was retired since. The caller holds what
// a search holds, and pickMu.
func (h *growHeal) nextOf(ctx context.Context, p uint32, hp *healPosting, k int, stats *growHealStats,
) (next []uint32, taken bool, err error) {
	g := h.g
	if len(hp.crossed) >= h.cfg.maxPairs {
		return nil, false, nil
	}
	for asks := 0; ; asks++ {
		next, taken = next[:0], false
		gone := false
		for _, q := range hp.near {
			if q == p {
				continue
			}
			if int(q) >= len(g.retired) || g.retired[q] {
				gone = true
				continue
			}
			if h.crossedWith(hp, q) {
				continue
			}
			if _, busy := h.busy[q]; busy {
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
		centroid, err := g.st.centroids.vector(p)
		if err != nil {
			return nil, false, errors.Wrapf(err, "the centroid of posting %d", p)
		}
		ids, err := g.st.centroids.nearest(ctx, centroid, limit)
		if err != nil {
			return nil, false, errors.Wrapf(err, "the nearest postings of %d", p)
		}
		stats.GraphQueries++
		hp.near = hp.near[:0]
		for _, id := range ids {
			hp.near = append(hp.near, uint32(id))
		}
		hp.asked, hp.whole = limit, len(ids) < limit
	}
}

// pick returns the next block of the centroids, with its postings taken, or
// nil if no open posting can be the seed of one now: there is none, or each
// waits for a block in flight. The seed is the first open posting by the
// policy, and its block the seed and the next postings it crosses with. The
// caller holds what a search holds.
func (h *growHeal) pick(ctx context.Context) (*healBlock, error) {
	if h.cfg.noCentroidBlocks || len(h.postings) == 0 {
		return nil, nil
	}
	clock := time.Now()
	var stats growHealStats
	h.pickMu.Lock()
	defer func() {
		h.pickMu.Unlock()
		stats.PickTime = time.Since(clock)
		h.statsMu.Lock()
		h.stats.add(&stats)
		h.statsMu.Unlock()
	}()
	var waiting []uint32
	for range healPickTries {
		seed, hp := h.bestSeed(waiting)
		if hp == nil {
			return nil, nil
		}
		next, taken, err := h.nextOf(ctx, seed, hp, h.cfg.blockPostings-1, &stats)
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
		b.posts = append(append(b.posts, seed), next...)
		if err := h.pairsOf(ctx, b, &stats); err != nil {
			h.blocks.Put(b)
			return nil, err
		}
		for _, p := range b.posts {
			h.busy[p] = struct{}{}
		}
		return b, nil
	}
	return nil, nil
}

// pairsOf tells what a block of the centroids crosses. Every posting is
// crossed with the seed; with itself, in the first block it is in since its
// last change, if it has recent vectors; and with another that is not the
// seed only when one of the two is open and the other is among the next
// postings it would cross with. The caller holds what a search holds, and
// pickMu.
func (h *growHeal) pairsOf(ctx context.Context, b *healBlock, stats *growHealStats) error {
	n := len(b.posts)
	k := h.cfg.blockPostings - 1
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
			next, _, err := h.nextOf(ctx, b.posts[j], open[j], k, stats)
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
// postings was retired, or a list of one of them was written. The caller
// holds what a search holds.
func (b *healBlock) stale() bool {
	g := b.h.g
	if g.removedSeq != b.removed {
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
	dists, read, err := g.distsOf(p, docID)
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
// every member a copy of what the crossing reads of it. The caller holds what
// a search holds.
func (b *healBlock) loadSome(postings int) (done bool, err error) {
	h := b.h
	g := h.g
	clock := time.Now()
	defer func() { b.stats.LoadTime += time.Since(clock) }()
	dp := &b.dp
	for ; postings > 0 && b.loaded < len(b.posts); postings-- {
		j, p := b.loaded, b.posts[b.loaded]
		dp.bytes = [3]int{}
		if err := g.fetchMembers(p, dp); err != nil {
			return false, err
		}
		if err := g.fetchLists(p, dp); err != nil {
			return false, err
		}
		if err := g.joinLists(p, dp); err != nil {
			return false, err
		}
		b.stats.PostingsLoaded++
		b.stats.RowsRead.add(2, dp.bytes[diskBlockMembers]+dp.bytes[diskBlockEdges])
		b.codes = append(b.codes, dp.codes...)
		for i, docID := range dp.docIDs {
			state := h.state[docID]
			flag := uint8(0)
			var cand *healList
			if !g.holds(docID) {
				flag = healIsGone
			} else if state&healRecentBit != 0 {
				flag = healIsRecent
				r := h.recents[uint32(docID)]
				switch {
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
			b.doc, b.post = append(b.doc, uint32(docID)), append(b.post, uint16(j))
			b.flag, b.state = append(b.flag, flag), append(b.state, state)
			b.edges = append(b.edges, dp.edgesOfMember(i)...)
			b.edgeStart = append(b.edgeStart, uint32(len(b.edges)))
			b.cand, b.work = append(b.cand, cand), append(b.work, nil)
			b.took, b.vecAt = append(b.took, 0), append(b.vecAt, -1)
		}
		b.start = append(b.start, int32(len(b.doc)))
		b.loaded++
	}
	return b.loaded == len(b.posts), nil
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
				if !centroid {
					b.stats.DemandRecent++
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
// yet, and tells whether all are. The caller holds what a search holds.
func (b *healBlock) readSome(reads int) (done bool, err error) {
	g := b.h.g
	clock := time.Now()
	defer func() { b.stats.LoadTime += time.Since(clock) }()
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
	}
	for ; reads > 0 && b.listsRead < len(b.wantLists); reads-- {
		place := b.wantLists[b.listsRead]
		list := b.list(place)
		dists, read, err := g.distsOf(b.posts[b.post[place]], uint64(b.doc[place]))
		if err != nil {
			return false, err
		}
		if len(dists) != len(list) {
			return false, errors.Errorf("doc %d has %d edges and %d distances", b.doc[place], len(list), len(dists))
		}
		if read > 0 {
			b.stats.DistsRead.add(1, read)
		}
		room := max(b.limit, len(list))
		work := &healOld{
			list: make([]uint32, len(list), room), dists: make([]float32, len(list), room), holes: healHoles(b.state[place]),
		}
		copy(work.list, list)
		copy(work.dists, dists)
		b.work[place] = work
		b.listsRead++
	}
	return b.vectorsRead == len(b.wantVectors) && b.listsRead == len(b.wantLists), nil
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
	defer func() { b.stats.RankTime += time.Since(clock) }()
	centroid := b.kind == healByCentroid
	b.keptStart = append(b.keptStart[:0], 0)
	for _, la := range b.rankers {
		j := int(b.post[la])
		var vector []float32
		if b.kernel.vectors() {
			vector = b.vector(la)
		}
		ranker := b.kernel.ranker(b.scan, vector, b.code(la))
		b.top.reset(b.keep)
		if centroid {
			mask := b.cross[j] | b.self&(1<<uint(j))
			for ; mask != 0; mask &= mask - 1 {
				if err := b.scanPosting(ranker, la, bits.TrailingZeros32(mask)); err != nil {
					return err
				}
			}
		} else {
			for t := range b.posts {
				if err := b.scanPosting(ranker, la, t); err != nil {
					return err
				}
			}
		}
		for _, candidate := range b.top.items {
			lb := int32(candidate.id)
			b.kept = append(b.kept, lb)
			b.wantVector(lb)
			// An old vector of another posting takes the offer in its list.
			if b.flag[lb]&healIsRecent == 0 && int(b.post[lb]) != j {
				b.wantList(lb)
			}
		}
		b.wantVector(la)
		if b.flag[la]&healIsRecent == 0 {
			b.wantList(la)
		}
		b.keptStart = append(b.keptStart, int32(len(b.kept)))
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
			same := b.post[lb] == j
			b.give(la, lb, dist, same)
			b.give(lb, la, dist, same)
		}
	}
	return nil
}

// apply writes what a block changed, in one step of the index, and notes
// what it did. A block the index changed under is dropped instead, and
// applied tells which. The caller writes alone.
func (h *growHeal) apply(b *healBlock) (applied bool, err error) {
	g := h.g
	clock := time.Now()
	defer func() { b.stats.ApplyTime += time.Since(clock) }()
	if b.stale() || b.marked() {
		b.stats.BlocksAborted++
		return false, nil
	}
	pending, rows, rowDists := g.stats.PendingLog, g.stats.RowWrites, g.stats.RowDists
	var records, journaled int64
	if g.journal != nil {
		records, journaled = g.journal.records, g.journal.bytes
	}
	// A hold of the index, as that of a batch of inserts: the rows it writes
	// because what waits is past its budget have the quota of one.
	g.beginHold()
	err = g.step(func() error { return h.write(b) })
	g.endHold()
	if err != nil {
		return false, err
	}
	b.stats.Blocks++
	switch b.kind {
	case healByCentroid:
		b.stats.CentroidBlocks++
	case healByQuery:
		b.stats.QueryBlocks++
	case healByOwn:
		b.stats.OwnBlocks++
	}
	b.stats.BlockPending.add(int(g.stats.PendingLog.N-pending.N), int(g.stats.PendingLog.Bytes-pending.Bytes))
	b.stats.BlockRows.add(int(g.stats.RowWrites.N-rows.N),
		int(g.stats.RowWrites.Bytes-rows.Bytes+g.stats.RowDists.Bytes-rowDists.Bytes))
	if g.journal != nil {
		b.stats.BlockJournal.add(int(g.journal.records-records), int(g.journal.bytes-journaled))
	}
	return true, nil
}

// write is apply, inside its step: the lists that changed, the bytes of the
// healing that changed, and what the healing keeps in memory.
func (h *growHeal) write(b *healBlock) error {
	g := h.g
	side := g.st.side
	g.wrote()
	g.touched = g.touched[:0]
	for j, p := range b.posts {
		written := false
		for place := b.start[j]; place < b.start[j+1]; place++ {
			var (
				list  []uint32
				dists []float32
			)
			if b.flag[place]&(healIsRecent|healRanks) == healIsRecent|healRanks {
				// Of its nearest, those outside its posting are its edges:
				// its list is written if it is not the one the index holds.
				cand := b.cand[place]
				list, dists = make([]uint32, 0, len(cand.ids)), make([]float32, 0, len(cand.ids))
				for i, u := range cand.ids {
					if side.postingOf[u] != p && g.holds(uint64(u)) {
						list, dists = append(list, u), append(dists, cand.dists[i])
					}
				}
			} else if work := b.work[place]; work != nil && work.changed {
				list, dists = work.list, work.dists
			} else {
				continue
			}
			held := b.list(place)
			if slices.Equal(held, list) && b.flag[place]&healIsFirst == 0 {
				// The list it has. That of a first crossing is written
				// anyway: the distances of a provisional list are estimates.
				continue
			}
			if err := g.edgeStore.replace(p, uint64(b.doc[place]), held, list, dists); err != nil {
				return err
			}
			written = true
			b.stats.ListsWritten.add(1, 1+8*len(list))
		}
		if written {
			g.listSeq[p] = g.seq
		}
	}
	for at, docID := range b.doc {
		place := int32(at)
		if b.flag[place]&(healIsRecent|healRanks) == healIsRecent|healRanks {
			if r := h.recents[docID]; r != nil {
				// It entered a crossing: its notices go, and its nearest are
				// those the crossing left.
				h.dropNotices(docID, r)
				r.cand = b.cand[place]
			}
		} else if work := b.work[place]; work != nil && work.filled > 0 {
			state := h.state[docID]
			if err := h.set(docID, state&(healRecentBit|healTriedBit)|uint8(work.holes)<<healHolesShift); err != nil {
				return err
			}
		}
	}
	var err error
	if b.kind == healByCentroid {
		err = h.crossed(b)
	} else {
		err = h.demanded(b)
	}
	if err != nil {
		return err
	}
	return g.edgeStore.settle()
}

// cross notes that the posting crossed with posting q.
func (hp *healPosting) cross(q uint32) {
	if at, found := slices.BinarySearch(hp.crossed, q); !found {
		hp.crossed = slices.Insert(hp.crossed, at, q)
	}
}

// crossed notes what a block of the centroids crossed, on the side of every
// posting of it that has not changed since the block was picked, and settles
// its seed if the stop rule says so, or if it has crossed with as many
// postings as a seed may.
func (h *growHeal) crossed(b *healBlock) error {
	n := len(b.posts)
	unchanged := func(j int) *healPosting {
		hp := h.postings[b.posts[j]]
		if hp == nil || hp.change != b.change[j] {
			return nil
		}
		return hp
	}
	for _, pair := range b.pairs {
		if hp := unchanged(int(pair.a)); hp != nil {
			hp.cross(b.posts[pair.b])
		}
		if hp := unchanged(int(pair.b)); hp != nil {
			hp.cross(b.posts[pair.a])
		}
	}
	for j := range n {
		if b.self&(1<<uint(j)) == 0 {
			continue
		}
		b.stats.SelfCrossings++
		if hp := unchanged(j); hp != nil {
			hp.self = true
		}
	}
	b.stats.Pairs += int64(len(b.pairs))
	b.stats.SeedPairs += int64(b.seedPairs)
	b.stats.NearPairs += int64(len(b.pairs) - b.seedPairs)

	seed := unchanged(0)
	if seed == nil {
		// It received vectors since the block was picked, or is not open any
		// more: this block decides nothing of it.
		return nil
	}
	seed.blocks++
	entered, recent := 0, 0
	for t := 1; t < n; t++ {
		entered += int(b.entered[t]) + int(b.entered[t*n])
	}
	for place := b.start[0]; place < b.start[1]; place++ {
		if b.flag[place]&healIsRecent != 0 {
			recent++
		}
	}
	capped := len(seed.crossed) >= h.cfg.maxPairs
	if !capped && !h.cfg.settled(entered, recent, b.seedPairs, h.cfg.threshold) {
		return nil
	}
	p, pairs, blocks := b.posts[0], len(seed.crossed), seed.blocks
	for place := b.start[0]; place < b.start[1]; place++ {
		if b.flag[place]&healIsRecent == 0 {
			continue
		}
		// What its nearest lack to be as many as a list holds are its holes.
		if err := h.heal(b.doc[place], b.limit-len(b.cand[place].ids)); err != nil {
			return err
		}
	}
	delete(h.postings, p)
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
	return nil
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
	h.pickMu.Lock()
	for _, p := range b.posts {
		delete(h.busy, p)
	}
	if b.hasOwn {
		h.line = append(h.line, b.own)
	}
	h.pickMu.Unlock()
	h.statsMu.Lock()
	h.stats.add(&b.stats)
	h.statsMu.Unlock()
	h.blocks.Put(b)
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
func (h *growHeal) pickAny(ctx context.Context) (*healBlock, error) {
	if b := h.pickRecord(); b != nil {
		return b, nil
	}
	if !h.cfg.demandSearches {
		return h.pick(ctx)
	}
	h.pickMu.Lock()
	h.turn++
	own := h.turn%2 == 1
	h.pickMu.Unlock()
	if own {
		if b, err := h.pickOwn(ctx); b != nil || err != nil {
			return b, err
		}
		return h.pick(ctx)
	}
	if b, err := h.pick(ctx); b != nil || err != nil {
		return b, err
	}
	return h.pickOwn(ctx)
}

// run takes one block from its pick to its apply, and tells whether there
// was one. read runs what reads the index, with the index held as a search
// holds it, and write what writes to it, alone: the block is loaded and read
// in several short holds, ranks and offers with nothing held, and is applied
// in one. A block that finds the index changed under it is dropped, and so is
// one whose hold fails.
func (h *growHeal) run(ctx context.Context, read, write healHold) (worked bool, err error) {
	var b *healBlock
	err = read(func() (err error) {
		b, err = h.pickAny(ctx)
		return err
	})
	if err != nil || b == nil {
		return false, err
	}
	defer h.done(b)
	// reading runs a step of the block that reads the index, a piece a hold,
	// until it is done or the block is stale.
	reading := func(piece func() (bool, error)) (stale bool, err error) {
		for done := false; !done; {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			err := read(func() (err error) {
				if stale = b.stale(); !stale {
					done, err = piece()
				}
				return err
			})
			if err != nil || stale {
				return stale, err
			}
		}
		return false, nil
	}
	stale, err := reading(func() (bool, error) { return b.loadSome(healLoadStep) })
	if err == nil && !stale {
		b.prepare()
		if b.kind != healByCentroid && len(b.rankers) == 0 {
			// Nobody of what the search loaded is left to heal.
			if b.kind == healByQuery {
				b.stats.RecordsEmpty++
			}
			return true, nil
		}
		stale, err = reading(func() (bool, error) { return b.readSome(healReadStep) })
	}
	if err == nil && !stale {
		if err = b.rank(); err == nil {
			stale, err = reading(func() (bool, error) { return b.readSome(healReadStep) })
		}
	}
	if err != nil {
		return false, err
	}
	if stale {
		b.stats.BlocksAborted++
		return true, nil
	}
	if err := b.offer(); err != nil {
		return false, err
	}
	err = write(func() error {
		_, err := h.apply(b)
		return err
	})
	return true, err
}
