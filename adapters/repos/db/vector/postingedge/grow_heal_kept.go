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
	"math/bits"
	"slices"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
)

// The CPU of the healing as one package (fix 3 of the diagnosis of 2
// December, heal1m/diag/brief-fix3.md): what the blocks decide is the same,
// with less of the process spent reading, decoding, allocating and hashing.
//
//   - The members of the postings, by posting: their doc ids and their scan
//     codes as decoded from the row of members, kept in memory while the row
//     is the one they were read from (healKept). A block that loads a posting,
//     and the votes of a seed, take them from there, with no read of the
//     store; a miss reads the row, as before, and keeps it. The index keeps
//     the routing code of every vector in memory (sidecar), but that is the
//     short code of 512 bits; the scan code of the postings is the full one.
//   - The buffers of a block are its own and kept from block to block: the
//     blocks are kept by the healing (blockFree), not by a sync.Pool that the
//     collector empties; the rows of the votes are decoded into the block,
//     and the lists they take are copied into one buffer of it; the
//     distances of a list are decoded into a buffer; the copies of the old
//     lists a crossing offers to are the block's; and a deposit is copied
//     only when the block changes it.
//   - The maps of a block, by doc id or by posting, are a table by open
//     addressing that is emptied by a generation (healIDTable), or arrays by
//     posting stamped with a generation (healStamped).
//
// healConfig.noFastPath, for the tests, has every part as it was.

// healKept is what the healing keeps of the members of a posting: their doc
// ids and their scan codes, in the order of the row, as read when the row
// had been written seq times (growIndex.memberSeq) and the posting had size
// members. It is never changed: whoever has it reads it.
type healKept struct {
	seq    uint64
	size   uint32
	docIDs []uint64
	codes  []uint64
}

// healKeptOverhead is the heap of a healKept besides its two arrays.
const healKeptOverhead = 64

// heap returns the heap a healKept takes.
func (k *healKept) heap() int64 {
	return int64(8*cap(k.docIDs)+8*cap(k.codes)) + healKeptOverhead
}

// keptOf returns the members the healing keeps of posting p, if they are
// those of the row of members as the index holds it now: nil if it keeps none
// or they were read before the last write to the row. The caller holds what
// a search holds.
func (h *growHeal) keptOf(p uint32) *healKept {
	if h.cfg.noFastPath {
		return nil
	}
	h.keptMu.RLock()
	var k *healKept
	if int(p) < len(h.kept) {
		k = h.kept[p]
	}
	h.keptMu.RUnlock()
	g := h.g
	if k == nil || k.seq != g.memberSeqOf(p) || int(p) >= len(g.size) || k.size != g.size[p] {
		return nil
	}
	return k
}

// keepMembers keeps the members of posting p as read from its row, which is
// the one the index holds now. The caller holds what a search holds.
func (h *growHeal) keepMembers(p uint32, docIDs, codes []uint64) {
	if h.cfg.noFastPath {
		return
	}
	g := h.g
	if int(p) >= len(g.size) || int(g.size[p]) != len(docIDs) || int(p) >= len(g.retired) || g.retired[p] {
		return
	}
	k := &healKept{seq: g.memberSeqOf(p), size: g.size[p], docIDs: slices.Clone(docIDs), codes: slices.Clone(codes)}
	h.keptMu.Lock()
	defer h.keptMu.Unlock()
	if int(p) >= len(h.kept) {
		h.kept = append(h.kept, make([]*healKept, int(p)+1-len(h.kept))...)
	}
	if old := h.kept[p]; old != nil {
		h.keptBytes -= old.heap()
		h.keptPostings--
	}
	h.kept[p] = k
	h.keptBytes += k.heap()
	h.keptPostings++
	h.keptPeak = max(h.keptPeak, h.keptBytes)
}

// forgetMembers forgets the members the healing keeps of posting p: its row
// of members was written, or it was retired. The caller writes alone.
func (h *growHeal) forgetMembers(p uint32) {
	h.keptMu.Lock()
	defer h.keptMu.Unlock()
	if int(p) >= len(h.kept) || h.kept[p] == nil {
		return
	}
	h.keptBytes -= h.kept[p].heap()
	h.keptPostings--
	h.kept[p] = nil
}

// keptHeap returns the heap of the members kept, the most it was since the
// index opened, and the postings kept.
func (h *growHeal) keptHeap() (now, peak int64, postings int) {
	h.keptMu.RLock()
	defer h.keptMu.RUnlock()
	return h.keptBytes, h.keptPeak, h.keptPostings
}

// membersOf puts into dp.docIDs the members of posting p a block loads, and
// returns their codes: those the healing keeps, if it keeps them as the row
// is now; otherwise those read with no lock held, if pre has them, or read
// here; these are kept. With verifyKept, those kept are checked against the
// row. read tells whether the row of members was read. The caller holds what
// a search holds.
func (b *healBlock) membersOf(p uint32, dp *diskPosting, pre *healPre) (codes []uint64, read bool, err error) {
	h := b.h
	g := h.g
	if k := h.keptOf(p); k != nil {
		b.stats.KeptHits++
		dp.docIDs = append(dp.docIDs[:0], k.docIDs...)
		dp.bytes[diskBlockMembers] = 0
		if h.cfg.verifyKept {
			if err := b.verifyKept(p, k); err != nil {
				return nil, false, err
			}
		}
		return k.codes, false, nil
	}
	if pre == nil || pre.what&healPreMembers == 0 {
		b.clock.lap(healComputeHeld)
		err := g.fetchMembers(p, dp)
		b.clock.lap(healStoreRows)
		if err != nil {
			return nil, false, err
		}
	}
	if !h.cfg.noFastPath {
		b.stats.KeptMisses++
		h.keepMembers(p, dp.docIDs, dp.codes)
	}
	return dp.codes, true, nil
}

// verifyKept reads the row of members of posting p and fails if it is not
// what the healing keeps of it (healConfig.verifyKept, for the tests). The
// caller holds what a search holds.
func (b *healBlock) verifyKept(p uint32, k *healKept) error {
	var dp diskPosting
	if err := b.h.g.fetchMembers(p, &dp); err != nil {
		return err
	}
	if !slices.Equal(dp.docIDs, k.docIDs) || !slices.Equal(dp.codes, k.codes) {
		return errors.Errorf("STOP: the members kept of posting %d are not those of its row", p)
	}
	b.stats.KeptVerified++
	return nil
}

// healIDTable maps doc ids to places by open addressing, with linear
// probing. It is emptied by a new generation, in the time of nothing: a slot
// whose stamp is not the generation is empty.
type healIDTable struct {
	keys  []uint32
	vals  []int32
	stamp []uint32
	gen   uint32
	n     int
	shift uint32
}

// reset empties the table.
func (t *healIDTable) reset() {
	t.n = 0
	t.gen++
	if t.gen == 0 {
		clear(t.stamp)
		t.gen = 1
	}
}

// slot is where the probe of key k starts.
func (t *healIDTable) slot(k uint32) int {
	return int((k * 0x9E3779B1) >> t.shift)
}

// get returns the value of key k, and whether it is in the table.
func (t *healIDTable) get(k uint32) (int32, bool) {
	if t.n == 0 {
		return 0, false
	}
	mask := len(t.keys) - 1
	for i := t.slot(k); ; i = (i + 1) & mask {
		if t.stamp[i] != t.gen {
			return 0, false
		}
		if t.keys[i] == k {
			return t.vals[i], true
		}
	}
}

// put sets the value of key k, over the one it had.
func (t *healIDTable) put(k uint32, v int32) {
	if 2*(t.n+1) > len(t.keys) {
		t.grow()
	}
	mask := len(t.keys) - 1
	for i := t.slot(k); ; i = (i + 1) & mask {
		if t.stamp[i] != t.gen {
			t.keys[i], t.vals[i], t.stamp[i] = k, v, t.gen
			t.n++
			return
		}
		if t.keys[i] == k {
			t.vals[i] = v
			return
		}
	}
}

// grow doubles the room of the table, at least 64 slots, with what it holds.
func (t *healIDTable) grow() {
	keys, vals, stamp, gen := t.keys, t.vals, t.stamp, t.gen
	size := max(64, 2*len(keys))
	t.keys, t.vals, t.stamp = make([]uint32, size), make([]int32, size), make([]uint32, size)
	t.gen, t.n = 1, 0
	t.shift = uint32(32 - bits.Len(uint(size-1)))
	for i, s := range stamp {
		if s == gen {
			t.put(keys[i], vals[i])
		}
	}
}

// healStamped is an array of values by a small number, a posting, stamped
// with a generation: a value whose stamp is not the generation is not set.
// It is emptied by a new generation.
type healStamped[T any] struct {
	vals  []T
	stamp []uint32
	gen   uint32
}

// reset empties the array, with room for the numbers below n.
func (s *healStamped[T]) reset(n int) {
	if n > len(s.vals) {
		s.vals = append(s.vals, make([]T, n-len(s.vals))...)
		s.stamp = append(s.stamp, make([]uint32, n-len(s.stamp))...)
	}
	s.gen++
	if s.gen == 0 {
		clear(s.stamp)
		s.gen = 1
	}
}

// get returns the value of number i, and whether it is set.
func (s *healStamped[T]) get(i uint32) (T, bool) {
	if int(i) >= len(s.vals) || s.stamp[i] != s.gen {
		var zero T
		return zero, false
	}
	return s.vals[i], true
}

// set sets the value of number i, with room for it.
func (s *healStamped[T]) set(i uint32, v T) {
	if int(i) >= len(s.vals) {
		n := int(i) + 1
		s.vals = append(s.vals, make([]T, n-len(s.vals))...)
		s.stamp = append(s.stamp, make([]uint32, n-len(s.stamp))...)
	}
	s.vals[i], s.stamp[i] = v, s.gen
}

// healBlockFree is how many blocks the healing keeps for the next ones: more
// than ever cross at once.
const healBlockFree = 256

// takeBlock returns a block the healing kept, or a new one.
func (h *growHeal) takeBlock() *healBlock {
	h.blockMu.Lock()
	defer h.blockMu.Unlock()
	if n := len(h.blockFree); n > 0 {
		b := h.blockFree[n-1]
		h.blockFree[n-1] = nil
		h.blockFree = h.blockFree[:n-1]
		return b
	}
	return &healBlock{}
}

// poolBytes counts the heap of the largest buffers of the blocks the healing
// keeps for the next ones (blockFree): their exact vectors, codes, members
// and lists. It never shrinks while the backlog lasts: a block keeps the room
// the largest crossing it held took (letGoOfBlocks).
func (h *growHeal) poolBytes() (blocks int, bytes int64) {
	h.blockMu.Lock()
	defer h.blockMu.Unlock()
	for _, b := range h.blockFree {
		bytes += int64(4*cap(b.vectors) + 8*cap(b.codes) + 4*cap(b.edges) + 4*cap(b.edgeStart) + 4*cap(b.doc) +
			2*cap(b.post) + cap(b.flag) + cap(b.state) + 4*cap(b.kept) + 4*cap(b.keptDist) + 4*cap(b.vecAt) + 8*cap(b.cand) +
			8*cap(b.work) + 8*cap(b.dep) + 16*cap(b.est) + 24*cap(b.estVec) + 4*cap(b.voteArena) + 4*cap(b.distBuf))
	}
	return len(h.blockFree), bytes
}

// letGoOfBlocks lets go of the blocks kept for the next ones, with their
// buffers, once the backlog is empty: no vector is recent, and nothing is
// left to cross for those that were, no completion waiting or in flight and
// no block in flight (the user's order of 4 December). While recent vectors
// wait the blocks are kept: the buffers of the largest crossing a block held
// stay with it, which after the healing of an index in memory that opened,
// where every vector is recent, came to 5.99 GB at 1M. Only blocks done are
// kept, so none that a block in flight uses is let go; whichever comes next
// takes a new block. The last block done of a backlog lets go of the pool,
// itself with it, of the distances kept in memory and of the members kept of
// the postings. The caller holds nothing of the index.
func (h *growHeal) letGoOfBlocks() {
	if h.recentN.Load() != 0 {
		return
	}
	h.pickMu.Lock()
	idle := len(h.completions) == 0 && len(h.completing) == 0 && len(h.busy) == 0
	h.pickMu.Unlock()
	if !idle {
		return
	}
	h.blockMu.Lock()
	clear(h.blockFree)
	h.blockFree = nil
	h.blockMu.Unlock()
	// And the distances kept in memory, which the next backlog keeps again
	// (grow_heal_dists.go), and the members kept of the postings read: some
	// 200 bytes a member at 1536 dimensions, the doc id and the scan code,
	// which at 1M were half the heap of an index healed (the user's order of
	// 10 December). Nothing needs them: whoever finds none reads the row.
	// The distances are taken under keptMu too, so that of two blocks that
	// end together only one lets go of anything, and counts it.
	h.keptMu.Lock()
	distsBytes := int64(0)
	if d := h.dists.Swap(nil); d != nil {
		distsBytes = d.heap()
	}
	keptBytes, kept := h.keptBytes, h.kept != nil
	clear(h.kept)
	h.kept, h.keptBytes, h.keptPostings = nil, 0, 0
	h.keptMu.Unlock()
	// Counted when the distances or the members kept go: the blocks alone may
	// be put back by a block that ends next to this one, for the same emptying.
	if distsBytes > 0 || kept {
		h.countLetGo(keptBytes, distsBytes)
	}
}

// countLetGo counts a let-go of what the healing kept for a backlog that
// emptied, and logs it, one line a second at most: a line says how many
// let-goes there were since the index opened and since the last line, and
// the reads of the distances and of the members of the postings since the
// index opened, so that what each emptying cost in reads is the difference
// to the next line (the user's question of the night of 10 December on the
// emptyings in the middle of an import). The caller holds nothing of the
// index.
func (h *growHeal) countLetGo(keptBytes, distsBytes int64) {
	n := h.letGoes.Add(1)
	l := &h.letGoLog
	l.Lock()
	defer l.Unlock()
	now := time.Now()
	if !l.at.IsZero() && now.Sub(l.at) < healSettledLogEvery {
		return
	}
	since := n - l.logged
	l.at, l.logged = now, n
	h.statsMu.Lock()
	arrivals := h.stats.Arrivals
	read, fromMemory := h.stats.DistsRead.N, h.stats.DistsKept.N
	keptHits, keptMisses := h.stats.KeptHits, h.stats.KeptMisses
	h.statsMu.Unlock()
	if h.g.logger == nil {
		return
	}
	h.g.logger.WithFields(logrus.Fields{
		"action":          "postingedge_heal_let_go",
		"let_goes":        n,
		"since_last_line": since,
		"arrivals":        arrivals,
		"kept_bytes":      keptBytes,
		"dists_bytes":     distsBytes,
		"dists_read":      read,
		"dists_kept":      fromMemory,
		"kept_hits":       keptHits,
		"kept_misses":     keptMisses,
	}).Info("posting-edge healing: the backlog emptied, what it kept for it is let go")
}

// putBlock keeps a block, with its buffers, for the next one.
func (h *growHeal) putBlock(b *healBlock) {
	h.blockMu.Lock()
	defer h.blockMu.Unlock()
	if len(h.blockFree) < healBlockFree {
		h.blockFree = append(h.blockFree, b)
	}
}

// setMemberAt notes the place of a member, by its doc id.
func (b *healBlock) setMemberAt(docID uint32, place int32) {
	if b.h.cfg.noFastPath {
		b.memberAt[docID] = place
		return
	}
	b.memberTable.put(docID, place)
}

// memberPlace returns the place of a member by its doc id, and whether it is
// a member.
func (b *healBlock) memberPlace(docID uint32) (int32, bool) {
	if b.h.cfg.noFastPath {
		place, member := b.memberAt[docID]
		return place, member
	}
	return b.memberTable.get(docID)
}

// extraOf returns where the exact vector of a vector outside the block is in
// vectors, -1 if it is not read, and whether it is asked for.
func (b *healBlock) extraOf(docID uint32) (int32, bool) {
	if b.h.cfg.noFastPath {
		at, asked := b.extraAt[docID]
		return at, asked
	}
	return b.extraTable.get(docID)
}

// setExtra notes where the exact vector of a vector outside the block is.
func (b *healBlock) setExtra(docID uint32, at int32) {
	if b.h.cfg.noFastPath {
		b.extraAt[docID] = at
		return
	}
	b.extraTable.put(docID, at)
}

// The lists the votes of a seed take of the old vectors of their first hop:
// with the fast path, voteWantAt has the place of each in voteSpans, and the
// lists taken are in voteArena.
type healSpan struct {
	from, to int32
	set      bool
}

// voteWant notes an old vector of the first hop, whose list the votes take.
func (b *healBlock) voteWant(u uint32) {
	if b.h.cfg.noFastPath {
		b.voteWanted[u] = nil
		return
	}
	if _, wanted := b.voteWantAt.get(u); !wanted {
		b.voteWantAt.put(u, int32(len(b.voteSpans)))
		b.voteSpans = append(b.voteSpans, healSpan{})
	}
}

// voteIsWanted tells whether the votes take the list of vector u.
func (b *healBlock) voteIsWanted(u uint32) bool {
	if b.h.cfg.noFastPath {
		_, wanted := b.voteWanted[u]
		return wanted
	}
	_, wanted := b.voteWantAt.get(u)
	return wanted
}

// voteSet sets the list the votes take of vector u, which they want, as a
// copy: the row it is of is not kept.
func (b *healBlock) voteSet(u uint32, list []uint32) {
	if b.h.cfg.noFastPath {
		b.voteWanted[u] = slices.Clone(list)
		return
	}
	at, wanted := b.voteWantAt.get(u)
	if !wanted {
		return
	}
	from := int32(len(b.voteArena))
	b.voteArena = append(b.voteArena, list...)
	b.voteSpans[at] = healSpan{from: from, to: int32(len(b.voteArena)), set: true}
}

// voteListOf returns the list the votes took of an old vector, nil if none.
func (b *healBlock) voteListOf(u uint32) []uint32 {
	if b.h.cfg.noFastPath {
		return b.voteWanted[u]
	}
	at, wanted := b.voteWantAt.get(u)
	if !wanted {
		return nil
	}
	span := b.voteSpans[at]
	if !span.set {
		return nil
	}
	return b.voteArena[span.from:span.to:span.to]
}

// voteResetWanted forgets the lists the votes want and took.
func (b *healBlock) voteResetWanted() {
	clear(b.voteWanted)
	b.voteWantAt.reset()
	b.voteSpans, b.voteArena = b.voteSpans[:0], b.voteArena[:0]
}

// voteSeenHas tells whether the votes of the block read the row of posting q
// already, and voteSeeAdd notes that they do.
func (b *healBlock) voteSeenHas(q uint32) bool {
	if b.h.cfg.noFastPath {
		_, seen := b.voteSeen[q]
		return seen
	}
	_, seen := b.voteSeenAt.get(q)
	return seen
}

func (b *healBlock) voteSeeAdd(q uint32) {
	if b.h.cfg.noFastPath {
		b.voteSeen[q] = struct{}{}
		return
	}
	b.voteSeenAt.set(q, struct{}{})
}

// voteCountOf returns the votes posting q got in the last count.
func (b *healBlock) voteCountOf(q uint32) uint32 {
	if b.h.cfg.noFastPath {
		return b.voteCounts[q]
	}
	if int(q) >= len(b.voteCount) {
		return 0
	}
	return b.voteCount[q]
}

// countVotes is healCountVotes over a dense count by posting, which it
// empties first by the postings the count before touched: the same votes, in
// the same order of their first vote.
func (b *healBlock) countVotes(seed uint32, listOf func(v uint32) []uint32) (first, second int) {
	g := b.h.g
	postingOf := g.st.side.postingOf
	for _, q := range b.voteTouched {
		b.voteCount[q] = 0
	}
	touched := b.voteTouched[:0]
	if n := len(g.retired); len(b.voteCount) < n {
		b.voteCount = append(b.voteCount, make([]uint32, n-len(b.voteCount))...)
	}
	vote := func(u uint32) {
		q := postingOf[u]
		if q == seed {
			return
		}
		if int(q) >= len(b.voteCount) {
			b.voteCount = append(b.voteCount, make([]uint32, int(q)+1-len(b.voteCount))...)
		}
		if b.voteCount[q] == 0 {
			touched = append(touched, q)
		}
		b.voteCount[q]++
	}
	for _, v := range b.voters {
		for _, u := range listOf(v) {
			if !g.holds(uint64(u)) {
				continue
			}
			first++
			vote(u)
			for _, w := range listOf(u) {
				if !g.holds(uint64(w)) {
					continue
				}
				second++
				vote(w)
			}
		}
	}
	b.voteTouched = touched
	return first, second
}

// newOld returns a copy of an old list a crossing offers to, with room for
// room entries: one the block keeps from block to block with the fast path.
func (b *healBlock) newOld(list []uint32, dists []float32, room, holes int) *healOld {
	if b.h.cfg.noFastPath {
		work := &healOld{list: make([]uint32, len(list), room), dists: make([]float32, len(list), room), holes: holes}
		copy(work.list, list)
		copy(work.dists, dists)
		return work
	}
	if b.oldN == len(b.olds) {
		b.olds = append(b.olds, &healOld{})
	}
	work := b.olds[b.oldN]
	b.oldN++
	ids, ds := work.list, work.dists
	if cap(ids) < room {
		ids = make([]uint32, 0, room)
	}
	if cap(ds) < room {
		ds = make([]float32, 0, room)
	}
	*work = healOld{list: append(ids[:0], list...), dists: append(ds[:0], dists...), holes: holes}
	return work
}

// distsOf is growIndex.distsOf, with the distances taken from memory, or
// read from their bucket, into a buffer of the block with the fast path
// (grow_heal_dists.go): whoever gets them copies them before the next read.
// They are read with the posting locked (grow_heal_locks.go). The caller
// holds what a search holds, and no stripe.
func (b *healBlock) distsOf(p uint32, docID uint64) (dists []float32, read int, err error) {
	g := b.h.g
	b.h.stripes.rlockPosting(p)
	defer b.h.stripes.runlockPosting(p)
	if err := g.brokenErr(); err != nil {
		return nil, 0, err
	}
	if b.h.cfg.noFastPath {
		return g.distsOf(p, docID)
	}
	if _, rows := g.edgeStore.(growRows); !rows {
		return g.distsOf(p, docID)
	}
	if pend := g.pendingOf(p); pend != nil {
		if waiting, found := pend.distsOf(docID); found {
			return waiting, 0, nil
		}
	}
	var kept bool
	b.distBuf, read, kept, err = b.h.distsOfDoc(p, docID, b.distBuf)
	if err != nil {
		return nil, 0, err
	}
	if kept && len(b.distBuf) > 0 {
		b.stats.DistsKept.add(1, 4*len(b.distBuf))
	}
	return b.distBuf, read, nil
}

// offerDeposit offers vector id to the deposit of the member at place, as
// healDeposit.offer does, the deposit copied first if it is the one the
// healing keeps and it takes the offer.
func (b *healBlock) offerDeposit(place int32, id uint32, dist float32, limit int) bool {
	if !b.depOwn[place] && !b.dep[place].takes(b.doc[place], id, dist, limit) {
		return false
	}
	return b.ownDeposit(place).offer(b.doc[place], id, dist, limit)
}

// ownDeposit has the deposit of the member at place its own before the
// crossing changes it: with the fast path a block starts from the deposit
// the healing keeps, shared, and copies it the first time.
func (b *healBlock) ownDeposit(place int32) *healDeposit {
	if b.depOwn[place] {
		return b.dep[place]
	}
	b.dep[place] = b.dep[place].clone(b.h.cfg.deposit)
	b.depOwn[place] = true
	return b.dep[place]
}
