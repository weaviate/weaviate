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
	"time"
)

// The rows a block of the healing reads with no lock of the index held (fix
// 1 of the diagnosis of 2 December, heal1m/diag/brief-fix-io.md). The workers
// read the index in short holds of p.mu for reading, and an apply takes it
// for writing: a writer waits for the holds in flight to end, and every new
// hold waits behind it. The holds were long because they read the store,
// the rows of members and of edges of the postings a block loads
// (loadSome) and the rows of edges of its votes (voteSome). Now a hold only
// plans what the next one uses: the postings, with the count of the writes
// to their rows (growIndex.rowSeq) and, for a load, their count of members.
// The rows are read between the two holds, with nothing held, and decoded
// there (prefetch). The next hold uses them if the counts are still the
// ones it planned with (prefetched), with what waits in memory over them;
// otherwise it reads them as it did before, under the lock.
//
// A change cannot get past that. Every write to the row of members or to the
// row of edges of a posting counts itself in rowSeq, with the index held for
// writing, in the step that writes (rowWritten); the apply of a block of the
// healing, which writes next to the holds, counts its writes with the
// postings it writes locked from before its step to after the store has its
// writes, and a hold reads the count of a posting another block may write
// with the posting locked too, when it plans and when it uses
// (grow_heal_locks.go): its own postings no other block writes. The plan reads the count
// under the lock, the read comes after the plan's hold, and the use reads the
// count again under the lock, after the read: a write the read could have
// seen, or seen half of, ran between the two holds, and its count is seen by
// the use, which then reads the rows again under the lock. With the counts
// unchanged no write to those rows ran between the two holds, and the store
// held, all through the read, the rows it holds at the use: the block uses
// what a read under the lock would have read at the use, and the checks of
// the block (stale, at every hold and at the apply, and marked at the apply)
// are as they were. The read goes to the bucket of the store
// (lsmkv.Bucket), not through the journal (growBucket), whose writes in
// flight are in memory that a step changes: the two read the same whenever
// no step runs, which is at both holds.
//
// A read with nothing held must not meet the buckets closing: release waits
// for the reads in flight, and those after it read nothing
// (growIndex.freeMu).

// What a block reads of a posting with no lock held.
const (
	// healPreMembers is the row of members, and healPreRow the row of edges.
	healPreMembers uint8 = 1 << iota
	healPreRow
)

// healPre is a posting whose rows a block reads with no lock of the index
// held: planned in a hold, read after it, and used in the next.
type healPre struct {
	p    uint32
	what uint8
	// seq is the count of the writes to its rows (growIndex.rowSeqOf), ver
	// the version of its row of edges (growIndex.rowVerOf), and size its
	// members, when it was planned.
	seq  uint64
	ver  uint32
	size uint32
	// read tells that its rows were read and decoded into dp, and used that
	// the block took them.
	read, used bool
	dp         diskPosting
}

// planNext plans what the block reads next with no lock of the index held,
// and drops what it planned before: while its votes are counted, the row of
// members of its seed, and then the rows of edges of the next postings of
// the votes; then the rows of the next postings it loads; nothing when the
// next hold reads none, or the reads are off. Every posting it plans is
// locked for reading while it notes its counts: no other block writes the
// postings of this one, but an insert of a batch may (grow_heal_locks.go).
// The caller holds what a search holds, and no stripe, nor pickMu or the
// lock of the healing.
func (b *healBlock) planNext() {
	b.dropPlan()
	h := b.h
	g := h.g
	if !h.cfg.prefetches() || !g.consolidated() {
		// An index that heals has its edges in rows (openHeal): this is the
		// check of what prefetch reads.
		return
	}
	// The members the healing keeps as their rows are are not read
	// (grow_heal_kept.go).
	switch {
	case b.voting && b.votesKept:
		// Its votes are not counted: it reads nothing before its block is made.
	case b.voting && !b.voteStarted:
		seed := b.posts[0]
		h.stripes.rlockPosting(seed)
		if h.keptOf(seed) == nil {
			b.plan(seed, healPreMembers)
		}
		h.stripes.runlockPosting(seed)
	case b.voting:
		for i := b.voteRead; i < len(b.voteRows) && i < b.voteRead+healLoadStep; i++ {
			if q := b.voteRows[i]; int(q) < len(g.retired) && !g.retired[q] {
				// The count of a posting another block may be applying, read
				// with the posting locked, as its use reads it (voteRow).
				h.stripes.rlockPosting(q)
				b.plan(q, healPreRow)
				h.stripes.runlockPosting(q)
			}
		}
	default:
		for j := b.loaded; j < len(b.posts) && j < b.loaded+healLoadStep; j++ {
			q := b.posts[j]
			h.stripes.rlockPosting(q)
			what := healPreMembers | healPreRow
			if h.keptOf(q) != nil {
				what = healPreRow
			}
			b.plan(q, what)
			h.stripes.runlockPosting(q)
		}
	}
}

// plan plans a read of the given rows of posting p. The caller holds what a
// search holds, and p locked for reading.
func (b *healBlock) plan(p uint32, what uint8) {
	g := b.h.g
	if b.preN == len(b.pre) {
		b.pre = append(b.pre, healPre{})
	}
	pre := &b.pre[b.preN]
	b.preN++
	pre.p, pre.what, pre.seq, pre.ver, pre.size = p, what, g.rowSeqOf(p), g.rowVerOf(p), 0
	if int(p) < len(g.size) {
		pre.size = g.size[p]
	}
	pre.read, pre.used = false, false
}

// dropPlan forgets what the block planned, and counts what it read of it and
// did not use.
func (b *healBlock) dropPlan() {
	for i := range b.preN {
		if pre := &b.pre[i]; pre.read && !pre.used {
			b.stats.PrefetchUnused++
			b.stats.PrefetchWasted.add(1, pre.dp.bytes[diskBlockMembers]+pre.dp.bytes[diskBlockEdges])
		}
	}
	b.preN = 0
}

// prefetch reads, with no lock of the index held, the rows the last hold
// planned, and decodes them; a read that fails is left to the next hold,
// which reads under the lock. Of the index it reads nothing in memory: the
// postings, their counts and what it reads with were noted under the lock.
// The caller holds none of the locks of the index.
func (b *healBlock) prefetch(ctx context.Context) {
	if b.preN == 0 {
		return
	}
	g := b.h.g
	clock := time.Now()
	b.clock.lap(healComputeFree)
	g.freeMu.RLock()
	if !g.freeGone {
		for i := range b.preN {
			if pre := &b.pre[i]; !pre.read {
				pre.read = b.readPre(pre) == nil
			}
		}
	}
	g.freeMu.RUnlock()
	if b.voting && b.voteStarted {
		b.clock.lap(healStoreVoteRowsFree)
	} else {
		b.clock.lap(healStoreRowsFree)
	}
	b.stats.PrefetchTime += time.Since(clock)
	if hook := b.h.cfg.afterPrefetch; hook != nil {
		hook(ctx, b)
	}
}

// readPre reads the rows of a posting the block planned, as the store holds
// them, and decodes them into its dp: the members to doc ids and codes, as
// fetchMembers does with the count of members it was planned with, and the
// row of edges as joinRows does before it lays the edges out. The caller
// holds g.freeMu for reading.
func (b *healBlock) readPre(pre *healPre) error {
	g := b.h.g
	dp := &pre.dp
	dp.bytes = [3]int{}
	if pre.what&healPreMembers != 0 {
		if err := readMembers(g.postings.Bucket, b.words, pre.p, int(pre.size), dp); err != nil {
			return err
		}
	}
	if pre.what&healPreRow != 0 {
		block, err := g.getRowFree(pre.p, b.withMembers, pre.ver)
		if err != nil {
			return err
		}
		dp.block, dp.bytes[diskBlockEdges] = block, len(block)
		if err := dp.decodeRow(pre.p); err != nil {
			return err
		}
	}
	return nil
}

// prefetched returns what the block read of the rows of posting p with no
// lock held, of those it planned of the given ones, if the index holds them
// as they were read: nothing written to them, and as many members, since
// they were planned. nil otherwise, and the caller reads them under the lock,
// as it did before; it counts which. A posting it loads whose members the
// healing kept when it was planned has its row of edges alone planned
// (planNext). A row of edges it returns is checked as getRow checks it. The
// caller holds what a search holds, and p locked for reading.
func (b *healBlock) prefetched(p uint32, what uint8) *healPre {
	if !b.h.cfg.prefetches() {
		return nil
	}
	g := b.h.g
	for i := range b.preN {
		pre := &b.pre[i]
		if pre.p != p || pre.what&what == 0 || pre.used {
			continue
		}
		pre.used = true
		switch {
		case g.rowSeqOf(p) != pre.seq || (pre.what&healPreMembers != 0 && (int(p) >= len(g.size) || g.size[p] != pre.size)):
			// Written in between: what was read, if it was, may be anything
			// from before the write to after it.
			b.stats.PrefetchMisses++
			if pre.read {
				b.stats.PrefetchWasted.add(1, pre.dp.bytes[diskBlockMembers]+pre.dp.bytes[diskBlockEdges])
			}
			return nil
		case !pre.read:
			// Not written in between, and not read: the read failed, or the
			// index was closing.
			b.stats.PrefetchUnread++
			return nil
		case b.withMembers && what&pre.what&healPreRow != 0 && g.checkRow(p, pre.ver, true) != nil:
			// Its first use, and its version disagrees with the store: the read
			// under the lock checks it again and stops the block.
			b.stats.PrefetchMisses++
			b.stats.PrefetchWasted.add(1, pre.dp.bytes[diskBlockMembers]+pre.dp.bytes[diskBlockEdges])
			return nil
		}
		b.stats.PrefetchHits++
		return pre
	}
	b.stats.PrefetchUnplanned++
	return nil
}

// plannedFor tells whether the block planned a read of the rows of posting p
// that it has not used yet. The caller holds what a search holds.
func (b *healBlock) plannedFor(p uint32) bool {
	for i := range b.preN {
		if pre := &b.pre[i]; pre.p == p && !pre.used {
			return true
		}
	}
	return false
}

// voteTake takes, of the row of edges of posting q the block read with no
// lock held, with what waits in memory over it, the lists of the old vectors
// its votes want: those readEdges gives of them. The caller holds what a
// search holds, and q locked (voteRow).
func (b *healBlock) voteTake(q uint32, row *growBlock) {
	pend := b.h.g.pendingOf(q)
	for i, id := range row.ids {
		if !b.voteIsWanted(id) {
			continue
		}
		list := row.edges[row.start[i]:row.start[i+1]]
		if pend != nil {
			if waiting, found := pend.listOf(uint64(id)); found {
				list = waiting
			}
		}
		b.voteSet(id, list)
	}
	if pend == nil {
		return
	}
	// The members that came since the row was written, and those whose list
	// waits: what waits is their list.
	for at, docID := range pend.order {
		if b.voteIsWanted(uint32(docID)) {
			b.voteSet(uint32(docID), pend.listAt[at])
		}
	}
}
