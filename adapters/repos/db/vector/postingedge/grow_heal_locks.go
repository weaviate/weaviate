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
	"sync"
)

// The locks of the apply of a block of the healing (bench-report.md of
// feat/posting-edge-index, "Cerrojos por posting en el apply del sanado").
// A worker applies its block as the one writer of the index, with writeMu,
// but holds the lock of the index for reading only, next to the searches,
// to the arrivals that plan and to the reads of the other workers
// (Persistent.healStepClocked, growIndex.sharedWrite). What it writes is
// kept from them by three locks of its own:
//
//   - the postings whose rows and lists it writes, locked for writing from
//     before its step to after the step has handed its writes to the store
//     (growHeal.apply). Whoever reads the row of edges of a posting, with
//     what waits of it in memory (growIndex.pending), or the distances of a
//     list, holds the posting locked for reading while it reads them: a
//     search (growIndex.fetch), an arrival (growHeal.provisional), the votes
//     (healBlock.voteRow), and the reads of a block (healBlock.loadRows,
//     healBlock.distsOf), whose postings no other block writes anyway: they
//     are in it (busy).
//     Such an apply writes no row of members, no exact vector and no code.
//   - what the healing keeps in memory (growHeal.mu), locked for writing
//     while the apply changes it, and for reading by whoever reads it next to
//     an apply: the picks, the votes, the completions, the searches that
//     follow the notices, the counts.
//   - the map of what waits, by posting (growIndex.pendingMu), whose entries
//     come and go with the writes of any posting.
//
// The locks of the postings are a fixed table of stripes, a posting the one
// of its id modulo healStripeCount: no memory a posting. Whoever takes
// several takes them in the order of the stripes, each once, which is not
// the order of the postings: postings 2 and 4097 take stripes 2 and 1.
//
// The order is always writeMu, the lock of the index, the stripes, pickMu,
// growHeal.mu, and then pendingMu, statsMu and the brake: nobody waits for
// one while it holds one that comes after it. An apply queues the completion
// of a seed that settled, under pickMu, once it has let go of growHeal.mu.
//
// What else such an apply changes is the writer's alone (its step of the
// journal, which nobody reads back, growJournal.readBack; the rows that
// wait to be written; the counts of the index), is of its own postings,
// which no other block holds (growIndex.listSeq), or is read atomically
// (growIndex.seq). It writes nothing because what waits is past its budget:
// those would be rows of other postings, written next to their readers. The
// hold writes them after it, with the index held for writing
// (growIndex.capOwed).

// healStripeCount is how many locks the postings of an index that heals
// share.
const healStripeCount = 4096

// healStripes are the locks of the postings (healStripeCount).
type healStripes [healStripeCount]sync.RWMutex

// healStripesOf turns the given posting ids, in place, into the stripes they
// take, in order and each once, and returns them.
func healStripesOf(posts []uint32) []uint32 {
	for i, p := range posts {
		posts[i] = p % healStripeCount
	}
	slices.Sort(posts)
	return slices.Compact(posts)
}

// lock locks the given stripes for writing, in their order.
func (s *healStripes) lock(stripes []uint32) {
	for _, i := range stripes {
		s[i].Lock()
	}
}

// unlock lets go of the given stripes, locked for writing.
func (s *healStripes) unlock(stripes []uint32) {
	for _, i := range stripes {
		s[i].Unlock()
	}
}

// rlock locks the given stripes for reading, in their order.
func (s *healStripes) rlock(stripes []uint32) {
	for _, i := range stripes {
		s[i].RLock()
	}
}

// runlock lets go of the given stripes, locked for reading.
func (s *healStripes) runlock(stripes []uint32) {
	for _, i := range stripes {
		s[i].RUnlock()
	}
}

// rlockPosting locks the stripe of posting p for reading. The caller holds
// no stripe.
func (s *healStripes) rlockPosting(p uint32) { s[p%healStripeCount].RLock() }

// runlockPosting lets go of the stripe of posting p, locked for reading.
func (s *healStripes) runlockPosting(p uint32) { s[p%healStripeCount].RUnlock() }

// readPosting reads the rows of posting p, its members and its edges with
// what waits of them in memory, into dp, with the posting locked for
// reading: the apply of a block writes them next to the searches. The wait
// for the lock goes on the given clock, nil for none. The caller holds what a
// search holds, and no stripe.
func (h *growHeal) readPosting(p uint32, dp *diskPosting, clock *healClock) error {
	g := h.g
	h.stripes.rlockPosting(p)
	defer h.stripes.runlockPosting(p)
	clock.lap(healWaitStripes)
	if err := g.fetchMembers(p, dp); err != nil {
		return err
	}
	if err := g.fetchLists(p, dp); err != nil {
		return err
	}
	return g.joinLists(p, dp)
}

// recentOf returns what the healing keeps of a recent vector, nil if it
// keeps nothing, looked up under the lock of the healing, within a hold that
// reads: the wait goes on the given clock, nil for none.
func (h *growHeal) recentOf(docID uint32, clock *healClock) *healRecent {
	clock.lap(healComputeHeld)
	h.mu.RLock()
	clock.lap(healWaitHealMu)
	defer h.mu.RUnlock()
	return h.recents[docID]
}

// stateOf returns the byte of a doc, read under the lock of the healing,
// within a hold that reads: the wait goes on the given clock, nil for none.
func (h *growHeal) stateOf(docID uint64, clock *healClock) uint8 {
	clock.lap(healComputeHeld)
	h.mu.RLock()
	clock.lap(healWaitHealMu)
	defer h.mu.RUnlock()
	return h.state[docID]
}

// anyOpen tells whether a posting is open, read under the lock of the
// healing.
func (h *growHeal) anyOpen() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.postings) > 0
}
