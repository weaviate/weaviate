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

	"github.com/pkg/errors"
)

// The locks of the apply of a block of the healing (bench-report.md of
// feat/posting-edge-index, "Cerrojos por posting en el apply del sanado").
// A worker applies its block next to the searches, to the arrivals that plan,
// to the reads of the other workers and to their applies: it holds the lock
// of the index for reading only, and the lock of the writers (healWrites)
// for reading too, which keeps out every other writer but the applier of a
// batch of inserts (Persistent.healStepClocked, growIndex.sharedWrite). An
// insert of a batch that does not split its posting writes next to them in
// the same way, its posting locked for writing (grow_insert_shared.go); the
// others hold the index for writing. What such a write writes is kept from
// the others by four locks of its own:
//
//   - the postings whose rows and lists it writes, locked for writing from
//     before its step to after the step has handed its writes to the store
//     (growHeal.apply). Whoever reads the row of edges of a posting, with
//     what waits of it in memory (growIndex.pending), or the distances of a
//     list, holds the posting locked for reading while it reads them: a
//     search (growIndex.fetch), an arrival (growHeal.provisional), the votes
//     (healBlock.voteRow), and the reads of a block (healBlock.loadRows,
//     healBlock.distsOf), whose postings no other block writes: they are in
//     it (busy). The members of a posting of a block, and what it counts of
//     them, are read and noted with the posting locked for reading too, from
//     the counts the block plans with to the members it keeps
//     (healBlock.planNext, healBlock.voteSome): no other block writes them,
//     but an insert of a batch may, next to the searches.
//     Such an apply writes no row of members, no exact vector and no code;
//     such an insert writes those of its posting and of its doc id.
//   - what the healing keeps in memory (growHeal.mu), locked for writing
//     while the apply changes it, before its step (growHeal.change), and for
//     reading by whoever reads it next to an apply: the picks, the votes, the
//     completions, the searches that follow the notices, the counts.
//   - the map of what waits, by posting (growIndex.pendingMu), whose entries
//     come and go with the writes of any posting.
//   - its step of the journal, and what else only the writer keeps
//     (growIndex.stepMu), taken once it holds its postings and has changed
//     what the healing keeps: the applies of two workers wait for each other
//     there, and only there, for the stretch of a step: the lists staged,
//     the bytes of the healing written, the rows due written and the record
//     appended.
//
// The locks of the postings are a fixed table of stripes, a posting the one
// of its id modulo healStripeCount: no memory a posting. Whoever takes
// several takes them in the order of the stripes, each once, which is not
// the order of the postings: postings 2 and 4097 take stripes 2 and 1.
//
// The order is always writeMu, healWrites, the lock of the index, the
// stripes, stepMu, pickMu, growHeal.mu, and then pendingMu, keptMu, the
// locks of those that fill the distances in memory (growHeal.distsFill),
// liveMu, statsMu and the brake: nobody waits for one while it holds one that
// comes after it. An apply waits for neither pickMu nor growHeal.mu with stepMu
// held, which every other write next to the searches waits for (the user's
// order of 10 December): it changes what the healing keeps before its step,
// and queues the completion of a seed that settled, under pickMu, once its
// step is over. An insert takes growHeal.mu in its step (growHeal.came), and
// puts its vector in the line of the workers, under pickMu, once it has let
// go of it. A worker takes no writeMu; the
// applier of a batch takes no healWrites but around what it runs with the
// index let go that writes (payInLine).
//
// What else such an apply changes is the writers' and kept under stepMu (its
// step of the journal, which nobody reads back, growJournal.readBack; the
// rows that wait to be written; the counts of the index), is of its own
// postings, which no other block holds (growIndex.listSeq), or is read
// atomically (growIndex.seq). It writes nothing because what waits is past
// its budget: those would be rows of other postings, written next to their
// readers. The hold writes them after it, with the index held for writing
// (growIndex.capOwed).

// A write of such an apply that fails halfway leaves in memory what is not on
// disk, in the postings it holds and in what the healing keeps. It marks the
// index broken before it lets go of either (growIndex.breakOff), and whoever
// reads next to it checks the mark once it holds a posting, and a search once
// more before it returns its results: nobody returns, or acts on, what it
// read after the failure. Its owner marks the index failed afterwards, with
// the lock of the index held for writing (Persistent.failed), which stops
// everything else.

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

// lockPosting locks the stripe of posting p for writing. The caller holds
// no stripe.
func (s *healStripes) lockPosting(p uint32) { s[p%healStripeCount].Lock() }

// unlockPosting lets go of the stripe of posting p, locked for writing.
func (s *healStripes) unlockPosting(p uint32) { s[p%healStripeCount].Unlock() }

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
	if err := g.brokenErr(); err != nil {
		return err
	}
	if err := g.fetchMembers(p, dp); err != nil {
		return err
	}
	if err := g.fetchLists(p, dp); err != nil {
		return err
	}
	return g.joinLists(p, dp)
}

// growBroken is the failure of a write next to the searches
// (growIndex.broken).
type growBroken struct {
	err error
}

// breakOff marks the index stopped by a write next to the searches that
// failed halfway with err, the first such failure. The caller is that write,
// and still holds what it changed locked.
func (g *growIndex) breakOff(err error) {
	g.broken.CompareAndSwap(nil, &growBroken{err: err})
}

// breakOnPanic, deferred by a write next to the searches once it holds the
// postings it writes locked, marks the index stopped if the write panics,
// before the postings are let go: whoever waits for one finds the index
// stopped, as after a write that fails halfway (breakOff), and reads nothing
// of what the panic left. The panic goes on.
func (g *growIndex) breakOnPanic() {
	if r := recover(); r != nil {
		g.breakOff(errors.Errorf("a write next to the searches panicked part-way: %v", r))
		panic(r)
	}
}

// sharedWrite tells the writer whether it writes next to the searches: it
// holds the lock of the index for reading only, as the apply of a block of
// the healing does (sharedWrites). The caller writes.
func (g *growIndex) sharedWrite() bool {
	return g.sharedWrites.Load() > 0
}

// brokenErr returns the error of a stopped index if a write next to the
// searches failed halfway (breakOff), nil if none did.
func (g *growIndex) brokenErr() error {
	if b := g.broken.Load(); b != nil {
		return stoppedBy(b.err)
	}
	return nil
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
