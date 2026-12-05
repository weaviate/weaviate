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
	"testing"

	"github.com/stretchr/testify/require"
)

// A vector of a posting that settled leaves the index for good while the
// completion of that posting is in flight: the step of the writer that takes
// it out (growClean.remove: the count of the vectors taken out, then
// growHeal.forget, then forgetCompleting) runs between two holds of the
// worker. What was found of the completion is found again, and the badly
// covered vectors it has left are completed: none is lost because the
// completion was emptied in flight. Two places of the step between two holds:
//   - after its detection ended and before its block took its postings;
//   - after its block loaded its postings and before it told who ranks.
func TestPersistentHealCompletionFoundAgainAfterAVectorLeaves(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 150
	const total = base + arrivals
	const (
		afterDetection = "between its detection and its claim"
		afterLoad      = "between its load and who ranks"
	)
	for _, when := range []string{afterDetection, afterLoad} {
		t.Run(when, func(t *testing.T) {
			t.Parallel()
			// A cap of one posting a seed settles postings before they crossed
			// with every other: their vectors are then completed
			// (TestPersistentHealsByVotes).
			f := newVotesFixture(t, total, base, healConfig{blockPostings: 2, maxPairs: 1, markCompletions: true})
			f.add(t, 0, total)
			ctx := persistentCtx()
			g := f.index.g
			h := g.heal

			inFlight := func() *healCompletion {
				h.pickMu.Lock()
				defer h.pickMu.Unlock()
				for c := range h.completing {
					return c
				}
				return nil
			}
			var (
				fired   bool
				leaves  uint32
				badLeft []uint32
				// Of the completion in flight: the hold that took its postings,
				// and the holds since.
				flight  *healCompletion
				claimed = -1
				holds   int
			)
			// leave runs the step of the writer that takes a vector of the
			// completion in flight out, when it has one that may leave with
			// one badly covered left besides.
			leave := func(c *healCompletion) {
				h.pickMu.Lock()
				var bad []uint32
				for _, at := range c.bad {
					bad = append(bad, c.docs[at])
				}
				docs := slices.Clone(c.docs)
				h.pickMu.Unlock()
				if len(bad) == 0 || len(docs) < 2 {
					return
				}
				leaves = bad[0]
				for _, docID := range docs {
					if !slices.Contains(bad, docID) {
						leaves = docID
						break
					}
				}
				badLeft = slices.DeleteFunc(bad, func(docID uint32) bool { return docID == leaves })
				if len(badLeft) == 0 {
					return
				}
				fired = true
				f.index.writeMu.Lock()
				f.index.mu.Lock()
				g.wrote()
				g.removedSeq = g.seq
				h.forgetCompleting(leaves)
				f.index.mu.Unlock()
				f.index.writeMu.Unlock()
			}
			// The holds of a worker, with the step of the writer right after
			// the hold of the place the test is of.
			read := func(do func() error) error {
				before := inFlight()
				wasDetected := false
				if before != nil {
					h.pickMu.Lock()
					wasDetected = before.detected
					h.pickMu.Unlock()
				}
				f.index.mu.RLock()
				err := do()
				f.index.mu.RUnlock()
				if err != nil || fired {
					return err
				}
				c := inFlight()
				if c != flight {
					flight, claimed, holds = c, -1, 0
				}
				if c == nil {
					return nil
				}
				holds++
				h.pickMu.Lock()
				detected, posts, busy := c.detected, len(c.posts), false
				if posts > 0 {
					_, busy = h.busy[c.posts[0]]
				}
				h.pickMu.Unlock()
				switch when {
				case afterDetection:
					if c == before && !wasDetected && detected {
						// Its detection ended in this hold.
						leave(c)
					}
				case afterLoad:
					if claimed < 0 && detected && busy {
						claimed = holds
						return nil
					}
					if claimed >= 0 && holds-claimed == (posts+healLoadStep-1)/healLoadStep {
						// Its last posting loaded in this hold.
						leave(c)
					}
				}
				return nil
			}
			write := func(do func() error) error {
				f.index.writeMu.Lock()
				defer f.index.writeMu.Unlock()
				f.index.mu.Lock()
				defer f.index.mu.Unlock()
				return do()
			}
			for !fired {
				worked, err := h.run(ctx, read, write)
				require.NoError(t, err)
				require.True(t, worked, "healed to the end with no completion of two vectors, one badly covered left besides")
			}
			stats := f.healed(t, "healed")
			require.Zero(t, stats.CompletionsWaiting)

			_, completed, on := f.index.healCompletionMarks()
			require.True(t, on)
			for _, docID := range badLeft {
				_, found := slices.BinarySearch(completed, docID)
				require.True(t, found, "doc %d was found badly covered, doc %d left the completion in flight, and doc %d "+
					"was never completed", docID, leaves, docID)
			}
			t.Logf("doc %d left the completion in flight; %d badly covered left in it, all completed", leaves, len(badLeft))
		})
	}
}
