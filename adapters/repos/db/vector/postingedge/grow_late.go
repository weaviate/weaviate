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

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// The step 2 of the windows, on the side of the index (bench-report.md of
// feat/posting-edge-index, "El paso 2 de las ventanas: pre-registro"); the
// side of the batches is persistent_late.go.

const (
	// crashLetGo is the point a process can die at with a batch applied in
	// memory and the index let go, before anything of the batch is written to
	// the journal or the log of the lists (growJournal.crash).
	crashLetGo = "let go"
)

// late tells whether the batches of inserts of the index deliver their
// writes after they let it go (Persistent.applyLate): an index in memory laid
// out by posting, with its routing codes in memory, no healing and a journal,
// opened with lateDelivery. Every other index, and one switched to rows,
// writes its batches with the index held, as before: a search of those reads
// from the store what a batch would not have delivered yet. The caller holds
// the index, or writeMu.
func (g *growIndex) late() bool {
	return g.lateDelivery && g.journal != nil && g.mem != nil && g.mem.byPosting && g.heal == nil && !g.noCodes &&
		!g.frozen
}

// planCodesLate gives a plan the routing and the scan code of its vector, in
// an index whose batches deliver late: computed with the plan, next to the
// other searches, and not in the hold of the batch (applyWrites). Elsewhere
// the codes are computed when the plan is applied, as before.
func (g *growIndex) planCodesLate(plan *growPlan) {
	plan.coded = false
	if !g.late() {
		return
	}
	plan.routingCode = g.st.quantizer.Encode(plan.vector)
	plan.scanCode = plan.routingCode
	if g.st.scanQuantizer != nil {
		plan.scanCode = g.st.scanQuantizer.Encode(plan.vector)
	}
	plan.coded = true
}

// codesOf returns the routing and the scan code of the vector of a plan: those
// its plan computed, or computed now.
func (g *growIndex) codesOf(plan *growPlan) (routing, scan []uint64) {
	if plan.coded {
		return plan.routingCode, plan.scanCode
	}
	st := g.st
	routing = st.quantizer.Encode(plan.vector)
	scan = routing
	if st.scanQuantizer != nil {
		scan = st.scanQuantizer.Encode(plan.vector)
	}
	return routing, scan
}

// takeNotedSplits returns the postings the hold that ended noted to split
// (noteSplit), and forgets them: whoever applied the batch splits them once
// it is delivered (Persistent.splitLate).
func (g *growIndex) takeNotedSplits() []uint32 {
	noted := g.splitNoted
	g.splitNoted = nil
	return noted
}

// crashSplitComputed is the point a process can die at once the 2-means of a
// split noted by a batch is computed, after the batch is delivered and before
// the split is published; the number is the posting.
const crashSplitComputed = "split computed"

// lateSplitReads is how many exact vectors of the members of a posting a late
// split reads with the index held for reading once.
const lateSplitReads = 16

// noteSplit notes that posting p passed its threshold in the hold of a batch
// that delivers late: it stays whole, every plan of the batch that chose it
// goes into it, and whoever applied the batch splits it once the batch is
// delivered. A posting whose split is noted already is not noted again.
func (g *growIndex) noteSplit(p uint32) {
	if _, pending := g.splitPending[p]; pending {
		return
	}
	if g.splitPending == nil {
		g.splitPending = make(map[uint32]struct{})
	}
	g.splitPending[p] = struct{}{}
	g.splitNoted = append(g.splitNoted, p)
}

// lateSplit is the split of a posting computed with no lock of the index
// held, to be published with it held (publishLateSplit).
type lateSplit struct {
	p uint32
	// docIDs are the members of the posting when they were read, vectors
	// their exact vectors, nil for one the index did not hold as it was
	// written or could not read, and sides the half of each, that of the
	// nearer mean.
	docIDs  []uint64
	vectors [][]float32
	sides   []int
	means   [2][]float32
	// failed tells that the 2-means left a side empty.
	failed bool
	// removedSeq is the last write that took a vector out of the index
	// (growIndex.removedSeq) when the members were read: a member taken out
	// since may have given its doc id to another vector. seed is the seed of
	// the 2-means, as a split with the index held takes it, and reads counts
	// the vectors read.
	removedSeq uint64
	seed       uint64
	reads      int
}

// compute computes the 2-means of the split over the vectors read, on copies
// of its own, and the half of every member: with no lock of the index held.
func (s *lateSplit) compute(dims int, l2 distancer.Provider) {
	s.sides = make([]int, len(s.docIDs))
	members := make([]uint32, 0, len(s.docIDs))
	for i, v := range s.vectors {
		if v != nil {
			members = append(members, uint32(i))
		}
	}
	if len(members) < 2 {
		s.failed = true
		return
	}
	left, right, _, err := bisect(s.vectors, dims, cluster{members: members, leaves: 2, path: 1}, s.seed)
	if err != nil {
		s.failed = true
		return
	}
	sums := make([]float64, dims)
	s.means = [2][]float32{mean(s.vectors, left.members, sums), mean(s.vectors, right.members, sums)}
	for i, v := range s.vectors {
		if v == nil {
			continue
		}
		side, err := nearerMean(l2, v, s.means)
		if err != nil {
			s.failed = true
			return
		}
		s.sides[i] = side
	}
}

// nearerMean is the half of a vector: the one of the nearer of the two means,
// the first where both are as near, as split has it.
func nearerMean(l2 distancer.Provider, v []float32, means [2][]float32) (int, error) {
	da, err := l2.SingleDist(v, means[0])
	if err != nil {
		return 0, err
	}
	db, err := l2.SingleDist(v, means[1])
	if err != nil {
		return 0, err
	}
	if db < da {
		return 1, nil
	}
	return 0, nil
}

// publishLateSplit publishes a split computed with no lock held, with the
// index held for writing, inside its step: the members are those the
// posting has now. One the split computed goes to its half; one that came
// since, or whose doc id may have been given again since, goes to the half of
// the nearer mean, its vector read now; one that left is not there; one
// whose vector the index does not hold goes with the first half, as with a
// split with the index held. A posting retired meanwhile, or back under its
// threshold, is left as it is, and nothing of the split is written. A split
// whose 2-means, or whose members now, leave a half empty counts as failed,
// as one with the index held does, and the posting tries again with its next
// insert. Whatever happens, the posting has no split noted after it.
func (g *growIndex) publishLateSplit(ctx context.Context, s *lateSplit) error {
	p := s.p
	defer delete(g.splitPending, p)
	if int(p) >= len(g.retired) || g.retired[p] || int(g.size[p]) <= g.meta.Threshold {
		g.stats.SplitsLateAbandoned++
		return nil
	}
	failed := func() error {
		g.stats.SplitsFailed++
		g.meta.SplitsFailed++
		return nil
	}
	if s.failed {
		return failed()
	}
	var dp diskPosting
	if err := g.fetchMembers(p, &dp); err != nil {
		return err
	}
	if err := g.fetchLists(p, &dp); err != nil {
		return err
	}
	g.stats.SplitRows.add(2, dp.bytes[diskBlockMembers]+dp.bytes[diskBlockEdges])
	if err := g.joinLists(p, &dp); err != nil {
		return err
	}
	if g.haloed() {
		bytes, err := g.fetchHalo(p, &dp.halo)
		if err != nil {
			return err
		}
		g.stats.SplitRows.add(1, bytes)
	}
	known := make(map[uint64]int, len(s.docIDs))
	if g.removedSeq == s.removedSeq {
		for i, docID := range s.docIDs {
			if s.vectors[i] != nil {
				known[docID] = i
			}
		}
	}
	n := len(dp.docIDs)
	vectors := make([][]float32, n)
	sideOf := make([]int, n)
	sizes := [2]int{}
	var raw []byte
	reread := 0
	for i, docID := range dp.docIDs {
		if _, lost := g.lost[docID]; lost {
			sizes[0]++
			continue
		}
		if at, found := known[docID]; found {
			vectors[i], sideOf[i] = s.vectors[at], s.sides[at]
		} else {
			var err error
			if raw, vectors[i], err = g.exact(docID, raw, nil); err != nil {
				return err
			}
			reread++
			if sideOf[i], err = nearerMean(g.l2, vectors[i], s.means); err != nil {
				return err
			}
		}
		sizes[sideOf[i]]++
	}
	g.stats.SplitVectors.add(s.reads+reread, (s.reads+reread)*4*g.meta.Dims)
	g.stats.SplitLateReread += reread
	if sizes[0] == 0 || sizes[1] == 0 {
		return failed()
	}
	g.stats.SplitsLate++
	return g.splitInto(ctx, p, &dp, vectors, s.means, sideOf, sizes)
}
