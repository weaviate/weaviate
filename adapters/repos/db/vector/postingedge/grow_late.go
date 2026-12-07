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
