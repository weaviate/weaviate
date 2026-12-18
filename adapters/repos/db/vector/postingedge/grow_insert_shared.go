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
	"github.com/pkg/errors"
)

// An insert of a batch into an index that heals by blocks writes next to the
// searches when it does not split its posting (Persistent.writeShared): as
// the apply of a block of the healing writes, with the index held for
// reading, its posting locked for writing and its step under stepMu
// (grow_heal_locks.go). What it writes is its posting, the doc id it gives a
// vector, and what only the writer keeps:
//
//   - the row of members of its posting, what waits of its edges, its count
//     of members and its counts of writes (size, rowSeq, memberSeq, pending),
//     under the lock of the posting: whoever reads them holds it for reading;
//   - the posting, the code, the slot and the byte of its doc id, which
//     nobody reads before it finds the doc id in its posting, under the lock
//     of the posting, or in what the healing keeps, under growHeal.mu; but
//     the readers of every doc id (ContainsDoc, Iterate) and the flat search
//     of a filter, which read the bytes of live under liveMu, and the start of a pass of the layout,
//     which keeps the writers out;
//   - what the healing keeps of its vector, under growHeal.mu, and its line,
//     under pickMu;
//   - the count of the writes (seq), atomically, and the rest of what only
//     the writer keeps under stepMu: the counts of the index, the meta, the
//     slots, the histogram and the members of the list of far vectors.
//
// What it would write of other postings, or what every search reads, it
// leaves owed to a hold of the index for writing right after it, before its
// batch tells it inserted: the rows that wait past their budget (capOwed)
// and the list of the far vectors searches read (farOwed). The rest of what
// an insert may do holds the index for writing, as every insert did, and is
// decided before it starts (sharesInsert).

// sharesInsert tells whether the insert of the given plan writes next to the
// searches (Persistent.writeShared): it does unless one of these holds.
//
//   - The index does not heal by blocks: its inserts write the lists of
//     other postings.
//   - Its posting splits.
//   - Its doc id was given a vector the index took out since it opened
//     (forgotten): what a block of the healing read of that vector may still
//     be in its memory.
//   - The list of the far vectors is being made again (rebuildFarSteps reads
//     the index next to the searches), or this insert would fill the
//     histogram it is made from (farPass reads every posting).
//   - The store is the index's own and it is due a cycle of flushes and
//     compactions.
//   - The counts of writes of the postings have no room for its posting yet:
//     they grow.
//
// The caller holds writeMu and the lock of the index for reading at least,
// and the plan was prepared (Persistent.prepare).
func (g *growIndex) sharesInsert(plan *growPlan) bool {
	if g.heal == nil {
		return false
	}
	p := plan.entry[0]
	if p >= uint64(len(g.retired)) || g.retired[p] || int(g.size[p])+1 > g.meta.Threshold {
		return false
	}
	if g.wasForgotten(plan.docID) {
		return false
	}
	if f := g.far; f != nil && (f.rebuild != nil || f.hist.Total+1 == uint64(farMinCount)) {
		return false
	}
	if !g.shared && g.sinceCycle+1 >= growCycleEvery {
		return false
	}
	return int(p) < len(g.rowSeq) && int(p) < len(g.rowVer) && int(p) < len(g.rowChecked) &&
		int(p) < len(g.memberSeq)
}

// forgot marks that the vector of a doc id left the index (forget). The
// caller writes alone.
func (g *growIndex) forgot(docID uint64) {
	w := int(docID / 64)
	if w >= len(g.forgotten) {
		g.forgotten = append(g.forgotten, make([]uint64, w+1-len(g.forgotten))...)
	}
	g.forgotten[w] |= 1 << (docID % 64)
}

// wasForgotten tells whether the vector of a doc id left the index since it
// opened. The caller holds writeMu.
func (g *growIndex) wasForgotten(docID uint64) bool {
	w := int(docID / 64)
	return w < len(g.forgotten) && g.forgotten[w]&(1<<(docID%64)) != 0
}

// owed tells whether an insert next to the searches left owed what a hold of
// the index for writing does after it: the rows past their budget, or the
// list of the far vectors. The caller holds stepMu, or writes alone.
func (g *growIndex) owed() bool {
	return g.capOwed() || g.farOwed
}

// payOwed does what the writes next to the searches left owed (owed): the
// rows past their budget, in a hold of their own (capHold), and the list of
// the far vectors, published. The caller writes alone, with the index held
// for writing.
func (g *growIndex) payOwed() error {
	if g.farOwed {
		g.publishFar()
		g.stats.OwedFar++
	}
	if g.capOwed() {
		g.stats.OwedRows++
		return errors.Wrap(g.capHold(), "write the rows past their budget")
	}
	return nil
}
