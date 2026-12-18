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

// The vectors the completion of the badly covered went through, for the edge
// coverage of a diagnosis (heal1m/diag/brief-coverage.md): with
// healConfig.markCompletions, off by default, the completion marks in memory
// every vector it finds badly covered (detectSome) and every one it completes
// (one that ranked in a block of a completion that was applied). A vector
// found badly covered whose completion was dropped and found again from the
// start stays marked as found, and is marked as completed only if a later
// block of it is applied. Nothing is written: whoever asked reads them
// (Persistent.healCompletionMarks). Off, each place that would mark is a nil
// check.

// healCompletionMarks is the two sets, by doc id.
type healCompletionMarks struct {
	mu        sync.Mutex
	bad       map[uint32]struct{}
	completed map[uint32]struct{}
}

func newHealCompletionMarks() *healCompletionMarks {
	return &healCompletionMarks{bad: make(map[uint32]struct{}), completed: make(map[uint32]struct{})}
}

// markBad marks a vector the completion found badly covered.
func (h *growHeal) markBad(docID uint32) {
	m := h.completionMarks
	if m == nil {
		return
	}
	m.mu.Lock()
	m.bad[docID] = struct{}{}
	m.mu.Unlock()
}

// markCompleted marks the vectors a block of a completion completed, once it
// was applied: those that ranked in it.
func (h *growHeal) markCompleted(b *healBlock) {
	m := h.completionMarks
	if m == nil || b.kind != healByCompletion || len(b.rankers) == 0 {
		return
	}
	m.mu.Lock()
	for _, la := range b.rankers {
		m.completed[b.doc[la]] = struct{}{}
	}
	m.mu.Unlock()
}

// sorted returns the two sets, each in order.
func (m *healCompletionMarks) sorted() (bad, completed []uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	bad = make([]uint32, 0, len(m.bad))
	for docID := range m.bad {
		bad = append(bad, docID)
	}
	completed = make([]uint32, 0, len(m.completed))
	for docID := range m.completed {
		completed = append(completed, docID)
	}
	slices.Sort(bad)
	slices.Sort(completed)
	return bad, completed
}

// healCompletionMarks returns the doc ids the completion found badly covered
// and those it completed, each in order, and false when the index does not
// heal by blocks or was not told to mark them.
func (p *Persistent) healCompletionMarks() (bad, completed []uint32, on bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.g == nil || p.g.heal == nil || p.g.heal.completionMarks == nil {
		return nil, nil, false
	}
	bad, completed = p.g.heal.completionMarks.sorted()
	return bad, completed, true
}
