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
	"slices"
	"time"
)

// The blocks a search chooses: the variant by demand of the healing
// (grow_heal.go, block-healing-design.md, and bench-report.md of
// feat/posting-edge-index, "Sanado por bloques, variante por demanda"). The
// block is the set of postings a search of the index loaded, the ordinary
// search, which neither loads more nor waits. Of the members of those
// postings, the recent vectors and the old ones that are badly connected rank
// all the members of all of them, and the offers and the lists are those of
// every block (grow_heal_block.go). A recent vector is healed, and old, when a
// crossing puts fewer entries in its list than it takes to stay recent; a
// badly connected one is let be when a crossing puts none in its.
//
// Two triggers, each with its switch, both off by default. The queries: when
// a search ends it hands over the postings it loaded, to a line that never
// makes it wait (record), and a worker takes them later (pickRecord). And
// searches of the worker's own: from the recent vector that waits longest
// (pickOwn).

const (
	// healMaxRecord is the most postings a block a search chose has.
	healMaxRecord = 1024
	// healOwnK is the k of a search of the worker's own, whose answer is not
	// used: only what it loaded is.
	healOwnK = 10
	// healLineCompact is how many vectors must have left the head of the line
	// of those that wait before it is written down again from where it is.
	healLineCompact = 1024
)

// record takes the postings a query loaded, when its search ends
// (fetchedSearch.record). It costs the query a read of a counter while
// nothing waits to be healed, and otherwise a copy of the posting ids and a
// place in a line that never makes it wait: with the line full the record is
// dropped, and counted. It runs next to the other searches.
func (h *growHeal) record(loaded []uint32) {
	if h.records == nil || h.demand.Load() == 0 || len(loaded) == 0 {
		return
	}
	rec := h.recordPool.Get().(*healRecord)
	rec.posts = append(rec.posts[:0], loaded...)
	select {
	case h.records <- rec:
		h.recordsQueued.Add(1)
		if h.wake != nil {
			h.wake()
		}
	default:
		h.recordPool.Put(rec)
		h.recordsDropped.Add(1)
	}
}

// blockOf returns the block of the given postings a search loaded, with its
// postings taken: those of them that are live and in no block in flight. Nil
// if none of them holds a recent vector, nor an old one with holes that no
// crossing tried in vain: there is nobody to heal in it that the index knows
// of without reading a row. The caller holds what a search holds; blockOf
// holds pickMu, and the lock of the healing for reading.
func (h *growHeal) blockOf(kind healKind, posts []uint32, own uint32, hasOwn bool) *healBlock {
	g := h.g
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	h.mu.RLock()
	defer h.mu.RUnlock()
	b := h.newBlock(kind)
	wanted := false
	for _, p := range posts {
		if len(b.posts) == healMaxRecord {
			break
		}
		if int(p) >= len(g.retired) || g.retired[p] || slices.Contains(b.posts, p) {
			continue
		}
		if _, busy := h.busy[p]; busy {
			continue
		}
		b.posts = append(b.posts, p)
		change := uint64(0)
		if hp := h.postings[p]; hp != nil {
			change = hp.change
			wanted = wanted || hp.recent > 0
		}
		b.change = append(b.change, change)
		wanted = wanted || h.holedIn[p] > 0
	}
	if !wanted {
		h.putBlock(b)
		return nil
	}
	b.own, b.hasOwn = own, hasOwn
	for _, p := range b.posts {
		h.busy[p] = struct{}{}
	}
	return b
}

// pickRecord returns the block of the next record of a query that has
// somebody to heal, nil if none waits. The caller holds what a search holds.
func (h *growHeal) pickRecord() *healBlock {
	if h.records == nil {
		return nil
	}
	for {
		var rec *healRecord
		select {
		case rec = <-h.records:
		default:
			return nil
		}
		b := h.blockOf(healByQuery, rec.posts, 0, false)
		h.recordPool.Put(rec)
		h.statsMu.Lock()
		h.stats.RecordsTaken++
		if b == nil {
			h.stats.RecordsEmpty++
		}
		h.statsMu.Unlock()
		if b != nil {
			return b
		}
	}
}

// nextInLine takes out of the line of the recent vectors that wait the one
// that waits longest and whose posting is in no block in flight, and tells
// whether there was one. Those that are healed are passed over for good, and
// those whose posting is taken go to the end. The caller holds what a search
// holds; the bytes are read under the lock of the healing.
func (h *growHeal) nextInLine() (uint32, bool) {
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	h.mu.RLock()
	defer h.mu.RUnlock()
	postingOf := h.g.st.side.postingOf
	var (
		later []uint32
		docID uint32
		found bool
	)
	for !found && h.lineAt < len(h.line) {
		next := h.line[h.lineAt]
		h.lineAt++
		if int(next) >= len(h.state) || h.state[next]&healRecentBit == 0 {
			continue
		}
		if _, busy := h.busy[postingOf[next]]; busy {
			later = append(later, next)
			continue
		}
		docID, found = next, true
	}
	if h.lineAt >= healLineCompact && 2*h.lineAt >= len(h.line) {
		h.line = append(h.line[:0], h.line[h.lineAt:]...)
		h.lineAt = 0
	}
	h.line = append(h.line, later...)
	return docID, found
}

// requeue puts a recent vector at the end of the line of those that wait.
func (h *growHeal) requeue(docID uint32) {
	h.pickMu.Lock()
	h.line = append(h.line, docID)
	h.pickMu.Unlock()
}

// pickOwn returns the block of a search of the worker's own: the search of
// the index, as a query runs it but for its rescore, from the recent vector
// that waits longest. What it loaded is the block, with the posting of the
// vector whatever the search loaded: the vector is healed by what it ranks.
// Nil if no recent vector waits, or if nobody of what its search loaded is
// free to be crossed. The caller holds what a search holds, for as long as a
// query holds it.
func (h *growHeal) pickOwn(ctx context.Context) (*healBlock, error) {
	if !h.cfg.demandSearches {
		return nil, nil
	}
	h.mu.RLock()
	none := len(h.recents) == 0
	h.mu.RUnlock()
	if none {
		return nil, nil
	}
	docID, found := h.nextInLine()
	if !found {
		return nil, nil
	}
	g := h.g
	clock := time.Now()
	_, vector, err := g.exact(uint64(docID), nil, nil)
	if err != nil {
		h.requeue(docID)
		return nil, err
	}
	search := g.searcher()
	search.ef, search.noRescore = h.cfg.demandEF, true
	stats := diskSearchStats{KeepLoaded: true}
	if _, _, err := search.run(ctx, vector, healOwnK, nil, &stats); err != nil {
		h.requeue(docID)
		return nil, err
	}
	loaded := append(stats.Loaded, g.st.side.postingOf[docID])
	b := h.blockOf(healByOwn, loaded, docID, true)
	if b == nil {
		h.requeue(docID)
	}
	h.statsMu.Lock()
	h.stats.OwnSearches++
	h.stats.OwnSearchLoads += int64(len(stats.Loaded))
	h.stats.OwnSearchTime += time.Since(clock)
	h.statsMu.Unlock()
	return b, nil
}
