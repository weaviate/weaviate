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
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/pkg/errors"
)

// checkHeal checks what an index that heals by blocks keeps of its healing,
// with nothing running next to it and no block in flight: the bytes in
// memory are those of the file; every recent vector is held, not marked
// deleted and counted in its posting, which is open, and keeps its list if
// and only if its byte tells so (healKeptBit); the notices are of
// recent vectors that have not entered a crossing, held by vectors of the
// index, and counted by posting; and the lists with holes that wait are
// counted by posting.
func (g *growIndex) checkHeal() error {
	h := g.heal
	if h == nil {
		return errors.New("the index does not heal by blocks")
	}
	var raw []byte
	if g.mem != nil {
		// In memory the bytes are not kept in a file: the index heals every
		// vector again when it opens (growHeal.openMem).
		if _, err := os.Stat(filepath.Join(g.dir, growHealFile)); !os.IsNotExist(err) {
			return errors.Errorf("an index in memory has a file of the bytes of the healing (%v)", err)
		}
		raw = h.state
	} else {
		var err error
		if raw, err = os.ReadFile(filepath.Join(g.dir, growHealFile)); err != nil {
			return err
		}
	}
	if len(h.state) != len(g.live) {
		return errors.Errorf("%d bytes of the healing in memory for %d doc ids", len(h.state), len(g.live))
	}
	// What the workers share is read as they change it, under their lock
	// (pickMu). A worker lets go of the postings of its block with nothing of
	// the index held (growHeal.done), after its last write: whoever checks
	// with the index held, once no vector is recent, may come before it, and
	// waits for it here. A block that is still at work never lets go while
	// the index is held, and is told as before.
	if err := func() error {
		h.pickMu.Lock()
		defer h.pickMu.Unlock()
		for waited := 0; len(h.busy) != 0 && waited < 500; waited++ {
			h.pickMu.Unlock()
			time.Sleep(10 * time.Millisecond)
			h.pickMu.Lock()
		}
		if len(h.busy) != 0 {
			return errors.Errorf("%d postings are still in a block in flight", len(h.busy))
		}
		// What the completions that wait hold (reserve) is what they hold, in
		// the batch form alone.
		held := map[uint32]int{}
		for _, c := range h.completions {
			if !c.reserving {
				continue
			}
			if !c.detected || !h.cfg.completesByBatch() {
				return errors.Errorf("a completion of posting %d holds its postings, detected %t, batch %t", c.p, c.detected,
					h.cfg.completesByBatch())
			}
			for _, p := range c.posts {
				held[p]++
			}
		}
		reserved := make(map[uint32]int, len(h.reserved))
		for p, n := range h.reserved {
			reserved[p] = int(n)
		}
		return sameCounts("postings held for completions", held, reserved)
	}(); err != nil {
		return err
	}
	postingOf := g.st.side.postingOf
	recent, kept, holed := map[uint32]int{}, map[uint32]int{}, map[uint32]int{}
	recents, waiting := 0, 0
	for docID, b := range h.state {
		onDisk := uint8(0)
		if docID < len(raw) {
			onDisk = raw[docID]
		}
		if onDisk != b {
			return errors.Errorf("the byte of doc %d is %#x in memory and %#x in its file", docID, b, onDisk)
		}
		if b == 0 {
			continue
		}
		if !g.live[docID] || (g.deleted != nil && g.deleted[docID]) {
			return errors.Errorf("doc %d has the byte %#x, and the index does not hold it, or it is marked deleted", docID, b)
		}
		switch {
		case b&healRecentBit != 0:
			if b&^healKeptBit != healRecentBit {
				return errors.Errorf("doc %d is recent, and its byte %#x tells more", docID, b)
			}
			r := h.recents[uint32(docID)]
			if r == nil {
				return errors.Errorf("doc %d is recent, and nothing is kept of it", docID)
			}
			if r.keeps != (b&healKeptBit != 0) {
				return errors.Errorf("doc %d keeps its list %t, and its byte %#x", docID, r.keeps, b)
			}
			recent[postingOf[docID]]++
			if r.keeps {
				kept[postingOf[docID]]++
			}
			recents++
		case healWaits(b):
			holed[postingOf[docID]]++
			waiting++
		}
	}
	if len(h.recents) != recents {
		return errors.Errorf("%d recent vectors by their bytes, %d kept in memory", recents, len(h.recents))
	}
	if got := h.demand.Load(); got != int64(recents+waiting) {
		return errors.Errorf("%d vectors wait to be healed, the count the queries read says %d", recents+waiting, got)
	}
	for p, hp := range h.postings {
		if int(p) >= len(g.retired) || g.retired[p] {
			return errors.Errorf("posting %d is open, and retired", p)
		}
		if hp.recent <= 0 || hp.recent != recent[p] {
			return errors.Errorf("posting %d is open with %d recent vectors, and holds %d", p, hp.recent, recent[p])
		}
		if hp.kept != kept[p] {
			return errors.Errorf("posting %d is open with %d vectors a merge made recent again, and holds %d", p, hp.kept,
				kept[p])
		}
		if !slices.IsSorted(hp.crossed) {
			return errors.Errorf("the postings posting %d crossed with are not in order: %v", p, hp.crossed)
		}
	}
	for p, n := range recent {
		if h.postings[p] == nil {
			return errors.Errorf("posting %d holds %d recent vectors, and is not open", p, n)
		}
	}
	// What an open posting has crossed with is true of all its recent
	// vectors: it crossed with each posting, and with itself, at a change not
	// before the one the last of them came at.
	lastCame := map[uint32]uint64{}
	for v, r := range h.recents {
		if r.since == 0 || r.since > h.changes {
			return errors.Errorf("doc %d came at change %d, of %d", v, r.since, h.changes)
		}
		p := postingOf[v]
		lastCame[p] = max(lastCame[p], r.since)
	}
	for p, hp := range h.postings {
		for _, q := range hp.crossed {
			if at := hp.crossedAt[q]; at < lastCame[p] {
				return errors.Errorf("posting %d has crossed with posting %d at change %d, before its recent vector that came "+
					"last, at %d", p, q, at, lastCame[p])
			}
		}
		if hp.self && hp.selfAt < lastCame[p] {
			return errors.Errorf("posting %d has crossed with itself at change %d, before its recent vector that came last, "+
				"at %d", p, hp.selfAt, lastCame[p])
		}
	}
	if err := sameCounts("old lists with holes that wait", holed, h.holedIn); err != nil {
		return err
	}
	noticed := map[uint32]int{}
	for u, list := range h.notices {
		if int(u) >= len(g.live) || !g.live[u] {
			return errors.Errorf("doc %d holds %d notices, and the index does not hold it", u, len(list))
		}
		if len(list) == 0 {
			return errors.Errorf("doc %d holds an empty list of notices", u)
		}
		for _, v := range list {
			r := h.recents[v]
			if r == nil {
				return errors.Errorf("doc %d holds a notice of doc %d, which is not recent", u, v)
			}
			if !slices.Contains(r.left, u) {
				return errors.Errorf("doc %d holds a notice of doc %d, which did not leave it one", u, v)
			}
		}
		noticed[postingOf[u]] += len(list)
	}
	if err := sameCounts("notices", noticed, h.noticedIn); err != nil {
		return err
	}
	for v, r := range h.recents {
		if r.entered() && r.left != nil {
			return errors.Errorf("doc %d entered a crossing, and still has notices out", v)
		}
		if r.cand != nil && r.dep != nil {
			return errors.Errorf("doc %d has its nearest and a deposit", v)
		}
		for _, u := range r.left {
			if g.live[u] && !slices.Contains(h.notices[u], v) {
				return errors.Errorf("doc %d left a notice with doc %d, which does not hold it", v, u)
			}
		}
		if err := checkDeposit(g, v, r.dep); err != nil {
			return err
		}
		if (r.est == nil) != (r.vec == nil) || (r.vec != nil && len(r.vec) != g.meta.Dims) {
			return errors.Errorf("doc %d keeps an estimator %t and a vector of %d dimensions", v, r.est != nil, len(r.vec))
		}
		if r.est != nil && !r.entered() {
			return errors.Errorf("doc %d keeps an estimator and entered no crossing", v)
		}
	}
	if err := checkHolders(h); err != nil {
		return err
	}
	if n := h.recentN.Load(); n != int64(len(h.recents)) {
		return errors.Errorf("the healing counts %d recent vectors, there are %d", n, len(h.recents))
	}
	for _, c := range h.completions {
		for _, docID := range c.docs {
			if !g.live[docID] {
				return errors.Errorf("a completion of posting %d waits for doc %d, which the index does not hold", c.p, docID)
			}
		}
	}
	live := 0
	for _, retired := range g.retired {
		if !retired {
			live++
		}
	}
	if h.live != live {
		return errors.Errorf("the healing counts %d live postings, there are %d", h.live, live)
	}
	if b := h.brake; b != nil {
		s := b.snapshot()
		if s.recent != len(h.recents) || s.cap != healBrakeCap(live, h.cfg.brakeEvery) {
			return errors.Errorf("the brake reads %d recent vectors and B %d; there are %d, and B is %d", s.recent, s.cap,
				len(h.recents), healBrakeCap(live, h.cfg.brakeEvery))
		}
	}
	return nil
}

// checkHolders checks the index of the deposits by member (healHolders)
// against the deposits the recent vectors keep: a node for every entry of
// every deposit, in the chain of its owner and in that of its member, both
// ways, and no other; the free nodes are the rest of the arena, which is let
// go once no vector is recent.
func checkHolders(h *growHeal) error {
	hs := &h.holders
	if len(hs.head) < len(h.state) {
		return errors.Errorf("the index of the deposits has room for %d doc ids, the healing for %d", len(hs.head), len(h.state))
	}
	entries := 0
	for v, r := range h.recents {
		var ids []uint32
		if r.dep != nil {
			ids = r.dep.ids
		}
		entries += len(ids)
		var chain []uint32
		for n := r.held; n != 0; n = hs.node(n).nextOwn {
			if len(chain) > len(hs.nodes) {
				return errors.Errorf("the chain of the deposit of doc %d loops", v)
			}
			if x := hs.node(n); x.owner != v {
				return errors.Errorf("the chain of the deposit of doc %d has a node of doc %d", v, x.owner)
			}
			chain = append(chain, hs.node(n).member)
		}
		sorted := slices.Clone(ids)
		slices.Sort(sorted)
		slices.Sort(chain)
		if !slices.Equal(sorted, chain) {
			return errors.Errorf("doc %d has %v in its deposit, and %v in the index of the deposits", v, sorted, chain)
		}
	}
	if hs.used != entries {
		return errors.Errorf("the index of the deposits counts %d entries, the deposits have %d", hs.used, entries)
	}
	linked := 0
	for u, first := range hs.head {
		prev, steps := int32(0), 0
		for n := first; n != 0; n = hs.node(n).next {
			if steps++; steps > len(hs.nodes) {
				return errors.Errorf("the chain of doc %d in the index of the deposits loops", u)
			}
			x := hs.node(n)
			if x.member != uint32(u) || x.prev != prev {
				return errors.Errorf("the chain of doc %d in the index of the deposits has a node of doc %d, after %d where "+
					"it says %d", u, x.member, prev, x.prev)
			}
			if r := h.recents[x.owner]; r == nil || r.dep == nil || !slices.Contains(r.dep.ids, uint32(u)) {
				return errors.Errorf("the index of the deposits has doc %d in the deposit of doc %d, which does not hold it", u,
					x.owner)
			}
			prev = n
			linked++
		}
	}
	if linked != entries {
		return errors.Errorf("the chains by doc id of the index of the deposits have %d nodes, the deposits %d entries",
			linked, entries)
	}
	free := 0
	for n := hs.free; n != 0; n = hs.node(n).next {
		if free++; free > len(hs.nodes) {
			return errors.New("the free nodes of the index of the deposits loop")
		}
	}
	if free+hs.used != len(hs.nodes) {
		return errors.Errorf("the index of the deposits has %d nodes, %d free and %d used", len(hs.nodes), free, hs.used)
	}
	if len(h.recents) == 0 && hs.nodes != nil {
		return errors.Errorf("no vector is recent, and the index of the deposits keeps an arena of %d nodes", len(hs.nodes))
	}
	return nil
}

// checkDeposit checks the deposit of a recent vector: no more than a deposit
// keeps, each once, not itself, and every one a vector the index holds, if
// marked deleted: one that left was taken out of it (growHeal.forget).
func checkDeposit(g *growIndex, v uint32, dep *healDeposit) error {
	if dep == nil {
		return nil
	}
	if len(dep.ids) != len(dep.dists) || len(dep.ids) > g.heal.cfg.deposit {
		return errors.Errorf("doc %d has a deposit of %d entries and %d distances, %d at most", v, len(dep.ids),
			len(dep.dists), g.heal.cfg.deposit)
	}
	for i, u := range dep.ids {
		if u == v || slices.Index(dep.ids, u) != i {
			return errors.Errorf("doc %d has doc %d in its deposit twice, or itself", v, u)
		}
		if int(u) >= len(g.live) || !g.live[u] {
			return errors.Errorf("doc %d has doc %d in its deposit, which the index does not hold", v, u)
		}
	}
	return nil
}

// sameCounts checks that two counts by posting are the same, a posting
// without any being in neither.
func sameCounts(what string, want map[uint32]int, got map[uint32]int) error {
	for p, n := range want {
		if got[p] != n {
			return errors.Errorf("posting %d: %d %s, counted %d", p, n, what, got[p])
		}
	}
	for p, n := range got {
		if n <= 0 || want[p] != n {
			return errors.Errorf("posting %d: %d %s counted, there are %d", p, n, what, want[p])
		}
	}
	return nil
}
