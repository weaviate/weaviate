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

	"github.com/pkg/errors"
)

// checkHeal checks what an index that heals by blocks keeps of its healing,
// with nothing running next to it and no block in flight: the bytes in
// memory are those of the file; every recent vector is held, not marked
// deleted and counted in its posting, which is open; the notices are of
// recent vectors that have not entered a crossing, held by vectors of the
// index, and counted by posting; and the lists with holes that wait are
// counted by posting.
func (g *growIndex) checkHeal() error {
	h := g.heal
	if h == nil {
		return errors.New("the index does not heal by blocks")
	}
	raw, err := os.ReadFile(filepath.Join(g.dir, growHealFile))
	if err != nil {
		return err
	}
	if len(h.state) != len(g.live) {
		return errors.Errorf("%d bytes of the healing in memory for %d doc ids", len(h.state), len(g.live))
	}
	if len(h.busy) != 0 {
		return errors.Errorf("%d postings are still in a block in flight", len(h.busy))
	}
	postingOf := g.st.side.postingOf
	recent, holed := map[uint32]int{}, map[uint32]int{}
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
			if b != healRecentBit {
				return errors.Errorf("doc %d is recent, and its byte %#x tells more", docID, b)
			}
			if h.recents[uint32(docID)] == nil {
				return errors.Errorf("doc %d is recent, and nothing is kept of it", docID)
			}
			recent[postingOf[docID]]++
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
		if !slices.IsSorted(hp.crossed) {
			return errors.Errorf("the postings posting %d crossed with are not in order: %v", p, hp.crossed)
		}
	}
	for p, n := range recent {
		if h.postings[p] == nil {
			return errors.Errorf("posting %d holds %d recent vectors, and is not open", p, n)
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
		if r.cand != nil && r.left != nil {
			return errors.Errorf("doc %d entered a crossing, and still has notices out", v)
		}
		for _, u := range r.left {
			if g.live[u] && !slices.Contains(h.notices[u], v) {
				return errors.Errorf("doc %d left a notice with doc %d, which does not hold it", v, u)
			}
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
