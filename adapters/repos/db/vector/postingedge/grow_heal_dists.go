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
	"sync/atomic"

	"github.com/pkg/errors"
)

// The distances of the edges of the docs, in memory while the healing has a
// backlog (the user's order of 10 December): the reads of their bucket by the
// blocks were 12.8 % of the CPU of an import, nearly all of it the search of
// the memtable. Their bucket stays what the index is: it is written as ever,
// and nothing of these is on disk, in the journal or in a backup, nor built
// when the index opens.
//
//   - The writes of the distances of a doc to their bucket put them in
//     memory too (growHeal.distsToWrite), with the posting of the doc locked
//     for writing or the index held for writing: dropPending, and the writes
//     of the cleanup, which takes out of memory those of a doc it takes out.
//   - A block that reads them from the bucket puts them in memory (fill),
//     with the posting locked for reading, under a lock of its stripe that
//     the blocks that read the same posting next to it wait for; whoever
//     reads them takes what is there once it is all there.
//   - Nobody reads them from memory next to a write of the same doc: the
//     lock of its posting keeps the two apart, as it keeps the read of the
//     bucket apart from its write. So what memory has of a doc is what its
//     bucket has, or nothing.
//   - They are in one table by doc id, published, grown (extend) and let go
//     by an atomic pointer: let go with the blocks kept for the next ones,
//     once the backlog is empty (letGoOfBlocks), and made again, all holes,
//     by the first block or write of the next backlog. A write to a table
//     let go is lost, and a read of the new one finds a hole and goes to the
//     bucket.
//
// healConfig.verifyDists has every read from memory checked against the
// bucket, for the tests.

// healEdgeDists is the table of the distances in memory: width a doc id, the
// most a list of edges holds.
type healEdgeDists struct {
	width int
	// n has, by doc id, 0 for a hole and otherwise 1 plus how many distances
	// vals has of it. It is read and set atomically: whoever fills a hole
	// sets it last, and whoever finds it set reads vals.
	n    []uint32
	vals []float32
}

// newHealDists returns a table of holes for the doc ids [0, keys).
func newHealEdgeDists(keys, width int) *healEdgeDists {
	return &healEdgeDists{width: width, n: make([]uint32, keys), vals: make([]float32, keys*width)}
}

// heap returns the heap of the table.
func (d *healEdgeDists) heap() int64 {
	return int64(4*cap(d.n) + 4*cap(d.vals))
}

// get copies into buf the distances the table has of docID, and tells
// whether it has them. The caller holds the posting of the doc locked.
func (d *healEdgeDists) get(docID uint64, buf []float32) ([]float32, bool) {
	if docID >= uint64(len(d.n)) {
		return buf, false
	}
	n := atomic.LoadUint32(&d.n[docID])
	if n == 0 {
		return buf, false
	}
	at := int(docID) * d.width
	return append(buf[:0], d.vals[at:at+int(n)-1]...), true
}

// set gives docID the given distances, or a hole if they are more than the
// table holds of a doc. The caller holds the posting of the doc locked for
// writing, or the index held for writing: nobody reads them next to it.
func (d *healEdgeDists) set(docID uint64, dists []float32) {
	if docID >= uint64(len(d.n)) {
		return
	}
	if len(dists) > d.width {
		atomic.StoreUint32(&d.n[docID], 0)
		return
	}
	copy(d.vals[int(docID)*d.width:], dists)
	atomic.StoreUint32(&d.n[docID], uint32(len(dists))+1)
}

// forget makes docID a hole. The caller holds the index for writing.
func (d *healEdgeDists) forget(docID uint64) {
	if docID < uint64(len(d.n)) {
		atomic.StoreUint32(&d.n[docID], 0)
	}
}

// fill gives docID, if it is a hole, the distances read from its bucket. The
// caller holds the posting of the doc locked for reading, and the lock of its
// stripe in distsFill: those that fill next to it fill the docs of other
// stripes, and those that read find the hole or what it set.
func (d *healEdgeDists) fill(docID uint64, dists []float32) {
	if docID >= uint64(len(d.n)) || len(dists) > d.width || atomic.LoadUint32(&d.n[docID]) != 0 {
		return
	}
	copy(d.vals[int(docID)*d.width:], dists)
	atomic.StoreUint32(&d.n[docID], uint32(len(dists))+1)
}

// grown returns a copy of the table with room for the doc ids [0, keys). The
// caller holds the index for writing.
func (d *healEdgeDists) grown(keys int) *healEdgeDists {
	if keys <= len(d.n) {
		return d
	}
	out := newHealEdgeDists(keys, d.width)
	copy(out.n, d.n)
	copy(out.vals, d.vals)
	return out
}

// distsKept tells whether the healing keeps the distances of the edges in
// memory: with the fast path, in an index whose edges are rows.
func (h *growHeal) distsKept() bool {
	if h.cfg.noFastPath {
		return false
	}
	_, rows := h.g.edgeStore.(growRows)
	return rows
}

// distsNow returns the table of the distances, making it if there is none
// and create is set. The caller holds the index, for reading at least: the doc
// ids it has room for do not change next to it.
func (h *growHeal) distsNow(create bool) *healEdgeDists {
	if d := h.dists.Load(); d != nil || !create || !h.distsKept() {
		return d
	}
	d := newHealEdgeDists(h.g.meta.Keys, max(h.g.meta.Neighbors, 1))
	if !h.dists.CompareAndSwap(nil, d) {
		return h.dists.Load()
	}
	h.distsPeaked(d.heap())
	return d
}

// distsToWrite returns the table the write of distances of docs to their
// bucket puts them in too: made if there is none and recent vectors wait, so
// that a write with no backlog, as the cleanup's of an index at rest, makes
// none. The caller holds the index, and the postings it writes locked for
// writing if it holds the index for reading.
func (h *growHeal) distsToWrite() *healEdgeDists {
	return h.distsNow(h.recentN.Load() > 0)
}

// distsOfDoc returns the distances memory has of docID into buf, read
// from their bucket and kept if it has none. kept tells whether they came
// from memory, and read is the bytes read from the bucket. The caller holds
// the posting p of the doc locked for reading.
func (h *growHeal) distsOfDoc(p uint32, docID uint64, buf []float32) (dists []float32, read int, kept bool, err error) {
	g := h.g
	d := h.distsNow(true)
	if d != nil {
		if dists, found := d.get(docID, buf); found {
			if h.cfg.verifyDists {
				if err := h.verifyDists(docID, dists); err != nil {
					return nil, 0, false, err
				}
			}
			return dists, 0, true, nil
		}
	}
	stored, err := g.dists.Get(growDocKey(docID))
	if err != nil {
		return nil, 0, false, errors.Wrapf(err, "read the distances of the edges of doc %d", docID)
	}
	if len(stored)%4 != 0 {
		return nil, 0, false, errors.Errorf("doc %d has %d bytes of distances", docID, len(stored))
	}
	dists = resized(buf, len(stored)/4)
	for e := range dists {
		dists[e] = getFloat32(stored[4*e:])
	}
	if hook := h.cfg.distsRead; hook != nil {
		hook(docID)
	}
	if d != nil {
		fill := &h.distsFill[p%healStripeCount]
		fill.Lock()
		d.fill(docID, dists)
		fill.Unlock()
	}
	return dists, len(stored), false, nil
}

// verifyDists reads the distances of docID from their bucket and fails if
// they are not those memory has (healConfig.verifyDists, for the tests).
func (h *growHeal) verifyDists(docID uint64, kept []float32) error {
	stored, err := h.g.dists.Get(growDocKey(docID))
	if err != nil {
		return errors.Wrapf(err, "read the distances of the edges of doc %d", docID)
	}
	want := make([]float32, len(stored)/4)
	for e := range want {
		want[e] = getFloat32(stored[4*e:])
	}
	if len(stored)%4 != 0 || !slices.Equal(want, kept) {
		return errors.Errorf("STOP: the distances kept of doc %d are not those of their bucket: %v, not %v",
			docID, kept, want)
	}
	if len(kept) > 0 {
		h.distsVerified.Add(1)
	}
	return nil
}

// extendDists gives the table room for the doc ids [0, keys), if there is
// one. The caller holds the index for writing; the table may be let go next
// to it, and then stays so.
func (h *growHeal) extendDists(keys int) {
	d := h.dists.Load()
	if d == nil || keys <= len(d.n) {
		return
	}
	grown := d.grown(keys)
	if h.dists.CompareAndSwap(d, grown) {
		h.distsPeaked(grown.heap())
	}
}

// distsPeaked counts the heap of a table made or grown in the most the
// tables took.
func (h *growHeal) distsPeaked(bytes int64) {
	for {
		peak := h.distsPeak.Load()
		if bytes <= peak || h.distsPeak.CompareAndSwap(peak, bytes) {
			return
		}
	}
}

// distsHeap returns the heap of the table there is, and the most the tables
// took since the index opened.
func (h *growHeal) distsHeap() (now, peak int64) {
	if d := h.dists.Load(); d != nil {
		now = d.heap()
	}
	return now, h.distsPeak.Load()
}
