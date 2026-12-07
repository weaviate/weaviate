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

package geopoints

import (
	"cmp"
	"context"
	"slices"
	"sync"

	"github.com/weaviate/sroar"
)

// Memtable is the in-memory layer of a bucket: the points added and the doc
// IDs removed since the last flush. The lock guards reads against writes; the
// lsmkv memtable serializes the writers.
//
// The points sit in a quadtree over the whole coordinate range, so a query
// costs what the points near its circle cost, not the size of the memtable. A
// memtable holds everything written between two flushes, hundreds of thousands
// of points during an import, and every geo filter reads it. The tree only
// grows: a removal is a bit in deleted and the point stays until the flush.
type Memtable struct {
	lock sync.RWMutex
	// nodes[0] is the root. A node is a leaf holding points until it is split,
	// then its four children hold them.
	nodes []memNode
	// outliers are points outside the root box, which only a caller that
	// skipped Canonical can produce. Every query scans them.
	outliers     []Point
	count        int
	deleted      *sroar.Bitmap
	deletedCount int // GetCardinality would recompute it on every write
}

// memNode: children is the index of the first of four consecutive children in
// quadrant order (see quadrant), or 0 for a leaf, since the root is nobody's
// child.
type memNode struct {
	children uint32
	points   []Point
}

const (
	// memtableLeafSize is where a leaf splits. A leaf on the edge of a circle
	// is checked point by point, so it bounds the wasted checks of a query.
	memtableLeafSize = 256
	// memtableMaxDepth stops the splitting of points piled on one coordinate,
	// which no split separates. A cell at this depth is under a meter of
	// latitude, below the resolution of a float32 coordinate.
	memtableMaxDepth = 26
)

// memRoot is the box of canonical coordinates.
var memRoot = Box{MinLat: -90, MaxLat: 90, MinLon: -180, MaxLon: 180}

func NewMemtable() *Memtable {
	return &Memtable{nodes: make([]memNode, 1), deleted: sroar.NewBitmap()}
}

// quadrant is the child of a node split at (midLat, midLon) that holds the
// point, and childBox the box of that child: bit 0 is set for the upper
// latitude half, bit 1 for the upper longitude half. A point on a split line
// goes to the upper half, and the halves' boxes share the line, so a child's
// box holds every point of the child.
func quadrant(lat, lon, midLat, midLon float32) uint32 {
	var q uint32
	if lat >= midLat {
		q = 1
	}
	if lon >= midLon {
		q |= 2
	}
	return q
}

func childBox(b Box, midLat, midLon float32, q uint32) Box {
	if q&1 == 0 {
		b.MaxLat = midLat
	} else {
		b.MinLat = midLat
	}
	if q&2 == 0 {
		b.MaxLon = midLon
	} else {
		b.MinLon = midLon
	}
	return b
}

func boxMid(b Box) (float32, float32) {
	return b.MinLat + (b.MaxLat-b.MinLat)/2, b.MinLon + (b.MaxLon-b.MinLon)/2
}

// Add records a point. An earlier removal of the same doc ID stands: doc IDs
// are never reused, so such an add is a stale write for a point that is gone.
func (m *Memtable) Add(docID uint64, lat, lon float32) {
	m.lock.Lock()
	defer m.lock.Unlock()

	m.count++
	p := Point{DocID: docID, Lat: lat, Lon: lon}
	if !memRoot.Contains(lat, lon) { // also true for NaN
		m.outliers = append(m.outliers, p)
		return
	}

	idx, box, depth := uint32(0), memRoot, 0
	for m.nodes[idx].children != 0 {
		midLat, midLon := boxMid(box)
		q := quadrant(lat, lon, midLat, midLon)
		idx, box, depth = m.nodes[idx].children+q, childBox(box, midLat, midLon, q), depth+1
	}
	m.nodes[idx].points = append(m.nodes[idx].points, p)
	if len(m.nodes[idx].points) > memtableLeafSize && depth < memtableMaxDepth {
		m.split(idx, box)
	}
}

// split turns a leaf into an inner node. It keeps the points' order within
// each child, so doc IDs that arrived ascending stay ascending. Points piled
// on one coordinate all land in one child, which splits in turn on its next
// add until the depth runs out.
func (m *Memtable) split(idx uint32, box Box) {
	midLat, midLon := boxMid(box)
	first := uint32(len(m.nodes))
	m.nodes = append(m.nodes, memNode{}, memNode{}, memNode{}, memNode{})
	for _, p := range m.nodes[idx].points {
		child := &m.nodes[first+quadrant(p.Lat, p.Lon, midLat, midLon)]
		child.points = append(child.points, p)
	}
	m.nodes[idx] = memNode{children: first}
}

func (m *Memtable) Remove(docID uint64) {
	m.lock.Lock()
	defer m.lock.Unlock()

	if m.deleted.Set(docID) {
		m.deletedCount++
	}
}

// Size drives the flush decision and must be positive once anything was
// written, or the write-ahead log is discarded as empty. It counts what the
// flushed segment will hold, not the slack of the leaves' slices.
func (m *Memtable) Size() int {
	m.lock.RLock()
	defer m.lock.RUnlock()

	return m.count*16 + m.deletedCount*8
}

func (m *Memtable) WithinRange(ctx context.Context, c *Circle, out, deleted *sroar.Bitmap) error {
	m.lock.RLock()
	defer m.lock.RUnlock()

	deleted.Or(m.deleted)
	if m.count == 0 {
		return nil
	}

	matches := collectorPool.Get().(*collector)
	defer matches.release()

	for i := range m.outliers {
		if p := &m.outliers[i]; c.Contains(p.Lat, p.Lon) {
			matches.add(p.DocID)
		}
	}
	matches.endRun()

	err := m.descend(ctx,
		func(b Box) bool { return !c.IntersectsBox(b) || c.rejectsBox(b) },
		nil,
		func(box Box, points []Point) {
			if c.ContainsBox(box) {
				for i := range points {
					matches.add(points[i].DocID)
				}
			} else {
				for i := range points {
					if p := &points[i]; c.containsFast(p.Lat, p.Lon) {
						matches.add(p.DocID)
					}
				}
			}
			// a leaf's doc IDs are in arrival order, which is nearly always
			// sorted; the collector sorts a run that is not
			matches.endRun()
		})
	if err != nil {
		return err
	}
	matches.flush(out)
	return nil
}

// descend walks the quadtree under the caller's lock: prune drops a cell by
// its box, leaf handles the points of each leaf that was not dropped. With
// order, the cells it ranks lower are visited first; without, in any order.
func (m *Memtable) descend(ctx context.Context, prune func(Box) bool,
	order func(Box) float32, leaf func(box Box, points []Point),
) error {
	type frame struct {
		idx  uint32
		box  Box
		rank float32
	}
	// a pop pushes at most four frames, so the stack stays under 3 per level
	stack := make([]frame, 0, 3*memtableMaxDepth+4)
	stack = append(stack, frame{idx: 0, box: memRoot})
	for visited := 1; len(stack) > 0; visited++ {
		if visited%64 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		f := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		// a cell pushed before the search tightened may be prunable by now
		if order != nil && prune(f.box) {
			continue
		}
		n := &m.nodes[f.idx]

		if n.children == 0 {
			if len(n.points) > 0 {
				leaf(f.box, n.points)
			}
			continue
		}
		midLat, midLon := boxMid(f.box)
		first := len(stack)
		for q := uint32(0); q < 4; q++ {
			box := childBox(f.box, midLat, midLon, q)
			if prune(box) {
				continue
			}
			child := frame{idx: n.children + q, box: box}
			if order != nil {
				child.rank = order(box)
			}
			stack = append(stack, child)
		}
		if order != nil {
			// the lowest rank on top of the stack
			slices.SortFunc(stack[first:], func(a, b frame) int { return cmp.Compare(b.rank, a.rank) })
		}
	}
	return nil
}

func (m *Memtable) WithinBox(ctx context.Context, q *BoxQuery, out, deleted *sroar.Bitmap) error {
	m.lock.RLock()
	defer m.lock.RUnlock()

	deleted.Or(m.deleted)
	if m.count == 0 {
		return nil
	}

	matches := collectorPool.Get().(*collector)
	defer matches.release()

	for i := range m.outliers {
		if p := &m.outliers[i]; q.Contains(p.Lat, p.Lon) {
			matches.add(p.DocID)
		}
	}
	matches.endRun()

	err := m.descend(ctx,
		func(b Box) bool { return !q.IntersectsBox(b) },
		nil,
		func(box Box, points []Point) {
			inside := q.ContainsBox(box)
			for i := range points {
				if p := &points[i]; inside || q.Contains(p.Lat, p.Lon) {
					matches.add(p.DocID)
				}
			}
			matches.endRun()
		})
	if err != nil {
		return err
	}
	matches.flush(out)
	return nil
}

// MemtableNearest reads a memtable for a nearest search, which asks a layer
// for its removals and then for its points. On a live memtable an update
// between the two would show the point of the doc ID it retires next to the
// one that replaces it. So Nearest adds the removals made since to the bitmap
// the search excludes by, under the lock it reads the points with: the points
// and the removals it leaves behind are the memtable at one instant. The
// quadtree is rewritten as it grows, so there is no cheap copy to read instead.
type MemtableNearest struct {
	m       *Memtable
	deleted *sroar.Bitmap
}

// NearestReader reads m for a search that keeps a doc ID only while deleted
// does not hold it.
func (m *Memtable) NearestReader(deleted *sroar.Bitmap) *MemtableNearest {
	return &MemtableNearest{m: m, deleted: deleted}
}

func (r *MemtableNearest) CollectDeletions(deleted *sroar.Bitmap) error {
	r.m.lock.RLock()
	defer r.m.lock.RUnlock()

	deleted.Or(r.m.deleted)
	return nil
}

// Nearest offers n the points that can still enter its result, nearer cells
// first so the bound tightens early.
func (r *MemtableNearest) Nearest(ctx context.Context, n *Nearest) error {
	m := r.m
	m.lock.RLock()
	defer m.lock.RUnlock()

	r.deleted.Or(m.deleted)
	for i := range m.outliers {
		p := &m.outliers[i]
		n.offer(p.DocID, p.Lat, p.Lon)
	}
	return m.descend(ctx, n.prunes, n.approach, func(_ Box, points []Point) {
		for i := range points {
			p := &points[i]
			n.offer(p.DocID, p.Lat, p.Lon)
		}
	})
}

// Body is the segment content for a flush. A point this memtable also removes
// is dropped along with the removal, which can refer to nothing else since a
// doc ID is added once.
func (m *Memtable) Body() *Body {
	m.lock.RLock()
	defer m.lock.RUnlock()

	points := make([]Point, 0, m.count)
	carried := m.deleted.Clone()
	keep := func(leaf []Point) {
		for _, p := range leaf {
			if m.deleted.Contains(p.DocID) {
				carried.Remove(p.DocID)
				continue
			}
			points = append(points, p)
		}
	}
	keep(m.outliers)
	for i := range m.nodes {
		keep(m.nodes[i].points)
	}

	body := &Body{Points: points}
	if !carried.IsEmpty() {
		body.Deletions = carried.ToBuffer()
	}
	return body
}
