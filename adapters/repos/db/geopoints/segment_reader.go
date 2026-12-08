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
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"
	"sync"

	"github.com/weaviate/sroar"
)

// InnerReader answers a circle query from one layer of a bucket, a memtable or
// a segment. The bucket collects the matches of every layer first, then has
// every layer remove its deletions from the result, so layer order is
// irrelevant.
type InnerReader interface {
	WithinRange(ctx context.Context, c *Circle, out *sroar.Bitmap) error
	// RemoveDeleted removes from out the doc IDs this layer deletes.
	RemoveDeleted(out *sroar.Bitmap) error
}

// source reads a byte range of a segment body: a slice of the mapping, or a
// fresh buffer with pread.
type source interface {
	read(off, n uint64) ([]byte, error)
	size() uint64
}

type memSource []byte

func (s memSource) read(off, n uint64) ([]byte, error) {
	if off+n > uint64(len(s)) || off+n < off {
		return nil, fmt.Errorf("geopoints: read [%d, %d) past the body of %d bytes", off, off+n, len(s))
	}
	return s[off : off+n], nil
}

func (s memSource) size() uint64 { return uint64(len(s)) }

type preadSource struct {
	ra   io.ReaderAt
	base int64
	n    uint64
}

func (s *preadSource) read(off, n uint64) ([]byte, error) {
	if off+n > s.n || off+n < off {
		return nil, fmt.Errorf("geopoints: read [%d, %d) past the body of %d bytes", off, off+n, s.n)
	}
	buf := make([]byte, n)
	if _, err := s.ra.ReadAt(buf, s.base+int64(off)); err != nil && (err != io.EOF || n != 0) {
		return nil, fmt.Errorf("geopoints: pread %d bytes at %d: %w", n, off, err)
	}
	return buf, nil
}

func (s *preadSource) size() uint64 { return s.n }

type SegmentReader struct {
	src source
	hdr bodyHeader
}

func NewSegmentReader(body []byte) (*SegmentReader, error) {
	return newSegmentReader(memSource(body))
}

func NewSegmentReaderPread(ra io.ReaderAt, offset, size int64) (*SegmentReader, error) {
	return newSegmentReader(&preadSource{ra: ra, base: offset, n: uint64(size)})
}

func newSegmentReader(src source) (*SegmentReader, error) {
	raw, err := src.read(0, bodyHeaderSize)
	if err != nil {
		return nil, err
	}
	hdr, err := parseBodyHeader(raw)
	if err != nil {
		return nil, err
	}
	if hdr.size() != src.size() {
		return nil, fmt.Errorf("geopoints body declares %d bytes but holds %d", hdr.size(), src.size())
	}
	if hdr.pointCount > math.MaxUint32 {
		return nil, fmt.Errorf("geopoints body declares %d points, more than a leaf can address", hdr.pointCount)
	}
	return &SegmentReader{src: src, hdr: hdr}, nil
}

func (r *SegmentReader) PointCount() uint64 {
	return r.hdr.pointCount
}

// Deletions are the doc IDs this segment deletes from older ones. The bitmap
// may alias the mapping, so it is read-only.
func (r *SegmentReader) Deletions() (*sroar.Bitmap, error) {
	if r.hdr.deletionsLen == 0 {
		return sroar.NewBitmap(), nil
	}
	buf, err := r.src.read(bodyHeaderSize, r.hdr.deletionsLen)
	if err != nil {
		return nil, err
	}
	return sroar.FromBuffer(buf), nil
}

func (r *SegmentReader) RemoveDeleted(out *sroar.Bitmap) error {
	if r.hdr.deletionsLen == 0 || out.IsEmpty() {
		return nil
	}
	del, err := r.Deletions()
	if err != nil {
		return err
	}
	out.AndNot(del)
	return nil
}

func (r *SegmentReader) WithinRange(ctx context.Context, c *Circle, out *sroar.Bitmap) error {
	if r.hdr.nodeCount == 0 {
		return nil
	}

	// nodes are read in 4 KiB blocks as the descent reaches them: the layout is
	// depth-first, so a narrow query touches a few blocks, not the whole table
	const nodesPerBlock = 4096 / nodeSize
	var block []byte
	blockStart := uint32(math.MaxUint32)
	nodeAt := func(i uint32) (node, error) {
		if i >= r.hdr.nodeCount {
			return node{}, fmt.Errorf("geopoints: node %d out of %d", i, r.hdr.nodeCount)
		}
		if start := i - i%nodesPerBlock; start != blockStart {
			count := min(uint32(nodesPerBlock), r.hdr.nodeCount-start)
			b, err := r.src.read(r.hdr.nodesOffset()+uint64(start)*nodeSize, uint64(count)*nodeSize)
			if err != nil {
				return node{}, err
			}
			block, blockStart = b, start
		}
		return unmarshalNode(block[(i-blockStart)*nodeSize:]), nil
	}

	stack := make([]uint32, 0, 64)
	stack = append(stack, 0)
	visited := uint32(0)
	matches := collectorPool.Get().(*collector)
	defer matches.release()
	for len(stack) > 0 {
		// a corrupt tree whose children point back up must not loop
		visited++
		if visited > r.hdr.nodeCount {
			return fmt.Errorf("geopoints: tree of %d nodes does not terminate", r.hdr.nodeCount)
		}
		if visited%64 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}

		n, err := nodeAt(stack[len(stack)-1])
		if err != nil {
			return err
		}
		stack = stack[:len(stack)-1]

		if !c.IntersectsBox(n.Box) || c.rejectsBox(n.Box) {
			continue
		}
		if n.Kind == nodeKindInner {
			stack = append(stack, n.A, n.B)
			continue
		}
		if err := r.collectLeaf(c, n, matches); err != nil {
			return err
		}
	}
	matches.flush(out)
	return nil
}

// collectLeaf adds the leaf's matches to the collector. A leaf's doc IDs are
// sorted, so they form one sorted run.
func (r *SegmentReader) collectLeaf(c *Circle, n node, matches *collector) error {
	start, count := uint64(n.A), uint64(n.B)
	if start+count > r.hdr.pointCount {
		return fmt.Errorf("geopoints: leaf [%d, %d) past %d points", start, start+count, r.hdr.pointCount)
	}
	base := r.hdr.pointsOffset()
	ids, err := r.src.read(base+start*8, count*8)
	if err != nil {
		return err
	}

	if c.ContainsBox(n.Box) {
		for i := uint64(0); i < count; i++ {
			matches.add(binary.LittleEndian.Uint64(ids[i*8:]))
		}
	} else {
		lats, err := r.src.read(base+r.hdr.pointCount*8+start*4, count*4)
		if err != nil {
			return err
		}
		lons, err := r.src.read(base+r.hdr.pointCount*12+start*4, count*4)
		if err != nil {
			return err
		}
		for i := uint64(0); i < count; i++ {
			lat := math.Float32frombits(binary.LittleEndian.Uint32(lats[i*4:]))
			lon := math.Float32frombits(binary.LittleEndian.Uint32(lons[i*4:]))
			if c.containsFast(lat, lon) {
				matches.add(binary.LittleEndian.Uint64(ids[i*8:]))
			}
		}
	}
	matches.endRun()
	return nil
}

// collector gathers a layer's matches as runs, one per leaf, and turns them
// into a bitmap once. Doc IDs within a dense range are set in a bitset over
// that range and read back in order; spread-out ones are sorted by merging the
// runs pairwise, since or'ing every run into the result separately walks the
// growing bitmap each time.
type collector struct {
	ids      []uint64
	runEnds  []int
	scratch  []uint64
	dense    []uint64
	min, max uint64
}

// collectorPool keeps the buffers of recent queries: a broad one fills a
// megabyte or more, which would otherwise be garbage on every query.
var collectorPool = sync.Pool{New: func() any { return &collector{} }}

func (c *collector) release() {
	const keep = 1 << 20 // entries; larger buffers are left to the garbage collector
	if cap(c.ids) > keep || cap(c.dense) > keep || cap(c.scratch) > keep {
		return
	}
	c.ids, c.runEnds, c.scratch, c.dense = c.ids[:0], c.runEnds[:0], c.scratch[:0], c.dense[:0]
	collectorPool.Put(c)
}

func (c *collector) add(id uint64) {
	if len(c.ids) == 0 {
		c.min, c.max = id, id
	} else {
		c.min, c.max = min(c.min, id), max(c.max, id)
	}
	c.ids = append(c.ids, id)
}

func (c *collector) endRun() {
	if n := len(c.ids); len(c.runEnds) == 0 || c.runEnds[len(c.runEnds)-1] < n {
		c.runEnds = append(c.runEnds, n)
	}
}

func (c *collector) flush(out *sroar.Bitmap) {
	if len(c.ids) == 0 {
		return
	}
	c.endRun()

	// a dense bitset, unless the doc IDs are so spread out that it would dwarf
	// the matches; 8 words per match is 64 bytes against their 8
	words := (c.max-c.min)/64 + 1
	if words > uint64(len(c.ids))*8 {
		out.Or(sroar.FromSortedList(c.mergeRuns()))
		return
	}
	if uint64(cap(c.dense)) < words {
		c.dense = make([]uint64, words)
	}
	dense := c.dense[:words]
	clear(dense)
	for _, id := range c.ids {
		d := id - c.min
		dense[d>>6] |= 1 << (d & 63)
	}
	// the bitset enumerates in order, back into the slice it was built from
	sorted := c.ids[:0]
	for w, word := range dense {
		for word != 0 {
			sorted = append(sorted, c.min+uint64(w)*64+uint64(bits.TrailingZeros64(word)))
			word &= word - 1
		}
	}
	out.Or(sroar.FromSortedList(sorted))
}

// mergeRuns returns all ids sorted. A run that is not sorted is sorted first.
// It overwrites runEnds and may return either buffer.
func (c *collector) mergeRuns() []uint64 {
	start := 0
	for _, end := range c.runEnds {
		if run := c.ids[start:end]; !slices.IsSorted(run) {
			slices.Sort(run)
		}
		start = end
	}
	if len(c.runEnds) < 2 {
		return c.ids
	}
	if cap(c.scratch) < len(c.ids) {
		c.scratch = make([]uint64, max(len(c.ids), cap(c.ids)))
	}
	return mergeSortedRuns(c.ids, c.scratch[:len(c.ids)], c.runEnds)
}

// mergeSortedRuns merges the sorted runs of ids, which end at the offsets in
// ends, pairwise and bottom-up, ping-ponging between ids and scratch. It
// overwrites ends and returns whichever buffer holds the result.
func mergeSortedRuns(ids, scratch []uint64, ends []int) []uint64 {
	src, dst := ids, scratch
	for len(ends) > 1 {
		w, start, i := 0, 0, 0
		for ; i+1 < len(ends); i += 2 {
			mid, end := ends[i], ends[i+1]
			merge2(dst[start:end], src[start:mid], src[mid:end])
			ends[w] = end
			w++
			start = end
		}
		if i < len(ends) {
			copy(dst[start:ends[i]], src[start:ends[i]])
			ends[w] = ends[i]
			w++
		}
		ends = ends[:w]
		src, dst = dst, src
	}
	return src
}

// merge2 merges the sorted a and b into dst, which holds len(a)+len(b). The
// loop is branchless: a data-dependent branch mispredicts on random ids.
func merge2(dst, a, b []uint64) {
	if len(a) == 0 || len(b) == 0 || a[len(a)-1] <= b[0] {
		copy(dst[copy(dst, a):], b)
		return
	}
	i, j, k := 0, 0, 0
	for i < len(a) && j < len(b) {
		x, y := a[i], b[j]
		t := 0
		if x <= y {
			t = 1
		}
		dst[k] = min(x, y)
		i += t
		j += 1 - t
		k++
	}
	k += copy(dst[k:], a[i:])
	copy(dst[k:], b[j:])
}

// pointChunk bounds the scratch a pread source allocates per read to a megabyte.
const pointChunk = 1 << 16

// appendPoints appends the segment's points to dst, leaving out those drop
// reports; drop may be nil.
func (r *SegmentReader) appendPoints(dst []Point, drop func(docID uint64) bool) ([]Point, error) {
	n := r.hdr.pointCount
	base := r.hdr.pointsOffset()
	for start := uint64(0); start < n; start += pointChunk {
		count := min(uint64(pointChunk), n-start)
		ids, err := r.src.read(base+start*8, count*8)
		if err != nil {
			return dst, err
		}
		lats, err := r.src.read(base+n*8+start*4, count*4)
		if err != nil {
			return dst, err
		}
		lons, err := r.src.read(base+n*12+start*4, count*4)
		if err != nil {
			return dst, err
		}
		for i := uint64(0); i < count; i++ {
			id := binary.LittleEndian.Uint64(ids[i*8:])
			if drop != nil && drop(id) {
				continue
			}
			dst = append(dst, Point{
				DocID: id,
				Lat:   math.Float32frombits(binary.LittleEndian.Uint32(lats[i*4:])),
				Lon:   math.Float32frombits(binary.LittleEndian.Uint32(lons[i*4:])),
			})
		}
	}
	return dst, nil
}

func (r *SegmentReader) Points() ([]Point, error) {
	return r.appendPoints(make([]Point, 0, r.hdr.pointCount), nil)
}
