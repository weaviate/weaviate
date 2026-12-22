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
	"math/bits"
	"slices"
	"sync"

	"github.com/weaviate/sroar"
)

// source reads a byte range of a segment body: a slice of the mapping, or a
// copy with pread.
type source interface {
	read(off, n uint64) ([]byte, error)
	// copies reports whether read returns a copy, not a slice of a mapping.
	copies() bool
	// readInto is read, except that pread fills scratch when it is large enough.
	// The result is valid until the next call with the same scratch.
	readInto(off, n uint64, scratch []byte) ([]byte, error)
	size() uint64
}

type memSource []byte

func (s memSource) read(off, n uint64) ([]byte, error) {
	if off+n > uint64(len(s)) || off+n < off {
		return nil, fmt.Errorf("geopoints: read [%d, %d) past the body of %d bytes", off, off+n, len(s))
	}
	return s[off : off+n], nil
}

func (s memSource) readInto(off, n uint64, _ []byte) ([]byte, error) { return s.read(off, n) }

func (s memSource) size() uint64 { return uint64(len(s)) }

func (s memSource) copies() bool { return false }

type preadSource struct {
	ra   io.ReaderAt
	base int64
	n    uint64
}

func (s *preadSource) read(off, n uint64) ([]byte, error) {
	return s.readInto(off, n, nil)
}

func (s *preadSource) readInto(off, n uint64, scratch []byte) ([]byte, error) {
	if off+n > s.n || off+n < off {
		return nil, fmt.Errorf("geopoints: read [%d, %d) past the body of %d bytes", off, off+n, s.n)
	}
	buf := scratch
	if uint64(cap(buf)) < n {
		buf = make([]byte, n)
	}
	buf = buf[:n]
	if _, err := s.ra.ReadAt(buf, s.base+int64(off)); err != nil && (err != io.EOF || n != 0) {
		return nil, fmt.Errorf("geopoints: pread %d bytes at %d: %w", n, off, err)
	}
	return buf, nil
}

func (s *preadSource) size() uint64 { return s.n }

func (s *preadSource) copies() bool { return true }

// SegmentReader serves one segment body. The header and the node table are
// validated and held in memory when it is opened, so a query reads only the
// leaves it needs. It is safe for concurrent use: it is immutable after open,
// and every query and compaction of a segment shares one.
type SegmentReader struct {
	src       source
	hdr       bodyHeader
	nodes     []node
	deletions *sroar.Bitmap
}

// OpenOption configures how a SegmentReader is opened.
type OpenOption func(*openConfig)

type openConfig struct {
	allocCheck func(bytes int64) error
}

// WithAllocCheck makes open ask check whether it may allocate the given number
// of bytes, once the header is read and before anything is allocated. An error
// fails the open and is wrapped in the one returned.
func WithAllocCheck(check func(bytes int64) error) OpenOption {
	return func(c *openConfig) { c.allocCheck = check }
}

func NewSegmentReader(body []byte, opts ...OpenOption) (*SegmentReader, error) {
	return newSegmentReader(memSource(body), opts)
}

func NewSegmentReaderPread(ra io.ReaderAt, offset, size int64, opts ...OpenOption) (*SegmentReader, error) {
	return newSegmentReader(&preadSource{ra: ra, base: offset, n: uint64(size)}, opts)
}

// openAllocation is what opening a body of this header allocates: the decoded
// nodes, the deletions validation scratch, and for a source that copies also the
// raw node table and the deletions. The scratch is an upper bound, as the header
// does not give the deletions' key count.
func openAllocation(hdr bodyHeader, src source) int64 {
	n := uint64(hdr.nodeCount)*nodeSize + hdr.deletionsLen/2
	if src.copies() {
		n += uint64(hdr.nodeCount)*nodeSize + hdr.deletionsLen
	}
	return int64(n)
}

func newSegmentReader(src source, opts []OpenOption) (*SegmentReader, error) {
	var cfg openConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	raw, err := src.read(0, bodyHeaderSize)
	if err != nil {
		return nil, err
	}
	hdr, err := parseBodyHeader(raw)
	if err != nil {
		return nil, err
	}
	size := src.size()
	// leafOffset is at most 2^37+32 because the node count is a u32 and the other
	// two terms are bounded by size, so the sum wraps only for a body of 2^62 bytes
	if hdr.leafDataLen > size || hdr.deletionsLen > size ||
		hdr.leafOffset()+hdr.leafDataLen+hdr.deletionsLen != size {
		return nil, fmt.Errorf("geopoints body declares %d nodes, %d leaf data bytes and %d deletion bytes, "+
			"which do not fill its %d bytes", hdr.nodeCount, hdr.leafDataLen, hdr.deletionsLen, size)
	}
	if hdr.leafDataLen < leafPadding {
		return nil, fmt.Errorf("geopoints leaf data of %d bytes is shorter than its padding", hdr.leafDataLen)
	}
	if cfg.allocCheck != nil {
		if err := cfg.allocCheck(openAllocation(hdr, src)); err != nil {
			return nil, fmt.Errorf("geopoints: open %d nodes: %w", hdr.nodeCount, err)
		}
	}
	tbl, err := src.read(bodyHeaderSize, uint64(hdr.nodeCount)*nodeSize)
	if err != nil {
		return nil, err
	}
	nodes := make([]node, hdr.nodeCount)
	for i := range nodes {
		nodes[i] = unmarshalNode(tbl[i*nodeSize:])
	}
	if err := validateNodes(nodes, hdr); err != nil {
		return nil, err
	}
	deletions, err := openDeletions(src, hdr)
	if err != nil {
		return nil, err
	}
	return &SegmentReader{src: src, hdr: hdr, nodes: nodes, deletions: deletions}, nil
}

// openDeletions validates the deletions section and returns its bitmap, which
// aliases the mapping or, for pread, the one copy read here.
func openDeletions(src source, hdr bodyHeader) (*sroar.Bitmap, error) {
	if hdr.deletionsLen == 0 {
		return sroar.NewBitmap(), nil
	}
	buf, err := src.read(hdr.deletionsOffset(), hdr.deletionsLen)
	if err != nil {
		return nil, err
	}
	if err := validateDeletions(buf); err != nil {
		return nil, err
	}
	return sroar.FromBuffer(buf), nil
}

// validateNodes checks that the nodes form one preorder tree whose boxes nest,
// and whose leaves count the header's points and have blocks long enough for
// their box. The blocks must lie back to back in preorder and fill the leaf data
// up to its padding; a leaf's exact length is checked when it is decoded.
func validateNodes(nodes []node, hdr bodyHeader) error {
	if len(nodes) == 0 {
		if hdr.pointCount != 0 {
			return fmt.Errorf("geopoints body declares %d points but no nodes", hdr.pointCount)
		}
		return nil
	}
	blocks := hdr.leafDataLen - leafPadding
	var points uint64
	// right children still to come, innermost last; each is the node that
	// follows the subtree being walked
	var pending []uint64
	next := uint64(0)
	var blocksEnd uint64
	for i := range nodes {
		n := &nodes[i]
		if uint64(i) != next {
			return fmt.Errorf("geopoints node %d is not in preorder", i)
		}
		b := n.Box
		if !(b.MinLat <= b.MaxLat) || !(b.MinLon <= b.MaxLon) { // false for NaN
			return fmt.Errorf("geopoints node %d has an invalid box", i)
		}
		if !n.isLeaf() {
			right := n.rightChild()
			if right <= uint64(i)+1 || right >= uint64(len(nodes)) {
				return fmt.Errorf("geopoints node %d has right child %d of %d nodes", i, right, len(nodes))
			}
			for _, child := range [...]struct {
				name string
				idx  uint64
			}{{"left", uint64(i) + 1}, {"right", right}} {
				if !boxContains(b, nodes[child.idx].Box) {
					return fmt.Errorf("geopoints node %d has a box that does not contain its %s child %d",
						i, child.name, child.idx)
				}
			}
			pending = append(pending, right)
			next = uint64(i) + 1
			continue
		}
		if n.Count > MaxPointsPerLeaf {
			return fmt.Errorf("geopoints leaf %d has %d points, more than %d", i, n.Count, MaxPointsPerLeaf)
		}
		minLen := blockSize(uint64(n.Count), 0, newCoordFrame(b))
		off, length := n.blockOffset(), uint64(n.blockLen())
		if length < minLen || length > minLen+8*uint64(n.Count) {
			return fmt.Errorf("geopoints leaf %d has a %d byte block, want %d to %d bytes for %d points",
				i, length, minLen, minLen+8*uint64(n.Count), n.Count)
		}
		if off != blocksEnd {
			return fmt.Errorf("geopoints leaf %d has its block at %d, want %d where the previous block ends",
				i, off, blocksEnd)
		}
		if length > blocks-off {
			return fmt.Errorf("geopoints leaf %d has a %d byte block at %d outside its %d bytes of leaf data",
				i, length, off, blocks)
		}
		blocksEnd = off + length
		points += uint64(n.Count)
		if len(pending) > 0 {
			next = pending[len(pending)-1]
			pending = pending[:len(pending)-1]
		} else {
			next = uint64(len(nodes))
		}
	}
	if next != uint64(len(nodes)) {
		return fmt.Errorf("geopoints tree ends before node %d", next)
	}
	if blocksEnd != blocks {
		return fmt.Errorf("geopoints leaf blocks end at %d, but the leaf data holds %d bytes before its padding",
			blocksEnd, blocks)
	}
	if points != hdr.pointCount {
		return fmt.Errorf("geopoints leaves hold %d points but the header declares %d", points, hdr.pointCount)
	}
	return nil
}

// boxContains reports whether inner lies within outer; -0 and +0 are equal.
func boxContains(outer, inner Box) bool {
	return outer.MinLat <= inner.MinLat && inner.MaxLat <= outer.MaxLat &&
		outer.MinLon <= inner.MinLon && inner.MaxLon <= outer.MaxLon
}

func (r *SegmentReader) PointCount() uint64 {
	return r.hdr.pointCount
}

// Deletions are the doc IDs this segment removes, which hides them in every
// layer. The bitmap is shared by every caller and may alias the mapping, so it
// is read-only.
func (r *SegmentReader) Deletions() (*sroar.Bitmap, error) {
	return r.deletions, nil
}

// RemoveDeleted removes this segment's deletions from out.
func (r *SegmentReader) RemoveDeleted(out *sroar.Bitmap) error {
	if out.IsEmpty() {
		return nil
	}
	out.AndNot(r.deletions)
	return nil
}

// WithinRange adds the points of this segment within c to out.
func (r *SegmentReader) WithinRange(ctx context.Context, c *Circle, out *sroar.Bitmap) error {
	if len(r.nodes) == 0 {
		return nil
	}

	var stack [64]uint32
	pending := append(stack[:0], 0)
	var scratch []byte
	visited := 0
	matches := collectorPool.Get().(*collector)
	defer matches.release()
	for len(pending) > 0 {
		visited++
		if visited%64 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}

		idx := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		n := &r.nodes[idx]

		if !c.IntersectsBox(n.Box) || c.rejectsBox(n.Box) {
			continue
		}
		if !n.isLeaf() {
			pending = append(pending, idx+1, uint32(n.rightChild()))
			continue
		}
		blk, err := r.leafBlock(n, scratch)
		if err != nil {
			return err
		}
		scratch = blk.buf[:0]
		blk.collect(c, matches)
	}
	matches.flush(out)
	return nil
}

// leafView is a decoded block header: where the ID residuals and the two
// coordinate columns sit in buf, which extends past the block by the padding.
type leafView struct {
	buf            []byte
	count          uint64
	base, k        uint64
	latOff, lonOff uint64
	frame          coordFrame
	box            Box
}

// leafBlock reads leaf n and checks its block length against its ID width.
func (r *SegmentReader) leafBlock(n *node, scratch []byte) (leafView, error) {
	buf, err := r.src.readInto(r.hdr.leafOffset()+n.blockOffset(), uint64(n.blockLen())+leafPadding, scratch)
	if err != nil {
		return leafView{}, err
	}
	return newLeafView(n, buf)
}

// newLeafView decodes the header of leaf n's block, which starts buf and is
// followed by at least the padding.
func newLeafView(n *node, buf []byte) (leafView, error) {
	v := leafView{buf: buf, count: uint64(n.Count), box: n.Box, frame: newCoordFrame(n.Box)}
	v.base, v.k = binary.LittleEndian.Uint64(buf), uint64(buf[8])
	if v.k > 8 || blockSize(v.count, v.k, v.frame) != uint64(n.blockLen()) {
		return leafView{}, fmt.Errorf("geopoints leaf of %d points has a %d byte block with %d byte doc ID residuals",
			n.Count, n.blockLen(), v.k)
	}
	v.latOff = blockHeaderSize + v.count*v.k
	v.lonOff = v.latOff + (v.count*uint64(v.frame.wLat)+7)/8
	return v, nil
}

func unpack(buf []byte, i uint64, w uint, mask uint64) uint64 {
	p := i * uint64(w)
	return (binary.LittleEndian.Uint64(buf[p>>3:]) >> (p & 7)) & mask
}

func (v *leafView) idMask() uint64 {
	if v.k == 8 {
		return ^uint64(0)
	}
	return uint64(1)<<(8*v.k) - 1
}

func (v *leafView) docID(i, mask uint64) uint64 {
	return v.base + binary.LittleEndian.Uint64(v.buf[blockHeaderSize+i*v.k:])&mask
}

func (v *leafView) coords(i uint64, latMask, lonMask uint64) (lat, lon float32) {
	var dLat, dLon uint64
	if v.frame.wLat > 0 {
		dLat = unpack(v.buf[v.latOff:], i, v.frame.wLat, latMask)
	}
	if v.frame.wLon > 0 {
		dLon = unpack(v.buf[v.lonOff:], i, v.frame.wLon, lonMask)
	}
	return unsortable(v.frame.minLat + uint32(dLat)), unsortable(v.frame.minLon + uint32(dLon))
}

// collect adds the leaf's matches to the collector. A leaf's doc IDs are
// sorted, so they form one sorted run.
func (v *leafView) collect(c *Circle, matches *collector) {
	idMask := v.idMask()
	if c.ContainsBox(v.box) {
		v.addAll(matches, idMask)
	} else {
		latMask, lonMask := uint64(1)<<v.frame.wLat-1, uint64(1)<<v.frame.wLon-1
		for i := uint64(0); i < v.count; i++ {
			lat, lon := v.coords(i, latMask, lonMask)
			if c.containsFast(lat, lon) {
				matches.add(v.docID(i, idMask))
			}
		}
	}
	matches.endRun()
}

// addAll appends every doc ID of the leaf in one pass over a buffer grown once.
func (v *leafView) addAll(matches *collector, idMask uint64) {
	n := int(v.count)
	ids := slices.Grow(matches.ids, n)
	dst := ids[len(ids) : len(ids)+n]
	src, k, base := v.buf[blockHeaderSize:], int(v.k), v.base
	lo, hi := ^uint64(0), uint64(0)
	for i := range dst {
		id := base + binary.LittleEndian.Uint64(src[i*k:])&idMask
		dst[i] = id
		lo, hi = min(lo, id), max(hi, id)
	}
	if len(ids) == 0 {
		matches.min, matches.max = lo, hi
	} else {
		matches.min, matches.max = min(matches.min, lo), max(matches.max, hi)
	}
	matches.ids = ids[:len(ids)+n]
}

// collector gathers a layer's matches as runs, one per leaf, and turns them
// into a bitmap once. Doc IDs within a dense range are set in a bitset over
// that range and read back in order; spread-out ones are sorted, by merging the
// runs pairwise or by a radix sort when there are many runs, since or'ing every
// run into the result separately walks the growing bitmap each time.
type collector struct {
	ids      []uint64
	runEnds  []int
	scratch  []uint64
	dense    []uint64
	counts   [radixBuckets]int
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
	c.reset()
	collectorPool.Put(c)
}

// reset empties the buffers, keeping their capacity.
func (c *collector) reset() {
	c.ids, c.runEnds, c.scratch, c.dense = c.ids[:0], c.runEnds[:0], c.scratch[:0], c.dense[:0]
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
		out.Or(sroar.FromSortedList(c.sortSpread()))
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

// sortSpread returns all ids sorted, by whichever of the radix sort and the
// run merge is cheaper for the runs collected. It may return either buffer.
func (c *collector) sortSpread() []uint64 {
	if !radixBeatsMerge(len(c.ids), len(c.runEnds), c.max-c.min) {
		return c.mergeRuns()
	}
	if cap(c.scratch) < len(c.ids) {
		c.scratch = make([]uint64, max(len(c.ids), cap(c.ids)))
	}
	return radixSort(c.ids, c.scratch[:len(c.ids)], c.min, c.max, &c.counts)
}

// Radix sort digits are radixBits wide.
const (
	radixBits    = 11
	radixBuckets = 1 << radixBits
)

// Cost model of the two sorts, in units of one radix element move. The merge
// moves each id once per level, about 2.3 times as slowly as a radix pass does;
// every radix pass also clears and sums its counters, which costs as much as
// moving radixPassFixed ids. The merge keeps near-ties: it is the cheaper
// choice for the few short runs of a narrow query.
const (
	mergeCostNum, mergeCostDen = 7, 3
	radixPassFixed             = 768
)

// radixBeatsMerge reports whether radix sorting n ids spread over span+1
// values is cheaper than merging them from the given number of sorted runs.
func radixBeatsMerge(n, runs int, span uint64) bool {
	if runs < 2 {
		return false
	}
	levels := bits.Len(uint(runs - 1))
	passes := (bits.Len64(span) + radixBits - 1) / radixBits
	return n*levels*mergeCostNum > passes*(n+radixPassFixed)*mergeCostDen
}

// radixSort sorts ids, which lie in [lo, hi], by LSD passes over id-lo,
// ping-ponging between ids and scratch, and returns whichever holds the
// result. The runs need not be sorted.
func radixSort(ids, scratch []uint64, lo, hi uint64, counts *[radixBuckets]int) []uint64 {
	src, dst := ids, scratch[:len(ids)]
	for shift := 0; shift < bits.Len64(hi-lo); shift += radixBits {
		clear(counts[:])
		for _, id := range src {
			counts[((id-lo)>>shift)&(radixBuckets-1)]++
		}
		sum := 0
		for i, n := range counts {
			counts[i], sum = sum, sum+n
		}
		for _, id := range src {
			d := ((id - lo) >> shift) & (radixBuckets - 1)
			dst[counts[d]] = id
			counts[d]++
		}
		src, dst = dst, src
	}
	return src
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

// scanWindow bounds the leaf data a full scan reads at once.
const scanWindow = 256 << 10

// appendPoints appends the segment's points to dst, leaving out those drop
// reports; drop may be nil. It reads the leaf data in windows of consecutive
// blocks and checks ctx before each.
func (r *SegmentReader) appendPoints(ctx context.Context, dst []Point, drop func(docID uint64) bool) ([]Point, error) {
	var scratch []byte
	for i := 0; i < len(r.nodes); {
		if err := ctx.Err(); err != nil {
			return dst, err
		}
		for i < len(r.nodes) && !r.nodes[i].isLeaf() {
			i++
		}
		if i == len(r.nodes) {
			break
		}
		// blocks are contiguous in node order, so the window ends where the last
		// leaf's block does, and its padding is read from what follows
		first, last := i, i
		start := r.nodes[first].blockOffset()
		end := start + uint64(r.nodes[first].blockLen())
		for j := i + 1; j < len(r.nodes); j++ {
			n := &r.nodes[j]
			if !n.isLeaf() {
				continue
			}
			if blockEnd := n.blockOffset() + uint64(n.blockLen()); blockEnd-start <= scanWindow {
				end, last = blockEnd, j
			} else {
				break
			}
		}
		win, err := r.src.readInto(r.hdr.leafOffset()+start, end-start+leafPadding, scratch)
		if err != nil {
			return dst, err
		}
		scratch = win[:0]
		for j := first; j <= last; j++ {
			n := &r.nodes[j]
			if !n.isLeaf() {
				continue
			}
			v, err := newLeafView(n, win[n.blockOffset()-start:])
			if err != nil {
				return dst, err
			}
			idMask := v.idMask()
			latMask, lonMask := uint64(1)<<v.frame.wLat-1, uint64(1)<<v.frame.wLon-1
			for k := uint64(0); k < v.count; k++ {
				id := v.docID(k, idMask)
				if drop != nil && drop(id) {
					continue
				}
				lat, lon := v.coords(k, latMask, lonMask)
				dst = append(dst, Point{DocID: id, Lat: lat, Lon: lon})
			}
		}
		i = last + 1
	}
	return dst, nil
}

func (r *SegmentReader) Points() ([]Point, error) {
	return r.appendPoints(context.Background(), make([]Point, 0, r.hdr.pointCount), nil)
}
