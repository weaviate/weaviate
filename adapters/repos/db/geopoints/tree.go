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
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"
	"sync"
)

// MaxPointsPerLeaf bounds a leaf: it is read and decoded whole, so it trades
// tree depth against wasted distance checks on the boundary.
const MaxPointsPerLeaf = 256

// Segment body layout, little-endian. It follows the lsmkv segment header and
// is the whole data section: the index section is empty, like the
// roaringsetrange strategy's, so the generic segment loader never parses it.
//
//	header, 32 bytes
//	  u16 version        (bodyVersion)
//	  u16 reserved
//	  u32 node count
//	  u64 point count
//	  u64 deletions length
//	  u64 leaf data length, including the padding
//	nodes: node count × 32 bytes in preorder, so an inner node's left child
//	  is the next node
//	  f32 minLat, maxLat, minLon, maxLon; an inner node's box contains its children's
//	  u64 X      inner: index of the right child   leaf: offset of its block in the leaf data
//	  u32 Count  inner: 0                           leaf: number of points
//	  u32 Z      inner: 0                           leaf: length of its block
//	leaf data: the leaf blocks back to back in node order, then 8 zero bytes so a decoder
//	  can load 8 bytes at any offset
//	deletions: serialized sroar bitmap
//
// A leaf block holds the leaf's doc IDs sorted ascending as u64 base (the
// smallest), u8 k (bytes per residual) and count × k bytes of id - base. The
// coordinates follow as residuals against the leaf box minimum on the
// order-preserving float32 to uint32 map, bit-packed in widths derived from
// the box: all latitudes, padded to a byte, then all longitudes.
const (
	bodyVersion     = uint16(2)
	bodyHeaderSize  = 32
	nodeSize        = 32
	leafPadding     = 8
	blockHeaderSize = 9 // u64 base, u8 k
)

// node is one entry of the node table. An inner node has Count 0, the right
// child's index in X and 0 in Z. A leaf has its block's offset in the leaf data
// in X and the block's length in Z.
type node struct {
	Box   Box
	X     uint64
	Count uint32
	Z     uint32
}

func (n *node) isLeaf() bool { return n.Count != 0 }

func (n *node) rightChild() uint64 { return n.X }

func (n *node) blockOffset() uint64 { return n.X }

func (n *node) blockLen() uint32 { return n.Z }

func (n *node) marshal(dst []byte) {
	binary.LittleEndian.PutUint32(dst[0:], math.Float32bits(n.Box.MinLat))
	binary.LittleEndian.PutUint32(dst[4:], math.Float32bits(n.Box.MaxLat))
	binary.LittleEndian.PutUint32(dst[8:], math.Float32bits(n.Box.MinLon))
	binary.LittleEndian.PutUint32(dst[12:], math.Float32bits(n.Box.MaxLon))
	binary.LittleEndian.PutUint64(dst[16:], n.X)
	binary.LittleEndian.PutUint32(dst[24:], n.Count)
	binary.LittleEndian.PutUint32(dst[28:], n.Z)
}

func unmarshalNode(src []byte) node {
	return node{
		Box: Box{
			MinLat: math.Float32frombits(binary.LittleEndian.Uint32(src[0:])),
			MaxLat: math.Float32frombits(binary.LittleEndian.Uint32(src[4:])),
			MinLon: math.Float32frombits(binary.LittleEndian.Uint32(src[8:])),
			MaxLon: math.Float32frombits(binary.LittleEndian.Uint32(src[12:])),
		},
		X:     binary.LittleEndian.Uint64(src[16:]),
		Count: binary.LittleEndian.Uint32(src[24:]),
		Z:     binary.LittleEndian.Uint32(src[28:]),
	}
}

// coordFrame maps a leaf's coordinates to residuals against its box minimum.
type coordFrame struct {
	minLat, minLon uint32
	wLat, wLon     uint
}

func newCoordFrame(box Box) coordFrame {
	f := coordFrame{minLat: sortable(box.MinLat), minLon: sortable(box.MinLon)}
	f.wLat = uint(bits.Len32(sortable(box.MaxLat) - f.minLat))
	f.wLon = uint(bits.Len32(sortable(box.MaxLon) - f.minLon))
	return f
}

// coordBytes is the size of the two packed coordinate columns.
func (f coordFrame) coordBytes(count uint64) uint64 {
	return (count*uint64(f.wLat)+7)/8 + (count*uint64(f.wLon)+7)/8
}

// sortable maps a float32 to a uint32 that orders like it, -0 below +0.
func sortable(f float32) uint32 {
	b := math.Float32bits(f)
	if b&0x80000000 != 0 {
		return ^b
	}
	return b | 0x80000000
}

func unsortable(s uint32) float32 {
	if s&0x80000000 != 0 {
		return math.Float32frombits(s ^ 0x80000000)
	}
	return math.Float32frombits(^s)
}

func idWidth(first, last uint64) uint64 {
	return uint64(bits.Len64(last-first)+7) / 8
}

func blockSize(count, k uint64, f coordFrame) uint64 {
	return blockHeaderSize + count*k + f.coordBytes(count)
}

// maxBlockSize bounds a block: 8 bytes per ID residual and 32 bits per coordinate.
const maxBlockSize = blockHeaderSize + MaxPointsPerLeaf*(8+4+4)

type bitWriter struct {
	buf []byte
	acc uint64
	n   uint
}

func (w *bitWriter) put(v uint64, width uint) {
	if width == 0 {
		return
	}
	w.acc |= v << w.n
	w.n += width
	for w.n >= 8 {
		w.buf = append(w.buf, byte(w.acc))
		w.acc >>= 8
		w.n -= 8
	}
}

func (w *bitWriter) flush() []byte {
	if w.n > 0 {
		w.buf = append(w.buf, byte(w.acc))
		w.acc, w.n = 0, 0
	}
	return w.buf
}

// appendLeaf appends the block of points, which must be sorted by doc ID.
func appendLeaf(dst []byte, points []Point, box Box) []byte {
	base := points[0].DocID
	k := idWidth(base, points[len(points)-1].DocID)
	dst = binary.LittleEndian.AppendUint64(dst, base)
	dst = append(dst, byte(k))
	var tmp [8]byte
	for i := range points {
		binary.LittleEndian.PutUint64(tmp[:], points[i].DocID-base)
		dst = append(dst, tmp[:k]...)
	}

	f := newCoordFrame(box)
	bw := bitWriter{buf: dst}
	for i := range points {
		bw.put(uint64(sortable(points[i].Lat)-f.minLat), f.wLat)
	}
	bw.flush()
	for i := range points {
		bw.put(uint64(sortable(points[i].Lon)-f.minLon), f.wLon)
	}
	return bw.flush()
}

// nodeCount: the split is always at the middle, so every split adds two nodes.
func nodeCount(n int) int {
	if n == 0 {
		return 0
	}
	return 2*leafCount(n) - 1
}

func leafCount(n int) int {
	if n <= MaxPointsPerLeaf {
		return 1
	}
	mid := n / 2
	return leafCount(mid) + leafCount(n-mid)
}

// Body is a segment's content before serialization. The first Size or WriteTo
// lays the tree out, reordering the points in place.
type Body struct {
	Points    []Point
	Deletions []byte

	mu       sync.Mutex
	prepared bool
	nodes    []node
	leafLen  uint64 // leaf blocks and padding
}

// Size is the number of bytes WriteTo writes, or 0 if the body cannot be laid out.
func (b *Body) Size() int {
	if err := b.prepare(context.Background()); err != nil {
		return 0
	}
	return b.size()
}

func (b *Body) size() int {
	return bodyHeaderSize + len(b.nodes)*nodeSize + int(b.leafLen) + len(b.Deletions)
}

func (b *Body) Bytes() []byte {
	buf := bytes.NewBuffer(make([]byte, 0, b.Size()))
	if _, err := b.WriteTo(context.Background(), buf); err != nil {
		panic(err) // a bytes.Buffer does not fail
	}
	return buf.Bytes()
}

// WriteTo writes exactly Size bytes, checking ctx along the way.
func (b *Body) WriteTo(ctx context.Context, w io.Writer) (int64, error) {
	cw := &countingWriter{w: w}
	err := b.write(ctx, cw)
	return cw.n, err
}

// Build is the body over points, reordered in place, and deletions (may be nil).
func Build(points []Point, deletions []byte) []byte {
	return (&Body{Points: points, Deletions: deletions}).Bytes()
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// prepare builds the tree once and refuses a body the reader would refuse. A failed
// attempt is not remembered: the points are only reordered, so a later one
// starts over.
func (b *Body) prepare(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.prepared {
		return nil
	}
	var nodes []node
	if len(b.Points) > 0 {
		if leaves := uint64(leafCount(len(b.Points))); !nodeTableFits(leaves) {
			return fmt.Errorf("geopoints: %d points need %d nodes, more than the format addresses",
				len(b.Points), 2*leaves-1)
		}
		bd := builder{ctx: ctx, points: b.Points, nodes: make([]node, 0, nodeCount(len(b.Points)))}
		bd.split(0, len(b.Points))
		if bd.err != nil {
			return bd.err
		}
		nodes = bd.nodes
	}
	var off uint64
	for i := range nodes {
		if nodes[i].isLeaf() {
			nodes[i].X = off
			off += uint64(nodes[i].blockLen())
		}
	}
	hdr := bodyHeader{nodeCount: uint32(len(nodes)), pointCount: uint64(len(b.Points)), leafDataLen: off + leafPadding}
	if err := validateNodes(nodes, hdr); err != nil {
		return fmt.Errorf("geopoints: points do not lay out as a readable tree: %w", err)
	}
	if len(b.Deletions) > 0 {
		if err := validateDeletions(b.Deletions); err != nil {
			return fmt.Errorf("geopoints: deletions are not readable: %w", err)
		}
	}
	b.nodes, b.leafLen, b.prepared = nodes, off+leafPadding, true
	return nil
}

// nodeTableFits reports whether a tree of the given leaves has few enough
// nodes for the u32 node count: every split adds two nodes.
func nodeTableFits(leaves uint64) bool { return 2*leaves-1 <= math.MaxUint32 }

const scratchSize = 64 << 10

func (b *Body) write(ctx context.Context, w io.Writer) error {
	if err := b.prepare(ctx); err != nil {
		return err
	}
	var hdr [bodyHeaderSize]byte
	binary.LittleEndian.PutUint16(hdr[0:], bodyVersion)
	binary.LittleEndian.PutUint32(hdr[4:], uint32(len(b.nodes)))
	binary.LittleEndian.PutUint64(hdr[8:], uint64(len(b.Points)))
	binary.LittleEndian.PutUint64(hdr[16:], uint64(len(b.Deletions)))
	binary.LittleEndian.PutUint64(hdr[24:], b.leafLen)
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}

	scratch := make([]byte, scratchSize)
	for lo := 0; lo < len(b.nodes); lo += scratchSize / nodeSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		hi := min(lo+scratchSize/nodeSize, len(b.nodes))
		for i := lo; i < hi; i++ {
			b.nodes[i].marshal(scratch[(i-lo)*nodeSize:])
		}
		if _, err := w.Write(scratch[:(hi-lo)*nodeSize]); err != nil {
			return err
		}
	}

	// leaves are in point order, so each one's points start where the last ended
	buf := scratch[:0]
	start := 0
	for i := range b.nodes {
		n := &b.nodes[i]
		if !n.isLeaf() {
			continue
		}
		if len(buf)+maxBlockSize > cap(buf) {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, err := w.Write(buf); err != nil {
				return err
			}
			buf = scratch[:0]
		}
		end := start + int(n.Count)
		buf = appendLeaf(buf, b.Points[start:end], n.Box)
		start = end
	}
	buf = append(buf, make([]byte, leafPadding)...)
	if _, err := w.Write(buf); err != nil {
		return err
	}
	if _, err := w.Write(b.Deletions); err != nil {
		return err
	}
	// a body completed after cancellation must not be installed as a segment
	return ctx.Err()
}

type builder struct {
	ctx    context.Context
	points []Point
	nodes  []node
	err    error
}

// split builds the subtree over points[lo:hi] and returns its node index. It
// splits the wider dimension, longitude scaled by the cosine of the mid
// latitude so leaves stay square-ish on the ground.
func (b *builder) split(lo, hi int) uint32 {
	idx := uint32(len(b.nodes))
	if b.err != nil {
		return idx
	}
	b.nodes = append(b.nodes, node{Box: boundingBox(b.points[lo:hi])})

	if hi-lo <= MaxPointsPerLeaf {
		// sorted doc IDs let a query build its result from sorted runs
		// instead of setting bits one at a time
		pts := b.points[lo:hi]
		slices.SortFunc(pts, func(a, b Point) int { return cmp.Compare(a.DocID, b.DocID) })
		n := &b.nodes[idx]
		n.Count = uint32(hi - lo)
		k := idWidth(pts[0].DocID, pts[len(pts)-1].DocID)
		n.Z = uint32(blockSize(uint64(n.Count), k, newCoordFrame(n.Box)))
		if idx%64 == 0 {
			b.err = b.ctx.Err()
		}
		return idx
	}

	box := b.nodes[idx].Box
	midLat := float64(box.MinLat+box.MaxLat) / 2
	lonExtent := float64(box.MaxLon-box.MinLon) * math.Abs(math.Cos(midLat*math.Pi/180))
	byLat := float64(box.MaxLat-box.MinLat) >= lonExtent

	// a median partition instead of a sort per level: n log n, not n log² n
	mid := lo + (hi-lo)/2
	selectNth(b.points[lo:hi], mid-lo, byLat)
	b.split(lo, mid)
	right := b.split(mid, hi)
	b.nodes[idx].X = uint64(right)
	return idx
}

// lessPoint orders by the split coordinate, then doc ID for determinism.
func lessPoint(a, b *Point, byLat bool) bool {
	var ca, cb float32
	if byLat {
		ca, cb = a.Lat, b.Lat
	} else {
		ca, cb = a.Lon, b.Lon
	}
	if ca != cb {
		return ca < cb
	}
	return a.DocID < b.DocID
}

// selectNth puts the element a sort would place at k there, with everything
// before it ordering no later and everything after it no earlier. Quickselect,
// median-of-three pivot; the doc ID tie-break keeps duplicates from degrading it.
func selectNth(points []Point, k int, byLat bool) {
	lo, hi := 0, len(points)-1
	for hi > lo {
		if hi-lo < 16 {
			insertionSort(points[lo:hi+1], byLat)
			return
		}
		mid := lo + (hi-lo)/2
		// median of three into points[mid], then move it out of the way
		if lessPoint(&points[mid], &points[lo], byLat) {
			points[mid], points[lo] = points[lo], points[mid]
		}
		if lessPoint(&points[hi], &points[lo], byLat) {
			points[hi], points[lo] = points[lo], points[hi]
		}
		if lessPoint(&points[hi], &points[mid], byLat) {
			points[hi], points[mid] = points[mid], points[hi]
		}
		pivot := points[mid]
		points[mid], points[hi-1] = points[hi-1], points[mid]

		// Hoare partition around the pivot now sitting at hi-1
		i, j := lo, hi-1
		for {
			for i++; lessPoint(&points[i], &pivot, byLat); i++ {
			}
			for j--; lessPoint(&pivot, &points[j], byLat); j-- {
			}
			if i >= j {
				break
			}
			points[i], points[j] = points[j], points[i]
		}
		points[i], points[hi-1] = points[hi-1], points[i]

		switch {
		case k == i:
			return
		case k < i:
			hi = i - 1
		default:
			lo = i + 1
		}
	}
}

func insertionSort(points []Point, byLat bool) {
	for i := 1; i < len(points); i++ {
		for j := i; j > 0 && lessPoint(&points[j], &points[j-1], byLat); j-- {
			points[j], points[j-1] = points[j-1], points[j]
		}
	}
}

func boundingBox(points []Point) Box {
	box := Box{MinLat: math.MaxFloat32, MaxLat: -math.MaxFloat32, MinLon: math.MaxFloat32, MaxLon: -math.MaxFloat32}
	for i := range points {
		box.MinLat = min(box.MinLat, points[i].Lat)
		box.MaxLat = max(box.MaxLat, points[i].Lat)
		box.MinLon = min(box.MinLon, points[i].Lon)
		box.MaxLon = max(box.MaxLon, points[i].Lon)
	}
	return box
}

type bodyHeader struct {
	nodeCount    uint32
	pointCount   uint64
	deletionsLen uint64
	leafDataLen  uint64
}

func parseBodyHeader(src []byte) (bodyHeader, error) {
	if len(src) < bodyHeaderSize {
		return bodyHeader{}, fmt.Errorf("geopoints body of %d bytes is shorter than its %d byte header",
			len(src), bodyHeaderSize)
	}
	if v := binary.LittleEndian.Uint16(src[0:]); v != bodyVersion {
		return bodyHeader{}, fmt.Errorf("geopoints body version %d, want %d", v, bodyVersion)
	}
	return bodyHeader{
		nodeCount:    binary.LittleEndian.Uint32(src[4:]),
		pointCount:   binary.LittleEndian.Uint64(src[8:]),
		deletionsLen: binary.LittleEndian.Uint64(src[16:]),
		leafDataLen:  binary.LittleEndian.Uint64(src[24:]),
	}, nil
}

func (h bodyHeader) leafOffset() uint64 {
	return bodyHeaderSize + uint64(h.nodeCount)*nodeSize
}

func (h bodyHeader) deletionsOffset() uint64 {
	return h.leafOffset() + h.leafDataLen
}
