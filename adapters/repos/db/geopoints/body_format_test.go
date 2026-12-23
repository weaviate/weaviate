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
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/rand"
	"slices"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
)

func within(t *testing.T, r *SegmentReader, c *Circle) *sroar.Bitmap {
	t.Helper()
	out := sroar.NewBitmap()
	require.NoError(t, r.WithinRange(context.Background(), c, out))
	return out
}

func openBoth(t *testing.T, body []byte) map[string]*SegmentReader {
	t.Helper()
	mapped, err := NewSegmentReader(body)
	require.NoError(t, err)
	pread, err := NewSegmentReaderPread(bytes.NewReader(body), 0, int64(len(body)))
	require.NoError(t, err)
	return map[string]*SegmentReader{"mapped": mapped, "pread": pread}
}

// bruteForceSet is the sorted distinct doc IDs of the points in the circle.
func bruteForceSet(points []Point, c *Circle) []uint64 {
	return slices.Compact(bruteForce(points, c))
}

type bitPoint struct {
	id       uint64
	lat, lon uint32
}

func bitsOf(points []Point) []bitPoint {
	out := make([]bitPoint, len(points))
	for i, p := range points {
		out[i] = bitPoint{p.DocID, math.Float32bits(p.Lat), math.Float32bits(p.Lon)}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.id != b.id {
			return a.id < b.id
		}
		if a.lat != b.lat {
			return a.lat < b.lat
		}
		return a.lon < b.lon
	})
	return out
}

func negZero() float32 { return math.Float32frombits(0x80000000) }

func pointsFrom(_ *rand.Rand, n int, f func(i int) Point) []Point {
	out := make([]Point, n)
	for i := range out {
		out[i] = f(i)
	}
	return out
}

func randLat(r *rand.Rand) float32 { return float32(r.Float64()*180 - 90) }
func randLon(r *rand.Rand) float32 { return float32(r.Float64()*360 - 180) }

func TestBodyRoundTrip(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	latEdges := []float32{90, -90, 89.99999, -89.99999, 0, negZero(), 1e-30, -1e-30}
	lonEdges := []float32{180, -180, 179.99998, -179.99998, 0, negZero(), 1e-30, -1e-30}
	idSpan := func(k uint) uint64 { // the smallest residual that needs k bytes
		if k == 0 {
			return 0
		}
		return uint64(1) << (8*k - 1)
	}

	tests := []struct {
		name   string
		points []Point
	}{
		{"empty", nil},
		{"one point", []Point{{DocID: 5, Lat: 10, Lon: 20}}},
		{"exactly one leaf", pointsFrom(r, MaxPointsPerLeaf, func(i int) Point { return Point{uint64(i), randLat(r), randLon(r)} })},
		{"one past a leaf", pointsFrom(r, MaxPointsPerLeaf+1, func(i int) Point { return Point{uint64(i), randLat(r), randLon(r)} })},
		{"many leaves", pointsFrom(r, 3000, func(i int) Point { return Point{uint64(i * 2), randLat(r), randLon(r)} })},
		{"one coordinate", pointsFrom(r, 1000, func(i int) Point { return Point{uint64(i), 12.5, -7.25} })},
		{"duplicate doc IDs", pointsFrom(r, 1000, func(i int) Point { return Point{uint64(i % 7), randLat(r), randLon(r)} })},
		{"poles, antimeridian and zeros", pointsFrom(r, 1000, func(i int) Point {
			return Point{uint64(i), latEdges[r.Intn(len(latEdges))], lonEdges[r.Intn(len(lonEdges))]}
		})},
		{"doc IDs near the maximum", pointsFrom(r, 1000, func(i int) Point {
			return Point{math.MaxUint64 - uint64(r.Intn(100)), randLat(r), randLon(r)}
		})},
		{"doc IDs across the whole range", pointsFrom(r, 1000, func(i int) Point { return Point{r.Uint64(), randLat(r), randLon(r)} })},
		{"tight cluster", pointsFrom(r, 2000, func(i int) Point {
			return Point{uint64(i), 52 + float32(r.Float64()*1e-4), 4 + float32(r.Float64()*1e-4)}
		})},
	}
	for k := uint(0); k <= 8; k++ {
		span := idSpan(k)
		tests = append(tests, struct {
			name   string
			points []Point
		}{fmt.Sprintf("doc ID residuals of %d bytes", k), []Point{
			{DocID: 1 << 62, Lat: 1, Lon: 2}, {DocID: 1<<62 + span, Lat: 3, Lon: 4}, {DocID: 1<<62 + span/2, Lat: 5, Lon: 6},
		}})
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			original := slices.Clone(test.points)
			body := Build(slices.Clone(test.points), nil)
			for name, reader := range openBoth(t, body) {
				t.Run(name, func(t *testing.T) {
					assert.Equal(t, uint64(len(original)), reader.PointCount())
					stored, err := reader.Points()
					require.NoError(t, err)
					assert.Equal(t, bitsOf(original), bitsOf(stored), "coordinates come back bit-exact")

					qr := rand.New(rand.NewSource(2))
					for q := 0; q < 40; q++ {
						c := randomCircle(qr, original)
						out := within(t, reader, c)
						assert.Equal(t, bruteForceSet(original, c), out.ToArray(), "circle (%v,%v,%v)", c.Lat, c.Lon, c.Distance)
					}
					whole, err := NewCircle(0, 0, float32(math.Pi*earthRadiusMeters))
					require.NoError(t, err)
					out := within(t, reader, whole)
					assert.Equal(t, bruteForceSet(original, whole), out.ToArray())
				})
			}
		})
	}
}

// decodedLeaf is what the test decoder reads out of one leaf block.
type decodedLeaf struct {
	base, k   uint64
	residuals []uint64
	points    []Point
}

// decodedBody is an independent decoder of the layout in the tree.go comment.
type decodedBody struct {
	version                       uint16
	reserved                      uint16
	nodeCount                     uint32
	pointCount, delLen, leafLen   uint64
	nodes                         []decodedNode
	leafData, deletions, leafPads []byte
}

type decodedNode struct {
	box        [4]float32 // minLat, maxLat, minLon, maxLon
	x          uint64
	count, z   uint32
	leaf       decodedLeaf
	isLeafNode bool
}

var le = binary.LittleEndian

func decodeBody(t *testing.T, b []byte) decodedBody {
	t.Helper()
	d := decodedBody{
		version:    le.Uint16(b[0:]),
		reserved:   le.Uint16(b[2:]),
		nodeCount:  le.Uint32(b[4:]),
		pointCount: le.Uint64(b[8:]),
		delLen:     le.Uint64(b[16:]),
		leafLen:    le.Uint64(b[24:]),
	}
	pos := uint64(32)
	for i := uint32(0); i < d.nodeCount; i++ {
		n := b[pos : pos+32]
		dn := decodedNode{
			x:     le.Uint64(n[16:]),
			count: le.Uint32(n[24:]),
			z:     le.Uint32(n[28:]),
		}
		for j := 0; j < 4; j++ {
			dn.box[j] = math.Float32frombits(le.Uint32(n[4*j:]))
		}
		d.nodes = append(d.nodes, dn)
		pos += 32
	}
	d.leafData = b[pos : pos+d.leafLen]
	d.leafPads = d.leafData[d.leafLen-8:]
	d.deletions = b[pos+d.leafLen:]
	require.Equal(t, d.delLen, uint64(len(d.deletions)))

	for i := range d.nodes {
		n := &d.nodes[i]
		if n.count == 0 {
			continue
		}
		n.isLeafNode = true
		n.leaf = decodeLeaf(t, d.leafData[n.x:n.x+uint64(n.z)], n)
	}
	return d
}

// order is the monotone float32 map, written independently of the production one.
func order(f float32) uint32 {
	u := math.Float32bits(f)
	if u>>31 == 1 {
		return 0xffffffff - u
	}
	return u + 0x80000000
}

func unorder(o uint32) float32 {
	if o >= 0x80000000 {
		return math.Float32frombits(o - 0x80000000)
	}
	return math.Float32frombits(0xffffffff - o)
}

func bitLen(v uint64) uint {
	n := uint(0)
	for ; v > 0; v >>= 1 {
		n++
	}
	return n
}

// readBits reads width bits starting at bit position pos, least significant first.
func readBits(b []byte, pos, width uint) uint64 {
	var v uint64
	for i := uint(0); i < width; i++ {
		if b[(pos+i)/8]>>((pos+i)%8)&1 == 1 {
			v |= 1 << i
		}
	}
	return v
}

func decodeLeaf(t *testing.T, blk []byte, n *decodedNode) decodedLeaf {
	t.Helper()
	count := uint64(n.count)
	l := decodedLeaf{base: le.Uint64(blk), k: uint64(blk[8])}
	pos := uint64(9)
	for i := uint64(0); i < count; i++ {
		var v uint64
		for j := uint64(0); j < l.k; j++ {
			v |= uint64(blk[pos+j]) << (8 * j)
		}
		l.residuals = append(l.residuals, v)
		pos += l.k
	}
	minLat, minLon := order(n.box[0]), order(n.box[2])
	wLat, wLon := bitLen(uint64(order(n.box[1])-minLat)), bitLen(uint64(order(n.box[3])-minLon))
	latBytes, lonBytes := (count*uint64(wLat)+7)/8, (count*uint64(wLon)+7)/8
	require.Equal(t, pos+latBytes+lonBytes, uint64(len(blk)), "block length")
	lats, lons := blk[pos:pos+latBytes], blk[pos+latBytes:]
	for i := uint64(0); i < count; i++ {
		l.points = append(l.points, Point{
			DocID: l.base + l.residuals[i],
			Lat:   unorder(minLat + uint32(readBits(lats, uint(i)*wLat, wLat))),
			Lon:   unorder(minLon + uint32(readBits(lons, uint(i)*wLon, wLon))),
		})
	}
	return l
}

func TestBodyLayout(t *testing.T) {
	t.Run("a single point is a bare block", func(t *testing.T) {
		del := bitmapOf(7).ToBuffer()
		b := Build([]Point{{DocID: 7, Lat: 1, Lon: 2}}, del)

		want := make([]byte, 0, 100)
		want = append(want, 2, 0, 0, 0) // version, reserved
		want = le.AppendUint32(want, 1)
		want = le.AppendUint64(want, 1)
		want = le.AppendUint64(want, uint64(len(del)))
		want = le.AppendUint64(want, 9+8) // block and padding
		for _, f := range []float32{1, 1, 2, 2} {
			want = le.AppendUint32(want, math.Float32bits(f))
		}
		want = le.AppendUint64(want, 0) // block offset
		want = le.AppendUint32(want, 1) // points
		want = le.AppendUint32(want, 9) // block length
		want = le.AppendUint64(want, 7) // base
		want = append(want, 0)          // no residual bytes, no coordinate bits
		want = append(want, make([]byte, 8)...)
		want = append(want, del...)
		assert.Equal(t, want, b)
	})

	t.Run("decoded by hand", func(t *testing.T) {
		points := []Point{
			{DocID: 1_000_003, Lat: 48.5, Lon: 2.25},
			{DocID: 1_000_000, Lat: 48.25, Lon: 2.5},
			{DocID: 1_000_001, Lat: 0, Lon: -3},
			{DocID: 1_000_001, Lat: 48.75, Lon: 2.75},
		}
		points[2].Lat = negZero()
		del := bitmapOf(9).ToBuffer()
		b := Build(slices.Clone(points), del)
		d := decodeBody(t, b)

		assert.Equal(t, uint16(2), d.version)
		assert.Equal(t, uint16(0), d.reserved)
		assert.Equal(t, uint32(1), d.nodeCount)
		assert.Equal(t, uint64(4), d.pointCount)
		assert.Equal(t, uint64(len(del)), d.delLen)
		assert.Equal(t, del, d.deletions)
		assert.Equal(t, make([]byte, 8), d.leafPads)

		n := d.nodes[0]
		assert.Equal(t, [4]float32{negZero(), 48.75, -3, 2.75}, n.box)
		assert.Equal(t, math.Float32bits(negZero()), math.Float32bits(n.box[0]))
		assert.Equal(t, uint64(0), n.x)
		assert.Equal(t, uint32(4), n.count)
		assert.Equal(t, uint32(len(d.leafData)-8), n.z)

		assert.Equal(t, uint64(1_000_000), n.leaf.base)
		assert.Equal(t, uint64(1), n.leaf.k)
		assert.Equal(t, []uint64{0, 1, 1, 3}, n.leaf.residuals)
		assert.Equal(t, bitsOf(points), bitsOf(n.leaf.points))
		sorted := n.leaf.points
		assert.True(t, slices.IsSortedFunc(sorted, func(a, b Point) int { return int(a.DocID) - int(b.DocID) }))
	})

	t.Run("a tree is in preorder", func(t *testing.T) {
		points := genPoints(rand.New(rand.NewSource(3)), 5000)
		b := Build(slices.Clone(points), nil)
		d := decodeBody(t, b)

		var walk func(i uint32) (next uint32, got []Point)
		walk = func(i uint32) (uint32, []Point) {
			n := d.nodes[i]
			if n.isLeafNode {
				require.LessOrEqual(t, n.count, uint32(MaxPointsPerLeaf))
				return i + 1, n.leaf.points
			}
			mid, left := walk(i + 1)
			require.Equal(t, uint64(mid), n.x, "right child follows the left subtree")
			next, right := walk(mid)
			return next, append(left, right...)
		}
		next, got := walk(0)
		assert.Equal(t, d.nodeCount, next)
		assert.Equal(t, bitsOf(points), bitsOf(got))
	})
}

func TestBodySizeMatchesWrite(t *testing.T) {
	del := sroar.NewBitmap()
	del.SetMany([]uint64{1, 5, 9000})
	for _, n := range []int{0, 1, MaxPointsPerLeaf, MaxPointsPerLeaf + 1, 3 * MaxPointsPerLeaf, 5000, 20_000} {
		for _, deletions := range [][]byte{nil, del.ToBuffer()} {
			t.Run(fmt.Sprintf("%d points, %d deletion bytes", n, len(deletions)), func(t *testing.T) {
				points := genPoints(rand.New(rand.NewSource(int64(n))), n)
				want := Build(slices.Clone(points), deletions)

				for _, sizeFirst := range []bool{true, false} {
					body := &Body{Points: slices.Clone(points), Deletions: deletions}
					var before int
					if sizeFirst {
						before = body.Size()
					}
					var buf bytes.Buffer
					written, err := body.WriteTo(context.Background(), &buf)
					require.NoError(t, err)
					assert.Equal(t, int64(len(want)), written)
					assert.Equal(t, want, buf.Bytes())
					assert.Equal(t, len(want), body.Size())
					if sizeFirst {
						assert.Equal(t, len(want), before)
					}
				}
			})
		}
	}
}

func TestBodyRefusesUnreadableDeletions(t *testing.T) {
	overlapping := sroar.NewBitmap()
	overlapping.Set(1)
	overlapping.Set(1<<16 + 1)
	sharedOffset := overlapping.ToBufferWithCopy()
	le.PutUint64(sharedOffset[8*5:], le.Uint64(sharedOffset[8*3:]))

	tests := []struct {
		name      string
		deletions []byte
	}{
		{"not a bitmap", []byte{9, 9}},
		{"odd length", []byte{1, 2, 3}},
		{"two containers at one offset", sharedOffset},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := &Body{Points: genPoints(seeded(7), 600), Deletions: test.deletions}

			var buf bytes.Buffer
			written, err := body.WriteTo(context.Background(), &buf)
			require.ErrorContains(t, err, "deletions")
			assert.Zero(t, written)
			assert.Zero(t, buf.Len())
			assert.Zero(t, body.Size())
		})
	}
}

func TestBodyCancelledBeforeAnyWrite(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	points := genPoints(rand.New(rand.NewSource(9)), 70_000)
	body := &Body{Points: points}
	_, err := body.WriteTo(ctx, &bytes.Buffer{})
	require.ErrorIs(t, err, context.Canceled)

	// a cancelled attempt leaves the body usable
	var buf bytes.Buffer
	_, err = body.WriteTo(context.Background(), &buf)
	require.NoError(t, err)
	assert.Equal(t, Build(slices.Clone(points), nil), buf.Bytes())
}

// corruptions mutate a valid body in one place; every one must be refused when
// the segment is opened.
func TestSegmentReaderRejectsCorruption(t *testing.T) {
	points := genPoints(rand.New(rand.NewSource(5)), 1500)
	good := Build(points, nil)
	d := decodeBody(t, good)
	require.Greater(t, d.nodeCount, uint32(7))

	nodeAt := func(i int) int { return bodyHeaderSize + i*nodeSize }
	firstInner, firstLeaf, secondLeaf := -1, -1, -1
	for i, n := range d.nodes {
		switch {
		case !n.isLeafNode && firstInner < 0:
			firstInner = i
		case n.isLeafNode && firstLeaf < 0:
			firstLeaf = i
		case n.isLeafNode && secondLeaf < 0:
			secondLeaf = i
		}
	}
	// the root's left child is an inner node on a tree this deep
	require.False(t, d.nodes[1].isLeafNode)

	put32 := func(b []byte, off int, v uint32) { le.PutUint32(b[off:], v) }
	put64 := func(b []byte, off int, v uint64) { le.PutUint64(b[off:], v) }
	nan := math.Float32bits(float32(math.NaN()))

	// small bodies, where one check is the only one that refuses the mutation;
	// their rows ignore the body they are handed
	smallBody := func(n int) []byte { return Build(genPoints(rand.New(rand.NewSource(5)), n), nil) }
	// node table [inner X=4, inner X=3, leaf, leaf]
	skewedTable := func() []byte {
		b := smallBody(MaxPointsPerLeaf + 1)
		require.EqualValues(t, 3, le.Uint32(b[4:]))
		root := slices.Clone(b[bodyHeaderSize : bodyHeaderSize+nodeSize])
		put64(root, 16, 4)
		put64(b, bodyHeaderSize+16, 3)
		le.PutUint32(b[4:], 4)
		return slices.Concat(b[:bodyHeaderSize], root, b[bodyHeaderSize:])
	}
	// the header of a body with no nodes, followed by leafData bytes
	emptyTree := func(points, leafData uint64) []byte {
		b := make([]byte, bodyHeaderSize+leafData)
		le.PutUint16(b, bodyVersion)
		put64(b, 8, points)
		put64(b, 24, leafData)
		return b
	}

	// 257 equal points split into two leaves of 9 byte blocks: nodes [inner, leaf, leaf]
	constBody := func() []byte {
		pts := make([]Point, MaxPointsPerLeaf+1)
		for i := range pts {
			pts[i] = Point{DocID: 1, Lat: 2, Lon: 3}
		}
		b := Build(pts, nil)
		require.EqualValues(t, 3, le.Uint32(b[4:]))
		require.EqualValues(t, 9, le.Uint32(b[bodyHeaderSize+nodeSize+28:]))
		require.EqualValues(t, 9, le.Uint32(b[bodyHeaderSize+2*nodeSize+28:]))
		return b
	}
	// constBody with one spare byte in front of the leaf data padding
	slackBody := func() []byte {
		b := constBody()
		at := bodyHeaderSize + 3*nodeSize + 18
		put64(b, 24, le.Uint64(b[24:])+1)
		return slices.Concat(b[:at], []byte{0}, b[at:])
	}
	copyBox := func(b []byte, dst, src int) { copy(b[nodeAt(dst):nodeAt(dst)+16], b[nodeAt(src):nodeAt(src)+16]) }
	rightOfRoot := int(d.nodes[0].x)

	named := []struct {
		name   string
		mutate func(b []byte) []byte
		want   string // part of the error, which names the node
	}{
		{"two leaves share one block", func([]byte) []byte {
			b := constBody()
			put64(b, nodeAt(1)+16, 9)
			return b
		}, "leaf 1 has its block at 9, want 0"},
		{"leaf blocks swapped", func(b []byte) []byte {
			put64(b, nodeAt(firstLeaf)+16, d.nodes[secondLeaf].x)
			put64(b, nodeAt(secondLeaf)+16, d.nodes[firstLeaf].x)
			return b
		}, fmt.Sprintf("leaf %d has its block at %d, want 0", firstLeaf, d.nodes[secondLeaf].x)},
		{"gap between two blocks", func([]byte) []byte {
			b := slackBody()
			put64(b, nodeAt(2)+16, 10)
			return b
		}, "leaf 2 has its block at 10, want 9"},
		{"spare bytes after the last block", func([]byte) []byte {
			return slackBody()
		}, "leaf blocks end at 18, but the leaf data holds 19"},
		{"parent box excludes its left child", func(b []byte) []byte {
			copyBox(b, 0, rightOfRoot)
			return b
		}, "node 0 has a box that does not contain its left child 1"},
		{"parent box excludes its right child", func(b []byte) []byte {
			copyBox(b, 0, 1)
			return b
		}, fmt.Sprintf("node 0 has a box that does not contain its right child %d", rightOfRoot)},
	}
	for _, test := range named {
		t.Run(test.name, func(t *testing.T) {
			body := test.mutate(slices.Clone(good))
			_, err := NewSegmentReader(body)
			require.ErrorContains(t, err, test.want, "mapped")
			_, err = NewSegmentReaderPread(bytes.NewReader(body), 0, int64(len(body)))
			require.ErrorContains(t, err, test.want, "pread")
		})
	}

	tests := []struct {
		name   string
		mutate func(b []byte) []byte
	}{
		{"right child skips a node", func([]byte) []byte {
			b := smallBody(600)
			require.EqualValues(t, 4, le.Uint64(b[bodyHeaderSize+16:]))
			put64(b, nodeAt(0)+16, 5)
			return b
		}},
		{"right child is the node count with the left subtree filling the table", func([]byte) []byte { return skewedTable() }},
		{"block length zero", func([]byte) []byte {
			b := smallBody(1)
			put32(b, nodeAt(0)+28, 0)
			return b
		}},
		{"block length above what any doc ID width allows", func(b []byte) []byte {
			put32(b, nodeAt(firstLeaf)+28, d.nodes[firstLeaf].z+8*d.nodes[firstLeaf].count+1)
			return b
		}},
		{"leaf over the maximum with a matching point total", func([]byte) []byte {
			b := Build([]Point{{DocID: 1, Lat: 2, Lon: 3}, {DocID: 1, Lat: 2, Lon: 3}}, nil)
			put32(b, nodeAt(0)+24, MaxPointsPerLeaf+1)
			put64(b, 8, MaxPointsPerLeaf+1)
			return b
		}},
		{"no nodes and leaf data shorter than its padding", func([]byte) []byte { return emptyTree(0, leafPadding-4) }},
		{"no nodes with points", func([]byte) []byte { return emptyTree(1, leafPadding) }},
		{"empty", func(b []byte) []byte { return nil }},
		{"truncated header", func(b []byte) []byte { return b[:20] }},
		{"truncated node table", func(b []byte) []byte { return b[:nodeAt(3)] }},
		{"truncated leaf data", func(b []byte) []byte { return b[:len(b)-1] }},
		{"trailing byte", func(b []byte) []byte { return append(b, 0) }},
		{"wrong version", func(b []byte) []byte { b[0] = 1; return b }},
		{"more nodes declared", func(b []byte) []byte { put32(b, 4, d.nodeCount+1); return b }},
		{"fewer nodes declared", func(b []byte) []byte { put32(b, 4, d.nodeCount-1); return b }},
		{"huge node count", func(b []byte) []byte { put32(b, 4, math.MaxUint32); return b }},
		{"point count too high", func(b []byte) []byte { put64(b, 8, d.pointCount+1); return b }},
		{"point count too low", func(b []byte) []byte { put64(b, 8, d.pointCount-1); return b }},
		{"deletions length too long", func(b []byte) []byte { put64(b, 16, 2); return b }},
		{"deletions length huge", func(b []byte) []byte { put64(b, 16, math.MaxUint64); return b }},
		{"leaf data length too long", func(b []byte) []byte { put64(b, 24, d.leafLen+1); return b }},
		{"leaf data length too short", func(b []byte) []byte { put64(b, 24, d.leafLen-1); return b }},
		{"leaf data length huge", func(b []byte) []byte { put64(b, 24, math.MaxUint64); return b }},
		{"leaf data length of 4 with nodes behind it", func(b []byte) []byte { put64(b, 24, 4); return b }},
		{"right child is the node itself", func(b []byte) []byte { put64(b, nodeAt(firstInner)+16, uint64(firstInner)); return b }},
		{"right child is the left child", func(b []byte) []byte { put64(b, nodeAt(firstInner)+16, uint64(firstInner)+1); return b }},
		{"right child points backwards", func(b []byte) []byte { put64(b, nodeAt(1)+16, 0); return b }},
		{"right child out of range", func(b []byte) []byte { put64(b, nodeAt(0)+16, uint64(d.nodeCount)); return b }},
		{"right child far out of range", func(b []byte) []byte { put64(b, nodeAt(0)+16, math.MaxUint64); return b }},
		{"right child outside the parent's subtree", func(b []byte) []byte {
			put64(b, nodeAt(1)+16, uint64(d.nodeCount)-1)
			return b
		}},
		{"leaf without points", func(b []byte) []byte { put32(b, nodeAt(firstLeaf)+24, 0); return b }},
		{"leaf over the maximum", func(b []byte) []byte { put32(b, nodeAt(firstLeaf)+24, MaxPointsPerLeaf+1); return b }},
		{"leaf of a million points", func(b []byte) []byte { put32(b, nodeAt(firstLeaf)+24, 1<<20); return b }},
		{"leaf count one short", func(b []byte) []byte {
			put32(b, nodeAt(firstLeaf)+24, d.nodes[firstLeaf].count-1)
			return b
		}},
		{"block offset past the leaf data", func(b []byte) []byte { put64(b, nodeAt(firstLeaf)+16, d.leafLen); return b }},
		{"block offset huge", func(b []byte) []byte { put64(b, nodeAt(firstLeaf)+16, math.MaxUint64); return b }},
		{"block into the padding", func(b []byte) []byte {
			put64(b, nodeAt(secondLeaf)+16, d.leafLen-8-uint64(d.nodes[secondLeaf].z)+1)
			return b
		}},
		{"block length past the leaf data", func(b []byte) []byte { put32(b, nodeAt(firstLeaf)+28, math.MaxUint32); return b }},
		{"NaN in a leaf box", func(b []byte) []byte { put32(b, nodeAt(firstLeaf)+4, nan); return b }},
		{"NaN in an inner box", func(b []byte) []byte { put32(b, nodeAt(firstInner)+8, nan); return b }},
		{"inverted box", func(b []byte) []byte {
			put32(b, nodeAt(firstLeaf), math.Float32bits(100))
			put32(b, nodeAt(firstLeaf)+4, math.Float32bits(-100))
			return b
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := test.mutate(slices.Clone(good))
			_, err := NewSegmentReader(body)
			require.Error(t, err, "mapped")
			_, err = NewSegmentReaderPread(bytes.NewReader(body), 0, int64(len(body)))
			require.Error(t, err, "pread")
		})
	}
}

// A block whose length disagrees with its doc ID width is found when the leaf
// is read, since the width sits in the block.
func TestSegmentReaderRejectsInconsistentBlocksOnRead(t *testing.T) {
	good := Build(genPoints(rand.New(rand.NewSource(5)), 1500), nil)
	d := decodeBody(t, good)
	leaf := 0
	for !d.nodes[leaf].isLeafNode {
		leaf++
	}
	widthOff := bodyHeaderSize + int(d.nodeCount)*nodeSize + int(d.nodes[leaf].x) + 8

	tests := []struct {
		name   string
		mutate func(b []byte)
	}{
		{"width byte above 8", func(b []byte) { b[widthOff] = 9 }},
		{"width byte one higher", func(b []byte) { b[widthOff]++ }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := slices.Clone(good)
			test.mutate(body)
			for name, open := range map[string]func() (*SegmentReader, error){
				"mapped": func() (*SegmentReader, error) { return NewSegmentReader(body) },
				"pread": func() (*SegmentReader, error) {
					return NewSegmentReaderPread(bytes.NewReader(body), 0, int64(len(body)))
				},
			} {
				reader, err := open()
				require.NoError(t, err, name)
				_, err = reader.Points()
				require.Error(t, err, name)
			}
		})
	}
}

// flipOpener opens a body the two ways a segment is read.
var flipOpeners = []struct {
	name string
	open func(body []byte) (*SegmentReader, error)
}{
	{"mapped", func(body []byte) (*SegmentReader, error) { return NewSegmentReader(body) }},
	{"pread", func(body []byte) (*SegmentReader, error) {
		return NewSegmentReaderPread(bytes.NewReader(body), 0, int64(len(body)))
	}},
}

// guardFlips runs loop, which calls mark before each corrupted read, and
// fails the test naming the flipped byte if a read panics or stays on one flip
// for over 20 seconds.
func guardFlips(t *testing.T, loop func(mark func(what string, pos int, flip byte))) {
	t.Helper()
	var (
		what       atomic.Value
		pos, flip  atomic.Int64
		startedAt  atomic.Int64
		done       = make(chan any, 1)
		describe   = func() string { return fmt.Sprintf("%v: byte %d ^ %#x", what.Load(), pos.Load(), flip.Load()) }
		watchdogAt = 20 * time.Second
	)
	what.Store("")
	mark := func(w string, p int, f byte) {
		what.Store(w)
		pos.Store(int64(p))
		flip.Store(int64(f))
		startedAt.Store(time.Now().UnixNano())
	}
	go func() {
		defer func() { done <- recover() }()
		loop(mark)
	}()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case p := <-done:
			require.Nil(t, p, "%s panicked", describe())
			return
		case <-tick.C:
			if s := startedAt.Load(); s != 0 && time.Since(time.Unix(0, s)) > watchdogAt {
				t.Fatalf("%s did not return", describe())
			}
		}
	}
}

// TestSegmentReaderSurvivesAnyByteFlip pins that no single corrupted byte
// makes a reader panic or hang. Structural bytes are all flipped; bulk
// coordinate and bitmap payload bytes are sampled at a stride.
func TestSegmentReaderSurvivesAnyByteFlip(t *testing.T) {
	const (
		bulkStride = 13
		blockHead  = 24
	)
	flips := []byte{0x01, 0x80, 0xff}
	circles := make([]*Circle, 0, 2)
	for _, args := range [][3]float32{{0, 0, float32(math.Pi * earthRadiusMeters)}, {10, 10, 500_000}} {
		c, err := NewCircle(args[0], args[1], args[2])
		require.NoError(t, err)
		circles = append(circles, c)
	}
	other := mustReader(t, Build(genPoints(rand.New(rand.NewSource(7)), 20), bitmapOf(3, 1<<20).ToBuffer()))

	t.Run("header, node table and leaf data", func(t *testing.T) {
		good := Build(genPoints(rand.New(rand.NewSource(6)), MaxPointsPerLeaf+44), bitmapOf(3).ToBuffer())
		_, err := NewSegmentReader(good)
		require.NoError(t, err)

		d := decodeBody(t, good)
		leafStart := bodyHeaderSize + int(d.nodeCount)*nodeSize
		dense := make([]bool, len(good)-len(bitmapOf(3).ToBuffer()))
		for pos := range dense {
			dense[pos] = pos < leafStart || pos >= leafStart+int(d.leafLen)-8
		}
		leaves := 0
		for _, n := range d.nodes {
			if !n.isLeafNode {
				continue
			}
			leaves++
			for i := 0; i < int(n.z); i++ {
				dense[leafStart+int(n.x)+i] = i < blockHead || i%bulkStride == 0
			}
		}
		require.GreaterOrEqual(t, leaves, 2)

		opened := 0
		guardFlips(t, func(mark func(string, int, byte)) {
			for pos, ok := range dense {
				if !ok {
					continue
				}
				for _, flip := range flips {
					body := slices.Clone(good)
					body[pos] ^= flip
					for _, o := range flipOpeners {
						reader, err := o.open(body)
						if err != nil {
							continue
						}
						opened++
						mark(o.name, pos, flip)
						_, _ = reader.Points()
						for _, q := range circles {
							out := sroar.NewBitmap()
							_ = reader.WithinRange(context.Background(), q, out)
							_ = reader.RemoveDeleted(out)
						}
					}
				}
			}
		})
		require.NotZero(t, opened, "some corrupt bodies must get past open, or the reads are never exercised")
	})

	t.Run("deletions", func(t *testing.T) {
		_, deletions := mixedDeletions()
		good := Build(genPoints(rand.New(rand.NewSource(6)), 20), deletions)
		first := len(good) - len(deletions)
		// a bitmap container and array containers, to meet each kind of deleted container
		candidates := bitmapOf(append(rangeIDs(0, 6000), 1<<16+7, 1<<16+8, 5<<16+1, 7<<16)...)

		// the bitmap container's words follow its 4-word header; every other byte is dense
		bitmapAt := 2 * int(le.Uint64(deletions[8*3:]))
		require.EqualValues(t, 1, le.Uint16(deletions[bitmapAt+2:]), "key 0 is a bitmap container")
		bitmapWords := [2]int{bitmapAt + 8, 2 * int(le.Uint64(deletions[8*5:]))}
		require.Less(t, bitmapWords[0], bitmapWords[1])

		opened := 0
		guardFlips(t, func(mark func(string, int, byte)) {
			for pos := first; pos < len(good); pos++ {
				if rel := pos - first; rel >= bitmapWords[0] && rel < bitmapWords[1] && rel%(bulkStride*5) != 0 {
					continue
				}
				for _, flip := range flips {
					body := slices.Clone(good)
					body[pos] ^= flip
					for _, o := range flipOpeners {
						reader, err := o.open(body)
						if err != nil {
							continue
						}
						opened++
						mark(o.name, pos-first, flip)
						out := candidates.Clone()
						_ = reader.RemoveDeleted(out)
						del, _ := reader.Deletions()
						if del.GetCardinality() < 1<<22 {
							_ = del.ToArray()
						}
						_ = del.IsEmpty()
						_ = del.Contains(1<<16 + 7)
						merged, err := Merge(context.Background(), reader, other, false)
						if err == nil {
							_, _ = merged.WriteTo(context.Background(), io.Discard)
						}
						merged, err = Merge(context.Background(), other, reader, true)
						if err == nil {
							_, _ = merged.WriteTo(context.Background(), io.Discard)
						}
					}
				}
			}
		})
		require.NotZero(t, opened, "some corrupt deletions must get past open, or the reads are never exercised")
	})

	// every bit of the key node and of each container header, then a merge that
	// ors into those containers
	t.Run("merged deletions", func(t *testing.T) {
		// Set leaves spare room in the containers and places them in the order of
		// first use; the range makes a bitmap container
		deleted := sroar.NewBitmap()
		for _, id := range []uint64{1, 2<<16 + 1, 1<<16 + 1, 1<<16 + 2, 5<<16 + 1} {
			deleted.Set(id)
		}
		deleted.SetMany(rangeIDs(3<<16, 3<<16+3000))
		deletions := deleted.ToBuffer()

		points := genPoints(rand.New(rand.NewSource(6)), 20)
		good := Build(points, deletions)
		first := len(good) - len(deletions)

		var headers []int
		for pos := range 2 * int(le.Uint64(deletions)) {
			headers = append(headers, pos)
		}
		for i := range int(le.Uint64(deletions[8:])) {
			at := 2 * int(le.Uint64(deletions[8*(3+2*i):]))
			for pos := at; pos < at+2*bitmapContainerHeader; pos++ {
				headers = append(headers, pos)
			}
		}

		var few, many []uint64
		for _, key := range []uint64{0, 1, 2, 3, 4, 5} {
			few = append(few, key<<16+100, key<<16+101)
			many = append(many, rangeIDs(key<<16+200, key<<16+200+3000)...)
		}
		others := []*SegmentReader{
			mustReader(t, Build(genPoints(rand.New(rand.NewSource(7)), 20), bitmapOf(few...).ToBuffer())),
			mustReader(t, Build(genPoints(rand.New(rand.NewSource(7)), 20), bitmapOf(many...).ToBuffer())),
		}

		opened := 0
		guardFlips(t, func(mark func(string, int, byte)) {
			for _, pos := range headers {
				for bit := range 8 {
					flip := byte(1) << bit
					body := slices.Clone(good)
					body[first+pos] ^= flip
					reader, err := NewSegmentReader(body)
					if err != nil {
						continue
					}
					opened++
					mark("merge", pos, flip)
					for _, other := range others {
						for _, pair := range [][2]*SegmentReader{{reader, other}, {other, reader}} {
							merged, err := Merge(context.Background(), pair[0], pair[1], false)
							if err != nil {
								continue
							}
							var buf bytes.Buffer
							if _, err := merged.WriteTo(context.Background(), &buf); err != nil {
								continue
							}
							reopened, err := NewSegmentReader(buf.Bytes())
							if !assert.NoError(t, err, "byte %d ^ %#x", pos, flip) {
								return
							}
							del, _ := reopened.Deletions()
							_ = del.ToArray()
						}
					}
				}
			}
		})
		require.NotZero(t, opened, "some corrupt deletions must get past open, or no merge is exercised")
	})
}

func TestBodyRefusesCoordinatesTheReaderRefuses(t *testing.T) {
	nan, inf := float32(math.NaN()), float32(math.Inf(1))
	tests := []struct {
		name   string
		points int
		mutate func(p []Point)
	}{
		{"NaN latitude among valid points", 600, func(p []Point) { p[300].Lat = nan }},
		{"NaN longitude among valid points", 600, func(p []Point) { p[300].Lon = nan }},
		{"NaN in the only point", 1, func(p []Point) { p[0].Lat, p[0].Lon = nan, nan }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			points := genPoints(rand.New(rand.NewSource(7)), test.points)
			test.mutate(points)
			body := &Body{Points: points}

			var buf bytes.Buffer
			written, err := body.WriteTo(context.Background(), &buf)
			require.Error(t, err)
			assert.Zero(t, written)
			assert.Zero(t, buf.Len())
			assert.Zero(t, body.Size())
		})
	}

	t.Run("infinite coordinates round-trip", func(t *testing.T) {
		points := genPoints(rand.New(rand.NewSource(7)), 600)
		points[10].Lat, points[20].Lat = inf, -inf
		points[30].Lon, points[40].Lon = inf, -inf
		points[50].Lat, points[50].Lon = -inf, inf
		body := Build(slices.Clone(points), nil)
		for name, reader := range openBoth(t, body) {
			stored, err := reader.Points()
			require.NoError(t, err, name)
			assert.Equal(t, bitsOf(points), bitsOf(stored), name)
		}
	})
}

// A coordinate that decodes to NaN opens fine, since leaf data is not
// validated, so the merged body must be refused when it is written.
func TestMergeOfSegmentWithNaNCoordinateFailsToWrite(t *testing.T) {
	for _, column := range []string{"latitude", "longitude"} {
		t.Run(column, func(t *testing.T) {
			r := rand.New(rand.NewSource(8))
			points := make([]Point, 200)
			for i := range points {
				points[i] = Point{DocID: uint64(i), Lat: float32(r.Float64()*128.5 - 59.9), Lon: float32(r.Float64()*340 - 170)}
			}
			points[0].Lat, points[0].Lon = -59.9, -170
			points[1].Lat, points[1].Lon = 68.6, 170
			points[7].Lat, points[7].Lon = 0, 0
			good := Build(points, nil)
			d := decodeBody(t, good)
			require.EqualValues(t, 1, d.nodeCount)

			box := d.nodes[0].box
			frame := newCoordFrame(Box{MinLat: box[0], MaxLat: box[1], MinLon: box[2], MaxLon: box[3]})
			require.EqualValues(t, 32, frame.wLat)
			require.EqualValues(t, 32, frame.wLon)

			// ids 0..199 are one byte each; the latitude column follows them
			// and the longitude column follows that
			leaf := bodyHeaderSize + nodeSize + int(d.nodes[0].x)
			latCol := leaf + blockHeaderSize + len(points)
			lonCol := latCol + len(points)*4
			// minimum plus this residual wraps to sortable 0, which is NaN
			if column == "latitude" {
				le.PutUint32(good[latCol+7*4:], 0-frame.minLat)
			} else {
				le.PutUint32(good[lonCol+7*4:], 0-frame.minLon)
			}

			corrupt, err := NewSegmentReader(good)
			require.NoError(t, err)
			stored, err := corrupt.Points()
			require.NoError(t, err)
			require.Equal(t, uint64(7), stored[7].DocID)
			require.True(t, math.IsNaN(float64(stored[7].Lat)) || math.IsNaN(float64(stored[7].Lon)))

			other := mustReader(t, Build(genPoints(rand.New(rand.NewSource(9)), 50), nil))
			merged, err := Merge(context.Background(), corrupt, other, true)
			require.NoError(t, err)

			var buf bytes.Buffer
			_, err = merged.WriteTo(context.Background(), &buf)
			require.Error(t, err)
			assert.Zero(t, buf.Len())
		})
	}
}
