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
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
)

func TestDistance(t *testing.T) {
	tests := []struct {
		name                   string
		latA, lonA, latB, lonB float32
		want                   float32
		tolerance              float32
	}{
		{name: "same point", want: 0},
		{name: "berlin to paris", latA: 52.52, lonA: 13.405, latB: 48.8566, lonB: 2.3522, want: 877_460, tolerance: 1_000},
		{name: "across the antimeridian", latA: 0, lonA: 179.5, latB: 0, lonB: -179.5, want: 111_195, tolerance: 100},
		{name: "pole to pole", latA: 90, lonA: 0, latB: -90, lonB: 0, want: float32(math.Pi * earthRadiusMeters), tolerance: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := Distance(test.latA, test.lonA, test.latB, test.lonB)
			assert.InDelta(t, test.want, got, float64(test.tolerance))
			// symmetric
			assert.Equal(t, got, Distance(test.latB, test.lonB, test.latA, test.lonA))
		})
	}
}

func TestValidateCoordinates(t *testing.T) {
	nan := float32(math.NaN())
	inf := float32(math.Inf(1))
	tests := []struct {
		name     string
		lat, lon float32
		wantErr  bool
	}{
		{name: "regular", lat: 1, lon: 2},
		{name: "out of range is accepted", lat: 100, lon: 400},
		{name: "nan lat", lat: nan, lon: 0, wantErr: true},
		{name: "nan lon", lat: 0, lon: nan, wantErr: true},
		{name: "inf lat", lat: inf, lon: 0, wantErr: true},
		{name: "inf lon", lat: 0, lon: -inf, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := ValidateCoordinates(test.lat, test.lon)
			if test.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestNewCircleRejectsBadInput(t *testing.T) {
	_, err := NewCircle(float32(math.NaN()), 0, 1)
	require.Error(t, err)
	_, err = NewCircle(0, 0, -1)
	require.Error(t, err)
	_, err = NewCircle(0, 0, float32(math.NaN()))
	require.Error(t, err)
	c, err := NewCircle(0, 0, 0)
	require.NoError(t, err)
	assert.True(t, c.Contains(0, 0))
	assert.False(t, c.Contains(0, 0.001))
}

func TestCircleBoundingBoxes(t *testing.T) {
	tests := []struct {
		name         string
		lat, lon     float32
		distance     float32
		wantBoxes    int
		wantEveryLon bool
		// maxLatWidth and maxLonWidth bound the first box, so the slack added
		// for rounding stays negligible against the circle
		maxLatWidth, maxLonWidth float32
	}{
		{name: "small circle in europe", lat: 52, lon: 13, distance: 10_000, wantBoxes: 1, maxLatWidth: 0.181, maxLonWidth: 0.293},
		// the slack for float32 rounding is a few meters, so it shows here
		{name: "a meter at the equator", lat: 0, lon: 0, distance: 1, wantBoxes: 1, maxLatWidth: 0.00007, maxLonWidth: 0.00011},
		{name: "crossing the antimeridian east", lat: 0, lon: 179.9, distance: 50_000, wantBoxes: 2},
		{name: "crossing the antimeridian west", lat: 0, lon: -179.9, distance: 50_000, wantBoxes: 2},
		{name: "covering the north pole", lat: 89, lon: 0, distance: 200_000, wantBoxes: 1, wantEveryLon: true},
		{name: "covering the south pole", lat: -89.5, lon: 100, distance: 100_000, wantBoxes: 1, wantEveryLon: true},
		{name: "half the planet", lat: 10, lon: 10, distance: float32(math.Pi * earthRadiusMeters / 2), wantBoxes: 1, wantEveryLon: true},
		{name: "whole planet", lat: 10, lon: 10, distance: float32(math.Pi * earthRadiusMeters), wantBoxes: 1, wantEveryLon: true},
		{name: "zero radius", lat: 10, lon: 10, distance: 0, wantBoxes: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c, err := NewCircle(test.lat, test.lon, test.distance)
			require.NoError(t, err)
			require.Len(t, c.boxes, test.wantBoxes)
			if test.wantEveryLon {
				assert.LessOrEqual(t, c.boxes[0].MinLon, float32(-180))
				assert.GreaterOrEqual(t, c.boxes[0].MaxLon, float32(180))
			}
			if test.maxLatWidth > 0 {
				assert.Less(t, c.boxes[0].MaxLat-c.boxes[0].MinLat, test.maxLatWidth)
				assert.Less(t, c.boxes[0].MaxLon-c.boxes[0].MinLon, test.maxLonWidth)
			}
			// the center is always in a box
			assert.True(t, c.IntersectsBox(Box{test.lat, test.lat, test.lon, test.lon}))
		})
	}
}

// TestCircleBoxesCoverCircle samples points around many circles and checks that
// every point inside the circle is inside a bounding box, including circles
// that wrap or reach a pole.
func TestCircleBoxesCoverCircle(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 2000; i++ {
		lat := float32(r.Float64()*180 - 90)
		lon := float32(r.Float64()*360 - 180)
		dist := float32(math.Exp(r.Float64() * 17)) // 1 m .. ~24,000 km
		c, err := NewCircle(lat, lon, dist)
		require.NoError(t, err)

		for j := 0; j < 50; j++ {
			plat := float32(r.Float64()*180 - 90)
			plon := float32(r.Float64()*360 - 180)
			// bias half the samples towards the boundary
			if j%2 == 0 {
				plat = lat + float32(r.NormFloat64())*float32(dist/earthRadiusMeters*180/math.Pi)
				plon = lon + float32(r.NormFloat64())*float32(dist/earthRadiusMeters*180/math.Pi)*2
				plat = float32(math.Max(-90, math.Min(90, float64(plat))))
				for plon > 180 {
					plon -= 360
				}
				for plon < -180 {
					plon += 360
				}
			}
			if !c.Contains(plat, plon) {
				continue
			}
			assert.True(t, c.IntersectsBox(Box{plat, plat, plon, plon}),
				"circle (%v,%v,%v) contains (%v,%v) but its boxes %v miss it", lat, lon, dist, plat, plon, c.boxes)
		}
	}
}

func genPoints(r *rand.Rand, n int) []Point {
	points := make([]Point, n)
	for i := range points {
		var lat, lon float32
		switch r.Intn(10) {
		case 0:
			// exact duplicates on a handful of coordinates
			lat, lon = 52.5, 13.4
		case 1:
			// on the antimeridian and the poles
			lat = float32([]float64{-90, 90, 0}[r.Intn(3)])
			lon = float32([]float64{-180, 180, 179.999, -179.999}[r.Intn(4)])
		case 2, 3, 4, 5:
			// clustered
			c := r.Intn(20)
			cr := rand.New(rand.NewSource(int64(c)))
			lat = float32(cr.Float64()*170-85) + float32(r.NormFloat64()*0.2)
			lon = float32(cr.Float64()*360-180) + float32(r.NormFloat64()*0.2)
		default:
			lat = float32(r.Float64()*180 - 90)
			lon = float32(r.Float64()*360 - 180)
		}
		points[i] = Point{DocID: uint64(i), Lat: lat, Lon: lon}
	}
	return points
}

func bruteForce(points []Point, c *Circle) []uint64 {
	out := []uint64{}
	for _, p := range points {
		if c.Contains(p.Lat, p.Lon) {
			out = append(out, p.DocID)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func randomCircle(r *rand.Rand, points []Point) *Circle {
	var lat, lon float32
	if len(points) > 0 && r.Intn(2) == 0 {
		p := points[r.Intn(len(points))]
		lat, lon = p.Lat, p.Lon
	} else {
		lat = float32(r.Float64()*180 - 90)
		lon = float32(r.Float64()*360 - 180)
	}
	dist := float32(math.Exp(r.Float64() * 17))
	if r.Intn(10) == 0 {
		dist = 0
	}
	c, _ := NewCircle(lat, lon, dist)
	return c
}

func TestBuildAndQueryMatchesBruteForce(t *testing.T) {
	sizes := []int{0, 1, 2, MaxPointsPerLeaf - 1, MaxPointsPerLeaf, MaxPointsPerLeaf + 1, 5_000, 20_000}
	for _, n := range sizes {
		t.Run(fmt.Sprintf("%d points", n), func(t *testing.T) {
			r := rand.New(rand.NewSource(int64(n)))
			points := genPoints(r, n)
			original := append([]Point(nil), points...)

			body := Build(points, nil)
			reader, err := NewSegmentReader(body)
			require.NoError(t, err)
			assert.Equal(t, uint64(n), reader.PointCount())

			stored, err := reader.Points()
			require.NoError(t, err)
			assertSamePoints(t, original, stored, "every point survives the build")

			pread, err := NewSegmentReaderPread(bytes.NewReader(body), 0, int64(len(body)))
			require.NoError(t, err)

			for q := 0; q < 80; q++ {
				c := randomCircle(r, original)
				want := bruteForce(original, c)

				out := sroar.NewBitmap()
				require.NoError(t, reader.WithinRange(context.Background(), c, out))
				assert.Equal(t, want, out.ToArray(), "circle (%v,%v,%v)", c.Lat, c.Lon, c.Distance)

				out2 := sroar.NewBitmap()
				require.NoError(t, pread.WithinRange(context.Background(), c, out2))
				assert.Equal(t, want, out2.ToArray(), "pread circle (%v,%v,%v)", c.Lat, c.Lon, c.Distance)
			}
		})
	}
}

func TestWithinRangeHonoursContext(t *testing.T) {
	points := genPoints(rand.New(rand.NewSource(4)), 100_000)
	reader, err := NewSegmentReader(Build(points, nil))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c, _ := NewCircle(0, 0, float32(math.Pi*earthRadiusMeters))
	err = reader.WithinRange(ctx, c, sroar.NewBitmap())
	require.ErrorIs(t, err, context.Canceled)

	m := NewMemtable()
	for _, p := range points {
		m.Add(p.DocID, p.Lat, p.Lon)
	}
	_, err = WithinRange(ctx, c, nil, []*Memtable{m})
	require.ErrorIs(t, err, context.Canceled)
}

func TestMemtable(t *testing.T) {
	m := NewMemtable()
	assert.Equal(t, 0, m.Size())

	m.Add(1, 10, 10)
	m.Add(2, 10.001, 10)
	m.Add(3, 50, 50)
	assert.Equal(t, 48, m.Size())

	m.Remove(2)
	m.Remove(99) // a point in an older segment
	assert.Equal(t, 64, m.Size())

	c, _ := NewCircle(10, 10, 1_000)
	out := sroar.NewBitmap()
	require.NoError(t, m.withinRange(context.Background(), c, out))
	assert.Equal(t, []uint64{1, 2}, out.ToArray(), "matches include the removed point")
	out, err := WithinRange(context.Background(), c, nil, []*Memtable{m})
	require.NoError(t, err)
	assert.Equal(t, []uint64{1}, out.ToArray())

	reader, err := NewSegmentReader(m.Body().Bytes())
	require.NoError(t, err)
	points, err := reader.Points()
	require.NoError(t, err)
	assert.ElementsMatch(t, []Point{{1, 10, 10}, {3, 50, 50}}, points, "the removed point is dropped")
	del, err := reader.Deletions()
	require.NoError(t, err)
	assert.Equal(t, []uint64{2, 99}, del.ToArray(), "every removal is kept")

	// an add after a remove is a write that lost a race with the delete of its
	// object: the removal stands, in the memtable and in the flushed segment
	m.Add(99, 1, 1)
	assert.True(t, m.deleted.Contains(99))
	assert.Equal(t, 4*16+2*8, m.Size())

	c99, _ := NewCircle(1, 1, 1_000)
	out, err = WithinRange(context.Background(), c99, nil, []*Memtable{m})
	require.NoError(t, err)
	assert.True(t, out.IsEmpty(), "the bucket's subtraction hides the late add")

	reader, err = NewSegmentReader(m.Body().Bytes())
	require.NoError(t, err)
	points, err = reader.Points()
	require.NoError(t, err)
	assert.ElementsMatch(t, []Point{{1, 10, 10}, {3, 50, 50}}, points, "the late add is dropped at flush")
	del, err = reader.Deletions()
	require.NoError(t, err)
	assert.Equal(t, []uint64{2, 99}, del.ToArray(), "every removal is kept")
}

func TestMemtableSerializeEmpty(t *testing.T) {
	reader, err := NewSegmentReader(NewMemtable().Body().Bytes())
	require.NoError(t, err)
	assert.Zero(t, reader.PointCount())
	c, _ := NewCircle(0, 0, 1e9)
	out := sroar.NewBitmap()
	require.NoError(t, reader.WithinRange(context.Background(), c, out))
	assert.True(t, out.IsEmpty())
}

func TestMerge(t *testing.T) {
	leftDel := sroar.NewBitmap()
	// 1000 refers to a segment older than left; 4 is a point of right that was
	// added after its removal, a write that lost a race with its delete
	leftDel.SetMany([]uint64{1000, 4})
	left := mustReader(t, Build([]Point{{1, 1, 1}, {2, 2, 2}, {3, 3, 3}}, leftDel.ToBuffer()))

	rightDel := sroar.NewBitmap()
	rightDel.SetMany([]uint64{2, 2000}) // 2 is in left, 2000 in an older segment
	right := mustReader(t, Build([]Point{{4, 4, 4}, {5, 5, 5}}, rightDel.ToBuffer()))

	tests := []struct {
		name          string
		cleanup       bool
		wantDeletions []uint64
	}{
		{name: "deletions kept for older segments", cleanup: false, wantDeletions: []uint64{2, 4, 1000, 2000}},
		{name: "oldest segment drops every deletion", cleanup: true, wantDeletions: []uint64{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body, err := Merge(context.Background(), left, right, test.cleanup)
			require.NoError(t, err)
			require.Equal(t, body.Size(), len(body.Bytes()))
			merged := mustReader(t, body.Bytes())

			points, err := merged.Points()
			require.NoError(t, err)
			assert.ElementsMatch(t, []Point{{1, 1, 1}, {3, 3, 3}, {5, 5, 5}}, points,
				"a point deleted by either segment is dropped")

			del, err := merged.Deletions()
			require.NoError(t, err)
			assert.Equal(t, test.wantDeletions, del.ToArray())
		})
	}
}

func TestMergeMatchesBruteForce(t *testing.T) {
	r := rand.New(rand.NewSource(5))
	all := genPoints(r, 20_000)
	left := append([]Point(nil), all[:12_000]...)
	right := append([]Point(nil), all[12_000:]...)

	// right deletes a third of left's points and some unknown ones
	rightDel := sroar.NewBitmap()
	live := map[uint64]bool{}
	for _, p := range all {
		live[p.DocID] = true
	}
	for _, p := range left {
		if r.Intn(3) == 0 {
			rightDel.Set(p.DocID)
			live[p.DocID] = false
		}
	}
	rightDel.Set(1_000_000)

	body, err := Merge(context.Background(),
		mustReader(t, Build(left, nil)),
		mustReader(t, Build(right, rightDel.ToBuffer())), false)
	require.NoError(t, err)
	merged := mustReader(t, body.Bytes())

	var want []Point
	for _, p := range all {
		if live[p.DocID] {
			want = append(want, p)
		}
	}
	points, err := merged.Points()
	require.NoError(t, err)
	assertSamePoints(t, want, points, "merged points")

	del, err := merged.Deletions()
	require.NoError(t, err)
	assert.Equal(t, rightDel.ToArray(), del.ToArray(), "every deletion is carried")

	for q := 0; q < 100; q++ {
		c := randomCircle(r, want)
		out := sroar.NewBitmap()
		require.NoError(t, merged.WithinRange(context.Background(), c, out))
		assert.Equal(t, bruteForce(want, c), out.ToArray())
	}
}

func TestCompactorWritesLoadableSegment(t *testing.T) {
	left := mustReader(t, Build([]Point{{1, 1, 1}}, nil))
	right := mustReader(t, Build([]Point{{2, 2, 2}}, nil))

	for _, checksum := range []bool{false, true} {
		buf := &seekableBuffer{}
		c := NewCompactor(buf, left, right, 1, true, checksum, 1<<20)
		require.NoError(t, c.Do(context.Background()))

		// header, body, optional checksum
		body := Build([]Point{{1, 1, 1}, {2, 2, 2}}, nil)
		wantLen := 16 + len(body)
		if checksum {
			wantLen += 4
		}
		require.Len(t, buf.Bytes(), wantLen)
		reader, err := NewSegmentReader(buf.Bytes()[16 : 16+len(body)])
		require.NoError(t, err)
		points, err := reader.Points()
		require.NoError(t, err)
		assert.ElementsMatch(t, []Point{{1, 1, 1}, {2, 2, 2}}, points)
	}
}

// assertSamePoints compares two point sets by doc ID order. ElementsMatch is
// quadratic and does not finish on tens of thousands of points.
func assertSamePoints(t *testing.T, want, got []Point, msg string) {
	t.Helper()
	byID := func(ps []Point) []Point {
		out := append([]Point(nil), ps...)
		sort.Slice(out, func(i, j int) bool { return out[i].DocID < out[j].DocID })
		return out
	}
	assert.Equal(t, byID(want), byID(got), msg)
}

func mustReader(t *testing.T, body []byte) *SegmentReader {
	t.Helper()
	r, err := NewSegmentReader(body)
	require.NoError(t, err)
	return r
}

// seekableBuffer is an in-memory io.WriteSeeker for the compactor.
type seekableBuffer struct {
	buf []byte
	pos int
}

func (b *seekableBuffer) Write(p []byte) (int, error) {
	end := b.pos + len(p)
	if end > len(b.buf) {
		b.buf = append(b.buf, make([]byte, end-len(b.buf))...)
	}
	copy(b.buf[b.pos:], p)
	b.pos = end
	return len(p), nil
}

func (b *seekableBuffer) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case 0:
		b.pos = int(offset)
	case 1:
		b.pos += int(offset)
	case 2:
		b.pos = len(b.buf) + int(offset)
	}
	return int64(b.pos), nil
}

func (b *seekableBuffer) Bytes() []byte { return b.buf }

// TestContainsMatchesDistance pins that the precomputed center terms give the
// same answer as Distance at the boundary, which decides which objects a
// filter returns.
func TestContainsMatchesDistance(t *testing.T) {
	r := rand.New(rand.NewSource(9))
	for i := 0; i < 50_000; i++ {
		lat := float32(r.Float64()*180 - 90)
		lon := float32(r.Float64()*360 - 180)
		plat := lat + float32(r.NormFloat64())*0.01
		plon := lon + float32(r.NormFloat64())*0.01
		// a radius right at the distance, so the comparison is on the boundary
		dist := Distance(lat, lon, plat, plon)
		for _, d := range []float32{dist, math.Nextafter32(dist, 0), math.Nextafter32(dist, math.MaxFloat32)} {
			c, err := NewCircle(lat, lon, d)
			require.NoError(t, err)
			require.Equal(t, Distance(lat, lon, plat, plon) <= d, c.Contains(plat, plon),
				"center (%v,%v) point (%v,%v) radius %v", lat, lon, plat, plon, d)
		}
	}
}

func TestSelectNth(t *testing.T) {
	r := rand.New(rand.NewSource(10))
	for _, n := range []int{1, 2, 3, 15, 16, 17, 100, 5000} {
		for trial := 0; trial < 8; trial++ {
			points := make([]Point, n)
			for i := range points {
				// few distinct values force duplicate coordinates; doc IDs are
				// unique, as in a shard
				points[i] = Point{DocID: uint64(i), Lat: float32(r.Intn(4)), Lon: float32(r.Intn(4))}
			}
			r.Shuffle(n, func(i, j int) { points[i], points[j] = points[j], points[i] })
			for _, byLat := range []bool{true, false} {
				k := r.Intn(n)
				got := append([]Point(nil), points...)
				selectNth(got, k, byLat)

				want := append([]Point(nil), points...)
				sort.Slice(want, func(i, j int) bool { return lessPoint(&want[i], &want[j], byLat) })
				for i := 0; i < k; i++ {
					require.False(t, lessPoint(&got[k], &got[i], byLat), "n=%d k=%d: element before k orders after it", n, k)
				}
				for i := k + 1; i < n; i++ {
					require.False(t, lessPoint(&got[i], &got[k], byLat), "n=%d k=%d: element after k orders before it", n, k)
				}
				require.Equal(t, want[k].DocID, got[k].DocID)
				assertSamePoints(t, points, got, "selectNth must only reorder")
			}
		}
	}
}

func TestCanonical(t *testing.T) {
	tests := []struct {
		name             string
		lat, lon         float32
		wantLat, wantLon float32
	}{
		{name: "in range", lat: 52.5, lon: 13.4, wantLat: 52.5, wantLon: 13.4},
		{name: "the edges stay", lat: 90, lon: 180, wantLat: 90, wantLon: 180},
		{name: "minus 180 stays", lat: -90, lon: -180, wantLat: -90, wantLon: -180},
		{name: "a full turn east", lat: 0, lon: 360, wantLat: 0, wantLon: 0},
		{name: "past the antimeridian", lat: 10, lon: 190, wantLat: 10, wantLon: -170},
		{name: "two turns west", lat: 10, lon: -730, wantLat: 10, wantLon: -10},
		{name: "over the north pole", lat: 100, lon: 0, wantLat: 80, wantLon: -180},
		{name: "over the south pole", lat: -100, lon: 10, wantLat: -80, wantLon: -170},
		{name: "the antipode", lat: 180, lon: 20, wantLat: 0, wantLon: -160},
		{name: "a turn and a bit in latitude", lat: 370, lon: 0, wantLat: 10, wantLon: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lat, lon := Canonical(test.lat, test.lon)
			assert.InDelta(t, test.wantLat, lat, 1e-4)
			assert.InDelta(t, test.wantLon, lon, 1e-4)
			assert.LessOrEqual(t, float32(-90), lat)
			assert.GreaterOrEqual(t, float32(90), lat)
			assert.LessOrEqual(t, float32(-180), lon)
			assert.GreaterOrEqual(t, float32(180), lon)
			// the same point on the sphere
			x1, y1, z1 := unitVector(test.lat, test.lon)
			x2, y2, z2 := unitVector(lat, lon)
			assert.InDelta(t, x1, x2, 1e-5)
			assert.InDelta(t, y1, y2, 1e-5)
			assert.InDelta(t, z1, z2, 1e-5)
		})
	}
}

func unitVector(lat, lon float32) (float64, float64, float64) {
	phi, lambda := float64(lat)*math.Pi/180, float64(lon)*math.Pi/180
	return math.Cos(phi) * math.Cos(lambda), math.Cos(phi) * math.Sin(lambda), math.Sin(phi)
}

// TestCircleAcceptsNoncanonicalCenter pins that a query centered on (0, 360)
// is the query centered on (0, 0), as it was for the geo HNSW.
func TestCircleAcceptsNoncanonicalCenter(t *testing.T) {
	c, err := NewCircle(0, 360, 1_000)
	require.NoError(t, err)
	assert.Equal(t, float32(0), c.Lon)
	assert.True(t, c.Contains(0, 0))
	assert.True(t, c.IntersectsBox(Box{0, 0, 0, 0}))
	assert.False(t, c.IntersectsBox(Box{0, 0, 10, 10}))
}

// destination is the point at angular distance d (radians) from (lat, lon)
// along the bearing, on the sphere, in degrees.
func destination(lat, lon, bearing, d float64) (float64, float64) {
	phi := lat * math.Pi / 180
	lambda := lon * math.Pi / 180
	phi2 := math.Asin(math.Sin(phi)*math.Cos(d) + math.Cos(phi)*math.Sin(d)*math.Cos(bearing))
	lambda2 := lambda + math.Atan2(math.Sin(bearing)*math.Sin(d)*math.Cos(phi),
		math.Cos(d)-math.Sin(phi)*math.Sin(phi2))
	lon2 := lambda2 * 180 / math.Pi
	for lon2 > 180 {
		lon2 -= 360
	}
	for lon2 < -180 {
		lon2 += 360
	}
	return phi2 * 180 / math.Pi, lon2
}

func stepFloat32(f float32, n int) float32 {
	for ; n > 0; n-- {
		f = math.Nextafter32(f, math.MaxFloat32)
	}
	for ; n < 0; n++ {
		f = math.Nextafter32(f, -math.MaxFloat32)
	}
	return f
}

// TestCircleBoxesCoverBoundary puts points right on the circle, and their
// float32 neighbours, and checks that none Contains accepts is outside the
// boxes: the tree would prune a point the memtable's scan finds.
func TestCircleBoxesCoverBoundary(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	checked := 0
	for i := 0; i < 2000; i++ {
		lat := float32(r.Float64()*180 - 90)
		lon := float32(r.Float64()*360 - 180)
		switch i % 4 {
		case 1: // hugging the antimeridian
			lon = float32(math.Copysign(180-math.Exp(r.Float64()*6-6), r.Float64()-0.5))
		case 2: // hugging a pole
			lat = float32(math.Copysign(90-math.Exp(r.Float64()*8-6), r.Float64()-0.5))
		}
		dist := float32(math.Exp(r.Float64() * 17)) // 1 m .. ~24,000 km
		if i%5 == 0 {
			// a hemisphere, give or take: the widened cap reaches a pole
			dist = float32(math.Pi / 2 * earthRadiusMeters * (1 + (r.Float64()-0.5)*0.01))
		}
		c, err := NewCircle(lat, lon, dist)
		require.NoError(t, err)

		for j := 0; j < 64; j++ {
			bearing := r.Float64() * 2 * math.Pi
			d := float64(dist) / earthRadiusMeters * (1 + (r.Float64()-0.5)*1e-6)
			plat, plon := destination(float64(c.Lat), float64(c.Lon), bearing, d)
			base := Point{Lat: float32(plat), Lon: float32(plon)}
			for dlat := -2; dlat <= 2; dlat++ {
				for dlon := -2; dlon <= 2; dlon++ {
					p := Point{Lat: stepFloat32(base.Lat, dlat), Lon: stepFloat32(base.Lon, dlon)}
					p.Lat, p.Lon = Canonical(p.Lat, p.Lon)
					if !c.Contains(p.Lat, p.Lon) {
						continue
					}
					checked++
					require.True(t, c.IntersectsBox(Box{p.Lat, p.Lat, p.Lon, p.Lon}),
						"circle (%v,%v,%v) contains (%v,%v) but its boxes %v miss it", c.Lat, c.Lon, dist, p.Lat, p.Lon, c.boxes)
				}
			}
		}
	}
	require.Greater(t, checked, 1_000_000, "the sampling found too few boundary points")

	t.Run("just under a hemisphere", func(t *testing.T) {
		c, err := NewCircle(0, 0, 10_006_432)
		require.NoError(t, err)
		require.True(t, c.Contains(0, 89.9))
		assert.True(t, c.IntersectsBox(Box{0, 0, 89.9, 89.9}), "boxes %v", c.boxes)
	})

	t.Run("a point across the antimeridian the formula accepts", func(t *testing.T) {
		c, err := NewCircle(10.43258285522461, 179.2627410888672, 178805.828125)
		require.NoError(t, err)
		lat, lon := float32(10.441040992736816), float32(-179.1021728515625)
		require.True(t, c.Contains(lat, lon))
		assert.True(t, c.IntersectsBox(Box{lat, lat, lon, lon}), "boxes %v", c.boxes)
	})

	t.Run("a band that stops a hair short of a pole", func(t *testing.T) {
		// within about 1e-4 degrees of a pole the cosines' slack reaches 1 and the
		// longitude extent has no solution: the band must span every longitude
		short := 5e-5
		dist := float32((1 - latPad - short) * math.Pi / 180 * earthRadiusMeters / (1 + relSlack))
		c, err := NewCircle(89, 30, dist)
		require.NoError(t, err)
		require.Len(t, c.boxes, 1)
		b := c.boxes[0]
		require.Less(t, b.MaxLat, float32(90))
		require.Equal(t, [2]float32{-180, 180}, [2]float32{b.MinLon, b.MaxLon})

		contained := 0
		for _, lon := range []float32{-55, -20, 30, 80, 115} {
			lat := float32(89.995)
			if !c.Contains(lat, lon) {
				continue
			}
			contained++
			assert.True(t, c.IntersectsBox(Box{lat, lat, lon, lon}), "longitude %v, boxes %v", lon, c.boxes)
		}
		require.GreaterOrEqual(t, contained, 3, "the circle must hold points far from its own longitude")
	})
}

// cancelAtWriter cancels once at least cancelAt bytes went through it.
type cancelAtWriter struct {
	written, cancelAt int
	cancel            context.CancelFunc
}

func (w *cancelAtWriter) Write(p []byte) (int, error) {
	w.written += len(p)
	if w.written >= w.cancelAt {
		w.cancel()
	}
	return len(p), nil
}

// TestBodyWriteToCancelledDuringSerialization pins that a cancellation arriving
// while any section is being written, the last chunk included, fails the write
// and stops it there: a compaction that reported success would install the
// segment past a backup or shutdown deadline.
func TestBodyWriteToCancelledDuringSerialization(t *testing.T) {
	tests := []struct {
		name   string
		points int
		// cancelAt and stopBefore are functions of the layout: the write
		// cancels once cancelAt bytes went through and must stop before
		// stopBefore bytes did.
		cancelAt   func(nodeBytes, size int) int
		stopBefore func(nodeBytes, size int) int
	}{
		{
			// more nodes than one chunk of the node table holds
			name: "tree nodes", points: 1024*MaxPointsPerLeaf + 1,
			cancelAt:   func(nodeBytes, size int) int { return bodyHeaderSize + 1 },
			stopBefore: func(nodeBytes, size int) int { return bodyHeaderSize + nodeBytes },
		},
		{
			name: "leaf blocks", points: 30_000,
			cancelAt:   func(nodeBytes, size int) int { return bodyHeaderSize + nodeBytes + 1 },
			stopBefore: func(nodeBytes, size int) int { return size },
		},
		{
			name: "last chunk", points: 30_000,
			cancelAt:   func(nodeBytes, size int) int { return size },
			stopBefore: func(nodeBytes, size int) int { return size + 1 },
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := &Body{Points: genPoints(rand.New(rand.NewSource(1)), test.points)}
			size := body.Size()
			nodeBytes := len(body.nodes) * nodeSize
			if test.name == "tree nodes" {
				require.Greater(t, nodeBytes, scratchSize, "the node table must take more than one chunk")
			} else {
				require.Greater(t, size-bodyHeaderSize-nodeBytes, scratchSize, "the leaf data must take more than one chunk")
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			w := &cancelAtWriter{cancelAt: test.cancelAt(nodeBytes, size), cancel: cancel}
			written, err := body.WriteTo(ctx, w)
			require.ErrorIs(t, err, context.Canceled)
			assert.Less(t, w.written, test.stopBefore(nodeBytes, size))
			assert.EqualValues(t, w.written, written)
		})
	}
}

// BenchmarkWithinRange queries one segment of a million clustered points.
func BenchmarkWithinRange(b *testing.B) {
	r := rand.New(rand.NewSource(1))
	centers := make([][2]float32, 200)
	for i := range centers {
		centers[i] = [2]float32{float32(r.Float64()*140 - 70), float32(r.Float64()*360 - 180)}
	}
	points := make([]Point, 1_000_000)
	for i := range points {
		var lat, lon float32
		if r.Intn(5) == 0 {
			lat, lon = float32(r.Float64()*180-90), float32(r.Float64()*360-180)
		} else {
			c := centers[r.Intn(len(centers))]
			lat, lon = c[0]+float32(r.NormFloat64()*0.5), c[1]+float32(r.NormFloat64()*0.5)
		}
		lat, lon = Canonical(lat, lon)
		points[i] = Point{DocID: uint64(i), Lat: lat, Lon: lon}
	}
	reader, err := NewSegmentReader(Build(points, nil))
	require.NoError(b, err)

	for _, radius := range []float32{500, 5_000, 50_000, 500_000} {
		b.Run(fmt.Sprintf("%vm", radius), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				c := centers[i%len(centers)]
				circle, _ := NewCircle(c[0], c[1], radius)
				if err := reader.WithinRange(context.Background(), circle, sroar.NewBitmap()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestContainsFastMatchesContains pins that the row table decides exactly as
// Contains does, on points at the boundary and at the latitude where the
// circle is widest, where the table's offsets peak.
func TestContainsFastMatchesContains(t *testing.T) {
	r := rand.New(rand.NewSource(14))
	decidedByTable := 0
	for i := 0; i < 600; i++ {
		lat := float32(r.Float64()*180 - 90)
		lon := float32(r.Float64()*360 - 180)
		dist := float32(math.Exp(r.Float64()*15 + 2)) // ~7 m .. ~24,000 km
		switch i % 3 {
		case 1: // hugging the antimeridian
			lon = float32(math.Copysign(180-math.Exp(r.Float64()*6-6), r.Float64()-0.5))
		case 2: // hugging a pole
			lat = float32(math.Copysign(90-math.Exp(r.Float64()*8-6), r.Float64()-0.5))
		}
		c, err := NewCircle(lat, lon, dist)
		require.NoError(t, err)
		if c.buildRows() == nil {
			continue
		}
		fast, err := NewCircle(lat, lon, dist)
		require.NoError(t, err)
		fast.checks = rowBuildAfter // the table is in use from the first check

		check := func(plat, plon float32) {
			exact := c.Contains(plat, plon)
			require.Equal(t, exact, fast.containsFast(plat, plon),
				"circle (%v,%v,%v) point (%v,%v)", lat, lon, dist, plat, plon)
			d := math.Abs(float64(plon - fast.Lon))
			if d > 180 {
				d = 360 - d
			}
			row := int((float64(plat) - fast.rows.minLat) * fast.rows.invRowHeight)
			if row >= 0 && row < rowCount && (d <= fast.rows.inner[row] || d >= fast.rows.outer[row]) {
				decidedByTable++
			}
		}
		for j := 0; j < 200; j++ {
			bearing := r.Float64() * 2 * math.Pi
			d := float64(dist) / earthRadiusMeters * (1 + (r.Float64()-0.5)*4e-6)
			plat, plon := destination(float64(c.Lat), float64(c.Lon), bearing, d)
			base := Point{Lat: float32(plat), Lon: float32(plon)}
			for dlat := -1; dlat <= 1; dlat++ {
				for dlon := -1; dlon <= 1; dlon++ {
					check(stepFloat32(base.Lat, dlat), stepFloat32(base.Lon, dlon))
				}
			}
			// random points in and around the box
			bb := c.boxes[r.Intn(len(c.boxes))]
			plat2, plon2 := Canonical(bb.MinLat+float32(r.Float64())*(bb.MaxLat-bb.MinLat), bb.MinLon+float32(r.Float64())*(bb.MaxLon-bb.MinLon))
			check(plat2, plon2)
		}
		// on the widest (or narrowest) parallel, at the table's offsets
		axis, _ := c.axisLat(c.aAbove)
		if axis > float64(c.boxes[0].MinLat) && axis < float64(c.boxes[0].MaxLat) {
			row := int((axis - c.rows.minLat) * c.rows.invRowHeight)
			for _, off := range []float64{c.rows.inner[row], c.rows.outer[row]} {
				for dlon := -2; dlon <= 2; dlon++ {
					check(float32(axis), stepFloat32(float32(float64(c.Lon)+off), dlon))
					check(float32(axis), stepFloat32(float32(float64(c.Lon)-off), dlon))
				}
			}
		}
	}
	require.Greater(t, decidedByTable, 100_000, "the table decided too few points to have been tested")
}

// A coordinate read from a damaged segment can be anything a float32 holds.
func TestContainsFastOutsideTheRowTable(t *testing.T) {
	nan, inf := float32(math.NaN()), float32(math.Inf(1))
	tests := []struct {
		name     string
		lat, lon float32
		want     bool
	}{
		{"NaN latitude", nan, 13.4, false},
		{"NaN longitude", 52.5, nan, false},
		{"both NaN", nan, nan, false},
		{"+Inf latitude", inf, 13.4, false},
		{"-Inf latitude", -inf, 13.4, false},
		{"+Inf longitude", 52.5, inf, false},
		{"-Inf longitude", 52.5, -inf, false},
		{"a turn east of the centre", 52.5, 13.4 + 360, true},
		{"a turn west of the centre", 52.5, 13.4 - 360, true},
		{"a turn and 5 degrees east", 52.5, 13.4 + 365, false},
		{"two turns and 5 degrees west", 52.5, 13.4 - 725, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewCircle(52.5, 13.4, 50_000)
			require.NoError(t, err)
			require.Equal(t, tc.want, c.Contains(tc.lat, tc.lon), "Contains")
			c.checks = rowBuildAfter
			require.Equal(t, tc.want, c.containsFast(tc.lat, tc.lon), "containsFast")
			require.NotNil(t, c.rows, "the check did not go through the row table")
		})
	}
}

// TestRejectsBoxIsSound pins that a box the row table rejects holds no point
// Contains accepts.
func TestRejectsBoxIsSound(t *testing.T) {
	r := rand.New(rand.NewSource(15))
	rejected := 0
	for i := 0; i < 3000; i++ {
		lat := float32(r.Float64()*180 - 90)
		lon := float32(r.Float64()*360 - 180)
		dist := float32(math.Exp(r.Float64()*12 + 5)) // ~150 m .. ~24,000 km
		c, err := NewCircle(lat, lon, dist)
		require.NoError(t, err)
		if c.buildRows() == nil {
			continue
		}
		rDeg := float32(float64(dist) / earthRadiusMeters * 180 / math.Pi)
		for j := 0; j < 30; j++ {
			// boxes around the boundary, some crossing the antimeridian
			box := Box{
				MinLat: lat + float32(r.NormFloat64())*rDeg,
				MinLon: lon + float32(r.NormFloat64())*rDeg*2,
			}
			box.MaxLat = box.MinLat + float32(r.Float64())*rDeg/4
			box.MaxLon = box.MinLon + float32(r.Float64())*rDeg/4
			box.MinLat, box.MaxLat = max(box.MinLat, -90), min(box.MaxLat, 90)
			if box.MinLon < -180 || box.MaxLon > 180 || box.MinLat > box.MaxLat {
				continue
			}
			if !c.rejectsBox(box) {
				continue
			}
			rejected++
			for k := 0; k < 20; k++ {
				plat := box.MinLat + float32(r.Float64())*(box.MaxLat-box.MinLat)
				plon := box.MinLon + float32(r.Float64())*(box.MaxLon-box.MinLon)
				if k < 4 { // the corners
					plat, plon = []float32{box.MinLat, box.MinLat, box.MaxLat, box.MaxLat}[k], []float32{box.MinLon, box.MaxLon, box.MinLon, box.MaxLon}[k]
				}
				require.False(t, c.Contains(plat, plon),
					"circle (%v,%v,%v) rejects box %v but contains (%v,%v)", lat, lon, dist, box, plat, plon)
			}
		}
	}
	require.Greater(t, rejected, 1000, "too few boxes were rejected to prove anything")
}

// memtableOf holds points in the given order.
func memtableOf(points []Point) *Memtable {
	m := NewMemtable()
	for _, p := range points {
		m.Add(p.DocID, p.Lat, p.Lon)
	}
	return m
}

// TestMemtableMatchesBruteForce covers the shapes that stress the memtable's
// index: sizes around a leaf split, points piled on one coordinate, points a
// float32 step apart, the poles, the antimeridian, and doc IDs that arrive out
// of order.
func TestMemtableMatchesBruteForce(t *testing.T) {
	pile := func(n int, lat, lon float32) func(*rand.Rand) []Point {
		return func(*rand.Rand) []Point {
			points := make([]Point, n)
			for i := range points {
				points[i] = Point{DocID: uint64(i), Lat: lat, Lon: lon}
			}
			return points
		}
	}
	tests := []struct {
		name   string
		points func(r *rand.Rand) []Point
	}{
		{"empty", func(r *rand.Rand) []Point { return nil }},
		{"one point", func(r *rand.Rand) []Point { return genPoints(r, 1) }},
		{"one short of a split", func(r *rand.Rand) []Point { return genPoints(r, memtableLeafSize-1) }},
		{"a full leaf", func(r *rand.Rand) []Point { return genPoints(r, memtableLeafSize) }},
		{"one past a split", func(r *rand.Rand) []Point { return genPoints(r, memtableLeafSize+1) }},
		{"many points", func(r *rand.Rand) []Point { return genPoints(r, 20_000) }},
		{"one coordinate", pile(5*memtableLeafSize, 40.7484, -73.9857)},
		{"north pole", pile(3*memtableLeafSize, 90, 0)},
		{"south pole corner", pile(3*memtableLeafSize, -90, -180)},
		{"upper corner", pile(3*memtableLeafSize, 90, 180)},
		{"origin", pile(3*memtableLeafSize, 0, 0)},
		{"float32 neighbours", func(r *rand.Rand) []Point {
			points := make([]Point, 6*memtableLeafSize)
			lat, lon := float32(48.8566), float32(2.3522)
			for i := range points {
				points[i] = Point{DocID: uint64(i), Lat: lat, Lon: lon}
				if i%2 == 0 {
					lat = math.Nextafter32(lat, 90)
				} else {
					lon = math.Nextafter32(lon, 180)
				}
			}
			return points
		}},
		{"along the antimeridian", func(r *rand.Rand) []Point {
			points := make([]Point, 8*memtableLeafSize)
			for i := range points {
				lon := float32(180 - r.Float64()*0.01)
				if r.Intn(2) == 0 {
					lon = float32(-180 + r.Float64()*0.01)
				}
				points[i] = Point{DocID: uint64(i), Lat: float32(r.Float64()*0.02 - 0.01), Lon: lon}
			}
			return points
		}},
		{"dense cluster", func(r *rand.Rand) []Point {
			points := make([]Point, 10_000)
			for i := range points {
				points[i] = Point{
					DocID: uint64(i),
					Lat:   float32(40.75 + r.NormFloat64()*0.02),
					Lon:   float32(-73.98 + r.NormFloat64()*0.02),
				}
			}
			return points
		}},
		{"doc IDs out of order", func(r *rand.Rand) []Point {
			points := genPoints(r, 20_000)
			r.Shuffle(len(points), func(i, j int) { points[i], points[j] = points[j], points[i] })
			return points
		}},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := rand.New(rand.NewSource(int64(i)))
			points := tt.points(r)
			m := memtableOf(points)
			assert.Equal(t, len(points)*16, m.Size())

			for q := 0; q < 60; q++ {
				c := randomCircle(r, points)
				out, err := WithinRange(context.Background(), c, nil, []*Memtable{m})
				require.NoError(t, err)
				assert.Equal(t, bruteForce(points, c), out.ToArray(), "circle (%v,%v,%v)", c.Lat, c.Lon, c.Distance)
			}

			reader, err := NewSegmentReader(m.Body().Bytes())
			require.NoError(t, err)
			flushed, err := reader.Points()
			require.NoError(t, err)
			assertSamePoints(t, points, flushed, "every point reaches the flushed segment")
		})
	}
}

// cancelledAfter is a context that reports cancellation from its nth Err call on.
type cancelledAfter struct {
	context.Context
	calls, after int
}

func (c *cancelledAfter) Err() error {
	c.calls++
	if c.calls > c.after {
		return context.Canceled
	}
	return nil
}

// TestMemtableQueryHonoursContext pins that a query stops inside a leaf no
// split can shrink and inside the outliers, both of which it scans whole under
// the read lock that writers wait on.
func TestMemtableQueryHonoursContext(t *testing.T) {
	const n = 300_000
	tests := []struct {
		name     string
		lat, lon float32
	}{
		{"points piled on one coordinate", 40.7484, -73.9857},
		{"outliers", 95, 10},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			m := NewMemtable()
			for i := 0; i < n; i++ {
				m.Add(uint64(i), test.lat, test.lon)
			}
			c, err := NewCircle(40.7484, -73.9857, 1_000)
			require.NoError(t, err)

			cancelled, cancel := context.WithCancel(context.Background())
			cancel()
			_, err = WithinRange(cancelled, c, nil, []*Memtable{m})
			require.ErrorIs(t, err, context.Canceled, "cancelled before the query")

			// cancelled once the scan is under way
			ctx := &cancelledAfter{Context: context.Background(), after: 3}
			_, err = WithinRange(ctx, c, nil, []*Memtable{m})
			require.ErrorIs(t, err, context.Canceled, "cancelled during the scan")
			assert.Less(t, ctx.calls, 20, "the scan stops at the first check after the cancellation")
		})
	}
}

// TestMemtableNarrowQueryDoesNotScan pins that a query's cost follows the
// points near its circle, not the size of the memtable.
func TestMemtableNarrowQueryDoesNotScan(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	points := make([]Point, 100_000)
	for i := range points {
		points[i] = Point{
			DocID: uint64(i),
			Lat:   float32(38.5 + r.Float64()*4.5),
			Lon:   float32(-77.6 + r.Float64()*7.8),
		}
	}
	m := memtableOf(points)

	for q := 0; q < 20; q++ {
		p := points[r.Intn(len(points))]
		c, err := NewCircle(p.Lat, p.Lon, 100)
		require.NoError(t, err)
		out, err := WithinRange(context.Background(), c, nil, []*Memtable{m})
		require.NoError(t, err)
		assert.Equal(t, bruteForce(points, c), out.ToArray())
		// the circle counts its point checks until it builds its row table
		assert.Nil(t, c.rows, "a 100 m query checked %d or more of %d points", rowBuildAfter, len(points))
		assert.LessOrEqual(t, c.checks, 4*memtableLeafSize, "points checked for a 100 m query")
	}
}

// BenchmarkMemtableWithinRange queries a memtable of 300k points, about what
// an import leaves unflushed.
func BenchmarkMemtableWithinRange(b *testing.B) {
	r := rand.New(rand.NewSource(1))
	centers := make([][2]float32, 200)
	for i := range centers {
		centers[i] = [2]float32{float32(r.Float64()*140 - 70), float32(r.Float64()*360 - 180)}
	}
	m := NewMemtable()
	for i := 0; i < 300_000; i++ {
		var lat, lon float32
		if r.Intn(5) == 0 {
			lat, lon = float32(r.Float64()*180-90), float32(r.Float64()*360-180)
		} else {
			c := centers[r.Intn(len(centers))]
			lat, lon = c[0]+float32(r.NormFloat64()*0.5), c[1]+float32(r.NormFloat64()*0.5)
		}
		lat, lon = Canonical(lat, lon)
		m.Add(uint64(i), lat, lon)
	}

	for _, radius := range []float32{500, 5_000, 50_000, 500_000} {
		b.Run(fmt.Sprintf("%vm", radius), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				c := centers[i%len(centers)]
				circle, _ := NewCircle(c[0], c[1], radius)
				if _, err := WithinRange(context.Background(), circle, nil, []*Memtable{m}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMemtableAdd(b *testing.B) {
	r := rand.New(rand.NewSource(1))
	points := make([]Point, 300_000)
	for i := range points {
		points[i] = Point{DocID: uint64(i), Lat: float32(40 + r.NormFloat64()), Lon: float32(-74 + r.NormFloat64())}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		memtableOf(points)
	}
}

// TestContainsFastBandEndingAtAPole pins a circle whose latitude band stops
// just short of a pole: rounded to float32 the band stepped past it, and the
// row table then rejected points next to the pole that Contains accepts.
func TestContainsFastBandEndingAtAPole(t *testing.T) {
	tests := []struct {
		name           string
		lat, lon, dist float32
		pole           float32
	}{
		{"south pole", -80, 0, 1_111_945.6, -90},
		{"north pole", 60, 20, 3_335_842, 90},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewCircle(tc.lat, tc.lon, tc.dist)
			require.NoError(t, err)
			for _, b := range c.boxes {
				require.GreaterOrEqual(t, b.MinLat, float32(-90))
				require.LessOrEqual(t, b.MaxLat, float32(90))
			}
			fast, err := NewCircle(tc.lat, tc.lon, tc.dist)
			require.NoError(t, err)
			fast.checks = rowBuildAfter

			r := rand.New(rand.NewSource(7))
			inside := 0
			for i := 0; i < 40_000; i++ {
				plat := tc.pole - float32(math.Copysign(r.Float64()*0.5, float64(tc.pole)))
				plon := float32(r.Float64()*360 - 180)
				want := c.Contains(plat, plon)
				if want {
					inside++
				}
				require.Equal(t, want, fast.containsFast(plat, plon), "point (%v,%v)", plat, plon)
			}
			require.NotNil(t, fast.rows, "the checks did not go through the row table")
			require.Positive(t, inside, "no point was inside, so nothing was tested")
		})
	}
}

// TestContainsFastTinyRadius pins that a circle of (nearly) no radius keeps
// matching its own center past the check that builds the row table.
func TestContainsFastTinyRadius(t *testing.T) {
	for _, lat := range []float32{32, 0.015625, -47.3, 0, 89.5} {
		for _, dist := range []float32{0, 1e-30, 1e-6, 1, 7.9} {
			t.Run(fmt.Sprintf("lat=%v/dist=%v", lat, dist), func(t *testing.T) {
				c, err := NewCircle(lat, 10, dist)
				require.NoError(t, err)
				for i := 0; i < 2*rowBuildAfter; i++ {
					require.True(t, c.containsFast(lat, 10), "check %d", i)
				}
			})
		}
	}
}
