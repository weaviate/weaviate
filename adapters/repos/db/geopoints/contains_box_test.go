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
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
)

func metersOfArc(deg float64) float32 {
	return float32(deg * math.Pi / 180 * earthRadiusMeters)
}

func circleKind(c *Circle) string {
	switch {
	case len(c.boxes) == 2:
		return "antimeridian"
	case c.boxes[0].MinLon <= -180 && c.boxes[0].MaxLon >= 180:
		return "pole"
	default:
		return "plain"
	}
}

// boxProbes are the corners, the corners one float32 inward, points along the
// edges and random interior points.
func boxProbes(r *rand.Rand, b Box) [][2]float32 {
	lerp := func(lo, hi float32, f float64) float32 {
		return min(max(lo+float32(float64(hi-lo)*f), lo), hi)
	}
	var probes [][2]float32
	for _, lat := range []float32{b.MinLat, b.MaxLat} {
		for _, lon := range []float32{b.MinLon, b.MaxLon} {
			probes = append(probes, [2]float32{lat, lon})
			ilat, ilon := stepFloat32(lat, 1), stepFloat32(lon, 1)
			if lat == b.MaxLat {
				ilat = stepFloat32(lat, -1)
			}
			if lon == b.MaxLon {
				ilon = stepFloat32(lon, -1)
			}
			probes = append(probes, [2]float32{min(max(ilat, b.MinLat), b.MaxLat), min(max(ilon, b.MinLon), b.MaxLon)})
		}
	}
	for k := 0; k < 16; k++ {
		f := float64(k) / 15
		probes = append(probes,
			[2]float32{b.MinLat, lerp(b.MinLon, b.MaxLon, f)}, [2]float32{b.MaxLat, lerp(b.MinLon, b.MaxLon, f)},
			[2]float32{lerp(b.MinLat, b.MaxLat, f), b.MinLon}, [2]float32{lerp(b.MinLat, b.MaxLat, f), b.MaxLon})
	}
	for k := 0; k < 32; k++ {
		probes = append(probes, [2]float32{lerp(b.MinLat, b.MaxLat, r.Float64()), lerp(b.MinLon, b.MaxLon, r.Float64())})
	}
	return probes
}

func clampBox(b Box) (Box, bool) {
	b.MinLat, b.MaxLat = max(b.MinLat, -90), min(b.MaxLat, 90)
	b.MinLon, b.MaxLon = max(b.MinLon, -180), min(b.MaxLon, 180)
	return b, b.MinLat <= b.MaxLat && b.MinLon <= b.MaxLon
}

// TestContainsBoxIsSound checks that a box reported inside the circle holds no
// point outside it, on circles of every kind and on both large random boxes
// and small ones placed inside the circle like leaves.
func TestContainsBoxIsSound(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	trueByKind := map[string]int{}
	for i := 0; i < 12_000; i++ {
		var lat, lon float64
		var dist float32
		switch i % 6 {
		case 0: // plain, mid latitudes
			lat, lon = r.Float64()*120-60, r.Float64()*360-180
			dist = float32(math.Exp(r.Float64()*13 + 1))
		case 1: // reaching or containing a pole
			lat = math.Copysign(90-r.Float64()*40, r.Float64()-0.5)
			lon = r.Float64()*360 - 180
			dist = metersOfArc(10 + r.Float64()*60)
		case 2: // wrapping the antimeridian
			lat = r.Float64()*160 - 80
			lon = math.Copysign(180-math.Exp(r.Float64()*4-4), r.Float64()-0.5)
			dist = float32(math.Exp(r.Float64()*10 + 6))
		case 3: // anywhere, up to beyond a half turn
			lat, lon = r.Float64()*180-90, r.Float64()*360-180
			dist = float32(math.Exp(r.Float64() * 17))
		case 4: // quarter turn and beyond
			lat, lon = r.Float64()*180-90, r.Float64()*360-180
			dist = metersOfArc(85 + r.Float64()*100)
		default: // near a pole, small
			lat = math.Copysign(90-math.Exp(r.Float64()*6-6), r.Float64()-0.5)
			lon = r.Float64()*360 - 180
			dist = float32(math.Exp(r.Float64()*12 + 2))
		}
		c, err := NewCircle(float32(lat), float32(lon), dist)
		require.NoError(t, err)
		fast, err := NewCircle(float32(lat), float32(lon), dist)
		require.NoError(t, err)
		fast.checks = rowBuildAfter
		kind := circleKind(c)

		rad := float64(dist) / earthRadiusMeters
		rDeg := rad * 180 / math.Pi
		var boxes []Box
		for j := 0; j < 12; j++ {
			big := Box{
				MinLat: float32(lat + r.NormFloat64()*rDeg),
				MinLon: float32(lon + r.NormFloat64()*rDeg),
			}
			big.MaxLat = big.MinLat + float32(r.Float64()*rDeg)
			big.MaxLon = big.MinLon + float32(r.Float64()*rDeg)
			boxes = append(boxes, big)

			bearing := r.Float64() * 2 * math.Pi
			plat, plon := destination(float64(c.Lat), float64(c.Lon), bearing, rad*math.Sqrt(r.Float64()))
			hs := min(rDeg*math.Exp(-r.Float64()*8), 30)
			hs = max(hs, 1e-4)
			hsLon := hs
			if j%3 == 0 { // hugging the antimeridian or a pole
				plon = math.Copysign(180-hs*r.Float64(), plon)
				plat = math.Copysign(math.Min(math.Abs(plat), 90-hs*r.Float64()), plat)
			}
			boxes = append(boxes, Box{
				MinLat: float32(plat - hs*r.Float64()), MaxLat: float32(plat + hs*r.Float64()),
				MinLon: float32(plon - hsLon*r.Float64()), MaxLon: float32(plon + hsLon*r.Float64()),
			})
		}
		for _, box := range boxes {
			box, ok := clampBox(box)
			if !ok || !c.ContainsBox(box) {
				continue
			}
			trueByKind[kind]++
			for _, p := range boxProbes(r, box) {
				require.True(t, c.Contains(p[0], p[1]),
					"box %v is reported inside circle (%v,%v,%v) but Contains rejects (%v,%v)", box, lat, lon, dist, p[0], p[1])
				require.True(t, fast.containsFast(p[0], p[1]),
					"box %v is reported inside circle (%v,%v,%v) but containsFast rejects (%v,%v)", box, lat, lon, dist, p[0], p[1])
			}
		}
	}
	for _, kind := range []string{"plain", "pole", "antimeridian"} {
		require.Greater(t, trueByKind[kind], 100, "ContainsBox never exercised on %s circles", kind)
	}
	t.Logf("ContainsBox true answers by circle kind: %v", trueByKind)
}

func TestContainsBox(t *testing.T) {
	tests := []struct {
		name     string
		lat, lon float32
		dist     float32
		box      Box
		want     bool
	}{
		{"small box inside a pole-reaching circle", 60, 10, 5_000_000, Box{MinLat: 62, MaxLat: 62.5, MinLon: 9, MaxLon: 10}, true},
		{"east of the antimeridian", 10, 175, 2_000_000, Box{MinLat: 10, MaxLat: 10.5, MinLon: 179, MaxLon: 179.5}, true},
		{"west of the antimeridian", 10, 175, 2_000_000, Box{MinLat: 10, MaxLat: 10.5, MinLon: -179.5, MaxLon: -179}, true},
		{"beyond the pole, offset over a quarter turn", 80, 0, 3_000_000, Box{MinLat: 85, MaxLat: 85.5, MinLon: 100, MaxLon: 110}, true},
		{"antipodal meridian in the box", 70, 10, metersOfArc(29.95), Box{MinLat: 80, MaxLat: 82, MinLon: -180, MaxLon: -160}, false},
		{"radius over a quarter turn", 0, 0, metersOfArc(100), Box{MinLat: -85, MaxLat: 85, MinLon: 100, MaxLon: 120}, false},
		{"box crossing the circle's edge", 10, 10, 100_000, Box{MinLat: 10, MaxLat: 12, MinLon: 10, MaxLon: 10.1}, false},
		{"box partly outside the bounding box", 10, 10, 100_000, Box{MinLat: 10, MaxLat: 10.1, MinLon: 10.5, MaxLon: 12}, false},
		{"box at the pole, the inner radius is not positive", 89.9, 0, 100_000, Box{MinLat: 89.9999, MaxLat: 90, MinLon: -1, MaxLon: 1}, false},
		{"infinite distance", 10, 10, float32(math.Inf(1)), Box{MinLat: 10, MaxLat: 10.1, MinLon: 10, MaxLon: 10.1}, false},
		{"zero radius", 10, 10, 0, Box{MinLat: 10, MaxLat: 10, MinLon: 10, MaxLon: 10}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewCircle(tc.lat, tc.lon, tc.dist)
			require.NoError(t, err)
			assert.Equal(t, tc.want, c.ContainsBox(tc.box))
		})
	}
}

// The two conditions a corner test alone does not cover: each box has all four
// corners inside the circle and a point outside it.
func TestContainsBoxConditionsAreNeeded(t *testing.T) {
	tests := []struct {
		name       string
		lat, lon   float32
		dist       float32
		box        Box
		outsideLat float32
		outsideLon float32
	}{
		{"antipodal meridian", 70, 10, metersOfArc(29.95), Box{MinLat: 80, MaxLat: 82, MinLon: -180, MaxLon: -160}, 80, -170},
		{"quarter turn", 0, 0, metersOfArc(100), Box{MinLat: -85, MaxLat: 85, MinLon: 100, MaxLon: 120}, 0, 120},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewCircle(tc.lat, tc.lon, tc.dist)
			require.NoError(t, err)
			for _, lat := range []float32{tc.box.MinLat, tc.box.MaxLat} {
				for _, lon := range []float32{tc.box.MinLon, tc.box.MaxLon} {
					assert.True(t, c.Contains(lat, lon), "corner (%v,%v)", lat, lon)
				}
			}
			assert.False(t, c.Contains(tc.outsideLat, tc.outsideLon))
			assert.False(t, c.ContainsBox(tc.box))
		})
	}
}

// TestWholeLeavesInCirclesAtPolesAndAntimeridian checks that circles reaching
// a pole or wrapping the antimeridian take leaves whole and still return what a
// linear scan does.
func TestWholeLeavesInCirclesAtPolesAndAntimeridian(t *testing.T) {
	r := rand.New(rand.NewSource(5))
	points := make([]Point, 100_000)
	for i := range points {
		// uniform on the sphere
		points[i] = Point{
			DocID: uint64(i),
			Lat:   float32(math.Asin(r.Float64()*2-1) * 180 / math.Pi),
			Lon:   float32(r.Float64()*360 - 180),
		}
	}
	original := append([]Point(nil), points...)
	reader, err := NewSegmentReader(Build(points, nil))
	require.NoError(t, err)

	tests := []struct {
		lat, lon float32
		km       float32
		kind     string
	}{
		{75, 10, 2000, "pole"},
		{60, 10, 5000, "pole"},
		{-75, -120, 2000, "pole"},
		{-70, -120, 5000, "pole"},
		{5, 179, 2000, "antimeridian"},
		{10, 175, 5000, "antimeridian"},
		{-5, -178, 2000, "antimeridian"},
		{-30, -178, 5000, "antimeridian"},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("%s %v,%v %vkm", tc.kind, tc.lat, tc.lon, tc.km), func(t *testing.T) {
			c, err := NewCircle(tc.lat, tc.lon, tc.km*1000)
			require.NoError(t, err)
			require.Equal(t, tc.kind, circleKind(c))

			whole := 0
			for i := range reader.nodes {
				if reader.nodes[i].isLeaf() && c.ContainsBox(reader.nodes[i].Box) {
					whole++
				}
			}
			assert.Positive(t, whole, "no leaf is taken whole")

			out := sroar.NewBitmap()
			require.NoError(t, reader.WithinRange(context.Background(), c, out))
			assert.Equal(t, bruteForce(original, c), out.ToArray())
		})
	}
}
