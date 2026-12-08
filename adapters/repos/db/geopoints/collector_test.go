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
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
)

func fillCollector(c *collector, runs [][]uint64) {
	for _, run := range runs {
		for _, id := range run {
			c.add(id)
		}
		c.endRun()
	}
}

func referenceBitmap(runs [][]uint64) *sroar.Bitmap {
	want := sroar.NewBitmap()
	for _, run := range runs {
		for _, id := range run {
			want.Set(id)
		}
	}
	return want
}

func randomRuns(r *rand.Rand, n, length int, span uint64, base uint64) [][]uint64 {
	runs := make([][]uint64, n)
	for i := range runs {
		runs[i] = make([]uint64, length)
		for j := range runs[i] {
			runs[i][j] = base + r.Uint64()%span
		}
		slices.Sort(runs[i])
	}
	return runs
}

func TestCollectorFlush(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	unsorted := randomRuns(r, 3, 50, 1<<40, 0)
	r.Shuffle(len(unsorted[1]), func(i, j int) { unsorted[1][i], unsorted[1][j] = unsorted[1][j], unsorted[1][i] })

	tests := []struct {
		name string
		runs [][]uint64
	}{
		{"no ids", nil},
		{"empty runs", [][]uint64{{}, {}}},
		{"one run", [][]uint64{{1, 5, 1 << 30}}},
		{"two overlapping runs", [][]uint64{{1, 10, 20, 1 << 33}, {5, 10, 15, 1 << 34}}},
		{"odd number of runs", randomRuns(r, 5, 20, 1<<36, 0)},
		{"many runs", randomRuns(r, 200, 30, 1<<40, 0)},
		{"unsorted run", unsorted},
		{"unsorted single run", [][]uint64{{9 << 35, 3, 1 << 40, 7}}},
		{"duplicate ids across runs", [][]uint64{{1, 2, 1 << 35}, {1, 2, 1 << 35}, {2, 1 << 35}}},
		{"dense ids", randomRuns(r, 40, 100, 4000, 1000)},
		{"ids past 2^32", randomRuns(r, 30, 40, 1<<45, 1<<33)},
		{"id range ending at max uint64", [][]uint64{{0, 1 << 63}, {1<<64 - 1}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &collector{}
			fillCollector(c, tc.runs)
			out := sroar.NewBitmap()
			c.flush(out)
			require.Equal(t, referenceBitmap(tc.runs).ToArray(), out.ToArray())
		})
	}
}

func TestCollectorFlushAddsToExistingBitmap(t *testing.T) {
	c := &collector{}
	fillCollector(c, [][]uint64{{3, 1 << 40}, {7}})
	out := sroar.NewBitmap()
	out.Set(1)
	out.Set(7)
	c.flush(out)
	require.Equal(t, []uint64{1, 3, 7, 1 << 40}, out.ToArray())
}

func TestCollectorFlushClosesTheOpenRun(t *testing.T) {
	tests := []struct {
		name   string
		closed [][]uint64
		open   []uint64
	}{
		{"one closed run, spread ids", [][]uint64{{1 << 40, 1 << 41}}, []uint64{5, 1 << 50}},
		{"two closed runs, spread ids", [][]uint64{{1 << 40, 1 << 41}, {3, 1 << 45}}, []uint64{5, 1 << 50}},
		{"three closed runs, dense ids", [][]uint64{{100, 200}, {150, 250}, {120, 220}}, []uint64{110, 300}},
		{"two closed runs, open tail out of order", [][]uint64{{1 << 40}, {1 << 41}}, []uint64{1 << 50, 7}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &collector{}
			// a previous query leaves stale run ends behind in the pooled collector
			fillCollector(c, [][]uint64{{1 << 36, 1 << 37}, {2 << 36}, {3 << 36}})
			c.flush(sroar.NewBitmap())
			c.release()

			fillCollector(c, tc.closed)
			for _, id := range tc.open {
				c.add(id)
			}
			out := sroar.NewBitmap()
			c.flush(out)
			want := referenceBitmap(append(slices.Clone(tc.closed), tc.open))
			require.Equal(t, want.ToArray(), out.ToArray())
		})
	}
}

func TestCollectorReusedAfterLargerQuery(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	c := &collector{}

	big := randomRuns(r, 100, 100, 1<<40, 0)
	fillCollector(c, big)
	c.flush(sroar.NewBitmap())
	c.release()
	require.Zero(t, len(c.ids)+len(c.runEnds)+len(c.scratch)+len(c.dense))

	for _, runs := range [][][]uint64{
		{{4, 1 << 38}, {2}, {9}},
		randomRuns(r, 3, 10, 1<<40, 0),
		randomRuns(r, 20, 10, 500, 0),
	} {
		fillCollector(c, runs)
		out := sroar.NewBitmap()
		c.flush(out)
		require.Equal(t, referenceBitmap(runs).ToArray(), out.ToArray())
		c.release()
	}
}

func TestMergeSortedRuns(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	tests := []struct {
		name string
		runs [][]uint64
	}{
		{"one run", [][]uint64{{1, 2, 3}}},
		{"two runs, already ordered", [][]uint64{{1, 2}, {2, 3}}},
		{"two runs, interleaved", [][]uint64{{1, 4, 6}, {2, 3, 7, 8}}},
		{"empty run in the middle", [][]uint64{{1, 5}, {}, {2, 3}}},
		{"odd count", randomRuns(r, 7, 13, 1000, 0)},
		{"power of two", randomRuns(r, 16, 13, 1000, 0)},
		{"many runs of different length", [][]uint64{{5}, {1, 2, 3, 4}, {}, {0, 9, 9}, {2}, {7, 8}, {6}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var ids []uint64
			var ends []int
			for _, run := range tc.runs {
				ids = append(ids, run...)
				ends = append(ends, len(ids))
			}
			want := slices.Clone(ids)
			slices.Sort(want)

			got := mergeSortedRuns(ids, make([]uint64, len(ids)), ends)
			require.Equal(t, want, got)
		})
	}
}
