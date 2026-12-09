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

func TestRadixSort(t *testing.T) {
	r := rand.New(rand.NewSource(4))
	randomIDs := func(n int, lo, span uint64) []uint64 {
		ids := make([]uint64, n)
		for i := range ids {
			ids[i] = lo + r.Uint64()%span
		}
		return ids
	}
	asc := func(n int) []uint64 {
		ids := make([]uint64, n)
		for i := range ids {
			ids[i] = uint64(i) * 977
		}
		return ids
	}
	desc := asc(500)
	slices.Reverse(desc)

	tests := []struct {
		name string
		ids  []uint64
	}{
		{"empty", nil},
		{"one id", []uint64{42}},
		{"two ids reversed", []uint64{1 << 40, 7}},
		{"sorted", asc(500)},
		{"reversed", desc},
		{"all equal", slices.Repeat([]uint64{1 << 50}, 100)},
		{"duplicates", []uint64{5, 3, 5, 3, 1 << 20, 5, 1 << 20, 0}},
		{"one pass", randomIDs(300, 1000, 1<<11)},
		{"two passes", randomIDs(300, 1000, 1<<22)},
		{"three passes, non-zero min", randomIDs(300, 1<<40, 1<<33)},
		{"six passes, full range", append(randomIDs(300, 0, 1<<63), 0, 1<<64-1)},
		{"six passes, min near the top", append(randomIDs(300, 1<<64-1<<62, 1<<62), 1<<64-1)},
	}
	for range 300 {
		n := r.Intn(3000)
		tests = append(tests, struct {
			name string
			ids  []uint64
		}{"random", randomIDs(n, r.Uint64()>>1, uint64(1)<<(1+r.Intn(62)))})
	}
	var counts [radixBuckets]int
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			want := slices.Clone(tc.ids)
			slices.Sort(want)
			ids := slices.Clone(tc.ids)
			var lo, hi uint64
			if len(ids) > 0 {
				lo, hi = slices.Min(ids), slices.Max(ids)
			}
			got := radixSort(ids, make([]uint64, len(ids)), lo, hi, &counts)
			require.Equal(t, want, got)
		})
	}

	t.Run("scratch and counters reused from a larger sort", func(t *testing.T) {
		big := randomIDs(5000, 0, 1<<50)
		scratch := make([]uint64, len(big))
		radixSort(big, scratch, slices.Min(big), slices.Max(big), &counts)

		small := randomIDs(40, 1<<30, 1<<35)
		want := slices.Clone(small)
		slices.Sort(want)
		got := radixSort(small, scratch, slices.Min(small), slices.Max(small), &counts)
		require.Equal(t, want, got)
	})
}

func TestRadixBeatsMerge(t *testing.T) {
	tests := []struct {
		name    string
		n, runs int
		span    uint64
		want    bool
	}{
		{"one run", 100000, 1, 1 << 40, false},
		{"a few short runs", 300, 3, 1 << 33, false},
		{"many runs of a narrow query", 2000, 8, 1 << 33, true},
		{"few ids over many runs", 128, 128, 1 << 33, false},
		{"many ids over many runs", 148000, 640, 5e9, true},
		{"64 bit spread, few runs", 2048, 8, 1<<64 - 1, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, radixBeatsMerge(tc.n, tc.runs, tc.span))
		})
	}
}

func TestCollectorFlushRadixPath(t *testing.T) {
	r := rand.New(rand.NewSource(5))
	spread := func(runs, length int, sorted bool) [][]uint64 {
		out := randomRuns(r, runs, length, 5e9, 1<<20)
		if !sorted {
			for _, run := range out {
				r.Shuffle(len(run), func(i, j int) { run[i], run[j] = run[j], run[i] })
			}
		}
		return out
	}

	tests := []struct {
		name string
		runs [][]uint64
	}{
		{"sorted runs", spread(300, 100, true)},
		{"unsorted runs", spread(300, 100, false)},
		{"some runs unsorted", append(spread(200, 50, true), spread(100, 50, false)...)},
		{"duplicates across runs", append(spread(200, 50, true), spread(200, 50, true)[:100]...)},
		{"ids reaching 2^64-1", append(spread(200, 50, true), []uint64{0, 1<<64 - 1})},
	}
	c := &collector{}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fillCollector(c, tc.runs)
			c.endRun()
			require.True(t, radixBeatsMerge(len(c.ids), len(c.runEnds), c.max-c.min), "input must take the radix path")
			out := sroar.NewBitmap()
			c.flush(out)
			require.Equal(t, referenceBitmap(tc.runs).ToArray(), out.ToArray())
			c.release()
		})
	}

	t.Run("pooled collector after a dense flush and a merge flush", func(t *testing.T) {
		for _, runs := range [][][]uint64{
			randomRuns(r, 40, 100, 4000, 1000),
			randomRuns(r, 3, 20, 1<<40, 0),
			spread(300, 100, false),
		} {
			fillCollector(c, runs)
			out := sroar.NewBitmap()
			c.flush(out)
			require.Equal(t, referenceBitmap(runs).ToArray(), out.ToArray())
			c.release()
		}
	})

	t.Run("no allocation once warmed", func(t *testing.T) {
		runs := spread(300, 100, true)
		fillCollector(c, runs)
		c.flush(sroar.NewBitmap())
		c.release()
		allocs := testing.AllocsPerRun(20, func() {
			fillCollector(c, runs)
			c.endRun()
			c.sortSpread()
			c.release()
		})
		require.Zero(t, allocs)
	})
}
