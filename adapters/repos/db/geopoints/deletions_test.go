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
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
)

const (
	delLat, delLon = float32(52.5), float32(13.4)
	docX           = uint64(7)
)

func delMerge(t *testing.T, left, right *SegmentReader, cleanup bool) *SegmentReader {
	t.Helper()
	body, err := Merge(context.Background(), left, right, cleanup)
	require.NoError(t, err)
	return mustReader(t, body.Bytes())
}

func delFlush(t *testing.T, m *Memtable) *SegmentReader {
	t.Helper()
	return mustReader(t, m.Body().Bytes())
}

// delVisible is what a bucket answers for the segments and memtables.
func delVisible(t *testing.T, segs []*SegmentReader, mems ...*Memtable) []uint64 {
	t.Helper()
	c, err := NewCircle(delLat, delLon, 1_000)
	require.NoError(t, err)
	out, err := WithinRange(context.Background(), c, segs, mems)
	require.NoError(t, err)
	if out.IsEmpty() {
		return []uint64{}
	}
	return out.ToArray()
}

func delDeletions(t *testing.T, r *SegmentReader) []uint64 {
	t.Helper()
	del, err := r.Deletions()
	require.NoError(t, err)
	return del.ToArray()
}

// delMemtable runs ops such as "a7 r7 a1": add or remove a doc ID.
func delMemtable(ops string) *Memtable {
	m := NewMemtable()
	for _, op := range strings.Fields(ops) {
		id, err := strconv.ParseUint(op[1:], 10, 64)
		if err != nil {
			panic(err)
		}
		if op[0] == 'a' {
			m.Add(id, delLat, delLon)
		} else {
			m.Remove(id)
		}
	}
	return m
}

func segmentsOf(t *testing.T, ops []string) []*SegmentReader {
	t.Helper()
	segs := make([]*SegmentReader, len(ops))
	for i, o := range ops {
		segs[i] = delFlush(t, delMemtable(o))
	}
	return segs
}

func memtablesOf(ops []string) []*Memtable {
	mems := make([]*Memtable, len(ops))
	for i, o := range ops {
		mems[i] = delMemtable(o)
	}
	return mems
}

// forEachMergeOrder calls check on the segments and on every stack reachable
// by merging adjacent pairs, with cleanupDeletions set when the left one is the
// oldest. Without withCleanup it skips the merges into the oldest segment.
func forEachMergeOrder(t *testing.T, segs []*SegmentReader, withCleanup bool, check func(t *testing.T, segs []*SegmentReader)) {
	t.Helper()
	check(t, segs)
	for i := 0; i+1 < len(segs); i++ {
		if i == 0 && !withCleanup {
			continue
		}
		merged := delMerge(t, segs[i], segs[i+1], i == 0)
		next := slices.Concat(segs[:i:i], []*SegmentReader{merged}, segs[i+2:])
		t.Run(fmt.Sprintf("merge %d,%d", i, i+1), func(t *testing.T) {
			forEachMergeOrder(t, next, withCleanup, check)
		})
	}
}

func TestWithinRangeAppliesEveryRemoval(t *testing.T) {
	type testCase struct {
		name string
		segs []string // oldest first; each is a memtable that is flushed
		mems []string // the flushing and the active memtable, as many as the stack has
		want []uint64
		// cleanupSafe: the result survives the merge into the oldest segment
		// discarding a removal, because no newer layer adds what it removed
		cleanupSafe bool
	}
	tests := []testCase{
		{"add, add again, remove in three segments", []string{"a1 a7", "a7", "r7"}, nil, []uint64{1}, true},
		{"add, add again, remove of the only doc", []string{"a7", "a7", "r7"}, nil, []uint64{}, true},
		{"memtable adds and removes a doc an older segment holds", []string{"a1 a7", "a7 r7"}, nil, []uint64{1}, true},
		{"memtable removes then adds a doc an older segment holds", []string{"a1 a7", "r7 a7"}, nil, []uint64{1}, true},
		{"one memtable removes then adds", []string{"r7 a7"}, nil, []uint64{}, true},
		{"one memtable removes then adds, older segment holds the doc", []string{"a7", "r7 a7"}, nil, []uint64{}, true},
		{"removal in the oldest segment, add in a newer one", []string{"r7", "a7"}, nil, []uint64{}, true},
		{"removal in the oldest segment, add in a live memtable", []string{"r7"}, []string{"a7"}, []uint64{}, true},
		{"removal in a newer segment, add in a live memtable", []string{"a1", "r7"}, []string{"a7"}, []uint64{1}, false},
		{"removal in a newer segment hides the doc of the oldest, a live memtable adds it", []string{"a7", "r7"}, []string{"a7"}, []uint64{}, false},
		{"removal in a live memtable hides a segment's doc", []string{"a7", "a1"}, []string{"r7"}, []uint64{1}, true},
		{"removal and add in the flushing memtable, the active one adds again", []string{"a1"}, []string{"r7 a7", "a7"}, []uint64{1}, true},
	}

	layerNames := []string{"segment", "flushing memtable", "active memtable"}
	for r := range layerNames {
		for h := range layerNames {
			if r == h {
				continue
			}
			ops := []string{"a10", "a11", "a12"}
			ops[r] = "r7 " + ops[r]
			ops[h] = "a7 " + ops[h]
			tests = append(tests, testCase{
				fmt.Sprintf("removal in the %s hides the doc of the %s", layerNames[r], layerNames[h]),
				ops[:1], ops[1:],
				[]uint64{10, 11, 12},
				true,
			})
		}
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mems := memtablesOf(tc.mems)
			forEachMergeOrder(t, segmentsOf(t, tc.segs), tc.cleanupSafe, func(t *testing.T, segs []*SegmentReader) {
				assert.Equal(t, tc.want, delVisible(t, segs, mems...))
			})
		})
	}
}

func TestFlushAndMergeKeepPointsAndDeletions(t *testing.T) {
	t.Run("flush", func(t *testing.T) {
		tests := []struct {
			name       string
			ops        string
			wantPoints uint64
			wantDel    []uint64
		}{
			{"add then remove", "a1 a7 r7", 1, []uint64{7}},
			{"remove then add", "a1 r7 a7", 1, []uint64{7}},
			{"remove only", "r7", 0, []uint64{7}},
			{"add only", "a7", 1, []uint64{}},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				seg := delFlush(t, delMemtable(tc.ops))
				assert.Equal(t, tc.wantPoints, seg.PointCount())
				assert.Equal(t, tc.wantDel, delDeletions(t, seg))
			})
		}
	})

	t.Run("merge", func(t *testing.T) {
		tests := []struct {
			name        string
			left, right string
			cleanup     bool
			wantPoints  uint64
			wantDel     []uint64
		}{
			{"removal then add, carried", "r7", "a7", false, 0, []uint64{7}},
			{"removal then add, cleaned up", "r7", "a7", true, 0, []uint64{}},
			{"add then removal, carried", "a7", "r7", false, 0, []uint64{7}},
			{"add then removal, cleaned up", "a7", "r7", true, 0, []uint64{}},
			{"unrelated points and removals, carried", "a1 r2", "a3 r4", false, 2, []uint64{2, 4}},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				merged := delMerge(t, delFlush(t, delMemtable(tc.left)), delFlush(t, delMemtable(tc.right)), tc.cleanup)
				assert.Equal(t, tc.wantPoints, merged.PointCount())
				assert.Equal(t, tc.wantDel, delDeletions(t, merged))
			})
		}
	})
}

// A flush writes the body after the memtable's lock is released.
func TestMemtableBodyDoesNotAliasItsDeletions(t *testing.T) {
	m := NewMemtable()
	m.Remove(1)
	body := m.Body()
	m.Remove(2)
	assert.Equal(t, []uint64{1}, sroar.FromBuffer(body.Deletions).ToArray())
}

// TestWithinRangeIsUnionOfAddsLessUnionOfRemovals builds random stacks of
// layers and checks the rule, and that merging into any segment but the oldest
// changes nothing.
func TestWithinRangeIsUnionOfAddsLessUnionOfRemovals(t *testing.T) {
	const idSpace = 8
	for seed := int64(0); seed < 300; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			nLayers := 2 + r.Intn(4)
			live := r.Intn(2) == 0

			adds, removes := map[uint64]bool{}, map[uint64]bool{}
			var segs []*SegmentReader
			var mems []*Memtable
			for i := 0; i < nLayers; i++ {
				m := NewMemtable()
				for n := r.Intn(7); n > 0; n-- {
					id := uint64(r.Intn(idSpace))
					if r.Intn(2) == 0 {
						m.Add(id, delLat, delLon)
						adds[id] = true
					} else {
						m.Remove(id)
						removes[id] = true
					}
				}
				if live && i == nLayers-1 {
					mems = append(mems, m)
				} else {
					segs = append(segs, delFlush(t, m))
				}
			}
			want := []uint64{}
			for id := uint64(0); id < idSpace; id++ {
				if adds[id] && !removes[id] {
					want = append(want, id)
				}
			}
			require.Equal(t, want, delVisible(t, segs, mems...), "layers")

			for len(segs) > 2 {
				i := 1 + r.Intn(len(segs)-2)
				merged := delMerge(t, segs[i], segs[i+1], false)
				segs = slices.Concat(segs[:i:i], []*SegmentReader{merged}, segs[i+2:])
				require.Equal(t, want, delVisible(t, segs, mems...), "after merging %d,%d, %d segments left", i, i+1, len(segs))
			}
		})
	}
}

// A query reads the flushing and the active memtable as of one moment: with a
// doc ID added before another is removed, it never misses both because the two
// writes land in different memtables.
func TestWithinRangeReadsMemtablesAtomically(t *testing.T) {
	t.Run("a removal queued between the two memtable reads", func(t *testing.T) {
		const wait = 100 * time.Millisecond
		const settle = 20 * time.Millisecond
		// doc 1 sits in the second memtable; doc 2 is added to the first and doc 1 removed
		// from the second. A writer queued on the second memtable's lock holds a query
		// that already left the first one right between the two, so the add and the
		// removal both land before it reads the second.
		first, second := NewMemtable(), NewMemtable()
		second.Add(1, delLat, delLon)
		c, err := NewCircle(delLat, delLon, 1_000)
		require.NoError(t, err)

		second.lock.RLock()
		added := make(chan struct{})
		removed := make(chan struct{})
		go func() {
			defer close(removed)
			second.lock.Lock()
			defer second.lock.Unlock()
			select {
			case <-added:
				if second.deleted.Set(1) {
					second.deletedCount++
				}
			case <-time.After(wait):
			}
		}()
		time.Sleep(settle)

		result := make(chan *sroar.Bitmap, 1)
		go func() {
			out, err := WithinRange(context.Background(), c, nil, []*Memtable{first, second})
			if err != nil {
				out = sroar.NewBitmap()
			}
			result <- out
		}()
		time.Sleep(settle)

		writerDone := make(chan struct{})
		go func() {
			defer close(writerDone)
			first.Add(2, delLat, delLon)
			close(added)
			second.Remove(1)
		}()
		time.Sleep(settle)

		second.lock.RUnlock()
		out := <-result
		<-removed
		<-writerDone
		assert.False(t, out.IsEmpty(), "the query saw neither the old nor the new doc ID")
	})

	const writes, readers = 150, 4

	tests := []struct {
		name      string
		memtables int
		// pick returns the memtables that take the add and the removal of doc n
		pick func(mems []*Memtable, n uint64) (add, remove *Memtable)
	}{
		{"one memtable", 1, func(mems []*Memtable, _ uint64) (*Memtable, *Memtable) { return mems[0], mems[0] }},
		{"flushing and active memtable alternate", 2, func(mems []*Memtable, n uint64) (*Memtable, *Memtable) {
			return mems[n%2], mems[(n+1)%2]
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mems := make([]*Memtable, tc.memtables)
			for i := range mems {
				mems[i] = NewMemtable()
			}
			add, _ := tc.pick(mems, 0)
			add.Add(0, delLat, delLon)

			var done atomic.Bool
			var empty atomic.Int64
			var wg sync.WaitGroup
			for i := 0; i < readers; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					c, err := NewCircle(delLat, delLon, 1_000) // a circle caches per query and is not shareable
					if err != nil {
						empty.Add(1)
						return
					}
					for !done.Load() {
						out, err := WithinRange(context.Background(), c, nil, mems)
						if err != nil || out.IsEmpty() {
							empty.Add(1)
						}
					}
				}()
			}
			for n := uint64(1); n <= writes; n++ {
				add, _ := tc.pick(mems, n)
				_, remove := tc.pick(mems, n)
				add.Add(n, delLat, delLon)
				remove.Remove(n - 1)
			}
			done.Store(true)
			wg.Wait()
			assert.Zero(t, empty.Load(), "queries that saw neither the old nor the new doc ID")
		})
	}
}
