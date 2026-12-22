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
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
)

func rangeIDs(from, to uint64) []uint64 {
	ids := make([]uint64, 0, to-from)
	for id := from; id < to; id++ {
		ids = append(ids, id)
	}
	return ids
}

func spreadIDs(r *rand.Rand, n int, span uint64) []uint64 {
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = r.Uint64() % span
	}
	return ids
}

func bitmapOf(ids ...uint64) *sroar.Bitmap {
	bm := sroar.NewBitmap()
	bm.SetMany(ids)
	return bm
}

// TestValidateDeletionsAcceptsWhatSroarWrites pins that no bitmap sroar itself
// builds is refused: a false refusal would fail every geo query on a segment.
func TestValidateDeletionsAcceptsWhatSroarWrites(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	removeSome := func(ids []uint64, every int) *sroar.Bitmap {
		bm := bitmapOf(ids...)
		for i, id := range ids {
			if i%every == 0 {
				bm.Remove(id)
			}
		}
		return bm
	}
	dense := rangeIDs(0, 70_000)
	across := make([]uint64, 0, 77_000)
	for id := uint64(0); id < 5_000_000_000; id += 65_536 {
		across = append(across, id+uint64(r.Intn(65_536)))
	}
	sortedSparse := spreadIDs(r, 5000, 1<<40)
	slices.Sort(sortedSparse)
	sortedSparse = slices.Compact(sortedSparse)

	prefilled := sroar.Prefill(300_000)
	filledUp := sroar.NewBitmap()
	filledUp.Set(5)
	filledUp.FillUp(200_000)

	tests := []struct {
		name string
		bm   *sroar.Bitmap
	}{
		{"id 0", bitmapOf(0)},
		{"id 1", bitmapOf(1)},
		{"last id of a container", bitmapOf(65_535)},
		{"first id of the second container", bitmapOf(65_536)},
		{"id 2^40", bitmapOf(1 << 40)},
		{"id 2^64-1", bitmapOf(math.MaxUint64)},
		{"ids around 2^63", bitmapOf(1<<63-1, 1<<63, 1<<63+1)},
		{"dense range, bitmap containers", bitmapOf(dense...)},
		{"dense range in a high container", bitmapOf(rangeIDs(5<<16, 5<<16+9000)...)},
		{"exactly 4096 in a container", bitmapOf(rangeIDs(0, 4096)...)},
		{"4095 in a container", bitmapOf(rangeIDs(0, 4095)...)},
		{"2044, 2045 and 2048 in a container", bitmapOf(append(rangeIDs(0, 2044), rangeIDs(1<<16, 1<<16+2045)...)...)},
		{"sparse ids, array containers", bitmapOf(spreadIDs(r, 3000, 1<<20)...)},
		{"sparse ids over 2^64", bitmapOf(spreadIDs(r, 3000, math.MaxUint64)...)},
		{"ids across 5e9, 76k containers", bitmapOf(across...)},
		{"mixed array and bitmap containers", bitmapOf(append(slices.Clone(dense), spreadIDs(r, 4000, 1<<30)...)...)},
		{"some ids of an array container removed", removeSome(spreadIDs(r, 1000, 1<<16), 2)},
		{"some ids of a bitmap container removed", removeSome(dense, 3)},
		{"all but one id of a container removed", func() *sroar.Bitmap {
			bm := bitmapOf(rangeIDs(0, 6000)...)
			for id := uint64(1); id < 6000; id++ {
				bm.Remove(id)
			}
			return bm
		}()},
		{"a container emptied next to a live one", func() *sroar.Bitmap {
			bm := bitmapOf(1, 1<<16+1, 2<<16+1)
			bm.Remove(1<<16 + 1)
			return bm
		}()},
		{"first container emptied", func() *sroar.Bitmap {
			bm := bitmapOf(1, 1<<20)
			bm.Remove(1)
			return bm
		}()},
		{"or of two", bitmapOf(spreadIDs(r, 2000, 1<<30)...).Or(bitmapOf(append(rangeIDs(0, 9000), spreadIDs(r, 500, 1<<34)...)...))},
		{"or of bitmap containers", bitmapOf(rangeIDs(0, 50_000)...).Or(bitmapOf(rangeIDs(30_000, 120_000)...))},
		{"and-not", bitmapOf(rangeIDs(0, 100_000)...).AndNot(bitmapOf(rangeIDs(10, 99_990)...))},
		{"and-not of arrays", bitmapOf(spreadIDs(r, 3000, 1<<18)...).AndNot(bitmapOf(spreadIDs(r, 3000, 1<<18)...))},
		{"clone", bitmapOf(across...).Clone()},
		{"clone of a clone after or", bitmapOf(dense...).Clone().Or(bitmapOf(spreadIDs(r, 100, 1<<33)...))},
		{"from a sorted list", sroar.FromSortedList(rangeIDs(100, 200_000))},
		{"from a sparse sorted list", sroar.FromSortedList(sortedSparse)},
		{"prefilled", prefilled},
		{"filled up", filledUp},
		{"round trip through FromBuffer", sroar.FromBuffer(bitmapOf(across...).ToBufferWithCopy())},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for name, buf := range map[string][]byte{
				"ToBuffer":         test.bm.ToBuffer(),
				"ToBufferWithCopy": test.bm.ToBufferWithCopy(),
			} {
				require.NotEmpty(t, buf, name)
				require.NoError(t, validateDeletions(buf), name)
			}
		})
	}
}

func TestValidateDeletionsContainerLayout(t *testing.T) {
	// Set places a container where its key is first used, so the offsets ascend
	// in the order of keys 0, 2, 1
	bm := sroar.NewBitmap()
	for _, id := range []uint64{1, 2<<16 + 1, 1<<16 + 1} {
		bm.Set(id)
	}
	good := bm.ToBuffer()
	offsetWord := func(key int) int { return 8 * (3 + 2*key) }
	at := func(key int) uint64 { return le.Uint64(good[offsetWord(key):]) }
	require.Less(t, at(0), at(2))
	require.Less(t, at(2), at(1))
	require.EqualValues(t, 64, le.Uint16(good[2*at(0):]))

	resize := func(key int, size uint16) func([]byte) {
		return func(b []byte) { le.PutUint16(b[2*at(key):], size) }
	}
	tests := []struct {
		name    string
		mutate  func(b []byte)
		wantErr string // empty for a bitmap that must be accepted
	}{
		{"as written", func([]byte) {}, ""},
		{"a gap between containers", resize(0, 32), ""},
		{
			"first container raised over the second", resize(0, 96),
			fmt.Sprintf("container 0 at offset %d with size 96 overlaps container 2 at offset %d", at(0), at(2)),
		},
		{
			"overlap between neighbours by offset, not by key", resize(2, 96),
			fmt.Sprintf("container 2 at offset %d with size 96 overlaps container 1 at offset %d", at(2), at(1)),
		},
		{
			"two keys at one offset",
			func(b []byte) { le.PutUint64(b[offsetWord(1):], at(0)) },
			"overlaps",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			buf := slices.Clone(good)
			test.mutate(buf)
			err := validateDeletions(buf)
			if test.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

// randomBitmap uses Set and Remove only: sroar aborts the process when Set
// follows some Or and AndNot results.
func randomBitmap(r *rand.Rand, span uint64) *sroar.Bitmap {
	bm := sroar.NewBitmap()
	for step := 0; step < 1+r.Intn(30); step++ {
		switch r.Intn(5) {
		case 0, 1:
			bm.SetMany(spreadIDs(r, 1+r.Intn(3000), span))
		case 2:
			start := r.Uint64() % span
			bm.SetMany(rangeIDs(start, start+uint64(r.Intn(9000))))
		case 3:
			for _, id := range spreadIDs(r, r.Intn(2000), span) {
				bm.Remove(id)
			}
		case 4:
			for _, id := range bm.ToArray()[:min(bm.GetCardinality(), r.Intn(500))] {
				bm.Remove(id)
			}
		}
	}
	return bm
}

func TestValidateDeletionsAcceptsRandomBitmaps(t *testing.T) {
	for seed := int64(0); seed < 40; seed++ {
		r := rand.New(rand.NewSource(seed))
		span := []uint64{1 << 10, 1 << 16, 1 << 20, 1 << 32, 1 << 48, math.MaxUint64}[r.Intn(6)]
		bm := randomBitmap(r, span)
		for step := 0; step < r.Intn(6); step++ {
			switch other := randomBitmap(r, span); r.Intn(3) {
			case 0:
				bm.Or(other)
			case 1:
				bm.AndNot(other)
			case 2:
				bm = bm.Clone()
			}
			if !bm.IsEmpty() {
				require.NoError(t, validateDeletions(bm.ToBuffer()), "seed %d step %d", seed, step)
			}
		}
		if !bm.IsEmpty() {
			require.NoError(t, validateDeletions(bm.ToBufferWithCopy()), "seed %d", seed)
		}
	}
}
