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

package roaringset

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
)

func TestSerialization_HappyPath(t *testing.T) {
	additions := NewBitmap(1, 2, 3, 4, 6)
	deletions := NewBitmap(5, 7)
	key := []byte("my-key")

	sn, err := NewSegmentNode(key, additions, deletions)
	require.Nil(t, err)

	buf := sn.ToBuffer()
	assert.Equal(t, sn.Len(), uint64(len(buf)))

	newSN := NewSegmentNodeFromBuffer(buf)
	assert.Equal(t, newSN.Len(), uint64(len(buf)))

	// without copying
	newAdditions := newSN.Additions()
	assert.True(t, newAdditions.Contains(4))
	assert.False(t, newAdditions.Contains(5))
	newDeletions := newSN.Deletions()
	assert.False(t, newDeletions.Contains(4))
	assert.True(t, newDeletions.Contains(5))
	assert.Equal(t, []byte("my-key"), newSN.PrimaryKey())

	// with copying
	newAdditions = newSN.AdditionsWithCopy()
	assert.True(t, newAdditions.Contains(4))
	assert.False(t, newAdditions.Contains(5))
	newDeletions = newSN.DeletionsWithCopy()
	assert.False(t, newDeletions.Contains(4))
	assert.True(t, newDeletions.Contains(5))
}

func TestSerialization_EmptyBitmapsReturnNil(t *testing.T) {
	// A node holding no additions/deletions writes a length indicator of 0 for
	// the empty region(s). Additions()/Deletions() return nil in that case
	// rather than allocating an empty bitmap.
	key := []byte("my-key")

	t.Run("both empty", func(t *testing.T) {
		sn, err := NewSegmentNode(key, NewBitmap(), NewBitmap())
		require.Nil(t, err)

		newSN := NewSegmentNodeFromBuffer(sn.ToBuffer())
		assert.Nil(t, newSN.Additions())
		assert.Nil(t, newSN.Deletions())
		assert.Equal(t, key, newSN.PrimaryKey())
	})

	t.Run("additions present, deletions empty", func(t *testing.T) {
		sn, err := NewSegmentNode(key, NewBitmap(1, 2, 3), NewBitmap())
		require.Nil(t, err)

		newSN := NewSegmentNodeFromBuffer(sn.ToBuffer())
		require.NotNil(t, newSN.Additions())
		assert.True(t, newSN.Additions().Contains(2))
		assert.Nil(t, newSN.Deletions())
	})

	t.Run("additions empty, deletions present", func(t *testing.T) {
		sn, err := NewSegmentNode(key, NewBitmap(), NewBitmap(5, 7))
		require.Nil(t, err)

		newSN := NewSegmentNodeFromBuffer(sn.ToBuffer())
		assert.Nil(t, newSN.Additions())
		require.NotNil(t, newSN.Deletions())
		assert.True(t, newSN.Deletions().Contains(5))
	})

	// The flush hands NewSegmentNode Compacted() bitmaps. Compacted keeps key 0's
	// container, so the copy still occupies bytes while ToBuffer reports it empty,
	// and that empty buffer is the zero length indicator Additions returns nil for.
	t.Run("a compacted empty bitmap still writes a zero length indicator", func(t *testing.T) {
		grownThenEmptied := NewBitmap(slice(0, 1000)...)
		for _, value := range slice(0, 1000) {
			grownThenEmptied.Remove(value)
		}

		empties := []struct {
			name string
			bm   *sroar.Bitmap
		}{
			{name: "never written to", bm: NewBitmap()},
			{name: "grown then emptied", bm: grownThenEmptied},
		}

		for _, tt := range empties {
			t.Run(tt.name, func(t *testing.T) {
				compacted := tt.bm.Compacted()
				require.Greater(t, compacted.LenInBytes(), 0,
					"Compacted keeps key 0's container, so the copy is not zero bytes")
				require.Empty(t, compacted.ToBuffer(),
					"a non-empty buffer here would serialize as a non-zero length indicator")

				sn, err := NewSegmentNode(key, compacted, compacted)
				require.NoError(t, err)

				newSN := NewSegmentNodeFromBuffer(sn.ToBuffer())
				assert.Nil(t, newSN.Additions())
				assert.Nil(t, newSN.Deletions())
				assert.Equal(t, key, newSN.PrimaryKey())
			})
		}
	})
}

func TestSerialization_AdditionsCloneToBuf(t *testing.T) {
	key := []byte("my-key")

	t.Run("clones match the plain accessors and are independent of the node", func(t *testing.T) {
		additions := NewBitmap(1, 2, 3, 4, 6)
		deletions := NewBitmap(5, 7)
		sn, err := NewSegmentNode(key, additions, deletions)
		require.Nil(t, err)
		newSN := NewSegmentNodeFromBuffer(sn.ToBuffer())

		pool := NewBitmapBufPoolTrackingForTests()
		addClone, addRelease := newSN.AdditionsCloneToBuf(pool)
		require.NotNil(t, addClone)
		require.NotNil(t, addRelease)

		assert.Equal(t, additions.ToArray(), addClone.ToArray())

		// mutating the clone must not touch the node's memory
		addClone.Set(100)
		assert.Equal(t, additions.ToArray(), newSN.Additions().ToArray())

		addRelease()
		assert.Equal(t, int64(0), pool.Outstanding())
	})

	t.Run("empty region returns nil bitmap and nil release", func(t *testing.T) {
		sn, err := NewSegmentNode(key, NewBitmap(), NewBitmap())
		require.Nil(t, err)
		newSN := NewSegmentNodeFromBuffer(sn.ToBuffer())

		pool := NewBitmapBufPoolTrackingForTests()
		addClone, addRelease := newSN.AdditionsCloneToBuf(pool)
		assert.Nil(t, addClone)
		assert.Nil(t, addRelease)
		assert.Equal(t, int64(0), pool.Outstanding())
	})
}

// TestSerialization_AdditionsOwningBuf pins that the bitmap lives in the node's
// buffer until it grows, and that growth or put releases that buffer once.
func TestSerialization_AdditionsOwningBuf(t *testing.T) {
	key := []byte("my-key")

	// nodeInPoolBuf copies a serialized node into a buffer from pool, as a pread
	// does, counting releases of that buffer.
	nodeInPoolBuf := func(t *testing.T, pool BitmapBufPool, additions, deletions *sroar.Bitmap,
	) (*SegmentNode, func(), *int) {
		sn, err := NewSegmentNode(key, additions, deletions)
		require.NoError(t, err)
		buf, put := pool.Get(len(sn.ToBuffer()))
		buf = buf[:len(sn.ToBuffer())]
		copy(buf, sn.ToBuffer())
		released := 0
		return NewSegmentNodeFromBuffer(buf), func() { released++; put() }, &released
	}

	t.Run("wraps the node without copying and grows into a pool buffer", func(t *testing.T) {
		pool := NewBitmapBufPoolTrackingForTests()
		sn, release, released := nodeInPoolBuf(t, pool, NewBitmap(1, 2, 3), NewBitmap(4, 5))

		bm, put := sn.AdditionsOwningBuf(pool, release)
		require.Same(t, &sn.ToBuffer()[16], &bm.ToBuffer()[0])
		assert.Equal(t, []uint64{1, 2, 3}, bm.ToArray())

		want := NewBitmap(1, 2, 3)
		for i := uint64(10); i < 50_000; i += 3 {
			bm.Set(i)
			want.Set(i)
		}
		assert.Equal(t, 1, *released, "growth past the node buffer must release it")
		assert.Equal(t, int64(1), pool.Outstanding())
		assert.Equal(t, want.ToArray(), bm.ToArray())

		put()
		assert.Equal(t, 1, *released)
		assert.Equal(t, int64(0), pool.Outstanding())
	})

	t.Run("put releases the node buffer when the bitmap never grew", func(t *testing.T) {
		pool := NewBitmapBufPoolTrackingForTests()
		sn, release, released := nodeInPoolBuf(t, pool, NewBitmap(1, 2, 3), NewBitmap())

		_, put := sn.AdditionsOwningBuf(pool, release)
		assert.Zero(t, *released)
		put()
		assert.Equal(t, 1, *released)
		assert.Equal(t, int64(0), pool.Outstanding())
	})

	t.Run("no additions hands release back unused", func(t *testing.T) {
		pool := NewBitmapBufPoolTrackingForTests()
		sn, release, released := nodeInPoolBuf(t, pool, NewBitmap(), NewBitmap(4, 5))

		bm, returned := sn.AdditionsOwningBuf(pool, release)
		assert.Nil(t, bm)
		assert.Zero(t, *released)
		returned()
		assert.Equal(t, 1, *released)
		assert.Equal(t, int64(0), pool.Outstanding())
	})

	t.Run("odd-length additions release the node buffer before panicking", func(t *testing.T) {
		pool := NewBitmapBufPoolTrackingForTests()
		sn, release, released := nodeInPoolBuf(t, pool, NewBitmap(1, 2, 3), NewBitmap(4, 5))
		addLen := binary.LittleEndian.Uint64(sn.ToBuffer()[8:16])
		binary.LittleEndian.PutUint64(sn.ToBuffer()[8:16], addLen-1)

		require.PanicsWithValue(t,
			fmt.Sprintf("roaringset: corrupt serialized bitmap: odd length %d", addLen-1),
			func() { sn.AdditionsOwningBuf(pool, release) })
		assert.Equal(t, 1, *released)
		assert.Equal(t, int64(0), pool.Outstanding())
	})
}

func TestSerialization_InitializingFromBufferTooLarge(t *testing.T) {
	additions := NewBitmap(1, 2, 3, 4, 6)
	deletions := NewBitmap(5, 7)
	key := []byte("my-key")

	sn, err := NewSegmentNode(key, additions, deletions)
	require.Nil(t, err)

	buf := sn.ToBuffer()
	assert.Equal(t, sn.Len(), uint64(len(buf)))

	bufTooLarge := make([]byte, 3*len(buf))
	copy(bufTooLarge, buf)

	newSN := NewSegmentNodeFromBuffer(bufTooLarge)
	// assert that the buffer self reports the useful length, not the length of
	// the initialization buffer
	assert.Equal(t, newSN.Len(), uint64(len(buf)))
	// assert that ToBuffer() returns a buffer that is no longer than the useful
	// length
	assert.Equal(t, len(buf), len(newSN.ToBuffer()))
}

func TestSerialization_UnhappyPath(t *testing.T) {
	t.Run("with primary key that's too long", func(t *testing.T) {
		key := make([]byte, math.MaxUint32+3)
		_, err := NewSegmentNode(key, nil, nil)

		require.NotNil(t, err)
		assert.Contains(t, err.Error(), "key too long")
		assert.Contains(t, err.Error(), fmt.Sprintf("%d bytes", math.MaxUint32+3),
			"the message must report the length it compared, not only the limit")
	})
}

// TestSerialization_WrittenNodeParsesBackAtItsOffset writes a node past a
// prefix, the way both writers place one after the header and the nodes before
// it, and reads it back from where it landed.
func TestSerialization_WrittenNodeParsesBackAtItsOffset(t *testing.T) {
	buf := &bytes.Buffer{}
	start := 7
	// dummy prefix, so the node does not begin at zero
	buf.Write(make([]byte, start))

	additions := NewBitmap(1, 2, 3, 4, 6)
	deletions := NewBitmap(5, 7)
	key := []byte("my-key")

	sn, err := NewSegmentNode(key, additions, deletions)
	require.NoError(t, err)

	n, err := buf.Write(sn.ToBuffer())
	require.NoError(t, err)

	res := buf.Bytes()
	newSN := NewSegmentNodeFromBuffer(res[start : start+n])
	newAdditions := newSN.Additions()
	assert.True(t, newAdditions.Contains(4))
	assert.False(t, newAdditions.Contains(5))
	newDeletions := newSN.Deletions()
	assert.False(t, newDeletions.Contains(4))
	assert.True(t, newDeletions.Contains(5))
	assert.Equal(t, []byte("my-key"), newSN.PrimaryKey())
}

// TestNewSegmentNodeCompactedMatchesNewSegmentNode is the only thing comparing
// the two encoders, so without it they drift apart silently. Both are fed the
// same compacted bitmaps: the claim is about how the bytes are built, never
// which bytes.
func TestNewSegmentNodeCompactedMatchesNewSegmentNode(t *testing.T) {
	tests := []struct {
		name      string
		key       []byte
		additions []uint64
		deletions []uint64
		// An empty slice still yields a non-nil bitmap, so nil is asked for
		// rather than inferred. cleanupValues hands the encoder a literal nil
		// deletions on every root-level compaction.
		nilAdditions bool
		nilDeletions bool
	}{
		{name: "both empty", key: []byte("k")},
		{
			name:         "nil deletions beside additions",
			key:          []byte("k"),
			additions:    slice(0, 100),
			nilDeletions: true,
		},
		{
			name:         "both nil",
			key:          []byte("k"),
			nilAdditions: true,
			nilDeletions: true,
		},
		{name: "additions only", key: []byte("k"), additions: slice(0, 100)},
		{name: "deletions only", key: []byte("k"), deletions: slice(0, 100)},
		{
			name:      "both present",
			key:       []byte("k"),
			additions: slice(0, 100),
			deletions: slice(200, 300),
		},
		{
			// Above the array container threshold on one side only, so the two
			// container types meet in one node.
			name:      "a bitmap container beside an array one",
			key:       []byte("k"),
			additions: slice(0, 5000),
			deletions: slice(70000, 70010),
		},
		{name: "zero-length key", key: []byte{}, additions: slice(0, 10)},
		{name: "long key", key: bytes.Repeat([]byte("k"), 1024), additions: slice(0, 10)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var additions, deletions *sroar.Bitmap
			if !tt.nilAdditions {
				additions = NewBitmap(tt.additions...).Compacted()
			}
			if !tt.nilDeletions {
				deletions = NewBitmap(tt.deletions...).Compacted()
			}

			want, err := NewSegmentNode(tt.key, additions, deletions)
			require.NoError(t, err)

			got, err := NewSegmentNodeCompacted(tt.key, additions, deletions, &SegmentNodeScratch{})
			require.NoError(t, err)

			require.Equal(t, want.ToBuffer(), got.ToBuffer())
			require.Equal(t, want.Len(), got.Len())

			// Read back through the accessors, since equal bytes that no reader
			// can parse would still pass the comparison above.
			readBack := NewSegmentNodeFromBuffer(got.ToBuffer())
			require.Equal(t, tt.key, readBack.PrimaryKey())
			if len(tt.additions) == 0 {
				require.Nil(t, readBack.Additions())
			} else {
				require.Equal(t, tt.additions, readBack.Additions().ToArray())
			}
			if len(tt.deletions) == 0 {
				require.Nil(t, readBack.Deletions())
			} else {
				require.Equal(t, tt.deletions, readBack.Deletions().ToArray())
			}
		})
	}

	t.Run("a key over uint32 is refused before any buffer is sized", func(t *testing.T) {
		// The guard has to run ahead of the compaction, or it sizes a node around
		// a key length the node cannot record.
		_, err := NewSegmentNodeCompacted(make([]byte, math.MaxUint32+1),
			NewBitmap(1), NewBitmap(), &SegmentNodeScratch{})
		require.ErrorContains(t, err, "key too long")
		require.ErrorContains(t, err, fmt.Sprintf("%d bytes", math.MaxUint32+1),
			"the message must report the length it compared, not only the limit")
	})
}

// TestNewSegmentNodeCompactedReusesTheBuffer pins what the encoder is for. Byte
// equality alone would pass for an encoder that built each bitmap beside the
// node and copied it in.
func TestNewSegmentNodeCompactedReusesTheBuffer(t *testing.T) {
	t.Run("the node lives in the scratch it was given", func(t *testing.T) {
		buf := make([]byte, 4096)
		scratch := &SegmentNodeScratch{buf: buf}
		node, err := NewSegmentNodeCompacted([]byte("k"),
			NewBitmap(slice(0, 100)...).Compacted(), NewBitmap(), scratch)
		require.NoError(t, err)

		require.Same(t, unsafe.SliceData(buf), unsafe.SliceData(node.ToBuffer()))
	})

	t.Run("a warm scratch encodes without allocating", func(t *testing.T) {
		shapes := []struct {
			name     string
			add, del *sroar.Bitmap
		}{
			{"both sides", NewBitmap(slice(0, 1000)...), NewBitmap(slice(2000, 2100)...)},
			{"additions only", NewBitmap(slice(0, 1000)...), NewBitmap()},
			{"deletions only", NewBitmap(), NewBitmap(slice(0, 1000)...)},
			{"both empty", NewBitmap(), NewBitmap()},
		}
		for _, sh := range shapes {
			t.Run(sh.name, func(t *testing.T) {
				var scratch SegmentNodeScratch
				encode := func() {
					node, err := NewSegmentNodeCompacted([]byte("k"), sh.add, sh.del, &scratch)
					if err != nil || node.Len() == 0 {
						t.Fatal(err)
					}
				}
				encode()
				require.Zero(t, testing.AllocsPerRun(20, encode))
			})
		}
	})

	t.Run("a node outgrowing the scratch grows it once", func(t *testing.T) {
		add, del := NewBitmap(slice(0, 1000)...), NewBitmap(slice(2000, 2100)...)
		var scratch SegmentNodeScratch
		encode := func() {
			scratch = SegmentNodeScratch{}
			if _, err := NewSegmentNodeCompacted([]byte("k"), add, del, &scratch); err != nil {
				t.Fatal(err)
			}
		}
		encode()
		require.Equal(t, 1.0, testing.AllocsPerRun(20, encode))
	})

	t.Run("a smaller node after a larger one leaves none of it behind", func(t *testing.T) {
		// The shrink direction is where a leak lands: growing allocates fresh
		// zeroed memory and hides it. The 0xFF fill is what a dirty buffer looks
		// like to the second encode.
		scratch := &SegmentNodeScratch{buf: bytes.Repeat([]byte{0xFF}, 8192)}

		_, err := NewSegmentNodeCompacted([]byte("large"),
			NewBitmap(slice(0, 5000)...).Compacted(), NewBitmap(slice(0, 5000)...).Compacted(), scratch)
		require.NoError(t, err)

		small := NewBitmap(slice(0, 3)...).Compacted()
		got, err := NewSegmentNodeCompacted([]byte("k"), small, NewBitmap(), scratch)
		require.NoError(t, err)

		want, err := NewSegmentNode([]byte("k"), small, NewBitmap())
		require.NoError(t, err)
		require.Equal(t, want.ToBuffer(), got.ToBuffer())
	})
}

// TestCompactedToCallsGetOnceWithTheExactSize pins the sroar contract that
// scratchPool.Get relies on. No caller can observe its calls, so a sroar
// bump calling Get twice or with another size would surface inside the encoder
// rather than here.
func TestCompactedToCallsGetOnceWithTheExactSize(t *testing.T) {
	bm := NewBitmap(slice(0, 5000)...)
	compacted := bm.Compacted().ToBuffer()

	for _, spare := range []int{0, 4096} {
		t.Run(fmt.Sprintf("%d spare bytes", spare), func(t *testing.T) {
			pool := &countingPool{spare: spare}
			got := bm.CompactedTo(nil, sroar.BuildOpts{Pool: pool, SpareTailOnly: true})

			require.Equal(t, 1, pool.calls)
			require.Equal(t, len(compacted), pool.handed)
			require.Equal(t, compacted, got.ToBuffer(), "spare capacity must not reach the bytes")
		})
	}
}

type countingPool struct{ calls, handed, spare int }

func (p *countingPool) Get(minBytes int) ([]byte, func()) {
	p.calls++
	p.handed = minBytes
	return make([]byte, minBytes+p.spare), nil
}

// TestNewSegmentNodeCompactedScratchOutlivesTheNode pins that the node is exactly
// its own bytes, while scratch keeps the largest node's buffer. A node spanning
// the scratch would carry the previous node's tail, so the shrink rows carry the
// claim.
//
// The shapes overlap TestNewSegmentNodeCompactedMatchesNewSegmentNode's table on
// purpose — they are what makes a node shrink — but the bytes are that table's
// job, not this one's.
func TestNewSegmentNodeCompactedScratchOutlivesTheNode(t *testing.T) {
	big := slice(0, 4000)

	tests := []struct {
		name     string
		key      string
		add, del []uint64
	}{
		{name: "both sides", key: "k1", add: []uint64{1, 2, 3}, del: []uint64{4, 5}},
		{name: "additions only", key: "k2", add: []uint64{1, 2, 3}},
		{name: "deletions only", key: "k3", del: []uint64{4, 5}},
		{name: "both empty", key: "k4"},
		{name: "large, grows scratch", key: "k5", add: big, del: big},
		{name: "tiny after large", key: "k6", add: []uint64{1}},
		{name: "empty after large", key: "k7"},
	}

	var (
		scratch   SegmentNodeScratch
		highWater int
	)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var add, del *sroar.Bitmap
			if tt.add != nil {
				add = NewBitmap(tt.add...)
			}
			if tt.del != nil {
				del = NewBitmap(tt.del...)
			}

			node, err := NewSegmentNodeCompacted([]byte(tt.key), add, del, &scratch)
			require.NoError(t, err)

			// Derived from the inputs rather than read back off the node:
			// ToBuffer is data[:Len()], so comparing those two pins nothing.
			const overhead = 8 + 8 + 8 + 4
			want := overhead + len(tt.key)
			if add != nil {
				want += len(add.Compacted().ToBuffer())
			}
			if del != nil {
				want += len(del.Compacted().ToBuffer())
			}
			require.Equal(t, uint64(want), node.Len(),
				"the node's declared length must be its payloads plus its key, not the scratch it sits in")
			if highWater == 0 || int(node.Len()) > highWater {
				highWater = int(node.Len())
			}
			// A fresh buffer per node would only cover the node just built.
			require.GreaterOrEqual(t, cap(scratch.buf), highWater,
				"scratch must keep the largest node's buffer")

			// Only that the node is readable at all: the values are
			// TestNewSegmentNodeCompactedMatchesNewSegmentNode's job, and it
			// compares them against the reference encoder rather than to itself.
			require.Equal(t, tt.key, string(NewSegmentNodeFromBuffer(node.ToBuffer()).PrimaryKey()))
		})
	}

	// The last two rows are 206 and 30 bytes, so a scratch still holding the
	// large row's 16k is the only outcome that says it was carried forward.
	require.Greater(t, highWater, 8000,
		"the fixture no longer contains a row large enough to tell a carried-forward buffer from a fresh one")
	require.GreaterOrEqual(t, cap(scratch.buf), highWater)
}

// BenchmarkNewSegmentNodeCompacted prices the encoder with the scratch warm,
// cold, and growing on every node, where it reallocates.
func BenchmarkNewSegmentNodeCompacted(b *testing.B) {
	shapes := []struct {
		name     string
		add, del func(n uint64) *sroar.Bitmap
	}{
		{
			"both sides", func(n uint64) *sroar.Bitmap { return NewBitmap(slice(0, n)...) },
			func(n uint64) *sroar.Bitmap { return NewBitmap(slice(n, n+n/10)...) },
		},
		{
			"additions only", func(n uint64) *sroar.Bitmap { return NewBitmap(slice(0, n)...) },
			func(uint64) *sroar.Bitmap { return NewBitmap() },
		},
	}
	key := []byte("key")
	for _, sh := range shapes {
		add, del := sh.add(20_000), sh.del(20_000)
		b.Run(sh.name+"/warm", func(b *testing.B) {
			var scratch SegmentNodeScratch
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := NewSegmentNodeCompacted(key, add, del, &scratch); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(sh.name+"/cold", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var scratch SegmentNodeScratch
				if _, err := NewSegmentNodeCompacted(key, add, del, &scratch); err != nil {
					b.Fatal(err)
				}
			}
		})

		const steps = 32
		adds, dels := make([]*sroar.Bitmap, steps), make([]*sroar.Bitmap, steps)
		for i := range adds {
			n := uint64(i+1) * 1000
			adds[i], dels[i] = sh.add(n), sh.del(n)
		}
		b.Run(sh.name+"/growing", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var scratch SegmentNodeScratch
				for j := range adds {
					if _, err := NewSegmentNodeCompacted(key, adds[j], dels[j], &scratch); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
