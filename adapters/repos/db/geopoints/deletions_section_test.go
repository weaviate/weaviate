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
	"errors"
	"math/rand"
	"runtime"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mixedDeletions has a bitmap container (key 0) and two array containers.
func mixedDeletions() (ids []uint64, buf []byte) {
	ids = append(rangeIDs(0, 5000), 1<<16+7, 1<<16+9, 5<<16+1)
	return ids, bitmapOf(ids...).ToBuffer()
}

func TestSegmentReaderRejectsCorruptDeletions(t *testing.T) {
	ids, good := mixedDeletions()
	require.NoError(t, validateDeletions(good))
	total := uint64(len(good) / 2)
	numKeys := le.Uint64(good[8:])
	require.EqualValues(t, 3, numKeys)
	// the container of key i starts at this uint16 offset
	containerAt := func(i int) uint64 { return le.Uint64(good[8*(3+2*i):]) }
	arrayAt := containerAt(1)
	require.EqualValues(t, 0, le.Uint16(good[2*(arrayAt+1):]), "key 1 is an array container")

	put16 := func(b []byte, word uint64, v uint16) []byte { le.PutUint16(b[2*word:], v); return b }
	put64 := func(b []byte, word uint64, v uint64) []byte { le.PutUint64(b[8*word:], v); return b }

	tests := []struct {
		name    string
		mutate  func(b []byte) []byte
		wantErr string // empty for a bitmap that must open
	}{
		{"a real bitmap opens", func(b []byte) []byte { return b }, ""},
		{"odd length", func(b []byte) []byte { return append(b, 0) }, "odd length"},
		{"2 zero bytes", func([]byte) []byte { return make([]byte, 2) }, "shorter than a bitmap's key node"},
		{"8 zero bytes", func([]byte) []byte { return make([]byte, 8) }, "0 keys in a key node of 0 words"},
		{"truncated to the first key", func(b []byte) []byte { return b[:16] }, "key node of 48 words in a buffer of 8"},
		{"truncated through the last container", func(b []byte) []byte { return b[:len(b)-6] }, "container 2"},
		{"truncated in the bitmap container", func(b []byte) []byte { return b[:int(2*(containerAt(0)+100))] }, "container 0 at offset 48 has size 4100"},
		{"key node past the buffer", func(b []byte) []byte { return put64(b, 0, total+1) }, "key node of"},
		{"more keys than the key node holds", func(b []byte) []byte { return put64(b, 1, 1000) }, "1000 keys"},
		{"no keys", func(b []byte) []byte { return put64(b, 1, 0) }, "0 keys"},
		{"keys out of order", func(b []byte) []byte {
			put64(b, 2, 5<<16)
			return put64(b, 4, 1<<16)
		}, "must ascend"},
		{"repeated key", func(b []byte) []byte { return put64(b, 4, 0) }, "must ascend"},
		{"key with low bits set", func(b []byte) []byte { return put64(b, 4, 1<<16+1) }, "16 low bits clear"},
		{"offset past the buffer", func(b []byte) []byte { return put64(b, 5, total) }, "outside"},
		{"offset huge", func(b []byte) []byte { return put64(b, 5, 1<<63) }, "outside"},
		{"offset inside the key node", func(b []byte) []byte { return put64(b, 5, 2) }, "outside"},
		{"container size past the buffer", func(b []byte) []byte { return put16(b, arrayAt, 0xFFFF) }, "has size 65535"},
		{"container size below the header", func(b []byte) []byte { return put16(b, arrayAt, 3) }, "has size 3"},
		{"container size zero", func(b []byte) []byte { return put16(b, arrayAt, 0) }, "has size 0"},
		{"unknown container type", func(b []byte) []byte { return put16(b, arrayAt+1, 7) }, "unknown type 7"},
		{"array cardinality past its size", func(b []byte) []byte { return put16(b, arrayAt+2, 0xFFF0) }, "array container 1 holds"},
		{"array cardinality in the second word", func(b []byte) []byte { return put16(b, arrayAt+3, 0xFFF0) }, "array container 1 holds"},
		{"bitmap container of the wrong size", func(b []byte) []byte { return put16(b, containerAt(0), 4000) }, "bitmap container 0"},
		{"bitmap cardinality above 2^16", func(b []byte) []byte {
			put16(b, containerAt(0)+2, 0xFFFF)
			return put16(b, containerAt(0)+3, 0xFFFF)
		}, "bitmap container 0"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			del := test.mutate(slices.Clone(good))
			// Body refuses a damaged section, so it is spliced into a written one
			body := append(Build(genPoints(seeded(1), 50), nil), del...)
			le.PutUint64(body[16:], uint64(len(del)))
			opened := map[string]func() (*SegmentReader, error){
				"mapped": func() (*SegmentReader, error) { return NewSegmentReader(body) },
				"pread": func() (*SegmentReader, error) {
					return NewSegmentReaderPread(bytes.NewReader(body), 0, int64(len(body)))
				},
			}
			for name, open := range opened {
				reader, err := open()
				if test.wantErr != "" {
					require.ErrorContains(t, err, test.wantErr, name)
					continue
				}
				require.NoError(t, err, name)
				got, err := reader.Deletions()
				require.NoError(t, err)
				assert.Equal(t, ids, got.ToArray(), name)
			}
		})
	}
}

// not parallel: it reads the process-wide allocation counter
func TestSegmentReaderAllocCheckCoversOpen(t *testing.T) {
	// one ID per 65,536 gives every ID its own key and container
	ids := make([]uint64, 4000)
	for i := range ids {
		ids[i] = uint64(i) << 16
	}
	body := Build(nil, bitmapOf(ids...).ToBuffer())

	tests := []struct {
		name string
		open func(opts ...OpenOption) (*SegmentReader, error)
	}{
		{"mapped", func(opts ...OpenOption) (*SegmentReader, error) {
			return NewSegmentReader(body, opts...)
		}},
		{"pread", func(opts ...OpenOption) (*SegmentReader, error) {
			return NewSegmentReaderPread(bytes.NewReader(body), 0, int64(len(body)), opts...)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var asked int64
			record := WithAllocCheck(func(n int64) error {
				asked += n
				return nil
			})
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := test.open(record)
			runtime.ReadMemStats(&after)
			require.NoError(t, err)
			allocated := int64(after.TotalAlloc - before.TotalAlloc)
			t.Logf("asked %d bytes, allocated %d", asked, allocated)
			assert.GreaterOrEqual(t, asked, allocated)

			refused := errors.New("no memory")
			_, err = test.open(WithAllocCheck(func(n int64) error {
				if n > 0 {
					return refused
				}
				return nil
			}))
			require.ErrorIs(t, err, refused)
		})
	}
}

func TestMergeLeavesTheReadersDeletionsUntouched(t *testing.T) {
	idsA, delA := mixedDeletions()
	idsB := []uint64{2, 1 << 30}
	left := mustReader(t, Build(genPoints(seeded(4), 30), delA))
	right := mustReader(t, Build(genPoints(seeded(5), 30), bitmapOf(idsB...).ToBuffer()))

	_, err := Merge(context.Background(), left, right, false)
	require.NoError(t, err)
	_, err = Merge(context.Background(), right, left, false)
	require.NoError(t, err)

	gotA, err := left.Deletions()
	require.NoError(t, err)
	gotB, err := right.Deletions()
	require.NoError(t, err)
	assert.Equal(t, idsA, gotA.ToArray())
	assert.Equal(t, idsB, gotB.ToArray())
}

func seeded(seed int64) *rand.Rand { return rand.New(rand.NewSource(seed)) }
