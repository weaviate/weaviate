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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
)

func TestRemoveDeleted(t *testing.T) {
	// hide returns what remains of in once a layer with the removals hides them
	segment := func(pread bool) func(t *testing.T, removes, in []uint64) []uint64 {
		return func(t *testing.T, removes, in []uint64) []uint64 {
			var del []byte
			if len(removes) > 0 {
				bm := sroar.NewBitmap()
				bm.SetMany(removes)
				del = bm.ToBuffer()
			}
			raw := Build([]Point{{DocID: 100, Lat: delLat, Lon: delLon}}, del)
			var reader *SegmentReader
			var err error
			if pread {
				reader, err = NewSegmentReaderPread(bytes.NewReader(raw), 0, int64(len(raw)))
			} else {
				reader, err = NewSegmentReader(raw)
			}
			require.NoError(t, err)
			out := sroar.NewBitmap()
			out.SetMany(in)
			require.NoError(t, reader.RemoveDeleted(out))
			return out.ToArray()
		}
	}
	memtable := func(t *testing.T, removes, in []uint64) []uint64 {
		m := NewMemtable()
		for _, id := range in {
			m.Add(id, delLat, delLon)
		}
		for _, id := range removes {
			m.Remove(id)
		}
		c, err := NewCircle(delLat, delLon, 1_000)
		require.NoError(t, err)
		out, err := WithinRange(context.Background(), c, nil, []*Memtable{m})
		require.NoError(t, err)
		return out.ToArray()
	}

	kinds := []struct {
		name string
		hide func(t *testing.T, removes, in []uint64) []uint64
	}{
		{"mapped segment", segment(false)},
		{"pread segment", segment(true)},
		{"memtable", memtable},
	}
	tests := []struct {
		name        string
		removes, in []uint64
		want        []uint64
	}{
		{"removes the layer's deletions", []uint64{2, 4, 1 << 40}, []uint64{1, 2, 3, 4, 1 << 40}, []uint64{1, 3}},
		{"deletions that match nothing", []uint64{9}, []uint64{1, 2}, []uint64{1, 2}},
		{"no deletions", nil, []uint64{1, 2}, []uint64{1, 2}},
		{"empty result", []uint64{1, 2}, nil, nil},
	}
	for _, kind := range kinds {
		t.Run(kind.name, func(t *testing.T) {
			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					got := kind.hide(t, tc.removes, tc.in)
					if len(tc.want) == 0 {
						assert.Empty(t, got)
					} else {
						assert.Equal(t, tc.want, got)
					}
				})
			}
		})
	}
}
