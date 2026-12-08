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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
)

func TestRemoveDeleted(t *testing.T) {
	segment := func(removes ...uint64) InnerReader {
		return delSeg(t, nil, removes...)
	}
	memtable := func(removes ...uint64) InnerReader {
		m := NewMemtable()
		for _, id := range removes {
			m.Remove(id)
		}
		return m
	}
	// a memtable that holds points but no removal
	memtableWithPoints := func() InnerReader {
		m := NewMemtable()
		m.Add(1, delLat, delLon)
		return m
	}

	kinds := []struct {
		name   string
		layer  func(removes ...uint64) InnerReader
		points func() InnerReader
	}{
		{"segment", segment, func() InnerReader { return delSeg(t, []uint64{1}) }},
		{"memtable", memtable, memtableWithPoints},
	}
	for _, kind := range kinds {
		t.Run(kind.name, func(t *testing.T) {
			tests := []struct {
				name  string
				layer InnerReader
				in    []uint64
				want  []uint64
			}{
				{"removes the layer's deletions", kind.layer(2, 4, 1<<40), []uint64{1, 2, 3, 4, 1 << 40}, []uint64{1, 3}},
				{"deletions that match nothing", kind.layer(9), []uint64{1, 2}, []uint64{1, 2}},
				{"no deletions", kind.points(), []uint64{1, 2}, []uint64{1, 2}},
				{"empty layer", kind.layer(), []uint64{1, 2}, []uint64{1, 2}},
				{"empty result", kind.layer(1, 2), nil, nil},
			}
			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					out := sroar.NewBitmap()
					out.SetMany(tc.in)
					require.NoError(t, tc.layer.RemoveDeleted(out))
					got := out.ToArray()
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

func TestRemoveDeletedOnPreadSegment(t *testing.T) {
	del := sroar.NewBitmap()
	del.SetMany([]uint64{1, 5})
	body := Build([]Point{{DocID: 2, Lat: delLat, Lon: delLon}}, del.ToBuffer())
	reader, err := NewSegmentReaderPread(bytes.NewReader(body), 0, int64(len(body)))
	require.NoError(t, err)

	out := sroar.NewBitmap()
	out.SetMany([]uint64{1, 2, 5})
	require.NoError(t, reader.RemoveDeleted(out))
	assert.Equal(t, []uint64{2}, out.ToArray())
}
