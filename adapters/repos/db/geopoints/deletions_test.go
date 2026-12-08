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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
)

const (
	delLat, delLon = float32(52.5), float32(13.4)
	docX           = uint64(7)
)

func delSeg(t *testing.T, adds []uint64, removes ...uint64) *SegmentReader {
	t.Helper()
	points := make([]Point, len(adds))
	for i, id := range adds {
		points[i] = Point{DocID: id, Lat: delLat, Lon: delLon}
	}
	var del []byte
	if len(removes) > 0 {
		bm := sroar.NewBitmap()
		bm.SetMany(removes)
		del = bm.ToBuffer()
	}
	return mustReader(t, Build(points, del))
}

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

// delVisible is what a bucket answers for the layers, oldest first.
func delVisible(t *testing.T, layers ...InnerReader) []uint64 {
	t.Helper()
	c, err := NewCircle(delLat, delLon, 1_000)
	require.NoError(t, err)
	out := sroar.NewBitmap()
	for _, l := range layers {
		require.NoError(t, l.WithinRange(context.Background(), c, out))
	}
	for _, l := range layers {
		require.NoError(t, l.RemoveDeleted(out))
	}
	return out.ToArray()
}

func delDeletions(t *testing.T, r *SegmentReader) []uint64 {
	t.Helper()
	del, err := r.Deletions()
	require.NoError(t, err)
	return del.ToArray()
}

func TestDeletionsAreKeptUntilTheOldestSegment(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"a: add, add again, remove; merge the two newer first", func(t *testing.T) {
			s1, s2, s3 := delSeg(t, []uint64{docX}), delSeg(t, []uint64{docX}), delSeg(t, nil, docX)
			m := delMerge(t, s2, s3, false)
			assert.Empty(t, delVisible(t, s1, m))
			assert.Equal(t, []uint64{docX}, delDeletions(t, m))

			all := delMerge(t, s1, m, true)
			assert.Empty(t, delVisible(t, all))
			assert.Zero(t, all.PointCount())
			assert.Empty(t, delDeletions(t, all))
		}},
		{"b: add, add again, remove; merge the two older first", func(t *testing.T) {
			s1, s2, s3 := delSeg(t, []uint64{docX}), delSeg(t, []uint64{docX}), delSeg(t, nil, docX)
			m := delMerge(t, s1, s2, false)
			assert.Empty(t, delVisible(t, m, s3))

			all := delMerge(t, m, s3, true)
			assert.Empty(t, delVisible(t, all))
			assert.Zero(t, all.PointCount())
			assert.Empty(t, delDeletions(t, all))
		}},
		{"c: memtable adds and removes a doc an older segment holds", func(t *testing.T) {
			s1 := delSeg(t, []uint64{docX, 1})
			mt := NewMemtable()
			mt.Add(docX, delLat, delLon)
			mt.Remove(docX)
			flushed := delFlush(t, mt)
			assert.Equal(t, []uint64{1}, delVisible(t, s1, flushed))
			assert.Equal(t, []uint64{docX}, delDeletions(t, flushed))
			assert.Equal(t, []uint64{1}, delVisible(t, delMerge(t, s1, flushed, true)))
		}},
		{"d: removal and a later add in one memtable", func(t *testing.T) {
			tests := []struct {
				name  string
				older *SegmentReader
			}{
				{"no older layer", delSeg(t, nil)},
				{"older segment holds the doc", delSeg(t, []uint64{docX})},
			}
			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					mt := NewMemtable()
					mt.Remove(docX)
					mt.Add(docX, delLat, delLon)
					flushed := delFlush(t, mt)
					assert.Empty(t, delVisible(t, tc.older, flushed))
					assert.Zero(t, flushed.PointCount())
					assert.Equal(t, []uint64{docX}, delDeletions(t, flushed))
				})
			}
		}},
		{"e: removal in an older segment, stale add in a newer one, merged", func(t *testing.T) {
			s1, s2 := delSeg(t, nil, docX), delSeg(t, []uint64{docX})
			kept := delMerge(t, s1, s2, false)
			assert.Zero(t, kept.PointCount())
			assert.Equal(t, []uint64{docX}, delDeletions(t, kept))

			cleaned := delMerge(t, s1, s2, true)
			assert.Zero(t, cleaned.PointCount())
			assert.Empty(t, delDeletions(t, cleaned))
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, tc.run)
	}
}

// A flush writes the body after the memtable's lock is released.
func TestMemtableBodyDoesNotAliasItsDeletions(t *testing.T) {
	m := NewMemtable()
	m.Remove(1)
	body := m.Body()
	m.Remove(2)
	assert.Equal(t, []uint64{1}, sroar.FromBuffer(body.Deletions).ToArray())
}
