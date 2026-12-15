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

//go:build integrationTest

package lsmkv

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// geoAllocChecker refuses every allocation while refuse is set.
type geoAllocChecker struct {
	refuse atomic.Bool
	asked  atomic.Int64
}

func (c *geoAllocChecker) CheckAlloc(int64) error {
	c.asked.Add(1)
	if c.refuse.Load() {
		return enterrors.ErrNotEnoughMemory
	}
	return nil
}

func (c *geoAllocChecker) CheckMappingAndReserve(int64, int) error { return nil }
func (c *geoAllocChecker) Refresh(bool)                            {}

func geoSegments(t *testing.T, b *Bucket) []*segment {
	t.Helper()
	out := make([]*segment, len(b.disk.segments))
	for i, s := range b.disk.segments {
		seg, ok := s.(*segment)
		require.True(t, ok, "segment is %T", s)
		out[i] = seg
	}
	return out
}

func TestGeoPointsCancelledQueryOpensNoReader(t *testing.T) {
	for _, pread := range []bool{false, true} {
		name := "mmap"
		if pread {
			name = "pread"
		}
		t.Run(name, func(t *testing.T) {
			b := openGeoBucket(t, t.TempDir(), pread)
			defer b.Shutdown(testCtx())

			f := newGeoFixture(9)
			for i := 0; i < 3; i++ {
				f.add(t, b, 600)
				require.NoError(t, b.FlushAndSwitch())
			}
			segments := geoSegments(t, b)
			require.Len(t, segments, 3)
			for _, seg := range segments {
				require.Nil(t, seg.geoReader.Load(), "a flush does not open the reader")
			}

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, err := b.GeoPointsWithinRange(ctx, 0, 0, geoWorld)
			require.ErrorIs(t, err, context.Canceled)
			for i, seg := range segments {
				assert.Nil(t, seg.geoReader.Load(), "segment %d", i)
			}
		})
	}
}

func TestGeoPointsReaderOpenRefusedUnderMemoryPressure(t *testing.T) {
	for _, pread := range []bool{false, true} {
		name := "mmap"
		if pread {
			name = "pread"
		}
		t.Run(name, func(t *testing.T) {
			ctx := testCtx()
			b := openGeoBucket(t, t.TempDir(), pread)
			defer b.Shutdown(ctx)

			f := newGeoFixture(4)
			f.add(t, b, 1200)
			require.NoError(t, b.FlushAndSwitch())
			f.add(t, b, 400)
			f.remove(t, b, 100)
			require.NoError(t, b.FlushAndSwitch())

			segments := geoSegments(t, b)
			require.Len(t, segments, 2)
			checker := &geoAllocChecker{}
			checker.refuse.Store(true)
			for _, seg := range segments {
				seg.allocChecker = checker
			}

			_, err := b.GeoPointsWithinRange(ctx, 0, 0, geoWorld)
			require.ErrorIs(t, err, enterrors.ErrNotEnoughMemory)
			assert.Contains(t, err.Error(), segments[0].getPath())
			for i, seg := range segments {
				assert.Nil(t, seg.geoReader.Load(), "a refused open is not cached: segment %d", i)
			}

			compacted, err := b.disk.compactOnce(ctx)
			require.NoError(t, err, "memory pressure skips the compaction")
			assert.False(t, compacted)
			require.Len(t, b.disk.segments, 2)

			checker.refuse.Store(false)
			f.check(t, b, 10)
			assert.Positive(t, checker.asked.Load())

			compacted, err = b.disk.compactOnce(ctx)
			require.NoError(t, err)
			require.True(t, compacted)
			f.check(t, b, 10)
		})
	}
}

func TestGeoPointsBucketAllocCheckerGuardsReaderOpen(t *testing.T) {
	tests := []struct {
		name   string
		pread  bool
		reopen bool // the segment is loaded from disk, not handed over by a flush
	}{
		{"mmap, flushed", false, false},
		{"mmap, loaded", false, true},
		{"pread, flushed", true, false},
		{"pread, loaded", true, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := testCtx()
			dir := t.TempDir()
			checker := &geoAllocChecker{}
			b := openGeoBucket(t, dir, test.pread, WithAllocChecker(checker))
			defer func() { b.Shutdown(ctx) }()

			f := newGeoFixture(6)
			f.add(t, b, 900)
			require.NoError(t, b.FlushAndSwitch())
			if test.reopen {
				require.NoError(t, b.Shutdown(ctx))
				b = openGeoBucket(t, dir, test.pread, WithAllocChecker(checker))
			}

			checker.refuse.Store(true)
			_, err := b.GeoPointsWithinRange(ctx, 0, 0, geoWorld)
			require.ErrorIs(t, err, enterrors.ErrNotEnoughMemory)

			checker.refuse.Store(false)
			f.check(t, b, 10)
		})
	}
}
