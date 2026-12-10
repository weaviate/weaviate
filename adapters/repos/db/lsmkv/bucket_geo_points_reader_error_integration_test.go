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
	"encoding/binary"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

const geoWorld = float32(4e7)

func openGeoBucket(t *testing.T, dir string, pread bool, opts ...BucketOption) *Bucket {
	t.Helper()
	opts = append([]BucketOption{
		WithStrategy(StrategyGeoPoints), WithPread(pread), WithWriteSegmentInfoIntoFileName(true),
		WithSegmentsChecksumValidationEnabled(false),
	}, opts...)
	b, err := NewBucketCreator().NewBucket(testCtx(), dir, "", nullLogger(), nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
	require.NoError(t, err)
	return b
}

func geoBodyStart(t *testing.T, seg Segment) int64 {
	t.Helper()
	s, ok := seg.(*segment)
	require.True(t, ok, "segment is %T", seg)
	return int64(s.dataStartPos)
}

// TestGeoPointsReaderOpenFailureIsNotCached pins that a failed first open of a
// segment's reader fails only the query that hit it.
func TestGeoPointsReaderOpenFailureIsNotCached(t *testing.T) {
	ctx := testCtx()
	b := openGeoBucket(t, t.TempDir(), true)
	defer b.Shutdown(ctx)

	f := newGeoFixture(3)
	f.add(t, b, 1500)
	require.NoError(t, b.FlushAndSwitch())
	f.add(t, b, 500)
	f.remove(t, b, 200)
	require.NoError(t, b.FlushAndSwitch())
	require.Len(t, b.disk.segments, 2)

	seg := b.disk.segments[0]
	path := seg.getPath()
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Greater(t, len(original), 8192)

	require.NoError(t, os.Truncate(path, geoBodyStart(t, seg)+4))
	_, err = b.GeoPointsWithinRange(ctx, 0, 0, geoWorld)
	require.Error(t, err)
	assert.Contains(t, err.Error(), path)

	require.NoError(t, os.WriteFile(path, original, 0o666))
	got, err := b.GeoPointsWithinRange(ctx, 0, 0, geoWorld)
	require.NoError(t, err)
	assert.Len(t, got.ToArray(), len(f.live))
	f.check(t, b, 20)

	compacted, err := b.disk.compactOnce(ctx)
	require.NoError(t, err)
	require.True(t, compacted)
	f.check(t, b, 20)
}

// TestGeoPointsReadFailureNamesTheSegment pins that a read that fails after
// the segment's reader opened names the segment's path.
func TestGeoPointsReadFailureNamesTheSegment(t *testing.T) {
	ctx := testCtx()
	b := openGeoBucket(t, t.TempDir(), true)
	defer b.Shutdown(ctx)

	f := newGeoFixture(7)
	f.add(t, b, 1500)
	require.NoError(t, b.FlushAndSwitch())
	f.add(t, b, 300)
	require.NoError(t, b.FlushAndSwitch())
	require.Len(t, b.disk.segments, 2)

	_, err := b.GeoPointsWithinRange(ctx, 0, 0, geoWorld)
	require.NoError(t, err)

	seg := b.disk.segments[0]
	path := seg.getPath()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Greater(t, len(raw), 8192)

	body := geoBodyStart(t, seg)
	nodeCount := binary.LittleEndian.Uint32(raw[body+4:])
	raw[body+32+int64(nodeCount)*32+8] = 9
	require.NoError(t, os.WriteFile(path, raw, 0o666))

	_, err = b.GeoPointsWithinRange(ctx, 0, 0, geoWorld)
	require.Error(t, err)
	assert.Contains(t, err.Error(), path)
}

// TestGeoPointsCorruptSegment pins that a segment whose body cannot be opened
// fails every query naming it, and that its compaction leaves both inputs in place.
func TestGeoPointsCorruptSegment(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	b := openGeoBucket(t, dir, false)

	f := newGeoFixture(5)
	f.add(t, b, 800)
	require.NoError(t, b.FlushAndSwitch())
	f.add(t, b, 300)
	require.NoError(t, b.FlushAndSwitch())
	require.Len(t, b.disk.segments, 2)

	path := b.disk.segments[0].getPath()
	bodyStart := geoBodyStart(t, b.disk.segments[0])
	require.NoError(t, b.Shutdown(ctx))

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	raw[bodyStart] ^= 0xff
	require.NoError(t, os.WriteFile(path, raw, 0o666))

	b = openGeoBucket(t, dir, false)
	defer b.Shutdown(ctx)
	require.Len(t, b.disk.segments, 2)
	var paths []string
	for _, s := range b.disk.segments {
		paths = append(paths, s.getPath())
	}

	for i := 0; i < 2; i++ {
		_, err := b.GeoPointsWithinRange(ctx, 0, 0, geoWorld)
		require.Error(t, err)
		assert.Contains(t, err.Error(), path)
	}

	compacted, err := b.disk.compactOnce(ctx)
	require.Error(t, err)
	assert.False(t, compacted)
	require.Len(t, b.disk.segments, 2)
	for i, p := range paths {
		assert.Equal(t, p, b.disk.segments[i].getPath())
		assert.FileExists(t, p)
	}
}
