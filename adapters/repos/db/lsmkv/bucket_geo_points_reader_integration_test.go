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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

// TestGeoPointsSegmentReaderIsReused pins that a segment parses its node table
// once, however many queries read it, and that a compacted segment gets a reader
// of its own.
func TestGeoPointsSegmentReaderIsReused(t *testing.T) {
	for _, pread := range []bool{false, true} {
		name := "mmap"
		if pread {
			name = "pread"
		}
		t.Run(name, func(t *testing.T) {
			ctx := testCtx()
			b, err := NewBucketCreator().NewBucket(ctx, t.TempDir(), "", nullLogger(), nil,
				cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
				WithStrategy(StrategyGeoPoints), WithPread(pread), WithWriteSegmentInfoIntoFileName(true))
			require.NoError(t, err)
			defer b.Shutdown(ctx)

			f := newGeoFixture(7)
			f.add(t, b, 2000)
			require.NoError(t, b.FlushAndSwitch())

			require.Len(t, b.disk.segments, 1)
			seg := b.disk.segments[0]
			first := mustGeoReader(t, seg)
			f.check(t, b, 20)
			assert.Same(t, first, mustGeoReader(t, seg))

			f.add(t, b, 500)
			f.remove(t, b, 300)
			require.NoError(t, b.FlushAndSwitch())
			compacted, err := b.disk.compactOnce(ctx)
			require.NoError(t, err)
			require.True(t, compacted)
			require.Len(t, b.disk.segments, 1)
			f.check(t, b, 20)

			merged := b.disk.segments[0]
			assert.NotSame(t, first, mustGeoReader(t, merged))
			assert.Same(t, mustGeoReader(t, merged), mustGeoReader(t, merged))
		})
	}
}
