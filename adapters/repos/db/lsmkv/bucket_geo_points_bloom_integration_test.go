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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

func TestGeoPointsBucketWritesNoBloomFilter(t *testing.T) {
	ctx := testCtx()
	dir := t.TempDir()
	b, err := NewBucketCreator().NewBucket(ctx, dir, "", nullLogger(), nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
		WithStrategy(StrategyGeoPoints), WithWriteSegmentInfoIntoFileName(true))
	require.NoError(t, err)
	defer b.Shutdown(ctx)

	bloomFiles := func() []string {
		t.Helper()
		files, err := filepath.Glob(filepath.Join(dir, "*"))
		require.NoError(t, err)
		var out []string
		for _, f := range files {
			if strings.Contains(f, ".bloom") {
				out = append(out, filepath.Base(f))
			}
		}
		return out
	}
	segments := func() int {
		t.Helper()
		files, err := os.ReadDir(dir)
		require.NoError(t, err)
		n := 0
		for _, f := range files {
			if strings.HasSuffix(f.Name(), ".db") {
				n++
			}
		}
		return n
	}

	for i := uint64(0); i < 2; i++ {
		require.NoError(t, b.GeoPointsAdd(i, 52.5, 13.4))
		require.NoError(t, b.FlushAndSwitch())
	}
	require.Equal(t, 2, segments())
	assert.Empty(t, bloomFiles(), "after flush")

	ok, err := b.disk.compactOnce(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 1, segments())
	assert.Empty(t, bloomFiles(), "after compaction")
}
