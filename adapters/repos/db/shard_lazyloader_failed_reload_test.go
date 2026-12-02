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

package db

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

type idleFigures struct {
	Local, NodeCount, Exported int64
	Compressed                 bool
	Dims                       DimensionMetrics
}

func readIdleFigures(t *testing.T, f *unloadFixture) idleFigures {
	t.Helper()
	local, err := f.index.db.LocalObjectCount(testCtx(), "")
	require.NoError(t, err)
	node, _ := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
	return idleFigures{
		Local:      local,
		NodeCount:  node.ObjectCount,
		Exported:   exportedObjectCount(t, f, false),
		Compressed: node.Compressed,
		Dims:       publishedDimensions(t, f),
	}
}

func breakObjectsBucket(t *testing.T, f *unloadFixture) func() {
	t.Helper()
	dir := filepath.Join(shardPathLSM(f.index.path(), f.name), helpers.ObjectsBucketLSM)
	require.NoError(t, os.Chmod(dir, 0o500))
	t.Cleanup(func() {
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Logf("restore %s: %v", dir, err)
		}
	})
	return func() { require.NoError(t, os.Chmod(dir, 0o755)) }
}

func TestFailedReloadOfAnIdleUnloadedShardKeepsItsSavedFigures(t *testing.T) {
	f := newIdleDimensionsFixture(t, false, true, true, legacyVectorClass(func(c *enthnsw.UserConfig) { c.RQ.Enabled, c.RQ.Bits = true, 8 }))
	putVectors(t, f, idleDimsObjects, standardDims.vectors)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	cold := readIdleFigures(t, f)
	require.Equal(t, idleFigures{Local: idleDimsObjects, NodeCount: idleDimsObjects, Exported: idleDimsObjects, Compressed: true, Dims: standardDims.want}, cold)
	restore := breakObjectsBucket(t, f)
	_, _, err := f.lazy.loadIfCold(testCtx())
	require.Error(t, err)
	require.False(t, f.lazy.isLoaded())
	require.Equal(t, cold, readIdleFigures(t, f))
	restore()
	forceLoad(t, f)
	require.Equal(t, cold, readIdleFigures(t, f))
}

func TestIdleUnloadSavesOrForgetsItsFigures(t *testing.T) {
	c := standardDims
	tests := []struct {
		name string
		run  func(t *testing.T, f *unloadFixture)
	}{
		{name: "failed load of a shard not idle unloaded forgets its disk count", run: func(t *testing.T, f *unloadFixture) {
			require.NoError(t, f.lazy.Shutdown(testCtx()))
			primeColdCount(t, f)
			require.GreaterOrEqual(t, f.lazy.coldCount.Load(), int64(0))
			restore := breakObjectsBucket(t, f)
			_, _, err := f.lazy.loadIfCold(testCtx())
			require.Error(t, err)
			require.EqualValues(t, -1, f.lazy.coldCount.Load())
			restore()
		}},
		{name: "context ending mid-capture still saves the figures", run: func(t *testing.T, f *unloadFixture) {
			ctx, cancel := context.WithCancel(testCtx())
			f.lazy.unloadCountHook = cancel
			require.True(t, f.lazy.TryUnload(ctx, UnloadRequest{}))
			require.EqualValues(t, idleDimsObjects, f.lazy.coldCount.Load())
			require.NotNil(t, f.lazy.savedDims.Load())
			require.Equal(t, c.want, publishedDimensions(t, f))
		}},
		{name: "a copy renamed in forgets the saved count and compression", run: func(t *testing.T, f *unloadFixture) {
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			stale := map[string]bool{"": true}
			f.lazy.savedCompression.Store(&stale)
			renameCopyIn(t, f)
			cold, total := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
			local, err := f.index.db.LocalObjectCount(testCtx(), "")
			require.NoError(t, err)
			require.Equal(t, [3]int64{}, [3]int64{cold.ObjectCount, total, local})
			forceLoad(t, f)
			live, _ := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
			require.Equal(t, [2]bool{false, false}, [2]bool{cold.Compressed, live.Compressed})
		}},
		{name: "dimension metrics disabled saves no dimensions", run: func(t *testing.T, f *unloadFixture) {
			f.index.Config.DisableDimensionMetrics = configRuntime.NewDynamicValue(true)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			require.Nil(t, f.lazy.savedDims.Load())
			require.Equal(t, c.want, publishedDimensions(t, f))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleDimensionsFixture(t, false, true, true, c.class)
			putVectors(t, f, idleDimsObjects, c.vectors)
			tt.run(t, f)
		})
	}
}
