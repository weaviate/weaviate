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
	restore := func() { require.NoError(t, os.Chmod(dir, 0o755)) }
	t.Cleanup(func() {
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Logf("restore %s: %v", dir, err)
		}
	})
	return restore
}

func TestFailedReloadOfAnIdleUnloadedShardKeepsItsSavedFigures(t *testing.T) {
	tests := []struct {
		name        string
		multiTenant bool
		class       func(*testing.T) dimensionCategory
	}{
		{name: "single tenant, rq", class: func(*testing.T) dimensionCategory { return dimensionCategories()[5] }},
		{name: "multi tenant, standard", multiTenant: true, class: func(*testing.T) dimensionCategory { return dimensionCategories()[0] }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.class(t)
			f := newIdleDimensionsFixture(t, tt.multiTenant, true, true, c.class)
			putVectors(t, f, idleDimsObjects, c.vectors)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			cold := readIdleFigures(t, f)
			require.EqualValues(t, idleDimsObjects, cold.Local)
			restore := breakObjectsBucket(t, f)
			_, _, err := f.lazy.loadIfCold(testCtx())
			require.Error(t, err)
			require.False(t, f.lazy.isLoaded())
			require.NotNil(t, f.lazy.savedDims.Load())
			require.Equal(t, cold, readIdleFigures(t, f))
			restore()
			forceLoad(t, f)
			require.Equal(t, cold, readIdleFigures(t, f))
		})
	}
}

func TestFailedLoadOfAShardNotIdleUnloadedForgetsItsDiskCount(t *testing.T) {
	c := dimensionCategories()[0]
	f := newIdleDimensionsFixture(t, false, true, true, c.class)
	putVectors(t, f, idleDimsObjects, c.vectors)
	require.NoError(t, f.lazy.Shutdown(testCtx()))
	primeColdCount(t, f)
	require.GreaterOrEqual(t, f.lazy.coldCount.Load(), int64(0))
	restore := breakObjectsBucket(t, f)
	_, _, err := f.lazy.loadIfCold(testCtx())
	require.Error(t, err)
	require.EqualValues(t, -1, f.lazy.coldCount.Load())
	restore()
}

func TestIdleUnloadWhoseContextEndsMidCaptureSavesItsFigures(t *testing.T) {
	c := dimensionCategories()[0]
	f := newIdleDimensionsFixture(t, false, true, true, c.class)
	putVectors(t, f, idleDimsObjects, c.vectors)
	ctx, cancel := context.WithCancel(testCtx())
	f.lazy.unloadCountHook = cancel
	require.True(t, f.lazy.TryUnload(ctx, UnloadRequest{}))
	require.EqualValues(t, idleDimsObjects, f.lazy.coldCount.Load())
	require.NotNil(t, f.lazy.savedDims.Load())
	require.Equal(t, c.want, publishedDimensions(t, f))
}

func TestACopyRenamedInForgetsTheSavedCompression(t *testing.T) {
	c := dimensionCategories()[0]
	f := newIdleDimensionsFixture(t, false, true, true, c.class)
	putVectors(t, f, idleDimsObjects, c.vectors)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	stale := map[string]bool{"": true}
	f.lazy.savedCompression.Store(&stale)
	renameCopyIn(t, f)
	cold, _ := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
	forceLoad(t, f)
	live, _ := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
	require.Equal(t, [2]bool{false, false}, [2]bool{cold.Compressed, live.Compressed})
}

func TestIdleUnloadWithDimensionMetricsDisabledSavesNoDimensions(t *testing.T) {
	c := dimensionCategories()[0]
	f := newIdleDimensionsFixture(t, false, true, true, c.class)
	putVectors(t, f, idleDimsObjects, c.vectors)
	f.index.Config.DisableDimensionMetrics = configRuntime.NewDynamicValue(true)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	require.Nil(t, f.lazy.savedDims.Load())
	require.Equal(t, c.want, publishedDimensions(t, f))
}
