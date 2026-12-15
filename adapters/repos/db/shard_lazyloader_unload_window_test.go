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
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

// unloadWindowReads is every count, compression and dimension read of a shard that must never miss it.
type unloadWindowReads struct {
	Local, NodeCount, NodeTotal int64
	Compressed                  bool
	Dims                        DimensionMetrics
	LocalErr                    error
}

func publishAndReadDimensions(f *unloadFixture) DimensionMetrics {
	(&nodeWideMetricsObserver{db: f.index.db}).publishVectorMetrics(testCtx())
	className, shardName := f.index.Config.ClassName.String(), f.name
	if f.index.db.promMetrics.Group {
		className, shardName = "n/a", "n/a"
	}
	metrics := monitoring.GetMetrics()
	return DimensionMetrics{
		Uncompressed: int(testutil.ToFloat64(metrics.VectorDimensionsSum.WithLabelValues(className, shardName, ""))),
		Compressed:   int(testutil.ToFloat64(metrics.VectorSegmentsSum.WithLabelValues(className, shardName, ""))),
	}
}

func readLocalCount(f *unloadFixture, reads *unloadWindowReads) {
	reads.Local, reads.LocalErr = f.index.db.LocalObjectCount(testCtx(), "")
}

func readNodeStatus(f *unloadFixture, reads *unloadWindowReads) {
	node, total := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
	reads.NodeCount, reads.NodeTotal, reads.Compressed = node.ObjectCount, total, node.Compressed
}

func readDimensions(f *unloadFixture, reads *unloadWindowReads) {
	reads.Dims = publishAndReadDimensions(f)
}

// readUnloadWindow runs each read on its own goroutine, so one that blocks never delays the others.
func readUnloadWindow(f *unloadFixture) unloadWindowReads {
	var reads unloadWindowReads
	var wg sync.WaitGroup
	for _, read := range []func(*unloadFixture, *unloadWindowReads){readLocalCount, readNodeStatus, readDimensions} {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			read(f, &reads)
		}, f.index.logger)
	}
	wg.Wait()
	return reads
}

// readDuringTheCapture reads the count inline while an unload is parked in its capture, and the reads that wait it out once parked on it.
func readDuringTheCapture(t *testing.T, f *unloadFixture) unloadWindowReads {
	t.Helper()
	release, unloaded := unloadParkedInCapture(t, f)
	var reads unloadWindowReads
	readLocalCount(f, &reads)
	var wg sync.WaitGroup
	for _, read := range []func(*unloadFixture, *unloadWindowReads){readNodeStatus, readDimensions} {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			read(f, &reads)
		}, f.index.logger)
	}
	awaitGoroutines(1, parkedOnRWRLock, "(*Index).getLoadedShardCloseLocked", "db.readNodeStatus(")
	awaitGoroutines(1, "runtime.Gosched(", "(*LazyLoadShard).loadState(", "db.readDimensions(")
	release()
	require.True(t, <-unloaded)
	wg.Wait()
	return reads
}

func TestReadsAcrossAnIdleUnloadAndItsReloadNeverMissTheShard(t *testing.T) {
	tests := []struct {
		name                 string
		multiTenant, grouped bool
		class                func(*models.Class)
	}{
		{name: "single tenant, grouped", grouped: true, class: legacyVectorClass(nil)},
		{name: "single tenant, per shard", class: legacyVectorClass(nil)},
		{name: "multi tenant, grouped", multiTenant: true, grouped: true, class: legacyVectorClass(nil)},
		{name: "multi tenant, per shard", multiTenant: true, class: legacyVectorClass(nil)},
		{name: "compressed", grouped: true, class: flatBQ},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleDimensionsFixture(t, tt.multiTenant, true, tt.grouped, tt.class)
			putVectors(t, f, idleDimsObjects, objectVectors{legacy: filledVector(64)})
			require.NoError(t, f.lazy.currentShard().Store().FlushMemtables(testCtx()))
			want := readUnloadWindow(f)
			require.EqualValues(t, idleDimsObjects, want.Local)
			require.NotZero(t, want.Dims)

			require.Equal(t, want, readDuringTheCapture(t, f), "a read while the unload captures the shard's figures")
			require.Equal(t, want, readUnloadWindow(f), "a read of the idle-unloaded shard")

			var reads unloadWindowReads
			hook := func() { reads = readUnloadWindow(f) }
			f.unloader.onRegistry.Store(&hook)
			forceLoad(t, f)
			require.Equal(t, want, reads, "a read once a reload cleared idleUnloaded")

			release, unloaded := unloadParkedInTeardown(t, f.lazy)
			reads = readUnloadWindow(f)
			release()
			require.True(t, <-unloaded)
			require.Equal(t, want, reads, "a read while the unload tears the shard down")
		})
	}
}

func TestAUsageLimitCountNeverWaitsOnAnUnloadCapture(t *testing.T) {
	tests := []struct {
		name        string
		multiTenant bool
	}{
		{name: "single tenant"},
		{name: "multi tenant", multiTenant: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, tt.multiTenant, true)
			putN(t, f, 3)
			require.NoError(t, f.lazy.currentShard().Store().FlushMemtables(testCtx()))
			release, unloaded := unloadParkedInCapture(t, f)
			local, err := f.index.db.LocalObjectCount(testCtx(), "")
			release()
			require.True(t, <-unloaded)
			require.NoError(t, err)
			require.EqualValues(t, 3, local)
		})
	}
}
