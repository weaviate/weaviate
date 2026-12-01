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
	"time"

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
	Errs                        []error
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

// startUnloadWindowReads runs each read on its own goroutine; done closes once all returned.
func startUnloadWindowReads(f *unloadFixture) (reads *unloadWindowReads, done <-chan struct{}) {
	reads = &unloadWindowReads{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	run := func(read func()) {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			read()
		}, f.index.logger)
	}
	run(func() {
		local, err := f.index.db.LocalObjectCount(testCtx(), "")
		mu.Lock()
		defer mu.Unlock()
		reads.Local = local
		if err != nil {
			reads.Errs = append(reads.Errs, err)
		}
	})
	run(func() {
		node, total := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
		mu.Lock()
		defer mu.Unlock()
		reads.NodeCount, reads.NodeTotal, reads.Compressed = node.ObjectCount, total, node.Compressed
	})
	run(func() {
		dims := publishAndReadDimensions(f)
		mu.Lock()
		defer mu.Unlock()
		reads.Dims = dims
	})
	closed := make(chan struct{})
	enterrors.GoWrapper(func() {
		wg.Wait()
		close(closed)
	}, f.index.logger)
	return reads, closed
}

func readUnloadWindow(t *testing.T, f *unloadFixture) unloadWindowReads {
	t.Helper()
	reads, done := startUnloadWindowReads(f)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("reads never returned")
	}
	return *reads
}

func TestReadsDuringAnIdleUnloadNeverMissTheShard(t *testing.T) {
	legacy := objectVectors{legacy: filledVector(64)}
	tests := []struct {
		name        string
		multiTenant bool
		grouped     bool
		class       func(*models.Class)
	}{
		{name: "single tenant, grouped", grouped: true, class: legacyVectorClass(nil)},
		{name: "single tenant, per shard", class: legacyVectorClass(nil)},
		{name: "multi tenant, grouped", multiTenant: true, grouped: true, class: legacyVectorClass(nil)},
		{name: "compressed", grouped: true, class: flatBQ},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleDimensionsFixture(t, tt.multiTenant, true, tt.grouped, tt.class)
			putVectors(t, f, idleDimsObjects, legacy)
			require.NoError(t, f.lazy.currentShard().Store().FlushMemtables(testCtx()))
			want := readUnloadWindow(t, f)
			require.EqualValues(t, idleDimsObjects, want.Local)
			require.NotZero(t, want.Dims)
			var reads *unloadWindowReads
			var done <-chan struct{}
			f.lazy.unloadCountHook = func() {
				reads, done = startUnloadWindowReads(f)
				select {
				case <-done:
				case <-time.After(300 * time.Millisecond):
				}
			}
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("reads never returned")
			}
			require.Equal(t, want, *reads)
			require.Equal(t, want, readUnloadWindow(t, f))
		})
	}
}

func TestReadsWhenAReloadClearsIdleUnloadedFindTheShardPublished(t *testing.T) {
	for _, mode := range dimensionsModes {
		t.Run(mode.name, func(t *testing.T) {
			f := newIdleDimensionsFixture(t, mode.multiTenant, true, mode.grouped, legacyVectorClass(nil))
			putVectors(t, f, idleDimsObjects, objectVectors{legacy: filledVector(64)})
			require.NoError(t, f.lazy.currentShard().Store().FlushMemtables(testCtx()))
			want := readUnloadWindow(t, f)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			var reads *unloadWindowReads
			var done <-chan struct{}
			finished := false
			hook := func() {
				reads, done = startUnloadWindowReads(f)
				select {
				case <-done:
					finished = true
				case <-time.After(2 * time.Second):
				}
			}
			f.unloader.onRegistry.Store(&hook)
			forceLoad(t, f)
			<-done
			require.True(t, finished, "a read waited on the reload after idleUnloaded was cleared")
			require.Equal(t, want, *reads)
		})
	}
}

func TestUsageLimitCountOfAShardUnloadedSinceItReadAsLoadedDoesNotWaitOnTheTeardown(t *testing.T) {
	for _, multiTenant := range []bool{false, true} {
		t.Run(map[bool]string{false: "single tenant", true: "multi tenant"}[multiTenant], func(t *testing.T) {
			f := newIdleDimensionsFixture(t, multiTenant, true, true, legacyVectorClass(nil))
			putVectors(t, f, idleDimsObjects, objectVectors{legacy: filledVector(8)})
			release, unloaded := unloadParkedInTeardown(t, f.lazy)
			counted := make(chan int64, 1)
			enterrors.GoWrapper(func() {
				counted <- f.index.db.loadedShardObjectCount(testCtx(), f.index, f.name, f.lazy)
			}, f.index.logger)
			var got int64 = -1
			select {
			case got = <-counted:
			case <-time.After(2 * time.Second):
			}
			release()
			require.True(t, <-unloaded)
			if got < 0 {
				<-counted
			}
			require.EqualValues(t, idleDimsObjects, got, "the count waited on the teardown")
		})
	}
}
