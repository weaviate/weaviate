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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

// unloadParkedInTeardown starts a TryUnload, parks it in the teardown of the shard it marked shut and returns what releases it.
func unloadParkedInTeardown(t *testing.T, l *LazyLoadShard) (release func(), unloaded <-chan bool) {
	t.Helper()
	entered, unblock := make(chan struct{}), make(chan struct{})
	release = sync.OnceFunc(func() { close(unblock) })
	t.Cleanup(release)
	onTeardownFlush(t, l.currentShard(), func() {
		close(entered)
		<-unblock
	})
	done := make(chan bool, 1)
	enterrors.GoWrapper(func() { done <- l.TryUnload(testCtx(), UnloadRequest{}) }, l.shardOpts.index.logger)
	<-entered
	return release, done
}

func TestLazyLoadShard_IsLoadedWaitsForALoadInFlight(t *testing.T) {
	f := newUnloadFixture(t)
	f.put(t)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	loading, loaded := make(chan struct{}), make(chan struct{})
	hook := func() error {
		close(loading)
		<-loaded
		return nil
	}
	f.loadHook.hook.Store(&hook)
	var loadErr error
	_, waitLoad := returnsWithin(0, func() { _, _, loadErr = f.lazy.loadIfCold(testCtx()) })
	<-loading
	var result bool
	_, waitRead := returnsWithin(0, func() { result = f.lazy.isLoaded() })
	waiting := assert.Eventually(t, func() bool { return f.lazy.loadWaiters.Load() == 1 }, 5*time.Second, time.Millisecond)
	f.loadHook.hook.Store(nil)
	close(loaded)
	waitLoad()
	waitRead()
	require.NoError(t, loadErr)
	require.True(t, waiting)
	require.True(t, result, "a load in flight is waited on")
	require.Zero(t, f.lazy.loadWaiters.Load())
}

// A shard whose Shutdown, as a deactivation runs it, is in its teardown reads
// as unloaded once that ends: read as loaded, a caller would go on to reload
// it. With or without an unloader.
func TestLazyLoadShard_IsLoadedWaitsForAShutdown(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*Config)
	}{
		{name: "without an unloader"},
		{name: "with an unloader", opts: []func(*Config){withShardUnloader(newFakeShardUnloader())}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAddPropertyLazyFixture(t, "IsLoadedShutdown", singleShardState(), tc.opts...)
			var lazy *LazyLoadShard
			for _, l := range f.coldShards(t) {
				lazy = l
			}
			lazy.mustLoad(testCtx())
			entered, unblock := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(unblock) })
			t.Cleanup(release)
			onTeardownFlush(t, lazy.currentShard(), func() {
				close(entered)
				<-unblock
			})
			var shutdownErr error
			_, waitShutdown := returnsWithin(0, func() { shutdownErr = lazy.Shutdown(testCtx()) })
			<-entered

			var loaded bool
			_, waitRead := returnsWithin(0, func() { loaded = lazy.isLoaded() })
			waiting := assert.Eventually(t, func() bool { return lazy.loadWaiters.Load() == 1 }, 5*time.Second, time.Millisecond)
			release()
			waitShutdown()
			waitRead()
			require.NoError(t, shutdownErr)
			require.True(t, waiting, "the read waits for the shutdown")
			require.False(t, loaded, "a shut down shard reads as unloaded")
		})
	}
}

func coldReadsDuringATeardown(t *testing.T, f *unloadFixture) {
	ready := storagestate.StatusReady.String()
	require.Equal(t, storagestate.StatusReady, f.lazy.GetStatus())
	require.Equal(t, statusReasonNotifyReady, f.lazy.GetStatusReason())
	status, err := f.index.IncomingGetShardStatus(testCtx(), f.name)
	require.NoError(t, err)
	require.Equal(t, ready, status)
	size, err := f.index.IncomingGetShardQueueSize(testCtx(), f.name)
	require.NoError(t, err)
	require.Zero(t, size)
	statuses, legacy, err := f.index.getShardsStorageStatus(testCtx(), "")
	require.NoError(t, err)
	require.Equal(t, ready, statuses[f.name][f.index.Config.NodeName])
	require.Equal(t, ready, legacy[f.name])
	sizes, err := f.index.getShardsQueueSize(testCtx(), "")
	require.NoError(t, err)
	require.Contains(t, sizes, f.name)
	nodeStatus, count := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
	require.False(t, nodeStatus.Loaded)
	require.Equal(t, ready, nodeStatus.VectorIndexingStatus)
	require.EqualValues(t, 1, count)

	require.True(t, f.index.shardCreateLocks.TryLock(f.name))
	f.index.shardCreateLocks.Unlock(f.name)

	require.NoError(t, f.index.applyAsyncReplicationToLoadedShards(testCtx()))
	require.NoError(t, f.lazy.enableAsyncReplication(testCtx(), f.index.AsyncReplicationConfig()))
	require.NoError(t, f.lazy.disableAsyncReplication(testCtx()))
	require.False(t, f.lazy.hasActiveAsyncReplicationTargetOverrides())

	warm, outcome := f.index.warmupCandidate(f.name)
	require.False(t, warm)
	require.Equal(t, monitoring.WarmupSkippedAlreadyLoaded, outcome)

	prop := textProp("late", true)
	f.schemaClass.Properties = append(f.schemaClass.Properties, prop)
	require.NoError(t, f.index.addProperty(testCtx(), prop))
	require.False(t, f.lazy.isLoaded(), "a shard mid-teardown reads as unloaded")

	f.schemaClass.Properties = append(f.schemaClass.Properties,
		&models.Property{Name: "where", DataType: schema.DataTypeGeoCoordinates.PropString()})
	require.True(t, f.lazy.hasGeoIndexForProp("where"))
	require.False(t, f.lazy.hasGeoIndexForProp("name"))
}

func TestLazyLoadShard_OpsDuringAnUnloadTeardown(t *testing.T) {
	tests := []struct {
		name string
		op   func(t *testing.T, f *unloadFixture)
		// waitsIn: where the op waits out the teardown on the wrapper's mutex, as it reads the shard's files or shuts it.
		waitsIn      string
		closes       bool
		reloadBuilds string
	}{
		{name: "cold reads", op: coldReadsDuringATeardown, reloadBuilds: "late"},
		{name: "usage limit count of a shard read as loaded", op: func(t *testing.T, f *unloadFixture) {
			require.EqualValues(t, 1, f.index.db.loadedShardObjectCount(testCtx(), f.index, f.name, f.lazy))
		}},
		{name: "probe shard data", waitsIn: "(*LazyLoadShard).isLoadedAfterTeardown", op: func(t *testing.T, f *unloadFixture) {
			hasData, hosted, err := f.index.IncomingProbeShardData(testCtx(), f.name)
			require.NoError(t, err)
			require.True(t, hasData)
			require.True(t, hosted)
		}},
		{name: "beginClose", closes: true, op: func(t *testing.T, f *unloadFixture) { require.NoError(t, f.index.beginClose()) }},
		{name: "Index.Shutdown", waitsIn: "(*LazyLoadShard).Shutdown", closes: true, op: func(t *testing.T, f *unloadFixture) {
			require.NoError(t, f.index.Shutdown(testCtx()))
		}},
		{name: "drop", waitsIn: "(*LazyLoadShard).drop", closes: true, op: func(t *testing.T, f *unloadFixture) { require.NoError(t, f.index.drop()) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newUnloadFixture(t)
			id := f.put(t)
			release, done := unloadParkedInTeardown(t, f.lazy)
			returned := make(chan struct{})
			if tt.waitsIn == "" {
				tt.op(t, f)
				close(returned)
			} else {
				enterrors.GoWrapper(func() {
					defer close(returned)
					tt.op(t, f)
				}, f.index.logger)
				awaitGoroutines(1, parkedOnMutex, calledOn(tt.waitsIn, f.lazy))
			}
			f.index.closeLock.RLock()
			closed := f.index.closed
			f.index.closeLock.RUnlock()
			require.Equal(t, tt.closes, closed, "an index close never waits on the teardown's read")
			release()
			require.True(t, <-done)
			<-returned
			require.Nil(t, f.lazy.currentShard(), "nothing reloads the unloaded shard")
			if !tt.closes {
				require.True(t, f.exists(t, id))
			}
			if tt.reloadBuilds != "" {
				require.NotNil(t, f.lazy.currentShard().Store().Bucket(helpers.BucketFromPropNameLSM(tt.reloadBuilds)), "the reload builds the added property")
			}
		})
	}
}
