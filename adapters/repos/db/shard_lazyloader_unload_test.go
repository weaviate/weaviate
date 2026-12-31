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
	"encoding/binary"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/entities/additional"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

type fakeShardUnloader struct {
	registry   *LoadedShardRegistry
	onRegistry atomic.Pointer[func()]
	closes     atomic.Int64
	idle       atomic.Bool
}

func (f *fakeShardUnloader) Collecting() bool { return !f.idle.Load() }

func newFakeShardUnloader() *fakeShardUnloader {
	return &fakeShardUnloader{registry: NewLoadedShardRegistry()}
}

// Registry runs onRegistry once, inside TryUnload between its wrapper checks and tryShutdownIdle.
func (f *fakeShardUnloader) Registry() *LoadedShardRegistry {
	if fn := f.onRegistry.Swap(nil); fn != nil {
		(*fn)()
	}
	return f.registry
}

// hookedAllocChecker runs hook inside a load's memory check, which holds the wrapper's load mutex.
type hookedAllocChecker struct {
	memwatch.AllocChecker
	hook atomic.Pointer[func() error]
}

func (c *hookedAllocChecker) CheckMappingAndReserve(numberMappings int64, reservationTimeInS int) error {
	if fn := c.hook.Load(); fn != nil {
		if err := (*fn)(); err != nil {
			return err
		}
	}
	return c.AllocChecker.CheckMappingAndReserve(numberMappings, reservationTimeInS)
}

func (f *fakeShardUnloader) Close(context.Context) error { f.closes.Add(1); return nil }

func withShardUnloader(u ShardUnloader) func(*Config) {
	return func(c *Config) { c.ShardUnloader = u }
}

type unloadFixture struct {
	*addPropertyLazyFixture
	unloader *fakeShardUnloader
	loadHook *hookedAllocChecker
	name     string
	lazy     *LazyLoadShard
}

func newUnloadFixture(t *testing.T, opts ...func(*Config)) *unloadFixture {
	t.Helper()
	u := newFakeShardUnloader()
	f := newAddPropertyLazyFixture(t, "Unload", singleShardState(), append([]func(*Config){withShardUnloader(u)}, opts...)...)
	uf := &unloadFixture{addPropertyLazyFixture: f, unloader: u}
	for name, lazy := range f.coldShards(t) {
		uf.name, uf.lazy = name, lazy
	}
	uf.loadHook = &hookedAllocChecker{AllocChecker: uf.lazy.memMonitor}
	uf.lazy.memMonitor = uf.loadHook
	return uf
}

func (f *unloadFixture) put(t *testing.T) strfmt.UUID {
	t.Helper()
	obj := testObject(f.index.Config.ClassName.String())
	shard, release, err := f.index.GetShard(testCtx(), f.name)
	require.NoError(t, err)
	defer release()
	require.NoError(t, shard.PutObject(testCtx(), obj))
	return obj.ID()
}

func (f *unloadFixture) exists(t *testing.T, id strfmt.UUID) bool {
	t.Helper()
	shard, release, err := f.index.GetShard(testCtx(), f.name)
	require.NoError(t, err)
	defer release()
	ok, err := shard.Exists(testCtx(), id)
	require.NoError(t, err)
	return ok
}

func (f *unloadFixture) requireUnloaded(t *testing.T) {
	t.Helper()
	require.False(t, f.lazy.isLoaded())
	require.Same(t, f.lazy, f.index.shards.Load(f.name), "the wrapper stays in the shard map")
	require.Zero(t, f.unloader.registry.Loaded())
}

type movementFSM struct {
	replicationTypes.ReplicationFSMReader
	source, target bool
}

func (m movementFSM) HasActiveSourceReplicationForShard(string, string, string) bool { return m.source }

func (m movementFSM) HasActiveTargetReplicationForShard(string, string, string) bool { return m.target }

func (f *unloadFixture) setMovement(source, target bool) func() {
	prev := f.index.getReplicationFSMReader()
	f.index.SetReplicationFSMReader(movementFSM{ReplicationFSMReader: prev, source: source, target: target})
	return func() { f.index.SetReplicationFSMReader(prev) }
}

type failingShutdownVectorIndex struct{ VectorIndex }

func (f failingShutdownVectorIndex) Shutdown(ctx context.Context) error {
	return errors.Join(f.VectorIndex.Shutdown(ctx), errors.New("injected vector index shutdown failure"))
}

// flushingVectorIndex runs onFlush first in Flush, which of the shard's code only its teardown calls, once the shard is marked shut.
type flushingVectorIndex struct {
	VectorIndex
	onFlush func()
}

func (f flushingVectorIndex) Flush() error {
	f.onFlush()
	return f.VectorIndex.Flush()
}

func onTeardownFlush(t *testing.T, s *Shard, onFlush func()) {
	t.Helper()
	replaceLegacyVectorIndex(t, s, func(v VectorIndex) VectorIndex {
		return flushingVectorIndex{VectorIndex: v, onFlush: onFlush}
	})
}

func replaceLegacyVectorIndex(t *testing.T, s *Shard, wrap func(VectorIndex) VectorIndex) func() {
	t.Helper()
	slot, ok := s.vectors.get("")
	require.True(t, ok)
	orig := slot.index
	require.True(t, s.vectors.Replace("", wrap(orig)))
	return func() { s.vectors.Replace("", orig) }
}

func (f *unloadFixture) setReindexLookup(b ShardReindexActivityLookupBuilder) func() {
	f.index.db.SetShardReindexActivityLookup(b)
	return func() {
		f.index.db.SetShardReindexActivityLookup(nil)
		f.index.db.unloadGateOnce, f.index.db.unloadGate = sync.Once{}, nil
	}
}

func pauseFilledQueue(t *testing.T, each func(func(string, *VectorIndexQueue) error) error, fill func()) func() {
	var q *VectorIndexQueue
	require.NoError(t, each(func(_ string, vq *VectorIndexQueue) error { q = vq; return nil }))
	require.NotNil(t, q)
	require.NoError(t, q.Pause(testCtx()))
	fill()
	require.Positive(t, q.Size())
	return func() {
		q.Resume()
		require.Eventually(t, func() bool { return q.Size() == 0 }, 10*time.Second, 10*time.Millisecond)
	}
}

// returnsWithin runs fn on a goroutine and reports whether it returned within d; wait blocks until it has.
func returnsWithin(d time.Duration, fn func()) (returned bool, wait func()) {
	done := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(done)
		fn()
	}, logrus.New())
	select {
	case <-done:
		return true, func() {}
	case <-time.After(d):
		return false, func() { <-done }
	}
}

// stampAndReleaseInRegistry pins s and, inside TryUnload just before tryShutdownIdle, records an access under ctx and releases the pin.
func stampAndReleaseInRegistry(ctx context.Context) func(t *testing.T, f *unloadFixture, s *Shard) func() {
	return func(t *testing.T, f *unloadFixture, s *Shard) func() {
		require.Eventually(t, func() bool { return time.Since(accessClockEpoch) >= 3*time.Second }, 5*time.Second, 10*time.Millisecond)
		advanceAccessClock()
		release, err := s.preventShutdown()
		require.NoError(t, err)
		f.lazy.lastAccess.Store(0)
		hook := func() {
			f.index.recordShardAccess(ctx, f.lazy)
			release()
		}
		f.unloader.onRegistry.Store(&hook)
		return nil
	}
}

func tryUnloadPromptly(t *testing.T, l *LazyLoadShard, req UnloadRequest) bool {
	t.Helper()
	var unloaded bool
	returned, _ := returnsWithin(10*time.Second, func() { unloaded = l.TryUnload(testCtx(), req) })
	require.True(t, returned, "TryUnload blocked instead of refusing")
	return unloaded
}

func TestLazyLoadShard_TryUnloadClauses(t *testing.T) {
	tests := []struct {
		name  string
		req   UnloadRequest
		async bool
		arm   func(t *testing.T, f *unloadFixture, s *Shard) func()
		want  bool
	}{
		{name: "idle shard unloads", want: true},
		{name: "cold shard", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			return nil
		}},
		{name: "pinned", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			_, release, err := f.index.GetShard(testCtx(), f.name)
			require.NoError(t, err)
			return release
		}},
		{name: "pending shutdown", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			s.shutdownRequested.Store(true)
			return func() { s.shutdownRequested.Store(false) }
		}},
		{name: "drop in progress", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			s.dropRequested.Store(true)
			return func() { s.dropRequested.Store(false) }
		}},
		{name: "index closing", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			f.index.signalCloseRequested(errIndexShutdown)
			return nil
		}},
		{name: "close lock held for writing", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			f.index.closeLock.Lock()
			return f.index.closeLock.Unlock
		}},
		{name: "shutdown lock held for reading", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			s.shutdownLock.RLock()
			return s.shutdownLock.RUnlock
		}},
		{name: "create lock held", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			f.index.shardCreateLocks.RLock(f.name)
			return func() { f.index.shardCreateLocks.RUnlock(f.name) }
		}},
		{name: "wrapper mutex held", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() { return f.lazy.blockLoading() }},
		{name: "load waiter announced", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			f.lazy.loadWaiters.Add(1)
			return func() { f.lazy.loadWaiters.Add(-1) }
		}},
		{name: "load blocked", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			f.lazy.blockLoad(errors.New("blocked"))
			return f.lazy.clearLoadBlock
		}},
		{name: "wrapper replaced in the map", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			f.index.shards.Store(f.name, &LazyLoadShard{shardOpts: f.lazy.shardOpts})
			return func() { f.index.shards.Store(f.name, f.lazy) }
		}},
		{name: "recovering placeholder in the map", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			f.index.shards.Store(f.name, &RecoveringShard{LazyLoadShard: f.lazy})
			return func() { f.index.shards.Store(f.name, f.lazy) }
		}},
		{name: "not idle", req: UnloadRequest{IdleTTL: time.Hour}},
		{name: "request stamps before its pin is released", req: UnloadRequest{IdleTTL: time.Second}, arm: stampAndReleaseInRegistry(testCtx())},
		{name: "background work releases without a stamp", req: UnloadRequest{IdleTTL: time.Second}, arm: stampAndReleaseInRegistry(withBackgroundShardAccess(testCtx())), want: true},
		{name: "movement source", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() { return f.setMovement(true, false) }},
		{name: "movement target", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() { return f.setMovement(false, true) }},
		{name: "migration held unarmed", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			s.migrationMirrors.holdUnarmed([]*ShardReindexTaskGeneric{{}})
			return s.migrationMirrors.releaseHeld
		}},
		{name: "live reindex on the shard", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			return f.setReindexLookup(makeActivityBuilder(map[[2]string]bool{{f.index.Config.ClassName.String(), f.name}: true}))
		}},
		{name: "reindex task list unavailable", arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			return f.setReindexLookup(unreachableActivityBuilder)
		}},
		{name: "vector queue holds work", async: true, arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			return pauseFilledQueue(t, s.ForEachVectorQueue, func() {
				for _, obj := range createRandomObjects(rand.New(rand.NewSource(1)), f.index.Config.ClassName.String(), 20, 8) {
					require.NoError(t, s.PutObject(testCtx(), obj))
				}
			})
		}},
		{name: "geo queue holds work", async: true, arm: func(t *testing.T, f *unloadFixture, s *Shard) func() {
			prop := &models.Property{Name: "where", DataType: schema.DataTypeGeoCoordinates.PropString()}
			f.schemaClass.Properties = append(f.schemaClass.Properties, prop)
			require.NoError(t, f.index.addProperty(testCtx(), prop))
			return pauseFilledQueue(t, s.ForEachGeoQueue, func() {
				for i := range 20 {
					lat, lon := float32(i), float32(i)
					require.NoError(t, s.PutObject(testCtx(), &storobj.Object{MarshallerVersion: 1, Object: models.Object{
						ID: strfmt.UUID(uuid.NewString()), Class: f.index.Config.ClassName.String(),
						Properties: map[string]any{"where": &models.GeoCoordinates{Latitude: &lat, Longitude: &lon}},
					}}))
				}
			})
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newUnloadFixture(t, func(c *Config) { c.AsyncIndexingEnabled = tt.async })
			id := f.put(t)
			s := f.lazy.currentShard()
			before := time.Now()

			undo := func() {}
			if tt.arm != nil {
				if u := tt.arm(t, f, s); u != nil {
					undo = sync.OnceFunc(u)
				}
			}
			t.Cleanup(undo)
			cold := f.lazy.currentShard() == nil
			require.True(t, f.lazy.TryMarkUnloadPending())
			require.Equal(t, tt.want, tryUnloadPromptly(t, f.lazy, tt.req))
			require.False(t, f.lazy.UnloadPending(), "TryUnload clears the handoff claim")
			undo()

			switch {
			case tt.want || cold:
				f.requireUnloaded(t)
				require.True(t, s.shut.Load())
				require.False(t, s.shutdownRequested.Load(), "an unload never requests a shutdown")
				require.NoError(t, s.teardownError())
			case f.index.closeRequestedCause() != nil:
				require.Same(t, s, f.lazy.currentShard())
				return
			default:
				require.Same(t, s, f.lazy.currentShard(), "a refused unload leaves the shard loaded")
				require.False(t, s.shut.Load())
				require.EqualValues(t, 1, f.unloader.registry.Loaded())
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}), "the refusal lifts with its cause")
				f.requireUnloaded(t)
			}
			require.False(t, f.lazy.unloadedTime().Before(before))
			require.True(t, f.exists(t, id), "data survives the unload and the reload")
			require.NotSame(t, s, f.lazy.currentShard())
			require.EqualValues(t, 1, f.unloader.registry.Loaded())
			require.True(t, f.lazy.unloadedTime().IsZero(), "a reload clears it")
		})
	}
}

func setManualStatus(status storagestate.Status) func(t *testing.T, f *unloadFixture) {
	return func(t *testing.T, f *unloadFixture) {
		require.NoError(t, f.index.withShardForWrite(testCtx(), f.name, func(w shardWriter) error {
			return w.UpdateStatus(status.String(), statusReasonManualUpdate)
		}))
	}
}

func TestLazyLoadShard_ReloadAfterUnloadIsObservedOnce(t *testing.T) {
	f := newUnloadFixture(t)
	require.NotSame(t, monitoring.GetMetrics(), f.lazy.shardOpts.promMetrics)
	h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "reload_after_unload_test"})
	f.lazy.shardOpts.promMetrics.LazyShardReloadAfterUnload = h
	observed := func() uint64 {
		var m dto.Metric
		require.NoError(t, h.Write(&m))
		return m.GetHistogram().GetSampleCount()
	}
	load := func() error {
		_, release, err := f.index.GetShard(testCtx(), f.name)
		if err == nil {
			release()
		}
		return err
	}

	require.NoError(t, load())
	require.Zero(t, observed(), "a first load is no reload")
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	refused := errors.New("injected memory pressure")
	refuse := func() error { return refused }
	f.loadHook.hook.Store(&refuse)
	require.ErrorIs(t, load(), refused)
	require.NotZero(t, f.lazy.unloadedAt.Load(), "a refused load keeps the stamp for the next load")
	f.loadHook.hook.Store(nil)
	for want := uint64(1); want <= 3; want++ {
		require.NoError(t, load())
		require.NoError(t, load())
		require.Equal(t, want, observed(), "each reload is observed once, a pin of a loaded shard never")
		require.Zero(t, f.lazy.unloadedAt.Load())
		require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	}
}

// TestLazyLoadShard_ZeroCounterBehindDisk pins a tenant whose counter an older
// binary left at zero: the on-demand reload must not hand out the doc IDs its
// objects hold.
func TestLazyLoadShard_ZeroCounterBehindDisk(t *testing.T) {
	f := newUnloadFixture(t)
	var ids []strfmt.UUID
	for range 3 {
		ids = append(ids, f.put(t))
	}
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	counterPath := filepath.Join(shardPath(f.index.path(), f.name), "indexcount")
	require.NoError(t, os.WriteFile(counterPath, binary.LittleEndian.AppendUint64(nil, 0), 0o644))

	for range 3 {
		ids = append(ids, f.put(t))
	}
	shard, release, err := f.index.GetShard(testCtx(), f.name)
	require.NoError(t, err)
	defer release()
	holders := map[uint64]strfmt.UUID{}
	for _, id := range ids {
		obj, err := shard.ObjectByID(testCtx(), id, nil, additional.Properties{})
		require.NoError(t, err)
		require.NotNil(t, obj)
		require.NotContains(t, holders, obj.DocID, "doc ID %d held by %s and %s", obj.DocID, holders[obj.DocID], id)
		holders[obj.DocID] = id
	}
}

func TestLazyLoadShard_TryUnloadReleasesAdmissionBeforeTheStatusRead(t *testing.T) {
	f := newUnloadFixture(t)
	f.put(t)
	s := f.lazy.currentShard()
	s.statusLock.Lock()
	unlock := sync.OnceFunc(s.statusLock.Unlock)
	t.Cleanup(unlock)

	done := make(chan bool, 1)
	enterrors.GoWrapper(func() { done <- f.lazy.TryUnload(testCtx(), UnloadRequest{}) }, f.index.logger)

	awaitState(func() bool {
		return f.lazy.unloadPhase.Load() == unloadPhaseTearing && f.index.shardCreateLocks.TryLock(f.name)
	})
	f.index.shardCreateLocks.Unlock(f.name)
	unlock()
	require.True(t, <-done)
	f.requireUnloaded(t)
}

func TestTryShutdownIdleChecksInUseBeforeIdle(t *testing.T) {
	f := newUnloadFixture(t)
	f.put(t)
	s := f.lazy.currentShard()
	release, err := s.preventShutdown()
	require.NoError(t, err)
	for _, pinned := range []bool{true, false} {
		if !pinned {
			release()
		}
		ran := false
		unloaded, err := s.tryShutdownIdle(testCtx(), func() bool { ran = true; return false }, nil, nil)
		require.NoError(t, err)
		require.False(t, unloaded)
		require.Equal(t, !pinned, ran, "the idle check runs only once the in-use check passed")
		require.False(t, s.shut.Load())
	}
}

// The count saved for a shard the disk cannot count exactly must not be unknown,
// which usage limits read as none, nor lowered by bare tombstones.
func TestCountBeforeTeardownOverUnreadableSegment(t *testing.T) {
	const class = "UnloadCountOverUnreadable"
	f := newAddPropertyLazyFixture(t, class, singleShardState())
	for name, shard := range f.coldShards(t) {
		live := liveObjectsOverUnreadableSegment(t, f, name, shard, class)
		objects := shard.Store().Bucket(helpers.ObjectsBucketLSM)
		for range live {
			key, err := uuid.New().MarshalBinary()
			require.NoError(t, err)
			require.NoError(t, objects.Delete(key, lsmkv.WithSecondaryKey(0, make([]byte, 8))))
		}
		require.EqualValues(t, len(live), shard.countBeforeTeardown(testCtx(), shard.liveShard()))
	}
}
