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
	stderrors "errors"
	"fmt"
	"maps"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/propertyspecific"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
)

// panickingFlushVectorIndex panics on its first Flush, which a teardown runs after the shut mark.
type panickingFlushVectorIndex struct {
	VectorIndex
	fired *atomic.Bool
}

func (p panickingFlushVectorIndex) Flush() error {
	if p.fired.CompareAndSwap(false, true) {
		panic("injected teardown panic")
	}
	return p.VectorIndex.Flush()
}

func armTeardownFlushPanic(t *testing.T, s *Shard) {
	t.Helper()
	fired := new(atomic.Bool)
	replaceLegacyVectorIndex(t, s, func(v VectorIndex) VectorIndex { return panickingFlushVectorIndex{VectorIndex: v, fired: fired} })
}

const panickingGeoProp = "panickingGeo"

// armTeardownGeoPanic adds a geo entry without an index, whose flush panics while the teardown holds propertyIndicesLock.
func armTeardownGeoPanic(t *testing.T, s *Shard) {
	t.Helper()
	s.propertyIndicesLock.Lock()
	defer s.propertyIndicesLock.Unlock()
	if s.propertyIndices == nil {
		s.propertyIndices = propertyspecific.Indices{}
	}
	s.propertyIndices[panickingGeoProp] = propertyspecific.Index{Name: panickingGeoProp, Type: schema.DataTypeGeoCoordinates}
}

// armAsyncReplicationStopPanic plants a hash tree whose cancel func panics while the stop holds asyncReplicationRWMux.
func armAsyncReplicationStopPanic(t *testing.T, s *Shard, panics func() bool) {
	t.Helper()
	ht, err := hashtree.NewHashTree(4)
	require.NoError(t, err)
	s.asyncReplicationRWMux.Lock()
	defer s.asyncReplicationRWMux.Unlock()
	s.hashtree = ht
	s.asyncReplicationCancelFunc = func() {
		if panics() {
			panic("injected async replication stop panic")
		}
	}
}

func armTeardownAsyncReplicationPanic(t *testing.T, s *Shard) {
	t.Helper()
	fired := new(atomic.Bool)
	armAsyncReplicationStopPanic(t, s, func() bool { return fired.CompareAndSwap(false, true) })
}

// disarmTeardownPanic checks the panic left no shard lock held and removes the geo entry armTeardownGeoPanic added.
func disarmTeardownPanic(t *testing.T, s *Shard) {
	t.Helper()
	require.True(t, s.asyncReplicationRWMux.TryLock(), "the panic left asyncReplicationRWMux held")
	s.asyncReplicationRWMux.Unlock()
	require.True(t, s.propertyIndicesLock.TryLock(), "the teardown panic left propertyIndicesLock held")
	defer s.propertyIndicesLock.Unlock()
	delete(s.propertyIndices, panickingGeoProp)
}

var teardownPanicPoints = []struct {
	name      string
	arm       func(t *testing.T, s *Shard)
	closeTorn func(t *testing.T, s *Shard)
}{
	{name: "vector index flush", arm: armTeardownFlushPanic, closeTorn: closeTornShard},
	{name: "geo index shutdown", arm: armTeardownGeoPanic, closeTorn: closeTornShard},
	{name: "async replication stop", arm: armTeardownAsyncReplicationPanic, closeTorn: closeTornShardWithQueues},
}

func runPanicked(fn func() error) (panicked bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
		}
	}()
	return false, fn()
}

func coldUpdate(name string) []*schemaUC.UpdateTenantPayload {
	return []*schemaUC.UpdateTenantPayload{{Name: name, Status: models.TenantActivityStatusCOLD}}
}

func hotUpdate(name string) []*schemaUC.UpdateTenantPayload {
	return []*schemaUC.UpdateTenantPayload{{Name: name, Status: models.TenantActivityStatusHOT}}
}

// pinAndRequestShutdown leaves s pinned with its shutdown requested, so release runs the teardown.
func pinAndRequestShutdown(t *testing.T, idx *Index, name string, shutdown func(context.Context) error) (release func()) {
	t.Helper()
	_, release, err := idx.GetShard(testCtx(), name)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(testCtx())
	cancel()
	require.Error(t, shutdown(ctx))
	return release
}

// closeTornShard closes what a teardown that panicked at the vector index flush left open.
func closeTornShard(t *testing.T, s *Shard) {
	t.Helper()
	require.NoError(t, s.ForEachVectorIndex(func(_ string, v VectorIndex) error { return v.Shutdown(testCtx()) }))
	require.NoError(t, s.store.Shutdown(testCtx()))
	require.NoError(t, s.counter.Close())
	require.NoError(t, s.metadataDB.Close())
}

// closeTornShardWithQueues closes what a teardown that panicked before closing the queues left open.
func closeTornShardWithQueues(t *testing.T, s *Shard) {
	t.Helper()
	require.NoError(t, s.ForEachVectorQueue(func(_ string, q *VectorIndexQueue) error { return q.Close(testCtx()) }))
	require.NoError(t, s.ForEachGeoQueue(func(_ string, q *VectorIndexQueue) error { return q.Close(testCtx()) }))
	closeTornShard(t, s)
}

// closeDroppedShard closes what a drop that panicked at the vector index drop left open.
func closeDroppedShard(t *testing.T, s *Shard) {
	t.Helper()
	require.NoError(t, s.ForEachVectorIndex(func(_ string, v VectorIndex) error { return v.Shutdown(testCtx()) }))
	require.NoError(t, s.counter.Close())
}

// closeDroppedShardWithQueues closes what a drop that panicked before dropping the queues left open.
func closeDroppedShardWithQueues(t *testing.T, s *Shard) {
	t.Helper()
	require.NoError(t, s.ForEachVectorQueue(func(_ string, q *VectorIndexQueue) error { return q.Close(testCtx()) }))
	require.NoError(t, s.ForEachGeoQueue(func(_ string, q *VectorIndexQueue) error { return q.Close(testCtx()) }))
	closeDroppedShard(t, s)
}

type teardownGauges struct {
	legacy  shardGauges
	labeled map[monitoring.ShardRegistration]shardGauges
}

func readLabeledShardGauges(m *monitoring.PrometheusMetrics, reg monitoring.ShardRegistration) shardGauges {
	read := func(state monitoring.ShardState) float64 {
		return testutil.ToFloat64(m.Shards.WithLabelValues(string(state), string(reg)))
	}
	return shardGauges{
		loaded:    read(monitoring.ShardStateLoaded),
		loading:   read(monitoring.ShardStateLoading),
		unloaded:  read(monitoring.ShardStateUnloaded),
		unloading: read(monitoring.ShardStateUnloading),
	}
}

func readShardGauges(m *monitoring.PrometheusMetrics) teardownGauges {
	return teardownGauges{
		legacy: shardGauges{
			loaded:    testutil.ToFloat64(m.ShardsLoaded),
			loading:   testutil.ToFloat64(m.ShardsLoading),
			unloaded:  testutil.ToFloat64(m.ShardsUnloaded),
			unloading: testutil.ToFloat64(m.ShardsUnloading),
		},
		labeled: map[monitoring.ShardRegistration]shardGauges{
			monitoring.ShardRegistrationEager: readLabeledShardGauges(m, monitoring.ShardRegistrationEager),
			monitoring.ShardRegistrationLazy:  readLabeledShardGauges(m, monitoring.ShardRegistrationLazy),
		},
	}
}

func movedGauges(g teardownGauges, reg monitoring.ShardRegistration, loaded, unloaded float64) teardownGauges {
	move := func(sg shardGauges) shardGauges {
		sg.loaded += loaded
		sg.unloaded += unloaded
		return sg
	}
	labeled := maps.Clone(g.labeled)
	labeled[reg] = move(labeled[reg])
	return teardownGauges{legacy: move(g.legacy), labeled: labeled}
}

func captureIndexLogs(t *testing.T, idx *Index) *logrustest.Hook {
	t.Helper()
	switch l := idx.logger.(type) {
	case *logrus.Logger:
		return logrustest.NewLocal(l)
	case *logrus.Entry:
		return logrustest.NewLocal(l.Logger)
	default:
		require.Failf(t, "unexpected index logger", "%T", idx.logger)
		return nil
	}
}

func requireTeardownPanicReported(t *testing.T, logs *logrustest.Hook, s *Shard, status func() storagestate.Status) {
	t.Helper()
	require.Equal(t, storagestate.StatusShutdown, status())
	for _, e := range logs.AllEntries() {
		if e.Level == logrus.ErrorLevel && e.Data["shard"] == s.ID() && strings.Contains(e.Message, "teardown panicked") {
			return
		}
	}
	require.Failf(t, "no error log names the torn shard", "shard %q", s.ID())
}

func requireCycleCallbacksInactive(t *testing.T, s *Shard) {
	t.Helper()
	cb := s.cycleCallbacks
	require.False(t, cb.compactionCallbacksCtrl.IsActive())
	require.False(t, cb.compactionAuxCallbacksCtrl.IsActive())
	require.False(t, cb.flushCallbacksCtrl.IsActive())
	require.False(t, cb.vectorCombinedCallbacksCtrl.IsActive())
	require.False(t, cb.geoPropsCombinedCallbacksCtrl.IsActive())
}

func requireReopensWithObject(t *testing.T, idx *Index, id strfmt.UUID) {
	t.Helper()
	sg, ok := idx.getSchema.(*fakeSchemaGetter)
	require.True(t, ok)
	state := sg.CopyShardingState(idx.Config.ClassName.String())
	f := newAddPropertyLazyFixture(t, idx.Config.ClassName.String(), state, func(c *Config) { c.RootPath = idx.Config.RootPath })
	var name string
	f.index.shards.Range(func(n string, _ ShardLike) error { name = n; return nil })
	shard, release, err := f.index.GetShard(testCtx(), name)
	require.NoError(t, err)
	defer release()
	exists, err := shard.Exists(testCtx(), id)
	require.NoError(t, err)
	require.True(t, exists)
}

func TestLazyLoadShard_TeardownPanicNeverReCreatesTheShardOverItsOpenFiles(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	tests := []struct {
		name      string
		teardown  func(t *testing.T, f *unloadFixture) error
		wantPanic bool
		wantErr   string
	}{
		{name: "idle unload", wantPanic: true, teardown: func(t *testing.T, f *unloadFixture) error {
			f.lazy.TryUnload(testCtx(), UnloadRequest{})
			return nil
		}},
		{name: "shutdown", wantPanic: true, teardown: func(t *testing.T, f *unloadFixture) error {
			return f.lazy.Shutdown(testCtx())
		}},
		{name: "deferred shutdown on the last release", wantPanic: true, teardown: func(t *testing.T, f *unloadFixture) error {
			pinAndRequestShutdown(t, f.index, f.name, f.lazy.Shutdown)()
			return nil
		}},
		{name: "COLD apply", wantErr: "panic occurred", teardown: func(t *testing.T, f *unloadFixture) error {
			return f.migrator.UpdateTenants(testCtx(), f.schemaClass, coldUpdate(f.name), false)
		}},
		{name: "suspend unload", wantPanic: true, teardown: func(t *testing.T, f *unloadFixture) error {
			_, err := f.index.UnloadLocalShard(testCtx(), f.name)
			return err
		}},
		{name: "replica reinit", wantPanic: true, teardown: func(t *testing.T, f *unloadFixture) error {
			return f.index.IncomingReinitShard(testCtx(), f.name)
		}},
		{name: "migrator shard shutdown", wantPanic: true, teardown: func(t *testing.T, f *unloadFixture) error {
			return f.migrator.ShutdownShard(testCtx(), f.schemaClass.Class, f.name)
		}},
	}
	for _, point := range teardownPanicPoints {
		for _, tt := range tests {
			t.Run(point.name+"/"+tt.name, func(t *testing.T) {
				f := newUnloadFixture(t)
				id := f.put(t)
				s := f.lazy.currentShard()
				metrics := s.metrics.baseMetrics
				require.NotNil(t, metrics)
				before := readShardGauges(metrics)
				logs := captureIndexLogs(t, f.index)
				point.arm(t, s)

				panicked, err := runPanicked(func() error { return tt.teardown(t, f) })
				require.Equal(t, tt.wantPanic, panicked)
				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr)
				}
				disarmTeardownPanic(t, s)
				require.Equal(t, movedGauges(before, s.registration, -1, 1), readShardGauges(metrics))
				requireTeardownPanicReported(t, logs, s, f.lazy.GetStatus)

				_, release, err := f.index.GetShard(testCtx(), f.name)
				release()
				require.ErrorIs(t, err, errAlreadyShutdown)
				_, release, err = f.index.getOrInitShard(testCtx(), f.name)
				release()
				require.ErrorContains(t, err, "teardown panicked")
				require.ErrorContains(t, f.migrator.UpdateTenants(testCtx(), f.schemaClass, hotUpdate(f.name), false), "teardown panicked")
				require.Same(t, f.lazy, f.index.shards.Load(f.name))
				require.Same(t, s, f.lazy.currentShard())
				require.Zero(t, f.unloader.registry.Loaded())
				require.ErrorIs(t, f.lazy.Shutdown(testCtx()), errTeardownFailed)
				require.ErrorContains(t, f.lazy.Shutdown(testCtx()), "teardown panicked")

				point.closeTorn(t, s)
				requireReopensWithObject(t, f.index, id)
			})
		}
	}
}

func TestLazyLoadShard_TeardownPanicThenIndexShutdownKeepsTheTornShard(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	for _, point := range teardownPanicPoints {
		t.Run(point.name, func(t *testing.T) {
			f := newUnloadFixture(t)
			f.put(t)
			s := f.lazy.currentShard()
			point.arm(t, s)
			t.Cleanup(func() { point.closeTorn(t, s) })

			require.ErrorContains(t, f.index.Shutdown(testCtx()), "panic occurred")
			disarmTeardownPanic(t, s)
			require.Same(t, f.lazy, f.index.shards.Load(f.name))
			require.Same(t, s, f.lazy.currentShard())
			require.Zero(t, f.unloader.registry.Loaded())
			_, release, err := f.index.getOrInitShard(testCtx(), f.name)
			release()
			require.ErrorIs(t, err, errAlreadyShutdown)
			require.ErrorContains(t, s.teardownError(), "teardown panicked")
		})
	}
}

func TestLazyLoadShard_TeardownPanicThenDropRemovesTheShard(t *testing.T) {
	tests := []struct {
		name string
		drop func(t *testing.T, f *unloadFixture) error
	}{
		{name: "tenant delete", drop: func(t *testing.T, f *unloadFixture) error {
			return f.migrator.DeleteTenants(testCtx(), f.schemaClass.Class, []*models.Tenant{{Name: f.name}})
		}},
		{name: "drop local shard", drop: func(t *testing.T, f *unloadFixture) error {
			return f.index.DropLocalShard(f.name)
		}},
	}
	for _, point := range teardownPanicPoints {
		for _, tt := range tests {
			t.Run(point.name+"/"+tt.name, func(t *testing.T) {
				f := newUnloadFixture(t)
				id := f.put(t)
				s := f.lazy.currentShard()
				metrics := s.metrics.baseMetrics
				require.NotNil(t, metrics)
				before := readShardGauges(metrics)
				point.arm(t, s)
				panicked, err := runPanicked(func() error { return f.lazy.Shutdown(testCtx()) })
				require.True(t, panicked)
				require.NoError(t, err)
				disarmTeardownPanic(t, s)
				require.Equal(t, movedGauges(before, s.registration, -1, 1), readShardGauges(metrics))

				require.NoError(t, tt.drop(t, f))
				require.Equal(t, movedGauges(before, s.registration, -1, 0), readShardGauges(metrics))
				require.Nil(t, f.index.shards.Load(f.name))
				_, err = os.Stat(shardPath(f.index.path(), f.name))
				require.ErrorIs(t, err, os.ErrNotExist)

				shard, release, err := f.index.getOrInitShard(testCtx(), f.name)
				require.NoError(t, err)
				defer release()
				ok, err := shard.Exists(testCtx(), id)
				require.NoError(t, err)
				require.False(t, ok)
			})
		}
	}
}

func TestShard_TeardownPanicAtTheShutMarkSettlesTheGauges(t *testing.T) {
	f := newUnloadFixture(t)
	f.put(t)
	s := f.lazy.currentShard()
	metrics := s.metrics.baseMetrics
	require.NotNil(t, metrics)
	before := readShardGauges(metrics)
	logs := captureIndexLogs(t, f.index)

	panicked, err := runPanicked(func() error {
		_, err := s.tryShutdownIdle(testCtx(), func() bool { return true }, nil, func() { panic("injected panic at the shut mark") })
		return err
	})
	require.True(t, panicked)
	require.NoError(t, err)
	require.ErrorContains(t, s.teardownError(), "teardown panicked")
	requireTeardownPanicReported(t, logs, s, f.lazy.GetStatus)
	require.Equal(t, movedGauges(before, s.registration, -1, 1), readShardGauges(metrics))

	require.NoError(t, f.index.DropLocalShard(f.name))
	require.Equal(t, movedGauges(before, s.registration, -1, 0), readShardGauges(metrics))
}

func TestLazyLoadShard_TeardownPanicThenIndexDropRemovesTheIndex(t *testing.T) {
	for _, point := range teardownPanicPoints {
		t.Run(point.name, func(t *testing.T) {
			f := newUnloadFixture(t)
			f.put(t)
			s := f.lazy.currentShard()
			metrics := s.metrics.baseMetrics
			require.NotNil(t, metrics)
			before := readShardGauges(metrics)
			point.arm(t, s)
			panicked, err := runPanicked(func() error { return f.lazy.Shutdown(testCtx()) })
			require.True(t, panicked)
			require.NoError(t, err)
			disarmTeardownPanic(t, s)

			require.NoError(t, f.index.drop())
			require.Equal(t, movedGauges(before, s.registration, -1, 0), readShardGauges(metrics))
			_, err = os.Stat(shardPath(f.index.path(), f.name))
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}

type eagerShardFixture struct {
	migrator *Migrator
	index    *Index
	class    *models.Class
	name     string
	shard    *Shard
	id       strfmt.UUID
}

func newEagerShardFixture(t *testing.T) *eagerShardFixture {
	t.Helper()
	repo, migrator, schemaGetter, _ := newLazyLoadRepoWithConfig(t, singleShardState(), false, -1)
	t.Cleanup(func() {
		if err := repo.Shutdown(context.Background()); err != nil {
			t.Logf("repo shutdown: %v", err)
		}
	})
	class := newClassWithWarmProp("EagerTeardown")
	require.NoError(t, migrator.AddClass(testCtx(), class))
	schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}}
	f := &eagerShardFixture{migrator: migrator, class: class, index: repo.GetIndex(testCtx(), schema.ClassName(class.Class))}
	require.NotNil(t, f.index)
	f.index.shards.Range(func(name string, s ShardLike) error {
		shard, ok := s.(*Shard)
		require.True(t, ok)
		f.name, f.shard = name, shard
		return nil
	})
	require.NotNil(t, f.shard)
	obj := testObject(class.Class)
	require.NoError(t, f.shard.PutObject(testCtx(), obj))
	f.id = obj.ID()
	return f
}

func TestShard_TeardownPanicNeverReCreatesTheShardOverItsOpenFiles(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	tests := []struct {
		name      string
		teardown  func(t *testing.T, f *eagerShardFixture) error
		wantPanic bool
		wantErr   string
	}{
		{name: "shutdown", wantPanic: true, teardown: func(t *testing.T, f *eagerShardFixture) error {
			return f.shard.Shutdown(testCtx())
		}},
		{name: "deferred shutdown on the last release", wantPanic: true, teardown: func(t *testing.T, f *eagerShardFixture) error {
			pinAndRequestShutdown(t, f.index, f.name, f.shard.Shutdown)()
			return nil
		}},
		{name: "COLD apply", wantErr: "panic occurred", teardown: func(t *testing.T, f *eagerShardFixture) error {
			return f.migrator.UpdateTenants(testCtx(), f.class, coldUpdate(f.name), false)
		}},
		{name: "suspend unload", wantPanic: true, teardown: func(t *testing.T, f *eagerShardFixture) error {
			_, err := f.index.UnloadLocalShard(testCtx(), f.name)
			return err
		}},
		{name: "replica reinit", wantPanic: true, teardown: func(t *testing.T, f *eagerShardFixture) error {
			return f.index.IncomingReinitShard(testCtx(), f.name)
		}},
		{name: "migrator shard shutdown", wantPanic: true, teardown: func(t *testing.T, f *eagerShardFixture) error {
			return f.migrator.ShutdownShard(testCtx(), f.class.Class, f.name)
		}},
	}
	for _, point := range teardownPanicPoints {
		for _, tt := range tests {
			t.Run(point.name+"/"+tt.name, func(t *testing.T) {
				f := newEagerShardFixture(t)
				metrics := f.shard.metrics.baseMetrics
				require.NotNil(t, metrics)
				before := readShardGauges(metrics)
				logs := captureIndexLogs(t, f.index)
				point.arm(t, f.shard)
				t.Cleanup(func() { point.closeTorn(t, f.shard) })

				panicked, err := runPanicked(func() error { return tt.teardown(t, f) })
				require.Equal(t, tt.wantPanic, panicked)
				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr)
				}
				disarmTeardownPanic(t, f.shard)
				require.Equal(t, movedGauges(before, f.shard.registration, -1, 1), readShardGauges(metrics))
				requireTeardownPanicReported(t, logs, f.shard, f.shard.GetStatus)

				_, release, err := f.index.GetShard(testCtx(), f.name)
				release()
				require.ErrorIs(t, err, errAlreadyShutdown)
				_, release, err = f.index.getOrInitShard(testCtx(), f.name)
				release()
				require.ErrorContains(t, err, "teardown panicked")
				require.ErrorContains(t, f.migrator.UpdateTenants(testCtx(), f.class, hotUpdate(f.name), false), "teardown panicked")
				require.Same(t, f.shard, f.index.shards.Load(f.name))
				require.ErrorIs(t, f.shard.Shutdown(testCtx()), errTeardownFailed)
			})
		}
	}
}

func TestShard_TeardownPanicThenIndexShutdownKeepsTheTornShard(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	for _, point := range teardownPanicPoints {
		t.Run(point.name, func(t *testing.T) {
			f := newEagerShardFixture(t)
			metrics := f.shard.metrics.baseMetrics
			require.NotNil(t, metrics)
			before := readShardGauges(metrics)
			point.arm(t, f.shard)
			t.Cleanup(func() { point.closeTorn(t, f.shard) })

			require.ErrorContains(t, f.index.Shutdown(testCtx()), "panic occurred")
			disarmTeardownPanic(t, f.shard)
			require.Same(t, f.shard, f.index.shards.Load(f.name))
			require.Equal(t, movedGauges(before, f.shard.registration, -1, 1), readShardGauges(metrics))
			_, release, err := f.index.getOrInitShard(testCtx(), f.name)
			release()
			require.ErrorIs(t, err, errAlreadyShutdown)
			require.ErrorContains(t, f.shard.teardownError(), "teardown panicked")
		})
	}
}

type panickingDropVectorIndex struct{ VectorIndex }

func (panickingDropVectorIndex) Drop(context.Context) error { panic("injected drop panic") }

func TestUpdateTenants_ReportsARecoveredPanic(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	tests := []struct {
		name   string
		arm    func(t *testing.T, f *unloadFixture)
		status string
		apply  func(m *Migrator) func(context.Context, *models.Class, []*schemaUC.UpdateTenantPayload) error
	}{
		{name: "HOT", status: models.TenantActivityStatusHOT, arm: func(t *testing.T, f *unloadFixture) {
			load := func() error { panic("injected load panic") }
			f.loadHook.hook.Store(&load)
		}, apply: func(m *Migrator) func(context.Context, *models.Class, []*schemaUC.UpdateTenantPayload) error {
			return m.UpdateTenantsForProcess
		}},
		{name: "COLD", status: models.TenantActivityStatusCOLD, arm: func(t *testing.T, f *unloadFixture) {
			f.put(t)
			s := f.lazy.currentShard()
			armTeardownFlushPanic(t, s)
			t.Cleanup(func() { closeTornShard(t, s) })
		}},
		{name: "FROZEN", status: models.TenantActivityStatusFROZEN, arm: func(t *testing.T, f *unloadFixture) {
			f.migrator.cluster = noopProcessor{}
			f.put(t)
			s := f.lazy.currentShard()
			replaceLegacyVectorIndex(t, s, func(v VectorIndex) VectorIndex { return panickingDropVectorIndex{v} })
			t.Cleanup(func() { closeDroppedShard(t, s) })
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newUnloadFixture(t)
			tt.arm(t, f)
			update := []*schemaUC.UpdateTenantPayload{{Name: f.name, Status: tt.status}}
			apply := func(ctx context.Context, c *models.Class, u []*schemaUC.UpdateTenantPayload) error {
				return f.migrator.UpdateTenants(ctx, c, u, false)
			}
			if tt.apply != nil {
				apply = tt.apply(f.migrator)
			}
			require.ErrorContains(t, apply(testCtx(), f.schemaClass, update), "panic occurred")
		})
	}
}

// stickyPanicVectorIndex panics on every Flush and Drop, so a drop after the teardown panic hits it again.
type stickyPanicVectorIndex struct{ VectorIndex }

func (stickyPanicVectorIndex) Flush() error { panic("injected teardown panic") }

func (stickyPanicVectorIndex) Drop(context.Context) error { panic("injected drop panic") }

var stickyPanicPoints = []struct {
	name         string
	arm          func(t *testing.T, s *Shard)
	closeDropped func(t *testing.T, s *Shard)
}{
	{
		name: "vector index flush and drop",
		arm: func(t *testing.T, s *Shard) {
			replaceLegacyVectorIndex(t, s, func(v VectorIndex) VectorIndex { return stickyPanicVectorIndex{v} })
		},
		closeDropped: closeDroppedShard,
	},
	{
		name:         "geo index shutdown and drop",
		arm:          armTeardownGeoPanic,
		closeDropped: func(*testing.T, *Shard) {},
	},
	{
		name: "async replication stop panics on every call",
		arm: func(t *testing.T, s *Shard) {
			armAsyncReplicationStopPanic(t, s, func() bool { return true })
		},
		closeDropped: closeDroppedShardWithQueues,
	},
}

type dropTarget struct {
	migrator *Migrator
	index    *Index
	class    *models.Class
	name     string
	shard    *Shard
	id       strfmt.UUID
}

func TestShard_DropWhosePanicRepeatsRemovesTheShardDir(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	fixtures := []struct {
		name string
		new  func(t *testing.T) dropTarget
	}{
		{name: "lazy", new: func(t *testing.T) dropTarget {
			f := newUnloadFixture(t)
			id := f.put(t)
			return dropTarget{migrator: f.migrator, index: f.index, class: f.schemaClass, name: f.name, shard: f.lazy.currentShard(), id: id}
		}},
		{name: "eager", new: func(t *testing.T) dropTarget {
			f := newEagerShardFixture(t)
			return dropTarget{migrator: f.migrator, index: f.index, class: f.class, name: f.name, shard: f.shard, id: f.id}
		}},
	}
	before := []struct {
		name     string
		teardown func(t *testing.T, d dropTarget)
	}{
		{name: "never torn", teardown: func(*testing.T, dropTarget) {}},
		{name: "torn by a COLD apply", teardown: func(t *testing.T, d dropTarget) {
			require.ErrorContains(t, d.migrator.UpdateTenants(testCtx(), d.class, coldUpdate(d.name), false), "panic occurred")
			require.ErrorContains(t, d.shard.teardownError(), "teardown panicked")
		}},
	}
	drops := []struct {
		name     string
		drop     func(d dropTarget) error
		recreate bool
	}{
		{name: "tenant delete", recreate: true, drop: func(d dropTarget) error {
			return d.migrator.DeleteTenants(testCtx(), d.class.Class, []*models.Tenant{{Name: d.name}})
		}},
		{name: "drop local shard", recreate: true, drop: func(d dropTarget) error {
			return d.index.DropLocalShard(d.name)
		}},
		{name: "FROZEN apply", recreate: true, drop: func(d dropTarget) error {
			d.migrator.cluster = noopProcessor{}
			return d.migrator.UpdateTenants(testCtx(), d.class, []*schemaUC.UpdateTenantPayload{{Name: d.name, Status: models.TenantActivityStatusFROZEN}}, false)
		}},
		{name: "index drop", drop: func(d dropTarget) error {
			return d.index.drop()
		}},
	}
	for _, fx := range fixtures {
		for _, point := range stickyPanicPoints {
			for _, b := range before {
				for _, dr := range drops {
					t.Run(fx.name+"/"+point.name+"/"+b.name+"/"+dr.name, func(t *testing.T) {
						d := fx.new(t)
						metrics := d.shard.metrics.baseMetrics
						require.NotNil(t, metrics)
						gauges := readShardGauges(metrics)
						point.arm(t, d.shard)
						t.Cleanup(func() { point.closeDropped(t, d.shard) })
						b.teardown(t, d)

						require.ErrorContains(t, dr.drop(d), "panic occurred")
						disarmTeardownPanic(t, d.shard)
						requireCycleCallbacksInactive(t, d.shard)
						require.Nil(t, d.index.shards.Load(d.name))
						require.Equal(t, movedGauges(gauges, d.shard.registration, -1, 0), readShardGauges(metrics))
						_, err := os.Stat(shardPath(d.index.path(), d.name))
						require.ErrorIs(t, err, os.ErrNotExist)
						if !dr.recreate {
							return
						}

						shard, release, err := d.index.getOrInitShard(testCtx(), d.name)
						require.NoError(t, err)
						defer release()
						ok, err := shard.Exists(testCtx(), d.id)
						require.NoError(t, err)
						require.False(t, ok)
					})
				}
			}
		}
	}
}

// conflictingShardMetrics makes NewMetrics fail for l: its registry already holds a counter NewMetrics registers, with other help.
func conflictingShardMetrics(t *testing.T, l *LazyLoadShard) {
	t.Helper()
	reg := prometheus.NewRegistry()
	require.NoError(t, reg.Register(prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "weaviate",
		Name:      "async_replication_hashtree_init_count",
		Help:      "conflicting help",
	})))
	pm := *l.shardOpts.promMetrics
	pm.Registerer = reg
	l.shardOpts.promMetrics = &pm
}

func TestLazyLoadShard_FailedDropOfAnUnloadedShardRemovesTheShardDir(t *testing.T) {
	drops := []struct {
		name string
		drop func(f *unloadFixture) error
	}{
		{name: "tenant delete", drop: func(f *unloadFixture) error {
			return f.migrator.DeleteTenants(testCtx(), f.schemaClass.Class, []*models.Tenant{{Name: f.name}})
		}},
		{name: "drop local shard", drop: func(f *unloadFixture) error {
			return f.index.DropLocalShard(f.name)
		}},
		{name: "FROZEN apply", drop: func(f *unloadFixture) error {
			f.migrator.cluster = noopProcessor{}
			return f.migrator.UpdateTenants(testCtx(), f.schemaClass, []*schemaUC.UpdateTenantPayload{{Name: f.name, Status: models.TenantActivityStatusFROZEN}}, false)
		}},
	}
	for _, dr := range drops {
		t.Run(dr.name, func(t *testing.T) {
			f := newUnloadFixture(t)
			id := f.put(t)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			require.False(t, f.lazy.isLoaded())
			conflictingShardMetrics(t, f.lazy)

			require.ErrorContains(t, dr.drop(f), "shard metrics")
			require.Nil(t, f.index.shards.Load(f.name))
			_, err := os.Stat(shardPath(f.index.path(), f.name))
			require.ErrorIs(t, err, os.ErrNotExist)

			shard, release, err := f.index.getOrInitShard(testCtx(), f.name)
			require.NoError(t, err)
			defer release()
			ok, err := shard.Exists(testCtx(), id)
			require.NoError(t, err)
			require.False(t, ok)
		})
	}
}

func TestUpdateTenants_FrozenReportsAFailedLocalRemoveOnce(t *testing.T) {
	f := newUnloadFixture(t)
	f.migrator.cluster = noopProcessor{}
	update := []*schemaUC.UpdateTenantPayload{{Name: "unremovable\x00tenant", Status: models.TenantActivityStatusFROZEN}}
	err := f.migrator.UpdateTenants(testCtx(), f.schemaClass, update, false)
	require.Error(t, err)
	require.Equal(t, 1, strings.Count(err.Error(), "attempt to delete local fs"), err.Error())
}

func TestWaitAndAddPanicsByName_ReportsEachErrorOnce(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	returned := func(string) error { return stderrors.New("returned failure") }
	panics := func(name string) error { panic("injected " + name + " panic") }
	tests := []struct {
		name  string
		calls []func(name string) error
		want  []string
	}{
		{name: "nothing", calls: []func(string) error{func(string) error { return nil }}},
		{name: "only panics", calls: []func(string) error{panics, panics}, want: []string{"injected t0 panic", "injected t1 panic"}},
		{name: "only a returned error", calls: []func(string) error{returned}, want: []string{"returned failure"}},
		{name: "a returned error then a panic", calls: []func(string) error{returned, panics}, want: []string{"returned failure", "injected t1 panic"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := logrustest.NewNullLogger()
			eg := enterrors.NewErrorGroupWrapper(logger)
			eg.SetLimit(1)
			for i, call := range tt.calls {
				name := fmt.Sprintf("t%d", i)
				eg.Go(func() error { return call(name) }, name)
			}
			ec := errorcompounder.New()
			waitAndAddPanicsByName(eg, ec)

			err := ec.ToError()
			if len(tt.want) == 0 {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, w := range tt.want {
				require.Equal(t, 1, strings.Count(err.Error(), w), err.Error())
			}
			require.Equal(t, len(tt.want), ec.Len(), err.Error())
		})
	}
}

func TestShardOperations_ReportEveryRecoveredPanicUnderItsShard(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	loaded := func(t *testing.T, f *addPropertyLazyFixture, name string, lazy *LazyLoadShard) *Shard {
		_, release, err := f.index.GetShard(testCtx(), name)
		require.NoError(t, err)
		release()
		return lazy.currentShard()
	}
	armLoadPanic := func(t *testing.T, f *addPropertyLazyFixture, name string, lazy *LazyLoadShard) {
		checker := &hookedAllocChecker{AllocChecker: lazy.memMonitor}
		load := func() error { panic("injected load panic") }
		checker.hook.Store(&load)
		lazy.memMonitor = checker
	}
	armTeardownPanic := func(t *testing.T, f *addPropertyLazyFixture, name string, lazy *LazyLoadShard) {
		s := loaded(t, f, name, lazy)
		armTeardownFlushPanic(t, s)
		t.Cleanup(func() { closeTornShard(t, s) })
	}
	armDropPanic := func(t *testing.T, f *addPropertyLazyFixture, name string, lazy *LazyLoadShard) {
		f.migrator.cluster = noopProcessor{}
		s := loaded(t, f, name, lazy)
		replaceLegacyVectorIndex(t, s, func(v VectorIndex) VectorIndex { return panickingDropVectorIndex{v} })
		t.Cleanup(func() { closeDroppedShard(t, s) })
	}
	statusUpdate := func(status string, names []string) []*schemaUC.UpdateTenantPayload {
		update := make([]*schemaUC.UpdateTenantPayload, 0, len(names))
		for _, name := range names {
			update = append(update, &schemaUC.UpdateTenantPayload{Name: name, Status: status})
		}
		return update
	}
	tests := []struct {
		name string
		arm  func(t *testing.T, f *addPropertyLazyFixture, name string, lazy *LazyLoadShard)
		op   func(f *addPropertyLazyFixture, names []string) error
	}{
		{name: "HOT apply", arm: armLoadPanic, op: func(f *addPropertyLazyFixture, names []string) error {
			return f.migrator.UpdateTenantsForProcess(testCtx(), f.schemaClass, statusUpdate(models.TenantActivityStatusHOT, names))
		}},
		{name: "COLD apply", arm: armTeardownPanic, op: func(f *addPropertyLazyFixture, names []string) error {
			return f.migrator.UpdateTenants(testCtx(), f.schemaClass, statusUpdate(models.TenantActivityStatusCOLD, names), false)
		}},
		{name: "FROZEN apply", arm: armDropPanic, op: func(f *addPropertyLazyFixture, names []string) error {
			return f.migrator.UpdateTenants(testCtx(), f.schemaClass, statusUpdate(models.TenantActivityStatusFROZEN, names), false)
		}},
		{name: "tenant delete", arm: armDropPanic, op: func(f *addPropertyLazyFixture, names []string) error {
			tenants := make([]*models.Tenant, 0, len(names))
			for _, name := range names {
				tenants = append(tenants, &models.Tenant{Name: name})
			}
			return f.migrator.DeleteTenants(testCtx(), f.schemaClass.Class, tenants)
		}},
		{name: "index drop", arm: armDropPanic, op: func(f *addPropertyLazyFixture, _ []string) error {
			return f.index.drop()
		}},
		{name: "index shutdown", arm: armTeardownPanic, op: func(f *addPropertyLazyFixture, _ []string) error {
			return f.index.Shutdown(testCtx())
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newAddPropertyLazyFixture(t, "ManyPanics", multiShardState(), withShardUnloader(newFakeShardUnloader()))
			var names []string
			for name, lazy := range f.coldShards(t) {
				tt.arm(t, f, name, lazy)
				names = append(names, name)
			}
			require.Len(t, names, 3)

			err := tt.op(f, names)
			require.Error(t, err)
			for _, name := range names {
				require.Contains(t, err.Error(), `"`+name+`": {panic occurred`)
			}
			require.Equal(t, len(names), strings.Count(err.Error(), "panic occurred"), err.Error())
		})
	}
}
