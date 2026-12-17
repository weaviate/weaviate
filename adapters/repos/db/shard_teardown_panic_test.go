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
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/prometheus/client_golang/prometheus"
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
	"github.com/weaviate/weaviate/usecases/sharding"
)

func armTeardownFlushPanic(t *testing.T, s *Shard) {
	t.Helper()
	fired := new(atomic.Bool)
	onTeardownFlush(t, s, func() {
		if fired.CompareAndSwap(false, true) {
			panic("injected teardown panic")
		}
	})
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

// armAsyncReplicationStopPanic sets a hash tree and a cancel func that panics while the stop holds asyncReplicationRWMux.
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

func requireShardLocksFree(t *testing.T, s *Shard) {
	t.Helper()
	require.True(t, s.asyncReplicationRWMux.TryLock(), "the panic left asyncReplicationRWMux held")
	s.asyncReplicationRWMux.Unlock()
	require.True(t, s.propertyIndicesLock.TryLock(), "the panic left propertyIndicesLock held")
	s.propertyIndicesLock.Unlock()
}

// disarmTeardownPanic checks the panic left no shard lock held and removes the geo entry armTeardownGeoPanic added.
func disarmTeardownPanic(t *testing.T, s *Shard) {
	t.Helper()
	requireShardLocksFree(t, s)
	s.propertyIndicesLock.Lock()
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

func callRecovered(fn func() error) (panicked bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
		}
	}()
	return false, fn()
}

func tenantUpdate(status string, names ...string) []*schemaUC.UpdateTenantPayload {
	update := make([]*schemaUC.UpdateTenantPayload, 0, len(names))
	for _, name := range names {
		update = append(update, &schemaUC.UpdateTenantPayload{Name: name, Status: status})
	}
	return update
}

// pinAndRequestShutdown pins the named shard and requests its shutdown, so the returned release runs the teardown.
func pinAndRequestShutdown(t *testing.T, idx *Index, name string, shutdown func(context.Context) error) (release func()) {
	t.Helper()
	_, release, err := idx.GetShard(testCtx(), name)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(testCtx())
	cancel()
	require.Error(t, shutdown(ctx))
	return release
}

func closeQueues(t *testing.T, s *Shard) {
	t.Helper()
	require.NoError(t, s.ForEachVectorQueue(func(_ string, q *VectorIndexQueue) error { return q.Close(testCtx()) }))
	require.NoError(t, s.ForEachGeoQueue(func(_ string, q *VectorIndexQueue) error { return q.Close(testCtx()) }))
}

// closeTornShard closes what a teardown that panicked after closing the queues left open.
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
	closeQueues(t, s)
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
	closeQueues(t, s)
	closeDroppedShard(t, s)
}

type teardownGauges struct {
	legacy  shardGauges
	labeled map[monitoring.ShardRegistration]shardGauges
}

func readShardGauges(m *monitoring.PrometheusMetrics) teardownGauges {
	return teardownGauges{
		legacy: readLegacyShardGauges(m),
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

// shardFixture is a loaded shard holding one object; unload is set only for a lazily loaded one.
type shardFixture struct {
	migrator *Migrator
	index    *Index
	class    *models.Class
	name     string
	entry    ShardLike
	shard    *Shard
	id       strfmt.UUID
	unload   *unloadFixture
}

func newLazyShardFixture(t *testing.T) shardFixture {
	t.Helper()
	f := newUnloadFixture(t)
	id := f.put(t)
	return shardFixture{migrator: f.migrator, index: f.index, class: f.schemaClass, name: f.name, entry: f.lazy, shard: f.lazy.currentShard(), id: id, unload: f}
}

func newEagerShardFixture(t *testing.T) shardFixture {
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
	f := shardFixture{migrator: migrator, class: class, index: repo.GetIndex(testCtx(), schema.ClassName(class.Class))}
	require.NotNil(t, f.index)
	f.index.shards.Range(func(name string, s ShardLike) error {
		shard, ok := s.(*Shard)
		require.True(t, ok)
		f.name, f.entry, f.shard = name, s, shard
		return nil
	})
	require.NotNil(t, f.shard)
	obj := testObject(class.Class)
	require.NoError(t, f.shard.PutObject(testCtx(), obj))
	f.id = obj.ID()
	return f
}

var shardFixtures = []struct {
	name string
	lazy bool
	new  func(t *testing.T) shardFixture
}{
	{name: "lazy", lazy: true, new: newLazyShardFixture},
	{name: "eager", new: newEagerShardFixture},
}

// watchTornShard returns a check that a lazy wrapper still holds the torn shard and has loaded nothing since.
func (f shardFixture) watchTornShard() func(t *testing.T) {
	if f.unload == nil {
		return func(*testing.T) {}
	}
	loads := countLoads(f.unload)
	return func(t *testing.T) {
		t.Helper()
		require.Same(t, f.shard, f.unload.lazy.currentShard())
		require.Zero(t, f.unload.unloader.registry.Loaded())
		require.Zero(t, loads.Load())
		require.Nil(t, currentReload(f.unload.lazy))
	}
}

func requireRecreatedWithoutObject(t *testing.T, f shardFixture) {
	t.Helper()
	shard, release, err := f.index.getOrInitShard(testCtx(), f.name)
	require.NoError(t, err)
	defer release()
	ok, err := shard.Exists(testCtx(), f.id)
	require.NoError(t, err)
	require.False(t, ok)
}

var shardDrops = []struct {
	name         string
	removesIndex bool
	drop         func(f shardFixture) error
}{
	{name: "tenant delete", drop: func(f shardFixture) error {
		return f.migrator.DeleteTenants(testCtx(), f.class.Class, []*models.Tenant{{Name: f.name}})
	}},
	{name: "drop local shard", drop: func(f shardFixture) error {
		return f.index.DropLocalShard(f.name)
	}},
	{name: "FROZEN apply", drop: func(f shardFixture) error {
		f.migrator.cluster = noopProcessor{}
		return f.migrator.UpdateTenants(testCtx(), f.class, tenantUpdate(models.TenantActivityStatusFROZEN, f.name), false)
	}},
	{name: "index drop", removesIndex: true, drop: func(f shardFixture) error {
		return f.index.drop()
	}},
}

func TestShard_TeardownPanicNeverReCreatesTheShardOverItsOpenFiles(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	tests := []struct {
		name      string
		lazyOnly  bool
		teardown  func(t *testing.T, f shardFixture) error
		wantPanic bool
		wantErr   string
	}{
		{name: "idle unload", lazyOnly: true, wantPanic: true, teardown: func(t *testing.T, f shardFixture) error {
			f.unload.lazy.TryUnload(testCtx(), UnloadRequest{})
			return nil
		}},
		{name: "shutdown", wantPanic: true, teardown: func(t *testing.T, f shardFixture) error {
			return f.entry.Shutdown(testCtx())
		}},
		{name: "deferred shutdown on the last release", wantPanic: true, teardown: func(t *testing.T, f shardFixture) error {
			pinAndRequestShutdown(t, f.index, f.name, f.entry.Shutdown)()
			return nil
		}},
		{name: "COLD apply", wantErr: "panic occurred", teardown: func(t *testing.T, f shardFixture) error {
			return f.migrator.UpdateTenants(testCtx(), f.class, tenantUpdate(models.TenantActivityStatusCOLD, f.name), false)
		}},
		{name: "suspend unload", wantPanic: true, teardown: func(t *testing.T, f shardFixture) error {
			_, err := f.index.UnloadLocalShard(testCtx(), f.name)
			return err
		}},
		{name: "replica reinit", wantPanic: true, teardown: func(t *testing.T, f shardFixture) error {
			return f.index.IncomingReinitShard(testCtx(), f.name)
		}},
		{name: "migrator shard shutdown", wantPanic: true, teardown: func(t *testing.T, f shardFixture) error {
			return f.migrator.ShutdownShard(testCtx(), f.class.Class, f.name)
		}},
	}
	for _, fx := range shardFixtures {
		for _, point := range teardownPanicPoints {
			for _, tt := range tests {
				if tt.lazyOnly && !fx.lazy {
					continue
				}
				t.Run(fx.name+"/"+point.name+"/"+tt.name, func(t *testing.T) {
					f := fx.new(t)
					metrics := f.shard.metrics.baseMetrics
					require.NotNil(t, metrics)
					before := readShardGauges(metrics)
					logs := captureIndexLogs(t, f.index)
					point.arm(t, f.shard)

					panicked, err := callRecovered(func() error { return tt.teardown(t, f) })
					require.Equal(t, tt.wantPanic, panicked)
					if tt.wantErr != "" {
						require.ErrorContains(t, err, tt.wantErr)
					}
					disarmTeardownPanic(t, f.shard)
					require.Equal(t, movedGauges(before, f.shard.registration, -1, 1), readShardGauges(metrics))
					requireTeardownPanicReported(t, logs, f.shard, f.entry.GetStatus)

					requireStillTorn := f.watchTornShard()
					_, release, err := f.index.GetShard(testCtx(), f.name)
					release()
					require.ErrorIs(t, err, errAlreadyShutdown)
					_, release, err = f.index.getOrInitShard(testCtx(), f.name)
					release()
					require.ErrorContains(t, err, "teardown panicked")
					require.ErrorContains(t, f.migrator.UpdateTenants(testCtx(), f.class, tenantUpdate(models.TenantActivityStatusHOT, f.name), false), "teardown panicked")
					require.Same(t, f.entry, f.index.shards.Load(f.name))
					err = f.entry.Shutdown(testCtx())
					require.ErrorIs(t, err, errTeardownFailed)
					require.ErrorContains(t, err, "teardown panicked")
					requireStillTorn(t)

					point.closeTorn(t, f.shard)
					requireReopensWithObject(t, f.index, f.id)
				})
			}
		}
	}
}

func TestShard_TeardownPanicThenIndexShutdownKeepsTheTornShard(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	for _, fx := range shardFixtures {
		for _, point := range teardownPanicPoints {
			t.Run(fx.name+"/"+point.name, func(t *testing.T) {
				f := fx.new(t)
				metrics := f.shard.metrics.baseMetrics
				require.NotNil(t, metrics)
				before := readShardGauges(metrics)
				point.arm(t, f.shard)
				t.Cleanup(func() { point.closeTorn(t, f.shard) })

				require.ErrorContains(t, f.index.Shutdown(testCtx()), "panic occurred")
				disarmTeardownPanic(t, f.shard)
				require.Same(t, f.entry, f.index.shards.Load(f.name))
				require.Equal(t, movedGauges(before, f.shard.registration, -1, 1), readShardGauges(metrics))
				requireStillTorn := f.watchTornShard()
				_, release, err := f.index.getOrInitShard(testCtx(), f.name)
				release()
				require.ErrorIs(t, err, errAlreadyShutdown)
				require.ErrorContains(t, f.shard.teardownError(), "teardown panicked")
				requireStillTorn(t)
			})
		}
	}
}

func TestShard_TeardownPanicThenDropRemovesTheShard(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	for _, fx := range shardFixtures {
		for _, point := range teardownPanicPoints {
			for _, dr := range shardDrops {
				t.Run(fx.name+"/"+point.name+"/"+dr.name, func(t *testing.T) {
					f := fx.new(t)
					metrics := f.shard.metrics.baseMetrics
					require.NotNil(t, metrics)
					before := readShardGauges(metrics)
					point.arm(t, f.shard)
					panicked, err := callRecovered(func() error { return f.entry.Shutdown(testCtx()) })
					require.True(t, panicked)
					require.NoError(t, err)
					disarmTeardownPanic(t, f.shard)
					require.Equal(t, movedGauges(before, f.shard.registration, -1, 1), readShardGauges(metrics))

					require.NoError(t, dr.drop(f))
					require.Equal(t, movedGauges(before, f.shard.registration, -1, 0), readShardGauges(metrics))
					require.Nil(t, f.index.shards.Load(f.name))
					_, err = os.Stat(shardPath(f.index.path(), f.name))
					require.ErrorIs(t, err, os.ErrNotExist)
					if !dr.removesIndex {
						requireRecreatedWithoutObject(t, f)
					}
				})
			}
		}
	}
}

func TestShard_TeardownPanicAtTheShutMarkKeepsTheGaugesBalanced(t *testing.T) {
	f := newUnloadFixture(t)
	f.put(t)
	s := f.lazy.currentShard()
	metrics := s.metrics.baseMetrics
	require.NotNil(t, metrics)
	before := readShardGauges(metrics)
	logs := captureIndexLogs(t, f.index)

	panicked, err := callRecovered(func() error {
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

type panickingDropVectorIndex struct{ VectorIndex }

func (panickingDropVectorIndex) Drop(context.Context) error { panic("injected drop panic") }

// alwaysPanickingVectorIndex panics on every Flush and Drop, so a drop after the teardown panic hits it again.
type alwaysPanickingVectorIndex struct{ VectorIndex }

func (alwaysPanickingVectorIndex) Flush() error { panic("injected teardown panic") }

func (alwaysPanickingVectorIndex) Drop(context.Context) error { panic("injected drop panic") }

var repeatingPanicPoints = []struct {
	name         string
	arm          func(t *testing.T, s *Shard)
	closeDropped func(t *testing.T, s *Shard)
}{
	{
		name: "vector index flush and drop",
		arm: func(t *testing.T, s *Shard) {
			replaceLegacyVectorIndex(t, s, func(v VectorIndex) VectorIndex { return alwaysPanickingVectorIndex{v} })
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

func TestShard_DropWhosePanicRepeatsRemovesTheShardDir(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	priorStates := []struct {
		name     string
		teardown func(t *testing.T, f shardFixture)
	}{
		{name: "never torn", teardown: func(*testing.T, shardFixture) {}},
		{name: "torn by a COLD apply", teardown: func(t *testing.T, f shardFixture) {
			require.ErrorContains(t, f.migrator.UpdateTenants(testCtx(), f.class, tenantUpdate(models.TenantActivityStatusCOLD, f.name), false), "panic occurred")
			require.ErrorContains(t, f.shard.teardownError(), "teardown panicked")
			requireShardLocksFree(t, f.shard)
		}},
	}
	for _, fx := range shardFixtures {
		for _, point := range repeatingPanicPoints {
			for _, prior := range priorStates {
				for _, dr := range shardDrops {
					t.Run(fx.name+"/"+point.name+"/"+prior.name+"/"+dr.name, func(t *testing.T) {
						f := fx.new(t)
						metrics := f.shard.metrics.baseMetrics
						require.NotNil(t, metrics)
						gauges := readShardGauges(metrics)
						point.arm(t, f.shard)
						t.Cleanup(func() { point.closeDropped(t, f.shard) })
						prior.teardown(t, f)

						require.ErrorContains(t, dr.drop(f), "panic occurred")
						disarmTeardownPanic(t, f.shard)
						requireCycleCallbacksInactive(t, f.shard)
						require.Nil(t, f.index.shards.Load(f.name))
						require.Equal(t, movedGauges(gauges, f.shard.registration, -1, 0), readShardGauges(metrics))
						_, err := os.Stat(shardPath(f.index.path(), f.name))
						require.ErrorIs(t, err, os.ErrNotExist)
						if !dr.removesIndex {
							requireRecreatedWithoutObject(t, f)
						}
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
	for _, dr := range shardDrops {
		if dr.removesIndex {
			continue
		}
		t.Run(dr.name, func(t *testing.T) {
			f := newLazyShardFixture(t)
			require.True(t, f.unload.lazy.TryUnload(testCtx(), UnloadRequest{}))
			require.False(t, f.unload.lazy.isLoaded())
			conflictingShardMetrics(t, f.unload.lazy)

			require.ErrorContains(t, dr.drop(f), "shard metrics")
			require.Nil(t, f.index.shards.Load(f.name))
			_, err := os.Stat(shardPath(f.index.path(), f.name))
			require.ErrorIs(t, err, os.ErrNotExist)
			requireRecreatedWithoutObject(t, f)
		})
	}
}

func TestUpdateTenants_FrozenReportsAFailedLocalRemoveOnce(t *testing.T) {
	f := newUnloadFixture(t)
	f.migrator.cluster = noopProcessor{}
	err := f.migrator.UpdateTenants(testCtx(), f.schemaClass, tenantUpdate(models.TenantActivityStatusFROZEN, "unremovable\x00tenant"), false)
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
	const tornCause = "injected vector index shutdown failure"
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
	tearByFailedShutdown := func(t *testing.T, f *addPropertyLazyFixture, name string, lazy *LazyLoadShard) {
		s := loaded(t, f, name, lazy)
		replaceLegacyVectorIndex(t, s, func(v VectorIndex) VectorIndex { return failingShutdownVectorIndex{v} })
		require.False(t, lazy.TryUnload(testCtx(), UnloadRequest{}))
		require.ErrorContains(t, s.teardownError(), tornCause)
	}
	requireLoaded := func(t *testing.T, f *addPropertyLazyFixture, name string, lazy *LazyLoadShard) {
		require.True(t, lazy.isLoaded())
	}
	requireUnloaded := func(t *testing.T, f *addPropertyLazyFixture, name string, lazy *LazyLoadShard) {
		require.False(t, lazy.isLoaded())
	}
	requireRemoved := func(t *testing.T, f *addPropertyLazyFixture, name string, lazy *LazyLoadShard) {
		require.Nil(t, f.index.shards.Load(name))
		_, err := os.Stat(shardPath(f.index.path(), name))
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	cases := []struct {
		name      string
		state     func() *sharding.State
		panicking int
		torn      int
	}{
		{name: "one of one panics", state: singleShardState, panicking: 1},
		{name: "three of three panic", state: multiShardState, panicking: 3},
		{name: "one of three panics", state: multiShardState, panicking: 1},
		{name: "one of three panics, one was torn by a failed shutdown", state: multiShardState, panicking: 1, torn: 1},
	}
	tests := []struct {
		name         string
		loadFirst    bool
		tornReported bool
		arm          func(t *testing.T, f *addPropertyLazyFixture, name string, lazy *LazyLoadShard)
		reached      func(t *testing.T, f *addPropertyLazyFixture, name string, lazy *LazyLoadShard)
		op           func(f *addPropertyLazyFixture, names []string) error
	}{
		{name: "HOT apply", tornReported: true, arm: armLoadPanic, reached: requireLoaded, op: func(f *addPropertyLazyFixture, names []string) error {
			return f.migrator.UpdateTenantsForProcess(testCtx(), f.schemaClass, tenantUpdate(models.TenantActivityStatusHOT, names...))
		}},
		{name: "COLD apply", loadFirst: true, tornReported: true, arm: armTeardownPanic, reached: requireUnloaded, op: func(f *addPropertyLazyFixture, names []string) error {
			return f.migrator.UpdateTenants(testCtx(), f.schemaClass, tenantUpdate(models.TenantActivityStatusCOLD, names...), false)
		}},
		{name: "FROZEN apply", loadFirst: true, arm: armDropPanic, reached: requireRemoved, op: func(f *addPropertyLazyFixture, names []string) error {
			return f.migrator.UpdateTenants(testCtx(), f.schemaClass, tenantUpdate(models.TenantActivityStatusFROZEN, names...), false)
		}},
		{name: "tenant delete", loadFirst: true, arm: armDropPanic, reached: requireRemoved, op: func(f *addPropertyLazyFixture, names []string) error {
			tenants := make([]*models.Tenant, 0, len(names))
			for _, name := range names {
				tenants = append(tenants, &models.Tenant{Name: name})
			}
			return f.migrator.DeleteTenants(testCtx(), f.schemaClass.Class, tenants)
		}},
		{name: "index drop", loadFirst: true, arm: armDropPanic, reached: requireRemoved, op: func(f *addPropertyLazyFixture, _ []string) error {
			return f.index.drop()
		}},
		{name: "index shutdown", loadFirst: true, tornReported: true, arm: armTeardownPanic, reached: requireUnloaded, op: func(f *addPropertyLazyFixture, _ []string) error {
			return f.index.Shutdown(testCtx())
		}},
	}
	for _, c := range cases {
		for _, tt := range tests {
			t.Run(c.name+"/"+tt.name, func(t *testing.T) {
				f := newAddPropertyLazyFixture(t, "ManyPanics", c.state(), withShardUnloader(newFakeShardUnloader()))
				shards := f.coldShards(t)
				names := slices.Sorted(maps.Keys(shards))
				panicking, torn, healthy := names[:c.panicking], names[c.panicking:c.panicking+c.torn], names[c.panicking+c.torn:]
				for _, name := range panicking {
					tt.arm(t, f, name, shards[name])
				}
				for _, name := range torn {
					tearByFailedShutdown(t, f, name, shards[name])
				}
				for _, name := range healthy {
					if tt.loadFirst {
						loaded(t, f, name, shards[name])
					}
				}

				err := tt.op(f, names)
				require.Error(t, err)
				for _, name := range panicking {
					require.Contains(t, err.Error(), `"`+name+`": {panic occurred`)
				}
				require.Equal(t, len(panicking), strings.Count(err.Error(), "panic occurred"), err.Error())
				for _, name := range healthy {
					require.NotContains(t, err.Error(), name)
					tt.reached(t, f, name, shards[name])
				}
				for _, name := range torn {
					if tt.tornReported {
						require.Equal(t, 1, strings.Count(err.Error(), tornCause), err.Error())
						continue
					}
					tt.reached(t, f, name, shards[name])
				}
			})
		}
	}
}
