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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/entities/additional"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/entities/tenantactivity"
	entflat "github.com/weaviate/weaviate/entities/vectorindex/flat"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

// statusSurfaces is every lock-free read of a shard's status and count that must not load it.
type statusSurfaces struct {
	Rest, RestLegacy, Remote, NodeStatus string
	Status                               storagestate.Status
	Reason                               string
	QueueSize, RemoteQueueSize           int64
	NodeCount, NodeTotal, Local          int64
}

func readStatusSurfaces(t *testing.T, f *unloadFixture) statusSurfaces {
	t.Helper()
	ctx := testCtx()
	perNode, legacy, err := f.index.getShardsStorageStatus(ctx, "")
	require.NoError(t, err)
	remote, err := f.index.IncomingGetShardStatus(ctx, f.name)
	require.NoError(t, err)
	sizes, err := f.index.getShardsQueueSize(ctx, "")
	require.NoError(t, err)
	remoteSize, err := f.index.IncomingGetShardQueueSize(ctx, f.name)
	require.NoError(t, err)
	local, err := f.index.db.LocalObjectCount(ctx, "")
	require.NoError(t, err)
	node, total := f.index.shardNodeStatus(ctx, f.name, f.lazy, 1, 1)
	return statusSurfaces{
		Rest:            perNode[f.name][f.index.Config.NodeName],
		RestLegacy:      legacy[f.name],
		Remote:          remote,
		NodeStatus:      node.VectorIndexingStatus,
		Status:          f.lazy.GetStatus(),
		Reason:          f.lazy.GetStatusReason(),
		QueueSize:       sizes[f.name],
		RemoteQueueSize: remoteSize,
		NodeCount:       node.ObjectCount,
		NodeTotal:       total,
		Local:           local,
	}
}

func forceLoad(t *testing.T, f *unloadFixture) {
	t.Helper()
	_, release, err := f.index.GetShard(testCtx(), f.name)
	require.NoError(t, err)
	release()
}

func newColdStatusFixture(t *testing.T, multiTenant, collector bool, classOpts ...func(*models.Class)) *unloadFixture {
	t.Helper()
	return newColdStatusFixtureWith(t, multiTenant, collector, nil, classOpts...)
}

// newColdStatusFixtureWith is newColdStatusFixture that runs prep on the repo before the class is added.
func newColdStatusFixtureWith(t *testing.T, multiTenant, collector bool, prep func(*DB), classOpts ...func(*models.Class)) *unloadFixture {
	t.Helper()
	u := newFakeShardUnloader()
	var opts []func(*Config)
	if collector {
		opts = append(opts, withShardUnloader(u))
	}
	state, class, schemaClass := singleShardState(), newClassWithWarmProp("ColdStatus"), newClassWithWarmProp("ColdStatus")
	if multiTenant {
		state = NewMultiTenantShardingStateBuilder().WithTenant("tenant1", models.TenantActivityStatusHOT).Build()
		class.MultiTenancyConfig = &models.MultiTenancyConfig{Enabled: true}
		schemaClass.MultiTenancyConfig = &models.MultiTenancyConfig{Enabled: true}
	}
	for _, opt := range classOpts {
		opt(class)
		opt(schemaClass)
	}
	repo, migrator, schemaGetter := newLazyLoadRepo(t, state, opts...)
	t.Cleanup(func() {
		if err := repo.Shutdown(context.Background()); err != nil {
			t.Logf("shut down repo: %v", err)
		}
	})
	if prep != nil {
		prep(repo)
	}
	require.NoError(t, migrator.AddClass(testCtx(), class))
	schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{schemaClass}}}
	index := repo.GetIndex(testCtx(), schema.ClassName(class.Class))
	require.NotNil(t, index)

	f := &unloadFixture{
		addPropertyLazyFixture: &addPropertyLazyFixture{migrator: migrator, index: index, schemaClass: schemaClass},
		unloader:               u,
	}
	for name, lazy := range f.coldShards(t) {
		f.name, f.lazy = name, lazy
	}
	f.loadHook = &hookedAllocChecker{AllocChecker: f.lazy.memMonitor}
	f.lazy.memMonitor = f.loadHook
	return f
}

func holdUnarmed(t *testing.T, f *unloadFixture) {
	s := f.lazy.currentShard()
	s.migrationMirrors.holdUnarmed([]*ShardReindexTaskGeneric{{}})
	t.Cleanup(s.migrationMirrors.releaseHeld)
	require.NoError(t, s.SetStatusReadonly(statusReasonMirrorUnarmed))
}

func putN(t *testing.T, f *unloadFixture, n int) {
	t.Helper()
	for range n {
		f.put(t)
	}
}

func primeColdCount(t *testing.T, f *unloadFixture) {
	t.Helper()
	_, err := f.lazy.ObjectCountAsync(testCtx())
	require.NoError(t, err)
}

func TestIdleUnloadedShardReportsWhatAReloadWould(t *testing.T) {
	type arm = func(t *testing.T, f *unloadFixture)
	manualReadOnly := setManualStatus(storagestate.StatusReadOnly)
	pressure := func(t *testing.T, f *unloadFixture) { f.index.db.setShardsReadOnly("test") }
	recovery := func(t *testing.T, f *unloadFixture) { f.index.db.setShardsReady() }
	tests := []struct {
		name          string
		multiTenant   bool
		arm           []arm
		whileUnloaded arm
		refused       bool
		want          string
	}{
		{name: "plain", want: statusReasonNotifyReady},
		{name: "plain, multi tenant", multiTenant: true, want: statusReasonNotifyReady},
		{name: "manual READONLY", arm: []arm{manualReadOnly}, want: statusReasonManualUpdate},
		{name: "manual READONLY outlives a resource recovery while unloaded", arm: []arm{manualReadOnly, pressure}, whileUnloaded: recovery, want: statusReasonManualUpdate},
		{name: "resource pressure", arm: []arm{pressure}, want: statusReasonResourcePressure},
		{name: "resource pressure clears while unloaded", arm: []arm{pressure}, whileUnloaded: recovery, want: statusReasonNotifyReady},
		{name: "resource pressure rises while unloaded", whileUnloaded: pressure, want: statusReasonResourcePressure},
		{name: "migration held unarmed", arm: []arm{holdUnarmed}, refused: true, want: statusReasonMirrorUnarmed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, tt.multiTenant, true)
			putN(t, f, 3)
			for _, arm := range tt.arm {
				arm(t, f)
			}
			for range 2 {
				require.Equal(t, !tt.refused, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
				if tt.whileUnloaded != nil {
					tt.whileUnloaded(t, f)
				}
				cold := readStatusSurfaces(t, f)
				require.Equal(t, tt.want, cold.Reason)
				require.Equal(t, tt.refused, f.lazy.isLoaded())
				if !tt.refused {
					async, err := f.lazy.ObjectCountAsync(testCtx())
					require.NoError(t, err)
					require.Equal(t, [3]int64{3, 3, 3}, [3]int64{cold.Local, cold.NodeCount, async})
				}
				forceLoad(t, f)
				require.Equal(t, readStatusSurfaces(t, f), cold)
			}
		})
	}
}

func TestShardNeverIdleUnloadedReportsLazyLoadingAndNoCount(t *testing.T) {
	lazyLoading := storagestate.StatusLazyLoading.String()
	want := statusSurfaces{
		Rest: lazyLoading, RestLegacy: lazyLoading, Remote: lazyLoading, NodeStatus: lazyLoading,
		Status: storagestate.StatusLazyLoading, Reason: lazyLoading,
	}
	tests := []struct {
		name        string
		multiTenant bool
		collector   bool
		loadAndShut bool
		idleFirst   bool
	}{
		{name: "never loaded", collector: true},
		{name: "never loaded, multi tenant", multiTenant: true, collector: true},
		{name: "shut down, not idle unloaded", collector: true, loadAndShut: true},
		{name: "idle unloaded, reloaded, then shut down", collector: true, loadAndShut: true, idleFirst: true},
		{name: "collector off, never loaded"},
		{name: "collector off, shut down", loadAndShut: true},
		{name: "collector off, shut down, multi tenant", multiTenant: true, loadAndShut: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, tt.multiTenant, tt.collector)
			if tt.idleFirst {
				f.put(t)
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			}
			if tt.loadAndShut {
				f.put(t)
				require.NoError(t, f.lazy.Shutdown(testCtx()))
				primeColdCount(t, f)
			}
			require.Equal(t, want, readStatusSurfaces(t, f))
			require.False(t, f.lazy.isLoaded())
		})
	}
}

func TestIdleUnloadMidTeardownReportsTheSavedStatus(t *testing.T) {
	tests := []struct {
		name string
		arm  func(t *testing.T, f *unloadFixture)
	}{
		{name: "manual READONLY", arm: setManualStatus(storagestate.StatusReadOnly)},
		{name: "resource pressure", arm: func(t *testing.T, f *unloadFixture) { f.index.db.setShardsReadOnly("test") }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, false, true)
			f.put(t)
			require.NoError(t, f.lazy.currentShard().Store().FlushMemtables(testCtx()))
			tt.arm(t, f)
			live := readStatusSurfaces(t, f)
			release, unloaded := unloadParkedInTeardown(t, f.lazy)
			mid := readStatusSurfaces(t, f)
			release()
			require.True(t, <-unloaded)
			require.Equal(t, live, mid)
			forceLoad(t, f)
			require.Equal(t, live, readStatusSurfaces(t, f))
		})
	}
}

func TestIdleUnloadedShardReportsTheSavedStatusAcrossAReload(t *testing.T) {
	refused := errors.New("injected memory pressure")
	tests := []struct {
		name string
		run  func(t *testing.T, f *unloadFixture, cold statusSurfaces)
	}{
		{name: "read between publish and registration", run: func(t *testing.T, f *unloadFixture, cold statusSurfaces) {
			var mid statusSurfaces
			hook := func() { mid = readStatusSurfaces(t, f) }
			f.unloader.onRegistry.Store(&hook)
			forceLoad(t, f)
			require.Equal(t, cold, mid)
			require.Equal(t, cold, readStatusSurfaces(t, f))
		}},
		{name: "failed load keeps the saved status", run: func(t *testing.T, f *unloadFixture, cold statusSurfaces) {
			refuse := func() error { return refused }
			f.loadHook.hook.Store(&refuse)
			_, _, err := f.index.GetShard(testCtx(), f.name)
			require.ErrorIs(t, err, refused)
			require.Equal(t, cold, readStatusSurfaces(t, f))
			f.loadHook.hook.Store(nil)
			forceLoad(t, f)
			require.Equal(t, cold, readStatusSurfaces(t, f))
		}},
		{name: "a count that read the shard unloaded with no saved count counts it once reloaded", run: func(t *testing.T, f *unloadFixture, cold statusSurfaces) {
			forceLoad(t, f)
			_, done := coldShardObjectCount(f.index, f.name, f.lazy)
			require.False(t, done, "a shard loaded since it read as unloaded is counted again")
			local, err := f.index.db.LocalObjectCount(testCtx(), "")
			require.NoError(t, err)
			require.Equal(t, cold.Local, local)
		}},
		{name: "a node status that read the shard unloaded reports it once reloaded", run: func(t *testing.T, f *unloadFixture, cold statusSurfaces) {
			forceLoad(t, f)
			_, stable := f.index.coldShardNodeStatus(f.name, f.lazy, 1, 1)
			require.False(t, stable, "a shard loaded since it read as unloaded is resolved again")
			require.Equal(t, cold, readStatusSurfaces(t, f))
		}},
		{name: "a later load forgets the saved status", run: func(t *testing.T, f *unloadFixture, _ statusSurfaces) {
			forceLoad(t, f)
			setManualStatus(storagestate.StatusReady)(t, f)
			require.NoError(t, f.lazy.Shutdown(testCtx()))
			forceLoad(t, f)
			require.Equal(t, storagestate.StatusReady, f.lazy.GetStatus())
		}},
		{name: "manual READY then another idle unload saves READY", run: func(t *testing.T, f *unloadFixture, _ statusSurfaces) {
			setManualStatus(storagestate.StatusReady)(t, f)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			require.Equal(t, storagestate.StatusReady, readStatusSurfaces(t, f).Status)
			forceLoad(t, f)
			require.Equal(t, storagestate.StatusReady, f.lazy.GetStatus())
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, false, true)
			f.put(t)
			setManualStatus(storagestate.StatusReadOnly)(t, f)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			cold := readStatusSurfaces(t, f)
			require.Equal(t, storagestate.StatusReadOnly, cold.Status)
			tt.run(t, f, cold)
		})
	}
}

func TestIdleUnloadKeepsTheTenantActivityCounters(t *testing.T) {
	tests := []struct {
		name   string
		filter tenantactivity.UsageFilter
		act    func(t *testing.T, f *unloadFixture, read func())
		moved  bool
	}{
		{name: "an unload is no activity", filter: tenantactivity.UsageFilterAll, act: func(t *testing.T, f *unloadFixture, _ func()) {}},
		{name: "a read that reloads is read activity", filter: tenantactivity.UsageFilterOnlyReads, act: func(t *testing.T, f *unloadFixture, read func()) { read() }, moved: true},
		{name: "a write that reloads is write activity", filter: tenantactivity.UsageFilterOnlyWrites, act: func(t *testing.T, f *unloadFixture, _ func()) { f.put(t) }, moved: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, true, true)
			id := f.put(t)
			class := f.index.Config.ClassName.String()
			read := func() {
				shard, release, err := f.index.GetShard(testCtx(), f.name)
				require.NoError(t, err)
				defer release()
				_, err = shard.ObjectByID(testCtx(), id, nil, additional.Properties{})
				require.NoError(t, err)
			}
			for range 5 {
				read()
			}
			o := newNodeWideMetricsObserver(f.index.db)
			o.observeActivity()
			before := o.Usage(tt.filter)[class][f.name]
			require.False(t, before.IsZero())

			time.Sleep(20 * time.Millisecond)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			tt.act(t, f, read)
			o.observeActivity()

			after := o.Usage(tt.filter)[class][f.name]
			if tt.moved {
				require.True(t, after.After(before))
				return
			}
			require.Equal(t, before, after)
		})
	}
}

type readIneligibleFSM struct {
	replicationTypes.ReplicationFSMReader
}

func (readIneligibleFSM) FilterOneShardReplicasRead(string, string, []string) []string { return nil }

func TestReadIneligibleIdleUnloadedReplicaReportsNoStatus(t *testing.T) {
	f := newColdStatusFixture(t, true, true)
	f.put(t)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	f.index.SetReplicationFSMReader(readIneligibleFSM{ReplicationFSMReader: f.index.getReplicationFSMReader()})
	status, err := f.index.localShardStatus(testCtx(), f.name)
	require.NoError(t, err)
	require.Empty(t, status)
	require.False(t, f.lazy.isLoaded())
}

type busyStatusReads struct {
	Remote, Local string
	QueueSize     int64
}

func readBusyStatus(t *testing.T, f *unloadFixture) (busyStatusReads, error) {
	t.Helper()
	remote, err1 := f.index.IncomingGetShardStatus(testCtx(), f.name)
	size, err2 := f.index.IncomingGetShardQueueSize(testCtx(), f.name)
	local, err3 := f.index.localShardStatus(testCtx(), f.name)
	return busyStatusReads{Remote: remote, Local: local, QueueSize: size}, errors.Join(err1, err2, err3)
}

func holdCreateLock(t *testing.T, f *unloadFixture) func() {
	f.index.shardCreateLocks.Lock(f.name)
	return func() { f.index.shardCreateLocks.Unlock(f.name) }
}

func parkUnloadDeciding(t *testing.T, f *unloadFixture) func() {
	entered, unblock := make(chan struct{}), make(chan struct{})
	hook := func() {
		close(entered)
		<-unblock
	}
	f.unloader.onRegistry.Store(&hook)
	done := make(chan bool, 1)
	enterrors.GoWrapper(func() { done <- f.lazy.TryUnload(testCtx(), UnloadRequest{}) }, f.index.logger)
	<-entered
	require.Equal(t, unloadPhaseDeciding, f.lazy.unloadPhase.Load())
	return func() {
		close(unblock)
		<-done
	}
}

func TestStatusReadsOfABusyLoadedShardReadItLive(t *testing.T) {
	tests := []struct {
		name      string
		collector bool
		arm       func(t *testing.T, f *unloadFixture) func()
		wantBusy  bool
	}{
		{name: "create lock held", collector: true, arm: holdCreateLock},
		{name: "unload deciding", collector: true, arm: parkUnloadDeciding},
		{name: "unload tearing down", collector: true, arm: func(t *testing.T, f *unloadFixture) func() {
			release, unloaded := unloadParkedInTeardown(t, f.lazy)
			unlock := holdCreateLock(t, f)
			return func() {
				unlock()
				release()
				require.True(t, <-unloaded)
			}
		}},
		{name: "shut by other than an unload", collector: true, wantBusy: true, arm: func(t *testing.T, f *unloadFixture) func() {
			s := f.lazy.currentShard()
			unlock := holdCreateLock(t, f)
			s.shut.Store(true)
			return func() {
				s.shut.Store(false)
				unlock()
			}
		}},
		{name: "collector off", arm: holdCreateLock, wantBusy: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, false, tt.collector)
			f.put(t)
			setManualStatus(storagestate.StatusReadOnly)(t, f)
			live, err := readBusyStatus(t, f)
			require.NoError(t, err)
			undo := tt.arm(t, f)
			got, err := readBusyStatus(t, f)
			undo()
			if tt.wantBusy {
				require.ErrorIs(t, err, errShardBusy)
				return
			}
			require.NoError(t, err)
			require.Equal(t, live, got)
		})
	}
}

func TestUsageLimitCountsIdleUnloadedShards(t *testing.T) {
	u := newFakeShardUnloader()
	f := newAddPropertyLazyFixture(t, "UsageLimit", multiShardState(), withShardUnloader(u))
	var names []string
	shards := f.coldShards(t)
	for name := range shards {
		names = append(names, name)
	}
	full := &unloadFixture{addPropertyLazyFixture: f, unloader: u, name: names[0], lazy: shards[names[0]]}
	putN(t, full, 5)
	require.True(t, full.lazy.TryUnload(testCtx(), UnloadRequest{}))
	f.index.usageLimits = usagelimits.NewManager(usagelimits.Config{MaxObjectsCount: runtime.NewDynamicValue(5)}, f.index.db)

	shard, release, err := f.index.GetShard(testCtx(), names[1])
	require.NoError(t, err)
	defer release()
	err = shard.PutObject(testCtx(), testObject(f.index.Config.ClassName.String()))
	var limitErr *usagelimits.LimitExceededError
	require.ErrorAs(t, err, &limitErr)
	require.False(t, full.lazy.isLoaded())
}

func flatBQ(class *models.Class) {
	cfg := entflat.NewDefaultUserConfig()
	cfg.BQ.Enabled = true
	class.VectorIndexType = "flat"
	class.VectorIndexConfig = cfg
}
