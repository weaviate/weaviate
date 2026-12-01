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

	"github.com/stretchr/testify/require"

	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storagestate"
	entflat "github.com/weaviate/weaviate/entities/vectorindex/flat"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

// statusSurfaces is every read of a shard's status that must not load it.
type statusSurfaces struct {
	Rest, RestLegacy, Remote, NodeStatus string
	Status                               storagestate.Status
	Reason                               string
	QueueSize, RemoteQueueSize           int64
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
	node, _ := f.index.shardNodeStatus(ctx, f.name, f.lazy, 1, 1)
	return statusSurfaces{
		Rest:            perNode[f.name][f.index.Config.NodeName],
		RestLegacy:      legacy[f.name],
		Remote:          remote,
		NodeStatus:      node.VectorIndexingStatus,
		Status:          f.lazy.GetStatus(),
		Reason:          f.lazy.GetStatusReason(),
		QueueSize:       sizes[f.name],
		RemoteQueueSize: remoteSize,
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
	const className = "ColdStatus"
	u := newFakeShardUnloader()
	var opts []func(*Config)
	if collector {
		opts = append(opts, withShardUnloader(u))
	}
	state, class, schemaClass := singleShardState(), newClassWithWarmProp(className), newClassWithWarmProp(className)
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
	index := repo.GetIndex(testCtx(), schema.ClassName(className))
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

func TestIdleUnloadedShardReportsWhatAReloadWould(t *testing.T) {
	manualReadOnly := setManualStatus(storagestate.StatusReadOnly)
	pressure := func(t *testing.T, f *unloadFixture) { f.index.db.setShardsReadOnly("test") }
	recovery := func(t *testing.T, f *unloadFixture) { f.index.db.setShardsReady() }
	tests := []struct {
		name          string
		multiTenant   bool
		arm           []func(t *testing.T, f *unloadFixture)
		whileUnloaded func(t *testing.T, f *unloadFixture)
		refused       bool
		want          string
	}{
		{name: "plain", want: statusReasonNotifyReady},
		{name: "plain, multi tenant", multiTenant: true, want: statusReasonNotifyReady},
		{name: "manual READONLY", arm: []func(*testing.T, *unloadFixture){manualReadOnly}, want: statusReasonManualUpdate},
		{name: "manual READONLY, multi tenant", multiTenant: true, arm: []func(*testing.T, *unloadFixture){manualReadOnly}, want: statusReasonManualUpdate},
		{name: "manual READONLY outlives a resource recovery while unloaded", arm: []func(*testing.T, *unloadFixture){manualReadOnly, pressure}, whileUnloaded: recovery, want: statusReasonManualUpdate},
		{name: "resource pressure", arm: []func(*testing.T, *unloadFixture){pressure}, want: statusReasonResourcePressure},
		{name: "resource pressure, multi tenant", multiTenant: true, arm: []func(*testing.T, *unloadFixture){pressure}, want: statusReasonResourcePressure},
		{name: "resource pressure clears while unloaded", arm: []func(*testing.T, *unloadFixture){pressure}, whileUnloaded: recovery, want: statusReasonNotifyReady},
		{name: "resource pressure rises while unloaded", whileUnloaded: pressure, want: statusReasonResourcePressure},
		{name: "migration held unarmed", arm: []func(*testing.T, *unloadFixture){holdUnarmed}, refused: true, want: statusReasonMirrorUnarmed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, tt.multiTenant, true)
			f.put(t)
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
				forceLoad(t, f)
				require.Equal(t, readStatusSurfaces(t, f), cold)
			}
		})
	}
}

func TestShardNeverIdleUnloadedReportsLazyLoading(t *testing.T) {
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
		{name: "plain"},
		{name: "manual READONLY", arm: setManualStatus(storagestate.StatusReadOnly)},
		{name: "resource pressure", arm: func(t *testing.T, f *unloadFixture) { f.index.db.setShardsReadOnly("test") }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, false, true)
			f.put(t)
			if tt.arm != nil {
				tt.arm(t, f)
			}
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
		}},
		{name: "failed load keeps the saved status", run: func(t *testing.T, f *unloadFixture, cold statusSurfaces) {
			refuse := func() error { return refused }
			f.loadHook.hook.Store(&refuse)
			_, _, err := f.index.GetShard(testCtx(), f.name)
			require.ErrorIs(t, err, refused)
			require.Equal(t, cold, readStatusSurfaces(t, f))
			f.loadHook.hook.Store(nil)
			forceLoad(t, f)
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
			require.Equal(t, cold, readStatusSurfaces(t, f))
		})
	}
}

func TestShardLoadedAfterAnIdleUnloadForgetsItsSavedStatus(t *testing.T) {
	f := newColdStatusFixture(t, false, true)
	f.put(t)
	setManualStatus(storagestate.StatusReadOnly)(t, f)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	forceLoad(t, f)
	require.Equal(t, storagestate.StatusReadOnly, f.lazy.GetStatus())
	setManualStatus(storagestate.StatusReady)(t, f)
	require.NoError(t, f.lazy.Shutdown(testCtx()))
	forceLoad(t, f)
	require.Equal(t, storagestate.StatusReady, f.lazy.GetStatus())
}

func TestTornIdleUnloadIsNotReportedReady(t *testing.T) {
	f := newColdStatusFixture(t, false, true, flatBQ)
	f.put(t)
	replaceLegacyVectorIndex(t, f.lazy.currentShard(), func(v VectorIndex) VectorIndex { return failingShutdownVectorIndex{v} })
	require.False(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))

	require.NotContains(t, []storagestate.Status{storagestate.StatusReady, storagestate.StatusLazyLoading}, f.lazy.GetStatus())
	perNode, _, err := f.index.getShardsStorageStatus(testCtx(), "")
	require.NoError(t, err)
	require.Equal(t, storagestate.StatusUnavailable.String(), perNode[f.name][f.index.Config.NodeName])
	_, err = f.index.IncomingGetShardStatus(testCtx(), f.name)
	require.Error(t, err)
	node, total := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
	require.NotContains(t, []string{storagestate.StatusReady.String(), storagestate.StatusLazyLoading.String()}, node.VectorIndexingStatus)
	require.Equal(t, [3]any{false, int64(0), int64(0)}, [3]any{node.Compressed, node.ObjectCount, total})
}

type readIneligibleFSM struct {
	replicationTypes.ReplicationFSMReader
}

func (readIneligibleFSM) FilterOneShardReplicasRead(string, string, []string) []string { return nil }

func TestReadIneligibleIdleUnloadedReplicaReportsNoStatus(t *testing.T) {
	tests := []struct {
		name   string
		unload bool
	}{
		{name: "loaded"},
		{name: "idle unloaded", unload: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, true, true)
			f.put(t)
			if tt.unload {
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			}
			f.index.SetReplicationFSMReader(readIneligibleFSM{ReplicationFSMReader: f.index.getReplicationFSMReader()})
			status, err := f.index.localShardStatus(testCtx(), f.name)
			require.NoError(t, err)
			require.Empty(t, status)
			require.Equal(t, !tt.unload, f.lazy.isLoaded())
		})
	}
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
		manual    bool
		arm       func(t *testing.T, f *unloadFixture) func()
		wantBusy  bool
	}{
		{name: "create lock held", collector: true, arm: holdCreateLock},
		{name: "create lock held, manual READONLY", collector: true, manual: true, arm: holdCreateLock},
		{name: "unload deciding", collector: true, arm: parkUnloadDeciding},
		{name: "unload deciding, manual READONLY", collector: true, manual: true, arm: parkUnloadDeciding},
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
			if tt.manual {
				setManualStatus(storagestate.StatusReadOnly)(t, f)
			}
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

type countSurfaces struct {
	NodeCount, NodeTotal, Local, Async int64
}

func readCountSurfaces(t *testing.T, f *unloadFixture) countSurfaces {
	t.Helper()
	node, total := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
	local, err := f.index.db.LocalObjectCount(testCtx(), "")
	require.NoError(t, err)
	async, err := f.lazy.ObjectCountAsync(testCtx())
	require.NoError(t, err)
	return countSurfaces{NodeCount: node.ObjectCount, NodeTotal: total, Local: local, Async: async}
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

func TestIdleUnloadedShardCountsWhatAReloadWould(t *testing.T) {
	tests := []struct {
		name        string
		multiTenant bool
		arm         func(t *testing.T, f *unloadFixture)
	}{
		{name: "plain"},
		{name: "plain, multi tenant", multiTenant: true},
		{name: "manual READONLY", arm: setManualStatus(storagestate.StatusReadOnly)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, tt.multiTenant, true)
			putN(t, f, 5)
			if tt.arm != nil {
				tt.arm(t, f)
			}
			for range 2 {
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
				cold := readCountSurfaces(t, f)
				require.Equal(t, countSurfaces{NodeCount: 5, NodeTotal: 5, Local: 5, Async: 5}, cold)
				forceLoad(t, f)
				require.Equal(t, readCountSurfaces(t, f), cold)
			}
		})
	}
}

func TestShardNotIdleUnloadedIsNotCountedCold(t *testing.T) {
	tests := []struct {
		name      string
		collector bool
		run       func(t *testing.T, f *unloadFixture)
	}{
		{name: "never loaded", collector: true, run: func(*testing.T, *unloadFixture) {}},
		{name: "shut down, not idle unloaded", collector: true, run: func(t *testing.T, f *unloadFixture) {
			putN(t, f, 5)
			require.NoError(t, f.lazy.Shutdown(testCtx()))
			primeColdCount(t, f)
		}},
		{name: "collector off, shut down", run: func(t *testing.T, f *unloadFixture) {
			putN(t, f, 5)
			require.NoError(t, f.lazy.Shutdown(testCtx()))
			primeColdCount(t, f)
		}},
		{name: "idle unloaded, then a copy renamed in", collector: true, run: func(t *testing.T, f *unloadFixture) {
			putN(t, f, 5)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			f.lazy.blockLoad(errors.New("copy in progress"))
			f.lazy.clearLoadBlock()
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, false, tt.collector)
			tt.run(t, f)
			require.False(t, f.lazy.isLoaded())
			node, total := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
			local, err := f.index.db.LocalObjectCount(testCtx(), "")
			require.NoError(t, err)
			require.Equal(t, [3]int64{}, [3]int64{node.ObjectCount, total, local})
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
	other := &unloadFixture{addPropertyLazyFixture: f, unloader: u, name: names[1], lazy: shards[names[1]]}
	putN(t, full, 5)
	require.True(t, full.lazy.TryUnload(testCtx(), UnloadRequest{}))
	f.index.usageLimits = usagelimits.NewManager(usagelimits.Config{MaxObjectsCount: runtime.NewDynamicValue(5)}, f.index.db)

	shard, release, err := f.index.GetShard(testCtx(), other.name)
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

func TestIdleUnloadedShardReportsCompressionAsAReloadWould(t *testing.T) {
	tests := []struct {
		name     string
		class    []func(*models.Class)
		wantComp bool
	}{
		{name: "uncompressed"},
		{name: "compressed", class: []func(*models.Class){flatBQ}, wantComp: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newColdStatusFixture(t, false, true, tt.class...)
			f.put(t)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			cold, _ := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
			require.False(t, cold.Loaded)
			forceLoad(t, f)
			live, _ := f.index.shardNodeStatus(testCtx(), f.name, f.lazy, 1, 1)
			require.Equal(t, tt.wantComp, live.Compressed)
			require.Equal(t, live.Compressed, cold.Compressed)
		})
	}
}
