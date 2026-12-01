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
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/proto/api"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/objects"
)

var errInjectedReloadFailure = errors.New("injected reload failure")

type parkedLoads struct {
	calls   atomic.Int64
	entered chan struct{}
	release func()
	fail    atomic.Bool
}

func parkLoads(t *testing.T, f *unloadFixture) *parkedLoads {
	t.Helper()
	gate := make(chan struct{})
	p := &parkedLoads{entered: make(chan struct{}, 64), release: sync.OnceFunc(func() { close(gate) })}
	t.Cleanup(p.release)
	hook := func() error {
		p.calls.Add(1)
		p.entered <- struct{}{}
		<-gate
		if p.fail.Load() {
			return errInjectedReloadFailure
		}
		return nil
	}
	f.loadHook.hook.Store(&hook)
	return p
}

func (p *parkedLoads) awaitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-p.entered:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "no load started")
	}
}

func newIdleUnloadedFixture(t *testing.T, opts ...func(*Config)) *unloadFixture {
	t.Helper()
	f := newUnloadFixture(t, opts...)
	f.put(t)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	require.True(t, f.lazy.idleUnloaded.Load())
	return f
}

type shardResult struct {
	shard   ShardLike
	release func()
	err     error
}

func getShardAsync(ctx context.Context, f *unloadFixture) <-chan shardResult {
	return pinAsync(f, func() (ShardLike, func(), error) { return f.index.GetShard(ctx, f.name) })
}

func getOrInitShardAsync(ctx context.Context, f *unloadFixture) <-chan shardResult {
	return pinAsync(f, func() (ShardLike, func(), error) { return f.index.getOrInitShard(ctx, f.name) })
}

func pinAsync(f *unloadFixture, get func() (ShardLike, func(), error)) <-chan shardResult {
	out := make(chan shardResult, 1)
	enterrors.GoWrapper(func() {
		shard, release, err := get()
		out <- shardResult{shard: shard, release: release, err: err}
	}, f.index.logger)
	return out
}

func countLoads(f *unloadFixture) *atomic.Int64 {
	var calls atomic.Int64
	count := func() error { calls.Add(1); return nil }
	f.loadHook.hook.Store(&count)
	return &calls
}

func awaitResult(t *testing.T, ch <-chan shardResult, within time.Duration) shardResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(within):
		require.FailNow(t, "the request did not return in time")
		return shardResult{}
	}
}

func reloadJoined(l *LazyLoadShard) int {
	l.reloadMu.Lock()
	defer l.reloadMu.Unlock()
	if l.reload == nil {
		return 0
	}
	return l.reload.joined
}

func currentReload(l *LazyLoadShard) *reloadFlight {
	l.reloadMu.Lock()
	defer l.reloadMu.Unlock()
	return l.reload
}

func TestDetachedReloadEndsWithTheCallersContext(t *testing.T) {
	tests := []struct {
		name        string
		ctx         func() (context.Context, context.CancelFunc)
		cancel      bool
		wantErr     error
		wantStamped bool
	}{
		{
			name: "deadline shorter than the load",
			ctx: func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 100*time.Millisecond)
			},
			wantErr:     context.DeadlineExceeded,
			wantStamped: true,
		},
		{
			name:        "cancelled mid-load",
			ctx:         func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) },
			cancel:      true,
			wantErr:     context.Canceled,
			wantStamped: true,
		},
		{
			name: "background request cancelled mid-load",
			ctx: func() (context.Context, context.CancelFunc) {
				return context.WithCancel(withBackgroundShardAccess(context.Background()))
			},
			cancel:  true,
			wantErr: context.Canceled,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleUnloadedFixture(t)
			f.lazy.lastAccess.Store(0)
			park := parkLoads(t, f)
			ctx, cancel := tt.ctx()
			defer cancel()

			got := getShardAsync(ctx, f)
			park.awaitEntered(t)
			if tt.cancel {
				cancel()
			}
			r := awaitResult(t, got, 5*time.Second)
			require.ErrorIs(t, r.err, tt.wantErr)
			require.Nil(t, r.shard)
			r.release()

			park.release()
			require.Eventually(t, func() bool { return f.lazy.currentShard() != nil }, 10*time.Second, time.Millisecond)
			require.Eventually(t, func() bool { return currentReload(f.lazy) == nil }, 10*time.Second, time.Millisecond)
			loaded := f.lazy.currentShard()
			require.EqualValues(t, 1, park.calls.Load(), "the load outlives the request and runs once")
			if tt.wantStamped {
				require.Positive(t, f.lazy.LastAccess(), "a request that gave up waiting still counts as access")
				require.False(t, f.lazy.TryUnload(testCtx(), UnloadRequest{IdleTTL: time.Hour}), "the next sweep keeps what a request reloaded")
			} else {
				require.Zero(t, f.lazy.LastAccess(), "background work does not count as access")
			}
			require.Zero(t, loaded.inUseCounter.Load(), "a cancelled request leaks no pin")

			shard, release, err := f.index.GetShard(testCtx(), f.name)
			require.NoError(t, err)
			require.Same(t, f.lazy, shard)
			release()
			require.Same(t, loaded, f.lazy.currentShard())
			require.EqualValues(t, 1, park.calls.Load())
			require.Positive(t, f.lazy.LastAccess(), "the next request stamps access")
		})
	}
}

func TestDetachedReloadIsSharedByConcurrentRequests(t *testing.T) {
	tests := []struct {
		name     string
		requests int
		fail     bool
	}{
		{name: "success reaches every waiter", requests: 8},
		{name: "failure reaches every waiter", requests: 8, fail: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleUnloadedFixture(t)
			f.lazy.lastAccess.Store(0)
			park := parkLoads(t, f)
			park.fail.Store(tt.fail)

			results := make([]<-chan shardResult, tt.requests)
			for i := range results {
				results[i] = getShardAsync(testCtx(), f)
			}
			park.awaitEntered(t)
			require.Eventually(t, func() bool { return reloadJoined(f.lazy) == tt.requests }, 10*time.Second, time.Millisecond)
			park.release()

			for _, ch := range results {
				r := awaitResult(t, ch, 10*time.Second)
				if tt.fail {
					require.ErrorIs(t, r.err, errInjectedReloadFailure)
					require.Nil(t, r.shard)
				} else {
					require.NoError(t, r.err)
					require.Same(t, f.lazy, r.shard)
				}
				r.release()
			}
			require.EqualValues(t, 1, park.calls.Load(), "one load for every concurrent request")
			require.Nil(t, currentReload(f.lazy))

			if tt.fail {
				require.Nil(t, f.lazy.currentShard())
				require.True(t, f.lazy.idleUnloaded.Load())
				park.fail.Store(false)
				shard, release, err := f.index.GetShard(testCtx(), f.name)
				require.NoError(t, err, "a failed reload is not cached")
				require.Same(t, f.lazy, shard)
				release()
				require.EqualValues(t, 2, park.calls.Load())
			}
			loaded := f.lazy.currentShard()
			require.NotNil(t, loaded)
			require.Zero(t, loaded.inUseCounter.Load())
			require.Positive(t, f.lazy.LastAccess())
		})
	}
}

func TestNeverLoadedWrapperKeepsTheInlineLoad(t *testing.T) {
	f := newUnloadFixture(t)
	park := parkLoads(t, f)
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	<-ctx.Done()

	got := getShardAsync(ctx, f)
	park.awaitEntered(t)
	require.Nil(t, currentReload(f.lazy), "a first load runs inside the request")
	select {
	case r := <-got:
		r.release()
		require.FailNow(t, "the inline load returned before the load finished", "err: %v", r.err)
	case <-time.After(200 * time.Millisecond):
	}
	park.release()
	r := awaitResult(t, got, 10*time.Second)
	require.NoError(t, r.err)
	require.Same(t, f.lazy, r.shard)
	r.release()
	require.NotNil(t, f.lazy.currentShard())
	require.EqualValues(t, 1, park.calls.Load())
}

func TestDetachedReloadLoadsOnlyAMappedWrapperOfAnOpenIndex(t *testing.T) {
	tests := []struct {
		name    string
		leave   func(t *testing.T, f *unloadFixture)
		wantErr error
		want    func(t *testing.T, f *unloadFixture, shard ShardLike)
	}{
		{
			name: "COLD apply",
			leave: func(t *testing.T, f *unloadFixture) {
				_, err := f.index.UnloadLocalShard(testCtx(), f.name)
				require.NoError(t, err)
			},
			want: func(t *testing.T, f *unloadFixture, shard ShardLike) { require.Nil(t, shard) },
		},
		{
			name: "COLD then HOT apply",
			leave: func(t *testing.T, f *unloadFixture) {
				_, err := f.index.UnloadLocalShard(testCtx(), f.name)
				require.NoError(t, err)
				require.NoError(t, f.index.LoadLocalShardForTenantProcess(testCtx(), f.name))
			},
			want: func(t *testing.T, f *unloadFixture, shard ShardLike) {
				require.NotNil(t, shard)
				require.NotSame(t, f.lazy, shard)
				require.Same(t, f.index.shards.Load(f.name), shard)
			},
		},
		{
			name:    "drop",
			leave:   func(t *testing.T, f *unloadFixture) { require.NoError(t, f.index.drop()) },
			wantErr: errAlreadyShutdown,
		},
		{
			name:    "index shutdown keeping the wrapper mapped",
			leave:   func(t *testing.T, f *unloadFixture) { require.NoError(t, f.index.Shutdown(testCtx())) },
			wantErr: errAlreadyShutdown,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleUnloadedFixture(t)
			var calls atomic.Int64
			count := func() error { calls.Add(1); return nil }
			f.loadHook.hook.Store(&count)
			f.lazy.reloadFlightHook = func() { tt.leave(t, f) }

			r := awaitResult(t, getShardAsync(testCtx(), f), 10*time.Second)
			defer r.release()
			if tt.wantErr != nil {
				require.ErrorIs(t, r.err, tt.wantErr)
			} else {
				require.NoError(t, r.err)
				tt.want(t, f, r.shard)
			}
			require.Zero(t, calls.Load(), "a wrapper out of the map or of a closed index never loads")
			require.Nil(t, f.lazy.currentShard())
			require.Nil(t, currentReload(f.lazy))
		})
	}
}

type reloadNamespace struct {
	state atomic.Pointer[api.NamespaceState]
}

func (s *reloadNamespace) GetNamespace(name string) (api.Namespace, bool) {
	return api.Namespace{Name: name, State: *s.state.Load()}, true
}

func (s *reloadNamespace) set(state api.NamespaceState) { s.state.Store(&state) }

func TestDetachedReloadRefusesANamespaceSuspendedMidFlight(t *testing.T) {
	tests := []struct {
		name    string
		state   api.NamespaceState
		wantErr error
	}{
		{name: "suspended", state: api.NamespaceStateSuspended, wantErr: namespaces.ErrNamespaceSuspended},
		{name: "deleting", state: api.NamespaceStateDeleting, wantErr: namespaces.ErrNamespaceDeleting},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ns := &reloadNamespace{}
			ns.set(api.NamespaceStateActive)
			u := newFakeShardUnloader()
			repo, migrator, schemaGetter := newLazyLoadRepo(t, singleShardState(), withShardUnloader(u))
			t.Cleanup(func() { repo.Shutdown(context.Background()) })
			repo.namespacesExister = ns
			class := newClassWithWarmProp("alpha:Reload")
			require.NoError(t, migrator.AddClass(testCtx(), class))
			schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{newClassWithWarmProp("alpha:Reload")}}}
			index := repo.GetIndex(testCtx(), schema.ClassName(class.Class))
			require.NotNil(t, index)
			f := &unloadFixture{addPropertyLazyFixture: &addPropertyLazyFixture{migrator: migrator, index: index}, unloader: u}
			for name, lazy := range f.coldShards(t) {
				f.name, f.lazy = name, lazy
			}
			f.loadHook = &hookedAllocChecker{AllocChecker: f.lazy.memMonitor}
			f.lazy.memMonitor = f.loadHook
			f.put(t)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))

			var calls atomic.Int64
			count := func() error { calls.Add(1); return nil }
			f.loadHook.hook.Store(&count)
			f.lazy.reloadFlightHook = func() { ns.set(tt.state) }

			r := awaitResult(t, getShardAsync(testCtx(), f), 10*time.Second)
			r.release()
			require.ErrorIs(t, r.err, tt.wantErr)
			require.Zero(t, calls.Load(), "the reload re-checks the namespace before it loads")
			require.Nil(t, f.lazy.currentShard())
		})
	}
}

func TestIndexCloseWaitsForADetachedReload(t *testing.T) {
	tests := []struct {
		name        string
		close       func(f *unloadFixture) error
		wantCleared bool
	}{
		{name: "Index.Shutdown", close: func(f *unloadFixture) error { return f.index.Shutdown(testCtx()) }, wantCleared: true},
		{name: "drop", close: func(f *unloadFixture) error { return f.index.drop() }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleUnloadedFixture(t)
			park := parkLoads(t, f)
			ctx, cancel := context.WithCancel(context.Background())
			got := getShardAsync(ctx, f)
			park.awaitEntered(t)
			flight := currentReload(f.lazy)
			require.NotNil(t, flight)
			cancel()
			r := awaitResult(t, got, 5*time.Second)
			require.ErrorIs(t, r.err, context.Canceled)
			r.release()

			closed := make(chan error, 1)
			enterrors.GoWrapper(func() { closed <- tt.close(f) }, f.index.logger)
			select {
			case err := <-closed:
				require.FailNow(t, "the close returned while the reload ran", "err: %v", err)
			case <-time.After(200 * time.Millisecond):
			}
			park.release()
			select {
			case err := <-closed:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				require.FailNow(t, "the close never returned")
			}
			select {
			case <-flight.done:
			default:
				require.FailNow(t, "the reload outlived the close")
			}
			require.NoError(t, flight.err)
			require.Nil(t, currentReload(f.lazy))
			if tt.wantCleared {
				require.Nil(t, f.lazy.currentShard(), "the close shut the reloaded shard")
			}
		})
	}
}

func TestDetachedReloadNeverRecreatesAShardRemovedMeanwhile(t *testing.T) {
	coldApply := func(t *testing.T, f *unloadFixture) {
		_, err := f.index.UnloadLocalShard(testCtx(), f.name)
		assert.NoError(t, err)
	}
	tenantDelete := func(t *testing.T, f *unloadFixture) { assert.NoError(t, f.index.dropShards([]string{f.name})) }
	removals := []struct {
		name    string
		leave   func(t *testing.T, f *unloadFixture)
		midLoad bool
		wantDir bool
	}{
		{name: "COLD apply before the reload locks", leave: coldApply, wantDir: true},
		{name: "COLD apply during the load", leave: coldApply, midLoad: true, wantDir: true},
		{name: "tenant delete before the reload locks", leave: tenantDelete},
		{name: "tenant delete during the load", leave: tenantDelete, midLoad: true},
	}
	requests := []struct {
		name  string
		start func(f *unloadFixture, remote *atomic.Bool) <-chan shardResult
	}{
		{name: "write", start: func(f *unloadFixture, _ *atomic.Bool) <-chan shardResult { return getOrInitShardAsync(testCtx(), f) }},
		{name: "read", start: func(f *unloadFixture, remote *atomic.Bool) <-chan shardResult {
			return pinAsync(f, func() (ShardLike, func(), error) {
				err := f.index.withShardOrRemote(testCtx(), "", f.name, localShardOperationRead, 0,
					func(ShardLike) error { return errors.New("read a re-created local shard") },
					func() error { remote.Store(true); return nil })
				return nil, func() {}, err
			})
		}},
	}
	for _, tt := range removals {
		for _, req := range requests {
			t.Run(tt.name+"/"+req.name, func(t *testing.T) {
				f := newIdleUnloadedFixture(t)
				var remote atomic.Bool
				var got <-chan shardResult
				if tt.midLoad {
					park := parkLoads(t, f)
					got = req.start(f, &remote)
					park.awaitEntered(t)
					left := make(chan struct{})
					enterrors.GoWrapper(func() { tt.leave(t, f); close(left) }, f.index.logger)
					require.Eventually(t, func() bool {
						if f.index.shardCreateLocks.TryRLock(f.name) {
							f.index.shardCreateLocks.RUnlock(f.name)
							return false
						}
						return true
					}, 10*time.Second, time.Millisecond)
					park.release()
					select {
					case <-left:
					case <-time.After(10 * time.Second):
						require.FailNow(t, "the removal never finished")
					}
				} else {
					f.lazy.reloadFlightHook = func() { tt.leave(t, f) }
					got = req.start(f, &remote)
				}

				r := awaitResult(t, got, 10*time.Second)
				r.release()
				require.ErrorIs(t, r.err, errAlreadyShutdown)
				require.ErrorAs(t, r.err, &enterrors.ErrUnprocessable{}, "a retriable 422 between replicas")
				require.ErrorAs(t, r.err, &objects.ErrMultiTenancy{}, "a 422 to clients, as for an inactive tenant")
				require.Nil(t, r.shard)
				require.False(t, remote.Load(), "a removed local shard does not send the request to a remote replica")
				require.Nil(t, f.index.shards.Load(f.name), "a request that waited on the reload re-created a removed shard")
				_, statErr := os.Stat(shardPath(f.index.path(), f.name))
				require.Equal(t, tt.wantDir, statErr == nil)
				require.Nil(t, currentReload(f.lazy))
			})
		}
	}
}

func TestDetachedReloadIsNotStartedForADoneContext(t *testing.T) {
	f := newIdleUnloadedFixture(t)
	calls := countLoads(f)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	shard, release, err := f.index.GetShard(ctx, f.name)
	release()
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, shard)
	require.Nil(t, currentReload(f.lazy))
	require.Zero(t, calls.Load())
	require.Nil(t, f.lazy.currentShard())
}

func TestDetachedReloadRetriesAShardUnloadedBeforeTheWaiterPins(t *testing.T) {
	f := newIdleUnloadedFixture(t)
	calls := countLoads(f)
	var once sync.Once
	var unloaded atomic.Bool
	f.lazy.reloadDoneHook = func() {
		once.Do(func() { unloaded.Store(f.lazy.TryUnload(context.Background(), UnloadRequest{})) })
	}
	shard, release, err := f.index.GetShard(testCtx(), f.name)
	require.NoError(t, err)
	require.Same(t, f.lazy, shard)
	release()
	require.True(t, unloaded.Load(), "the first reload's shard unloaded before the waiter pinned it")
	require.EqualValues(t, 2, calls.Load(), "the waiter starts a second reload")
	require.NotNil(t, f.lazy.currentShard())
	require.Nil(t, currentReload(f.lazy))
}

func TestRequestDuringAnUnloadTeardownWaitsOnlyWithinItsContext(t *testing.T) {
	f := newUnloadFixture(t)
	f.put(t)
	var r shardResult
	f.lazy.unloadMarkedHook = func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		r = awaitResult(t, getShardAsync(ctx, f), 5*time.Second)
	}
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	require.ErrorIs(t, r.err, context.DeadlineExceeded)
	r.release()

	_, err := f.index.UnloadLocalShard(testCtx(), f.name)
	require.NoError(t, err, "a COLD apply proceeds after the teardown")
	require.Nil(t, f.index.shards.Load(f.name))
	require.Eventually(t, func() bool { return currentReload(f.lazy) == nil }, 10*time.Second, time.Millisecond)
	require.Nil(t, f.lazy.currentShard())
}

func TestTeardownFailingUnderAWaitingReloadSurfacesTheTornShard(t *testing.T) {
	f := newUnloadFixture(t)
	f.put(t)
	replaceLegacyVectorIndex(t, f.lazy.currentShard(), func(v VectorIndex) VectorIndex { return failingShutdownVectorIndex{v} })
	var got <-chan shardResult
	f.lazy.unloadMarkedHook = func() {
		got = getOrInitShardAsync(testCtx(), f)
		require.Eventually(t, func() bool { return reloadJoined(f.lazy) == 1 }, 10*time.Second, time.Millisecond)
	}
	require.False(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
	r := awaitResult(t, got, 10*time.Second)
	r.release()
	require.ErrorContains(t, r.err, "injected vector index shutdown failure")
	require.Nil(t, r.shard)
	require.Nil(t, currentReload(f.lazy))
}

func TestReloadPanicReachesTheWaitersAndIsNotCached(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	f := newIdleUnloadedFixture(t)
	var panicked atomic.Bool
	hook := func() error {
		if panicked.CompareAndSwap(false, true) {
			panic("injected load panic")
		}
		return nil
	}
	f.loadHook.hook.Store(&hook)
	shard, release, err := f.index.GetShard(testCtx(), f.name)
	release()
	require.ErrorIs(t, err, errReloadFlightPanicked)
	require.Nil(t, shard)
	require.Nil(t, currentReload(f.lazy))
	require.Nil(t, f.lazy.currentShard())

	shard, release, err = f.index.GetShard(testCtx(), f.name)
	require.NoError(t, err)
	require.Same(t, f.lazy, shard)
	release()
}
