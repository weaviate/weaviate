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
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/proto/api"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/objects"
)

var errInjectedReloadFailure = errors.New("injected reload failure")

type parkedLoads struct {
	calls        atomic.Int64
	entered      chan struct{}
	release      func()
	fail, panics atomic.Bool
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
		if p.panics.CompareAndSwap(true, false) {
			panic("injected load panic")
		}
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

func newIdleUnloadedFixture(t *testing.T) *unloadFixture {
	t.Helper()
	f := newUnloadFixture(t)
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

// holdReload registers a reload flight no goroutine runs yet and returns it once the request start sends joined it.
func holdReload(f *unloadFixture, start func() <-chan shardResult) (*reloadFlight, <-chan shardResult) {
	fl := f.lazy.joinReload(false, func(*reloadFlight) {})
	got := start()
	awaitState(func() bool { return reloadJoined(f.lazy) == 2 })
	return fl, got
}

func runReloadAsync(f *unloadFixture, fl *reloadFlight) {
	enterrors.GoWrapper(func() { f.index.runReloadFlight(f.lazy, fl) }, f.index.logger)
}

// awaitState polls cond with no deadline; a state never reached fails the run through go test -timeout.
func awaitState(cond func() bool) {
	for !cond() {
		runtime.Gosched()
	}
}

// expiringContext is a context whose deadline passes only when expire is called.
type expiringContext struct {
	context.Context
	done chan struct{}
}

func newExpiringContext(parent context.Context) (*expiringContext, func()) {
	c := &expiringContext{Context: parent, done: make(chan struct{})}
	return c, sync.OnceFunc(func() { close(c.done) })
}

func (c *expiringContext) Done() <-chan struct{} { return c.done }

func (c *expiringContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// Wait-reason headers of a goroutine dump, for a goroutine parked on a mutex.
const (
	parkedOnMutex   = "[sync.Mutex.Lock"
	parkedOnRWRLock = "[sync.RWMutex.RLock"
)

// awaitGoroutines polls the goroutine dump with no deadline until n goroutines show every part;
// callers pass a frame of their own so goroutines of other tests never match.
func awaitGoroutines(n int, parts ...string) {
	awaitState(func() bool { return goroutinesShowing(parts...) == n })
}

// calledOn is the dump frame of method on receiver recv, for a goroutine that production code, not the test, started.
func calledOn(method string, recv any) string {
	return fmt.Sprintf("%s(%p", method, recv)
}

// goroutineDump is the buffer every poll reuses, grown to fit the largest dump.
var goroutineDump struct {
	sync.Mutex
	buf []byte
}

func goroutinesShowing(parts ...string) int {
	goroutineDump.Lock()
	defer goroutineDump.Unlock()
	if goroutineDump.buf == nil {
		goroutineDump.buf = make([]byte, 1<<20)
	}
	size := runtime.Stack(goroutineDump.buf, true)
	for size == len(goroutineDump.buf) {
		goroutineDump.buf = make([]byte, 2*len(goroutineDump.buf))
		size = runtime.Stack(goroutineDump.buf, true)
	}
	count := 0
	for g := range bytes.SplitSeq(goroutineDump.buf[:size], []byte("\n\n")) {
		if showsAll(g, parts) {
			count++
		}
	}
	return count
}

func showsAll(stack []byte, parts []string) bool {
	for _, p := range parts {
		if !bytes.Contains(stack, []byte(p)) {
			return false
		}
	}
	return true
}

func TestDetachedReloadEndsWithTheCallersContext(t *testing.T) {
	tests := []struct {
		name                string
		timeout, background bool
		wantErr             error
	}{
		{name: "deadline shorter than the load", timeout: true, wantErr: context.DeadlineExceeded},
		{name: "cancelled mid-load", wantErr: context.Canceled},
		{name: "background request cancelled mid-load", background: true, wantErr: context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleUnloadedFixture(t)
			f.lazy.lastAccess.Store(0)
			park := parkLoads(t, f)
			ctx := context.Background()
			if tt.background {
				ctx = withBackgroundShardAccess(ctx)
			}
			ctx, cancel := context.WithCancel(ctx)
			if tt.timeout {
				ctx, cancel = newExpiringContext(context.Background())
			}
			defer cancel()

			got := getShardAsync(ctx, f)
			park.awaitEntered(t)
			awaitState(func() bool { return reloadJoined(f.lazy) == 1 })
			cancel()
			r := awaitResult(t, got, 5*time.Second)
			r.release()
			require.ErrorIs(t, r.err, tt.wantErr)
			require.Nil(t, r.shard)

			park.release()
			require.Eventually(t, func() bool { return currentReload(f.lazy) == nil }, 10*time.Second, time.Millisecond)
			loaded := f.lazy.currentShard()
			require.NotNil(t, loaded, "the load outlives the request")
			require.Zero(t, loaded.inUseCounter.Load(), "a cancelled request leaks no pin")
			if tt.background {
				require.Zero(t, f.lazy.LastAccess(), "background work does not count as access")
			} else {
				require.Positive(t, f.lazy.LastAccess(), "a request that gave up waiting still counts as access")
				require.False(t, f.lazy.TryUnload(testCtx(), UnloadRequest{IdleTTL: time.Hour}), "the next sweep keeps what a request reloaded")
			}
			forceLoad(t, f)
			require.Same(t, loaded, f.lazy.currentShard())
			require.EqualValues(t, 1, park.calls.Load())
		})
	}
}

func TestDetachedReloadIsSharedByConcurrentRequests(t *testing.T) {
	tests := []struct {
		name         string
		fail, panics bool
		wantErr      error
	}{
		{name: "success reaches every waiter"},
		{name: "failure reaches every waiter and is not cached", fail: true, wantErr: errInjectedReloadFailure},
		{name: "panic reaches every waiter and is not cached", panics: true, wantErr: errReloadFlightPanicked},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
			f := newIdleUnloadedFixture(t)
			f.lazy.lastAccess.Store(0)
			park := parkLoads(t, f)
			park.fail.Store(tt.fail)
			park.panics.Store(tt.panics)

			results := make([]<-chan shardResult, 8)
			for i := range results {
				results[i] = getShardAsync(testCtx(), f)
			}
			park.awaitEntered(t)
			require.Eventually(t, func() bool { return reloadJoined(f.lazy) == len(results) }, 10*time.Second, time.Millisecond)
			park.release()
			for _, ch := range results {
				r := awaitResult(t, ch, 10*time.Second)
				r.release()
				if tt.wantErr != nil {
					require.ErrorIs(t, r.err, tt.wantErr)
					require.Nil(t, r.shard)
				} else {
					require.NoError(t, r.err)
					require.Same(t, f.lazy, r.shard)
				}
			}
			require.EqualValues(t, 1, park.calls.Load(), "one load for every concurrent request")
			require.Nil(t, currentReload(f.lazy))
			if tt.wantErr != nil {
				require.Nil(t, f.lazy.currentShard())
				require.True(t, f.lazy.idleUnloaded.Load())
				park.fail.Store(false)
				forceLoad(t, f)
				require.EqualValues(t, 2, park.calls.Load())
			}
			require.Zero(t, f.lazy.currentShard().inUseCounter.Load())
			require.Positive(t, f.lazy.LastAccess())
		})
	}
}

func TestRequestWithADoneContextLoadsOnlyANeverLoadedWrapperInline(t *testing.T) {
	for _, idle := range []bool{false, true} {
		t.Run(map[bool]string{false: "never loaded", true: "idle unloaded"}[idle], func(t *testing.T) {
			f := newUnloadFixture(t)
			if idle {
				f.put(t)
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			}
			calls := countLoads(f)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, release, err := f.index.GetShard(ctx, f.name)
			release()
			require.Nil(t, currentReload(f.lazy))
			if idle {
				require.ErrorIs(t, err, context.Canceled, "a done context starts no reload")
				require.Zero(t, calls.Load())
				return
			}
			require.NoError(t, err, "a first load runs inside the request")
			require.EqualValues(t, 1, calls.Load())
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

func TestDetachedReloadLoadsOnlyAMappedWrapperOfAnOpenIndexAndNamespace(t *testing.T) {
	coldApply := func(t *testing.T, f *unloadFixture) {
		_, err := f.index.UnloadLocalShard(testCtx(), f.name)
		require.NoError(t, err)
	}
	namespace := func(state api.NamespaceState) func(*testing.T, *unloadFixture) {
		return func(t *testing.T, f *unloadFixture) { f.index.namespacesExister.(*reloadNamespace).set(state) }
	}
	tests := []struct {
		name    string
		leave   func(t *testing.T, f *unloadFixture)
		wantErr error
	}{
		{name: "COLD apply", leave: coldApply, wantErr: errShardRemovedDuringReload},
		{name: "COLD then HOT apply", leave: func(t *testing.T, f *unloadFixture) {
			coldApply(t, f)
			require.NoError(t, f.index.LoadLocalShardForTenantProcess(testCtx(), f.name))
		}},
		{name: "drop", leave: func(t *testing.T, f *unloadFixture) { require.NoError(t, f.index.drop()) }, wantErr: errAlreadyShutdown},
		{name: "index shutdown keeping the wrapper mapped", leave: func(t *testing.T, f *unloadFixture) { require.NoError(t, f.index.Shutdown(testCtx())) }, wantErr: errAlreadyShutdown},
		{name: "namespace suspended", leave: namespace(api.NamespaceStateSuspended), wantErr: namespaces.ErrNamespaceSuspended},
		{name: "namespace deleting", leave: namespace(api.NamespaceStateDeleting), wantErr: namespaces.ErrNamespaceDeleting},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ns := &reloadNamespace{}
			ns.set(api.NamespaceStateActive)
			f := newColdStatusFixtureWith(t, false, true, func(db *DB) { db.namespacesExister = ns },
				func(c *models.Class) { c.Class = "alpha:Reload" })
			f.put(t)
			require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			calls := countLoads(f)
			fl, got := holdReload(f, func() <-chan shardResult { return getShardAsync(testCtx(), f) })
			tt.leave(t, f)
			runReloadAsync(f, fl)

			r := <-got
			defer r.release()
			if tt.wantErr != nil {
				require.ErrorIs(t, r.err, tt.wantErr)
			} else {
				require.NoError(t, r.err)
				require.NotSame(t, f.lazy, r.shard)
				require.Same(t, f.index.shards.Load(f.name), r.shard)
			}
			require.Zero(t, calls.Load(), "a wrapper out of the map, of a closed index or of a closed namespace never loads")
			require.Nil(t, f.lazy.currentShard())
			require.Nil(t, currentReload(f.lazy))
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
			awaitResult(t, got, 5*time.Second).release()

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
					<-park.entered
					left := make(chan struct{})
					enterrors.GoWrapper(func() { tt.leave(t, f); close(left) }, f.index.logger)
					awaitState(func() bool {
						if f.index.shardCreateLocks.TryRLock(f.name) {
							f.index.shardCreateLocks.RUnlock(f.name)
							return false
						}
						return true
					})
					park.release()
					<-left
				} else {
					var fl *reloadFlight
					fl, got = holdReload(f, func() <-chan shardResult { return req.start(f, &remote) })
					tt.leave(t, f)
					runReloadAsync(f, fl)
				}

				r := <-got
				r.release()
				require.ErrorIs(t, r.err, errAlreadyShutdown)
				require.ErrorAs(t, r.err, &enterrors.ErrUnprocessable{}, "a retriable 422 between replicas")
				require.ErrorAs(t, r.err, &objects.ErrMultiTenancy{}, "a 422 to clients, as for an inactive tenant")
				require.False(t, remote.Load(), "a removed local shard does not send the request to a remote replica")
				require.Nil(t, f.index.shards.Load(f.name), "a request that waited on the reload re-created a removed shard")
				_, statErr := os.Stat(shardPath(f.index.path(), f.name))
				require.Equal(t, tt.wantDir, statErr == nil)
			})
		}
	}
}

func TestDetachedReloadRetriesAShardUnloadedBeforeTheWaiterPins(t *testing.T) {
	f := newIdleUnloadedFixture(t)
	calls := countLoads(f)
	fl, got := holdReload(f, func() <-chan shardResult { return getShardAsync(testCtx(), f) })
	require.NoError(t, f.index.enterRead())
	err := f.index.reloadUnderCreateLock(f.lazy, fl)
	f.index.exitRead()
	require.NoError(t, err)
	require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}), "the first reload's shard unloads before the waiter pins it")
	f.lazy.finishReload(fl, err)
	r := <-got
	r.release()
	require.NoError(t, r.err)
	require.Same(t, f.lazy, r.shard)
	require.EqualValues(t, 2, calls.Load(), "the waiter starts a second reload")
	require.NotNil(t, f.lazy.currentShard())
}

func TestRequestDuringAnUnloadTeardownWaitsOnlyWithinItsContext(t *testing.T) {
	f := newUnloadFixture(t)
	f.put(t)
	release, unloaded := unloadParkedInTeardown(t, f.lazy)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := getShardAsync(ctx, f)
	awaitState(func() bool { return reloadJoined(f.lazy) == 1 })
	cancel()
	r := <-got
	r.release()
	require.ErrorIs(t, r.err, context.Canceled)
	release()
	require.True(t, <-unloaded)

	_, err := f.index.UnloadLocalShard(testCtx(), f.name)
	require.NoError(t, err, "a COLD apply proceeds after the teardown")
	awaitState(func() bool { return currentReload(f.lazy) == nil })
	require.Nil(t, f.lazy.currentShard())
}

func TestTeardownFailingUnderAWaitingReloadSurfacesTheTornShard(t *testing.T) {
	f := newUnloadFixture(t)
	f.put(t)
	replaceLegacyVectorIndex(t, f.lazy.currentShard(), func(v VectorIndex) VectorIndex { return failingShutdownVectorIndex{v} })
	release, unloaded := unloadParkedInTeardown(t, f.lazy)
	got := getOrInitShardAsync(testCtx(), f)
	awaitState(func() bool { return reloadJoined(f.lazy) == 1 })
	release()
	require.False(t, <-unloaded)
	r := <-got
	r.release()
	require.ErrorContains(t, r.err, "injected vector index shutdown failure")
	require.Nil(t, currentReload(f.lazy))
}
