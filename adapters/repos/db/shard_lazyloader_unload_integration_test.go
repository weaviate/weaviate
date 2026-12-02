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

//go:build integrationTest

package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/shardmeta"
	"github.com/weaviate/weaviate/cluster/proto/api"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/replica"
)

var (
	unloadRaceTolerated = []error{errShardStillInUse, errShutdownInProgress, errAlreadyShutdown}
	errTwoPhaseTaskLost = errors.New("prepared task lost before commit")
	errPinnedShardShut  = errors.New("pin handed out a shut shard")
)

type unloadRace struct {
	t    *testing.T
	f    *unloadFixture
	mu   sync.Mutex
	ids  []strfmt.UUID
	errs []error
	ok   sync.Map
}

func (r *unloadRace) counter(op string) *atomic.Int64 {
	c, _ := r.ok.LoadOrStore(op, &atomic.Int64{})
	return c.(*atomic.Int64)
}

func (r *unloadRace) record(op string, err error, tolerated ...error) {
	if err == nil {
		r.counter(op).Add(1)
		return
	}
	for _, e := range append(tolerated, unloadRaceTolerated...) {
		if errors.Is(err, e) {
			return
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs = append(r.errs, fmt.Errorf("%s: %w", op, err))
}

func (r *unloadRace) addID(id strfmt.UUID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ids = append(r.ids, id)
}

func (r *unloadRace) someID() strfmt.UUID {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ids[len(r.ids)/2]
}

// withShard pins the shard, loading it, or with create also creating it, and runs fn on it.
func (r *unloadRace) withShard(create bool, fn func(ShardLike) error) error {
	get := r.f.index.GetShard
	if create {
		get = r.f.index.getOrInitShard
	}
	shard, release, err := get(context.Background(), r.f.name)
	defer release()
	if err != nil || shard == nil {
		return err
	}
	return fn(shard)
}

type unloadContender struct {
	name      string
	run       func(r *unloadRace) error
	tolerated []error
}

func unloaderLoop(r *unloadRace) error {
	l, ok := r.f.index.shards.Load(r.f.name).(*LazyLoadShard)
	if !ok {
		return nil
	}
	if l.TryUnload(context.Background(), UnloadRequest{}) {
		r.counter("unloaded").Add(1)
		return nil
	}
	r.counter("refused").Add(1)
	if s := l.currentShard(); s != nil && s.teardownError() != nil {
		return fmt.Errorf("torn shard: %w", s.teardownError())
	}
	return nil
}

func readerLoop(r *unloadRace) error {
	id := r.someID()
	return r.withShard(false, func(s ShardLike) error {
		if exists, err := s.Exists(context.Background(), id); err != nil || !exists {
			return errors.Join(err, fmt.Errorf("object %s lost", id))
		}
		return nil
	})
}

func wrapperPinLoop(createLocked bool) func(r *unloadRace) error {
	return func(r *unloadRace) error {
		if createLocked {
			r.f.index.shardCreateLocks.RLock(r.f.name)
			defer r.f.index.shardCreateLocks.RUnlock(r.f.name)
		}
		release, err := r.f.lazy.preventShutdown()
		if err != nil {
			if createLocked {
				return fmt.Errorf("pin under the create lock: %s", err.Error())
			}
			return err
		}
		defer release()
		if s := r.f.lazy.currentShard(); s == nil || s.shut.Load() {
			return errPinnedShardShut
		}
		return nil
	}
}

func unloadContenders() []unloadContender {
	ctx := context.Background()
	idx := func(r *unloadRace) (*Index, string, string) {
		return r.f.index, r.f.index.Config.ClassName.String(), r.f.name
	}
	return []unloadContender{
		{name: "reads", run: readerLoop},
		{name: "writes", run: func(r *unloadRace) error {
			return r.withShard(true, func(s ShardLike) error {
				obj := testObject(r.f.index.Config.ClassName.String())
				if err := s.PutObject(ctx, obj); err != nil {
					return err
				}
				r.addID(obj.ID())
				return nil
			})
		}},
		// A shard shutdown drops a prepared task, idle unload and COLD alike; the shutdown fix owns it.
		{name: "2pc prepare then commit", tolerated: []error{errTwoPhaseTaskLost}, run: func(r *unloadRace) error {
			i, class, name := idx(r)
			obj := testObject(class)
			reqID := string(obj.ID())
			if resp := i.ReplicateObject(ctx, name, reqID, obj, 0); len(resp.Errors) > 0 {
				return fmt.Errorf("prepare: %w", resp.FirstError())
			}
			res, ok := i.CommitReplication(ctx, name, reqID).(replica.SimpleResponse)
			if !ok {
				return fmt.Errorf("%s: %w", reqID, errTwoPhaseTaskLost)
			}
			if len(res.Errors) > 0 {
				return fmt.Errorf("commit: %w", res.FirstError())
			}
			r.addID(obj.ID())
			return nil
		}},
		{name: "halt and resume", run: func(r *unloadRace) error {
			return r.withShard(true, func(s ShardLike) error {
				if err := s.HaltForTransfer(ctx, false); err != nil {
					return err
				}
				time.Sleep(time.Millisecond)
				return s.resumeMaintenanceCycles(ctx)
			})
		}},
		{name: "change log activation", run: func(r *unloadRace) error {
			i, _, name := idx(r)
			if err := i.IncomingStartChangeCapture(ctx, name, "op-race"); err != nil {
				return err
			}
			return i.IncomingStopChangeCapture(ctx, name, "op-race")
		}},
		{name: "isLoaded", run: func(r *unloadRace) error {
			if l, ok := r.f.index.shards.Load(r.f.name).(*LazyLoadShard); ok {
				l.isLoaded()
			}
			return r.withShard(false, func(ShardLike) error { return nil })
		}},
		{name: "cold then hot", run: func(r *unloadRace) error {
			i, _, name := idx(r)
			if _, err := i.UnloadLocalShard(ctx, name); err != nil {
				return err
			}
			if err := i.initLocalShard(ctx, name); err != nil {
				return err
			}
			return r.withShard(true, func(ShardLike) error { return nil })
		}},
		{name: "namespace unload and reopen", run: func(r *unloadRace) error {
			i, class, name := idx(r)
			if _, err := i.db.UnloadShard(ctx, class, name); err != nil {
				return err
			}
			return i.db.ReopenShard(ctx, class, name)
		}},
		{name: "wrapper pin under the create lock", run: wrapperPinLoop(true)},
		{name: "wrapper pin", run: wrapperPinLoop(false)},
		{name: "concurrent unload", run: unloaderLoop},
	}
}

func (r *unloadRace) loop(stop <-chan struct{}, wg *sync.WaitGroup, c unloadContender) {
	wg.Add(1)
	enterrors.GoWrapper(func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			r.record(c.name, c.run(r), c.tolerated...)
		}
	}, r.f.index.logger)
}

// race runs contenders for 1.5s and fails with a goroutine dump if they have not all stopped 20s later.
func (r *unloadRace) race(contenders ...unloadContender) {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, c := range contenders {
		r.loop(stop, &wg, c)
	}
	time.Sleep(1500 * time.Millisecond)
	close(stop)
	if stopped, _ := returnsWithin(20*time.Second, wg.Wait); !stopped {
		var buf bytes.Buffer
		r.t.Fatalf("contenders stuck 20s after the race stopped (deadlock?): %v\n%s", pprof.Lookup("goroutine").WriteTo(&buf, 2), buf.String())
	}
}

// requireInvariants checks a real unload, no error, no lost object and no orphan instance.
func (r *unloadRace) requireInvariants() {
	t, f := r.t, r.f
	require.Empty(t, r.errs)
	require.Positive(t, r.counter("unloaded").Load(), "the race never unloaded the shard, refused %d times", r.counter("refused").Load())

	outcome, err := f.index.UnloadLocalShard(testCtx(), f.name)
	require.NoError(t, err)
	require.Equal(t, ShardUnloadOutcomeUnloaded, outcome)
	requireNoOrphanInstance(t, f)
	require.Zero(t, f.unloader.registry.Loaded())
	require.Zero(t, f.unloader.registry.Unloading())

	require.NoError(t, f.index.initLocalShard(testCtx(), f.name))
	for _, id := range r.ids {
		require.True(t, f.exists(t, id), "object %s lost", id)
	}
	require.EqualValues(t, 1, f.unloader.registry.Loaded())
}

func requireNoOrphanInstance(t *testing.T, f *unloadFixture) {
	meta, err := shardmeta.Open(shardPath(f.index.path(), f.name), time.Second)
	require.NoError(t, err, "an orphan instance still holds the metadata db")
	require.NoError(t, meta.Close())
}

func TestLazyLoadShard_TryUnloadRacesEachContender(t *testing.T) {
	for _, c := range unloadContenders() {
		t.Run(c.name, func(t *testing.T) {
			f := newUnloadFixture(t)
			r := &unloadRace{t: t, f: f}
			r.addID(f.put(t))
			for range 10 {
				r.race(unloadContender{name: "unload", run: unloaderLoop}, c)
				if r.counter(c.name).Load() > 0 {
					break
				}
			}
			r.requireInvariants()
			require.Positive(t, r.counter(c.name).Load(), "contender never succeeded")
		})
	}
}

func TestLazyLoadShard_TryUnloadRacesTerminalOps(t *testing.T) {
	tests := []struct {
		name  string
		op    func(f *unloadFixture) error
		after func(t *testing.T, f *unloadFixture)
	}{
		{name: "drop", op: func(f *unloadFixture) error { return f.index.dropShards([]string{f.name}) }, after: func(t *testing.T, f *unloadFixture) {
			require.Nil(t, f.index.shards.Load(f.name))
			require.NoDirExists(t, shardPath(f.index.path(), f.name))
		}},
		{name: "index shutdown", op: func(f *unloadFixture) error { return f.index.Shutdown(testCtx()) }, after: requireNoOrphanInstance},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for range 5 {
				f := newUnloadFixture(t)
				r := &unloadRace{t: t, f: f}
				r.addID(f.put(t))
				stop := make(chan struct{})
				var wg sync.WaitGroup
				r.loop(stop, &wg, unloadContender{name: "unload", run: unloaderLoop})
				r.loop(stop, &wg, unloadContender{name: "reads", run: readerLoop, tolerated: []error{errAlreadyShutdown, errIndexClosed}})
				time.Sleep(50 * time.Millisecond)
				require.NoError(t, tt.op(f))
				close(stop)
				wg.Wait()
				require.Eventually(t, func() bool { return f.unloader.registry.Loaded() == 0 }, 5*time.Second, 10*time.Millisecond)
				require.Zero(t, f.unloader.registry.Unloading())
				tt.after(t, f)
			}
		})
	}
}

type switchableNamespace struct{ suspended atomic.Bool }

func (e *switchableNamespace) GetNamespace(name string) (api.Namespace, bool) {
	state := api.NamespaceStateActive
	if e.suspended.Load() {
		state = api.NamespaceStateSuspended
	}
	return api.Namespace{Name: name, State: state}, true
}

func TestLazyLoadShard_TryUnloadAndSuspendUnloadInEitherOrder(t *testing.T) {
	for _, idleFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("idle unload first %v", idleFirst), func(t *testing.T) {
			f := newUnloadFixture(t)
			id := f.put(t)
			e := &switchableNamespace{}
			f.index.namespace, f.index.namespacesExister = "alpha", e
			e.suspended.Store(true)
			class := f.index.Config.ClassName.String()

			if idleFirst {
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
				f.requireUnloaded(t)
			}
			outcome, err := f.index.db.UnloadShard(testCtx(), class, f.name)
			require.NoError(t, err)
			require.Equal(t, ShardUnloadOutcomeUnloaded, outcome)
			require.Nil(t, f.index.shards.Load(f.name))
			require.False(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			require.Zero(t, f.unloader.registry.Loaded())

			e.suspended.Store(false)
			require.NoError(t, f.index.db.ReopenShard(testCtx(), class, f.name))
			require.NotNil(t, f.index.shards.Load(f.name))
			require.True(t, f.exists(t, id))
		})
	}
}
