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
	"fmt"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/objects"
)

var (
	// errReloadWrapperReplaced: the wrapper left the shard map before its reload locked it; waiters retry on the new entry.
	errReloadWrapperReplaced = errors.New("lazy shard wrapper left the shard map before its reload")
	errReloadFlightPanicked  = errors.New("shard reload panicked")
	// errShardRemovedDuringReload is retriable: the shard a request waited on was removed meanwhile.
	errShardRemovedDuringReload = fmt.Errorf("shard left the shard map while its reload ran: %w", errAlreadyShutdown)
)

// shardRemovedDuringReload answers 422 as for an inactive tenant: to clients through
// ErrMultiTenancy, and to a replicating coordinator, which retries it, through ErrUnprocessable.
func shardRemovedDuringReload(shardName string) error {
	return objects.NewErrMultiTenancy(enterrors.NewErrUnprocessable(
		fmt.Errorf("local shard %q: %w", shardName, errShardRemovedDuringReload)))
}

// detachedReload returns shard if it is a wrapper an idle unload closed, whose
// reload requests wait on in the background instead of under their locks.
// Never-loaded wrappers keep the inline load. Callers hold shardCreateLocks.
func detachedReload(shard ShardLike) *LazyLoadShard {
	l, ok := shard.(*LazyLoadShard)
	if !ok || !l.idleUnloaded.Load() || l.liveShard() != nil {
		return nil
	}
	return l
}

// awaitReload joins or starts l's reload and waits for it or for ctx. nil means
// the caller retries its pin; a failed reload is not cached, so the next request
// starts another. access marks a request that is not background work.
func (i *Index) awaitReload(ctx context.Context, l *LazyLoadShard, access bool) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("wait for the shard to reload: %w", err)
	}
	f := l.joinReload(access, func(f *reloadFlight) {
		enterrors.GoWrapper(func() { i.runReloadFlight(l, f) }, i.logger)
	})
	select {
	case <-f.done:
		if errors.Is(f.err, errReloadWrapperReplaced) {
			return nil
		}
		return f.err
	case <-ctx.Done():
		return fmt.Errorf("wait for the shard to reload: %w", ctx.Err())
	}
}

func (l *LazyLoadShard) joinReload(access bool, start func(*reloadFlight)) *reloadFlight {
	l.reloadMu.Lock()
	defer l.reloadMu.Unlock()
	if l.reload == nil {
		l.reload = &reloadFlight{done: make(chan struct{})}
		start(l.reload)
	}
	l.reload.joined++
	l.reload.access = l.reload.access || access
	return l.reload
}

func (l *LazyLoadShard) finishReload(f *reloadFlight, err error) {
	l.reloadMu.Lock()
	l.reload = nil
	l.reloadMu.Unlock()
	f.err = err
	if l.reloadDoneHook != nil {
		l.reloadDoneHook()
	}
	close(f.done)
}

func (l *LazyLoadShard) reloadWantsAccess(f *reloadFlight) bool {
	l.reloadMu.Lock()
	defer l.reloadMu.Unlock()
	return f.access
}

// runReloadFlight loads l with the admission and create lock a request takes,
// so an index close or drop waits for it and a wrapper that left the map never
// loads. A request that joined stamps access even if it gave up waiting, so the
// next sweep does not unload what it reloaded. done closes before the admission
// ends, also when the load panics.
func (i *Index) runReloadFlight(l *LazyLoadShard, f *reloadFlight) {
	err := errReloadFlightPanicked
	entered := false
	defer func() {
		l.finishReload(f, err)
		if entered {
			i.exitRead()
		}
	}()
	if hook := l.reloadFlightHook; hook != nil {
		hook()
	}
	if enterErr := i.enterRead(); enterErr != nil {
		err = enterErr
		return
	}
	entered = true
	err = i.reloadUnderCreateLock(l, f)
}

func (i *Index) reloadUnderCreateLock(l *LazyLoadShard, f *reloadFlight) error {
	if err := i.requireNamespaceAllowsShardLoad(callerUserRequest); err != nil {
		return err
	}
	name := l.shardOpts.name
	i.shardCreateLocks.RLock(name)
	defer i.shardCreateLocks.RUnlock(name)
	if entry, ok := i.shards.Load(name).(*LazyLoadShard); !ok || entry != l {
		return errReloadWrapperReplaced
	}
	if _, _, err := l.load(context.Background(), loadOpts{noAccess: true}); err != nil {
		return err
	}
	// Under the create lock, so no idle unload lands between the load and the stamp.
	if l.reloadWantsAccess(f) {
		l.recordAccess()
	}
	return nil
}
