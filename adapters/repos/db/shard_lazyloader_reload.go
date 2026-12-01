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
)

var (
	// errReloadWrapperReplaced: the wrapper left the shard map before its reload locked it; waiters retry on the new entry.
	errReloadWrapperReplaced = errors.New("lazy shard wrapper left the shard map before its reload")
	errReloadFlightPanicked  = errors.New("shard reload panicked")
	// errShardRemovedDuringReload is retriable: the shard a request waited on was removed meanwhile.
	errShardRemovedDuringReload = fmt.Errorf("shard left the shard map while its reload ran: %w", errAlreadyShutdown)
)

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
// the caller retries its pin; a failed reload is not cached, so the next request starts another.
func (i *Index) awaitReload(ctx context.Context, l *LazyLoadShard) error {
	f := l.joinReload(func(f *reloadFlight) {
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

func (l *LazyLoadShard) joinReload(start func(*reloadFlight)) *reloadFlight {
	l.reloadMu.Lock()
	defer l.reloadMu.Unlock()
	if l.reload == nil {
		l.reload = &reloadFlight{done: make(chan struct{})}
		start(l.reload)
	}
	l.reload.joined++
	return l.reload
}

func (l *LazyLoadShard) finishReload(f *reloadFlight, err error) {
	l.reloadMu.Lock()
	l.reload = nil
	l.reloadMu.Unlock()
	f.err = err
	close(f.done)
}

// runReloadFlight loads l with the admission and create lock a request takes,
// so an index close or drop waits for it and a wrapper that left the map never
// loads. It loads as background work: each waiter's own pin stamps access. done
// closes before the admission ends, also when the load panics.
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
	if err = i.enterRead(); err != nil {
		return
	}
	entered = true
	err = i.reloadUnderCreateLock(l)
}

func (i *Index) reloadUnderCreateLock(l *LazyLoadShard) error {
	if err := i.requireNamespaceAllowsShardLoad(callerUserRequest); err != nil {
		return err
	}
	name := l.shardOpts.name
	i.shardCreateLocks.RLock(name)
	defer i.shardCreateLocks.RUnlock(name)
	if entry, ok := i.shards.Load(name).(*LazyLoadShard); !ok || entry != l {
		return errReloadWrapperReplaced
	}
	_, _, err := l.load(context.Background(), loadOpts{noAccess: true})
	return err
}
