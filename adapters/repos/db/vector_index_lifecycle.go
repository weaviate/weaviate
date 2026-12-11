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
	"sync"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vectormanifest"
)

var errShardSnapshotInProgress = errors.New("a backup or replica transfer is copying the shard")

// vectorIndexLifecycle is the one place that changes which index a shard's
// vectors use, and lets a copy of the shard see that state hold still.
type vectorIndexLifecycle struct {
	shard *Shard
	// guard is held for reading by snapshots, several at once, and for
	// writing by a rebuild that begins, switches or finishes.
	guard sync.RWMutex

	mu       sync.Mutex
	rebuilds map[string]struct{} // vectors with a rebuild running
}

func newVectorIndexLifecycle(s *Shard) *vectorIndexLifecycle {
	return &vectorIndexLifecycle{shard: s, rebuilds: map[string]struct{}{}}
}

// Rebuild replaces name's index as r describes, and returns once it has
// switched or been thrown away. It refuses a vector already being rebuilt.
func (l *vectorIndexLifecycle) Rebuild(ctx context.Context, name string, r vectormanifest.Rebuild) error {
	l.mu.Lock()
	_, running := l.rebuilds[name]
	if !running {
		l.rebuilds[name] = struct{}{}
	}
	l.mu.Unlock()
	if running {
		return fmt.Errorf("rebuild vector index: vector %q is already being rebuilt", name)
	}
	defer func() {
		l.mu.Lock()
		delete(l.rebuilds, name)
		l.mu.Unlock()
	}()
	return newVectorIndexRebuilder(l, name, r).Run(ctx)
}

// Snapshot runs fn with the shard's vector indexes held still: no rebuild
// begins, switches or finishes meanwhile. fn gets the files of the indexes no
// record names, which a copy of the shard leaves out.
func (l *vectorIndexLifecycle) Snapshot(fn func(unused helpers.VectorIndexArtifacts) error) error {
	l.guard.RLock()
	defer l.guard.RUnlock()

	unused, err := l.shard.manifest.UnrecordedIndexFiles()
	if err != nil {
		return fmt.Errorf("list the files of unused vector indexes: %w", err)
	}
	return fn(unused)
}

// change runs fn once no snapshot holds the shard, and holds new ones back
// until it returns.
func (l *vectorIndexLifecycle) change(fn func() error) error {
	l.guard.Lock()
	defer l.guard.Unlock()
	return fn()
}

// tryChange is change for a caller that must not wait: it fails while a
// snapshot holds the shard.
func (l *vectorIndexLifecycle) tryChange(fn func() error) error {
	if !l.guard.TryLock() {
		return errShardSnapshotInProgress
	}
	defer l.guard.Unlock()
	return fn()
}
