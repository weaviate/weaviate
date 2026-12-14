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

	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

// LocalObjectCount sums async object counts across all locally-loaded
// shards on this node. Implements usagelimits.ObjectCounter.
//
// namespace, if non-empty, restricts the sum to indices whose class name
// is qualified by that namespace; an empty namespace sums all indices.
//
// Uses ObjectCountAsync (excludes the memtable) so bulk imports may
// briefly overshoot; self-corrects on flush. Cold lazy-load shards are
// skipped — counting them wouldn't force a load, but would mean a dir
// walk + per-segment metadata read on every write. See
// docs/usage_limits.md. An idle-unloaded shard counts from the exact count
// its unload took, read lock-free; while that count is unknown the shard is
// skipped like any cold one.
func (db *DB) LocalObjectCount(ctx context.Context, namespace string) (int64, error) {
	db.indexLock.RLock()
	indices := make([]*Index, 0, len(db.indices))
	for _, idx := range db.indices {
		if namespace != "" && namespacing.NamespaceFromQualified(idx.Config.ClassName.String()) != namespace {
			continue
		}
		indices = append(indices, idx)
	}
	db.indexLock.RUnlock()

	var total int64
	for _, idx := range indices {
		if err := idx.shards.Range(func(name string, shard ShardLike) error {
			total += db.shardObjectCount(ctx, idx, name, shard)
			return nil
		}); err != nil {
			return 0, err
		}
	}
	return total, nil
}

// shardResolveAttempts bounds how often a lock-free read re-resolves a shard that reloads under it.
const shardResolveAttempts = 3

// shardObjectCount is the object count LocalObjectCount takes for shard, 0 for a cold shard whose count is unknown.
func (db *DB) shardObjectCount(ctx context.Context, idx *Index, name string, shard ShardLike) int64 {
	for range shardResolveAttempts {
		if count, idle := idleUnloadedShardCount(idx, name, shard); idle {
			return count
		}
		if count, live := db.decidingShardObjectCount(ctx, shard); live {
			return count
		}
		if shardIsLoaded(shard) {
			return db.loadedShardObjectCount(ctx, idx, name, shard)
		}
		if count, done := coldShardObjectCount(idx, name, shard); done {
			return count
		}
	}
	return db.loadedShardObjectCount(ctx, idx, name, shard)
}

// coldShardObjectCount is the count of a shard shardObjectCount read as unloaded; done is false once it loaded since.
func coldShardObjectCount(idx *Index, name string, shard ShardLike) (count int64, done bool) {
	// Read again: an unload deciding above saved its count before the shard read as unloaded.
	if count, idle := idleUnloadedShardCount(idx, name, shard); idle {
		return count, true
	}
	// Still unloaded, the count is unknown; loaded, a reload cleared it between the reads.
	return 0, !shardIsLoaded(shard)
}

// decidingShardObjectCount is the live count of a shard an idle unload is deciding on, read without
// waiting on the unload's capture: the shard serves until marked shut, and a count read past that is dropped.
func (db *DB) decidingShardObjectCount(ctx context.Context, shard ShardLike) (count int64, live bool) {
	lazy, ok := shard.(*LazyLoadShard)
	if !ok || lazy.unloadPhase.Load() != unloadPhaseDeciding {
		return 0, false
	}
	s := lazy.currentShard()
	if s == nil || s.shut.Load() {
		return 0, false
	}
	count, err := s.ObjectCountAsync(ctx)
	if s.shut.Load() {
		return 0, false
	}
	if err != nil {
		db.logger.WithField("shard", s.Name()).Warnf("usagelimits: error counting objects for shard: %v", err)
		return 0, true
	}
	return count, true
}

// loadedShardObjectCount is the async object count of a shard LocalObjectCount read as loaded, 0 for one it skips.
func (db *DB) loadedShardObjectCount(ctx context.Context, idx *Index, name string, shard ShardLike) int64 {
	// Guard against concurrent tenant deactivation between
	// iteration and the count call.
	idx.shardCreateLocks.RLock(name)
	defer idx.shardCreateLocks.RUnlock(name)
	if idx.shards.Load(name) == nil {
		return 0
	}
	// An unload since the shard read as loaded saved its count first; ObjectCountAsync would wait out its teardown.
	if count, idle := idleUnloadedShardCount(idx, name, shard); idle {
		return count
	}
	count, err := shard.ObjectCountAsync(ctx)
	if err != nil {
		// Per-shard counting failures are recoverable: a transient
		// miss on one shard should not block all writes.
		db.logger.
			WithField("shard", shard.Name()).
			WithField("error", err.Error()).
			Warn("usagelimits: error counting objects for shard")
		return 0
	}
	return count
}

// idleUnloadedShardCount is the count an idle unload saved for shard, and
// whether shard is idle-unloaded with a known count. A deactivated tenant
// leaves the map; its objects stop counting, as for a loaded one.
func idleUnloadedShardCount(idx *Index, name string, shard ShardLike) (count int64, idle bool) {
	lazy, ok := shard.(*LazyLoadShard)
	if !ok {
		return 0, false
	}
	count, ok = lazy.idleUnloadedCount()
	if !ok {
		return 0, false
	}
	if idx.shards.Load(name) != shard {
		return 0, true
	}
	return count, true
}

// Compile-time assertion that DB satisfies usagelimits.ObjectCounter.
var _ usagelimits.ObjectCounter = (*DB)(nil)
