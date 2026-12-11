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
			total += db.shardObjectCount(ctx, idx, name, shard, false)
			return nil
		}); err != nil {
			return 0, err
		}
	}
	return total, nil
}

// shardResolveAttempts bounds how often a lock-free read re-resolves a shard that reloads under it.
const shardResolveAttempts = 3

// shardObjectCount is the object count the caller takes for shard, 0 for a cold shard whose count is unknown.
// With withMemtable, a loaded shard also counts its memtable, approximately. Without it, a loaded shard counts only its segments.
func (db *DB) shardObjectCount(ctx context.Context, idx *Index, name string, shard ShardLike, withMemtable bool) int64 {
	for range shardResolveAttempts {
		if count, idle := idleUnloadedShardCount(idx, name, shard); idle {
			return count
		}
		if count, live := db.decidingShardObjectCount(ctx, shard, withMemtable); live {
			return count
		}
		if shardIsLoaded(shard) {
			return db.loadedShardObjectCount(ctx, idx, name, shard, withMemtable)
		}
		afterColdRead(shard)
		// Read again: an unload deciding above saved its count before the shard read as unloaded.
		if count, idle := idleUnloadedShardCount(idx, name, shard); idle {
			return count
		}
		// Still unloaded, the count is unknown; loaded, a reload cleared it between the reads.
		if !shardIsLoaded(shard) {
			return 0
		}
	}
	return db.loadedShardObjectCount(ctx, idx, name, shard, withMemtable)
}

// decidingShardObjectCount is the live count of a shard an idle unload is deciding on, read without
// waiting on the unload's capture: the shard serves until marked shut, and a count read past that is dropped.
func (db *DB) decidingShardObjectCount(ctx context.Context, shard ShardLike, withMemtable bool) (count int64, live bool) {
	lazy, ok := shard.(*LazyLoadShard)
	if !ok || lazy.unloadPhase.Load() != unloadPhaseDeciding {
		return 0, false
	}
	s := lazy.currentShard()
	if s == nil || s.shut.Load() {
		return 0, false
	}
	var err error
	if withMemtable {
		count, err = s.objectCountApproximate()
	} else {
		count, err = s.ObjectCountAsync(ctx)
	}
	if s.shut.Load() {
		return 0, false
	}
	if err != nil {
		db.logger.WithField("shard", s.Name()).Warnf("usagelimits: error counting objects for shard: %v", err)
		return 0, true
	}
	return count, true
}

// loadedShardObjectCount is the object count of a shard the caller read as loaded, 0 for one it skips.
func (db *DB) loadedShardObjectCount(ctx context.Context, idx *Index, name string, shard ShardLike, withMemtable bool) int64 {
	// Guard against concurrent tenant deactivation between
	// iteration and the count call.
	idx.shardCreateLocks.RLock(name)
	defer idx.shardCreateLocks.RUnlock(name)
	if idx.shards.Load(name) == nil {
		return 0
	}
	// An unload since the shard read as loaded saved its count first; the count read would wait out its teardown.
	if count, idle := idleUnloadedShardCount(idx, name, shard); idle {
		return count
	}
	var count int64
	var err error
	if withMemtable {
		count, err = approximateObjectCount(ctx, shard)
	} else {
		count, err = shard.ObjectCountAsync(ctx)
	}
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

// approximateObjectCount is the approximate count of the shard loaded behind shard. Finding that shard may
// wait on the lazy shard's mutex, as loadedShard does; the count runs after it returns, under the bucket
// acquired for read. If the shard went cold after it read as loaded, it returns shard's async count.
func approximateObjectCount(ctx context.Context, shard ShardLike) (int64, error) {
	var s *Shard
	switch shard := shard.(type) {
	case *Shard:
		s = shard
	case *LazyLoadShard:
		s = shard.loadedShard()
	}
	if s == nil {
		return shard.ObjectCountAsync(ctx)
	}
	return s.objectCountApproximate()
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
