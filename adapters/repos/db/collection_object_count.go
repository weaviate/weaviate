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
	"io/fs"

	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// CollectionObjectCount returns the number of objects in collection className.
// It asks every node that holds a replica of any of the collection's shards.
// Each node counts only the shards it owns. A node owns a shard when it is the
// shard's first replica among the nodes that answer. A collection with no
// shards counts 0. The total is best effort: a shard with no answering replica
// is left out.
func (db *DB) CollectionObjectCount(ctx context.Context, className string) (int64, error) {
	idx := db.GetIndex(ctx, schema.ClassName(className))
	if idx == nil {
		return 0, fmt.Errorf("collection %q not found", className)
	}
	nodes, err := idx.replicaNodes()
	if err != nil {
		return 0, err
	}
	if len(nodes) == 0 {
		return 0, nil
	}
	return idx.replicator.CollectionObjectCount(ctx, nodes)
}

// replicaNodes lists every node that holds a replica of any of the index's
// shards, without duplicates.
func (i *Index) replicaNodes() ([]string, error) {
	seen := map[string]struct{}{}
	var nodes []string
	err := i.schemaReader.Read(i.Config.ClassName.String(), false, func(_ *models.Class, state *sharding.State) error {
		if state == nil {
			return nil
		}
		for _, physical := range state.Physical {
			for _, node := range physical.BelongsToNodes {
				if _, ok := seen[node]; !ok {
					seen[node] = struct{}{}
					nodes = append(nodes, node)
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read sharding state of %s: %w", i.Config.ClassName, err)
	}
	return nodes, nil
}

// LocalCollectionObjectCount sums the object counts of the shards of index that
// this node owns. A shard's owner is its first replica, in replica order, that
// appears in answering. A loaded shard that is not shut adds the approximate
// count of its objects bucket, memtables included. If that count fails, the
// call logs it and reads the shard from the store instead. Without a stored
// count it then adds 0. All other shards are read from the index's count store
// in one read. A shard that is not loaded and has no stored count adds 0, and
// its count is gathered in the background.
//
// The call takes no shard lock and does not wait for a load, unload or
// teardown. It takes no exact count and reads no disk beyond the store. It
// fails once the count store is closed, for example after the index shuts
// down. If the store cannot be read for any other reason, the call logs it and
// the shards it would have read add 0.
//
// When schemaVersion is non-zero, the call first waits for that version, so the
// replica lists it reads are at least as new as the asker's.
func (db *DB) LocalCollectionObjectCount(ctx context.Context, index string, answering []string, schemaVersion uint64) (int64, error) {
	if schemaVersion > 0 {
		if err := db.schemaReader.WaitForUpdate(ctx, schemaVersion); err != nil {
			return 0, fmt.Errorf("wait for schema version %d: %w", schemaVersion, err)
		}
	}
	idx, pr := db.replicatedIndex(ctx, index)
	if pr != nil {
		return 0, pr.FirstError()
	}
	owned, err := idx.ownedShards(db.localNodeName, answering)
	if err != nil {
		return 0, err
	}
	sum, missing, err := db.localObjectCount(idx, owned)
	if err != nil {
		return 0, err
	}
	if len(missing) > 0 {
		idx.gatherObjectCounts(missing)
	}
	return sum, nil
}

// ownedShards lists the shards whose first replica that appears in answering is node.
func (i *Index) ownedShards(node string, answering []string) ([]string, error) {
	inAnswering := make(map[string]struct{}, len(answering))
	for _, name := range answering {
		inAnswering[name] = struct{}{}
	}
	var owned []string
	err := i.schemaReader.Read(i.Config.ClassName.String(), false, func(_ *models.Class, state *sharding.State) error {
		if state == nil {
			return nil
		}
		for name, physical := range state.Physical {
			for _, replica := range physical.BelongsToNodes {
				if _, ok := inAnswering[replica]; ok {
					if replica == node {
						owned = append(owned, name)
					}
					break
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read sharding state of %s: %w", i.Config.ClassName, err)
	}
	return owned, nil
}

// localObjectCount sums the counts of the shards in names. It also returns the
// shards whose count is unknown: not loaded and not in the count store. It
// fails only when the count store is closed.
func (db *DB) localObjectCount(idx *Index, names []string) (sum int64, missing []string, err error) {
	var cold []string
	for _, name := range names {
		shard := idx.shards.Load(name)
		if count, live := idx.liveObjectCount(shard); live {
			sum += count
			continue
		}
		cold = append(cold, name)
	}
	if len(cold) == 0 {
		return sum, nil, nil
	}
	stored, missing, err := db.storedObjectCount(idx, cold)
	if err != nil {
		return 0, nil, err
	}
	return sum + stored, missing, nil
}

// storedObjectCount sums the counts of the shards in cold, which localObjectCount
// read as not loaded. A shard with no stored count is read again from the shard
// map, and is missing only if it is still not loaded.
func (db *DB) storedObjectCount(idx *Index, cold []string) (sum int64, missing []string, err error) {
	var unstored []string
	err = idx.objectCounts.view(func(lookup func(string) (int64, bool)) {
		for _, name := range cold {
			if count, ok := lookup(name); ok {
				sum += count
			} else {
				unstored = append(unstored, name)
			}
		}
	})
	switch {
	case errors.Is(err, errObjectCountsClosed):
		return 0, nil, fmt.Errorf("read stored object counts of index %s: %w", idx.ID(), err)
	case err != nil:
		db.logger.WithField("action", "collection_object_count").WithField("index", idx.ID()).
			Warnf("read stored object counts; %d shards count as 0: %v", len(cold), err)
		return 0, cold, nil
	}
	// A load deletes a shard's stored count only after the loaded shard is in
	// idx.shards. So a shard that loaded after localObjectCount read it as cold
	// is found live here.
	for _, name := range unstored {
		if count, live := idx.liveObjectCount(idx.shards.Load(name)); live {
			sum += count
			continue
		}
		missing = append(missing, name)
	}
	return sum, missing, nil
}

// liveObjectCount returns the approximate object count of shard, memtables
// included. The bool is true only if shard is loaded and was not shut while it
// was counted. It takes no lock and waits on nothing. For a *LazyLoadShard it
// reads the loaded shard through currentShard. Any type other than *Shard and
// *LazyLoadShard reads as not loaded.
//
// A shut shard is not counted here, because its store may be mid-teardown.
// The teardown stored the count before it set shut. A failed count is logged
// and reads as not loaded.
func (i *Index) liveObjectCount(shard ShardLike) (int64, bool) {
	var s *Shard
	switch shard := shard.(type) {
	case *Shard:
		s = shard
	case *LazyLoadShard:
		s = shard.currentShard()
	}
	if s == nil || s.shut.Load() {
		return 0, false
	}
	count, err := s.objectCountApproximate()
	if s.shut.Load() {
		return 0, false
	}
	if err != nil {
		i.logger.WithField("action", "collection_object_count").WithField("shard", s.Name()).
			Warnf("count objects of a loaded shard; it is read from the count store: %v", err)
		return 0, false
	}
	return count, true
}

// takeShardForShutdown removes shard name from the shard map and returns it,
// like shards.LoadAndDelete. The caller shuts the shard down next. The caller
// holds the write lock of shardCreateLocks for name.
//
// If the shard is loaded and not shut, and its approximate count succeeds, that
// count goes into the store before the shard leaves the map. localObjectCount
// reads a shard that is not in the map from the store, so the store must
// already hold its count. The teardown later replaces it with the exact count.
// A shard that is not loaded, or whose approximate count fails, stores nothing.
// A failed put is logged, and the shard is still removed.
//
// For a *LazyLoadShard, it reads the wrapper from the shard map and then locks
// the wrapper's mutex. It holds the mutex while it reads the loaded shard,
// stores its count and removes the wrapper from the map. A load holds the same
// mutex while it publishes the shard and deletes its stored count. So no load
// can do either between the read of the loaded shard, the put and the removal.
// Lock order: shardCreateLocks first, then the wrapper's mutex.
func (i *Index) takeShardForShutdown(name string) (ShardLike, bool) {
	shard := i.shards.Load(name)
	if lazy, ok := shard.(*LazyLoadShard); ok {
		lazy.mutex.Lock()
		defer lazy.mutex.Unlock()
	}
	if count, live := i.liveObjectCount(shard); live {
		if err := i.objectCounts.put(name, count); err != nil {
			i.logger.WithField("action", "shard_shutdown").WithField("shard", name).
				Warnf("save object count before the shutdown; the shard counts as unknown until its teardown stores one: %v", err)
		}
	}
	return i.shards.LoadAndDelete(name)
}

// gatherObjectCounts stores the count of each shard in names that is not loaded.
// It reads each count from disk without loading the shard. It runs in the
// background. Only one gather runs per index; a call made while one runs does
// nothing. It stops at the first count it cannot store, or when the index closes.
func (i *Index) gatherObjectCounts(names []string) {
	if !i.gatheringObjectCounts.CompareAndSwap(false, true) {
		return
	}
	enterrors.GoWrapper(func() {
		defer i.gatheringObjectCounts.Store(false)
		ctx, cancel := i.cancelOnCloseRequested(context.Background())
		defer cancel()

		eg, ctx := enterrors.NewErrorGroupWithContextWrapper(i.logger, ctx)
		eg.SetLimit(_NUMCPU)
		for _, name := range names {
			if ctx.Err() != nil {
				break
			}
			eg.Go(func() error {
				return i.gatherObjectCount(ctx, name)
			}, name)
		}
		if err := eg.Wait(); err != nil && ctx.Err() == nil {
			i.logger.WithField("action", "gather_object_counts").
				Warnf("gather object counts stopped: %v", err)
		}
	}, i.logger)
}

// gatherObjectCount stores the count of shard name if the shard is not loaded
// and the store has no count for it. A count stored at shutdown came from the
// loaded shard. It is the teardown's exact count, or the approximate count a
// shutdown path stored, kept because the exact count failed or the shutdown
// did not finish. A disk read misses what the teardown's flush wrote, so it
// must not replace that count. A deactivation or a drop deletes or overwrites
// the stored count. Holding shardCreateLocks for reading keeps either from
// running between this read and this store.
func (i *Index) gatherObjectCount(ctx context.Context, name string) error {
	i.shardCreateLocks.RLock(name)
	defer i.shardCreateLocks.RUnlock(name)
	if err := ctx.Err(); err != nil {
		return err
	}

	var count int64
	switch shard := i.shards.Load(name).(type) {
	case nil:
		usage, err := shardusage.CalculateUnloadedObjectsMetrics(i.logger, i.path(), name, true)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			// no tenant directory, so no objects
		case err != nil:
			i.logger.WithField("action", "gather_object_counts").WithField("shard", name).
				Warnf("count objects of an inactive shard: %v", err)
			return nil
		default:
			count = usage.Count
		}
	case *LazyLoadShard:
		if shard.isLoaded() {
			return nil
		}
		c, err := shard.ObjectCountAsync(ctx)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			// never loaded, so no directory and no objects
		case err != nil:
			i.logger.WithField("action", "gather_object_counts").WithField("shard", name).
				Warnf("count objects of an unloaded shard: %v", err)
			return nil
		default:
			count = c
		}
	default:
		return nil
	}
	if err := i.objectCounts.putIfAbsent(name, count); err != nil {
		return fmt.Errorf("store object count of shard %q: %w", name, err)
	}
	return nil
}
