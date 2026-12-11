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
// appears in answering. A loaded shard is counted live. Any other shard is read
// from the index's count store. A shard with no stored count adds 0, and its
// count is gathered in the background. The call takes no exact count and reads
// no disk beyond the store.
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
	sum, missing := db.localObjectCount(ctx, idx, owned)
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
// shards whose count is unknown: not loaded and not in the count store.
func (db *DB) localObjectCount(ctx context.Context, idx *Index, names []string) (sum int64, missing []string) {
	var cold []string
	for _, name := range names {
		if shard := idx.shards.Load(name); shard != nil && shardIsLoaded(shard) {
			sum += db.shardObjectCount(ctx, idx, name, shard, true)
			continue
		}
		cold = append(cold, name)
	}
	if len(cold) == 0 {
		return sum, nil
	}
	err := idx.objectCounts.view(func(lookup func(string) (int64, bool)) {
		for _, name := range cold {
			if count, ok := lookup(name); ok {
				sum += count
			} else {
				missing = append(missing, name)
			}
		}
	})
	if err != nil {
		db.logger.WithField("action", "collection_object_count").WithField("index", idx.ID()).
			Warnf("read stored object counts; %d shards count as 0: %v", len(cold), err)
		return sum, cold
	}
	return sum, missing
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
// and the store has no count for it. A stored count is exact: a teardown took
// it. A disk read misses what that teardown's flush wrote, so it must not
// replace the stored count. A deactivation or a drop deletes or overwrites the
// stored count. Holding shardCreateLocks for reading keeps either from running
// between this read and this store.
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
