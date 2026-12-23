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
	"fmt"
	"math"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/objects"
)

type batchQueue struct {
	objects       []*storobj.Object
	originalIndex []int
}

func (db *DB) BatchPutObjects(ctx context.Context, objs objects.BatchObjects,
	repl *additional.ReplicationProperties, schemaVersion uint64,
) (objects.BatchObjects, error) {
	objectByClass := make(map[string]batchQueue)
	indexByClass := make(map[string]*Index)

	// Only check memory here if async indexing is disabled. With async indexing,
	// hnsw.AddBatch checks the allocation for single-vector HNSW indexes when the
	// queue worker inserts the batch. Enqueuing is therefore not blocked by the
	// index's memory demand. Everything else this call allocates is unchecked on
	// that path.
	if !db.AsyncIndexingEnabled {
		if err := db.memMonitor.CheckAlloc(estimateBatchMemory(objs)); err != nil {
			db.logger.Errorf("memory pressure: cannot process batch: %v", err)
			return nil, fmt.Errorf("cannot process batch: %w", err)
		}
	}

	for _, item := range objs {
		if item.Err != nil {
			// item has a validation error or another reason to ignore
			continue
		}
		queue := objectByClass[item.Object.Class]
		vectors, multiVectors, err := dto.GetVectors(item.Object.Vectors)
		if err != nil {
			return nil, fmt.Errorf("cannot process batch: cannot get vectors: %w", err)
		}
		queue.objects = append(queue.objects, storobj.FromObject(item.Object, item.Object.Vector, vectors, multiVectors))
		queue.originalIndex = append(queue.originalIndex, item.OriginalIndex)
		objectByClass[item.Object.Class] = queue
	}

	if err := db.schemaReader.WaitForUpdate(ctx, schemaVersion); err != nil {
		return nil, err
	}

	// wrapped by func to acquire and safely release indexLock only for duration of loop
	func() {
		db.indexLock.RLock()
		defer db.indexLock.RUnlock()

		for class, queue := range objectByClass {
			index, ok := db.indices[indexID(schema.ClassName(class))]
			if !ok {
				msg := fmt.Sprintf("could not find index for class %v. It might have been deleted in the meantime", class)
				db.logger.Warn(msg)
				for _, origIdx := range queue.originalIndex {
					if origIdx >= len(objs) {
						db.logger.Errorf(
							"batch add queue index out of bounds. len(objs) == %d, queue.originalIndex == %d",
							len(objs), origIdx)
						break
					}
					objs[origIdx].Err = errors.New(msg)
				}
				continue
			}
			index.dropIndex.RLock()
			indexByClass[class] = index
		}
	}()

	// safely release remaining locks (in case of panic)
	defer func() {
		for _, index := range indexByClass {
			if index != nil {
				index.dropIndex.RUnlock()
			}
		}
	}()

	for class, index := range indexByClass {
		queue := objectByClass[class]
		errs := index.putObjectBatch(ctx, queue.objects, repl, schemaVersion)
		index.metrics.BatchCount(len(queue.objects))
		index.metrics.BatchCountBytes(estimateStorBatchMemory(queue.objects))

		// remove index from map to skip releasing its lock in defer
		indexByClass[class] = nil
		index.dropIndex.RUnlock()
		for i, err := range errs {
			if err != nil {
				objs[queue.originalIndex[i]].Err = err
			}
		}
	}

	return objs, nil
}

func (db *DB) AddBatchReferences(ctx context.Context, references objects.BatchReferences,
	repl *additional.ReplicationProperties, schemaVersion uint64,
) (objects.BatchReferences, error) {
	refByClass := make(map[schema.ClassName]objects.BatchReferences)
	indexByClass := make(map[schema.ClassName]*Index)

	for _, item := range references {
		if item.Err != nil {
			// item has a validation error or another reason to ignore
			continue
		}
		refByClass[item.From.Class] = append(refByClass[item.From.Class], item)
	}

	if err := db.schemaReader.WaitForUpdate(ctx, schemaVersion); err != nil {
		return nil, err
	}

	// wrapped by func to acquire and safely release indexLock only for duration of loop
	func() {
		db.indexLock.RLock()
		defer db.indexLock.RUnlock()

		for class, queue := range refByClass {
			index, ok := db.indices[indexID(class)]
			if !ok {
				for _, item := range queue {
					references[item.OriginalIndex].Err = fmt.Errorf("could not find index for class %v. It might have been deleted in the meantime", class)
				}
				continue
			}
			index.dropIndex.RLock()
			indexByClass[class] = index
		}
	}()

	// safely release remaining locks (in case of panic)
	defer func() {
		for _, index := range indexByClass {
			if index != nil {
				index.dropIndex.RUnlock()
			}
		}
	}()

	for class, index := range indexByClass {
		queue := refByClass[class]
		errs := index.AddReferencesBatch(ctx, queue, repl, schemaVersion)
		// remove index from map to skip releasing its lock in defer
		indexByClass[class] = nil
		index.dropIndex.RUnlock()
		for i, err := range errs {
			if err != nil {
				references[queue[i].OriginalIndex].Err = err
			}
		}
	}

	return references, nil
}

// BatchDeleteObjects deletes the objects a filter matches, at most
// QUERY_MAXIMUM_RESULTS of them per call, and reports how many matched. Each shard
// resolves up to one more than that, so the count is exact while it is at or below the
// limit and one above the limit when more match than this call deletes, which is the
// caller's signal to repeat the same request until it reads zero. A dry run reports the
// same bounded count and deletes nothing.
//
// A limit of zero or less turns the cap off: every match is counted and nothing is
// deleted, on this path and before it.
func (db *DB) BatchDeleteObjects(ctx context.Context, params objects.BatchDeleteParams,
	deletionTime time.Time, repl *additional.ReplicationProperties, tenant string, schemaVersion uint64,
) (objects.BatchDeleteResult, error) {
	if err := db.schemaReader.WaitForUpdate(ctx, schemaVersion); err != nil {
		return objects.BatchDeleteResult{}, err
	}

	start := time.Now()
	// get index for a given class
	className := params.ClassName
	idx := db.GetIndex(ctx, className)
	if idx == nil {
		return objects.BatchDeleteResult{}, errors.Errorf("cannot find index for class %v", className)
	}

	limit := db.config.QueryMaximumResults

	shardDocIDs, err := idx.findUUIDs(ctx, params.Filters, tenant, repl, perShardResolveLimit(limit))
	if err != nil {
		return objects.BatchDeleteResult{}, errors.Wrapf(err, "cannot find objects")
	}

	plan := planShardDeletes(shardDocIDs, limit)
	toDelete, matches := plan.toDelete, plan.matches

	if plan.clamped {
		db.logger.WithFields(logrus.Fields{
			"action":        "batch_delete_objects_capped",
			"class":         className,
			"tenant":        tenant,
			"limit":         limit,
			"capped_shards": plan.cappedShards,
			"dry_run":       params.DryRun,
		}).Infof("batch delete stopped at QUERY_MAXIMUM_RESULTS (%d): more objects match than one call deletes", limit)
	}

	db.logger.WithFields(logrus.Fields{
		"action":  "batch_delete_objects_post_find_ids",
		"params":  params,
		"tenant":  tenant,
		"matches": matches,
		"dry_run": params.DryRun,
		"took":    time.Since(start),
	}).Debugf("batch delete: identified %v objects to delete", matches)

	if err := db.memMonitor.CheckAlloc(memwatch.EstimateObjectDeleteMemory() * matches); err != nil {
		db.logger.Errorf("memory pressure: cannot process batch delete object: %v", err)
		return objects.BatchDeleteResult{}, fmt.Errorf("cannot process batch delete object: %w", err)
	}

	// delete the DocIDs in given shards
	deletedObjects, err := idx.batchDeleteObjects(ctx, toDelete, deletionTime, params.DryRun, repl, schemaVersion, tenant)
	if err != nil {
		return objects.BatchDeleteResult{}, errors.Wrapf(err, "cannot delete objects")
	}

	result := objects.BatchDeleteResult{
		Matches:      matches,
		Limit:        limit,
		DeletionTime: deletionTime,
		DryRun:       params.DryRun,
		Objects:      deletedObjects,
	}

	db.logger.WithFields(logrus.Fields{
		"action":  "batch_delete_objects_completed",
		"params":  params,
		"tenant":  tenant,
		"matches": matches,
		"took":    time.Since(start),
		"dry_run": params.DryRun,
	}).Debugf("batch delete completed in %s", time.Since(start))
	return result, nil
}

// perShardResolveLimit is one more than limit, so a reply can tell "more than limit
// matched" from "exactly limit". Clamped to int32 so limit+1 cannot overflow the
// cluster-internal find request into a negative, which reads as "no cap". A limit of
// zero or less returns zero: the resolve runs uncapped and the plan then deletes
// nothing, which is what the same configuration did before the cap existed.
func perShardResolveLimit(limit int64) int {
	if limit <= 0 {
		return 0
	}
	return int(min(limit, math.MaxInt32-1)) + 1
}

// shardDeletePlan is what one batch delete call does with the UUIDs the shards resolved.
type shardDeletePlan struct {
	// toDelete holds at most limit UUIDs total, split per shard; empty shards are omitted.
	toDelete map[string][]strfmt.UUID
	// matches is the reply count: exact up to limit, else limit+1 (more than one call can delete).
	matches int64
	// cappedShards is how many shards resolved as many matches as they were asked for.
	cappedShards int
	// clamped is whether matches was cut down to limit+1, so more matched than this call deletes.
	clamped bool
}

// planShardDeletes turns the per-shard UUID lists into the delete plan and the reply
// count.
func planShardDeletes(shardDocIDs map[string][]strfmt.UUID, limit int64) shardDeletePlan {
	plan := shardDeletePlan{toDelete: map[string][]strfmt.UUID{}}
	perShard := int64(perShardResolveLimit(limit))

	// Which shards fill the limit is unspecified: the loop below ranges over a map, and
	// which objects a call takes is already arbitrary.
	for shardName, docIDs := range shardDocIDs {
		resolved := int64(len(docIDs))
		if perShard > 0 && resolved >= perShard {
			plan.cappedShards++
		}
		if takes := min(resolved, limit-plan.matches); takes > 0 {
			plan.toDelete[shardName] = docIDs[:takes]
		}
		plan.matches += resolved
	}

	if limit > 0 && plan.matches > limit {
		plan.matches = limit + 1
		plan.clamped = true
	}
	return plan
}

// errNoBatchDeleteResult is reported for a uuid its shard returned no result for.
var errNoBatchDeleteResult = errors.New("shard returned no result for this object")

// nameShardDeleteResults returns one result per requested uuid, each carrying its
// uuid. A delete that fails for a whole shard comes back without ids, as a single
// entry or as one entry per object, and callers need to know which objects failed.
func nameShardDeleteResults(uuids []strfmt.UUID, objs objects.BatchSimpleObjects) objects.BatchSimpleObjects {
	if len(objs) == len(uuids) {
		// results are in request order
		for i := range objs {
			if objs[i].UUID == "" {
				objs[i].UUID = uuids[i]
			}
		}
		return objs
	}

	shardErr := errNoBatchDeleteResult
	named := make(map[strfmt.UUID]objects.BatchSimpleObject, len(objs))
	for _, obj := range objs {
		if obj.UUID != "" {
			named[obj.UUID] = obj
		} else if obj.Err != nil {
			shardErr = obj.Err
		}
	}

	out := make(objects.BatchSimpleObjects, len(uuids))
	for i, id := range uuids {
		obj, ok := named[id]
		if !ok {
			obj = objects.BatchSimpleObject{UUID: id, Err: shardErr}
		}
		out[i] = obj
	}
	return out
}

func estimateBatchMemory(objs objects.BatchObjects) int64 {
	var sum int64
	for _, item := range objs {
		sum += memwatch.EstimateObjectMemory(item.Object)
	}

	return sum
}

func estimateStorBatchMemory(objs []*storobj.Object) int64 {
	var sum int64
	for _, item := range objs {
		sum += memwatch.EstimateStorObjectMemory(item)
	}

	return sum
}
