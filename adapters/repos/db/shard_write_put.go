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
	"encoding/binary"
	"fmt"
	"reflect"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storobj"
)

func (s *Shard) PutObject(ctx context.Context, object *storobj.Object) error {
	s.activityTrackerWrite.Add(1)
	if err := s.isReadOnly(); err != nil {
		return err
	}
	if err := s.index.usageLimits.CheckObjects(ctx, 1, s.index.Config.ClassName.String()); err != nil {
		return err
	}
	uid, err := uuid.MustParse(object.ID().String()).MarshalBinary()
	if err != nil {
		return err
	}
	return s.putOne(ctx, uid, object)
}

// committedWriteContext returns the context for what follows an object's write
// to the LSM store. The vector index isn't part of that write, so stopping now
// would leave a readable object that search can't find, and nothing compares the
// two stores to notice: once an object is stored, its write has to run to the
// end, even if the caller has gone away.
func committedWriteContext(ctx context.Context) context.Context {
	return context.WithoutCancel(ctx)
}

func (s *Shard) putOne(ctx context.Context, uuid []byte, object *storobj.Object) error {
	// Reject writes carrying a dropped vector before persisting anything.
	if len(object.Vectors) > 0 || len(object.MultiVectors) > 0 {
		if err := rejectDroppedObjectVectors(s.index.getClass(), object); err != nil {
			return err
		}
	}

	status, err := s.putObjectLSM(ctx, object, uuid)
	if err != nil {
		return errors.Wrap(err, "store object in LSM store")
	}

	// object was not changed, no further updates are required
	// https://github.com/weaviate/weaviate/issues/3949
	if status.skipUpsert {
		return nil
	}

	ctx = committedWriteContext(ctx)

	for targetVector, vector := range object.Vectors {
		if err := s.updateVectorIndex(ctx, vector, status, targetVector); err != nil {
			return errors.Wrapf(err, "update vector index for target vector %s", targetVector)
		}
	}
	for targetVector, multiVector := range object.MultiVectors {
		if err := s.updateMultiVectorIndex(ctx, multiVector, status, targetVector); err != nil {
			return errors.Wrapf(err, "update multi vector index for target vector %s", targetVector)
		}
	}
	if status.docIDChanged {
		if err := s.deleteOldDocIDFromMissingVectors(object, status.oldDocID); err != nil {
			return err
		}
	}

	if s.hasLegacyVectorIndex() {
		if err := s.updateVectorIndex(ctx, object.Vector, status, ""); err != nil {
			return errors.Wrap(err, "update vector index")
		}
	}

	if err := s.updatePropertySpecificIndices(ctx, object, status); err != nil {
		return errors.Wrap(err, "update property-specific indices")
	}

	if err := s.store.WriteWALs(); err != nil {
		return errors.Wrap(err, "flush all buffered WALs")
	}

	if err := s.GetPropertyLengthTracker().Flush(); err != nil {
		return errors.Wrap(err, "flush prop length tracker to disk")
	}

	return nil
}

// deleteOldDocIDFromMissingVectors removes oldDocID from the named vector
// indexes the new object carries no vector for; the indexes of vectors it does
// carry are updated by updateVectorInVectorIndex.
func (s *Shard) deleteOldDocIDFromMissingVectors(object *storobj.Object, oldDocID uint64) error {
	var class *models.Class
	return s.ForEachVectorQueue(func(targetVector string, queue *VectorIndexQueue) error {
		if targetVector == "" {
			return nil
		}
		if _, ok := object.Vectors[targetVector]; ok {
			return nil
		}
		if _, ok := object.MultiVectors[targetVector]; ok {
			return nil
		}
		if class == nil {
			class = s.index.getClass()
		}
		if isDroppedVectorIndex(class, targetVector) {
			return nil
		}
		if err := queue.Delete(oldDocID); err != nil {
			return errors.Wrapf(err, "delete doc id %d from vector index for target vector %s", oldDocID, targetVector)
		}
		return nil
	})
}

// as the name implies this method only performs the insertions, but completely
// ignores any deletes. It thus assumes that the caller has already taken care
// of all the deletes in another way
func (s *Shard) updateVectorIndexIgnoreDelete(ctx context.Context, vector []float32,
	status objectInsertStatus,
) error {
	// vector was not changed, object was not changed or changed without changing vector
	// https://github.com/weaviate/weaviate/issues/3948
	// https://github.com/weaviate/weaviate/issues/3949
	if status.docIDPreserved || status.skipUpsert {
		return nil
	}

	// vector is now optional as of
	// https://github.com/weaviate/weaviate/issues/1800
	if len(vector) == 0 {
		return nil
	}

	_, err := s.WithVectorIndexQueue("", func(queue *VectorIndexQueue) error {
		return queue.Insert(ctx, &common.Vector[[]float32]{ID: status.docID, Vector: vector})
	})
	if err != nil {
		return errors.Wrapf(err, "insert doc id %d to vector index", status.docID)
	}

	return nil
}

// as the name implies this method only performs the insertions, but completely
// ignores any deletes. It thus assumes that the caller has already taken care
// of all the deletes in another way
func (s *Shard) updateVectorIndexesIgnoreDelete(ctx context.Context,
	vectors map[string][]float32, status objectInsertStatus,
) error {
	// vector was not changed, object was not changed or changed without changing vector
	// https://github.com/weaviate/weaviate/issues/3948
	// https://github.com/weaviate/weaviate/issues/3949
	if status.docIDPreserved || status.skipUpsert {
		return nil
	}

	// vector is now optional as of
	// https://github.com/weaviate/weaviate/issues/1800
	if len(vectors) == 0 {
		return nil
	}

	for targetVector, vector := range vectors {
		_, err := s.WithVectorIndexQueue(targetVector, func(q *VectorIndexQueue) error {
			return q.Insert(ctx, &common.Vector[[]float32]{ID: status.docID, Vector: vector})
		})
		if err != nil {
			return errors.Wrapf(err, "insert doc id %d to vector index for target vector %s", status.docID, targetVector)
		}
	}

	return nil
}

// this method implements the same logic as updateVectorIndexesIgnoreDelete but
// supports multi vectors
func (s *Shard) updateMultiVectorIndexesIgnoreDelete(ctx context.Context,
	multiVectors map[string][][]float32, status objectInsertStatus,
) error {
	// vector was not changed, object was not changed or changed without changing vector
	// https://github.com/weaviate/weaviate/issues/3948
	// https://github.com/weaviate/weaviate/issues/3949
	if status.docIDPreserved || status.skipUpsert {
		return nil
	}

	// vector is now optional as of
	// https://github.com/weaviate/weaviate/issues/1800
	if len(multiVectors) == 0 {
		return nil
	}

	for targetVector, vector := range multiVectors {
		_, err := s.WithVectorIndexQueue(targetVector, func(q *VectorIndexQueue) error {
			return q.Insert(ctx, &common.Vector[[][]float32]{ID: status.docID, Vector: vector})
		})
		if err != nil {
			return errors.Wrapf(err, "insert doc id %d to multi vector index for target vector %s", status.docID, targetVector)
		}
	}

	return nil
}

func (s *Shard) updateVectorIndex(ctx context.Context, vector []float32,
	status objectInsertStatus, targetVector string,
) error {
	return updateVectorInVectorIndex(ctx, s, targetVector, vector, status)
}

func (s *Shard) updateMultiVectorIndex(ctx context.Context, vector [][]float32,
	status objectInsertStatus, targetVector string,
) error {
	return updateVectorInVectorIndex(ctx, s, targetVector, vector, status)
}

// localIsNewer reports whether the shard's stored state for idBytes, the live
// object, or a tombstone's deletion time so an older entry can't resurrect a
// deleted object, is strictly newer than incoming. Callers hold the docIdLock.
func (s *Shard) localIsNewer(bucket *lsmkv.Bucket, idBytes []byte, prevObj *storobj.Object, incoming int64) (bool, error) {
	if prevObj != nil {
		return prevObj.LastUpdateTimeUnix() > incoming, nil
	}
	deleted, deletionTime, err := bucket.WasDeleted(idBytes)
	if err != nil {
		return false, err
	}
	if !deleted || deletionTime.IsZero() {
		return false, nil
	}
	return deletionTime.UnixMilli() > incoming, nil
}

func fetchObject(bucket *lsmkv.Bucket, idBytes []byte) (*storobj.Object, error) {
	objBytes, err := bucket.Get(idBytes)
	if err != nil {
		return nil, err
	}
	if len(objBytes) == 0 {
		return nil, nil
	}

	className, err := bucket.ClassName()
	if err != nil {
		return nil, fmt.Errorf("getting bucket class name: %w", err)
	}

	obj, err := storobj.FromBinaryDisk(objBytes, className)
	if err != nil {
		return nil, err
	}

	return obj, nil
}

// requireVectorIndexes fails a write before it stores when a vector index
// it will insert into is missing. The legacy vector needs an index when
// the schema has one.
func (s *Shard) requireVectorIndexes(vectors map[string][]float32, multiVectors map[string][][]float32, legacy []float32) error {
	has := func(name string) error {
		if _, ok := s.vectors.get(name); !ok {
			return fmt.Errorf("vector index not found for %q", name)
		}
		return nil
	}
	for name := range vectors {
		err := has(name)
		if err != nil {
			return err
		}
	}
	for name := range multiVectors {
		err := has(name)
		if err != nil {
			return err
		}
	}
	if len(legacy) > 0 && s.index.GetVectorIndexConfig("") != nil {
		return has("")
	}
	return nil
}

// claimVectorDimensions covers what an index can't validate while it is empty. Every
// length is checked before any is claimed, so a write refused for one vector doesn't
// decide the length of another index that is still empty.
func (s *Shard) claimVectorDimensions(vectors map[string][]float32, multiVectors map[string][][]float32, legacy []float32) error {
	onEachQueue := func(do func(queue *VectorIndexQueue, length int) error) error {
		for targetVector, vector := range vectors {
			if err := s.withClaimableQueue(targetVector, len(vector), do); err != nil {
				return errors.Wrapf(err, "target vector %s", targetVector)
			}
		}
		for targetVector, vector := range multiVectors {
			if len(vector) == 0 {
				continue
			}
			if err := s.withClaimableQueue(targetVector, len(vector[0]), do); err != nil {
				return errors.Wrapf(err, "target multi vector %s", targetVector)
			}
		}
		if s.index.GetVectorIndexConfig("") != nil {
			return s.withClaimableQueue("", len(legacy), do)
		}
		return nil
	}

	if err := onEachQueue((*VectorIndexQueue).checkDimensions); err != nil {
		return err
	}
	return onEachQueue((*VectorIndexQueue).claimDimensions)
}

func (s *Shard) withClaimableQueue(targetVector string, length int, do func(queue *VectorIndexQueue, length int) error) error {
	if length == 0 {
		return nil
	}

	_, err := s.WithVectorIndexQueue(targetVector, func(queue *VectorIndexQueue) error {
		if queue == nil {
			return nil
		}
		return do(queue, length)
	})
	return err
}

// validateVectors happens before any change is stored, and a missing index is a
// failure here: an object stored without its index is skipped as unchanged on the
// retry and never indexed. The indexes come first: after a restart a queue has no
// length of its own, and claiming one it hasn't checked would refuse the right one.
func (s *Shard) validateVectors(id strfmt.UUID, vectors map[string][]float32, multiVectors map[string][][]float32, legacy []float32) error {
	for targetVector, vector := range vectors {
		found, err := s.WithVectorIndex(targetVector, func(vectorIndex VectorIndex) error {
			err := checkVectorKind(vectorIndex, targetVector, false)
			if err != nil {
				return err
			}
			return vectorIndex.ValidateBeforeInsert(vector)
		})
		if !found {
			return fmt.Errorf("vector index not found for %q", targetVector)
		}
		if err != nil {
			return errors.Wrapf(err, "Validate vector index %s for target vector %s", targetVector, id)
		}
	}

	for targetVector, vector := range multiVectors {
		found, err := s.WithVectorIndex(targetVector, func(vectorIndex VectorIndex) error {
			multiIndex, err := asMultiVectorIndex(vectorIndex, targetVector)
			if err != nil {
				return err
			}
			return multiIndex.ValidateMultiBeforeInsert(vector)
		})
		if !found {
			return fmt.Errorf("vector index not found for %q", targetVector)
		}
		if err != nil {
			return errors.Wrapf(err, "Validate vector index %s for target multi vector %s", targetVector, id)
		}
	}

	// the legacy vector needs an index when the schema has one
	if len(legacy) > 0 && s.index.GetVectorIndexConfig("") != nil {
		found, err := s.WithVectorIndex("", func(index VectorIndex) error {
			err := checkVectorKind(index, "", false)
			if err != nil {
				return err
			}
			return index.ValidateBeforeInsert(legacy)
		})
		if !found {
			return fmt.Errorf(`vector index not found for ""`)
		}
		if err != nil {
			return errors.Wrapf(err, "Validate vector index for %s", id)
		}
	}

	if err := s.claimVectorDimensions(vectors, multiVectors, legacy); err != nil {
		return errors.Wrapf(err, "Validate vector index for %s", id)
	}
	return nil
}

func (s *Shard) putObjectLSM(ctx context.Context, obj *storobj.Object, idBytes []byte,
) (status objectInsertStatus, err error) {
	before := time.Now()
	defer s.metrics.PutObject(before)

	if err := s.validateVectors(obj.ID(), obj.Vectors, obj.MultiVectors, obj.Vector); err != nil {
		return status, err
	}

	bucket, release, err := s.objectsBucket()
	if err != nil {
		return status, err
	}
	defer release()
	var prevObj *storobj.Object

	// First the object bucket is checked if an object with the same uuid is alreadypresent,
	// to determine if it is insert or an update.
	// Afterwards the bucket is updated. To avoid races, only one goroutine can do this at once.
	lock := &s.docIdLock[s.uuidToIdLockPoolId(idBytes)]

	// Wait outside the RLock: initHashtree arms the gate under the write lock, so parking under RLock would deadlock it.
	if err := s.waitForMinimalHashTreeInitialization(ctx); err != nil {
		return objectInsertStatus{}, err
	}

	// wrapped in function to handle lock/unlock
	if err := func() error {
		s.asyncReplicationRWMux.RLock()
		defer s.asyncReplicationRWMux.RUnlock()

		lock.Lock()
		defer lock.Unlock()

		before = time.Now()
		prevObj, err = fetchObject(bucket, idBytes)
		if err != nil {
			return err
		}

		if fromChangeLogReplay(ctx) {
			lIsNewer, err := s.localIsNewer(bucket, idBytes, prevObj, obj.LastUpdateTimeUnix())
			if err != nil {
				return err
			}
			if lIsNewer {
				status = objectInsertStatus{skipUpsert: true}
				return nil
			}
		}

		status, err = s.determineInsertStatus(prevObj, obj)
		if err != nil {
			return err
		}
		s.metrics.PutObjectDetermineStatus(before)

		obj.DocID = status.docID
		if status.skipUpsert {
			return nil
		}

		var objBinary []byte
		if obj.PrecomputedDiskBinary != nil {
			// raw path: persist source bytes verbatim, only patching our docID.
			objBinary = obj.PrecomputedDiskBinary
			if err := storobj.PatchDocID(objBinary, status.docID); err != nil {
				return errors.Wrapf(err, "patch docID for object %s", obj.ID())
			}
		} else if objBinary, err = obj.MarshalBinaryDisk(s.index.Config.SkipWriteClassNameOnDisk); err != nil {
			return errors.Wrapf(err, "marshal object %s to binary", obj.ID())
		}

		before = time.Now()
		if err := s.upsertObjectDataLSM(bucket, idBytes, objBinary, status.docID); err != nil {
			return errors.Wrap(err, "upsert object data")
		}
		s.metrics.PutObjectUpsertObject(before)

		// Tee before hashtree: the bucket is the SSOT for movement catchup.
		s.AppendChangeLogPut(idBytes, obj.LastUpdateTimeUnix(), objBinary)

		if err := s.mayUpsertObjectHashTree(obj, idBytes, status); err != nil {
			return errors.Wrap(err, "object creation in hashtree")
		}

		return nil
	}(); err != nil {
		return objectInsertStatus{}, err
	} else if status.skipUpsert {
		return status, nil
	}

	before = time.Now()
	if err := s.updateInvertedIndexLSM(obj, status, prevObj); err != nil {
		return objectInsertStatus{}, errors.Wrap(err, "update inverted indices")
	}
	s.metrics.PutObjectUpdateInverted(before)

	return status, nil
}

func (s *Shard) mayUpsertObjectHashTree(object *storobj.Object, uuidBytes []byte, status objectInsertStatus) error {
	if s.hashtree == nil {
		return nil
	}

	return s.upsertObjectHashTree(object, uuidBytes, status)
}

func (s *Shard) upsertObjectHashTree(object *storobj.Object, uuidBytes []byte, status objectInsertStatus) error {
	if len(uuidBytes) != 16 {
		return fmt.Errorf("invalid object uuid")
	}

	if object.Object.LastUpdateTimeUnix < 1 {
		return fmt.Errorf("invalid object last update time")
	}

	leaf := s.hashtreeLeafFor(uuidBytes)

	var objectDigest [16 + 8]byte
	copy(objectDigest[:], uuidBytes)

	// Update the live tree first so a checkpoint-fold error can never leave a torn leaf.
	if status.oldUpdateTime > 0 {
		// Given only latest object version is maintained, previous registration is erased
		binary.BigEndian.PutUint64(objectDigest[16:], uint64(status.oldUpdateTime))
		s.hashtree.AggregateLeafWith(leaf, objectDigest[:])
	}
	binary.BigEndian.PutUint64(objectDigest[16:], uint64(object.Object.LastUpdateTimeUnix))
	s.hashtree.AggregateLeafWith(leaf, objectDigest[:])

	// Fold ≤cutoff changes into the checkpoint so it converges; >cutoff writes leave it frozen.
	cpht := s.asyncCheckpointHashtree
	if cpht == nil || object.Object.LastUpdateTimeUnix > s.asyncCheckpointCutoff {
		return nil
	}
	// Erase old only if the clone holds it (old ≤ cutoff); erasing a >cutoff version injects a phantom.
	if status.oldUpdateTime > 0 && status.oldUpdateTime <= s.asyncCheckpointCutoff {
		binary.BigEndian.PutUint64(objectDigest[16:], uint64(status.oldUpdateTime))
		if err := cpht.AggregateLeafWith(leaf, objectDigest[:]); err != nil {
			return err
		}
		binary.BigEndian.PutUint64(objectDigest[16:], uint64(object.Object.LastUpdateTimeUnix))
	}
	return cpht.AggregateLeafWith(leaf, objectDigest[:])
}

func (s *Shard) hashtreeLeafFor(uuidBytes []byte) uint64 {
	ht := s.hashtree
	if ht == nil {
		return 0
	}
	return hashtreeLeafForHeight(uuidBytes, ht.Height())
}

// hashtreeLeafForHeight computes the hashtree leaf index for the given UUID
// bytes at the specified tree height. hashtreeLeafFor must be called under
// asyncReplicationRWMux.RLock so that the height is consistent with the live
// hashtree pointer and cannot race with a concurrent initAsyncReplication
// replacing s.hashtree with a tree of a different height.
func hashtreeLeafForHeight(uuidBytes []byte, height int) uint64 {
	if height == 0 {
		return 0
	}
	return binary.BigEndian.Uint64(uuidBytes[:8]) >> (64 - height)
}

type objectInsertStatus struct {
	docID         uint64
	docIDChanged  bool
	oldDocID      uint64
	oldUpdateTime int64
	// docID was not changed, although object itself did. DocID can be preserved if
	// object's vector remain the same, allowing to omit vector index update which is time
	// consuming operation. New object is saved and inverted indexes updated if required.
	docIDPreserved bool
	// object was not changed, all properties and additional properties are the same as in
	// the one already stored. No object update, inverted indexes update and vector index
	// update is required.
	skipUpsert bool
}

// to be called with the current contents of a row, if the row is empty (i.e.
// didn't exist before), we will get a new docID from the central counter.
// Otherwise, we will reuse the previous docID and mark this as an update
func (s *Shard) determineInsertStatus(prevObj, nextObj *storobj.Object) (objectInsertStatus, error) {
	var out objectInsertStatus

	if prevObj == nil {
		docID, err := s.counter.GetAndInc()
		if err != nil {
			return out, errors.Wrap(err, "initial doc id: get new doc id from counter")
		}
		out.docID = docID
		return out, nil
	}

	out.oldDocID = prevObj.DocID
	out.oldUpdateTime = prevObj.LastUpdateTimeUnix()

	// If object was not changed (props and additional props of prev and next objects are the same)
	// skip updates of object, inverted indexes and vector index.
	// https://github.com/weaviate/weaviate/issues/3949
	//
	// If object was changed (props or additional props of prev and next objects differ)
	// update objects and inverted indexes, skip update of vector index.
	// https://github.com/weaviate/weaviate/issues/3948
	//
	// Due to geo index's (using HNSW vector index) requirement new docID for delete+insert
	// (delete initially adds tombstone, which "overwrite" following insert of the same docID)
	// any update of geo property needs new docID for updating geo index.
	//
	// Neither applies to an object whose vector isn't in the index: it takes the
	// regular update path below, which is what indexes it.
	if preserve, skip := compareObjsForInsertStatus(prevObj, nextObj); (preserve || skip) &&
		!s.needsVectorRepair(prevObj, nextObj) {
		out.docID = prevObj.DocID
		// Content unchanged, but if the update time advanced, take the docID-preserved
		// path instead of skipping: it refreshes the object row, hashtree leaf and
		// inverted index (incl. timestamp postings) while leaving the unchanged vector
		// index alone. Skipping would persist a stale update time and break
		// timestamp-based reconciliation (async replication, read-repair).
		if skip && nextObj.LastUpdateTimeUnix() > prevObj.LastUpdateTimeUnix() {
			preserve, skip = true, false
		}
		out.docIDPreserved = preserve
		out.skipUpsert = skip
		return out, nil
	}

	docID, err := s.counter.GetAndInc()
	if err != nil {
		return out, errors.Wrap(err, "doc id update: get new doc id from counter")
	}
	out.docID = docID
	out.docIDChanged = true

	return out, nil
}

// needsVectorRepair reports whether a write of an unchanged object has to index it.
// A write that is behind the stored object can't: it would take its update time back.
func (s *Shard) needsVectorRepair(prevObj, nextObj *storobj.Object) bool {
	return nextObj.LastUpdateTimeUnix() >= prevObj.LastUpdateTimeUnix() && s.vectorMissingFromIndex(prevObj)
}

// ghostReporter is implemented by indexes in which a document can be present
// without being reachable, see hnsw.HasGhost.
type ghostReporter interface {
	HasGhost(docID uint64) bool
}

// vectorMissingFromIndex reports whether one of the stored object's vectors is
// not in its vector index for a search to find, which is what a write that failed
// after the LSM store leaves behind.
func (s *Shard) vectorMissingFromIndex(obj *storobj.Object) bool {
	// the vector may just be waiting in the queue
	if s.index.AsyncIndexingEnabled {
		return false
	}

	if len(obj.Vector) > 0 && s.docMissingFromIndex("", obj.DocID) {
		return true
	}
	for targetVector, vector := range obj.Vectors {
		if len(vector) > 0 && s.docMissingFromIndex(targetVector, obj.DocID) {
			return true
		}
	}
	for targetVector, vector := range obj.MultiVectors {
		if len(vector) > 0 && s.docMissingFromIndex(targetVector, obj.DocID) {
			return true
		}
	}
	return false
}

func (s *Shard) docMissingFromIndex(targetVector string, docID uint64) bool {
	index, release, ok := s.AcquireVectorIndex(targetVector)
	if !ok {
		return false
	}
	defer release()

	// neither can tell: noop contains nothing, hfresh's add records no version
	if t := index.Type(); t == common.IndexTypeNoop || t == common.IndexTypeHFresh {
		return false
	}
	if ghosts, ok := index.(ghostReporter); ok && ghosts.HasGhost(docID) {
		return true
	}
	return !index.ContainsDoc(docID)
}

// determineMutableInsertStatus is a special version of determineInsertStatus
// where it does not alter the doc id if one already exists. Calling this
// method only makes sense under very special conditions, such as those
// outlined in mutableMergeObjectInTx
func (s *Shard) determineMutableInsertStatus(previous, next *storobj.Object) (objectInsertStatus, error) {
	var out objectInsertStatus

	if previous == nil {
		docID, err := s.counter.GetAndInc()
		if err != nil {
			return out, errors.Wrap(err, "initial doc id: get new doc id from counter")
		}
		out.docID = docID
		return out, nil
	}

	out.docID = previous.DocID
	out.oldUpdateTime = previous.LastUpdateTimeUnix()

	// we are planning on mutating and thus not altering the doc id
	return out, nil
}

func (s *Shard) upsertObjectDataLSM(bucket *lsmkv.Bucket, id []byte, data []byte,
	docID uint64,
) error {
	docIDBytes := make([]byte, 8)
	binary.LittleEndian.PutUint64(docIDBytes, docID)

	return bucket.Put(id, data,
		lsmkv.WithSecondaryKey(helpers.ObjectsBucketLSMDocIDSecondaryIndex, docIDBytes),
	)
}

func (s *Shard) updateInvertedIndexLSM(object *storobj.Object,
	status objectInsertStatus, prevObject *storobj.Object,
) error {
	// One snapshot for the whole write, loaded before analysis: the swap
	// publishes the overlay before it disarms, so a disarmed snapshot means
	// the analysis below already sees the overlay.
	st := s.loadPropValueIndexState()

	props, nilprops, nestedProps, err := s.AnalyzeObject(object)
	if err != nil {
		return errors.Wrap(err, "analyze next object")
	}

	var prevProps []inverted.Property
	var prevNilprops []inverted.NilProperty
	var prevNestedProps []inverted.NestedProperty

	if prevObject != nil {
		prevProps, prevNilprops, prevNestedProps, err = s.AnalyzeObject(prevObject)
		if err != nil {
			return fmt.Errorf("analyze previous object: %w", err)
		}
	}
	// if object updated (with or without docID changed)
	if status.docIDChanged || status.docIDPreserved {
		if err := s.subtractPropLengths(prevProps); err != nil {
			s.index.logger.WithField("action", "subtractPropLengths").WithError(err).Error("could not subtract prop lengths")
		}
	}

	// Removing the old docId from the factory solves an issue,
	// where, if using a NotEquals filter on a property,
	// there is a possible time period where that docId has been deleted from the inverted index,
	// but is still present in HNSW or other vector indices.
	// For any NotEquals filter, we do an Equals filter and invert it's results.
	if status.docIDChanged {
		s.bitmapFactory.RemoveIds(status.oldDocID)
	}

	if err := s.SetPropertyLengths(props); err != nil {
		return errors.Wrap(err, "store field length values for props")
	}

	var propsToAdd []inverted.Property
	var propsToDel []inverted.Property
	var nilpropsToAdd []inverted.NilProperty
	var nilpropsToDel []inverted.NilProperty

	// determine only changed properties to avoid unnecessary updates of inverted indexes
	if status.docIDPreserved {
		delta := inverted.DeltaSkipSearchable(prevProps, props, s.getSearchableBlockmaxProperties())

		propsToAdd = delta.ToAdd
		propsToDel = delta.ToDelete
		deltaNil := inverted.DeltaNil(prevNilprops, nilprops)
		nilpropsToAdd = deltaNil.ToAdd
		nilpropsToDel = deltaNil.ToDelete
	} else {
		propsToAdd = inverted.DedupItems(props)
		propsToDel = inverted.DedupItems(prevProps)
		nilpropsToAdd = nilprops
		nilpropsToDel = prevNilprops
	}

	if prevObject != nil {
		// TODO: metrics
		if err := s.deleteFromInvertedIndicesLSM(propsToDel, nilpropsToDel, status.oldDocID, st); err != nil {
			return fmt.Errorf("delete inverted indices props: %w", err)
		}
		if err := s.deleteNestedInvertedIndicesLSM(prevNestedProps, status.oldDocID); err != nil {
			return fmt.Errorf("delete nested inverted indices: %w", err)
		}
		if s.index.Config.TrackVectorDimensions {
			err = prevObject.IterateThroughVectorDimensions(func(targetVector string, dims int) error {
				if err = s.removeDimensionsLSM(dims, status.oldDocID, targetVector); err != nil {
					return fmt.Errorf("remove dimension tracking for vector %q: %w", targetVector, err)
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
	}

	before := time.Now()
	if err := s.extendInvertedIndicesLSM(propsToAdd, nilpropsToAdd, status.docID, st); err != nil {
		return fmt.Errorf("put inverted indices props: %w", err)
	}
	if err := s.extendNestedInvertedIndicesLSM(nestedProps, status.docID); err != nil {
		return fmt.Errorf("put nested inverted indices: %w", err)
	}
	s.metrics.InvertedExtend(before, len(propsToAdd))

	if s.index.Config.TrackVectorDimensions {
		err = object.IterateThroughVectorDimensions(func(targetVector string, dims int) error {
			if err = s.extendDimensionTrackerLSM(dims, status.docID, targetVector); err != nil {
				return fmt.Errorf("add dimension tracking for vector %q: %w", targetVector, err)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}

	// Mirrors this write into the ingest bucket under the TARGET analysis for
	// scope props suppressed above; no-op absent a migration.
	if err := s.migrationDoubleWrite(st, object, prevObject, status); err != nil {
		return fmt.Errorf("migration double-write: %w", err)
	}

	return nil
}

func compareObjsForInsertStatus(prevObj, nextObj *storobj.Object) (preserve, skip bool) {
	prevProps, ok := prevObj.Object.Properties.(map[string]interface{})
	if !ok {
		return false, false
	}
	nextProps, ok := nextObj.Object.Properties.(map[string]interface{})
	if !ok {
		return false, false
	}
	if !geoPropsEqual(prevProps, nextProps) {
		return false, false
	}
	if !common.VectorsEqual(prevObj.Vector, nextObj.Vector) {
		return false, false
	}
	if !targetVectorsEqual(prevObj.Vectors, nextObj.Vectors) {
		return false, false
	}
	if !targetMultiVectorsEqual(prevObj.MultiVectors, nextObj.MultiVectors) {
		return false, false
	}
	if !addPropsEqual(prevObj.Object.Additional, nextObj.Object.Additional) {
		return true, false
	}
	if !propsEqual(prevProps, nextProps) {
		return true, false
	}
	return false, true
}

func geoPropsEqual(prevProps, nextProps map[string]interface{}) bool {
	geoPropsCompared := map[string]struct{}{}

	for name, prevVal := range prevProps {
		switch prevGeoVal := prevVal.(type) {
		case *models.GeoCoordinates:
			nextVal, ok := nextProps[name]
			if !ok {
				// matching prop does not exist in next
				return false
			}

			switch nextGeoVal := nextVal.(type) {
			case *models.GeoCoordinates:
				if !reflect.DeepEqual(prevGeoVal, nextGeoVal) {
					// matching geo props in prev and next differ
					return false
				}
			default:
				// matching prop in next is not geo
				return false
			}
			geoPropsCompared[name] = struct{}{}
		}
	}

	for name, nextVal := range nextProps {
		switch nextVal.(type) {
		case *models.GeoCoordinates:
			if _, ok := geoPropsCompared[name]; !ok {
				// matching geo prop does not exist in prev
				return false
			}
		}
	}

	return true
}

func timeToString(t time.Time) string {
	if b, err := t.MarshalText(); err == nil {
		return string(b)
	}
	return ""
}

func uuidToString(u uuid.UUID) string {
	if b, err := u.MarshalText(); err == nil {
		return string(b)
	}
	return ""
}

func targetVectorsEqual(prevTargetVectors, nextTargetVectors map[string][]float32) bool {
	return targetVectorsEqualCheck(prevTargetVectors, nextTargetVectors, common.VectorsEqual)
}

func targetMultiVectorsEqual(prevTargetVectors, nextTargetVectors map[string][][]float32) bool {
	return targetVectorsEqualCheck(prevTargetVectors, nextTargetVectors, common.MultiVectorsEqual)
}

func targetVectorsEqualCheck[T []float32 | [][]float32](prevTargetVectors, nextTargetVectors map[string]T,
	vectorsEqual func(vecA, vecB T) bool,
) bool {
	if len(prevTargetVectors) == 0 && len(nextTargetVectors) == 0 {
		return true
	}

	visited := map[string]struct{}{}
	for vecName, vec := range prevTargetVectors {
		if !vectorsEqual(vec, nextTargetVectors[vecName]) {
			return false
		}
		visited[vecName] = struct{}{}
	}
	for vecName, vec := range nextTargetVectors {
		if _, ok := visited[vecName]; !ok {
			if !vectorsEqual(vec, prevTargetVectors[vecName]) {
				return false
			}
		}
	}

	return true
}

func addPropsEqual(prevAddProps, nextAddProps models.AdditionalProperties) bool {
	return reflect.DeepEqual(prevAddProps, nextAddProps)
}

func propsEqual(prevProps, nextProps map[string]interface{}) bool {
	if len(prevProps) != len(nextProps) {
		return false
	}

	for name := range nextProps {
		if _, ok := prevProps[name]; !ok {
			return false
		}

		switch nextVal := nextProps[name].(type) {
		case time.Time:
			if timeToString(nextVal) != prevProps[name] {
				return false
			}

		case []time.Time:
			prevVal, ok := prevProps[name].([]string)
			if !ok {
				return false
			}
			if len(nextVal) != len(prevVal) {
				return false
			}
			for i := range nextVal {
				if timeToString(nextVal[i]) != prevVal[i] {
					return false
				}
			}

		case uuid.UUID:
			if uuidToString(nextVal) != prevProps[name] {
				return false
			}

		case []uuid.UUID:
			prevVal, ok := prevProps[name].([]string)
			if !ok {
				return false
			}
			if len(nextVal) != len(prevVal) {
				return false
			}
			for i := range nextVal {
				if uuidToString(nextVal[i]) != prevVal[i] {
					return false
				}
			}

		case map[string]interface{}: // data type "object"
			prevVal, ok := prevProps[name].(map[string]interface{})
			if !ok {
				return false
			}
			if !propsEqual(prevVal, nextVal) {
				return false
			}

		case []interface{}: // data type "objects"
			prevVal, ok := prevProps[name].([]interface{})
			if !ok {
				return false
			}
			if len(nextVal) != len(prevVal) {
				return false
			}
			for i := range nextVal {
				nextValI, ok := nextVal[i].(map[string]interface{})
				if !ok {
					return false
				}
				prevValI, ok := prevVal[i].(map[string]interface{})
				if !ok {
					return false
				}
				if !propsEqual(prevValI, nextValI) {
					return false
				}
			}

		default:
			if !reflect.DeepEqual(nextProps[name], prevProps[name]) {
				return false
			}
		}
	}

	return true
}

func updateVectorInVectorIndex[T dto.Embedding](ctx context.Context, shard *Shard, targetVector string, vector T,
	status objectInsertStatus,
) error {
	queue, release, ok := shard.AcquireVectorIndexQueue(targetVector)
	if !ok {
		return fmt.Errorf("vector index not found for %s", targetVector)
	}
	defer release()

	// even if no vector is provided in an update, we still need
	// to delete the previous vector from the index, if it
	// exists. otherwise, the associated doc id is left dangling,
	// resulting in failed attempts to merge an object on restarts.
	if status.docIDChanged {
		if err := queue.Delete(status.oldDocID); err != nil {
			return errors.Wrapf(err, "delete doc id %d from vector index", status.oldDocID)
		}
	}

	// vector was not changed, object was updated without changing docID
	// https://github.com/weaviate/weaviate/issues/3948
	if status.docIDPreserved {
		return nil
	}

	// vector is now optional as of
	// https://github.com/weaviate/weaviate/issues/1800
	if len(vector) == 0 {
		return nil
	}

	if err := queue.Insert(ctx, &common.Vector[T]{ID: status.docID, Vector: vector}); err != nil {
		return errors.Wrapf(err, "insert doc id %d to vector index", status.docID)
	}

	if err := queue.Flush(); err != nil {
		return errors.Wrap(err, "flush all vector index buffered WALs")
	}

	return nil
}
