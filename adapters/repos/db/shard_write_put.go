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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"reflect"
	"time"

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

	if queue, ok := s.GetVectorIndexQueue(""); ok {
		if err := queue.Insert(ctx, &common.Vector[[]float32]{ID: status.docID, Vector: vector}); err != nil {
			return errors.Wrapf(err, "insert doc id %d to vector index", status.docID)
		}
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
		if q, ok := s.GetVectorIndexQueue(targetVector); ok {
			if err := q.Insert(ctx, &common.Vector[[]float32]{ID: status.docID, Vector: vector}); err != nil {
				return errors.Wrapf(err, "insert doc id %d to vector index for target vector %s", status.docID, targetVector)
			}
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
		if q, ok := s.GetVectorIndexQueue(targetVector); ok {
			if err := q.Insert(ctx, &common.Vector[[][]float32]{ID: status.docID, Vector: vector}); err != nil {
				return errors.Wrapf(err, "insert doc id %d to multi vector index for target vector %s", status.docID, targetVector)
			}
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
	return decodeStoredObject(bucket, objBytes)
}

func decodeStoredObject(bucket *lsmkv.Bucket, objBytes []byte) (*storobj.Object, error) {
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

func (s *Shard) putObjectLSM(ctx context.Context, obj *storobj.Object, idBytes []byte,
) (status objectInsertStatus, err error) {
	before := time.Now()
	defer s.metrics.PutObject(before)

	for targetVector, vector := range obj.Vectors {
		if vectorIndex, ok := s.GetVectorIndex(targetVector); ok {
			err = checkVectorKind(vectorIndex, targetVector, false)
			if err != nil {
				return status, errors.Wrapf(err, "Validate vector index %s for target vector %s", targetVector, obj.ID())
			}
			err = vectorIndex.ValidateBeforeInsert(vector)
			if err != nil {
				return status, errors.Wrapf(err, "Validate vector index %s for target vector %s", targetVector, obj.ID())
			}
		}
	}

	for targetVector, vector := range obj.MultiVectors {
		if vectorIndex, ok := s.GetVectorIndex(targetVector); ok {
			multiIndex, err := asMultiVectorIndex(vectorIndex, targetVector)
			if err != nil {
				return status, errors.Wrapf(err, "Validate vector index %s for target multi vector %s", targetVector, obj.ID())
			}
			err = multiIndex.ValidateMultiBeforeInsert(vector)
			if err != nil {
				return status, errors.Wrapf(err, "Validate vector index %s for target multi vector %s", targetVector, obj.ID())
			}
		}
	}

	if len(obj.Vector) > 0 && s.hasLegacyVectorIndex() {
		// validation needs to happen before any changes are done. Otherwise, insertion is aborted somewhere in-between.
		if index, ok := s.GetVectorIndex(""); ok {
			if err = checkVectorKind(index, "", false); err != nil {
				return status, errors.Wrapf(err, "Validate vector index for %s", obj.ID())
			}
			if err = index.ValidateBeforeInsert(obj.Vector); err != nil {
				return status, errors.Wrapf(err, "Validate vector index for %s", obj.ID())
			}
		}
	}

	bucket, release, err := s.objectsBucket()
	if err != nil {
		return status, err
	}
	defer release()
	var prevObj *storobj.Object

	// The object row, inverted index and dimensions are all updated under the
	// per-object lock: a docID change removes the old docID from the indexes,
	// and a concurrent writer of the same object must not re-add it afterwards.
	// The analysis runs before the lock unless the write is likely discarded.
	// It is redone under the lock, before the row is written, when the stored
	// row or the schema changed or the pre-lock analysis failed;
	// updateInvertedIndexLSM redoes it when a reindex snapshot moved.
	lock := &s.docIdLock[s.uuidToIdLockPoolId(idBytes)]

	// Wait outside the RLock: initHashtree arms the gate under the write lock, so parking under RLock would deadlock it.
	if err := s.waitForMinimalHashTreeInitialization(ctx); err != nil {
		return objectInsertStatus{}, err
	}

	// Analyze under this snapshot; updateInvertedIndexLSM redoes it if a
	// reindex moves the snapshot while we wait for the lock.
	st := s.loadPropValueIndexState()
	guess := s.readObjectForWrite(bucket, idBytes)
	var analyses writeAnalyses
	if !s.writeLikelyDiscarded(ctx, bucket, idBytes, guess.obj, obj) {
		// A failure here is redone, and reported, under the lock.
		analyses, _ = s.analyzeWrite(obj, guess.obj)
	}

	// wrapped in function to handle lock/unlock
	if err := func() error {
		s.asyncReplicationRWMux.RLock()
		defer s.asyncReplicationRWMux.RUnlock()

		before = time.Now()
		lock.Lock()
		defer lock.Unlock()
		s.metrics.DocIDLockWait("put", before)

		before = time.Now()
		prev, unchanged, err := s.confirmObjectForWrite(bucket, idBytes, guess)
		if err != nil {
			return err
		}
		prevObj = prev.obj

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

		if !analyses.done || !unchanged || !s.analysesCurrent(analyses, obj) {
			if analyses, err = s.analyzeWrite(obj, prevObj); err != nil {
				return err
			}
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

		before = time.Now()
		if err := s.updateInvertedIndexLSM(st, obj, analyses.next, status, prevObj, analyses.prev); err != nil {
			return errors.Wrap(err, "update inverted indices")
		}
		s.metrics.PutObjectUpdateInverted(before)

		return nil
	}(); err != nil {
		return objectInsertStatus{}, err
	}

	return status, nil
}

// objectAnalysis is an object's inverted-index analysis.
type objectAnalysis struct {
	props    []inverted.Property
	nilProps []inverted.NilProperty
	nested   []inverted.NestedProperty
}

func (s *Shard) analyzeObjectForWrite(obj *storobj.Object, c *models.Class) (objectAnalysis, error) {
	if obj == nil {
		return objectAnalysis{}, nil
	}
	props, nilProps, nested, err := s.analyzeObjectWithClass(obj, c)
	if err != nil {
		return objectAnalysis{}, err
	}
	return objectAnalysis{props: props, nilProps: nilProps, nested: nested}, nil
}

// writeAnalyses are the analyses of an incoming object and the stored object
// it replaces, made under the schema whose fingerprint is schemaFP.
type writeAnalyses struct {
	next, prev objectAnalysis
	schemaFP   uint64
	done       bool
}

// analyzeWrite analyzes both objects against a single read of next's class.
func (s *Shard) analyzeWrite(next, prev *storobj.Object) (writeAnalyses, error) {
	c := s.index.getSchema.ReadOnlyClass(next.Class().String())
	if c == nil {
		return writeAnalyses{}, fmt.Errorf("could not find class %s in schema", next.Class().String())
	}
	nextAnalysis, err := s.analyzeObjectForWrite(next, c)
	if err != nil {
		return writeAnalyses{}, errors.Wrap(err, "analyze next object")
	}
	prevAnalysis, err := s.analyzeObjectForWrite(prev, c)
	if err != nil {
		return writeAnalyses{}, fmt.Errorf("analyze previous object: %w", err)
	}
	return writeAnalyses{
		next: nextAnalysis, prev: prevAnalysis, schemaFP: schemaFingerprint(c.Properties), done: true,
	}, nil
}

// analysesCurrent reports whether obj's class still has the schema the
// analyses were made under. A property update can mutate the shared
// *models.Property in place, so the check compares a fingerprint of the
// fields the analysis reads, not pointers. The class-level null-state, length
// and timestamp flags are immutable.
func (s *Shard) analysesCurrent(analyses writeAnalyses, obj *storobj.Object) bool {
	c := s.index.getSchema.ReadOnlyClass(obj.Class().String())
	return c != nil && schemaFingerprint(c.Properties) == analyses.schemaFP
}

// writeLikelyDiscarded reports whether the write of next over prev will be
// skipped as a no-op or an older replayed version, so analyzing it can be
// skipped too. It mirrors determineInsertStatus and localIsNewer, which make
// the actual decision under the lock.
func (s *Shard) writeLikelyDiscarded(ctx context.Context, bucket *lsmkv.Bucket, idBytes []byte,
	prev, next *storobj.Object,
) bool {
	if fromChangeLogReplay(ctx) {
		if newer, err := s.localIsNewer(bucket, idBytes, prev, next.LastUpdateTimeUnix()); err == nil && newer {
			return true
		}
	}
	if prev == nil || next.LastUpdateTimeUnix() > prev.LastUpdateTimeUnix() {
		return false
	}
	_, skip := compareObjsForInsertStatus(prev, next)
	return skip
}

// storedObject is a stored object row and its decoded object.
type storedObject struct {
	raw []byte
	obj *storobj.Object
}

// readObjectForWrite reads the stored row without the per-object lock, so the
// analysis can stay out of the lock when nothing writes the object
// concurrently. The result is only a guess that confirmObjectForWrite checks
// under the lock; a failed read is redone there.
func (s *Shard) readObjectForWrite(bucket *lsmkv.Bucket, idBytes []byte) storedObject {
	raw, err := bucket.Get(idBytes)
	if err != nil {
		return storedObject{}
	}
	obj, err := decodeStoredObject(bucket, raw)
	if err != nil {
		return storedObject{}
	}
	return storedObject{raw: raw, obj: obj}
}

// confirmObjectForWrite re-reads the row under the per-object lock. It returns
// the guess and true if the row is byte-identical, else the decoded row.
func (s *Shard) confirmObjectForWrite(bucket *lsmkv.Bucket, idBytes []byte, guess storedObject,
) (storedObject, bool, error) {
	raw, err := bucket.Get(idBytes)
	if err != nil {
		return storedObject{}, false, err
	}
	if bytes.Equal(raw, guess.raw) {
		return guess, true, nil
	}
	obj, err := decodeStoredObject(bucket, raw)
	if err != nil {
		return storedObject{}, false, err
	}
	return storedObject{raw: raw, obj: obj}, false, nil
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
	if preserve, skip := compareObjsForInsertStatus(prevObj, nextObj); preserve || skip {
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

// updateInvertedIndexLSM must run under the object's docIdLock, after the
// object row is written. next and prev must have been analyzed after st was
// loaded: the swap publishes the overlay before it disarms, so a disarmed
// snapshot means the analysis already sees the overlay.
func (s *Shard) updateInvertedIndexLSM(st *propValueIndexState, object *storobj.Object, next objectAnalysis,
	status objectInsertStatus, prevObject *storobj.Object, prev objectAnalysis,
) error {
	// A reindex armed after this load backfills rows updated before its
	// cutoff, which includes this row, so the snapshot must be read after the
	// row write. The analyses were made under st and are redone if it has
	// moved since.
	if cur := s.loadPropValueIndexState(); cur != st {
		st = cur
		redone, err := s.analyzeWrite(object, prevObject)
		if err != nil {
			return err
		}
		next, prev = redone.next, redone.prev
	}

	props, nilprops, nestedProps := next.props, next.nilProps, next.nested
	prevProps, prevNilprops, prevNestedProps := prev.props, prev.nilProps, prev.nested

	var err error
	// if object updated (with or without docID changed)
	if status.docIDChanged || status.docIDPreserved {
		if err := s.subtractPropLengths(prevProps); err != nil {
			s.index.logger.WithField("action", "subtractPropLengths").Errorf("could not subtract prop lengths: %v", err)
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
	queue, ok := shard.GetVectorIndexQueue(targetVector)
	if !ok {
		return fmt.Errorf("vector index not found for %s", targetVector)
	}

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
