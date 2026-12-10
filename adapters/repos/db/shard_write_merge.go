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

	"github.com/google/uuid"
	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
)

var errObjectNotFound = errors.New("object not found")

func (s *Shard) MergeObject(ctx context.Context, merge objects.MergeDocument) error {
	s.activityTrackerWrite.Add(1)
	if err := s.isReadOnly(); err != nil {
		return err
	}

	for targetVector, vector := range merge.Vectors {
		// validation needs to happen before any changes are done. Otherwise, insertion is aborted somewhere in-between.
		vectorIndex, ok := s.GetVectorIndex(targetVector)
		if !ok {
			return errors.Errorf("validate vector index for update of %v for target vector %s: vector index not found", merge.ID, targetVector)
		}
		switch v := vector.(type) {
		case []float32:
			err := checkVectorKind(vectorIndex, targetVector, false)
			if err != nil {
				return errors.Wrapf(err, "validate vector index for update of %v for target vector %s", merge.ID, targetVector)
			}
			err = vectorIndex.ValidateBeforeInsert(v)
			if err != nil {
				return errors.Wrapf(err, "validate vector index for update of %v for target vector %s", merge.ID, targetVector)
			}
		case [][]float32:
			multiIndex, err := asMultiVectorIndex(vectorIndex, targetVector)
			if err != nil {
				return errors.Wrapf(err, "validate multi vector index for update of %v for target vector %s", merge.ID, targetVector)
			}
			err = multiIndex.ValidateMultiBeforeInsert(v)
			if err != nil {
				return errors.Wrapf(err, "validate multi vector index for update of %v for target vector %s", merge.ID, targetVector)
			}
		default:
			return errors.Errorf("validate vector index for update of %v for target vector %s: unrecongnized vector type: %T", merge.ID, targetVector, vector)
		}
	}

	if len(merge.Vector) > 0 {
		vectorIndex, ok := s.GetVectorIndex("")
		if !ok {
			return errors.Errorf("validate vector index for update of %v for vector: vector index not found", merge.ID)
		}

		// validation needs to happen before any changes are done. Otherwise, insertion is aborted somewhere in-between.
		err := checkVectorKind(vectorIndex, "", false)
		if err != nil {
			return errors.Wrapf(err, "validate vector index for update of %v", merge.ID)
		}
		err = vectorIndex.ValidateBeforeInsert(merge.Vector)
		if err != nil {
			return errors.Wrapf(err, "validate vector index for update of %v", merge.ID)
		}
	}

	idBytes, err := uuid.MustParse(merge.ID.String()).MarshalBinary()
	if err != nil {
		return err
	}

	return s.merge(ctx, idBytes, merge)
}

func (s *Shard) merge(ctx context.Context, idBytes []byte, doc objects.MergeDocument) error {
	// Read once: reused by the reject below and the carried-over skip in the
	// re-index loop. Lives here, not in MergeObject, because replication enters
	// merge directly (shard_replication.go). The snapshot is intentionally
	// consistent — a drop landing after this read isn't seen for the rest of the
	// call (a pre-existing concurrent-schema-change window, not widened here).
	class := s.index.getClass()

	// Reject a merge that explicitly supplies a dropped vector.
	for targetVector := range doc.Vectors {
		if isDroppedVectorIndex(class, targetVector) {
			return errDroppedVectorIndex(targetVector)
		}
	}

	obj, status, err := s.mergeObjectInStorage(ctx, doc, idBytes, class)
	if err != nil {
		return err
	}

	// object was not changed, no further updates are required
	// https://github.com/weaviate/weaviate/issues/3949
	if status.skipUpsert {
		return nil
	}

	for targetVector, vector := range obj.Vectors {
		if isDroppedVectorIndex(class, targetVector) {
			continue
		}
		if err = s.updateVectorIndex(ctx, vector, status, targetVector); err != nil {
			return errors.Wrapf(err, "update vector index for target vector %s", targetVector)
		}
	}
	for targetVector, vector := range obj.MultiVectors {
		if isDroppedVectorIndex(class, targetVector) {
			continue
		}
		if err = s.updateMultiVectorIndex(ctx, vector, status, targetVector); err != nil {
			return errors.Wrapf(err, "update multi vector index for target vector %s", targetVector)
		}
	}

	if s.hasLegacyVectorIndex() {
		if err = s.updateVectorIndex(ctx, obj.Vector, status, ""); err != nil {
			return errors.Wrap(err, "update vector index")
		}
	}

	if err := s.updatePropertySpecificIndices(ctx, obj, status); err != nil {
		return errors.Wrap(err, "update property-specific indices")
	}

	if err := s.store.WriteWALs(); err != nil {
		return errors.Wrap(err, "flush all buffered WALs")
	}

	return nil
}

func (s *Shard) mergeObjectInStorage(ctx context.Context, merge objects.MergeDocument,
	idBytes []byte, class *models.Class,
) (*storobj.Object, objectInsertStatus, error) {
	bucket, release, err := s.objectsBucket()
	if err != nil {
		return nil, objectInsertStatus{}, err
	}
	defer release()

	var prevObj, obj *storobj.Object
	var status objectInsertStatus

	// see comment in shard_write_put.go::putObjectLSM
	lock := &s.docIdLock[s.uuidToIdLockPoolId(idBytes)]

	// Wait outside the RLock; see shard_write_put.go (calling it under RLock is a recursive read-lock deadlock).
	if err := s.waitForMinimalHashTreeInitialization(ctx); err != nil {
		return nil, objectInsertStatus{}, err
	}

	// wrapped in function to handle lock/unlock
	if err := func() error {
		s.asyncReplicationRWMux.RLock()
		defer s.asyncReplicationRWMux.RUnlock()

		lock.Lock()
		defer lock.Unlock()

		var err error
		prevObj, err = fetchObject(bucket, idBytes)
		if err != nil {
			return errors.Wrap(err, "get bucket")
		}

		if prevObj == nil {
			return errObjectNotFound
		}

		obj, _, err = s.mergeObjectData(prevObj, merge)
		if err != nil {
			return errors.Wrap(err, "merge object data")
		}

		// A property-only merge carries the previous version's vectors forward;
		// a dropped one must not be re-persisted into a new segment.
		stripDroppedVectors(class, obj)

		status, err = s.determineInsertStatus(prevObj, obj)
		if err != nil {
			return errors.Wrap(err, "check insert/update status")
		}

		obj.DocID = status.docID
		if status.skipUpsert {
			return nil
		}

		objBytes, err := obj.MarshalBinaryDisk(s.index.Config.SkipWriteClassNameOnDisk)
		if err != nil {
			return errors.Wrapf(err, "marshal object %s to binary", obj.ID())
		}

		if err := s.upsertObjectDataLSM(bucket, idBytes, objBytes, status.docID); err != nil {
			return errors.Wrap(err, "upsert object data")
		}
		// Out of the universe right after the row write, so NotEqual cannot match an id the
		// vector index still holds, and no later failure can strand it there.
		if status.docIDChanged {
			s.bitmapFactory.RemoveIds(status.oldDocID)
		}

		// Tee before hashtree: the bucket is the SSOT for movement catchup.
		// This path does NOT funnel through putObjectLSM, so it needs its own tee.
		s.AppendChangeLogPut(idBytes, obj.LastUpdateTimeUnix(), objBytes)

		if err := s.mayUpsertObjectHashTree(obj, idBytes, status); err != nil {
			return errors.Wrap(err, "object merge in hashtree")
		}

		return nil
	}(); err != nil {
		return nil, objectInsertStatus{}, err
	} else if status.skipUpsert {
		return obj, status, nil
	}

	if err := s.updateInvertedIndexLSM(obj, status, prevObj); err != nil {
		return nil, status, errors.Wrap(err, "update inverted indices")
	}

	return obj, status, nil
}

// mutableMergeObjectLSM is a special version of mergeObjectInTx where no doc
// id increases will be made, but instead the old doc ID will be re-used. This
// is only possible if the following two conditions are met:
//
//  1. We only add to the inverted index, but there is nothing which requires
//     cleaning up. Example `name: "John"` is updated to `name: "John Doe"`,
//     this is valid because we only add new entry for "Doe", but do not alter
//     the existing entry for "John"
//     An invalid update would be `name:"John"` is updated to `name:"Diane"`,
//     this would require a cleanup for the existing link from "John" to this
//     doc id, which is not possible. The only way to clean up is to increase
//     the doc id and delete all entries for the old one
//
//  2. The vector position is not altered. Vector Indices cannot be mutated
//     therefore a vector update would not be reflected
//
// The above makes this a perfect candidate for a batch reference update as
// this alters neither the vector position, nor does it remove anything from
// the inverted index except the doc id's previous _lastUpdateTimeUnix posting.
func (s *Shard) mutableMergeObjectLSM(ctx context.Context, merge objects.MergeDocument,
	idBytes []byte,
) (mutableMergeResult, error) {
	out := mutableMergeResult{}

	bucket, release, err := s.objectsBucket()
	if err != nil {
		return out, err
	}
	defer release()

	// Wait outside the RLock; see shard_write_put.go (calling it under RLock is a recursive read-lock deadlock).
	if err := s.waitForMinimalHashTreeInitialization(ctx); err != nil {
		return out, err
	}

	s.asyncReplicationRWMux.RLock()
	defer s.asyncReplicationRWMux.RUnlock()

	// see comment in shard_write_put.go::putObjectLSM
	lock := &s.docIdLock[s.uuidToIdLockPoolId(idBytes)]
	lock.Lock()
	defer lock.Unlock()

	prevObj, err := fetchObject(bucket, idBytes)
	if err != nil {
		return out, err
	}

	if prevObj == nil {
		uid := uuid.UUID{}
		uid.UnmarshalBinary(idBytes)
		return out, fmt.Errorf("object with id %s not found", uid)
	}

	obj, notEmptyPrevObj, err := s.mergeObjectData(prevObj, merge)
	if err != nil {
		return out, errors.Wrap(err, "merge object data")
	}

	// Same carry-over hazard as mergeObjectInStorage: reference-only merges must
	// not re-persist a dropped vector.
	stripDroppedVectors(s.index.getClass(), obj)

	out.next = obj
	out.previous = notEmptyPrevObj

	status, err := s.determineMutableInsertStatus(prevObj, obj)
	if err != nil {
		return out, errors.Wrap(err, "check insert/update status")
	}
	out.status = status

	obj.DocID = status.docID // is not changed
	objBytes, err := obj.MarshalBinaryDisk(s.index.Config.SkipWriteClassNameOnDisk)
	if err != nil {
		return out, errors.Wrapf(err, "marshal object %s to binary", obj.ID())
	}

	if err := s.upsertObjectDataLSM(bucket, idBytes, objBytes, status.docID); err != nil {
		return out, errors.Wrap(err, "upsert object data")
	}

	// Tee before hashtree: the bucket is the SSOT for movement catchup.
	// Mutable merge cannot produce skipUpsert, so no skip-gate is needed.
	s.AppendChangeLogPut(idBytes, obj.LastUpdateTimeUnix(), objBytes)

	if err := s.mayUpsertObjectHashTree(obj, idBytes, status); err != nil {
		return out, fmt.Errorf("object merge in hashtree: %w", err)
	}

	// The row's update time changes here, so its _lastUpdateTimeUnix posting
	// moves too. Other inverted indices are not updated: that requires delta
	// analysis by the caller.
	if err := s.moveLastUpdateTimePosting(prevObj, obj, status.docID); err != nil {
		return out, err
	}

	return out, nil
}

func (s *Shard) moveLastUpdateTimePosting(prev, next *storobj.Object, docID uint64) error {
	if !s.index.invertedIndexConfig.IndexTimestamps ||
		prev.LastUpdateTimeUnix() == next.LastUpdateTimeUnix() {
		return nil
	}

	oldProp, err := inverted.NewTimestampProp(filters.InternalPropLastUpdateTimeUnix, prev.LastUpdateTimeUnix())
	if err != nil {
		return err
	}
	newProp, err := inverted.NewTimestampProp(filters.InternalPropLastUpdateTimeUnix, next.LastUpdateTimeUnix())
	if err != nil {
		return err
	}

	st := s.loadPropValueIndexState()
	if err := s.deleteFromInvertedIndicesLSM([]inverted.Property{oldProp}, nil, docID, st); err != nil {
		return fmt.Errorf("remove previous update time posting: %w", err)
	}
	if err := s.extendInvertedIndicesLSM([]inverted.Property{newProp}, nil, docID, st); err != nil {
		return fmt.Errorf("add update time posting: %w", err)
	}
	return nil
}

type mutableMergeResult struct {
	next     *storobj.Object
	previous *storobj.Object
	status   objectInsertStatus
}

func (s *Shard) mergeObjectData(prevObj *storobj.Object,
	merge objects.MergeDocument,
) (*storobj.Object, *storobj.Object, error) {
	if prevObj == nil {
		s.index.logger.WithField("id", merge.ID).Error("resurrecting a zombie object")
		// DocID must be overwritten after status check, simply set to initial
		// value
		prevObj = storobj.New(0)
		prevObj.SetClass(merge.Class)
		prevObj.SetID(merge.ID)
	}

	return mergeProps(prevObj, merge, s.class), prevObj, nil
}

func mergeProps(previous *storobj.Object,
	merge objects.MergeDocument,
	cls *models.Class,
) *storobj.Object {
	next := previous.DeepCopyDangerous()
	properties, ok := next.Properties().(map[string]interface{})
	if !ok || properties == nil {
		properties = map[string]interface{}{}
	}

	// remove properties from object that have been set to nil
	for _, propToDelete := range merge.PropertiesToDelete {
		delete(properties, propToDelete)
	}

	for propName, value := range merge.PrimitiveSchema {
		// for primitive props, we simply need to overwrite
		properties[propName] = value
	}

	for _, ref := range merge.References {
		propName := ref.From.Property.String()
		prop := properties[propName]
		propParsed, ok := prop.(models.MultipleRef)
		if !ok {
			propParsed = models.MultipleRef{}
		}
		propParsed = append(propParsed, ref.To.SingleRef())
		if prop, err := schema.GetPropertyByName(cls, ref.From.Property.String()); err == nil {
			if prop.DisableDuplicatedReferences != nil && *prop.DisableDuplicatedReferences {
				properties[propName] = dedupRefs(propParsed)
				continue
			}
		}
		properties[propName] = propParsed

	}

	if merge.Vector == nil {
		next.Vector = previous.Vector
	} else {
		next.Vector = merge.Vector
	}

	if len(merge.Vectors) == 0 {
		next.Vectors = previous.Vectors
		next.MultiVectors = previous.MultiVectors
	} else {
		next.Vectors = vectorsAsMap(merge.Vectors)
		next.MultiVectors = multiVectorsAsMap(merge.Vectors)
	}

	next.Object.LastUpdateTimeUnix = merge.UpdateTime
	next.SetProperties(properties)

	return next
}

func dedupRefs(refs models.MultipleRef) models.MultipleRef {
	seen := make(map[string]struct{})
	var deduped models.MultipleRef
	for _, ref := range refs {
		key := fmt.Sprintf("%s|%s", ref.Beacon, ref.Class)
		if _, ok := seen[key]; !ok {
			seen[key] = struct{}{}
			deduped = append(deduped, ref)
		}
	}
	return deduped
}

func vectorsAsMap(in models.Vectors) map[string][]float32 {
	if len(in) > 0 {
		out := make(map[string][]float32)
		for targetVector, vector := range in {
			if v, ok := vector.([]float32); ok {
				out[targetVector] = v
			}
		}
		return out
	}
	return nil
}

func multiVectorsAsMap(in models.Vectors) map[string][][]float32 {
	if len(in) > 0 {
		out := make(map[string][][]float32)
		for targetVector, vector := range in {
			if v, ok := vector.([][]float32); ok {
				out[targetVector] = v
			}
		}
		return out
	}
	return nil
}
