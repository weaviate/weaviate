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
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
)

// AddReferencesBatch returns one error per reference, in input order, refusals
// of the whole batch included. The caller maps position i onto that reference's
// position in its own batch, so a shorter slice reports the references it omits
// as written.
func (s *Shard) AddReferencesBatch(ctx context.Context, refs objects.BatchReferences) []error {
	s.activityTrackerWrite.Add(1)
	if err := s.isReadOnly(); err != nil {
		return duplicateErr(err, len(refs))
	}

	return newReferencesBatcher(s).References(ctx, refs)
}

// referencesBatcher is a helper type wrapping around an underlying shard that can
// execute references batch operations on a shard (as opposed to object batch
// operations)
type referencesBatcher struct {
	sync.Mutex
	shard *Shard
	errs  []error
	refs  objects.BatchReferences
}

func newReferencesBatcher(s *Shard) *referencesBatcher {
	return &referencesBatcher{
		shard: s,
	}
}

func (b *referencesBatcher) References(ctx context.Context,
	refs objects.BatchReferences,
) []error {
	b.init(refs)
	b.storeInObjectStore(ctx)
	b.flushWALs(ctx)
	return b.errs
}

func (b *referencesBatcher) init(refs objects.BatchReferences) {
	b.refs = refs
	b.errs = make([]error, len(refs))
}

func (b *referencesBatcher) storeInObjectStore(
	ctx context.Context,
) {
	errs := b.storeSingleBatchInLSM(ctx, b.refs)
	for i, err := range errs {
		if err != nil {
			b.setErrorAtIndex(err, i)
		}
	}

	// adding references can not alter the vector position, so no need to alter
	// the vector index
}

func (b *referencesBatcher) storeSingleBatchInLSM(ctx context.Context, batch objects.BatchReferences) []error {
	errs := make([]error, len(batch))
	errLock := &sync.Mutex{}

	// if the context is expired fail all
	if err := ctx.Err(); err != nil {
		for i := range errs {
			errs[i] = errors.Wrap(err, "begin batch")
		}
		return errs
	}

	if _, err := b.getSchemaClass(); err != nil {
		for i := range errs {
			errs[i] = errors.Wrap(err, "getting schema properties")
		}
		return errs
	}

	// TODO: is there any benefit in having this parallelized? if so, don't forget to lock before assigning errors
	// If we want them to run in parallel we need to look individual objects,
	// otherwise we have a race inside the merge functions
	// wg := &sync.WaitGroup{}
	for i, ref := range batch {
		// wg.Add(1)
		// go func(index int, reference objects.BatchReference) {
		// 	defer wg.Done()
		uuidParsed, err := uuid.Parse(ref.From.TargetID.String())
		if err != nil {
			errLock.Lock()
			errs[i] = errors.Wrap(err, "invalid id")
			errLock.Unlock()
			continue
		}

		idBytes, err := uuidParsed.MarshalBinary()
		if err != nil {
			errLock.Lock()
			errs[i] = err
			errLock.Unlock()
			continue
		}

		mergeDoc := mergeDocFromBatchReference(ref)
		_, err = b.shard.mutableMergeObjectLSMThen(ctx, mergeDoc, idBytes, func(res mutableMergeResult) error {
			// The merge bumped the object past a live reindex watermark; mirror
			// its co-located props so the backfill scan's skip stays lossless.
			if err := b.mirrorColocatedPropsForReindex(res); err != nil {
				return err
			}

			// Read under the object lock: the schema may have changed while waiting.
			prop, err := b.getSchemaProp(ref.From.Property.String())
			if err != nil {
				return err
			}

			// A batch reference keeps the docID and the vector position: only the ref's
			// own postings change (value, count, null state, length).
			invertedMerger := inverted.NewDeltaMerger()
			if err := b.analyzeInverted(invertedMerger, res, ref, prop); err != nil {
				return err
			}
			if err := b.writeInverted(invertedMerger.Merge()); err != nil {
				return errors.Wrap(err, "write inverted batch")
			}
			if err := b.writeRefNullAndLength(res, prop); err != nil {
				return errors.Wrap(err, "write ref null state and length")
			}
			return nil
		})
		if err != nil {
			errLock.Lock()
			errs[i] = err
			errLock.Unlock()
			continue
		}
	}

	return errs
}

// mirrorColocatedPropsForReindex mirrors the merged object's scope-property
// postings into any in-flight reindex ingest bucket. The batch-ref writers
// touch only the reference's own buckets and never funnel through
// updateInvertedIndexLSM's migrationDoubleWrite, so without this a reindex of a
// co-located primitive property loses the object: mutableMergeObjectLSMThen bumps
// its LastUpdateTimeUnix past the reindex watermark, the backfill scan skips it,
// yet its target value was never mirrored (weaviate/0-weaviate-issues#318).
//
// Analyzes under the TARGET overlay and fires only scope props — exactly what
// migrationDoubleWrite's add leg does on the object write path — so a
// retokenizing migration mirrors target-tokenized terms (not source-tokenized)
// into the ingest bucket (weaviate/0-weaviate-issues#298). No-op when no
// migration scope is armed.
func (b *referencesBatcher) mirrorColocatedPropsForReindex(res mutableMergeResult) error {
	st := b.shard.loadPropValueIndexState()
	if len(st.scope.props) == 0 {
		return nil
	}
	if err := b.shard.mirrorAddToIngest(st, res.status.docID, res.next); err != nil {
		return fmt.Errorf("mirror merged object into the reindex ingest bucket: %w", err)
	}
	return nil
}

func (b *referencesBatcher) analyzeInverted(invertedMerger *inverted.DeltaMerger, mergeResult mutableMergeResult, ref objects.BatchReference, prop *models.Property) error {
	prevProps, err := b.analyzeRef(mergeResult.previous, ref, prop)
	if err != nil {
		return err
	}

	nextProps, err := b.analyzeRef(mergeResult.next, ref, prop)
	if err != nil {
		return err
	}

	delta := inverted.Delta(prevProps, nextProps)
	invertedMerger.AddAdditions(delta.ToAdd, mergeResult.status.docID)
	invertedMerger.AddDeletions(delta.ToDelete, mergeResult.status.docID)

	return nil
}

func (b *referencesBatcher) writeInverted(in inverted.DeltaMergeResult) error {
	before := time.Now()
	if err := b.writeInvertedAdditions(in.Additions); err != nil {
		return errors.Wrap(err, "write additions")
	}
	b.shard.Metrics().InvertedExtend(before, len(in.Additions))

	before = time.Now()
	if err := b.writeInvertedDeletions(in.Deletions); err != nil {
		return errors.Wrap(err, "write deletions")
	}
	b.shard.Metrics().InvertedDeleteDelta(before)

	return nil
}

// TODO text_rbm_inverted_index unify bucket write
func (b *referencesBatcher) writeInvertedDeletions(in []inverted.MergeProperty) error {
	for _, prop := range in {
		// in the references batcher we can only ever write ref count entire which
		// are guaranteed to be not have a frequency, meaning they will use the
		// "Set" strategy in the lsmkv store
		if prop.HasFilterableIndex {
			bucket := b.shard.Store().Bucket(helpers.BucketFromPropNameLSM(prop.Name))
			if bucket == nil {
				return errors.Errorf("no bucket for prop '%s' found", prop.Name)
			}

			for _, item := range prop.MergeItems {
				for _, id := range item.DocIDs {
					err := b.shard.deleteFromPropertySetBucket(bucket, id.DocID, item.Data)
					if err != nil {
						return err
					}
				}
			}
		}
	}

	return nil
}

// TODO text_rbm_inverted_index unify bucket write
func (b *referencesBatcher) writeInvertedAdditions(in []inverted.MergeProperty) error {
	for _, prop := range in {
		// in the references batcher we can only ever write ref count entire which
		// are guaranteed to be not have a frequency, meaning they will use the
		// "Set" strategy in the lsmkv store
		if prop.HasFilterableIndex {
			bucket := b.shard.Store().Bucket(helpers.BucketFromPropNameLSM(prop.Name))
			if bucket == nil {
				return errors.Errorf("no bucket for prop '%s' found", prop.Name)
			}

			for _, item := range prop.MergeItems {
				err := b.shard.batchExtendInvertedIndexItemsLSMNoFrequency(bucket, item)
				if err != nil {
					return err
				}
			}
		}
	}

	return nil
}

// refsOf returns obj's references in propName, empty if the property is
// unset. ok is false when obj has no property map at all.
func refsOf(obj *storobj.Object, propName string) (refs models.MultipleRef, ok bool, err error) {
	props := obj.Properties()
	if props == nil {
		return nil, false, nil
	}

	propMap, ok := props.(map[string]interface{})
	if !ok {
		return nil, false, nil
	}

	refProp, ok := propMap[propName]
	if !ok {
		return make(models.MultipleRef, 0), true, nil // explicitly mark as length zero
	}
	parsed, ok := refProp.(models.MultipleRef)
	if !ok {
		// An empty reference list is stored untyped.
		if list, isList := refProp.([]interface{}); isList && len(list) == 0 {
			return make(models.MultipleRef, 0), true, nil
		}
		return nil, false, errors.Errorf("prop %s is present, but not a ref, got: %T", propName, refProp)
	}
	return parsed, true, nil
}

// writeRefNullAndLength moves the docID between the reference property's
// null-state and length keys when the merge changed how many references it
// holds. A put writes these from the full analysis; a batch reference only
// analyzes the ref value and count.
func (b *referencesBatcher) writeRefNullAndLength(res mutableMergeResult, prop *models.Property) error {
	cfg := b.shard.index.invertedIndexConfig
	if (!cfg.IndexNullState && !cfg.IndexPropertyLength) || !inverted.HasAnyInvertedIndex(prop) {
		return nil
	}

	prevRefs, ok, err := refsOf(res.previous, prop.Name)
	if err != nil || !ok {
		return err
	}
	nextRefs, ok, err := refsOf(res.next, prop.Name)
	if err != nil || !ok {
		return err
	}
	prevLen, nextLen := len(prevRefs), len(nextRefs)
	if prevLen == nextLen {
		return nil
	}

	docID := res.status.docID
	if cfg.IndexPropertyLength {
		if err := b.shard.deleteFromPropertyLengthIndex(prop.Name, docID, prevLen); err != nil {
			return err
		}
		if err := b.shard.addToPropertyLengthIndex(prop.Name, docID, nextLen); err != nil {
			return err
		}
	}
	if cfg.IndexNullState && (prevLen == 0) != (nextLen == 0) {
		if err := b.shard.deleteFromPropertyNullIndex(prop.Name, docID, prevLen == 0); err != nil {
			return err
		}
		if err := b.shard.addToPropertyNullIndex(prop.Name, docID, nextLen == 0); err != nil {
			return err
		}
	}
	return nil
}

func (b *referencesBatcher) analyzeRef(obj *storobj.Object, ref objects.BatchReference, prop *models.Property) ([]inverted.Property, error) {
	if prop == nil {
		return nil, fmt.Errorf("analyzeRef: property %q not found in schema", ref.From.Property)
	}

	refs, ok, err := refsOf(obj, ref.From.Property.String())
	if err != nil || !ok {
		return nil, err
	}

	a := inverted.NewAnalyzer(nil, "")

	countItems, err := a.RefCount(refs)
	if err != nil {
		return nil, err
	}

	valueItems, err := a.Ref(refs)
	if err != nil {
		return nil, err
	}

	return []inverted.Property{{
		Name:               helpers.MetaCountProp(ref.From.Property.String()),
		Items:              countItems,
		HasFilterableIndex: inverted.HasFilterableIndexMetaCount && inverted.HasAnyInvertedIndex(prop),
		HasSearchableIndex: inverted.HasSearchableIndexMetaCount && inverted.HasAnyInvertedIndex(prop),
		HasRangeableIndex:  inverted.HasRangeableIndexMetaCount && inverted.HasAnyInvertedIndex(prop),
	}, {
		Name:               ref.From.Property.String(),
		Items:              valueItems,
		HasFilterableIndex: inverted.HasFilterableIndex(prop),
		HasSearchableIndex: inverted.HasSearchableIndex(prop),
		HasRangeableIndex:  inverted.HasRangeableIndex(prop),
	}}, nil
}

func (b *referencesBatcher) setErrorAtIndex(err error, i int) {
	b.Lock()
	defer b.Unlock()

	err = errors.Wrap(err, "ref batch")
	b.errs[i] = err
}

func mergeDocFromBatchReference(ref objects.BatchReference) objects.MergeDocument {
	// Use the coordinator-assigned stamp so all replicas converge on the
	// same LastUpdateTime; fall back when the field is unset.
	updateTime := ref.UpdateTime
	if updateTime == 0 {
		updateTime = time.Now().UnixMilli()
	}
	return objects.MergeDocument{
		Class:      ref.From.Class.String(),
		ID:         ref.From.TargetID,
		UpdateTime: updateTime,
		References: objects.BatchReferences{ref},
	}
}

func (b *referencesBatcher) flushWALs(ctx context.Context) {
	if err := b.shard.Store().WriteWALs(); err != nil {
		for i := range b.refs {
			b.setErrorAtIndex(err, i)
		}
	}

	_ = b.shard.ForEachVectorQueue(func(targetVector string, queue *VectorIndexQueue) error {
		if err := queue.Flush(); err != nil {
			for i := range b.refs {
				b.setErrorAtIndex(fmt.Errorf("target vector %s: %w", targetVector, err), i)
			}
		}
		return nil
	})
}

func (b *referencesBatcher) getSchemaClass() (*models.Class, error) {
	idx := b.shard.Index()
	class := idx.getSchema.ReadOnlyClass(idx.Config.ClassName.String())
	if class == nil {
		return nil, fmt.Errorf("could not find class %s in schema", idx.Config.ClassName)
	}
	return class, nil
}

func (b *referencesBatcher) getSchemaProp(name string) (*models.Property, error) {
	class, err := b.getSchemaClass()
	if err != nil {
		return nil, err
	}

	for _, prop := range class.Properties {
		if prop.Name == name {
			return prop, nil
		}
	}
	return nil, fmt.Errorf("property '%s' not found in schema", name)
}
