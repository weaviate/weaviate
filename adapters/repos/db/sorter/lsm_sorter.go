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

package sorter

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/config/runtime"
)

type LSMSorter interface {
	Sort(ctx context.Context, limit int, sort []filters.Sort) ([]uint64, error)
	SortDocIDs(ctx context.Context, limit int, sort []filters.Sort, ids helpers.AllowList) ([]uint64, error)
	SortDocIDsAndDists(ctx context.Context, limit int, sort []filters.Sort,
		ids []uint64, dists []float32) ([]uint64, []float32, error)
}

type lsmSorter struct {
	bucket                 *lsmkv.Bucket
	dataTypesHelper        *dataTypesHelper
	valueExtractor         *comparableValueExtractor
	store                  *lsmkv.Store
	invertedSorterDisabled *runtime.DynamicValue[bool]
}

func NewLSMSorter(store *lsmkv.Store, fn func(string) *models.Class, className schema.ClassName,
	invertedDisabled *runtime.DynamicValue[bool],
) (LSMSorter, error) {
	bucket := store.Bucket(helpers.ObjectsBucketLSM)
	if bucket == nil {
		return nil, fmt.Errorf("lsm sorter - bucket %s for class %s not found", helpers.ObjectsBucketLSM, className)
	}

	class := fn(className.String())
	if class == nil {
		return nil, fmt.Errorf("lsm sorter - class %s not found", className)
	}
	dataTypesHelper := newDataTypesHelper(class)
	comparableValuesExtractor := newComparableValueExtractor(dataTypesHelper)

	return &lsmSorter{bucket, dataTypesHelper, comparableValuesExtractor, store, invertedDisabled}, nil
}

func checkLimit(limit int) error {
	if limit < 0 {
		return fmt.Errorf("negative sort limit %d", limit)
	}
	return nil
}

func (s *lsmSorter) Sort(ctx context.Context, limit int, sort []filters.Sort) ([]uint64, error) {
	if err := checkLimit(limit); err != nil {
		return nil, err
	}
	queryPlanner := NewQueryPlanner(s.store, s.dataTypesHelper, s.invertedSorterDisabled)
	useInverted, err := queryPlanner.Do(ctx, nil, limit, sort)
	if err != nil {
		return nil, fmt.Errorf("plan sort query: %w", err)
	}

	startTime := time.Now()
	helpers.AnnotateSlowQueryLogAppend(ctx, "sort_query_planner",
		fmt.Sprintf("START EXECUTING with %s strategy", strategyName(useInverted, sort)))
	defer func() {
		helpers.AnnotateSlowQueryLogAppend(ctx, "sort_query_planner",
			fmt.Sprintf("COMPLETED EXECUTING in %s", time.Since(startTime)))
	}()

	if useInverted {
		return s.sortInverted(ctx, limit, sort, nil)
	}
	return s.sortAllByObjects(ctx, limit, sort)
}

func (s *lsmSorter) sortAllByObjects(ctx context.Context, limit int, sort []filters.Sort) ([]uint64, error) {
	count, err := s.bucket.Count(ctx)
	if err != nil {
		return nil, fmt.Errorf("count object: %w", err)
	}
	helper, err := s.createHelper(sort, validateLimit(limit, count))
	if err != nil {
		return nil, err
	}
	return helper.getSorted(ctx)
}

func (s *lsmSorter) SortDocIDs(ctx context.Context, limit int, sort []filters.Sort, ids helpers.AllowList) ([]uint64, error) {
	if err := checkLimit(limit); err != nil {
		return nil, err
	}
	queryPlanner := NewQueryPlanner(s.store, s.dataTypesHelper, s.invertedSorterDisabled)
	useInverted, err := queryPlanner.Do(ctx, ids, limit, sort)
	if err != nil {
		return nil, fmt.Errorf("plan sort query: %w", err)
	}

	startTime := time.Now()
	helpers.AnnotateSlowQueryLogAppend(ctx, "sort_query_planner",
		fmt.Sprintf("START EXECUTING with %s strategy", strategyName(useInverted, sort)))
	defer func() {
		helpers.AnnotateSlowQueryLogAppend(ctx, "sort_query_planner",
			fmt.Sprintf("COMPLETED EXECUTING in %s", time.Since(startTime)))
	}()

	if useInverted {
		return s.sortInverted(ctx, limit, sort, ids)
	}
	return s.sortByObjects(ctx, limit, sort, ids)
}

// sortByObjects sorts the objects in ids, or every object when ids is nil,
// from the objects bucket.
func (s *lsmSorter) sortByObjects(ctx context.Context, limit int, sort []filters.Sort,
	ids helpers.AllowList,
) ([]uint64, error) {
	if ids == nil {
		return s.sortAllByObjects(ctx, limit, sort)
	}
	helper, err := s.createHelper(sort, validateLimit(limit, ids.Len()))
	if err != nil {
		return nil, err
	}
	return helper.getSortedDocIDs(ctx, ids)
}

// sortInverted sorts through the first property's inverted index, falling back
// to the objects bucket when that index was dropped after planning.
func (s *lsmSorter) sortInverted(ctx context.Context, limit int, sort []filters.Sort,
	ids helpers.AllowList,
) ([]uint64, error) {
	sorted, err := s.sortByInvertedIndex(ctx, limit, sort, ids)
	if errors.Is(err, lsmkv.ErrBucketNotFound) {
		helpers.AnnotateSlowQueryLogAppend(ctx, "sort_query_planner",
			fmt.Sprintf("inverted index gone (%v), sorting from objects bucket", err))
		return s.sortByObjects(ctx, limit, sort, ids)
	}
	return sorted, err
}

// sortByInvertedIndex walks the first property's inverted index. A multi-property
// sort then orders only the candidates it yields through the objects bucket, or,
// unfiltered past FullScanCandidateShare of the objects, reads them all.
func (s *lsmSorter) sortByInvertedIndex(ctx context.Context, limit int, sort []filters.Sort,
	ids helpers.AllowList,
) ([]uint64, error) {
	is := NewInvertedSorter(s.store, s.dataTypesHelper)
	if len(sort) == 1 {
		return is.SortDocIDs(ctx, limit, sort[0], ids)
	}

	maxCandidates := math.MaxInt
	if ids == nil {
		count, err := s.bucket.CountApproximate()
		if err != nil {
			return nil, fmt.Errorf("count object: %w", err)
		}
		maxCandidates = int(FullScanCandidateShare * float64(count))
	}
	candidates, err := is.Candidates(ctx, limit, sort[0], ids, maxCandidates)
	if errors.Is(err, errTooManyCandidates) {
		helpers.AnnotateSlowQueryLogAppend(ctx, "sort_query_planner",
			fmt.Sprintf("more than %d sort candidates, sorting from objects bucket", maxCandidates))
		return s.sortByObjects(ctx, limit, sort, ids)
	}
	if err != nil {
		return nil, fmt.Errorf("collect sort candidates: %w", err)
	}
	helper, err := s.createHelper(sort, validateLimit(limit, len(candidates)))
	if err != nil {
		return nil, err
	}
	return helper.getSortedDocIDs(ctx, helpers.NewAllowList(candidates...))
}

func strategyName(useInverted bool, sort []filters.Sort) string {
	switch {
	case !useInverted:
		return "objects bucket"
	case len(sort) == 1:
		return "inverted index"
	default:
		return "inverted index candidates"
	}
}

func (s *lsmSorter) SortDocIDsAndDists(ctx context.Context, limit int, sort []filters.Sort,
	ids []uint64, dists []float32,
) ([]uint64, []float32, error) {
	helper, err := s.createHelper(sort, validateLimit(limit, len(ids)))
	if err != nil {
		return nil, nil, err
	}
	return helper.getSortedDocIDsAndDistances(ctx, ids, dists)
}

func (s *lsmSorter) createHelper(sort []filters.Sort, limit int) (*lsmSorterHelper, error) {
	propNames, orders, err := extractPropNamesAndOrders(sort)
	if err != nil {
		return nil, err
	}

	comparator := newComparator(s.dataTypesHelper, propNames, orders)
	creator := newComparableCreator(s.valueExtractor, propNames)
	return newLsmSorterHelper(s.bucket, comparator, creator, limit), nil
}

type lsmSorterHelper struct {
	bucket     *lsmkv.Bucket
	comparator *comparator
	creator    *comparableCreator
	limit      int
}

func newLsmSorterHelper(bucket *lsmkv.Bucket, comparator *comparator,
	creator *comparableCreator, limit int,
) *lsmSorterHelper {
	return &lsmSorterHelper{bucket, comparator, creator, limit}
}

func (h *lsmSorterHelper) getSorted(ctx context.Context) ([]uint64, error) {
	cursor := h.bucket.Cursor()
	defer cursor.Close()

	sorter := newInsertSorter(h.comparator, h.limit)

	for k, objData := cursor.First(); k != nil; k, objData = cursor.Next() {
		docID, _, err := storobj.DocIDAndTimeFromBinary(objData)
		if err != nil {
			return nil, errors.Wrapf(err, "lsm sorter - could not get doc id")
		}
		comparable := h.creator.createFromBytes(docID, objData)
		sorter.addComparable(comparable)
	}

	return h.creator.extractDocIDs(sorter.getSorted()), nil
}

func (h *lsmSorterHelper) getSortedDocIDs(ctx context.Context, docIDs helpers.AllowList) ([]uint64, error) {
	sorter := newInsertSorter(h.comparator, h.limit)
	docIDBytes := make([]byte, 8)
	it := docIDs.Iterator()
	defer it.Stop()

	// Reused across iterations and grown to fit the largest object. Safe to reuse
	// because createFromBytes copies every sort-key value out (string(...)) before
	// the next lookup overwrites the buffer; it retains no slice into objData.
	var lsmBuf []byte
	for docID, ok := it.Next(); ok; docID, ok = it.Next() {
		binary.LittleEndian.PutUint64(docIDBytes, docID)
		objData, newBuf, err := h.bucket.GetBySecondaryWithBuffer(ctx, 0, docIDBytes, lsmBuf)
		if err != nil {
			return nil, errors.Wrapf(err, "lsm sorter - could not get obj by doc id %d", docID)
		}
		lsmBuf = newBuf
		if objData == nil {
			continue
		}

		comparable := h.creator.createFromBytes(docID, objData)
		sorter.addComparable(comparable)
	}

	return h.creator.extractDocIDs(sorter.getSorted()), nil
}

func (h *lsmSorterHelper) getSortedDocIDsAndDistances(ctx context.Context, docIDs []uint64,
	distances []float32,
) ([]uint64, []float32, error) {
	sorter := newInsertSorter(h.comparator, h.limit)
	docIDBytes := make([]byte, 8)

	// See getSortedDocIDs: reuse is safe because createFromBytesWithPayload copies
	// the sort-key values out and retains no slice into objData.
	var lsmBuf []byte
	for i, docID := range docIDs {
		binary.LittleEndian.PutUint64(docIDBytes, docID)
		objData, newBuf, err := h.bucket.GetBySecondaryWithBuffer(ctx, 0, docIDBytes, lsmBuf)
		if err != nil {
			return nil, nil, errors.Wrapf(err, "lsm sorter - could not get obj by doc id %d", docID)
		}
		lsmBuf = newBuf
		if objData == nil {
			continue
		}

		comparable := h.creator.createFromBytesWithPayload(docID, objData, distances[i])
		sorter.addComparable(comparable)
	}

	sorted := sorter.getSorted()
	sortedDistances := make([]float32, len(sorted))
	consume := func(i int, _ uint64, payload interface{}) bool {
		sortedDistances[i] = payload.(float32)
		return false
	}
	h.creator.extractPayloads(sorted, consume)

	return h.creator.extractDocIDs(sorted), sortedDistances, nil
}
