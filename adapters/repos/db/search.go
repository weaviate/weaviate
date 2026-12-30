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
	stderrors "errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/entities/models"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/refcache"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/entities/dto"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/modules"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/queryadmission"
	"github.com/weaviate/weaviate/usecases/traverser"
)

func (db *DB) Aggregate(ctx context.Context,
	params aggregation.Params,
	modules *modules.Provider,
) (*aggregation.Result, error) {
	start := time.Now()
	defer func() {
		took := time.Since(start)
		db.logger.WithFields(logrus.Fields{
			"action": "aggregate_query_completed",
			"took":   took,
			"params": params,
		}).Debugf("aggregate query completed in %s", took)
	}()

	idx, err := db.indexForRead(ctx, params.ClassName)
	if err != nil {
		return nil, err
	}
	if idx == nil {
		return nil, fmt.Errorf("tried to browse non-existing index for %s", params.ClassName)
	}

	return idx.aggregate(ctx, nil, params, modules)
}

func (db *DB) GetQueryMaximumResults() int {
	return int(db.config.QueryMaximumResults)
}

// SparseObjectSearch is used to perform an inverted index search on the db
//
// Earlier use cases required only []search.Result as a return value from the db, and the
// Class ClassSearch method fit this need. Later on, other use cases presented the need
// for the raw storage objects, such as hybrid search.
func (db *DB) SparseObjectSearch(ctx context.Context, params dto.GetParams) ([]*storobj.Object, []float32, error) {
	start := time.Now()
	defer func() {
		took := time.Since(start)
		db.logger.WithFields(logrus.Fields{
			"action": "sparse_object_search_completed",
			"took":   took,
			"params": params,
		}).Debugf("sparse object search query completed in %s", took)
	}()

	if params.AdditionalProperties.QueryProfile {
		ctx = helpers.InitQueryProfileCollector(ctx)
	}

	idx, err := db.indexForRead(ctx, schema.ClassName(params.ClassName))
	if err != nil {
		return nil, nil, err
	}
	if idx == nil {
		return nil, nil, fmt.Errorf("tried to browse non-existing index for %s", params.ClassName)
	}

	if params.Pagination == nil {
		return nil, nil, fmt.Errorf("invalid params, pagination object is nil")
	}

	totalLimit, err := db.getTotalLimit(params.Pagination, params.AdditionalProperties)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "invalid pagination params")
	}

	// if this is reference search and tenant is given (as origin class is MT)
	// but searched class is non-MT, then skip tenant to pass validation
	tenant := params.Tenant
	if !idx.partitioningEnabled && params.IsRefOrigin {
		tenant = ""
	}

	res, scores, err := idx.objectSearch(ctx, totalLimit,
		params.Filters, params.KeywordRanking, params.Sort, params.Cursor,
		params.AdditionalProperties, params.ReplicationProperties, tenant, params.Pagination.Autocut, params.Properties.GetPropertyNames())
	if err != nil {
		return nil, nil, errors.Wrapf(err, "object search at index %s", idx.ID())
	}

	return res, scores, nil
}

func (db *DB) Search(ctx context.Context, params dto.GetParams) ([]search.Result, error) {
	start := time.Now()
	defer func() {
		took := time.Since(start)
		db.logger.WithFields(logrus.Fields{
			"action": "search_completed",
			"took":   took,
			"params": params,
		}).Debugf("search query completed in %s", took)
	}()

	if params.Pagination == nil {
		return nil, fmt.Errorf("invalid params, pagination object is nil")
	}

	if params.AdditionalProperties.QueryProfile {
		ctx = helpers.InitQueryProfileCollector(ctx)
	}

	res, scores, err := db.SparseObjectSearch(ctx, params)
	if err != nil {
		return nil, err
	}

	res, scores = db.getStoreObjectsWithScores(res, scores, params.Pagination)
	results, err := db.ResolveReferences(ctx,
		storobj.SearchResultsWithScore(res, scores, params.AdditionalProperties, params.Tenant),
		params.Properties, params.GroupBy, params.AdditionalProperties, params.Tenant)
	if err != nil {
		return nil, err
	}
	if params.AdditionalProperties.QueryProfile {
		results = helpers.AttachQueryProfileToResults(ctx, results)
	}
	return results, nil
}

func (db *DB) VectorSearch(ctx context.Context,
	params dto.GetParams, targetVectors []string, searchVectors []models.Vector,
) ([]search.Result, error) {
	start := time.Now()
	defer func() {
		took := time.Since(start)
		db.logger.WithFields(logrus.Fields{
			"action":        "vector_search_completed",
			"took":          took,
			"params":        params,
			"targetVectors": targetVectors,
		}).Debugf("vector search query completed in %s", took)
	}()
	if len(searchVectors) == 0 || len(searchVectors) == 1 && isEmptyVector(searchVectors[0]) {
		results, err := db.Search(ctx, params)
		return results, err
	}

	if params.AdditionalProperties.QueryProfile {
		ctx = helpers.InitQueryProfileCollector(ctx)
	}

	totalLimit, err := db.getTotalLimit(params.Pagination, params.AdditionalProperties)
	if err != nil {
		return nil, fmt.Errorf("invalid pagination params: %w", err)
	}

	idx, err := db.indexForRead(ctx, schema.ClassName(params.ClassName))
	if err != nil {
		return nil, err
	}
	if idx == nil {
		return nil, fmt.Errorf("tried to browse non-existing index for %s", params.ClassName)
	}

	ctx = searchparams.WithHNSWSearch(ctx, params.HNSW)

	targetDist := extractDistanceFromParams(params)
	res, dists, err := idx.objectVectorSearch(ctx, searchVectors, targetVectors,
		targetDist, totalLimit, params.Filters, params.Sort, params.GroupBy,
		params.AdditionalProperties, params.ReplicationProperties, params.Tenant, params.TargetVectorCombination, params.Properties.GetPropertyNames(), params.VectorIndexParams)
	if err != nil {
		return nil, errors.Wrapf(err, "object vector search at index %s", idx.ID())
	}

	if totalLimit < 0 {
		params.Pagination.Limit = len(res)
	}

	results, err := db.ResolveReferences(ctx,
		storobj.SearchResultsWithDists(db.getStoreObjects(res, params.Pagination),
			params.AdditionalProperties, db.getDists(dists, params.Pagination)),
		params.Properties, params.GroupBy, params.AdditionalProperties, params.Tenant)
	if err != nil {
		return nil, err
	}
	if params.AdditionalProperties.QueryProfile {
		results = helpers.AttachQueryProfileToResults(ctx, results)
	}
	return results, nil
}

func isEmptyVector(searchVector models.Vector) bool {
	if isVectorEmpty, err := dto.IsVectorEmpty(searchVector); err == nil {
		return isVectorEmpty
	}
	return false
}

func extractDistanceFromParams(params dto.GetParams) float32 {
	certainty := traverser.ExtractCertaintyFromParams(params)
	if certainty != 0 {
		return float32(additional.CertaintyToDist(certainty))
	}

	dist, _ := traverser.ExtractDistanceFromParams(params)
	return float32(dist)
}

// CrossClassVectorSearch searches every collection. It refuses with
// NAMESPACES_ENABLED.
func (db *DB) CrossClassVectorSearch(ctx context.Context, vector models.Vector, targetVector string, offset, limit int,
	filters *filters.LocalFilter,
) ([]search.Result, error) {
	if db.config.NamespacesEnabled {
		return nil, errLookupWithoutClass
	}
	start := time.Now()
	defer func() {
		took := time.Since(start)
		db.logger.WithFields(logrus.Fields{
			"action":       "cross_class_vector_search_completed",
			"took":         took,
			"targetVector": targetVector,
		}).Debugf("cross class vector search query completed in %s", took)
	}()
	var found search.Results

	wg := &sync.WaitGroup{}
	mutex := &sync.Mutex{}
	var searchErrors []error
	totalLimit := offset + limit

	db.indexLock.RLock()
	for _, index := range db.indices {
		wg.Add(1)
		index := index
		f := func() {
			defer wg.Done()

			objs, dist, err := index.objectVectorSearch(ctx, []models.Vector{vector}, []string{targetVector},
				0, totalLimit, filters, nil, nil,
				additional.Properties{}, nil, "", nil, nil, nil)
			if err != nil {
				mutex.Lock()
				searchErrors = append(searchErrors, errors.Wrapf(err, "search index %s", index.ID()))
				mutex.Unlock()
			}

			mutex.Lock()
			found = append(found, storobj.SearchResultsWithDists(objs, additional.Properties{}, dist)...)
			mutex.Unlock()
		}
		enterrors.GoWrapper(f, index.logger)
	}
	db.indexLock.RUnlock()

	wg.Wait()

	if len(searchErrors) > 0 {
		// Join (not stringify) so errors.Is/As still traverse the set, e.g.
		// an admission shed keeps its ErrOverloaded identity.
		return nil, stderrors.Join(searchErrors...)
	}

	sort.Slice(found, func(i, j int) bool {
		return found[i].Dist < found[j].Dist
	})

	// not enriching by refs, as a vector search result cannot provide
	// SelectProperties
	return db.getSearchResults(found, offset, limit), nil
}

// Query a specific class
func (db *DB) Query(ctx context.Context, q *objects.QueryInput) (search.Results, *objects.Error) {
	start := time.Now()
	defer func() {
		took := time.Since(start)
		db.logger.WithFields(logrus.Fields{
			"action": "query_completed",
			"took":   took,
			"params": q,
		}).Debugf("query completed in %s", took)
	}()
	totalLimit := q.Offset + q.Limit
	if totalLimit == 0 {
		return nil, nil
	}
	if len(q.Sort) > 0 {
		if err := filters.ValidateSort(db.schemaGetter.ReadOnlyClass, schema.ClassName(q.Class), q.Sort); err != nil {
			return nil, &objects.Error{Msg: "sorting", Code: objects.StatusBadRequest, Err: err}
		}
	}
	idx, err := db.indexForRead(ctx, schema.ClassName(q.Class))
	if err != nil {
		return nil, &objects.Error{Msg: "search index " + q.Class, Code: objects.StatusInternalServerError, Err: err}
	}
	if idx == nil {
		return nil, &objects.Error{Msg: "class not found " + q.Class, Code: objects.StatusNotFound}
	}
	if q.Cursor != nil {
		if err := filters.ValidateCursor(schema.ClassName(q.Class), q.Cursor, q.Offset, q.Filters, q.Sort); err != nil {
			return nil, &objects.Error{Msg: "cursor api: invalid 'after' parameter", Code: objects.StatusBadRequest, Err: err}
		}
	}
	res, _, err := idx.objectSearch(ctx, totalLimit, q.Filters,
		nil, q.Sort, q.Cursor, q.Additional, nil, q.Tenant, 0, nil)
	if err != nil {
		switch {
		case errors.As(err, &objects.ErrMultiTenancy{}):
			return nil, &objects.Error{Msg: "search index " + idx.ID(), Code: objects.StatusUnprocessableEntity, Err: err}
		case errors.Is(err, queryadmission.ErrOverloaded):
			// Admission shed: surface as 429, not a generic 500.
			return nil, &objects.Error{Msg: "search index " + idx.ID(), Code: objects.StatusTooManyRequests, Err: err}
		default:
			return nil, &objects.Error{Msg: "search index " + idx.ID(), Code: objects.StatusInternalServerError, Err: err}
		}
	}
	return db.getSearchResults(storobj.SearchResults(res, q.Additional, ""), q.Offset, q.Limit), nil
}

// ObjectSearch searches every collection that tenant reaches: without a tenant
// each single-tenant collection, with one each collection holding that tenant.
// It refuses with NAMESPACES_ENABLED.
// Deprecated by Query which searches a specific index
func (db *DB) ObjectSearch(ctx context.Context, offset, limit int,
	filters *filters.LocalFilter, sort []filters.Sort,
	additional additional.Properties, tenant string,
) (search.Results, error) {
	start := time.Now()
	defer func() {
		took := time.Since(start)
		db.logger.WithFields(logrus.Fields{
			"action":  "object_search_completed",
			"took":    took,
			"offset":  offset,
			"limit":   limit,
			"filters": filters.LogSummary(),
			"sort":    sort,
		}).Debugf("object search completed in %s", took)
	}()
	return db.objectSearch(ctx, offset, limit, filters, sort, additional, tenant)
}

func (db *DB) objectSearch(ctx context.Context, offset, limit int,
	filters *filters.LocalFilter, sort []filters.Sort,
	additional additional.Properties, tenant string,
) (search.Results, error) {
	if db.config.NamespacesEnabled {
		return nil, errLookupWithoutClass
	}

	var found []*storobj.Object

	// Not under indexLock: a remote read can wait on a lagging peer, and a
	// queued collection create/drop then blocks every lookup on this node.
	collections := db.listedCollections()
	if err := validateSort(collections, sort); err != nil {
		return nil, errors.Wrap(err, "search")
	}

	totalLimit := offset + limit
	// TODO: Search in parallel, rather than sequentially or this will be
	// painfully slow on large schemas
	for _, c := range collections {
		index, class := c.index, c.class
		// TODO support all additional props
		propsNames := make([]string, len(class.Properties))
		for i, prop := range class.Properties {
			propsNames[i] = prop.Name
		}

		res, _, err := index.objectSearch(ctx, totalLimit,
			filters, nil, sort, nil, additional, nil, tenant, 0, propsNames)
		if err != nil {
			// Multi tenancy specific errors
			if errors.As(err, &objects.ErrMultiTenancy{}) {
				// validation failed (either MT class without tenant or non-MT class with tenant)
				if strings.Contains(err.Error(), "has multi-tenancy enabled, but request was without tenant") ||
					strings.Contains(err.Error(), "has multi-tenancy disabled, but request was with tenant") {
					continue
				}
				// tenant not added to class
				if strings.Contains(err.Error(), "no tenant found with key") {
					continue
				}
				// tenant does belong to this class
				if errors.Is(err, enterrors.ErrTenantNotFound) {
					continue // tenant does belong to this class
				}
			}
			if ctx.Err() == nil && index.beingDropped() {
				continue
			}
			return nil, errors.Wrapf(err, "search index %s", index.ID())
		}

		found = append(found, res...)
		if len(found) >= totalLimit {
			// we are done
			break
		}
	}

	return db.getSearchResults(storobj.SearchResults(found, additional, tenant), offset, limit), nil
}

// ResolveReferences takes a list of search results and enriches them
// with any referenced objects
func (db *DB) ResolveReferences(ctx context.Context, objs search.Results,
	props search.SelectProperties, groupBy *searchparams.GroupBy,
	addl additional.Properties, tenant string,
) (search.Results, error) {
	start := time.Now()
	defer func() {
		took := time.Since(start)
		db.logger.WithFields(logrus.Fields{
			"action": "resolve_references_completed",
			"took":   took,
			"len":    len(objs),
			"props":  props,
		}).Debugf("resolve references completed in %s", took)
	}()
	if addl.NoProps {
		// If we have no props, there also can't be refs among them, so we can skip
		// the refcache resolver
		return objs, nil
	}

	if groupBy != nil {
		res, err := refcache.NewResolverWithGroup(refcache.NewCacher(db, db.logger, tenant), groupBy.Properties).
			Do(ctx, objs, props, addl)
		if err != nil {
			return nil, fmt.Errorf("resolve cross-refs: %w", err)
		}
		return res, nil
	}

	res, err := refcache.NewResolver(refcache.NewCacher(db, db.logger, tenant)).
		Do(ctx, objs, props, addl)
	if err != nil {
		return nil, fmt.Errorf("resolve cross-refs: %w", err)
	}

	return res, nil
}

// listedCollection is a collection the class-less list reads, with its class
// read once.
type listedCollection struct {
	index *Index
	class *models.Class
}

// listedCollections reads each collection's class once, so a delete that lands
// later cannot fail the list after its sort was validated. A collection whose
// class already left the schema is left out: the drop follows.
func (db *DB) listedCollections() []listedCollection {
	indices := db.copyIndices()
	collections := make([]listedCollection, 0, len(indices))
	for _, index := range indices {
		if class := index.getSchema.ReadOnlyClass(string(index.Config.ClassName)); class != nil {
			collections = append(collections, listedCollection{index: index, class: class})
		}
	}
	return collections
}

func validateSort(collections []listedCollection, sort []filters.Sort) error {
	if len(sort) > 0 {
		var errorMsgs []string
		for _, c := range collections {
			getClass := func(string) *models.Class { return c.class }
			err := filters.ValidateSort(getClass, c.index.Config.ClassName, sort)
			if err != nil {
				errorMsg := errors.Wrapf(err, "search index %s", c.index.ID()).Error()
				errorMsgs = append(errorMsgs, errorMsg)
			}
		}
		if len(errorMsgs) > 0 {
			return errors.Errorf("%s", strings.Join(errorMsgs, ", "))
		}
	}
	return nil
}

func (db *DB) getTotalLimit(pagination *filters.Pagination, addl additional.Properties) (int, error) {
	if pagination.Limit == filters.LimitFlagSearchByDist {
		return filters.LimitFlagSearchByDist, nil
	}

	totalLimit := pagination.Offset + db.getLimit(pagination.Limit)
	if totalLimit == 0 {
		return 0, fmt.Errorf("invalid default limit: %v", db.getLimit(pagination.Limit))
	}
	if !addl.ReferenceQuery && totalLimit > int(db.config.QueryMaximumResults) {
		return 0, fmt.Errorf(
			"query maximum results exceeded: the total limit calculated from the provided offset '%d' and limit '%d' exceeds the configured value for QUERY_MAXIMUM_RESULTS '%d'. If you've supplied a negative offset or limit, this may be an underflow error",
			pagination.Offset, db.getLimit(pagination.Limit), db.config.QueryMaximumResults)
	}
	return totalLimit, nil
}

func (db *DB) getSearchResults(found search.Results, paramOffset, paramLimit int) search.Results {
	offset, limit := db.getOffsetLimit(len(found), paramOffset, paramLimit)
	if offset == 0 && limit == 0 {
		return nil
	}
	return found[offset:limit]
}

func (db *DB) getStoreObjects(res []*storobj.Object, pagination *filters.Pagination) []*storobj.Object {
	offset, limit := db.getOffsetLimit(len(res), pagination.Offset, pagination.Limit)
	if offset == 0 && limit == 0 {
		return nil
	}
	return res[offset:limit]
}

func (db *DB) getStoreObjectsWithScores(res []*storobj.Object, scores []float32, pagination *filters.Pagination) ([]*storobj.Object, []float32) {
	offset, limit := db.getOffsetLimit(len(res), pagination.Offset, pagination.Limit)
	if offset == 0 && limit == 0 {
		return nil, nil
	}
	res = res[offset:limit]
	// not all search results have scores
	if len(scores) == 0 {
		return res, scores
	}

	return res, scores[offset:limit]
}

func (db *DB) getDists(dists []float32, pagination *filters.Pagination) []float32 {
	offset, limit := db.getOffsetLimit(len(dists), pagination.Offset, pagination.Limit)
	if offset == 0 && limit == 0 {
		return nil
	}
	return dists[offset:limit]
}

func (db *DB) getOffsetLimit(arraySize int, offset, limit int) (int, int) {
	totalLimit := offset + db.getLimit(limit)
	if arraySize > totalLimit {
		return offset, totalLimit
	} else if arraySize > offset {
		return offset, arraySize
	}
	return 0, 0
}

func (db *DB) getLimit(limit int) int {
	if limit == filters.LimitFlagNotSet {
		return int(db.config.QueryLimit)
	}
	return limit
}
