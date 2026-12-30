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

package aggregator

import (
	"context"
	"fmt"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted/stopwords"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/propertyspecific"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/modules"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
)

type vectorIndex interface {
	Type() common.IndexType
	Multivector() bool
	SearchByVectorDistance(ctx context.Context, vector []float32, targetDistance float32, maxLimit int64,
		allowList helpers.AllowList, params *searchparams.VectorIndexParams) ([]uint64, []float32, error)
	SearchByVector(ctx context.Context, vector []float32, k int, allowList helpers.AllowList, params *searchparams.VectorIndexParams) ([]uint64, []float32, error)
}

type vectorIndexMulti interface {
	SearchByMultiVectorDistance(ctx context.Context, vector [][]float32, targetDistance float32,
		maxLimit int64, allowList helpers.AllowList, params *searchparams.VectorIndexParams) ([]uint64, []float32, error)
	SearchByMultiVector(ctx context.Context, vector [][]float32, k int, allowList helpers.AllowList, params *searchparams.VectorIndexParams) ([]uint64, []float32, error)
}

type Aggregator struct {
	logger                  logrus.FieldLogger
	store                   *lsmkv.Store
	params                  aggregation.Params
	getSchema               schemaUC.SchemaGetter
	propIndices             propertyspecific.Indices // to support geo-filters
	classSearcher           inverted.ClassSearcher   // to support ref-filters
	vectorIndex             vectorIndex
	stopwordProvider        *stopwords.Provider
	shardVersion            uint16
	propLenTracker          *inverted.JsonShardMetaData
	isFallbackToSearchable  inverted.IsFallbackToSearchable
	isRangeableLocallyReady inverted.IsRangeableLocallyReady
	tenant                  string
	nestedCrossRefLimit     int64
	bitmapFactory           *roaringset.BitmapFactory
	modules                 *modules.Provider
	defaultLimit            int64
	// tokResolver, when non-nil, is propagated to inverted.Searcher /
	// inverted.BM25Searcher built by this aggregator so query input
	// gets analyzed under the per-shard tokenization overlay during
	// the FINALIZING window of a change-tokenization migration. Nil
	// means "no overlay configured" — query input is tokenized against
	// prop.Tokenization directly (tests and callers with no in-flight
	// migration).
	tokResolver inverted.TokenizationResolver
	// bucketPinResolver, when non-nil, is propagated to every BM25Searcher
	// built by this aggregator. See [inverted.SearchableBucketPinningResolver].
	bucketPinResolver inverted.SearchableBucketPinningResolver
	// batchedContainsEnabled is propagated to the inverted.Searcher built
	// by this aggregator. Nil (the default) means the batched Contains
	// resolution stays off.
	batchedContainsEnabled *runtime.DynamicValue[bool]
}

// WithSearchableBucketPinningResolver: nil (the default) keeps non-pinning behavior.
func (a *Aggregator) WithSearchableBucketPinningResolver(
	r inverted.SearchableBucketPinningResolver,
) *Aggregator {
	a.bucketPinResolver = r
	return a
}

// WithBatchedContainsEnabled: nil (the default) keeps the batched Contains
// resolution off. See [inverted.Searcher.WithBatchedContainsEnabled].
func (a *Aggregator) WithBatchedContainsEnabled(v *runtime.DynamicValue[bool]) *Aggregator {
	a.batchedContainsEnabled = v
	return a
}

func New(store *lsmkv.Store, params aggregation.Params,
	getSchema schemaUC.SchemaGetter, propIndices propertyspecific.Indices,
	classSearcher inverted.ClassSearcher,
	stopwordProvider *stopwords.Provider, shardVersion uint16,
	vectorIndex vectorIndex, logger logrus.FieldLogger,
	propLenTracker *inverted.JsonShardMetaData,
	isFallbackToSearchable inverted.IsFallbackToSearchable,
	isRangeableLocallyReady inverted.IsRangeableLocallyReady,
	tenant string, nestedCrossRefLimit int64,
	bitmapFactory *roaringset.BitmapFactory,
	modules *modules.Provider, defaultLimit int64,
	tokResolver inverted.TokenizationResolver,
) *Aggregator {
	return &Aggregator{
		logger:                  logger,
		store:                   store,
		params:                  params,
		getSchema:               getSchema,
		propIndices:             propIndices,
		classSearcher:           classSearcher,
		stopwordProvider:        stopwordProvider,
		shardVersion:            shardVersion,
		vectorIndex:             vectorIndex,
		propLenTracker:          propLenTracker,
		isFallbackToSearchable:  isFallbackToSearchable,
		isRangeableLocallyReady: isRangeableLocallyReady,
		tenant:                  tenant,
		nestedCrossRefLimit:     nestedCrossRefLimit,
		bitmapFactory:           bitmapFactory,
		modules:                 modules,
		defaultLimit:            defaultLimit,
		tokResolver:             tokResolver,
	}
}

func (a *Aggregator) GetPropertyLengthTracker() *inverted.JsonShardMetaData {
	return a.propLenTracker
}

func (a *Aggregator) Do(ctx context.Context) (*aggregation.Result, error) {
	ctx = searchparams.WithHNSWSearch(ctx, a.params.HNSW)
	if a.params.GroupBy != nil {
		return newGroupedAggregator(a).Do(ctx)
	}

	isVectorEmpty, err := dto.IsVectorEmpty(a.params.SearchVector)
	if err != nil {
		return nil, fmt.Errorf("aggregator: %w", err)
	}

	if a.params.Filters != nil || !isVectorEmpty || a.params.Hybrid != nil {
		return newFilteredAggregator(a).Do(ctx)
	}

	return newUnfilteredAggregator(a).Do(ctx)
}

func (a *Aggregator) aggTypeOfProperty(
	name schema.PropertyName,
) (aggregation.PropertyType, schema.DataType, error) {
	class := a.getSchema.ReadOnlyClass(a.params.ClassName.String())
	if class == nil {
		return "", "", fmt.Errorf("could not find class %s in schema", a.params.ClassName)
	}
	schemaProp, err := schema.GetPropertyByName(class, name.String())
	if err != nil {
		return "", "", errors.Wrapf(err, "property %s", name)
	}

	if schema.IsRefDataType(schemaProp.DataType) {
		return aggregation.PropertyTypeReference, schema.DataTypeCRef, nil
	}

	dt := schema.DataType(schemaProp.DataType[0])
	switch dt {
	case schema.DataTypeInt, schema.DataTypeNumber, schema.DataTypeIntArray,
		schema.DataTypeNumberArray:
		return aggregation.PropertyTypeNumerical, dt, nil
	case schema.DataTypeBoolean, schema.DataTypeBooleanArray:
		return aggregation.PropertyTypeBoolean, dt, nil
	case schema.DataTypeText, schema.DataTypeTextArray:
		return aggregation.PropertyTypeText, dt, nil
	case schema.DataTypeDate, schema.DataTypeDateArray:
		return aggregation.PropertyTypeDate, dt, nil
	case schema.DataTypeGeoCoordinates, schema.DataTypePhoneNumber:
		return "", "", fmt.Errorf("dataType %s can't be aggregated", dt)
	default:
		return "", "", fmt.Errorf("unrecoginzed dataType %v", dt)
	}
}
