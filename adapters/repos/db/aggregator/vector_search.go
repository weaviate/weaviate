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

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/entities/additional"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storobj"
)

func (a *Aggregator) vectorSearch(ctx context.Context, allow helpers.AllowList, vec models.Vector) ([]uint64, []float32, error) {
	if a.params.ObjectLimit != nil {
		return a.searchByVector(ctx, vec, a.params.ObjectLimit, allow)
	}

	return a.searchByVectorDistance(ctx, vec, allow)
}

func (a *Aggregator) searchByVector(ctx context.Context, searchVector models.Vector, limit *int, ids helpers.AllowList) ([]uint64, []float32, error) {
	idsFound, dists, err := a.performVectorSearch(ctx, searchVector, *limit, ids)
	if err != nil {
		return idsFound, nil, err
	}

	if a.params.Certainty > 0 {
		targetDist := float32(1-a.params.Certainty) * 2

		i := 0
		for _, dist := range dists {
			if dist > targetDist {
				break
			}
			i++
		}

		// trim the distances with the ids: callers pair dists[i] with idsFound[i]
		return idsFound[:i], dists[:i], nil
	}
	return idsFound, dists, nil
}

func (a *Aggregator) searchByVectorDistance(ctx context.Context, searchVector models.Vector, ids helpers.AllowList) ([]uint64, []float32, error) {
	if a.params.Certainty <= 0 {
		return nil, nil, fmt.Errorf("must provide certainty or objectLimit with vector search")
	}

	targetDist := float32(1-a.params.Certainty) * 2
	idsFound, dists, err := a.performVectorDistanceSearch(ctx, searchVector, targetDist, -1, ids)
	if err != nil {
		return nil, nil, fmt.Errorf("aggregate search by vector: %w", err)
	}

	return idsFound, dists, nil
}

func (a *Aggregator) objectVectorSearch(ctx context.Context, searchVector models.Vector,
	allowList helpers.AllowList,
) ([]*storobj.Object, []float32, error) {
	ids, dists, err := a.vectorSearch(ctx, allowList, searchVector)
	if err != nil {
		return nil, nil, err
	}

	// Nil once Store.Shutdown has cleared the bucket map; fail fast.
	bucket := a.store.Bucket(helpers.ObjectsBucketLSM)
	if bucket == nil {
		return nil, nil, fmt.Errorf("objects bucket not available (store shutting down)")
	}
	// hybrid fusion pairs objs[i] with dists[i], so a doc ID the index still
	// knows but the bucket no longer has must take its distance with it
	objs, dists, err := storobj.ObjectsByDocIDWithDists(ctx, bucket, ids, dists, additional.Properties{}, nil, a.logger)
	if err != nil {
		return nil, nil, fmt.Errorf("get objects by doc id: %w", err)
	}
	return objs, dists, nil
}

func (a *Aggregator) buildAllowList(ctx context.Context) (helpers.AllowList, error) {
	var (
		allow helpers.AllowList
		err   error
	)

	if a.params.Filters != nil {
		allow, err = inverted.NewSearcher(a.logger, a.store, a.getSchema.ReadOnlyClass, a.propIndices,
			a.classSearcher, a.stopwordProvider, a.shardVersion, a.isFallbackToSearchable,
			a.isRangeableLocallyReady, a.tenant, a.nestedCrossRefLimit, a.bitmapFactory).
			WithTokenizationResolver(a.tokResolver).
			WithBatchedContainsEnabled(a.batchedContainsEnabled).
			DocIDs(ctx, a.params.Filters, additional.Properties{},
				a.params.ClassName)
		if err != nil {
			return nil, fmt.Errorf("retrieve doc IDs from searcher: %w", err)
		}
	}

	return allow, nil
}

func (a *Aggregator) performVectorSearch(ctx context.Context,
	searchVector models.Vector, limit int, ids helpers.AllowList,
) ([]uint64, []float32, error) {
	if err := a.rejectUnsupportedSearchEF(ctx); err != nil {
		return nil, nil, err
	}
	switch vec := searchVector.(type) {
	case []float32:
		err := a.checkVectorKind(false)
		if err != nil {
			return nil, nil, err
		}
		idsFound, dists, err := a.vectorIndex.SearchByVector(ctx, vec, limit, ids, nil)
		if err != nil {
			return idsFound, nil, err
		}
		return idsFound, dists, nil
	case [][]float32:
		multiIndex, err := a.multiVectorIndex()
		if err != nil {
			return nil, nil, err
		}
		idsFound, dists, err := multiIndex.SearchByMultiVector(ctx, vec, limit, ids, nil)
		if err != nil {
			return idsFound, nil, err
		}
		return idsFound, dists, nil
	default:
		return nil, nil, fmt.Errorf("perform vector search: unrecognized search vector type: %T", searchVector)
	}
}

func (a *Aggregator) performVectorDistanceSearch(ctx context.Context,
	searchVector models.Vector, targetDist float32, maxLimit int64, ids helpers.AllowList,
) ([]uint64, []float32, error) {
	if err := a.rejectUnsupportedSearchEF(ctx); err != nil {
		return nil, nil, err
	}
	switch vec := searchVector.(type) {
	case []float32:
		err := a.checkVectorKind(false)
		if err != nil {
			return nil, nil, err
		}
		return a.vectorIndex.SearchByVectorDistance(ctx, vec, targetDist, maxLimit, ids, nil)
	case [][]float32:
		multiIndex, err := a.multiVectorIndex()
		if err != nil {
			return nil, nil, err
		}
		return multiIndex.SearchByMultiVectorDistance(ctx, vec, targetDist, maxLimit, ids, nil)
	default:
		return nil, nil, fmt.Errorf("perform vector distance search: unrecognized search vector type: %T", searchVector)
	}
}

func (a *Aggregator) rejectUnsupportedSearchEF(ctx context.Context) error {
	if _, ok := searchparams.HNSWSearchEF(ctx); !ok || common.HonorsSearchEF(a.vectorIndex.Type()) {
		return nil
	}
	return enterrors.NewErrUnprocessable(common.UnsupportedSearchEF(a.params.TargetVector, a.vectorIndex.Type()))
}

// checkVectorKind refuses a search vector whose shape does not match what the
// target's index is configured for; the noop index takes anything.
func (a *Aggregator) checkVectorKind(multi bool) error {
	if a.vectorIndex.Type() == common.IndexTypeNoop || a.vectorIndex.Multivector() == multi {
		return nil
	}
	if multi {
		return fmt.Errorf("target vector %q: %s index does not support multi-vectors", a.params.TargetVector, a.vectorIndex.Type())
	}
	return fmt.Errorf("target vector %q: %s index is configured for multi-vectors and does not accept single vectors",
		a.params.TargetVector, a.vectorIndex.Type())
}

func (a *Aggregator) multiVectorIndex() (vectorIndexMulti, error) {
	err := a.checkVectorKind(true)
	if err != nil {
		return nil, err
	}
	multiIndex, ok := a.vectorIndex.(vectorIndexMulti)
	if !ok {
		return nil, fmt.Errorf("target vector %q: %s index does not support multi-vectors", a.params.TargetVector, a.vectorIndex.Type())
	}
	return multiIndex, nil
}
