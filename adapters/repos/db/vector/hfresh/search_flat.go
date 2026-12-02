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

package hfresh

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/priorityqueue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/storobj"
)

const (
	flatSearchConcurrency = 1
)

func (h *HFresh) flatSearch(ctx context.Context, queryVector []float32, k int,
	allowList helpers.AllowList,
) ([]uint64, []float32, error) {
	aggregateMu := &sync.Mutex{}
	// the heaps keep the k smallest (distance, id) pairs, so a search for k
	// hits is a prefix of a search for k+1 whatever the scan order
	results := priorityqueue.NewMaxWithId[any](k)

	beforeIter := time.Now()
	// first extract all candidates, this reduces the amount of coordination
	// needed for the workers
	candidates := make([]uint64, 0, allowList.Len())
	it := allowList.Iterator()
	for candidate, ok := it.Next(); ok; candidate, ok = it.Next() {
		candidates = append(candidates, candidate)
	}

	// One bucket view shared by all workers avoids a lock acquisition per
	// candidate; pooled buffers avoid allocating per fetched vector (see
	// fetchNormalizedVector).
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	view, releaseView, err := h.objectsBucketView()
	if err != nil {
		return nil, nil, err
	}
	defer releaseView()

	eg := enterrors.NewErrorGroupWrapper(h.logger)
	for workerID := range flatSearchConcurrency {
		workerID := workerID
		eg.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			slice := h.tempVectors.Get(int(atomic.LoadUint32(&h.dims)))
			defer h.tempVectors.Put(slice)
			localResults := priorityqueue.NewMaxWithId[any](k)
			for idPos := workerID; idPos < len(candidates); idPos += flatSearchConcurrency {
				candidate := candidates[idPos]

				dist, err := h.distToNode(ctx, candidate, queryVector, slice, view)
				if err != nil {
					// The object may have been deleted between allowList iteration
					// and vector fetch. Skip stale entries gracefully.
					var notFound storobj.ErrNotFound
					if errors.As(err, &notFound) {
						continue
					}
					return err
				}

				addResult(localResults, candidate, dist, k)
			}
			if err := ctx.Err(); err != nil {
				return err
			}

			aggregateMu.Lock()
			defer aggregateMu.Unlock()
			for localResults.Len() > 0 {
				res := localResults.Pop()
				addResult(results, res.ID, res.Dist, k)
			}

			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return nil, nil, err
	}
	took := time.Since(beforeIter)
	helpers.AnnotateSlowQueryLog(ctx, "flat_search_iteration_took", took)

	ids := make([]uint64, results.Len())
	dists := make([]float32, results.Len())

	// results is ordered in reverse, we need to flip the order before presenting
	// to the user!
	i := len(ids) - 1
	for results.Len() > 0 {
		res := results.Pop()
		ids[i] = res.ID
		dists[i] = res.Dist
		i--
	}

	return ids, dists, nil
}

func (h *HFresh) distToNode(ctx context.Context, node uint64, vecB []float32, slice *common.VectorSlice, view common.BucketView) (float32, error) {
	vecA, err := h.fetchNormalizedVector(ctx, node, slice, view)
	if err != nil {
		// not a typed error, we can recover from, return with err
		return 0, errors.Wrapf(err,
			"could not get vector of object at docID %d", node)
	}

	if len(vecA) == 0 {
		return 0, fmt.Errorf(
			"got a nil or zero-length vector at docID %d", node)
	}

	if len(vecB) == 0 {
		return 0, fmt.Errorf(
			"got a nil or zero-length vector as search vector")
	}

	// With ASYNC_INDEXING the HFRESH distancer is populated lazily as
	// index init completes. A filtered near_vector issued in the brief
	// window between the insert's ack and init finishing otherwise lands
	// here with h.distancer still nil and dereferences through the inner
	// .distancer field. Return a typed error so the caller surfaces
	// "index not yet initialized" instead of the recovered runtime panic
	// and the user can retry once the async pipeline catches up.
	if h.distancer == nil {
		return 0, fmt.Errorf("HFRESH distancer is not yet initialized")
	}

	return h.distancer.distancer.SingleDist(vecA, vecB)
}

// addResult keeps the limit smallest (distance, id) pairs in results, which
// must order by (distance, id) as well.
func addResult(results *priorityqueue.Queue[any], id uint64, dist float32, limit int) {
	if results.Len() < limit {
		results.Insert(id, dist)
		return
	}

	top := results.Top()
	if top.Dist > dist || (top.Dist == dist && top.ID > id) {
		results.Pop()
		results.Insert(id, dist)
	}
}
