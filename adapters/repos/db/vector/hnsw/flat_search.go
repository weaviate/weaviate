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

package hnsw

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/priorityqueue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/entities/concurrency"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/storobj"
)

func (h *hnsw) flatSearch(ctx context.Context, queryVector []float32, k, limit int,
	allowList helpers.AllowList,
) ([]uint64, []float32, error) {
	if !h.shouldRescore() || h.muvera.Load() {
		limit = k
	}

	h.RLock()
	nodeSize := uint64(len(h.nodes))
	h.RUnlock()

	var compressorDistancer compressionhelpers.CompressorDistancer
	if h.compressed.Load() {
		distancer, returnFn := h.compressor.NewDistancer(queryVector)
		defer returnFn()
		compressorDistancer = distancer
	}

	beforeIter := time.Now()
	// first extract all candidates, this reduces the amount of coordination
	// needed for the workers
	candidates := make([]uint64, 0, allowList.Len())
	it := allowList.Iterator()
	defer it.Stop()
	for candidate, ok := it.Next(); ok; candidate, ok = it.Next() {
		candidates = append(candidates, candidate)
	}

	results, err := h.scoreCandidates(ctx, candidates, limit, func(candidate uint64) (float32, bool, error) {
		// Hot fix for https://github.com/weaviate/weaviate/issues/1937
		// this if statement mitigates the problem but it doesn't resolve the issue
		if candidate >= nodeSize {
			h.logger.WithField("action", "flatSearch").
				Debugf("trying to get candidate: %v but we only have: %v elements.",
					candidate, nodeSize)
			return 0, false, nil
		}

		h.shardedNodeLocks.RLock(candidate)
		c := h.nodes[candidate]
		h.shardedNodeLocks.RUnlock(candidate)

		if c == nil || h.hasTombstone(candidate) {
			return 0, false, nil
		}

		dist, err := h.distToNode(compressorDistancer, candidate, queryVector)
		if err != nil {
			var e storobj.ErrNotFound
			if errors.As(err, &e) {
				h.handleDeletedNode(e.DocID, "flatSearch")
				return 0, false, nil
			}
			return 0, false, err
		}
		return dist, true, nil
	})
	if err != nil {
		return nil, nil, err
	}
	took := time.Since(beforeIter)
	helpers.AnnotateSlowQueryLog(ctx, "flat_search_iteration_took", took)

	beforeRescore := time.Now()
	if h.shouldRescore() && !h.multivector.Load() {
		compressorDistancer, fn := h.compressor.NewDistancer(queryVector)
		if err := h.rescore(ctx, results, k, compressorDistancer); err != nil {
			helpers.AnnotateSlowQueryLog(ctx, "context_error", "flat_search_rescore")
			took := time.Since(beforeRescore)
			helpers.AnnotateSlowQueryLog(ctx, "flat_search_rescore_took", took)
			return nil, nil, fmt.Errorf("flat search: %w", err)
		}
		fn()
		took := time.Since(beforeRescore)
		helpers.AnnotateSlowQueryLog(ctx, "flat_search_rescore_took", took)
	}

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

func (h *hnsw) flatMultiSearch(ctx context.Context, queryVector [][]float32, limit int,
	allowList helpers.AllowList,
) ([]uint64, []float32, error) {
	beforeIter := time.Now()
	// first extract all candidates, this reduces the amount of coordination
	// needed for the workers
	candidates := allowList.Slice()

	results, err := h.scoreCandidates(ctx, candidates, limit, func(candidate uint64) (float32, bool, error) {
		dist, err := h.computeScore(queryVector, candidate)
		if err != nil {
			var e storobj.ErrNotFound
			if errors.As(err, &e) {
				h.handleDeletedDocID(candidate, "flatSearch")
				return 0, false, nil
			}
			return 0, false, err
		}
		return dist, true, nil
	})
	if err != nil {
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

// scoreCandidates scores candidates on up to flatSearchConcurrency workers, fewer
// when the query budget in ctx is smaller, and keeps the limit closest. score
// returns false for a candidate to skip.
func (h *hnsw) scoreCandidates(ctx context.Context, candidates []uint64, limit int,
	score func(candidate uint64) (float32, bool, error),
) (*priorityqueue.Queue[any], error) {
	workers := concurrency.NumWorkers(ctx, len(candidates), h.flatSearchConcurrency)
	aggregateMu := &sync.Mutex{}
	// the heaps keep the limit smallest (distance, id) pairs, so the result
	// does not depend on which worker finishes first and a search for limit
	// hits is a prefix of a search for limit+1
	results := priorityqueue.NewMaxWithId[any](limit)

	eg := enterrors.NewErrorGroupWrapper(h.logger)
	for workerID := range workers {
		eg.Go(func() error {
			localResults := priorityqueue.NewMaxWithId[any](limit)
			for idPos := workerID; idPos < len(candidates); idPos += workers {
				candidate := candidates[idPos]
				dist, ok, err := score(candidate)
				if err != nil {
					return err
				}
				if ok {
					addResult(localResults, candidate, dist, limit)
				}
			}

			aggregateMu.Lock()
			defer aggregateMu.Unlock()
			for localResults.Len() > 0 {
				res := localResults.Pop()
				addResult(results, res.ID, res.Dist, limit)
			}

			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return nil, err
	}
	return results, nil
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
