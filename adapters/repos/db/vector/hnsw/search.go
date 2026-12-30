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
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/priorityqueue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/visited"
	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/dto"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storobj"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/floatcomp"
)

type FilterStrategy int

const (
	SWEEPING FilterStrategy = iota
	ACORN
	RRE
	PATHSEER
)

// String returns the strategy's config name; rre is internal only.
func (s FilterStrategy) String() string {
	switch s {
	case SWEEPING:
		return searchparams.FilterStrategySweeping
	case ACORN:
		return searchparams.FilterStrategyAcorn
	case RRE:
		return "rre"
	case PATHSEER:
		return searchparams.FilterStrategyPathseer
	default:
		return "unknown"
	}
}

// effectiveFilterStrategy returns the requested strategy, else the configured one (also for names this node does not know).
// Callers apply the ACORN fallback.
func (h *hnsw) effectiveFilterStrategy(params *searchparams.VectorIndexParams) FilterStrategy {
	switch params.FilterStrategyOrEmpty() {
	case searchparams.FilterStrategySweeping:
		return SWEEPING
	case searchparams.FilterStrategyAcorn:
		return ACORN
	case searchparams.FilterStrategyPathseer:
		return PATHSEER
	default:
		return FilterStrategy(h.configuredFilterStrategy.Load())
	}
}

// searchTimeEF returns the beam width for k results: the request's ef if set,
// else the configured one, never below k.
func (h *hnsw) searchTimeEF(k int, params *searchparams.VectorIndexParams) int {
	if reqEF := params.EFOrZero(); reqEF > 0 {
		return max(reqEF, k)
	}

	// load atomically, so we can get away with concurrent updates of the
	// userconfig without having to set a lock each time we try to read - which
	// can be so common that it would cause considerable overhead
	ef := int(atomic.LoadInt64(&h.ef))
	if ef < 1 {
		return h.autoEfFromK(k)
	}

	if ef < k {
		ef = k
	}

	return ef
}

// effectiveSearchEF is the candidate-list size for this query.
// A search-time ef (see searchparams.WithHNSWSearch) overrides the index
// configuration, including dynamic ef. It is raised to at least k so the
// result list is not truncated, matching searchTimeEF.
func (h *hnsw) effectiveSearchEF(ctx context.Context, k int) int {
	ef, ok := searchparams.HNSWSearchEF(ctx)
	if !ok {
		// Keep the configured/dynamic ef on the default path. Bounding by
		// cacheSize() can shrink ef after a restart before the vector cache
		// is fully populated, which changes recall (see
		// Test_CompressCenteredRQ1SurvivesRestart).
		helpers.AnnotateSlowQueryLog(ctx, "hnsw_ef", h.searchTimeEF(k))
		return h.searchTimeEF(k)
	}
	if ef < k {
		ef = k
	}
	ef = h.boundSearchEF(ef)
	helpers.AnnotateSlowQueryLog(ctx, "hnsw_ef", ef)
	return ef
}

// searchableNodeCount is the number of vectors the index can return.
// The node slice grows ahead of the inserts, so its length is not the
// searchable set. A candidate queue larger than the vector count cannot
// return more neighbors.
func (h *hnsw) searchableNodeCount() int {
	n := h.cacheSize()
	if n <= 0 {
		return 0
	}
	if n > math.MaxInt {
		return math.MaxInt
	}
	return int(n)
}

// boundSearchEF limits ef to the searchable graph. An empty graph is left
// unchanged so callers that never allocate (an empty knn search) keep the
// requested value. A non-empty graph never allocates a candidate queue larger
// than its node set.
func (h *hnsw) boundSearchEF(ef int) int {
	if ef < 1 {
		return 1
	}
	n := h.searchableNodeCount()
	if n > 0 && ef > n {
		return n
	}
	return ef
}

func (h *hnsw) autoEfFromK(k int) int {
	factor := int(atomic.LoadInt64(&h.efFactor))
	min := int(atomic.LoadInt64(&h.efMin))
	max := int(atomic.LoadInt64(&h.efMax))

	ef := k * factor
	if ef > max {
		ef = max
	} else if ef < min {
		ef = min
	}
	if k > ef {
		ef = k // otherwise results will get cut off early
	}

	return ef
}

func (h *hnsw) SearchByVector(ctx context.Context, vector []float32,
	k int, allowList helpers.AllowList,
	params *searchparams.VectorIndexParams,
) ([]uint64, []float32, error) {
	h.compressActionLock.RLock()
	defer h.compressActionLock.RUnlock()

	vector = h.normalizeVec(vector)
	ef := h.searchTimeEF(k, params)
	// annotate only overrides: boxing into any allocates
	requested := params.EFOrZero()
  if requested == 0 { ef = h.effectiveSearchEF(ctx, k) }
	if requested > 0 {
		helpers.AnnotateSlowQueryLogDistinct(ctx, "hnsw_ef_requested", requested)
	}
	if fs := params.FilterStrategyOrEmpty(); fs != "" {
		helpers.AnnotateSlowQueryLogDistinct(ctx, "hnsw_filter_strategy_requested", fs)
	}
	flatSearchCutoff := int(atomic.LoadInt64(&h.flatSearchCutoff))
	if allowList != nil && !h.forbidFlat && allowList.Len() < flatSearchCutoff {
		// brute force has no beam to report; ef only caps compressed rescoring
		helpers.AnnotateSlowQueryLog(ctx, "hnsw_flat_search", true)
		return h.flatSearch(ctx, vector, k, ef, allowList)
	}
	helpers.AnnotateSlowQueryLog(ctx, "hnsw_flat_search", false)
	if requested > 0 {
		helpers.AnnotateSlowQueryLogDistinct(ctx, "hnsw_ef_effective", ef)
	}
	return h.knnSearchByVector(ctx, vector, k, ef, allowList, params)
}

func (h *hnsw) SearchByMultiVector(ctx context.Context, vectors [][]float32, k int, allowList helpers.AllowList, params *searchparams.VectorIndexParams) ([]uint64, []float32, error) {
	if !h.multivector.Load() {
		return nil, nil, errors.New("multivector search is not enabled")
	}

	if h.muvera.Load() {
		if len(vectors) == 0 {
			return nil, nil, fmt.Errorf("multi vector array is empty")
		}
		// the first insert fixes the dimensionality, a query must not initialize the encoder in its place
		if h.isEmpty() {
			return []uint64{}, []float32{}, nil
		}
		if err := h.initMuveraEncoder(vectors); err != nil {
			return nil, nil, err
		}

		muvera_query := h.muveraEncoder.EncodeQuery(vectors)
		overfetch := 2
		docIDs, _, err := h.SearchByVector(ctx, muvera_query, overfetch*k, allowList, params)
		if err != nil {
			return nil, nil, err
		}
		candidateSet := make(map[uint64]struct{})
		for _, docID := range docIDs {
			candidateSet[docID] = struct{}{}
		}
		beforeRescore := time.Now()
		ids, dists, err := h.computeLateInteraction(ctx, vectors, k, candidateSet)
		helpers.AnnotateSlowQueryLog(ctx, "muvera_rescore_took", time.Since(beforeRescore))
		return ids, dists, err
	}

	h.compressActionLock.RLock()
	defer h.compressActionLock.RUnlock()

	vectors = h.normalizeVecs(vectors)
	flatSearchCutoff := int(atomic.LoadInt64(&h.flatSearchCutoff))
	if allowList != nil && !h.forbidFlat && allowList.Len() < flatSearchCutoff {
		helpers.AnnotateSlowQueryLog(ctx, "hnsw_flat_search", true)
		return h.flatMultiSearch(ctx, vectors, k, allowList)
	}
	helpers.AnnotateSlowQueryLog(ctx, "hnsw_flat_search", false)
	return h.knnSearchByMultiVector(ctx, vectors, k, allowList, params)
}

// SearchByVectorDistance wraps SearchByVector, and calls it recursively until
// the search results contain all vector within the threshold specified by the
// target distance.
//
// The maxLimit param will place an upper bound on the number of search results
// returned. This is used in situations where the results of the method are all
// eventually turned into objects, for example, a Get query. If the caller just
// needs ids for sake of something like aggregation, a maxLimit of -1 can be
// passed in to truly obtain all results from the vector index.
func (h *hnsw) SearchByVectorDistance(ctx context.Context, vector []float32,
	targetDistance float32, maxLimit int64,
	allowList helpers.AllowList,
	params *searchparams.VectorIndexParams,
) ([]uint64, []float32, error) {
	return searchByVectorDistance(ctx, vector, targetDistance, maxLimit, allowList,
		func(ctx context.Context, vec []float32, k int, allow helpers.AllowList) ([]uint64, []float32, error) {
			return h.SearchByVector(ctx, vec, k, allow, params)
		}, h.logger)
}

// SearchByMultiVectorDistance wraps SearchByMultiVector, and calls it recursively until
// the search results contain all vector within the threshold specified by the
// target distance.
//
// The maxLimit param will place an upper bound on the number of search results
// returned. This is used in situations where the results of the method are all
// eventually turned into objects, for example, a Get query. If the caller just
// needs ids for sake of something like aggregation, a maxLimit of -1 can be
// passed in to truly obtain all results from the vector index.
func (h *hnsw) SearchByMultiVectorDistance(ctx context.Context, vector [][]float32,
	targetDistance float32, maxLimit int64,
	allowList helpers.AllowList,
	params *searchparams.VectorIndexParams,
) ([]uint64, []float32, error) {
	return searchByVectorDistance(ctx, vector, targetDistance, maxLimit, allowList,
		func(ctx context.Context, vec [][]float32, k int, allow helpers.AllowList) ([]uint64, []float32, error) {
			return h.SearchByMultiVector(ctx, vec, k, allow, params)
		}, h.logger)
}

// initMuveraEncoder initializes the encoder from the first token on first use, then rejects
// tokens it cannot encode: a shorter one would panic, a longer one would be silently truncated.
func (h *hnsw) initMuveraEncoder(multiVectors ...[][]float32) error {
	// checked before the once, a rejected batch must not fix the dimensions of an empty index
	dims := 0
	for _, vectors := range multiVectors {
		if len(vectors) == 0 || len(vectors[0]) == 0 {
			return fmt.Errorf("multi vector array is empty")
		}
		if dims == 0 {
			dims = len(vectors[0])
		}
		for i := range vectors {
			if len(vectors[i]) != dims {
				return errors.Wrapf(common.ErrWrongDimensions, "multi vector has a vector with length %v at position %v. "+
					"Other vectors of the batch have length %v", len(vectors[i]), i, dims)
			}
		}
	}
	h.trackMuveraOnce.Do(func() {
		if h.muveraInitErr = h.muveraEncoder.InitEncoder(len(multiVectors[0][0])); h.muveraInitErr != nil {
			return
		}
		h.Lock()
		if err := h.muveraEncoder.PersistMuvera(h.commitLog); err != nil {
			h.Unlock()
			h.logger.WithField("action", "persist muvera").Error(err)
			return
		}
		h.Unlock()
	})
	if h.muveraInitErr != nil {
		return h.muveraInitErr
	}
	if existing := h.muveraEncoder.Dimensions(); existing != dims {
		return errors.Wrapf(common.ErrWrongDimensions, "multi vector has vectors with length %v. "+
			"Existing nodes have vectors with length %v", dims, existing)
	}
	return nil
}

// rescorePolicy resolves the rescore settings of the current config. The
// caller holds compressActionLock (every search entry point takes its read
// lock), which UpdateUserConfig holds while it swaps the configs.
func (h *hnsw) rescorePolicy() ent.RescorePolicy {
	return resolveRescorePolicy(h.pqConfig, h.bqConfig, h.sqConfig, h.rqConfig)
}

// resolveRescorePolicy picks the quantizer compress() picks, in the same
// precedence order, and resolves its automatic values. A compressed index
// whose config no longer names a quantizer keeps every candidate, as it
// always has.
func resolveRescorePolicy(pq ent.PQConfig, bq ent.BQConfig, sq ent.SQConfig, rq ent.RQConfig) ent.RescorePolicy {
	switch {
	case rq.Enabled && rq.Centering:
		return rq.RescorePolicy()
	case pq.Enabled:
		return pq.RescorePolicy()
	case sq.Enabled:
		return sq.RescorePolicy()
	case bq.Enabled:
		return bq.RescorePolicy()
	case rq.Enabled:
		return rq.RescorePolicy()
	default:
		return ent.RescorePolicy{Limit: math.MaxInt, Factor: 1}
	}
}

func (h *hnsw) shouldRescore() bool {
	return h.compressed.Load() && !h.doNotRescore && h.rescorePolicy().Limit != ent.RescoreLimitDisabled
}

func (h *hnsw) cacheSize() int64 {
	var size int64
	if h.compressed.Load() {
		size = h.compressor.CountVectors()
	} else {
		size = h.cache.CountVectors()
	}
	return size
}

// acornEnabled reports whether a filtered search with strategy uses ACORN,
// which also needs a selective enough filter.
func (h *hnsw) acornEnabled(allowList helpers.AllowList, strategy FilterStrategy) bool {
	if allowList == nil || strategy != ACORN {
		return false
	}

	cacheSize := h.cacheSize()
	allowListSize := allowList.Len()
	if cacheSize != 0 && float32(allowListSize)/float32(cacheSize) > float32(h.acornFilterRatio) {
		return false
	}

	return true
}

func (h *hnsw) pathseerEnabled(allowList helpers.AllowList, strategy FilterStrategy) bool {
	return allowList != nil && strategy == PATHSEER
}

func (h *hnsw) searchLayerByVectorWithDistancer(ctx context.Context,
	queryVector []float32,
	entrypoints *priorityqueue.Queue[any], ef int, level int,
	allowList helpers.AllowList, compressorDistancer compressionhelpers.CompressorDistancer,
) (*priorityqueue.Queue[any], error,
) {
	// inserts, geo and upper layers keep the configured strategy
	configured := FilterStrategy(h.configuredFilterStrategy.Load())
	if h.pathseerEnabled(allowList, configured) {
		return h.searchLayerByVectorWithDistancerWithStrategy(ctx, queryVector, entrypoints, ef, level, allowList, compressorDistancer, PATHSEER)
	}
	if h.acornEnabled(allowList, configured) {
		return h.searchLayerByVectorWithDistancerWithStrategy(ctx, queryVector, entrypoints, ef, level, allowList, compressorDistancer, ACORN)
	}
	return h.searchLayerByVectorWithDistancerWithStrategy(ctx, queryVector, entrypoints, ef, level, allowList, compressorDistancer, SWEEPING)
}

func (h *hnsw) searchLayerByVectorWithDistancerWithStrategy(ctx context.Context,
	queryVector []float32,
	entrypoints *priorityqueue.Queue[any], ef int, level int,
	allowList helpers.AllowList, compressorDistancer compressionhelpers.CompressorDistancer,
	strategy FilterStrategy) (*priorityqueue.Queue[any], error,
) {
	start := time.Now()
	defer func() {
		took := time.Since(start)
		helpers.AnnotateSlowQueryLog(ctx, fmt.Sprintf("knn_search_layer_%d_took", level), took)
	}()
	visited := h.pools.visitedLists.Borrow()
	visitedExp := h.pools.visitedLists.Borrow()

	// GetMin/GetMax allocate the candidate queues up front. Cap only a
	// search-time override (already bounded in effectiveSearchEF). The
	// default path keeps the configured ef so a still-warming cache after
	// restart cannot shrink the queue and change recall.
	if _, ok := searchparams.HNSWSearchEF(ctx); ok {
		ef = h.boundSearchEF(ef)
	}
	candidates := h.pools.pqCandidates.GetMin(ef)
	results := h.pools.pqResults.GetMax(ef)
	var floatDistancer distancer.Distancer
	compressed := h.compressed.Load()
	var batchDistancer compressionhelpers.BatchCompressorDistancer
	if compressed {
		if compressorDistancer == nil {
			var returnFn compressionhelpers.ReturnDistancerFn
			compressorDistancer, returnFn = h.compressor.NewDistancer(queryVector)
			defer returnFn()
		}
		batchDistancer = compressorDistancer
	} else {
		floatDistancer = h.distancerProvider.New(queryVector)
		fbd := h.pools.floatBatchDistancers.Get().(*floatBatchDistancer)
		fbd.h, fbd.distancer = h, floatDistancer
		defer func() {
			fbd.distancer = nil
			h.pools.floatBatchDistancers.Put(fbd)
		}()
		batchDistancer = fbd
	}
	distSlice := h.pools.tempVectors.Get(8 * h.maximumConnectionsLayerZero)
	defer h.pools.tempVectors.Put(distSlice)

	h.insertViableEntrypointsAsCandidatesAndResults(entrypoints, candidates,
		results, level, visited, allowList)

	isMultivec := h.multivector.Load() && !h.muvera.Load()
	var worstResultDistance float32
	var err error
	if compressed {
		worstResultDistance, err = h.currentWorstResultDistanceToByte(results, compressorDistancer)
	} else {
		worstResultDistance, err = h.currentWorstResultDistanceToFloat(results, floatDistancer)
	}
	if err != nil {
		return nil, errors.Wrapf(err, "calculate distance of current last result")
	}
	var connectionsReusable []uint64
	var sliceConnectionsReusable *common.VectorUint64Slice
	var slicePendingNextRound *common.VectorUint64Slice
	var slicePendingThisRound *common.VectorUint64Slice
	var sliceNeighborConnections *common.VectorUint64Slice

	if allowList == nil {
		strategy = SWEEPING
	}
	var sliceSecondOrder *common.VectorUint64Slice
	if strategy == ACORN {
		sliceConnectionsReusable = h.pools.tempVectorsUint64.Get(8 * h.maximumConnectionsLayerZero)
		slicePendingNextRound = h.pools.tempVectorsUint64.Get(h.maximumConnectionsLayerZero)
		slicePendingThisRound = h.pools.tempVectorsUint64.Get(h.maximumConnectionsLayerZero)
		sliceNeighborConnections = h.pools.tempVectorsUint64.Get(h.maximumConnectionsLayerZero)
	} else {
		connectionsReusable = make([]uint64, h.maximumConnectionsLayerZero)
		if strategy == PATHSEER && level == 0 {
			// borrowed once per search and reused across every two-hop
			// expansion; allocating it per popped candidate showed up as
			// GC pressure on the filtered hot path
			sliceSecondOrder = h.pools.tempVectorsUint64.Get(h.maximumConnectionsLayerZero)
		}
	}

	// The PathSeer prefilter activates once the result heap is full. A
	// filter with fewer members than ef can never fill the heap, which
	// leaves the prefilter inert and degenerates the search into an
	// unbounded sweep of the whole graph. Cap the activation threshold by
	// the allow-list cardinality: once every possible member is in the
	// result heap, the prefilter can only cut work, not answers.
	// (Multi-vector indexes keep the plain ef threshold: allow-list entries
	// are doc ids there and several vector results can map to one doc, so
	// the cardinalities are not comparable.)
	prefilterFullAt := ef
	if strategy == PATHSEER && level == 0 && !isMultivec {
		if al := allowList.Len(); al < prefilterFullAt {
			prefilterFullAt = al
		}
	}

	for candidates.Len() > 0 {
		if err := ctx.Err(); err != nil {
			h.pools.visitedLists.Return(visited)
			h.pools.visitedLists.Return(visitedExp)

			helpers.AnnotateSlowQueryLog(ctx, "context_error", "knn_search_layer")
			return nil, err
		}
		var dist float32
		candidate := candidates.Pop()
		dist = candidate.Dist

		if dist > worstResultDistance && results.Len() >= prefilterFullAt {
			break
		}

		h.shardedNodeLocks.RLock(candidate.ID)
		candidateNode := h.nodes[candidate.ID]
		h.shardedNodeLocks.RUnlock(candidate.ID)

		if candidateNode == nil {
			// could have been a node that already had a tombstone attached and was
			// just cleaned up while we were waiting for a read lock
			continue
		}

		candidateNode.Lock()
		if candidateNode.levelNoLock() < level {
			// a node level could have been downgraded as part of a delete-reassign,
			// but the connections pointing to it not yet cleaned up. In this case
			// the node doesn't have any outgoing connections at this level and we
			// must discard it.
			candidateNode.Unlock()
			continue
		}

		candidateLocked := true
		var lockedNeighbor *vertex
		func() {
			// a restored layer can advertise more entries than it stores, so
			// the decode below panics on corrupt data while a vertex is held
			defer func() {
				if err := recover(); err != nil {
					if lockedNeighbor != nil {
						lockedNeighbor.Unlock()
					}
					if candidateLocked {
						candidateNode.Unlock()
					}
					panic(errors.Errorf("shard: %s, collection: %s, vectorIndex: %s, panic: %v", h.shardName, h.className, h.id, err))
				}
			}()

			if strategy != ACORN {
				if candidateNode.connections.LenAtLayer(uint8(level)) > h.maximumConnectionsLayerZero {
					// How is it possible that we could ever have more connections than the
					// allowed maximum? It is not anymore, but there was a bug that allowed
					// this to happen in versions prior to v1.12.0:
					// https://github.com/weaviate/weaviate/issues/1868
					//
					// As a result the length of this slice is entirely unpredictable and we
					// can no longer retrieve it from the pool. Instead we need to fallback
					// to allocating a new slice.
					//
					// This was discovered as part of
					// https://github.com/weaviate/weaviate/issues/1897
					connectionsReusable = make([]uint64, candidateNode.connections.LenAtLayer(uint8(level)))
				} else {
					connectionsReusable = connectionsReusable[:candidateNode.connections.LenAtLayer(uint8(level))]
				}
				connectionsReusable = candidateNode.connections.CopyLayer(connectionsReusable, uint8(level))
				candidateNode.Unlock()
				candidateLocked = false
			} else {
				connectionsReusable = sliceConnectionsReusable.Slice
				pendingNextRound := slicePendingNextRound.Slice
				pendingThisRound := slicePendingThisRound.Slice
				neighborConnections := sliceNeighborConnections.Slice

				realLen := 0
				index := 0

				// A vertex can exceed the pooled buffer's capacity, so let CopyLayer size it.
				pendingNextRound = candidateNode.connections.CopyLayer(pendingNextRound[:0], uint8(level))

				// Release before the expansion, which locks each neighbor on
				// its own: two searches expanding each other's vertices would
				// deadlock if either held a second vertex mutex.
				candidateNode.Unlock()
				candidateLocked = false

				hop := 1
				maxHops := 2
				for hop <= maxHops && realLen < 8*h.maximumConnectionsLayerZero && len(pendingNextRound) > 0 {
					if cap(pendingThisRound) >= len(pendingNextRound) {
						pendingThisRound = pendingThisRound[:len(pendingNextRound)]
					} else {
						pendingThisRound = make([]uint64, len(pendingNextRound))
						slicePendingThisRound.Slice = pendingThisRound
					}
					copy(pendingThisRound, pendingNextRound)
					pendingNextRound = pendingNextRound[:0]
					for index < len(pendingThisRound) && realLen < 8*h.maximumConnectionsLayerZero {
						nodeId := pendingThisRound[index]
						index++
						if ok := visited.Visited(nodeId); ok {
							// skip if we've already visited this neighbor
							continue
						}
						if !visitedExp.CheckAndVisit(nodeId) {
							if !isMultivec {
								if allowList.Contains(nodeId) {
									connectionsReusable[realLen] = nodeId
									realLen++
									continue
								}
							} else {
								var docID uint64
								if compressed {
									docID, _ = h.compressor.GetKeys(nodeId)
								} else {
									docID, _ = h.cache.GetKeys(nodeId)
								}
								if allowList.Contains(docID) {
									connectionsReusable[realLen] = nodeId
									realLen++
									continue
								}
							}
						} else {
							continue
						}

						h.RLock()
						h.shardedNodeLocks.RLock(nodeId)
						node := h.nodes[nodeId]
						h.shardedNodeLocks.RUnlock(nodeId)
						h.RUnlock()
						if node == nil {
							continue
						}
						node.Lock()
						lockedNeighbor = node
						neighborConnections = node.connections.CopyLayer(neighborConnections[:0], uint8(level))
						lockedNeighbor = nil
						node.Unlock()
						for _, expId := range neighborConnections {
							if visitedExp.CheckAndVisit(expId) {
								continue
							}
							if visited.Visited(expId) {
								continue
							}

							if realLen >= 8*h.maximumConnectionsLayerZero {
								break
							}

							if !isMultivec {
								if allowList.Contains(expId) {
									connectionsReusable[realLen] = expId
									realLen++
								} else if hop < maxHops {
									pendingNextRound = append(pendingNextRound, expId)
								}
							} else {
								var docID uint64
								if compressed {
									docID, _ = h.compressor.GetKeys(expId)
								} else {
									docID, _ = h.cache.GetKeys(expId)
								}
								if allowList.Contains(docID) {
									connectionsReusable[realLen] = expId
									realLen++
								} else if hop < maxHops {
									pendingNextRound = append(pendingNextRound, expId)
								}
							}
						}
					}
					hop++
				}
				slicePendingNextRound.Slice = pendingNextRound
				sliceNeighborConnections.Slice = neighborConnections
				connectionsReusable = connectionsReusable[:realLen]
			}
		}()

		// PathSeer skips distance computation for a one-hop neighbor when neither the neighbor nor the candidate satisfies the predicate, improving performance on negatively correlated workloads.
		candidatePasses := true
		if strategy == PATHSEER && level == 0 {
			if isMultivec {
				var docID uint64
				if compressed {
					docID, _ = h.compressor.GetKeys(candidate.ID)
				} else {
					docID, _ = h.cache.GetKeys(candidate.ID)
				}
				candidatePasses = allowList.Contains(docID)
			} else {
				candidatePasses = allowList.Contains(candidate.ID)
			}
		}

		// PathSeer uses two-hop neighbors as expansion-zone neighbors, avoiding changes to the HNSW index.
		extStart := len(connectionsReusable)
		maxSecondOrder := h.maximumConnectionsLayerZero
		if results.Len() < ef && strategy == PATHSEER && level == 0 {
			secondOrderBuf := sliceSecondOrder.Slice[:0]
			secondOrderCount := 0
			for _, firstOrderID := range connectionsReusable {
				if secondOrderCount >= maxSecondOrder {
					break
				}
				h.shardedNodeLocks.RLock(firstOrderID)
				firstOrderNode := h.nodes[firstOrderID]
				h.shardedNodeLocks.RUnlock(firstOrderID)
				if firstOrderNode == nil {
					continue
				}
				firstOrderNode.Lock()
				secondOrderBuf = firstOrderNode.connections.CopyLayer(secondOrderBuf[:0], 0)
				firstOrderNode.Unlock()
				for _, secID := range secondOrderBuf {
					if secondOrderCount >= maxSecondOrder {
						break
					}
					secondOrderCount++
					if visited.Visited(secID) {
						continue
					}
					if isMultivec {
						var docID uint64
						if compressed {
							docID, _ = h.compressor.GetKeys(secID)
						} else {
							docID, _ = h.cache.GetKeys(secID)
						}
						if !allowList.Contains(docID) {
							continue
						}
					} else if !allowList.Contains(secID) {
						continue
					}
					connectionsReusable = append(connectionsReusable, secID)
				}
			}
			// CopyLayer may have grown the buffer; keep the grown backing
			// array so the pool hands it back next time
			sliceSecondOrder.Slice = secondOrderBuf
		}

		unvisited := connectionsReusable[:0]
		for idx, neighborID := range connectionsReusable {
			if strategy == PATHSEER && level == 0 && !candidatePasses && idx < extStart && results.Len() >= prefilterFullAt {
				// The prefilter must run before the neighbor is marked
				// visited: a neighbor skipped here from a non-matching
				// candidate has had no distance computed, so it must stay
				// reachable from a later matching candidate. Marking it
				// visited first would make recall depend on which parent
				// happens to reach the node first.
				if visited.Visited(neighborID) {
					continue
				}
				if isMultivec {
					var docID uint64
					if compressed {
						docID, _ = h.compressor.GetKeys(neighborID)
					} else {
						docID, _ = h.cache.GetKeys(neighborID)
					}
					if !allowList.Contains(docID) {
						continue
					}
				} else if !allowList.Contains(neighborID) {
					continue
				}
				visited.Visit(neighborID)
				unvisited = append(unvisited, neighborID)
				continue
			}
			if visited.CheckAndVisit(neighborID) {
				continue
			}
			if strategy == RRE && level == 0 {
				if isMultivec {
					var docID uint64
					if compressed {
						docID, _ = h.compressor.GetKeys(neighborID)
					} else {
						docID, _ = h.cache.GetKeys(neighborID)
					}
					if !allowList.Contains(docID) {
						continue
					}
				} else if !allowList.Contains(neighborID) {
					continue
				}
			}
			unvisited = append(unvisited, neighborID)
		}

		if cap(distSlice.Slice) < len(unvisited) {
			distSlice.Mem = make([]float32, len(unvisited))
			distSlice.Slice = distSlice.Mem
		}
		neighborDists := distSlice.Slice[:len(unvisited)]
		neighborErrs := batchDistancer.DistancesToNodes(unvisited, neighborDists)

		for i, neighborID := range unvisited {
			distance := neighborDists[i]
			var err error
			if neighborErrs != nil {
				err = neighborErrs[i]
			}
			if err != nil {
				var e storobj.ErrNotFound
				if errors.As(err, &e) {
					h.handleDeletedNode(e.DocID, "searchLayerByVectorWithDistancer")
					continue
				} else {
					h.pools.visitedLists.Return(visited)
					h.pools.visitedLists.Return(visitedExp)
					return nil, errors.Wrap(err, "calculate distance between candidate and query")
				}
			}

			if distance < worstResultDistance || results.Len() < ef {
				candidates.Insert(neighborID, distance)
				if (strategy == SWEEPING || strategy == PATHSEER) && level == 0 && allowList != nil {
					// we are on the lowest level containing the actual candidates and we
					// have an allow list (i.e. the user has probably set some sort of a
					// filter restricting this search further. As a result we have to
					// ignore items not on the list
					if isMultivec {
						var docID uint64
						if compressed {
							docID, _ = h.compressor.GetKeys(neighborID)
						} else {
							docID, _ = h.cache.GetKeys(neighborID)
						}
						if !allowList.Contains(docID) {
							continue
						}
					} else if !allowList.Contains(neighborID) {
						continue
					}
				}

				if h.hasTombstone(neighborID) {
					continue
				}

				results.Insert(neighborID, distance)

				// +1 because we have added one node size calculating the len
				if results.Len() > ef {
					results.Pop()
				}

				if results.Len() > 0 {
					worstResultDistance = results.Top().Dist
				}
			}
		}
	}

	if strategy == ACORN {
		h.pools.tempVectorsUint64.Put(sliceConnectionsReusable)
		h.pools.tempVectorsUint64.Put(slicePendingNextRound)
		h.pools.tempVectorsUint64.Put(slicePendingThisRound)
		h.pools.tempVectorsUint64.Put(sliceNeighborConnections)
	}
	if sliceSecondOrder != nil {
		h.pools.tempVectorsUint64.Put(sliceSecondOrder)
	}

	h.pools.pqCandidates.Put(candidates)

	h.pools.visitedLists.Return(visited)
	h.pools.visitedLists.Return(visitedExp)

	return results, nil
}

func (h *hnsw) insertViableEntrypointsAsCandidatesAndResults(
	entrypoints, candidates, results *priorityqueue.Queue[any], level int,
	visitedList *visited.SparseSet, allowList helpers.AllowList,
) {
	isMultivec := h.multivector.Load() && !h.muvera.Load()
	for entrypoints.Len() > 0 {
		ep := entrypoints.Pop()
		// the same node can be enqueued twice — the level-descent entry and
		// an allow-list seed coincide whenever the entrypoint is allowed
		// and the descent could not improve on it — and inserting both
		// copies makes the search return a duplicate id
		if visitedList.CheckAndVisit(ep.ID) {
			continue
		}
		candidates.Insert(ep.ID, ep.Dist)
		if level == 0 && allowList != nil {
			// we are on the lowest level containing the actual candidates and we
			// have an allow list (i.e. the user has probably set some sort of a
			// filter restricting this search further. As a result we have to
			// ignore items not on the list
			if isMultivec {
				var docID uint64
				if h.compressed.Load() {
					docID, _ = h.compressor.GetKeys(ep.ID)
				} else {
					docID, _ = h.cache.GetKeys(ep.ID)
				}
				if !allowList.Contains(docID) {
					continue
				}
			} else if !allowList.Contains(ep.ID) {
				continue
			}
		}

		if h.hasTombstone(ep.ID) {
			continue
		}

		results.Insert(ep.ID, ep.Dist)
	}
}

func (h *hnsw) currentWorstResultDistanceToFloat(results *priorityqueue.Queue[any],
	distancer distancer.Distancer,
) (float32, error) {
	if results.Len() > 0 {
		id := results.Top().ID

		d, err := h.distanceToFloatNode(distancer, id)
		if err != nil {
			var e storobj.ErrNotFound
			if errors.As(err, &e) {
				h.handleDeletedNode(e.DocID, "currentWorstResultDistanceToFloat")
				return math.MaxFloat32, nil
			}
			return 0, errors.Wrap(err, "calculated distance between worst result and query")
		}

		return d, nil
	} else {
		// if the entrypoint (which we received from a higher layer doesn't match
		// the allow List the result list is empty. In this case we can just set
		// the worstDistance to an arbitrarily large number, so that any
		// (allowed) candidate will have a lower distance in comparison
		return math.MaxFloat32, nil
	}
}

func (h *hnsw) currentWorstResultDistanceToByte(results *priorityqueue.Queue[any],
	distancer compressionhelpers.CompressorDistancer,
) (float32, error) {
	if results.Len() > 0 {
		item := results.Top()
		if item.Dist != 0 {
			return item.Dist, nil
		}
		id := item.ID
		d, err := distancer.DistanceToNode(id)
		if err != nil {
			var e storobj.ErrNotFound
			if errors.As(err, &e) {
				h.handleDeletedNode(e.DocID, "currentWorstResultDistanceToByte")
				return math.MaxFloat32, nil
			}
			return 0, errors.Wrap(err,
				"calculated distance between worst result and query")
		}

		return d, nil
	} else {
		// if the entrypoint (which we received from a higher layer doesn't match
		// the allow List the result list is empty. In this case we can just set
		// the worstDistance to an arbitrarily large number, so that any
		// (allowed) candidate will have a lower distance in comparison
		return math.MaxFloat32, nil
	}
}

func (h *hnsw) distanceFromBytesToFloatNodeWithView(ctx context.Context, concreteDistancer compressionhelpers.CompressorDistancer, nodeID uint64, view common.BucketView) (float32, error) {
	slice := h.pools.tempVectors.Get(int(h.dims.Load()))
	defer h.pools.tempVectors.Put(slice)
	var vec []float32
	var err error
	if h.muvera.Load() || !h.multivector.Load() {
		vec, err = h.TempVectorForIDWithViewThunk(ctx, nodeID, slice, view)
	} else {
		docID, relativeID := h.cache.GetKeys(nodeID)
		vecs, err := h.TempMultiVectorForIDWithViewThunk(ctx, docID, slice, view)
		if err != nil {
			return 0, err
		} else if len(vecs) <= int(relativeID) {
			return 0, errors.Errorf("relativeID %d is out of bounds for docID %d", relativeID, docID)
		}
		vec = vecs[relativeID]
	}
	if err != nil {
		var e storobj.ErrNotFound
		if errors.As(err, &e) {
			h.handleDeletedNode(nodeID, "distanceFromBytesToFloatNodeWithView")
			return 0, err
		}
		// not a typed error, we can recover from, return with err
		return 0, errors.Wrapf(err, "get vector of docID %d", nodeID)
	}
	// Normalize in-place since vec points to a pooled slice that will be
	// returned after this function. This avoids allocating a new slice
	// for every vector during rescoring.
	h.normalizeVecInPlace(vec)
	return concreteDistancer.DistanceToFloat(vec)
}

func (h *hnsw) distanceToFloatNode(distancer distancer.Distancer, nodeID uint64) (float32, error) {
	candidateVec, err := h.vectorForID(context.Background(), nodeID)
	if err != nil {
		return 0, err
	}

	dist, err := distancer.Distance(candidateVec)
	if err != nil {
		return 0, errors.Wrap(err, "calculate distance between candidate and query")
	}

	return dist, nil
}

const floatPrefetchAhead = 4

type floatBatchDistancer struct {
	h         *hnsw
	distancer distancer.Distancer
	vecs      [][]float32
}

func (b *floatBatchDistancer) DistancesToNodes(ids []uint64, dists []float32) []error {
	if cap(b.vecs) < len(ids) {
		b.vecs = make([][]float32, len(ids))
	}
	vecs := b.vecs[:len(ids)]
	for i := range min(floatPrefetchAhead, len(ids)) {
		vecs[i] = b.h.cache.PrefetchGet(ids[i])
	}
	var errs []error
	for i, id := range ids {
		if next := i + floatPrefetchAhead; next < len(ids) {
			vecs[next] = b.h.cache.PrefetchGet(ids[next])
		}
		var err error
		if len(vecs[i]) == 0 {
			dists[i], err = b.h.distanceToFloatNode(b.distancer, id)
		} else {
			dists[i], err = b.distancer.Distance(vecs[i])
		}
		if err != nil {
			if errs == nil {
				errs = make([]error, len(ids))
			}
			errs[i] = err
		}
		vecs[i] = nil
	}
	return errs
}

// the underlying object seems to have been deleted, to recover from
// this situation let's add a tombstone to the deleted object, so it
// will be cleaned up and skip this candidate in the current search
func (h *hnsw) handleDeletedNode(docID uint64, operation string) {
	if h.hasTombstone(docID) {
		// nothing to do, this node already has a tombstone, it will be cleaned up
		// in the next deletion cycle
		return
	}

	h.addTombstone(docID)
	h.logger.WithField("action", "attach_tombstone_to_deleted_node").
		WithField("node_id", docID).
		WithField("operation", operation).
		Debugf("found a deleted node (%d) without a tombstone, "+
			"tombstone was added", docID)
}

// handleDeletedDocID tombstones the nodes behind a store-reported docID: for
// non-muvera multivector indexes docIDs are a different id space than node
// ids and map to one or more vec ids
func (h *hnsw) handleDeletedDocID(docID uint64, operation string) {
	if !h.multivector.Load() || h.muvera.Load() {
		h.handleDeletedNode(docID, operation)
		return
	}
	h.RLock()
	vecIDs := append([]uint64{}, h.docIDVectors[docID]...)
	h.RUnlock()
	for _, vecID := range vecIDs {
		h.handleDeletedNode(vecID, operation)
	}
}

// handleDeletedDocOfNode tombstones a dead node and, for non-muvera
// multivector indexes, its doc's sibling vec ids — the store fetches whole
// docs, so a dead vec usually means the entire doc is gone. Each sibling is
// probed first and only tombstoned if it is really gone: a live doc can carry
// a phantom vec slot (e.g. after snapshot corruption), and the mapping is only
// trusted if the sibling list contains the probed node. Must not be called
// while holding sharded node locks.
func (h *hnsw) handleDeletedDocOfNode(nodeID uint64, operation string) {
	h.handleDeletedNode(nodeID, operation)
	if !h.multivector.Load() || h.muvera.Load() {
		return
	}
	var docID uint64
	if h.compressed.Load() {
		docID, _ = h.compressor.GetKeys(nodeID)
	} else {
		docID, _ = h.cache.GetKeys(nodeID)
	}
	h.RLock()
	siblings := append([]uint64{}, h.docIDVectors[docID]...)
	h.RUnlock()
	if !slices.Contains(siblings, nodeID) {
		return
	}
	for _, sibling := range siblings {
		if sibling == nodeID || h.hasTombstone(sibling) {
			continue
		}
		var err error
		if h.compressed.Load() {
			_, err = h.compressor.NewDistancerFromID(sibling)
		} else {
			_, err = h.vectorForID(context.Background(), sibling)
		}
		var e storobj.ErrNotFound
		if errors.As(err, &e) {
			h.handleDeletedNode(sibling, operation)
		}
	}
}

// entrypointDistWithRepair returns a usable search entrypoint and its distance
// to the query vector, repairing dead (nil or deleted-in-store) entrypoints.
// Terminates: each iteration either succeeds or rules out another dead node.
// Returns errNoUsableEntrypoint if no usable node remains.
func (h *hnsw) entrypointDistWithRepair(ctx context.Context,
	distancer compressionhelpers.CompressorDistancer, entryPointID uint64,
	searchVec []float32,
) (uint64, float32, error) {
	for {
		if h.nodeByID(entryPointID) != nil {
			dist, err := h.distToNode(distancer, entryPointID, searchVec)
			if err == nil {
				return entryPointID, dist, nil
			}
			var e storobj.ErrNotFound
			if !errors.As(err, &e) {
				return 0, 0, errors.Wrap(err, "distance between entrypoint and query node")
			}
			h.handleDeletedDocOfNode(entryPointID, "entrypointDistWithRepair")
		}
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		newEp, err := h.repairGlobalEntrypoint(entryPointID, helpers.NewAllowList(entryPointID))
		if err != nil {
			return 0, 0, err
		}
		entryPointID = newEp
	}
}

// params is only read for the filter strategy; ef is already resolved.
func (h *hnsw) knnSearchByVector(ctx context.Context, searchVec []float32, k int,
	ef int, allowList helpers.AllowList, params *searchparams.VectorIndexParams,
) ([]uint64, []float32, error) {
	if h.isEmpty() {
		return nil, nil, nil
	}

	if k < 0 {
		return nil, nil, fmt.Errorf("k must be greater than zero")
	}

	h.RLock()
	entryPointID := h.entryPointID
	maxLayer := h.currentMaximumLayer
	h.RUnlock()

	var compressorDistancer compressionhelpers.CompressorDistancer
	if h.compressed.Load() {
		var returnFn compressionhelpers.ReturnDistancerFn
		compressorDistancer, returnFn = h.compressor.NewDistancer(searchVec)
		defer returnFn()
	}
	entryPointID, entryPointDistance, err := h.entrypointDistWithRepair(ctx, compressorDistancer,
		entryPointID, searchVec)
	if err != nil {
		if errors.Is(err, errNoUsableEntrypoint) {
			return nil, nil, nil
		}
		return nil, nil, errors.Wrap(err, "knn search")
	}

	// stop at layer 1, not 0!
	eps := priorityqueue.NewMin[any](10)
	for level := maxLayer; level >= 1; level-- {
		eps.Reset()
		eps.Insert(entryPointID, entryPointDistance)

		res, err := h.searchLayerByVectorWithDistancer(ctx, searchVec, eps, 1, level, nil, compressorDistancer)
		if err != nil {
			return nil, nil, errors.Wrapf(err, "knn search: search layer at level %d", level)
		}

		// There might be situations where we did not find a better entrypoint at
		// that particular level, so instead we're keeping whatever entrypoint we
		// had before (i.e. either from a previous level or even the main
		// entrypoint)
		//
		// If we do, however, have results, any candidate that's not nil (not
		// deleted), and not under maintenance is a viable candidate
		for res.Len() > 0 {
			cand := res.Pop()
			n := h.nodeByID(cand.ID)
			if n == nil {
				// we have found a node in results that is nil. This means it was
				// deleted, but not cleaned up properly. Make sure to add a tombstone to
				// this node, so it can be cleaned up in the next cycle.
				if err := h.addTombstone(cand.ID); err != nil {
					return nil, nil, err
				}

				// skip the nil node, as it does not make a valid entrypoint
				continue
			}

			if !n.isUnderMaintenance() {
				entryPointID = cand.ID
				entryPointDistance = cand.Dist
				break
			}

			// if we managed to go through the loop without finding a single
			// suitable node, we simply stick with the original, i.e. the global
			// entrypoint
		}

		h.pools.pqResults.Put(res)
	}

	eps.Reset()
	eps.Insert(entryPointID, entryPointDistance)
	var strategy FilterStrategy
	h.shardedNodeLocks.RLock(entryPointID)
	entryPointNode := h.nodes[entryPointID]
	h.shardedNodeLocks.RUnlock(entryPointID)
	wantStrategy := h.effectiveFilterStrategy(params)
	useAcorn := h.acornEnabled(allowList, wantStrategy)
	usePathseer := h.pathseerEnabled(allowList, wantStrategy)
	isMultivec := h.multivector.Load() && !h.muvera.Load()
	if usePathseer {
		if entryPointNode == nil {
			// parity with the ACORN branch below: the entrypoint can be
			// deleted between repair and this re-read. ACORN degrades to
			// RRE and is rescued by the allow-list seeds; without the same
			// fallback a PathSeer search would pop the nil node, drop it,
			// and silently return empty results.
			strategy = RRE
		} else {
			strategy = PATHSEER
		}
	} else if useAcorn {
		if entryPointNode == nil {
			strategy = RRE
		} else {
			counter := float32(0)
			var hasLayers bool
			var connectionCount int
			func() {
				entryPointNode.Lock()
				// deferred because the decode below panics on a restored layer
				// that advertises more entries than it stores
				defer entryPointNode.Unlock()

				hasLayers = entryPointNode.connections.Layers() >= 1
				connectionCount = entryPointNode.connections.LenAtLayer(0)
				if !hasLayers {
					return
				}

				iterator := entryPointNode.connections.ElementIterator(0)
				for iterator.Next() {
					_, value := iterator.Current()
					if isMultivec {
						if h.compressed.Load() {
							value, _ = h.compressor.GetKeys(value)
						} else {
							value, _ = h.cache.GetKeys(value)
						}
					}
					if allowList.Contains(value) {
						counter++
					}
				}
			}()

			if hasLayers && counter/float32(connectionCount) > float32(h.acornFilterRatio) {
				strategy = RRE
			} else {
				strategy = ACORN
			}
		}
	} else {
		strategy = SWEEPING
	}
	// the strategy that runs, after fallbacks; only for request overrides
	if params.FilterStrategyOrEmpty() != "" {
		helpers.AnnotateSlowQueryLogDistinct(ctx, "hnsw_filter_strategy_effective", strategy.String())
	}

	if allowList != nil && (useAcorn || (usePathseer && strategy == RRE)) {
		seeds := 10
		it := allowList.Iterator()
		defer it.Stop()
		idx, ok := it.Next()
		for seeds > 0 {
			if !isMultivec {
				// Only the h.nodes[idx] read needs a node-shard lock, and it is
				// released before hasTombstone/distToNode. Those take
				// tombstoneLock, and holding a node-shard lock across that
				// acquisition inverts the delete/reset order (tombstoneLock ->
				// shardedNodeLocks in resetIfEmpty/resetIfOnlyNode) and
				// deadlocks with a concurrent delete. See the ACORN
				// filtered-search + delete + insert deadlock.
				for ok {
					absent := h.nodeAbsent(idx)
					if !absent && !h.hasTombstone(idx) {
						break
					}
					idx, ok = it.Next()
				}
			} else {
				exists := h.docIDVectorExists(idx)
				for ok && !exists {
					idx, ok = it.Next()
					exists = h.docIDVectorExists(idx)
				}
			}

			if !ok || !allowList.Contains(idx) {
				break
			}

			entryPointDistance, _ := h.distToNode(compressorDistancer, idx, searchVec)
			eps.Insert(idx, entryPointDistance)
			idx, ok = it.Next()
			seeds--
		}
	}
	res, err := h.searchLayerByVectorWithDistancerWithStrategy(ctx, searchVec, eps, ef, 0, allowList, compressorDistancer, strategy)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "knn search: search layer at level %d", 0)
	}

	beforeRescore := time.Now()
	if h.shouldRescore() && !h.multivector.Load() {
		if err := h.rescore(ctx, res, k, compressorDistancer); err != nil {
			helpers.AnnotateSlowQueryLog(ctx, "context_error", "knn_search_rescore")
			took := time.Since(beforeRescore)
			helpers.AnnotateSlowQueryLog(ctx, "knn_search_rescore_took", took)
			return nil, nil, fmt.Errorf("knn search:  %w", err)
		}
		took := time.Since(beforeRescore)
		helpers.AnnotateSlowQueryLog(ctx, "knn_search_rescore_took", took)
	}

	if !h.multivector.Load() {
		for res.Len() > k {
			res.Pop()
		}
	}
	ids := make([]uint64, res.Len())
	dists := make([]float32, res.Len())

	// results is ordered in reverse, we need to flip the order before presenting
	// to the user!
	i := len(ids) - 1
	for res.Len() > 0 {
		res := res.Pop()
		ids[i] = res.ID
		dists[i] = res.Dist
		i--
	}
	h.pools.pqResults.Put(res)
	return ids, dists, nil
}

func (h *hnsw) knnSearchByMultiVector(ctx context.Context, queryVectors [][]float32, k int, allowList helpers.AllowList, params *searchparams.VectorIndexParams) ([]uint64, []float32, error) {
	kPrime := k
	candidateSet := make(map[uint64]struct{})
	ef := h.searchTimeEF(kPrime, params)
  if params.EFOrZero() == 0 { ef = h.effectiveSearchEF(ctx, k) }
	if requested := params.EFOrZero(); requested > 0 {
		helpers.AnnotateSlowQueryLogDistinct(ctx, "hnsw_ef_requested", requested)
		helpers.AnnotateSlowQueryLogDistinct(ctx, "hnsw_ef_effective", ef)
	}
	if fs := params.FilterStrategyOrEmpty(); fs != "" {
		helpers.AnnotateSlowQueryLogDistinct(ctx, "hnsw_filter_strategy_requested", fs)
	}
  nodes := h.searchableNodeCount()
  for {
    if err := ctx.Err(); err != nil {
      return nil, nil, err
    }
    candidateSet = make(map[uint64]struct{})
		saturated := false
		for _, vec := range queryVectors {
      ids, _, err := h.knnSearchByVector(ctx, vec, ef, ef, allowList, params)
			if err != nil {
				return nil, nil, err
			}
			if len(ids) >= ef {
				saturated = true
			}
			for _, id := range ids {
				candidateSet[h.vectorNodeDocID(id)] = struct{}{}
			}
		}
		if k <= 0 || len(candidateSet) >= k || !saturated {
			break
		}
		if nodes > 0 && ef >= nodes {
			break
		}
		next := ef * 2
		if next <= ef {
			break
		}
		if nodes > 0 && next > nodes {
			next = nodes
		}
		if next <= ef {
			break
		}
		ef = next
	}
	beforeRescore := time.Now()
	ids, dists, err := h.computeLateInteraction(ctx, queryVectors, k, candidateSet)
	helpers.AnnotateSlowQueryLog(ctx, "multivector_rescore_took", time.Since(beforeRescore))
	return ids, dists, err
}

func (h *hnsw) vectorNodeDocID(id uint64) uint64 {
	if !h.compressed.Load() {
		docID, _ := h.cache.GetKeys(id)
		return docID
	}
	docID, _ := h.compressor.GetKeys(id)
	return docID
}

func (h *hnsw) computeLateInteraction(ctx context.Context, queryVectors [][]float32, k int, candidateSet map[uint64]struct{}) ([]uint64, []float32, error) {
	// Convert map to slice for stride-based index access across workers.
	ids := make([]uint64, 0, len(candidateSet))
	for docID := range candidateSet {
		ids = append(ids, docID)
	}

	useCache := !h.compressed.Load() && !h.muvera.Load()

	// Acquire a single consistent view for all disk reads to avoid per-candidate flushLock acquisitions.
	var view common.BucketView
	if !useCache {
		view = h.GetViewThunk()
		defer view.ReleaseView()
	}

	resultsQueue := priorityqueue.NewMax[any](k)
	mu := sync.Mutex{}
	addResult := func(id uint64, sim float32) {
		mu.Lock()
		defer mu.Unlock()
		resultsQueue.Insert(id, sim)
		if resultsQueue.Len() > k {
			resultsQueue.Pop()
		}
	}

	// Respect the per-query concurrency budget if the context carries one
	// (see entities/concurrency): under concurrent load the budget shrinks
	// the fan-out, without one we fall back to the full rescore concurrency.
	// The floor of 1 keeps a zero budget from silently skipping rescoring.
	workers := max(1, min(concurrency.BudgetFromCtx(ctx, h.rescoreConcurrency), h.rescoreConcurrency, len(ids)))

	eg := enterrors.NewErrorGroupWrapper(h.logger)
	for workerID := 0; workerID < workers; workerID++ {
		workerID := workerID
		eg.Go(func() error {
			var slice *common.VectorSlice
			if !useCache {
				slice = h.pools.tempVectors.Get(int(h.dims.Load()))
				defer h.pools.tempVectors.Put(slice)
			}

			for idPos := workerID; idPos < len(ids); idPos += workers {
				if err := ctx.Err(); err != nil {
					return fmt.Errorf("computeLateInteraction: %w", err)
				}
				docID := ids[idPos]
				var sim float32
				var err error
				if useCache {
					sim, err = h.computeScore(queryVectors, docID)
				} else {
					sim, err = h.computeScoreWithView(ctx, queryVectors, docID, slice, view)
				}
				if err != nil {
					h.logger.
						WithField("action", "computeLateInteraction").
						WithError(err).
						Warnf("could not compute score for docID %d", docID)
					continue
				}
				addResult(docID, sim)
			}
			return nil
		}, h.logger)
	}

	if err := eg.Wait(); err != nil {
		return nil, nil, err
	}

	distances := make([]float32, resultsQueue.Len())
	resultIDs := make([]uint64, resultsQueue.Len())
	i := len(resultIDs) - 1
	for resultsQueue.Len() > 0 {
		el := resultsQueue.Pop()
		resultIDs[i] = el.ID
		distances[i] = el.Dist
		i--
	}
	return resultIDs, distances, nil
}

func (h *hnsw) computeScore(searchVecs [][]float32, docID uint64) (float32, error) {
	h.RLock()
	vecIDs := h.docIDVectors[docID]
	h.RUnlock()
	var docVecs [][]float32
	if h.compressed.Load() {
		slice := h.pools.tempVectors.Get(int(h.dims.Load()))
		var err error
		docVecs, err = h.TempMultiVectorForIDThunk(context.Background(), docID, slice)
		if err != nil {
			return 0.0, errors.Wrap(err, "get vector for docID")
		}
		h.pools.tempVectors.Put(slice)
	} else {
		if !h.muvera.Load() {
			var errs []error
			docVecs, errs = h.multiVectorForID(context.Background(), vecIDs)
			for _, err := range errs {
				if err != nil {
					return 0.0, errors.Wrap(err, "get vector for docID")
				}
			}
		} else {
			var err error
			docVecs, err = h.cache.GetDoc(context.Background(), docID)
			if err != nil {
				return 0.0, errors.Wrap(err, "get muvera vector for docID")
			}
		}
	}

	similarity := float32(0.0)

	var distancer distancer.Distancer
	for _, searchVec := range searchVecs {
		maxSim := float32(math.MaxFloat32)
		distancer = h.multiDistancerProvider.New(searchVec)

		for _, docVec := range docVecs {
			dist, err := distancer.Distance(docVec)
			if err != nil {
				return 0.0, errors.Wrap(err, "calculate distance between candidate and query")
			}
			if dist < maxSim {
				maxSim = dist
			}
		}

		similarity += maxSim
	}

	return similarity, nil
}

func (h *hnsw) computeScoreWithView(ctx context.Context, searchVecs [][]float32, docID uint64, slice *common.VectorSlice, view common.BucketView) (float32, error) {
	docVecs, err := h.TempMultiVectorForIDWithViewThunk(ctx, docID, slice, view)
	if err != nil {
		return 0, errors.Wrap(err, "get vectors for docID")
	}

	similarity := float32(0.0)
	for _, searchVec := range searchVecs {
		maxSim := float32(math.MaxFloat32)
		dist := h.multiDistancerProvider.New(searchVec)
		for _, docVec := range docVecs {
			d, err := dist.Distance(docVec)
			if err != nil {
				return 0, errors.Wrap(err, "calculate distance")
			}
			if d < maxSim {
				maxSim = d
			}
		}
		similarity += maxSim
	}
	return similarity, nil
}

func (h *hnsw) QueryVectorDistancer(queryVector []float32) common.QueryVectorDistancer {
	queryVector = h.normalizeVec(queryVector)
	if h.compressed.Load() {
		dist, returnFn := h.compressor.NewDistancer(queryVector)
		f := func(nodeID uint64) (float32, error) {
			if int(nodeID) > len(h.nodes) {
				return -1, fmt.Errorf("node %v is larger than the cache size %v", nodeID, len(h.nodes))
			}

			return dist.DistanceToNode(nodeID)
		}
		return common.QueryVectorDistancer{DistanceFunc: f, CloseFunc: returnFn}

	} else {
		distancer := h.distancerProvider.New(queryVector)
		f := func(nodeID uint64) (float32, error) {
			if int(nodeID) > len(h.nodes) {
				return -1, fmt.Errorf("node %v is larger than the cache size %v", nodeID, len(h.nodes))
			}
			return h.distanceToFloatNode(distancer, nodeID)
		}
		return common.QueryVectorDistancer{DistanceFunc: f}
	}
}

func (h *hnsw) QueryMultiVectorDistancer(queryVector [][]float32) common.QueryVectorDistancer {
	queryVector = h.normalizeVecs(queryVector)
	f := func(docID uint64) (float32, error) {
		h.RLock()
		_, ok := h.docIDVectors[docID]
		h.RUnlock()
		if !ok {
			return -1, fmt.Errorf("docID %v is not in the vector index", docID)
		}
		return h.computeScore(queryVector, docID)
	}
	return common.QueryVectorDistancer{DistanceFunc: f}
}

// rescore re-ranks the best min(ef, max(k, rescoreLimit, ceil(k *
// rescoreFactor))) candidates of res with their uncompressed vectors and
// leaves the top k in res. Every candidate is one random read of the objects
// bucket, so scaling with k rather than ef is what keeps a large ef from
// turning the whole candidate list into disk reads.
func (h *hnsw) rescore(ctx context.Context, res *priorityqueue.Queue[any], k int, compressorDistancer compressionhelpers.CompressorDistancer) error {
	limit := h.rescorePolicy().Candidates(k)
	for res.Len() > limit {
		res.Pop()
	}
	ids := make([]uint64, res.Len())
	i := len(ids) - 1
	for res.Len() > 0 {
		res := res.Pop()
		ids[i] = res.ID
		i--
	}
	res.Reset()

	// Get a consistent view once for all vector lookups to reduce lock contention
	view := h.GetViewThunk()
	defer view.ReleaseView()

	mu := sync.Mutex{} // protect res
	addID := func(id uint64, dist float32) {
		mu.Lock()
		defer mu.Unlock()

		res.Insert(id, dist)
		if res.Len() > k {
			res.Pop()
		}
	}

	// Respect the per-query concurrency budget if the context carries one
	// (see entities/concurrency): under concurrent load the budget shrinks
	// the fan-out, without one we fall back to the full rescore concurrency.
	// The floor of 1 keeps a zero budget from silently skipping rescoring.
	workers := max(1, min(concurrency.BudgetFromCtx(ctx, h.rescoreConcurrency), h.rescoreConcurrency, len(ids)))

	eg := enterrors.NewErrorGroupWrapper(h.logger)
	for workerID := 0; workerID < workers; workerID++ {
		workerID := workerID

		eg.Go(func() error {
			for idPos := workerID; idPos < len(ids); idPos += workers {
				if err := ctx.Err(); err != nil {
					return fmt.Errorf("rescore: %w", err)
				}

				id := ids[idPos]
				dist, err := h.distanceFromBytesToFloatNodeWithView(ctx, compressorDistancer, id, view)
				if err == nil {
					addID(id, dist)
				} else {
					h.logger.
						WithField("action", "rescore").
						WithField("id", h.id).
						WithField("class", h.className).
						WithField("shard", h.shardName).
						Warnf("could not rescore node %d: %v", id, err)
				}
			}
			return nil
		}, h.logger)
	}

	if err := eg.Wait(); err != nil {
		return err
	}

	return nil
}

func newSearchByDistParams(maxLimit int64) *searchByDistParams {
	initialOffset := 0
	initialLimit := DefaultSearchByDistInitialLimit

	return &searchByDistParams{
		offset:             initialOffset,
		limit:              initialLimit,
		totalLimit:         initialOffset + initialLimit,
		maximumSearchLimit: maxLimit,
	}
}

const (
	// DefaultSearchByDistInitialLimit :
	// the initial limit of 100 here is an
	// arbitrary decision, and can be tuned
	// as needed
	DefaultSearchByDistInitialLimit = 100

	// DefaultSearchByDistLimitMultiplier :
	// the decision to increase the limit in
	// multiples of 10 here is an arbitrary
	// decision, and can be tuned as needed
	DefaultSearchByDistLimitMultiplier = 10
)

type searchByDistParams struct {
	offset             int
	limit              int
	totalLimit         int
	maximumSearchLimit int64
}

func (params *searchByDistParams) offsetCapacity(ids []uint64) int {
	var offsetCap int
	if params.offset < len(ids) {
		offsetCap = params.offset
	} else {
		offsetCap = len(ids)
	}

	return offsetCap
}

func (params *searchByDistParams) totalLimitCapacity(ids []uint64) int {
	var totalLimitCap int
	if params.totalLimit < len(ids) {
		totalLimitCap = params.totalLimit
	} else {
		totalLimitCap = len(ids)
	}

	return totalLimitCap
}

func (params *searchByDistParams) iterate() {
	params.offset = params.totalLimit
	params.limit *= DefaultSearchByDistLimitMultiplier
	params.totalLimit = params.offset + params.limit
}

func (params *searchByDistParams) maxLimitReached() bool {
	if params.maximumSearchLimit < 0 {
		return false
	}

	return int64(params.totalLimit) > params.maximumSearchLimit
}

func searchByVectorDistance[T dto.Embedding](ctx context.Context, vector T,
	targetDistance float32, maxLimit int64,
	allowList helpers.AllowList,
	searchByVector func(context.Context, T, int, helpers.AllowList) ([]uint64, []float32, error),
	logger logrus.FieldLogger,
) ([]uint64, []float32, error) {
	var (
		searchParams = newSearchByDistParams(maxLimit)

		resultIDs  []uint64
		resultDist []float32
	)

	recursiveSearch := func() (bool, error) {
		shouldContinue := false

		ids, dist, err := searchByVector(ctx, vector, searchParams.totalLimit, allowList)
		if err != nil {
			return false, errors.Wrap(err, "vector search")
		}

		// ensures the indexers aren't out of range
		offsetCap := searchParams.offsetCapacity(ids)
		totalLimitCap := searchParams.totalLimitCapacity(ids)

		ids, dist = ids[offsetCap:totalLimitCap], dist[offsetCap:totalLimitCap]

		if len(ids) == 0 {
			return false, nil
		}

		lastFound := dist[len(dist)-1]
		shouldContinue = lastFound <= targetDistance

		for i := range ids {
			if aboveThresh := dist[i] <= targetDistance; aboveThresh ||
				floatcomp.InDelta(float64(dist[i]), float64(targetDistance), 1e-6) {
				resultIDs = append(resultIDs, ids[i])
				resultDist = append(resultDist, dist[i])
			} else {
				// as soon as we encounter a certainty which
				// is below threshold, we can stop searching
				break
			}
		}

		return shouldContinue, nil
	}

	shouldContinue, err := recursiveSearch()
	if err != nil {
		return nil, nil, err
	}

	for shouldContinue {
		searchParams.iterate()
		if searchParams.maxLimitReached() {
			logger.
				WithField("action", "unlimited_vector_search").
				Warnf("maximum search limit of %d results has been reached",
					searchParams.maximumSearchLimit)
			break
		}

		shouldContinue, err = recursiveSearch()
		if err != nil {
			return nil, nil, err
		}
	}

	return resultIDs, resultDist, nil
}
