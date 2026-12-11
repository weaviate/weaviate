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
	"iter"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/entities/concurrency"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/floatcomp"
)

const (
	// minimum max distance to use when pruning
	pruningMinMaxDistance = 0.1
	flatSearchCutoff      = 5_000
)

func (h *HFresh) SearchByVector(ctx context.Context, vector []float32, k int, allowList helpers.AllowList) ([]uint64, []float32, error) {
	vector = h.normalizeVec(vector)

	// this must run before any search path reads the quantizer or distancer,
	// including flatSearch, which uses the distancer
	_, quantizer := h.loadQuantizer()
	if quantizer == nil {
		return nil, nil, nil
	}

	if allowList != nil && allowList.Len() < flatSearchCutoff {
		return h.flatSearch(ctx, vector, k, allowList)
	}

	// rescoreLimit is a floor for the candidate depth, not a cap on results.
	// Atomic loads: UpdateUserConfig stores these fields concurrently.
	rescoreLimit := max(k, int(atomic.LoadUint32(&h.rescoreLimit)))
	queryDistancer := quantizer.NewDistancer(vector)

	var selectedCentroids []uint64
	var postings []Posting

	// If k is larger than the configured number of candidates, use k as the candidate number
	// to enlarge the search space.
	candidateCentroidNum := max(k, int(atomic.LoadUint32(&h.searchProbe)))

	nAllowList := allowList
	if allowList != nil {
		nAllowList = h.wrapAllowList(ctx, allowList)
		defer nAllowList.Close()
	}
	beforeCentroids := time.Now()
	centroids, err := h.Centroids.Search(vector, candidateCentroidNum, nAllowList)
	helpers.AnnotateSlowQueryLog(ctx, "hfresh_centroid_search_took", time.Since(beforeCentroids))
	if err != nil {
		return nil, nil, err
	}
	if len(centroids.data) == 0 {
		return nil, nil, nil
	}

	q := NewResultSet(rescoreLimit)

	// compute the max distance to filter out candidates that are too far away
	maxDist := centroids.data[0].Distance * h.config.MaxDistanceRatio

	// filter out candidates that are too far away or have no vectors
	selectedCentroids = make([]uint64, 0, candidateCentroidNum)
	for i := 0; i < len(centroids.data) && len(selectedCentroids) < candidateCentroidNum; i++ {
		if maxDist > pruningMinMaxDistance && centroids.data[i].Distance > maxDist {
			continue
		}
		count, err := h.PostingSizes.Get(ctx, centroids.data[i].ID)
		if err != nil {
			return nil, nil, err
		}
		if count == 0 {
			continue
		}

		selectedCentroids = append(selectedCentroids, centroids.data[i].ID)
	}

	// read all the selected postings
	beforeRead := time.Now()
	postings, err = h.PostingStore.MultiGet(ctx, selectedCentroids)
	helpers.AnnotateSlowQueryLog(ctx, "hfresh_posting_read_took", time.Since(beforeRead))
	if err != nil {
		return nil, nil, err
	}

	visited := h.visitedPool.Borrow()
	defer h.visitedPool.Return(visited)

	var decompressBuf []uint64

	beforeScan := time.Now()
	for i, p := range postings {
		if p == nil { // posting nil if not found
			continue
		}

		// keep track of the posting size
		postingSize := len(p)

		for _, v := range p {
			id := v.ID()
			// skip deleted vectors
			deleted, err := h.VersionMap.IsDeleted(context.Background(), id)
			if err != nil {
				return nil, nil, errors.Wrapf(err, "failed to check if vector %d is deleted", id)
			}
			if deleted {
				postingSize--
				continue
			}

			// skip duplicates
			if visited.CheckAndVisit(id) {
				continue
			}

			// skip vectors that are not in the allow list
			if allowList != nil && !allowList.Contains(id) {
				continue
			}

			decompressBuf = quantizer.FromCompressedBytesInto(v.Data(), decompressBuf)
			dist, err := queryDistancer.Distance(decompressBuf)
			if err != nil {
				return nil, nil, errors.Wrapf(err, "failed to compute distance for vector %d", id)
			}

			q.Insert(id, dist)
		}

		// if the posting size is lower than the configured minimum,
		// enqueue a merge operation
		if postingSize < int(h.minPostingSize) {
			err = h.taskQueue.EnqueueMerge(selectedCentroids[i])
			if err != nil {
				return nil, nil, errors.Wrapf(err, "failed to enqueue merge for posting %d", selectedCentroids[i])
			}
		}
	}
	helpers.AnnotateSlowQueryLog(ctx, "hfresh_posting_scan_took", time.Since(beforeScan))

	beforeRescore := time.Now()
	candidates := make([]uint64, 0, q.Len())
	for id := range q.Iter() {
		candidates = append(candidates, id)
	}

	// Budget-aware fan-out: the context budget caps the worker count under
	// concurrent load; without one we default to 2*GOMAXPROCS (IO-bound).
	workers := concurrency.NumWorkers(ctx, len(candidates), concurrency.GOMAXPROCSx2)

	// One bucket view shared by all workers avoids a lock acquisition per
	// candidate; pooled buffers avoid allocating per fetched vector.
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	view, releaseView, err := h.objectsBucketView()
	if err != nil {
		return nil, nil, err
	}
	defer releaseView()

	// Workers compute distances in parallel; results are inserted after,
	// in candidate order, so ties resolve the same way on every run.
	candidateDists := make([]float32, len(candidates))
	skipped := make([]bool, len(candidates))

	eg := enterrors.NewErrorGroupWrapper(h.logger)
	for workerID := range workers {
		eg.Go(func() error {
			slice := h.tempVectors.Get(int(atomic.LoadUint32(&h.dims)))
			defer h.tempVectors.Put(slice)

			for pos := workerID; pos < len(candidates); pos += workers {
				if err := ctx.Err(); err != nil {
					return err
				}
				vec, err := h.fetchNormalizedVector(ctx, candidates[pos], slice, view)
				if err != nil {
					// The object may have been deleted between the posting scan
					// and the rescore step (race condition). Skip stale entries
					// gracefully.
					var notFound storobj.ErrNotFound
					if errors.As(err, &notFound) {
						skipped[pos] = true
						continue
					}
					return err
				}
				dist, err := h.distancer.distancer.SingleDist(vector, vec)
				if err != nil {
					return err
				}
				candidateDists[pos] = dist
			}
			return nil
		})
	}
	err = eg.Wait()
	helpers.AnnotateSlowQueryLog(ctx, "hfresh_rescore_took", time.Since(beforeRescore))
	if err != nil {
		return nil, nil, err
	}

	rescored := NewResultSet(k)
	for pos, id := range candidates {
		if skipped[pos] {
			continue
		}
		rescored.Insert(id, candidateDists[pos])
	}

	ids := make([]uint64, rescored.Len())
	dists := make([]float32, rescored.Len())
	i := 0
	for id, dist := range rescored.Iter() {
		ids[i] = id
		dists[i] = dist
		i++
	}

	return ids, dists, nil
}

// objectsBucketView returns a consistent view of the objects bucket, valid
// until the returned release is called.
//
// The objects bucket belongs to the shard, not to this index, and a shard
// teardown deregisters it while queries are still in flight — Store.Bucket
// then returns nil by design. Dereferencing that nil to take a view crashes
// the node, so a missing bucket is reported as [lsmkv.ErrBucketNotFound] and
// the query fails on its own. The bucket is pinned for the life of the view:
// the view refcounts segments against compaction, but only a pin holds off
// the teardown that frees them.
func (h *HFresh) objectsBucketView() (common.BucketView, func(), error) {
	bucket, releaseBucket, err := newBucketRef(h.store, helpers.ObjectsBucketLSM).acquire()
	if err != nil {
		return nil, nil, err
	}

	view := bucket.GetConsistentView()
	return view, func() {
		view.ReleaseView()
		releaseBucket()
	}, nil
}

// fetchNormalizedVector reads the full vector for id into the pooled slice
// through the shared bucket view, normalized for the index distance. The
// read is allocation-free.
func (h *HFresh) fetchNormalizedVector(ctx context.Context, id uint64, slice *common.VectorSlice, view common.BucketView) ([]float32, error) {
	vec, err := h.tempVectorForIDThunk(ctx, id, slice, view)
	if err != nil {
		return nil, err
	}
	// safe in place: vec lives in the pooled slice owned by this caller
	h.normalizeVecInPlace(vec)
	return vec, nil
}

func (h *HFresh) SearchByVectorDistance(
	ctx context.Context,
	vector []float32,
	targetDistance float32,
	maxLimit int64,
	allow helpers.AllowList,
) ([]uint64, []float32, error) {
	searchParams := common.NewSearchByDistParams(0, common.DefaultSearchByDistInitialLimit, common.DefaultSearchByDistInitialLimit, maxLimit)
	var resultIDs []uint64
	var resultDist []float32

	recursiveSearch := func() (bool, error) {
		totalLimit := searchParams.TotalLimit()
		ids, dist, err := h.SearchByVector(ctx, vector, totalLimit, allow)
		if err != nil {
			return false, errors.Wrap(err, "vector search")
		}

		// if there is less results than given limit search can be stopped
		shouldContinue := len(ids) >= totalLimit

		// ensures the indexes aren't out of range
		offsetCap := searchParams.OffsetCapacity(ids)
		totalLimitCap := searchParams.TotalLimitCapacity(ids)

		if offsetCap == totalLimitCap {
			return false, nil
		}

		ids, dist = ids[offsetCap:totalLimitCap], dist[offsetCap:totalLimitCap]
		for i := range ids {
			if aboveThresh := dist[i] <= targetDistance; aboveThresh ||
				floatcomp.InDelta(float64(dist[i]), float64(targetDistance), 1e-6) {
				resultIDs = append(resultIDs, ids[i])
				resultDist = append(resultDist, dist[i])
			} else {
				// as soon as we encounter a certainty which
				// is below threshold, we can stop searching
				shouldContinue = false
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
		searchParams.Iterate()
		if searchParams.MaxLimitReached() {
			h.logger.
				WithField("action", "unlimited_vector_search").
				Warnf("maximum search limit of %d results has been reached",
					searchParams.MaximumSearchLimit())
			break
		}

		err = ctx.Err()
		if err != nil {
			return nil, nil, err
		}

		shouldContinue, err = recursiveSearch()
		if err != nil {
			return nil, nil, err
		}
	}

	return resultIDs, resultDist, nil
}

type Result struct {
	ID       uint64
	Distance float32
}

// ResultSet maintains the k smallest elements by distance in a sorted array.
// It creates a fixed-size array of length k and inserts new elements in sorted order.
// It performs about 3x faster than the priority queue approach, as it avoids
// the overhead of heap operations and memory allocations.
type ResultSet struct {
	data []Result
	k    int
}

func NewResultSet(k int) *ResultSet {
	return &ResultSet{
		data: make([]Result, 0, k),
		k:    k,
	}
}

// Insert adds a new element, maintaining only k smallest elements by distance
func (ks *ResultSet) Insert(id uint64, dist float32) {
	item := Result{ID: id, Distance: dist}

	// If array isn't full yet, just insert in sorted position
	if len(ks.data) < ks.k {
		pos := ks.searchByDistance(dist)
		ks.data = append(ks.data, Result{})
		copy(ks.data[pos+1:], ks.data[pos:])
		ks.data[pos] = item
		return
	}

	// If array is full, only insert if distance is smaller than max (last element)
	if dist < ks.data[ks.k-1].Distance {
		pos := ks.searchByDistance(dist)
		// Shift elements to the right and insert
		copy(ks.data[pos+1:], ks.data[pos:ks.k-1])
		ks.data[pos] = item
	}
}

// searchByDistance finds the insertion position for a given distance
func (ks *ResultSet) searchByDistance(dist float32) int {
	left, right := 0, len(ks.data)
	for left < right {
		mid := (left + right) / 2
		if ks.data[mid].Distance < dist {
			left = mid + 1
		} else {
			right = mid
		}
	}
	return left
}

func (ks *ResultSet) Len() int {
	return len(ks.data)
}

func (ks *ResultSet) Iter() iter.Seq2[uint64, float32] {
	return func(yield func(uint64, float32) bool) {
		for _, item := range ks.data {
			if !yield(item.ID, item.Distance) {
				break
			}
		}
	}
}

func (ks *ResultSet) Reset(k int) {
	ks.data = ks.data[:0]
	if cap(ks.data) < k {
		ks.data = make([]Result, 0, k)
	}
	ks.k = k
}
