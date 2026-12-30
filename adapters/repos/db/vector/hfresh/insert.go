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
	"encoding/binary"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/multivector"
	"github.com/weaviate/weaviate/entities/vectorindex/compression"
)

func (h *HFresh) AddBatch(ctx context.Context, ids []uint64, vectors [][]float32) error {
	if len(ids) != len(vectors) {
		return errors.Errorf("ids and vectors sizes does not match")
	}
	if len(ids) == 0 {
		return errors.Errorf("insertBatch called with empty lists")
	}

	for i, id := range ids {
		err := ctx.Err()
		if err != nil {
			return err
		}

		err = h.Add(ctx, id, vectors[i])
		if err != nil {
			return err
		}
	}

	return nil
}

func (h *HFresh) Add(ctx context.Context, id uint64, vector []float32) error {
	if h.muvera.Load() {
		// A single vector inserted into a muvera index would initialize the
		// index with the token dimensionality instead of the FDE
		// dimensionality, corrupting every subsequent AddMulti.
		// AddMulti encodes documents into FDEs and inserts them via add.
		return errors.New("collection is configured as multi-vector: single vectors are not supported")
	}
	return h.add(ctx, id, vector)
}

// add inserts an already-encoded vector into the index. It is the shared
// implementation behind Add (plain single-vector indexes) and AddMulti
// (muvera-encoded FDEs).
func (h *HFresh) add(ctx context.Context, id uint64, vector []float32) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	start := time.Now()
	defer h.metrics.InsertVector(start)

	vector = h.normalizeVec(vector)

	err := h.initDimensions(vector)
	if err != nil {
		return err
	}

	var v Vector

	compressed := h.quantizer.CompressedBytes(h.quantizer.Encode(vector))
	v = NewVector(id, VectorVersion(1), compressed)

	targets, _, err := h.RNGSelect(vector, 0)
	if err != nil {
		return err
	}

	// if there are no postings found, ensure an initial posting is created
	if targets.Len() == 0 {
		targets, err = h.ensureInitialPosting(vector, compressed)
		if err != nil {
			return err
		}
	}

	for postingID := range targets.Iter() {
		added, err := h.append(ctx, v, postingID, false)
		if err != nil {
			return errors.Wrapf(err, "failed to append vector %d to posting %d", v.ID(), postingID)
		}
		if !added {
			err = h.taskQueue.EnqueueReassign(postingID, v.ID())
			if err != nil {
				return errors.Wrapf(err, "failed to enqueue reassign for vector %d after posting %d disappeared", v.ID(), postingID)
			}
		}
	}

	return nil
}

// initDimensions initializes dimension-dependent components (quantizer, distancer,
// posting sizes) on the first vector received. Uses a mutex+flag pattern instead of
// sync.Once so that initialization can be retried if it fails.
func (h *HFresh) initDimensions(vector []float32) error {
	h.initMu.Lock()
	defer h.initMu.Unlock()

	if h.initDone {
		return nil
	}

	size := uint32(len(vector))

	if err := h.setMaxPostingSize(size); err != nil {
		return err
	}
	if err := h.IndexMetadata.SetDimensions(size); err != nil {
		return errors.Wrap(err, "could not persist dimensions")
	}

	quantizer, err := compressionhelpers.NewBinaryRotationalQuantizer(int(size), 42, h.config.DistanceProvider)
	if err != nil {
		return errors.Wrap(err, "could not create quantizer")
	}
	h.quantizer = quantizer

	if err := h.persistQuantizationData(); err != nil {
		return errors.Wrap(err, "could not persist RQ data")
	}

	h.distancer = NewDistancer(h.quantizer, h.config.DistanceProvider)
	h.initDone = true
	atomic.StoreUint32(&h.dims, size)
	return nil
}

func (h *HFresh) normalizeVec(vec []float32) []float32 {
	if h.needsNormalization {
		// cosine-dot requires normalized vectors, as the dot product and cosine
		// similarity are only identical if the vector is normalized
		return distancer.Normalize(vec)
	}
	return vec
}

// normalizeVecInPlace is the allocation-free variant of normalizeVec for
// vectors living in pooled buffers that no one else can observe.
func (h *HFresh) normalizeVecInPlace(vec []float32) {
	if h.needsNormalization {
		distancer.NormalizeInPlace(vec)
	}
}

// ensureInitialPosting creates a new posting for vector v if the index is empty
func (h *HFresh) ensureInitialPosting(v []float32, compressed []byte) (*ResultSet, error) {
	h.initialPostingLock.Lock()
	defer h.initialPostingLock.Unlock()

	// check if a posting was created concurrently
	targets, _, err := h.RNGSelect(v, 0)
	if err != nil {
		return nil, err
	}

	// if no postings were found, create a new posting while holding the lock
	if targets.Len() == 0 {
		postingID, err := h.IDs.Next()
		if err != nil {
			return nil, err
		}
		if !h.Centroids.Built() {
			// restarts find the single posting by its fixed id; the sequence
			// still advanced, so no later posting takes it
			postingID = singlePostingID
		}
		// use the vector as the centroid and register it in the SPTAG
		err = h.Centroids.Insert(postingID, &Centroid{
			Uncompressed: v,
			Compressed:   compressed,
			Deleted:      false,
		})
		if err != nil {
			return nil, errors.Wrapf(err, "failed to upsert new centroid %d", postingID)
		}
		// return the new posting ID
		targets = NewResultSet(1)
		targets.data = append(targets.data, Result{ID: postingID, Distance: 0})
	}

	return targets, nil
}

// Append adds a vector to the specified posting.
// It returns true if the vector was successfully added, false if the posting no longer exists.
// It is called synchronously during imports but also asynchronously by reassign operations.
func (h *HFresh) append(ctx context.Context, vector Vector, centroidID uint64, reassigned bool) (bool, error) {
	h.postingLocks.Lock(centroidID)

	// check if the posting still exists
	if !h.Centroids.Exists(centroidID) {
		// the posting might have been deleted concurrently,
		// might happen if we are reassigning or inserting while
		// background maintenance deletes a posting.
		h.postingLocks.Unlock(centroidID)
		return false, nil
	}

	// append the new vector to the existing posting
	err := h.PostingStore.Append(ctx, centroidID, vector)
	if err != nil {
		h.postingLocks.Unlock(centroidID)
		return false, err
	}

	// update the posting membership and size caches
	single := !h.Centroids.Built()
	var count uint32
	if single {
		// an analyze would reread all of the single posting after every
		// append: it keeps no id list, and its size is persisted here
		count, err = h.PostingSizes.Increment(ctx, centroidID)
	} else {
		_, err = h.PostingMap.FastAddVectorID(ctx, centroidID, vector.ID())
		if err == nil {
			count = h.PostingSizes.FastIncrement(centroidID)
		}
	}
	if err != nil {
		h.postingLocks.Unlock(centroidID)
		return false, err
	}

	h.postingLocks.Unlock(centroidID)

	limit := h.splitLimit()
	if single && count <= limit {
		return true, nil
	}

	if !reassigned {
		if uint64(count) > uint64(limit)*5 {
			err = h.doSplit(ctx, centroidID, true)
			if err != nil {
				return false, err
			}

			return true, nil
		}

		// If the posting is too big, split it asynchronously.
		if count > limit {
			err = h.taskQueue.EnqueueSplit(centroidID)
			if err != nil {
				return false, err
			}

			return true, nil
		}

		// enqueue an analyze operation to persist the changes and update the posting map on disk
		err = h.taskQueue.EnqueueAnalyze(centroidID)
		if err != nil {
			return false, err
		}
		return true, nil
	}

	// If the posting is too big, we need to split it.
	// During an insert, we want to split asynchronously
	// however during a reassign, we want to split immediately.
	if count > limit {
		err = h.doSplit(ctx, centroidID, false)
	} else {
		// enqueue an analyze operation to persist the changes and update the posting map on disk
		err = h.taskQueue.EnqueueAnalyze(centroidID)
	}
	if err != nil {
		return false, err
	}

	return true, nil
}

// splitLimit is the size above which a posting is split. The single posting
// has its own limit, and its split creates the centroid graph.
func (h *HFresh) splitLimit() uint32 {
	if h.Centroids.Built() {
		return h.maxPostingSize
	}
	return max(h.bootstrapThreshold, h.maxPostingSize)
}

func (h *HFresh) AddMulti(ctx context.Context, docID uint64, vectors [][]float32) error {
	if !h.muvera.Load() {
		return ErrMuveraNotEnabled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(vectors) == 0 || len(vectors[0]) == 0 {
		return errors.New("multi-vector cannot be empty")
	}
	// checked before the once below, a rejected insert must not fix the dimensions of an empty index
	for i, v := range vectors[1:] {
		if len(v) != len(vectors[0]) {
			return fmt.Errorf("multi-vector has inconsistent dimensions: vector[0] has %d but vector[%d] has %d",
				len(vectors[0]), i+1, len(v))
		}
	}

	// the muvera encoding must operate on normalized tokens for cosine so
	// that the FDE dot product approximates the cosine-based MaxSim used
	// during rescoring
	vectors = h.normalizeMultiVec(vectors)

	// checked on every insert, the once below runs a single time
	if err := h.muveraEncoder.ConfigError(); err != nil {
		return err
	}

	var initErr error
	h.trackMuveraOnce.Do(func() {
		if err := h.muveraEncoder.InitEncoder(len(vectors[0])); err != nil {
			initErr = err
			return
		}
		capture := &muveraDataCapture{}
		if err := h.muveraEncoder.PersistMuvera(capture); err != nil {
			initErr = errors.Wrap(err, "persist muvera data")
			return
		}
		if err := h.IndexMetadata.SetMuveraData(capture.data); err != nil {
			initErr = errors.Wrap(err, "store muvera data in index metadata")
		}
	})
	if initErr != nil {
		return initErr
	}
	// a shorter token would panic the encoder, a longer one would be silently truncated
	if muveraDims := h.muveraEncoder.Dimensions(); len(vectors[0]) != muveraDims {
		return fmt.Errorf("new node has a multi-vector with dimension %d. "+
			"Existing nodes have dimensions %d", len(vectors[0]), muveraDims)
	}

	encoded := h.muveraEncoder.EncodeDoc(vectors)

	idBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(idBytes, docID)
	if err := h.store.Bucket(helpers.MuveraBucketName(h.id)).Put(idBytes, multivector.MuveraBytesFromFloat32(encoded)); err != nil {
		return errors.Wrap(err, "put muvera vector into bucket")
	}

	return h.add(ctx, docID, encoded)
}

func (h *HFresh) AddMultiBatch(ctx context.Context, docIDs []uint64, vectors [][][]float32) error {
	if !h.muvera.Load() {
		return ErrMuveraNotEnabled
	}
	if len(docIDs) != len(vectors) {
		return errors.Errorf("ids and vectors sizes do not match")
	}
	if len(docIDs) == 0 {
		return errors.Errorf("addMultiBatch called with empty lists")
	}

	for i, docID := range docIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := h.AddMulti(ctx, docID, vectors[i]); err != nil {
			return err
		}
	}

	return nil
}

func (h *HFresh) ValidateMultiBeforeInsert(vectors [][]float32) error {
	if !h.muvera.Load() {
		return errors.New("multi-vector not supported: muvera is not enabled")
	}
	if len(vectors) == 0 {
		return errors.New("multi-vector cannot be empty")
	}

	firstDim := len(vectors[0])
	if firstDim == 0 {
		// mirror AddMulti: [[]] and friends have no valid encoding
		return errors.New("multi-vector cannot be empty")
	}
	for i, v := range vectors[1:] {
		if len(v) != firstDim {
			return fmt.Errorf("multi-vector has inconsistent dimensions: vector[0] has %d but vector[%d] has %d",
				firstDim, i+1, len(v))
		}
	}

	if muveraDims := h.muveraEncoder.Dimensions(); muveraDims != 0 && firstDim != muveraDims {
		return fmt.Errorf("new node has a multi-vector with dimension %d. "+
			"Existing nodes have dimensions %d", firstDim, muveraDims)
	}

	return nil
}

// muveraDataCapture implements multivector.CommitLogger to capture muvera data
// so it can be stored in the index metadata store.
type muveraDataCapture struct {
	data *compression.MuveraData
}

func (m *muveraDataCapture) AddMuvera(data compression.MuveraData) error {
	m.data = &data
	return nil
}

func (h *HFresh) ValidateBeforeInsert(vector []float32) error {
	if h.muvera.Load() {
		// see Add: single vectors must never reach a muvera index
		return errors.New("collection is configured as multi-vector: single vectors are not supported")
	}

	dims := atomic.LoadUint32(&h.dims)
	if dims == 0 {
		return nil
	}

	if len(vector) != int(dims) {
		return fmt.Errorf("new node has a vector with length %v. "+
			"Existing nodes have vectors with length %v", len(vector), dims)
	}

	return nil
}
