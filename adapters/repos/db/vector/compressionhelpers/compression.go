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

package compressionhelpers

import (
	"context"
	"encoding/binary"
	stderrors "errors"
	"fmt"
	"runtime"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/cache"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex/compression"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/memwatch"
)

const (
	// MaxValidID is the maximum valid ID threshold to detect erroneous IDs
	// that might be caused by mixing little and big endian formats.
	// IDs larger than this value (100 trillion) are considered errors and skipped.
	MaxValidID = 1e14
)

type CompressorDistancer interface {
	BatchCompressorDistancer
	DistanceToNode(id uint64) (float32, error)
	DistanceToFloat(vec []float32) (float32, error)
}

// BatchCompressorDistancer computes distances from the (implicit) query to a
// batch of stored codes, fetching each code once and overlapping prefetch
// hints with the distance kernels.
//
// Concurrency contract: DistancesToNodes reuses a scratch buffer owned by the
// distancer and is therefore NOT safe for concurrent use — it must only be
// called by the single search goroutine that owns the distancer.
type BatchCompressorDistancer interface {
	DistancesToNodes(ids []uint64, dists []float32) []error
}

type ReturnDistancerFn func()

type CommitLogger interface {
	AddPQCompression(compression.PQData) error
	AddSQCompression(compression.SQData) error
	AddRQCompression(compression.RQData) error
	AddBRQCompression(compression.BRQData) error
}

type CompressionStats interface {
	CompressionType() string
	CompressionRatio(dimensions int) float64
}

type VectorCompressor interface {
	Drop() error
	GrowCache(size uint64)
	SetCacheMaxSize(size int64)
	GetCacheMaxSize() int64
	Delete(ctx context.Context, id uint64)
	Preload(id uint64, vector []float32)
	PreloadMulti(docID uint64, ids []uint64, vecs [][]float32)
	PreloadPassage(id uint64, docID uint64, relativeID uint64, vec []float32)
	GetKeys(id uint64) (uint64, uint64)
	SetKeys(id uint64, docID uint64, relativeID uint64)
	Prefetch(id uint64)
	CountVectors() int64
	MaxVectorID() uint64
	Len() int32
	PrefillCache(ctx context.Context)
	PrefillMultiCache(ctx context.Context, docIDVectors map[uint64][]uint64)

	DistanceBetweenCompressedVectorsFromIDs(ctx context.Context, x, y uint64) (float32, error)
	NewDistancer(vector []float32) (CompressorDistancer, ReturnDistancerFn)
	NewDistancerFromID(id uint64) (CompressorDistancer, error)
	NewBag() CompressionDistanceBag

	PersistCompression(CommitLogger)
	Stats() CompressionStats
	Get(id uint64) ([]float32, error)
	GetCompressed(id uint64) (any, error)
}

type quantizedVectorsCompressor[T byte | uint64] struct {
	cache             cache.Cache[T]
	compressedStore   *lsmkv.Store
	quantizer         quantizer[T]
	storeId           func([]byte, uint64)
	loadId            func([]byte) uint64
	logger            logrus.FieldLogger
	bucketName        string
	makeBucketOptions lsmkv.MakeBucketOptions
	vectorForID       common.VectorForID[float32]
}

func (compressor *quantizedVectorsCompressor[T]) Get(id uint64) ([]float32, error) {
	compressed, err := compressor.cache.Get(context.Background(), id)
	if err != nil {
		return nil, err
	}
	return compressor.quantizer.Decode(compressed), nil
}

func (compressor *quantizedVectorsCompressor[T]) GetCompressed(id uint64) (any, error) {
	return compressor.cache.Get(context.Background(), id)
}

func (compressor *quantizedVectorsCompressor[T]) Drop() error {
	compressor.cache.Drop()
	return nil
}

func (compressor *quantizedVectorsCompressor[T]) GrowCache(size uint64) {
	compressor.cache.Grow(size)
}

func (compressor *quantizedVectorsCompressor[T]) SetCacheMaxSize(size int64) {
	compressor.cache.UpdateMaxSize(size)
}

func (compressor *quantizedVectorsCompressor[T]) CountVectors() int64 {
	return compressor.cache.CountVectors()
}

func (compressor *quantizedVectorsCompressor[T]) MaxVectorID() uint64 {
	return uint64(compressor.cache.Len())
}

func (compressor *quantizedVectorsCompressor[T]) GetCacheMaxSize() int64 {
	return compressor.cache.CopyMaxSize()
}

func (compressor *quantizedVectorsCompressor[T]) Len() int32 {
	return compressor.cache.Len()
}

// compressedBucket is nil mid-teardown (Store.Shutdown clears the registry
// before draining, and async compress/prefill goroutines can outlive the
// shard); callers treat nil as "shard is gone, skip".
func (compressor *quantizedVectorsCompressor[T]) compressedBucket() *lsmkv.Bucket {
	return compressor.compressedStore.Bucket(compressor.bucketName)
}

func (compressor *quantizedVectorsCompressor[T]) Delete(ctx context.Context, id uint64) {
	compressor.cache.Delete(ctx, id)
	idBytes := make([]byte, 8)
	compressor.storeId(idBytes, id)
	bucket := compressor.compressedBucket()
	if bucket == nil {
		return
	}
	if err := bucket.Delete(idBytes); err != nil {
		compressor.logger.WithFields(logrus.Fields{
			"action": "compressor_delete",
			"id":     id,
		}).WithError(err).
			Warnf("cannot delete vector from compressed cache")
	}
}

func (compressor *quantizedVectorsCompressor[T]) Preload(id uint64, vector []float32) {
	compressedVector := compressor.quantizer.Encode(vector)
	idBytes := make([]byte, 8)
	compressor.storeId(idBytes, id)
	bucket := compressor.compressedBucket()
	if bucket == nil {
		return
	}
	bucket.Put(idBytes, compressor.quantizer.CompressedBytes(compressedVector))
	compressor.cache.Grow(id)
	compressor.cache.Preload(id, compressedVector)
}

func (compressor *quantizedVectorsCompressor[T]) PreloadMulti(docID uint64, ids []uint64, vecs [][]float32) {
	compressedVectors := make([][]T, len(vecs))
	for i, vector := range vecs {
		compressedVectors[i] = compressor.quantizer.Encode(vector)
	}
	bucket := compressor.compressedBucket()
	if bucket == nil {
		return
	}
	maxID := ids[0]
	for i, id := range ids {
		idBytes := make([]byte, 8)
		compressor.storeId(idBytes, id)
		bucket.Put(idBytes, compressor.quantizer.CompressedBytes(compressedVectors[i]))
		if id > maxID {
			maxID = id
		}
	}
	compressor.cache.Grow(maxID)
	compressor.cache.PreloadMulti(docID, ids, compressedVectors)
}

func (compressor *quantizedVectorsCompressor[T]) PreloadPassage(id, docID, relativeID uint64, vec []float32) {
	compressedVector := compressor.quantizer.Encode(vec)
	idBytes := make([]byte, 8)
	compressor.storeId(idBytes, id)
	bucket := compressor.compressedBucket()
	if bucket == nil {
		return
	}
	bucket.Put(idBytes, compressor.quantizer.CompressedBytes(compressedVector))
	compressor.cache.Grow(id)
	compressor.cache.PreloadPassage(id, docID, relativeID, compressedVector)
}

func (compressor *quantizedVectorsCompressor[T]) GetKeys(id uint64) (uint64, uint64) {
	return compressor.cache.GetKeys(id)
}

func (compressor *quantizedVectorsCompressor[T]) SetKeys(id, docID, relativeID uint64) {
	compressor.cache.SetKeys(id, docID, relativeID)
}

func (compressor *quantizedVectorsCompressor[T]) Prefetch(id uint64) {
	compressor.cache.Prefetch(id)
}

func (compressor *quantizedVectorsCompressor[T]) Stats() CompressionStats {
	return compressor.quantizer.Stats()
}

func (compressor *quantizedVectorsCompressor[T]) DistanceBetweenCompressedVectors(x, y []T) (float32, error) {
	return compressor.quantizer.DistanceBetweenCompressedVectors(x, y)
}

func (compressor *quantizedVectorsCompressor[T]) compressedVectorFromID(ctx context.Context, id uint64) ([]T, error) {
	compressedVector, err := compressor.cache.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if len(compressedVector) == 0 {
		return nil, fmt.Errorf("got a nil or zero-length vector at docID %d", id)
	}
	return compressedVector, nil
}

func (compressor *quantizedVectorsCompressor[T]) DistanceBetweenCompressedVectorsFromIDs(ctx context.Context, id1, id2 uint64) (float32, error) {
	compressedVector1, err := compressor.compressedVectorFromID(ctx, id1)
	if err != nil {
		return 0, err
	}

	compressedVector2, err := compressor.compressedVectorFromID(ctx, id2)
	if err != nil {
		return 0, err
	}

	dist, err := compressor.DistanceBetweenCompressedVectors(compressedVector1, compressedVector2)
	return dist, err
}

func (compressor *quantizedVectorsCompressor[T]) getCompressedVectorForID(ctx context.Context, id uint64) ([]T, error) {
	idBytes := make([]byte, 8)
	compressor.storeId(idBytes, id)
	bucket := compressor.compressedBucket()
	if bucket == nil {
		return nil, lsmkv.ErrAlreadyClosed
	}
	compressedVector, err := bucket.Get(idBytes)
	if err != nil {
		return nil, errors.Wrap(err, "Getting vector for id")
	}
	if len(compressedVector) == 0 {
		if compressor.vectorForID != nil {
			return compressor.recoverCompressedVector(ctx, id, idBytes, bucket)
		}
		return nil, storobj.NewErrNotFoundf(id, "getCompressedVectorForID")
	}

	return compressor.quantizer.FromCompressedBytes(compressedVector), nil
}

// recoverCompressedVector fetches the raw vector, encodes it, and persists
// it to the compressed bucket so future reads don't need recovery.
// Write-back is a cache-fill optimization: if the bucket is read-only (e.g.
// shard temporarily READONLY during UpdateVectorIndexConfigs, resource
// pressure, or backup), the persist is skipped and the encoded vector is
// returned. A future read will re-encode if the bucket is still empty for
// this id, which is acceptable for this rare path.
func (compressor *quantizedVectorsCompressor[T]) recoverCompressedVector(
	ctx context.Context, id uint64, idBytes []byte, bucket *lsmkv.Bucket,
) ([]T, error) {
	rawVec, err := compressor.vectorForID(ctx, id)
	if err != nil {
		return nil, err
	}
	if len(rawVec) == 0 {
		return nil, storobj.NewErrNotFoundf(id, "recoverCompressedVector: empty raw vector")
	}
	compressed := compressor.quantizer.Encode(rawVec)
	if err := bucket.Put(idBytes, compressor.quantizer.CompressedBytes(compressed)); err != nil {
		if stderrors.Is(err, storagestate.ErrStatusReadOnly) {
			compressor.logger.WithFields(logrus.Fields{
				"action":            "recover_compressed_vector",
				"compressed_bucket": compressor.bucketName,
				"id":                id,
			}).Debugf("skip write-back to compressed bucket: store is read-only: %v", err)
			return compressed, nil
		}
		return nil, errors.Wrap(err, "recoverCompressedVector: persisting recovered vector")
	}
	return compressed, nil
}

func (compressor *quantizedVectorsCompressor[T]) NewDistancer(vector []float32) (CompressorDistancer, ReturnDistancerFn) {
	d := &quantizedCompressorDistancer[T]{
		compressor: compressor,
		distancer:  compressor.quantizer.NewQuantizerDistancer(vector),
	}
	return d, func() {
		compressor.returnDistancer(d)
	}
}

func (compressor *quantizedVectorsCompressor[T]) NewDistancerFromID(id uint64) (CompressorDistancer, error) {
	compressedVector, err := compressor.compressedVectorFromID(context.Background(), id)
	if err != nil {
		return nil, err
	}
	if compressedVector == nil {
		return nil, storobj.ErrNotFound{
			DocID: id,
		}
	}
	d := &quantizedCompressorDistancer[T]{
		compressor: compressor,
		distancer:  compressor.quantizer.NewCompressedQuantizerDistancer(compressedVector),
	}
	return d, nil
}

func (compressor *quantizedVectorsCompressor[T]) returnDistancer(distancer CompressorDistancer) {
	dst := distancer.(*quantizedCompressorDistancer[T]).distancer
	if dst == nil {
		return
	}
	compressor.quantizer.ReturnQuantizerDistancer(dst)
}

func (compressor *quantizedVectorsCompressor[T]) NewBag() CompressionDistanceBag {
	return &quantizedDistanceBag[T]{
		compressor: compressor,
		elements:   make(map[uint64][]T),
	}
}

func (compressor *quantizedVectorsCompressor[T]) initCompressedStore() error {
	err := compressor.compressedStore.CreateOrLoadBucket(
		context.Background(),
		compressor.bucketName,
		compressor.makeBucketOptions(lsmkv.StrategyReplace)...,
	)
	if err != nil {
		compressor.logger.WithField("action", "initCompressedStore").
			WithError(err).Error("Create or load bucket (compressed vectors store)")
		return errors.Wrapf(err, "Create or load bucket (compressed vectors store)")
	}
	return nil
}

func (compressor *quantizedVectorsCompressor[T]) PrefillCache(ctx context.Context) {
	before := time.Now()

	// The idea here is to first read everything from disk in one go, then grow
	// the cache just once before inserting all vectors. A previous iteration
	// would grow the cache as part of the cursor loop and this ended up making
	// up 75% of the CPU time needed. This new implementation with two loops is
	// much more efficient and only ever-so-slightly more memory-consuming (about
	// one additional struct per vector while loading. Should be negligible)

	parallel := 2 * runtime.GOMAXPROCS(0)
	maxID := uint64(0)
	vecs := make([]VecAndID[T], 0, 10_000)

	bucket := compressor.compressedBucket()
	if bucket == nil {
		return
	}
	it := NewParallelIterator(bucket,
		parallel, compressor.loadId, compressor.quantizer.FromCompressedBytesWithSubsliceBuffer,
		compressor.logger, WithExpectedCompressedLength(compressor.expectedCompressedLen()))
	vecsCh, abortedCh := it.IterateAll(ctx)

	for vectors := range vecsCh {
		for _, v := range vectors {
			// if we mix little and big endian IDs by mistake, we might get a very large
			// maxID which would cause us to allocate a huge cache.
			// In that case, we consider that anything larger than one hundred trillion is an error
			// and should be skipped.
			if v.Id > MaxValidID {
				continue
			}

			vecs = append(vecs, v)
		}
	}
	if <-abortedCh {
		compressor.logger.WithFields(logrus.Fields{
			"action": "hnsw_compressed_vector_cache_prefill",
			"took":   time.Since(before),
		}).Warn("prefilled compressed vector cache aborted")
		return
	}

	for i := range vecs {
		if vecs[i].Id > maxID {
			maxID = vecs[i].Id
		}
	}

	compressor.cache.Grow(maxID)

	for _, vec := range vecs {
		compressor.cache.Preload(vec.Id, vec.Vec)
	}
	if summarizer, ok := compressor.cache.(cache.PreloadSummarizer); ok {
		summarizer.FlushPreloadSummary()
	}

	took := time.Since(before)
	compressor.logger.WithFields(logrus.Fields{
		"action": "hnsw_compressed_vector_cache_prefill",
		"count":  len(vecs),
		"maxID":  maxID,
		"took":   took,
	}).Info("prefilled compressed vector cache")
}

func (compressor *quantizedVectorsCompressor[T]) PrefillMultiCache(ctx context.Context, docIDVectors map[uint64][]uint64) {
	before := time.Now()

	parallel := 2 * runtime.GOMAXPROCS(0)
	maxID := uint64(0)
	vecs := make([]VecAndID[T], 0, 10_000)

	bucket := compressor.compressedBucket()
	if bucket == nil {
		return
	}
	it := NewParallelIterator(bucket,
		parallel, compressor.loadId, compressor.quantizer.FromCompressedBytesWithSubsliceBuffer,
		compressor.logger, WithExpectedCompressedLength(compressor.expectedCompressedLen()))
	vecsCh, abortedCh := it.IterateAll(ctx)

	for vectors := range vecsCh {
		for _, v := range vectors {
			// if we mix little and big endian IDs by mistake, we might get a very large
			// maxID which would cause us to allocate a huge cache.
			// In that case, we consider that anything larger than one hundred trillion is an error
			// and should be skipped.
			if v.Id > MaxValidID {
				continue
			}

			vecs = append(vecs, v)
		}
	}
	if <-abortedCh {
		compressor.logger.WithFields(logrus.Fields{
			"action": "hnsw_compressed_vector_cache_prefill",
			"took":   time.Since(before),
		}).Warn("prefilled compressed vector cache for multivector aborted")
		return
	}

	for i := range vecs {
		if vecs[i].Id > maxID {
			maxID = vecs[i].Id
		}
	}

	compressor.cache.Grow(maxID)

	nodeIDMappings := make(map[uint64]cache.CacheKeys, len(vecs))
	for docID := range docIDVectors {
		for relativeID, id := range docIDVectors[docID] {
			nodeIDMappings[id] = cache.CacheKeys{
				DocID:      docID,
				RelativeID: uint64(relativeID),
			}
		}
	}
	for _, vec := range vecs {
		docID := nodeIDMappings[vec.Id].DocID
		relativeID := nodeIDMappings[vec.Id].RelativeID
		compressor.cache.PreloadPassage(vec.Id, docID, relativeID, vec.Vec)
	}

	took := time.Since(before)
	compressor.logger.WithFields(logrus.Fields{
		"action": "hnsw_compressed_vector_cache_prefill",
		"count":  len(vecs),
		"maxID":  maxID,
		"took":   took,
	}).Info("prefilled compressed vector cache for multivector")
}

func (compressor *quantizedVectorsCompressor[T]) PersistCompression(logger CommitLogger) {
	compressor.quantizer.PersistCompression(logger)
}

func NewHNSWPQCompressor(
	cfg hnsw.PQConfig,
	distance distancer.Provider,
	dimensions int,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	data [][]float32,
	store *lsmkv.Store,
	makeBucketOptions lsmkv.MakeBucketOptions,
	allocChecker memwatch.AllocChecker,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer, err := NewProductQuantizer(cfg, distance, dimensions, logger)
	if err != nil {
		return nil, err
	}
	pqVectorsCompressor := &quantizedVectorsCompressor[byte]{
		quantizer:         quantizer,
		compressedStore:   store,
		storeId:           binary.LittleEndian.PutUint64,
		loadId:            binary.LittleEndian.Uint64,
		logger:            logger,
		bucketName:        bucketName,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := pqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	pqVectorsCompressor.cache = cache.NewShardedByteLockCache(
		pqVectorsCompressor.getCompressedVectorForID, vectorCacheMaxObjects, 1, logger,
		0, allocChecker)
	pqVectorsCompressor.cache.Grow(uint64(len(data)))
	err = quantizer.Fit(data)
	if err != nil {
		return nil, err
	}
	return pqVectorsCompressor, nil
}

func RestoreHNSWPQCompressor(
	cfg hnsw.PQConfig,
	distance distancer.Provider,
	dimensions int,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	encoders []compression.PQSegmentEncoder,
	store *lsmkv.Store,
	makeBucketOptions lsmkv.MakeBucketOptions,
	allocChecker memwatch.AllocChecker,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer, err := NewProductQuantizerWithEncoders(cfg, distance, dimensions, encoders, logger)
	if err != nil {
		return nil, err
	}
	pqVectorsCompressor := &quantizedVectorsCompressor[byte]{
		quantizer:         quantizer,
		compressedStore:   store,
		storeId:           binary.LittleEndian.PutUint64,
		loadId:            binary.LittleEndian.Uint64,
		logger:            logger,
		bucketName:        bucketName,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := pqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	pqVectorsCompressor.cache = cache.NewShardedByteLockCache(
		pqVectorsCompressor.getCompressedVectorForID, vectorCacheMaxObjects, 1, logger, 0,
		allocChecker)
	return pqVectorsCompressor, nil
}

func NewHNSWPQMultiCompressor(
	cfg hnsw.PQConfig,
	distance distancer.Provider,
	dimensions int,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	data [][]float32,
	store *lsmkv.Store,
	makeBucketOptions lsmkv.MakeBucketOptions,
	allocChecker memwatch.AllocChecker,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer, err := NewProductQuantizer(cfg, distance, dimensions, logger)
	if err != nil {
		return nil, err
	}
	pqVectorsCompressor := &quantizedVectorsCompressor[byte]{
		quantizer:         quantizer,
		compressedStore:   store,
		storeId:           binary.LittleEndian.PutUint64,
		loadId:            binary.LittleEndian.Uint64,
		logger:            logger,
		bucketName:        bucketName,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := pqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	pqVectorsCompressor.cache = cache.NewShardedMultiByteLockCache(
		pqVectorsCompressor.getCompressedVectorForID, vectorCacheMaxObjects, logger,
		0, allocChecker)
	pqVectorsCompressor.cache.Grow(uint64(len(data)))
	err = quantizer.Fit(data)
	if err != nil {
		return nil, err
	}
	return pqVectorsCompressor, nil
}

func RestoreHNSWPQMultiCompressor(
	cfg hnsw.PQConfig,
	distance distancer.Provider,
	dimensions int,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	encoders []compression.PQSegmentEncoder,
	store *lsmkv.Store,
	makeBucketOptions lsmkv.MakeBucketOptions,
	allocChecker memwatch.AllocChecker,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer, err := NewProductQuantizerWithEncoders(cfg, distance, dimensions, encoders, logger)
	if err != nil {
		return nil, err
	}
	pqVectorsCompressor := &quantizedVectorsCompressor[byte]{
		quantizer:         quantizer,
		compressedStore:   store,
		storeId:           binary.LittleEndian.PutUint64,
		loadId:            binary.LittleEndian.Uint64,
		logger:            logger,
		bucketName:        bucketName,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := pqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	pqVectorsCompressor.cache = cache.NewShardedMultiByteLockCache(
		pqVectorsCompressor.getCompressedVectorForID, vectorCacheMaxObjects, logger, 0,
		allocChecker)
	return pqVectorsCompressor, nil
}

func NewBQCompressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	store *lsmkv.Store,
	makeBucketOptions lsmkv.MakeBucketOptions,
	allocChecker memwatch.AllocChecker,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer := NewBinaryQuantizer(distance)
	bqVectorsCompressor := &quantizedVectorsCompressor[uint64]{
		quantizer:         &quantizer,
		compressedStore:   store,
		storeId:           binary.BigEndian.PutUint64,
		loadId:            binary.BigEndian.Uint64,
		logger:            logger,
		bucketName:        bucketName,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := bqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	bqVectorsCompressor.cache = cache.NewShardedUInt64LockCache(
		bqVectorsCompressor.getCompressedVectorForID, vectorCacheMaxObjects, 1, logger, 0,
		allocChecker)
	return bqVectorsCompressor, nil
}

func NewBQMultiCompressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	store *lsmkv.Store,
	makeBucketOptions lsmkv.MakeBucketOptions,
	allocChecker memwatch.AllocChecker,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer := NewBinaryQuantizer(distance)
	bqVectorsCompressor := &quantizedVectorsCompressor[uint64]{
		quantizer:         &quantizer,
		compressedStore:   store,
		storeId:           binary.BigEndian.PutUint64,
		loadId:            binary.BigEndian.Uint64,
		logger:            logger,
		bucketName:        bucketName,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := bqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	bqVectorsCompressor.cache = cache.NewShardedMultiUInt64LockCache(
		bqVectorsCompressor.getCompressedVectorForID, vectorCacheMaxObjects, logger, 0,
		allocChecker)
	return bqVectorsCompressor, nil
}

func NewHNSWSQCompressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	data [][]float32,
	store *lsmkv.Store,
	makeBucketOptions lsmkv.MakeBucketOptions,
	allocChecker memwatch.AllocChecker,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer := NewScalarQuantizer(data, distance)
	sqVectorsCompressor := &quantizedVectorsCompressor[byte]{
		quantizer:         quantizer,
		compressedStore:   store,
		storeId:           binary.BigEndian.PutUint64,
		loadId:            binary.BigEndian.Uint64,
		logger:            logger,
		bucketName:        bucketName,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := sqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	sqVectorsCompressor.cache = cache.NewShardedByteLockCache(
		sqVectorsCompressor.getCompressedVectorForID, vectorCacheMaxObjects, 1, logger,
		0, allocChecker)
	sqVectorsCompressor.cache.Grow(uint64(len(data)))
	return sqVectorsCompressor, nil
}

func RestoreHNSWSQCompressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	a, b float32,
	dimensions uint16,
	store *lsmkv.Store,
	makeBucketOptions lsmkv.MakeBucketOptions,
	allocChecker memwatch.AllocChecker,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer, err := RestoreScalarQuantizer(a, b, dimensions, distance)
	if err != nil {
		return nil, err
	}
	sqVectorsCompressor := &quantizedVectorsCompressor[byte]{
		quantizer:         quantizer,
		compressedStore:   store,
		storeId:           binary.BigEndian.PutUint64,
		loadId:            binary.BigEndian.Uint64,
		logger:            logger,
		bucketName:        bucketName,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := sqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	sqVectorsCompressor.cache = cache.NewShardedByteLockCache(
		sqVectorsCompressor.getCompressedVectorForID, vectorCacheMaxObjects, 1, logger,
		0, allocChecker)
	return sqVectorsCompressor, nil
}

func NewHNSWSQMultiCompressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	data [][]float32,
	store *lsmkv.Store,
	makeBucketOptions lsmkv.MakeBucketOptions,
	allocChecker memwatch.AllocChecker,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer := NewScalarQuantizer(data, distance)
	sqVectorsCompressor := &quantizedVectorsCompressor[byte]{
		quantizer:         quantizer,
		compressedStore:   store,
		storeId:           binary.BigEndian.PutUint64,
		loadId:            binary.BigEndian.Uint64,
		logger:            logger,
		bucketName:        bucketName,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := sqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	sqVectorsCompressor.cache = cache.NewShardedMultiByteLockCache(
		sqVectorsCompressor.getCompressedVectorForID, vectorCacheMaxObjects, logger,
		0, allocChecker)
	sqVectorsCompressor.cache.Grow(uint64(len(data)))
	return sqVectorsCompressor, nil
}

func RestoreHNSWSQMultiCompressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	a, b float32,
	dimensions uint16,
	store *lsmkv.Store,
	makeBucketOptions lsmkv.MakeBucketOptions,
	allocChecker memwatch.AllocChecker,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer, err := RestoreScalarQuantizer(a, b, dimensions, distance)
	if err != nil {
		return nil, err
	}
	sqVectorsCompressor := &quantizedVectorsCompressor[byte]{
		quantizer:         quantizer,
		compressedStore:   store,
		storeId:           binary.BigEndian.PutUint64,
		loadId:            binary.BigEndian.Uint64,
		logger:            logger,
		bucketName:        bucketName,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := sqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	sqVectorsCompressor.cache = cache.NewShardedMultiByteLockCache(
		sqVectorsCompressor.getCompressedVectorForID, vectorCacheMaxObjects, logger,
		0, allocChecker)
	return sqVectorsCompressor, nil
}

// newRQByteCache constructs the byte-code cache for an RQ compressor,
// honoring the process-level VECTOR_CACHE_IMPL toggle. recordSize is the
// exact stored code length; the arena needs it at construction, the sharded
// implementation ignores it. Falls back to sharded if the arena rejects the
// parameters, so an experiment toggle can never fail startup.
func newRQByteCache(vecForID common.VectorForID[byte], recordSize int, vectorCacheMaxObjects int,
	logger logrus.FieldLogger, allocChecker memwatch.AllocChecker,
) cache.Cache[byte] {
	if cache.ArenaCacheSelected(logger) {
		c, err := cache.NewArenaByteCache(vecForID, recordSize, vectorCacheMaxObjects, 1, logger, 0, allocChecker)
		if err == nil {
			logger.WithField("action", "vector_cache_impl").
				Infof("using arena byte cache (record size %d)", recordSize)
			return c
		}
		logger.WithField("action", "vector_cache_impl").
			Warnf("arena cache unavailable, using sharded: %v", err)
	}
	return cache.NewShardedByteLockCache(vecForID, vectorCacheMaxObjects, 1, logger, 0, allocChecker)
}

// newRQUint64Cache is newRQByteCache for word-code quantizers (1-bit RQ).
func newRQUint64Cache(vecForID common.VectorForID[uint64], recordWords int, vectorCacheMaxObjects int,
	logger logrus.FieldLogger, allocChecker memwatch.AllocChecker,
) cache.Cache[uint64] {
	if cache.ArenaCacheSelected(logger) {
		c, err := cache.NewArenaUint64Cache(vecForID, recordWords, vectorCacheMaxObjects, 1, logger, 0, allocChecker)
		if err == nil {
			logger.WithField("action", "vector_cache_impl").
				Infof("using arena uint64 cache (record words %d)", recordWords)
			return c
		}
		logger.WithField("action", "vector_cache_impl").
			Warnf("arena cache unavailable, using sharded: %v", err)
	}
	return cache.NewShardedUInt64LockCache(vecForID, vectorCacheMaxObjects, 1, logger, 0, allocChecker)
}

func NewRQCompressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	store *lsmkv.Store,
	allocChecker memwatch.AllocChecker,
	makeBucketOptions lsmkv.MakeBucketOptions,
	bits int,
	dim int,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	var rqVectorsCompressor VectorCompressor
	switch bits {
	case 1:
		quantizer, err := NewBinaryRotationalQuantizer(dim, DefaultFastRotationSeed, distance)
		if err != nil {
			return nil, err
		}
		rqVectorsCompressor = &quantizedVectorsCompressor[uint64]{
			quantizer:         quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).initCompressedStore(); err != nil {
			return nil, err
		}
		recordWords := oneBitFieldWords + int(quantizer.Data().Rotation.OutputDim)/64
		rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).cache = newRQUint64Cache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).getCompressedVectorForID,
			recordWords, vectorCacheMaxObjects, logger, allocChecker)
	case 4:
		quantizer := NewFourBitRotationalQuantizer(dim, DefaultFastRotationSeed, distance)
		rqVectorsCompressor = &quantizedVectorsCompressor[byte]{
			quantizer:         quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).initCompressedStore(); err != nil {
			return nil, err
		}
		rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).cache = newRQByteCache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).getCompressedVectorForID,
			quantizer.rq4RecordSize(), vectorCacheMaxObjects, logger, allocChecker)
	case 8:
		quantizer := NewRotationalQuantizer(dim, DefaultFastRotationSeed, bits, distance)
		rqVectorsCompressor = &quantizedVectorsCompressor[byte]{
			quantizer:         quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).initCompressedStore(); err != nil {
			return nil, err
		}
		rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).cache = newRQByteCache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).getCompressedVectorForID,
			RQMetadataSize+quantizer.OutputDimension(), vectorCacheMaxObjects, logger, allocChecker)
	default:
		return nil, errors.New("invalid bits value, only 1, 4 and 8 bits are supported")
	}
	return rqVectorsCompressor, nil
}

// MeanVector does not use simd but with default training limit tasks approx 6.3ms and accumulates in float64
func MeanVector(vectors [][]float32, dim int) []float32 {
	mean := make([]float32, dim)
	if len(vectors) == 0 {
		return mean
	}
	acc := make([]float64, dim)
	for _, v := range vectors {
		if len(v) > dim {
			v = v[:dim]
		}
		for i, x := range v {
			acc[i] += float64(x)
		}
	}
	n := float64(len(vectors))
	for i, a := range acc {
		mean[i] = float32(a / n)
	}
	return mean
}

func NewCenteredRQ4Compressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	store *lsmkv.Store,
	allocChecker memwatch.AllocChecker,
	makeBucketOptions lsmkv.MakeBucketOptions,
	dim int,
	mean []float32,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer, err := NewCenteredFourBitRotationalQuantizer(dim, DefaultFastRotationSeed, distance, mean)
	if err != nil {
		return nil, err
	}
	rqVectorsCompressor := &quantizedVectorsCompressor[byte]{
		quantizer:         quantizer,
		compressedStore:   store,
		storeId:           binary.BigEndian.PutUint64,
		loadId:            binary.BigEndian.Uint64,
		bucketName:        bucketName,
		logger:            logger,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := rqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	rqVectorsCompressor.cache = newRQByteCache(rqVectorsCompressor.getCompressedVectorForID,
		quantizer.rq4RecordSize(), vectorCacheMaxObjects, logger, allocChecker)
	return rqVectorsCompressor, nil
}

// NewCenteredRQ1Compressor is the 1-bit sibling of NewCenteredRQ4Compressor:
// same deferred-training activation, same RQData persistence, word codes.
func NewCenteredRQ1Compressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	store *lsmkv.Store,
	allocChecker memwatch.AllocChecker,
	makeBucketOptions lsmkv.MakeBucketOptions,
	dim int,
	mean []float32,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	quantizer, err := NewCenteredBinaryRotationalQuantizer(dim, DefaultFastRotationSeed, mean, distance)
	if err != nil {
		return nil, err
	}
	rqVectorsCompressor := &quantizedVectorsCompressor[uint64]{
		quantizer:         quantizer,
		compressedStore:   store,
		storeId:           binary.BigEndian.PutUint64,
		loadId:            binary.BigEndian.Uint64,
		bucketName:        bucketName,
		logger:            logger,
		makeBucketOptions: makeBucketOptions,
		vectorForID:       vectorForID,
	}
	if err := rqVectorsCompressor.initCompressedStore(); err != nil {
		return nil, err
	}
	rqVectorsCompressor.cache = cache.NewShardedUInt64LockCache(
		rqVectorsCompressor.getCompressedVectorForID, vectorCacheMaxObjects, 1, logger,
		0, allocChecker)
	return rqVectorsCompressor, nil
}

func RestoreRQCompressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	dimensions int,
	bits int,
	outputDim int,
	rounds int,
	swaps [][]compression.Swap,
	signs [][]float32,
	rounding []float32,
	mean []float32,
	store *lsmkv.Store,
	allocChecker memwatch.AllocChecker,
	makeBucketOptions lsmkv.MakeBucketOptions,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	if mean != nil && bits != 4 && bits != 1 {
		return nil, errors.New("RQ centering requires bits=4 or bits=1")
	}
	var rqVectorsCompressor VectorCompressor
	switch bits {
	case 1:
		var rq1Quantizer quantizer[uint64]
		var err error
		if mean != nil {
			rq1Quantizer, err = RestoreCenteredBinaryRotationalQuantizer(dimensions, outputDim, rounds, swaps, signs, mean, distance)
		} else {
			rq1Quantizer, err = RestoreBinaryRotationalQuantizer(dimensions, outputDim, rounds, swaps, signs, rounding, distance)
		}
		if err != nil {
			return nil, err
		}
		rqVectorsCompressor = &quantizedVectorsCompressor[uint64]{
			quantizer:         rq1Quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).initCompressedStore(); err != nil {
			return nil, err
		}
		rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).cache = newRQUint64Cache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).getCompressedVectorForID,
			oneBitFieldWords+outputDim/64, vectorCacheMaxObjects, logger, allocChecker)
	case 4:
		quantizer, err := RestoreFourBitRotationalQuantizer(dimensions, outputDim, rounds, swaps, signs, mean, distance)
		if err != nil {
			return nil, err
		}
		rqVectorsCompressor = &quantizedVectorsCompressor[byte]{
			quantizer:         quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).initCompressedStore(); err != nil {
			return nil, err
		}
		rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).cache = newRQByteCache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).getCompressedVectorForID,
			quantizer.rq4RecordSize(), vectorCacheMaxObjects, logger, allocChecker)
	case 8:
		quantizer, err := RestoreRotationalQuantizer(dimensions, bits, outputDim, rounds, swaps, signs, distance)
		if err != nil {
			return nil, err
		}
		rqVectorsCompressor = &quantizedVectorsCompressor[byte]{
			quantizer:         quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).initCompressedStore(); err != nil {
			return nil, err
		}
		rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).cache = newRQByteCache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).getCompressedVectorForID,
			RQMetadataSize+outputDim, vectorCacheMaxObjects, logger, allocChecker)
	default:
		return nil, errors.New("invalid bits value, only 1, 4 and 8 bits are supported")
	}
	return rqVectorsCompressor, nil
}

func NewRQMultiCompressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	store *lsmkv.Store,
	allocChecker memwatch.AllocChecker,
	makeBucketOptions lsmkv.MakeBucketOptions,
	bits int,
	dim int,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	var rqVectorsCompressor VectorCompressor
	switch bits {
	case 1:
		quantizer, err := NewBinaryRotationalQuantizer(dim, DefaultFastRotationSeed, distance)
		if err != nil {
			return nil, err
		}
		rqVectorsCompressor = &quantizedVectorsCompressor[uint64]{
			quantizer:         quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).initCompressedStore(); err != nil {
			return nil, err
		}
		rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).cache = cache.NewShardedMultiUInt64LockCache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).getCompressedVectorForID, vectorCacheMaxObjects, logger,
			0, allocChecker)
	case 4:
		quantizer := NewFourBitRotationalQuantizer(dim, DefaultFastRotationSeed, distance)
		rqVectorsCompressor = &quantizedVectorsCompressor[byte]{
			quantizer:         quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).initCompressedStore(); err != nil {
			return nil, err
		}
		rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).cache = cache.NewShardedMultiByteLockCache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).getCompressedVectorForID, vectorCacheMaxObjects, logger,
			0, allocChecker)
	case 8:
		quantizer := NewRotationalQuantizer(dim, DefaultFastRotationSeed, bits, distance)
		rqVectorsCompressor = &quantizedVectorsCompressor[byte]{
			quantizer:         quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).initCompressedStore(); err != nil {
			return nil, err
		}
		rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).cache = cache.NewShardedMultiByteLockCache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).getCompressedVectorForID, vectorCacheMaxObjects, logger,
			0, allocChecker)
	default:
		return nil, errors.New("invalid bits value, only 1, 4 and 8 bits are supported")
	}
	return rqVectorsCompressor, nil
}

func RestoreRQMultiCompressor(
	distance distancer.Provider,
	vectorCacheMaxObjects int,
	logger logrus.FieldLogger,
	dimensions int,
	bits int,
	outputDim int,
	rounds int,
	swaps [][]compression.Swap,
	signs [][]float32,
	rounding []float32,
	store *lsmkv.Store,
	allocChecker memwatch.AllocChecker,
	makeBucketOptions lsmkv.MakeBucketOptions,
	bucketName string,
	vectorForID common.VectorForID[float32],
) (VectorCompressor, error) {
	var rqVectorsCompressor VectorCompressor
	switch bits {
	case 1:
		quantizer, err := RestoreBinaryRotationalQuantizer(dimensions, outputDim, rounds, swaps, signs, rounding, distance)
		if err != nil {
			return nil, err
		}
		rqVectorsCompressor = &quantizedVectorsCompressor[uint64]{
			quantizer:         quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).initCompressedStore(); err != nil {
			return nil, err
		}
		rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).cache = cache.NewShardedMultiUInt64LockCache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[uint64]).getCompressedVectorForID, vectorCacheMaxObjects, logger,
			0, allocChecker)
	case 4:
		quantizer, err := RestoreFourBitRotationalQuantizer(dimensions, outputDim, rounds, swaps, signs, nil, distance)
		if err != nil {
			return nil, err
		}
		rqVectorsCompressor = &quantizedVectorsCompressor[byte]{
			quantizer:         quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).initCompressedStore(); err != nil {
			return nil, err
		}
		rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).cache = cache.NewShardedMultiByteLockCache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).getCompressedVectorForID, vectorCacheMaxObjects, logger,
			0, allocChecker)
	case 8:
		quantizer, err := RestoreRotationalQuantizer(dimensions, bits, outputDim, rounds, swaps, signs, distance)
		if err != nil {
			return nil, err
		}
		rqVectorsCompressor = &quantizedVectorsCompressor[byte]{
			quantizer:         quantizer,
			compressedStore:   store,
			storeId:           binary.BigEndian.PutUint64,
			loadId:            binary.BigEndian.Uint64,
			bucketName:        bucketName,
			logger:            logger,
			makeBucketOptions: makeBucketOptions,
			vectorForID:       vectorForID,
		}
		if err := rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).initCompressedStore(); err != nil {
			return nil, err
		}
		rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).cache = cache.NewShardedMultiByteLockCache(
			rqVectorsCompressor.(*quantizedVectorsCompressor[byte]).getCompressedVectorForID, vectorCacheMaxObjects, logger,
			0, allocChecker)
	default:
		return nil, errors.New("invalid bits value, only 1, 4 and 8 bits are supported")
	}
	return rqVectorsCompressor, nil
}

type quantizedCompressorDistancer[T byte | uint64] struct {
	compressor *quantizedVectorsCompressor[T]
	distancer  quantizerDistancer[T]

	// vecs is the scratch buffer of DistancesToNodes. It makes that method
	// unsafe for concurrent use; the search layer owning this distancer calls
	// it from a single goroutine.
	vecs [][]T
}

func (distancer *quantizedCompressorDistancer[T]) DistanceToNode(id uint64) (float32, error) {
	compressedVector, err := distancer.compressor.cache.Get(context.Background(), id)
	if err != nil {
		return 0, err
	}
	if len(compressedVector) == 0 {
		return 0, fmt.Errorf(
			"got a nil or zero-length vector at docID %d", id)
	}
	return distancer.distancer.Distance(compressedVector)
}

// DistancesToNodes implements BatchCompressorDistancer. Cache misses fall
// back to the loading DistanceToNode path per id, so error semantics match
// calling DistanceToNode for each id individually.
func (distancer *quantizedCompressorDistancer[T]) DistancesToNodes(ids []uint64, dists []float32) []error {
	if cap(distancer.vecs) < len(ids) {
		distancer.vecs = make([][]T, len(ids))
	}
	vecs := distancer.vecs[:len(ids)]
	// Fetch and hint each code prefetchAhead iterations before the distance
	// kernel consumes it, instead of prefetching the whole batch up front.
	// A full batch of hints (~25 cache lines per 8-bit d1536 code, dozens
	// of codes) far exceeds the core's outstanding-miss capacity, so
	// up-front hints past the first few codes get dropped and demand-missed
	// anyway; fetching ahead inside the loop also overlaps the cache's
	// pointer chase with the current distance computation.
	for i := range min(prefetchAhead, len(ids)) {
		vecs[i] = distancer.compressor.cache.PrefetchGet(ids[i])
	}
	var errs []error
	for i, id := range ids {
		if next := i + prefetchAhead; next < len(ids) {
			vecs[next] = distancer.compressor.cache.PrefetchGet(ids[next])
		}
		var err error
		if len(vecs[i]) == 0 {
			dists[i], err = distancer.DistanceToNode(id)
		} else {
			dists[i], err = distancer.distancer.Distance(vecs[i])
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

const prefetchAhead = 4

func (distancer *quantizedCompressorDistancer[T]) DistanceToFloat(vector []float32) (float32, error) {
	return distancer.distancer.DistanceToFloat(vector)
}

type UncompressedStats struct{}

func (u UncompressedStats) CompressionType() string {
	return "none"
}

func (u UncompressedStats) CompressionRatio(_ int) float64 {
	// Uncompressed vectors have no compression
	return 1.0
}
