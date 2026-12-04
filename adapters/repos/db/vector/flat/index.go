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

package flat

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	bolt "go.etcd.io/bbolt"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/priorityqueue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	entcfg "github.com/weaviate/weaviate/entities/config"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	entlsmkv "github.com/weaviate/weaviate/entities/lsmkv"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/searchparams"
	vectorindexcommon "github.com/weaviate/weaviate/entities/vectorindex/common"
	flatent "github.com/weaviate/weaviate/entities/vectorindex/flat"
	"github.com/weaviate/weaviate/usecases/byteops"
	"github.com/weaviate/weaviate/usecases/floatcomp"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

const (
	defaultCachePageSize = 32
)

var (
	errPreloadIncomplete = errors.New("preload did not complete")
	errPreloadAborted    = errors.New("preload aborted")
	errNothingToPreload  = errors.New("nothing to preload")
)

type flat struct {
	id                string
	rootPath          string
	dims              int32
	metadata          *bolt.DB
	metadataLock      *sync.RWMutex
	store             *lsmkv.Store
	makeBucketOptions lsmkv.MakeBucketOptions
	logger            logrus.FieldLogger
	distancerProvider distancer.Provider
	initOnce          sync.Once
	// rescore is swapped whole on config updates, so a search never pairs a
	// new limit with an old factor
	rescore atomic.Pointer[vectorindexcommon.RescorePolicy]

	compressed      atomic.Bool
	compressionType CompressionType
	quantizer       Quantizer
	cache           *Cache
	// cachePrefilled reports whether the cache is known to hold every vector
	// of the index, allowing searches to iterate the cache instead of the
	// store. It is set when the startup prefill loaded the full index, and
	// for an index that starts empty (insert-time preloading then keeps the
	// cache complete). It stays false when the prefill could not see the
	// data, e.g. vectors that only live in the memtable.
	cachePrefilled atomic.Bool

	pqResults *common.PqMaxPool
	pool      *pools

	count                uint64
	concurrentCacheReads int
	// idLocks make the membership check, bucket write and count update of one
	// id a single step, so concurrent mutations of the same id cannot skew the count.
	idLocks *common.ShardedLocks
}

type distanceCalc func(vecAsBytes []byte) (float32, error)

func New(cfg Config, uc flatent.UserConfig, store *lsmkv.Store) (*flat, error) {
	if err := cfg.Validate(); err != nil {
		return nil, errors.Wrap(err, "invalid config")
	}

	// in place rather than into a local: the quantizer cache below reads
	// cfg.Logger again and has no fallback of its own
	cfg.Logger = common.LoggerOrDiscard(cfg.Logger)

	index := &flat{
		id:                   cfg.ID,
		rootPath:             cfg.RootPath,
		logger:               cfg.Logger,
		distancerProvider:    cfg.DistanceProvider,
		metadataLock:         &sync.RWMutex{},
		pqResults:            common.NewPqMaxPool(100),
		compressionType:      extractCompression(uc),
		pool:                 newPools(),
		store:                store,
		makeBucketOptions:    cfg.MakeBucketOptions,
		concurrentCacheReads: runtime.GOMAXPROCS(0) * 2,
		idLocks:              common.NewDefaultShardedLocks(),
	}
	index.rescore.Store(extractRescorePolicy(uc))
	if err := index.initBuckets(context.Background(), cfg); err != nil {
		return nil, fmt.Errorf("init flat index buckets: %w", err)
	}

	if err := index.restoreMetadata(); err != nil {
		return nil, err
	}

	// If compression is BQ we create the quantizer and cache immediately
	// For RQ we create when restoring from disk or on first batch
	if index.compressionType == CompressionBQ {
		builder := NewQuantizerBuilder(cfg.DistanceProvider)
		quantizer, err := builder.CreateQuantizer(index.compressionType, 0)
		if err != nil {
			return nil, err
		}
		// the quantizer must be assigned before the compressed flag is set:
		// readers access it lock-free after observing Compressed() == true
		index.quantizer = quantizer
		index.compressed.Store(true)
	}

	cached, cacheType := extractCache(uc)
	if cached {
		index.cache = NewCache(index.getUint64QuantizedVector, index.getByteQuantizedVector, uc.VectorCacheMaxObjects,
			cfg.Logger, cfg.AllocChecker, cacheType)
	}

	return index, nil
}

// getBucket returns the named bucket pinned for the caller's operation, or an
// error if the store no longer holds it. A shard teardown deregisters every
// bucket up front and drains in-flight requests afterwards, and
// DropVectorIndex removes a single vector's buckets from a shard that stays
// alive; either way an operation that is already running finds no bucket under
// the name it resolved.
//
// The release closure is always non-nil and must be called exactly once. It
// holds off the bucket's Shutdown for the operation's duration, so a teardown
// racing a lookup that already succeeded cannot unmap the segments underneath
// it.
func (index *flat) getBucket(name string) (*lsmkv.Bucket, func(), error) {
	bucket, release := index.store.AcquireBucketForRead(name)
	if bucket == nil {
		return nil, release, fmt.Errorf("flat index %q: bucket %q: %w", index.id, name, lsmkv.ErrBucketNotFound)
	}
	return bucket, release, nil
}

func (flat *flat) getUint64QuantizedVector(ctx context.Context, id uint64) ([]uint64, error) {
	key := flat.pool.byteSlicePool.Get(8)
	defer flat.pool.byteSlicePool.Put(key)
	binary.BigEndian.PutUint64(key.slice, id)
	bucket, release, err := flat.getBucket(flat.getCompressedBucketName())
	if err != nil {
		return nil, err
	}
	defer release()
	bytes, err := bucket.Get(key.slice)
	if err != nil {
		return nil, err
	}
	if len(bytes) == 0 {
		return nil, nil
	}
	return uint64SliceFromByteSlice(bytes, make([]uint64, len(bytes)/8)), nil
}

func (flat *flat) getByteQuantizedVector(ctx context.Context, id uint64) ([]byte, error) {
	key := flat.pool.byteSlicePool.Get(8)
	defer flat.pool.byteSlicePool.Put(key)
	binary.BigEndian.PutUint64(key.slice, id)
	bucket, release, err := flat.getBucket(flat.getCompressedBucketName())
	if err != nil {
		return nil, err
	}
	defer release()
	bytes, err := bucket.Get(key.slice)
	if err != nil {
		return nil, err
	}
	if len(bytes) == 0 {
		return nil, nil
	}
	return bytes, nil
}

func extractCompression(uc flatent.UserConfig) CompressionType {
	if uc.BQ.Enabled {
		return CompressionBQ
	}

	if uc.RQ.Enabled {
		if uc.RQ.Bits == 8 {
			return CompressionRQ8
		}
		return CompressionRQ1
	}

	return CompressionNone
}

// extractRescorePolicy resolves the rescore settings of the configured
// quantizer. An uncompressed index never rescores; its policy is unused.
func extractRescorePolicy(uc flatent.UserConfig) *vectorindexcommon.RescorePolicy {
	var policy vectorindexcommon.RescorePolicy
	switch extractCompression(uc) {
	case CompressionBQ:
		policy = uc.BQ.RescorePolicy()
	case CompressionRQ1, CompressionRQ8:
		policy = uc.RQ.RescorePolicy()
	default:
		policy = vectorindexcommon.RescorePolicy{Factor: 1}
	}
	return &policy
}

func extractCache(uc flatent.UserConfig) (bool, QuantizerType) {
	if uc.BQ.Enabled {
		return uc.BQ.Cache, Uint64Quantizer
	}

	if uc.RQ.Enabled {
		if uc.RQ.Bits == 8 {
			return uc.RQ.Cache, ByteQuantizer
		}
		return uc.RQ.Cache, Uint64Quantizer
	}

	return false, 0
}

func (index *flat) storeCompressedVector(id uint64, vector []byte) error {
	return index.storeGenericVector(id, vector, index.getCompressedBucketName())
}

// storeVector writes the vector to the primary bucket and counts the id when it
// was not stored yet. The count follows this bucket alone, so a later failure
// in the compressed bucket cannot leave the two out of step. The caller holds
// the id's lock.
func (index *flat) storeVector(id uint64, vector []byte) error {
	bucket, release, err := index.getBucket(index.getBucketName())
	if err != nil {
		return err
	}
	defer release()

	idBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(idBytes, id)
	live, err := bucket.Exists(idBytes)
	if err != nil {
		return err
	}
	if err := bucket.Put(idBytes, vector); err != nil {
		return err
	}
	if !live {
		atomic.AddUint64(&index.count, 1)
	}

	return nil
}

func (index *flat) storeGenericVector(id uint64, vector []byte, bucketName string) error {
	bucket, release, err := index.getBucket(bucketName)
	if err != nil {
		return err
	}
	defer release()
	idBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(idBytes, id)
	return bucket.Put(idBytes, vector)
}

// decrementCount stops at zero: the count restored at startup ignores the
// unflushed memtable, so more ids can be deleted than were counted.
func (index *flat) decrementCount() {
	for {
		oldCount := atomic.LoadUint64(&index.count)
		if oldCount == 0 || atomic.CompareAndSwapUint64(&index.count, oldCount, oldCount-1) {
			return
		}
	}
}

func (index *flat) Cached() bool {
	return index.compressed.Load() && index.cache != nil
}

func (index *flat) Compressed() bool {
	return index.compressed.Load()
}

func (index *flat) Multivector() bool {
	return false
}

func (index *flat) getBucketName() string {
	return helpers.VectorsBucketNameForID(index.id)
}

func (index *flat) getCompressedBucketName() string {
	return helpers.CompressedBucketNameForID(index.id)
}

func (index *flat) initBuckets(ctx context.Context, cfg Config) error {
	// TODO: Forced compaction should not stay an all or nothing option.
	//       This is only a temporary measure until dynamic compaction
	//       behavior is implemented.
	//       See: https://github.com/weaviate/weaviate/issues/5241
	forceCompaction := shouldForceCompaction()
	if err := index.store.CreateOrLoadBucket(ctx, index.getBucketName(),
		cfg.MakeBucketOptions(lsmkv.StrategyReplace,
			lsmkv.WithForceCompaction(forceCompaction),
			lsmkv.WithUseBloomFilter(false),
			// Pread=false flag introduced around ~v1.25.9. Before that, the pread flag
			// was simply missing. Now we want to explicitly set it to false for
			// performance reasons. There are pread performance improvements in the
			// pipeline, but as of now, mmap is much more performant – especially for
			// parallel cache prefilling.
			//
			// In the future when the pure pread performance is on par with mmap, we
			// should update this to pass the global setting.
			lsmkv.WithPread(false),
			lsmkv.WithCalcCountNetAdditions(true),
		)...,
	); err != nil {
		return fmt.Errorf("create or load flat vectors bucket: %w", err)
	}
	if err := index.CreateOrLoadCompressedBucket(ctx); err != nil {
		return err
	}

	bucket, release, err := index.getBucket(index.getBucketName())
	if err != nil {
		return err
	}
	defer release()
	atomic.StoreUint64(&index.count, uint64(bucket.CountAsync()))

	return nil
}

func (index *flat) CreateOrLoadCompressedBucket(ctx context.Context) error {
	if index.compressionType == CompressionNone {
		return nil
	}
	if err := index.store.CreateOrLoadBucket(ctx, index.getCompressedBucketName(),
		index.makeBucketOptions(lsmkv.StrategyReplace,
			lsmkv.WithForceCompaction(shouldForceCompaction()),
			lsmkv.WithUseBloomFilter(false),
			// Pread=false flag introduced around ~v1.25.9. Before that, the pread flag
			// was simply missing. Now we want to explicitly set it to false for
			// performance reasons. There are pread performance improvements in the
			// pipeline, but as of now, mmap is much more performant – especially for
			// parallel cache prefilling.
			//
			// In the future when the pure pread performance is on par with mmap, we
			// should update this to pass the global setting.
			lsmkv.WithPread(false),
		)...,
	); err != nil {
		return fmt.Errorf("create or load flat compressed vectors bucket: %w", err)
	}
	return nil
}

// TODO: Remove this function when gh-5241 is completed. See flat::initBuckets for more details.
func shouldForceCompaction() bool {
	return !entcfg.Enabled(os.Getenv("FLAT_INDEX_DISABLE_FORCED_COMPACTION"))
}

func (index *flat) AddBatch(ctx context.Context, ids []uint64, vectors [][]float32) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ids) != len(vectors) {
		return errors.Errorf("ids and vectors sizes does not match")
	}
	if len(ids) == 0 {
		return errors.Errorf("insertBatch called with empty lists")
	}
	for i := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := index.Add(ctx, ids[i], vectors[i]); err != nil {
			return err
		}
	}
	return nil
}

func byteSliceFromUint64Slice(vector []uint64, slice []byte) []byte {
	byteops.CopySliceToBytes(slice[:len(vector)*8], vector)
	return slice
}

func byteSliceFromFloat32Slice(vector []float32, slice []byte) []byte {
	byteops.CopySliceToBytes(slice[:len(vector)*4], vector)
	return slice
}

func uint64SliceFromByteSlice(vector []byte, slice []uint64) []uint64 {
	byteops.CopyBytesToSlice(slice, vector[:len(slice)*8])
	return slice
}

func float32SliceFromByteSlice(vector []byte, slice []float32) []float32 {
	byteops.CopyBytesToSlice(slice, vector[:len(slice)*4])
	return slice
}

func (index *flat) initializeDimensionsAndRQ(vector []float32) {
	dims := atomic.LoadInt32(&index.dims)

	if dims == 0 {
		size := int32(len(vector))
		atomic.StoreInt32(&index.dims, size)
		if err := index.setDimensions(size); err != nil {
			index.logger.Errorf("could not set dimensions: %v", err)
			return // Fail the entire initialization
		}
		dims = size
	}

	if !index.Compressed() && (index.compressionType == CompressionRQ1 || index.compressionType == CompressionRQ8) {
		builder := NewQuantizerBuilder(index.distancerProvider)
		quantizer, err := builder.CreateQuantizer(index.compressionType, dims)
		if err != nil {
			index.logger.Errorf("could not create quantizer: %v", err)
			return // Fail the entire initialization
		}
		index.quantizer = quantizer
		if err := index.persistRQData(); err != nil {
			index.logger.Errorf("could not persist RQ data: %v", err)
			return // Fail the entire initialization
		}
		index.compressed.Store(true)
	}
}

func (index *flat) Add(ctx context.Context, id uint64, vector []float32) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	// Note usually batches in Weaviate will already call ValidateBeforeInsert
	if err := index.ValidateBeforeInsert(vector); err != nil {
		return err
	}

	index.initOnce.Do(func() {
		index.initializeDimensionsAndRQ(vector)
	})

	vector = index.normalized(vector)
	slice := make([]byte, len(vector)*4)

	index.idLocks.Lock(id)
	defer index.idLocks.Unlock(id)

	if err := index.storeVector(id, byteSliceFromFloat32Slice(vector, slice)); err != nil {
		return err
	}

	return index.preload(id, vector)
}

func (index *flat) Delete(ids ...uint64) error {
	for i := range ids {
		if err := index.deleteOne(ids[i]); err != nil {
			return err
		}
	}
	return nil
}

func (index *flat) deleteOne(id uint64) error {
	index.idLocks.Lock(id)
	defer index.idLocks.Unlock(id)

	if index.Cached() {
		index.cache.Delete(context.Background(), id)
	}
	idBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(idBytes, id)

	return index.deleteFromBuckets(idBytes)
}

// deleteFromBuckets drops one id from the vector bucket and, when the index is
// compressed, from the compressed bucket. Split out of [flat.Delete] so each
// id's bucket pins are released as its iteration ends rather than piling up
// for the whole batch. Like [flat.storeVector] it counts against the vector
// bucket alone.
func (index *flat) deleteFromBuckets(idBytes []byte) error {
	bucket, release, err := index.getBucket(index.getBucketName())
	if err != nil {
		return err
	}
	defer release()

	live, err := bucket.Exists(idBytes)
	if err != nil {
		return err
	}
	if err := bucket.Delete(idBytes); err != nil {
		return err
	}
	if live {
		index.decrementCount()
	}

	if !index.Compressed() {
		return nil
	}

	compressed, releaseCompressed, err := index.getBucket(index.getCompressedBucketName())
	if err != nil {
		return err
	}
	defer releaseCompressed()

	return compressed.Delete(idBytes)
}

// maxPresizedRescoreCandidates caps the heap capacity a quantized search
// allocates up front, whatever its rescore budget.
const maxPresizedRescoreCandidates = 1024

// searchTimeRescore returns how many of the best candidates by compressed
// distance a quantized search rescores: max(k, rescoreLimit,
// ceil(k * rescoreFactor)). The policy is loaded atomically, so config updates
// need no lock on a path every search takes.
func (index *flat) searchTimeRescore(k int) int {
	return index.rescore.Load().Candidates(k)
}

func (index *flat) SearchByVector(ctx context.Context, vector []float32, k int, allow helpers.AllowList, params *searchparams.VectorIndexParams) ([]uint64, []float32, error) {
	// flat has no search-time knob: params is accepted for interface
	// consistency and ignored.
	// route on the runtime compression state, not the configured type: with RQ
	// the quantizer only exists after the first Add ran initializeDimensionsAndRQ,
	// and until then the uncompressed bucket is the only complete source
	if index.Compressed() {
		return index.searchByVectorQuantized(ctx, vector, k, allow)
	}
	return index.searchByVector(ctx, vector, k, allow)
}

func (index *flat) searchByVector(ctx context.Context, vector []float32, k int, allow helpers.AllowList) ([]uint64, []float32, error) {
	// TODO: pass context into inner methods, so it can be checked more granuarly
	heap := index.pqResults.GetMax(k)
	defer index.pqResults.Put(heap)

	vector = index.normalized(vector)

	bucket, release, err := index.getBucket(index.getBucketName())
	if err != nil {
		return nil, nil, err
	}
	defer release()

	if err := index.findTopVectors(heap, allow, k,
		bucket.Cursor,
		index.createDistanceCalc(vector),
	); err != nil {
		return nil, nil, err
	}

	ids, dists := index.extractHeap(heap)
	return ids, dists, nil
}

func (index *flat) createDistanceCalc(vector []float32) distanceCalc {
	return func(vecAsBytes []byte) (float32, error) {
		vecSlice := index.pool.float32SlicePool.Get(len(vecAsBytes) / 4)
		defer index.pool.float32SlicePool.Put(vecSlice)

		candidate := float32SliceFromByteSlice(vecAsBytes, vecSlice.slice)
		return index.distancerProvider.SingleDist(vector, candidate)
	}
}

func (index *flat) searchByVectorQuantized(ctx context.Context, vector []float32, k int, allow helpers.AllowList) ([]uint64, []float32, error) {
	// defensive: callers only reach this path once Compressed() is true, and
	// the quantizer is always assigned before the compressed flag is set
	if index.quantizer == nil {
		return nil, nil, fmt.Errorf("quantizer not initialized")
	}

	// TODO: pass context into inner methods, so it can be checked more granuarly
	rescore := index.searchTimeRescore(k)
	// the budget only bounds how many candidates are kept and can far exceed
	// the index, so presize for a typical search and let the heap grow
	heap := index.pqResults.GetMax(min(rescore, maxPresizedRescoreCandidates))
	defer index.pqResults.Put(heap)

	vector = index.normalized(vector)

	// the cached search iterates the cache window, which silently skips
	// anything not cached; it is only correct once the cache is known to be
	// complete, otherwise the store is the source of truth
	if index.Compressed() && index.Cached() && index.cachePrefilled.Load() {
		if err := index.findTopVectorsQuantizedCached(heap, allow, rescore, vector); err != nil {
			return nil, nil, err
		}
	} else {
		bucket, release, err := index.getBucket(index.getCompressedBucketName())
		if err != nil {
			return nil, nil, err
		}
		defer release()

		if err := index.findTopVectors(heap, allow, rescore,
			bucket.Cursor,
			index.createDistanceCalcQuantized(vector),
		); err != nil {
			return nil, nil, err
		}
	}

	distanceCalc := index.createDistanceCalc(vector)
	idsSlice := index.pool.uint64SlicePool.Get(heap.Len())
	defer index.pool.uint64SlicePool.Put(idsSlice)

	for i := range idsSlice.slice {
		idsSlice.slice[i] = heap.Pop().ID
	}

	// we expect to be mostly IO-bound, so more goroutines than CPUs is fine
	distancesUncompressedVectors := make([]float32, len(idsSlice.slice))

	eg := enterrors.NewErrorGroupWrapper(index.logger)
	for workerID := 0; workerID < index.concurrentCacheReads; workerID++ {
		workerID := workerID
		eg.Go(func() error {
			for idPos := workerID; idPos < len(idsSlice.slice); idPos += index.concurrentCacheReads {
				id := idsSlice.slice[idPos]
				candidateAsBytes, err := index.vectorById(id)
				if err != nil {
					return err
				}
				if len(candidateAsBytes) == 0 {
					continue
				}
				distance, err := distanceCalc(candidateAsBytes)
				if err != nil {
					return err
				}

				distancesUncompressedVectors[idPos] = distance
			}

			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return nil, nil, err
	}

	for i, id := range idsSlice.slice {
		index.insertToHeap(heap, k, id, distancesUncompressedVectors[i])
	}

	ids, dists := index.extractHeap(heap)
	return ids, dists, nil
}

func (index *flat) createDistanceCalcQuantized(queryVector []float32) distanceCalc {
	switch index.compressionType {
	case CompressionRQ1:
		// For RQ-1 bit, use NewDistancer to get 5-bit query quantization for better accuracy
		distancer := index.quantizer.(*BinaryRotationalQuantizerWrapper).NewDistancer(queryVector)
		return func(vecAsBytes []byte) (float32, error) {
			vecSliceQuantized := index.pool.uint64SlicePool.Get(len(vecAsBytes) / 8)
			defer index.pool.uint64SlicePool.Put(vecSliceQuantized)

			candidate := uint64SliceFromByteSlice(vecAsBytes, vecSliceQuantized.slice)
			return distancer.Distance(candidate)
		}
	case CompressionBQ:
		queryQuantized := index.quantizer.EncodeUint64(queryVector)
		return func(vecAsBytes []byte) (float32, error) {
			vecSliceQuantized := index.pool.uint64SlicePool.Get(len(vecAsBytes) / 8)
			defer index.pool.uint64SlicePool.Put(vecSliceQuantized)

			candidate := uint64SliceFromByteSlice(vecAsBytes, vecSliceQuantized.slice)
			return index.quantizer.DistanceBetweenUint64Vectors(candidate, queryQuantized)
		}
	case CompressionRQ8:
		queryQuantized := index.quantizer.EncodeBytes(queryVector)
		return func(vecAsBytes []byte) (float32, error) {
			// For byte quantizer, use the bytes directly without conversion
			return index.quantizer.DistanceBetweenByteVectors(vecAsBytes, queryQuantized)
		}
	default:
		return func(vecAsBytes []byte) (float32, error) {
			return 0, fmt.Errorf("unsupported quantizer data type: %v", index.compressionType)
		}
	}
}

func (index *flat) vectorById(id uint64) ([]byte, error) {
	idSlice := index.pool.byteSlicePool.Get(8)
	defer index.pool.byteSlicePool.Put(idSlice)

	binary.BigEndian.PutUint64(idSlice.slice, id)
	bucket, release, err := index.getBucket(index.getBucketName())
	if err != nil {
		return nil, err
	}
	defer release()
	return bucket.Get(idSlice.slice)
}

// populates given heap with smallest distances and corresponding ids calculated by
// distanceCalc
func (index *flat) findTopVectors(heap *priorityqueue.Queue[any],
	allow helpers.AllowList, limit int, cursorFn func() *lsmkv.CursorReplace,
	distanceCalc distanceCalc,
) error {
	var key []byte
	var v []byte
	var id uint64
	allowMax := uint64(0)

	cursor := cursorFn()
	defer cursor.Close()

	if allow != nil {
		// nothing allowed, skip search
		if allow.IsEmpty() {
			return nil
		}

		allowMax = allow.Max()

		idSlice := index.pool.byteSlicePool.Get(8)
		binary.BigEndian.PutUint64(idSlice.slice, allow.Min())
		key, v = cursor.Seek(idSlice.slice)
		index.pool.byteSlicePool.Put(idSlice)
	} else {
		key, v = cursor.First()
	}

	// since keys are sorted, once key/id get greater than max allowed one
	// further search can be stopped
	for ; key != nil && (allow == nil || id <= allowMax); key, v = cursor.Next() {
		id = binary.BigEndian.Uint64(key)
		if allow == nil || allow.Contains(id) {
			distance, err := distanceCalc(v)
			if err != nil {
				return err
			}
			index.insertToHeap(heap, limit, id, distance)
		}
	}
	return nil
}

// populates given heap with smallest distances and corresponding ids calculated by
// distanceCalc for quantized cached vectors
func (index *flat) findTopVectorsQuantizedCached(heap *priorityqueue.Queue[any],
	allow helpers.AllowList, limit int, queryVector []float32,
) error {
	switch index.compressionType {
	case CompressionRQ1:
		distancer := index.quantizer.(*BinaryRotationalQuantizerWrapper).NewDistancer(queryVector)
		action := func(currentId uint64, vec []uint64) error {
			distance, err := distancer.Distance(vec)
			if err != nil {
				return err
			}
			index.insertToHeap(heap, limit, currentId, distance)
			return nil
		}
		return index.cache.IterateUint64WithAllowlist(allow, action)
	case CompressionBQ:
		queryQuantizedUint64 := index.quantizer.EncodeUint64(queryVector)
		action := func(currentId uint64, vec []uint64) error {
			distance, err := index.quantizer.DistanceBetweenUint64Vectors(vec, queryQuantizedUint64)
			if err != nil {
				return err
			}
			index.insertToHeap(heap, limit, currentId, distance)
			return nil
		}
		return index.cache.IterateUint64WithAllowlist(allow, action)
	case CompressionRQ8:
		queryQuantizedBytes := index.quantizer.EncodeBytes(queryVector)
		action := func(currentId uint64, vec []byte) error {
			distance, err := index.quantizer.DistanceBetweenByteVectors(vec, queryQuantizedBytes)
			if err != nil {
				return err
			}
			index.insertToHeap(heap, limit, currentId, distance)
			return nil
		}
		return index.cache.IterateBytesWithAllowlist(allow, action)
	default:
		return fmt.Errorf("unsupported quantizer data type: %v", index.compressionType)
	}
}

func (index *flat) insertToHeap(heap *priorityqueue.Queue[any],
	limit int, id uint64, distance float32,
) {
	if heap.Len() < limit {
		heap.Insert(id, distance)
	} else if heap.Top().Dist > distance {
		heap.Pop()
		heap.Insert(id, distance)
	}
}

func (index *flat) extractHeap(heap *priorityqueue.Queue[any],
) ([]uint64, []float32) {
	len := heap.Len()

	ids := make([]uint64, len)
	dists := make([]float32, len)
	for i := len - 1; i >= 0; i-- {
		item := heap.Pop()
		ids[i] = item.ID
		dists[i] = item.Dist
	}
	return ids, dists
}

func (index *flat) normalized(vector []float32) []float32 {
	if index.distancerProvider.Type() == "cosine-dot" {
		// cosine-dot requires normalized vectors, as the dot product and cosine
		// similarity are only identical if the vector is normalized
		return distancer.Normalize(vector)
	}
	return vector
}

func (index *flat) SearchByVectorDistance(ctx context.Context, vector []float32,
	targetDistance float32, maxLimit int64, allow helpers.AllowList,
	params *searchparams.VectorIndexParams,
) ([]uint64, []float32, error) {
	var (
		searchParams = newSearchByDistParams(maxLimit)

		resultIDs  []uint64
		resultDist []float32
	)

	recursiveSearch := func() (bool, error) {
		totalLimit := searchParams.TotalLimit()
		ids, dist, err := index.SearchByVector(ctx, vector, totalLimit, allow, params)
		if err != nil {
			return false, errors.Wrap(err, "vector search")
		}

		// if there is less results than given limit search can be stopped
		shouldContinue := !(len(ids) < totalLimit)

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

	var shouldContinue bool
	var err error
	for shouldContinue, err = recursiveSearch(); shouldContinue && err == nil; {
		searchParams.Iterate()
		if searchParams.MaxLimitReached() {
			index.logger.
				WithField("action", "unlimited_vector_search").
				Warnf("maximum search limit of %d results has been reached",
					searchParams.MaximumSearchLimit())
			break
		}
	}
	if err != nil {
		return nil, nil, err
	}

	return resultIDs, resultDist, nil
}

func (index *flat) UpdateUserConfig(updated schemaConfig.VectorIndexConfig, callback func()) error {
	parsed, ok := updated.(flatent.UserConfig)
	if !ok {
		callback()
		return errors.Errorf("config is not UserConfig, but %T", updated)
	}

	// Store atomically as a lock here would be very expensive, this value is
	// read on every single user-facing search, which can be highly concurrent
	index.rescore.Store(extractRescorePolicy(parsed))

	callback()
	return nil
}

func (index *flat) Drop(ctx context.Context) error {
	if err := index.removeMetadataFile(); err != nil {
		return err
	}
	// Shard::drop will take care of handling store's buckets
	return nil
}

func (index *flat) Flush() error {
	// nothing to do here
	// Shard will take care of handling store's buckets
	return nil
}

func (index *flat) Shutdown(ctx context.Context) error {
	// Shard::shutdown will take care of handling store's buckets
	return nil
}

func (index *flat) PrepareForBackup(context.Context) error {
	return nil
}

func (index *flat) ResumeAfterBackup(context.Context) error {
	return nil
}

func (index *flat) SnapshotMutableFiles(ctx context.Context, basePath string, dstFor func(relPath string) string) ([]string, error) {
	fullPath := filepath.Join(index.rootPath, index.getMetadataFile())
	if _, err := os.Stat(fullPath); err != nil {
		// no metadata file yet — nothing to snapshot (mirrors ListFiles)
		return nil, nil
	}

	relPath, err := index.metadataRelPath(basePath)
	if err != nil {
		return nil, fmt.Errorf("metadata relative path: %w", err)
	}

	if err := index.snapshotMetadata(dstFor(relPath)); err != nil {
		return nil, err
	}

	return []string{relPath}, nil
}

func (index *flat) ListFiles(ctx context.Context, basePath string) ([]string, error) {
	var files []string

	fullPath := filepath.Join(index.rootPath, index.getMetadataFile())

	if _, err := os.Stat(fullPath); err == nil {
		relPath, err := index.metadataRelPath(basePath)
		if err != nil {
			return nil, fmt.Errorf("failed to get relative path: %w", err)
		}
		// If the file doesn't exist, we simply don't add it to the list
		files = append(files, relPath)
	}

	return files, nil
}

func (index *flat) metadataRelPath(basePath string) (string, error) {
	fullPath := filepath.Join(index.rootPath, index.getMetadataFile())
	relPath, err := filepath.Rel(basePath, fullPath)
	if err != nil {
		return "", err
	}
	if !filepath.IsLocal(relPath) {
		return "", fmt.Errorf("flat metadata %q is outside backup base %q", fullPath, basePath)
	}
	return relPath, nil
}

func (index *flat) GetKeys(id uint64) (uint64, uint64, error) {
	return 0, 0, errors.Errorf("GetKeys is not supported for flat index")
}

func (index *flat) ValidateBeforeInsert(vector []float32) error {
	if len(vector) == 0 {
		return errors.Errorf("cannot insert vector of dimension 0")
	}

	dims := int(atomic.LoadInt32(&index.dims))

	// no vectors exist
	if dims == 0 {
		return nil
	}

	// check if vector length is the same as existing nodes
	if dims != len(vector) {
		return errors.Errorf("insert called with a vector of the wrong size: %d. Saved length: %d, path: %s",
			len(vector), dims, index.rootPath)
	}

	return nil
}

func (index *flat) Preload(id uint64, vector []float32) {
	if err := index.preload(id, vector); err != nil {
		index.logger.Errorf("preload vector %d into flat index %q: %v", id, index.id, err)
	}
}

// PreloadWithErr is Preload but surfaces the encode/store error instead of only
// logging it, so a caller that must not proceed on a partial re-encode — e.g.
// the dynamic index's interrupted-upgrade recovery, which keeps its retry marker
// until the whole rebuild succeeds — can react to the failure.
func (index *flat) PreloadWithErr(id uint64, vector []float32) error {
	return index.preload(id, vector)
}

func (index *flat) preload(id uint64, vector []float32) error {
	if !index.Compressed() {
		return nil
	}

	switch index.quantizer.Type() {
	case ByteQuantizer:
		vectorQuantized := index.quantizer.EncodeBytes(vector)
		if index.Cached() {
			index.cache.Grow(id)
			index.cache.PreloadBytes(id, vectorQuantized)
		}
		return index.storeCompressedVector(id, vectorQuantized)
	case Uint64Quantizer:
		vectorQuantized := index.quantizer.EncodeUint64(vector)
		if index.Cached() {
			index.cache.Grow(id)
			index.cache.PreloadUint64(id, vectorQuantized)
		}
		slice := make([]byte, len(vectorQuantized)*8)
		return index.storeCompressedVector(id, byteSliceFromUint64Slice(vectorQuantized, slice))
	}

	return nil
}

func (index *flat) PostStartup(ctx context.Context) {
	if !index.Cached() {
		return
	}
	if index.quantizer == nil {
		// no quantizer means nothing was restored from disk: the index
		// starts empty and insert-time preloading keeps the cache complete
		index.cachePrefilled.Store(true)
		return
	}

	// The idea here is to first read everything from disk in one go, then grow
	// the cache just once before inserting all vectors. A previous iteration
	// would grow the cache as part of the cursor loop and this ended up making
	// up 75% of the CPU time needed. This new implementation with two loops is
	// much more efficient and only ever-so-slightly more memory-consuming (about
	// one additional struct per vector while loading. Should be negligible)

	// failure default: a recovered panic must not record a duration
	prefillDone := monitoring.GetStartupMetrics().PrefillStarted()
	prefillErr := errPreloadIncomplete
	defer func() { prefillDone(prefillErr) }()

	before := time.Now()
	bucket, release, err := index.getBucket(index.getCompressedBucketName())
	if err != nil {
		index.logger.Errorf("preload vectors of flat index %q: %v", index.id, err)
		prefillErr = err
		return
	}
	defer release()
	// we expect to be IO-bound, so more goroutines than CPUs is fine, we do
	// however want some kind of relationship to the machine size, so
	// 2*GOMAXPROCS seems like a good default.

	var maxID uint64
	var count int

	// Use the quantizer's FromCompressedBytes method with generic parallel iterator
	if index.quantizer.Type() == Uint64Quantizer {
		// The initial size of 10k is chosen fairly arbitrarily. The cost of growing
		// this slice dynamically should be quite cheap compared to other operations
		// involved here, e.g. disk reads.
		vecs := make([]compressionhelpers.VecAndID[uint64], 0, 10_000)

		it := compressionhelpers.NewParallelIterator(bucket, 2*runtime.GOMAXPROCS(0),
			binary.BigEndian.Uint64, func(compressed []byte, buf *[]uint64) []uint64 {
				return index.quantizer.FromCompressedBytesToUint64(compressed, buf)
			}, index.logger)
		vecsCh, abortedCh := it.IterateAll(ctx)

		for vectors := range vecsCh {
			for _, v := range vectors {
				// if we mix little and big endian IDs by mistake, we might get a very large
				// maxID which would cause us to allocate a huge cache.
				// In that case, we consider that anything larger than a quadrillion is an error
				// and should be skipped.
				if v.Id > 1e15 {
					continue
				}

				vecs = append(vecs, v)
			}
		}
		if <-abortedCh {
			index.logger.WithFields(logrus.Fields{
				"action": "preload_cache",
				"count":  len(vecs),
				"took":   time.Since(before),
			}).Warn("preload vectors aborted")
			prefillErr = errPreloadAborted
			return
		}

		for i := range vecs {
			count++
			if vecs[i].Id > maxID {
				maxID = vecs[i].Id
			}
		}
	} else if index.quantizer.Type() == ByteQuantizer {
		// The initial size of 10k is chosen fairly arbitrarily. The cost of growing
		// this slice dynamically should be quite cheap compared to other operations
		// involved here, e.g. disk reads.
		vecs := make([]compressionhelpers.VecAndID[byte], 0, 10_000)

		it := compressionhelpers.NewParallelIterator(bucket, 2*runtime.GOMAXPROCS(0),
			binary.BigEndian.Uint64, func(compressed []byte, buf *[]byte) []byte {
				return index.quantizer.FromCompressedBytesToBytes(compressed, buf)
			}, index.logger)
		vecsCh, abortedCh := it.IterateAll(ctx)

		for vectors := range vecsCh {
			for _, v := range vectors {
				// if we mix little and big endian IDs by mistake, we might get a very large
				// maxID which would cause us to allocate a huge cache.
				// In that case, we consider that anything larger than a quadrillion is an error
				// and should be skipped.
				if v.Id > 1e15 {
					continue
				}

				vecs = append(vecs, v)
			}
		}
		if <-abortedCh {
			index.logger.WithFields(logrus.Fields{
				"action": "preload_cache",
				"count":  len(vecs),
				"took":   time.Since(before),
			}).Warn("preload vectors aborted")
			prefillErr = errPreloadAborted
			return
		}

		for i := range vecs {
			count++
			if vecs[i].Id > maxID {
				maxID = vecs[i].Id
			}
		}
	}

	if count == 0 {
		// nothing to preload: don't allocate the cache for an empty tenant.
		// The parallel iterator only sees flushed segments, so distinguish a
		// truly empty index (the cache is trivially complete and stays
		// complete via insert-time preloading) from data that only lives in
		// the memtable (the cache must not be trusted for searches).
		c := bucket.Cursor()
		k, _ := c.First()
		c.Close()
		if k == nil {
			index.cachePrefilled.Store(true)
		}
		// nothing was preloaded, so this is not a prefill
		prefillErr = errNothingToPreload
		return
	}

	// Grow cache just once. Growing before LockAll also sizes the cache's
	// lock stripes to the actual tenant size.
	index.cache.Grow(maxID)
	index.cache.LockAll()
	defer index.cache.UnlockAll()

	if index.quantizer.Type() == Uint64Quantizer {
		index.cache.SetSizeAndGrowNoLockUint64(maxID)
		// Re-iterate to preload cache
		it := compressionhelpers.NewParallelIterator(bucket, 2*runtime.GOMAXPROCS(0),
			binary.BigEndian.Uint64, func(compressed []byte, buf *[]uint64) []uint64 {
				return index.quantizer.FromCompressedBytesToUint64(compressed, buf)
			}, index.logger)
		vecsCh, abortedCh := it.IterateAll(ctx)

		for vectors := range vecsCh {
			for _, v := range vectors {
				index.cache.PreloadNoLockUint64(v.Id, v.Vec)
			}
		}
		if <-abortedCh {
			index.logger.WithFields(logrus.Fields{
				"action": "preload_cache",
				"count":  count,
				"took":   time.Since(before),
			}).Warn("preload vectors aborted")
			prefillErr = errPreloadAborted
			return
		}
	} else if index.quantizer.Type() == ByteQuantizer {
		index.cache.SetSizeAndGrowNoLockBytes(maxID)
		// Re-iterate to preload cache
		it := compressionhelpers.NewParallelIterator(bucket, 2*runtime.GOMAXPROCS(0),
			binary.BigEndian.Uint64, func(compressed []byte, buf *[]byte) []byte {
				return index.quantizer.FromCompressedBytesToBytes(compressed, buf)
			}, index.logger)
		vecsCh, abortedCh := it.IterateAll(ctx)

		for vectors := range vecsCh {
			for _, v := range vectors {
				index.cache.PreloadNoLockBytes(v.Id, v.Vec)
			}
		}
		if <-abortedCh {
			index.logger.WithFields(logrus.Fields{
				"action": "preload_cache",
				"count":  count,
				"took":   time.Since(before),
			}).Warn("preload vectors aborted")
			prefillErr = errPreloadAborted
			return
		}
	}

	index.cachePrefilled.Store(true)
	prefillErr = nil

	took := time.Since(before)
	index.logger.WithFields(logrus.Fields{
		"action": "preload_cache",
		"type":   index.compressionType.String(),
		"count":  count,
		"took":   took,
	}).Debugf("pre-loaded %d vectors in %s", count, took)
}

func (index *flat) ContainsDoc(id uint64) bool {
	var bucketName string

	// logic modeled after SearchByVector: the compressed bucket is only
	// guaranteed complete once the quantizer is initialized
	if index.Compressed() {
		bucketName = index.getCompressedBucketName()
	} else {
		bucketName = index.getBucketName()
	}

	bucket, release, err := index.getBucket(bucketName)
	if err != nil {
		return false
	}
	defer release()

	idBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(idBytes, id)
	v, err := bucket.Get(idBytes)
	if v == nil || entlsmkv.IsNotFound(err) {
		return false
	}

	return true
}

func (index *flat) Iterate(fn func(docID uint64) bool) {
	var bucketName string

	// logic modeled after SearchByVector: the compressed bucket is only
	// guaranteed complete once the quantizer is initialized
	if index.Compressed() {
		bucketName = index.getCompressedBucketName()
	} else {
		bucketName = index.getBucketName()
	}

	bucket, release, err := index.getBucket(bucketName)
	if err != nil {
		index.logger.Errorf("iterate flat index %q: %v", index.id, err)
		return
	}
	defer release()

	cursor := bucket.Cursor()
	defer cursor.Close()

	for key, _ := cursor.First(); key != nil; key, _ = cursor.Next() {
		id := binary.BigEndian.Uint64(key)
		if !fn(id) {
			break
		}
	}
}

func newSearchByDistParams(maxLimit int64) *common.SearchByDistParams {
	initialOffset := 0
	initialLimit := common.DefaultSearchByDistInitialLimit

	return common.NewSearchByDistParams(initialOffset, initialLimit, initialOffset+initialLimit, maxLimit)
}

type immutableParameter struct {
	accessor func(c flatent.UserConfig) interface{}
	name     string
}

func validateImmutableField(u immutableParameter,
	previous, next flatent.UserConfig,
) error {
	oldField := u.accessor(previous)
	newField := u.accessor(next)
	if oldField != newField {
		return errors.Errorf("%s is immutable: attempted change from \"%v\" to \"%v\"",
			u.name, oldField, newField)
	}

	return nil
}

func ValidateUserConfigUpdate(initial, updated schemaConfig.VectorIndexConfig) error {
	initialParsed, ok := initial.(flatent.UserConfig)
	if !ok {
		return errors.Errorf("initial is not UserConfig, but %T", initial)
	}

	updatedParsed, ok := updated.(flatent.UserConfig)
	if !ok {
		return errors.Errorf("updated is not UserConfig, but %T", updated)
	}

	immutableFields := []immutableParameter{
		{
			name:     "distance",
			accessor: func(c flatent.UserConfig) interface{} { return c.Distance },
		},
		{
			name:     "pq.cache",
			accessor: func(c flatent.UserConfig) interface{} { return c.PQ.Cache },
		},
		{
			name:     "pq",
			accessor: func(c flatent.UserConfig) interface{} { return c.PQ.Enabled },
		},
		{
			name:     "bq",
			accessor: func(c flatent.UserConfig) interface{} { return c.BQ.Enabled },
		},
		{
			name:     "rq",
			accessor: func(c flatent.UserConfig) interface{} { return c.RQ.Enabled },
		},
		{
			name:     "rq.bits",
			accessor: func(c flatent.UserConfig) interface{} { return c.RQ.Bits },
		},
		// as of v1.25.2, updating the BQ cache setting is now possible.
		// Note that the change does not take effect until the tenant is
		// reloaded, either from a complete restart or from
		// activating/deactivating it.
	}

	for _, u := range immutableFields {
		if err := validateImmutableField(u, initialParsed, updatedParsed); err != nil {
			return err
		}
	}
	return nil
}

func (index *flat) AlreadyIndexed() uint64 {
	return atomic.LoadUint64(&index.count)
}

func (index *flat) QueryVectorDistancer(queryVector []float32) common.QueryVectorDistancer {
	var distFunc func(nodeID uint64) (float32, error)
	queryVector = index.normalized(queryVector)
	defaultDistFunc := func(nodeID uint64) (float32, error) {
		vec, err := index.vectorById(nodeID)
		if err != nil {
			return 0, err
		}
		dist, err := index.distancerProvider.SingleDist(queryVector, float32SliceFromByteSlice(vec, make([]float32, len(vec)/4)))
		if err != nil {
			return 0, err
		}
		return dist, nil
	}
	switch index.compressionType {
	case CompressionBQ, CompressionRQ1, CompressionRQ8:
		// the quantized paths below dereference the quantizer, which for RQ
		// only exists once Compressed() reports true; fall back to
		// full-precision distances from the uncompressed bucket until then
		if index.cache == nil || !index.Compressed() {
			distFunc = defaultDistFunc
		} else {
			// For RQ-1 bit, use NewDistancer to get 5-bit query quantization for better accuracy
			// This matches HNSW behavior where queries use higher precision than data vectors
			if index.compressionType == CompressionRQ1 && index.quantizer.Type() == Uint64Quantizer {
				// Create a distancer that uses 5-bit query quantization
				distancer := index.quantizer.(*BinaryRotationalQuantizerWrapper).NewDistancer(queryVector)
				distFunc = func(nodeID uint64) (float32, error) {
					// the window guard only makes sense on a complete cache,
					// where an id beyond it cannot exist; on an incomplete
					// cache, Get below falls back to disk
					if cacheLen := index.cache.Len(); index.cachePrefilled.Load() && int32(nodeID) > cacheLen {
						return -1, fmt.Errorf("node %v is larger than the cache size %v", nodeID, cacheLen)
					}
					vec, err := index.cache.uint64Cache.Get(context.Background(), nodeID)
					if err != nil {
						return 0, err
					}
					if len(vec) == 0 {
						return -1, fmt.Errorf("node %v not found", nodeID)
					}
					return distancer.Distance(vec)
				}
			} else {
				// Pre-encode query vector once for performance (for other quantizers)
				var queryVecEncodeUint64 []uint64
				var queryVecEncodeBytes []byte

				if index.quantizer.Type() == Uint64Quantizer {
					queryVecEncodeUint64 = index.quantizer.EncodeUint64(queryVector)
				} else if index.quantizer.Type() == ByteQuantizer {
					queryVecEncodeBytes = index.quantizer.EncodeBytes(queryVector)
				}

				distFunc = func(nodeID uint64) (float32, error) {
					// the window guard only makes sense on a complete cache,
					// where an id beyond it cannot exist; on an incomplete
					// cache, Get below falls back to disk
					if cacheLen := index.cache.Len(); index.cachePrefilled.Load() && int32(nodeID) > cacheLen {
						return -1, fmt.Errorf("node %v is larger than the cache size %v", nodeID, cacheLen)
					}
					if index.quantizer.Type() == Uint64Quantizer {
						vec, err := index.cache.uint64Cache.Get(context.Background(), nodeID)
						if err != nil {
							return 0, err
						}
						if len(vec) == 0 {
							return -1, fmt.Errorf("node %v not found", nodeID)
						}
						return index.quantizer.DistanceBetweenUint64Vectors(vec, queryVecEncodeUint64)
					} else if index.quantizer.Type() == ByteQuantizer {
						vec, err := index.cache.byteCache.Get(context.Background(), nodeID)
						if err != nil {
							return 0, err
						}
						if len(vec) == 0 {
							return -1, fmt.Errorf("node %v not found", nodeID)
						}
						return index.quantizer.DistanceBetweenByteVectors(vec, queryVecEncodeBytes)
					}
					return 0, fmt.Errorf("unsupported quantizer data type: %v", index.quantizer.Type())
				}
			}
		}
	default:
		distFunc = func(nodeID uint64) (float32, error) {
			vec, err := index.vectorById(nodeID)
			if err != nil {
				return 0, err
			}
			dist, err := index.distancerProvider.SingleDist(queryVector, float32SliceFromByteSlice(vec, make([]float32, len(vec)/4)))
			if err != nil {
				return 0, err
			}
			return dist, nil
		}
	}
	return common.QueryVectorDistancer{DistanceFunc: distFunc}
}

func (index *flat) Type() common.IndexType {
	return common.IndexTypeFlat
}

func (index *flat) CompressionStats() compressionhelpers.CompressionStats {
	// the quantizer is published before the compressed flag, so a set flag makes
	// this lock-free read safe
	if !index.Compressed() {
		return compressionhelpers.UncompressedStats{}
	}
	return index.quantizer.Stats()
}

func (h *flat) ShouldUpgrade() (bool, int) {
	return false, 0
}

func (h *flat) Upgrade(callback func()) error {
	return nil
}

func (h *flat) Upgraded() bool {
	return false
}

// flat never restructures on disk; the flat→HNSW transition is owned by dynamic.
func (h *flat) UpgradeInProgress() bool {
	return false
}
