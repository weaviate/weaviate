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
	"math/rand"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/priorityqueue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/cache"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/multivector"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	"github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex/compression"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/memwatch"
)

type hnsw struct {
	// global lock to prevent concurrent map read/write, etc.
	sync.RWMutex

	// certain operations related to deleting, such as finding a new entrypoint
	// can only run sequentially, this separate lock helps assuring this without
	// blocking the general usage of the hnsw index
	deleteLock *sync.Mutex

	tombstoneLock *sync.RWMutex

	// prevents tombstones cleanup to be performed in parallel with index reset operation
	resetLock *sync.RWMutex
	// indicates whether reset operation occurred or not - if so tombstones cleanup method
	// is aborted as it makes no sense anymore
	resetCtx       context.Context
	resetCtxCancel context.CancelFunc

	// indicates the index is shutting down
	shutdownCtx       context.Context
	shutdownCtxCancel context.CancelFunc
	// prefillWg tracks the background cache prefill so Shutdown can wait for it.
	// The prefiller reads the shard's objects bucket, and the shard tears that
	// bucket down as soon as the vector indexes report they are shut.
	prefillWg sync.WaitGroup

	// make sure the very first insert happens just once, otherwise we
	// accidentally overwrite previous entrypoints on parallel imports on an
	// empty graph
	initialInsertOnce *sync.Once

	// Each node should not have more edges than this number
	maximumConnections int

	// Nodes in the lowest level have a separate (usually higher) max connection
	// limit
	maximumConnectionsLayerZero int

	// the current maximum can be smaller than the configured maximum because of
	// the exponentially decaying layer function. The initial entry is started at
	// layer 0, but this has the chance to grow with every subsequent entry
	currentMaximumLayer int

	// this is a point on the highest level, if we insert a new point with a
	// higher level it will become the new entry point. Note tat the level of
	// this point is always currentMaximumLayer
	entryPointID uint64

	// ef parameter used in construction phases, should be higher than ef during querying
	efConstruction int

	// ef at search time
	ef int64

	// only used if ef=-1
	efMin    int64
	efMax    int64
	efFactor int64

	// on filtered searches with less than n elements, perform flat search
	flatSearchCutoff      int64
	flatSearchConcurrency int

	levelNormalizer float64

	nodes []*vertex

	vectorForID                       common.VectorForID[float32]
	TempMultiVectorForIDThunk         common.TempVectorForID[[]float32]
	GetViewThunk                      common.GetViewThunk
	TempVectorForIDWithViewThunk      common.TempVectorForIDWithView[float32]
	TempMultiVectorForIDWithViewThunk common.TempVectorForIDWithView[[]float32]
	multiVectorForID                  common.MultiVectorForID
	trackDimensionsOnce               sync.Once
	trackMuveraOnce                   sync.Once
	trackRQOnce                       sync.Once
	dims                              atomic.Int32

	cache               cache.Cache[float32]
	waitForCachePrefill bool
	cachePrefilled      atomic.Bool
	releaseVectorsOnce  sync.Once

	commitLog CommitLogger

	// a lookup of current tombstones (i.e. nodes that have received a tombstone,
	// but have not been cleaned up yet) Cleanup is the process of removal of all
	// outgoing edges to the tombstone as well as deleting the tombstone itself.
	// This process should happen periodically.
	tombstones map[uint64]struct{}

	tombstoneCleanupCallbackCtrl cyclemanager.CycleCallbackCtrl

	// // for distributed spike, can be used to call a insertExternal on a different graph
	// insertHook func(node, targetLevel int, neighborsAtLevel map[int][]uint32)

	id       string
	rootPath string

	logger                 logrus.FieldLogger
	distancerProvider      distancer.Provider
	multiDistancerProvider distancer.Provider
	pools                  *pools

	// distancesNonNegative is true for distance metrics that never produce
	// negative values (geo, l2, cosine, manhattan, hamming — but not dot
	// product, whose distance is the negated dot product). It gates the
	// mass-duplicate shortcut in selectNeighborsHeuristic, whose soundness
	// rests solely on distances being >= 0.
	distancesNonNegative bool

	forbidFlat bool // mostly used in testing scenarios where we want to use the index even in scenarios where we typically wouldn't

	metrics       *Metrics
	insertMetrics *insertMetrics

	randFunc func() float64 // added to temporarily get rid on flakiness in tombstones related tests. to be removed after fixing WEAVIATE-179

	// The deleteVsInsertLock makes sure that there are no concurrent delete and
	// insert operations happening. It uses an RW-Mutex with:
	//
	// RLock -> Insert operations, this means any number of import operations can
	// happen concurrently.
	//
	// Lock -> Delete operation. This means only a single delete operation can
	// occur at a time, no insert operation can occur simultaneously with a
	// delete. Since the delete is cheap (just marking the node as deleted), the
	// single-threadedness of deletes is not a big problem.
	//
	// This lock was introduced as part of
	// https://github.com/weaviate/weaviate/issues/2194
	//
	// See
	// https://github.com/weaviate/weaviate/pull/2191#issuecomment-1242726787
	// where we ran performance tests to make sure introducing this lock has no
	// negative impact on performance.
	deleteVsInsertLock sync.RWMutex

	compressed atomic.Bool
	// compressing spans Upgrade() through compressThenCallback completion;
	// HaltForTransfer reads it via UpgradeInProgress() to defer a replica movement.
	compressing atomic.Bool
	// compressWg tracks the compression goroutine so Shutdown can wait for it
	compressWg   sync.WaitGroup
	doNotRescore bool
	// configuredFilterStrategy holds the FilterStrategy enum value from the
	// user config (SWEEPING, ACORN or PATHSEER) as one atomic word, so a
	// concurrent search during a config update always observes either the
	// old or the new strategy — never a torn combination of two booleans.
	configuredFilterStrategy atomic.Int32
	acornFilterRatio         float64

	compressor compressionhelpers.VectorCompressor
	pqConfig   ent.PQConfig
	bqConfig   ent.BQConfig
	sqConfig   ent.SQConfig
	rqConfig   ent.RQConfig
	rqActive   atomic.Bool
	// rescoring compressed vectors is disk-bound. On cold starts, we cannot
	// rescore sequentially, as that would take very long. This setting allows us
	// to define the rescoring concurrency.
	rescoreConcurrency int

	compressActionLock    *sync.RWMutex
	className             string
	shardName             string
	VectorForIDThunk      common.VectorForID[float32]
	MultiVectorForIDThunk common.VectorForID[[]float32]
	vectorFromObject      VectorFromObject
	shardedNodeLocks      *common.ShardedRWLocks
	store                 *lsmkv.Store

	allocChecker              memwatch.AllocChecker
	tombstoneMemCheckInterval time.Duration
	tombstoneCleanupRunning   atomic.Bool

	visitedListPoolMaxSize int

	asyncIndexingEnabled bool

	// only used for multivector mode
	multivector       atomic.Bool
	muvera            atomic.Bool
	muveraEncoder     *multivector.MuveraEncoder
	docIDVectors      map[uint64][]uint64
	vecIDcounter      uint64
	maxDocID          uint64
	makeBucketOptions lsmkv.MakeBucketOptions

	fs common.FS
}

func (h *hnsw) Get(id uint64) ([]float32, error) {
	if !h.compressed.Load() {
		return h.cache.Get(context.Background(), id)
	}
	return h.compressor.Get(id)
}

// GetCompressedVector retrieves the compressed vector for a given ID.
// The index must be compressed, otherwise an error is returned.
func GetCompressedVector[T byte | uint64](h *hnsw, id uint64) ([]T, error) {
	if !h.compressed.Load() {
		return nil, errors.New("index is not compressed")
	}

	v, err := h.compressor.GetCompressed(id)
	if err != nil {
		return nil, err
	}

	return v.([]T), nil
}

type CommitLogger interface {
	ID() string
	AddNode(id uint64, level uint16) error
	SetEntryPointWithMaxLayer(id uint64, level int) error
	AddLinkAtLevel(nodeid uint64, level int, target uint64) error
	ReplaceLinksAtLevel(nodeid uint64, level int, targets []uint64) error
	AddTombstone(nodeid uint64) error
	RemoveTombstone(nodeid uint64) error
	DeleteNode(nodeid uint64) error
	ClearLinks(nodeid uint64) error
	ClearLinksAtLevel(nodeid uint64, level uint16) error
	Reset() error
	Drop(ctx context.Context) error
	Flush() error
	Shutdown(ctx context.Context) error
	RootPath() string
	PrepareForBackup(bool) error
	// ActiveFilePath returns the absolute path of the file the writer would
	// append to right now. The lookup happens under the commit-logger mutex,
	// so it reflects the live append target at the moment of the call. The
	// backup path uses this to exclude the active file by identity rather
	// than by transient state (size==0): once any worker write hits the new
	// file between PrepareForBackup and ListFiles, size==0 stops being a
	// reliable witness that "this file is the writer's append target".
	ActiveFilePath() string
	AddPQCompression(compression.PQData) error
	AddSQCompression(compression.SQData) error
	AddMuvera(multivector.MuveraData) error
	AddRQCompression(compression.RQData) error
	AddBRQCompression(compression.BRQData) error
	InitMaintenance()
}

type BufferedLinksLogger interface {
	AddLinkAtLevel(nodeid uint64, level int, target uint64) error
	ReplaceLinksAtLevel(nodeid uint64, level int, targets []uint64) error
	Close() error // Close should Flush and Close
}

type MakeCommitLogger func(opts ...CommitlogOption) (CommitLogger, error)

type HNSW = hnsw

// New creates a new HNSW index, the commit logger is provided through a thunk
// (a function which can be deferred). This is because creating a commit logger
// opens files for writing. However, checking whether a file is present, is a
// criterium for the index to see if it has to recover from disk or if its a
// truly new index. So instead the index is initialized, with un-biased disk
// checks first and only then is the commit logger created
// filterStrategyFromConfig maps the user-config string to the traversal
// enum; unknown values (validated upstream) fall back to sweeping.
func filterStrategyFromConfig(s string) FilterStrategy {
	switch s {
	case ent.FilterStrategyAcorn:
		return ACORN
	case ent.FilterStrategyPathseer:
		return PATHSEER
	default:
		return SWEEPING
	}
}

func New(cfg Config, uc ent.UserConfig,
	tombstoneCallbacks cyclemanager.CycleCallbackGroup, store *lsmkv.Store,
) (*HNSW, error) {
	if err := cfg.Validate(); err != nil {
		return nil, errors.Wrap(err, "invalid config")
	}

	// index_id before anything is built from cfg.Logger (cache, compressors):
	// a centroid graph or geo index inherits its owner's id and must override it
	cfg.Logger = common.LoggerOrDiscard(cfg.Logger).WithField("index_id", cfg.ID)

	if cfg.AllocChecker == nil {
		// Insert paths call CheckAlloc unconditionally; a caller that does not
		// wire a checker (tests, tools) gets the no-op monitor instead of a
		// nil-pointer panic on the first batch.
		cfg.AllocChecker = memwatch.NewDummyMonitor()
	}

	normalizeOnRead := cfg.DistanceProvider.Type() == "cosine-dot"

	var vectorCache cache.Cache[float32]

	var muveraEncoder *multivector.MuveraEncoder
	if uc.Multivector.Enabled && !uc.Multivector.MuveraEnabled() {
		vectorCache = cache.NewShardedMultiFloat32LockCache(cfg.MultiVectorForIDThunk, uc.VectorCacheMaxObjects,
			cfg.Logger, normalizeOnRead, cache.DefaultDeletionInterval, cfg.AllocChecker)
	} else {
		if uc.Multivector.MuveraEnabled() {
			muveraEncoder = multivector.NewMuveraEncoder(uc.Multivector.MuveraConfig, store)
			err := store.CreateOrLoadBucket(
				context.Background(),
				helpers.MuveraBucketName(cfg.ID),
				cfg.MakeBucketOptions(lsmkv.StrategyReplace)...,
			)
			if err != nil {
				return nil, errors.Wrapf(err, "Create or load bucket (muvera store)")
			}
			muveraVectorForID := func(ctx context.Context, id uint64) ([]float32, error) {
				return muveraEncoder.GetMuveraVectorForID(id, helpers.MuveraBucketName(cfg.ID))
			}
			vectorCache = cache.NewShardedFloat32LockCache(
				muveraVectorForID, cfg.MultiVectorForIDThunk, uc.VectorCacheMaxObjects, 1, cfg.Logger,
				normalizeOnRead, cache.DefaultDeletionInterval, cfg.AllocChecker)

		} else {
			vectorCache = cache.NewShardedFloat32LockCache(cfg.VectorForIDThunk, cfg.MultiVectorForIDThunk, uc.VectorCacheMaxObjects, 1, cfg.Logger,
				normalizeOnRead, cache.DefaultDeletionInterval, cfg.AllocChecker)
		}
	}
	resetCtx, resetCtxCancel := context.WithCancel(context.Background())
	shutdownCtx, shutdownCtxCancel := context.WithCancel(context.Background())
	index := &hnsw{
		maximumConnections: uc.MaxConnections,

		// inspired by original paper and other implementations
		maximumConnectionsLayerZero: 2 * uc.MaxConnections,

		// inspired by c++ implementation
		levelNormalizer:       1 / math.Log(float64(uc.MaxConnections)),
		efConstruction:        uc.EFConstruction,
		flatSearchCutoff:      int64(uc.FlatSearchCutoff),
		flatSearchConcurrency: max(cfg.FlatSearchConcurrency, 1),
		acornFilterRatio:      cfg.AcornFilterRatio,
		nodes:                 make([]*vertex, cache.InitialSize),
		cache:                 vectorCache,
		waitForCachePrefill:   cfg.WaitForCachePrefill,
		cachePrefilled:        atomic.Bool{}, // Will be set appropriately in init()
		vectorForID:           vectorCache.Get,
		multiVectorForID:      vectorCache.MultiGet,
		id:                    cfg.ID,
		rootPath:              cfg.RootPath,
		tombstones:            map[uint64]struct{}{},
		logger:                cfg.Logger,
		distancerProvider:     cfg.DistanceProvider,
		deleteLock:            &sync.Mutex{},
		tombstoneLock:         &sync.RWMutex{},
		resetLock:             &sync.RWMutex{},
		resetCtx:              resetCtx,
		resetCtxCancel:        resetCtxCancel,
		shutdownCtx:           shutdownCtx,
		shutdownCtxCancel:     shutdownCtxCancel,
		initialInsertOnce:     &sync.Once{},

		ef:       int64(uc.EF),
		efMin:    int64(uc.DynamicEFMin),
		efMax:    int64(uc.DynamicEFMax),
		efFactor: int64(uc.DynamicEFFactor),

		metrics:   newMetrics(cfg.PrometheusMetrics, cfg.ClassName, cfg.ShardName, cfg.HFreshMode),
		shardName: cfg.ShardName,

		randFunc:                          rand.Float64,
		compressActionLock:                &sync.RWMutex{},
		className:                         cfg.ClassName,
		VectorForIDThunk:                  cfg.VectorForIDThunk,
		MultiVectorForIDThunk:             cfg.MultiVectorForIDThunk,
		TempMultiVectorForIDThunk:         cfg.TempMultiVectorForIDThunk,
		GetViewThunk:                      cfg.GetViewThunk,
		TempVectorForIDWithViewThunk:      cfg.TempVectorForIDWithViewThunk,
		TempMultiVectorForIDWithViewThunk: cfg.TempMultiVectorForIDWithViewThunk,
		pqConfig:                          uc.PQ,
		bqConfig:                          uc.BQ,
		sqConfig:                          uc.SQ,
		rqConfig:                          uc.RQ,
		rescoreConcurrency:                2 * runtime.GOMAXPROCS(0), // our default for IO-bound activties
		shardedNodeLocks:                  common.NewDefaultShardedRWLocks(),
		vectorFromObject:                  cfg.VectorFromObject,

		store:                     store,
		allocChecker:              cfg.AllocChecker,
		tombstoneMemCheckInterval: 500 * time.Millisecond,
		visitedListPoolMaxSize:    cfg.VisitedListPoolMaxSize,
		asyncIndexingEnabled:      cfg.AsyncIndexingEnabled,

		docIDVectors:      make(map[uint64][]uint64),
		muveraEncoder:     muveraEncoder,
		makeBucketOptions: cfg.MakeBucketOptions,
		fs:                common.NewOSFS(),
	}
	index.configuredFilterStrategy.Store(int32(filterStrategyFromConfig(uc.FilterStrategy)))

	index.multivector.Store(uc.Multivector.Enabled)
	index.muvera.Store(uc.Multivector.MuveraEnabled())

	switch cfg.DistanceProvider.Type() {
	case "geo", "l2-squared", "cosine-dot", "manhattan", "hamming":
		// these metrics never produce negative distances (cosine distance
		// is 1 - dot of normalized vectors, clamped to >= 0 by import-time
		// normalization). Dot product does not qualify: its distance is
		// the negated dot product, which is negative for similar vectors.
		index.distancesNonNegative = true
	}

	if uc.BQ.Enabled {
		var err error
		if uc.Multivector.Enabled && !uc.Multivector.MuveraEnabled() {
			index.compressor, err = compressionhelpers.NewBQMultiCompressor(
				index.distancerProvider, uc.VectorCacheMaxObjects, cfg.Logger, store,
				cfg.MakeBucketOptions, cfg.AllocChecker, index.compressedBucketName(), index.multiVectorForNodeID)
		} else {
			index.compressor, err = compressionhelpers.NewBQCompressor(
				index.distancerProvider, uc.VectorCacheMaxObjects, cfg.Logger, store,
				cfg.MakeBucketOptions, cfg.AllocChecker, index.compressedBucketName(), index.vectorForID)
		}
		if err != nil {
			return nil, err
		}
		index.compressed.Store(true)
		index.cache.Drop()
		index.cache = nil
	}

	if uc.RQ.Enabled && !uc.RQ.Centering {
		// Centered RQ needs a training pass to fit the mean, so it activates
		// via the deferred (PQ/SQ-style) upgrade path
		index.rqActive.Store(true)
	}

	if uc.Multivector.Enabled {
		index.multiDistancerProvider = distancer.NewDotProductProvider()
		if !uc.Multivector.MuveraEnabled() {
			err := index.store.CreateOrLoadBucket(
				context.Background(),
				helpers.MVMappingsBucketName(cfg.ID),
				cfg.MakeBucketOptions(lsmkv.StrategyReplace)...,
			)
			if err != nil {
				return nil, errors.Wrapf(err, "Create or load bucket (multivector store)")
			}
		}
	}

	if err := index.init(cfg); err != nil {
		return nil, errors.Wrapf(err, "init index %q", index.id)
	}

	// TODO common_cycle_manager move to poststartup?
	id := strings.Join([]string{
		"hnsw", "tombstone_cleanup",
		index.className, index.shardName, index.id,
	}, "/")
	index.tombstoneCleanupCallbackCtrl = tombstoneCallbacks.Register(id, index.tombstoneCleanup,
		cyclemanager.WithIntervals(cyclemanager.NewFixedIntervals(time.Duration(uc.CleanupIntervalSeconds)*time.Second)))
	index.insertMetrics = newInsertMetrics(index.metrics)

	return index, nil
}

// compressedBucketName names the quantized-vectors bucket from the physical
// ID, the same way flat, dynamic and hfresh name their storage.
func (h *hnsw) compressedBucketName() string {
	return helpers.CompressedBucketNameForID(h.id)
}

// TODO: use this for incoming replication
// func (h *hnsw) insertFromExternal(nodeId, targetLevel int, neighborsAtLevel map[int][]uint32) {
// 	defer m.addBuildingReplication(time.Now())

// 	// randomly introduce up to 50ms delay to account for network slowness
// 	time.Sleep(time.Duration(rand.Intn(500)) * time.Millisecond)

// 	var node *hnswVertex
// 	h.RLock()
// 	total := len(h.nodes)
// 	if total > nodeId {
// 		node = h.nodes[nodeId] // it could be that we implicitly added this node already because it was referenced
// 	}
// 	h.RUnlock()

// 	if node == nil {
// 		node = &hnswVertex{
// 			id:          nodeId,
// 			connections: make(map[int][]uint32),
// 			level:       targetLevel,
// 		}
// 	} else {
// 		node.level = targetLevel
// 	}

// 	if total == 0 {
// 		h.Lock()
// 		h.commitLog.SetEntryPointWithMaxLayer(node.id, 0)
// 		h.entryPointID = node.id
// 		h.currentMaximumLayer = 0
// 		node.connections = map[int][]uint32{}
// 		node.level = 0
// 		// h.nodes = make([]*hnswVertex, 100000)
// 		h.commitLog.AddNode(node)
// 		h.nodes[node.id] = node
// 		h.Unlock()
// 		return
// 	}

// 	currentMaximumLayer := h.currentMaximumLayer
// 	h.Lock()
// 	h.nodes[nodeId] = node
// 	h.commitLog.AddNode(node)
// 	h.Unlock()

// 	for level := min(targetLevel, currentMaximumLayer); level >= 0; level-- {
// 		neighbors := neighborsAtLevel[level]

// 		for _, neighborID := range neighbors {
// 			h.RLock()
// 			neighbor := h.nodes[neighborID]
// 			if neighbor == nil {
// 				// due to everything being parallel it could be that the linked neighbor
// 				// doesn't exist yet
// 				h.nodes[neighborID] = &hnswVertex{
// 					id:          int(neighborID),
// 					connections: make(map[int][]uint32),
// 				}
// 				neighbor = h.nodes[neighborID]
// 			}
// 			h.RUnlock()

// 			neighbor.linkAtLevel(level, uint32(nodeId), h.commitLog)
// 			node.linkAtLevel(level, uint32(neighbor.id), h.commitLog)

// 			neighbor.RLock()
// 			currentConnections := neighbor.connections[level]
// 			neighbor.RUnlock()

// 			maximumConnections := h.maximumConnections
// 			if level == 0 {
// 				maximumConnections = h.maximumConnectionsLayerZero
// 			}

// 			if len(currentConnections) <= maximumConnections {
// 				// nothing to do, skip
// 				continue
// 			}

// 			// TODO: support both neighbor selection algos
// 			updatedConnections := h.selectNeighborsSimpleFromId(nodeId, currentConnections, maximumConnections)

// 			neighbor.Lock()
// 			h.commitLog.ReplaceLinksAtLevel(neighbor.id, level, updatedConnections)
// 			neighbor.connections[level] = updatedConnections
// 			neighbor.Unlock()
// 		}
// 	}

// 	if targetLevel > h.currentMaximumLayer {
// 		h.Lock()
// 		h.commitLog.SetEntryPointWithMaxLayer(nodeId, targetLevel)
// 		h.entryPointID = nodeId
// 		h.currentMaximumLayer = targetLevel
// 		h.Unlock()
// 	}

// }

func (h *hnsw) findBestEntrypointForNode(ctx context.Context, currentMaxLevel, targetLevel int,
	entryPointID uint64, nodeVec []float32, distancer compressionhelpers.CompressorDistancer,
) (uint64, error) {
	// in case the new target is lower than the current max, we need to search
	// each layer for a better candidate and update the candidate
	for level := currentMaxLevel; level > targetLevel; level-- {
		eps := priorityqueue.NewMin[any](1)
		var dist float32
		var err error
		if h.compressed.Load() {
			dist, err = distancer.DistanceToNode(entryPointID)
		} else {
			dist, err = h.distToNode(distancer, entryPointID, nodeVec)
		}

		if err != nil {
			var e storobj.ErrNotFound
			if errors.As(err, &e) {
				h.handleDeletedNode(e.DocID, "findBestEntrypointForNode")
				continue
			}
			return 0, errors.Wrapf(err,
				"calculate distance between insert node and entry point at level %d", level)
		}

		eps.Insert(entryPointID, dist)
		res, err := h.searchLayerByVectorWithDistancer(ctx, nodeVec, eps, 1, level, nil, distancer)
		if err != nil {
			return 0,
				errors.Wrapf(err, "update candidate: search layer at level %d", level)
		}
		if res.Len() > 0 {
			// if we could find a new entrypoint, use it
			// in case everything was tombstoned, stick with the existing one
			elem := res.Pop()
			n := h.nodeByID(elem.ID)
			if n != nil && !n.isUnderMaintenance() {
				// but not if the entrypoint is under maintenance
				entryPointID = elem.ID
			}
		}

		h.pools.pqResults.Put(res)
	}

	return entryPointID, nil
}

func (h *hnsw) distBetweenNodes(a, b uint64) (float32, error) {
	if h.compressed.Load() {
		dist, err := h.compressor.DistanceBetweenCompressedVectorsFromIDs(context.Background(), a, b)
		if err != nil {
			return 0, err
		}

		return dist, nil
	}

	// TODO: introduce single search/transaction context instead of spawning new
	// ones
	vecA, errA := h.vectorForID(context.Background(), a)

	if errA != nil {
		var e storobj.ErrNotFound
		if errors.As(errA, &e) {
			h.handleDeletedNode(e.DocID, "distBetweenNodes")
			return 0, nil
		}
		// not a typed error, we can recover from, return with err
		return 0, errors.Wrapf(errA,
			"could not get vector of object at docID %d", a)
	}

	if len(vecA) == 0 {
		return 0, fmt.Errorf("got a nil or zero-length vector at docID %d", a)
	}

	vecB, errB := h.vectorForID(context.Background(), b)

	if errB != nil {
		var e storobj.ErrNotFound
		if errors.As(errB, &e) {
			h.handleDeletedNode(e.DocID, "distBetweenNodes")
			return 0, nil
		}
		// not a typed error, we can recover from, return with err
		return 0, errors.Wrapf(errB,
			"could not get vector of object at docID %d", b)
	}

	if len(vecB) == 0 {
		return 0, fmt.Errorf("got a nil or zero-length vector at docID %d", b)
	}

	return h.distancerProvider.SingleDist(vecA, vecB)
}

func (h *hnsw) distToNode(distancer compressionhelpers.CompressorDistancer, node uint64, vecB []float32) (float32, error) {
	if h.compressed.Load() {
		dist, err := distancer.DistanceToNode(node)
		if err != nil {
			var e storobj.ErrNotFound
			if errors.As(err, &e) {
				h.handleDeletedNode(e.DocID, "distToNode")
			}
			return 0, err
		}

		return dist, nil
	}

	// TODO: introduce single search/transaction context instead of spawning new
	// ones
	var vecA []float32
	var err error
	vecA, err = h.vectorForID(context.Background(), node)
	if err != nil {
		var e storobj.ErrNotFound
		if errors.As(err, &e) {
			h.handleDeletedNode(e.DocID, "distBetweenNodeAndVec")
			return 0, err
		}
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

	return h.distancerProvider.SingleDist(vecA, vecB)
}

func (h *hnsw) isEmpty() bool {
	h.RLock()
	defer h.RUnlock()

	empty := func() bool {
		h.shardedNodeLocks.RLock(h.entryPointID)
		defer h.shardedNodeLocks.RUnlock(h.entryPointID)

		return h.isEmptyUnlocked()
	}()
	if !empty {
		return false
	}

	// a nil entrypoint slot is not proof of emptiness: cleanup can remove a
	// stranded entrypoint while live nodes remain
	h.shardedNodeLocks.RLockAll()
	defer h.shardedNodeLocks.RUnlockAll()

	return !h.hasLiveNodesUnlocked()
}

func (h *hnsw) isEmptyUnlocked() bool {
	return h.entryPointID >= uint64(len(h.nodes)) || h.nodes[h.entryPointID] == nil
}

// callers must hold h.RLock and all sharded node locks
func (h *hnsw) hasLiveNodesUnlocked() bool {
	for _, node := range h.nodes {
		if node != nil {
			return true
		}
	}
	return false
}

func (h *hnsw) nodeByID(id uint64) *vertex {
	h.RLock()
	defer h.RUnlock()

	if id >= uint64(len(h.nodes)) {
		// See https://github.com/weaviate/weaviate/issues/1838 for details.
		// This could be after a crash recovery when the object store is "further
		// ahead" than the hnsw index and we receive a delete request
		return nil
	}

	h.shardedNodeLocks.RLock(id)
	defer h.shardedNodeLocks.RUnlock(id)

	return h.nodes[id]
}

// nodeAbsent reports whether id has no live vertex (out of range or a nil
// slot). It takes only the single node-shard read lock for id and holds no
// other lock, so callers may safely acquire tombstoneLock afterwards without
// inverting the delete/reset lock order.
func (h *hnsw) nodeAbsent(id uint64) bool {
	h.shardedNodeLocks.RLock(id)
	defer h.shardedNodeLocks.RUnlock(id)

	return id >= uint64(len(h.nodes)) || h.nodes[id] == nil
}

// docIDVectorExists reports whether a multivector docID maps to any vector.
// It preserves the node-shard read-lock scope the ACORN seed loop used for
// this map read while keeping that scope off the subsequent distToNode call.
func (h *hnsw) docIDVectorExists(id uint64) bool {
	h.shardedNodeLocks.RLock(id)
	defer h.shardedNodeLocks.RUnlock(id)

	_, exists := h.docIDVectors[id]
	return exists
}

// Drop stops the index exactly as Shutdown does, then removes the commit log's
// files. Dropping before stopping would leave the maintenance cycles and the
// tombstone cleanup running against state being torn down underneath them.
func (h *hnsw) Drop(ctx context.Context) error {
	if err := h.Shutdown(ctx); err != nil {
		return errors.Wrap(err, "hnsw drop")
	}

	if err := h.commitLog.Drop(ctx); err != nil {
		return errors.Wrap(err, "commit log drop")
	}

	return nil
}

func (h *hnsw) Shutdown(ctx context.Context) error {
	h.shutdownCtxCancel()
	h.prefillWg.Wait()
	// before the commit log shuts down, so a finishing compression can persist
	h.compressWg.Wait()

	ec := errorcompounder.New()
	// a tombstone cleanup cycle writes to the commit log, so it stops before the log closes
	ec.AddWrapf(h.tombstoneCleanupCallbackCtrl.Unregister(ctx), "unregister tombstone cleanup cycle")
	ec.AddWrapf(h.commitLog.Shutdown(ctx), "shutdown commit log")

	// release the vectors even if the steps above failed, otherwise a failed
	// teardown keeps the whole cache in memory
	ec.Add(h.releaseVectors())

	return ec.ToError()
}

// releaseVectors frees the vectors held in memory. Only the first call does the
// work: dropping a cache notifies a goroutine that exits on the first
// notification, so a repeated drop would block forever.
func (h *hnsw) releaseVectors() error {
	var err error
	h.releaseVectorsOnce.Do(func() {
		// compression holds this lock for its whole run; without waiting for
		// it, shutdown drops the float32 cache and leaves the compressed one
		// that compression fills afterwards
		h.compressActionLock.RLock()
		defer h.compressActionLock.RUnlock()
		if h.compressed.Load() {
			err = errors.Wrap(h.compressor.Drop(), "drop compressed store")
		} else {
			h.cache.Drop()
		}
	})
	return err
}

func (h *hnsw) Flush() error {
	return h.commitLog.Flush()
}

func (h *hnsw) Entrypoint() uint64 {
	h.RLock()
	defer h.RUnlock()

	return h.entryPointID
}

func (h *hnsw) ContainsDoc(docID uint64) bool {
	if h.Multivector() && !h.muvera.Load() {
		h.RLock()
		vecIds, exists := h.docIDVectors[docID]
		h.RUnlock()
		return exists && !h.hasTombstones(vecIds)
	}

	h.RLock()
	h.shardedNodeLocks.RLock(docID)
	exists := len(h.nodes) > int(docID) && h.nodes[docID] != nil
	h.shardedNodeLocks.RUnlock(docID)
	h.RUnlock()

	return exists && !h.hasTombstone(docID)
}

// HasGhost reports whether a search can't reach the doc although ContainsDoc says
// it is there: an insert that failed after publishing a node leaves it in the graph
// with no edges, or with links nobody returns. It doesn't walk the graph, so it can't
// see a part of the graph that is cut off from the entrypoint as a whole.
func (h *hnsw) HasGhost(docID uint64) bool {
	if h.Multivector() && !h.muvera.Load() {
		h.RLock()
		vecIDs := h.docIDVectors[docID]
		h.RUnlock()
		return slices.ContainsFunc(vecIDs, h.isGhost)
	}

	return h.isGhost(docID)
}

// isGhost tells a node nobody links to from the two kinds that need no links: the
// entrypoint, and a node that is still being connected. Links are mutual when they
// are made, so it only looks at the neighbors of the node. Pruning can make that a
// false alarm, which costs the doc a new ID when it is resent, once.
func (h *hnsw) isGhost(id uint64) bool {
	node := h.nodeByID(id)
	if node == nil || id == h.getEntrypoint() || node.isUnderMaintenance() {
		return false
	}

	node.Lock()
	neighbors := node.connections.GetLayer(0)
	node.Unlock()

	return !slices.ContainsFunc(neighbors, func(neighborID uint64) bool {
		neighbor := h.nodeByID(neighborID)
		if neighbor == nil {
			return false
		}

		neighbor.Lock()
		defer neighbor.Unlock()
		return slices.Contains(neighbor.connections.GetLayer(0), id)
	})
}

func (h *hnsw) Iterate(fn func(docID uint64) bool) {
	if h.Multivector() && !h.muvera.Load() {
		h.iterateMulti(fn)
		return
	}
	h.iterate(fn)
}

func (h *hnsw) iterate(fn func(docID uint64) bool) {
	var id uint64

	// snapshot under resetLock: resetUnlocked swaps h.resetCtx and an
	// unsynchronized read races that write. The snapshot still observes a
	// reset, because the old context is cancelled before being replaced.
	h.resetLock.RLock()
	resetCtx := h.resetCtx
	h.resetLock.RUnlock()

	for {
		if h.shutdownCtx.Err() != nil {
			return
		}
		if resetCtx.Err() != nil {
			return
		}

		h.RLock()
		h.shardedNodeLocks.RLock(id)
		stop := int(id) >= len(h.nodes)
		exists := !stop && h.nodes[id] != nil
		h.shardedNodeLocks.RUnlock(id)
		h.RUnlock()

		if stop {
			return
		}

		if exists && !h.hasTombstone(id) {
			if !fn(id) {
				return
			}
		}

		id++
	}
}

func (h *hnsw) iterateMulti(fn func(docID uint64) bool) {
	h.RLock()
	indexedDocIDs := make([]uint64, 0, len(h.docIDVectors))
	for docID := range h.docIDVectors {
		indexedDocIDs = append(indexedDocIDs, docID)
	}
	h.RUnlock()

	// snapshot under resetLock — see iterate for why
	h.resetLock.RLock()
	resetCtx := h.resetCtx
	h.resetLock.RUnlock()

	for _, docID := range indexedDocIDs {
		if h.shutdownCtx.Err() != nil || resetCtx.Err() != nil {
			return
		}

		h.RLock()
		nodes, ok := h.docIDVectors[docID]
		h.RUnlock()

		if ok && !h.hasTombstones(nodes) {
			if !fn(docID) {
				return
			}
		}
	}
}

func (h *hnsw) ShouldUpgrade() (bool, int) {
	h.compressActionLock.RLock()
	defer h.compressActionLock.RUnlock()
	// Don't upgrade if cache is not prefilled yet
	if !h.cachePrefilled.Load() {
		return false, 0
	}
	if h.sqConfig.Enabled {
		return h.sqConfig.Enabled, h.sqConfig.TrainingLimit
	}
	if h.rqConfig.Enabled {
		if h.rqConfig.Centering {
			return true, h.rqConfig.TrainingLimit
		}
		return h.rqConfig.Enabled, 1
	}
	return h.pqConfig.Enabled, h.pqConfig.TrainingLimit
}

func (h *hnsw) ShouldCompressFromConfig(config config.VectorIndexConfig) (bool, int) {
	hnswConfig := config.(ent.UserConfig)
	if hnswConfig.SQ.Enabled {
		return hnswConfig.SQ.Enabled, hnswConfig.SQ.TrainingLimit
	}
	if hnswConfig.RQ.Enabled {
		if hnswConfig.RQ.Centering {
			return true, hnswConfig.RQ.TrainingLimit
		}
		return hnswConfig.RQ.Enabled, 1
	}
	return hnswConfig.PQ.Enabled, hnswConfig.PQ.TrainingLimit
}

func (h *hnsw) Compressed() bool {
	return h.compressed.Load()
}

func (h *hnsw) Multivector() bool {
	return h.multivector.Load()
}

func (h *hnsw) Upgraded() bool {
	return h.Compressed()
}

func (h *hnsw) UpgradeInProgress() bool {
	return h.compressing.Load()
}

func (h *hnsw) AlreadyIndexed() uint64 {
	if h.compressed.Load() {
		return uint64(h.compressor.CountVectors())
	}
	return uint64(h.cache.CountVectors())
}

func (h *hnsw) CurrentVectorsLen() uint64 {
	if h.compressed.Load() {
		return h.compressor.MaxVectorID()
	}
	return uint64(h.cache.Len())
}

func (h *hnsw) normalizeVec(vec []float32) []float32 {
	if h.distancerProvider.Type() == "cosine-dot" {
		// cosine-dot requires normalized vectors, as the dot product and cosine
		// similarity are only identical if the vector is normalized
		return distancer.Normalize(vec)
	}
	return vec
}

// normalizeVecForInsert normalizes vec for cosine indexes, using a pooled
// buffer when the vector's lifetime allows it. The normalized vector is only
// retained beyond the insert by the uncompressed float vector cache; once
// the index is compressed — a one-way transition — Preload merely encodes
// the vector, so the buffer can be reused. The returned release func (nil
// when no pooled buffer was taken) must be called once the insert no longer
// references the vector.
func (h *hnsw) normalizeVecForInsert(vec []float32) ([]float32, func()) {
	if h.distancerProvider.Type() != "cosine-dot" {
		return vec, nil
	}
	if !h.compressed.Load() {
		return distancer.Normalize(vec), nil
	}
	bufPtr := h.pools.normalizeBufs.Get().(*[]float32)
	normalized := distancer.NormalizeInto(*bufPtr, vec)
	*bufPtr = normalized
	return normalized, func() { h.pools.normalizeBufs.Put(bufPtr) }
}

// normalizeVecInPlace normalizes the vector in-place without allocating.
// Use this only when the caller owns the vector and doesn't need to preserve
// the original (e.g., pooled temporary vectors).
func (h *hnsw) normalizeVecInPlace(vec []float32) {
	if h.distancerProvider.Type() == "cosine-dot" {
		distancer.NormalizeInPlace(vec)
	}
}

func (h *hnsw) normalizeVecs(vecs [][]float32) [][]float32 {
	if h.distancerProvider.Type() == "cosine-dot" {
		normalized := make([][]float32, len(vecs))
		for i, vec := range vecs {
			normalized[i] = distancer.Normalize(vec)
		}
		return normalized
	}
	return vecs
}

func IsHNSWIndex(index any) bool {
	_, ok := index.(*hnsw)
	return ok
}

func AsHNSWIndex(index any) Index {
	h, _ := index.(*hnsw)
	return h
}

// This interface exposes public methods of the HNSW index
// that are not part of the VectorIndex interface.
// It is a workaround to avoid circular dependencies.
type Index interface {
	CleanUpTombstonedNodes(shouldAbort cyclemanager.ShouldAbortCallback) error
}

type nodeLevel struct {
	nodeId uint64
	level  int
}

func (h *hnsw) calculateUnreachablePoints() []uint64 {
	h.RLock()
	defer h.RUnlock()

	visitedPairs := make(map[nodeLevel]bool)
	candidateList := []nodeLevel{{h.entryPointID, h.currentMaximumLayer}}

	for len(candidateList) > 0 {
		currentNode := candidateList[len(candidateList)-1]
		candidateList = candidateList[:len(candidateList)-1]
		if !visitedPairs[currentNode] {
			visitedPairs[currentNode] = true
			h.shardedNodeLocks.RLock(currentNode.nodeId)
			node := h.nodes[currentNode.nodeId]
			if node != nil {
				node.Lock()
				neighbors := node.connectionsAtLowerLevelsNoLock(currentNode.level, visitedPairs)
				node.Unlock()
				candidateList = append(candidateList, neighbors...)
			}
			h.shardedNodeLocks.RUnlock(currentNode.nodeId)
		}
	}

	visitedNodes := make(map[uint64]bool, len(visitedPairs))
	for k, v := range visitedPairs {
		if v {
			visitedNodes[k.nodeId] = true
		}
	}

	unvisitedNodes := []uint64{}
	for i := 0; i < len(h.nodes); i++ {
		id := uint64(i)
		h.shardedNodeLocks.RLock(id)
		present := h.nodes[i] != nil
		h.shardedNodeLocks.RUnlock(id)
		if present && !visitedNodes[id] {
			unvisitedNodes = append(unvisitedNodes, id)
		}

	}
	return unvisitedNodes
}

type HnswStats struct {
	Dimensions         int32                               `json:"dimensions"`
	EntryPointID       uint64                              `json:"entryPointID"`
	DistributionLayers map[int]uint                        `json:"distributionLayers"`
	UnreachablePoints  []uint64                            `json:"unreachablePoints"`
	NumTombstones      int                                 `json:"numTombstones"`
	CacheSize          int32                               `json:"cacheSize"`
	Compressed         bool                                `json:"compressed"`
	CompressorStats    compressionhelpers.CompressionStats `json:"compressionStats"`
	CompressionType    string                              `json:"compressionType"`
}

func (s *HnswStats) IndexType() common.IndexType {
	return common.IndexTypeHNSW
}

func (h *hnsw) Stats() (*HnswStats, error) {
	h.RLock()
	distributionLayers := map[int]uint{}

	// node slots are written under the sharded node locks, not the index lock
	h.shardedNodeLocks.RLockAll()
	for _, node := range h.nodes {
		func() {
			if node == nil {
				return
			}
			node.Lock()
			defer node.Unlock()
			l := node.levelNoLock()
			if l == 0 && node.connections.Layers() == 0 {
				return
			}
			c, ok := distributionLayers[l]
			if !ok {
				distributionLayers[l] = 0
			}

			distributionLayers[l] = c + 1
		}()
	}
	h.shardedNodeLocks.RUnlockAll()
	entryPointID := h.entryPointID
	// calculateUnreachablePoints takes the index lock itself; holding it here as
	// well deadlocks once a writer queues between the two acquisitions.
	h.RUnlock()

	// tombstones is guarded by tombstoneLock, not the index lock: the cleanup
	// cycle mutates it concurrently with Stats calls from the debug endpoint.
	h.tombstoneLock.RLock()
	numTombstones := len(h.tombstones)
	h.tombstoneLock.RUnlock()

	stats := HnswStats{
		Dimensions:         h.dims.Load(),
		EntryPointID:       entryPointID,
		DistributionLayers: distributionLayers,
		UnreachablePoints:  h.calculateUnreachablePoints(),
		NumTombstones:      numTombstones,
		Compressed:         h.compressed.Load(),
	}

	if stats.Compressed {
		stats.CompressorStats = h.compressor.Stats()
		stats.CacheSize = h.compressor.Len()
	} else {
		stats.CompressorStats = compressionhelpers.UncompressedStats{}
		stats.CacheSize = h.cache.Len()
	}

	stats.CompressionType = stats.CompressorStats.CompressionType()

	return &stats, nil
}

// getBucket returns the named bucket pinned for the caller's operation, or an
// error if the store no longer holds it. A shard teardown deregisters every
// bucket up front and drains in-flight requests afterwards, so an operation
// that is already running finds no bucket under the name it resolved.
//
// The release closure is always non-nil and must be called exactly once. It
// holds off the bucket's Shutdown for the operation's duration, so a teardown
// racing a lookup that already succeeded cannot unmap the segments underneath
// it. Prefer [hnsw.putInBucket] / [hnsw.deleteFromBucket], which pair the pin
// with its release for a single operation.
func (h *hnsw) getBucket(name string) (*lsmkv.Bucket, func(), error) {
	bucket, release := h.store.AcquireBucketForRead(name)
	if bucket == nil {
		return nil, release, fmt.Errorf("hnsw index %q: bucket %q: %w", h.id, name, lsmkv.ErrBucketNotFound)
	}
	return bucket, release, nil
}

// putInBucket writes one entry to the named bucket under a lifetime pin held
// for exactly that write. Callers write inside per-vector loops, where a
// deferred release would pile pins up until the whole batch is done.
func (h *hnsw) putInBucket(name string, key, value []byte) error {
	bucket, release, err := h.getBucket(name)
	if err != nil {
		return err
	}
	defer release()

	return bucket.Put(key, value)
}

// deleteFromBucket is [hnsw.putInBucket]'s counterpart for removals.
func (h *hnsw) deleteFromBucket(name string, key []byte) error {
	bucket, release, err := h.getBucket(name)
	if err != nil {
		return err
	}
	defer release()

	return bucket.Delete(key)
}

func (h *hnsw) Type() common.IndexType {
	return common.IndexTypeHNSW
}

func (h *hnsw) CompressionStats() compressionhelpers.CompressionStats {
	if h.compressed.Load() {
		return h.compressor.Stats()
	}
	return compressionhelpers.UncompressedStats{}
}
