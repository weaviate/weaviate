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

package db

import (
	"context"
	stderrors "errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/singleflight"

	"github.com/weaviate/weaviate/adapters/repos/db/queue"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	clusterReplication "github.com/weaviate/weaviate/cluster/replication"
	"github.com/weaviate/weaviate/cluster/replication/types"
	clusterSchema "github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/schema/local"
	usagetypes "github.com/weaviate/weaviate/cluster/usage/types"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/loadlimiter"
	"github.com/weaviate/weaviate/entities/replication"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/shutdownreport"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/config"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/queryadmission"
	"github.com/weaviate/weaviate/usecases/replica"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
	"github.com/weaviate/weaviate/usecases/sharding/remote"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

type DB struct {
	logger                    logrus.FieldLogger
	localNodeName             string
	schemaGetter              schemaUC.SchemaGetter
	config                    Config
	indices                   map[string]*Index
	remoteIndex               remote.IndexClient
	asyncReplicationScheduler *AsyncReplicationScheduler
	replicaClient             replica.Client
	nodeResolver              cluster.NodeResolver
	remoteNode                *sharding.RemoteNode
	promMetrics               *monitoring.PrometheusMetrics
	shutdown                  chan struct{}
	shutdownOnce              sync.Once
	startupComplete           atomic.Bool
	startupShards             startupShardCounters
	dimensionsReindex         startupRebuild
	propLengthsRecount        startupRebuild
	resourceScanState         *resourceScanState
	memMonitor                *memwatch.Monitor

	// indexLock is an RWMutex which allows concurrent access to various indexes,
	// but only one modification at a time. R/W can be a bit confusing here,
	// because it does not refer to write or read requests from a user's
	// perspective, but rather:
	//
	// - Read -> The array containing all indexes is read-only. In other words
	// there will never be a race condition from doing something like index :=
	// indexes[0]. What you do with the Index after retrieving it from the array
	// does not matter. Assuming that it is thread-safe (it is) you can
	// read/write from the index itself. Therefore from a user's perspective
	// something like a parallel import batch and a read-query can happen without
	// any problems.
	//
	// - Write -> The index array is being modified, for example, because a new
	// index is added. This is mutually exclusive with the other case (but
	// hopefully very short).
	//
	//
	// See also: https://github.com/weaviate/weaviate/issues/2351
	//
	// This lock should be used to avoid that the indices-map is changed while iterating over it. To
	// mark a given index in use, lock that index directly.
	indexLock sync.RWMutex

	jobQueueCh          chan job
	scheduler           *queue.Scheduler
	shutDownWg          sync.WaitGroup
	maxNumberGoroutines int
	ratePerSecond       atomic.Int64

	// in the case of metrics grouping we need to observe some metrics
	// node-centric, rather than shard-centric
	metricsObserver *nodeWideMetricsObserver

	// objectCounter is nil unless Config.ObjectCountSyncInterval is set.
	objectCounter *objectCounter
	// totalObjectCounts merges concurrent requests for a collection's total.
	totalObjectCounts singleflight.Group

	shardLoadLimiter  *loadlimiter.LoadLimiter
	bucketLoadLimiter *loadlimiter.LoadLimiter

	// queryAdmission bounds aggregate search fan-out concurrency on this node,
	// covering both local and coordinator ingress.
	queryAdmission *queryadmission.Limiter

	reindexer      ShardReindexerV3
	nodeSelector   cluster.NodeSelector
	schemaReader   local.SchemaReader
	replicationFSM types.ReplicationFSMReader

	// reindexLookupsMu guards the two lookups below: written at scheduler start, read from backup.
	reindexLookupsMu                   sync.RWMutex
	shardReindexActivityLookupBuilder  ShardReindexActivityLookupBuilder
	reindexCleanupInProgressLookupBldr CleanupInProgressLookupBuilder
	// unloadGateOnce builds unloadGate, the reindex gate every idle unload shares.
	unloadGateOnce sync.Once
	unloadGate     reindexGate

	// Both carry their own lock; see [migrationUnitSeals] and
	// [migrationClusterReconciler].
	migrationSeals   migrationUnitSeals
	migrationCluster migrationClusterReconciler

	bitmapBufPool      roaringset.BitmapBufPool
	bitmapBufPoolClose func()

	AsyncIndexingEnabled bool

	tenantsManager schemaUC.TenantsActivityManager
	// membership reports RAFT statistics for the node status.
	membership cluster.RaftMembership
	// nodeReady is false while this node catches up with RAFT after a start. Nil means ready.
	nodeReady func() bool

	// usageLimits is propagated to each Index when it is created, so
	// Shard.PutObject{,Batch} can call CheckObjects on the write path.
	// nil disables the check. See docs/usage_limits.md.
	usageLimits *usagelimits.Manager

	// namespacesExister is propagated to each Index when it is created, so a
	// shard decision can read its namespace's state. nil is only for tests
	// that build no namespaced class; a namespaced one then fails closed.
	namespacesExister namespaces.Exister

	// Set after the cluster service is up. Nil-safe: nil keeps MkdirAll behavior.
	selfRecoveryOrchestrator SelfRecoveryOrchestrator
}

// SetUsageLimits installs the usage-limits Manager on the DB. Must be
// called before WaitForStartup so that indices created during startup
// inherit the manager. See docs/usage_limits.md.
func (db *DB) SetUsageLimits(m *usagelimits.Manager) {
	db.usageLimits = m
}

// SelfRecoveryOrchestrator is the narrow surface avoiding an import cycle on cluster/replication.
type SelfRecoveryOrchestrator interface {
	// Enabled must be checked before installing a wrapper, else it blocks load forever.
	// True whenever the flag is on, licensed or not (UnlicensedSelfRecovery), so a resuming op is still recognised.
	Enabled() bool
	// SubmitRecovery is non-blocking; false = not queued and the caller MUST fall back to normal init.
	SubmitRecovery(ctx context.Context, collection, shard string, startedWithoutRaftState bool) bool
	// SubmitActivationRecovery queues a tenant activation whose local folder is missing; same contract as SubmitRecovery.
	SubmitActivationRecovery(ctx context.Context, collection, shard string) bool
	// Close stops submissions and drains in-flight workers, bounded by ctx; idempotent.
	Close(ctx context.Context) error
}

// SetSelfRecoveryOrchestrator must be called before WaitForStartup.
func (db *DB) SetSelfRecoveryOrchestrator(o SelfRecoveryOrchestrator) {
	db.selfRecoveryOrchestrator = o
}

// ShardPath returns the on-disk directory for (collection, shard).
func (db *DB) ShardPath(collection, shard string) string {
	return shardPath(
		path.Join(db.config.RootPath, indexID(schema.ClassName(collection))),
		shard,
	)
}

// LoadLocalShard is the self-recovery promote callback: never creates a shard, wraps the *NotRegistered sentinels for the orchestrator.
func (db *DB) LoadLocalShard(ctx context.Context, collection, shard string) error {
	idx := db.GetIndex(ctx, schema.ClassName(collection))
	if idx == nil {
		return fmt.Errorf("load local shard: index %q: %w", collection, enterrors.ErrIndexNotRegistered)
	}
	return idx.PromoteRecoveringLocalShard(ctx, shard)
}

func (db *DB) GetSchemaGetter() schemaUC.SchemaGetter {
	return db.schemaGetter
}

func (db *DB) GetSchema() schema.Schema {
	s := db.schemaGetter.ReadOnlySchema()
	return schema.Schema{Objects: &s}
}

func (db *DB) GetConfig() Config {
	return db.config
}

func (db *DB) GetRemoteIndex() remote.IndexClient {
	return db.remoteIndex
}

func (db *DB) SetSchemaGetter(sg schemaUC.SchemaGetter) {
	db.schemaGetter = sg
}

func (db *DB) GetScheduler() *queue.Scheduler {
	return db.scheduler
}

func (db *DB) WaitForStartup(ctx context.Context) error {
	err := db.init(ctx)
	if err != nil {
		return err
	}

	db.startupComplete.Store(true)
	// Only once init has returned: unlike AddClass, it does not settle the
	// indices it builds against the read-only flag, so a transition landing
	// while one is still being assembled would reach its shards through neither
	// path.
	db.scanResourceUsage()
	// after init, as its backfills open cold shards that init may open too
	if db.objectCounter != nil {
		db.objectCounter.start()
	}

	return nil
}

func (db *DB) StartupComplete() bool { return db.startupComplete.Load() }

// StartupProgressSnapshot is a consistent reading of eager shard-loading progress
type StartupProgressSnapshot struct {
	Loaded int64
	Total  int64
}

// StartupLoadingProgress reports eager shard-loading progress: how many
// eagerly-loaded local shards have finished loading (loaded) against how many
// are expected to load eagerly (total). Calling it also publishes the pair to
// the startup gauges.
//
// Safe to call while the DB is still loading.
func (db *DB) StartupLoadingProgress() *StartupProgressSnapshot {
	loaded, total := db.scanStartupProgress(db.startupClassNames())
	db.promMetrics.SetStartupShardProgress(loaded, total)
	return &StartupProgressSnapshot{Loaded: loaded, Total: total}
}

// startupClassNames returns the current class names for the startup progress scan
func (db *DB) startupClassNames() []string {
	classes := db.schemaGetter.ReadOnlySchema().Classes
	names := make([]string, 0, len(classes))
	for _, class := range classes {
		names = append(names, class.Class)
	}
	return names
}

// startupShardCounters tallies shards as they are stored during startup loading.
type startupShardCounters struct {
	eager atomic.Int64
	lazy  atomic.Int64
}

// scanStartupProgress computes eager shard-loading progress from scratch for the
// given classes.
//
// total starts from every HOT local shard known to the schema (eager and lazy).
// Both come from initAndStoreShards rather than db.indices, which an
// Index only reaches once all of its shards have loaded — counting published
// indices would advance a whole collection at a time, reporting 0% for the
// entire load of a collection that holds every shard.
func (db *DB) scanStartupProgress(classNames []string) (loaded, total int64) {
	for _, className := range classNames {
		total += db.localShardsToLoad(className)
	}

	// The lazy count is monotonic while total is recomputed from the live schema,
	// so a class dropped or a tenant deactivated after its shards were counted
	// can push this below zero.
	if total -= db.startupShards.lazy.Load(); total < 0 {
		total = 0
	}

	return db.startupShards.eager.Load(), total
}

// localShardsToLoad returns the number of local shards that count toward eager
// startup loading for the given class: the shards its namespace state and their
// own activity status agree should be open. A class whose shards none of the
// loading paths will open must not be counted, or progress never completes.
func (db *DB) localShardsToLoad(className string) int64 {
	count, err := db.DesiredOpenLocalShardCount(className)
	if err != nil {
		// This logs at Debug because startup progress polls it per class on a ticker.
		db.logger.WithFields(logrus.Fields{
			"class": className, "namespace": namespacing.NamespaceFromQualified(className),
		}).Debugf("counting no shards to load for this class: %v", err)
		return 0
	}
	return int64(count)
}

// IndexGetter interface defines the methods that the service uses from db.IndexGetter
// This allows for better testability by using interfaces instead of concrete types
type IndexGetter interface {
	GetIndexLike(className schema.ClassName) IndexLike
}

// IndexLike interface defines the methods that the service uses from db.Index
// This allows for better testability by using interfaces instead of concrete types
type IndexLike interface {
	ForEachShard(f func(name string, shard ShardLike) error) error
	CalculateUnloadedObjectsMetrics(ctx context.Context, tenantName string) (usagetypes.ObjectUsage, error)
	CalculateUnloadedVectorsMetrics(ctx context.Context, tenantName string) (int64, error)
}

func New(logger logrus.FieldLogger, localNodeName string, config Config,
	remoteIndex remote.IndexClient, nodeResolver cluster.NodeResolver,
	remoteNodesClient sharding.RemoteNodeClient, replicaClient replica.Client,
	promMetrics *monitoring.PrometheusMetrics, memMonitor *memwatch.Monitor,
	nodeSelector cluster.NodeSelector, schemaReader local.SchemaReader, replicationFSM types.ReplicationFSMReader,
	namespacesExister namespaces.Exister,
) (*DB, error) {
	if memMonitor == nil {
		memMonitor = memwatch.NewDummyMonitor()
	}
	metricsRegisterer := monitoring.NoopRegisterer
	if promMetrics != nil && promMetrics.Registerer != nil {
		metricsRegisterer = promMetrics.Registerer
	}

	// delete any leftover indices that were kept for backup purposes. This should only happen after a crash.
	// Dont return errors here for missing files etc, as we just want to do a best-effort cleanup.
	if err := cleanupRootPathOnStartup(config.RootPath, logger); err != nil {
		return nil, err
	}

	// resume any .deleteme cleanup that didn't finish before the last shutdown
	scanAndAsyncDeletePending(config.RootPath, logger)

	// Fakes without the cross-class RPC leave the comparer nil → per-class pre-filter fallback.
	crossClassComparer, _ := replicaClient.(replica.CompareRootsSessionFactory)
	asyncReplicationScheduler, err := NewAsyncReplicationScheduler(
		context.Background(),
		config.Replication,
		promMetrics,
		logger,
		crossClassComparer,
	)
	if err != nil {
		return nil, fmt.Errorf("create async replication scheduler: %w", err)
	}

	db := &DB{
		logger:                    logger,
		localNodeName:             localNodeName,
		config:                    config,
		dimensionsReindex:         startupRebuild{enabled: config.ReindexVectorDimensions && config.TrackVectorDimensions},
		propLengthsRecount:        startupRebuild{enabled: config.RecountPropertiesAtStartup},
		indices:                   map[string]*Index{},
		remoteIndex:               remoteIndex,
		nodeResolver:              nodeResolver,
		remoteNode:                sharding.NewRemoteNode(nodeResolver, remoteNodesClient),
		asyncReplicationScheduler: asyncReplicationScheduler,
		promMetrics:               promMetrics,
		shutdown:                  make(chan struct{}),
		maxNumberGoroutines:       int(math.Round(config.MaxImportGoroutinesFactor * float64(runtime.GOMAXPROCS(0)))),
		resourceScanState:         newResourceScanState(),
		memMonitor:                memMonitor,
		shardLoadLimiter:          loadlimiter.NewLoadLimiter(metricsRegisterer, "database_shards", config.MaximumConcurrentShardLoads),
		bucketLoadLimiter:         loadlimiter.NewLoadLimiter(metricsRegisterer, "database_buckets", config.MaximumConcurrentBucketLoads),
		reindexer:                 NewShardReindexerV3Noop(),
		nodeSelector:              nodeSelector,
		schemaReader:              schemaReader,
		replicationFSM:            replicationFSM,
		namespacesExister:         namespacesExister,
		bitmapBufPool:             roaringset.NewBitmapBufPoolNoop(),
		bitmapBufPoolClose:        func() {},
		AsyncIndexingEnabled:      config.AsyncIndexingEnabled,
		queryAdmission: queryadmission.New(metricsRegisterer, queryadmission.Config{
			Capacity: config.QueryAdmissionBudget,
			MaxQueue: config.QueryAdmissionMaxQueue,
			Disabled: config.QueryAdmissionControlDisabled,
		}),
	}

	// Serve replication calls targeting the local node in-process instead of
	// over a loopback round-trip.
	db.replicaClient = newRoutingReplicationClient(replicaClient, db, nodeResolver, localNodeName)

	// The reconciler walks this node's loaded shards, so it needs a way back.
	db.migrationCluster.db = db

	if config.ObjectCountSyncInterval != nil {
		db.objectCounter = newObjectCounter(db, config.ObjectCountSyncInterval)
	}

	if db.maxNumberGoroutines == 0 {
		return db, errors.New("no workers to add batch-jobs configured.")
	}

	schedulerOK := false
	defer func() {
		if !schedulerOK {
			db.asyncReplicationScheduler.Close()
		}
	}()

	// scheduler used by async indexing and hfresh background queues
	db.shutDownWg.Add(1)
	db.scheduler = queue.NewScheduler(queue.SchedulerOptions{
		Logger:  logger,
		OnClose: db.shutDownWg.Done,
		Metrics: promMetrics,
	})
	db.scheduler.Start()

	if !db.AsyncIndexingEnabled {
		db.jobQueueCh = make(chan job, 100000)
		db.shutDownWg.Add(db.maxNumberGoroutines)
		for i := 0; i < db.maxNumberGoroutines; i++ {
			i := i
			enterrors.GoWrapper(func() { db.batchWorker(i == 0) }, db.logger)
		}
	}

	if config.ShardUnloader != nil {
		startAccessClock(db.shutdown, db.logger)
	}

	schedulerOK = true
	return db, nil
}

type Config struct {
	RootPath                       string
	QueryLimit                     int64
	QueryMaximumResults            int64
	QueryHybridMaximumResults      int64
	QueryNestedRefLimit            int64
	ResourceUsage                  config.ResourceUsage
	MaxImportGoroutinesFactor      float64
	LazySegmentsDisabled           bool
	SegmentInfoIntoFileNameEnabled bool
	WriteMetadataFilesEnabled      bool
	MemtablesFlushDirtyAfter       int
	MemtablesInitialSizeMB         int
	MemtablesMaxSizeMB             int
	MemtablesMinActiveSeconds      int
	MemtablesMaxActiveSeconds      int
	MinMMapSize                    int64
	MaxReuseWalSize                int64
	SegmentsCleanupIntervalSeconds int
	SeparateObjectsCompactions     bool
	MaxSegmentSize                 *configRuntime.DynamicValue[configRuntime.ByteSize]
	TrackVectorDimensions          bool
	TrackVectorDimensionsInterval  time.Duration
	MigrateDimensionsToRoaringSet  bool
	ReindexVectorDimensions        bool
	UsageEnabled                   bool
	ServerVersion                  string
	GitHash                        string
	AvoidMMap                      bool

	// RecountPropertiesAtStartup rebuilds the property lengths of every shard once
	// per process, before the shard loads or, if that fails, as it loads.
	RecountPropertiesAtStartup bool

	// EnableLazyLoadShards controls lazy shard loading.
	// nil = auto-detect based on thresholds, true = always lazy-load, false = always eager-load.
	EnableLazyLoadShards                *bool
	LazyLoadShardCountThreshold         int
	LazyLoadShardSizeThresholdGB        float64
	LazyLoadShardWarmupMinObjects       int64
	ForceFullReplicasSearch             bool
	HaltForTransferTimeout              time.Duration
	LSMEnableSegmentsChecksumValidation bool
	LSMSkipWriteClassNameEnabled        bool
	NamespacesEnabled                   bool
	Replication                         replication.GlobalConfig
	MaximumConcurrentShardLoads         int
	MaximumConcurrentBucketLoads        int
	QueryAdmissionBudget                int
	QueryAdmissionMaxQueue              int
	QueryAdmissionControlDisabled       *configRuntime.DynamicValue[bool]
	CycleManagerRoutinesFactor          int
	IndexRangeableInMemoryProps         map[string][]string
	IndexFilterableMMapProps            map[string][]string
	ObjectsTTLBatchSize                 *configRuntime.DynamicValue[int]
	ObjectsTTLPauseEveryNoBatches       *configRuntime.DynamicValue[int]
	ObjectsTTLPauseDuration             *configRuntime.DynamicValue[time.Duration]
	ObjectsTTLConcurrencyFactor         *configRuntime.DynamicValue[float64]
	// ObjectCountSyncInterval is how often the shards' object counts are
	// refreshed, at least a second; nil counts nothing.
	ObjectCountSyncInterval *configRuntime.DynamicValue[time.Duration]

	// RuntimeReindexDisabled mirrors an off RUNTIME_REINDEX_ENABLED.
	// Stated negatively so the zero value keeps today's behavior for the
	// many test fixtures that build a Config literal; the one production
	// caller sets it explicitly.
	RuntimeReindexDisabled bool

	HNSWMaxLogSize               int64
	HNSWWaitForCachePrefill      bool
	HNSWFlatSearchConcurrency    int
	HNSWAcornFilterRatio         float64
	HNSWGeoIndexEF               int
	VisitedListPoolMaxSize       int
	BM25FilterTombMergeGateRatio *configRuntime.DynamicValue[float64]

	TenantActivityReadLogLevel  *configRuntime.DynamicValue[string]
	TenantActivityWriteLogLevel *configRuntime.DynamicValue[string]
	QuerySlowLogEnabled         *configRuntime.DynamicValue[bool]
	QuerySlowLogThreshold       *configRuntime.DynamicValue[time.Duration]
	InvertedSorterDisabled      *configRuntime.DynamicValue[bool]
	QueryBatchedContainsEnabled *configRuntime.DynamicValue[bool]
	LazyPropertyLengthsEnabled  *configRuntime.DynamicValue[bool]
	MaintenanceModeEnabled      func() bool
	AsyncIndexingEnabled        bool

	OperationalMode *configRuntime.DynamicValue[string]

	DisableDimensionMetrics *configRuntime.DynamicValue[bool]

	// ShardUnloader is the licensed unloading policy; nil (the default) keeps
	// every shard path exactly as without unloading.
	ShardUnloader ShardUnloader
}

// ShardUnloader returns the configured unloading policy, nil when unloading is off.
func (db *DB) ShardUnloader() ShardUnloader { return db.config.ShardUnloader }

// GetIndex returns className's index, or nil. On a miss for a class the local
// schema holds, it first waits until this node has applied that class version
// or ctx is done; a failed wait is logged and returns nil. Inside
// SchemaManager.apply the ctx is marked and the wait fails at once: use
// registeredIndex there.
func (db *DB) GetIndex(ctx context.Context, className schema.ClassName) *Index {
	// TODO: return a failed wait instead of logging it.
	index, err := db.indexForRead(ctx, className)
	if err != nil {
		db.logger.WithField("class", className).Warnf("look up index: %v", err)
	}
	return index
}

// registeredIndex returns the index registered for className, or nil, without
// waiting.
func (db *DB) registeredIndex(className schema.ClassName) *Index {
	db.indexLock.RLock()
	defer db.indexLock.RUnlock()
	return db.indices[indexID(className)]
}

// indexForRead returns className's index, or nil and no error if this node has
// none. On a miss for a class the local schema holds, it first waits until this
// node has applied that class version; an index registered while that wait
// failed is still returned. Never call it from SchemaManager.apply, which would
// wait for its own version.
func (db *DB) indexForRead(ctx context.Context, className schema.ClassName) (*Index, error) {
	if index := db.registeredIndex(className); index != nil {
		return index, nil
	}
	version := db.schemaReader.ReadOnlyVersionedClass(className.String()).Version
	if version == 0 {
		return nil, nil
	}
	if err := db.schemaReader.WaitForUpdate(ctx, version); err != nil {
		if index := db.registeredIndex(className); index != nil {
			return index, nil
		}
		return nil, fmt.Errorf("wait for class %s to be applied locally: %w", className, err)
	}
	return db.registeredIndex(className), nil
}

// WaitForLocalInflightWrites blocks until this node's in-flight coordinated
// writes to the given shard have drained, or ctx is done.
//
// If the index is not found, or if the index has no replicator (i.e. this node is not a replica for the given shard), this method returns immediately without error.
func (db *DB) WaitForLocalInflightWrites(ctx context.Context, class, shard string) error {
	var index *Index
	if ok := func() bool {
		db.indexLock.RLock()
		defer db.indexLock.RUnlock()
		index = db.indices[indexID(schema.ClassName(class))]
		if index == nil || index.replicator == nil {
			return false
		}
		index.dropIndex.RLock()
		return true
	}(); !ok {
		return fmt.Errorf("index for class %v not found locally or has no replicator", class)
	}
	defer index.dropIndex.RUnlock()
	return index.replicator.WaitForDrain(ctx, shard)
}

// copyIndices returns a copy of the index map so long-running scans can iterate it
// without holding indexLock. A writer waiting on indexLock blocks every index
// lookup on the node, including the ones the schema apply loop needs.
func (db *DB) copyIndices() map[string]*Index {
	db.indexLock.RLock()
	defer db.indexLock.RUnlock()

	indices := make(map[string]*Index, len(db.indices))
	maps.Copy(indices, db.indices)
	return indices
}

// shuttingDown reports whether DB.Shutdown has begun.
func (db *DB) shuttingDown() bool {
	select {
	case <-db.shutdown:
		return true
	default:
		return false
	}
}

// LocalIndexClassNames returns the sorted class names this node holds an index for,
// closed ones included, qualified as <ns>:<Class> where the class has a namespace.
// It covers every namespace, so a caller serving one namespace must drop the rest.
// Its only error wraps ErrIndexClosing, which it returns after DB.Shutdown has begun.
// A call that finds DB.Shutdown holding indexLock waits for DB.Shutdown to return.
func (db *DB) LocalIndexClassNames() ([]string, error) {
	if db.shuttingDown() {
		return nil, errIndexClosingForShutdown
	}

	indices := db.copyIndices()

	// copyIndices waits on indexLock while DB.Shutdown closes every index, so a stop
	// may have begun since the check above.
	if db.shuttingDown() {
		return nil, errIndexClosingForShutdown
	}

	names := make([]string, 0, len(indices))
	for _, index := range indices {
		// indexID lowercases the map key. Config.ClassName keeps the schema's case and
		// is written once at construction, so reading it needs no lock.
		names = append(names, index.Config.ClassName.String())
	}
	slices.Sort(names)
	return names, nil
}

// errIndexClosingForShutdown refuses a call on a node stop. A caller outside this
// package matches ErrIndexClosing, and one inside matches errIndexShutdown.
var errIndexClosingForShutdown = fmt.Errorf("%w: %w", ErrIndexClosing, errIndexShutdown)

// ErrIndexClosing refuses a call because the collection's index is closing, for a
// node stop or a collection delete.
var ErrIndexClosing = stderrors.New("collection index is closing")

// OpenLocalShardNames returns the names of the collection's shards this node
// holds open, without loading any. A lazy shard that never loaded and a shard
// recovering from a peer are listed. A COLD tenant and a shard DB.UnloadShard
// closed are not. A shard added or removed during the call may or may not be
// listed. ([]string{}, nil) means this node holds none of the collection's
// shards open.
//
// ErrIndexClosing means the index is closing for a delete, or DB.Shutdown has
// begun. A call that finds DB.Shutdown holding indexLock waits for DB.Shutdown to
// return. cluster/schema.ErrClassNotFound means this node holds no index for the
// class.
func (db *DB) OpenLocalShardNames(collection string) ([]string, error) {
	if db.shuttingDown() {
		return nil, errIndexClosingForShutdown
	}

	index := db.GetIndex(context.Background(), schema.ClassName(collection))
	if index == nil {
		return nil, fmt.Errorf("%w: collection %q", clusterSchema.ErrClassNotFound, collection)
	}
	if err := index.enterRead(); err != nil {
		// The refusal wraps enterRead's error and the close cause, so errors.Is
		// matches either.
		return nil, fmt.Errorf("%w %q: %w: %w",
			ErrIndexClosing, collection, err, index.closeRequestedCause())
	}
	defer index.exitRead()

	names := make([]string, 0)
	if err := index.ForEachShard(func(name string, _ ShardLike) error {
		names = append(names, name)
		return nil
	}); err != nil {
		return nil, err
	}
	// DB.Shutdown closes db.shutdown before it takes indexLock, so a stop may have
	// begun since the entry check without having closed this index yet.
	if db.shuttingDown() {
		return nil, errIndexClosingForShutdown
	}
	// ForEachShard returns nil without walking a closing index, and
	// closeRequestedCause also sees a delete that has not closed the index yet.
	if cause := index.closeRequestedCause(); cause != nil {
		return nil, fmt.Errorf("%w %q: %w", ErrIndexClosing, collection, cause)
	}
	return names, nil
}

// UnloadShard skips the namespace check, which would refuse the suspended
// namespaces it is called for. It blocks while DB.Shutdown holds indexLock.
// It keeps a self-recovery placeholder in the map, because a request would
// otherwise create an empty shard before the copy from a peer finishes. It keeps
// a shard a non-terminal replication op copies out of or into, and returns
// movement_source or movement_target.
func (db *DB) UnloadShard(ctx context.Context, className, shardName string) (ShardUnloadOutcome, error) {
	if db.shuttingDown() {
		return ShardUnloadOutcomeIndexClosing, fmt.Errorf("%w: %w", ErrIndexClosing, errIndexShutdown)
	}

	index := db.GetIndex(ctx, schema.ClassName(className))
	if index == nil {
		return ShardUnloadOutcomeFailed, fmt.Errorf("%w: collection %q", clusterSchema.ErrClassNotFound, className)
	}
	return index.unloadLocalShard(ctx, shardName, true)
}

// IndexExists returns if an index exists
func (db *DB) IndexExists(className schema.ClassName) bool {
	return db.registeredIndex(className) != nil
}

// TODO-RAFT: Because of interfaces and import order we can't have this function just return the same index interface
// for both sharding and replica usage. With a refactor of the interfaces this can be done and we can remove the
// deduplication

// GetIndexForIncomingSharding returns the index indexForRead finds, or nil. A
// failed wait is logged here and also returns nil, so callers report it as a
// missing index.
func (db *DB) GetIndexForIncomingSharding(ctx context.Context, className schema.ClassName) remote.IndexIncomingRepo {
	index, err := db.indexForRead(ctx, className)
	if err != nil {
		db.logger.WithField("class", className).Warnf("look up index for incoming request: %v", err)
		return nil
	}
	if index == nil {
		return nil
	}

	return index
}

// IndexForIncomingRead returns the index indexForIncoming finds for a read
// another node sent, or nil. A failed wait is logged here and also returns nil,
// as in GetIndexForIncomingSharding, so callers report it as a missing index.
func (db *DB) IndexForIncomingRead(ctx context.Context, className schema.ClassName,
	schemaVersion uint64,
) remote.IndexIncomingRepo {
	index, err := db.indexForIncoming(ctx, className, schemaVersion)
	if err != nil {
		if !stderrors.Is(err, errNodeNotReady) {
			db.logger.WithField("class", className).Warnf("look up index for incoming request: %v", err)
		}
		return nil
	}
	if index == nil {
		return nil
	}
	return index
}

// errNodeNotReady carries replica.NodeNotReadyMsg, which the finder skips a replica on.
var errNodeNotReady = stderrors.New(replica.NodeNotReadyMsg)

// indexForIncoming answers a read another node sent with the class as that node
// has it: it waits for the asker's class version only, never for this node's
// own, which may be an apply still in flight here that the asker has not seen.
// Older nodes send no version and get no wait. If the wait fails, an index this
// node has still answers; the wait error is returned only when it has none.
// A node not ready yet does not wait: the asker can try another replica.
func (db *DB) indexForIncoming(ctx context.Context, className schema.ClassName,
	schemaVersion uint64,
) (*Index, error) {
	var waitErr error
	switch {
	case schemaVersion == 0:
	case db.nodeReady != nil && !db.nodeReady():
		waitErr = errNodeNotReady
	default:
		waitErr = db.schemaReader.WaitForUpdate(ctx, schemaVersion)
	}
	if index := db.registeredIndex(className); index != nil {
		return index, nil
	}
	if waitErr != nil {
		return nil, fmt.Errorf("wait for class %s to be applied locally: %w", className, waitErr)
	}
	return nil, nil
}

// indexForSchemaVersion is indexForIncoming for reads that use no class
// property (replica fetch and digest, node status): once the local schema has
// the asker's class version, a registered index answers without waiting for the
// rest of that apply, e.g. a property add still creating buckets here.
func (db *DB) indexForSchemaVersion(ctx context.Context, className schema.ClassName,
	schemaVersion uint64,
) (*Index, error) {
	if index := db.registeredIndex(className); index != nil &&
		db.schemaReader.ReadOnlyVersionedClass(className.String()).Version >= schemaVersion {
		return index, nil
	}
	return db.indexForIncoming(ctx, className, schemaVersion)
}

// DropOrphanedClass removes the data of a class the schema already dropped.
// Unlike DeleteIndex it removes files with no index loaded, the state a
// schema-only delete leaves behind, so callers must know this node held it.
// It reports a live class that shares the lowercased index ID; that class's
// data, offloaded included, is not the orphan's to drop.
func (db *DB) DropOrphanedClass(className schema.ClassName) (collided bool, err error) {
	if collided, err = db.deleteIndex(className); err != nil || collided {
		return collided, err
	}

	// The caller knows the class was ours; only the directory knows the path is.
	path := filepath.Join(db.config.RootPath, indexID(className))
	if !hasShardStore(path) {
		return false, nil
	}
	return false, db.dropIndexData(className)
}

// hasShardStore reports whether path holds a shard directory: a child with the
// lsm store and the version file every shard writes on init. BACKUP_FILESYSTEM_PATH
// takes any absolute directory, so <RootPath>/backups is legal and a collection
// named Backups maps onto it.
func hasShardStore(path string) bool {
	entries, err := os.ReadDir(path)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		lsm, err := os.Stat(filepath.Join(path, e.Name(), "lsm"))
		if err != nil || !lsm.IsDir() {
			continue
		}
		if v, err := os.Stat(filepath.Join(path, e.Name(), "version")); err == nil && !v.IsDir() {
			return true
		}
	}
	return false
}

func (db *DB) dropIndexData(className schema.ClassName) error {
	deleted, err := renameForAsyncDelete(
		filepath.Join(db.config.RootPath, indexID(className)), db.logger)
	if err != nil {
		return fmt.Errorf("rename index for async delete: %w", err)
	}
	if deleted != "" {
		spawnAsyncDelete(deleted, db.logger)
	}
	return nil
}

// DeleteIndex deletes the index
func (db *DB) DeleteIndex(className schema.ClassName) error {
	_, err := db.deleteIndex(className)
	return err
}

// deleteIndex reports a live class that shares the lowercased index ID and
// leaves it alone: DELETE_CLASS validates nothing, so a name differing only by
// case reaches the store while the schema keeps the live class.
func (db *DB) deleteIndex(className schema.ClassName) (collided bool, err error) {
	index := db.registeredIndex(className)
	if index == nil {
		return false, nil
	}
	if live := index.Config.ClassName; live != className {
		db.logger.WithFields(logrus.Fields{
			"action":     "delete_index",
			"class":      className.String(),
			"live_class": live.String(),
		}).Warn("left class data in place: index belongs to a live class that differs only by case")
		return true, nil
	}
	id := indexID(className)

	// a reader holding dropIndex would block the drop below
	index.signalCloseRequested(errIndexDropped)

	db.indexLock.Lock()
	delete(db.indices, id)
	db.indexLock.Unlock()

	index.dropIndex.Lock()
	defer index.dropIndex.Unlock()
	if err := index.drop(); err != nil {
		db.logger.WithField("action", "delete_index").WithField("class", className).
			Errorf("drop index: %v", err)
	}

	if err := db.promMetrics.DeleteClass(className.String()); err != nil {
		db.logger.Errorf("can't delete prometheus metrics: %v", err)
	}
	return false, nil
}

func (db *DB) Shutdown(ctx context.Context) error {
	report := shutdownreport.From(ctx)
	defer report.StartStep(shutdownreport.StepDB)()
	// Close, never send: a send reaches one receiver, and a recovered panic in
	// scanResourceUsage would hang the whole shutdown on it until SIGKILL.
	db.shutdownOnce.Do(func() { close(db.shutdown) })
	// Stop self-recovery workers first so in-flight promote callbacks don't race Index.Shutdown.
	if db.selfRecoveryOrchestrator != nil {
		if err := db.selfRecoveryOrchestrator.Close(ctx); err != nil {
			db.logger.Warnf("self-recovery: Close did not drain in time; workers may still be running: %v", err)
		}
	}
	// Stop the unloader before any index shuts down so no unload races an index teardown.
	if u := db.config.ShardUnloader; u != nil {
		if err := u.Close(ctx); err != nil {
			db.logger.Warnf("idle shard collector: Close did not drain in time; workers may still be running: %v", err)
		}
	}
	// Before any index shuts down: a backfill holds an index open.
	if c := db.objectCounter; c != nil {
		if err := c.close(ctx); err != nil {
			db.logger.Warnf("object counter: close did not drain in time: %v", err)
		}
	}
	db.bitmapBufPoolClose()

	if !db.AsyncIndexingEnabled {
		// shut down the workers that add objects to
		for i := 0; i < db.maxNumberGoroutines; i++ {
			select {
			case db.jobQueueCh <- job{index: -1}:
			case <-time.After(30 * time.Second):
				// Skipping is safe (worker Done is deferred); blocking here would wedge the shutdown.
				db.logger.Warnf("batch worker poison pill %d/%d not accepted after 30s; continuing shutdown", i+1, db.maxNumberGoroutines)
			}
		}
	}

	// keep going on failure: a failing step must not skip the cleanup below
	ec := errorcompounder.New()

	// shut down the async workers
	ec.AddWrapf(db.scheduler.Close(ctx), "close scheduler")

	if db.metricsObserver != nil {
		db.metricsObserver.Shutdown()
	}

	db.indexLock.Lock()
	defer db.indexLock.Unlock()
	defer db.asyncReplicationScheduler.Close()
	report.Indexes().SetTotal(len(db.indices))
	for id, index := range db.indices {
		report.Indexes().Started(id)
		start := time.Now()
		err := index.Shutdown(ctx)
		report.Indexes().Done(id, time.Since(start))
		if err != nil && !errors.Is(err, errAlreadyShutdown) {
			ec.AddWrapf(err, "shutdown index %q", id)
		}
	}

	db.shutDownWg.Wait() // wait until job queue shutdown is completed

	return ec.ToErrorLimited(maxReportedErrors)
}

type job struct {
	object  *storobj.Object
	status  objectInsertStatus
	index   int
	ctx     context.Context
	batcher *objectsBatcher
}

func (db *DB) batchWorker(first bool) {
	// Unconditional: a recovered panic must not leak the count and pin DB.Shutdown forever.
	defer db.shutDownWg.Done()
	objectCounter := 0
	checkTime := time.Now().Add(time.Second)
	for jobToAdd := range db.jobQueueCh {
		if jobToAdd.index < 0 {
			return
		}
		func() {
			defer jobToAdd.batcher.wg.Done()
			jobToAdd.batcher.storeSingleObjectInAdditionalStorage(jobToAdd.ctx, jobToAdd.object, jobToAdd.status, jobToAdd.index)
		}()

		objectCounter += 1
		if first && time.Now().After(checkTime) { // only have one worker report the rate per second
			db.ratePerSecond.Store(int64(objectCounter * db.maxNumberGoroutines))

			objectCounter = 0
			checkTime = time.Now().Add(time.Second)
		}
	}
}

func (db *DB) SetReindexer(reindexer ShardReindexerV3) {
	db.reindexer = reindexer
}

func (db *DB) SetNodeSelector(nodeSelector cluster.NodeSelector) {
	db.nodeSelector = nodeSelector
}

func (db *DB) SetSchemaReader(schemaReader local.SchemaReader) {
	db.schemaReader = schemaReader
}

func (db *DB) SetReplicationFSM(replicationFsm *clusterReplication.ShardReplicationFSM) {
	db.replicationFSM = replicationFsm
}

func (db *DB) SetBitmapBufPool(bufPool roaringset.BitmapBufPool, close func()) {
	db.bitmapBufPool = bufPool
	db.bitmapBufPoolClose = close
}

func (db *DB) SetTenantsActivityManager(tenantsManager schemaUC.TenantsActivityManager) {
	db.tenantsManager = tenantsManager
}

func (db *DB) SetRaftMembership(membership cluster.RaftMembership) {
	db.membership = membership
}

func (db *DB) SetNodeReady(nodeReady func() bool) {
	db.nodeReady = nodeReady
}
