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
	"fmt"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/weaviate/weaviate/entities/loadlimiter"

	"github.com/go-openapi/strfmt"
	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/indexcounter"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/queue"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/cluster/replication/changelog"
	"github.com/weaviate/weaviate/cluster/router/types"
	usagetypes "github.com/weaviate/weaviate/cluster/usage/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/dto"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/multi"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/file"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/modules"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
)

type LazyLoadShard struct {
	shardOpts *deferredShardOpts
	// shard is the loaded shard, and nil while the shard is cold. Only l.mutex
	// holders store it. Readers take it once through currentShard or loadedShard,
	// so a load or shutdown mid-call does not change which shard they work on.
	shard atomic.Pointer[Shard]
	// unloadedCount caches the object count read off disk while the shard is
	// cold, which a cold shard cannot change without loading first. nil means
	// not read yet; loadIfCold clears it.
	unloadedCount *int64
	// coldCount mirrors unloadedCount, -1 while unknown, for readers that must not take mutex; an
	// idle unload sets it before its teardown, see countBeforeTeardown.
	coldCount atomic.Int64
	// savedDims is each target vector's raw dimensionality at the last idle unload, nil while unknown; reset like coldCount.
	savedDims        atomic.Pointer[map[string]usagetypes.Dimensionality]
	mutex            sync.Mutex
	memMonitor       memwatch.AllocChecker
	shardLoadLimiter *loadlimiter.LoadLimiter
	lazyLoadSegments bool
	// loadBlocked makes Load fail with loadBlockedErr; RecoveringShard uses it to prevent an empty shard pre-rename.
	loadBlocked    bool
	loadBlockedErr error

	// Unloading state, touched only when the index has a ShardUnloader.
	lastAccess    atomic.Uint32 // access clock tick at the last pin
	unloadedAt    atomic.Int64  // unix nanos of the last TryUnload, 0 once loaded again
	unloadPending atomic.Bool   // a policy handoff claimed this wrapper
	regSlot       int           // 1-based slot in LoadedShardRegistry, 0 when absent; guarded by its mu
	regShard      *Shard        // the shard regSlot was registered for; guarded by the registry's mu
	// unloadPhase says what a TryUnload holding mutex is doing; isLoaded reads it instead of waiting on a teardown.
	unloadPhase atomic.Int32
	// loadWaiters counts isLoaded calls about to wait on mutex; TryUnload refuses while any does.
	loadWaiters atomic.Int32
	// unloadMarkedHook, set only by tests, runs inside TryUnload once shardCreateLocks is released.
	unloadMarkedHook func()
	// unloadCountHook, set only by tests, runs inside TryUnload just before it reads the figures of the shard it is about to mark shut.
	unloadCountHook func()
	// idleUnloaded is set from a TryUnload's teardown until a load publishes the shard again; see coldStatus.
	idleUnloaded atomic.Bool
	// savedManualReadOnly is the last TryUnload's user-set READONLY, which the next load restores.
	savedManualReadOnly atomic.Bool
	// savedActivityRead and savedActivityWrite are the last TryUnload's activity counters, reported while unloaded and seeded into the reload.
	savedActivityRead  atomic.Int32
	savedActivityWrite atomic.Int32
	// savedCompression is, per target vector, whether the last TryUnload left data a load restores compressed; see idleUnloadedCompressed.
	savedCompression atomic.Pointer[map[string]bool]
	// loadedOnce is set once a load published the shard; every later load is a reload and skips the prefill wait.
	loadedOnce atomic.Bool
	// reloadMu guards reload only; it is held for no other lock or wait.
	reloadMu sync.Mutex
	// reload is the background reload of an idle-unloaded shard that requests wait on, nil when none runs.
	reload *reloadFlight
	// reloadFlightHook, set only by tests, runs first in a reload flight's goroutine.
	reloadFlightHook func()
	// reloadDoneHook, set only by tests, runs once a flight is cleared, before its waiters wake.
	reloadDoneHook func()
	// coldReadHook, set only by tests, runs once a lock-free count or status read resolved the shard as unloaded.
	coldReadHook func()
}

// reloadFlight is one background reload; err is set before done closes.
type reloadFlight struct {
	done chan struct{}
	err  error
	// joined counts the requests that waited on it; guarded by reloadMu.
	joined int
	// access is whether a request not marked as background work joined; guarded by reloadMu.
	access bool
}

func NewLazyLoadShard(ctx context.Context, promMetrics *monitoring.PrometheusMetrics,
	shardName string, index *Index, class *models.Class, jobQueueCh chan job,
	memMonitor memwatch.AllocChecker,
	shardLoadLimiter *loadlimiter.LoadLimiter, shardReindexer ShardReindexerV3,
	lazyLoadSegments bool, bitmapBufPool roaringset.BitmapBufPool,
) *LazyLoadShard {
	if memMonitor == nil {
		memMonitor = memwatch.NewDummyMonitor()
	}
	promMetrics.NewUnloadedshard()
	l := &LazyLoadShard{
		shardOpts: &deferredShardOpts{
			promMetrics:    promMetrics,
			name:           shardName,
			index:          index,
			class:          class,
			jobQueueCh:     jobQueueCh,
			scheduler:      index.scheduler,
			shardReindexer: shardReindexer,
			bitmapBufPool:  bitmapBufPool,
		},
		memMonitor:       memMonitor,
		shardLoadLimiter: shardLoadLimiter,
		lazyLoadSegments: lazyLoadSegments,
	}
	l.coldCount.Store(-1)
	return l
}

type deferredShardOpts struct {
	promMetrics    *monitoring.PrometheusMetrics
	name           string
	index          *Index
	class          *models.Class
	jobQueueCh     chan job
	scheduler      *queue.Scheduler
	shardReindexer ShardReindexerV3
	bitmapBufPool  roaringset.BitmapBufPool
}

// mustLoad loads the shard if it is cold and returns it, and panics when the
// load fails. Callers use the returned shard rather than re-reading l.shard,
// which a shutdown can clear right after the load.
func (l *LazyLoadShard) mustLoad(ctx context.Context) *Shard {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		// mustLoad on a recovering shard is a routing bug; panic explicitly (docs/self-recovery.md).
		if enterrors.IsShardRecovering(err) {
			panic(fmt.Sprintf("shard %q is recovering from a peer; this code path must not touch a recovering shard: %v",
				l.shardOpts.name, err))
		}
		panic(err.Error())
	}
	return shard
}

// currentShard returns the shard, or nil while it is cold, without taking
// l.mutex, so a load in flight reads as cold. Callers hold l.mutex already or
// must not wait behind a load.
func (l *LazyLoadShard) currentShard() *Shard {
	return l.shard.Load()
}

// liveShard returns the loaded shard without l.mutex, or nil when it is cold,
// shut or a TryUnload is deciding on it; those callers take the mutex path.
func (l *LazyLoadShard) liveShard() *Shard {
	if s := l.currentShard(); s != nil && !s.shut.Load() && l.unloadPhase.Load() == unloadPhaseNone {
		return s
	}
	return nil
}

// loadedShard waits for any load in flight, then returns the shard, or nil when
// it is cold. It never starts a load. The wait keeps enableAsyncReplication from
// skipping a shard whose load read the config too early. Callers must not hold
// l.mutex.
func (l *LazyLoadShard) loadedShard() *Shard {
	if s := l.liveShard(); s != nil {
		return s
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()

	return l.currentShard()
}

// loadedShardUnlessTearing is loadedShard that reads a shard whose TryUnload
// teardown is running as cold instead of waiting on it.
func (l *LazyLoadShard) loadedShardUnlessTearing() *Shard {
	if !l.lockUnlessTearing() {
		return nil
	}
	defer l.mutex.Unlock()
	return l.currentShard()
}

// lockUnlessTearing takes l.mutex, or reports false without waiting while a
// TryUnload holds it for a teardown, so the caller answers as for a cold shard.
func (l *LazyLoadShard) lockUnlessTearing() bool {
	if l.unloader() == nil {
		l.mutex.Lock()
		return true
	}
	for {
		switch l.unloadPhase.Load() {
		case unloadPhaseTearing:
			return false
		case unloadPhaseDeciding:
			runtime.Gosched()
			continue
		default:
		}
		if l.mutex.TryLock() {
			return true
		}
		// As in loadState: announce the wait so no TryUnload starts behind it, then re-check.
		l.loadWaiters.Add(1)
		if l.unloadPhase.Load() != unloadPhaseNone {
			l.loadWaiters.Add(-1)
			continue
		}
		l.mutex.Lock()
		l.loadWaiters.Add(-1)
		return true
	}
}

// loadIfCold builds the shard unless it is loaded already, and returns it and
// whether this call built it. The startup sweep counts only the loads it
// performed, and a request can take the shard first.
func (l *LazyLoadShard) loadIfCold(ctx context.Context) (*Shard, bool, error) {
	return l.load(ctx, loadOpts{})
}

type loadOpts struct {
	// skipMemoryCheck skips the memwatch mapping reservation, as an eager startup load does.
	skipMemoryCheck bool
	// noAccess keeps the load from stamping lastAccess, for background work.
	noAccess bool
}

func (l *LazyLoadShard) load(ctx context.Context, opts loadOpts) (*Shard, bool, error) {
	if s := l.liveShard(); s != nil {
		return s, false, nil
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()

	if shard := l.currentShard(); shard != nil {
		return shard, false, nil
	}

	if l.loadBlocked {
		return nil, false, l.loadBlockedErr
	}

	if !opts.skipMemoryCheck {
		if err := l.memMonitor.CheckMappingAndReserve(3, int(lsmkv.FlushAfterDirtyDefault.Seconds())); err != nil {
			return nil, false, errors.Wrap(err, "memory pressure: cannot load shard")
		}
	}

	if err := l.shardLoadLimiter.Acquire(ctx); err != nil {
		return nil, false, fmt.Errorf("acquiring permit to load shard: %w", err)
	}
	defer l.shardLoadLimiter.Release()

	l.shardOpts.promMetrics.StartLoadingShard()

	// Re-read the class so schema changes made while the shard was cold take
	// effect at load. Fall back to the captured snapshot if it was dropped.
	class := l.shardOpts.index.getClass()
	if class == nil {
		class = l.shardOpts.class
	}

	// NewShard writes the segment sidecars a cold count reads and recovers the
	// write-ahead log into segments, so a count read off disk is stale from here
	// on — including when the load fails partway and leaves the shard cold. An
	// idle unload's figures stay exact until the shard is published: nothing writes before.
	if !l.idleUnloaded.Load() {
		l.forgetColdFigures()
	}

	buildCtx := ctx
	if l.loadedOnce.Load() {
		buildCtx = withoutCachePrefillWait(ctx)
	}
	shard, err := NewShard(buildCtx, l.shardOpts.promMetrics, l.shardOpts.name, l.shardOpts.index,
		class, l.shardOpts.jobQueueCh, l.shardOpts.scheduler,
		l.shardOpts.shardReindexer, l.lazyLoadSegments,
		l.shardOpts.bitmapBufPool, monitoring.ShardRegistrationLazy)
	if err != nil {
		l.shardOpts.promMetrics.FailLoadingShard()
		msg := fmt.Sprintf("Unable to load shard %s: %v", l.shardOpts.name, err)
		l.shardOpts.index.logger.WithField("error", "shard_load").WithError(err).Error(msg)
		return nil, false, errors.New(msg)
	}

	if l.idleUnloaded.Load() {
		// Tenant activity compares counters between cycles, so a reload continues them instead of restarting at 1.
		shard.activityTrackerRead.Store(l.savedActivityRead.Load())
		shard.activityTrackerWrite.Store(l.savedActivityWrite.Load())
	}

	if l.idleUnloaded.Load() && l.savedManualReadOnly.Load() {
		// Before publishing, so the write that triggered the reload is refused.
		if err := shard.SetStatusReadonly(statusReasonManualUpdate); err != nil {
			l.shardOpts.promMetrics.FailLoadingShard()
			if shutErr := shard.Shutdown(ctx); shutErr != nil {
				l.shardOpts.index.logger.WithField("action", "shard_load").WithField("shard", l.shardOpts.name).
					Errorf("shut down shard after failing to restore READONLY: %v", shutErr)
			}
			return nil, false, fmt.Errorf("restore READONLY on shard %s: %w", l.shardOpts.name, err)
		}
	}

	l.shardOpts.promMetrics.FinishLoadingShard()
	shard.metricsRegistered.Store(true)
	u := l.unloader()
	if u != nil {
		shard.deferredShutdownDone = func() { l.deregisterShard(shard) }
	}

	l.shard.Store(shard)
	l.loadedOnce.Store(true)
	if u != nil {
		l.markLoaded(u, shard, !opts.noAccess)
	}
	// Only once published: a lock-free reader that finds the figures gone then finds the shard loaded.
	// The stored object count is deleted too, but only if this wrapper is the one in the shard map.
	// A count request that finds no stored count then finds the loaded shard through currentShard.
	// A wrapper loaded before it is in the map keeps its stored count. publishShard or
	// initAndStoreShards deletes it after storing the wrapper in the map.
	l.forgetColdFigures()
	if l.shardOpts.index.shards.Load(l.shardOpts.name) == l {
		l.shardOpts.index.forgetObjectCount(l.shardOpts.name)
	}

	return shard, true, nil
}

type skipCachePrefillWaitKey struct{}

// withoutCachePrefillWait marks a NewShard ctx as a wrapper's reload, which never waits for the cache prefill.
func withoutCachePrefillWait(ctx context.Context) context.Context {
	return context.WithValue(ctx, skipCachePrefillWaitKey{}, true)
}

func cachePrefillWaitSkipped(ctx context.Context) bool {
	skip, _ := ctx.Value(skipCachePrefillWaitKey{}).(bool)
	return skip
}

func (l *LazyLoadShard) blockLoad(blockErr error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.loadBlocked = true
	l.loadBlockedErr = blockErr
}

func (l *LazyLoadShard) clearLoadBlock() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.loadBlocked = false
	l.loadBlockedErr = nil
	l.forgetColdFigures() // stale once the copy is renamed in
	// nil only on bare test fixtures
	if l.shardOpts != nil && l.shardOpts.index != nil {
		l.shardOpts.index.forgetObjectCount(l.shardOpts.name)
	}
}

// forgetColdFigures drops every figure kept for the shard while it is cold; callers hold l.mutex.
func (l *LazyLoadShard) forgetColdFigures() {
	l.unloadedCount = nil
	l.coldCount.Store(-1)
	l.savedDims.Store(nil)
	l.savedCompression.Store(nil)
}

func (l *LazyLoadShard) isLoadBlocked() bool {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.loadBlocked
}

func (l *LazyLoadShard) Index() *Index {
	return l.shardOpts.index
}

func (l *LazyLoadShard) Name() string {
	return l.shardOpts.name
}

func (l *LazyLoadShard) Store() *lsmkv.Store {
	return l.mustLoad(context.Background()).Store()
}

func (l *LazyLoadShard) NotifyReady() {
	l.mustLoad(context.Background()).NotifyReady()
}

func (l *LazyLoadShard) GetStatus() storagestate.Status {
	// Teardown sets shut before SHUTDOWN, so a status read past a re-checked shut predates it.
	if s := l.liveShard(); s != nil {
		if status := s.GetStatus(); !s.shut.Load() {
			return status
		}
	}
	if !l.lockUnlessTearing() {
		status, _ := l.coldStatus(false)
		return status
	}
	defer l.mutex.Unlock()

	if shard := l.currentShard(); shard != nil {
		return shard.GetStatus()
	}
	status, _ := l.coldStatus(false)
	return status
}

func (l *LazyLoadShard) GetStatusReason() string {
	if s := l.liveShard(); s != nil {
		if reason := s.GetStatusReason(); !s.shut.Load() {
			return reason
		}
	}
	if !l.lockUnlessTearing() {
		_, reason := l.coldStatus(false)
		return reason
	}
	defer l.mutex.Unlock()

	if shard := l.currentShard(); shard != nil {
		return shard.GetStatusReason()
	}
	_, reason := l.coldStatus(false)
	return reason
}

// coldStatus is the status and reason of a shard that is not loaded. A shard an
// idle unload closed reports what a reload would give it back: the saved manual
// READONLY, else the resource-pressure READONLY a load inherits, else READY.
// Any other cold shard was never loaded since startup and reports LAZY_LOADING.
// idleBefore is idleUnloaded as read before the caller saw the shard cold, so a
// reload that publishes and clears the flag in between does not read as never loaded.
func (l *LazyLoadShard) coldStatus(idleBefore bool) (storagestate.Status, string) {
	switch {
	case !idleBefore && !l.idleUnloaded.Load():
		return storagestate.StatusLazyLoading, storagestate.StatusLazyLoading.String()
	case l.savedManualReadOnly.Load():
		return storagestate.StatusReadOnly, statusReasonManualUpdate
	case l.shardOpts.index.db.resourcePressureReadOnly():
		return storagestate.StatusReadOnly, statusReasonResourcePressure
	default:
		return storagestate.StatusReady, statusReasonNotifyReady
	}
}

func (l *LazyLoadShard) UpdateStatus(status, reason string) error {
	return l.mustLoad(context.Background()).UpdateStatus(status, reason)
}

// UpdateStatusIf leaves an unloaded shard alone instead of loading it: the
// status lives in the loaded shard, and loading one to record a status would
// resurrect a shard that was deliberately unloaded.
func (l *LazyLoadShard) UpdateStatusIf(cond func(ShardStatus) bool, status, reason string) error {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	shard := l.currentShard()
	if shard == nil {
		return nil
	}
	return shard.UpdateStatusIf(cond, status, reason)
}

func (l *LazyLoadShard) SetStatusReadonly(reason string) error {
	return l.mustLoad(context.Background()).SetStatusReadonly(reason)
}

func (l *LazyLoadShard) FindUUIDs(ctx context.Context, filters *filters.LocalFilter, limit int) ([]strfmt.UUID, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return []strfmt.UUID{}, err
	}
	return shard.FindUUIDs(ctx, filters, limit)
}

func (l *LazyLoadShard) Counter() *indexcounter.Counter {
	return l.mustLoad(context.Background()).Counter()
}

func (l *LazyLoadShard) ObjectCount(ctx context.Context) (int, error) {
	return l.mustLoad(context.Background()).ObjectCount(ctx)
}

func (l *LazyLoadShard) ObjectCountAsync(ctx context.Context) (int64, error) {
	if s := l.liveShard(); s != nil {
		return s.ObjectCountAsync(ctx)
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()

	if shard := l.currentShard(); shard != nil {
		return shard.ObjectCountAsync(ctx)
	}
	if l.unloadedCount != nil {
		return *l.unloadedCount, nil
	}

	// The disk read stays under the lock: a load writes segment sidecars and
	// recovers the write-ahead log, so a read overlapping one can sum a mix of
	// old and new segments and then cache the result. Everything else on this
	// shard waits for one directory listing. A failed read caches nothing, so a
	// shard whose sidecars stay unreadable repeats that listing on every call.
	idx := l.shardOpts.index
	objectUsage, err := shardusage.CalculateUnloadedObjectsMetrics(idx.logger, idx.path(), l.shardOpts.name, true)
	if err != nil {
		return 0, fmt.Errorf("error while getting object count for shard %s: %w", l.shardOpts.name, err)
	}

	count := objectUsage.Count
	l.unloadedCount = &count
	l.coldCount.Store(count)

	return count, nil
}

// idleUnloadedCount is the object count of a shard an idle unload closed, read
// lock-free from the cold count the unload captured. ok is false for any other
// shard and while the count is unknown.
func (l *LazyLoadShard) idleUnloadedCount() (count int64, ok bool) {
	if !l.idleUnloaded.Load() {
		return 0, false
	}
	count = l.coldCount.Load()
	return count, count >= 0
}

// idleUnloadedCompressed is whether a reload of a shard an idle unload closed
// would hold a compressed vector index: one whose current config compresses at
// load, or whose data the unload left compressed, of a target vector still configured.
func (l *LazyLoadShard) idleUnloadedCompressed() bool {
	if !l.idleUnloaded.Load() {
		return false
	}
	saved := l.savedCompression.Load()
	for targetVector, cfg := range l.shardOpts.index.GetVectorIndexConfigs() {
		if compressesAtLoad(cfg) || (saved != nil && (*saved)[targetVector]) {
			return true
		}
	}
	return false
}

// idleUnloadedDimensionality is each target vector's raw dimensionality of a
// shard an idle unload closed, read lock-free; ok is false for any other shard
// and while the figures are unknown.
func (l *LazyLoadShard) idleUnloadedDimensionality() (dims map[string]usagetypes.Dimensionality, ok bool) {
	if !l.idleUnloaded.Load() {
		return nil, false
	}
	saved := l.savedDims.Load()
	if saved == nil {
		return nil, false
	}
	return *saved, true
}

// afterColdRead runs shard's coldReadHook, if any.
func afterColdRead(shard ShardLike) {
	if l, ok := shard.(*LazyLoadShard); ok && l.coldReadHook != nil {
		l.coldReadHook()
	}
}

// markUnloadedEmpty caches a zero object count for a cold shard whose folder is known to be empty.
func (l *LazyLoadShard) markUnloadedEmpty() {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	if l.currentShard() != nil {
		return
	}
	var zero int64
	l.unloadedCount = &zero
	l.coldCount.Store(0)
}

func (l *LazyLoadShard) GetPropertyLengthTracker() *inverted.JsonShardMetaData {
	return l.mustLoad(context.Background()).GetPropertyLengthTracker()
}

func (l *LazyLoadShard) PutObject(ctx context.Context, object *storobj.Object) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.PutObject(ctx, object)
}

func (l *LazyLoadShard) PutObjectBatch(ctx context.Context, objects []*storobj.Object) []error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return duplicateErr(err, len(objects))
	}
	return shard.PutObjectBatch(ctx, objects)
}

func (l *LazyLoadShard) ObjectByID(ctx context.Context, id strfmt.UUID, props search.SelectProperties, additional additional.Properties) (*storobj.Object, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.ObjectByID(ctx, id, props, additional)
}

func (l *LazyLoadShard) ObjectDigestErrDeleted(ctx context.Context, id strfmt.UUID) (types.RepairResponse, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return types.RepairResponse{}, err
	}
	return shard.ObjectDigestErrDeleted(ctx, id)
}

func (l *LazyLoadShard) Exists(ctx context.Context, id strfmt.UUID) (bool, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return false, err
	}
	return shard.Exists(ctx, id)
}

func (l *LazyLoadShard) ObjectSearch(ctx context.Context, limit int, filters *filters.LocalFilter, keywordRanking *searchparams.KeywordRanking, sort []filters.Sort, cursor *filters.Cursor, additional additional.Properties, properties []string) ([]*storobj.Object, []float32, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, nil, err
	}
	return shard.ObjectSearch(ctx, limit, filters, keywordRanking, sort, cursor, additional, properties)
}

func (l *LazyLoadShard) ObjectVectorSearch(ctx context.Context, searchVectors []models.Vector, targetVectors []string, targetDist float32, limit int, filters *filters.LocalFilter, sort []filters.Sort, groupBy *searchparams.GroupBy, additional additional.Properties, targetCombination *dto.TargetCombination, properties []string, vectorIndexParams *searchparams.VectorIndexParams) ([]*storobj.Object, []float32, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, nil, err
	}
	return shard.ObjectVectorSearch(ctx, searchVectors, targetVectors, targetDist, limit, filters, sort, groupBy, additional, targetCombination, properties, vectorIndexParams)
}

func (l *LazyLoadShard) UpdateVectorIndexConfig(ctx context.Context, updated schemaConfig.VectorIndexConfig) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.UpdateVectorIndexConfig(ctx, updated)
}

func (l *LazyLoadShard) UpdateVectorIndexConfigs(ctx context.Context, updated map[string]schemaConfig.VectorIndexConfig) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.UpdateVectorIndexConfigs(ctx, updated)
}

func (l *LazyLoadShard) enableAsyncReplication(ctx context.Context, config AsyncReplicationConfig) error {
	// A cold or tearing shard stays cold, since NewShard applies the config when it loads.
	// loadedShardUnlessTearing takes l.mutex, so callers must not hold replicationConfigLock.
	shard := l.loadedShardUnlessTearing()
	if shard == nil {
		return nil
	}
	return shard.enableAsyncReplication(ctx, config)
}

func (l *LazyLoadShard) disableAsyncReplication(ctx context.Context) error {
	shard := l.loadedShardUnlessTearing()
	if shard == nil {
		return nil
	}
	return shard.disableAsyncReplication(ctx)
}

func (l *LazyLoadShard) hasActiveAsyncReplicationTargetOverrides() bool {
	shard := l.loadedShardUnlessTearing()
	if shard == nil {
		// An unloaded shard holds no in-memory overrides.
		return false
	}
	return shard.hasActiveAsyncReplicationTargetOverrides()
}

func (l *LazyLoadShard) removePersistedHashtree() error {
	shard := l.loadedShard()
	if shard == nil {
		return nil // unloaded shards take no writes, so a persisted .ht stays valid; init scrubs it when async is off
	}
	return shard.removePersistedHashtree()
}

func (l *LazyLoadShard) rebuildAsyncReplicationFromScratch(ctx context.Context, enabled bool, config AsyncReplicationConfig) error {
	// Never load: matches resumeAfterAbortedOffload's no-op-when-unloaded contract.
	shard := l.loadedShard()
	if shard == nil {
		return nil
	}
	return shard.rebuildAsyncReplicationFromScratch(ctx, enabled, config)
}

func (l *LazyLoadShard) addTargetNodeOverride(ctx context.Context, targetNodeOverride additional.AsyncReplicationTargetNodeOverride) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.addTargetNodeOverride(ctx, targetNodeOverride)
}

func (l *LazyLoadShard) removeTargetNodeOverride(ctx context.Context, targetNodeOverride additional.AsyncReplicationTargetNodeOverride) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.removeTargetNodeOverride(ctx, targetNodeOverride)
}

func (l *LazyLoadShard) removeAllTargetNodeOverrides(ctx context.Context) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.removeAllTargetNodeOverrides(ctx)
}

func (l *LazyLoadShard) getAsyncReplicationStats(ctx context.Context) []*models.AsyncReplicationStatus {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil
	}
	return shard.getAsyncReplicationStats(ctx)
}

func (l *LazyLoadShard) ActivateChangeLog(ctx context.Context, opID string) (*changelog.ChangeLog, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.ActivateChangeLog(ctx, opID)
}

func (l *LazyLoadShard) SnapshotChangeLogLSN(ctx context.Context, opID string) (uint64, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return 0, err
	}
	return shard.SnapshotChangeLogLSN(ctx, opID)
}

func (l *LazyLoadShard) FinalizeChangeLog(ctx context.Context, opID string) (uint64, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return 0, err
	}
	return shard.FinalizeChangeLog(ctx, opID)
}

func (l *LazyLoadShard) StopChangeCapture(ctx context.Context, opID string) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.StopChangeCapture(ctx, opID)
}

func (l *LazyLoadShard) GetChangeLog(ctx context.Context, opID string) (*changelog.ChangeLog, bool) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, false
	}
	return shard.GetChangeLog(ctx, opID)
}

func (l *LazyLoadShard) AddReferencesBatch(ctx context.Context, refs objects.BatchReferences) []error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return duplicateErr(err, len(refs))
	}
	return shard.AddReferencesBatch(ctx, refs)
}

func (l *LazyLoadShard) DeleteObjectBatch(ctx context.Context, ids []strfmt.UUID, deletionTime time.Time, dryRun bool) objects.BatchSimpleObjects {
	return l.mustLoad(ctx).DeleteObjectBatch(ctx, ids, deletionTime, dryRun)
}

func (l *LazyLoadShard) DeleteObject(ctx context.Context, id strfmt.UUID, deletionTime time.Time) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.DeleteObject(ctx, id, deletionTime)
}

func (l *LazyLoadShard) MultiObjectByID(ctx context.Context, query []multi.Identifier) ([]*storobj.Object, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.MultiObjectByID(ctx, query)
}

func (l *LazyLoadShard) ObjectDigests(ctx context.Context, query []multi.Identifier) ([]types.RepairResponse, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.ObjectDigests(ctx, query)
}

func (l *LazyLoadShard) ObjectDigestsInRange(ctx context.Context,
	initialUUID, finalUUID strfmt.UUID, limit int,
) (objs []types.RepairDigest, err error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.ObjectDigestsInRange(ctx, initialUUID, finalUUID, limit)
}

func (l *LazyLoadShard) ID() string {
	return shardId(l.shardOpts.index.ID(), l.shardOpts.name)
}

func (l *LazyLoadShard) drop() error {
	// if not loaded, execute simplified drop without loading shard:
	// - perform required actions
	// - remove entire shard directory
	// use lock to prevent eventual concurrent droping and loading
	l.mutex.Lock()
	defer l.mutex.Unlock()

	shard := l.currentShard()
	if shard == nil {
		// The shard is out of the shard map before drop runs, so it stops being
		// counted even when the cleanup below fails partway.
		defer l.shardOpts.promMetrics.DeleteUnloadedShard(monitoring.ShardRegistrationLazy)

		idx := l.shardOpts.index
		className := idx.Config.ClassName.String()
		shardName := l.shardOpts.name

		// cleanup metrics
		metrics, err := NewMetrics(idx.logger, l.shardOpts.promMetrics, className, shardName)
		if err != nil {
			return fmt.Errorf("shard metrics: %w", err)
		}

		metrics.DeleteShardLabels(className, shardName)

		// cleanup dimensions: not deleted in s.metrics.DeleteShardLabels
		clearDimensionMetrics(idx.Config, l.shardOpts.promMetrics, className, shardName)

		// The registry tracks open buckets in memory, not files, so purge the
		// shard's residual entries before deleting the files
		lsmkv.GlobalBucketRegistry.RemoveByPrefixes(shardPathLSM(idx.path(), shardName))

		// rename sync (must complete even if ctx is expired); RemoveAll async.
		// Mirrors Shard.drop so the unloaded path doesn't reintroduce the
		// blocking RemoveAll the loaded path was changed to avoid.
		path := shardPath(idx.path(), shardName)
		deleted, err := renameForAsyncDelete(path, idx.logger)
		if err != nil {
			return fmt.Errorf("rename shard for async delete: %w", err)
		}
		if deleted != "" {
			spawnAsyncDelete(deleted, idx.logger)
		}

		return nil
	}

	l.markUnloaded()
	return shard.drop()
}

func (l *LazyLoadShard) DebugResetVectorIndex(ctx context.Context, targetVector string) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.DebugResetVectorIndex(ctx, targetVector)
}

func (l *LazyLoadShard) DebugResetGeoIndex(ctx context.Context, propName string) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.DebugResetGeoIndex(ctx, propName)
}

func (l *LazyLoadShard) initPropertyBuckets(ctx context.Context, eg *enterrors.ErrorGroupWrapper,
	lazyLoadSegments bool, props ...*models.Property,
) {
	l.mustLoad(context.Background()).initPropertyBuckets(ctx, eg, lazyLoadSegments, props...)
}

func (l *LazyLoadShard) updatePropertyBuckets(ctx context.Context, eg *enterrors.ErrorGroupWrapper,
	property *models.Property, counts *migrationSweepCounts,
) {
	if shard := l.loadedShard(); shard != nil {
		shard.updatePropertyBuckets(ctx, eg, property, counts)
	}
}

// DropVectorIndex routes to the loaded shard or to disk, deciding and acting
// under l.mutex, which Shutdown, drop and loadIfCold all take.
//
// Disk is only for a shard whose teardown has finished. A deactivation that
// timed out on a held reference leaves the shard loaded with its shutdown
// pending, and the last reference's release later runs that teardown on its own
// goroutine, without l.mutex. Deleting the vector's files while the store still
// holds them, before or during that teardown, fails its flush, and the tenant
// cannot reactivate until the process restarts.
//
// No reference is taken. This runs in the RAFT apply, and releasing a reference
// runs a pending shutdown inline on the releasing goroutine.
func (l *LazyLoadShard) DropVectorIndex(ctx context.Context, targetVector string) error {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	if shard := l.currentShard(); shard != nil && !shard.teardownFinished() {
		return shard.DropVectorIndex(ctx, targetVector)
	}
	return l.dropUnloadedVectorIndex(targetVector)
}

// sweepDroppedVectorIndexes finishes the drops of targets under the loading
// mutex, so a load cannot start against the offline removal and the file
// lock stays a backstop: the loaded shard retries its own drops, a cold one
// is cleaned on disk.
func (l *LazyLoadShard) sweepDroppedVectorIndexes(targets []string) error {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	if shard := l.currentShard(); shard != nil && !shard.teardownFinished() {
		return shard.retryDroppedVectorIndexes(targets)
	}
	for _, target := range targets {
		err := l.dropUnloadedVectorIndex(target)
		if err != nil {
			return err
		}
	}
	return nil
}

func (l *LazyLoadShard) dropUnloadedVectorIndex(targetVector string) error {
	// Shard is not loaded — remove files directly from disk. Delegate to the
	// shared helper so file path logic is defined in one place.
	// The collection's other vector names guard against removing a sibling whose
	// own bucket collides with one of this target's artifact names.
	class := l.shardOpts.index.getClass()
	if class == nil {
		class = l.shardOpts.class
	}
	if err := newVectorDropIndexHelper().removeVectorIndexFiles(
		l.shardOpts.index.path(), l.shardOpts.name, targetVector,
		otherTargetVectors(class, targetVector)); err != nil {
		return err
	}

	// The dimension rows stay for now: opening the bucket from disk to clear
	// them would put an O(objects) walk inside the RAFT apply, for every
	// inactive tenant of the collection, under this shard's mutex. The drop
	// task clears them per unit, and this tenant clears them when it next
	// loads. Dropping the saved usage record is what stops the gap being
	// visible: the record is keyed by a hash of the active vector configs
	// alone, so without this a re-created name with the same config would
	// serve the pre-drop numbers straight from cache.
	return shardusage.RemoveComputedUsageDataForUnloadedShard(
		l.shardOpts.index.path(), l.shardOpts.name)
}

func (l *LazyLoadShard) HaltForTransfer(ctx context.Context, offloading bool) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.HaltForTransfer(ctx, offloading)
}

func (l *LazyLoadShard) ListBackupFiles(ctx context.Context, ret *backup.ShardDescriptor) ([]string, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.ListBackupFiles(ctx, ret)
}

func (l *LazyLoadShard) CreateBackupSnapshot(ctx context.Context, sd *backup.ShardDescriptor, shardStaging backup.ShardStaging, gate reindexGate) ([]string, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.CreateBackupSnapshot(ctx, sd, shardStaging, gate)
}

func (l *LazyLoadShard) CreateReplicaSnapshot(ctx context.Context, stagingRoot string) ([]string, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.CreateReplicaSnapshot(ctx, stagingRoot)
}

func (l *LazyLoadShard) resumeMaintenanceCycles(ctx context.Context) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.resumeMaintenanceCycles(ctx)
}

func (l *LazyLoadShard) GetFileMetadata(ctx context.Context, relativeFilePath string) (file.FileMetadata, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return file.FileMetadata{}, err
	}
	return shard.GetFileMetadata(ctx, relativeFilePath)
}

func (l *LazyLoadShard) GetFile(ctx context.Context, relativeFilePath string) (io.ReadCloser, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.GetFile(ctx, relativeFilePath)
}

func (l *LazyLoadShard) SetPropertyLengths(props []inverted.Property) error {
	return l.mustLoad(context.Background()).SetPropertyLengths(props)
}

func (l *LazyLoadShard) AnalyzeObject(object *storobj.Object) ([]inverted.Property, []inverted.NilProperty, []inverted.NestedProperty, error) {
	return l.mustLoad(context.Background()).AnalyzeObject(object)
}

func (l *LazyLoadShard) AnalyzeObjectForMigrationWithOverlay(object *storobj.Object,
	overlay map[string]inverted.PropertyOverlay,
) ([]inverted.Property, []inverted.NilProperty, error) {
	return l.mustLoad(context.Background()).AnalyzeObjectForMigrationWithOverlay(object, overlay)
}

func (l *LazyLoadShard) Dimensions(ctx context.Context, targetVector string) (int, error) {
	if shard := l.loadedShard(); shard != nil {
		return shard.Dimensions(ctx, targetVector)
	}

	// For unloaded shards, get dimensions from unloaded shard/tenant calculation
	idx := l.shardOpts.index
	dimensionality, err := shardusage.CalculateUnloadedDimensionsUsage(ctx, idx.logger, idx.path(), l.shardOpts.name, targetVector)
	if err != nil {
		return 0, err
	}
	return dimensionality.Count * dimensionality.Dimensions, nil
}

func (l *LazyLoadShard) QuantizedDimensions(ctx context.Context, targetVector string, segments int) (int, error) {
	return l.mustLoad(context.Background()).QuantizedDimensions(ctx, targetVector, segments)
}

func (l *LazyLoadShard) Aggregate(ctx context.Context, params aggregation.Params, modules *modules.Provider) (*aggregation.Result, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.Aggregate(ctx, params, modules)
}

func (l *LazyLoadShard) MergeObject(ctx context.Context, object objects.MergeDocument) error {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return err
	}
	return shard.MergeObject(ctx, object)
}

func (l *LazyLoadShard) WithVectorIndex(targetVector string, f func(index VectorIndex) error) (bool, error) {
	return l.mustLoad(context.Background()).WithVectorIndex(targetVector, f)
}

func (l *LazyLoadShard) WithVectorIndexQueue(targetVector string, f func(queue *VectorIndexQueue) error) (bool, error) {
	return l.mustLoad(context.Background()).WithVectorIndexQueue(targetVector, f)
}

func (l *LazyLoadShard) AcquireVectorIndex(targetVector string) (VectorIndex, func(), bool) {
	return l.mustLoad(context.Background()).AcquireVectorIndex(targetVector)
}

func (l *LazyLoadShard) AcquireVectorIndexQueue(targetVector string) (*VectorIndexQueue, func(), bool) {
	return l.mustLoad(context.Background()).AcquireVectorIndexQueue(targetVector)
}

func (l *LazyLoadShard) ForEachVectorIndex(f func(targetVector string, index VectorIndex) error) error {
	return l.mustLoad(context.Background()).ForEachVectorIndex(f)
}

func (l *LazyLoadShard) ForEachVectorQueue(f func(targetVector string, queue *VectorIndexQueue) error) error {
	return l.mustLoad(context.Background()).ForEachVectorQueue(f)
}

func (l *LazyLoadShard) ForEachGeoQueue(f func(propName string, queue *VectorIndexQueue) error) error {
	return l.mustLoad(context.Background()).ForEachGeoQueue(f)
}

func (l *LazyLoadShard) VectorDistanceForQuery(ctx context.Context, id uint64, searchVectors []models.Vector, targets []string) ([]float32, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.VectorDistanceForQuery(ctx, id, searchVectors, targets)
}

func (l *LazyLoadShard) FillQueue(targetVector string, from uint64) error {
	return l.mustLoad(context.Background()).FillQueue(targetVector, from)
}

func (l *LazyLoadShard) RepairIndex(ctx context.Context, targetVector string) error {
	return l.mustLoad(context.Background()).RepairIndex(ctx, targetVector)
}

func (l *LazyLoadShard) RequantizeIndex(ctx context.Context, targetVector string) error {
	return l.mustLoad(context.Background()).RequantizeIndex(ctx, targetVector)
}

func (l *LazyLoadShard) Shutdown(ctx context.Context) error {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	shard := l.currentShard()
	if shard == nil {
		return nil
	}

	if err := shard.Shutdown(ctx); err != nil {
		if shard.shut.Load() {
			l.markUnloaded()
		}
		return err
	}

	// Mark as unloaded so drop() knows the correct state
	l.shard.Store(nil)
	l.markUnloaded()
	return nil
}

func (l *LazyLoadShard) preventShutdown() (release func(), err error) {
	return l.pin(loadOpts{})
}

// preventShutdownWithoutAccess is preventShutdown for background work: a load it performs does not count as access.
func (l *LazyLoadShard) preventShutdownWithoutAccess() (release func(), err error) {
	return l.pin(loadOpts{noAccess: true})
}

// pin loads with context.Background(), so a cancelled caller cannot abort a load others wait on.
func (l *LazyLoadShard) pin(opts loadOpts) (release func(), err error) {
	_, release, err = l.pinLoaded(context.Background(), opts)
	return release, err
}

// pinLoaded is pin that also returns the shard it pinned, loading it under ctx.
func (l *LazyLoadShard) pinLoaded(ctx context.Context, opts loadOpts) (*Shard, func(), error) {
	shard, _, err := l.load(ctx, opts)
	if err != nil {
		return nil, func() {}, fmt.Errorf("LazyLoadShard::preventShutdown: %w", err)
	}
	release, err := shard.preventShutdown()
	return shard, release, err
}

// HashTreeLevel maps unloaded to ErrAsyncReplicationNotActive; an empty level would read as convergence.
func (l *LazyLoadShard) HashTreeLevel(ctx context.Context, level int, discriminant *hashtree.Bitset) (digests []hashtree.Digest, err error) {
	shard := l.loadedShard()
	if shard == nil {
		return nil, errAsyncReplicationNotActive
	}
	return shard.HashTreeLevel(ctx, level, discriminant)
}

// CreateAsyncCheckpoint maps unloaded to ErrAsyncReplicationNotActive so transports
// return REST 412 / gRPC FailedPrecondition (matching the loaded path).
func (l *LazyLoadShard) CreateAsyncCheckpoint(ctx context.Context, cutoffMs int64, createdAt time.Time) error {
	shard := l.loadedShard()
	if shard == nil {
		return errAsyncReplicationNotActive
	}
	return shard.CreateAsyncCheckpoint(ctx, cutoffMs, createdAt)
}

func (l *LazyLoadShard) DeleteAsyncCheckpoint(ctx context.Context) error {
	shard := l.loadedShard()
	if shard == nil {
		return nil
	}
	return shard.DeleteAsyncCheckpoint(ctx)
}

func (l *LazyLoadShard) AsyncCheckpointRoot(ctx context.Context) (root hashtree.Digest, cutoffMs int64, createdAt time.Time, ok bool) {
	shard := l.loadedShard()
	if shard == nil {
		return hashtree.Digest{}, 0, time.Time{}, false
	}
	return shard.AsyncCheckpointRoot(ctx)
}

// IsAsyncCheckpointHostable lets Index.GetAsyncCheckpointShardStatus
// distinguish unloaded shards from "loaded but inactive".
func (l *LazyLoadShard) IsAsyncCheckpointHostable() bool {
	return l.isLoaded()
}

func (l *LazyLoadShard) HashTreeRoot() (root hashtree.Digest, ok bool) {
	shard := l.loadedShard()
	if shard == nil {
		return hashtree.Digest{}, false
	}
	return shard.HashTreeRoot()
}

func (l *LazyLoadShard) CompareDigests(ctx context.Context, sourceDigests []types.RepairDigest) ([]types.RepairDigest, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.CompareDigests(ctx, sourceDigests)
}

func (l *LazyLoadShard) ObjectList(ctx context.Context, limit int, sort []filters.Sort, cursor *filters.Cursor, additional additional.Properties, className schema.ClassName) ([]*storobj.Object, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.ObjectList(ctx, limit, sort, cursor, additional, className)
}

func (l *LazyLoadShard) WasDeleted(ctx context.Context, id strfmt.UUID) (bool, time.Time, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return false, time.Time{}, err
	}
	return shard.WasDeleted(ctx, id)
}

func (l *LazyLoadShard) Versioner() *shardVersioner {
	return l.mustLoad(context.Background()).Versioner()
}

func (l *LazyLoadShard) isReadOnly() error {
	return l.mustLoad(context.Background()).isReadOnly()
}

func (l *LazyLoadShard) preparePutObject(ctx context.Context, shardID string, object *storobj.Object) replica.SimpleResponse {
	return l.mustLoad(ctx).preparePutObject(ctx, shardID, object)
}

func (l *LazyLoadShard) preparePutObjects(ctx context.Context, shardID string, objects []*storobj.Object) replica.SimpleResponse {
	return l.mustLoad(ctx).preparePutObjects(ctx, shardID, objects)
}

func (l *LazyLoadShard) prepareMergeObject(ctx context.Context, shardID string, object *objects.MergeDocument) replica.SimpleResponse {
	return l.mustLoad(ctx).prepareMergeObject(ctx, shardID, object)
}

func (l *LazyLoadShard) prepareDeleteObject(ctx context.Context, shardID string, id strfmt.UUID, deletionTime time.Time) replica.SimpleResponse {
	return l.mustLoad(ctx).prepareDeleteObject(ctx, shardID, id, deletionTime)
}

func (l *LazyLoadShard) prepareDeleteObjects(ctx context.Context, shardID string,
	ids []strfmt.UUID, deletionTime time.Time, dryRun bool,
) replica.SimpleResponse {
	return l.mustLoad(ctx).prepareDeleteObjects(ctx, shardID, ids, deletionTime, dryRun)
}

func (l *LazyLoadShard) prepareAddReferences(ctx context.Context, shardID string, refs []objects.BatchReference) replica.SimpleResponse {
	return l.mustLoad(ctx).prepareAddReferences(ctx, shardID, refs)
}

func (l *LazyLoadShard) commitReplication(ctx context.Context, shardID string) interface{} {
	return l.mustLoad(context.Background()).commitReplication(ctx, shardID)
}

func (l *LazyLoadShard) abortReplication(ctx context.Context, shardID string) replica.SimpleResponse {
	return l.mustLoad(context.Background()).abortReplication(ctx, shardID)
}

func (l *LazyLoadShard) filePutter(ctx context.Context, shardID string) (io.WriteCloser, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return nil, err
	}
	return shard.filePutter(ctx, shardID)
}

func (l *LazyLoadShard) addToPropertySetBucket(bucket *lsmkv.Bucket, docID uint64, key []byte) error {
	return l.mustLoad(context.Background()).addToPropertySetBucket(bucket, docID, key)
}

func (l *LazyLoadShard) addToPropertyMapBucket(bucket *lsmkv.Bucket, docID uint64, key []byte, tf, propLen float32) error {
	return l.mustLoad(context.Background()).addToPropertyMapBucket(bucket, docID, key, tf, propLen)
}

func (l *LazyLoadShard) setFallbackToSearchable(fallback bool) {
	l.mustLoad(context.Background()).setFallbackToSearchable(fallback)
}

func (l *LazyLoadShard) addJobToQueue(job job) {
	l.mustLoad(context.Background()).addJobToQueue(job)
}

func (l *LazyLoadShard) batchDeleteObject(ctx context.Context, id strfmt.UUID, deletionTime time.Time) (bool, error) {
	shard, _, err := l.loadIfCold(ctx)
	if err != nil {
		return false, err
	}
	return shard.batchDeleteObject(ctx, id, deletionTime)
}

func (l *LazyLoadShard) putObjectLSM(ctx context.Context, object *storobj.Object, idBytes []byte) (objectInsertStatus, error) {
	return l.mustLoad(context.Background()).putObjectLSM(ctx, object, idBytes)
}

func (l *LazyLoadShard) mutableMergeObjectLSM(ctx context.Context, merge objects.MergeDocument, idBytes []byte) (mutableMergeResult, error) {
	return l.mustLoad(context.Background()).mutableMergeObjectLSM(ctx, merge, idBytes)
}

func (l *LazyLoadShard) updatePropertySpecificIndices(ctx context.Context, object *storobj.Object, status objectInsertStatus) error {
	return l.mustLoad(context.Background()).updatePropertySpecificIndices(ctx, object, status)
}

func (l *LazyLoadShard) updateVectorIndexIgnoreDelete(ctx context.Context, vector []float32, status objectInsertStatus) error {
	return l.mustLoad(context.Background()).updateVectorIndexIgnoreDelete(ctx, vector, status)
}

func (l *LazyLoadShard) updateVectorIndexesIgnoreDelete(ctx context.Context, vectors map[string][]float32, status objectInsertStatus) error {
	return l.mustLoad(context.Background()).updateVectorIndexesIgnoreDelete(ctx, vectors, status)
}

func (l *LazyLoadShard) updateMultiVectorIndexesIgnoreDelete(ctx context.Context, multiVectors map[string][][]float32, status objectInsertStatus) error {
	return l.mustLoad(context.Background()).updateMultiVectorIndexesIgnoreDelete(ctx, multiVectors, status)
}

func (l *LazyLoadShard) hasGeoIndex() bool {
	return l.mustLoad(context.Background()).hasGeoIndex()
}

// A cold shard reports false rather than loading: the only caller reaches this
// through ForEachLoadedShard, and the addProperty that false triggers skips cold
// shards too.
func (l *LazyLoadShard) hasGeoIndexForProp(propName string) bool {
	if !l.lockUnlessTearing() {
		// Its reload builds the index from the class, so answer from there instead of waiting.
		return l.classHasGeoProp(propName)
	}
	shard := l.currentShard()
	l.mutex.Unlock()
	if shard == nil {
		return false
	}
	return shard.hasGeoIndexForProp(propName)
}

func (l *LazyLoadShard) classHasGeoProp(propName string) bool {
	class := l.shardOpts.index.getClass()
	if class == nil {
		class = l.shardOpts.class
	}
	for _, prop := range class.Properties {
		if prop.Name == propName {
			dt, _ := schema.AsPrimitive(prop.DataType)
			return dt == schema.DataTypeGeoCoordinates
		}
	}
	return false
}

func (l *LazyLoadShard) Metrics() *Metrics {
	return l.mustLoad(context.Background()).Metrics()
}

// isLoaded waits for a load in flight, as loadedShard does. With an unloader
// it never waits on an unload: a shard whose teardown has started reads as
// unloaded, and its reload rebuilds it from the current class.
func (l *LazyLoadShard) isLoaded() bool {
	loaded, _ := l.loadState()
	return loaded
}

// loadState is isLoaded that also reports a running TryUnload teardown, which reads as not loaded.
func (l *LazyLoadShard) loadState() (loaded, tearing bool) {
	if l.unloader() == nil {
		return l.loadedShard() != nil, false
	}
	for {
		switch l.unloadPhase.Load() {
		case unloadPhaseTearing:
			return false, true
		case unloadPhaseDeciding:
			// TryUnload holds the mutex only for try-locks, atomics and counting the shard here.
			runtime.Gosched()
			continue
		default:
		}
		// A published shard means no load is in flight; the mutex is only needed to wait for one.
		if l.currentShard() != nil {
			return true, false
		}
		if l.mutex.TryLock() {
			loaded := l.currentShard() != nil
			l.mutex.Unlock()
			return loaded, false
		}
		// Announce the wait, then re-check: a TryUnload that read no waiter has
		// already published its phase, and any later one refuses.
		l.loadWaiters.Add(1)
		if l.unloadPhase.Load() != unloadPhaseNone {
			l.loadWaiters.Add(-1)
			continue
		}
		loaded := l.loadedShard() != nil
		l.loadWaiters.Add(-1)
		return loaded, false
	}
}

// isLoadedAfterTeardown is isLoaded for a caller about to read the shard's
// files, which must not overlap a teardown; the wait is bounded by one teardown.
func (l *LazyLoadShard) isLoadedAfterTeardown() bool {
	for {
		loaded, tearing := l.loadState()
		if !tearing {
			return loaded
		}
		l.loadedShard()
	}
}

func (l *LazyLoadShard) Activity() (int32, int32) {
	shard := l.currentShard()
	if shard == nil {
		if l.idleUnloaded.Load() {
			return l.savedActivityRead.Load(), l.savedActivityWrite.Load()
		}
		// don't force-load the shard, just report the same number every time, so
		// the caller can figure out there was no activity
		return 0, 0
	}

	return shard.Activity()
}

func (l *LazyLoadShard) pathLSM() string {
	return shardPathLSM(l.shardOpts.index.path(), l.shardOpts.name)
}

func (l *LazyLoadShard) blockLoading() func() {
	l.mutex.Lock()

	return func() {
		l.mutex.Unlock()
	}
}

// Only a loaded shard's reconciler can end a record; an unreadable set may hold one.
func (l *LazyLoadShard) mayHoldUndecidedRecordOf(task *distributedtask.Task) bool {
	release := l.blockLoading()
	defer release()

	if l.currentShard() != nil {
		return true
	}
	index := l.shardOpts.index
	store := NewMigrationRecordStoreForUnit(l.pathLSM(), migrationUnitOf(index, l.shardOpts.name), index.logger)
	if err := store.Load(); err != nil || len(store.Unreadable()) > 0 {
		return true
	}
	tasks := []distributedtask.TaskStatusEntry{task.StatusEntryFor(l.shardOpts.name)}
	for _, rec := range store.Records() {
		if _, found := findMigrationTask(rec.Subject(), tasks); found && !rec.FlipDecided() {
			return true
		}
	}
	return false
}

// Never revives an unmapped tenant, and loads under ctx: preventShutdown's load has no deadline.
func (i *Index) loadMappedShardForCleanup(ctx context.Context, name string) (ShardLike, func(), error) {
	if err := i.enterRead(); err != nil {
		return nil, nil, err
	}
	defer i.exitRead()
	i.shardCreateLocks.RLock(name)
	defer i.shardCreateLocks.RUnlock(name)

	shard := i.shards.Load(name)
	if shard == nil {
		return nil, nil, nil
	}
	if err := i.requireNamespaceAllowsShardLoad(callerUserRequest); err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrCleanupSweepTruncated, err)
	}
	if lazy, isLazy := shard.(*LazyLoadShard); isLazy {
		if _, _, err := lazy.loadIfCold(ctx); err != nil {
			if truncated := truncatedByCancellation(err); truncated != nil {
				return nil, nil, truncated
			}
			return nil, nil, fmt.Errorf("%w: %w", ErrCleanupShardFailed, err)
		}
	}
	release, err := shard.preventShutdown()
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrCleanupShardFailed, err)
	}
	return shard, release, nil
}

// canSkipUnloadedSweep reports whether the cleanup sweep can leave this
// shard alone; a loaded shard is never skipped, since sweeping it costs no
// load. The loading mutex covers the disk read and is released before
// returning — the hydration that follows takes it itself.
//
// Completed-migration leftovers also block a skip: only a load reclaims them.
//
// Skipping holds only while reindex state arrives through a load. Shutdown does
// not remove the shard from the index map — [Index.Shutdown] shuts its shards
// down in place — so what keeps the gate off a shard being shut down is the
// mutex: [LazyLoadShard.Shutdown] takes the one held across this disk read. A
// sweep racing an index shutdown then comes back truncated from
// [Index.forEachShardStrict] rather than as a walk that reached every shard.
func (l *LazyLoadShard) canSkipUnloadedSweep(propName, indexType string, dirs *dirNamesCache) bool {
	release := l.blockLoading()
	defer release()

	if l.currentShard() != nil {
		return false
	}
	stale, finalizable := hasStalePartialReindexState(
		l.pathLSM(), propName, indexType, dirs, l.Index().logger)
	return !stale && !finalizable
}
