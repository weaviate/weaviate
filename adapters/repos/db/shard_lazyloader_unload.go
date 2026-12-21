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
	"errors"
	"runtime"
	"time"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storagestate"
	flatent "github.com/weaviate/weaviate/entities/vectorindex/flat"
	hnswent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// unloadPhase values; see LazyLoadShard.unloadPhase.
const (
	unloadPhaseNone int32 = iota
	unloadPhaseDeciding
	unloadPhaseTearing
)

// unloader is the index's unloading policy, nil when unloading is off. Bare
// test wrappers carry no shardOpts, so it reads as off for them.
func (l *LazyLoadShard) unloader() ShardUnloader {
	if l.shardOpts == nil || l.shardOpts.index == nil {
		return nil
	}
	return l.shardOpts.index.Config.ShardUnloader
}

// LastAccess is the access clock tick of the wrapper's last pin.
func (l *LazyLoadShard) LastAccess() uint32 { return l.lastAccess.Load() }

// unloadedTime is when TryUnload last closed the shard; zero once it loads again.
func (l *LazyLoadShard) unloadedTime() time.Time {
	if ns := l.unloadedAt.Load(); ns != 0 {
		return time.Unix(0, ns)
	}
	return time.Time{}
}

// TryMarkUnloadPending claims the wrapper for one unload handoff.
func (l *LazyLoadShard) TryMarkUnloadPending() bool {
	return l.unloadPending.CompareAndSwap(false, true)
}

// ClearUnloadPending releases the claim TryMarkUnloadPending took.
func (l *LazyLoadShard) ClearUnloadPending() { l.unloadPending.Store(false) }

// UnloadPending reports whether a handoff claimed the wrapper.
func (l *LazyLoadShard) UnloadPending() bool { return l.unloadPending.Load() }

// UnloadCandidate is a lock-free pre-check for victim sampling; TryUnload decides.
func (l *LazyLoadShard) UnloadCandidate() bool {
	s := l.currentShard()
	return s != nil && !l.unloadPending.Load() && !s.shut.Load()
}

// ObjectCountHint is the live shard's approximate object count, read without
// l.mutex and including the memtables, which an idle shard may not have flushed
// yet; ok is false while the shard is not live.
func (l *LazyLoadShard) ObjectCountHint() (count int64, ok bool) {
	s := l.liveShard()
	if s == nil {
		return 0, false
	}
	b := s.store.Bucket(helpers.ObjectsBucketLSM)
	if b == nil {
		return 0, true
	}
	n, err := b.CountApproximate()
	if err != nil {
		l.shardOpts.index.logger.WithField("action", "lazy_shard_object_count_hint").WithField("shard", l.shardOpts.name).
			Warnf("count objects; the shard stays loaded: %v", err)
		return 0, false
	}
	return int64(n), true
}

// recordAccess stamps the current tick; a stalled clock ticker cannot make it stale.
func (l *LazyLoadShard) recordAccess() { l.stampAccess(accessClockReading()) }

// stampAccess raises the clock, then lastAccess, to tick, never back and only
// when they moved, so a hot shard's cache line is written at most once a tick.
func (l *LazyLoadShard) stampAccess(tick uint32) {
	raiseUint32(&accessClock, tick)
	raiseUint32(&l.lastAccess, tick)
}

// markLoaded registers a load that just published shard, records how long it
// stayed unloaded, and stamps access unless it ran for background work; callers hold l.mutex.
func (l *LazyLoadShard) markLoaded(u ShardUnloader, shard *Shard, access bool) {
	// Only once shard is published, so a status read never sees it cold and not idle-unloaded.
	l.idleUnloaded.Store(false)
	if ns := l.unloadedAt.Swap(0); ns != 0 {
		l.shardOpts.promMetrics.ObserveLazyShardReloadAfterUnload(time.Since(time.Unix(0, ns)))
	}
	if access {
		l.recordAccess()
	}
	u.Registry().add(l, shard)
}

// markUnloaded deregisters the wrapper; callers hold l.mutex. Idempotent.
func (l *LazyLoadShard) markUnloaded() {
	u := l.unloader()
	if u == nil {
		return
	}
	u.Registry().remove(l)
}

// deregisterShard is markUnloaded for shard, which a deferred shutdown just
// shut on the last release and so must not wait on l.mutex. It is a no-op once
// the wrapper is registered for another shard.
func (l *LazyLoadShard) deregisterShard(shard *Shard) {
	if u := l.unloader(); u != nil {
		u.Registry().removeShard(l, shard)
	}
}

// TryUnload tries to close the loaded shard and leave the wrapper cold in the
// shard map, and reports whether it did. Tenant status is untouched. Every lock
// it takes is a try-lock, so it never waits on a request, a RAFT apply or a
// load; a refusal leaves the shard exactly as it was.
//
// Lock order is the documented one: tryEnterRead, shardCreateLocks, l.mutex,
// shutdownLock. shardCreateLocks and tryEnterRead are released once the shard is
// marked shut and its figures are saved, so a COLD apply, a drop or an index close waits only on l.mutex
// for this one teardown (LazyLoadShard.Shutdown and drop take it), and a
// request for this shard reloads it once the teardown finished. l.mutex and
// shut keep any reload out meanwhile. It clears the unloadPending claim on return.
func (l *LazyLoadShard) TryUnload(ctx context.Context, req UnloadRequest) bool {
	idx := l.shardOpts.index
	name := l.shardOpts.name
	defer l.ClearUnloadPending()

	// Before any lock: a stale gate fetches the task list from the leader.
	if l.reindexBlocksUnload() {
		return false
	}
	if !idx.tryEnterRead() {
		return false
	}
	readEntered := true
	releaseRead := func() {
		if readEntered {
			readEntered = false
			idx.exitRead()
		}
	}
	defer releaseRead()
	if idx.closeRequestedCause() != nil {
		return false
	}

	if !idx.shardCreateLocks.TryLock(name) {
		return false
	}
	createLocked := true
	releaseCreateLock := func() {
		if createLocked {
			createLocked = false
			idx.shardCreateLocks.Unlock(name)
		}
	}
	defer releaseCreateLock()

	if entry, ok := idx.shards.Load(name).(*LazyLoadShard); !ok || entry != l {
		return false
	}
	// A movement's change-log calls refuse an unloaded shard, so hold it for the whole op.
	if _, held := idx.heldForMovement(name); held {
		return false
	}

	if !l.mutex.TryLock() {
		return false
	}
	defer l.mutex.Unlock()
	l.unloadPhase.Store(unloadPhaseDeciding)
	defer l.unloadPhase.Store(unloadPhaseNone)
	if l.loadWaiters.Load() > 0 || l.loadBlocked {
		return false
	}
	shard := l.currentShard()
	if shard == nil {
		return false
	}

	registry := l.unloadRegistry()
	if registry != nil {
		registry.unloading.Add(1)
		defer registry.unloading.Add(-1)
	}

	stillIdle := func() bool {
		if req.IdleTTL > 0 && !AccessClockIdle(AccessClockNow(), l.lastAccess.Load(), req.IdleTTL) {
			return false
		}
		// Checked where no pin can start: only a load re-derives the hold, and queued records would wait for the next load.
		return len(shard.migrationMirrors.heldUnarmed()) == 0 && !shard.indexQueuesHoldWork()
	}
	// No pin is left or can start, so the figures are exact; read before shut, so a panic leaves the shard serving.
	var count int64
	var dims *map[string]shardusage.DimensionsTotals
	var compression *map[string]bool
	capture := func() {
		// Not cancellable, like the teardown: a stopped policy must not leave the figures unknown.
		captureCtx := context.WithoutCancel(ctx)
		count = l.countBeforeTeardown(captureCtx, shard)
		dims = l.dimensionsBeforeTeardown(captureCtx, shard)
		compression = compressionBeforeTeardown(shard)
	}
	settled := false
	defer func() {
		// A panic after the shut mark leaves the shard published shut, which must read as shut, not as idle-unloaded.
		if !settled && shard.shut.Load() {
			l.idleUnloaded.Store(false)
			l.coldCount.Store(-1)
			l.markUnloaded()
		}
	}()
	unloaded, err := shard.tryShutdownIdle(ctx, stillIdle, capture, func() {
		// Saved, and idleUnloaded published, before Tearing, from which readers take
		// the shard as unloaded and status reads go to coldStatus.
		l.savedManualReadOnly.Store(shard.manualReadOnly.Load())
		l.coldCount.Store(count)
		l.savedDims.Store(dims)
		l.savedCompression.Store(compression)
		read, write := shard.Activity()
		l.savedActivityRead.Store(read)
		l.savedActivityWrite.Store(write)
		l.idleUnloaded.Store(true)
		l.unloadPhase.Store(unloadPhaseTearing)
		releaseCreateLock()
		releaseRead()
	})
	settled = true
	switch {
	case unloaded:
		if count := l.coldCount.Load(); count >= 0 {
			l.unloadedCount = &count
		}
		l.shard.Store(nil)
		l.markUnloaded()
		l.unloadedAt.Store(time.Now().UnixNano())
	case err != nil:
		// The torn pointer stays published as the last reference to its handles, like shardTeardownError.
		l.idleUnloaded.Store(false)
		l.coldCount.Store(-1)
		l.markUnloaded()
		idx.logger.WithField("action", "lazy_shard_unload").WithField("shard", name).
			Errorf("teardown failed mid-way; torn shard retained (unavailable until restart): %v", err)
	case shard.shut.Load():
		// A deferred shutdown completed on the published shard; it no longer counts as loaded.
		l.markUnloaded()
	default:
	}
	return unloaded
}

// countBeforeTeardown is the exact object count of a shard an unload is about to
// mark shut, or -1 if it cannot be read. No pin is left or can start, so no write
// changes it. A disk count after the teardown would miss the memtable it
// flushes: that segment gets the sidecar a cold count reads only at its next load.
// An exact count the disk cannot answer falls back to the approximate one, which
// counts a key it cannot look up as new: unknown would read as none, and usage
// limits would let the namespace grow past its quota.
func (l *LazyLoadShard) countBeforeTeardown(ctx context.Context, shard *Shard) int64 {
	count, err := shard.ObjectCount(ctx)
	if err == nil {
		return int64(count)
	}
	logger := l.shardOpts.index.logger.WithField("action", "lazy_shard_unload").WithField("shard", l.shardOpts.name)
	if b := shard.store.Bucket(helpers.ObjectsBucketLSM); b != nil {
		if approx, approxErr := b.CountApproximate(); approxErr == nil {
			logger.Warnf("count objects before the unload; the unloaded shard counts the approximate %d: %v", approx, err)
			return int64(approx)
		}
	}
	logger.Warnf("count objects before the unload; the unloaded shard counts as unknown until it loads: %v", err)
	return -1
}

// dimensionsBeforeTeardown is each target vector's raw dimensions totals of a shard
// an unload is about to mark shut, read like countBeforeTeardown, or nil if one cannot
// be read or the gauges are off, which the disk fallback covers once they are
// back on. The figures are raw, so the observer applies the vector index config
// current at each pass, as a reload would.
func (l *LazyLoadShard) dimensionsBeforeTeardown(ctx context.Context, shard *Shard) *map[string]shardusage.DimensionsTotals {
	if !shard.index.Config.TrackVectorDimensions || shard.index.Config.DisableDimensionMetrics.Get() {
		return nil
	}
	configs := shard.index.GetVectorIndexConfigs()
	dims := make(map[string]shardusage.DimensionsTotals, len(configs))
	for targetVector, cfg := range configs {
		d, err := shard.calcTargetVectorDimensions(ctx, targetVector, dimensionsScanOpts(cfg))
		if err != nil {
			l.shardOpts.index.logger.WithField("action", "lazy_shard_unload").WithField("shard", l.shardOpts.name).
				WithField("target_vector", targetVector).
				Warnf("read vector dimensions before the unload; the unloaded shard reads them from disk instead: %v", err)
			return nil
		}
		dims[targetVector] = d.Totals()
	}
	return &dims
}

// compressesAtLoad reports whether a load builds cfg's index compressed whatever its data: BQ needs no training.
func compressesAtLoad(cfg schemaConfig.VectorIndexConfig) bool {
	switch c := cfg.(type) {
	case hnswent.UserConfig:
		return c.BQ.Enabled
	case flatent.UserConfig:
		return c.BQ.Enabled
	default:
		return false
	}
}

// compressionBeforeTeardown is, per target vector of a shard an unload is about
// to mark shut, whether its index holds compressed data a load restores, which
// excludes the BQ a load builds from the config of the moment.
func compressionBeforeTeardown(shard *Shard) *map[string]bool {
	configs := shard.index.GetVectorIndexConfigs()
	saved := map[string]bool{}
	shard.ForEachVectorIndex(func(targetVector string, index VectorIndex) error {
		saved[targetVector] = index.Compressed() && !compressesAtLoad(configs[targetVector])
		return nil
	})
	return &saved
}

// readLiveStatus runs read on the loaded shard without a pin, for a status read
// that found the create lock busy, or returns coldStatus when the shard is not
// loaded or a TryUnload tears it down. Like GetStatus, a value read from a shard
// that turns out shut is dropped: one an unload marks is read again, and one
// shut otherwise, as by a COLD apply, a drop or a torn unload, is errShardBusy.
func (l *LazyLoadShard) readLiveStatus(shardName string, read func(shard ShardLike) error) (storagestate.Status, error) {
	for {
		idle := l.idleUnloaded.Load()
		if l.unloadPhase.Load() == unloadPhaseTearing {
			cold, _ := l.coldStatus(idle)
			return cold, nil
		}
		s := l.currentShard()
		if s == nil {
			cold, _ := l.coldStatus(idle)
			return cold, nil
		}
		err := read(s)
		if !s.shut.Load() {
			return "", err
		}
		if l.unloadPhase.Load() == unloadPhaseNone && l.currentShard() == s {
			return "", busyShardErr(shardName)
		}
		// Shut while deciding: the unload publishes Tearing next, or it refused.
		runtime.Gosched()
	}
}

// reindexBlocksUnload reports whether a runtime reindex may be using the shard,
// which the RAFT FSM would keep from going cold. Like refuseIfReindexInFlight,
// a gate error or a missing database refuses.
func (l *LazyLoadShard) reindexBlocksUnload() bool {
	idx := l.shardOpts.index
	if idx.db == nil {
		return true
	}
	live, err := idx.db.unloadReindexGate()(idx.Config.ClassName.String(), l.shardOpts.name)
	return live || err != nil
}

func (l *LazyLoadShard) unloadRegistry() *LoadedShardRegistry {
	if u := l.unloader(); u != nil {
		return u.Registry()
	}
	return nil
}

var errQueueHoldsWork = errors.New("index queue holds work")

// indexQueuesHoldWork reports whether an async indexing queue still holds records, which an unload would leave unindexed until the next load.
func (s *Shard) indexQueuesHoldWork() bool {
	busy := func(_ string, q *VectorIndexQueue) error {
		if q.Size() > 0 {
			return errQueueHoldsWork
		}
		return nil
	}
	return s.ForEachVectorQueue(busy) != nil || s.ForEachGeoQueue(busy) != nil
}
