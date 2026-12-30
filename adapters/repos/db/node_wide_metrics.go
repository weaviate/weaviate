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
	"io/fs"
	"strings"
	"sync"
	"time"

	"github.com/pkg/errors"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"

	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/tenantactivity"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

type nodeWideMetricsObserver struct {
	db *DB

	// Goroutines spawned by nodeWideMetricsObserver must exit after receiving on this channel.
	shutdown chan struct{}
	// shutdownOnce keeps a repeated DB.Shutdown from double-closing the channel.
	shutdownOnce sync.Once

	// The tenant maps that the most recent cycle filled, kept so the next cycle
	// can refill them instead of allocating new ones. The counters a cycle
	// compares against are kept in usage. Only the observeShards goroutine
	// touches it.
	activitySnapshot activityByCollection

	// The most tenants each collection has held since its counters map was last
	// replaced. Cleared and pruned maps keep their buckets, so a collection down
	// to less than a quarter of this gets fresh maps: the usage map on the cycle
	// the drop shows, the counters map on the next. Only the observeShards
	// goroutine touches it.
	tenantPeaks map[string]int

	// Per-namespace object counts from the previous grouped pass.
	// Only the keys are read. A namespace missing from the next pass has lost
	// its last index, so its series is deleted. Only the observeShards
	// goroutine touches it.
	previousObjectCounts map[string]int64

	// Per-namespace dimension totals from the previous grouped pass.
	// Only the keys are read. A namespace missing from the next pass
	// is set to 0 instead of deleted, because billing keeps these gauges. Only
	// the observeDimensionMetrics goroutine touches it.
	previousDimensions map[string]DimensionMetrics

	// Guards usage only. The fields above are written outside it.
	activityLock sync.RWMutex
	// Tenant usage as of the most recent cycle. Each cycle updates it in place
	// instead of building a new one, so repeated observations do not allocate.
	usage usageByCollection
}

// internal types used for tenant activity aggregation, not exposed to the user
type (
	activityByCollection map[string]activityByTenant
	activityByTenant     map[string]activity
	activity             struct {
		read  int32
		write int32
	}

	usageByCollection map[string]usageByTenant
	usageByTenant     map[string]tenantUsage
	// tenantUsage holds what the next cycle needs to compute a delta: the counter
	// values last seen, and the timestamps derived from them.
	tenantUsage struct {
		read         int32
		write        int32
		lastActivity time.Time
		lastRead     time.Time
		lastWrite    time.Time
	}
)

func newNodeWideMetricsObserver(db *DB) *nodeWideMetricsObserver {
	return &nodeWideMetricsObserver{
		db:          db,
		shutdown:    make(chan struct{}),
		tenantPeaks: map[string]int{},
	}
}

// Start goroutines for periodically polling node-wide metrics.
// Shard read/write activity and objects_count are only collected
// if metric aggregation (PROMETHEUS_MONITORING_GROUP) is enabled.
// Only start this service if DB has Prometheus enabled.
func (o *nodeWideMetricsObserver) Start() {
	if o.db.config.TrackVectorDimensions {
		enterrors.GoWrapper(o.observeDimensionMetrics, o.db.logger)
	}

	if o.db.promMetrics.Group {
		enterrors.GoWrapper(o.observeShards, o.db.logger)
	}
}

func (o *nodeWideMetricsObserver) Shutdown() {
	o.shutdownOnce.Do(func() { close(o.shutdown) })
}

func (o *nodeWideMetricsObserver) observeShards() {
	// make sure we start with a warm state, otherwise we delay the initial
	// update. This only applies to tenant activity, other metrics wait
	// for shard-readiness anyway.
	o.observeActivity()

	t30 := time.NewTicker(30 * time.Second)
	defer t30.Stop()

	t10 := time.NewTicker(10 * time.Second)
	defer t10.Stop()

	for {
		select {
		case <-o.shutdown:
			return
		case <-t10.C:
			o.observeActivity()
		case <-t30.C:
			o.observeObjectCount()
		}
	}
}

// Collect and publish the object_count metric per namespace, only when every
// index reports allShardsReady. In grouped mode nothing else writes this
// gauge: the lsmkv writers are switched off when metrics are grouped. An
// index whose walk stops leaves every series at its previous value instead
// of a partial sum. A collection being deleted counts zero. A shard that left
// the index, or whose count fails, is left out of its namespace's total.
func (o *nodeWideMetricsObserver) observeObjectCount() {
	// One copy serves both loops. Taking a second for the sum would let an index
	// created in between be counted without its allShardsReady being checked.
	indices := o.db.copyIndices()

	for _, index := range indices {
		if !index.allShardsReady.Load() {
			o.db.logger.WithFields(logrus.Fields{
				"action": "skip_observe_node_wide_metrics",
			}).Debugf("skip node-wide metrics, not all shards ready")
			return
		}
	}

	start := time.Now()

	// The empty namespace is seeded so it is published even when there are no
	// indices. On a cluster without namespaces it is this metric's only series,
	// and consumers must never see it disappear.
	countByNamespace := map[string]int64{"": 0}

	totalObjectCount := int64(0)
	for _, index := range indices {
		count, err := o.indexObjectCount(index)
		if errors.Is(err, errIndexDropped) {
			// A collection being deleted is losing its objects, so the rest of
			// the node still has a total worth publishing.
			continue
		}
		if err != nil {
			// Publishing the namespaces counted so far would report objects the
			// node never lost, so every series keeps its previous value.
			o.db.logger.WithFields(logrus.Fields{
				"action": "skip_observe_node_wide_metrics",
				"class":  index.Config.ClassName,
			}).Warnf("skip node-wide metrics, object count walk stopped: %v", err)
			return
		}
		countByNamespace[index.namespace] += count
		totalObjectCount += count
	}

	for namespace, count := range countByNamespace {
		o.db.promMetrics.ObjectCount.With(groupedLabels(namespace)).Set(float64(count))
	}

	// A namespace whose last index is gone would otherwise keep its series at
	// the count it last had. The empty namespace is always in the new map, so
	// this loop never deletes it.
	for namespace := range o.previousObjectCounts {
		if _, ok := countByNamespace[namespace]; !ok {
			o.db.promMetrics.ObjectCount.Delete(groupedLabels(namespace))
		}
	}
	o.previousObjectCounts = countByNamespace

	took := time.Since(start)
	o.db.logger.WithFields(logrus.Fields{
		"action":       "observe_node_wide_metrics",
		"took":         took,
		"object_count": totalObjectCount,
	}).Debug("observed node wide metrics")
}

// groupedLabels returns the labels of a grouped series. There is one series per
// namespace, with no class or shard of its own.
func groupedLabels(namespace string) prometheus.Labels {
	return prometheus.Labels{
		"class_name":           "n/a",
		"shard_name":           "n/a",
		"collection_namespace": namespace,
	}
}

// indexObjectCount sums one index's shard object counts without holding
// indexLock, because a cold shard reads its count off disk. A stopped walk
// returns no total, and its error names the cause so the caller can tell a
// delete from a shutdown.
func (o *nodeWideMetricsObserver) indexObjectCount(index *Index) (int64, error) {
	// The walk stops at the next shard once a close is requested rather than
	// holding this across every shard. A long hold parks DeleteIndex on
	// dropIndex.Lock, and readers taking dropIndex.RLock under indexLock queue
	// behind it.
	index.dropIndex.RLock()
	defer index.dropIndex.RUnlock()

	index.closeLock.RLock()
	defer index.closeLock.RUnlock()

	if index.closed {
		err := context.Cause(index.closeRequestedCtx)
		if err == nil {
			err = errIndexClosed
		}
		return 0, err
	}

	walkCtx, done := index.cancelOnCloseRequested(context.Background())
	defer done()

	var total int64
	err := index.ForEachShard(func(name string, _ ShardLike) error {
		if index.closeRequestedCtx.Err() != nil {
			return context.Cause(index.closeRequestedCtx)
		}
		total += o.observedShardObjectCount(walkCtx, index, name)
		return nil
	})
	if err != nil {
		return 0, err
	}

	// A callback only checks on entry, so a close request arriving during the
	// last shard's count has no callback left to stop the walk. Both checks read
	// closeRequestedCtx rather than walkCtx, whose cancellation runs in a
	// context.AfterFunc goroutine that may not have been scheduled yet.
	if index.closeRequestedCtx.Err() != nil {
		return 0, context.Cause(index.closeRequestedCtx)
	}
	return total, nil
}

// observedShardObjectCount returns the object count of the shard index.shards
// holds under name, without loading it. A missing shard or a failed count gives
// 0. The failure is logged unless a listing finds the folder missing or empty.
func (o *nodeWideMetricsObserver) observedShardObjectCount(ctx context.Context, index *Index, name string) int64 {
	index.shardCreateLocks.RLock(name)
	defer index.shardCreateLocks.RUnlock(name)

	// The shard can be unloaded, deleted or replaced while this waits for the
	// lock, so the map is read only once the lock is held.
	shard := index.shards.Load(name)
	if shard == nil {
		return 0
	}

	count, err := shard.ObjectCountAsync(ctx)
	if err == nil {
		return count
	}

	logger := o.db.logger.WithField("action", "observe_node_wide_metrics").
		WithField("shard", name).
		WithField("class", index.Config.ClassName)

	if errors.Is(err, fs.ErrNotExist) {
		hasData, dirErr := index.tenantDirExists(name)
		if dirErr != nil {
			logger.Warnf("error while getting object count for shard: %v; listing its folder failed too: %v", err, dirErr)
			return 0
		}
		if !hasData {
			// The folder is missing or empty, so there is nothing to count. Caching
			// the zero spares later ticks the failed read and the listing.
			if cold, ok := asLazyLoadShard(shard); ok {
				cold.markUnloadedEmpty()
			}
			return 0
		}
	}

	logger.Warnf("error while getting object count for shard: %v", err)
	return 0
}

// Needs no allShardsReady check: an unloaded shard reports no activity without
// being loaded.
func (o *nodeWideMetricsObserver) observeActivity() {
	start := time.Now()
	current := o.getCurrentActivity()

	o.activityLock.Lock()
	defer o.activityLock.Unlock()

	o.updateUsage(current)

	took := time.Since(start)
	o.db.logger.WithFields(logrus.Fields{
		"action": "observe_tenantactivity",
		"took":   took,
	}).Debug("observed tenant activity stats")
}

func (o *nodeWideMetricsObserver) logActivity(col, tenant, activityType string, value int32) {
	logBase := o.db.logger.WithFields(logrus.Fields{
		"action":             "tenant_activity_change",
		"collection":         col,
		"tenant":             tenant,
		"activity_type":      activityType,
		"last_counter_value": value,
	})

	var lvlStr string
	switch activityType {
	case "read":
		lvlStr = o.db.config.TenantActivityReadLogLevel.Get()
	case "write":
		lvlStr = o.db.config.TenantActivityWriteLogLevel.Get()
	default:
		lvlStr = "debug" // fall-back for any unknown activityType
	}

	level, err := logrus.ParseLevel(strings.ToLower(lvlStr))
	if err != nil {
		level = logrus.DebugLevel
		logBase.WithField("invalid_level", lvlStr).
			Warn("unknown tenant activity log level, defaulting to debug")
	}

	logBase.Logf(level, "tenant %s activity change: %s", tenant, activityType)
}

// Update the usage state from the newly observed counters. Collections and
// tenants that no longer appear are deleted, the rest are updated in place, so
// repeated observations do not allocate. A collection that lost most of its
// tenants gets a new map, carrying over the records of the tenants that are
// left.
func (o *nodeWideMetricsObserver) updateUsage(currentActivity activityByCollection) {
	now := time.Now()

	if o.usage == nil {
		o.usage = make(usageByCollection, len(currentActivity))
	}

	// drop whatever doesn't appear in the new list anymore
	for class := range o.usage {
		if _, ok := currentActivity[class]; !ok {
			delete(o.usage, class)
			delete(o.tenantPeaks, class)
		}
	}

	for class, current := range currentActivity {
		previous := o.usage[class]

		byTenant := previous
		if byTenant == nil || o.lostMostTenants(class, len(current)) {
			byTenant = make(usageByTenant, len(current))
			o.usage[class] = byTenant
		} else {
			for tenant := range byTenant {
				if _, ok := current[tenant]; !ok {
					delete(byTenant, tenant)
				}
			}
		}
		o.tenantPeaks[class] = max(o.tenantPeaks[class], len(current))

		for tenant, act := range current {
			// each record is read before it is overwritten, so previous can be the
			// map being written to
			byTenant[tenant] = o.tenantUsageDelta(class, tenant, act, previous, now)
		}
	}
}

// Whether a collection is down to less than a quarter of the tenants it peaked
// at, so that reusing its maps would keep far more buckets than it needs.
func (o *nodeWideMetricsObserver) lostMostTenants(class string, live int) bool {
	return live*4 < o.tenantPeaks[class]
}

// Derive a tenant's usage from its current counters and its record from the
// previous cycle. lastActivity moves when either counter changes, lastRead and
// lastWrite only when their own counter increases.
func (o *nodeWideMetricsObserver) tenantUsageDelta(class, tenant string, act activity, previous usageByTenant, now time.Time) tenantUsage {
	prev, ok := previous[tenant]
	if !ok {
		// this tenant didn't appear on the previous list, so we need to consider
		// it recently active
		usage := tenantUsage{read: act.read, write: act.write, lastActivity: now}

		// only track detailed value if the value is greater than the initial
		// value, otherwise we consider it just an activation without any user
		// activity
		if act.read > 1 {
			usage.lastRead = now
			o.logActivity(class, tenant, "read", act.read)
		}
		if act.write > 1 {
			usage.lastWrite = now
			o.logActivity(class, tenant, "write", act.write)
		}

		if act.read == 1 && act.write == 1 {
			// no specific activity, just an activation
			o.logActivity(class, tenant, "activation", 1)
		}
		return usage
	}

	usage := prev
	usage.read, usage.write = act.read, act.write
	if act.read == prev.read && act.write == prev.write {
		// unchanged, keep the previous timestamps
		return usage
	}

	// activity changed we need to update it
	usage.lastActivity = now
	if act.read > prev.read {
		usage.lastRead = now
		o.logActivity(class, tenant, "read", act.read)
	}
	if act.write > prev.write {
		usage.lastWrite = now
		o.logActivity(class, tenant, "write", act.write)
	}

	return usage
}

func (o *nodeWideMetricsObserver) getCurrentActivity() activityByCollection {
	o.db.indexLock.RLock()
	defer o.db.indexLock.RUnlock()

	previous := o.activitySnapshot
	current := make(activityByCollection, len(o.db.indices))
	for _, index := range o.db.indices {
		if !index.partitioningEnabled {
			continue
		}
		cn := index.Config.ClassName.String()

		// the previous counters are already kept in o.usage, so the map they were
		// read from can be refilled instead of allocated again
		tenants := previous[cn]
		switch {
		case tenants == nil:
			tenants = make(activityByTenant)
		case o.lostMostTenants(cn, len(tenants)):
			// len is last cycle's tenant count, as this cycle's is only known once
			// the map has been filled. The replacement's size becomes the peak the
			// next drop is measured against, so a collection that keeps draining
			// keeps shrinking.
			size := len(tenants)
			tenants = make(activityByTenant, size)
			o.tenantPeaks[cn] = size
		default:
			clear(tenants)
		}
		current[cn] = tenants

		index.ForEachShard(func(name string, shard ShardLike) error {
			act := activity{}
			act.read, act.write = shard.Activity()
			tenants[name] = act
			return nil
		})
	}
	o.activitySnapshot = current

	return current
}

// A zero time means the tenant saw no activity of that kind.
func (u tenantUsage) timestampFor(filter tenantactivity.UsageFilter) time.Time {
	switch filter {
	case tenantactivity.UsageFilterOnlyReads:
		return u.lastRead
	case tenantactivity.UsageFilterOnlyWrites:
		return u.lastWrite
	default:
		return u.lastActivity
	}
}

// How many tenants a filter reports. Every tenant has a total-activity
// timestamp, but a read or write filter typically matches only a few of them, so
// counting keeps Usage's result map from reserving space for the rest.
func (tenants usageByTenant) countMatching(filter tenantactivity.UsageFilter) int {
	if filter == tenantactivity.UsageFilterAll {
		return len(tenants)
	}

	count := 0
	for _, u := range tenants {
		if !u.timestampFor(filter).IsZero() {
			count++
		}
	}
	return count
}

// Usage returns a copy: every cycle rewrites the observer's own maps in place,
// so handing those out would let a caller range over a map while a cycle writes
// to it, aborting the process with "concurrent map iteration and map write".
func (o *nodeWideMetricsObserver) Usage(filter tenantactivity.UsageFilter) tenantactivity.ByCollection {
	if o == nil {
		// not loaded yet, requests could come in before the db is initialized yet
		// don't attempt to lock, as that would lead to a nil-pointer issue
		return tenantactivity.ByCollection{}
	}

	o.activityLock.RLock()
	defer o.activityLock.RUnlock()

	usage := make(tenantactivity.ByCollection, len(o.usage))
	for class, tenants := range o.usage {
		byTenant := make(tenantactivity.ByTenant, tenants.countMatching(filter))
		for tenant, u := range tenants {
			if ts := u.timestampFor(filter); !ts.IsZero() {
				byTenant[tenant] = ts
			}
		}
		usage[class] = byTenant
	}

	return usage
}

// ----------------------------------------------------------------------------
// Vector dimensions tracking
// ----------------------------------------------------------------------------

// Start a goroutine to collect vector dimension/segment metrics from the shards,
// and publish them at a regular interval. Only call this method in the constructor,
// as it does not guard access with locks.
// If vector dimension tracking is disabled, this method is a no-op: no goroutine will
// be started and the "done" channel stays nil.
func (o *nodeWideMetricsObserver) observeDimensionMetrics() {
	interval := config.DefaultTrackVectorDimensionsInterval
	if o.db.config.TrackVectorDimensionsInterval > 0 { // duration must be > 0, or time.Timer will panic
		interval = o.db.config.TrackVectorDimensionsInterval
	}

	// This is a low-priority background process, which is not time-sensitive.
	// Some downstream calls require a context, so we create one, but we needn't
	// manage it beyond making sure it doesn't leak.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	o.publishVectorMetrics(ctx)

	tick := time.NewTicker(interval)
	defer tick.Stop()

	for {
		select {
		case <-o.shutdown:
			return
		case <-tick.C:
			o.publishVectorMetrics(ctx)
		}
	}
}

func (o *nodeWideMetricsObserver) publishVectorMetrics(ctx context.Context) {
	if o.db.config.DisableDimensionMetrics.Get() {
		return
	}
	// We're a low-priority process, copy the index map to avoid blocking others.
	indices := o.db.copyIndices()

	grouped := o.db.promMetrics.Group

	var total DimensionMetrics
	// Grouped mode publishes one series per namespace instead of the node total.
	// The empty namespace is seeded so it is published even when there are no
	// indices.
	var dimsByNamespace map[string]DimensionMetrics
	if grouped {
		dimsByNamespace = map[string]DimensionMetrics{"": {}}
	}

	start := time.Now()
	defer func() {
		took := time.Since(start)
		o.db.logger.WithFields(logrus.Fields{
			"action":           "observe_node_wide_metrics",
			"took":             took,
			"total_dimensions": total.Uncompressed,
			"total_segments":   total.Compressed,
			"publish_grouped":  o.db.promMetrics.Group,
		}).Debug("published vector metrics")
	}()

	for _, index := range indices {
		func() {
			index.dropIndex.RLock()
			defer index.dropIndex.RUnlock()

			index.closeLock.RLock()
			closed := index.closed
			index.closeLock.RUnlock()
			if !closed {
				className := index.Config.ClassName.String()

				var indexTotal DimensionMetrics
				var configs map[string]schemaConfig.VectorIndexConfig
				// Avoid loading cold shards, as it may create I/O spikes.
				index.shards.Range(func(shardName string, sl ShardLike) error {
					lazy, _ := sl.(*LazyLoadShard)
					// Loaded first: an unload publishes idleUnloaded before the shard reads as unloaded.
					if !shardIsLoaded(sl) && (lazy == nil || !lazy.idleUnloaded.Load()) {
						return nil
					}
					if lazy != nil && configs == nil {
						configs = index.GetVectorIndexConfigs()
					}
					dim, ok := shardDimensionMetrics(ctx, index, shardName, sl, lazy, configs)
					if !ok {
						return nil
					}
					indexTotal = indexTotal.Add(dim)

					// Report metrics per-shard if grouping is disabled.
					if !grouped {
						o.sendVectorDimensions(className, shardName,
							namespacing.NamespaceFromQualified(className), dim)
					}
					return nil
				})

				total = total.Add(indexTotal)
				if grouped {
					dimsByNamespace[index.namespace] = dimsByNamespace[index.namespace].Add(indexTotal)
				}
			}
		}()
	}

	// Report one series per namespace when grouping is enabled. The node total
	// is their sum, so publishing it as well would double-count.
	if grouped {
		for namespace, dm := range dimsByNamespace {
			o.sendVectorDimensions("n/a", "n/a", namespace, dm)
		}

		// A namespace whose last index is gone keeps its series at 0 rather than
		// losing it. Billing reads these two gauges, so ungrouped mode keeps
		// them the same way. The empty namespace is always in the new map, so
		// this loop never touches it.
		for namespace := range o.previousDimensions {
			if _, ok := dimsByNamespace[namespace]; !ok {
				o.sendVectorDimensions("n/a", "n/a", namespace, DimensionMetrics{})
			}
		}
		o.previousDimensions = dimsByNamespace
	}
}

// shardDimensionMetrics is the dimension figures of the loaded or idle-unloaded
// shard sl, and false for a shard the gauges skip. configs is the index's
// current vector index configs, needed only when lazy is set.
func shardDimensionMetrics(ctx context.Context, index *Index, shardName string, sl ShardLike,
	lazy *LazyLoadShard, configs map[string]schemaConfig.VectorIndexConfig,
) (DimensionMetrics, bool) {
	index.shardCreateLocks.RLock(shardName)
	defer index.shardCreateLocks.RUnlock(shardName)

	if lazy != nil {
		if dims, ok := lazy.idleUnloadedDimensionality(); ok {
			// A deactivated tenant leaves the map; it stops counting, as a loaded one does.
			if index.shards.Load(shardName) != sl {
				return DimensionMetrics{}, false
			}
			return savedDimensionMetrics(configs, dims), true
		}
	}

	// Skip sl unless index.shards still holds it loaded, or QuantizedDimensions
	// would reload a released sl outside the map. Holding preventShutdown in
	// place of shardCreateLocks would fail an unload that retries for 2s.
	if index.shards.Loaded(shardName) == sl {
		return calculateShardDimensionMetrics(ctx, sl), true
	}
	if lazy == nil || index.shards.Load(shardName) != sl {
		return DimensionMetrics{}, false
	}
	return lazy.coldDimensionMetrics(ctx, configs)
}

// coldDimensionMetrics is the dimension figures of an idle-unloaded shard whose
// saved figures are unknown. It reads them off disk once, under the load mutex
// so the shard cannot load meanwhile, and saves them; it never loads the shard.
func (l *LazyLoadShard) coldDimensionMetrics(ctx context.Context, configs map[string]schemaConfig.VectorIndexConfig) (DimensionMetrics, bool) {
	release := l.blockLoading()
	defer release()

	// Loaded since the walk read it as unloaded; read live like any loaded shard.
	if shard := l.currentShard(); shard != nil {
		return calculateShardDimensionMetrics(ctx, shard), true
	}
	if !l.idleUnloaded.Load() {
		return DimensionMetrics{}, false
	}
	if dims, ok := l.idleUnloadedDimensionality(); ok {
		return savedDimensionMetrics(configs, dims), true
	}

	idx := l.shardOpts.index
	targets := make(map[string]shardusage.ScanOpts, len(configs))
	for targetVector, cfg := range configs {
		targets[targetVector] = dimensionsScanOpts(cfg)
	}
	scans, err := shardusage.CalculateUnloadedDimensionsUsageAll(ctx, idx.logger, idx.path(), l.shardOpts.name, targets)
	if err != nil {
		idx.logger.WithField("action", "observe_node_wide_metrics").WithField("shard", l.shardOpts.name).
			Warnf("read the vector dimensions of an unloaded shard; it is skipped until they can be read: %v", err)
		return DimensionMetrics{}, false
	}
	dims := make(map[string]shardusage.DimensionsTotals, len(scans))
	for targetVector, scan := range scans {
		dims[targetVector] = scan.Totals()
	}
	l.savedDims.Store(&dims)
	return savedDimensionMetrics(configs, dims), true
}

// savedDimensionMetrics applies the current configs to saved raw figures; a vector missing from either counts 0, as after a reload.
func savedDimensionMetrics(configs map[string]schemaConfig.VectorIndexConfig, dims map[string]shardusage.DimensionsTotals) DimensionMetrics {
	var total DimensionMetrics
	for targetVector, cfg := range configs {
		if d, ok := dims[targetVector]; ok {
			total = total.Add(dimensionMetricsFrom(cfg, d))
		}
	}
	return total
}

// Set vector_dimensions=DimensionMetrics.Uncompressed and vector_segments=DimensionMetrics.Compressed gauges.
func (o *nodeWideMetricsObserver) sendVectorDimensions(className, shardName, namespace string, dm DimensionMetrics) {
	if g, err := o.db.promMetrics.VectorDimensionsSum.GetMetricWithLabelValues(className, shardName, namespace); err == nil {
		g.Set(float64(dm.Uncompressed))
	}

	if g, err := o.db.promMetrics.VectorSegmentsSum.GetMetricWithLabelValues(className, shardName, namespace); err == nil {
		g.Set(float64(dm.Compressed))
	}
}

// Calculate total vector dimensions for all vector indices in the shard's parent Index.
func calculateShardDimensionMetrics(ctx context.Context, sl ShardLike) DimensionMetrics {
	var total DimensionMetrics
	for name, config := range sl.Index().GetVectorIndexConfigs() {
		dim := calcVectorDimensionMetrics(ctx, sl, name, config)
		total = total.Add(dim)
	}
	return total
}

// Calculate vector dimensions for a vector index in a shard.
func calcVectorDimensionMetrics(ctx context.Context, sl ShardLike, vecName string, vecCfg schemaConfig.VectorIndexConfig) DimensionMetrics {
	dimInfo := GetDimensionCategoryLegacy(vecCfg)
	if dimInfo.category == DimensionCategoryPQ {
		count, _ := sl.QuantizedDimensions(ctx, vecName, dimInfo.segments)
		return DimensionMetrics{Uncompressed: 0, Compressed: count}
	}
	count, _ := sl.Dimensions(ctx, vecName)
	return dimInfo.dimensionMetrics(count)
}

// dimensionMetricsFrom is calcVectorDimensionMetrics for a vector's raw figures,
// multiplied out as Shard.Dimensions and Shard.QuantizedDimensions do.
func dimensionMetricsFrom(vecCfg schemaConfig.VectorIndexConfig, d shardusage.DimensionsTotals) DimensionMetrics {
	dimInfo := GetDimensionCategoryLegacy(vecCfg)
	if dimInfo.category == DimensionCategoryPQ {
		return DimensionMetrics{Uncompressed: 0, Compressed: quantizedDimensions(d, dimInfo.segments)}
	}
	return dimInfo.dimensionMetrics(d.Dimensions)
}

// dimensionMetrics is the gauge figures of count dimensions for every category but PQ, which counts segments.
func (dimInfo DimensionInfo) dimensionMetrics(count int) DimensionMetrics {
	switch dimInfo.category {
	case DimensionCategoryBQ:
		// BQ: 1 bit per dimension, packed into uint64 blocks (8 bytes per 64 dimensions)
		// [1..64] dimensions -> 8 bytes, [65..128] dimensions -> 16 bytes, etc.
		// Roundup is required because BQ packs bits into uint64 blocks - you can't have
		// a partial uint64 block. Even 1 dimension needs a full 8-byte uint64 block.
		bytes := (count + 63) / 64 * 8 // Round up to next uint64 block, then multiply by 8 bytes
		return DimensionMetrics{Uncompressed: 0, Compressed: bytes}
	case DimensionCategoryRQ:
		// RQ: bits per dimension, where bits can be 1, 4 or 8
		// For bits=1: equivalent to BQ (1 bit per dimension, packed in uint64 blocks)
		// For bits=4: 4 bits per dimension (two dimensions per byte)
		// For bits=8: 8 bits per dimension (1 byte per dimension)
		bits := dimInfo.bits
		// RQ 8 Bit : DimensionMetrics{Uncompressed: bytes, Compressed: 0}
		// RQ 4 Bit : DimensionMetrics{Uncompressed: 0, Compressed: bytes}
		// RQ 1 Bit : DimensionMetrics{Uncompressed: 0, Compressed: bytes}
		// this because of legacy vector_dimensions_sum is uncompressed and vector_segments_sum is compressed
		if bits == 1 {
			// bits=1: same as BQ - 1 bit per dimension, packed in uint64 blocks
			return DimensionMetrics{Uncompressed: 0, Compressed: (count + 63) / 64 * 8}
		}
		if bits == 4 {
			// bits=4: two dimensions packed per byte
			return DimensionMetrics{Uncompressed: 0, Compressed: (count + 1) / 2}
		}

		// bits=8: 8 bits per dimension (1 byte per dimension)
		return DimensionMetrics{Uncompressed: count, Compressed: 0}
	default:
		return DimensionMetrics{Uncompressed: count, Compressed: 0}
	}
}
