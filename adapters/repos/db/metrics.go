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
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/usecases/monitoring"
)

var defaultDurationBuckets = prometheus.ExponentialBuckets(0.01, 2, 16) // 10ms to ~5min

type Metrics struct {
	logger                logrus.FieldLogger
	monitoring            bool
	batchTime             prometheus.ObserverVec
	batchDeleteTime       prometheus.ObserverVec
	batchCount            prometheus.Counter
	batchCountBytes       prometheus.Counter
	objectTime            prometheus.ObserverVec
	startupDurations      prometheus.ObserverVec
	filteredVectorFilter  prometheus.Observer
	filteredVectorVector  prometheus.Observer
	filteredVectorObjects prometheus.Observer
	filteredVectorSort    prometheus.Observer
	grouped               bool
	baseMetrics           *monitoring.PrometheusMetrics

	shardsCount                       *prometheus.GaugeVec
	shardStatusUpdateDurationsSeconds *prometheus.HistogramVec

	// async replication metrics
	asyncReplicationHashTreeInitCount        prometheus.Counter
	asyncReplicationHashTreeInitQueued       prometheus.Gauge
	asyncReplicationHashTreeInitRunning      prometheus.Gauge
	asyncReplicationHashTreeInitFailureCount prometheus.Counter
	asyncReplicationHashTreeInitDuration     prometheus.Histogram

	asyncReplicationIterationCount        prometheus.Counter
	asyncReplicationIterationRunning      prometheus.Gauge
	asyncReplicationIterationFailureCount prometheus.Counter
	asyncReplicationIterationDuration     prometheus.Histogram

	asyncReplicationHashtreeDiffDuration      prometheus.Histogram
	asyncReplicationObjectDigestsDiffDuration prometheus.Histogram

	asyncReplicationPropagationCount        prometheus.Counter
	asyncReplicationPropagationFailureCount prometheus.Counter
	asyncReplicationPropagationObjectCount  prometheus.Counter
	asyncReplicationPropagationDuration     prometheus.Histogram

	asyncReplicationObjectsDiffCount    prometheus.Counter
	asyncReplicationLocalDeletionsCount prometheus.Counter

	// async checkpoint metrics
	asyncCheckpointCreateCount        prometheus.Counter
	asyncCheckpointCreateFailureCount prometheus.Counter
	asyncCheckpointDeleteCount        prometheus.Counter
	asyncCheckpointExpiredCount       prometheus.Counter
	asyncCheckpointActive             prometheus.Gauge
	asyncCheckpointLifetimeSeconds    prometheus.Histogram

	objttlFindUuidsCount             prometheus.Counter
	objttlFindUuidsFailureCount      prometheus.Counter
	objttlFindUuidsRunning           prometheus.Gauge
	objttlFindUuidsDuration          prometheus.Histogram
	objttlFindUuidsObjectsFound      prometheus.Counter
	objttlBatchDeletesCount          prometheus.Counter
	objttlBatchDeletesFailureCount   prometheus.Counter
	objttlBatchDeletesRunning        prometheus.Gauge
	objttlBatchDeletesDuration       prometheus.Histogram
	objttlBatchDeletesObjectsDeleted prometheus.Counter
}

func NewMetrics(
	logger logrus.FieldLogger, prom *monitoring.PrometheusMetrics,
	className, shardName string,
) (*Metrics, error) {
	m := &Metrics{
		logger: logger,
	}

	if prom == nil {
		return m, nil
	}

	m.baseMetrics = prom

	if prom.Group {
		className = "n/a"
		shardName = "n/a"
		m.grouped = true
	}

	m.monitoring = true
	m.batchTime = prom.BatchTime.MustCurryWith(prometheus.Labels{
		"class_name": className,
		"shard_name": shardName,
	})
	m.batchDeleteTime = prom.BatchDeleteTime.MustCurryWith(prometheus.Labels{
		"class_name": className,
		"shard_name": shardName,
	})
	m.batchCount = prom.BatchCount.With(prometheus.Labels{
		"class_name": className,
		"shard_name": shardName,
	})
	m.batchCountBytes = prom.BatchCountBytes.With(prometheus.Labels{
		"class_name": className,
		"shard_name": shardName,
	})
	m.objectTime = prom.ObjectsTime.MustCurryWith(prometheus.Labels{
		"class_name": className,
		"shard_name": shardName,
	})
	m.startupDurations = prom.StartupDurations.MustCurryWith(prometheus.Labels{
		"class_name": className,
		"shard_name": shardName,
	})

	m.filteredVectorFilter = prom.QueriesFilteredVectorDurations.With(prometheus.Labels{
		"class_name": className,
		"shard_name": shardName,
		"operation":  "filter",
	})

	m.filteredVectorVector = prom.QueriesFilteredVectorDurations.With(prometheus.Labels{
		"class_name": className,
		"shard_name": shardName,
		"operation":  "vector",
	})

	m.filteredVectorObjects = prom.QueriesFilteredVectorDurations.With(prometheus.Labels{
		"class_name": className,
		"shard_name": shardName,
		"operation":  "objects",
	})

	m.filteredVectorSort = prom.QueriesFilteredVectorDurations.With(prometheus.Labels{
		"class_name": className,
		"shard_name": shardName,
		"operation":  "sort",
	})

	if prom.Registerer == nil {
		prom.Registerer = prometheus.DefaultRegisterer
	}

	// TODO: This is a temporary solution to avoid duplicating metrics registered
	// in the index package. it shall be removed once the index package metric is refactored
	// and to bring the metrics to the db package.
	shardsCount := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "weaviate_index_shards_total",
		Help: "Total number of shards per index status",
	}, []string{"status"}) // status: READONLY, INDEXING, LOADING, READY, SHUTDOWN

	shardStatusUpdateDurationsSeconds := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "weaviate_index_shard_status_update_duration_seconds",
		Help: "Time taken to update shard status in seconds",
	}, []string{"status"}) // status: READONLY, INDEXING, LOADING, READY, SHUTDOWN

	// Try to register metrics, reuse existing ones if already registered
	if err := prom.Registerer.Register(shardsCount); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			shardsCount = are.ExistingCollector.(*prometheus.GaugeVec)
		}
	}

	if err := prom.Registerer.Register(shardStatusUpdateDurationsSeconds); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			shardStatusUpdateDurationsSeconds = are.ExistingCollector.(*prometheus.HistogramVec)
		}
	}

	m.shardsCount = shardsCount
	m.shardStatusUpdateDurationsSeconds = shardStatusUpdateDurationsSeconds

	// Async Replication Metrics

	var err error

	var alreadyRegistered bool

	m.asyncReplicationHashTreeInitCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(
		prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_replication_hashtree_init_count",
			Help:      "Count of async replication hashtree initializations",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_hashtree_init_count: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationHashTreeInitCount.Add(0)
	}

	m.asyncReplicationHashTreeInitQueued, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(
		prom.Registerer,
		prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "weaviate",
			Name:      "async_replication_hashtree_init_queued",
			Help:      "Number of hashtree initializations waiting for an init slot",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_hashtree_init_queued: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationHashTreeInitQueued.Set(0)
	}

	m.asyncReplicationHashTreeInitRunning, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(
		prom.Registerer,
		prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "weaviate",
			Name:      "async_replication_hashtree_init_running",
			Help:      "Number of currently running hashtree initializations",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_hashtree_init_running: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationHashTreeInitRunning.Set(0)
	}

	m.asyncReplicationHashTreeInitFailureCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(
		prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_replication_hashtree_init_failure_count",
			Help:      "Count of async replication hashtree initialization failures",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_hashtree_init_failure_count: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationHashTreeInitFailureCount.Add(0)
	}

	m.asyncReplicationHashTreeInitDuration, _, err = monitoring.EnsureRegisteredMetric(
		prom.Registerer,
		prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "weaviate",
			Name:      "async_replication_hashtree_init_duration_seconds",
			Help:      "Duration of hashtree initialization in seconds",
			Buckets:   defaultDurationBuckets,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_hashtree_init_duration_seconds: %w", err)
	}

	m.asyncReplicationIterationCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(
		prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_replication_iteration_count",
			Help:      "Count of async replication comparison iterations",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_iteration_count: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationIterationCount.Add(0)
	}

	m.asyncReplicationIterationRunning, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(
		prom.Registerer,
		prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "weaviate",
			Name:      "async_replication_iteration_running",
			Help:      "Number of currently running async replication iterations",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_iteration_running: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationIterationRunning.Set(0)
	}

	m.asyncReplicationIterationFailureCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(
		prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_replication_iteration_failure_count",
			Help:      "Count of async replication iteration failures",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_iteration_failure_count: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationIterationFailureCount.Add(0)
	}

	m.asyncReplicationIterationDuration, _, err = monitoring.EnsureRegisteredMetric(
		prom.Registerer,
		prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "weaviate",
			Name:      "async_replication_iteration_duration_seconds",
			Help:      "Duration of async replication comparison iterations in seconds",
			Buckets:   defaultDurationBuckets,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_iteration_duration_seconds: %w", err)
	}

	m.asyncReplicationHashtreeDiffDuration, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "weaviate",
			Name:      "async_replication_hashtree_diff_duration_seconds",
			Help:      "Duration of async replication hashtree diff computation in seconds",
			Buckets:   defaultDurationBuckets,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_hashtree_diff_duration_seconds: %w", err)
	}

	m.asyncReplicationObjectDigestsDiffDuration, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "weaviate",
			Name:      "async_replication_object_digests_diff_duration_seconds",
			Help:      "Duration of async replication object digests diff computation in seconds",
			Buckets:   defaultDurationBuckets,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_object_digests_diff_duration_seconds: %w", err)
	}

	m.asyncReplicationPropagationCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_replication_propagation_count",
			Help:      "Count of async replication propagation executions",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_propagation_count: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationPropagationCount.Add(0)
	}

	m.asyncReplicationPropagationFailureCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_replication_propagation_failure_count",
			Help:      "Count of async replication propagation failures",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_propagation_failure_count: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationPropagationFailureCount.Add(0)
	}

	m.asyncReplicationPropagationObjectCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_replication_propagation_object_count",
			Help:      "Count of objects propagated by async replication",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_propagation_object_count: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationPropagationObjectCount.Add(0)
	}

	m.asyncReplicationPropagationDuration, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "weaviate",
			Name:      "async_replication_propagation_duration_seconds",
			Help:      "Duration of async replication propagation in seconds",
			Buckets:   defaultDurationBuckets,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_propagation_duration_seconds: %w", err)
	}

	m.asyncReplicationObjectsDiffCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_replication_objects_diff_total",
			Help:      "Total objects found in diff per hashbeat cycle (queued for propagation or locally deleted before propagation).",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_objects_diff_total: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationObjectsDiffCount.Add(0)
	}

	m.asyncReplicationLocalDeletionsCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_replication_local_deletions_total",
			Help:      "Total local object deletions applied due to remote-deleted verdicts or deletion-conflict responses during async replication.",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_replication_local_deletions_total: %w", err)
	}
	if !alreadyRegistered {
		m.asyncReplicationLocalDeletionsCount.Add(0)
	}

	// Label-free for bounded cardinality; per-shard context comes from logs.

	m.asyncCheckpointCreateCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_checkpoint_create_total",
			Help:      "Successful local async-checkpoint creations (includes replacements).",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_checkpoint_create_total: %w", err)
	}
	if !alreadyRegistered {
		m.asyncCheckpointCreateCount.Add(0)
	}

	m.asyncCheckpointCreateFailureCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_checkpoint_create_failure_total",
			Help:      "Failed CreateAsyncCheckpoint calls (stale createdAt + async-rep-not-active).",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_checkpoint_create_failure_total: %w", err)
	}
	if !alreadyRegistered {
		m.asyncCheckpointCreateFailureCount.Add(0)
	}

	m.asyncCheckpointDeleteCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_checkpoint_delete_total",
			Help:      "Explicit DeleteAsyncCheckpoint calls that cleared an active checkpoint (stop/disable clears excluded).",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_checkpoint_delete_total: %w", err)
	}
	if !alreadyRegistered {
		m.asyncCheckpointDeleteCount.Add(0)
	}

	m.asyncCheckpointExpiredCount, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "weaviate",
			Name:      "async_checkpoint_expired_total",
			Help:      "Checkpoints cleared for outliving the max lifetime without a delete (e.g. the planning coordinator crashed).",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_checkpoint_expired_total: %w", err)
	}
	if !alreadyRegistered {
		m.asyncCheckpointExpiredCount.Add(0)
	}

	m.asyncCheckpointActive, alreadyRegistered, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "weaviate",
			Name:      "async_checkpoint_active",
			Help:      "Shards on this node currently holding an active checkpoint. Replacements don't change the count.",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_checkpoint_active: %w", err)
	}
	if !alreadyRegistered {
		m.asyncCheckpointActive.Set(0)
	}

	m.asyncCheckpointLifetimeSeconds, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "weaviate",
			Name:      "async_checkpoint_lifetime_seconds",
			Help:      "Time a checkpoint stayed active before being cleared (explicit delete, replacement, stop/disable, or expiry).",
			Buckets:   defaultDurationBuckets,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering async_checkpoint_lifetime_seconds: %w", err)
	}

	// objects ttl - find uuids

	m.objttlFindUuidsCount, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Name: "weaviate_objects_ttl_deletion_finduuids_count",
			Help: "Count of object ttl find uuids executions",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering objects_ttl_deletion_finduuids_count: %w", err)
	}

	m.objttlFindUuidsFailureCount, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Name: "weaviate_objects_ttl_deletion_finduuids_failure_count",
			Help: "Count of object ttl find uuids failures",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering objects_ttl_deletion_finduuids_failure_count: %w", err)
	}

	m.objttlFindUuidsRunning, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "weaviate_objects_ttl_deletion_finduuids_running",
			Help: "Number of object ttl find uuids running currently",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering objects_ttl_deletion_finduuids_running: %w", err)
	}

	m.objttlFindUuidsDuration, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "weaviate_objects_ttl_deletion_finduuids_duration_seconds",
			Help:    "Duration of object ttl find uuids in seconds",
			Buckets: monitoring.LatencyBuckets,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering objects_ttl_deletion_finduuids_duration: %w", err)
	}

	m.objttlFindUuidsObjectsFound, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Name: "weaviate_objects_ttl_deletion_finduuids_objects_found",
			Help: "Count of expired objects found per shard/tenant",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering objects_ttl_deletion_finduuids_objects_found: %w", err)
	}

	// objects ttl - batch deletes

	m.objttlBatchDeletesCount, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Name: "weaviate_objects_ttl_deletion_batchdeletes_count",
			Help: "Count of object ttl batch deletes executions",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering objects_ttl_deletion_batchdeletes_count: %w", err)
	}

	m.objttlBatchDeletesFailureCount, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Name: "weaviate_objects_ttl_deletion_batchdeletes_failure_count",
			Help: "Count of object ttl batch deletes failures",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering objects_ttl_deletion_batchdeletes_failure_count: %w", err)
	}

	m.objttlBatchDeletesRunning, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "weaviate_objects_ttl_deletion_batchdeletes_running",
			Help: "Number of object ttl batch deletes running currently",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering objects_ttl_deletion_batchdeletes_running: %w", err)
	}

	m.objttlBatchDeletesDuration, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "weaviate_objects_ttl_deletion_batchdeletes_duration_seconds",
			Help:    "Duration of object ttl batch deletes in seconds",
			Buckets: monitoring.LatencyBuckets,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering objects_ttl_deletion_batchdeletes_duration: %w", err)
	}

	m.objttlBatchDeletesObjectsDeleted, _, err = monitoring.EnsureRegisteredMetric(prom.Registerer,
		prometheus.NewCounter(prometheus.CounterOpts{
			Name: "weaviate_objects_ttl_deletion_batchdeletes_objects_deleted",
			Help: "Count of expired objects deleted per shard/tenant",
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("registering objects_ttl_deletion_batchdeletes_objects_deleted: %w", err)
	}

	return m, nil
}

// UpdateShardStatus moves a shard between status buckets; an empty old
// registers, an empty new releases.
func (m *Metrics) UpdateShardStatus(old, new string) {
	if m.shardsCount == nil {
		return
	}

	if old != "" {
		m.shardsCount.WithLabelValues(old).Dec()
	}

	if new != "" {
		m.shardsCount.WithLabelValues(new).Inc()
	}
}

func (m *Metrics) ObserveUpdateShardStatus(status string, duration time.Duration) {
	if m.shardStatusUpdateDurationsSeconds == nil {
		return
	}

	m.shardStatusUpdateDurationsSeconds.With(prometheus.Labels{"status": status}).Observe(float64(duration.Seconds()))
}

func (m *Metrics) DeleteShardLabels(class, shard string) {
	if m.grouped {
		// never delete the shared label, only individual ones
		return
	}

	m.baseMetrics.DeleteShard(class, shard)
}

func (m *Metrics) BatchObject(start time.Time, size int) {
	took := time.Since(start)
	m.logger.WithField("action", "batch_objects").
		WithField("batch_size", size).
		WithField("took", took).
		Tracef("object batch took %s", took)
}

func (m *Metrics) ObjectStore(start time.Time) {
	took := time.Since(start)
	m.logger.WithField("action", "store_object_store").
		WithField("took", took).
		Tracef("storing objects in KV/inverted store took %s", took)

	if !m.monitoring {
		return
	}

	m.batchTime.With(prometheus.Labels{"operation": "object_storage"}).
		Observe(float64(took / time.Millisecond))
}

func (m *Metrics) VectorIndex(start time.Time) {
	took := time.Since(start)
	m.logger.WithField("action", "store_vector_index").
		WithField("took", took).
		Tracef("storing objects vector index took %s", took)

	if !m.monitoring {
		return
	}

	m.batchTime.With(prometheus.Labels{"operation": "vector_storage"}).
		Observe(float64(took / time.Millisecond))
}

func (m *Metrics) PutObject(start time.Time) {
	took := time.Since(start)
	m.logger.WithField("action", "store_object_store_single_object_in_tx").
		WithField("took", took).
		Tracef("storing single object (complete) in KV/inverted took %s", took)

	if !m.monitoring {
		return
	}

	m.objectTime.With(prometheus.Labels{
		"operation": "put",
		"step":      "total",
	}).Observe(float64(took) / float64(time.Millisecond))
}

func (m *Metrics) PutObjectDetermineStatus(start time.Time) {
	took := time.Since(start)
	m.logger.WithField("action", "store_object_store_determine_status").
		WithField("took", took).
		Tracef("retrieving previous and determining status in KV took %s", took)

	if !m.monitoring {
		return
	}

	m.objectTime.With(prometheus.Labels{
		"operation": "put",
		"step":      "retrieve_previous_determine_status",
	}).Observe(float64(took) / float64(time.Millisecond))
}

// DocIDLockWait records how long a write waited for its object's docIdLock.
func (m *Metrics) DocIDLockWait(operation string, start time.Time) {
	if !m.monitoring {
		return
	}

	m.objectTime.With(prometheus.Labels{
		"operation": operation,
		"step":      "docid_lock_wait",
	}).Observe(float64(time.Since(start)) / float64(time.Millisecond))
}

func (m *Metrics) PutObjectUpsertObject(start time.Time) {
	took := time.Since(start)
	m.logger.WithField("action", "store_object_store_upsert_object_data").
		WithField("took", took).
		Tracef("storing object data in KV took %s", took)

	if !m.monitoring {
		return
	}

	m.objectTime.With(prometheus.Labels{
		"operation": "put",
		"step":      "upsert_object_store",
	}).Observe(float64(took) / float64(time.Millisecond))
}

func (m *Metrics) PutObjectUpdateInverted(start time.Time) {
	took := time.Since(start)
	m.logger.WithField("action", "store_object_store_update_inverted").
		WithField("took", took).
		Tracef("updating inverted index for single object took %s", took)

	if !m.monitoring {
		return
	}

	m.objectTime.With(prometheus.Labels{
		"operation": "put",
		"step":      "inverted_total",
	}).Observe(float64(took) / float64(time.Millisecond))
}

func (m *Metrics) InvertedDeleteOld(start time.Time) {
	took := time.Since(start)
	m.logger.WithField("action", "inverted_delete_old").
		WithField("took", took).
		Tracef("deleting old entries from inverted index %s", took)
	if !m.monitoring {
		return
	}

	m.objectTime.With(prometheus.Labels{
		"operation": "put",
		"step":      "inverted_delete",
	}).Observe(float64(took) / float64(time.Millisecond))
}

func (m *Metrics) InvertedDeleteDelta(start time.Time) {
	took := time.Since(start)
	m.logger.WithField("action", "inverted_delete_delta").
		WithField("took", took).
		Tracef("deleting delta entries from inverted index %s", took)
}

func (m *Metrics) InvertedExtend(start time.Time, propCount int) {
	took := time.Since(start)
	m.logger.WithField("action", "inverted_extend").
		WithField("took", took).
		WithField("prop_count", propCount).
		Tracef("extending inverted index took %s", took)

	if !m.monitoring {
		return
	}

	m.objectTime.With(prometheus.Labels{
		"operation": "put",
		"step":      "inverted_extend",
	}).Observe(float64(took) / float64(time.Millisecond))
}

func (m *Metrics) ShardStartup(start time.Time) {
	if !m.monitoring {
		return
	}

	took := time.Since(start)
	m.startupDurations.With(prometheus.Labels{
		"operation": "shard_total_init",
	}).Observe(float64(took) / float64(time.Millisecond))
}

func (m *Metrics) BatchDelete(start time.Time, op string) {
	if !m.monitoring {
		return
	}

	took := time.Since(start)
	m.batchDeleteTime.With(prometheus.Labels{
		"operation": op,
	}).Observe(float64(took) / float64(time.Millisecond))
}

func (m *Metrics) BatchCount(size int) {
	if !m.monitoring {
		return
	}

	m.batchCount.Add(float64(size))
}

func (m *Metrics) BatchCountBytes(size int64) {
	if !m.monitoring {
		return
	}

	m.batchCountBytes.Add(float64(size))
}

func (m *Metrics) FilteredVectorFilter(dur time.Duration) {
	if !m.monitoring {
		return
	}

	m.filteredVectorFilter.Observe(float64(dur) / float64(time.Millisecond))
}

func (m *Metrics) FilteredVectorVector(dur time.Duration) {
	if !m.monitoring {
		return
	}

	m.filteredVectorVector.Observe(float64(dur) / float64(time.Millisecond))
}

func (m *Metrics) FilteredVectorObjects(dur time.Duration) {
	if !m.monitoring {
		return
	}

	m.filteredVectorObjects.Observe(float64(dur) / float64(time.Millisecond))
}

func (m *Metrics) FilteredVectorSort(dur time.Duration) {
	if !m.monitoring {
		return
	}

	m.filteredVectorSort.Observe(float64(dur) / float64(time.Millisecond))
}

// --- Hash Tree Init ---

func (m *Metrics) IncAsyncReplicationHashTreeInitCount() {
	if m.monitoring {
		m.asyncReplicationHashTreeInitCount.Inc()
	}
}

func (m *Metrics) IncAsyncReplicationHashTreeInitQueued() {
	if m.monitoring {
		m.asyncReplicationHashTreeInitQueued.Inc()
	}
}

func (m *Metrics) DecAsyncReplicationHashTreeInitQueued() {
	if m.monitoring {
		m.asyncReplicationHashTreeInitQueued.Dec()
	}
}

func (m *Metrics) IncAsyncReplicationHashTreeInitRunning() {
	if m.monitoring {
		m.asyncReplicationHashTreeInitRunning.Inc()
	}
}

func (m *Metrics) DecAsyncReplicationHashTreeInitRunning() {
	if m.monitoring {
		m.asyncReplicationHashTreeInitRunning.Dec()
	}
}

func (m *Metrics) IncAsyncReplicationHashTreeInitFailure() {
	if m.monitoring {
		m.asyncReplicationHashTreeInitFailureCount.Inc()
	}
}

func (m *Metrics) ObserveAsyncReplicationHashTreeInitDuration(d time.Duration) {
	if m.monitoring {
		m.asyncReplicationHashTreeInitDuration.Observe(d.Seconds())
	}
}

// --- Iteration Metrics ---

func (m *Metrics) IncAsyncReplicationIterationCount() {
	if m.monitoring {
		m.asyncReplicationIterationCount.Inc()
	}
}

func (m *Metrics) IncAsyncReplicationIterationRunning() {
	if m.monitoring {
		m.asyncReplicationIterationRunning.Inc()
	}
}

func (m *Metrics) DecAsyncReplicationIterationRunning() {
	if m.monitoring {
		m.asyncReplicationIterationRunning.Dec()
	}
}

func (m *Metrics) IncAsyncReplicationIterationFailureCount() {
	if m.monitoring {
		m.asyncReplicationIterationFailureCount.Inc()
	}
}

func (m *Metrics) ObserveAsyncReplicationIterationDuration(d time.Duration) {
	if m.monitoring {
		m.asyncReplicationIterationDuration.Observe(d.Seconds())
	}
}

func (m *Metrics) ObserveAsyncReplicationHashtreeDiffDuration(d time.Duration) {
	if m.monitoring {
		m.asyncReplicationHashtreeDiffDuration.Observe(d.Seconds())
	}
}

func (m *Metrics) ObserveAsyncReplicationObjectDigestsDiffDuration(d time.Duration) {
	if m.monitoring {
		m.asyncReplicationObjectDigestsDiffDuration.Observe(d.Seconds())
	}
}

// --- Propagation Metrics ---

func (m *Metrics) IncAsyncReplicationPropagationCount() {
	if m.monitoring {
		m.asyncReplicationPropagationCount.Inc()
	}
}

func (m *Metrics) IncAsyncReplicationPropagationFailureCount() {
	if m.monitoring {
		m.asyncReplicationPropagationFailureCount.Inc()
	}
}

func (m *Metrics) AddAsyncReplicationPropagationObjectCount(n int) {
	if m.monitoring {
		m.asyncReplicationPropagationObjectCount.Add(float64(n))
	}
}

func (m *Metrics) ObserveAsyncReplicationPropagationDuration(d time.Duration) {
	if m.monitoring {
		m.asyncReplicationPropagationDuration.Observe(d.Seconds())
	}
}

func (m *Metrics) AddAsyncReplicationObjectsDiffCount(n int) {
	if m.monitoring {
		m.asyncReplicationObjectsDiffCount.Add(float64(n))
	}
}

func (m *Metrics) AddAsyncReplicationLocalDeletionsCount(n int) {
	if m.monitoring {
		m.asyncReplicationLocalDeletionsCount.Add(float64(n))
	}
}

// --- Async checkpoint ---

func (m *Metrics) IncAsyncCheckpointCreateCount() {
	if m == nil || !m.monitoring {
		return
	}
	m.asyncCheckpointCreateCount.Inc()
}

func (m *Metrics) IncAsyncCheckpointCreateFailureCount() {
	if m == nil || !m.monitoring {
		return
	}
	m.asyncCheckpointCreateFailureCount.Inc()
}

func (m *Metrics) IncAsyncCheckpointDeleteCount() {
	if m == nil || !m.monitoring {
		return
	}
	m.asyncCheckpointDeleteCount.Inc()
}

func (m *Metrics) IncAsyncCheckpointExpiredCount() {
	if m == nil || !m.monitoring {
		return
	}
	m.asyncCheckpointExpiredCount.Inc()
}

// IncAsyncCheckpointActive fires on inactive→active transitions only (replace doesn't change the count).
func (m *Metrics) IncAsyncCheckpointActive() {
	if m == nil || !m.monitoring {
		return
	}
	m.asyncCheckpointActive.Inc()
}

func (m *Metrics) DecAsyncCheckpointActive() {
	if m == nil || !m.monitoring {
		return
	}
	m.asyncCheckpointActive.Dec()
}

func (m *Metrics) ObserveAsyncCheckpointLifetime(d time.Duration) {
	if m == nil || !m.monitoring {
		return
	}
	m.asyncCheckpointLifetimeSeconds.Observe(d.Seconds())
}

// --- Objects TTL: find uuids ---

func (m *Metrics) IncObjectsTtlFindUuidsCount() {
	if m.monitoring {
		m.objttlFindUuidsCount.Inc()
	}
}

func (m *Metrics) IncObjectsTtlFindUuidsFailureCount() {
	if m.monitoring {
		m.objttlFindUuidsFailureCount.Inc()
	}
}

func (m *Metrics) IncObjectsTtlFindUuidsRunning() {
	if m.monitoring {
		m.objttlFindUuidsRunning.Inc()
	}
}

func (m *Metrics) DecObjectsTtlFindUuidsRunning() {
	if m.monitoring {
		m.objttlFindUuidsRunning.Dec()
	}
}

func (m *Metrics) AddObjectsTtlFindUuidsObjectsFound(count float64) {
	if m.monitoring {
		m.objttlFindUuidsObjectsFound.Add(count)
	}
}

func (m *Metrics) ObserveObjectsTtlFindUuidsDuration(d time.Duration) {
	if m.monitoring {
		m.objttlFindUuidsDuration.Observe(d.Seconds())
	}
}

// --- Objects TTL: batch deletes ---

func (m *Metrics) IncObjectsTtlBatchDeletesCount() {
	if m.monitoring {
		m.objttlBatchDeletesCount.Inc()
	}
}

func (m *Metrics) IncObjectsTtlBatchDeletesFailureCount() {
	if m.monitoring {
		m.objttlBatchDeletesFailureCount.Inc()
	}
}

func (m *Metrics) IncObjectsTtlBatchDeletesRunning() {
	if m.monitoring {
		m.objttlBatchDeletesRunning.Inc()
	}
}

func (m *Metrics) DecObjectsTtlBatchDeletesRunning() {
	if m.monitoring {
		m.objttlBatchDeletesRunning.Dec()
	}
}

func (m *Metrics) AddObjectsTtlBatchDeletesObjectsDeleted(count float64) {
	if m.monitoring {
		m.objttlBatchDeletesObjectsDeleted.Add(count)
	}
}

func (m *Metrics) ObserveObjectsTtlBatchDeletesDuration(d time.Duration) {
	if m.monitoring {
		m.objttlBatchDeletesDuration.Observe(d.Seconds())
	}
}
