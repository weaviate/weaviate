## Weaviate Metrics

This document is the single source of truth for Prometheus metrics exposed by Weaviate. It explains what we measure and why, how to use the metrics, and how we keep the set lean and cost‑effective.

### Purpose

- Provide a canonical list of metrics, their meaning, and intended usage
- Standardize how teams interpret and build dashboards/alerts
- Control cost and label cardinality by separating operational from analytical needs

### Source of truth

- This file (`docs/metrics.md`) is authoritative. Any metric changes (add/modify/deprecate) must be reflected here in the correct section.
- Category and Usage Status here define where a metric should live and how it should be used.

### Usage categories

- 🎯 Active (dashboard): core metrics suitable for dashboards; use stable, bounded labels
- ⚙️ Active (operational): health/run-state and background processes; sample where possible
- 🚨 Alerting: minimal, symptom based alerts with low cardinality
- 📊 Analytical (could be moved out of Prometheus): debugging/analysis; avoid long retention/high cardinality in Prometheus
- ‼️ Can be deprecated: candidates for removal; consumers should migrate off
- 🗑️ Deprecated: removed from codebase; documented for one release cycle to aid migration; remove from dashboards/alerts and drop recording rules

### Cost and cardinality guidance

- Prefer counters/gauges with a small, bounded label set
- Avoid per-tenant/per-class/per-route label explosions unless essential for operations
- Move exploratory or wide-label analytics to logs, traces, or external stores
- Rate a label Medium where its values are unbounded in principle but few in practice: one series per active value, worth watching rather than avoiding

### Change management

- Adding: include type, labels, category, and justification for labels
- Changing labels: call out cardinality impact and migration steps
- Deprecating: move to ‼️ Can be deprecated, keep for one minor release, then remove
- Alerting: document thresholds and runbook links in dashboards, not here

---

### 🎯 Active (dashboard)

#### Batch Operations
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `batch_durations_ms` | Duration in ms of a single batch | `Histogram` | `class_name, operation, shard_name` | ❌ High 

#### Object Operations
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `object_count` | Number of objects in a shard (one node-wide total per namespace when class grouping is enabled) | `Gauge` | `class_name, collection_namespace, shard_name` | ❌ High 

#### Query Operations
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `concurrent_queries_count` | Number of concurrently running query operations | `Gauge` | `class_name, query_type` | ❌ High 
| `requests_total` | Number of all requests made | `Gauge` | `api, class_name, query_type, status` | ❌ High 
| `queries_durations_ms` | Duration of queries in milliseconds | `Histogram` | `class_name, collection_namespace, query_type` | ❌ High 
| `queries_filtered_vector_durations_ms` | Duration of queries in milliseconds | `Summary` | `class_name, operation, shard_name` | ❌ High 
| `query_dimensions_total` | Vector dimensions used by read-queries involving vectors | `Counter` | `class_name, operation, query_type` | ❌ High 

#### LSM Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `lsm_active_segments` | Number of currently present segments per shard | `Gauge` | `class_name, path, shard_name, strategy` | ❌ High 
| `lsm_memtable_size` | Size of memtable by path. For `strategy="roaringset"` this is the heap the memtable holds; every other strategy reports an estimate of the bytes written to it, so the two are not comparable and an alert band fits only one. | `Gauge` | `class_name, path, shard_name, strategy` | ❌ High 

#### System Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `async_operations_running` | Number of currently ongoing async operations | `Gauge` | `class_name, operation, path, shard_name` | ❌ High 

#### Queue Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `queue_size` | Number of records in the queue | `Gauge` | `class_name, shard_name` | ❌ High 

#### Vector Index Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `vector_index_tombstones` | Number of active vector index tombstones | `Gauge` | `class_name, shard_name` | ❌ High 
| `vector_index_operations` | Total number of mutating operations on the vector index | `Gauge` | `class_name, operation, shard_name` | ❌ High 
| `vector_index_size` | The size of the vector index | `Gauge` | `class_name, shard_name` | ❌ High 
| `vector_segments_sum` | Total segments in a shard if quantization enabled | `Gauge` | `class_name, collection_namespace, shard_name` | ❌ High 
| `vector_dimensions_sum` | Total dimensions in a shard | `Gauge` | `class_name, collection_namespace, shard_name` | ❌ High 
| `vector_index_durations_ms` | Duration of typical vector index operations (insert, delete) | `Summary` | `class_name, operation, shard_name, step` | ❌ High 

#### Startup Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_startup_duration_seconds` | Seconds from process start until the node first passed the readiness check behind `/v1/.well-known/ready` (raft store open, local DB loaded, leader known, not in maintenance mode, cluster healthy, modules answering), polled once the API server is configured. 0 until ready. | `Gauge` | `-` | - Low (1 series) |
| `weaviate_vector_index_restore_duration_seconds` | Seconds to rebuild a vector index from its on-disk state (snapshot, commit logs, compressed vectors), whenever a shard opens: at boot, on tenant activation, on replica movement. Only observed when there was state to restore. `_sum` and `_count` only. | `Summary` | `-` | - Low (2 series) |
| `weaviate_vector_cache_prefill_duration_seconds` | Seconds a vector cache prefill took to complete, whenever a shard opens. Aborted and failed prefills, and shards with nothing to prefill, are not observed. `_sum` and `_count` only. | `Summary` | `-` | - Low (2 series) |
| `startup_diskio_throughput` | Disk I/O throughput in bytes per second | `Summary` | `class_name, operation, shard_name` | ❌ High 

Notes:
- The three `weaviate_*` series above carry no labels: five series per node whatever the node holds. The two summaries are cumulative over every shard open since the process started, at boot and afterwards alike (tenant activation, replica movement), so for the boot figure read them when `weaviate_startup_duration_seconds` first turns non-zero, or over the boot's time window.
- Average restore or prefill: `sum(weaviate_vector_index_restore_duration_seconds_sum) / sum(weaviate_vector_index_restore_duration_seconds_count)`, and the same for the prefill summary. Time to ready per node: `max by (instance) (weaviate_startup_duration_seconds)`.

#### Text-to-Vector (T2V) Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `t2v_concurrent_batches` | Number of batches currently running | `Gauge` | `vectorizer` | - Low 
| `t2v_batch_queue_duration_seconds` | Time of a batch spent in specific portions of the queue | `Histogram` | `operation, vectorizer` | - Low 
| `t2v_request_duration_seconds` | Duration of an individual request to the vectorizer | `Histogram` | `vectorizer` | - Low 
| `t2v_tokens_in_batch` | Number of tokens in a user-defined batch | `Histogram` | `vectorizer` | - Low 
| `t2v_tokens_in_request` | Number of tokens in an individual request sent to the vectorizer | `Histogram` | `vectorizer` | - Low 
| `t2v_rate_limit_stats` | Rate limit stats for the vectorizer | `Gauge` | `stat, vectorizer` | - Low 
| `t2v_repeat_stats` | Why batch scheduling is repeated | `Gauge` | `stat, vectorizer` | - Low 
| `t2v_requests_per_batch` | Number of requests required to process an entire (user) batch | `Histogram` | `vectorizer` | - Low 

#### Index Shard Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_index_shards_total` | Total number of shards per index status | `Gauge` | `status` | - Low 
| `weaviate_index_shard_status_update_duration_seconds` | Time taken to update shard status in seconds | `Histogram` | `status` | - Low 

#### Auto Schema Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_auto_tenant_total` | Total number of tenants processed | `Counter` | `-` | - Low 
| `weaviate_auto_tenant_duration_seconds` | Time spent in auto tenant operations | `Histogram` | `operation` | - Low 

---

### ⚙️ Active (operational)

#### Vector Index Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `vector_index_tombstone_cycle_end_timestamp_seconds` | Unix epoch timestamp of the end of the last tombstone cleanup cycle | `Gauge` | `class_name, shard_name` | ❌ High 
| `vector_index_tombstone_cycle_progress` | Ratio (percentage) of the progress of the current tombstone cleanup cycle | `Gauge` | `class_name, shard_name` | ❌ High 

#### Tenant Offload Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `tenant_offload_operation_duration_seconds` | Duration of tenant offload operations | `Histogram` | `operation, status` | ❌ High 

#### Module Usage Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_<module>_uploaded_file_size_bytes` | Size of the last uploaded usage file in bytes | `Gauge` | `-` | - Low 

#### Shard Lifecycle Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_shards` | Number of shards the node holds, by lifecycle state and by whether the collection opens its shards eagerly at creation or lazily on first access. `state` is `loaded`, `unloaded`, `loading` or `unloading`; `registration` is `eager` or `lazy`. A shard is in exactly one state, so `sum(weaviate_shards)` is the number of shards the node holds. See the notes below. | `Gauge` | `state, registration` | - Low (8 series) |

Supersedes `shards_loaded`, `shards_unloaded`, `shards_loading` and `shards_unloading`. Migrate by summing away the `registration` label — `sum by (state) (weaviate_shards)` reproduces each of them exactly:

| Replaces | Equivalent query |
|---|---|
| `shards_loaded` | `sum(weaviate_shards{state="loaded"})` |
| `shards_unloaded` | `sum(weaviate_shards{state="unloaded"})` |
| `shards_loading` | `sum(weaviate_shards{state="loading"})` |
| `shards_unloading` | `sum(weaviate_shards{state="unloading"})` |

The split the old gauges could not express is the working set of a lazily-loaded collection — how much of its shard population is actually resident:

```
weaviate_shards{state="loaded",registration="lazy"}
  / (weaviate_shards{state="loaded",registration="lazy"} + weaviate_shards{state="unloaded",registration="lazy"})
```

`registration` is decided per collection when its index is built, so one node can report both. `LAZY_LOAD_SHARD_COUNT_THRESHOLD=0` forces every collection `lazy` and the deprecated `DISABLE_LAZY_LOAD_SHARDS` forces every collection `eager`; with neither set, a collection is `eager` unless it is multi-tenant and its local shard count or on-disk size crosses `LAZY_LOAD_SHARD_COUNT_THRESHOLD` / `LAZY_LOAD_SHARD_SIZE_THRESHOLD_GB`. All eight series are exported from startup, so a node with no lazy collections scrapes zero rather than omitting the series.

#### Shard Loading Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_lazy_shard_warmup_decisions_total` | Number of shards the startup warmup sweep considered, by what it did with each: `loaded`, `failed`, `skipped_shard_gone`, `skipped_already_loaded`, `skipped_empty`, `skipped_below_threshold`, `skipped_namespace_unknown` | `Counter` | `outcome` | - Low 
| `weaviate_lazy_shard_reload_after_unload_seconds` | Time between unloading a lazy shard and its next load; only a node whose idle shard collector unloads shards records samples; buckets 1s to ~9h | `Histogram` | `-` | - Low 

#### Shard Load Limiter Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `database_shards_loading` | Number of shards currently loading | `Gauge` | `-` | - Low 
| `database_shards_waiting_for_permit_to_load` | Number of shards waiting for permit to load | `Gauge` | `-` | - Low 

#### Replication Engine Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_replication_pending_operations` | Number of replication operations pending processing | `Gauge` | `node` | - Low 
| `weaviate_replication_ongoing_operations` | Number of replication operations currently in progress | `Gauge` | `node` | - Low 
| `weaviate_replication_complete_operations` | Number of successfully completed replication operations | `Counter` | `node` | - Low 
| `weaviate_replication_failed_operations` | Number of failed replication operations | `Counter` | `node` | - Low 
| `weaviate_replication_cancelled_operations` | Number of cancelled replication operations | `Counter` | `node` | - Low 
| `weaviate_replication_engine_running_status` | Replication engine running status (0:not running, 1:running) | `Gauge` | `node` | - Low 
| `weaviate_replication_engine_producer_running_status` | Replication engine producer running status (0:not running, 1:running) | `Gauge` | `node` | - Low 
| `weaviate_replication_engine_consumer_running_status` | Replication engine consumer running status (0:not running, 1:running) | `Gauge` | `node` | - Low 

#### Replication Coordinator Metrics
A write aborted only because replicas refused it at the object cap (`MAXIMUM_ALLOWED_OBJECTS_COUNT`) increments none of the three write counters but is still observed in `weaviate_replication_coordinator_writes_duration_seconds`. So the three counters sum to the histogram's `_count` minus those refusals.

| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_replication_coordinator_writes_succeed_all` | Replicated writes every write replica committed | `Counter` | `-` | - Low 
| `weaviate_replication_coordinator_writes_succeed_some` | Replicated writes some but not all write replicas committed | `Counter` | `-` | - Low 
| `weaviate_replication_coordinator_writes_failed` | Replicated writes no replica committed, excluding writes refused only at the object cap | `Counter` | `-` | - Low 
| `weaviate_replication_coordinator_writes_duration_seconds` | Duration of every replicated write, writes refused at the object cap included; buckets ~1ms to ~136s | `Histogram` | `-` | - Low 

#### Self-Recovery Metrics
Registered only on a node with `SELF_RECOVERY_ENABLED=true` and a well-formed Weaviate license key (`LICENSE_KEY` or `LICENSE_KEY_FILE`); a node with the flag off or without a license exposes none of them. No metric carries collection or shard labels, so a wiped node with many shards adds no series per shard. See `docs/self-recovery.md`.

| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_self_recovery_in_progress` | Self-recovery operations currently in progress on this node | `Gauge` | `-` | - Low 
| `weaviate_self_recovery_started_total` | Self-recovery operations started, by source peer | `Counter` | `source_node` | - Low (bounded by cluster size) 
| `weaviate_self_recovery_completed_total` | Self-recovery operations completed, by terminal result (`success`, `failure`, `empty_fallback`, `cancelled`) | `Counter` | `result` | - Low 
| `weaviate_self_recovery_duration_seconds` | End-to-end duration of a self-recovery operation, by terminal result; buckets 10s to ~1.4h | `Histogram` | `result` | - Low 
| `weaviate_self_recovery_no_data_empty_total` | Empty fallbacks on a node that started with RAFT state and no healthy peer confirmed the shard; alert on this | `Counter` | `-` | - Low 
| `weaviate_self_recovery_no_data_during_bootstrap_total` | Empty fallbacks on a node that started without RAFT state, during its wiped round, or on tenant activation; informational | `Counter` | `-` | - Low 
| `weaviate_self_recovery_no_data_confirmed_empty_total` | Empty fallbacks where a healthy peer confirmed the shard holds no objects; informational | `Counter` | `-` | - Low 
| `weaviate_self_recovery_unreachable_peer_total` | Probes that failed to reach a peer (transport or timeout), by peer | `Counter` | `peer` | - Low (bounded by cluster size) 
| `weaviate_self_recovery_giveup_total` | Self-recovery attempts that exhausted retries without reaching READY; alert on this | `Counter` | `-` | - Low 
| `weaviate_self_recovery_accept_empty_total` | Operator invocations of the accept-empty escape hatch | `Counter` | `-` | - Low 

#### Idle Shard Collector Metrics
Registered only on a licensed node with lazy loading enabled; any other node exposes none of them. No metric carries a per-shard or per-namespace label, so the series count stays bounded however many namespaces exist. An unload attempt's `result` is `ok` when the shard was unloaded and `failed` when it stayed loaded; no reason is recorded. Watch low values of `weaviate_lazy_shard_reload_after_unload_seconds` for thrashing.

An unloaded shard keeps counting in `vector_dimensions_sum` and `vector_segments_sum`, grouped and per shard: each unload saves the shard's per-vector dimension figures, and the observer applies the vector index config current at each pass to them, so the gauges read the same before the unload, while the shard is unloaded and after a reload, also when the config changes in between. A shard whose figures are unknown is read once from disk without loading it. A lazy shard not loaded since startup still adds nothing to the two gauges, as before.

| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_idle_shard_collector_loaded_shards` | Loaded lazy shards on this node | `Gauge` | `-` | - Low 
| `weaviate_idle_shard_collector_unloading_shards` | Lazy shard unloads in flight on this node | `Gauge` | `-` | - Low 
| `weaviate_idle_shard_collector_unloads_total` | Idle shard unload attempts by `result` (`ok` or `failed`) | `Counter` | `result` | - Low 
| `weaviate_idle_shard_collector_unload_duration_seconds` | Duration of successful lazy shard unloads (flush and close); buckets 1ms to ~33s | `Histogram` | `-` | - Low 

#### Async Checkpoint Metrics
Checkpoints of unloaded shards, answered from their persisted hashtree, are counted like those of loaded shards. Every checkpoint leaves exactly once: as expired if it outlived its max lifetime, otherwise as a delete, replacement or clear.

| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_async_checkpoint_create_total` | Number of successful local async replication checkpoint creations, including replacements of an existing checkpoint | `Counter` | `-` | - Low 
| `weaviate_async_checkpoint_create_failure_total` | Number of failed checkpoint creations (stale creation time, cutoff already in the past, or async replication not active on the shard) | `Counter` | `-` | - Low 
| `weaviate_async_checkpoint_delete_total` | Number of explicit checkpoint deletes that cleared an active checkpoint; clears caused by stopping or disabling async replication, an unloaded shard loading, or the shard or class being dropped are excluded | `Counter` | `-` | - Low 
| `weaviate_async_checkpoint_active` | Number of shards on this node currently holding an active checkpoint; replacements don't change the count | `Gauge` | `-` | - Low 
| `weaviate_async_checkpoint_lifetime_seconds` | Time a checkpoint stayed active before being cleared by an explicit delete, a replacement, a stop/disable, or expiry | `Histogram` | `-` | - Low 
| `weaviate_async_checkpoint_expired_total` | Number of async replication checkpoints cleared for outliving their max lifetime without an explicit delete (e.g. the backup planning coordinator crashed). A non-zero rate points at coordinators failing to release checkpoints | `Counter` | `-` | - Low 

#### Distributed Task Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_distributed_tasks_running` | Number of active distributed tasks running per namespace | `Gauge` | `namespace` | ❌ High 

#### HTTP Server Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `http_request_duration_seconds` | Time (in seconds) spent serving requests | `Histogram` | `method, route, status_code` | ❌ High 
| `http_request_size_bytes` | Size (in bytes) of the request received | `Histogram` | `method, route` | ❌ High 
| `http_response_size_bytes` | Size (in bytes) of the response sent | `Histogram` | `method, route` | ❌ High 
| `http_requests_inflight` | Current number of inflight requests | `Gauge` | `method, route` | ❌ High 
| `objects_list_without_class_requests_total` | Number of `GET /v1/objects` requests without a `class`, which list objects across all collections. Listing without a class is deprecated, so a non-zero rate means a client still relies on it. Rejected requests count too, such as the 410 answered while namespaces are enabled. `http_request_duration_seconds` cannot show this: its `route` is `/objects` with or without `class`. | `Counter` | `-` | - Low (1 series) |
| `multi_target_references_without_class_total` | Number of beacons without a class sent for a reference property with several target classes, through the reference endpoints, object properties (REST, gRPC, MCP) or batch references (REST, gRPC). `POST /v1/objects/validate` counts too, so a client that validates before it writes counts each beacon twice. A non-zero rate means a client still relies on them. Adding one by ID or inside an object's properties makes the existence check search every collection. `DISABLE_MULTI_TARGET_REFERENCES_WITHOUT_CLASS` refuses them. Refused beacons count too, such as those refused while namespaces are enabled, but a refused request or object counts only its first. | `Counter` | `-` | - Low (1 series) |

#### gRPC Server Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `grpc_server_request_duration_seconds` | Time (in seconds) spent serving requests | `Histogram` | `grpc_service, method, status` | ❌ High 
| `grpc_server_request_size_bytes` | Size (in bytes) of the request received | `Histogram` | `grpc_service, method` | ❌ High 
| `grpc_server_response_size_bytes` | Size (in bytes) of the response sent | `Histogram` | `grpc_service, method` | ❌ High 
| `grpc_server_requests_inflight` | Current number of inflight requests | `Gauge` | `grpc_service, method` | ❌ High 

#### Cluster Store Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_cluster_store_fsm_apply_duration_seconds` | Time to apply cluster store FSM state in local node, by command type | `Histogram` | `nodeID, cmd_type` | - Low 
| `weaviate_cluster_store_fsm_apply_failures_total` | Total failure count of cluster store FSM state apply in local node | `Counter` | `nodeID` | - Low 
| `weaviate_cluster_store_raft_last_applied_index` | Current applied index of a raft cluster in local node | `Gauge` | `nodeID` | - Low 
| `weaviate_cluster_store_fsm_last_applied_index` | Current applied index of cluster store FSM in local node | `Gauge` | `nodeID` | - Low 
| `weaviate_cluster_store_fsm_startup_applied_index` | Previous applied index of the cluster store FSM in local node | `Gauge` | `nodeID` | - Low 
| `weaviate_cluster_store_wait_for_index_duration_seconds` | Time spent waiting for the local FSM to reach a schema version. `outcome` is `immediate` (already applied, nothing waited for), `caught_up`, `deadline`, or `canceled` (the caller went away, which says nothing about FSM speed and so is kept out of `deadline`). The deadline is the sooner of `RAFT_CONSISTENCY_WAIT_TIMEOUT` and the caller's remaining context, so a short `deadline` observation means the request arrived with little budget rather than that the FSM was slow | `Histogram` | `nodeID, outcome` | - Low 
| `weaviate_cluster_store_wait_for_index_gap_entries` | Entries still missing when a wait for a schema version gave up. A couple of entries points at something other than lag; thousands means the node is genuinely catching up | `Histogram` | `nodeID` | - Low 

#### Raft Auth Metrics
Registered only on a node with `RAFT_AUTH_SECRET` set; a node without the secret exposes none of these metrics. The failure counter counts incoming connections only; a dial that falls back to plaintext is logged, not counted. `port` is `raft-tcp` (8300) or `raft-rpc` (8301), so the counter has at most ten series per node.

| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_raft_auth_handshake_failures_total` | Incoming Raft connections rejected by raft auth, by port and reason. `reason` is `legacy` (no TLS while the node enforces), `tls` (the TLS handshake failed, for example a wrong secret), `timeout` (no first byte or no finished handshake within 3 seconds), `closed` (the peer closed before its first byte, logged at Debug only) or `aborted` (the first-byte read failed some other way). Every reason but `legacy` is counted whether or not the node enforces | `Counter` | `port, reason` | - Low (at most 10 series) 
| `weaviate_raft_auth_enforcing` | 1 while this node enforces raft auth (`RAFT_AUTH_ENFORCE`, or `raft_auth_enforce` in runtime config, is true), 0 otherwise. Read at scrape time, so it follows a runtime config change | `Gauge` | `-` | - Low 
| `weaviate_raft_auth_plaintext_connections` | Open Raft connections on this node that skipped TLS, inbound and outbound, by port. Above 0 means this node still exchanges plaintext with a peer that has no secret, a different secret or an old binary, and turning enforcement on closes those connections. Read at scrape time. On `raft-tcp` it can stay above 0 after every peer holds the secret: raft keeps up to three idle outbound connections per peer address and never closes them, so connections to a peer that restarted at a new address stay counted until this node restarts or enforces. A node without the secret and a node that is down appear in no series, so 0 on every scraped node does not prove every node holds the secret | `Gauge` | `port` | - Low (2 series) 

#### Schema Management Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_schema_collections` | Number of collections in a node's copy of the schema, split by namespace. See the notes below. | `Gauge` | `nodeID, collection_namespace` | - Medium (one series per populated namespace, plus one) 
| `weaviate_schema_shards` | Number of shards per node with corresponding status | `Gauge` | `nodeID, status` | - Low 

##### Notes on `weaviate_schema_collections`

- **Every node holds the whole schema**, so `sum without(collection_namespace)` — which keeps
  `nodeID` — is the total. `sum by (collection_namespace)` multiplies by the node count.
- **Collections with no namespace are counted under an empty `collection_namespace`.** That series is
  always present, so a fresh node reports zero rather than omitting the metric. The series count is
  therefore one per populated namespace *plus one*.
- **The `collection_namespace` label is new.** A query written against the earlier unlabelled gauge
  returns one series per namespace once namespaced collections exist, and has to be wrapped in
  `sum without(collection_namespace)`. Before any namespaced collection exists it still returns a
  single series carrying the same value as before, so the break only surfaces on a namespaces cluster.
- **The label is deliberately not called `namespace`.** A Kubernetes scrape stamps a `namespace`
  target label of its own, and at the default `honorLabels: false` a scraped `namespace` would be
  rewritten to `exported_namespace` — breaking every query naming it, silently.
- **A named namespace's series is deleted when its last collection is**, so
  `{collection_namespace="customer1"} == 0` never matches. Use `absent()` to detect an empty
  namespace. The always-present empty-namespace series is the exception and can read zero. On a
  namespaces cluster it always reads zero, because such a node refuses to start while it holds a
  collection with no namespace.
- **Namespace names are tenant identifiers** served on the unauthenticated monitoring port. Keep that
  port on a trusted network.

#### Runtime Config Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_runtime_config_last_load_success` | Whether the last loading attempt of runtime config was success | `Gauge` | `-` | - Low 
| `weaviate_runtime_config_hash` | Hash value of the currently active runtime configuration | `Gauge` | `sha256` | - Low 

---

### 🚨 Alerting

#### Query Operations
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `queries_durations_ms` | Duration of queries in milliseconds | `Histogram` | `class_name, collection_namespace, query_type` | ❌ High 

---

### 📊 Analytical (could be moved out of Prometheus)

#### Vector Index Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `vector_index_maintenance_durations_ms` | Duration of a sync or async vector index maintenance operation | `Summary` | `class_name, operation, shard_name` | ❌ High 

#### Module Usage Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_<module>_operations_total` | Total number of module operations | `Counter` | `operation, status` | - Low 
| `weaviate_<module>_resource_count` | Number of resources tracked by module | `Gauge` | `resource_type` | - Low 

---

### 🐛 Active (debugging)

#### Batch Operations
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `batch_size_bytes` | Size of a raw batch request batch in bytes | `Summary` | `api, collection_namespace` | - Medium (two per namespace that has batched, plus two) 
| `batch_size_objects` | Number of objects in a batch | `Summary` | `-` | - Low 
| `batch_size_tenants` | Number of unique tenants referenced in a batch | `Summary` | `-` | - Low 
| `batch_delete_durations_ms` | Duration in ms of a single delete batch | `Summary` | `class_name, operation, shard_name` | ❌ High 
| `batch_objects_processed_total` | Number of objects processed in a batch | `Counter` | `class_name, shard_name` | ❌ High 
| `batch_objects_processed_bytes` | Number of bytes processed in a batch | `Counter` | `class_name, shard_name` | ❌ High 

##### Notes on `collection_namespace`

`collection_namespace` is carried by `object_count`, `vector_dimensions_sum`, `vector_segments_sum`,
`queries_durations_ms` and `batch_size_bytes`. It exists so a single figure can be restricted to one
namespace on a namespaces cluster.

- **Where the value comes from.** For the four class-keyed metrics it is the namespace of the class,
  parsed from the `<namespace>:<Class>` name. For `batch_size_bytes` it is the namespace of the
  request principal. A global operator, an anonymous request, or a pre-namespace user yields `""`.
- **It is `""` on a non-namespaced cluster.** PromQL treats `label=""` as absent, so
  `sum(object_count{...})` and every other query written before the label keep returning the same
  value. Add `collection_namespace="<ns>"` to restrict a query to one namespace.
- **Grouped mode publishes one series per namespace.**
  `PROMETHEUS_MONITORING_GROUP_CLASSES` collapses `class_name` and `shard_name` to `n/a`, and the
  namespace survives that: `object_count` and the two dimension gauges are accumulated per namespace
  by the node-wide observer, and `queries_durations_ms` takes its namespace from the class name
  before the rewrite. No node-total series is published — the total is `sum()` over the per-namespace
  series, the same value it was. The `""` series is always present, from the first shard init rather
  than the first observer tick, and holds the total of every class without a namespace; on a fully
  namespaced cluster it reads 0. A chart of a raw, un-summed grouped series
  (`object_count{class_name="n/a"}`) therefore now draws one line per namespace plus the `""` line,
  where it used to draw one.
- **The label is deliberately not called `namespace`.** A Kubernetes scrape stamps a `namespace`
  target label of its own, and at the default `honorLabels: false` a scraped `namespace` would be
  rewritten to `exported_namespace` — breaking every query naming it, silently.
- **Cardinality.** Ungrouped, the four class-keyed metrics gain no series: the label is a function of
  `class_name`, so one label set still maps to one label set. Grouped, they are bounded by the live
  namespaces `N`: `1 + N` series for `object_count`, `2 × (1 + N)` for the dimension gauges when
  `TRACK_VECTOR_DIMENSIONS` is on, and one per namespace that has searched (plus `""`) for
  `queries_durations_ms`. `batch_size_bytes` is `2 × (1 + N)` label sets in both modes, `N` being the
  namespaces that have issued a batch since process start and the `1` being the empty-namespace
  bucket; the factor two is the `api` label. The value is always `""` or a namespace that existed and
  was Active when the caller's token was validated.
- **Lifecycle.** Ungrouped, `object_count` and `queries_durations_ms` series are deleted with their
  shard and class, so deleting a namespace drops them. Grouped, they carry no class name to be
  deleted with, so the namespace-removal path deletes them on every node instead. The two dimension
  gauges are deliberately kept at 0 for billing, including after the namespace itself is gone: the
  grouped pair is set to 0 at removal where it exists, and none is created on a node that never
  tracked dimensions. The observer also prunes a namespace whose last class is dropped while the
  namespace lives on — deleting its grouped `object_count` series and zeroing its dimension gauges on
  the next pass. `batch_size_bytes` series for a namespace are deleted on every node when the
  namespace entity is removed, including on a node that learns of the removal through a RAFT snapshot
  rather than the log. A batch already in flight across the removal can re-create one series per API;
  it survives until the next removal of a same-named namespace or until restart. A snapshot taken by
  a leader whose build carries no namespaces payload skips the reconcile, so on a mixed-version
  cluster the receiving node keeps stale `batch_size_bytes` label sets until it restarts.
- **Grouped values lag and can straddle two passes.** The observer sets the per-namespace series in
  one loop, so a scrape landing mid-loop mixes two consecutive passes; the skew is bounded by one
  tick, 30s for `object_count` and `TRACK_VECTOR_DIMENSIONS_INTERVAL` for the dimension gauges. An
  observer pass concurrent with a namespace removal can re-create a series the removal just deleted;
  the next pass prunes it again. Grouped `object_count` also reads the asynchronous disk count, which
  ignores the memtable, so recent writes only appear after a flush
  (`PERSISTENCE_MEMTABLES_FLUSH_DIRTY_AFTER_SECONDS`, 60s by default) — and a bucket whose commit log
  stays under `PERSISTENCE_MAX_REUSE_WAL_SIZE` (4KiB by default) reuses its WAL rather than flushing,
  so a namespace holding only a few small objects can read 0 until it grows. All of this is
  pre-existing behaviour of the node-wide observer, unchanged by the namespace split.
- **Namespace names are tenant identifiers** served on the unauthenticated monitoring port. Keep that
  port on a trusted network.

#### LSM Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `lsm_bitmap_buffers_usage` | Number of bitmap buffers used by size | `Counter` | `operation, size` | - Low 

#### File I/O Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `file_io_writes_total_bytes` | Total number of bytes written to disk | `Summary` | `operation, strategy` | - Low 
| `file_io_reads_total_bytes` | Total number of bytes read from disk | `Summary` | `operation` | - Low 
| `mmap_operations_total` | Total number of mmap operations | `Counter` | `operation, strategy` | - Low 
| `mmap_proc_maps` | Number of entries in /proc/self/maps | `Gauge` | `-` | - Low 

#### Schema Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_schema_writes_seconds` | Duration of schema writes (which always involve the leader) | `Histogram` | `type` | - Low 
| `weaviate_schema_reads_local_seconds` | Duration of local schema reads that do not involve the leader | `Histogram` | `type` | - Low 
| `weaviate_schema_reads_leader_seconds` | Duration of schema reads that are passed to the leader | `Histogram` | `type` | - Low 
| `weaviate_schema_wait_for_version_seconds` | Duration of waiting for a schema version to be reached | `Histogram` | `type` | - Low 

---

### ‼️ Can be deprecated

#### Object Operations
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `objects_durations_ms` | Duration of an individual object operation | `Summary` | `class_name, operation, shard_name, step` | ❌ High 

#### Query Operations
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `query_dimensions_combined_total` | Vector dimensions used by read-queries, aggregated across all classes and shards | `Counter` | `-` | - Low 

#### LSM Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `lsm_objects_bucket_segment_count` | Number of segments per shard in the objects bucket | `Gauge` | `class_name, path, shard_name, strategy` | ❌ High 
| `lsm_compressed_vecs_bucket_segment_count` | Number of segments per shard in the vectors_compressed bucket | `Gauge` | `class_name, path, shard_name, strategy` | ❌ High 
| `lsm_segment_size` | Size of segment by level and unit | `Gauge` | `class_name, level, path, shard_name, strategy, unit` | ❌ High 
| `lsm_segment_count` | Number of segments by level | `Gauge` | `class_name, level, path, shard_name, strategy` | ❌ High 
| `lsm_segment_unloaded` | Number of unloaded segments | `Gauge` | `class_name, path, shard_name, strategy` | ❌ High 
| `lsm_memtable_durations_ms` | Time in ms for a bucket operation to complete | `Summary` | `class_name, operation, path, shard_name, strategy` | ❌ High 

#### Queue Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `queue_disk_usage` | Disk usage of the queue | `Gauge` | `class_name, shard_name` | ❌ High 
| `queue_paused` | Whether the queue is paused | `Gauge` | `class_name, shard_name` | ❌ High 
| `queue_count` | Number of queues | `Gauge` | `class_name, shard_name` | ❌ High 
| `queue_partition_processing_duration_ms` | Duration in ms of a single partition processing | `Histogram` | `class_name, shard_name` | ❌ High 

#### Vector Index Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `vector_index_queue_insert_count` | Number of insert operations added to the vector index queue | `Counter` | `class_name, shard_name, target_vector` | ❌ High 
| `vector_index_queue_delete_count` | Number of delete operations added to the vector index queue | `Counter` | `class_name, shard_name, target_vector` | ❌ High 
| `vector_index_tombstone_cycle_start_timestamp_seconds` | Unix epoch timestamp of the start of the current tombstone cleanup cycle | `Gauge` | `class_name, shard_name` | ❌ High 

#### Startup Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `startup_durations_ms` | Duration of individual startup operations in ms | `Summary` | `class_name, operation, shard_name` | ❌ High 

#### Backup/Restore Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `backup_restore_ms` | Duration of a backup restore | `Summary` | `backend_name, class_name` | ❌ High 
| `backup_restore_class_ms` | Duration restoring class | `Summary` | `class_name` | ❌ High 
| `backup_store_to_backend_ms` | File transfer stage of a backup store | `Summary` | `backend_name, class_name` | ❌ High 
| `bucket_pause_durations_ms` | Bucket pause durations | `Summary` | `bucket_dir` | - Low 
| `backup_restore_data_transferred` | Total number of bytes transferred during a backup restore | `Counter` | `backend_name, class_name` | ❌ High 
| `backup_store_data_transferred` | Total number of bytes transferred during a backup store | `Counter` | `backend_name, class_name` | ❌ High 
| `backup_dedupe_planning_ms` | Wall time of replica-dedupe convergence planning per backup | `Summary` | | - Low 
| `backup_dedupe_shards_total` | Shards planned by replica-dedupe backups, by outcome (designated = archived once, fallback = archived by every replica) | `Counter` | `outcome` | - Low 
| `backup_dedupe_fallback_total` | Replica-dedupe fallbacks by reason; `class_ineligible` counts classes, every other reason counts shards | `Counter` | `reason` | - Low 
| `backup_dedupe_restore_anomalies_total` | Fan-out restore shards without a normal source, by reason (no_holder = nothing restored, multi_holder = deterministic pick among duplicates, schema_source_fallback = shard membership derived from local snapshots) | `Counter` | `reason` | - Low 

#### Shard Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `shards_loaded` | Number of shards loaded. Superseded by `weaviate_shards`; migrate to `sum(weaviate_shards{state="loaded"})` | `Gauge` | `-` | - Low 
| `shards_unloaded` | Number of shards not loaded. Superseded by `weaviate_shards`; migrate to `sum(weaviate_shards{state="unloaded"})` | `Gauge` | `-` | - Low 
| `shards_loading` | Number of shards in process of loading. Superseded by `weaviate_shards`; migrate to `sum(weaviate_shards{state="loading"})` | `Gauge` | `-` | - Low 
| `shards_unloading` | Number of shards in process of unloading. Superseded by `weaviate_shards`; migrate to `sum(weaviate_shards{state="unloading"})` | `Gauge` | `-` | - Low 

#### Tombstone Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `tombstone_reassign_neighbors` | Total number of tombstone reassign neighbor calls | `Counter` | `class_name, shard_name` | ❌ High 
| `tombstone_delete_list_size` | Delete list size of tombstones | `Gauge` | `class_name, shard_name` | ❌ High 

#### Tokenizer Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `tokenizer_duration_seconds` | Duration of a tokenizer operation | `Histogram` | `tokenizer` | - Low 
| `tokenizer_requests_total` | Number of tokenizer requests; values tokenized together as one batch count once | `Counter` | `tokenizer` | - Low 
| `tokenizer_initialize_duration_seconds` | Duration of a tokenizer initialization operation | `Histogram` | `tokenizer` | - Low 
| `token_count_total` | Number of tokens processed | `Counter` | `tokenizer` | - Low 
| `token_count_per_request` | Number of tokens processed per request | `Histogram` | `tokenizer` | - Low 

#### Module/External API Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `weaviate_module_requests_total` | Number of module requests to external APIs | `Counter` | `api, op` | ❌ High 
| `weaviate_module_request_duration_seconds` | Duration of an individual request to a module external API | `Histogram` | `api, op` | ❌ High 
| `weaviate_module_requests_per_batch` | Number of items in a batch | `Histogram` | `api, op` | ❌ High 
| `weaviate_module_request_size_bytes` | Size (in bytes) of the request sent to an external API | `Histogram` | `api, op` | ❌ High 
| `weaviate_module_response_size_bytes` | Size (in bytes) of the response received from an external API | `Histogram` | `api, op` | ❌ High 
| `weaviate_vectorizer_request_tokens` | Number of tokens in the request sent to an external vectorizer | `Histogram` | `api, inout` | ❌ High 
| `weaviate_module_request_single_count` | Number of single-item external API requests | `Counter` | `api, op` | ❌ High 
| `weaviate_module_request_batch_count` | Number of batched module requests | `Counter` | `api, op` | ❌ High 
| `weaviate_module_error_total` | Number of module errors from external APIs | `Counter` | `endpoint, module, op, status_code` | - Low (bounded values; pre-fix series carried error text in `endpoint` and drain on process restart) 
| `weaviate_module_call_error_total` | Number of module errors (related to external calls) | `Counter` | `endpoint, module, status_code` | ❌ High 
| `weaviate_module_response_status_total` | Number of API response statuses | `Counter` | `endpoint, op, status` | ❌ High 
| `weaviate_module_batch_error_total` | Number of batch errors | `Counter` | `class_name, operation` | ❌ High 

#### Tenant Offload Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `tenant_offload_fetched_bytes_total` | Total bytes fetched during tenant offload operations | `Counter` | `-` | - Low 

#### Checksum Metrics
| Name | Description | Type | Labels | High Cardinality |
|---|---|---|---|---|
| `checksum_validation_duration_seconds` | Duration of checksum validation | `Summary` | `-` | - Low 
| `checksum_bytes_read` | Number of bytes read during checksum validation | `Summary` | `-` | - Low 



---

### 🗑️ Deprecated

| Name | Description | Type | Labels | Reason | Removed In |
|---|---|---|---|---|---|
| `lsm_bloom_filters_duration_ms` | Duration of bloom filter operations | `Summary` | `class_name, operation, shard_name, strategy` | Removed due to high CPU cost and synchronization on hot path during segment reads; no demonstrated value | v1.31 ([PR #9057](https://github.com/weaviate/weaviate/pull/9057)) |
| `tombstone_find_local_entrypoint` | Total number of tombstone delete local entrypoint calls | `Counter` | `class_name, shard_name` | Removed to cut per-shard series volume; tombstone cleanup is still observable through `vector_index_tombstones` and the `vector_index_tombstone_cycle_*` gauges | v1.39.11 ([PR #13474](https://github.com/weaviate/weaviate/pull/13474)) |
| `tombstone_find_global_entrypoint` | Total number of tombstone delete global entrypoint calls | `Counter` | `class_name, shard_name` | Removed to cut per-shard series volume; tombstone cleanup is still observable through `vector_index_tombstones` and the `vector_index_tombstone_cycle_*` gauges | v1.39.11 ([PR #13474](https://github.com/weaviate/weaviate/pull/13474)) |
| `vector_index_tombstone_cleaned` | Total number of deleted objects that have been cleaned up | `Counter` | `class_name, shard_name` | Removed to cut per-shard series volume; tombstone cleanup is still observable through `vector_index_tombstones` and the `vector_index_tombstone_cycle_*` gauges | v1.39.11 ([PR #13474](https://github.com/weaviate/weaviate/pull/13474)) |
| `vector_index_tombstone_cleanup_threads` | Number of threads in use to clean up tombstones | `Gauge` | `class_name, shard_name` | Removed to cut per-shard series volume; tombstone cleanup is still observable through `vector_index_tombstones` and the `vector_index_tombstone_cycle_*` gauges | v1.39.11 ([PR #13474](https://github.com/weaviate/weaviate/pull/13474)) |
| `vector_index_tombstone_unexpected_total` | Total number of unexpected tombstones found | `Counter` | `class_name, operation, shard_name` | Removed to cut per-shard series volume; tombstone cleanup is still observable through `vector_index_tombstones` and the `vector_index_tombstone_cycle_*` gauges | v1.39.11 ([PR #13474](https://github.com/weaviate/weaviate/pull/13474)) |
| `lsm_segment_objects` | Number of objects/entries of segment by level | `Gauge` | `class_name, level, path, shard_name, strategy` | Never written; emitted no series | v1.42 |
| `concurrent_goroutines` | Number of concurrently running goroutines | `Gauge` | `class_name, query_type` | Not written since v1.18.1; emitted no series | v1.42 |
| `backup_restore_init_ms` | Startup phase of a backup restore | `Summary` | `backend_name, class_name` | Never written; emitted no series | v1.42 |
| `backup_restore_from_backend_ms` | File transfer stage of a backup restore | `Summary` | `backend_name, class_name` | Never written; emitted no series | v1.42 |
| `tenant_offload_transferred_bytes_total` | Total bytes transferred during tenant offload operations | `Counter` | `-` | Never written; always read 0 | v1.42 |
| `weaviate_<module>_operation_latency_seconds` | Latency of usage operations in seconds | `Histogram` | `operation` | Never registered; emitted no series | v1.42 |
| `startup_progress` | A ratio (percentage) of startup progress for a particular component in a shard | `Gauge` | `class_name, operation, shard_name` | Never written; always read 0 | v1.42 |
