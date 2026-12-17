# Block healing: sweep against HFresh, handoff

Branch `feat/posting-edge-heal-consolidated`. It holds the posting-edge index
with block healing **on by default**, the per-posting locks, and a per-shard
"done" metric shaped like HFresh's.

## Turning the healing on and checking it
- **On by default.** `POSTINGEDGE_BLOCK_HEAL=false` turns it off (`0`, `off`
  and `disabled` work too). Any other value fails startup.
- **Workers.** `POSTINGEDGE_HEAL_WORKERS` sets how many goroutines of each
  posting-edge index heal (a positive integer, 8 by default; anything else fails
  startup). It is per index, so per shard and per named vector; it does not
  follow GOMAXPROCS. All our 1M runs used 8.
- **Check in the log.** When a shard opens a posting-edge index with healing
  on, it logs one Info line with `action=postingedge_block_heal`:
  `the posting-edge index heals its edges by blocks in the background`, with
  class, shard and the settings (`form=votes block_postings=16 threshold=0
  completion=16/1 deposit=16 keep_estimators=true workers=8 brake_every=32
  refresh_edges=false`); `workers` is the number that runs. With `LOG_FORMAT=json`:
  `grep '"action":"postingedge_block_heal"'`.
- **`rq.cacheMode: none`.** A class with this mode opens without healing and
  logs one line saying so.

## The "done" metric (Prometheus, `/metrics`, port 2112 by default)
HFresh's families and labels (`operation`, `class_name`, `shard_name`):

| what | series |
|---|---|
| pending (gauge) | `vector_index_pending_background_operations{operation="heal"}` |
| insertCount (counter) | `vector_index_operations{operation="create"}` |
| settledCount (counter) | `vector_index_background_operations_count{operation="heal"}` |

- **pending** is what can still change an edge. It adds up:
  - the recent vectors not yet settled, including members a merge made recent
    again;
  - the completions waiting or in flight;
  - the postings held by blocks in flight;
  - the query records in line;
  - the vectors kept aside that the index will take in;
  - 1 while a cleanup pass of deleted vectors is on or due.
- **pending = 0** means nothing is left that can change an edge: the index is
  done. Rows waiting to be written to their posting are not counted: they
  change no edge, and every read already uses them.
- **The counters only grow.** settledCount does not count the base: the
  first 10 000 vectors are built in batch and are never "recent", so after an
  import settledCount = inserted − 10 000.
- **Two Info log lines per shard** mark each fall to 0, at most once a second
  each: `action=postingedge_heal_settled` when the recent vectors reach 0,
  and `action=postingedge_heal_done` when pending reaches 0. While importing
  they repeat about once a second; at rest they stay quiet.

## Workers and import

- **Healing:** each posting-edge index starts `POSTINGEDGE_HEAL_WORKERS`
  workers, 8 by default.
- **Import with `ASYNC_INDEXING` off** (the default): each object of a batch is
  a job on the node's queue. `MAX_IMPORT_GOROUTINES_FACTOR × GOMAXPROCS`
  goroutines (1.5 × cores by default) each add one vector at a time to the
  index, in parallel, and the index groups their writes.
- **Import with `ASYNC_INDEXING=true`:** the shard's disk queue is drained by
  `max(1, GOMAXPROCS−1)` scheduler workers, each adding its share as a batch.
  Vectors still in the queue are not counted in the `heal` series, so also wait
  for the queue to empty (the patch below does).
- **The benchmarker** always imports with 8 goroutines (hard-coded);
  `--parallel` only sets the query threads.
  - To match our 8 callers in batches of 100: `--batchSize 100 --shards 1`.
  - Use the same `--batchSize` and `ASYNC_INDEXING` setting for HFresh.

## The benchmarker needs a small change
`shouldStopRunQueries` waits for background work only with `--indexType
hfresh`, and `readHFreshMetrics` reads only `split`, `merge` and `reassign`.
With `ASYNC_INDEXING=true`, `waitReady` returns once the class's
`vectorQueueLength` is under 1 000, not at 0, so the queries may start with up
to 999 vectors still queued, which no index counts yet.
Against `feat/postingedge-index-type` (b5c6518) of weaviate-benchmarking:

```diff
--- a/benchmarker/cmd/metrics.go
+++ b/benchmarker/cmd/metrics.go
@@ type HFreshPendingMetrics struct {
 	PendingReassignOperations int `json:"pending_reassign_operations"`
+	PendingHealOperations     int `json:"pending_heal_operations"`
+	PendingQueuedVectors      int `json:"pending_queued_vectors"`
 }
@@ func readHFreshMetrics(cfg *Config) (*HFreshPendingMetrics, error) {
 			case "reassign":
 				hfreshMetrics.PendingReassignOperations = value
+			case "heal":
+				hfreshMetrics.PendingHealOperations += value
 			}
@@ after that loop, before the return:
+	// The vectors still in the async indexing queues of the class (0 or
+	// absent with ASYNC_INDEXING off).
+	if metric, ok := metrics["queue_size"]; ok {
+		for _, m := range metric.Metric {
+			for _, lbl := range m.GetLabel() {
+				if lbl.GetName() == "class_name" && lbl.GetValue() == cfg.ClassName {
+					hfreshMetrics.PendingQueuedVectors += int(m.GetGauge().GetValue())
+				}
+			}
+		}
+	}
--- a/benchmarker/cmd/ann_benchmark.go
+++ b/benchmarker/cmd/ann_benchmark.go
@@ func shouldStopRunQueries(iteration int, cfg *Config) bool {
-	if cfg.IndexType != "hfresh" {
+	if cfg.IndexType != "hfresh" && cfg.IndexType != "postingedge" {
 		return true
 	}
@@ (both places in shouldStopRunQueries)
 	noPendingOps := metrics.PendingSplitOperations == 0 &&
 		metrics.PendingMergeOperations == 0 &&
-		metrics.PendingReassignOperations == 0
+		metrics.PendingReassignOperations == 0 &&
+		metrics.PendingHealOperations == 0 &&
+		metrics.PendingQueuedVectors == 0
```

`+=` sums the shards of a class; the existing cases keep only the last shard
read. The queue part applies to HFresh too.

## vectorIndexConfig

Posting-edge, as measured (the defaults; only `distance` and `ef` are set):

```json
{
  "distance": "cosine",
  "ef": 24,
  "efConstruction": 160,
  "maxPostingSizeKB": 0,
  "rq": { "rescoreLimit": -1, "cacheMode": "routing" }
}
```

- `ef` is what the sweep changes.
- `efConstruction` 160 is the default: the ef of an insert's search.
- `maxPostingSizeKB` 0 means automatic: a posting splits past 360 vectors.
- `rescoreLimit` -1 means automatic: the limit that fits the code width.
- `cacheMode` routing keeps the routing codes in memory. Only cosine is
  supported.
- With the benchmarker: `--indexType postingedge --cacheMode routing
  --rescoreLimit -1`, leaving `--efConstruction` and `--maxPostingSizeKB`
  unset.

HFresh, as it ran against it on the same machine and data:

```json
{
  "distance": "cosine",
  "maxPostingSizeKB": 48,
  "replicas": 4,
  "searchProbe": 256,
  "rq": { "enabled": true, "bits": 1, "rescoreLimit": 350, "centering": false }
}
```

`searchProbe` is what the sweep changes; the benchmarker sets it from
`--efArray` for hfresh.

## Sweep values (dbpedia-openai 1M, 1 536 d, recall@10)
- **Posting-edge `ef`:** `10,16,20,24,32,48,64,96,128,160,224,320,448`. In our
  1M runs, 0.95 came at ef 24 and 0.99 at ef 218–227.
- **HFresh `searchProbe`:** `64,96,128,160,192,256,384,512,768,1024,1536`. On
  the same data, 0.95 came at probe 129 and 0.99 at probe 914.

## Reference figures on our Mac (1M, 8 callers in batches of 100; HFresh 8 x 1)

| | HFresh | posting-edge, healing with locks |
|---|---:|---:|
| inserts a second | 7 170 | 608 |
| settled, s | 215 | 1 612 |
| CPU a vector, ms | 1.63 | 9.08 |
| loads a query at 0.95 / 0.99 | – | 20.28 / 87.05 |
| recall@10 at ef 160 | – | 0.9868 |
| p50 / p99 at 0.95, ms (8 threads) | 24.34 / 29.58 | about 2 / 12 |

## Verified on this branch
- **Unit and integration tests:** the package under `-race`, the
  `TestPostingEdge_*` integration tests and the linters pass.
- **A server import of 100 000 vectors through REST.**
  - The index logged recent→0 and pending→0 at the same instant.
  - A scrape four times a second saw pending = 0 0.3 s later.
  - It stayed 0 for 5 minutes at rest: 1 125 scrapes, no log lines.
  - At the end, insertCount was 100 000 and settledCount 90 000.
- **On a nearly full disk,** Weaviate turns read-only at 90 % use
  (`DISK_USE_READONLY_PERCENTAGE`). The test machine needed it raised; a VM
  with room does not.
