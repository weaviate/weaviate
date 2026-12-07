# The index in memory with the log of its lists: handoff

**The branch:** `feat/posting-edge-edgelog-node`. It starts from `00534c77e5`,
the tip of `feat/posting-edge-edgelog`, and adds the node wiring of
`feat/posting-edge-ram-switch`, the short name of the centroid graph, and a
limit of sources for queries as a node setting.

A posting-edge index here keeps its edges **in memory, laid out by posting**.
It writes every change to its lists to a **log**, and writes the lists whole
to a **checkpoint** from time to time. It does not dump its lists to the
shard's store in the background. The switch to rows of the debug endpoint is
here, and so is the block healing, off.

## How it differs from your two branches

| | `feat/posting-edge-heal-consolidated` (`3446c2e9ad`) | `feat/posting-edge-ram-switch` (`6904ba7c75`) | this branch |
|---|---|---|---|
| default mode | edges in rows on disk, healed by blocks | in memory by posting | in memory by posting |
| how the lists reach the disk | they are the rows | a dump of the changed postings to the store, every 5 % of inserts or 60 s | a log of every change, plus checkpoints |
| after a SIGKILL | the rows index's own recovery (not run here) | vectors whose list changed since the last dump repaired with a search | lists read from the checkpoint and the log, nothing repaired |
| efConstruction | 160 | 96 | 96 |
| sources of the insert's search | all | all | at most 64 a posting (`POSTINGEDGE_INSERT_SOURCES`) |
| what the insert's plan reads | copies of every vector its rescore read | the same | only the exact vectors of the neighbors it chose |
| switch to rows | no | debug endpoint | debug endpoint |
| query sources setting | no | no | `POSTINGEDGE_QUERY_SOURCES`, off |
| graph of a named vector | `vectors_postingedge_centroids_<id>` | the same | `<id>_pe_graph` |
| index with no meta | removed and opened empty | the same | refused, nothing removed |

## Settings

Each one fails startup when its value is invalid.

| variable | default | what it does |
|---|---|---|
| `efConstruction` (class config) | `96` | ef of the insert's search. Posting-edge only; other index types keep theirs. Fixed per class: a class created with 160 keeps 160. |
| `POSTINGEDGE_BLOCK_HEAL` | `false` | `true` keeps the lists by doc id and heals them by blocks: no log, no dump, no switch. Not what this branch is for. It applies to indexes created with it on. An index that already has its lists on disk ignores it, with a warning, and opens as it was created (Known limits). |
| `POSTINGEDGE_HEAL_WORKERS` | `8` | workers of the healing; unused while it is off |
| `POSTINGEDGE_QUERY_SOURCES` | `0` (no limit) | at most this many members of a loaded posting have their edges followed by a query. A positive integer; negative or not an integer fails startup. |
| `POSTINGEDGE_INSERT_SOURCES` | `64` | at most this many members of a loaded posting have their edges followed by the search of an insert: the M the index is built with. A positive integer; `0` is no limit; negative or not an integer fails startup. A setting of the node, not of the index: lists already built stay as they are, and an index opened with another value builds its next lists with that one. |
| `POSTINGEDGE_DUMP_INSERTS_PERCENT`, `POSTINGEDGE_DUMP_SECONDS` | `5`, `60` | still parsed and checked; they change nothing here, since the index keeps the log instead of dumping |
| `DEBUG_ENDPOINTS_ENABLED` | `false` | needed for the switch endpoint |

Not settings, fixed in the code:
- **Insert sources: 64.** The insert's search follows the edges of at most 64
  members of each loaded posting, those with the best estimates
  (`DefaultInsertSources`, `b5722c8cc7`). With 32 one draw at dbpedia 1M left
  two of three bands; with 64 every draw stayed inside, at 1M and 10M.
- **The insert's plan reads the exact vectors of the neighbors it chose only**
  ("a)", `84de289d77`). The copies of before were 82 to 89 % of the bytes an
  insert allocated. The index grown is the same to the last list and distance.
- **The checkpoint rule.** A checkpoint is due when the log since the last one
  is as long as the last checkpoint, and at least 1 MiB. A background loop
  looks every few seconds. An index that grows to n lists writes about log(n)
  checkpoints. The first is written when the base is built.

### The startup line

Each posting-edge index (each shard, each named vector) logs one Info line
with `action=postingedge_mode` when it opens:

```
the posting-edge index opened in mode ram_blocks (log of its lists with checkpoints: true, dumps its lists to its rows: false), efConstruction 96, insert sources 64, query sources 0 (0: no limit, in either)
```

- **Fields:** `mode`, `edge_log`, `dumps`, `inserts_percent`, `seconds`,
  `ef_construction`, `insert_sources`, `query_sources`, `block_heal`, `class`,
  `shard`, `id`.
- **The modes:** `ram_blocks` (the default), `ram_pages` (block heal on),
  `rows` (a class with `rq.cacheMode: none`), `rows_switched` (after a
  switch).
- **Grep it:** with `LOG_FORMAT=json`, `grep '"action":"postingedge_mode"'`.

An index in memory that opens with lists on disk logs one more line,
`action=postingedge_dump_load`. Its `from` field says where it read them:
`checkpoint_and_log` here, `dump` or `rows_of_a_switch` in the other cases.
It also gives `lists_loaded`, `vectors_repaired`, `postings_read` and
`bytes_read`.

### The switch to rows

```
curl -X POST "localhost:6060/debug/index/switch-to-rows/vector?collection=Foo&shard=abc123&vector=default"
```

- Port `6060` is `GO_PROFILING_PORT`; it needs `DEBUG_ENDPOINTS_ENABLED=true`.
- **Omit `shard`** to switch every local shard, one after another. **Omit
  `vector`** for the unnamed vector.
- **It answers when the switch is done,** with JSON per shard: `switched`,
  `stats` (the time of each step, `releasedBytes`), or `refused` / `error`.
- **Status:** 200 switched; 409 refused, with the reason (already in rows,
  healing by blocks, no base yet, a cleanup pass on, closed); 400 not a
  posting-edge index; 404 not found; 405 not POST.
- **What it does:** it waits for the inserts in flight, dumps every list to
  the rows once, flushes those rows to their segments, turns the index into
  the rows index, syncs the meta of the index in rows, and only then removes
  the files of the log.
- **It is one way.** Nothing turns an index in rows back to memory. A switched
  index reopens in rows (format version 3, which binaries older than `feat/posting-edge-ram-switch` refuse).
- **`POSTINGEDGE_QUERY_SOURCES` applies after the switch too,** and after a
  restart in rows (`TestPersistentQuerySourcesFromTheNode`).

## Importing, and when it is done

- **There is no background healing by default.** Every insert builds its own
  edges, in line. An import is done when the inserts return and, with
  `ASYNC_INDEXING=true`, the class's async queue is empty.
- **The checkpoints run in the background.** They change no edge and no
  answer, and are not counted as pending work.
- **The `heal` gauge** (`vector_index_pending_background_operations` with
  `operation="heal"`) is not published while the healing is off.
- **Import with `ASYNC_INDEXING` off** (the default): each object of a batch
  is a job on the node's queue, and `MAX_IMPORT_GOROUTINES_FACTOR × GOMAXPROCS`
  goroutines (1.5 × cores by default) each add one vector at a time; the index
  groups their writes.
- **Import with `ASYNC_INDEXING=true`:** the shard's disk queue is drained by
  `max(1, GOMAXPROCS−1)` scheduler workers, each adding its share as a batch.
  Vectors still in the queue are in no index yet: wait for the queue to empty.
- **The benchmarker** imports with 8 goroutines (hard-coded); `--parallel`
  only sets the query threads. To match our 8 callers in batches of 100:
  `--batchSize 100 --shards 1`, with `--indexType postingedge --cacheMode
  routing --rescoreLimit -1`, leaving `--efConstruction` and
  `--maxPostingSizeKB` unset.

### The benchmarker patch that waits for `queue_size`

Without it the queries may start with vectors still queued.
`shouldStopRunQueries` waits for background work only with `--indexType
hfresh`, and with `ASYNC_INDEXING=true` `waitReady` returns once the class's
`vectorQueueLength` is under 1 000, not at 0. It is the patch of
`heal-sweep-handoff.md`, unchanged: on this branch the part that matters is
the queue (`queue_size`); the `heal` part is harmless, since that gauge is not
published. It still applies to `feat/postingedge-index-type` of
weaviate-benchmarking at `b5c6518`, the branch tip on 7 December: every
context line of its hunks is there, and none of it is applied yet.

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

## On disk, and what does not open

The directory of an index (`<shard>/<id>.postingedge.d`) holds `meta.json`,
the journal, the centroid graph, and here also:
- `edges-<gen>.log`: the log, one frame per step of the journal. Each frame
  carries a checksum chained from the frame before. The meta says how many
  bytes of the file are the index.
- `edges-<gen>.ckpt`: the checkpoint, written under another name, synced,
  then renamed.
- `base.building` and `index.dropping`: empty marks, present only while the
  first base is being built or the index is being dropped.

Measured with a binary of each of your branches (the compatibility run
below), on an unnamed vector and a named one, 12 000 vectors each:

| written by | unnamed vector | named vector |
|---|---|---|
| `feat/posting-edge-heal-consolidated` | opens, in `rows`, with its efConstruction 160; 0 of 20 answers differ | refused: graph name |
| `feat/posting-edge-ram-switch` | opens from its dump (12 000 lists, 0 repaired); 0 of 20 answers differ; from then on it keeps the log | refused: graph name |

**A named vector written by either of your branches does not open.** Its
graph was `vectors_postingedge_centroids_<id>`; here it is `<id>_pe_graph`.
The open sees the commit log of a graph of another id and refuses it, saying
the index has to be built again. Before this check it would have opened with
an empty graph and answered every search with nothing. The unnamed vector
(id `main`) keeps the old name, so this alone does not refuse it.

**An index left half built by older code is refused.** Older code wrote no
`base.building` mark. An index with no `meta.json`, no mark, and anything
left in its directory or buckets does not open: the error names the meta and
what is left, and nothing is removed. Your branches would have removed it all
and opened it empty, without a word.

**Ids too long are refused.** An id whose names do not fit in 255 bytes
refuses to open and creates nothing. Before, it opened and failed when it
built its base.

A shard that is refused takes its whole class out on that node: its queries
fail with `tried to browse non-existing index for <Class>`. Other classes are
served.

## The fixes on this branch

Each one with what a user would have seen without it.

- **Option A, the log of the lists** (`03b450e576`, `be68383a6d`,
  `4add518085`). Without it, the dump rewrote whole postings: at 10M nearly
  every posting in every round, 120 GB handed to the store in one load. After
  a crash, every vector whose list changed after its posting's last dump was
  repaired with a search.
- **The review of the log** (`4add518085`). A run of zeros, or the frame of a
  step that never happened, was read as the index's lists. A checkpoint that
  raced a switch was left behind for good. A write that panicked left every
  later write inside a step that never ended, writing nothing and returning
  no error.
- **The switch removes the files of its log after its turn**
  (`2fbbc4fe62`). At 10M the turn held every search 28 to 239 ms while it
  removed 1 GB of files. An index in rows now also removes files a cut left.
- **The switch survives a machine that goes down** (`ac906f5986`). The
  index could open with other lists, every one rebuilt with a search, and
  say so only once done. Now the rows are flushed and the meta synced before
  the log goes, and an index about to rebuild every list says so first, with
  how many and why. A meta that does not parse is refused, naming its path.
- **An index with no meta** (`835894bc07`). It was taken for an unfinished
  base and removed whole, buckets and directory, and opened empty. Now marks
  tell an unfinished build or drop apart, and anything else is refused.
- **What names a checkpoint is on disk before the one before it goes**
  (`00534c77e5`). A machine that went down right after a checkpoint left a
  meta pointing at removed files, and every list was rebuilt with a search.
- **The centroid codes after a kill** (`0d0833f22e`). A torn log of the
  bucket of the centroids' codes lost codes; they are now encoded again from
  the file of the centroids.
- **The graph returning a retired posting** (`3979ceaaff`). A 10M run died
  at 4.18M vectors with `the centroid graph returned posting 22937, which is
  not live`. Such postings are now skipped.
- **The short graph name** (this branch, from `239cae2d0d`). Named vectors
  with long names failed at their base build, with every vector kept aside.
- **The open line says where the lists came from** (this branch). It said
  "opened from the dump of its lists" even when it read the log.

## Known limits

- **Nothing of the index is synced with every write.** The lsmkv write-ahead
  logs, the journal and the log of the lists are written but not synced per
  insert. A machine that goes down (power, kernel) can lose recent inserts.
  A process that dies (SIGKILL) while the machine stays up did not lose an
  acknowledged insert in the run below: the OS keeps what was written.
- **Not supported:** filtered search, search by distance (a `nearVector` with
  `distance` or `certainty`), backups, multi-vectors, distances other than
  cosine, RQ other than 1 bit. A filtered query fails; it is never answered
  without its filter.
- **The switch is one way**, and an index in rows grows in rows.
- **Query sources:** members tied at the cut are all followed, so a posting
  can have a few more sources than the limit (`limitSources`). The run
  through the server below did not see it.
- **Upgrading from your branches** needs a rebuild in the cases above.
- **`POSTINGEDGE_BLOCK_HEAL` is ignored for an index that has its lists on
  disk.** Found by the server test: such an index, opened once with the
  healing on, dropped every list it had (the log, the checkpoint, what its
  meta said of them), healed every vector again in the background with other
  answers meanwhile (15 of 20 right after the start), and opened again with
  the default it rebuilt every list with a search.
  - **Now:** an index in memory laid out by posting that has its lists on
    disk, in its log or in the dump of `feat/posting-edge-ram-switch`, opens
    as it was created, with every list and nothing healed or repaired. It
    logs a warning, `action=postingedge_block_heal_ignored`, with how many
    vectors it holds. The setting still applies to an index created with it
    on, and to one that has no base yet
    (`TestPersistentHealingTurnedOnLeavesAnIndexWithItsListsAsItWas` and the
    tests next to it).
  - **The binary of the server test was built before this:** the
    compatibility run below still shows the old behaviour.
  - **`feat/posting-edge-ram-switch` still drops the lists, silently,** with
    the healing on. Do not turn it on there for an existing index.

## The test through a server

Run on 7 December 2026 on our Mac, single node, with a binary built from
`283289aeeb` of this branch. The commits after it are what the healing
turned on does to an index that has its lists (Known limits), which the run
does not exercise but in the compatibility run, a shard test of the query
sources setting, the scripts and this document. The scripts are in
`edgelog-servertest/` next to this document. The dataset is dbpedia-openai 1M
(1 536 d, cosine); the scripts read `train.f32` and `test.f32` from
`$PE_DATASET`.

```
go build -trimpath -o /path/to/weaviate ./cmd/weaviate-server
BIN=/path/to/weaviate DATA=/path/to/empty-data OUT=/path/to/empty-out \
  PE_DATASET=/path/to/dbpedia-openai-1000k-angular.bin \
  bash adapters/repos/db/vector/postingedge/edgelog-servertest/run.sh
```

It uses ports 8080, 6060, 2112, 7100 and 7101, and removes nothing.
`$OUT/steps.log` has every number below; `$OUT/server-<n>.log` is each start.

**1. Import and query (PE100k).** 100 000 vectors by REST batches of 500 in
203.9 s (491 a second). 100 queries, limit 10. The index opened in
`ram_blocks` with `edge_log: true`, `dumps: false`, efConstruction 96, insert
sources 64, query sources 0.

**2. The switch to rows.** HTTP 200 in 2.74 s: the final dump of 414 postings
(7.9 MB) took 2.07 s, flushing its rows 0.64 s, the meta sync 21 ms, the turn
0.53 ms. 36.4 MB released. **0 of 100 answers changed.** The final dump
writes every posting, since an index with the log never dumped before: the
switch of `feat/posting-edge-ram-switch` took 0.195 s at the same size.

**3. Restart (SIGTERM).** The index opened in `rows_switched`. **0 of 100
answers changed.** A second switch was refused: `it is in rows already`. When
`shard` is omitted the endpoint answers 200 with the refusal in the JSON list;
with `shard` it answers 409.

**4. SIGKILL (PEKill, another class).** The import was killed once 60 000
were acknowledged. After the restart:
- the class held **60 000 objects**; of rows [0, 60 000), **0 missing** by
  id, and **600 of 600** sampled vectors were their own nearest;
- the index said `postingedge_dump_load` with `from: checkpoint_and_log`,
  **60 000 lists loaded, 0 dropped, 0 repaired with a search**, 189 postings
  of checkpoint and 4.7 MB read in 8 ms;
- the lsmkv write-ahead logs of four buckets were torn, as a kill leaves them
  (`lsm_recover_from_active_wal_corruption`, error level): the centroid codes,
  the postings, the map and the routing codes. Nothing was missing;
- the import went on from 60 000 to **100 000 objects** (95.2 s), and the 100
  queries answered.

**5. `POSTINGEDGE_QUERY_SOURCES=64`.** The node started and every
`postingedge_mode` line said `query_sources: 64`. The 100 queries answered:
3 of 100 differ from the run without it on PE100k (in rows), 5 of 100 on
PEKill (in memory). That is information, not a failure: the limit trades
recall for speed. PEKill opened from its checkpoint and log again: 100 000
lists, 0 repaired.

**6. The meta removed.** On a stopped node, PEKill's `meta.json` was moved
aside. At the start the shard was refused: `the index has no meta
(<path>/main.postingedge.d/meta.json is not there) and was neither being
built nor being dropped, and 16 files or directories of it are left: ...`.
PEKill's queries failed (`tried to browse non-existing index for PEKill`) and
PE100k still answered. **0 of 33 files** of PEKill's index were removed. With
the meta back the index opened as it was: 100 000 objects, 100 000 lists from
the checkpoint and log, 0 repaired, **0 of 100 answers changed**.

### The compatibility run

```
OLD=<binary of the other branch> NEW=<binary of this branch> DATA=<empty> OUT=<empty> \
  bash adapters/repos/db/vector/postingedge/edgelog-servertest/compat.sh
```

The old binary creates PEUnnamed and PENamed (named vector `a`), imports
12 000 rows into each and queries 20; the new binary opens them, and then
opens them again with `POSTINGEDGE_BLOCK_HEAL=true`. Old binaries: built from
`3446c2e9ad` (heal-consolidated), and from `5d85eba853` (ram-switch: the same
code as `6904ba7c75`).

- **heal-consolidated:** PEUnnamed opened in `rows`, efConstruction 160,
  0 of 20 answers differ, with heal on and off. PENamed was refused: `the
  directory of the centroid graph holds the commit log of a graph of another
  id, "vectors_postingedge_centroids_vectors_a.hnsw.commitlog.d", and its own
  is "vectors_a_pe_graph.hnsw.commitlog.d": the index was written with another
  name for its graph and has to be built again`.
- **ram-switch:** PEUnnamed opened in `ram_blocks` from its dump, 12 000 lists,
  0 repaired, 0 of 20 answers differ. PENamed was refused, as above. With the
  healing on, PEUnnamed opened in `ram_pages` and 15 of 20 answers differed:
  the finding in Known limits, with the binary of before its fix.

## Verified on this branch

With `-trimpath`, on 7 December 2026:
- `go build ./...`; `go vet` of the touched packages, plain and with
  `-tags integrationTest`: no finding in a touched file.
- The posting-edge package with `-race`, with `DISABLE_RECOVERY_ON_PANIC=true`
  and without: 0 races, every test passes.
- `DISABLE_RECOVERY_ON_PANIC=true go test -tags integrationTest -race -run
  'PostingEdge|Postingedge' ./adapters/repos/db/`: ok (311 s). Among them,
  `TestPostingEdge_QuerySourcesOfTheNode` and
  `TestPostingEdge_InsertSourcesOfTheNode`: the two settings of the node
  reach the index of the shard.
- `usecases/config`, `entities/vectorindex/...`, `adapters/repos/db/helpers`
  and the debug handler tests, with `-race`: ok.
- golangci-lint over the touched packages, with and without the integration
  tag: 0 issues; `./tools/linter_go_routines.sh`: ok.
