# The index in memory with the log of its lists: handoff

**The branch:** `feat/posting-edge-edgelog-node`. It starts from `00534c77e5`
and adds the node wiring of `feat/posting-edge-ram-switch`, the short name of
the centroid graph, and the two limits of sources as node settings.

**Since 8 December it carries the final candidate** (`d328b3dccf`): the insert
batches hold the index for less ("The insert batches since 8 December",
below). Nothing changes in how you run it, and an index written by this
branch on 7 December opens as it is.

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
| how a batch of inserts holds the index | every caller holds it for its whole window of 4 searches, and the batch is written with it held | the same | one search at a time, and the batch writes its record after it lets the index go |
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

### The two optional variables

Neither is needed: with both unset the node runs what we measured.

- **`POSTINGEDGE_INSERT_SOURCES`, 64 by default: the M the index is built
  with.** The insert's search follows the edges of at most that many members
  of each loaded posting, those with the best estimates. `0` is no limit.
  - What we measured at dbpedia 1M, three draws an arm (no limit, 64, 32):
    any limit costs less than 0.001 of recall at ef 160 and nothing we can
    measure in loads at recall 0.95 or 0.99, and 32 and 64 cannot be told
    apart there.
  - At wiki-dpr 10M, one draw each: built with 32 it loaded 31.5 % faster
    than with 64, and needed 75.21 loads at recall 0.99 where 64 needed
    65.75. That is why the default is 64.
  - It is a setting of the node, not of the index: lists already built stay
    as they are.
- **`POSTINGEDGE_QUERY_SOURCES`, off by default: the same limit in the
  queries.** It trades recall at a given ef for queries a second. At 10M in
  memory, with 64, the points of recall 0.95 and 0.99 gave 17.8 % and 33.4 %
  more queries a second; in rows and cold the p50 moved by −4.6 % and +0.6 %.
  It changes no list and nothing on disk. **We would like your numbers with
  and without it:** whether it goes into the product depends on them.

There is no variable for the insert batches: what they do is fixed in the
code (below).

Not settings, fixed in the code:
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

## The insert batches since 8 December

Two changes in how the batches of inserts take the index. Both are on, with
no setting, in an index in memory laid out by posting (the default here). An
index in rows, after its switch, writes its batches as before.

- **A caller searches one vector at a time,** and lets the index go between
  two. Before, it held the index for reading for its whole window of four
  searches, and whoever applied a batch waited for the longest window.
- **A batch writes its record after it lets the index go.** With the index
  held it now only changes what is in memory, in one hold for the whole
  batch. Then the searches of the next inserts and the queries go on, and
  the batch writes the log of its lists, its journal record and its rows.
  **A caller still returns only once the record is in the journal.**

What that gave, against the same code with it off, 8 callers, on our Mac:

| | inserts a second before | after | |
|---|---|---|---|
| dbpedia 1M, one search at a time | 2 561 | 2 703 | +5.5 % |
| wiki-dpr 1M, one search at a time | 1 974 | 2 041 | +3.4 % |
| dbpedia 1M, the record after the index is let go | 2 611 | 2 921 | +11.9 % |
| wiki-dpr 1M, the record after the index is let go | 2 021 | 2 130 | +5.4 % |
| wiki-dpr 10M, both (against the branch as it was on 6 December) | 1 362 | 1 496 | +9.9 % |

- **The index is held for writing 46.6 µs a plan at dbpedia where it was
  held 90.4,** and 34.8 where it was 67.9 at wiki-dpr. The CPU a vector does
  not change (2.15 ms at dbpedia 1M, 4.28 ms at 10M).
- **Quality.** Writing the record after the index is let go leaves the same
  index, byte for byte (a test pins it). One search at a time does not: at
  dbpedia 1M, three draws, the means of recall at ef 20, 40 and 160 and of
  loads at recall 0.95 and 0.99 are all within the range of three draws of
  the code before. At 10M, one draw: recall at ef 160 0.9928 (0.9922
  before), 20.01 loads at 0.95 and 66.14 at 0.99 (21.17 and 65.75).
- **The 10M run was killed with SIGKILL at 5 000 400 vectors and went on:**
  it opened in 5.80 s with its 5 000 400 lists read from the checkpoint and
  the log, none dropped, nothing repaired, and no vector of a batch that had
  no record. Closed and opened again, and switched to rows: 0 of 1 000
  answers changed either time.
- **What changes for a reader:** a query can return a vector of a batch
  whose record is not written yet. If the process dies right there, that
  vector is not in the index when it opens again; its insert had not
  returned. Nothing of such a batch is left: no vector, no edge to one.
- **Not on:** splitting a posting after its batch instead of inside it is in
  the code behind a test switch. It gave one point more of inserts a second
  and may cost loads at recall 0.99 on wiki-dpr (68.87 against 66.87, three
  and six draws that overlap), so it stays off.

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
- **A query can see an insert that is not durable yet.** Since 8 December a
  batch is in memory, and searched, before its journal record is written
  ("The insert batches since 8 December"). The caller of the insert has not
  returned by then, so nothing acknowledged is lost by a kill there.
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

Run again on 8 December 2026 on our Mac, single node, with a binary built
from `d328b3dccf` (the tip of this branch but for this document). The scripts
are in `edgelog-servertest/` next to this document. The dataset is
dbpedia-openai 1M (1 536 d, cosine); the scripts read it from `$PE_DATASET`.
The numbers of the run of 7 December, with a binary of `283289aeeb`, are in
brackets where they differ.

```
go build -trimpath -o /path/to/weaviate ./cmd/weaviate-server
BIN=/path/to/weaviate DATA=/path/to/empty-data OUT=/path/to/empty-out \
  PE_DATASET=/path/to/dbpedia-openai-1000k-angular.bin \
  bash adapters/repos/db/vector/postingedge/edgelog-servertest/run.sh
```

It uses ports 8080, 6060, 2112, 7100 and 7101, and removes nothing.
`$OUT/steps.log` has every number below; `$OUT/server-<n>.log` is each start.

**1. Import and query (PE100k).** 100 000 vectors by REST batches of 500 in
139.4 s (717 a second). 100 queries, limit 10. The index opened in
`ram_blocks` with `edge_log: true`, `dumps: false`, efConstruction 96, insert
sources 64, query sources 0. [203.9 s on the 7th, on a loaded machine; the
same binary gave 139.4 and 139.6 s that afternoon on a quiet one.]

**2. The switch to rows.** HTTP 200 in 0.33 s: the final dump of 409 postings
(7.8 MB) took 0.20 s, flushing its rows 0.12 s, the meta sync 10 ms, the turn
0.32 ms. 36.4 MB released. **0 of 100 answers changed.** [2.74 s on the 7th,
on the loaded machine.]

**3. Restart (SIGTERM).** The index opened in `rows_switched`. **0 of 100
answers changed.** A second switch was refused: `it is in rows already`. When
`shard` is omitted the endpoint answers 200 with the refusal in the JSON list;
with `shard` it answers 409.

**4. SIGKILL (PEKill, another class).** The import was killed once 60 000
were acknowledged. After the restart:
- the class held **60 000 objects**; of rows [0, 60 000), **0 missing** by
  id, and **600 of 600** sampled vectors were their own nearest;
- the index said `postingedge_dump_load` with `from: checkpoint_and_log`,
  **60 000 lists loaded, 0 dropped, 0 repaired with a search**, 203 postings
  of checkpoint and 4.7 MB read in 6 ms;
- the lsmkv write-ahead logs of three buckets were torn, as a kill leaves
  them (`lsm_recover_from_active_wal_corruption`, error level): the postings,
  the map and the routing codes. Nothing was missing;
- the import went on from 60 000 to **100 000 objects** (57 s), and the 100
  queries answered.

This is the step the change of 8 December touches: a batch that was in memory
and not in the journal when the process died is not there after the restart,
and every object the server had acknowledged is.

**5. `POSTINGEDGE_QUERY_SOURCES=64`.** The node started and every
`postingedge_mode` line said `query_sources: 64`. The 100 queries answered:
5 of 100 differ from the run without it on PE100k (in rows), 0 of 100 on
PEKill (in memory) [3 and 5 on the 7th]. That is information, not a failure:
the limit trades recall for speed. PEKill opened from its checkpoint and log
again: 100 000 lists, 0 repaired.

**6. The meta removed.** On a stopped node, PEKill's `meta.json` was moved
aside. At the start the shard was refused: `the index has no meta
(<path>/main.postingedge.d/meta.json is not there) and was neither being
built nor being dropped, and ... files or directories of it are left: ...`.
PEKill's queries failed (`tried to browse non-existing index for PEKill`; the
script prints a Python traceback there, which is that) and PE100k still
answered. **0 of 27 files** of PEKill's index were removed. With the meta
back the index opened as it was: 100 000 objects, 100 000 lists from the
checkpoint and log, 0 repaired, **0 of 100 answers changed**.

### The compatibility run

```
OLD=<binary of the other branch> NEW=<binary of this branch> DATA=<empty> OUT=<empty> \
  bash adapters/repos/db/vector/postingedge/edgelog-servertest/compat.sh
```

Not run again on 8 December: nothing of what it tests changed. The old
binary creates PEUnnamed and PENamed (named vector `a`), imports 12 000 rows
into each and queries 20; the new binary opens them, and then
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

With `-trimpath`, on 8 December 2026, at `d328b3dccf`:
- `go build ./...`; `go vet` of the touched packages, plain and with
  `-tags integrationTest`: no finding in a touched file.
- The posting-edge package with `-race` and `DISABLE_RECOVERY_ON_PANIC=true`:
  0 races, every test passes (255 s).
- `DISABLE_RECOVERY_ON_PANIC=true go test -tags integrationTest -race -run
  'PostingEdge|Postingedge' ./adapters/repos/db/`: ok (333 s). Among them,
  `TestPostingEdge_QuerySourcesOfTheNode` and
  `TestPostingEdge_InsertSourcesOfTheNode`: the two settings of the node
  reach the index of the shard.
- `usecases/config`, `entities/vectorindex/...` and
  `adapters/repos/db/helpers`: ok.
- golangci-lint over the touched packages: 0 issues;
  `./tools/linter_go_routines.sh`: ok.
- The test through a server, above.
- The insert batches: nine tests of what the change of 8 December must keep
  (`persistent_late_test.go`), each checked against a change of the code that
  must turn it red: a process that dies between a batch in memory and its
  record, a caller that returned has its record, a write that fails stops
  the index, and no checkpoint or sync runs in between.
