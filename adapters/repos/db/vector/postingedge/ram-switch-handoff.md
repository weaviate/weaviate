# The index in memory with its dump, and the switch to rows: handoff

**The branch:** `feat/posting-edge-ram-switch`. A posting-edge index here keeps its edges **in memory, laid out by posting** (one block per posting: members, scan codes, edges and distances).
- It **dumps** the lists that changed to the shard's store in the background, so it reopens without rebuilding them.
- A **debug endpoint** switches it, in the running process, to the index with its **edges in rows on disk**.
- There is **no healing** by default, and **efConstruction is 96**.
- The block healing of `feat/posting-edge-heal-consolidated` is still here, off.

## Turning it on and checking it

**It is the default.** A class with `vectorIndexType: postingedge` opens in this mode. You need nothing else.

**The startup log line.** Each posting-edge index (each shard, each named vector) logs one Info line when it opens, with `action=postingedge_mode`:

```
the posting-edge index opened in mode ram_blocks (dumps its lists: true), efConstruction 96
```

- **Fields:** `mode`, `dumps`, `inserts_percent`, `seconds`, `ef_construction`, `block_heal`, `class`, `shard`.
- **Grep it:** with `LOG_FORMAT=json`, `grep '"action":"postingedge_mode"'`.
- **The modes:**

| `mode` | what it is |
|---|---|
| `ram_blocks` | memory laid out by posting, dumped; the default |
| `ram_pages` | memory by doc id, healing by blocks (`POSTINGEDGE_BLOCK_HEAL=true`), no dump |
| `rows` | edges in rows on disk; a class with `rq.cacheMode: none` always opens here |
| `rows_switched` | in rows after a switch |

**The environment variables:**

| variable | default | what it sets |
|---|---|---|
| `POSTINGEDGE_DUMP_INSERTS_PERCENT` | `5` | dump once this percent of the live vectors were inserted since the last dump; a number in (0, 100] |
| `POSTINGEDGE_DUMP_SECONDS` | `60` | or once this many seconds passed, whichever comes first; a positive integer |
| `POSTINGEDGE_BLOCK_HEAL` | `false` | heal by blocks (see below) |
| `POSTINGEDGE_HEAL_WORKERS` | `8` | workers of that healing; unused while it is off |
| `DEBUG_ENDPOINTS_ENABLED` | `false` | needed for the switch endpoint |

- An invalid value of any of them **fails startup**.
- The dump only writes when a list changed.
- **`POSTINGEDGE_BLOCK_HEAL=true`** is still accepted. The index then opens in `ram_pages`: the healing of the previous branch, which needs the lists by doc id. That means no dump, so a restart heals every vector again, and no switch, which refuses it. It is not what we measured here.

## What "done" means here

- **There is no background healing.** Every insert builds its own edges, in line. An import is done when:
  - the inserts return;
  - and, with `ASYNC_INDEXING=true`, the class's async queue is empty.
- **The dump runs in the background.** It changes no edge and no answer, and is not counted as pending work.
- **The `heal` pending gauge stays 0.** `vector_index_pending_background_operations{operation="heal"}` is not published at all while the healing is off, so the benchmarker's gate on it is harmless.
- **Keep the queue part of the benchmarker patch** of `heal-sweep-handoff.md` (`queue_size`). With `ASYNC_INDEXING=true` it is still what waits for the last queued vectors.
  - It still applies to `feat/postingedge-index-type` of weaviate-benchmarking, `b5c6518`, still the branch tip: every context line of its hunks is there.

## Restart

**A clean shutdown dumps** what changed since the last dump. The reopen then loads the lists from the store, with nothing to rebuild.
- At 1M: open in **3.9 s**, every list loaded, **0 of 1 000 answers different** at ef 160.

**After a crash** (SIGKILL, power):
- the shard's journal brings back every vector of a call that returned;
- the vectors with no valid list in the dump are repaired with the insert's search, before the index takes any insert. Those are the ones that arrived after their posting's last dump, or whose list changed since.
- At 1M, killed at 600 400 vectors: **open 8.2 s**, **19 416 vectors repaired in 5.65 s**, no vector lost, final quality within the bands.
- **Each list in the dump carries a hash** of its vector's code and of the list, and **each edge carries a tag** of the vector it leads to. A list of another dump, or a doc id given to another vector since, is not trusted: it is repaired.

## The mode switch

**Call it** (port `6060`, `GO_PROFILING_PORT`, with `DEBUG_ENDPOINTS_ENABLED=true`):

```
curl -X POST "localhost:6060/debug/index/switch-to-rows/vector?collection=Foo&shard=abc123&vector=default"
```

- **Omit `shard`** to switch every local shard of the collection, one after another.
- **Omit `vector`** for the default (unnamed) vector.
- **It answers when the switch is done**, with JSON per shard:
  - `switched`;
  - `stats`: `waitNs`, `dumpRounds`, `dumpPostings`, `dumpBytes`, `dumpTimeNs`, `dumpLockTimeNs`, `openNs`, `syncNs`, `turnWaitNs`, `turnNs`, `totalNs`, `releasedBytes`;
  - or `refused` or `error`.
- **The status codes, for one shard:**

| status | when |
|---|---|
| 200 | switched |
| 409 | refused: already in rows, healing by blocks, no base yet, a cleanup pass on, closed |
| 400 | not a posting-edge index |
| 404 | collection, shard or vector index not found |
| 405 | anything but POST |

**What it does:**
1. It waits for the inserts in flight, then holds new ones back.
2. It dumps what changed, while the searches go on.
3. It turns the index into the rows index, with the shard's lock held for about a third of a millisecond: the only wait of the searches.
4. It lets the lists in memory go; the collector frees them.

After it, the shard serves its rows, and inserts take the insert of always in rows, without healing.

**It is one way.** Nothing turns an index in rows back to memory: rows to RAM is not supported. A switched index reopens in rows.

**At 1M:** the switch took **0.002–0.004 s** in total, the turn 0.33–0.35 ms. **0 of 1 000 answers changed** at ef 160, in ids or distances.

**Format 3.** A switched index is written with format version 3. Its distance values may be in the dump's format, which the rows read by the degree of the list.
- **An older binary cannot open such an index:** it refuses version 3.
- That is a product decision for integration, not for this prototype. The code says so where the version is defined (`growFormatRowsDumped`).

## vectorIndexConfig

**Posting-edge on this branch** (the defaults; only `distance` and `ef` are set):

```json
{
  "distance": "cosine",
  "ef": 24,
  "efConstruction": 96,
  "maxPostingSizeKB": 0,
  "rq": { "rescoreLimit": -1, "cacheMode": "routing" }
}
```

- **`efConstruction` 96** is the new default, of the posting-edge index type only. HNSW and the other indexes keep theirs.
  - At 1M it settles about 20 % sooner than 160, with recall at ef 160 and loads at 0.95 and 0.99 within the bands of 160, both in memory and in rows.
  - It is fixed per class: an existing class keeps the value it was created with.
- **The rest:** `maxPostingSizeKB` 0 and `rescoreLimit` -1 are automatic. `cacheMode` `routing` is the only mode this one runs in; `none` opens in rows.
- **With the benchmarker:** `--indexType postingedge --cacheMode routing --rescoreLimit -1`, leaving `--efConstruction` and `--maxPostingSizeKB` unset.

**HFresh** as in `heal-sweep-handoff.md`: `maxPostingSizeKB` 48, `replicas` 4, `searchProbe` swept, `rq` 1 bit, `rescoreLimit` 350.

**Sweep values** (dbpedia-openai 1M, 1 536 d, recall@10):
- **Posting-edge `ef`:** `10,16,20,24,32,48,64,96,128,160,192,224,320,448`. In memory with efConstruction 96, 0.95 came at ef 21 and 0.99 at ef 164.
- **HFresh `searchProbe`:** `64,96,128,160,192,256,384,512,768,1024,1536`. 0.95 came at probe 137 and 0.99 at 917.

## Reference figures on our Mac at 1M

**The setup:** dbpedia 1 536 d, 8 callers in batches of 100 (HFresh 8 × 1).
- Queries: 8 threads, warm, the second of two passes.
- Cold: one at a time, the files evicted before each.
- **In memory and in rows after the switch are the same index**, in the same process: the same recall, loads and answers.

| | in memory, ef-c 96 | rows after the switch | HFresh | base rows, ef-c 96 | base rows, ef-c 160 |
|---|---:|---:|---:|---:|---:|
| settled, s | 478.7 | (switch 0.004) | 215.0 | 1 160.9 | 1 500.0 |
| CPU a vector, ms | 2.82 | – | 1.64 | 7.45 | 9.89 |
| loads at 0.95 / 0.99 | 18.46 / 78.44 | same index | – | 18.43 / 74.05 | 19.04 / 78.07 |
| recall@10 at ef 160 | 0.9885 | 0.9885 | – | 0.9896 | 0.9889 |
| warm QPS at 0.95 / 0.99 / ef 160 | 6 518 / 2 100 / 2 334 | 2 516 / 647 / 716 | – | 2 800 / 851 / 891 | 2 806 / 758 / 801 |
| warm p50 at 0.95, ms | 0.97 | 2.08 | 25.5 | 2.05 | – |
| cold p50 at 0.95 / 0.99, ms | 3.49 / 5.17 | 8.03 / 16.86 | – | 9.96 / 20.18 | 10.90 / 23.54 |

- **In memory:** run `m1m-switch`, before its switch; its growth had 63 dump rounds.
- **Rows after the switch:** the same process, after the switch.
- **The base rows** is the index with its edges in rows from the start, grown in rows (`771c5546e0`). It is another index than the switched one.
- **Another draw of the in-memory index** (`m1m-dump`) gave 476.0 s, 2.81 ms, loads 18.76 / 72.30 and recall 0.9897.
- **The dump's cost** in that growth: +2.9 % settled time and +4.3 % CPU over the same index without it. It wrote 1.5 GB over the growth.

## Memory at 1M, measured

**The method:** the heap of the index is the heap with it open and settled, less the heap with it closed, both after two collections. The footprint is the peak of the whole process.

| | index heap | peak footprint of the process |
|---|---:|---:|
| in memory, laid out by posting | **488 MB** (517 B a vector) | 2.68 GB |
| base rows, ef-c 96 / 160 | **148 MB** | 3.56 / 4.21 GB |
| HFresh | **146 MB** | 13.65 GB, of it 6.08 GB the harness's train set |

- **In memory:** routing codes 85 MB, scan codes 201 MB, edges with distances 130 MB, the rest 73 MB.
- **After the switch:** the blocks are let go (0 of 4 053 left after two collections). What stays is what the rows index keeps.
- **Unflushed memtables add to the heap after dumps.** Each dump round writes its rows and values into the lsmkv memtables of the shard, which hold them until they flush to a segment.
  - At 1M the last round's rows took about 227 MB of heap until then.
  - A heap read right after a dump, or right after the switch, includes them. It is the store's memory, not the index's, and not a leak.

## Verified on this branch

- **Tests,** all passing apart from the one noted:
  - the package under `-race`: 199.6 s, 0 races;
  - the `TestPostingEdge_*` integration tests under `-race`, including a switch through a shard, a restart in rows with the same answers, inserts after it, and each named vector switched on its own;
  - the debug handler's tests;
  - `usecases/config` and the posting-edge config;
  - golangci-lint over the touched packages, and the goroutine linter.
- **A server run** (single node, `ram_blocks` by default):
  - **Import:** 100 000 vectors through REST batches of 500, at 691 a second.
  - **The switch** through the endpoint: 0.195 s.
    - Its final dump wrote 411 postings, 7.9 MB.
    - The turn took 0.19 ms, and 36 MB were released.
    - 0 of 100 queries gave other answers.
  - **A restart:** the index reopened in `rows_switched`, 0 of 100 queries gave other answers, and a second switch was refused.
  - **A SIGKILL at 60 000 of 100 000 on a second class.** The restart:
    - found the 60 000 acknowledged objects;
    - logged the torn write-ahead logs of three buckets (`lsm_recover_from_active_wal_corruption`), as a kill does;
    - loaded 57 569 lists from the dump and repaired 2 431 vectors in 0.44 s (`postingedge_dump_load`).
    - The import then went on to 100 000.
