# Fix 1 of the diagnosis: the store's reads out of the read lock (fixio)

Brief: `heal1m/diag/brief-fix-io.md`. Done: code, tests, binary, 30 000 smoke.
The 300 000 measure was not run.

- **Worktree / branch:** `pe-work/scratch/healfix`, `local/heal-fix`.
- **Commit:** `4004365d84` (local, not pushed), on top of `b2838fdb83`.
- **Binary:** `heal1m/diag/postingedge-fixio.test`; its `.src.txt` shows a
  clean tree at `4004365d84` with the usual harness overlay.
- **Logs:** `heal1m/diag/fixio/` holds `test-heal-race.log`,
  `test-package.log`, `lint.log` and `smoke.out`. The smoke results are in
  `heal1m/diag/q300k/smokefixio/`.

## Results

- **Tests:** the heal tests with `-race` pass (43.7 s), and so does the whole
  package with `-race` (196.5 s). No data race.
- **Smoke:** all three steps exit 0 (grow, points, coverage).
  - The prefetch hit rate is **99.95 %**: 1 979 105 hits and 935 misses, with
    0 unplanned and 0 unread.
  - The split of the wall time adds up to within 0.05 %.
  - The time spent reading rows under the read lock fell from about 94 s to
    0.06 s; that reading now happens outside the lock.
- **Lint:** `golangci-lint` reports 0 issues and `linter_go_routines.sh`
  exits 0.
- **Changes beyond the brief:** two fixes for hazards the design itself would
  have opened, plus one more hold per seed (see "Where I differed").

## Design as built

All paths below are relative to `adapters/repos/db/vector/postingedge/`.

### 1. A version per posting

- `growIndex.rowSeq []uint64` is at `grow.go:487`.
- `rowWritten(p)` (`grow_rows.go:437`) grows the slice on demand, filling it
  with zeros, and increments the entry.
- `rowVersion(p)` (`grow_rows.go:446`) returns 0 for a posting past the end
  of the slice.
- Every site that bumps the version is listed in the next section. Each one
  runs with the index held for writing.

### 2. Planning under the read lock

- **`healPre`** (`grow_heal_prefetch.go:63`) is one planned posting. It holds:
  - the posting `p`;
  - `what`: either members plus the row of edges (a load), members only (the
    seed of the votes), or the row of edges only (a row of the votes);
  - `seq = rowVersion(p)` and `size = g.size[p]`, both taken when the plan is
    made;
  - its own `diskPosting`, whose buffers are reused from block to block.
- **`b.planNext()`** (`grow_heal_prefetch.go:82`) chooses what to plan:
  - while the votes are being counted: the seed's row of members first, then
    the next `healLoadStep` rows of the votes, skipping postings already
    retired;
  - otherwise: the next `healLoadStep` postings to load.
- `planNext` first drops the previous plan and counts what was read and never
  used (`dropPlan`, `:125`).
- The block notes `withMembers = growMeta.RowsWithMembers` in `newBlock`,
  under the lock. Together with `b.words`, this means the unlocked read never
  touches `g.meta`.

### 3. Reading with no lock held

- **`b.prefetch(ctx)`** (`grow_heal_prefetch.go:140`) is called at
  `grow_heal_block.go:1816`, in `reading`, before every hold.
- `readPre` (`:172`) reads the store **through the lsmkv bucket directly**,
  not through the `growBucket` wrapper:
  - members: `readMembers(g.postings.Bucket, b.words, p, pre.size, dp)`
    (`grow.go:1816`). This is `fetchMembers` with the size passed in, and it
    re-reads with tombstones resolved when the count differs from the planned
    size.
  - edges: `g.getRowFree(p, withMembers)` (`grow_rows.go:411`), then
    `dp.decodeRow` (`grow_rows.go:502`).
- To share code with the locked path:
  - `fetchMembers` now calls `readMembers`;
  - `getRow` and `getRowFree` share `edgesRowOf`;
  - `joinRows` is now `decodeRow` followed by `mergeRow`.

  The behaviour of the search paths is unchanged.
- A read that fails is left for the next hold, which reads under the lock.
- The test hook `healConfig.afterPrefetch(ctx, b)` runs after the reads, with
  no lock held. It is at `grow_heal_rules.go`, next to `noPrefetch`.

### 4. Validating and using under the lock

- **`b.prefetched(p, what)`** (`grow_heal_prefetch.go:199`) returns the
  prefetched rows only if the version is unchanged and, when members were
  read, the size is unchanged too.
  - When the rows were written in between, it counts a miss.
  - When nothing was written but the read failed or did not run, it counts
    the posting as unread.
  - When nothing was planned for the posting, it counts it as unplanned.
  - In all three cases it returns nil, and the caller reads under the lock
    exactly as before.
- **`loadSome`** (`grow_heal_block.go:689`): on a hit, `g.mergeRow(p, dp)`
  lays what waits in memory (`g.pending[p]`) over the prefetched row, under
  the lock. The rest of the per-member work is the old code, unchanged
  (state, flags, deposits, `fromDisk`).
- **`voteSome`** (`grow_heal_votes.go:244` for the seed, `:297` for the rows):
  - The seed's members come from the prefetch.
  - The rows of the votes go through `b.voteTake(q, &pre.dp.row)`
    (`grow_heal_prefetch.go:236`). It overlays `g.pending[q]` and clones only
    the lists the votes want. That gives the same result as `readEdges`, with
    fewer allocations.
  - On a miss, a row is read with `readEdges` as before.
- The counters in `growHealStats` (`grow_heal.go:271`) are `PrefetchHits`,
  `PrefetchMisses`, `PrefetchUnread`, `PrefetchUnused`, `PrefetchUnplanned`,
  `PrefetchWasted` and `PrefetchTime`.
- **Switch:** `healConfig.noPrefetch` is off by default, so the prefetch is
  on in the healing mode. Setting it keeps the old path.
- `stale()` and the apply's checks are untouched.

### 5. Out of scope

`readSome` (the exact vectors and the distance rows) still runs under the
lock.

### 6. Where the first piece is planned

There is no short hold of its own. The first piece is planned in the hold
before it:

- **The pick hold** (`grow_heal_block.go:1784`, right after `pickAny`): the
  seed's members for a block of the votes, and the first loads for blocks of
  the centroids, blocks by demand, and completions that were already
  detected.
- **The compose hold** (`:1841`): the first loads of a block made from its
  votes.
- **The claim hold** (`:1889`): the first loads of a completion detected in
  this run.

### Timing

Two buckets are appended at the end of `healBucketNames`, so the existing
ones keep their places:

- `storeRowsFree` and `storeVoteRowsFree` hold the unlocked reads.
- `storeRows` and `storeVoteRows` now hold only the fallback reads under the
  lock.
- On a hit, the merge under the lock is counted in `computeHeld`.

### Where I differed from the brief, and why

1. **Reads go to `lsmkv.Bucket`, not `growBucket`.**
   - `growBucket.SetList`, `SetRawList` and `Get` read the journal's staged
     writes (`j.active()`, `j.rows`, `j.replaced`). That is memory a step
     changes under the write lock, so reading it with no lock is a data race.
   - Read straight from the bucket, a row is identical to the wrapped read
     whenever no step is running, which is the case at both holds.
   - A step that overlaps the read (its writes possibly half handed to the
     bucket) bumps the version, so its rows are never used.
2. **The index's close waits for a read in flight (`growIndex.freeMu` and
   `freeGone`, `grow.go:492`; `release`, `grow.go:1678`).**
   - Teardown holds `p.mu` for writing, but not the lock of the unlocked
     reads.
   - A caller that crosses blocks in line while waiting for the brake can be
     between two holds when `Shutdown` runs. lsmkv documents that unmapping a
     segment under a reader segfaults (`lifetimeLock`).
   - Now `release` takes `freeMu` for writing and sets `freeGone` before
     closing anything. The prefetch holds `freeMu` for reading around its
     reads and reads nothing once `freeGone` is set.
   - This is pinned by a red test (below).
3. **With prefetch on, the first vote hold ends after the seed's members.**
   - It cannot know which rows of the votes it will need before it has the
     members.
   - So it computes `voteRows` and returns not done, and the rows are
     prefetched before the next hold.
   - This costs one more hold per seed. The old path is unchanged.
4. **`voteSome` now marks the clock once per row instead of once per hold.**
   - This lets a hit's merge go to `computeHeld` and a fallback read to
     `storeVoteRows`.
   - That is at most 4 extra `time.Now` calls per hold, and none on an
     untimed run.
5. **Retiring a posting counts as a write.** `dropRow` bumps the version
   even when the rows are next to the members, where it writes nothing, and
   so does `growLists.retire`. Neither is needed for correctness, because the
   retired checks already cover it, but it keeps the rule "the rows of p
   changed, so the version changed".

## Every site that bumps the version

All of these run with the index held for writing:

- an insert's apply;
- a heal arrival;
- a heal block's apply step;
- a cleanup or merge step;
- the settle or budget row writes inside those steps;
- the base build.

| Site | Write |
|---|---|
| `grow.go:1069` | base build: the row of members of each posting (its row of edges goes through `writePosting` → `putRow`) |
| `grow.go:2517` | insert (`applyWrites`): `SetAdd` of the member |
| `grow.go:3126` | split: the row of members of each half (the halves' edge rows go through `writePosting` → `putRow`) |
| `grow_clean.go:674` | cleanup `forget`: `SetDeleteSingle` of the member |
| `grow_clean.go:818` | cleanup merge (`join`): `SetAdd` of the members into the target |
| `grow_heal.go:876` | heal arrival: `SetAdd` of the member |
| `grow_rows.go:458` | `putRow`, which covers `writeRow` (settle, budget, flush), `rewriteRow` (cleanup) and `growRows.writePosting` (base, split halves) |
| `grow_rows.go:483` | `dropRow` (`growRows.retire`: split and `retirePosting`) |
| `grow_edges.go:89` | `growLists.writePosting` |
| `grow_edges.go:123` | `growLists.add` |
| `grow_edges.go:138` | `growLists.replace` (one bump for its tombstone and its add) |
| `grow_edges.go:162` | `growLists.retire` |

I grepped every `diskKey(` and `growPostingKey(` write. The only other
writers to these buckets are the halo rows (`diskBlockHalo`, which the
healing does not read) and the journal replay at open (`g.hand`, before any
block exists).

`setPending` and `dropPending` do not bump. What waits in memory is read
under the lock at use time. `dropPending` only ever follows a `putRow` or
`dropRow`, both of which bump.

The healing requires consolidated rows (`openHeal` refuses otherwise), so the
`growLists` sites only keep the rule uniform.

## Why a change cannot slip through

Name the three moments:

- **H1** is the hold that plans; it notes `rowSeq[p]` and `size[p]`.
- **R** is the unlocked read, which comes after H1 in the worker's own
  goroutine.
- **H2** is the hold that uses the read; it compares `rowSeq[p]` and
  `size[p]` again.

Every write to p's rows runs, with its bump, inside one section **W** that
holds `p.mu` for writing. The `RWMutex` orders W either before H1, between H1
and H2, or after H2:

- **W ends before H1:** the bucket already held W's writes when H1 noted the
  version, and R reads them. This is consistent.
- **W lies between H1 and H2:** this includes any W that overlaps R, which
  might have seen a step half handed to the bucket. W's bump happens before
  H2's `RLock`, so H2 sees a different version. The posting is counted as a
  miss and its rows are read again under H2's lock, as before.
- **W comes after H2:** it is outside the piece. It is caught as it always
  was: by `stale()` at the next hold (`listSeq`, `retired`, `removedSeq`),
  and by `stale()` and `marked()` at the apply.

So when H2 accepts the prefetch, no write touched p's rows between H1 and H2.
The bucket held, throughout R, exactly the rows it holds at H2.

The store's own background work (memtable switches, compaction) changes the
layout but not the content a read resolves to. The members re-read resolves
tombstones, and `readMembers` enforces the planned size. The only content
compaction removes is the rows of retired postings (`skipKey`). A retire
bumps the version, and a retired posting is skipped or makes the block stale
anyway.

Everything in memory that the piece uses is read under H2: `g.pending[p]`
merged over the row, `holds`, `state`, `recents`, `postingOf`, `retired`. The
piece's result at H2 is therefore identical to what the fallback would
produce at H2.

From there, the block's checks are exactly today's. The apply sees no
different data than it would have with a locked read at H2, so nothing gets
past both checks:

- either the piece check fails and the fallback reads under the lock;
- or the data equals the locked read, and the apply's checks cover what
  happens after H2.

Closing the index is covered separately by `freeMu`.

## Tests

### New: `persistent_heal_prefetch_test.go`

**`TestPersistentHealPrefetchUsesOnlyWhatWasNotWritten`** (table-driven):

- Each block is crossed with real holds, and a check under every hold
  (`prefetchCheck`) compares what that hold took against what the index holds
  at that moment, inside the same hold. It checks:
  - the members, codes and edges of the postings loaded;
  - the voters of the seed;
  - the lists the votes took.
- The writes happen deterministically from the `afterPrefetch` hook, between
  the unlocked read and its use. The cases are:
  - **nothing written:** only hits, no misses;
  - **the row of edges of a posting it loads is rewritten** (`writeRow` in a
    step). The test asserts that the row read differs from the stored one and
    that nothing waits over it any more, so it is a real hazard. Result: a
    miss and a correct load.
  - **the same for a row of its votes**, picked so that a list the votes want
    is the one that waited. Result: a miss and correct votes.
  - **a vector arrives in a posting it loads:** a miss.
  - **a vector arrives in the seed of its votes:** a miss, and the voters
    include the new vector.
  - **a posting it loads is split:** the block is dropped and the rows read
    are counted unused.
  - **a posting it loads is retired by the cleanup:** the block is dropped.
  - **a posting of its votes is split:** it is skipped, its row is unused,
    and nothing is dropped.
- After each case, the index heals to the end with every hold checked, then
  passes `covered`, `healChecked`, `healed` and `exactLists`.
- I disabled the mechanism temporarily to check that these cases catch it
  (the code is restored and committed green):
  - **Version check off:** the four "written" cases fail with real
    wrong-data symptoms:
    - "the block loaded 128 members, the index holds 129";
    - the seed's voters miss the new vector;
    - `mergeRow`: "doc 901 … has no list of edges", so the block load fails;
    - "the votes took [] for doc 908 of posting 3, the index holds [546 …]".
  - **Only the `putRow` bump removed:** exactly the two row-of-edges cases
    fail.
  - The split and retire cases pass even with the version check off, because
    `stale()` drops the block as it did before.

**`TestPersistentHealPrefetchHealsTheSame`** (fallback equivalence):

- It heals with the prefetch on and with it off, from identical indexes (it
  asserts the views are equal before healing).
- It covers four forms: the votes with defaults; the votes with blocks of 2
  and one posting per seed (with completions); the centroids; and the
  worker's own searches.
- Both runs end with identical `healView`s (posting, edges, distances, bytes)
  and identical work: blocks, dropped blocks, postings loaded, rows and
  bytes, rows of votes, vote entries, exact distances, entries, settled
  vectors, lists written, completions, vectors read, distance rows.
- With the prefetch on there are no misses and no unused reads. With it off,
  every prefetch counter is zero.

**`TestPersistentHealPrefetchNextToTheClose`:**

- With a free read "in flight" (`freeMu` held for reading), `Shutdown` must
  not complete within 300 ms. After the read lets go, it completes, and a
  later prefetch reads nothing.
- **Red without the guard:** "the index closed under a read in flight".

**`healPrefetchCounted`** is an invariant helper used by these tests and the
timing tests:

- On: some hits, no unplanned, no unread, and member row reads plus vote
  rows equal hits + misses + unread + unplanned.
- Off: every counter is zero.

### Changed: `persistent_heal_timing_test.go`

- The workers test gains a third case, timed with the old path
  (`noPrefetch`), where the `*Free` buckets must be zero.
- In the timed case with the prefetch on, `storeRows` and `storeVoteRows` may
  be zero, since they only hold misses.
- The callers test now asserts that `storeRowsFree` and `storeVoteRowsFree`
  are positive.

### Runs

The gate was checked before every compile, test and lint.

| Run | Result | Log |
|---|---|---|
| `go test -race -count 1 -run Heal` on the final code | ok, 43.7 s, no race | `fixio/test-heal-race.log` |
| `go test -race -count 1 ./adapters/repos/db/vector/postingedge/` | ok, 196.5 s | `fixio/test-package.log` |

## Smoke

`QUALITY_N=30000 Q300K_TIMING=1 … quality300k.sh heal smokefixio`, results in
`q300k/smokefixio/`:

- **Exit statuses:** grow 0, **points 0, coverage 0**; the run ended with
  exit 0.
- **Prefetch:**

  | Counter | Value |
  |---|---|
  | Hits | 1 979 105 |
  | Misses | 935 |
  | Unread | 0 |
  | Unplanned | 0 |
  | Unused | 61 |
  | Wasted | 922 reads, 30.3 MB |
  | Prefetch time | 72.9 s (summed) |

  - The hit rate is **99.95 %**.
  - Member row reads (1 106 986) plus vote rows (873 054) equal 1 980 040,
    the same as the posting lookups.
  - The 935 misses are exactly the fallback stretches: 410 in `storeRows`
    and 525 in `storeVoteRows`.
- **The split adds up:**
  - 8 workers' wall is 862.44 s. The split is 862.05 s, which equals the sum
    of its buckets. The part not split is 0.40 s (0.05 %).
  - Row reads under the lock: `storeRows` 0.02 s and `storeVoteRows` 0.04 s.
  - Row reads with no lock: `storeRowsFree` 45.0 s (5.2 %) and
    `storeVoteRowsFree` 27.8 s (3.2 %).
  - For reference only: `smokef1` (the reverted short-holds fix) spent
    49.96 s in `storeRows` and 44.59 s in `storeVoteRows` under the lock.
  - `waitReadLock` is 4.9 s (0.6 % of the wall).
  - `computeHeld` is 40.2 s, which now includes the merges of the hits.
- **What is not comparable:** at 30 000 the workers are 80 % idle, so the
  smoke cannot show the lock wait that the 300 000 measure is for. It is one
  draw. Against the prototype's smoke (`smoke30k-h`, untimed) the numbers are
  in line, not a measure:

  | | smokefixio | smoke30k-h |
  |---|---|---|
  | ef at 0.95 (recall) | 10 (0.9654) | 10 (0.9662) |
  | ef at 0.99 | 28 | 29 |
  | Coverage recall, all | 0.7077 | 0.7048 |
  | Inserts a second | 188 | 174 |
  | CPU a vector | 10.37 ms | 11.19 ms |

## Lint

- `~/go/bin/golangci-lint run ./adapters/repos/db/vector/postingedge/...`
  reports 0 issues. The first run flagged one staticcheck QF1002 in the new
  test; it is fixed and the tests were re-run.
- `./tools/linter_go_routines.sh` exits 0.
- Log: `fixio/lint.log`.

## For the main session

- **The reader script needs updating.** `read300k.py`'s "store reads" group
  lists `storeRows`, `storeVoteRows`, `storeVectors`, `storeDists` and
  `storeRead`. It prints the two new buckets (`storeRowsFree`,
  `storeVoteRowsFree`) at the end of the table, but leaves them out of the
  group sums. They belong to "store reads". They are not lock waits and are
  not held under the lock.
- **Pre-existing bugs:** none found. The two hazards found are ones this
  design would have introduced:
  - **Closing the index under an unlocked read:** prevented, and pinned by a
    red test.
  - **The journal overlay read with no lock:** prevented by reading the lsmkv
    bucket directly. It has no dedicated test. The concurrent heal tests run
    green under `-race`, but they do not force a step to overlap a prefetch.
