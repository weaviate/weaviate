# The simulation's work per vector on the first 300 000 arrivals: report

Brief: `heal1m/diag/brief-sim.md`. Tree `pe-work/scratch/diag/src`, branch
`local/diag-insert`. I read code, added a few counters, built, and ran small
smokes only. **The measuring run was NOT run.** Its script is ready:
`heal1m/diag/sim300k.sh run`.

Paths below are relative to `/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch`
unless they are absolute.

## 1. The arrival order: the same 300 000 vectors in the same order

**The vectors and their order are the same in both.**

- **The harness** (`heal1m/harness/postingedge/bench_heal1m_test.go:889`):
  `order := nightOrder(train.rows)[:n]`, with doc id = row. `nightOrder`
  (`bench_night_grow_test.go:376`) is the identity over the 990 000 rows of
  `dbpedia-openai-1000k-angular.bin`, shuffled by
  `rand.New(rand.NewPCG(1, 1)).Shuffle`. With `PE_N=300000` the first 300 000
  are the rows `nightOrder(990000)[0:300000]`.
- **The simulation, part 4** (`bench_sim_time_test.go:997`):
  `r.arrivals = h.byPlace[0:]`, cut to `PE_TIME_MAX_ARRIVALS`. `byPlace[i]` is
  the doc id whose `place` is `i`. With `PE_DENSE=1`, which every 1M run of
  part 4 uses, `place[id] = id` (`bench_sim_test.go:192-201`). So the arrivals
  are doc ids 0, 1, 2, … of the dense index `/Volumes/v40bench/sim1m/index`.
- **Doc id `i` of that index is row `nightOrder[i]`.**
  - The dense grow (TestNightGrow with `PE_DENSE`) gives the `i`-th vector of
    `nightOrder` doc id `i`.
  - The simulation maps the dataset's neighbours, which are rows, to doc ids
    through `simOrder` (`bench_sim_demand_test.go:1905`). `simOrder` is the
    same code as `nightOrder`: identity, `PCG(1, 1)`, `Shuffle`.
  - With that mapping, today's index measures recall 0.9503 at ef 20 in every
    archived run, against all 990 000 rows (`require.Equal(trainRows,
    s.count)`). A wrong mapping would give a recall near 0.
- **So the first 300 000 in both are rows `nightOrder(990000)[0:300000]`, in
  that order.** In the simulation they are doc ids 0 to 299 999. No change
  is needed to make the simulation run the harness's prefix.

**What differs within that prefix** (it cannot be removed without a different
simulation):

- **The first 10 000.**
  - The harness builds them as the base, outside the clock: one caller,
    `settleBase`, 43 postings. They are never recent and never healed.
  - The simulation's part 4 starts from zero and heals them as recent
    vectors.
  - The least change for the table is a column that starts at 10 000. The
    run has a checkpoint at exactly 10 000 arrived (`PE_TIME_CHECKS=30`), and
    the reader prints a `… − a3` column: the work between 10 000 and 300 000,
    divided by the vectors settled in between. The prototype's divisor is
    290 000 settled. The smoke shows the first 10 000 cost about the same per
    vector as the next ones (0.41 against 0.34 ms).
- **The order within a round.**
  - The harness runs 8 callers with lots of 100 at once, and Flushes after
    every round of 800. Inside a round, the scheduler interleaves the 8 lots.
  - The simulation enters vectors one at a time, in order, at 9 058 a
    simulated second.
- **The pace.**
  - The harness's arrivals go as fast as the index takes them: about 265 a
    second with the brake.
  - The simulation's arrivals are due at a fixed rate on a clock of healing
    CPU / W. Only the brake holds them back.

## 2. The counters, per vector healed

### What the simulation already had (`simHealWork`, `bench_sim_heal_test.go:1429`; `simTimeCost`, `bench_sim_time_test.go:493`)

| table row | from | notes |
|---|---|---|
| blocks per recent | `work.blocks` / settled | settled = `waits.settled` at the checkpoint |
| postings per block | `work.postingsLoaded` / blocks | always 16.00 with G = 16 |
| (members per block) | `work.exactVectorsRead` / blocks | the name is misleading: it is every member of the block's postings, whose codes the block holds. It is not exact vectors read. |
| code comparisons | `codeDistances` (crossing) + `completionCodeDistances` | |
| vote endpoints | `voteUsedFirstHop{Recent,Old}Lists` + `voteUsedSecondHopEntries` | only the recounts that planned a block. The simulation recounts the votes of every open posting every round; the clock charges only the planning share. The all-recounts totals (`voteFirstHop…`, `voteSecondHopEntries`) are printed beside. |
| exact distances | `exactDistances` (in the blocks = the offers to old lists, `codeInverseReads`) + `codeSettleReads` (the deposits read at settling) + `completionExactDistances` | |
| store reads | postings loaded (blocks, completions); first-hop old lists of the votes; the votes' edge rows of postings (no cache / seed-pass cache / of them, loaded by the block anyway) | **Everything is read from the copy in RAM.** There are no byte counters: the reader derives bytes from sizes and marks them ≈ (codes 200 B + id 8 B a member; 6 144 B an exact vector; 16 × 4 B a list of ids; 16 × 8 B a list with distances). |
| bytes written | none | **The simulation writes nothing.** Lists, deposits and marks live in the copy in RAM. |
| edges applied | `entriesEntered` + `entriesOfTheSamePosting` (blocks: deposits and old lists together), `completionEntriesEntered` | the block count mixes deposits (RAM) with list entries |
| CPU per vector | `cost.healCpuSeconds` / settled | its parts are below |

**How the clock defines healing CPU** (`simTimeRun.account`,
`bench_sim_time_test.go:1240`; `simTimeCost.total`, :520): HealCPU =
`Cross + Complete + Settle + VotesUsed + Graph (+ OwnSearch = 0)`.

- **Cross:** process rusage, user + system, around `crossAll`. That is the
  blocks of a step, run in parallel on all 10 cores (`GOMAXPROCS`), whatever W
  is.
- **Complete:** the completions 16/1.
- **Settle:** the deposits read at settling (`flushPools`).
- **VotesUsed:** the vote recount's CPU × (first-hop lists of the recounts
  that planned a block / all the first-hop lists recounted).
- **Graph:** the centroid-graph searches for the completions' detection.
- **Not in the clock:**
  - the recounts that planned nothing (`votesAllCpuSeconds` − used);
  - the arrivals, with their provisional lists and notices
    (`arrivalCpuSeconds`, "the callers'");
  - planning and settle bookkeeping;
  - the measures.
- **The simulated clock** advances by HealCPU / W a step. W only scales the
  clock, and through it the rate at which arrivals come due.

### What I added (`PE_TIME_WORK_COUNTERS=1`, off by default; commit `5da345c440`)

- **The switch:** `simHealWorkCounters` in `bench_sim_counters_test.go:35`.
  With it off the counters stay zero and stay out of the JSON (`omitempty`).
- **`Crossers`**, the recent vectors that ranked in a block:
  `bench_sim_heal_test.go:1180`. This gives the row *recents crossed per
  block*.
- **`OldLists`**, the old candidates' lists an offer by code looked at
  (`accepts`): `bench_sim_code_test.go:150`.
- **`InverseEntered`**, the entries that went into old lists:
  `bench_sim_code_test.go:164`.
  - By construction it equals `codeInverseReads`: `accepts` and `offerAt`
    decide by the same rule and the same code distance.
- **`SettleEntered`**, the entries the deposits put into the lists at
  settling: `bench_sim_code_test.go:188`. `flushPool` now returns
  `(reads, entered)`.
  - It equals `codeSettleReads` in these runs. A recent vector's list is
    emptied with capacity 16 when it leaves its provisional list
    (`enter`, `bench_sim_heal_test.go:733`), so every deposit read enters.
  - An entry that replaces a list's worst counts as entered.
- **Work fields:** `recentVectorsCrossedSummedOverBlocks`,
  `oldListsLookedAtByCode`, `entriesIntoOldListsByCode`,
  `settleEntriesEntered` (`bench_sim_heal_test.go:1537-1540`).
- **Test:** `TestSimHealWorkCounters`, a copy made by hand with no index.
  - It checks the counts.
  - It checks that deposits, lists and entries are identical with the
    counters on and off.
- **They change nothing (checked):** `sim300k.sh pieces` runs
  `pieces:votes16` with the counters on over the 100k clone. Against
  TestSimHeal's form (i) in `heal/smoke-brake/pieces-heal-before.json` it
  gives *"igual en las 21 medidas comunes … las listas y las búsquedas"*.
- **Also:**
  - commit `93b8049c7a`: a tagged switch in `settleCrossed`. It was the only
    finding of `golangci-lint run --build-tags postingedgebench` on the
    package, a pre-existing staticcheck QF1002, and changes no behaviour;
  - lint now gives 0 issues, and `tools/linter_go_routines.sh` passes;
  - the no-index tests all pass (`heal1m/diag/sim300k-tests.log`).
  - Both commits are local on `local/diag-insert`, not pushed.

## 3. The archived runs at 300 000

**No archived run has a checkpoint at exactly 300 000.**

- **W = 4 with the brake** (`heal/1m/time-part4-brake-w4.json`, = the
  archive's `1m-brake/time-part4-brake-w4.json.gz`) has `a30` at **297 000**
  arrived, 296 873 settled, 127 recent.
- **The two W = 8 draws without the brake, estimator kept**
  (`heal/1m/time-part4-est.json` and `-est-w8b.json`, = the archive's
  `1m-est/…json.gz`) have checkpoints only at the instants. Their first is
  `t136:r2` at **879 921** arrived.
  - Their logs' progress lines, one a minute, give the healing CPU per vector
    arrived around 300 000, with a backlog of about 1:
    - draw 1: 0.331 ms at 258 846 and 0.352 at 371 251, **≈ 0.339 at
      300 000** by linear interpolation;
    - draw 2: 0.327 at 262 572 and 0.349 at 375 106, **≈ 0.334**.
  - There are no counters at 300 000 for these two.
  - The non-estimator W8 runs (`heal/1m/time-part4.json`) are not the
    prototype's form and are left out.

Per vector settled (`python3 -I -B heal1m/diag/sim300k.py <json> --at 297000`,
and `--log` for the W8 ones):

| | W4 brake, a30 (297 000) | W8 no brake d1, t136:r2 (879 921) | W8 no brake d2, t136:r2 |
|---|---:|---:|---:|
| blocks per recent | 4.65 | 4.22 | 4.22 |
| postings per block | 16.00 | 16.00 | 16.00 |
| members per block (codes) | 624 | 1 749 | 1 749 |
| recents crossed per block | not counted | not counted | not counted |
| code comparisons | 3 115 (3 057 crossing + 59 completions) | 7 211 | 7 204 |
| vote endpoints, recounts that planned a block | 1 080 (78 first hop + 1 003 second) | 872 | 871 |
| vote endpoints, every recount (not in the clock) | 4 742 | 888 | 880 |
| exact distances | 45.3 (14.5 offers + 16.0 settle + 14.9 completions) | 45.7 | 45.7 |
| postings loaded (blocks + completions) | 74.5 + 1.8 | 67.5 + 1.7 | 67.5 + 1.7 |
| member codes read, bytes ≈ | 604 kB | 1.53 MB | 1.53 MB |
| exact vectors read (+ estimators), bytes ≈ | 46.3, 285 kB | 46.6, 287 kB | 46.6, 287 kB |
| vote edges rows, no cache / seed cache | 39.4 / 13.7 | 32.2 / 12.3 | 32.2 / 12.3 |
| bytes written | 0 | 0 | 0 |
| entries in the blocks (deposits + old lists) | 59.2 | 48.1 | 48.0 |
| entries by completions | 0.78 | 0.67 | 0.67 |
| **healing CPU, ms** | **0.471** | **0.475** | **0.472** |
| crossing / completions / settle / votes used / graph | 0.255 / 0.025 / 0.013 / 0.133 / 0.046 | 0.327 / 0.029 / 0.009 / 0.064 / 0.045 | 0.324 / 0.029 / 0.009 / 0.064 / 0.046 |
| not in the clock: every vote recount / arrivals | 0.593 / 0.063 | — | — |
| CPU per vector arrived at ≈ 300 000 (progress lines) | — | 0.339 | 0.334 |

The new counters (recents crossed, old lists looked at, entries split into
lists vs deposits) exist only in runs made with `sim300k.test`.

## 4. The run for the table, its script and its smoke

**Script:** `heal1m/diag/sim300k.sh`. Its steps are `build`, `tests`,
`pieces`, `smoke`, `run` and `read`. Run `run` last: it re-execs itself
under `caffeinate -i -s`. The command for the main session:

```bash
bash /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/sim300k.sh run
# SIM300K_WAIT=1 waits for a timed measure that is on; SIM300K_IDLE=1 adds the 900 s idle wait
```

**What `run` does:**

- The gate (refused, or with `SIM300K_WAIT=1` it waits), and the 1.5-core
  busy guard of `chain.sh`.
- It puts up the marker, and takes it down only if the marker is still its
  own.
- It makes an APFS clone of `/Volumes/v40bench/sim1m/index` into
  `/Volumes/v40bench/sim1m/clonesim300k/index` and warms it with `cat`. It
  removes the clone after, with a literal-path `find … -exec rm -rf {} +`.
- The binary is `heal1m/diag/sim300k.test`, built `-trimpath` from
  `93b8049c7a`; its source is in `sim300k.test.src.txt`.
  `heal/time-brake.test` was not touched.
- The words are `zero:votes16:w8:recent:brake32`, as `part4-1m-brake` of
  `heal/time-brake.sh`: B = 129 here, `PE_TIME_ZERO_RATE=9058`, anchor 241,
  `PE_DENSE=1`, 1 000 queries.
- It adds:
  - `PE_TIME_MAX_ARRIVALS=300000`;
  - `PE_TIME_CHECKS=30`: a checkpoint every 10 000, so exactly 10 000 and
    300 000;
  - `PE_TIME_WORK_COUNTERS=1`;
  - `PE_TIME_AHEAD_CACHE` = a clone of the 1M cache in
    `heal1m/diag/ahead16-1m.bin`, so no run can rewrite `heal/`'s.
- **Readers:**
  - `heal/time.py --size 1M` → `heal1m/diag/sim300k.md`;
  - `heal1m/diag/sim300k.py --at 300000 --base 10000 --log …` →
    `heal1m/diag/sim300k-table.md`;
  - `time.py --touched` is printed. There is no automatic second run.
- **Columns:**
  - `a100` (300 000 arrived);
  - `settled` (300 000 settled, after the short drain);
  - each minus `a3` (the 10 000 of the prototype's base).
  - The prototype's run settles before it reads, so `settled − a3` is the
    closest like-for-like column.
- **Expected wall:** about 6 to 10 min. The smoke at 30 000 took 61 s with 3
  measures. The 300 000 run has 30 measures of about 3 to 15 s, plus about
  2 min of healing wall.

**The smoke** (`sim300k.sh smoke`: the same invocation with 30 000 arriving
and 3 checkpoints; final binary `93b8049c7a`, 14:18; output in
`heal1m/diag/smoke/sim300k-smoke.{json,log,md,out}` and
`-table.md`):

- `TestSimTime` PASS in 61 s. The ahead cache was read from the clone in
  34 ms; the clone was removed.
- The counters are non-zero, and the reader's consistency checks hold:
  recents crossed ≥ blocks, entries ≤ reads, old lists ≥ exact reads, and
  deposits ≥ 0.
- `settled − a33` (10 000 → 30 000, per vector settled):
  - blocks per recent 5.48; postings per block 16.00; members per block 114;
  - **recents crossed per block 1.00**;
  - code comparisons 601;
  - vote endpoints 1 339 (87 first hop + 1 252 second);
  - exact distances 40.5 (16.1 offers + 16.0 settle + 8.4 completions);
  - old lists looked at by code 171;
  - edges applied into lists 33.1 (16.1 old lists + 16.0 at settle + 1.0
    completions), and 40.6 into deposits;
  - **healing CPU 0.337 ms** (crossing 0.102, votes used 0.161, graph 0.048,
    completions 0.015, settle 0.007).
- The brake never engaged: the backlog stayed at 1, as in the W8 runs
  without the brake. I expect the same at 300 000. So the W = 8 brake run up
  to 300 000 should match the W8 no-brake draws (≈ 0.34 ms).

## 5. What the simulation does NOT do that the real index does

Mark these as not comparable in the table:

- **Postings and splits: the largest difference for the per-block rows.**
  - The simulation has today's final 1M layout from arrival 0: 4 107
    postings, centroids fixed, members appended, no split ever.
  - So at 300 000 a posting holds about 73 members. The block's members are
    ~1 160 at that point, and 624 averaged over the prefix.
  - The prototype starts from 43 postings (the 10 000 base) and splits at
    360. At 300 000 its backlog is ~38 = B ≈ ceil(live / 32), so it has
    about 1 200 live postings of about 250 members: ~4 000 members in a
    16-posting block, 3 to 6 times the simulation's.
  - The same B formula gives 129 in the simulation from the start, and ~2
    rising to ~38 in the prototype.
  - **Compare "members per block" (prototype: `seedMembersLoaded` / blocks),
    not only postings per block.**
- **Loads from the store:**
  - The simulation reads codes, ids, lists and distances from its copy in
    RAM, and exact vectors from an mmapped, warmed file.
  - The prototype fetches member rows, edge rows, joins, exact vectors and
    distance rows from lsmkv/files per block (`loadSome`/`readSome`).
  - The simulation has no distance rows: the list distances are in RAM.
  - It has no `vectorReadsToRank`: ranking reads codes only, and the
    crosser's own vector once for its kept estimator.
- **Journal, pending log, marks and row writes:** none. Bytes written = 0.
- **Locks:**
  - The simulation is one driver: plan (votes in parallel), `crossAll`
    (blocks in parallel on all 10 cores), then settle and completions on one
    thread. No `p.mu`, `writeMu` or `pickMu`, no concurrent inserts or
    searches, no aborted blocks.
  - The prototype's workers take `p.mu.RLock` to read and
    `writeMu` + `p.mu.Lock` to apply, against 8 callers and 50 queries a
    second.
- **Flush:** none. The harness Flushes every round of 800, and `healAll`
  Flushes when a worker runs dry.
- **Queries:** no traffic with the policy recent. The harness runs 50 q/s at
  ef 21 from 10 000 on.
- **The CPU's scope:**
  - The simulation's figure is healing CPU only, as defined in §2. The
    arrivals, the planning, the votes that planned nothing, and GC between
    phases are left out.
  - The user's 14 ms is the whole process: 3.6 cores × wall / vectors, with
    the inserts' searches, the queries, store, GC and flushes.
  - Compare it with the prototype's healing share from its wall split, not
    with its process total.
- **Votes:**
  - The simulation recounts every open posting each round and charges only
    the share that planned a block.
  - The prototype counts per pick, and has `VoteWaits` and aborts.
- **The ahead cache:** the 16 nearest postings of each arrival come from a
  cache, in no CPU. The prototype's insert has them from its assignment.
- **Order and pace within the prefix:** see §1 (the base, rounds of 800 by 8
  callers, a real pace against a simulated rate).

## Files

- Code (local, not pushed), in `/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/diag/src/adapters/repos/db/vector/postingedge/`:
  - `bench_sim_counters_test.go` (new);
  - `bench_sim_heal_test.go`;
  - `bench_sim_code_test.go`.
- Script: `/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/sim300k.sh`.
- Reader: `/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/sim300k.py`.
- Binary: `/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/sim300k.test`
  (+ `.src.txt`).
- Smoke and logs: `/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/smoke/`,
  `sim300k-{build,tests,lint}.log`.
