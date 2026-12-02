# The prototype's work and wall time, instrumented: report

Brief: `heal1m/diag/brief-proto.md`. Tree `pe-work/scratch/healwt`, branch
`feat/posting-edge-heal`, local, **not pushed**. Three local commits on top of
`fdb1439b4a`:

- `88ec22de6a`: the counters, always on, and the split of the wall time
  behind `healConfig.timing` (off by default);
- `f125bce6e6`: **a test race I found and fixed** (section "A bug found");
- `2aa22b10cc`: the store-read bucket split into four kinds, and counts of
  what the completions read. I added this after the first smoke, which
  needed the split to read the store time.

Status:

- **Tests:** the heal tests pass under `-race` (`go test -race -count 1 -run
  'Heal' ./adapters/repos/db/vector/postingedge/`, 20.5 s).
- **Lint:** `golangci-lint` reports 0 issues; `linter_go_routines.sh` is
  clean. I ran the two one after the other.
- **Done after the gate freed at 14:30:** the vet of the next tree with the
  new harness master, a smoke of `sample(1)`, and the whole-package run; see
  the last sections.

## READ FIRST: three things for the main session

1. **The CPU profile cannot split the CPU on this Mac.**
   - **What it claims:** the smoke's CPU profile puts 64 s under `pread` in
     `readSome` and ~188 s of its 216 s of samples in syscalls and the libc
     calls of the scheduler (`syscall.rawsyscalln`, `pthread_cond_*`,
     `usleep`, ...).
   - **What the rusage says:** the **whole process had 22.7 s of system
     time**.
   - **What the timing says:** the workers spent **3.0 s of wall in all the
     exact-vector preads** (`storeVectors`, 627 k reads, 4.8 µs each), and a
     thread cannot burn more CPU than wall.
   - **Why:** the SIGPROF of the profiler lands on threads in the kernel far
     more often than their share.
   - **Consequence:** the flat CPU top and its cumulative shares are not a
     CPU split here. The wall split and the counters are. The reader now
     prints this check on every run ("a check of the CPU profile"); the
     block and mutex profiles are event-based and not affected.
   - **The alternative I added:** opt-in `DIAG_SAMPLE_AT=<s>` has macOS
     `sample(1)` take stacks of every thread; the reader prints its top of
     stack, waiting threads apart. It is smoked; see "Done after the gate
     freed".
   - **Earlier conclusions:** any earlier CPU-profile attribution made on
     this machine is suspect for the same reason.
2. **My mistake with the gate.**
   - **The cause:** `timed-check.sh` always exits 0, and I chained it with
     `&&`.
   - **What ran during the sibling's timed run** (`sim300k.sh`, marker
     "since 14:23", run started 14:23:56):
     - one manual re-run of `read300k.py`: seven single-threaded
       `go tool pprof` calls, about 14:24:00–14:24:15;
     - a stray 3-second run of `postingedge-diagheal.test -test.run
       '^TestPersistentHealBrakeHoldsTheBacklog$'` at **14:24:27–14:24:30**,
       several cores, which I launched to try `sample(1)`.
   - **What may be affected:** both fall in the first ~35 s of its run (its
     checkpoints a3 to a10). Please judge whether those checkpoints need a
     repeat.
   - **Since then:** I read the gate's output, not its exit code, and nothing
     else of mine ran until the gate was free.
   - **Before that:** every compile, test and lint of mine ran with the gate
     printing nothing. I checked each output again. My final smoke ran
     14:21:01–14:23:00, and the sibling's script waited for it
     (`sim300k-run.out`: "waiting for a busy machine").
3. **chain.sh's `clear_index` removes every directory under
   `/Volumes/v40bench/heal1m`**, a diag index included. Do not run the two at
   once.

## The switches

- `healConfig.timing` (`grow_heal_rules.go:212`) is off by default. Off,
  every clock is nil and each mark is a nil check.
- The harness sets it with `PE_HEAL_TIMING=1`
  (`heal1m/harness/postingedge/bench_heal1m_heal_test.go`), and the JSON's
  `heal` map then says `"timing": true`.
- The healing mode itself stays off by default (`PersistentConfig.blockHeal`
  is nil).
- The counters are always on. They are plain increments in the per-block
  stats that are already merged, plus one atomic for each wake, step and
  flush. None sits on a per-vector path of the searches or the inserts.
- Run-script options: `DIAG_N` (smoke size), `DIAG_SAMPLE_AT` and
  `DIAG_SAMPLE_SECONDS` (`sample(1)`, off by default), `DIAG_MARKER=1` (puts
  up `timed-session.lock` during the run, off by default because the brief
  named the binary so that timed-check does not see it), and
  `HEAL1M_HEAL_WORKERS` (passed on as chain.sh does).

## What I added, and where (at `2aa22b10cc`)

### The timing machinery: new file `grow_heal_timing.go`

**`healBucket` and `healBucketNames` (`:41`, `:93`): 17 buckets**

| Group | Bucket | What it covers |
|---|---|---|
| Idle | `idleWait` | The worker's select |
| Idle | `idleEmptyStep` | A step whose pick found nothing, whole |
| Lock waits | `waitReadLock` | `p.mu.RLock` of a read hold |
| Lock waits | `waitWriteMu`, `waitWriteLock` | `writeMu`, then `p.mu.Lock`, of a write hold |
| Lock waits | `waitFlushWriteMu` | `writeMu` in a Flush |
| Lock waits | `waitPickMu`, `waitStatsMu` | `pickMu`, `statsMu` |
| Store reads | `storeRows` | Member and edge rows of a load and their join; the seed's member row in the votes |
| Store reads | `storeVoteRows` | `readEdges` of the votes |
| Store reads | `storeVectors` | Exact-vector preads in `readSome`, and in a completion that detects |
| Store reads | `storeDists` | Distance rows in `readSome` |
| Compute | `computeHeld` | The rest of the read holds |
| Compute | `computeFree` | No lock held: rank, decide, the offers, the completion, the flush of the deposits, `done` |
| Writes | `writeStore` | `edgeStore.settle` rows, plus the journal's `endStep`: the record append and the hand-off to buckets and files |
| Writes | `writeRest` | The rest of the write hold |
| Writes | `flushSync` | A Flush with `writeMu` held: the staging WAL plus `g.sync()` |

`readSome` gets one mark per kind of read per hold, not one per vector.

**`healClock` (`:158`)**

- There is one clock per worker goroutine, and one per `admitHeal` call for
  the callers.
- `lap(b)` (`:176`) adds the time since the last mark to bucket `b`.
- `commit` (`:187`) adds what the clock measured to the atomic totals when
  the step ends.
- `commitAs` (`:202`) puts a step whose pick found nothing wholly into
  `idleEmptyStep`, and keeps that step's `p.mu` wait as
  `emptyStepLockWaitNs`.

**`healRunCounts` (`:234`), on `Persistent.healRun` (`persistent.go:174`).**
It counts wakes, ticks, wakes with nothing to cross, steps and empty steps,
and flushes and syncs by source (workers, callers, other).

**JSON (`healWorkerStats`, `:276`).** It goes into `growHealStats.Workers`
(`grow_heal.go:265`), filled by `Persistent.healStats`
(`persistent_heal.go:496`). With timing on it has `timing` with:

- `workers`;
- `workerWallNs`: workers × the time since they started;
- `unaccountedNs`;
- `byWorkers` and `byCallers`: `ns` and `n` by bucket name, and `totalNs`;
- `emptyStepLockWaitNs`.

### Wiring

**`persistent_maintenance.go:52`.** The timing is created when the index
opens, before any worker starts.

**`persistent_heal.go`**

- `:70` `healStepClocked`: marks around the on-check, the `read` hold (RLock
  wait, then the hold) and the `write` hold (`writeMu` wait, `p.mu` wait,
  then the hold). `healStep` is a wrapper with a nil clock, so the tests are
  unchanged.
- `:134` `healAllClocked` and `:164` `stepped`: a commit per step, with an
  empty step committed as idle; flushes are counted by source. `healAll` is
  a wrapper with source "other" and no clock, which leaves the Settle path
  untimed.
- `:221` workers: the select is lapped as `idleWait`, wakes and ticks are
  counted, and `wokeEmpty` counts a healAll that crossed no block.
- `:328` callers: the clock covers only the steps they cross themselves
  (`step`) and their flushes. Their brake wait is `BrakeWaitTime`, as
  before.

**`persistent.go:1559`, `flush(from, clock)`.** `Flush()` is now
`flush(healFlushOther, nil)`. It counts the call, and the sync when the
index was dirty, and on a clock it laps the `writeMu` wait and the sync.

**`grow_heal_block.go`**

- `:1755` `runClocked`; `run` is a wrapper, so the tests are unchanged.
- `:1707` `pickAny` and `:491` `pick` take the clock.
- `:668` `loadSome`, `:825` `readSome`, `:1338` `apply`, `:1393` `write`
  and `:1674` `done` are marked as above.
- `:264` `aborted()` replaces the three `BlocksAborted++`.
- `:237` `healReadFor` tags the exact-vector reads by purpose.

**`grow_heal_votes.go`.** `:152` `pickVotes` and `:333` `compose` lap
`pickMu` and `statsMu`; `:231` `voteSome` laps the seed's member row and the
vote rows.

**`grow_heal_complete.go`.** `:117` `pickCompletion` laps `pickMu`; `:195`
`detectSome` laps the exact read.

### The counters: `growHealStats`, `grow_heal.go:198`–`:265`, `add` extended

| Area | New counters (JSON) |
|---|---|
| Picks and aborts | `seedPicks`, `voteStale`, `voteGone`, `abortedSeedBlocks`, `abortedCompletions`, `abortedAtApply`, `completeNoneBadlyCovered`, `completeRequeued` |
| Loads | `seedPostingsLoaded`, `seedMembersLoaded`, `completeMembersLoaded` |
| Ranking | `seedRanked`, `seedRankedOfSeed`, `seedRankedApplied`, `completeRanked`, `candidatesKept`, `estimatorsMade`, `estimatorsReused` |
| Code distances | `completeCodeDistances` (the completions' share of `codeDistances`), `voteCentroidDistances` |
| Exact distances by where | `offerExactDistances`, `flushExactDistances`, `completeExactDistances` (they add up to `exactDistances`) |
| Store reads | `memberRowReads` and `edgeRowReads` (they add up to `rowReads`); `vectorReadsToRank`, `vectorReadsToOffer`, `vectorReadsToFlush`, `vectorReadsToDetect` (they add up to `vectorReads`); `completeVectorReads`, `completeDistReads`, `listsTaken` |
| Writes | `edgesWritten` |

Votes blocks are `healByCentroid`. `prepare` counted `DemandRecent` only for
the demand kinds; the seed kind now has `seedRanked`.

### Tests (`persistent_heal_timing_test.go`)

- **`TestPersistentHealTimingSplitsTheWorkers`, timed and untimed:**
  - the counters agree with one another;
  - every bucket has time and stretches;
  - the split adds up to workers × wall, short of each worker's open
    stretch: 5.8336 s of 5.8352 s;
  - untimed, there is no timing.
- **`TestPersistentHealTimingSplitsTheCallers`:** with nothing in the
  background, the callers get a split and the workers get none.

### Counters that existed before

| Area | Counters (JSON) |
|---|---|
| Blocks | `blocks`, `blocksAborted`, `centroidBlocks`, `completions` |
| Loads | `postingsLoaded`, `completePostingsLoaded` |
| Votes | `voteSeedsThatWaited` (VoteWaits), `voteRecounts`, `voteFirstHopEntries`, `voteSecondHopEntries` |
| Distances | `codeDistances`, `exactDistances`, `inverseExactReads`, `settleExactReads` |
| Store reads | `rowReads` (members and edges together), `vectorReads`, `distReads`, `voteRowReads`, `arrivalRowReads` |
| Writes | `listsWritten`, `marksWritten`, `blockPendingLog`, `blockRowWrites`, `blockJournal` |
| Settling | `settled`, `settledVectors`, the completion counts, `entered*` |
| Brake | `brakeWaits`, `brakeWaitNs`, `brakeBlocksCrossedByCallers`, `brakeB`, `brakeMostRecent` |
| Phase timers | `pickNs`, `loadNs`, `rankNs`, `offerNs`, `applyNs` (always on, summed over blocks) |

## The run (the main session runs it)

**Build.** It is done. Rebuild only if the tree changes, with the gate free:

    bash /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/build.sh

- It writes `heal1m/diag/postingedge-diagheal.test` with `-trimpath`, the
  harness laid over by `-overlay`, and nothing written into the tree.
- Provenance is in `postingedge-diagheal.test.src.txt`: commit `2aa22b10cc`,
  a clean tree, and the md5 of the five harness files.
- `timed-check.sh`'s pattern does not see this binary.

**Run.**

    bash /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/run300k.sh <label>

The script re-execs itself under `caffeinate -i -s`. It refuses to start, and
says why, if:

- the binary is missing;
- `timed-check.sh` prints anything;
- `diag/<label>/` already holds results;
- a `diag-*` index is left on `/Volumes/v40bench/heal1m`;
- less than 16 GiB is free.

It then waits until no process is over 150 % CPU, which is chain.sh's guard.
There is no 15-minute idle wait. The invocation, from the package
directory, with `<C>` = `heal1m/diag/<label>`:

    /usr/bin/time -l -o <C>/rusage.txt env PE_DATASET=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin \
      PE_DIR=/Volumes/v40bench/heal1m/diag-<label> PE_OUT=<C>/result.json PE_TRUTH=heal1m/truth-dbpedia-1000q.bin \
      PE_LABEL=diag-<label> PE_N=300000 PE_CALLERS=8 PE_CACHE=routing PE_EF=21 PE_PACE=50 PE_QUERIES=1000 \
      PE_QSTART=10000 PE_QBUDGET=8 PE_STRETCH=60 PE_MINFREE=3 PE_SETTLEMAX=3600 PE_HEAL=1 \
      PE_HEAL_WORKERS=${HEAL1M_HEAL_WORKERS:-} PE_HEAL_TIMING=1 \
      postingedge-diagheal.test -test.run '^TestHeal1MGrow$' -test.v -test.timeout 0 \
      -test.cpuprofile <C>/cpu.pprof -test.blockprofile <C>/block.pprof -test.blockprofilerate 100000 \
      -test.mutexprofile <C>/mutex.pprof -test.mutexprofilefraction 10

This is chain.sh's `ours` with heal=1, except for `PE_N` and
`PE_HEAL_TIMING`. There is no points step.

**Profile rates.**

- **Block, rate 100 000 ns.** Every blocking event of 100 µs or more is
  recorded. A shorter one is recorded with probability length/100 µs, and
  the runtime weighs those back up, so the profile is unbiased. The index
  locks wait in milliseconds and are always recorded. The many short waits
  of the searches and the store are sampled, not each unwound.
- **Mutex, fraction 10.** One contended unlock in ten is recorded.

**Collected around the run, in `<C>`:**

- `iostat.txt`: every 10 s, the epoch, KB/t, tps and MB/s of `disk0`. That
  is the physical store of `/Volumes/v40bench`'s APFS container, which the
  system shares.
- `ioreg-before.txt` and `ioreg-after.txt`.
- `rusage.txt`: `time -l`, including context switches.
- `ps.txt`: every 10 s, the epoch, %CPU, cumulative CPU time and RSS.
- `run.log`, `settings.txt`, `binary.src.txt`.

**After the run.** The index is removed by
`find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 -type d -name 'diag-*' -prune -exec rm -rf {} +`
(also on exit and on a signal). The reader then writes `<C>/report.txt` and
prints it.

**Smoke.** `DIAG_N=30000 bash run300k.sh <label>` is the same invocation at
30 000 vectors.

**Expected length.** About 2 min at 30 000 vectors. At 300 000, from the 1M
pace of ~265/s, about 20–25 min plus settling; not measured.

**Reader: `python3 -I -B heal1m/diag/read300k.py <C>`.** It prints:

- **the run:** inserts/s, settled, CPU from start to settled, cores, CPU per
  timed vector and per settled vector, rusage, cores from the deltas of the
  `ps` CPU time, iostat, ioreg;
- **the per-vector table:** every count divided by `settledVectors` and by
  the blocks applied, with bytes;
- **workers, brake, timers:** wakes, flushes and syncs by source; the brake;
  the always-on phase timers;
- **the wall split:** each bucket in seconds, as a share of workers × wall,
  with stretches and mean µs a stretch; the sum and what is not split; the
  groups (idle, lock waits, store reads, compute, writes); the workers busy
  on average; and the callers' split;
- **the profile check:** the CPU profile against the rusage;
- **`sample(1)`:** its top of stack, when the run took one;
- **pprof:** `go tool pprof -top -lines` top 10 for CPU, block (delay) and
  mutex (delay), as the brief asks. Three more views help read them: CPU top
  30 by cumulative function; block top 10 ignoring `selectgo`, `chanrecv`,
  `WaitGroup` and `Cond` waits (that idle time is already in the split); and
  mutex top 20 by cumulative function.

**The harness masters changed, additively.**

- `bench_heal1m_test.go` has a `report` hook in `heal1mHooksT`, called after
  the "settled" line; it is a no-op when the hook is nil (base and next).
- `bench_heal1m_heal_test.go` has `PE_HEAL_TIMING` and the report lines.

The diff against the masters as they were is in
`heal1m/diag/harness-masters.diff`. The vh1 binaries already built are not
affected.

## The smoke: `DIAG_N=30000 bash run300k.sh smoke30k-final` (binary `2aa22b10cc`)

The full output is in `heal1m/diag/smoke30k-final.out` and
`smoke30k-final/report.txt`. An earlier smoke, `smoke30k`, ran with
`88ec22de6a` and gave the same numbers within a few percent. This is
**illustration only: at 30 000 vectors the backlog cap B is 4**, so the
smoke does not represent 300k or 1M.

**The checks the brief asked for**

- **Profiles non-empty.** `cpu.pprof` is 73 KB, `block.pprof` 11 KB and
  `mutex.pprof` 31 KB.
- **The split adds up.** The workers' buckets sum to **938.4 s of 8 × 117.3 s
  = 938.7 s** (0.2 s not split).
- **Counters non-zero where expected.** They are, except:
  - `vectorReadsToDetect` is 0: the completions kept their vectors;
  - callers' crossings and `abortedCompletions` are 0, which is right with
    8 workers;
  - `abortedAtApply` is 0 with 12 blocks dropped.
- **The index was removed.** `/Volumes/v40bench/heal1m` was empty after the
  run.

**The run.**

- 172 inserts/s, settled 0.0 s after the last insert.
- **11.32 ms of CPU per timed vector, 1.95 cores.** Of it, 209.5 s user and
  22.7 s system.
- 1.29 M involuntary context switches; no disk reads (block input 0).

**Per settled vector (20 000 settled).**

| Measure | Per settled vector |
|---|---|
| Blocks applied | 3.07 (seed 2.88, completions 0.20) |
| Seeds picked | 9.26, of which 6.39 waited after counting their votes |
| Postings loaded | 45.9 |
| Members loaded | 11 214 |
| Ranked | 3.81 |
| Kept | 128 |
| Estimators made / reused | 1.0 / 3.0 |
| Code distances | 12 089 |
| Vote entries | 141 + 969 |
| Exact distances | 30.4 (offers 8.0, flush 16.0, completions 6.4) |
| Member rows | 55.2 (2.82 MB) |
| Edge rows | 45.9 (406 KB) |
| Exact vectors | 31.4 (193 KB; completions 6.4) |
| Distance rows | 92.3 |
| Lists taken | 110 |
| Vote rows | 43.3 (386 KB) |

**The workers.**

- 395 545 wakes, **365 835 of them with nothing to cross**.
- 205 048 steps worked, 396 481 empty.
- 31 333 worker flushes (22 339 synced) for 61 485 blocks.

**The wall split of the workers.**

| Group | Share | Detail |
|---|---|---|
| Idle | 80.9 % | |
| Lock waits | 1.9 % | |
| Store reads | 10.7 % | Rows 5.3 % (44.9 µs per posting load), vote rows 4.7 % (~51 µs a row), vectors 0.3 % (4.8 µs a read), dists 0.4 % |
| Compute | 4.5 % | Held 3.6 %, free 0.9 % |
| Writes | 1.9 % | `flushSync` 1.4 %, 408 µs a flush |

That leaves **1.52 workers busy on average**, and 10 % of their busy time
waiting for locks.

**Profiles.**

- **CPU:** see READ FIRST 1. The flat top is `syscall.rawsyscalln` 38 %,
  `pthread_cond_signal` 17 %, `usleep` 15 %, `pthread_cond_wait` 12 %.
- **Block, without the idle waits:** `sync.Mutex.Lock` 14.5 s,
  `RWMutex.RLock` 10.6 s, `RWMutex.Lock` 6.7 s. Callers in `AddBatch` and
  `admitHeal`.
- **Mutex:** 49.7 s in all. Half of it is under the workers' steps, 12.5 %
  of it under `compose`'s `pickMu`, and 20 % under `settleBase`.

## A bug found: a test race (fixed, `f125bce6e6`)

After my second change, the heal tests under `-race` failed once, in code I
had not touched.

- **The write.** `TestPersistentHealBrakeFailsWhileCallersWait` set
  `Persistent.failed` holding `p.mu` alone.
- **The protocol.** Every production write of `failed` holds both `writeMu`
  and `p.mu`; I checked each one: `persistent.go`
  880/1015/1220/1225/1307, `persistent_batches.go` 297,
  `persistent_clean.go` 83, `persistent_refresh.go` 86/101,
  `persistent_heal.go` 110. Readers hold one or the other. `AddBatch` →
  `admit` → `usable` reads it with `writeMu` alone.
- **The race.** A caller that started its next batch with no lock taken
  since the test's write raced with the test. It was flaky: once in the
  parallel heal run, never in 40 runs of the test alone.

What I did:

- **Reproduced it deterministically.**
  `TestPersistentHealFailedIndexTellsTheNextCaller` runs with nothing in the
  background and one caller ordered after the failure by the clock alone.
  With the helper holding `p.mu` alone, it is red under `-race` on the first
  run, with the same stack (`usable` in `admit`, `persistent.go:727`).
- **Fixed it.** The fixture's `failIndex` (`persistent_heal_brake_test.go:333`)
  takes `writeMu` and then `p.mu`, as the index's writes do, and the brake
  test uses it. Both tests passed 10 runs each, and the whole heal set passes
  under `-race`.
- **Checked for others.** No production code has such a write, and no other
  test writes `failed` or `closed` directly.

## Reading of the code against hypotheses a–f (reading, NOT measured)

The smoke numbers are B = 4 illustrations only.

**a) Exact distances, or vectors decoded from the store, where the
simulation used codes in RAM.**

- **The crossing is by code, but the codes come from the store.** Every
  block re-reads the member rows (codes) of its 16 postings from the LSM
  (`loadSome` → `fetchMembers` → `SetRawList`) and decodes them, ~230
  members × 25 words a posting. The 30k smoke loaded 2.8 MB of member rows
  per settled vector, and the row reads were half of the workers' busy wall.
- **Exact work per vector that settles:**
  - the flush reads ~16 exact vectors and 16 exact distances;
  - `decide` reads the vectors of the old lists that take an offer;
  - the by-code `rank` asks for a distance row of every old candidate of
    another posting a ranker keeps, up to 32 per ranker per block. Each is
    `distsOf` → `storedDists`, an LSM `Get` plus an allocation, where the
    simulation had these in RAM. The smoke took 110 lists and read 92
    distance rows per settled vector;
  - a completion reads, for each badly covered vector, the exact vector and
    the distance row of each of its 32 candidates.
- **The exact-vector preads themselves are cheap:** 4.8 µs each, 0.3 % of
  the workers' wall in the smoke. The CPU profile's "24–38 % in pread" is the
  artifact of READ FIRST 1.

**b) The prepared estimator.** It is kept from a recent vector's first
applied crossing (`keepEstimators`), passed in by `loadSome`, and reused by
the completions. It is made again only after a block is dropped before its
apply. The smoke made 1.0 and reused 3.0 per settled vector. **Probably not
a factor**: confirm on the 300k run with `estimatorsMade` against
`estimatorsReused`.

**c) Allocations and GC.**

- **Per block or per read:**
  - `readEdges` in the votes allocates a map, an ids slice and one clone of
    each member's list (~230) for every vote row;
  - `storedDists` allocates per distance row;
  - `healOld` takes two slices per list taken;
  - `dep.clone` runs per recent vector per block;
  - `flush` allocates per recent vector;
  - `decide` and `compose` allocate maps;
  - the LSM allocates ~48 KB per member row.
- **Per insert:** `arrive` allocates 6 KB for the vector.
- **The profile can't weigh it here** (READ FIRST 1). `sample(1)` or the
  GC's share in rusage over a run would.

**d) The write lock.**

- **What `apply` holds, and for how long.** It holds `writeMu` and then
  `p.mu` exclusively over:
  - `h.write`;
  - `edgeStore.settle`: `writeRow` reads the old row, re-encodes it and puts
    it back;
  - `endStep`: `json.Marshal(meta)`, the record, one `WriteAt`, and handing
    every entry to its bucket; it calls `g.sync()` if the journal passes 64
    MiB.
- **Everyone queues behind it.** Go's RWMutex is writer-preferring: a
  pending `Lock` blocks new `RLock`s, so every read hold and query waits
  behind each heal apply and each insert batch.
- **In the smoke this was small:** lock waits were 1.9 % of the workers'
  wall, and the write hold was 0.6 %. Watch `waitReadLock`, `waitWriteMu`,
  `waitWriteLock`, `writeStore` and `writeRest` at 300k.

**e) Store reads per block.**

- **The load is spread over very few healed vectors.** A seed block loads 16
  postings: member row, edge row and join each. Before that its votes read
  the seed's member row and one full `readEdges` row for each distinct
  posting of the old vectors in the voters' lists. With the backlog at ~1
  recent vector per 32 postings, a block crosses very few recent vectors.
  **Your reading holds in the code**, and the smoke agrees: 45.9 postings
  and 11 214 members loaded per settled vector, with 3.8 vectors ranked per
  block.
- **Threshold 0 costs at least two full blocks per seed.** A seed settles
  only after a block whose pairs put no entry.
- **Votes that wait waste their reads.** When `compose` finds a voted
  posting busy, the seed waits after all its vote rows were read, and the
  next plan counts the votes again. In the smoke, 6.4 of 9.3 seed picks per
  settled vector waited.

**f) Late wakes and idle helpers.**

- **Callers wake promptly.** They wait on the brake's `changed` channel,
  which `healed()` signals at once. The 100 ms poll is only the stall check.
- **The workers get a wake storm.** `wakeIfDue` fills `healWake`
  (capacity 8) after every batch apply, and the 1 s tick covers the rest. In
  the smoke, 92 % of the 396 k wakes found nothing.
- **Every healAll that did a block ends in a sync under `writeMu`.**
  `healAll` ends at the first empty pick: every seed is busy, or 8 seeds
  were each refused for a busy predicted posting. If it crossed any block it
  then calls `p.Flush()`, which is `writeMu` plus `g.sync()` (WAL of every
  bucket, centroid commit log, meta tmp+rename, far list, journal truncate).
  That blocks the insert batches. The smoke had one worker flush per 2
  blocks, at 408 µs each.
- **The brake caps the parallelism.** It ties the ingest rate to B divided
  by the latency of settling a seed. A seed's blocks run one after another
  (at least two, plus a completion), and each keeps 16 postings busy, so 8
  workers want ~128 free postings. Workers then sit idle with the brake at
  its cap. **This is a candidate explanation for "only 3.6 cores"**; at 30k
  the workers were 81 % idle.

## Done after the gate freed (14:30:23)

**The next tree vets with the new harness masters.** I ran `go vet -overlay
... -tags postingedgebench` in `nextwt`, mapping the four non-heal masters
over its untracked copies. Nothing was written there. Re-installing the
masters into base and next (`install-harness.sh postingedge <tree>`) is your
call: the vh1 binaries were built before the change.

**`DIAG_SAMPLE_AT` smoke.** I ran `DIAG_N=30000 DIAG_SAMPLE_AT=50
DIAG_SAMPLE_SECONDS=10 bash run300k.sh smoke30k-sample`. It exited 0, the
index was removed, the split summed to 928.7 s with 0.4 s not split, and
`sample.txt` is 1 MB. `sample(1)` resolves Go symbols.

- **Thread samples.** Of 102 k samples, 88 k are threads waiting in the
  kernel, which leaves ~1.4 threads running on average. That is consistent
  with ~1.95 cores less `sample`'s own slowdown.
- **The running leaves** are, in order:
  - **GC marking:** `tryDeferToSpanScan`, `scanObjectsSmall`,
    `spanInlineMarkBits`;
  - `memmove`;
  - **map hashing and assignment:** `memHashAES`, `mapassign_fast32`,
    `mapaccess2_*`. The votes' and blocks' maps are candidates; this is a
    reading, not attributed;
  - `fetchMembers`, `growBlock.decode` and `loadSome`;
  - the code-distance kernel, `weightedHammingAsm`;
  - **`__rename`, `__open` and `__fcntl`:** the meta tmp+rename of every
    sync, that is, of every worker flush;
  - `pread` is small, at 220 samples.
- **For hypothesis c:** this is a first real CPU view on this Mac. GC
  marking and map work are visible and preads are not, again at B = 4.
- **Cost of `sample`:** it suspends every thread at each sample, so use a
  short window on the 300k run if you want it. Something like
  `DIAG_SAMPLE_AT=600 DIAG_SAMPLE_SECONDS=20` lands mid-ingest by the
  estimate.

**The whole package:** see the last section.

## The whole package

`go test -count 1 -timeout 60m ./adapters/repos/db/vector/postingedge/` at
`2aa22b10cc` passed: `ok ... 70.205s`, run 14:33:11 to 14:34:27 with the gate
free. The log is `heal1m/diag/test-package.log`.

The heal tests with `-race` passed at the same commit; their log is
`heal1m/diag/test-heal-race.log`. Lint passed at the same commit. No Go
changed after these runs, only the run script and the reader.

## Files

| Kind | Files, in `heal1m/diag/` unless the path says otherwise |
|---|---|
| Scripts | `build.sh`, `run300k.sh`, `read300k.py`, `overlay.json` |
| Binary | `postingedge-diagheal.test` and its `.src.txt` (`2aa22b10cc`, clean tree) |
| Smokes | `smoke30k/` (binary `88ec22de6a`), `smoke30k-final/` and `smoke30k-sample/` (`2aa22b10cc`), with their `.out` files |
| Harness diff | `harness-masters.diff` |
| Harness masters | `heal1m/harness/postingedge/bench_heal1m_test.go`, `bench_heal1m_heal_test.go` |
| Tree | `pe-work/scratch/healwt`, branch `feat/posting-edge-heal`: `88ec22de6a`, `f125bce6e6`, `2aa22b10cc`, local, not pushed |
