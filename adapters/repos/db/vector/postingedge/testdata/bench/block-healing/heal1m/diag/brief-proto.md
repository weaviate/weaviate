# Brief: instrument the block-healing prototype for a CPU and wall-time diagnosis

You write code, scripts and small smokes. You do NOT run the measuring runs: the
main session runs them one at a time. Report in English to the main session; it
reports to the user in Spanish.

## Why

At 1M, the prototype of healing by blocks (branch `feat/posting-edge-heal`,
worktree `/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/healwt`, local,
NOT pushed) ingests at ~265 inserts/s with 8 callers, against 661/s for today's
insert (base). The brake is at its cap all the time: the backlog of recent
vectors follows B = ceil(live postings / 32). So the healing sets the pace.
Yet the process uses only ~3.6 cores.

The user's rough figure is 3.6 cores × ~3 800 s / 990 000 vectors ≈ 14 ms of
CPU per vector. That is more than the base (9.7 ms with a search in every
insert) and ~10× the simulation (≤ 1 ms of healing CPU per vector). Two things
must be explained:

1. why the CPU per vector is so high;
2. why only 3.6 cores are busy with the brake at its cap.

## The user's hypotheses (each must be confirmed or ruled out with numbers)

- a) it crosses with exact distances, or decodes vectors from the store, where
  the simulation used codes in RAM;
- b) it does not reuse the prepared estimator;
- c) allocations and GC;
- d) the helpers serialize on the index's write lock when applying
  (`healStep`'s `write` takes `p.writeMu` and then `p.mu.Lock()`, exclusive:
  it also blocks every read hold and every search);
- e) store reads or writes per block (`loadSome` fetches 16 postings'
  members + lists + joins for each block; `readSome` reads exact vectors and
  distance rows);
- f) the brake or the queue wake late and leave helpers idle (callers poll
  every `healBrakePoll` = 100 ms; workers sleep on `healWake` or a 1 s tick;
  `healAll` breaks when a pick finds nothing; `pickVotes` aborts seeds whose
  voted postings are busy: `VoteWaits`).

My own reading so far, not verified: with the backlog held at ~1 recent per 32
postings, a votes block loads 16 postings (~230 members each) to cross very few
recent vectors, so the load cost is spread over very few healed vectors. Also,
`healAll` ends with a `p.Flush()` (it takes `writeMu`, then `g.sync()`) every
time a worker runs dry, which is often when the backlog is small. Check both.

## What to add (all OFF by default; the mode itself stays off by default)

### 1. Work counters per vector

Count them for the prototype, cumulatively, in `growHealStats`, so that a
reader can divide by the recent vectors healed:

- blocks per recent: blocks applied, aborted and by kind, against recents
  settled;
- postings per block (loaded);
- recent vectors crossed (ranked) per block. `prepare` counts `DemandRecent`
  only for blocks that are not of the centroids: check which kind a votes block
  is, and add a counter for every kind;
- comparisons by code: the crossing's code distances, plus the endpoints the
  votes count;
- exact distances: in the offer, the flush at settling, the completions;
- store reads, count and bytes, by kind: member rows, edge rows, exact vectors,
  distance rows, the votes' rows;
- bytes written, by kind: what exists already (lists, marks, pending log, rows,
  journal);
- edges applied: the entries the apply writes into lists.

Most of these exist (see `growHealStats` in `grow_heal.go`). Add only the
missing ones. If a counter costs anything on a hot path, put it behind the
switch.

### 2. Wall-time split of the helpers (behind a switch, e.g. `healConfig.timing`, env `PE_HEAL_TIMING=1` in the harness hook)

For every worker, and for callers that cross blocks themselves, sum wall time
into these buckets:

- **idle:** waiting for work: the `select` on `healWake`, the tick or ctx in
  `startHeal`; and a `healAll` whose pick found nothing;
- **lock waits, each named:** waiting for `p.mu.RLock` in `read`; for
  `p.writeMu` in `write`; for `p.mu.Lock` in `write`; for `writeMu` in `Flush`;
  for `pickMu` and any other mutex on the path that the mutex profile shows;
- **store reads:** the time inside the fetches and reads (`fetchMembers`,
  `fetchLists`, `joinLists`, `exact`, `distsOf`, the votes' row reads), apart
  from the rest of the read holds;
- **compute:** the rest of the read holds, plus `rank`, `decide`,
  `offerByCode`, `offer`, the completion and the flush of deposits, outside
  any lock;
- **writes:** inside `apply`/`write`, split as well as you can into the store
  and journal writes and the rest; and the `g.sync()` of `Flush`.

Use `time.Now`/`time.Since` once per phase, not per vector. Keep the totals
in atomics or in the per-block stats that are already merged. Report them in
the stats JSON and in the harness's final log lines, as seconds and as a share
of `workers × wall`.

Also count:

- the brake: callers' waits and their time (these exist);
- how many times a worker woke and found nothing;
- how many `Flush` calls came from the workers and the callers;
- `VoteWaits`.

### 3. The short run (script; the main session runs it)

Write `/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/run300k.sh <label>`.

- **What it runs:** the prototype binary through `TestHeal1MGrow`, exactly as
  `heal1m/chain.sh`'s `ours` does with heal=1, but with `PE_N=300000` and
  `PE_HEAL_TIMING=1`. It skips the points step. The index goes to
  `/Volumes/v40bench/heal1m/diag-<label>`; remove it after the run with a
  literal-path `find ... -exec rm -rf {} +`, never `rm` of a variable path.
- **Profiles:** `-test.cpuprofile`, `-test.blockprofile` with
  `-test.blockprofilerate` (pick a rate that does not distort; say which), and
  `-test.mutexprofile` with `-test.mutexprofilefraction`. Save them in
  `heal1m/diag/<label>/`. The arm64 frame-pointer fix (c0e54c57c3) is in the
  branch, so block and mutex profiling are safe.
- **Disk of the system:**
  - `iostat` of the disk that holds `/Volumes/v40bench`, every 10 s, for the
    length of the run;
  - `ioreg` written-bytes before and after, as `chain.sh` does;
  - the process's rusage;
  - `ps` CPU% of the process every 10 s.
- **Under `caffeinate -i -s`,** with the 1.5-core busy guard of `chain.sh`. Do
  NOT add the 15-minute idle wait: this run does not count for the verdict.
- **A reader** (`python3 -I -B`) that prints:
  - the per-vector table: counters divided by recents settled, and CPU per
    vector;
  - the wall-time split, with each bucket as a share;
  - the top 10 lines of CPU (`go tool pprof -top -lines`);
  - the top 10 lines of block and of mutex.

### 4. Smoke

Smoke the exact invocation at `PE_N=30000` once the gate is free. Check that:

- the profiles are non-empty;
- the split adds up to about `workers × wall`;
- the counters are non-zero where they should be.

Run the package's heal tests with `-race` for what you touched:
`go test -race -count 1 -run 'Heal' ./adapters/repos/db/vector/postingedge/`
from the worktree. Run the whole package once at the end, if the gate is free.

## Rules (hard)

- **Gate:** before EVERY compile, test or lint, run
  `bash /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-check.sh`.
  If it prints anything, do not compile: write code blind and wait. Right now a
  timed chain is running (until ~14:20). Never run two compiles or test runs at
  once.
- **Code rules:**
  - no bare `go` statement (use `enterrors.GoWrapper`);
  - no `fmt.Print*`;
  - no `binary.Read`;
  - no logrus `WithError`;
  - gofumpt.
- **Lint at the end, one after the other:** `~/go/bin/golangci-lint run ./adapters/repos/db/vector/postingedge/...`,
  then `./tools/linter_go_routines.sh`.
- **Files:**
  - `rm` only with literal paths;
  - Python as `python3 -I -B`;
  - pkill/pgrep patterns must not contain `hnsw+pq`;
  - never `git stash`.
- **Commits:**
  - commit locally on `feat/posting-edge-heal`, in English, with no attribution
    lines;
  - do NOT push;
  - harness files are untracked and installed from
    `heal1m/harness/postingedge/` by `heal1m/install-harness.sh`: edit the
    masters there and re-install.
- **Builds:** use `-trimpath`. Build the binary as
  `heal1m/diag/postingedge-diagheal.test`, a different name from the timed
  binaries, so `timed-check.sh` does not see it. Record its source commit next
  to it, as `install-harness`/`build.sh` do.
- **Do not touch:**
  - `/Volumes/v40bench/grow10m/index`, `smoke`, `v51smoke`, `hnsw10m` or
    `filter1m`;
  - `~/tmp`, `~/Documents/datasets` (read only);
  - the benchmarker checkout.
- **Bugs:** if you find a bug, write a red test and fix it, or pin it red and
  say so loudly (CLAUDE.md: no bug out of scope).

## Deliver

A report at `heal1m/diag/agent-report-proto.md` with:

- what you added, and where (file:line);
- which counters existed;
- the switch names;
- the exact command for the run;
- the smoke's output;
- anything you saw in the code that bears on hypotheses a–f, marked as reading,
  not measured.
