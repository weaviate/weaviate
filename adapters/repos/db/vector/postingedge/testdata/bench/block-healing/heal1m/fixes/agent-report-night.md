# Report: the harness and the chain for tonight's 1M runs

Brief: `heal1m/diag/brief-night.md`. Paths below are under
`/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/` unless absolute.
Nothing was launched for the night; the chain is ready to be launched by the
main session once it sets the binaries of steps 3 and 4.

## 0. What the main session must do before launching

1. **Write the two env files** the chain reads when steps 3 and 4 start (not
   at the launch): `heal1m/diag/night-proto.env` and
   `heal1m/diag/night-arm.env` (examples next to them:
   `night-proto.env.example`, `night-arm.env.example`). Lines `KEY=VALUE`
   (`export ` and one pair of quotes allowed, `#` comments):
   `Q300K_BIN` and `Q300K_TREE` required, `Q300K_TIMING` (default 1),
   `HEAL1M_HEAL_WORKERS` and any `PE_HEAL_*` (e.g. `PE_HEAL_APPLY_WINDOW`)
   passed to the three tests; any other key is logged and left out. Step 4
   runs with `PE_HEAL_COMPLETE=batch256` unless its file sets it. A file
   missing, or without the two keys, fails its step (logged) and the chain
   goes on. At the launch the chain only shows them.
   - **Every heal binary must be built with tonight's harness**
     (`bash heal1m/diag/buildfix.sh <tree> <name>`, after the final install
     of section 2.4): night1m.sh (line 132) refuses a binary without
     `PE_SNAPSHOT_AT` in it. `postingedge-fix2.test` predates it and is
     refused as it is; `postingedge-nightfix2.test` is the same tree
     (healfix2, 25f3657d69) built with it.
   - Step 4 needs a tree with `healConfig.setCompleteForm` (the arm,
     `local/heal-arm256`); a tree without it refuses
     `PE_HEAL_COMPLETE=batch256` at its first open: the step fails in seconds
     (smoke `fail-`, section 3.4). The arm's own tree (`healarm`,
     3a9e435546) has none of fixes 1-2 (90 inserts a second at 60 000 against
     174 for fix 2); a tree with the fixes AND the arm does not exist yet.
2. **Optionally** write an executable `heal1m/diag/night-pending.sh` (a short
   run that rewrites the env files). The chain runs it between HFresh and
   step 3, its output in `heal1m/diag/night/pending.log`, **with the chain's
   marker down** (quality300k.sh refuses under any marker: give it
   `DIAG_MARKER=1` to put up its own), and kills it at 23:30 if it still
   runs. The chain puts its marker back up after it.
3. **Disk: 30.1 GiB free on /Volumes/v40bench at 19:20** (all my smoke
   indexes removed; another agent's `q300k-smokefix4` there). Step 4 starts
   with F - 13.1 GiB and its room check needs 16: **with F under ~29 GiB at
   the launch, step 4 is refused** (logged, the chain goes on). Free space
   fell by ~2 GiB between 18:57 and 19:20 with no index of mine on the
   volume (builds, truths, other agents). Check `df` before 21:30; the Go
   build cache can be cleared between timed runs (standing OK of 28
   November) if room is needed. See section 5.
4. **Launch at 21:30** (the user's condition):

   ```
   nohup bash /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/night-1202.sh \
     > /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/night-1202.out 2>&1 &
   ```

   It refuses to start if timed-check.sh prints anything, if the base binary
   is missing or of an older harness, if HFresh's binary or a truth is
   missing, or if a result directory (`heal1m/diag/night/{base,heal,heal256,hfresh}`)
   or index (`/Volumes/v40bench/heal1m/night-*`) of tonight's labels exists.
   It runs its steps and exits 0 with the marker down (last line: "the
   measured chain is over").
5. **Then launch the 10M count yourself**, once the chain has exited:

   ```
   caffeinate -i bash /Users/abdel/Documents/Projects/hnsw+pq/pe-work/runaway/night-10m.sh \
     >> /Users/abdel/Documents/Projects/hnsw+pq/pe-work/runaway/night-10m-1202.out 2>&1
   ```

   It waits while any marker is up, resumes where it stopped (ef 24 done, a
   9 s resume pass; ef 160 at 5 242 880 of 10 000 000), and nothing stops it
   at 09:30 any more.

## 1. What I built

### 1.1 Snapshots in TestHeal1MGrow (`heal1m/harness/postingedge/bench_heal1m_test.go`, master)

`PE_SNAPSHOT_AT=300000,600000` (doc at :93). Off unless set: without it the
test behaves as before (the only always-on change is an uncontended mutex
around each query of the ingest and the sample's seconds read after the
backlog, not at the tick).

- **Parse** (`heal1mSnapshotsAt`, :236): ascending totals, each under the
  vectors that go in; a `<PE_DIR>-snap<N>` already there is refused at the
  start (:1049).
- **Exact prefix** (:1381): the round that would pass a total ends at it (4
  callers instead of 8 for that one round at 300 000 and 600 000, since
  10 000 + 800·k never hits them), as the last round of a `PE_N=300000` run
  does. So the clone holds exactly 300 000 vectors: TestHeal1MCoverage
  requires `tr.Prefix == g.meta.Live`, and the sample of the truth depends on
  the prefix, so this is also what makes the 300 000 snapshot comparable with
  `cov300000-truth.bin` and the q300k runs.
- **The pause** (`snapshot`, :1253), called after the round's Flush and
  arrivals, with the callers at their barrier (:1435):
  1. the queries pause: the query goroutine runs each query under `qpause`
     (:1133, :1157), which the snapshot holds; after a pause the pacer
     restarts, so the instants of the pause are not counted as skipped;
     the sampler skips (:1211);
  2. how the harness tells the trees apart, as today: `heal1mHealing(p)`
     (the hook's `stats`, `on`); a healing index is waited for until no
     recent vector is left, as the settled check does (with `PE_SETTLEMAX`);
     the base waits for nothing;
  3. the arrival postings as they stand (`arrivals[:N]`, never changed after
     their round) are written to `<PE_ARRIVAL_POSTINGS>` with `-snap<N>`
     before the extension (:1297);
  4. the cycles of the store stop (`<-m.Stop(ctx)` on its managers, :1301,
     restarted with `m.Start()` when the pause ends, :1305): compactions and
     memtable flushes write files of their own;
  5. `p.Flush()`, then `p.writeMu.Lock()`; if `p.dirty` (something was
     written after the flush) unlock and flush again (:1317); with writeMu
     held nobody writes; the heal counts of what waits (`healAtClone`) and
     the completion marks (`PE_HEAL_MARKS`, written with `-snap<N>`) are read
     with mu for reading, then `p.mu.Lock()` (:1332) and
     `cp -c -R <PE_DIR> <PE_DIR>-snap<N>` (:1334); writeMu then mu is the
     order an insert takes them;
  6. `<PE_DIR>-snap<N>.json` (next to the snapshot) and `result.json`
     ("snapshots") record: the files of arrivals and marks, the pause's wall
     and its split (to settle / flushes and clone / cp), the recent vectors
     at the barrier and the blocks to settle (the count `blocks` of the
     heal counts, read through JSON so the file builds in every tree), the
     flush tries, what the healing had waiting at the clone, the pause's CPU
     (and of its drain), its bytes, and the free disk after.
- **Clocks** (:1454, :1506, :1529): the pauses are subtracted from
  `insertSeconds` (so from inserts a second), from `settledSeconds`, from
  `cpuMsPerVector` and `cpuMsPerVectorToLastInsert`, and from the samples'
  seconds; `insertWallSeconds` / `settledWallSeconds` / `pausedSeconds` keep
  the raw values. The bytes a vector are NOT corrected: what a pause writes
  is mostly, by all signs, the writeback of earlier writes that the clone
  forces early (75.8 MB at the heal smoke's 40 000 snapshot for 9 blocks,
  0.1 MB at the 20 000 one with none: my reading, not measured apart);
  subtracting it would undercount.
- Build check: vet passes over today's base (reach/src) and healfix2, healarm
  (buildfix.sh vets).

### 1.2 Coverage by tenth of arrival (`bench_heal1m_covscore_test.go`, master and sim)

- `edgeCovGroup` (:157) now takes `(flags, tenth)`; the groups `tenth 1` to
  `tenth 10` (:166, `edgeCovTenthGroups` :190) are the sampled vectors by
  `edgeCovTenth(place, prefix) = min(9, place·10/prefix)` (:204), applied in
  `edgeCovScore` (:646). `tenth 10` is the same places as `last 10 %` when
  the prefix is a multiple of 10 (tested).
- Tests: `TestEdgeCovScore` asserts the tenths of its hand-made truth (:928:
  places 5, 50 absent, 70, 95; the ten hold every sampled vector once; tenth
  10 equals last 10 %), `TestEdgeCovTenth` (:956) the bounds at 300 000,
  600 000 and 990 000 and the match with `edgeCovLast10`. All `TestEdgeCov*`
  pass (base tree via overlay).
- Copied verbatim to the simulation tree and committed on
  `local/diag-insert`: **1b5d33d438** (not pushed). `buildcov.sh sim` passed
  the byte-for-byte check and rebuilt `heal1m/diag/simcov300k.test` (scoring
  md5 838916cb...).
- The flags (and so `cov300k.py`'s decoding) are unchanged; `cov300k.py`
  shows the tenths among "the other groups" and in tables 2a-2c by itself.

### 1.3 Reader `heal1m/diag/cov1m.py`

`python3 -I -B cov1m.py night/<label>` prints one index at its three
prefixes side by side; `cov1m.py night/<base> night/<proto>` the two side by
side at each prefix. Sections: the run (inserts a second, CPU a vector, the
pauses and what waited at each clone), the quality at each prefix (ef and
loads at 0.95 and 0.99), edge recall, reach, recall against the other
postings, mean edges, by group and tenth, the group sizes, and the facts.
The chain writes `night/cov-base-heal.txt`, `cov-base-heal256.txt`,
`cov-heal-heal256.txt` and `night/fixmetrics.txt` at the end of step 4.

### 1.4 `heal1m/diag/night1m.sh <base|heal> <label>`

From quality300k.sh. Grow at the full count (`NIGHT_N`, default 0 = the
990 000 rows) with `PE_SNAPSHOT_AT` (`NIGHT_SNAPSHOT_AT`, default
300000,600000), the arrival postings, the marks (heal), the ps sampler
(ps.txt), ioreg before/after; `NIGHT_TIMING=1` = `PE_HEAL_TIMING`;
`PE_HEAL_COMPLETE`, `PE_HEAL_APPLY_WINDOW`, `HEAL1M_HEAL_WORKERS` passed
through to the three tests (and unset for base); `NIGHT_BIN`/`NIGHT_TREE` as
`Q300K_BIN`/`Q300K_TREE` (base default `postingedge-nightbase.test` on
reach/src; heal default `postingedge-fix2.test` on healfix2). Then for
snap300000, snap600000 and the final index, in that order (`prefix()`,
:265): points on a clone `-pts` (`PE_OUT` = the snapshot's JSON copied to
`snap<N>/result.json`; the final's into `result.json`), coverage on a clone
`-cov` with `cov<N>-truth.bin` and that snapshot's arrivals and marks; each
clone removed after use, each snapshot removed once read; the final index
**kept** in `/Volumes/v40bench/heal1m/night-<label>`. Removals are
`find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 \( -name <exact> -o ... \) -prune -exec rm -rf {} +`
with the exact names the run makes (`rmnames`, :176); the trap removes
snapshots and clones, never the index. Gates (:110-:170): timed-check empty
(only the chain's marker tolerated with `NIGHT_IN_CHAIN=1`), no other
quality300k/simcov300k/run300k/night1m script, binary has the snapshots,
truths present, results dir empty, no leftover name, 16 GiB free before the
grow; **4 GiB before each points/coverage** (they write only what the open
of a clone recovers: see section 5 for why 16 there would refuse step 4's
points); then the 1.5-core wait. `NIGHT_MARKER=1` for a standalone timed run.
Results: `heal1m/diag/night/<label>/` (and `snap<N>/`), with `disk.txt`.

### 1.5 The chain `heal1m/diag/night-1202.sh` (as changed for the user's conditions of 18:25 and 18:30)

Under `caffeinate -i -s`. Checks what the steps need from the start (base
binary and its harness, HFresh's binary, truths, results, indexes,
timed-check) and shows the env files and the pending script as they are;
puts up the marker (`upmarker`, :170/:191); starts the 07:30 watchdog
(:213); waits for an idle machine at most 15 minutes (:241); then the steps,
each through `step` (:256): in the background (pid in
`night/.step-<pid>.pid`, so the hard stop can reach it), with an optional
limit at which it is killed (its own watcher), never started after the hard
stop, and whatever it returns the chain goes on, a failure logged with its
exit status and the last 25 lines of its log.

1. `night1m.sh base base` (:342);
2. HFresh with chain.sh's invocation into
   `/Volumes/v40bench/heal1m/night-hfresh`, removed by a literal find after
   the step whatever became of it (:374);
3. p: `night-pending.sh` if executable (:379): marker down, run as a step
   with its output in `night/pending.log` and the limit 23:30 (not run at
   all if the chain gets there after 23:30, or after midnight), the tail of
   its log, marker up again (a marker or timed binary of somebody else then
   is logged);
4. 3: `heal heal night-proto.env` (:407): `heal()` (:296) reads the file
   now, logs it, the binary's `.src.txt` head, the tree, the timing, the
   completion form and what it passes, and runs `night1m.sh heal heal`;
5. 4: the same as `heal256` from `night-arm.env` with batch256 by default
   (:411).

Then the marker down (:415), the readers (`night/cov-base-heal.txt`,
`cov-base-heal256.txt`, `cov-heal-heal256.txt`, `fixmetrics.txt`), the last
line of each step's run.log, and exit 0. No 10M count.

`NIGHT_SMOKE=1`: steps at 60 000 with snapshots at 20 000 and 40 000, labels
`<NIGHT_SMOKE_PREFIX>*` (default `smoke-`), no marker, no idle wait, no hard
stop unless `NIGHT_STOP_IN=<seconds>`, the env files and the pending script
from `NIGHT_PROTO_ENV`, `NIGHT_ARM_ENV`, `NIGHT_PENDING`, the pending limit
`NIGHT_PENDING_IN` seconds after it starts.

### 1.6 Truths and binaries

- `heal1m/diag/cov20000-truth.bin`, `cov40000-truth.bin`,
  `cov60000-truth.bin` (smokes): `SIMCOV_N=<n> bash heal1m/diag/simcov300k.sh truth`,
  10-14 s each.
- `cov600000-truth.bin` (18:56, 2 min 15 s: 10 000 sampled + 39 far
  candidates not sampled, 41 far by the rule) and `cov990000-truth.bin`
  (19:00, 3 min 29 s: 64 + 63), same command. **The 1M
  truth is `cov990000`**, not `cov1000000`: the index of "1M" holds the
  990 000 rows of dbpedia and TestSimCoverageTruth refuses a prefix over the
  rows; TestHeal1MCoverage requires the prefix to equal the vectors in.
- The query truth at 600 000 needs nothing new: TestHeal1MPoints takes the
  10 nearest of each query among the first `present` places from
  `truth-dbpedia-1000q.bin`, which covers all 990 000 places
  (truth.log), exactly as it does at 300 000.
- `heal1m/diag/buildnight.sh` builds `postingedge-nightbase.test` (reach/src,
  no product change, overlay only; `postingedge-covbase.test` left as it
  was). `postingedge-nightfix2.test` (healfix2) and
  `postingedge-nightarm.test` (healarm) by `buildfix.sh`. Each has
  `.src.txt` with the md5 of every harness file.

## 2. The exact commands

Every compile, test and brute force below ran behind my gate
(`<scratchpad>/wip/ngate.sh`: timed-check.sh empty, no
quality300k/simcov300k/run300k/night1m script, no process whose program is
`go` (not `go run`), the compiler, the linker, vet or a go-build test
binary), three free checks 5 s apart (`nwhenfree.sh`).

```
# the masters (edited in a copy, vetted over reach/src and healfix2, installed by cp + mv)
bash heal1m/diag/buildcov.sh sim                         # sim copy check + simcov300k.test
bash heal1m/diag/buildnight.sh                           # postingedge-nightbase.test
bash heal1m/diag/buildfix.sh <S>/healfix2 nightfix2     # postingedge-nightfix2.test
bash heal1m/diag/buildfix.sh <S>/healarm nightarm       # postingedge-nightarm.test
# the truths
for n in 20000 40000 60000 600000 990000; do SIMCOV_N=$n bash heal1m/diag/simcov300k.sh truth; done
# night1m.sh smokes
NIGHT_N=60000 NIGHT_SNAPSHOT_AT=20000,40000 bash heal1m/diag/night1m.sh base smk-base
NIGHT_N=60000 NIGHT_SNAPSHOT_AT=20000,40000 NIGHT_BIN=heal1m/diag/postingedge-nightfix2.test \
  NIGHT_TREE=<S>/healfix2 NIGHT_TIMING=1 bash heal1m/diag/night1m.sh heal smk-heal
# the chain's first smoke (18:01-18:18, the chain as first written: binaries in variables)
NIGHT_SMOKE=1 NIGHT_HEAL_BIN=... NIGHT_HEAL256_BIN=... bash heal1m/diag/night-1202.sh > heal1m/diag/night-1202-smoke.out 2>&1
# the final install (bytes a vector left in), the rebuild, and the chain's smokes of the final version
#   (<SP> = the scratchpad, <SP>/wip/smk holds the env files and the pending script of the smokes)
bash heal1m/diag/buildnight.sh; bash heal1m/diag/buildfix.sh <S>/healfix2 nightfix2; bash heal1m/diag/buildfix.sh <S>/healarm nightarm
NIGHT_SMOKE=1 NIGHT_SMOKE_PREFIX=fail- NIGHT_PROTO_ENV=<SP>/wip/smk/none.env NIGHT_ARM_ENV=<SP>/wip/smk/arm-fail.env \
  bash heal1m/diag/night-1202.sh > heal1m/diag/night-1202-smoke-fail.out 2>&1
NIGHT_SMOKE=1 NIGHT_SMOKE_PREFIX=stop- NIGHT_STOP_IN=45 NIGHT_PROTO_ENV=<SP>/wip/smk/arm-fail.env NIGHT_ARM_ENV=<SP>/wip/smk/arm-fail.env \
  bash heal1m/diag/night-1202.sh > heal1m/diag/night-1202-smoke-stop.out 2>&1
NIGHT_SMOKE=1 NIGHT_SMOKE_PREFIX=smoke2- NIGHT_PROTO_ENV=<SP>/wip/smk/proto.env NIGHT_ARM_ENV=<SP>/wip/smk/arm.env \
  NIGHT_PENDING=<SP>/wip/smk/pending.sh NIGHT_PENDING_IN=20 bash heal1m/diag/night-1202.sh > heal1m/diag/night-1202-smoke2.out 2>&1
# readers
python3 -I -B heal1m/diag/cov1m.py heal1m/diag/night/<label> [heal1m/diag/night/<label2>]
python3 -I -B heal1m/diag/fixmetrics.py heal1m/diag/night/<label> ...
# tonight
nohup bash heal1m/diag/night-1202.sh > heal1m/diag/night-1202.out 2>&1 &
```

### 2.4 The final install

The masters were installed twice: at 17:44 (snapshots with the bytes a
vector corrected for the pauses) and at 19:02, after the heal smokes showed
that a pause's bytes are mostly writeback forced early by the clone (75.8 MB
for 9 blocks), with the bytes a vector left as measured. Final md5s:
`bench_heal1m_test.go` **9b47f4265e5bce7fda76d1de0465fdaa**,
`bench_heal1m_covscore_test.go` **838916cbe005876cc9e3bf2272497326**
(sim commit 1b5d33d438). `postingedge-nightbase.test`,
`postingedge-nightfix2.test` and `postingedge-nightarm.test` were rebuilt at
19:02 with them (their `.src.txt` say so); the first smokes (3.1-3.3) ran the
17:47 builds, the chain's last three smokes (3.4) the 19:02 ones. Any binary
built by buildfix.sh from 19:02 on has the final harness.

## 3. The smokes

All passed (exit 0 at every step). Outputs: `heal1m/diag/night-smk-base.out`,
`night-smk-heal.out`, `night-1202-smoke.out`; results in
`heal1m/diag/night/{smk-base,smk-heal,smoke-base,smoke-hfresh,smoke-heal,smoke-heal256}`;
tables `night/smk-cov-base-heal.txt`, `night/smoke-cov-base-heal.txt`,
`smoke-cov-base-heal256.txt`, `smoke-cov-heal-heal256.txt`,
`smoke-fixmetrics.txt`.

### 3.1 Summary (60 000 vectors; quality "ef loads" at 0.95 / 0.99; coverage "all / tenth 1 / tenth 10" edge recall)

| run | ins/s | CPU ms/vec | paused s | 20 000 | 40 000 | 60 000 | cov 20 000 | cov 40 000 | cov 60 000 |
|---|---|---|---|---|---|---|---|---|---|
| smk-base (night1m.sh alone) | 767 | 7.54 | 0.19 | ef 10 7.82 / ef 26 12.49 | ef 10 8.47 / ef 31 14.88 | ef 10 9.13 / ef 41 19.12 | 0.7095 / 0.6605 / 0.8126 | 0.6919 / 0.6164 / 0.8183 | 0.6949 / 0.5974 / 0.8337 |
| smk-heal (alone, fix 2) | 185 | 14.08 | 0.22 | ef 10 7.91 / ef 25 12.37 | ef 10 8.58 / ef 34 16.05 | ef 10 9.00 / ef 48 20.75 | 0.7220 / 0.7072 / 0.7326 | 0.7046 / 0.6760 / 0.7167 | 0.7010 / 0.6711 / 0.7208 |
| smoke-base (chain step 1) | 794 | 7.44 | 0.18 | ef 10 7.71 / ef 27 12.62 | ef 10 8.62 / ef 34 15.84 | ef 10 8.91 / ef 46 20.07 | 0.7084 / 0.6579 / 0.8131 | 0.6891 / 0.6181 / 0.8212 | 0.6935 / 0.5971 / 0.8274 |
| smoke-heal (step 3, fix 2) | 174 | 13.83 | 0.22 | ef 10 7.75 / ef 24 11.81 | ef 10 8.46 / ef 34 15.99 | ef 10 9.00 / ef 45 20.08 | 0.7203 / 0.7031 / 0.7279 | 0.7021 / 0.6792 / 0.7177 | 0.7027 / 0.6688 / 0.7314 |
| smoke-heal256 (step 4, healarm, batch256) | 90 | 17.65 | 0.27 | ef 10 7.67 / ef 24 11.90 | ef 10 8.56 / ef 33 15.67 | ef 10 9.13 / ef 49 21.30 | 0.7250 / 0.7094 / 0.7406 | 0.7129 / 0.6855 / 0.7367 | 0.7227 / 0.6913 / 0.7643 |

HFresh (step 2, 60 000): 10 544 inserts a second, queues empty 3.4 s after
the last insert (settled 9.1 s after the start), 0.98 ms CPU a vector;
searchProbe 24 at 0.95, 118 at 0.99; 0.51 GB, removed.

Smoke sizes are far too small to read anything from the numbers; they show
the invocations, the snapshots, the per-prefix points and coverage, the
tenths and the readers work end to end.

### 3.2 The pauses (chain smoke)

| run | at | pause s | to settle s | flushes + clone s | cp s | recent at barrier | blocks to settle | flushes | CPU s (to settle) | process MB written | waiting at the clone |
|---|---|---|---|---|---|---|---|---|---|---|---|
| smoke-base | 20 000 | 0.09 | 0.03 | 0.06 | 0.02 | - | - | 1 | 0.02 (0.01) | 0.1 | - |
| smoke-base | 40 000 | 0.09 | 0.03 | 0.06 | 0.03 | - | - | 1 | 0.06 (0.04) | 25.3 | - |
| smoke-heal | 20 000 | 0.08 | 0.03 | 0.05 | 0.02 | 0 | 0 | 1 | 0.05 (0.04) | 0.1 | nothing |
| smoke-heal | 40 000 | 0.14 | 0.08 | 0.06 | 0.03 | 6 | 12 | 1 | 0.18 (0.14) | 59.0 | nothing |
| smoke-heal256 | 20 000 | 0.09 | 0.03 | 0.06 | 0.02 | 0 | 0 | 1 | 0.06 (0.05) | 0.1 | nothing |
| smoke-heal256 | 40 000 | 0.18 | 0.12 | 0.07 | 0.03 | 5 | 16 | 1 | 0.22 (0.18) | 75.8 | nothing |

"To settle" for the base is only the marks taken (rusage, ioreg): it waits
for nothing. "Waiting at the clone" is every count the hook gives of what Settle would
still do (recent, open postings, completions waiting, notices, records,
holed lists, candidate lists, deposits): all 0 in the smokes, and the final
Settle of the grow took 0.00 s (`settleCallSeconds`).

### 3.3 Tenths, chain smoke, base against heal256 (edge recall, measured)

```
| group      | base 20k      | heal256 20k   | base 40k      | heal256 40k   | base 60k      | heal256 60k   |
| all        | 0.7084 (9200) | 0.7250 (9200) | 0.6891 (9170) | 0.7129 (9170) | 0.6935 (9215) | 0.7227 (9215) |
| last 10 %  | 0.8131 (944)  | 0.7406 (944)  | 0.8212 (911)  | 0.7367 (911)  | 0.8274 (956)  | 0.7643 (956)  |
| tenth 1    | 0.6579 (947)  | 0.7094 (947)  | 0.6181 (887)  | 0.6855 (887)  | 0.5971 (970)  | 0.6913 (970)  |
| tenth 5    | 0.6688 (920)  | 0.7155 (920)  | 0.6435 (937)  | 0.6886 (937)  | 0.6689 (901)  | 0.7158 (901)  |
| tenth 9    | 0.7778 (882)  | 0.7295 (882)  | 0.7882 (922)  | 0.7467 (922)  | 0.7914 (912)  | 0.7600 (912)  |
| tenth 10   | 0.8131 (944)  | 0.7406 (944)  | 0.8212 (911)  | 0.7367 (911)  | 0.8274 (956)  | 0.7643 (956)  |
```

(the full ten rows, reach, other-postings recall and sizes are in
`night/smoke-cov-base-heal256.txt`).

### 3.4 The chain's smokes of the final version (19:02 binaries)

Outputs `heal1m/diag/night-1202-smoke-fail.out`, `night-1202-smoke-stop.out`,
`night-1202-smoke2.out`, `night-1202-smoke3.out`; results in
`heal1m/diag/night/{fail,stop,smoke2,smoke3}-*`.

- **fail-** (19:03-19:05): base and HFresh pass; step 3's env file missing:
  "NOT THERE: the step cannot know its binary", "step 3 fail-heal FAILED,
  exit 2; the chain goes on"; step 4 with fix 2 and batch256: refused at its
  open ("PE_HEAL_COMPLETE=batch256: this tree has only the completion of
  today (16/1)"), "FAILED, exit 1" with that line in the logged tail; the
  chain writes its tables and exits 0.
- **stop-** (`NIGHT_STOP_IN=45`, 19:06-19:07): the hard stop fired during the
  base's grow (after its 40 000 snapshot): "stopping the step that runs, pid
  ..., with everything under it", night1m.sh "stopped by a signal", its
  snapshots removed by its trap, no test binary left, "step 1 stop-base was
  stopped by the hard stop" / "FAILED, exit 130", steps 2-4 "NOT RUN: past
  the hard stop", exit 0.
- **smoke2-** (19:08-): base, HFresh, then the pending test script, which
  rewrites the proto env file (it pointed at a binary that does not exist
  at the launch) and sleeps 600 s: killed at its 20 s limit ("step p
  pending.sh still runs at its limit 19:10:14: killed, pid 22590 and what is
  under it", "FAILED, exit 143; the chain goes on"); step 3 then read the
  REWRITTEN file (fix 2 with `PE_HEAL_APPLY_WINDOW=-1`, which fix 2's tree
  refuses at its open: "this tree applies every block in a hold of its own"
  — my test file's mistake, and a live example that the file's extra keys
  reach the tests and that a refused step does not stop the chain); step 4
  from the arm's env file with batch256 (healarm, `postingedge-nightarm.test`
  of 19:02): passed, 104 inserts a second, 17.4 ms CPU a vector; 0.99 at
  ef 25 / 34 / 46 (12.39 / 16.03 / 20.34 loads) at 20 000 / 40 000 /
  60 000, the base of the same smoke ef 24 / 33 / 41 (11.89 / 15.48 / 18.80);
  pause at 40 000 0.2 s (6 recent, 14 blocks, 0.24 s CPU to settle). Exit 0
  at 19:18:48.
- A fourth smoke (`smoke3-`: step 3 through a valid proto env file) was
  queued and cancelled before it started, to give the gate back by 19:30 as
  agreed; the success path of `heal()` is the one step 4 took in smoke2
  (the same function; step 3 differs only in the default completion form,
  and smoke2's step 3 reached night1m.sh's test with its env, refused only
  by the apply-window switch).

## 4. The time each 1M step should take

From today's chain (2 December: base-a grow 24.7 min, 1 483 s of inserts at
661 a second; the old prototype vh1heal 3 836 s at 255 a second; HFresh
13:59-14:07) and the 300 000 runs (base b1 750 a second; h1 228, fix 2 f2
298), and the 30 000 arm smoke (batch256 -20 % inserts a second against its
own before, +10 % CPU):

| step | grow (with the queries) | pauses | points + coverage at 3 prefixes | total |
|---|---|---|---|---|
| idle wait (at most 15 min) | | | | 0-15 min |
| 1 base | ~25 min | 2 × ~1-10 s | ~3-5 min (opens of 2-7 GB, WAL recovery of the snapshots, ~15 s of points each, coverage ~10-30 s) | ~30 min |
| 2 HFresh | ~8.5 min | - | its own sweep, inside | ~9 min |
| p pending (the main session's) | | | | 0 to 23:30 at most |
| 3 heal (fix 2; another fix set: scale by its 300 000 rate) | ~50-60 min (≈ 980 000 / 300 a second; the old prototype held its 1M rate at its 300 000 rate) | 2 × ~1-10 s | ~3-5 min | ~55-65 min |
| 4 heal256 | ~60-90 min (the arm's -20 % on top of step 3's tree; NOT measured on a tree with the fixes; on healarm, without them, it ran at 90 a second at 60 000 against 174 for fix 2) | 2 × ~1-10 s | ~3-5 min | ~65-95 min |
| 10M count (launched by the main session after the chain) | until done: 4.76 M searches left at ef 160, ~37-50 min a 2^20 at full machine | | | ~3-3.5 h |

So, launched at 21:30: the idle wait ends by 21:45 at the latest; base and
HFresh end around 22:25; with no pending step, steps 3 and 4 end around
00:25-01:05; with a pending step that runs to its 23:30 limit, around
01:30-02:10. Either way the measured part ends about five hours before the
07:30 hard stop and six before 08:45. The 10M count launched then would end
around 04:30-06:00.

A pause at 1M should stay short: the backlog of a healing index at a
barrier was 0-6 recent vectors in the smokes and in the 300 000 runs'
progress lines (3-6); cp -c of a 2-4 GB directory of a few hundred files is
metadata only. The one thing that can lengthen a pause is a compaction
running when the cycles are told to stop (Stop waits for the cycle's
callback; lsmkv compactions check shouldAbort): seconds, all of it out of
the clocks.

## 5. The disk at each step

/Volumes/v40bench shares the APFS container with /: 30.1 GiB free at
19:20, none of my indexes on it (32.0 at 18:57 right after I removed the
first smokes' ones). Sizes: the
1M index 6.9-7.1 GB (base-a 6.91, heal 7.14 today), its 300 000 snapshot
2.1 GB, its 600 000 one ~4.2 GB, HFresh at 1M 9.25 GB.

The snapshots are clones: they cost nothing when taken and grow apart from
the live index as its segments are compacted and its files rewritten (in
the 60 000 smokes, removing the 20 000 snapshot gave back 0.0-0.1 GiB and
the 40 000 one 0.3 GiB, about its whole size, at the end of the grow). At 1M take them as wholly
apart by the end of the grow (upper bound):

| point (launch with F free) | base | HFresh | heal | heal256 | F = 32 GiB (30: subtract 2) |
|---|---|---|---|---|---|
| start of the step (room check: 16 GiB) | F | F - 6.4 | F - 6.4 | F - 13.1 | 32 / 25.6 / 25.6 / 18.9 |
| end of the grow, index + both snapshots (peak) | F - 12.3 | F - 6.4 - 8.6 | F - 6.4 - 12.6 | F - 13.1 - 12.6 | 19.7 / 17.0 / 13.0 / 6.3 |
| after the 300 000 snapshot is read and removed | F - 10.3 | | F - 16.9 | F - 23.6 | 21.7 / - / 15.1 / 8.4 |
| end of the step (index kept, snapshots and clones gone) | F - 6.4 | F - 6.4 | F - 13.1 | F - 19.7 | 25.6 / 25.6 / 18.9 / 12.3 |

(GiB; 6.9 GB = 6.4 GiB, 7.14 GB = 6.65 GiB, 2.1 + 4.2 GB = 5.9 GiB, HFresh
9.25 GB = 8.6 GiB.) The grow stops itself under 3 GB free (`PE_MINFREE=3`);
the points and the coverage need 4 GiB (night1m.sh:266), which is why that
check is not 16: at step 4 the free space after its grow is ~6 GiB, and a
16 GiB check would refuse its points and coverage at all three prefixes.
**With F under ~29 GiB step 4 is refused at its start** (its room check
needs 16 and it starts at F - 13.1). The clones (`-pts`, `-cov`) cost only
what the open of a clone writes (the WAL a snapshot holds is recovered into
segments; the final index has none). The 10M count writes ~80 MB more of
raw files on /. The results directories are a few MB each.

## 6. What is not comparable

- **The pauses.** Two a run, out of every clock: `insertSeconds` (and so
  inserts a second), `settledSeconds`, the CPU a vector (to settled and to
  the last insert) and the samples' seconds; the raw values are
  `insertWallSeconds`, `settledWallSeconds`, `pausedSeconds`, and each
  pause is in `snapshots` with its split, its CPU and its drain's CPU. The
  drain is real healing work done in the pause (0.14-0.18 s of CPU in the
  smoke's 40 000 snapshots): it is out of the CPU a vector by the brief's
  rule, a small undercount, reported apart. The bytes a vector keep what the
  pause wrote (writeback the clone forces early, not new work).
- **After a pause.** A compaction stopped by the pause is redone after it:
  its work before the stop is out of the clocks, the redo is in. The page
  cache is not touched by the clone.
- **The round at a snapshot** ends at it, with 4 callers instead of 8
  (once at 300 000 and once at 600 000); every round boundary after it moves
  by 400 vectors against a run without snapshots, as in any `PE_N=300000`
  run.
- **The queries** stop during a pause: the "during" phases have the same
  pace but no query lands in the pause; the pacer does not count its
  instants as skipped.
- **A snapshot is not a settled index.** It is taken with no recent vector
  left but without the grow's final `Flush` + `FlushMemtables` + `Settle` +
  `Shutdown`: it is a crash-consistent image (flushed, nothing written
  after the flush, every writer held) opened from its WAL. Whatever Settle
  would still do (open postings, completions waiting, a layout pass due at
  rest) is not done in it; `healAtClone` says what waited (nothing in the
  smokes, and the final Settle took 0 s there). So the 300 000 snapshot is
  close to, not the same as, the q300k runs (`PE_N=300000`, settled and
  shut).
- **"1M" is 990 000 vectors**, with the truth `cov990000-truth.bin`.
- **Step 4's tree** must be a tree with the fixes and the arm; the arm's
  own tree has no fixes (section 0).

## 7. Notes

- The harness masters changed: `bench_heal1m_test.go` (md5 of the final
  version in section 2.4) and `bench_heal1m_covscore_test.go`
  (838916cbe005876cc9e3bf2272497326). Every buildfix.sh build from now on
  has the snapshots and the tenths; without `PE_SNAPSHOT_AT` they behave as
  before. `bench_heal1m_heal_test.go` was not touched.
- Gate: a few processes match the brief's `pgrep -f 'go-build|go test'`
  without compiling: the long-lived `go run ./cmd/server` servers (83622,
  83494, 87261) and other agents' shells that wait with "go test" in their
  text. My gate counts only processes whose program is go (not `go run`),
  the compiler, the linker, vet or a go-build test binary.
- My chain smoke (untimed, 18:01-18:18) overlapped the start of the main
  session's timed `quality300k.sh heal f3` (marker at 18:12): its 1.5-core
  wait held it until my heal256 smoke ended at 18:18, so its timed grow ran
  alone (from 18:18), but it started about 6 minutes late because of my
  smoke.
- **A rule slip:** cancelling my queued smoke3 at 19:19, I ran one `pkill -f`
  whose pattern contained the escaped path `hnsw\+pq` (it targeted my own
  waiting `nwhenfree.sh ... night-1202.sh`). It matched only that process;
  the other agent's `quality300k.sh heal smokefix4` that was running then was
  untouched (checked). Every other pgrep/pkill used patterns without it.
- `PE_HEAL_APPLY_WINDOW` in an env file only works with a tree that applies
  in batches (fix 3); any other tree refuses it at its open (smoke2).
- The snapshot JSON copied into `snap<N>/snapshot.json` names the arrivals
  and marks files where the grow wrote them; night1m.sh then moves them into
  `snap<N>/arrival-postings.bin` and `snap<N>/heal-marks.json`.

## 8. The user's conditions (18:25 and 18:30), and how each is done

1. **Starts at 21:30; the idle wait cannot hold it.** The launch is the main
   session's (section 0.4). The wait (night-1202.sh:236-250) loops while the
   idle time is under 900 s AND it has waited under 900 s, checking every
   15 s; then it logs "idle for N s after M s of waiting" or "NOT IDLE: N s
   of idle after the 900 s of waiting: the steps start anyway" and goes on:
   the base starts at most ~15 min (+15 s) after the launch. Tested with a
   20 s cap: it went on after 30 s with the idle seconds logged.
2. **The order**: base (:342), HFresh (:374), the pending step if any
   (:379), the prototype with its fixes (:407), the prototype with the
   256-posting completion (:411).
3. **A step never stops the chain.** `step` (:256) logs "step <name> FAILED,
   exit <status>; the chain goes on" and the last 25 lines of the step's log
   (`night/<label>/grow.log`, `night/hfresh/run.log`, `night/pending.log`),
   and returns 0. night1m.sh's own refusals and a missing env file are exits
   like any other. No `set -e`; the readers at the end cannot stop it.
4. **Two scripts.** night-1202.sh runs the measured steps, takes the marker
   down, writes the tables and exits 0: the launcher is notified when the
   measured part is over. The 10M count is out of it, and so is any 09:30
   kill: the main session launches `pe-work/runaway/night-10m.sh` itself
   (section 0.5), and it may run past 09:30.
5. **Hard stop at 07:30** (:209-234). A watchdog started at the launch
   sleeps until the next 07:30, then touches the stop file (no step starts
   after it: "step <name> NOT RUN: past the hard stop"), logs, kills the
   running step with everything under it (`kill_tree` on the pid `step`
   recorded: night1m.sh, its test binary and its ps sampler; or HFresh's
   subshell and test; or the pending script), takes the marker down and
   logs it. The killed step is logged FAILED with its tail; night1m.sh's
   trap removes its snapshots and clones (its partial index stays as
   `night-<label>`). The chain writes its tables and exits.
6. **Steps 3 and 4 take their binary when they start**, from
   `night-proto.env` and `night-arm.env` (section 0.1), each logged with the
   head of the binary's `.src.txt` (`heal()`, :296).
7. **The pending step** (:379-404): `night-pending.sh` if executable, run as
   a step between HFresh and step 3, logged like the others, its failure
   logged and the chain goes on; killed by its pid with everything under it
   at 23:30 if it still runs ("step p ... still runs at its limit 23:30:00:
   killed, pid ..."), and step 3 then reads `night-proto.env` as it is.

