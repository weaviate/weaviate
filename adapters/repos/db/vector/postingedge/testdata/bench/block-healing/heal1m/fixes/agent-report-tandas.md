# Fix 1b of the diagnosis: the applies of blocks in batches (agent report)

**Summary.** Built as briefed, behind a switch (`healConfig.applyWindow`,
default 2 ms, negative = one hold a block; harness `PE_HEAL_APPLY_WINDOW` in
µs). Commits `31b6ecb981` (code and tests) and `46bbb7315e` (a test's cleanup),
local on `local/heal-fix3`. Tests: nine new, one changed; ten mutations of
the code, each turning its tests red; heal tests (`-race`) and the whole
package green;
golangci-lint 0 issues, goroutine linter clean. Binary
`heal1m/diag/postingedge-fix3.test`; the 30 000 smoke exits 0 in grow, points
and coverage, with **1.107 blocks a batch** (most 4) and `waitApplyBatch`
2.1 % of the workers' wall. **Finding: at 30 000 the 2 ms window doubles the
seeds whose votes hit a posting in flight (14.04 against 7.34 a settled
vector) and costs +14 % CPU a vector; a batch with no window
(`PE_HEAL_APPLY_WINDOW=0`) does not.** Run the 300 000 measure with `0` next
to the default. Deviations from the brief: four, listed below.

Brief: `heal1m/diag/brief-tandas.md`. Worktree
`/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/healfix3`, branch
`local/heal-fix3` from `local/heal-fix2-wip` (`25f3657d69`). Local commits
only, nothing pushed. Package `adapters/repos/db/vector/postingedge` (paths
below are relative to it).

## The design as built

One hold of the index for writing applies several blocks, each through
today's `h.apply(b)` with its own checks. New file `grow_heal_apply.go`.

- **The queue** (`healApplies`, grow_heal_apply.go:81; a field of `growHeal`,
  grow_heal.go:499, readied in `openHeal`, grow_heal.go:578). Entries
  (`healApplyEntry`, :69) carry the block, a `done` channel, and the
  `(applied, err)` the apply handed it.
- **Where `run` goes through it**: the end of `runClocked`
  (grow_heal_block.go:2063) now calls `h.applyBlock(ctx, b, write)` instead of
  `write(func() { h.apply(b) })`. `applyBlock` (grow_heal_apply.go:162) keeps
  the old path (one `write` a block) when the switch is off. `done(b)` and the
  completion requeue in the deferred function of `runClocked` are unchanged,
  per block. Every caller crosses blocks through `runClocked` (the workers,
  `admitHeal`'s in-line steps and stall steps, `Settle`'s `healAll`, the tests'
  `run`), so all of them go through the same queue.
- **The waiter** (`applyQueued`, :190): puts its block in the queue; the first
  one that finds no applier at work takes the role; the others wait on their
  `done`, on `left` (an applier left the role with blocks still queued: look
  for the role) or on their own context.
- **The applier** (`applyAsApplier`, :293):
  - waits in its window (`applyWindowWait`, :255): until the queue holds
    `applyBatch` blocks (default 16), or the window runs out (`applyWindow`,
    default 2 ms), **or every block in flight is in the queue** (:272; see the
    deviations);
  - takes the write hold once with the same `write` func of `healStep`
    (`writeMu`, then `p.mu`), and inside it takes the whole queue (:334), so
    the blocks that came while it waited for the locks are in the batch; it
    applies them in queue order (`applyOne`, :176, which is `h.apply(b)` with the
    applier's clock while it runs, and the test hook);
  - hands every waiter its own `(applied, err)`, leaves the role (`leave`,
    :131, wakes the waiters of blocks queued after it took the queue) and
    returns its own result.
- **A write that fails** (grow_heal_apply.go:347-356): the block's error is returned from the
  hold, so `healStep`'s `write` sets `p.failed` as today; that block and every
  block after it in the batch are handed that error; those before it keep
  their success (their steps were written, as with a hold each).
- **Context ends, close, failure:**
  - a waiter whose context ends leaves the queue at once if its block was not
    taken (:211); if it was taken it waits for the result (the apply is under
    way, as bounded as a write hold; returning early would hand `done(b)` a
    block the applier is using);
  - an applier whose own context ends in its window drops its own block and
    leaves the role to the waiters (:309-313);
  - the index closing: `stopBrake` (persistent_heal.go:488), called first by
    `Shutdown`, `Drop` and `teardown`, now also stops the queue (`stopAll`,
    :141). The applier in its window (:304-306), or once it holds the index
    (:334-342), hands
    every waiter `errHealStopped` and applies nothing; a block that comes
    after is handed it at once. `healStep` turns `errHealStopped` into
    "nothing crossed", as before;
  - an index failed or closed before the hold: the `write` func returns
    `errHealStopped` without running, and every queued block is handed it
    (:361-370).
- **Blocks in flight** (`growHeal.crossing`, grow_heal.go:500): counted from
  the pick (grow_heal_block.go:1858) to the end of the block
  (`crossed`, grow_heal_block.go:1874 → grow_heal_apply.go:153, which also
  kicks the applier's window).

### Where I differed from the brief, and why

1. **The window also ends when every block in flight is in the queue**
   (`healWindowAllIn`). Without it, a lone crosser (no workers, `admitHeal`
   in line, `Settle`, every test that crosses blocks itself) would wait the
   full 2 ms for every block for nobody, and with 8 workers the queue can
   never reach 16 (8 crossers at most), so every batch would wait the whole
   window even when all 8 were already queued. It is counted on its own
   (`ApplyWindowsAllIn`) and its mutation is red (below).
2. **An applier whose own context ends passes the role instead of failing
   the waiters.** The brief: "an applier that is told to stop hands every
   waiter an error". I read "told to stop" as the index closing (then every
   waiter gets `errHealStopped`). A waiter's context is its own: with several
   in-line callers (no workers), one insert's cancelled context would
   otherwise fail the blocks of the other callers. The applier's own block
   gets its context's error.
3. **A second bucket in the split, `waitApplyResult`**, besides the
   `waitApplyBatch` the brief asked for: the time a waiter waits for the
   role or for the result of another's batch has to go somewhere for the split
   to add up to the wall; putting it into `waitApplyBatch` would mix it with
   the appliers' windows. `waitApplyBatch` is the applier's window only; the
   applier's lock waits stay in `waitWriteMu`/`waitWriteLock` and the applies
   of the whole batch in `writeStore`/`writeRest` of the applier.
4. **Two test-only hooks in `healConfig`** (grow_heal_rules.go:246-247):
   `applyHook` (with the index held for writing, before a block is applied;
   an error is that block's write failing) and `afterApply` (what a block's
   apply handed its crosser), like the existing `beforeApply` and
   `afterPrefetch`.

## The switch and its default

- `healConfig.applyWindow` (time.Duration) and `healConfig.applyBatch` (int),
  grow_heal_rules.go:240-241. Zero takes the default
  (`DefaultHealApplyWindow` = 2 ms, `DefaultHealApplyBatch` = 16,
  grow_heal_apply.go:63-64; validate at grow_heal_rules.go:373-378). A
  negative value of either is `noBatch`: one hold a block, the old path
  (`batchesApplies`, grow_heal_rules.go:252). **Default: on, in both forms.**
- Harness: `PE_HEAL_APPLY_WINDOW` in µs (master
  `heal1m/harness/postingedge/bench_heal1m_heal_test.go`), through
  `healConfig.setApplyWindow` (grow_heal_rules.go:258) asked for by an
  interface assertion, as `PE_HEAL_COMPLETE` is, so the file still builds in
  trees without it (those refuse the env when it is set). `-1` = one hold a
  block; `0` = a batch with no window (1 ns: the blocks that come while the
  applier waits for the locks); unset = the tree's default (neutral). The
  harness reports nothing new by itself: the counters are in `healCounts` of
  `result.json`, and the split line prints the new buckets because it walks
  `healBucketNames`.

## The counters

In `growHealStats` (grow_heal.go:279-293, added in `add`, :437-444), counted in
the applier's block and folded in by `done(b)`:

| field | json | what |
|---|---|---|
| ApplyBatches | applyBatches | batches (one write hold each) |
| ApplyBatchBlocks | applyBatchBlocks | blocks taken to their apply in batches (dropped there too) |
| ApplyBatchMost | applyBatchMost | the most in one batch |
| ApplyWindowsFull / AllIn / RanOut | applyWindowsFull/AllIn/RanOut | why each window ended |
| ApplyWindowTime | applyWindowNs | the appliers' time in their windows, summed |
| ApplyWaitTime | applyWaitNs | the waiters' time in the queue, summed |

Wall split (grow_heal_timing.go:99-107, names at :118): `waitApplyBatch` and
`waitApplyResult`, appended after the existing buckets so those keep their
places.

## The tests

New file `persistent_heal_apply_test.go`; one test changed,
`persistent_heal_timing_test.go`.

The deterministic tests run on an index that heals by blocks of the
centroids, two postings a block, `loose` (a seed passes over postings in
flight, so a block never waits for another to be picked), base 900 and 150
arrivals, nothing in the background: each test crosses blocks with
`healStep` in goroutines of its own and orders them with the locks of the
index, the queue (polled under its mutex), a gate on `beforeApply` keyed by
the step's context, and the two test hooks.

| test (line) | what it checks |
|---|---|
| `TestPersistentHealAppliesInBatchesToTheSameLists` (:32) | both forms (votes, base 900 + 150; centroids, base 200 + 120), healed to the end batched (default) and a hold a block (`applyWindow: -1`): the same lists and distances (`healView`), the same blocks applied, dropped, dropped at apply, settled, lists written, exact distances; batched, one batch a block that came to its apply, every window ended "all in" (nobody else crossing, no wait); a hold a block, no batch |
| `TestPersistentHealBatchAppliesWhatCameWhileItWaitedForTheLock` (:310) | the test holds `writeMu`; three blocks come, the first the applier (`applyBatch: 1`: its window ends at once and it waits for the lock); released, the three are applied in **one hold** (1 batch, 3 blocks, most 3, window ended full), each step returns `(true, nil)` and each crosser is handed `applied` for its own block; against a second index where the same three blocks (picked the same way, all in flight at once) are applied a hold each in the same order: the same seeds in the same order, the same lists after the three, and the same lists healed to the end |
| `TestPersistentHealBatchDropsAStaleBlockAndAppliesTheOthers` (:385) | three blocks queued as above; the middle one's seed is marked written (`g.wrote(); listSeq[seed] = seq`, inside the hold) right before its apply: it is handed `(false, nil)` (dropped at apply), the others `(true, nil)`; 1 batch of 3, 2 applied, 1 dropped at apply; the index then heals to the end (covered, `checkHeal`) |
| `TestPersistentHealBatchHandsAFailedWriteToTheBlocksAfterIt` (:415) | three blocks queued; the middle one's write fails (`applyHook`): the first is applied, the second and the third are handed that error (steps and hooks), `p.failed` is it, one block applied; a step after that crosses nothing |
| `TestPersistentHealBatchWaiterWhoseContextEnds` (:449) | three queued, the second with its own context; cancelled while the test still holds the lock: that step returns `context.Canceled` at once, the queue holds the other two; released, those two are applied in one batch, the cancelled one never |
| `TestPersistentHealBatchWaiterWhoseContextEndsOnceTaken` (:481) | the applier holds the batch inside the apply of the first block; the third's context is cancelled then: its crosser keeps waiting (its block is taken) and is handed `applied` once the batch ends |
| `TestPersistentHealBatchApplierWhoseContextEnds` (:526) | a block held at `beforeApply` keeps the window open; the applier's own context is cancelled in its window: it returns `context.Canceled`, its block is not applied, the waiter takes the role, and applies its block and the held one, released, in one hold (window ended "all in") |
| `TestPersistentHealBatchIndexClosesWithBlocksQueued` (:567) | `Shutdown` while an applier waits in its window (with a block in flight held) and a waiter is queued: both are handed `errHealStopped` by the close alone, before the held block comes (their steps return "nothing crossed", no error); the block that comes after is handed it at once; nothing applied, no batch, the index closes. Same with the applier waiting for the lock the test holds: whichever of the applier and the close takes the lock first, the blocks are handed the stop and nothing is applied |
| `TestHealSetApplyWindow` (:658) | the harness switch: unset = 2 ms and batches, -1 = a hold a block, 0 = 1 ns and batches, 500 = 500 µs |
| `TestPersistentHealTimingSplitsTheWorkers` (changed) | new arm "timed, a hold a block": no batch, and `waitApplyBatch`/`waitApplyResult` zero; with batches, `ApplyBatches` positive and `waitApplyBatch` in the split; `waitApplyResult` may be zero with two workers |

### How each fails without the code it checks

Each mutation applied alone to the committed tree (scratchpad `mutate.py`),
its tests run with `-race`, the tree restored with `git checkout`; logs in
`heal1m/diag/tandas/mutants/<name>.log`.

All ten red:

| mutation (what is taken away) | red test | how it fails |
|---|---|---|
| `nobatch`: `batchesApplies` always false | SameLists (both forms); WhileItWaitedForTheLock | "a batch a block that came to its apply": expected 3 (27), got 0; the lock test never sees a block in the queue (Eventually, 1 min) |
| `ownonly`: the applier applies its own block only | WhileItWaitedForTheLock | "one hold": expected 1 batch, got 3 |
| `nocheck`: `apply` without its stale/marked check | DropsAStaleBlock | the stale block handed `applied: true`, expected false |
| `failgoeson`: a failed write handed to its block only, the rest applied | HandsAFailedWrite | the third block got no error ("expected … in chain but got nil") |
| `waiterctx`: the waiter does not look at its context | WaiterWhoseContextEnds | the cancelled step does not end (1 min) |
| `waiterleavestaken`: the waiter leaves on its context even once its block was taken | WaiterWhoseContextEndsOnceTaken | "a step ended: the waiter of a block taken: {worked:true err:context canceled}" (the first run of this mutant hung until the 8 min timeout: the test, failing, left the applier parked with the index held and the fixture's close waited; fixed in `46bbb7315e`, the rerun fails in 0.7 s, `mutants/waiterleavestaken-2.log`) |
| `applierctx`: an applier whose context ends hands every waiter the stop | ApplierWhoseContextEnds | the applier's step returns no `context.Canceled` (everyone got the stop) |
| `nostop`: the close does not stop the queue | IndexClosesWithBlocksQueued, both | in the window: the applier and the waiter do not end on the close (1 min); waiting for the lock: the queue never reads stopped (1 min) |
| `nostopheld`: an applier that holds the index applies after the close | IndexClosesWithBlocksQueued/waiting for the lock | the applier's step crossed a block (`worked` true): it took the lock before the close and applied |
| `noallin`: the window does not end with every block in flight queued | SameLists (both forms); ApplierWhoseContextEnds | "nobody else crosses: no window": 0 windows all in, expected 3 (27); the waiter turned applier waits its whole (1 h) window (1 min) |

`nostopheld` is red when the applier takes `writeMu` before `Shutdown` does,
which is what happens here (the applier asked for it first); with the close
first the test passes either way, so it pins the check only on that order.

### Runs

- New tests, `-race`: ok (6.0 s).
- `go test -race -count 1 -run Heal -v .`: **ok, 29.4 s, 220 PASS lines, no
  race** (`heal1m/diag/tandas/test-heal-race.log`).
- `go test -race -count 1 ./adapters/repos/db/vector/postingedge/`: **ok,
  171.9 s** (`heal1m/diag/tandas/test-package.log`).
  `TestHealMergeIntoACrossedPostingIsNotCrossed` is not on this branch.
- Again on the final commit `46bbb7315e` (it added `TestHealSetApplyWindow`
  and the cleanup of the once-taken test after the runs above): heal tests
  `-race` **ok, 30.6 s, 225 PASS lines, no race**
  (`tandas/test-heal-race-final.log`); the package `-race` **ok, 183.8 s**
  (`tandas/test-package-final.log`).

## The binary and the smoke

- **Binary:** `heal1m/diag/postingedge-fix3.test`, built by `buildfix.sh
  .../healfix3 fix3` at 17:35:47 from `31b6ecb981` with a clean tree (vet
  with the overlay passed); harness md5 in `postingedge-fix3.test.src.txt`
  (`bench_heal1m_heal_test.go` 50a8c54d…, the master with the switch). The
  later commit `46bbb7315e` changes one test's cleanup only, so I did not
  rebuild: the binary's code is that of the final commit.
- **Smoke** (the brief's command, label `smokefix3`, 17:36-17:38;
  `heal1m/diag/q300k/smokefix3/`, console in `heal1m/diag/tandas/smokefix3.out`):
  **grow exit 0, points exit 0, coverage exit 0**; 20 000 settled, 0 recent
  left, splits 78.
  - **Batches:** 56 049 batches for 62 046 blocks: **1.107 blocks a batch**,
    the most **4** in one. Windows: 47 930 ended with every block in flight in
    the queue, 8 119 ran out (2 ms), 0 full (16). Appliers in their windows
    22.4 s in all; waiters in the queue 2.7 s.
  - **Wall split of the workers** (8 × 132.8 s = 1 062.1 s, 0.4 s not split):
    idleWait 78.9 %, idleEmptyStep 0.4 %, waitReadLock 0.4 %, waitWriteMu
    0.1 %, waitWriteLock 0.2 %, waitFlushWriteMu 0.3 %, waitPickMu 0.1 %,
    storeVectors 0.3 %, storeDists 0.4 %, computeHeld 3.9 %, computeFree
    0.9 %, writeStore 0.3 %, writeRest 0.2 %, flushSync 1.3 %, storeRowsFree
    4.9 %, storeVoteRowsFree 5.0 %, **waitApplyBatch 2.1 %**, **waitApplyResult
    0.3 %**.
  - Points: 0.95 at ef 10 (0.9694, 8.23 loads), 0.99 at ef 28 (0.9907, 13.60
    loads). Coverage (all): recall 0.7056, of other postings 0.8247, reach
    0.8762.

### Two more 30 000 arms of the same binary (mine, to read the first)

At 30 000 the workers are idle 79 % of their wall and wait for the read lock
0.4 %: there is little for batches to save, so I ran the same smoke with the
switch off (`PE_HEAL_APPLY_WINDOW=-1`, label `smokefix3-off`) and with a batch
and no window (`PE_HEAL_APPLY_WINDOW=0`, label `smokefix3-w0`). Both exit 0 in
all three phases; `applyWindowUs` is in their `result.json`, so the switch
works end to end in the binary. Same machine, minutes apart, nothing
controlled beyond quality300k.sh's own wait for an idle machine at the start
(another session compiled and tested in `healarm` in the minutes before; I
did not watch for it during the smokes): one draw each.

| arm | inserts/s | CPU ms a vector | blocks a batch | vote waits a settled | seeds picked a settled | waitReadLock | waitApplyBatch | 0.99 at ef |
|---|---|---|---|---|---|---|---|---|
| smokefix3 (2 ms window, the default) | 152.2 | 13.22 | 1.107 | **14.04** | 16.94 | 4.5 s | 22.4 s | 28 |
| smokefix3-w0 (no window) | 176.0 | 11.34 | 1.003 | 7.22 | 10.11 | 5.0 s | 0.1 s | 28 |
| smokefix3-off (a hold a block) | 174.6 | 11.57 | — | 7.34 | 10.23 | 5.1 s | 0 | 29 |

(The smokes of fixio and f1, other trees, had 6.48 and 5.99 vote waits a
settled vector.)

**Finding, loudly: the 2 ms window doubles the seeds whose votes hit a
posting in flight** (14.04 against 7.34 a settled vector; vote rows read 75.4
against 46.6), and with them the CPU a vector (+14 %) and the insert rate
(−13 %). Mechanism: a block that waits in the window, or in the queue, keeps
its postings busy for longer; the votes of other seeds that choose one of
those postings are thrown away (`VoteWaits`) and counted again for another
seed. With no window the count is that of the switch off, so the window, not
the batching, is the cause. At 30 000 almost nothing batches without a
window (1.003): the lock is rarely contended there. Whether the window pays
at 300 000, where the read lock wait was 27 % of the workers' wall, is what
the 300 000 measure has to tell; this smoke says to run it with
`PE_HEAL_APPLY_WINDOW=0` next to the default, and to read `voteSeedsThatWaited`
with the split. I left the default at the brief's 2 ms.

## The lint

On the final commit `46bbb7315e`, one after the other, each with the gate
free (same results on `31b6ecb981`):

- `~/go/bin/golangci-lint run ./adapters/repos/db/vector/postingedge/...`:
  **0 issues** (`heal1m/diag/tandas/lint.log`). Its first run flagged
  `setApplyWindow` as unused (only the harness, under its build tag, calls
  it); `TestHealSetApplyWindow` now uses it and checks the mapping.
- `./tools/linter_go_routines.sh`: **exit 0**, nothing printed
  (`heal1m/diag/tandas/lint-goroutines.log`). No bare `go` (the tests use
  `enterrors.GoWrapper`), no `fmt.Print*`, no `binary.Read`, no `WithError`;
  `gofumpt -l` prints nothing.

## The gate, as I kept it

- Code written blind until the gate was free: the f2 measure ended at
  17:21:04 (earlier than 17:35); first compile at 17:21:40.
- Before every compile, test, lint and smoke: `timed-check.sh` silent, no
  `quality300k.sh|simcov300k.sh|run300k.sh`, no compile or test in flight;
  from 17:28 through a wrapper that waits for three free checks 5 s apart
  (scratchpad `whenfree.sh`, `gate.sh`). Two notes on the compile check:
  - `pgrep -f 'go-build|go test'` always matches a 26-day-old `go run`
    server whose binary lives in a go-build directory (pid 83622, 0 % CPU; I
    left it out by pid), and the command line of shells that only wait, mine
    and another session's (pid 67421 carries `go test` in its own pgrep
    pattern), which would never be free. From 17:50 my gate looks at
    executable names instead: the `go` tool (not `go run`), `compile`,
    `link`, `vet`, `asm`, `cgo`, and any `*.test`.
  - Another session compiled and tested in `healarm` (17:24-17:28) and, from
    17:48, ran `simcov300k.sh truth` at several sizes: my runs waited for
    them.

## What was not done

- The 300 000 measure (not mine, by the brief).
- The harness logs nothing new; the batch counters are read from
  `healCounts` of `result.json`.
