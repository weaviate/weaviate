# Brief: the simulation's work counters per vector on the same 300 000-vector prefix as the prototype

You read code, write a small amount of code if needed, and run only small
smokes. The main session runs the measuring run. Report in English.

## Why

The real prototype of healing by blocks (branch `feat/posting-edge-heal`,
worktree `pe-work/scratch/healwt`) spends about 14 ms of CPU per vector at 1M.
The simulation of the same form spent ≤ 1 ms of healing CPU per vector. The
user wants a table, per vector, of the prototype against the simulation, on
the same prefix: the first 300 000 arrivals.

The simulation is `TestSimTime`, part 4, in
`/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/diag/src`.

- Branch `local/diag-insert`, HEAD `a0d90c3095`: wip, unfinished edge-recall
  work, but the binary `pe-work/scratch/heal/time-brake.test` was built from
  it.
- Script: `pe-work/scratch/heal/time-brake.sh`. Its step `part4-1m-brake` is
  `zero:votes16:w8:recent:brake32` at 1M, W = 8 with the brake. It was never
  run.
- Earlier runs: part 4 at 1M with W = 8 without the brake (two draws), and with
  the brake and W = 4. They are archived; find them in `pe-work/scratch/heal/1m/`
  and under `testdata/bench/block-healing/time/` in the report worktree
  `/Users/abdel/Documents/Projects/hnsw+pq/wt-posting-edge-index`.

The prototype's form is:

- votes with G = 16 and threshold 0;
- completion 16/1;
- crossing by code with deposits of 16, and exact reads only when settling;
- the estimator kept;
- the brake at B = ceil(live postings / 32);
- 8 workers.

## What to find and produce

1. **The arrival order.** Is it the same in both, the simulation's part 4 and
   the prototype's harness?
   - The harness is `pe-work/scratch/heal1m/harness/postingedge/bench_heal1m_test.go`:
     it starts from a base of 10 000 vectors outside the clock, then inserts
     the rest in its order, 8 callers, lots of 100.
   - Say exactly which vectors are the first 300 000 in each.
   - If they differ, find the least change that makes the simulation run the
     harness's prefix. Do not change the harness.
2. **The counters the simulation already has, per vector healed**, at the
   point where 300 000 have arrived (or the nearest checkpoint, saying which):
   - blocks per recent;
   - postings per block;
   - recent vectors crossed per block;
   - comparisons by code (the crossing), and endpoints counted by the votes;
   - exact distances;
   - "store reads": what the simulation reads from its in-RAM copy (rows,
     vectors), count and bytes, if it counts them;
   - bytes written (probably none: say so);
   - edges applied (entries into lists);
   - healing CPU per vector, and how its clock defines it.

   For counters it lacks, add them only if cheap, and switched off by default.
3. **Where the numbers come from.** If existing archived runs already have
   checkpoints with cumulative counters, read them at 300 000 for:
   - the two W = 8 draws without the brake;
   - the W = 4 run with the brake.

   Then prepare the run the table needs: part 4 with the brake and W = 8 (the
   prototype's form), stopped at 300 000 arrivals (or run to its end, if
   cheaper, and read at 300 000). Write the exact command as a script
   `pe-work/scratch/heal1m/diag/sim300k.sh`; the main session runs it.
4. **Smoke** that script at a small size once the gate is free.
5. **A reader** (`python3 -I -B`) that prints the simulation's per-vector
   table, with the same row names as the prototype's: blocks per recent,
   postings per block, recents crossed per block, code comparisons, vote
   endpoints, exact distances, store reads (count, bytes), bytes written,
   edges applied, CPU per vector.

## Rules (hard)

- **Gate:** before EVERY compile or test, run
  `bash /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-check.sh`.
  If it prints anything, do not compile or run. A timed chain runs until about
  14:20. Another subagent instruments the prototype in a different tree: never
  run two compiles or test runs at once on purpose. Smokes only; no measuring
  run.
- **Code rules:**
  - no bare `go` statement (use `enterrors.GoWrapper`);
  - no `fmt.Print*`;
  - no `binary.Read`;
  - no logrus `WithError`;
  - gofumpt.
- **Files:**
  - `rm` only with literal paths;
  - Python as `python3 -I -B`;
  - pkill/pgrep patterns must not contain `hnsw+pq`;
  - never `git stash`.
- **Commits:** commit locally on `local/diag-insert`, in English, with no
  attribution lines. Do NOT push.
- **Builds:** use `-trimpath`. Build to a new binary name under
  `pe-work/scratch/heal1m/diag/`, e.g. `sim300k.test`. Do not overwrite
  `heal/time-brake.test`.
- **Do not touch:**
  - `/Volumes/v40bench/grow10m/index`, `smoke`, `v51smoke`, `hnsw10m` or
    `filter1m`;
  - `~/tmp`, `~/Documents/datasets` (read only);
  - the benchmarker checkout.

## Deliver

A report at `pe-work/scratch/heal1m/diag/agent-report-sim.md` with:

- the order answer;
- the counters available and those added;
- the checkpoint numbers from the archived runs at 300 000;
- the script and its smoke;
- what the simulation does NOT do that the real index does (loads from the
  store, journal, locks, Flush, splits), so the table can say what is not
  comparable.
