# Brief: edge coverage by group, at 300 000, in today's base, the prototype and the simulation

You write the code, the scripts and the smokes. The main session runs the
measuring runs. Report in English.

## Context

At 1M the block-healing prototype (branch `feat/posting-edge-heal`, worktree
`/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/healwt`, package
`adapters/repos/db/vector/postingedge`) settles at +33.5 % loads at recall 0.99
over today's base, and +4.7 % at 0.95. The simulation of the same form stayed
within the base's range.

The user wants edge coverage measured on a fixed sample, in three indexes on
the same 300 000-vector prefix, with the same coverage metric the simulation
uses. The indexes:

- today's base (binary `heal1m/postingedge-vh1base.test`, tree
  `pe-work/reach/src`);
- the prototype (the diagnosis binary, built by `heal1m/diag/build.sh` from
  healwt);
- the simulation (`TestSimTime` part 4, tree `pe-work/scratch/diag/src`,
  branch `local/diag-insert`; its 300 000 run is `heal1m/diag/sim300k.sh`).

Split the coverage by group:

1. the last 10 % inserted (arrival positions 270 000–299 999);
2. the vectors whose posting split after they arrived;
3. the vectors that went through the completion check (found badly covered
   and completed);
4. the far vectors.

The arrival order is the same in all three: harness doc id = dataset row,
inserted in `nightOrder(990000)`. Simulation doc id i = row `nightOrder[i]`.
See `heal1m/diag/agent-report-sim.md`. The harness's first 10 000 are its
base, built outside the clock; the simulation heals them.

The harness is in `pe-work/scratch/heal1m/harness/postingedge/`
(`bench_heal1m_test.go`, `bench_heal1m_heal_test.go`). It is installed
untracked into each tree by `heal1m/install-harness.sh`; edit the masters
and re-install. There is a sibling test `TestHeal1MPoints` (the curve after
settling) and `TestHeal1MTruth`.

## What to build

1. **The metric.** Find the coverage metric the simulation uses for edge
   quality: the edge recall of `simTimeEdge`
   (`PE_TIME_EDGE_RECALL`, wip in `a0d90c3095`: a fixed-seed sample, the
   exact 16 nearest by brute force over the vectors present, recall against
   min(16, today's capacity), today's lists as reference), and whatever
   "covered" means in its completion. State it precisely, including how a
   neighbour in the vector's own posting counts.
   - Implement exactly that metric for a real index, as a harness test
     (`TestHeal1MCoverage`) that opens a settled index dir (an APFS clone,
     never the original), reads the sampled vectors' edge lists and posting
     memberships, and scores them.
   - Implement the same in the simulation on the same sample at 300 000,
     finishing the wip if needed.
   - Write it once, shared if possible, so the three are scored by the same
     code.
2. **The sample and its truth.**
   - 10 000 vectors drawn with a fixed seed from the 300 000 prefix, in row
     space, so the three name the same vectors.
   - The exact 16 nearest of each among the 300 000 present, by brute force,
     computed once and cached in a file, shared by the three. If it does not
     fit in a few minutes on 8 cores, lower the sample toward 2 000 and say
     so.
3. **The groups' data:**
   - **Split after arrival:** the harness records each vector's posting right
     after its round is applied (the round's vectors only, one uint32 a
     vector), behind a switch (e.g. `PE_ARRIVAL_POSTINGS=<file>`), in both the
     base and the prototype harness. At scoring, compare with the final
     posting; a vector in a posting retired by a split counts as "split after
     arrival". Separate a merge or a reassignment if you can tell them apart.
     No product-code change in the base tree: harness only. The base is
     frozen.
   - **Completed:** the prototype marks the vectors its completion found badly
     covered, and those it completed, behind a switch that is off by default,
     and writes them out at the end. The simulation does the same.
   - **Far:** the far list of each real index; in the simulation, the same
     rule applied to its index.
4. **Quality at 0.99 at 300 000.** The short run has no points step. Make a
   script that grows base and prototype to 300 000 and keeps each index, then
   runs:
   - `TestHeal1MPoints` on it (its loads at 0.95 and 0.99 against the truth
     of the queries among the 300 000 present; check the truth file supports
     a prefix, or compute the 300 000 truth for the 1 000 queries);
   - the coverage test;
   - and then removes the index with a literal-path `find`.

   Name it `heal1m/diag/quality300k.sh <base|heal> <label>`, under
   `caffeinate -i -s`, with the 1.5-core busy guard and `DIAG_MARKER`-style
   marker handling, like `heal1m/diag/run300k.sh`. Plus
   `heal1m/diag/simcov300k.sh` for the simulation's coverage on the same
   sample, and a reader that prints one table: rows are the groups (all,
   last 10 %, split after arrival, completed, far), with their sizes;
   columns are base, prototype, simulation.

## Rules (hard)

- **No compiling, testing or linting while `pgrep -f chain-diag1` finds
  anything,** or `bash /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-check.sh`
  prints anything. Read the gate's output, not its exit code (it always exits
  0). The measuring chain runs until about 15:45.
- Do not edit `heal1m/diag/run300k.sh`, `chain-diag1.sh` or `sim300k.sh`:
  they are queued. Make new files.
- **Code rules:**
  - no bare `go` statement (use `enterrors.GoWrapper`);
  - no `fmt.Print*`;
  - no `binary.Read`;
  - no logrus `WithError`;
  - gofumpt.
- **Lint at the end, one after the other:** `~/go/bin/golangci-lint run ./adapters/repos/db/vector/postingedge/...`,
  then `./tools/linter_go_routines.sh`.
- **Files and processes:**
  - `rm` only with literal paths;
  - Python as `python3 -I -B`;
  - pkill/pgrep patterns must not contain `hnsw+pq`;
  - never `git stash`;
  - use `-trimpath`;
  - new binary names under `heal1m/diag/`, never the timed binaries' names.
- **Commits:** commit locally, in English, with no attribution. Do NOT push.
  - Prototype changes go on `feat/posting-edge-heal`.
  - Simulation changes go on `local/diag-insert`.
  - The base tree gets only the untracked harness. Tell me if you need the
    base binary rebuilt, and build it to a new name.
- **Do not touch:**
  - `/Volumes/v40bench/grow10m/index`, `smoke`, `v51smoke`, `hnsw10m` or
    `filter1m`;
  - `~/tmp`;
  - `~/Documents/datasets` (read only).
- **Indexes** go under `/Volumes/v40bench/heal1m/` with a `q300k-` prefix.
  Never run `heal1m/chain.sh`: its `clear_index` removes everything there.
- **Smokes:** each script at 30 000 once the gate is free, with all three
  checked end to end.
- **Bugs:** a bug you find gets a red test, then a fix, or the red test is
  pinned and reported loudly.

## Deliver

`heal1m/diag/agent-report-coverage.md`:

- the metric as the simulation defines it, with file:line;
- what you built, and where;
- the switches;
- the exact commands;
- the smoke's table;
- what is not comparable between the three.
