# Brief: the prototype against the simulation, step by step in code, what a split does, and the bytes written

READ-ONLY. You compile nothing, run no tests, and start no process heavier than
`git`, `grep` or a short `python3 -I -B` over JSON files. A timed measuring
chain runs on this machine until about 15:45; do not disturb it. Report in
English; the main session reports to the user in Spanish.

## Context

The block-healing prototype is on branch `feat/posting-edge-heal`, worktree
`/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/healwt`, package
`adapters/repos/db/vector/postingedge`. It is meant to implement the form that
worked in the simulation:

- arrival without a search, with notices;
- votes (i), G = 16, threshold 0;
- completion of the badly covered (16/1);
- crossing by code with deposits of 16, exact reads only at settling;
- the estimator kept;
- the brake.

The simulation is `TestSimTime` part 4 and its `simHeal`, in
`/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/diag/src`, same package,
branch `local/diag-insert` (files `bench_sim_*_test.go`).

The prototype's design note is `block-healing-design.md` in the healwt
package. It marks every choice where the simulation is silent as "mine".

**At 1M the prototype settles with +33.5 % loads at recall 0.99 against
today's base** (94.27 against 70.59; +4.7 % at 0.95). In the simulation the
same form stayed within the base's range at 0.99. The prototype does not
reproduce the simulation in quality. The simulation never split postings; the
real index does (from 43 postings at 10 000 vectors to ~4 100 at 1M; a posting
splits at 360 members).

## Questions (answer each with file:line on both sides)

1. **The five steps (plus the brake), each in the simulation and in the
   prototype:** is the prototype the same? List every difference, however
   small:
   - order, thresholds, capacities, which code;
   - which vectors take part;
   - when lists are written;
   - what is exact and what is by code;
   - tie rules;
   - what is kept in memory and what is re-read.

   Above all the **completion of the badly covered**. The user describes it as
   "the full check (batch rule, 256 postings) for the badly covered". Find out
   what the simulation's `complete=16/1` actually does:
   - how "badly covered" is decided;
   - how many postings the check looks at (16? 256?);
   - by what rule the candidates enter.

   Then say exactly what the prototype does instead. The design note says the
   prototype takes the 16 nearest postings from the centroid graph, not
   exactly.
2. **Splits, merges and reassignments while healing:** what happens, in the
   prototype, to each of these when a posting splits:
   - **the votes:** `hp.voted`, `votedAt`, counts that name the old posting;
   - **the notices;**
   - **the pending recents:** their deposits, kept estimators, provisional
     lists, `crossed` sets;
   - **`settled`, `self`** and the pairs already crossed;
   - **the completions waiting;**
   - **the blocks in flight** that hold the old posting.

   Do recent vectors that move to a half ever get crossed with the postings
   their old posting had already crossed with? Do old vectors of a half keep
   lists that are now missing neighbours that came in the other half? Does a
   split mark the halves as needing healing, or are they treated as settled?
   Compare with what today's insert does at a split (the base:
   `growIndex`'s split path and its `RepairEdges`/reassign, if any).
3. **Bytes written:** the prototype wrote 47 458 B per vector by the process
   at 1M, and today's base 27 592.
   - **The counters of both 1M runs** are in
     `/Users/abdel/Documents/Projects/hnsw+pq/wt-posting-edge-index/adapters/repos/db/vector/postingedge/testdata/bench/block-healing/heal1m/{base-a,heal}/result.json`:
     `healCounts` has `listsWritten`, `blockRowWrites`, `blockJournal`,
     `blockPendingLog` and `marksWritten`; `indexCounters` has the index's own.
   - **Say how many times each vector is rewritten,** and what: the whole
     record with the exact vector or the code, only its edges row, its whole
     posting's edges row, the journal, the pending log. Follow the write paths
     in code: `apply`, `write`, `edgeStore.settle`/`writeRow`, `endStep`, the
     journal, `Flush`/`sync`, and the arrival without a search (what does it
     write for a vector that a base insert would not, and the other way round).
   - **Give a per-vector byte budget** for both, as far as the counters allow,
     and name what the counters do not cover: lsmkv WAL, segment flushes and
     compaction. The system wrote 74 361 against 31 317 by ioreg.

## Deliver

`/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/agent-report-codecheck.md`,
with one section per question:

- each difference marked by its likely effect on edge quality, from reading:
  none, small or large, with why;
- which differences could explain +33 % loads at 0.99 and near-nothing at
  0.95, ranked;
- for each, a cheap way to confirm it with a measure.

Do not fix anything. If you see a bug, describe it with file:line and a
scenario. The main session writes the red test.
