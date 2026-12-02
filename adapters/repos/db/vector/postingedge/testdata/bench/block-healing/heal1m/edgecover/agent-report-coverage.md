# Edge coverage by group at 300 000: base, prototype and simulation (report)

Brief: `heal1m/diag/brief-coverage.md`. I wrote the code, the scripts and the
reader, and smoked all three end to end at 30 000. **I did not run the
measuring runs.** I did compute the shared truth at 300 000 once
(`heal1m/diag/cov300000-truth.bin`): it is a cached precomputation that the
three runs read, and it shows the sample fits the time budget (see 4).

Paths are relative to `/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch`
unless they are absolute.

## 1. The metric, as the simulation defines it

**Edge recall** (`simTimeEdge`, `diag/src/.../postingedge/bench_sim_edgerecall_test.go`, wip `a0d90c3095`):

- **The definition:** `:51-61`. The metric is per vector, then averaged.
- **Exact neighbours:** the 16 nearest among the vectors present, the vector
  itself left out. They are found by brute force with the index's distance
  (cosine) (`edgeExact`, `:300-370`; self skipped at `:330`).
- **The list:** the entries of the vector's row (`s.to[v*16 : v*16+h.held[v]]`, `:205`).
- **Capacity:** the edges *today's* index gives the vector (`h.pristine.deg[v]`,
  `:207`). Today's index is the dense 1M index the simulation copies, so the
  capacity is the same number in every arm.
- **Recall:** `min(den, |list ∩ exact16|) / den`, with `den = min(16, capacity)`
  (`simTimeEdgeRecallOf`, `:236-278`; `den` at `:264`).
  - Capacity 0: the vector is left out and counted apart ("skipped").
  - An empty list: the vector counts at 0 and is counted apart too.
- **RecallOther:** the same, against the 16 nearest among the vectors of
  *other* postings (`:341`: `p != own[i]`).

**How a neighbour in the vector's own posting counts:**

- **Recall:** it is among the truths and is a miss, unless the list holds it.
- **When a list holds own-posting entries:**
  - In the simulation a settled list holds none. With the default "edges" rule
    the list becomes its edges alone and own-posting entries go
    (`bench_sim_heal_test.go:86-95`, `settle` `:1276-1281`).
  - Today's insert never writes one (`reach/src/.../grow.go:2324`:
    `if st.side.postingOf[u] == p { continue }`).
  - So only a later split, move or merge can put one in a list.
- **RecallOther:** an own-posting neighbour is not among its truths.
- **Reach (mine, not the simulation's):** an own-posting neighbour among the
  exact 16 counts as found. Reach = |exact 16 ∩ (list ∪ own posting)| / 16,
  because a search that loads the posting scans every member.

**"Covered" in the completion** is a matter of crossed postings, not of edges:

- **The simulation** (`complete=16/1`, `bench_sim_heal2_test.go:610-623`, detection `:641-659`):
  - It takes the 16 postings nearest to the vector by the cosine of every
    centroid, found exactly.
  - A posting is "missing" if it is not crossed with the vector's posting since
    that posting last changed. The own posting counts as crossed (`:652`).
  - 1 or more missing makes the vector badly covered (`:672`).
  - **Every** badly covered vector is then completed (`:765-777`).
- **The prototype** (`healwt/.../grow_heal_complete.go:22-46`, `detectSome` `:195-255`, `healMissing` `:178-189`):
  - The same rule, but the 16 nearest come from the centroid graph (`:224`), not
    exactly.
  - The posting that settled counts as crossed too.
  - A completion whose block is dropped is found again from the start.

## 2. What I built, and where

### The scoring, one file shared by the three

`bench_heal1m_covscore_test.go`. The master is
`heal1m/harness/postingedge/bench_heal1m_covscore_test.go`. The simulation has
a committed copy that is identical byte for byte (md5
`1427e4ba88bfbe03e6733be0ecea5664`). `buildcov.sh sim` refuses to build if the
two differ.

It has:

- **The metric:** `edgeCovScore`, all three measures.
- **The groups:** `edgeCovGroups`.
- **The sample:** `edgeCovSample`, seed 20261202, places in row space.
- **The brute force:** `edgeCovBrute`, with ties broken by row; tiles over
  `enterrors.GoWrapper`.
- **The truth file:** format, writer and reader.
- **The far rule of `far.go`:** `edgeCovFarOf`, the same histogram, 3 ×
  median, at most 1 024, at least 1 000 vectors.
- **The JSON output.**
- **Tests:** `TestEdgeCov{Sample,Brute,TruthFile,Score,FarOf}`. They pass in all
  three binaries.

### The sample and its truth

`TestSimCoverageTruth` (`diag/src/.../bench_sim_coverage_test.go`), run over an
APFS clone of `/Volumes/v40bench/sim1m/index`. It takes:

- **The sample:** 10 000 places of the 300 000 prefix. Row = `simOrder(990000)[place]`
  = `nightOrder(990000)[place]`.
- **23 far candidates:** distance to their own centroid in the simulation's
  layout ≥ 2 × the median. 22 of them are far by the rule at 3 × the median.
  The far vectors of each real list are then scored too: a random sample holds
  ~0–1 of them.
- **The truth of each:** its 512 nearest among the 300 000, in rows, with
  distances. 512 is more than any posting holds (the threshold is 360), so the
  16 nearest of the *other* postings are exact for every index. A vector short
  of 16 is flagged `otherShort` and left out of RecallOther.
- **Today's capacity:** the vector's degree in the copy.

**Size:** 41 MB.

### The groups' data

**Split after arrival** (harness only, base and prototype):

- **The record:** with `PE_ARRIVAL_POSTINGS=<file>`, `TestHeal1MGrow` reads
  each vector's posting after its round's Flush. That is outside the round's
  time, under `p.mu.RLock`. The base's 10 000 are read once the base is built.
  The file holds one uint32 a place.
- **The classification, at scoring:**
  - **split:** the arrival posting is retired and the final posting id is
    larger (a split gives new ids);
  - **merged:** the arrival posting is retired and the final id is smaller;
  - **moved:** the arrival posting is still live but not the final one.
- **What the smokes show:** `meta.Merges` = 0 and moved = 0 in both, so here
  every change is a split.
- **What does not count:** a split inside the vector's own round.

**Completed:**

- **The prototype** (commit `a60c719c8a` on `feat/posting-edge-heal`, local):
  - `healConfig.markCompletions` is off by default.
  - `detectSome` marks the vectors found badly covered.
  - `runClocked` marks those that ranked in a completion block once it is
    applied.
  - `Persistent.healCompletionMarks()` returns both sets.
  - The harness writes them after `Settle` with `PE_HEAL_MARKS=<file>`.
  - **Test:** `TestPersistentHealMarksTheCompletions`. The index heals
    identically with the marks on or off, every completed vector was found bad,
    and none is a base vector. The heal set passes under `-race`.
- **The simulation** (commit `00cbf7329a` on `local/diag-insert`):
  - `simHeal.covMarks` is nil by default.
  - `complete()` marks every badly covered vector, and it completes all of them.

**Far:**

- **The real indexes:** their own `g.far.members`, read from `far.json` on open.
- **The simulation:** the same rule over the 300 000 present in its layout, at
  settle.

### Harness (untracked masters, laid over by `-overlay`; nothing written into base or healwt)

- `bench_heal1m_test.go`: `PE_ARRIVAL_POSTINGS`, `PE_HEAL_MARKS`, a `marks` hook.
  It stays self-contained, so `heal1m/build.sh` and `install-harness.sh` still
  build. I vetted nextwt with the new masters.
- `bench_heal1m_heal_test.go`: `PE_HEAL_MARKS` sets `markCompletions`, plus the hook.
- `bench_heal1m_coverage_test.go` (new): `TestHeal1MCoverage`.
  - It opens an **APFS clone** of the settled index the way Points does, with no
    cycles and no maintenance.
  - It reads `side.postingOf`, `retired`, the far list, and each scored
    vector's list from its posting's edge row.
  - It scores with the shared code and writes `coverage.json`.

### Simulation

`PE_TIME_COVERAGE=<truth>` with `PE_TIME_COVERAGE_OUT=<json>`. Before the run,
`TestSimTime` checks:

- one part-4 run;
- dense doc ids;
- `MaxArrivals` equal to the prefix;
- for every scored place, its row and today's capacity.

At the `settled` checkpoint it scores, in no clock. Its own results are
unchanged: the 30k run gives the same as sim300k's smoke, and it is
deterministic across two runs.

### Scripts and reader (in `heal1m/diag/`; `run300k.sh`, `chain-diag1.sh`, `sim300k.sh` and `build.sh` untouched)

- `buildcov.sh base heal sim` builds three binaries, `-trimpath`, with `.src.txt`
  provenance:
  - `postingedge-covbase.test` (reach/src `771c5546e0` + overlay);
  - `postingedge-covheal.test` (healwt `a60c719c8a` + overlay);
  - `simcov300k.test` (diag/src `00cbf7329a`).
  - None matches the pattern `timed-check.sh` looks for. `postingedge-diagheal.test`
    and the vh1 binaries were not rebuilt.
  - **The base binary was rebuilt to a new name**, `postingedge-covbase.test`,
    because the harness changed. The base tree itself is untouched.
- `quality300k.sh <base|heal> <label>`:
  - The guards of `run300k.sh`: `caffeinate -i -s`, refused if the gate prints,
    the 1.5-core busy wait, `DIAG_MARKER=1`, ≥ 16 GiB free, no `q300k-*` left.
  - The grow: chain.sh's `ours` invocation, with `PE_N=300000` and the two
    switches.
  - An APFS clone of the index.
  - `TestHeal1MPoints` on the index. `truth-dbpedia-1000q.bin` supports a
    prefix: it keeps every vector that was among a query's 10 nearest when it
    arrived, with its place. Points uses present = `meta.Live`, so the 10
    nearest among the first 300 000 are exact.
  - `TestHeal1MCoverage` on the clone.
  - Both are removed with a literal-path find, also on exit.
  - Results: `heal1m/diag/q300k/<label>/`.
- `simcov300k.sh truth` and `simcov300k.sh run <label>`. `SIMCOV_N=30000` makes
  the smoke.
  - The run is sim300k.sh's exact invocation plus the coverage environment.
  - It uses its own clone of the ahead cache, `cov-ahead16-1m.bin`, so it never
    writes sim300k's.
  - Results: `heal1m/diag/simcov/<label>/`.
- `cov300k.py --base q300k/<b> --heal q300k/<h> --sim simcov/<s>` prints:
  1. **the table:** the groups × base, prototype and simulation, with sizes;
  2. RecallOther, Reach and mean entries;
  3. the same vectors scored in all three (for example the prototype's split
     group);
  4. quality at 0.95 and 0.99;
  5. each index's facts and the not-comparable notes.

## 3. The switches (all off by default)

| Switch | Where | What |
|---|---|---|
| `PE_ARRIVAL_POSTINGS=<file>` | harness `TestHeal1MGrow` (base and heal); read by `TestHeal1MCoverage` | posting of each vector after its round |
| `PE_HEAL_MARKS=<file>` | harness heal (needs `PE_HEAL`) → `healConfig.markCompletions` | badly covered and completed, written after `Settle` |
| `PE_COV_TRUTH`, `PE_COV_OUT` | `TestHeal1MCoverage` | the truth, and the output |
| `PE_COV_PREFIX/SAMPLE/K` | `TestSimCoverageTruth` | 300000 / 10000 / 512 |
| `PE_TIME_COVERAGE`, `PE_TIME_COVERAGE_OUT` | `TestSimTime` | score the run at settle; turns on `simHeal.covMarks` |
| `QUALITY_N`, `SIMCOV_N` | scripts | the prefix: 300000 for the runs, 30000 for the smoke |
| `DIAG_MARKER=1` | scripts | the marker, taken down only if still its own |

## 4. The exact commands for the main session

Already done: the binaries are built from the committed trees, and the truth is
cached (`cov300000-truth.bin`, 70 s; brute force 64 s for 10 023 × 300 000 on
10 cores, so the sample stays at 10 000).

```bash
DG=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag
DIAG_MARKER=1 bash $DG/quality300k.sh base b1     # est. ~8-10 min (grow) + ~1 min
DIAG_MARKER=1 bash $DG/quality300k.sh heal h1     # est. ~21 min (p0/p1 grew 300k in 21 min) + ~1 min
DIAG_MARKER=1 bash $DG/simcov300k.sh run s1       # est. ~6-7 min (as sim300k run)
cd $DG && python3 -I -B cov300k.py --base q300k/b1 --heal q300k/h1 --sim simcov/s1
```

- **If a binary is rebuilt:** `bash $DG/buildcov.sh base heal sim`.
- **The truth again:** `bash $DG/simcov300k.sh truth`. It is kept if the
  prefix, sample, K and seed are the same.
- **Never run these with `heal1m/chain.sh`.** Its `clear_index` removes every
  directory under `/Volumes/v40bench/heal1m`.

## 5. The smoke (30 000, final binaries; `heal1m/diag/smoke30k-coverage-table.txt`)

**Runs and results:**

- **Runs:** `quality300k.sh base smoke30k-b` (27 s), `heal smoke30k-h` (2 min),
  `simcov300k.sh run smoke30k-s` (56 s), all with truth `cov30000-truth.bin`.
- **Clean-up:** the indexes and clones were removed, and both
  `/Volumes/v40bench/heal1m/` and `sim1m/clonecov300k/` are empty.
- **An earlier smoke:** `smk30k-*`, run with the pre-commit binaries, whose only
  code difference was an unused function. It gave the same picture.

Edge recall (`simTimeEdge`), mean (measured):

| group | base | prototype | simulation |
|---|---|---|---|
| all | 0.6912 (9224) | 0.7048 (9224) | 0.9305 (9224) |
| last 10 % | 0.8168 (951) | 0.7041 (951) | 0.9332 (951) |
| split after arrival | 0.6500 (6315) | 0.6944 (6572) | n/a (0) |
| completed | n/a (0) | 0.6693 (1126) | 0.9155 (7307) |
| far | 0.2902 (2) | 0.2188 (2) | 0.0670 (2) |

**Sizes** (in the group / measured / no edge / capacity 0 / absent):

| group | base | prototype | simulation |
|---|---|---|---|
| all | 10000/9224/720/776/0 | 10000/9224/742/776/0 | 10000/9224/82/776/0 |
| split | 6807/6315/455/492/0 | 7086/6572/496/514/0 | 0 |
| completed | 0 | 1373/1126/274/247/0 | 7530/7307/80/223/0 |

**Reach (all):** base 0.8616, prototype 0.8748, simulation 0.8276. **Mean list
length:** 7.35, 7.39 and 14.23.

**Quality after settled:**

| | 0.95 | 0.99 |
|---|---|---|
| base | ef 10, 8.24 loads | ef 31, 14.74 loads |
| prototype | ef 10, 8.29 loads | ef 29, 14.13 loads |

**Counts:**

- **The prototype's completion** found 4 109 vectors badly covered and completed
  all 4 109.
- **The simulation** completed 22 503 of its 30 000 arrivals.

**The checks hold:**

- everything is present (absent 0);
- the far lists are scored whole (far not scored 0);
- recent left 0;
- merges 0, moved 0;
- the three were scored with one truth.

At 30 000 this is an illustration only, as the next section says.

## 6. What is not comparable between the three

**The capacity, and with it the simulation's recall itself:**

- The denominator is today's capacity: mean 7.24 at this prefix, about the
  base's own list length (7.35).
- The simulation's lists are twice as long (14.2) because its postings are tiny.
  Its min(den, hits)/den then saturates, so its Recall and RecallOther are
  inflated relative to the real indexes.
- At 300 000 its postings hold ~73 members against ~250 for the real indexes;
  expect the same bias, smaller.
- **Reach** (/16, own posting counted) is the measure least tied to layout. It
  puts the simulation *below* both real indexes at 30 000.

**The layout:**

- The simulation has today's final 1M layout from arrival 0: 4 107 postings,
  no split, no move. Its "split after arrival" and "moved" groups are empty.
- Its completion sees far more uncrossed postings (75 % of arrivals completed,
  against 20 % in the prototype).
- Use table 3 of the reader, the same rows scored in each index, to compare like
  with like.

**The base's 10 000:** the harness builds them outside the clock and the
simulation heals them. The group "past the base" leaves them out.

**Far:** the real indexes use each one's own list. The simulation uses the rule
over its layout. Far vectors that a real index lists but the truth lacks are
counted as `farListedNotScored`; 0 in the smokes.

**Completion detection:** the prototype uses the centroid graph (approximate);
the simulation finds the nearest postings exactly.

**Quality:**

- The two real indexes give TestHeal1MPoints against the truth over the vectors
  present.
- The simulation's line is its own interpolated grid over 4 107 postings. Its
  ef and loads are not comparable, and the reader says so.

**When the split is recorded:** after the round's Flush. A split inside the
vector's own round does not count.

## Not done or open

- **Bugs:** I found none. The heal tests under `-race`, lint and the goroutine
  linter pass in healwt; lint (with `--build-tags postingedgebench`), the
  goroutine linter and the no-index tests pass in diag/src.
  - The harness files are not linted by golangci (they are overlay only). They
    pass `go vet` with overlay and gofumpt.
- **The wip of `a0d90c3095`:** I did not need to finish it. It now lints clean
  and its no-index tests pass. Its `PE_TIME_EDGE_RECALL` run path was not
  smoked.
- **Smoke directories left:** `heal1m/diag/q300k/{smk30k-base,smk30k-heal,smoke30k-b,smoke30k-h}`,
  `heal1m/diag/simcov/{smk30k-sim,smoke30k-s}`, `cov30000-truth.bin`.
- **Nothing pushed.**
