# crossbench: where the CPU of healing by blocks goes, and a block crossed as matrix operations

Brief: `pe-work/crossbench/brief.md`. Built on `local/crossbench` in `pe-work/crossbench/src` (from `3494282ba3`),
committed locally as `7dedc171e9` (not pushed, no stash). Nothing timed and nothing at 1M was run: compiles, the
no-index tests, smokes at 100k and every benchmark once with `-benchtime=1x`. The machine carried untimed heavy
jobs the whole time (load average 40 to 52 on 10 cores), so every time below is a smoke, not a measure.

## What was built

### Part 1: the CPU breakdown

- **`bench_sim_prof_test.go` (new).** With `PE_PROFILE=<dir>`, every arm of `TestSimHeal` writes its own CPU profile
  `<dir>/<arm>.pprof` (`runtime/pprof`, 100 Hz) from the start of the step `PE_PROFILE_FROM` (default `r1`; `b1` with
  no rounds) to the end of the arm; the arm's result gets `"profile": {file, from, steps, cpuSeconds, seconds}` (process
  CPU from the resource usage over the same window). Every sample carries three pprof labels: `parte` (cruce, votos,
  asentar, inversas, contabilidad, or fuera), `trozo` (25 pieces, below) and `paso` (b1…, r1…).
- **Where the labels go** (edits in `bench_sim_heal_test.go`, `bench_sim_heal2_test.go`, `bench_sim_code_test.go`):
  `h.tag(piece)` on the test goroutine (the goroutines `parallelBy` then starts inherit the label: `GoWrapper` uses a
  plain `go` inside, and user goroutines inherit labels at creation), `h.tagWorker(piece)` inside the workers of a
  block (`crossBlock`, `crossByCode`) and of the completions. The labels are contexts made once a step, so a switch is
  `pprof.SetGoroutineLabels` of a prebuilt context: a pointer store, no allocation. Without `PE_PROFILE` every call is a
  nil check and returns.
- **The pieces** (trozo → region of the counters):
  - `cruce/rank` (the ranking by code of a block: estimator, distances, heap) and `cruce/exactas` (exact comparisons
    of an exact arm) → crossAll;
  - `votos/recuento` (`vote`) → voteCpu; `votos/plan` (`planVotes` but `vote`, `enter`, `settle`) → none;
  - `asentar/deposito` (the exact reads of `flushPool`) → codeSettleCpu; `asentar/cercanos` (the brute force over the
    centroids of `completeBatch` and `complete`) → none (the counters time it on the wall clock only);
    `asentar/lote-rank`, `asentar/lote-exactas` (rule of the batch), `asentar/mal-rank`, `asentar/mal-exactas`
    (`complete=N/m`) → completionCpu;
  - `inversas/inversas` (an old candidate in `crossByCode`: `accepts`, the exact read, `offerAt`) → crossAll;
  - `contabilidad/oferta` (offers to deposits; offers of an exact arm), `contabilidad/bloque` (the rest of
    `crossBlock`) → crossAll; `contabilidad/deposito` (the offer of a deposit read to its list) → codeSettleCpu;
    `contabilidad/completar` (offers and selection of the completions) → completionCpu; `contabilidad/settle`,
    `/plan` (centroid plan), `/provisional` (`enter`), `/cierre` (close of a round), `/contadores` (`voteUsed`) → none;
    `contabilidad/llegada` (`arrive`: provisional lists, notices) → arrival cpu (the cost counts 0.69 instead);
  - `fuera/retirada` (`remove`), `fuera/medida` (checkpoints), `fuera/grafo` (centroid-graph searches, counters only).
- **Votes used vs not.** With a profile every recount is timed on its worker's clock (`voteRecountNanos`,
  `voteUsedRecountNanos` in the work JSON): the reader splits `votos/recuento` by that fraction, and also by the
  first-hop lists as `part2.py` does.
- **Real blocks for part 2.** With `PE_DUMP_BLOCKS=<file>` every arm draws `PE_DUMP_N` (64) blocks of the step
  `PE_DUMP_STEP` (that of the profile, else r1) by reservoir sampling with a fixed seed (the arm's name), as `plan`
  made them before crossing: postings, members then, pairs, ranking vectors. Written when each arm ends.
- **`profile.sh`** (steps `build`, `smoke`, `run1m`) and **`breakdown.py`** (reader; `--same` for the
  with/without-profile check; `--ref` for the counters of another run, e.g. `ref/codearms-1m.json`, a copy of the 1M
  chain's `heal/1m/codearms.json`). The reader decodes the gzipped pprof protobuf itself (no library, no
  `go tool pprof`) and gives, per arm: the five parts in ms a vector arrived, inside the cost the counters count and
  outside it, **scaled to the counters region by region** (the profile gives the split inside a region, the counter its
  total, so the inside column sums exactly to the counted cost) with the raw profile next to it; every piece, scaled and
  raw; each counter region against the raw profile (ratio); the coverage (profile CPU / process CPU of the window);
  step by step; the counters against `--ref`; and the top functions (own and cumulative) of every part.
- `openSim`, `simIndex.close` and `openNightStore` take `testing.TB` instead of `*testing.T` (so a benchmark can open
  the index); no behaviour change.

### Part 2: a block crossed as matrix operations

- **`bench_cross_matrix_test.go` (new)**, `BenchmarkCrossMatrix` with sub-benchmarks `<form>/1` (one thread) and
  `<form>/all` (every processor at once, each crossing the blocks from its own offset), forms: `hoy`, `cc`, `exact`,
  `dot-tiled` (the SIMD dot of the provider, a pair of postings at a time, recent vectors held in cache),
  `gemm-go-full|pairs` (hand-written pure Go, 4×4 register tile over 256×32 cache blocks), `gemm-gonum-full|pairs`
  (`blas32.Gemm`, GOMAXPROCS 1 in `/1`), `accelerate-full|pairs` (`cblas_sgemm`), `fastscan` (codes as a matrix:
  `kernelproto` FastScan blocks of 32 codes, query table from today's estimator), `select` (the top-32 heap alone over
  precomputed exact distances). `full` = one product of every recent vector with every member of the block (pairs not
  crossed computed and thrown away); `pairs` = one product per crossed pair of postings.
- Per form: ns a useful pair (one core's time), split into prepare / distances / select where the form keeps them
  apart, µs a block, share of hoy's 32 kept, share of the 16 nearest by exact distance kept, implied ms a vector arrived
  (ns × 31 681 for batch(i), × 80 808 for votes(i)) and the same with the preparation counted per estimator (38.07 and
  115.61 estimators a vector arrived), the completions of batch(i) at the same ns (58 640 code distances a vector), and
  computed/useful pairs of the full products. Logged as a markdown table (and written to `PE_CROSS_OUT`).
- **Blocks:** by default drawn from the index (`PE_CROSS_BLOCKS` 8 seeds, fixed RNG; G = 16; the seed's first-block
  pairs with every posting open; 5 % of each posting recent by a hash of the doc id). With `PE_CROSS_BLOCKS_FILE` (the
  dump of part 1) and `PE_CROSS_ARM`, the real blocks of that arm.
- **`crossaccel/` (new package):** `sgemm_accelerate.go` behind `//go:build crossaccel && darwin && cgo` (cgo,
  `-framework Accelerate`, a C wrapper around `cblas_sgemm` with `ACCELERATE_NEW_LAPACK`), `sgemm_none.go` (the stub:
  `Available = false`), `doc.go`. Without the tag the repo builds as before (`CGO_ENABLED=0 go build` checked).
- **`TestCrossMatrixKernels`** (no index): the three matrix products against a float64 dot (odd sizes, wider strides,
  a product into the middle of a larger matrix, untouched cells checked), FastScan against the estimator at 768 and
  1536 dims (1 600 bits). PASS with and without the tag.
- **`matrix.sh`** (steps `build`, `smoke`, `run1m`).

## How to run

Every step checks `timed-check.sh` and the lock first and refuses while a timed measure is on (`build`, `smoke`);
`run1m` refuses too, or waits with `PROFILE_WAIT=1` / `MATRIX_WAIT=1`, then puts up `timed-session.lock`, waits for
900 s of an idle machine, runs under `caffeinate -i -s`, and takes the lock down at the end. Clones are made with
`cp -c -R` and removed with `find <literal path> -type d -name index -prune -exec rm -rf {} +`.

```
W=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/crossbench
bash $W/profile.sh build            # bin/crossbench.test (gofmt, vet, -tags postingedgebench)
bash $W/profile.sh smoke            # 100k: plain and profiled runs, --same, reader -> smoke/
bash $W/profile.sh run1m            # 1M, timed: profile.json, prof/*.pprof, breakdown.md, blocks.json -> 1m/
bash $W/matrix.sh build             # bin/crossmatrix.test (cgo, -tags 'postingedgebench crossaccel')
bash $W/matrix.sh smoke             # 100k, -benchtime=1x: drawn blocks, and real ones if smoke/blocks.json exists
bash $W/matrix.sh run1m             # 1M, timed: drawn blocks, then the real r1 blocks of each arm if 1m/blocks.json
python3 -I -B $W/breakdown.py $W/1m/profile.json --ref $W/ref/codearms-1m.json   # what run1m does
python3 -I -B $W/breakdown.py A.json --same B.json                              # lists/searches/counters equal?
```

- **The 1M profile regime** (`profile.sh run1m`): both arms of the brief, the 10 bursts of 5 % as the chains, then 3
  rounds of turnover, the profile over r1–r3 (`PE_PROFILE_FROM=r1`), the cost and quality stops off
  (`PE_HEAL_CPU_MS=0`, limits 1000 %), 300 queries a checkpoint, `PE_ARRIVAL_MS=0.69`, `PE_DENSE=1`, the dbpedia 1M
  dataset, a clone of `/Volumes/v40bench/sim1m/index`. Knobs: `PROFILE_ARMS`, `PROFILE_ROUNDS`, `PROFILE_FROM`,
  `PROFILE_QUERIES`. Expected some 50 minutes after the idle wait (the chain took 45–51 min an arm for 30 steps; this
  is 13 steps an arm).
- **The 1M matrix run** (`matrix.sh run1m`): run it after `profile.sh run1m` so that `1m/blocks.json` exists; it runs
  the benchmark three times (drawn blocks; the real blocks of the batch arm; of the votes arm) with
  `-test.benchtime=${MATRIX_BENCHTIME:-2s}` and `VECLIB_MAXIMUM_THREADS=1`. Tables in `1m/matrix.md`,
  `1m/matrix-batch.md`, `1m/matrix-votes.md`. Some 20 minutes after the idle wait.
- One benchmark by hand: `cd src/adapters/repos/db/vector/postingedge && PE_DIR=<index> [PE_DENSE=1]
  [PE_CROSS_BLOCKS_FILE=... PE_CROSS_ARM=votes] VECLIB_MAXIMUM_THREADS=1 $W/bin/crossmatrix.test -test.run '^$'
  -test.bench 'BenchmarkCrossMatrix/accelerate' -test.benchtime 2s -test.v`.

## What the smokes gave

All at 100k (wiki-dpr e5, 768 dims, 411 postings, `PE_EXACT=1`), on a machine with load 40–52 from other untimed
jobs: the equalities are exact, the times only show that everything runs.

**Compile and lint.** `gofmt`/`gofumpt` clean; `go vet` clean with `postingedgebench` and with
`postingedgebench crossaccel` (cgo); `CGO_ENABLED=0 go build ./adapters/repos/db/vector/postingedge/...` builds;
`golangci-lint run --build-tags postingedgebench` (and with `crossaccel`): only the two old QF1001 notes
(`bench_sim_block_test.go:1501`, `bench_sim_test.go:1049`); without tags, three old `unused` notes in
`persistent_clocks.go` (used only by tagged files); `tools/linter_go_routines.sh` passes. No-index tests PASS:
`TestSimHeal(Offer|Settle|Part2|Pool|ProfNames)`, `TestCrossMatrixKernels` (with and without Accelerate).

**The profile does not change the simulation.** `profile.sh smoke` ran the two arms without a profile
(`smoke/plain.json`, 864 s); its profiled run I stopped to add the block dump, rebuilt, and ran the profiled
invocation by hand with the same environment plus `PE_DUMP_BLOCKS` (`smoke/prof.json`, 824 s). `breakdown.py
smoke/prof.json --same smoke/plain.json`: both arms equal in all 27 checkpoints, lists, searches and 36 counters that do
not depend on the clock. Both arms whole; 16 real blocks an arm of r1 in `smoke/blocks.json`.

**The reader** (`smoke/breakdown.md`), ms a vector arrived over r1–r3, inside the counted cost (scaled):

| | cruce | votos (all recounts) | asentar | inversas | contabilidad | counted cost + 0.69 |
| --- | --- | --- | --- | --- | --- | --- |
| batch(i) | 1.162 | – | 2.401 | 0.035 | 0.258 | 4.546 |
| votes(i) | 2.712 | 0.630 (0.019 plan a block by time, 0.020 by lists) | 0.000 (+0.018 nearest postings, outside) | 0.069 | 0.367 | 3.838 |

- Coverage of the raw profile against the process CPU of the window: 80 %. The parallel regions fall short of their
  counters (profile / counter: crossings 0.63 and 0.67, completions 0.59, votes 0.44), the single-thread ones do not
  (deposit read 1.16, arrival 0.90): the CPU profile of darwin, one process-wide timer (setitimer), loses samples
  where many threads run at once (my reading of these ratios, not checked further). Hence the scaling, region by
  region; the pieces with no counter
  (votes plan, centroid plan, settle loops, nearest-postings brute force) stay raw and are probably short too where
  they are parallel (the brute force). Samples with no label: 0.4–0.5 ms a vector, mostly the scheduler
  (`pthread_cond_wait`, `usleep`), little GC.
- The counters of the profiled run against the plain one, step by step: within ±3 % (noise of a loaded machine); the
  code distances identical.
- What the top functions already show at 100k (to be checked at 1M): in `cruce`, the estimator construction
  (`encodeRotatedQuery`, `maxAbs`, `RotateInto`) and its allocations (`spanInlineMarkBits.init`, `memclr`) weigh about
  as much as the distances (`weightedHamming*`); in `asentar` (batch), allocation (`mallocgcSmallScan…`, `madvise`)
  is visible next to the distances; `votos` is `vote.func1` and the sort of the voted list.

**The matrix benchmark** (`smoke/matrix.md` drawn blocks, `smoke/matrix-batch.md` and `smoke/matrix-votes.md` real
r1 blocks of each arm; every form once, `-benchtime=1x`): all forms run, `/1` and `/all`. FastScan gives the
estimator's distances exactly (largest difference 0; same 32 kept as hoy). Candidates a ranking vector: drawn blocks
2 497, real blocks 1 058 (batch) and 906 (votes), against 832 and 699 in the 1M chain — the real blocks are the
realistic ones. The 32 kept: `cc` keeps 0.61–0.67 of hoy's and 0.67–0.77 of the 16 nearest; hoy and FastScan keep
0.89–0.92 of the 16 nearest; every exact form keeps all 16 and 0.72–0.74 of hoy's. Computed / useful pairs of the
full products: 1.63 drawn, 3.64 and 4.50 real. Times are not to be read (one shot under load 50: `select` alone gave
5.6, 7.6 and 38 ns a pair in the three tables), but the order is plain (ns a useful pair, one thread, drawn / batch /
votes): the pure Go products (gemm-go at its better shape 490 / 753 / 568, gonum 3 455 / 3 095 / 3 379 and up to
14 300 for a full product) lose to the exact SIMD dot pair by pair (239 / 140 / 242; tiled 193 / 205 / 278, no
better); Accelerate at its better shape (7.7 / 28 / 39) is the only exact form at or below today's kernel (hoy 32 / 135
/ 123, of which preparing the estimator 4.8 / 40 / 27). Of the pure Go products the hand-written tile beats gonum 4 to 7
times. FastScan's scan alone (ns a pair minus its preparation) is 56 / 69 / 50 against hoy's 27 / 95 / 97: no verdict
under this load; its prototype preparation (estimator, reflection, `NewQuery`, all allocating: 62–145 µs a ranking
vector) is the larger part of it.

## Choices where the brief is silent

**Part 1**
- **Labels, not a function map.** `pprof` labels attribute cleanly here: `parallelBy` starts fresh goroutines
  (through `GoWrapper`) for every parallel loop, so they inherit the label of the test goroutine at that moment, and
  the workers of a block or a completion relabel themselves. I did not use `pprof.Do` at the call sites: it allocates
  a context and a label map a call, and the inverse offers switch per candidate. Instead the 25 label contexts are made
  once a step and switched with `pprof.SetGoroutineLabels` (a pointer store). How robust it is: every sample of the
  healing's own goroutines carries a piece; what cannot carry one is the background work of the runtime (GC mark
  workers, scavenger, idle Ms), which the reader shows as `(sin etiqueta)`; GC assists land in the piece that
  allocated. What is not robust is the sample count itself on this machine: in the smoke the parallel regions get
  0.44–0.67 of the CPU their counters (process resource usage around each region) measure, the single-thread ones
  0.9–1.2. So the reader trusts the profile for the split inside a region and the counters for its total (scaled
  columns, with the raw ones and the ratios printed next to them), and gives the coverage of the whole window.
  A function map would not have worked cleanly: `estimator.Distance`, `SingleDist`, `offerAt` and `topK.push` are shared
  by cruce, asentar and inversas, and `crossBlock`'s own loop holds both the ranking and the bookkeeping.
- **The regime:** the 10 bursts of 5 % as now, then 3 rounds, the profile over the rounds alone. In the 1M chain the
  CPU a vector of every round is flat from r1 to r20 (crossings of batch(i) 2.19–2.27 ms, votes(i) 5.92–6.26 ms,
  completions 2.74–2.76 ms), the bursts are not (b1 well above, then climbing), and the bursts must run because they
  leave the copy as the rounds find it. Three rounds are ~150 000 vectors arrived and tens of thousands of samples.
  Stops off so no arm ends before r3; 300 queries a checkpoint only to shorten the checkpoints, which are outside the
  pieces and decide nothing here. Note: the brief's 5.3 / 6.3 ms are cumulative over b1–r20 including cheaper bursts;
  the rounds alone cost more (≈5.66 / 6.7 ms with the arrival), and that is what this profile breaks down.
- **Where each piece goes,** beyond the brief's wording: `votos/plan` is all of `planVotes` but `vote` (and `enter`,
  `settle` inside it); for the centroid arm the plan is `contabilidad/plan`. The offers of the completions and of a
  deposit read are `contabilidad` (the brief puts "the offers to deposits and lists" there). The poolOffer to a recent
  candidate's deposit is `contabilidad/oferta`; only an old candidate's `accepts` + read + `offerAt` is `inversas`.
  The brute force over the centroids of the completions is `asentar/cercanos` (the brief lists the nearest-postings
  search under asentar) but the counters keep it out of the cost (wall clock only), so the reader puts it in asentar
  *outside* the cost. The centroid-graph searches of the completions are counters only: `fuera/grafo`. The deletes of a
  round are `fuera/retirada`. The simulated arrival is `contabilidad/llegada`, shown apart because the cost counts the
  given 0.69 ms instead.
- **Votes that plan a block vs not:** every recount is timed on its worker's clock (only with a profile); the reader
  splits `votos/recuento` by that fraction, and prints the split by first-hop lists (as `part2.py`) next to it.
- **Real blocks:** I added `PE_DUMP_BLOCKS` (not asked) because the smoke showed the drawn blocks are far denser than
  the healing's: 2 497 candidates a ranking vector against 832 (batch(i)) and 699 (votes(i)) in the 1M chain. A seed's
  first block with every posting open is the densest block there is; later blocks of a seed reach farther and many
  postings in them have settled. The dump changes nothing of the simulation (the `--same` check covers it).
- The reader is in Spanish (its tables go to bench-report.md, like `part2.py`); the Go logs and the matrix table are in
  English like the rest of the package's logs.

**Part 2**
- **The block:** `G = 16` (seed + 15 nearest by centroid), the pairs of `plan` for a seed's first block with every
  posting open, 5 % of each posting's members recent chosen by a hash of the doc id (≈12 of 241 at 1M), 8 blocks
  from seeds drawn with a fixed RNG. Plus the real blocks (above), 32 an arm at 1M. Every form ranks only the useful
  pairs (candidates of the crossed postings, not itself), as `crossBlock`; `cc` too (the brief's "all-against-all" read
  as all useful pairs), keeping 32 like the others although the cc arms keep 64.
- **Exact vectors** are copied to memory of the block's own (contiguous), as a loaded block would hold them; the
  simulation reads them from the mapped file.
- **The products** compute dot products and turn them into the provider's distance (`1 - dot`, clamped at 0, for
  cosine-dot; `-dot`; or with the norms for l2) inside the selection. `full` vs `pairs` both given: `full` wastes the
  pairs not crossed (computes 1.63× the useful pairs on the drawn blocks, 3.6–4.5× on the real ones), `pairs` uses
  small products (≈12 × 241 × d).
- **gonum** runs with GOMAXPROCS 1 in `/1` (its `Sgemm` spawns goroutines of its own otherwise); **Accelerate** with
  `VECLIB_MAXIMUM_THREADS=1` (one thread a product, as a healing worker would call it). `/all` runs every form on
  every processor at once, each worker on its own block: that is what Accelerate's shared matrix units (one a cluster)
  and the memory see in the healing, where all workers cross at once.
- **FastScan** (form 6) reads the query code of today's estimator by reflection (unexported fields of
  `CenteredBinaryRQDistancer`; prototype only), pads the query to whole 128-bit chunks for `kernelproto.NewQuery` (1 600
  bits → 1 664; `ScanBlock` never reads the padding), and recomputes the estimate with the true 1 600 dimensions in the
  estimator's order of operations: identical distances (0 difference at 100k; `TestCrossMatrixKernels` checks 1 536
  dims too). Its preparation (estimator + reflection + `NewQuery`, all allocating) is reported apart: a real kernel
  would build the table from the planes without reflection and without allocating.
- **Implied ms a vector arrived:** ns a pair × the code distances a vector arrived of the 1M chain (b1–r20: 31 681
  batch(i), 80 808 votes(i)) as the brief says; and, since the preparation is per ranking vector and the drawn blocks
  have 3× the candidates a ranking vector of the healing's, a second column that counts the preparation per estimator
  (38.07 and 115.61 a vector arrived). The completions of batch(i) rank 58 640 code distances a vector with the same
  kernel: a column gives them at the form's distance+select ns (not achievable by a product unless the completed
  vectors of a posting are crossed together).
- **The cgo package** is its own package under `postingedge/crossaccel` with a stub for every other build (a cgo file
  cannot be a `_test.go` file); the bench file imports it without a tag and skips the Accelerate forms when
  `crossaccel.Available` is false.
- `openSim`/`close`/`openNightStore` now take `testing.TB` so the benchmark can open the index.
- The scripts and the reader live in `pe-work/crossbench/` as the brief places them, outside the repository: they are
  not in the commit. `ref/codearms-1m.json` is a copy of `heal/1m/codearms.json` (the scratchpad is cleaned at
  midnight).

## For whoever runs the timed part

- Order: `profile.sh run1m` first (it also draws `1m/blocks.json`), then `matrix.sh run1m`. Both put up the marker,
  wait for 15 idle minutes and run under `caffeinate`; both remove their clones and the marker at the end.
- The binaries in `bin/` are built from `7dedc171e9`; `profile.sh build` / `matrix.sh build` rebuild them.
- The vote recounts of votes(i) cost ~7 ms a vector arrived at 1M in the chain, outside the counted cost; the profile
  shows them as `votos/recuento`, with the share that planned a block next to it.
