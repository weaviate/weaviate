# heal: parts 3 and 4 of the healing by blocks at 1M (behaviour in time; from scratch against HFresh): what was built, the pieces check, the smoke, and every choice

Brief: `heal/brief-part3.md`. Spec followed: the pre-registration of 30 November 08:08 ("partes 3 y 4"), its amendment of 1 December 05:10 (which wins where they differ), the variant by demand (08:24, 09:54, the 11:58 amendment and the ef 80 of the demand verdict) and the code arms (00:15; form (i) = `code16`). Nothing timed was run and nothing at 1M was run. Every compile, test and lint was preceded by `timed-check.sh` (always empty, never a marker). Committed on `local/diag-insert` in `$S/diag/src` (end of this file); not pushed; no `git stash`; no `rm` of a variable target.

## What was built

**`TestSimTime`**, new file `adapters/repos/db/vector/postingedge/bench_sim_time_test.go` (build tag `postingedgebench`):
- **Runs** (`simTimeSpec`, parsed strictly, `TestSimTimeSpec` covers 7 good and 27 bad words):
  - part 3: `batch16:w8:r1:recent`, `votes16:w8:r0.5:touched`, `demand:w8:r2` (no policy word for demand);
  - part 4: `zero:batch16:w4:recent`, `zero:votes16:w8:recent`, `zero:demand:w8` (demand always with the boot there);
  - the pieces check: `pieces:batch16`, `pieces:votes16`.
  - `batchK` = `0.5:hoy:16:batch=100:codeK`, `votesK` = `0:hoy:16:votes:complete=16/1:codeK`, K 16 (form (i)) or 32 (form (ii), kept for the amendment's "if the votes are on the edge, run their (ii)"); `demand` = `both:80`.
  - W is `w1`…`w64`; the rate `rR` is a plain decimal (`r0.5`, `r1`, `r2`), the multiplier of anchor × W; the anchor is `PE_TIME_ANCHOR` (241).
- **The step and the clock.** A step plans one round of blocks with the seeds in the policy's order, capped at 8 × W blocks (`simHeal.maxTasks`), and runs it as `TestSimHeal` does (`roundOfBlocks`: crossing, stop rule, completions, deposits). The clock advances the step's healing CPU / W. Then the vectors due up to the new clock arrive with `simHeal.arrive` (provisional list and notices, unchanged).
- **Healing CPU of a step** = crossings + completions + deposit reads on settling + the votes' share that planned a block (vote CPU × used lists / all lists of the step, as `part2.py` counts it) + the CPU of the centroid-graph searches (detection, batch rule, coverage); by demand, its crossings + own searches + the graph searches of the coverage rule of the vectors that arrived (charged to the next step); the boot's crossings. Arrival CPU is recorded apart and is in no clock. I checked the definition against the amendment's numbers: from `1m/codearms.json`, b1–b10, it gives 4.157 ms (batch (i)) and 5.011 ms (votes (i)), exactly those of the amendment.
- **Start and arrivals.** Part 3 starts from `TestSimHeal`'s b0 (the older half, 495 000 at 1M), the newer half arrives in `TestSimHeal`'s order; part 4 from the empty index (`h.start(arm, 0)`), all 990 000 at 9 058/s (`PE_TIME_ZERO_RATE`).
- **Traffic, policies, demand, boot, checkpoints, measures, cuts:** as the spec says, with the choices listed below.
- **Pieces mode** (`pieces:mech`): the 10 bursts arriving whole, each healed by uncapped rounds (`maxTasks` 0) with the order of seeds of the pre-registration and no traffic, checkpoints labelled as `TestSimHeal` (`b0 start`, `bN arrived`, `bN healed`).
- **JSON**, one file per invocation (`PE_OUT`, rewritten after every checkpoint): the config, the query split, today's curve, and per run its word, rate, arrivals, end-of-arrivals clock and backlog, settle clock, how it ended or was cut, and every checkpoint with: clock (and the second reading in part 4), arrived, present, the global curve (`search`, the same struct as `TestSimHeal`), the gate against today when the set is whole, the lists (`simHealLists`), the recent-neighbour queries (how many, recall and recent recall at ef 20 and 160), the backlog (recent, open postings, oldest wait, pending share of the index and of the arrived), the waits (all and since the last checkpoint: p50, p90, p99, mean, max), the cost (healing CPU and its parts, postings loaded, blocks, steps, idle steps, arrival CPU, traffic, triggered and dropped, own searches, CPU in records of more than 1 000 postings), the cumulative work of the blocks (forms) or how the recent vectors were healed (demand), and the HID idle seconds and unix time, as the other tests record them.

**Changes to the existing code**, all neutral when unset, all checked (below):
- `simHeal.maxTasks` (cap of blocks a round in `plan` and `planVotes`), `simHeal.old` (told every recent vector that becomes old, in `settle` and `simDemand.healed`), `simHeal.inOrder` (an arrival hands its ids, already in arrival order, to `simIndex.provisionalOf`, which skips going through the whole copy and counting the notice holders; `provisional` itself is now `provisionalOf(…, nil, …, true)`), `simHeal.near` + `knowNearest`/`nearestKnown`/`nearestPostings` (the brute force of the completions' detection, factored out unchanged, and found ahead once an invocation for the vectors that arrive; the completions read it instead of finding it again).
- `simIndex.parallelBy` starts only as many goroutines as there are chunks, and runs a single chunk on the caller's goroutine (same calls of `f`, same results). The time engine has steps of one block, many per second, and waking ten threads per call was the largest cost in a profile.
- Two pre-existing `QF1001` lint notes (De Morgan) in `bench_sim_block_test.go` and `bench_sim_test.go`, rewritten equivalently so the lint is at 0 issues.

**A bug found and fixed (regression test included):** `simHeal.checkpoint` copied the work as a struct (`copied := *work`). The centroid-graph counters (`GraphDetect`, `GraphBatch`, `GraphCover`) are pointers that `simNearestGraph.plus` adds to in place. So every checkpoint taken inside a healing (`PE_HEAL_MID_MS`) of an arm that completes went on changing until the last of its burst. Found by reading the code while writing the clone of the work for `TestSimTime`. No chain is affected: `PE_HEAL_MID_MS` was used only in one `heal.sh` smoke, with an arm that does not complete (`0.5:hoy:8`), and the 1M results have no `healing` checkpoints. Fix: `simHealWork.clone`, used by both tests. `TestSimHealWorkClone` shows that a struct copy changes with the work (the old way) and that a clone does not.

**`$S/heal/time.sh`**, with the steps `build` (`heal/time.test`, `-trimpath`, after the gate), `pieces`, `smoke`, `mini1m`, `part3-batch` (27 runs), `part3-rest` (9 votes + 3 demand + the repeat; `TIME_ALL_W=1` for 27 + 9), `part4-1m` (6 runs; `PART4_POLICY`, default `recent`). The 1M steps follow `part2.sh`: the gate (or `TIME_WAIT=1`), the deadline (`TIME_DEADLINE`), the marker `timed-session.lock`, the 900 s idle wait, a `cp -c -R` clone of `/Volumes/v40bench/sim1m/index` into `/Volumes/v40bench/sim1m/clonetime/index` (cat-warmed), the run, the reader, the touched runs once more into `NAME-again.*` (`TIME_NO_AGAIN` to skip), the clone removed with `find <literal> … -exec rm -rf {} +`, the end file `heal/end-NAME-1m.txt`, the marker down. `caffeinate` is the caller's. Results: `heal/1m/time-{mini,part3-batch,part3-rest,part4}.{json,log,md}` and `-points.json`.

**`$S/heal/time.py`**, the reader (Spanish, the report's style): per run the checkpoint table, the end-of-arrivals line (gate against today, backlog, recent recall), time to good at 20 % and 10 % of the run's settled loads, time to settled and the waits; for part 4 the instants table with the estimated latency (warm and cold line of the grown index, flagged as extrapolated outside 18.7–72.4 loads) next to HFresh at the same recall (1M, one by one: 3.40/51.96 ms at 0.95 and 15.21/182.11 at 0.99, from the demand verdict's table; all are options). Across runs: the maximum-rate bracket by mechanism, W and policy (with the pending share at each rate), whether W only rescales (by the amendment's rule), the repeat's movement, and which policy wins. `--same` (the pieces check against a `TestSimHeal` JSON, or two `TestSimTime` JSONs), `--touched`, `--dump`.

## The pieces check: the same

`time.sh pieces` (100k clone, `PE_EXACT`, 300 global queries). `TestSimHeal` ran with the two forms (i) over the 10 bursts (`PE_HEAL_ROUNDS=0`), and `TestSimTime` with `pieces:batch16,pieces:votes16`. The reader's line, with the final binary (the cache of the nearest postings, `inOrder` arrivals and the new `parallelBy` all active):

> pieces:batch16 frente a 0.5:hoy:16:batch=100:code16 de TestSimHeal: igual en las 21 medidas comunes (21 y 21), de b0 a b10, las 10 ráfagas: las listas y las búsquedas
> pieces:votes16 frente a 0:hoy:16:votes:complete=16/1:code16 de TestSimHeal: igual en las 21 medidas comunes (21 y 21), de b0 a b10, las 10 ráfagas: las listas y las búsquedas

It was also the same with the binary before the cache. The no-index tests (`TestSimTimeSpec`, `TestSimHealWorkClone`, `TestSimHeal{Offer,Settle,Part2,Pool,BatchDraw}`, `TestSimDemandSpec`) pass. Logs: `heal/time-pieces.out`, `heal/smoke-time/pieces-*`.

## Part 4 smoke (done first, as the coordinator asked; interim report sent)

The exact six words of `part4-1m` at 100k (all 100 000 vectors arriving at 9 058/s, instants 1, 2, 4, 8, 16, 32 s), in `heal/smoke-time4/part4.{json,log,md}`. All ended normally (instants or settled):

| run | ended | wall | healing CPU | steps | end of arrivals: pending, 0.95 and 0.99 against today, recall ef 20 | last: pending, 0.95, 0.99 |
| --- | --- | --- | --- | --- | --- | --- |
| zero:batch16:w4:recent | at 32 s | 59 s | 130 s | 803 | 99.7 %, not reached, not reached, 0.4993 | 97.3 %, +816 %, not reached |
| zero:batch16:w8:recent | at 32 s | 292 s | 259 s | 10 351 | 97.8 %, +216 %, +364 %, 0.7940 | 93.8 %, +214 %, +425 % |
| zero:votes16:w4:recent | at 32 s | 69 s | 129 s | 755 | 99.8 %, not reached, not reached, 0.3977 | 98.4 %, not reached, not reached |
| zero:votes16:w8:recent | settled 23.9 s | 130 s | 156 s | 363 986 | 28.3 %, +0.2 %, +28.9 %, 0.9557 | 0 %, −3.2 %, +4.8 % |
| zero:demand:w4 | settled 29.9 s | 53 s | 117 s | 11 899 | 49.0 %, +4.5 %, +15.5 %, 0.9547 | 0 %, +2.1 %, +11.7 % |
| zero:demand:w8 | settled 14.8 s | 83 s | 114 s | 12 118 | 9.8 %, −0.1 %, +18.0 %, 0.9620 | 0 %, +2.0 %, +10.3 % |

- This is a smoke at 100k and decides nothing.
- **Why it goes this way, for reading the 1M:** once every posting is open with hundreds of recent vectors, a block crosses all of them, and the steps become huge. In `zero:batch16:w4` 803 steps covered 32 simulated seconds. Postings then rarely settle while their crossings still put entries, and the provisional lists of an index built from scratch only link inside a posting. The recall therefore falls to about 0.4–0.5 until the blocks catch up.
- **The cost of the batch rule's completion at 100k** (256 of the 411 postings) makes it the slowest form here. Votes with W = 8 and demand keep up.
- **The second reading:** labels `t1:r2` and `t1:r1` (W = 8, factor 1.4) or `t1:r12` (W = 4).
- **Wall times:** measured beside another heavy job (load average 24–27). They are inflated.

## The smoke (`time.sh smoke`, 100k, under `caffeinate -i`): everything passes

Output in `heal/time-smoke.out`; files in `heal/smoke-time/`.

**The tests of before do not change.** The binary built from the HEAD before my change (`heal/time-before.test`, `3494282ba3`) and the new one were run on the same clone:
- **`TestSimHeal`**, 4 arms × 27 measures (10 bursts and 3 rounds): the two exact forms and the two forms (i). `part2.py --same`: «igual en las 27 medidas comunes … las listas y las búsquedas» for all four.
- **`TestSimDemand`** `r5:both:80,z:boot+own:80`, capped. `demand.py --same`: «igual en las 2 / 3 medidas con el mismo trabajo hecho, el final entre ellas».
  - Two measures of each have no partner. This is the known CPU-mark pairing, not a difference.
  - The reader's trailing "cambia con la enmienda" is its generic label for non-centroid runs.

**Part 3, 11 short runs** (`a.json`, 10 000 vectors arriving), covering every mechanism and policy, W 1/4/8 and rates 0.5/1/2. All settled.

| run | wall | healing CPU, ms per vector arrived | steps (idle) | postings loaded per vector arrived | at the end of arrivals: pending of the index, recent recall ef 20 | waits p50/p90/p99, s |
| --- | --- | --- | --- | --- | --- | --- |
| batch16:w8:r1:recent | 134 s | 2.37 | 83 778 (9 258) | 375.2 | 0.0 %, – | 0.0/0.0/0.0 |
| batch16:w4:r1:recent | 130 s | 2.36 | 76 862 (8 947) | 374.3 | 0.0 %, – | 0.0/0.0/0.0 |
| batch16:w1:r1:recent | 120 s | 2.32 | 82 933 (9 343) | 375.1 | 0.0 %, – | 0.0/0.0/0.0 |
| batch16:w8:r2:oldest | 144 s | 4.91 | 1 439 | 35.7 | 15.4 %, 0.9538 | 3.4/4.8/5.4 |
| batch16:w8:r2:touched | 135 s | 5.07 | 1 474 | 34.6 | 16.2 %, 0.9505 | 3.7/5.2/6.0 |
| batch16:w1:r0.5:touched | 313 s | 2.76 | 86 286 (9 985) | 375.3 | 0.0 %, – | 0.0/0.0/0.0 |
| votes16:w8:r2:recent | 157 s | 4.79 | 2 185 | 18.8 | 16.1 %, 0.9531 | 3.9/5.3/5.8 |
| votes16:w8:r1:oldest | 88 s | 1.00 | 109 596 (9 984) | 157.3 | 0.0 %, – | 0.0/0.0/0.0 |
| votes16:w8:r2:touched | 156 s | 4.88 | 1 892 | 19.0 | 16.2 %, 0.9548 | 4.1/5.5/5.9 |
| demand:w8:r1 | 76 s | 2.56 | 15 638 (7 327) | 23.0 | 0.0 %, – | 0.0/0.5/0.9 |
| demand:w8:r2 | 70 s | 2.08 | 106 | 8.9 | 0.1 %, 1.0000 | 0.3/0.9/1.2 |

- **Part 4, four short runs** (`b.json`, 30 000 arriving, instants 1–8 s) and the six-run part-4 smoke above: all fine.
- **Cuts exercised:**
  - `d.json`, `votes16:w1:r2:recent` with `PE_TIME_DRAIN=0.01`: «cortada: el vaciado pasó de 0.01 veces las llegadas».
  - `e.json`, the deadline a minute after the start: the first run was cut by the hour, the second not started.
- **The repeat** (`c.json`, the same word in another invocation): the reader takes it as the repeat. `--same` says the two copies differ, as expected with a clock of measured CPU: «DISTINTO … su reloj es de CPU medida: no se espera igual».
- **Readers:** they read all the smoke files, alone and together. `--touched` gave nothing (the Mac was not used).
- **What the reader concludes at 100k** (none of it means anything at 1M):
  - the rate table;
  - «W solo escala el reloj» on batch16 r1 recent W 1/4/8: 0.0003 recall, 0.00 % pending, sí;
  - the policy table: «pendientes más antiguos, sin repetición para decirlo» at batch r2; «ninguna» at votes r2.

**What the smoke teaches about reading part 3** (100k; to check at 1M):
- **When the healing keeps up** (rate 1 at 100k, and rate 0.5 at 1M by construction), each arriving vector is healed on its own: about 7.5 one-block steps per vector, and the rule of the batch completes it alone. Its completion then loads its 256 nearest postings by itself (375 postings loaded per vector at 100k, against about 30 in the bursts of part 2, where a posting's recent vectors share them).
  - The CPU does not suffer: 2.3 ms per vector, as cheap as or cheaper than in the bursts.
  - The reads would. This matters for the "coste con lecturas" still to come.
- **In overload** (rate 2) the healing CPU per vector doubles (4.8–5.1 ms against 2.3–2.4). Postings are reopened by arrivals and re-crossed with many recent vectors.
- **With W = 1 and touched, the pro-rated traffic is 2 queries a block** (16 per 8 blocks). When the healing keeps up, that is about 15 traffic queries per arriving vector: 151 278 queries for 10 000 vectors, and the slowest smoke run.

## How long things take

- **A short smoke run** (10 000 vectors arriving at 100k) took 70–160 s of wall, and 313 s for W = 1 touched. A part-4 run with all 100k arriving took 53–292 s. Load average was 40–45 for most of the session, from other jobs, and my process got under half a core on average in a profile. These walls are 2–4 times what a quiet machine gives.
- **A side finding on profiling.** A CPU profile attributed most of the healing loop to `readDiagRusage` (`proc_pid_rusage`). I tried a lighter reader (getrusage alone; it agreed with `proc_pid_rusage` to 0.01 % over 1.45 s of CPU). The time simply moved to it, and a direct count then showed 202 800 readings costing 0.4 s of wall in all. The profile misattributes under load. I reverted the experiment; the committed code reads the CPU as the other tests do.
- **One 1M run, my estimate (not measured).**
  - **The healing CPU** is fixed by the spec's numbers: about 495 000 × 4.2 / 5.0 / 6.1 ms (batch / votes / demand), so 2 100 / 2 500 / 3 000 s. In overload it is up to twice that.
  - **When the healing keeps up** (rate 0.5, most of rate 1), the work is nearly serial: one block per step, one vector per completion. That is about 30–40 minutes of healing.
  - **In overload** (rate 2) the steps are full and parallel: about 10 minutes.
  - **Every run also pays** about 21 checkpoints × about 20 s (the 1 000-query curve plus up to 5 000 recent-neighbour queries at ef 20 and 160), so about 7 minutes, and 3–5 minutes of startup (loading the copy, finding the 256 (and 16) nearest postings ahead for every arriving vector).
  - **So about 45 minutes per run when the healing keeps up, and about 20 minutes in overload.**
  - **`part3-batch`** (27 runs): about 14–18 hours.
  - **`part3-rest`** (13 runs): about 7–9 hours.
  - That is about twice the amendment's 10–13 hours for all of part 3. The difference is the serial, one-vector-at-a-time healing of the under-loaded runs.
  - **`part4-1m`** (6 runs, sent earlier): about 20–60 minutes each, 3–5 hours in all.
  - **`mini1m`** (4 runs, 49 500 arriving; it finds the nearest postings ahead for all 990 000 because one run is from scratch): about 45–60 minutes with the idle wait.
  - `mini1m` is the measure of all this.

## Every choice where the spec is silent

**The clock and the steps**
1. **A step** is one round of `plan`/`planVotes` with the seeds in the policy's order, stopped after 8 × W blocks (the seeds after that are not tried in the step, and so not settled there by running out of neighbours). The round then runs exactly as in `TestSimHeal`: the stop rule, the completions, the deposits.
2. **When a step does nothing** (no block and no CPU) while vectors are still to come, the workers wait: the clock jumps to the instant the next vector is due (counted as an idle step).
3. **Arrival instants.** The i-th arriving vector (from 0) is due at i / rate. After each step every vector due by the new clock arrives in one `arrive` call. A vector's arrival instant is its due instant, not the end of the step in which the simulator applies it.
4. **A vector's wait** is the clock at the end of the step in which it became old, minus its due instant.
5. **The graph-search CPU of the coverage rule (demand)** is spent when vectors arrive (`prepare`). It goes into the clock with the next step, as worker CPU. The amendment's 6.12 ms for demand did not include it; I include it because the amendment lists the graph searches among the healing CPU.
6. **Part 4, second reading of the clock.** The 08:08 text says "todo va 1.4 veces más lento mientras dura la llegada", so callers and workers are both slowed. Arrivals and healing then stretch together and the interleaving does not change. The second reading is therefore a relabelling of the same run: t₂ = f·t while the arrivals last (t ≤ N / rate), f·N/rate + (t − N/rate) after, with f = max(1, (6 + W)/10). One run gives both readings, and the 6 runs are 3 mechanisms × W 4 and 8. The brief's wording ("the workers' clock runs slower") would need separate runs with a different interleaving; I followed the spec's "todo".
7. **Part 4 checkpoints.** Each instant is taken in each reading at the first-reading clock that gives it, labelled `t136:r1`, `t136:r2`, or `t136:r12` when both readings meet (W = 4, f = 1). I added the end of the arrivals (`arrived`) and `settled`. The run stops after the last instant or when settled. The drain cut of part 3 does not apply to part 4.

**Checkpoints and measures**
8. **Arrival checkpoints.** The arrivals are split at exactly 10 %, 20 %, …, 100 % of the arriving vectors, so `a10`…`a100` hold exactly that many. They are measured at the clock of the step's end.
9. **Drain checkpoints.** `d10`…`d90` are taken when the recent vectors fall to 90 %, …, 10 % of those left when the arrivals ended, one checkpoint per step (labelled by the last tenth crossed). Then `settled` when no posting is open. Part 3 also has a `start` checkpoint (b0).
10. **Pending share** = recent vectors / vectors present (the "fracción pendiente" of the W rule and of the rate table). Recent / arrived is also recorded.
11. **Recent-neighbour queries** are selected with the same truth (the 10 nearest present). The recall of recents = their recent true neighbours found / their recent true neighbours, at ef 20 and 160.
12. **Truth.** The first 10 present of the dataset's top-100 (dense ids mapped as `TestSimHeal` does). For a query with fewer than 10 present, `exactTruth` over the vectors present (counted per checkpoint). With `PE_EXACT` the top-100 is computed exactly over the index of today first.
13. **The query split for a dataset with fewer than 10 000 queries** (the 100k smoke uses the 10M dataset's 1 000): the first half is both global and pool, the other half traffic (the 08:08 rule for 10M). `PE_QUERIES` caps the global ones (300 in the smoke, to match `TestSimHeal`'s smokes); `PE_TIME_RECENT_QUERIES` caps the pool.
14. **Waits.** p50/p90/p99 by the convention of the other simulations (the element at n·p/100), cumulative and since the previous checkpoint.

**Policies and traffic**
15. **recent** is `simHealMostRecent`, the order of `TestSimHeal`. **oldest** sorts by the due instant of the posting's oldest recent vector (kept per posting at arrival; checked against the members at every checkpoint), ties by posting number. **touched** sorts by the traffic loads (a query counts once per posting it loads; all counts halved every time the traffic completes a lap of its set), ties by more recent vectors, then posting number.
16. **Traffic runs only where it decides something:** touched (counting) and demand (trigger). For recent and oldest it would change nothing, since searches write nothing, and it is not run.
17. **The traffic is pro-rated to the size of the step.** 16 queries for a step of 8 × W blocks, and for a smaller step the same share: owed += 16 × blocks / (8 W) after each step, a step runs the whole queries owed, the first step owes 16, and a step with no open posting runs none. This is 16 a step whenever steps are full. Without it, a healing that keeps up (steps of one block, many per simulated second: about 5–8 per arriving vector in the 100k smoke) would see thousands of queries a simulated second, and the wall time would explode.
18. **The traffic queries of a step run concurrently**, on the index as the step finds it. A query does not see the crossings triggered by the earlier queries of the same step.
19. **Part 4 by demand has no traffic**, as the 08:24 pre-registration says ("En la parte 4, sin tráfico: solo búsquedas propias"). The forms in part 4 have traffic only if their policy is touched.

**By demand**
20. **The trigger** is `somebody()` (a recent or a badly connected vector in the record), as `both` in `TestSimDemand` does. Triggered records are crossed in query order while the step has room; those beyond 8 × W are dropped and counted ("la búsqueda no espera"). Own searches at ef 80 from the longest-waiting recents (`ownSearch`, each vector the query of one own search at most) fill the rest.
21. **The records of one step are not required to be disjoint.** They are crossed one after another, as `TestSimDemand` crosses them; the clock is still their CPU / W. I read "un bloque que no cabe" as the step being full.
22. **The drain of demand ends** when no recent vector is left to start an own search from and nothing is left to arrive: the remaining recent vectors are settled left uncovered (`settleLeft`, as `byOwn` does), at that step's clock. While vectors are still arriving, an exhausted cursor just means no own search in that step.
23. **The boot in part 4**, literal: blocks by centroid of 16 postings with 32 kept, each live posting the seed of one boot block once, the open un-booted ones with most recent vectors first, up to 8 × W a step, no stop rule. Demand steps start only once every live posting is booted, or none is left to boot with every vector arrived. The consequence I expect at 1M: every posting is opened, and so booted, within the first ~4 simulated seconds (about 36 000 vectors), when the postings hold almost nothing. The boot will then give few edges, and demand from scratch may not take off. It is the spec read to the letter. A boot that waits for postings to fill, or a per-vector boot, would be a new design for the user to choose.
24. **The big-block share** = CPU of records of more than 1 000 postings (`PE_TIME_BIG_BLOCK`), crossing + own search / the run's healing CPU.

**The reader's deliverables**
25. **Time to good:** the first checkpoint from the end of arrivals on such that it and every later one have both the 0.95 and the 0.99 loads within 20 % (10 %) of those of the run's settled checkpoint. 0 if that holds at the end of arrivals; "sin asentar" if the run never settled.
26. **The rate gate** is at `a100` against today: 5 % / 10 %. The bracket is between the highest rate that holds and the lowest above it that fails; "R o más" if all hold; "por debajo de R" if none does.
27. **W only rescales:** for each mechanism × rate × policy, the curves recall@20 (global queries) and pending share against clock × W, linearly interpolated over the clock × W range the two curves share, every pair of W. It holds if the largest gaps are ≤ 0.002 and ≤ 1 point.
28. **Policy winner** at `a100` for a mechanism × W × rate: the same policy must have the best recent recall at ef 20 and the least backlog, each by more than the repeat moves (the first two copies of `batch16:w8:r1:recent` across the files). Otherwise none.
29. **Copies.** When a run appears in several files, the tables use the first untouched, finished copy.
30. **Part 4 latency defaults** (1M, 1 thread): warm 0.20 + 0.059 × loads and cold 2.21 + 0.123 × loads, valid between 18.7 and 72.4 loads; HFresh 3.40/51.96 ms at 0.95 and 15.21/182.11 at 0.99 (warm/cold, postings one by one). All are options.

**The script**
31. **`mini1m`** = one invocation at 1M with `batch16:w8:r1:recent,votes16:w8:r1:touched,demand:w8:r1,zero:demand:w8` and 49 500 vectors arriving (`TIME_MAX_ARRIVALS`). Every mechanism and the part 4 path, with the marker and the idle wait.
32. **Order of `part3-batch`:** W 8, 4, 1 × rates 1, 2, 0.5 × recent, oldest, touched. `part3-rest`: votes, then demand, then the repeat last.
33. **`smoke`** runs at 100k with 10 000 arrivals (part 3) and 30 000 (part 4, instants 1, 2, 4, 8 s). It also forces the drain cut (`PE_TIME_DRAIN=0.01`) and the deadline cut, and repeats one run in another invocation.
34. **The smoke runs under `caffeinate -i`.** A first pieces run lost 15 minutes to the Mac idle-sleeping: the HID idle was ~28 000 s, and Go's monotonic clock on darwin does not count sleep. The 1M steps need `caffeinate -i -s` from the caller, as the brief says.

## Files, commit, and state

- **Commit** `58a6d0b5c5` on `local/diag-insert` (`$S/diag/src`), not pushed: "wip: parts 3 and 4 of the healing by blocks as a simulation in time (TestSimTime)".
  - New: `adapters/repos/db/vector/postingedge/bench_sim_time_test.go`.
  - Changed: `bench_sim_heal_test.go`, `bench_sim_heal2_test.go`, `bench_sim_demand_test.go`, `bench_sim_lote_test.go`, `bench_sim_test.go`, `bench_sim_block_test.go`.
  - Working tree clean.
- **Binaries:**
  - `heal/time.test` was rebuilt at 07:28 from that commit; it is what the smokes ran, the same code.
  - `heal/time-before.test` is the binary of `3494282ba3`, for the before/after check.
- **Lint:** `golangci-lint run --build-tags postingedgebench ./adapters/repos/db/vector/postingedge/` gives 0 issues; `./tools/linter_go_routines.sh` passes; gofmt is clean.
- **Scripts:** `heal/time.sh` and `heal/time.py`. Smoke outputs: `heal/time-pieces.out`, `heal/time-smoke.out`, `heal/smoke-time/`, `heal/smoke-time4/`. The 100k clones are removed, except `heal/smoke-time4/clone` and `heal/smoke-time/clone` (APFS clones, no space; left for a re-run).
- **The coordinator's change of priority** (part 4 first) was answered with an interim message once part 4 was built and smoked. The coordinator confirmed my three part-4 choices (second reading as a relabelling, the literal boot, no traffic for demand in part 4) and will run `mini1m` and `part4-1m`.
- **Not done here, by the rules:** nothing at 1M, nothing timed.
