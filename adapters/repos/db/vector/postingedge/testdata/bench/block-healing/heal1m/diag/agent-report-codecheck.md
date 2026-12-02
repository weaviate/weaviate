# Code check: the block-healing prototype against the simulation

Brief: `heal1m/diag/brief-codecheck.md`. Read-only: nothing compiled, nothing run but `git`, `grep` and short `python3 -I -B` reads of archived JSON.

**Prefixes:**
- `P/` = `pe-work/scratch/healwt/adapters/repos/db/vector/postingedge/` (branch `feat/posting-edge-heal`). Lines are at HEAD `2aa22b10cc`. The 1M heal binary was built from `fdb1439b4a` (`heal1m/postingedge-vh1heal.test.src.txt`). A skim of `git diff fdb1439b4a HEAD` on the files cited shows counters and timing only, so the behaviour at the cited lines is that of the run.
- `S/` = `pe-work/scratch/diag/src/adapters/repos/db/vector/postingedge/` (branch `local/diag-insert`, HEAD `93b8049c7a`).
  - The archived 1M simulation runs were built from `b017726609` (no brake) and `b017726609..6c6745987e` (brake).
  - The later WIP words (`hop2=`, `prefetch`, edge recall) are off by default and do not change the paths compared here.
- `R/` = `wt-posting-edge-index/adapters/repos/db/vector/postingedge/testdata/bench/block-healing/`. Archived results.

## 0. In short

1. **The port is faithful in its mechanism.** Votes, the block, the crossing by code, the threshold 0, the flush at settling, the completion 16/1, the kept estimator and the brake follow the simulation rule for rule. I found no bug that would change edge quality by itself.
2. **The real differences are around the mechanism, not in it:**
   - **The partition.** The simulation heals on the *final* 1M partition: 4 107 postings, final centroids, never split. The prototype heals on the growing one: 43 → 4 121 postings, 4 078 splits, postings of 180–360 members all along.
   - **B.** The simulation's B is fixed at 129. The prototype's B grows from 2 to 129.
   - **Approximations:** the centroid graph against exact cosine, and stale votes for the near pairs.
3. **The completion 16/1 is not "the full check (batch rule, 256 postings)".**
   - It looks at the 16 nearest postings. It ranks only the members of those its posting did not cross, which is about 3 postings, and keeps 32.
   - The batch rule (256 postings, 64 exact) is another arm, `batch=…` (`completeBatch`). Its form `batch16` settled at 63.67 loads at 0.99 in the 1M W=8 run, better than today's 69.60, at 5.4 ms of healing CPU a vector.
   - The prototype does what `complete=16/1` does, except that it takes the 16 nearest postings from the centroid graph. In the simulation's own measure, the graph agrees with brute force on 95.8 % of them.
4. **The simulation did not stay within the base's range at 0.99 in the regime the prototype runs in.**
   - With the brake (W = 4, B = 129) it settled at **81.67 loads, +17.3 %** over its "today" of 69.60.
   - Without the brake (W = 8), the archived +9.1 % and +11.7 % (75.92 and 77.76) come after a final burst: the last ~110 k vectors arrived faster than the healing, left a backlog of 72 k recent vectors, and were healed in bulk. Just before it, at 879 921 vectors with a backlog of 1, the same runs read **87.50 and 85.02 (+25.7 % and +22.2 %)**.
   - So, of the prototype's +33.5 %, roughly 17–25 points are the form's own cost in a steady regime. Against the comparable simulation (81.67), the port adds about **+15 %**.
5. **The likeliest cause of the remaining ~15 %, from reading, is the partition.** At 0.95 the prototype is fine (+4.7 %, better than the simulation's +7.5 %), and the loss is in the tail. Three things point there:
   - When a posting settles, its deposits drop the entries of its own posting. In the simulation that loses nothing: the posting is final. In the prototype the posting splits later (about 1.4 more splits a vector, on average), so those neighbours end up in other postings with no edge.
   - The simulation gave its healed vectors 10.5 edges a vector, against 8.96 for today's.
   - The per-vector counters move exactly as postings twice as large predict (§1.11).

## 1. The steps, the simulation against the prototype

### 1.1 Partition and arrival

**The simulation:**
- **The partition is today's final 1M partition** (`S/bench_sim_heal_test.go:499-550`; `start` :555-615 removes the vectors from `first` on, and part 4 uses `first = 0`, `S/bench_sim_time_test.go:994`).
- **A vector goes to the posting it has at the end of today's growth** (`postingOf`, :648).
- **The provisional list** (`S/bench_sim_test.go:649-709`) takes 16 companions: the members that came earlier, nearest by scan code. Then the endpoints of their edges, by routing code, top 16.
- **A notice for every entry.** The posting is reopened (`reopen` :699-704): its crossed bits, `selfDone` and the vote rows are cleared.

**The prototype:**
- **The posting is the first one the centroid graph returns, over the current partition** (as an insert does).
- **`provisional`** (`P/grow_heal.go:728-800`): 16 companions by scan code among the held members, then the endpoints of their edges outside `p`, by routing code, top 16.
- **`arrive`** (:808-944) writes the member, its provisional list as its list (:856) and the `heal.u8` byte. **`came`** (:951-973) does `changed` (:964: `crossed` and `self` cleared), the notices and the line.

**Differences:**

| difference | effect on quality, and why |
|---|---|
| Final partition against the growing one: no splits, postings of ~0→241 members against 180–360 | **large** (§4, R2) |
| Companions in the simulation are only members that came earlier; the prototype takes every held member | none: the posting holds only earlier ones |
| Posting by the final assignment against the graph's nearest now | small: base does the same |

### 1.2 The votes

**The simulation:**
- **`vote`** (`S/bench_sim_heal2_test.go:280-390`) counts the votes of **every open posting every round**.
- **Who votes, and for what:** each recent member votes through `listOf` (`S/bench_sim_code_test.go:39-45`): its deposit once it entered a crossing, its provisional list before, an old vector's list. The second hop reads the whole list of each first-hop entry (:341, `secondHop` :399-429). Its own posting takes no vote.
- **Order** (:366-385): by votes, then by rank among the posting's 320 exact nearest by cosine (`simGroupMax`, `S/bench_sim_test.go:90`), then by cosine distance, then by number.
- **`pickVotes`** (:476-495) takes the G − 1 most voted not crossed with, then fills from the exact nearest.

**The prototype:**
- **The votes are counted only for the seed, when it plans** (`voteSome` `P/grow_heal_votes.go:231-317`, `healCountVotes` :64-92).
- **What each list is:** a recent vector's list is in memory (`voteList` :133-144: deposit, then `cand`, then `left`). An old vector's is read from the edges row with what waits over it (`readEdges` `P/grow_clean.go:110-142`).
- **Order** (`healOrderVotes` :98-114): by votes, then by rank among `hp.near`, the nearest the **centroid graph** gave (≥ 16, asked again as they run out, `nextOf` `P/grow_heal_block.go:431-484`), then by **squared L2** of the centroids, then by number.
- **`compose`** (:333-486) picks with `healPickVoted` (:118-128) and `votedSkip` (:200-212, which skips retired postings and those crossed, with their lineage), then fills from the graph.

**Differences:**

| difference | effect |
|---|---|
| Ties: exact cosine rank among 320 against the graph's rank among ≥ 16, then squared L2 | none to small. With one recent vector a seed, votes are small integers and ties are common. Both orders are "nearest first" |
| A row of an old first-hop vector whose posting was retired between the start and the read is skipped (:279-281): no second hop for that entry | none: rare |
| The simulation counts all open postings every round; the prototype only the seed at pick time | none for the seed: its votes are fresh in both. It matters only for near pairs (§1.3) |

### 1.3 The block

**The simulation:**
- **`planVotes`** (`S/bench_sim_heal2_test.go:504-608`): the seed and G − 1 = 15 picks.
- **Self-crossing:** the seed crosses itself in its first block since it changed (`selfDone`, :552).
- **Crossed bits are noted on both sides at planning** (:566-568).
- **Near pairs** (:579-595) come from the **fresh votes of every open posting in the block**.
- **`enter`** (`S/bench_sim_heal_test.go:723-739`) drops the provisional lists of every posting in the block at planning.
- **A seed with a taken posting waits** for the next round (:542-551).

**The prototype:**
- **`compose`** (`P/grow_heal_votes.go:333-486`).
- **Self-crossing:** `b.self = 1` for the seed only (:425-427).
- **Seed pairs** (:428-433).
- **Near pairs** (:437-480) use the votes the other posting had **the last time it was a seed, only if `votedAt == change`** (:450). Otherwise they use its centroid-graph nearest.
- **Crossings are noted at apply, only for postings that did not change while the block was in flight** (`noteCrossings` `P/grow_heal_block.go:1540-1562`).
- **The provisional list is dropped (written empty) at the apply of the vector's first block** (:1434-1439).
- **A busy seed waits** (`pickVotes` :152-194, `compose` :404-407).

**Differences:**

| difference | effect |
|---|---|
| Near pairs from stale votes or from the graph | **small**. Under the brake about 0.5 other open postings a block; near pairs are 1.50 a vector against 1.77 (brake) and 0.41 (W = 8) in the simulation |
| Crossings noted at apply, and not for a posting changed meanwhile | none. The simulation never interleaves an arrival with a block; an arrival resets the posting's own side in both |
| Provisional dropped at apply, not at plan | none |

### 1.4 The crossing by code

**The simulation:**
- **Who ranks:** every recent member of every posting in the block (`h.crosses = h.recent`, `S/bench_sim_heal_test.go:515`, :1083).
- **What it ranks:** the members of the postings its own is crossed with (:1126-1176), with the estimator kept (`estimatorOf`, `S/bench_sim_estcache_test.go:34-44`). It keeps 32 (`hoy`).
- **`crossByCode`** (`S/bench_sim_code_test.go:124-170`):
  - the ranker's deposit `poolOffer` (:62-90);
  - a recent candidate's deposit;
  - an old candidate of another posting: `accepts` by code against its **current** list (:94-116, the worst being the farthest anywhere), then an exact read, then `offerAt(decide = code, store = exact)` (`S/bench_sim_heal_test.go:855-908`);
  - the same posting only goes to deposits.

**The prototype:**
- **Who ranks:** `prepare` (`P/grow_heal_block.go:782-820`), the recent members of every crossed posting.
- **How:** `rank` (:961-1056), with the estimator kept or made and then kept (:983-990), 32 kept (`healEstimator.keep`, `P/grow_heal_rules.go:374`).
- **`decide`** (:1067-1098) decides against the list **as loaded**, only to know which exact vectors to read.
- **`offerByCode`** (:1105-1160) then applies the same sequential rule: `work.accepts` against the current copy (:1141), then an exact read, then `offerAt` (`P/grow_heal_rules.go:615-653`, the worst being the **last**).
- The deposit offer is the same rule (:479-498).

**Differences:**

| difference | effect |
|---|---|
| Worst = last entry against worst = farthest anywhere | none: the prototype's lists are kept in order of exact distance. Only lists the batch built for the 10 k base vectors might not be |
| Members marked deleted are skipped | none: no deletes at 1M |
| `decide` reads a superset first | none: `accepts` only gets stricter as a list improves, so the outcome is the sequential one |
| Same code, same keep, same deposit K | none |

### 1.5 The stop rule

**The simulation:**
- **Threshold 0** (`settles`, `S/bench_sim_heal_test.go:1263-1270`): `entries == 0 && pairs > 0`.
- **Entries are those of the seed's pairs in both directions, deposits and old lists together** (:1224-1233; `roundOfBlocks` :1599-1610).
- **Exhausted:** a seed with no pick and no self-crossing settles in the plan (`S/bench_sim_heal2_test.go:553-556`).

**The prototype:**
- **`healSettled`** (`P/grow_heal_rules.go:340-350`) over `settledBy` (`P/grow_heal_block.go:1189-1201`, the same entries).
- **`exhausted`** (:1183-1185).
- **The cap** `maxPairs` = 512 (`settledByCap` = 0 at 1M).
- **`settleDecision`** (:1569-1576) refuses a seed that changed while the block was in flight.

**Differences:**

| difference | effect |
|---|---|
| Same rule | none |
| The cap exists only in the prototype | none: never reached |

### 1.6 Settling: the flush

**The simulation:**
- **`settleOf`** (`S/bench_sim_heal_test.go:1293-1334`) runs `flushPools`.
- **`flushPool`** (`S/bench_sim_code_test.go:201-222`) reads every deposit entry exactly and offers it to the vector's list. The capacity is 16, from `enter`. The list may hold entries a completion gave. Entries of its own posting take places among the 16.
- **Then `held = capacity = deg`** (:1317-1319): its own posting's entries go, and the edges it has are its capacity for ever.

**The prototype:**
- **`settles`, `wantFlush` and `flush`** (`P/grow_heal_block.go:1166-1178`, :1210-1229, :1236-1275) build the 16 nearest by exact distance of the deposit and the list on disk.
- **Its own posting is dropped by the posting the entry has at flush** (:1266-1271), and again at write (:1430).
- **No hole:** `heal(doc, 0)` (`settleSeed` :1585-1637).

**Differences:**

| difference | effect |
|---|---|
| Same rule | none in the rule itself |
| What "own posting" means | **large through the partition.** In the simulation it is the final posting, so nothing is lost. In the prototype it is a posting that later splits (§2, §4 R2) |

### 1.7 The completion `complete=16/1`

**What the simulation does** (`complete`, `S/bench_sim_heal2_test.go:625-781`):
1. **Who is checked:** every vector that became old in the round (`justSettled`, `S/bench_sim_heal_test.go:1320-1322`). It runs right after the round's settles (`roundOfBlocks` :1614), before any arrival.
2. **How badly covered is decided:**
   - Its 16 nearest postings, by **exact cosine of the vector to every live centroid** (`nearestPostings` :789-805, or the same found ahead, `knowNearest` :833-892, checked at `S/bench_sim_time_test.go:899-900`).
   - Of those, the **missing** ones are not its own posting and not crossed by its own posting since it last changed (`isCrossed`, :650-657).
   - It is **badly covered if 1 or more are missing** (:672).
3. **How many postings:** the check looks at **16**. It **ranks only the missing ones**: 1.69 M postings loaded for 551 k badly covered vectors, about **3 a vector**.
4. **How the candidates enter:**
   - Its estimator is ranked against the scan codes of every member of the postings missing for it (:721-742), and it keeps **32** (:698, :713).
   - All 32 are compared exactly (:744-751).
   - Each pair is offered (:765-775) to the completed vector's list, which settled with capacity = edges, so it only improves its worst. It is also offered to the candidate's list:
     - an old candidate takes it as an inverse edge;
     - a recent one that entered a crossing takes it into its list, capacity 16;
     - a provisional one takes none (:771).
   - No pair is noted as crossed.

**What the user describes**, "the full check (batch rule, 256 postings)", is **`completeBatch`** (:1094-1274):
- the arm words `batch=F` or `batch=N/m`;
- its reach is `simHealBatchReach`: **256 postings, 64 exact** at 1M (:1067-1072), the vector's own posting included, run just before the posting settles.
- In `TestSimTime` it is the mechanism **`batchK`** (`0.5:hoy:16:batch=100:codeK`, `S/bench_sim_time_test.go:286`): centroid blocks, threshold 0.5, every recent vector completed.
- **It is not the form that worked** (`votesK` = `0:hoy:16:votes:complete=16/1:codeK`, :288).
- `batch16` W = 8 settled at 18.48 / **63.67** at 0.95 / 0.99, against today's 18.51 / 69.60, with 5.43 ms of healing CPU a vector against 0.68–0.83 for `votes16` (`R/time/1m/time-part4.md`).

**What the prototype does** (`P/grow_heal_complete.go`):
1. **Queueing:** `settledForCompletion` (:78-86) queues at settling, with the settled posting `p`, its `crossed`, and the kept vectors and estimators.
2. **Detection:** `detectSome` (:195-255) runs a few vectors a read hold. It takes the **16 nearest postings from the centroid graph** (:224), which is approximate, by the graph's metric, over the current partition.
3. **Missing:** `healMissing` (:178-189). Not the current own posting, **not the settled posting `p`**, live, and not `crossedIn(c.crossed, q)` with the split lineage (`P/grow_heal_block.go:410-422`). Badly covered if 1 or more are missing.
4. **The block:** the own postings of the badly covered and every missing posting, taken all at once when free (:143-152, `P/grow_heal_block.go:1820-1862`).
5. **Ranking:** each badly covered vector ranks the members of **its** missing postings (`prepareCompletion` :262-305) and keeps **32**. All are read exactly (`rank` `P/grow_heal_block.go:1031-1038`).
6. **Offers** (`offerCompletion` :313-346):
   - to the completed vector's list: no holes, so improve only;
   - to old candidates: an inverse edge;
   - to recent candidates that entered a crossing: up to 16 (`readSome` :873-878);
   - to provisional ones: none (`healIsFirst`, `loadSome` :719-724).
   - No pair is noted as crossed.
7. **Order:** any worker takes completions before anything else (`pickAny` :1707-1710).

**Differences, against the same counters:**
- **Badly covered:** 54.7 % against 55.7 % (brake) and 54.6 % (W = 8).
- **Postings ranked:** about 3 a vector in both.
- **Entries:** **0.42 a vector against 0.66 and 0.64 (−36 %).**
- **The graph:** the simulation's own count says it finds 95.8 % of the brute-force 16 (`nearestGraphDetection`, brake run).
- **Effect: small.** Completion entries are about 1–2 % of all entries, in both.
- After a split, excluding `p` while not excluding the sibling half makes the sibling "missing". That **repairs** something the simulation never meets (§2).

### 1.8 The estimator kept

- **The simulation:** `simHealEstCache`, on by default (`S/bench_sim_estcache_test.go:28-44`).
- **The prototype:** `healRecent.est` and `vec` (`P/grow_heal_rules.go:442-459`), set in `rank` (:983-990), passed into completions (`settleSeed` :1607-1617).
- **Effect: none on quality.** It is the same estimator.

### 1.9 The brake

- **The simulation:** `B = ceil(len(s.live)/D)` is computed **once**, over the final 4 107 postings: **129 from the first vector** (`S/bench_sim_time_test.go:1008-1011`, `S/bench_sim_brake_test.go:42-44`). Vectors are admitted one by one in order (`simTimeEnterable` :1157-1167).
- **The prototype:** `B = max(ceil(live/32), 1)`, **recounted at every split** (`P/grow_heal_brake.go:72-74`, :155-163; `P/grow_heal.go:1142-1147`). That is **2 at the 43 postings of the base**, about 14 at 100 k vectors, about 65 at 500 k and 129 at 1M.
- **Effect: small to medium, sign uncertain.**
  - Early on, a block crosses about one recent vector; 1.03 recent vectors a settled posting over the run (952 464 postings settled, 980 000 vectors).
  - The simulation's evidence on backlog size is mixed: backlog 1 (W = 8, 880 k) gave +22–26 %; backlog 129 (W = 4) gave +17 %.

### 1.10 Order, scheduling, and what is in memory or read again

**Order:**
- **The simulation**, a step (`timed`, `S/bench_sim_time_test.go:1513-1695`): plan up to W × 8 blocks, with the votes of every open posting → cross them in parallel → settle the seeds (flush inside) → complete every vector settled → only then let the arrivals due enter.
- **The prototype** is asynchronous:
  - completions first;
  - a seed's votes, then the block, are loaded in read holds (4 postings a hold);
  - rank, decide and offer run with no lock;
  - settling and the flush read in read holds;
  - the apply is one journal step under `writeMu` + `mu`.
  - Arrivals interleave with all of it; a seed that changed meanwhile is not settled.
- **Effect:** none to small.

**Kept in memory, or read again:**
- **The simulation** keeps everything in RAM: codes, exact vectors, lists, deposits, estimators, exact nearest postings found ahead.
- **The prototype keeps in memory:** deposits, estimators and vectors of recent vectors, notices, `healPosting` (`crossed`, `near`, `voted`), and completions.
- **It reads again from the store:**
  - every block: the member and edge rows of all G postings;
  - every vote recount: the edges rows of the first-hop old vectors;
  - every old list a block may offer to: its distances (`distsOf`);
  - the exact vectors of old candidates that take an entry;
  - every deposit entry at settling;
  - a graph query for every settled vector.
- **Effect on quality:** none. It is CPU and I/O (the CPU diagnosis).

**When lists are written** (prototype):
- provisional at arrival;
- empty at the first crossing, if not already empty;
- whole at settling;
- an old list at every block apply that changed it;
- a recent list that a completion fed.
- The simulation writes nothing; all of it is live in RAM.

**Ties:** the deposit and `healList` rules are the same as the simulation's (`>` and `>=`), so are the topK rules. The seed policy is "most recent, then lowest number", but the numbers differ: final partition ids against ids given out in growth order (§5, B4).

### 1.11 The same counters, a vector

Divisors: the simulation 990 000; the prototype 980 000.

| | sim, brake, W = 4 | sim, W = 8 | prototype |
|---|---:|---:|---:|
| seed blocks | 4.18 | 3.95 | **3.53** |
| seed pairs crossed | 62.6 | 59.3 | **53.0** |
| near pairs | 1.77 | 0.41 | 1.50 |
| entries into deposits, other postings | 31.7 | 27.6 | **24.1** |
| entries into old lists | 12.6 | 13.0 | **9.8** |
| entries of the same posting (deposits) | 11.6 | 10.9 | **14.5** |
| exact reads at settling | 16.0 | 16.0 | 16.0 |
| badly covered | 55.7 % | 54.6 % | 54.7 % |
| completion entries | 0.66 | 0.64 | **0.42** |
| at the end: edges a vector; vectors with none | 10.51; 28 116 | 10.56; 23 164 | not measured (the index was deleted, `chain.sh:109`) |

Today's index in the simulation: 8.96 edges a vector, 47 508 with none.

**Reading the table:** in the prototype, 25 % more of what the deposits take is of the vector's own posting, and fewer blocks run before the zero-entry stop, so fewer pairs are crossed and fewer entries go to other postings. That is what postings twice as large give: at any instant during the run the prototype's average posting holds ~240 members; the simulation's held half that on average. The rule did not change.

## 2. Splits, merges and reassignments while healing

**The path:**
- `growIndex.split` (`P/grow.go:2968-3167`) runs inside the arrival's step (`P/grow_heal.go:913-925`).
- The rows of the halves are written **with the same lists** (:3069-3085). The map and centroids are updated. Then `heal.split` (:3158-3160 → `P/grow_heal.go:1078-1097`).

**At a split, item by item:**
- **Votes.**
  - `dropPosting(p)` (:1129-1139) deletes p's `healPosting`: its `voted`, `votedAt`, `crossed`, `near` and `self`.
  - Other postings whose `voted` name p skip it as retired (`votedSkip` `P/grow_heal_votes.go:203`). The halves inherit no votes.
  - A seed whose votes were counted with p in them before the split drops p in `compose` (:363-366). Its votes **are not transferred to the halves**, so the block takes the next voted postings.
  - **Effect: small and transient.**
- **Notices** are kept by doc (`h.notices`). `noticedIn` is counted again for each half (`count`, :1084-1091). Nothing is lost.
- **Pending recent vectors.**
  - `healRecent` is by doc, so its deposit, estimator, vector and `left` survive unchanged.
  - Provisional lists on disk are carried into the halves' rows (`P/grow.go:3069-3071`).
  - Deposit entries that were of p and lie in the other half now **become edges** at the half's flush. The flush filters by the posting *at flush time* (`P/grow_heal_block.go:1266-1271`, :1430).
- **`crossed`, `self`, settled.**
  - A half with recent vectors is opened afresh (`open` :593-601): a new `change`, `crossed` empty, `self` false. So it **needs healing, from nothing crossed**.
  - A half with only old vectors is not opened. **It is treated as settled.**
  - Other postings see both halves as crossed if they crossed p (`parent` :1095, `crossedIn` `P/grow_heal_block.go:410-422`). The halves do not see that from their own side.
- **Completions waiting.**
  - `c.p` may now be retired. Detection excludes the current own posting and `c.p` (`healMissing` `P/grow_heal_complete.go:183`).
  - **The sibling half is not in `c.crossed`, and its parent p is not in it either**, so it counts as missing. The just-settled vectors are crossed with their sibling half: a repair the base never makes.
  - A detected completion whose posts include p goes stale at load, and is requeued and detected again (`P/grow_heal_block.go:1766-1775`).
- **Blocks in flight holding p** are stale (`stale` :609-626, `g.retired[p]`). They are dropped at the next hold or at the apply. A seed still counting its votes counts as `VoteStale`. Only 310 blocks were aborted at 1M.

**The adjacent questions:**
- **Are recent vectors that move to a half crossed again with the postings their old posting had crossed?**
  - Yes. The half's `crossed` is empty and its votes come from deposits that point at those postings.
  - That first block is **redundant**: the deposits and old lists already hold what it gives. It puts no entry, and **the threshold 0 settles the half after it** (`healSettled` `P/grow_heal_rules.go:341-343`). It may settle before reaching postings p would have crossed next. See §5, B3.
  - Under the brake this is rare. The arrival that splits a posting is itself provisional (first crossing, not redundant), and other recent vectors are about 0.03 a posting.
- **Do old vectors of a half keep lists missing neighbours that are now in the other half?**
  - Yes, both the old vectors and those healed while in p. Their lists hold only entries outside p, and nothing re-links old members across the halves.
  - Only a completion that has not run yet repairs it, and only for its own vectors.
- **Merges** (`P/grow_clean.go:780-837` → `merged` `P/grow_heal.go:1102-1118`): the target is opened and changed if moved recent vectors came with it. `noticedIn` and `holedIn` are added. No merge happened at 1M without deletes.
- **Reassignments:** none in this index.

**Today's insert at a split:**
- **No edge changes** (`P/grow.go:2960-2965`, :3069-3085). No `RepairEdges`, no reassign of neighbours.
- A plan of the same batch whose posting split chooses its posting again (`refresh` :2749-2760). Its neighbours are doc ids, looked up at apply.
- So the base has **the same loss at a split**: an insert's own list excludes its posting's members, which may later land in the other half, and nothing re-links them.

**The comparison with the simulation:**
- The simulation **never has this loss**: its own posting is final.
- So the simulation's gap to today understates the real gap by roughly that loss: **real gap ≈ simulated gap + L**, where L is what the splits cost in loads.
  - This assumes L is similar for base and heal; loads do not add exactly.
- Uniform arrivals over a growth from about 0 to 4 121 postings give each vector about 1/ln 2 ≈ 1.4 further splits of its posting on average. With each split halving the own-posting neighbours, about 60 % of the own-posting entries dropped at settling end in another posting.

## 3. Bytes written per vector

From the counters of `R/heal1m/{base-a,heal}/result.json`, and the write paths. I spot-checked these lines myself: `P/grow_rows.go:185-198`, `:498-537`, `P/grow_journal.go:632-650`, `P/persistent_heal.go:46`, `:144-158`, `P/grow_heal_block.go:1375-1377`, `:1420-1471`.

**The binaries.**
- **Base:** `reach/src` at `771c5546e0`.
- **Heal:** `fdb1439b4a`.
- The first is an ancestor of the second. On the write path the only differences are `capPendingInHold` and the `heal.u8` target.

**What the figures measure.**
- **"By the process":** `proc_pid_rusage` v2, `ri_diskio_byteswritten` (`heal1m/harness/postingedge/bench_night_grow_test.go:263-282`).
- **"By the system":** the sum of ioreg "Bytes (Write)" (`bench_heal1m_test.go:575`).
- **Window and divisor:** from the start to the flushed mark, divided by 980 000 (:1132-1133).

### 3.1 Counters a vector

| counter | base-a | heal |
|---|---:|---:|
| exact vector (`memberVector`) | 6 144 | 6 144 |
| member row, map, routing | 208 + 4 + 72 | the same |
| split: member rows, map, centroids | 310 + 6 + 51 | 313 + 6 + 51 |
| pending log, lists put | 464 (5.62/v) | 1 045 (12.65/v) |
| — the arrival's own list | (within the 5.62) | 126 (1.00/v) |
| — block lists (`blockPendingLog` = `listsWritten`) | — | 919 (11.65/v) |
| edges rows written (`rowWrites`) | 978 (0.091/v) | 2 182 (0.200/v) |
| — of them by blocks (`blockRowWrites`) | — | 0.1765/v, 2 331 B/v **with distances** |
| old row carried by the tombstone | 882 | 2 085 |
| distances at row write | 196 (4.85/v) | 388 (9.25/v) |
| `heal.u8` marks | — | 2 (2/v) |
| journal | 3 767 (0.018 records/v, 204 KB a record) | 8 886 (4.45 records/v, 2.0 KB a record) |
| — of it by blocks (`blockJournal`) | — | 7 110 (3.51 records/v) |
| **index counters, total** | **13 082** | **21 384** |
| vector layouts (3 passes; in no row) | 5 300 | 5 271 |
| **by the process (rusage)** | **27 592** | **47 458** |
| **by the system (ioreg)** | **31 317** | **74 361** |

**How to read it:**
- `table.py`'s "heal counters (logical, may overlap)" row, 11 280, is **not additive**. It counts `listsWritten` and `blockPendingLog` twice: they are the same writes (`P/grow_heal_block.go:1375`, :1467). It also adds block rows and the block journal, which the index row already holds.
- `blockRowWrites` bytes include the distances; `rowWrites` bytes do not (:1376-1377).

### 3.2 Write paths, and how often each vector is rewritten

**The journal.**
- Every write but the vector is staged and appended as one record a step, then handed to its bucket (`endStep` `P/grow_journal.go:636-675`).
- **Every record carries the whole meta JSON**, about 337 B with framing (:639).
- The vector goes straight to its file (`writeVector`).

**A list change, base and heal alike:**
1. `setPending` puts `1+8·len` bytes in the bucket of what waits (`P/grow_rows.go:501-511`).
2. `pend.changes++` (:530), **even when that member already waits** (:520-523).
3. At 64 changes, `writeRow` writes a SetDelete that **carries the whole old row**, plus the new row (`putRow` :424-433).
4. Then come the distances of every waiting member, the WAL flushes of the rows and distances buckets, and deletes from the bucket of what waits (:548-577).

**A base insert** (`applyWrites` `P/grow.go:2427` onwards):
- member, map, code, vector, slot and when built;
- its own list, with exact distances;
- `enterNeighbors` (:2772-2852): one put of a neighbour's whole list for every inverse edge, **4.62 a vector**;
- the rows due.

**An arrival without a search** (`arrive` `P/grow_heal.go:808-944`):
- the same member writes;
- its provisional list, **with code distances** (:856);
- the `heal.u8` byte (`came` → `set`, :955, :629);
- **no inverse list.** Arrival-side rows are 0.015 a vector against 0.083 in base.

**The blocks** (`apply` / `write`, `P/grow_heal_block.go:1338-1519`): one journal record for each block applied (3.44 M records for 3.99 M blocks).
- **The vector's own list** is put **3 or more times**, against once in base:
  - provisional at arrival;
  - **empty at the first crossing** (:1434-1439);
  - **whole at settling** (:1420-1433);
  - once more for every completion that feeds it while it is still recent (`P/grow_heal_complete.go:325-335` → :1451-1457).
- **Old lists:** one put a block that changed them (:1451-1457). That is about 9.6 a vector, about 1.05 entries a put: **about twice the 4.62 old lists a base insert enters.**
- **The mark** is cleared at settling (`P/grow_heal.go:988`).
- **Rows:** every list put counts one change toward 64, so a block that changes N lists of a posting adds N (:1463 → `setPending`). The rows due are written in the block's own `edgeStore.settle` (:1518).

**Rewrites a vector:**

| what | base | heal |
|---|---:|---:|
| exact vector | 1 + 0.86 by layouts | 1 + 0.86 |
| member record and map entry | 1 + 1.5 by splits | 1 + 1.5 |
| its own list, put | 1 | 3 or more |
| lists put into the pending log, per vector | 5.62 | 12.65 |
| distances rewritten | 4.85 | 9.25 |
| its list inside its posting's whole row (about 235 members a row), each also carried once more by the next tombstone | about 21 times | about 47 times |
| `heal.u8` mark | — | 2 |
| journal records | 0.018 | 4.45 |

Rows are written with **46.3 distinct members per 64 changes** in heal, against 53.0 in base (`rowDistWrites.n / rowWrites.n`): more of heal's changes repeat a list that already waits.

**The block journal, rebuilt from its parts:** 7 023 of the 7 110 B/v archived.

| part | B/v |
|---|---:|
| meta: 3.44 M records × 337 B | 1 183 |
| list puts | 1 222 |
| marks | 23 |
| rows, about 26 KB each, 0.1765 a vector | 4 595 |

### 3.3 The budget, and what the counters do not cover

**The logical budget, a vector:**

| | base-a | heal |
|---|---:|---:|
| vector | 6 144 | 6 144 |
| layouts | 5 300 | 5 271 |
| bucket and file writes, marks | 3 171 | 6 356 |
| journal | 3 767 | 8 886 |
| **logical sum** | **18 382** | **26 657** |
| rusage | 27 592 | 47 458 |
| **not covered** | **9 210** | **20 801** |

**What no counter covers:**
- the lsmkv WAL of every bucket;
- the memtable flushes to segments (memtables of 10 MB; the store cycles every 1 000 arrivals, `P/grow.go:139`, :1272-1279);
- the compaction the cycle forces (:1154);
- the deletes from the bucket of what waits;
- `meta.json` and `far.json`, written to tmp and renamed at every sync;
- the centroid graph's commit log;
- filesystem metadata.

**Whether the journal and the WAL reach the disk is unknown.** The journal is truncated at every sync, and a WAL file is deleted when its memtable flushes. One multiplier `m` for what follows a bucket write, taken from base, fits both readings:
- **Reading A, the journal reaches the disk:** m = 2.90. About **2.4 KB/v** of heal is left unexplained.
- **Reading B, it does not:** m = 4.09. About **3.7 KB/v** is left.

**Heal's extra ~19.9 KB/v, by path.** Reading A; B gives the same ranking.

| path | B/v | share |
|---|---:|---:|
| **row rewrites** (logical +2.4 K × (1 + m), plus their journal copy) | ≈ 12 K | **about 60 %** |
| list puts | ≈ 3 K | about 15 % |
| per-sync files and partial-page flushes (the residual) | ≈ 2.4 K | about 12 % |
| meta in every record (+4.34 M records × 337 B) | ≈ 1.5 K | about 7.5 % |
| distances, deletes, marks, entry headers | ≈ 1 K | — |

**What only the system sees (ioreg minus rusage)** is 3 725 B/v in base, **26 903 in heal**, and 8 986 in the 300 k diagnosis run `p1`.
- **The likeliest cause is the sync cadence.**
  - Workers flush every 64 blocks, and again every time `healAll` runs dry (`P/persistent_heal.go:144-158`). Each flush syncs if anything was written.
  - `p1` measured **0.80 syncs a vector**. Base syncs about 0.0013 a vector.
- **Each sync** (`P/grow.go:1617-1636`):
  - flushes the graph log;
  - runs `WriteWAL` on 6 buckets;
  - writes `meta.json` (tmp and rename);
  - writes `far.json` (tmp and rename). It is dirty after every arrival through the histogram (`P/grow_far.go:363-366`), up to about 10 KB;
  - truncates the journal.
- That is in no counter, and plausibly most of the system-only gap. This is a hypothesis, not measured.

### 3.4 The arrival against a base insert

- **The arrival writes what a base insert does not:**
  - the `heal.u8` byte;
  - a provisional list with code distances;
  - later that same list again, empty, then whole;
  - and, through the blocks, about twice as many old-list puts.
- **A base insert writes what the arrival does not:** 4.62 inverse lists at the insert itself, with their share of rows.

## 4. What could explain +33.5 % loads at 0.99 and +4.7 % at 0.95, ranked

The numbers to keep in mind:
- **Base growths:** 70.59 and 65.53 at 0.99, so two draws of base already differ by 7.7 %.
- **The simulation's today:** 69.60.
- **The simulation, `votes16` W = 8:** 75.92 and 77.76 settled; 87.50 and 85.02 at 880 k with a backlog of 1.
- **The simulation, `votes16` W = 4 with the brake:** **81.67 settled (+17.3 %)**; 19.90 at 0.95 (+7.5 %).
- **The prototype:** 94.27 at 0.99; 19.84 at 0.95 (+4.7 %).

**R1. The form's own cost in a steady regime, with the brake. Large: about 17–25 of the 33.5 points.**
- **The evidence** is archived, from the simulation itself:
  - The only braked run settled at +17.3 %: `R/time/1m-brake/time-part4-brake-w4.md`, the settled row.
  - The W = 8 runs read +22–26 % at 880 k with a backlog of 1, before their final burst: `R/time/1m-est/time-part4-est.md` and `-w8b.md`, the `t136:r2` rows. Those are measured over the vectors present, a smaller index.
  - Their +9–12 % at the end comes after a backlog of 72 k recent vectors was healed in bulk, which a braked index never has.
- **What in the form costs at 0.99** (shared by the simulation and the prototype):
  - The deposit keeps the 16 nearest **by code**.
  - With about one recent vector a seed, the threshold 0 stops after about 4 blocks.
  - An old list's offer is decided by code but kept at its exact distance, so it can **replace an old list's worst edge with a farther one** (§5, B2).
  - The completion ranks only about 3 postings.
  - A list never grows past the edges it settled with, so a vector that settled with none stays without edges.
- **A cheap confirmation:** none needed for the size of it; the numbers are archived. For the exact counterpart, run the prepared and never-run `part4-1m-brake` (`zero:votes16:w8:recent:brake32`) and read its settled loads at 0.99.

**R2. The partition: final and fixed in the simulation, grown with splits in the prototype. Large: the likeliest cause of the remaining ~15 %.**
- **The mechanisms:**
  - **(a) Own-posting entries.** At settling a vector drops its own posting's entries. That is lossless on a final posting and lossy on a growing one, which splits about 1.4 more times a vector on average.
  - **(b) Edge counts.** On the final partition the simulation's healed vectors kept 10.5 edges a vector against today's 8.96, and 23–28 k without edges against 47.5 k. The prototype cannot get that advantage.
  - **(c) Posting size.** Postings twice as large during the run give 25 % more same-posting deposit entries, 15 % fewer blocks and seed pairs before the stop, and 24 % fewer entries into deposits and into old lists (§1.11).
- **Why this one fits:** it acts on the tail, the neighbours outside the vector's final posting. That matches 0.95 being fine (the prototype +4.7 %, against +7.5 % in the simulation) while 0.99 is not.
- **Cheap confirmations:**
  1. At the end of the next 300 k run, scan the edges rows of heal and of base: edges a vector, and vectors with none. That is one read pass. Compare with 10.5 and 8.96.
  2. Count, at the flush (`P/grow_heal_block.go:1266-1271`), how many own-posting entries are dropped a vector. Count the same in the simulation's `settleOf` (`S/bench_sim_heal_test.go:1317-1319`, held − deg). If the prototype drops clearly more, (c) is confirmed.
  3. Amendment 2's edge coverage by group. The group "posting split after arrival" should carry most of heal's deficit against base. The 10 % of old vectors healed earliest should show it more than the last 10 %.

**R3. B grows from 2 to 129 instead of being 129 throughout. Small to medium, sign uncertain.**
- For most of the run the prototype heals with a smaller backlog than the braked simulation did.
- **A cheap confirmation:** a 300 k simulation smoke of `zero:votes16:w8:recent:brake32` against a brake with a large D (a small B, such as `brake1024`), reading loads at 0.99 against the vectors present. The prototype with B pinned at 129 would need one line changed.

**R4. Split-specific behaviour of the prototype. Small under the brake.**
- A half re-crosses what p had crossed, puts no entry, and settles early (§5, B3).
- Old members across the halves are never re-linked, as in base.
- **A cheap confirmation:** count settles of postings born of a split (`parent` set) that settled after a single block with no entry.

**R5. The completion's approximations. Small.**
- The graph finds 95.8 % of the exact 16. Entries are 0.42 a vector against 0.66.
- **A cheap confirmation:** a 300 k run with detection by brute force over the live centroids (a small change in `detectSome`), and compare `completeEntered` a vector.
- **If the user meant the batch rule:** that is a different form, already measured. `batch16` gave 63.67 loads at 0.99 at about 6.5 times the healing CPU of `votes16`.

**R6. Near pairs from stale votes or the graph; tie-breaks by squared L2 instead of cosine. None to small.**
- **A cheap confirmation:** none worth a run. The archived near pairs, 1.50 against 1.77 a vector, already bound it.

## 5. Bugs and suspicious points

None of these is a correctness bug that loses data. None changes quality by much on its own.

- **B1. The split lineage is lost while a completion is in flight.**
  - **Where:** `dropPosting` clears `h.parent` when no posting is open and no completion *waits* (`P/grow_heal.go:1133-1138`). It ignores completions in flight (`h.completing`).
  - **Scenario:**
    1. The completion of P (P crossed X) is in flight.
    2. X splits at a moment with no open posting, so the parent map is cleared.
    3. The completion's block goes stale and is requeued with `found = false` (`P/grow_heal_block.go:1766-1775`).
    4. Its new detection no longer sees X's halves as crossed, and crosses them again.
  - **Effect:** CPU, and at most a few extra entries.
- **B2. An offer to an old list, decided by code, can make the list worse.** This is in the form, and the simulation shares it.
  - **Where:** `offerAt(decide = code, store = exact)` (`P/grow_heal_rules.go:615-637`, from `offerByCode` `P/grow_heal_block.go:1140-1155`; simulation: `S/bench_sim_heal_test.go:855-908` with `S/bench_sim_code_test.go:153-163`).
  - **Scenario:**
    1. Old vector u is full, with its worst edge at exact distance 0.30.
    2. A recent vector a has code distance 0.29 to it, below 0.30, but an exact distance of 0.33.
    3. The 0.30 edge is dropped and a is kept at 0.33. The list is worse, and its new worst (0.33) makes the next code-decided offers easier to accept.
  - The exact distance is in hand at that moment (:1144).
  - **A cheap measure:** count offers whose `store` is greater than or equal to the worst they replace. It is not a prototype–simulation difference, but it is a plausible part of R1 at 0.99.
- **B3. Halves of a split start with nothing crossed, so a redundant first block can settle them early.**
  - **Where:** `P/grow_heal.go:1083-1087` with `P/grow_heal_rules.go:341-343`.
  - **Scenario:**
    1. A posting with recent vectors already crossed with 30 postings splits.
    2. The half's first block re-crosses the 15 most voted of them. They are already in the deposits and the old lists.
    3. The block puts no entry, so the half settles before crossing postings 31 and on.
- **B4. The seed policy decides mostly by posting number** (fairness and throughput; no quality effect).
  - **Where:** with about one recent vector in every open posting, "most recent" falls back to the lowest posting number (`P/grow_heal_rules.go:421-426`), while halves get the highest numbers (`P/grow.go:3055`).
  - **Effect:** recent vectors in recently split postings wait longest.
  - **Also:** 55 % of vote recounts waited for a busy posting (`voteSeedsThatWaited` 4.27 M of 7.74 M). That belongs to the CPU diagnosis.
- **B5. Bytes, not bugs (§3):**
  - every list put counts one change toward 64, repeats included (`P/grow_rows.go:520-530`);
  - every block record carries the full meta (`P/grow_journal.go:639-647`);
  - about 0.8 syncs a vector come from `healAll` (`P/persistent_heal.go:144-158`);
  - the own list is written empty at the first crossing (`P/grow_heal_block.go:1434-1439`).

## Summary

- **The prototype implements the simulated form faithfully.** Votes, blocks, crossing by code, threshold 0, flush, kept estimator and brake match rule for rule, with only small approximations: graph instead of exact nearest postings, stale near-pair votes, L2 tie-breaks.
- **The completion 16/1 checks 16 postings and ranks only the ~3 missing ones, keeping 32.** It is not the 256-posting batch rule, which is a separate arm (`batch16`, 63.67 loads at 0.99 at ~6.5× the CPU). The prototype matches 16/1 apart from detecting with the centroid graph, and yields 0.42 against 0.66 entries a vector.
- **The simulation's own braked run was already +17.3 % at 0.99** (+22–26 % in steady state without the brake). Its +9–12 % came from a final bulk heal of a 72 k backlog. So the port adds about +15 %, not +33 %.
- **The likeliest cause of that +15 % is the partition.**
  - The simulation heals on the final, never-split partition, where dropping own-posting entries at settling loses nothing. It ends with 10.5 edges a vector against today's 8.96.
  - The prototype's postings are twice as large during the run and split about 1.4 more times a vector, so those neighbours end up in other postings with no edge.
  - The prototype's counters show exactly that shape, and the loss sits at 0.99 and not at 0.95.
- **At a split**, votes, crossings and `self` of the posting vanish. The halves are opened from nothing crossed if they hold recent vectors, otherwise treated as settled. Deposits and estimators survive. Old members are never re-linked across the halves, as in base.
- **Bytes:** heal writes 47.5 KB against 27.6 KB a vector by rusage. About 60 % of the extra is row rewrites: 12.65 list puts against 5.62, each one counting toward the 64. Then come list puts, meta in every journal record, and about 0.8 syncs a vector, which is likely most of the ioreg-only gap.
