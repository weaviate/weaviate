# Posting-edge index: healing by blocks on the real index

**Status:** design of the prototype (2026-11-30), written before its code and brought up to what the code ended as, from a reading of the index as it is in `feat/posting-edge-next` (`b50c8362af`). The mechanism is the one the user ordered and the simulations are measuring (`bench-report.md` of `feat/posting-edge-index`, "Sanado por bloques, la investigación", "Mejora incremental por bloques", the amendment that makes the block size a parameter and the stop a rule by pair, and "Sanado por bloques, variante por demanda"): a vector arrives without a search, and a worker in the background heals the lists of edges by blocks of postings, chosen by the centroids or by what a search loaded. This note says how that mechanism sits on the real index: where it departs from the insert of today, what it keeps in memory and on disk, how it is locked, and what a crash leaves. It ends with what could not be settled by reading.

**Brought up on 2026-12-02** with the form that worked in the simulation (`bench-report.md`, "El sanado por bloques en el índice real: el prototipo y su medida", pre-registered that morning): the blocks of the votes, the threshold 0, the completion of the badly covered, the crossing by code with deposits, the estimator kept, and the brake on the arrivals. It is the default of the mode now, and everything about it is in "The form that worked", at the end of the mechanism; the sections before it describe the form as first written, which stays available, and what both share.

Nothing here is measured but one table of counts over a toy index, which says so. Every other figure of cost is either a count taken from the code or arithmetic over figures of the report, and says which. What is a choice of mine, where the mechanism is silent, is marked *mine*.

The mode is off by default (`PersistentConfig.blockHeal == nil`). With it off no file is created, no goroutine starts, and every hook in the code of today is behind `g.heal != nil`; the brake costs an insert one comparison of the config. The variant by demand has two switches of its own inside the mode, both off by default.

## The insert of today

An insert is a search that writes nothing and then its writes, in order. The names are those of the code.

| step | where | lock | what it does |
|---|---|---|---|
| admit | `Persistent.AddBatch`, `admit`, `leaveOutReplayed` | `writeMu` | checks the batch, gives the tables by doc id room (`growIndex.extend`), leaves out the doc ids the index holds |
| plan | `searchWindow` → `growIndex.plan` | `mu` for reading | the posting of the vector, from the centroid graph (`centroids.nearest`); then the joint search for its 16 neighbors (`fetchedSearch.run` with `efConstruction`), which loads dozens of postings (62 at 1M and 109 at 10M, by the report) and leaves in the plan the lists of every posting it loaded (`growPlan.keep`) and the exact vectors its rescore read |
| batch | `applyIfDue`, `applyBatch` (`persistent_batches.go`) | `writeMu`, then `mu` for writing, in holds of `applyChunk` inserts | the plans of the callers are gathered and applied one after another; every hold is one step of the journal (`growIndex.step`) |
| apply | `Persistent.write` → `growIndex.apply` → `applyWrites` | inside the hold | a plan that searched before a vector left the index searches again (`outdated`); one whose posting was split chooses again (`refresh`). Then: the member in the row of its posting, the map, the routing code, its own list (`growEdges.add`), its vector (`writeVector`), its slot, when its edges were built |
| inverse edges | `enterNeighbors` | inside the hold | for each neighbor outside its posting: its list (`listOf`, from what the plan kept, or read again if `listSeq` says it changed since), its distances (`distsOf`), and the vector takes the place its distance gives it if it beats the worst (`growEdges.replace`) |
| split | `growIndex.split` | inside the hold | past the threshold, the 2-means over the exact vectors of the posting, two new postings, the old one retired; no edge changes |
| rows | `growRows.settle`, `capPending` | inside the hold | with consolidated edges a changed list waits in memory (`growIndex.pending`) and in the bucket of what waits (`setPending`); the row of a posting is written whole once it has 64 changes (`writeRow`), or when what waits is past its budget |
| journal | `growIndex.endStep` | inside the hold | everything the step wrote is one record of the journal, appended in one write, and only then handed to the buckets and the files |

Four things of it matter below:

- **A plan can be stale, and the index knows.** `growIndex.seq` counts the writes, `listSeq[p]` the write that last changed a list of posting `p`, `removedSeq` the last that took a vector out. A plan carries the count it searched with.
- **One writer.** Whoever writes holds `writeMu`, and `mu` for writing while it changes what a search reads. The passes of today (the cleanup of the deleted vectors, the refresh of the edges, the layout of the vectors) read next to the searches with `mu` for reading and write a step at a time.
- **Whoever reads holds `mu` for a short while.** A writer that waits for `mu` keeps every new reader out until it has had it (`sync.RWMutex`): a reader that held it for a tenth of a second would stop the inserts for that long, and every query that came meanwhile behind them. The readers of today hold it for a search, or for a few rows.
- **Every member of a posting has a list of edges,** even an empty one: `joinRows` fails on a member without one.

## Where the new mode departs

The mode is in the index that grows (`growIndex.heal`: `grow_heal_rules.go` for its config and the rules of the lists, `grow_heal.go` for its state and the arrival, `grow_heal_block.go` for the crossing and its apply, the crossing by code with it, `grow_heal_demand.go` for the blocks a search chooses, `grow_heal_votes.go` for the blocks of the votes, `grow_heal_complete.go` for the completion and `grow_heal_brake.go` for the count of the brake), and what drives it in the index a shard opens (`persistent_heal.go`, with the waits of the brake), as the cleanup and the refresh are split today.

| step | today | with block healing |
|---|---|---|
| plan | centroid search, then the joint search | centroid search, then `growHeal.provisional`: the two rows of its own posting and nothing else |
| apply | member, own list, inverse edges, split, rows | `growHeal.arrive`: member, provisional list as its own list, a mark that it is recent, notices in memory; split and rows as today. **No inverse edge is written** |
| after | nothing | the worker crosses blocks of postings (`healBlock`) until every recent vector is old: blocks chosen by the centroids (`growHeal.pick`), and, where they are switched on, blocks a search chose (`growHeal.pickRecord`, `growHeal.pickOwn`) |

`growIndex.plan` and `growIndex.applyWrites` branch at their top, so every way a vector comes in goes by the new path: the batches of the callers, the single insert of an index without background (`Persistent.add`), the vectors kept aside while the base was built (`drainStep`), and the plan that is made again under the lock (`Persistent.write`). The batch machinery, the holds, the journal step of a hold and the split prefetch are those of today.

The base is built in batch as today, and its vectors are old: they have the lists the build gave them.

**What the mode refuses** (*mine*; each says so when the index opens):

- **`rq.cacheMode: none`.** The provisional list is ranked by the routing codes in memory, and a notice leads to a vector whose code is in the halo of no posting. It can be done ("Open questions", 4) and is not written.
- **An index whose edges are a value per list** (`growMeta.Consolidate == 0`): the lists of a block are written as changes that wait, and the cleanup that leaves the holes only runs with consolidated edges.
- **The refresh of the edges** (`refreshEdges`): it is a second way of building the edges of an old vector, by a joint search, and its plan keeps the lists a search read.

## A recent vector: what is in memory and what is on disk

A vector is recent from its arrival until it is healed: until its posting is settled, by the blocks of the centroids, or until a crossing by demand puts fewer than two entries in its list.

| | on disk | in memory |
|---|---|---|
| the vector, its member value, its map entry, its routing code, its slot | as today | as today |
| that it is recent | one bit of its byte in `heal.u8`, a file of the index with a byte per doc id, written through the journal with the step that changes it (`growTargetHeal`) | `growHeal.state`, the file read whole when the index opens |
| its provisional list | **its list of edges, like any other**: in what waits of its posting and its bucket, and then in the row of the posting. The distances stored with it are the estimates of the routing code, not exact ones | — |
| its notices | nothing | `growHeal.notices`: by noticed doc, the recent vectors that left it a notice. `healRecent.left`: whom a recent vector noticed. `growHeal.noticedIn`: by posting, how many notices its members hold |
| once it entered a crossing: its 16 nearest of everything offered, those of its own posting with them | of those 16, the ones outside its posting: its list of edges, with their exact distances, written when the crossing is applied | `healRecent.cand`: the 16, with their exact distances |
| when it came | nothing | `healRecent.at`, and its place in the line of those that wait (`growHeal.line`) |
| its posting is open, what it has crossed with | nothing | `growHeal.postings`: by open posting, its recent vectors, a counter of its changes, the postings it crossed with since the last one, whether it crossed with itself, and its nearest postings as the centroid graph last gave them |

And of an old vector, in the same byte of `heal.u8`: the holes of its list (six bits), and one bit that tells that a crossing by demand tried it and put nothing in its list.

- **The provisional list is a real list.** A member needs a list anyway, and a real one costs what the own list of an insert costs today. A search follows it with no change to the search, the cleanup of the deleted vectors keeps it free of vectors that leave as it keeps any list, and a restart finds it where it finds every list.
- **The file and not a bucket** (*mine*). A mark is one byte that is written twice in the life of a vector and read only when the index opens. In a bucket it would be a log entry, a flush and a compaction, and one more bucket of the index in the store of the shard. The file is of the kind of `built.u32`: a write of a step, replayed from the journal (`replayGrowFiles`) whatever mode the index opens with.
- **Memory while the backlog lasts** (*mine*, counted from the structures, not measured): a notice is 4 B in the list of the noticed vector and 4 B in that of the recent one, 16 of each a vector, plus two map entries: some 250 B a recent vector that has not entered a crossing. The 16 nearest of one that has are 128 B and a map entry: some 200 B. An open posting keeps 4 B for every posting it crossed with and for every one of its nearest it asked the graph for. With 500 000 recent vectors at once, the burst of 5 % at 10M, that is 100 to 125 MB.

## The arrival

`growHeal.provisional` (the plan, with `mu` for reading, in the goroutine of the caller, next to the searches and the other plans):

1. The posting `p` of the vector: the first the centroid graph returns, as today.
2. The rows of `p`: `fetchMembers`, `fetchLists`, `joinLists`. The lists are those of the store with what waits in memory over them.
3. The scan code of every member that is not marked deleted is scored against the vector with the estimator of the scan codes; the 16 nearest are its companions (`healConfig.companions`).
4. The endpoints of the edges of the companions, each once, those the index holds and that are outside `p`, are scored with the estimator of the routing codes against the codes in memory (`sidecar.score`, which fetches ahead). The 16 nearest (`growMeta.Neighbors`) are the provisional list, with the distance the code tells.

No exact vector is read and no other posting is loaded.

`growHeal.arrive` (the writes, in the hold of its batch):

1. If the posting the plan read is not the one the vector goes to any more, because an insert of its batch split it and `refresh` chose again, the provisional list is taken again from the new one, under the lock. A plan that is `outdated` was planned again by `Persistent.write` already.
2. Of the provisional list, the endpoints that are still held and outside `p` are its edges.
3. The writes of a member of today, with that list as its own (`growEdges.add`). The byte of the doc in `heal.u8` says recent.
4. In memory: `p` is open, has one recent vector more and has changed (its crossings start again); every endpoint of the list holds a notice of the vector; the vector is last in the line of those that wait.
5. The split of `p` if it is past its threshold, the rows that are due and the cycle of the store, as today.

**A vector is findable at once:** when its writes end it is a member of its posting, scored by the scan of whoever loads the posting; its provisional edges lead out of it; and the postings of its 16 provisional neighbors lead to it through their notices.

## How a search sees recent vectors and follows notices

A search changes in one place: `growIndex.fetch`, where a posting it loaded is laid out for the visit.

- **A recent vector is a member like any other.** Its code is scanned, it is a candidate, it is rescored from its exact vector, and its list, provisional or made by blocks, is followed.
- **A notice is one more edge of the noticed vector.** If the posting holds a notice (`noticedIn[p] > 0`, one map read a posting loaded), `growHeal.withNotices` lays its edges out again with the notices of every member after its own edges, in buffers of the fetched posting kept apart (`diskPosting.noticed`): the posting the visit gets (`dp.post`) points at them, and `dp.edges`, which is what a plan keeps and what the writes read, stays the lists of the store. A posting without notices is visited as today, with no copy.
- **Nothing else of the search knows.** The endpoint of a notice is scored from its routing code in memory, as any endpoint; one that is already scored, or whose posting is loaded, is skipped by `collectEndpoints` as any other.
- **Locking:** the notices change only with `mu` held for writing (an arrival, the apply of a crossing, a delete, a split), and a search reads them with `mu` held for reading.

What a search pays: a map read for every posting it loads, and for a posting with notices a map read for every member and a copy of its edges. The simulation measured the searches over notices at 3 to 10 % more loads than over healed lists; what the lookups cost here is not measured.

## The crossing, which every kind of block shares

A block (`healBlock`) is a set of postings, who of their members ranks, and whom each of those ranks. The blocks of the centroids and the blocks a search chose differ in those three things and share the rest: how a block is loaded, the kernel, the offers, the rules of the lists, and the apply.

### The steps of a block, and its locks

| step | lock | what |
|---|---|---|
| pick | `mu` for reading, and `growHeal.pickMu` | `growHeal.pickAny`: the postings of the block; they are taken (`busy`), so that no other block in flight has them |
| load | `mu` for reading, a few postings a hold (`healLoadStep`) | `healBlock.loadSome`: the rows of the postings, and of every member a copy of what the crossing reads of it: its list, whether it is recent or marked deleted, its holes, its 16 nearest if it has them |
| read | `mu` for reading, a few hundred vectors a hold (`healReadStep`) | `healBlock.readSome`: the exact vectors the kernel asks for, and after it those of the candidates it kept, with the distances of the edges of the old ones among them |
| rank | **none** | `healBlock.rank`: the kernel, over what was loaded |
| offer | **none** | `healBlock.offer`: the exact comparisons, and the offers, over the copies of the lists |
| apply | `writeMu`, then `mu` for writing | `growHeal.apply`: the block is checked against what changed since it was picked and, if nothing did, one step of the journal writes the lists that changed and the bytes of `heal.u8` that changed; then what the block did is noted in memory. It is one hold of the index, as that of a batch of inserts (`beginHold`): the rows it writes because what waits is past its budget have the quota of one |
| release | `pickMu` | its postings are free again |

- **The block holds `mu` only while it reads the index, and never for long.** The kernel and the exact comparisons, which are nearly all its CPU, run over its own copies with no lock: next to the searches, the plans of the arrivals, their writes, and the other workers.
- **Every time it takes `mu` again it looks at whether it is stale** (`healBlock.stale`): a posting of it retired, a list of one of its postings changed (`listSeq` past the count it was picked with), a vector gone from the index (`removedSeq`). A stale block is dropped (`BlocksAborted`), and its postings are picked again as they are.
- **Several workers** run blocks at once (`healConfig.workers`). Blocks in flight share no posting.
- **The order of the locks is that of today:** `writeMu` before `mu`. The worker never holds `mu` while it waits for `writeMu`.
- **A block is all or nothing.** Its apply is one step of the journal. What is noted in memory after it (crossings, the 16 of the recent vectors, the notices that go) is noted only once the step is in the journal.

**Crossing:** every vector that ranks ranks with the kernel the members it is given, keeps the best of them (`keep`), compares them exactly, with the exact vectors read on demand and kept for the block, and every pair compared is offered to the lists of the two. A member that is marked deleted neither ranks nor is ranked.

**The kernel** (`healKernel`, swappable): `healEstimator`, the estimator of the scan codes over the exact vector of the one that ranks; `healPrefilter`, the bits that differ between two scan codes.

### The lists

| who | the rule | where |
|---|---|---|
| a recent vector | keeps the 16 nearest of everything offered, those of its own posting with them; its edges are those outside its posting. Entering its first crossing it starts from nothing: its provisional list and its notices go | `healList.offer`, `healRecent.cand` |
| an old vector | the offer is an inverse edge: in if it beats the worst, which then goes. An empty list takes nobody | `healOld.offer` |
| a list with holes | takes the offer anyway, at the place its distance gives it, and has one hole less | `healOld.offer`, `growHeal.state` |

- **Two vectors of one posting are no edge of each other:** such a pair only takes a place among the 16 of a recent vector.
- **The capacity of a list is kept as its holes** (*mine*). The simulation gives every list a capacity, what it held in the index of today or its 16 entries. The index does not know what a list once held, so it counts what it lost: the cleanup of the deleted vectors adds a hole for every edge it takes out without a substitute (`growClean.substitute` → `growHeal.holed`), and a vector that becomes old with fewer than 16 entries has the rest as holes. A list of today has none until a delete leaves one.
- **The list of a recent vector is written when it differs from the one on disk,** at the apply of every block its posting is in: after a split, an entry that was of its own posting may be an edge.

### What the apply checks, against everything else

| against | what could go wrong | what the block does |
|---|---|---|
| searches | they read the lists and the notices | nothing changes while a search runs: the apply holds `mu` for writing |
| arrivals | a vector comes into a posting of a block in flight | its lists are untouched by the block, and the offers of the block still hold. The posting has changed (`healPosting.change`): a block of the centroids does not note its crossings nor settle it, and they are done again with the new vector |
| splits | a posting of a block in flight is retired by the split an arrival brings | the block is dropped |
| the cleanup of the deleted vectors | it rewrites lists (`substitute`), takes members out (`remove`) and moves them (`merge`) while a block is in flight | `listSeq` of a posting of the block, or `removedSeq`, is past the count of the block: it is dropped |
| deletes | a member of the block is marked since it was loaded | the block is dropped. No offer of a marked vector is ever written: the cleanup counts on no new edge leading to a vector that leaves |
| another worker | two blocks over one posting | they share none (`busy`) |
| the layout of the vectors | it swaps the file of the vectors | its end holds `writeMu` and `mu` for writing; a block reads vectors with `mu` for reading, and the vector of a doc the index holds is the same in both files |
| the flush, the teardown | | they hold `writeMu`; a block whose index was closed meanwhile is dropped |

## The blocks of the centroids

**The seed** (`healSeedPolicy`, swappable): by default the open posting with the most recent vectors, the lowest number first among equals (`healSeedMostRecent`); `healSeedOldest` takes the one whose oldest recent vector came first. A seed one of whose next postings is in a block in flight waits, and the next seed by the policy is tried (*mine*: the strict rule of the simulation; `healConfig.loose` takes the nearest that are free instead).

**The block:** the seed and its next `blockPostings − 1` postings (`healConfig.blockPostings`, 8 by default, 2 to 32): its nearest by the centroid graph that it has not crossed with since its last change, nearest first (`growHeal.nextOf`).

- **The nearest postings come from the centroid graph** (`centroids.nearest` over the centroid of the seed), kept by open posting and asked again with twice the limit when they run out, or when one of them was retired. The graph is approximate and ranks by squared L2; the simulation ranks exactly, by the cosine of the centroids.
- **A posting born of a split counts as crossed with whoever crossed its parent** (`growHeal.parent`): its members were in that crossing. The lineage is forgotten only when nobody can ask for it: no posting open, and no completion waiting or in flight (`forgetLineage`; B1 of the code check of the diagnosis: a completion in flight whose block goes stale is found again from the start, and its detection reads the lineage).

**Who ranks, and whom:** the recent vectors, against all. A posting of the block is crossed with the seed; with itself, in the first block it is in since its last change, if it has recent vectors; and with another that is not the seed only when one of the two is open and the other is among its next `blockPostings − 1` to cross. Every recent vector of a posting ranks the members of the postings its own is crossed with in the block, and of its own when it crosses with itself, and keeps the 32 best of the whole block with the estimator, or 64 with the prefilter (`healConfig.keep`).

**The stop, by entries changed** (`healConfig.settled`, swappable; `healSettled` by default). After each block of a seed: with `e` the entries the crossings of its pairs put into any list, `n` its recent vectors and `p` the pairs of the seed crossed in the block, the crossing with itself not counted, the posting is settled if

    e / (n × p) < threshold / 7

The threshold (`healConfig.threshold`, 0.5 by default) is quoted for a block of 7 neighbors, so that it means the same at every block size. A seed with no posting left to cross with is settled, and so is one that crossed with `healConfig.maxPairs` postings (*mine*: a bound, 512 by default, counted apart).

**Settled:** its recent vectors become old (their bit in `heal.u8` goes, their holes are written, their 16 leave the memory), and the posting gets no block until it changes.

**It reopens when it receives vectors:** it is open again with those as its recent ones, and its crossings start again.

## The blocks a search chooses (the variant by demand)

The block is the set of postings a search of the index loaded: the ordinary search, which neither loads more nor waits. Two triggers, each with its switch, both off by default: the queries (`healConfig.demandQueries`) and searches of the worker's own (`healConfig.demandSearches`).

### Where a query hands over what it loaded, and what that costs it

`fetchedSearch.run` has, when its loop ends, the postings it loaded in its scratch (`searchScratch.touched`). There, before the rescore, it calls `fetchedSearch.record` if it is set, and only `Persistent.SearchByVector` sets it, to `growHeal.record`: the searches of the worker and those of the experiments record nothing.

| what the query pays | when |
|---|---|
| one atomic read (`growHeal.demand`) | always, with the trigger on: it is zero while no vector is recent and no old list has holes, and the search then records nothing |
| a buffer from a pool, a copy of the posting ids it loaded (4 B each, 20 to 100 of them), and a send to a channel that never waits | while there is something to heal |
| nothing else | the search loads what it would have loaded, and returns when it would have |

The line of records is bounded (`healConfig.records`, 256 by default). A record that finds it full is dropped and counted (`RecordsDropped`): the query does not wait for a worker. Nothing is allocated for a query but the first buffers of the pool.

### What the worker does with a record

1. **Takes it** (`growHeal.pickRecord`, with `mu` for reading and `pickMu`): of its postings, those that are live and in no block in flight are the block. If none of them has a recent vector or an old one with holes that was not tried, the record is let go (`RecordsEmpty`) and nothing is loaded.
2. **Loads the block,** as any block. **Who ranks:** of its members, the recent ones and the badly connected ones: an old vector with no edge, or with holes of at least a quarter of its capacity, its edges and its holes, that no crossing has tried in vain.
3. **Whom:** every one of them ranks all the members of all the postings of the block, its own with them, and keeps the 64 best (`healConfig.demandKeep`). The offers and the lists are those of every block.
4. **When a vector stops** (at the apply):
   - a recent vector whose list took fewer than two entries in the crossing is healed, and old (`healConfig.demandHealed`, 2);
   - a badly connected one stops being one when its holes are under the quarter, or when the crossing put nothing in its list: that is its bit in `heal.u8`, which a new hole takes away.

A query triggered a crossing if its record had somebody to rank once loaded (`QueriesCrossed`).

### The searches of the worker's own

`growHeal.pickOwn`: the recent vector that waits longest (`growHeal.line`, in the order they came; after a restart, in the order of their doc ids) is the query of the ordinary search of the index (`growIndex.searcher`), with `healConfig.demandEF` as its ef if it is set, and no rescore: its answer is not used, only what it loaded (`diskSearchStats.Loaded`). That is the block, with the posting of the vector itself whatever the search loaded (*mine*: the vector is healed by what it ranks, and a search that did not load its posting would leave it waiting for ever), and from there it is a record like any other. A vector that is still recent after its crossing goes to the end of the line.

**Its locks:** the search runs in the goroutine of the worker with `mu` held for reading, exactly as a query does, for as long as a query holds it, and writes nothing. It lets go of `mu` before the block is loaded: the index may change between the two, and the block then holds the postings of the search that are still live. Reading the vector of the query is one read of the file of the vectors under that same hold.

### With the blocks of the centroids

All three may be on. `healConfig.noCentroidBlocks` turns the blocks of the centroids off, for the runs that measure the variant alone.

- **What a pass of a worker takes** (*mine*): a record of a query if one waits; otherwise a block of the centroids or a search of its own, in turns, each taking the place of the other when it has nothing to do.
- **A recent vector is healed by whichever comes first:** its posting settled by the blocks of the centroids, or a crossing by demand that put fewer than two entries in its list. Its 16 nearest are the same list for both. A posting whose last recent vector is healed by demand is closed, with nothing more to cross.
- **A crossing by demand does not count as a crossing of the pairs of its postings** (*mine*): it keeps 64 of thousands, where a block of the centroids keeps 32 of the members of 8 postings. The blocks of the centroids cross those pairs again, find few entries to put, and settle the posting by their own rule.
- **Blocks of both kinds share no posting in flight.** A record leaves out the postings that are taken.

## The form that worked

The simulation settled on the arm `0:hoy:16:votes:complete=16/1:code16` of `TestSimTime` (`zero:votes16:w8:recent`), with the estimator of a recent vector kept, 8 workers, the seeds by the posting with the most recent vectors, and the brake at 1/32 (`local/diag-insert`: `bench_sim_heal_test.go`, `bench_sim_heal2_test.go`, `bench_sim_code_test.go`, `bench_sim_brake_test.go`, `bench_sim_time_test.go`). On the real index it is the default of the mode, and each of its pieces is a field of `healConfig`:

| piece | field | the form that worked (`healFormVotes`, the zero value) | the form as first written (`healFormCentroids`) |
|---|---|---|---|
| the postings of a block | `form` | by the votes of the recent vectors of the seed, G = 16 (`blockPostings`) | by the centroid graph, 8 |
| the stop | `threshold` | 0: a block whose pairs of the seed put no entry at all | 0.5 by pair |
| the completion | `completeNearest`, `completeMissing` | 16/1 | off |
| the crossing | `deposit` | by code, deposits of 16 | exact |
| the estimator of a recent vector | `keepEstimators` | kept, with its vector, from its first crossing to its settling | made in every block |
| the flushes of the workers | `flushesByWorkers`, `syncsByWorkers`, the flushes that synced; `flushesSkippedByWorkers`, those skipped for the pace |
| the brake | `brakeEvery` | B = ceil(live postings / 32) | off |
| the workers | `workers` | 8 | 1 |

A field left at zero takes the default of its form; a negative int turns off what a positive one sizes. The forms of today are one field away (`form: healFormCentroids`), with the variant by demand on top as before. What the code refuses (*mine*, `healConfig.validate`): the completion without the deposits, which it is written for; the deposits with the variant by demand, which crosses exactly and heals a vector by what one crossing put in its list; and a brake where nothing heals by itself (the blocks of the seeds off and no search of the worker's own), which would wait on the queries. With the blocks of the seeds off the brake is off by default.

The seed is the open posting with the most recent vectors, as before (`healSeedMostRecent`), and the rules of the lists are those of every block, but where the crossing by code changes them.

### The blocks of the votes (`grow_heal_votes.go`)

**The votes** (`healCountVotes`, as `simHeal.vote`): every recent vector of the seed votes for the posting of every entry of its list that the index holds (the first hop), and for the posting of every entry of the list of such an entry (the second); the seed takes no vote. The list of a recent vector is its deposit once it entered a crossing, its 16 nearest where the blocks compare exactly, and its provisional list before; that of an old vector is its list of edges. The postings voted for are ordered by their votes; among as many, by their place among the nearest of the seed by the centroid graph, one among them before one that is not, and those by the squared distance of their centroids and then by number (*mine*: the simulation ranks exactly, by the cosine of the centroids).

**The block** (`compose`, as `simHeal.planVotes`): the seed and the G − 1 postings it votes most for that it has not crossed with since it last changed, filled with its nearest by the centroid graph not crossed with when fewer have votes. The seed is crossed with every other, and with itself in its first block since it changed; the others never with themselves (the simulation's rule; the blocks of the centroids as first written cross every open posting of the block with itself in its first block). Two of the others are a near pair when one of them is open and has the other among the G − 1 it would take by its own votes, the seed left out as if crossed already. A seed one of whose postings is in a block in flight waits (the strict rule, as before), and the next seed is looked at.

**When the votes are counted** (*mine*, as the simulation charges them to its clock, `simHeal.voteUsed`): once for every block a seed plans, and only then, not every open posting every round.

- **A block of the votes starts as its seed alone** (`pickVotes`), taken as busy. The members of the seed are read (one row), and so are the rows of edges of the postings of the old vectors of its first hop, a few a hold of the index (`healBlock.voteSome`, `healLoadStep`), since the list of an old vector is on disk. With the last the votes are counted, over what the healing keeps in memory of the recent vectors and the lists read of the old ones. Then the block is made (`compose`, with `mu` for reading and `pickMu`), and goes on as any block.
- **The near pairs use the votes the others had** the last time they were a seed since they last changed (`healPosting.voted`, `votedAt`), or, with none, their nearest by the centroid graph (*mine*: the simulation counts every open posting every round; counting the others too would charge G recounts a block).
- **A seed that waits** is parked on the posting it waited for (`healPosting.waits`, `waitsFor`): the pick passes it over while that posting is live and taken, and the release of the posting, by a block that ends or a completion that lets go of it, wakes the workers (`freeAwaited`). The pick also passes over a seed whose last votes would take a posting in a block in flight, without counting them again. The next block of a parked seed is made of the votes it counted (`votesHold`, `healPosting.votesReusable`) if nothing of the seed changed since the count started: no arrival, no list of it written, none of its recent vectors crossed, no vector deleted in the index; otherwise they are counted again. A half of a split seed is not parked and counts its votes afresh (`VoteWaits` counts the seeds that waited after counting, `VoteParks` those parked, `VoteKept` the blocks made of kept votes).
- **The bound on the postings a seed crosses** (`maxPairs`, 512) stays: the centroid graph gives as many nearest as it is asked, where the simulation holds a finite list of them.

### The threshold 0 (`healSettled`)

A seed settles after a block of its own whose pairs of the seed, one at least, put no entry at all, in either direction, whatever its recent vectors (`simHeal.settles` with theta 0). A block of the seed with itself alone settles nothing; a seed with nobody left to cross with gets a block with no pair and no crossing with itself, which settles it (`healBlock.exhausted`, as the simulation settles it in its plan). The cap of `maxPairs` settles one too, as before.

### The crossing by code (`grow_heal_block.go`: `decide`, `offerByCode`, `flush`)

As `simHeal.crossByCode`. Every recent vector of a block ranks with its estimator the members of the postings its own is crossed with, keeps the best 32, and no pair is compared exactly:

- **What is offered to a recent vector goes to its deposit** (`healDeposit`, `healRecent.dep`): the 16 nearest by code of everything offered to it, its own posting's with them, in no order; one nearer than the farthest takes its place. The distance by code of a pair is that of the estimator of the one that ranks against the code of the other, for both directions.
- **What is offered to an old vector is decided by code** against the exact distances of its list (`healOld.accepts`), the worst being its last as for the insert of today, and kept, if it goes in, at its exact distance (`healOld.offerAt`): the vector is read exactly only if it may go in. One that would take the place of the worst goes in only if its exact distance beats the worst too (*mine*, B2 of the code check of the diagnosis: the simulation, frozen, keeps it whatever its exact distance, so a list could trade an edge for a farther one and become easier to enter); a hole takes it as before. Since a list changes only by an offer it takes, whether it takes any is told by the list as it was loaded, whatever the order of the offers (`decide`): the exact vectors of those that take one are read in the holds of the block, and the offers are then made in order (`offerByCode`), each with its exact distance at hand. An old list reads its vector once a block where the simulation counts a read an entry.
- **The first crossing of a recent vector** drops its provisional list and its notices, as `simHeal.enter` does: its list on disk is written empty. Until its posting settles it has no edge of its own; the old vectors that took it lead to it, and the scan of its posting finds it. Its deposit is in memory only.
- **The deposits are read exactly when their posting settles** (`flush`, as `simHeal.flushPool`). The settling is decided once the block has offered, with the index held as a search holds it (`growHeal.settles`, the same rule the apply runs): then the exact vectors of every recent vector of the seed and of every vector of their deposits the index holds are read, a few hundred a hold, and the list of each is the 16 nearest of its deposit and of what its list on disk holds (what completions offered it), at their exact distances, less those of its own posting. The apply writes them only if the seed is still unchanged, which is when it settles: what the apply decides it decided before. A vector marked deleted since its deposit was read is left out at the apply.
- **A list that settles has no hole** (*mine*, the rule of the simulation for its default arm, `simHealHolesEdges`): its capacity is the edges it has then, and it only improves its worst. Comparing exactly, the rule of before stays: what its 16 nearest lack to 16.

What is written changes with it: a recent vector's list is written twice, empty at its first crossing (only if its provisional list had an entry) and whole when its posting settles, where comparing exactly it was written at every block that changed it ("Open questions", 2).

### The estimator kept

A recent vector keeps its estimator from its first crossing to its settling (`healRecent.est`), as `simHealEstCache` does, and with it its exact vector (`healRecent.vec`; *mine*: the simulation has every vector in memory, and the index would read it again for every block it ranks in, for the exact distances of the old lists that take it, for the reading of its deposit and for its completion). The estimator is made over a copy of the vector, which no block reads again. It is in memory only, and goes when the vector settles, to its completion if it has one. Memory, by count and not measured: the vector, 6 KB at 1 536 dimensions, and what the estimator holds of the rotated query, of the order of 10 KB a recent vector in all; with the brake at 1/32, 129 recent vectors at 1M and 1 259 at 10M, some 1.3 and 13 MB. Without the brake it grows with the backlog.

### The completion (`grow_heal_complete.go`)

As `simHeal.complete` with complete=16/1. When a posting settles, its recent vectors, old from then on, wait to be completed together (`healCompletion`, in `growHeal.completions`), with what their posting had crossed with, and their kept vectors and estimators. A worker takes the completions before anything else:

1. **Who is badly covered** (`detectSome`, with `mu` for reading, a few vectors a hold): the 16 postings nearest to each vector by the centroid graph (*mine*: the simulation finds them exactly; the insert of today has them from its assignment, the arrival asks the graph for one); those that are not its own posting nor the one that settled, live and not crossed with (with the lineage of the splits, `crossedIn`) are missing. A vector with one or more missing is badly covered.
2. **Its block** is the postings of the badly covered and every posting missing for one of them, taken all at once when all are free; until then the completion waits in line with what was found.
3. **The crossing**: every badly covered vector ranks with its estimator the members of the postings missing for it, keeps the best 32, compares them exactly, and every pair is offered to the lists of both: the completed vector as an old one, which only improves its edges; an old candidate as an inverse edge; a recent one that entered a crossing to its list, which takes up to 16 (the capacity `simHeal.enter` gives it), and is read with its deposit when its posting settles; one still on its provisional list takes none. No pair of postings is noted as crossed.
4. **A completion whose block is dropped** (the index changed under it, or the hold failed) waits in line again, to be found from the start.

**Only in memory** (*mine*): a process that dies loses the completions that wait or are in flight, and their vectors stay old with the lists they settled with. A vector that leaves the index for good leaves every completion (`forgetCompleting`).

### The brake (`grow_heal_brake.go`, `Persistent.admitHeal`)

As `simTimeEnterable`: once the recent vectors reach B, a vector that comes waits until they are fewer. B = ceil(live postings / D), D = 32, recounted as the splits and the merges change the live postings (`growHeal.postingsLive`).

- **What it counts** (*mine*, for callers that plan at once): a vector is let in before its plan is made, and counts from then until it arrives (`healBrake.admitted`), when it moves to the recent vectors in the step of its arrival (`growPlan.admitted`, `healBrake.arrived`). The backlog the brake reads is the recent vectors and those let in, and a caller is let in as many as it has room for: `addInBatches` lets in a window, up to 4, and plans those. One let in that does not arrive, left out as a replay, or failed, is given back once its batch is applied.
- **Every way a vector comes in** waits: the windows of `AddBatch`; the vectors of a batch that the base was built in line by, which go one by one with `writeMu` held (`admitInLine`: at once if there is room, otherwise with `writeMu` let go while it waits, and a doc id another caller gave meanwhile is left out as a replay); and the vectors kept aside while the base was built (`settleBase` waits with no lock held; `drainInLine`, which holds `writeMu`, takes the room there is and leaves the rest for later).
- **With workers in the background** a caller waits for them: until the backlog has room, its context ends, or the index closes (`Shutdown` and `Drop` stop the brake first, and whoever waits returns an error that says the index is shut down) or fails, which it looks at every 100 ms. If no block was applied in a whole stall (5 s), it crosses one itself, and a failure of that is its own: it never waits for ever on workers that cannot heal (*mine*).
- **With none** (`noBackground`) a caller crosses blocks itself until there is room, as an insert pays in line for the passes that are on, next to the other callers that do. Only when there is nothing to heal at all, or nothing to cross, nothing in flight and nothing let in for 50 polls in a row, it is let in past B and counted (`BrakeGaveWay`; it does not happen with a config the brake is allowed with). With `noMaintenance` there is no brake (*mine*: nothing heals by itself nor in line).
- **Its lock is taken last**, under every lock of the index, and nothing is taken while it is held.

### Workers

8 by default in the form that worked (`DefaultHealWorkers`), the W = 8 of the simulation. Whoever settles the index (`Settle`) waits for the blocks in flight and the completions too (`growHeal.due`).

### A crash, the restart, deletes and splits, with the form that worked

- **The deposits, the kept estimators and vectors, the votes and the completions are only in memory** (*mine*, as the note allowed): a process that dies leaves the vectors that were recent recent, with what is on disk of them, their empty lists or what completions offered them, and the notices of that; their postings open with nothing crossed. They start again from nothing in their first crossing, as before. The apply of a block of the votes, of a settling and of a completion are one step of the journal each, as every block: before its record the block never happened, after it the whole block is there (`TestPersistentHealVotesOpensWhatACrashLeft`, at the four points of each).
- **A vector that leaves the index for good leaves every deposit** (`growHeal.forget`, *mine*: a walk over the deposits of the recent vectors, as many as the brake lets in, 129 at 1M and 1 259 at 10M), and every completion: its doc id may be given again. A deposit may hold a vector that is only marked deleted; it is left out when the deposit is read, and when the list is written.
- **Splits and merges** need nothing of the deposits: they hold doc ids, and a vector's own posting is the one it has when its deposit is read.

### Levers for later, not written

- **The prefetch of the votes** (`simHeal.voteAhead` of the simulation): the counting asking memory ahead for what it looks up.
- **A bound on the second hop of the votes** (`hop2=H` of the simulation): the H nearest of every list of the first hop, and none of the rows of edges of the old ones with H = 0.

## A crash, and the restart

| a process that dies | leaves on disk | the restart |
|---|---|---|
| while a block is loaded, ranked or offered | nothing of the block | the block never happened |
| in the apply, before its record is in the journal | nothing of the block | the same |
| after the record, while its writes are handed out | the record | the journal is applied again (`openGrowIndex`, `replayGrowFiles` for `heal.u8`): the whole block |
| between two blocks | an index, with the marks of its recent vectors | below |

**What is rebuilt, and from what** (`growIndex.openHeal`):

- **Who is recent, the holes and who was tried:** `heal.u8`. A byte of a doc the index does not hold is cleared, and so is the mark of a recent vector that is marked deleted.
- **The open postings** and how many recent vectors each has, and the line of those that wait: the marks and the posting map.
- **The notices:** from the list each recent vector has on disk, read from the rows of the open postings with what waits over them (`readEdges`), one row an open posting.
- **Not rebuilt:** what every open posting had crossed with, the 16 nearest of the recent vectors that had entered a crossing, when each came, and the records of the queries that waited. **Every open posting is crossed again from its nearest posting, and every recent vector starts again from nothing in its first crossing** (*mine*). Its list on disk, provisional or made by blocks, serves the searches until then.

Nothing is lost and no edge dangles: a vector is in the index once the step of its arrival is in the journal, with its mark; every list on disk is the list of a whole step; and an edge is only ever written to a vector that is held.

**What it costs:** the crossings of the vectors that were recent are done again, which is bounded by the backlog at the crash. The inverse edges the old vectors took before it stay.

**Why the 16 are not kept** (*mine*): one more state on disk, and a posting that resumed with its lists mostly made would change few entries in its first block and be settled by the stop rule before it reached the neighbors it had not crossed. Starting again is the stop rule working as it is specified.

## Deletes and splits while the worker runs

**A delete** (`Persistent.Delete` → `growIndex.remove`) marks the vector, as today, and with the mode on:

- **A recent vector that is marked is old at once** (`growHeal.marked`, `growHeal.heal`): its bit goes in the step of the mark, its notices and its 16 go, and its posting has one recent vector less, and is closed if it has none. Nobody is given an edge to a marked vector, so there is nothing left to heal.
- **No pass opens for a delete,** as in the simulation: the holes a delete leaves are filled by the offers of whoever is crossed later, and with the variant by demand a list that lost a quarter ranks by itself when a search loads its posting.
- **The cleanup** (`grow_clean.go`) runs as today over every list, those of the recent vectors too. Where it takes an edge out without a substitute the list has a hole (`holed`). Where it takes a vector out for good (`forget`), the notices that vector held go and its byte is cleared; the 16 nearest that the recent vectors keep in memory may name it, and its doc id may be given again, so every one of them built before the removal is built again from the list on disk when its posting is next in a block (`healList.seq` against `removedSeq`), and that posting crosses with itself again.
- **A merge** (`growClean.join`) moves the members of a posting, the recent ones with them: the posting that receives them is open and has changed (`growHeal.merged`). Every member that came old and held is made recent again, as an arrival is (the user's order, amendment 5 of the investigation): its byte, recent with `healKeptBit`, what is kept of it, a notice with each vector of its list held outside the posting, the line, the count of the brake. The cleanup never waits for the brake, since it runs with the locks the workers, and the callers that help, need to heal the backlog (the user's order of 3 December): the members count in the backlog at once, past B if they are more than its room, and the brake holds the new arrivals until the backlog is under B again (`BrakeMergesPastB` counts the merges that took it past B). They go first in the workers' turn too: the seeds take first an open posting that holds one of them (`healPosting.kept`, `growHeal.seedBefore`), and then the policy, so that with the ingest at B a posting with few of them does not wait behind the postings the arrivals keep filling for as long as the ingest lasts. Whoever had crossed with the receiving posting and not with the one merged away still counts it as crossed, as after any arrival into it, and meets the members that came from the receiving posting's side: its blocks cross it, with them ranking, against what their votes take, and every pair is offered both ways. Unlike an arrival's provisional list, such a member's list is the one it had, with exact distances, and it keeps it (`healRecent.keeps`): its first crossing leaves it on disk, its nearest in the exact form start from it, and when its posting settles it is read with the deposit, the nearest kept. The kept bit survives a restart. Those marked deleted stay as they are. `Merges`, `Requeued`, `RequeuedBlocks`, `RequeuedRanked`, `RequeuedOnlyBlocks` (the blocks of a seed only the merges brought) and their time, and `RequeuedHealed` count it.

**A split** (`growIndex.split`) comes with the arrival that fills the posting, in the same step:

- The two halves are open with the recent vectors each got, counted from their members. Each has crossed with what its parent crossed that is true of all its recent vectors (`growHeal.inherit`; *mine*, B3 of the code check of the diagnosis): what a posting crossed is true of every vector that was in it when it crossed, so the posting keeps the change it crossed each posting, and itself, at (`healPosting.crossedAt`, `selfAt`), every recent vector the change it came at (`healRecent.since`), and a half takes what its parent crossed at or after the change the last of its recent vectors came at. The arrival that fills the posting changed it already: the half that gets that vector takes nothing, the other takes what the parent crossed since its own recent vectors came, and its first block goes to postings not crossed yet instead of crossing again, with nothing to put in any list, what is in its deposits and in the old lists already, which settled it under the threshold 0 before it reached a posting new to it. The notices and the lists with holes are counted again by half. The halves remember their parent, and the lineage is forgotten, if nobody can ask for it, only after the halves took what they name by it.
- A block in flight over the posting is dropped.
- No list is written by a split, as today.

## What is written, by vector

At 768 dimensions, with the routing code of 512 bits, by value handed to the store or the files. Everything but the vector goes to the journal first, and what the store writes of it afterwards (its logs, its flushes, its compactions) is on top, as today.

| | the insert of today | the arrival |
|---|---:|---:|
| the exact vector, to its file | 3 072 B | 3 072 B |
| the member, in the row of its posting | 112 B | 112 B |
| map, routing code, slot, when built | 4 + 72 + 4 + 4 B | the same |
| its own list, to what waits | up to 129 B | up to 129 B |
| the lists of the neighbors it enters, to what waits | 4.5 lists of 129 B, by the report | **none** |
| that it is recent | — | 1 B |
| what waits, in all | 661 to 730 B, measured growing to 10M | up to 129 B |
| rows of edges written again, with their distances | 1.7 to 3.3 KB, measured: 0.11 to 0.21 rows of 13.6 KB an insert | a sixtyfourth of a row for its one change, some 0.2 KB |

And by pass, for every block applied:

| | bytes |
|---|---:|
| the list of every recent vector of the block that differs from the one on disk | up to 129 B each |
| the list of every old vector that took an entry | up to 129 B each |
| the byte of every vector that is healed, and of every old one whose holes changed or that was tried | 1 B each |
| the rows of the postings that reach 64 changes, as today | 13.6 KB a row |
| what was crossed, the 16 nearest, the notices, the records | nothing |

- **The arrival writes less than the insert of today:** the lists of the neighbors, and the rows they fill, are not written.
- **The passes may write more than the insert saved** (*mine*; arithmetic over the simulation, not measured). The simulation counts, for every hundred recent vectors of a pair crossed, 109 to 134 entries in the stage of the 16 nearest postings, 14 to 22 in the next, 6 to 10, 2.4 to 4: some 23 to 27 entries a recent vector up to the 128 nearest, in its own list and in those of old vectors. A list is written once a block however many entries it took, so the lists written a recent vector are fewer than its entries, and I cannot say by how much: between the 5.5 an insert writes today and four times that. The changes that fill the rows of the postings grow with them. The counters below tell (`ListsWritten`, `BlockRows`), and it is the first thing to measure against the criterion of the order, a write per vector no larger than that of the base.

### First counts, on a toy index (2026-11-30, once the code ran)

*Not a benchmark and not timed: the counters of the index itself, in a test that is not kept, over an index of 600 vectors of base and 600 arrivals of 144 dimensions, 9 postings, with one caller and no worker in the background. The vector of every arrival, 576 B to its file, is in no column. At this size a block of 8 is nearly the whole index, and the recall at 10 is 0.97 with the mode off and on: it says nothing of the quality at a real size.*

| by arrival | journal | log of what waits | rows of edges | lists the blocks wrote | postings the blocks loaded |
|---|---:|---:|---:|---:|---:|
| the insert of today | 1 892 B | 334 B | 343 B, 0.092 rows | its own and 4.8 inverse | 5.0, by its search |
| the arrival alone | 795 B | 129 B | 90 B, 0.018 rows | | none but its own |
| arrival and healing, the 600 arrive and then are healed | 1 330 B | 267 B | 158 B, 0.036 rows | 2.7 | 0.05 |
| in groups of 100, each healed before the next | 1 996 B | 411 B | 296 B, 0.082 rows | 5.1 | 0.18 |
| in groups of 20 | 2 522 B | 507 B | 419 B, 0.112 rows | 6.6 | 0.84 |
| in groups of 5 | 2 900 B | 529 B | 468 B, 0.125 rows | 7.0 | 2.51 |

- **What the healing writes goes with how many recent vectors a block finds.** Healed all at once, an arrival and its healing write 0.7 times the journal of an insert of today. With a worker that keeps up, a few arrivals a block, 1.05 to 1.5 times: the list of a recent vector is written again in every block that changes it, 5 to 7 lists an arrival where the insert of today writes 5.8.
- **The entries are the same however they come:** 20 to 22 an arrival, 14 to 17 into the lists of recent vectors and 4 to 6 into those of old ones, for 900 to 1 200 code distances and 42 to 68 exact ones.
- **So the question of the write per vector is open in the direction it was feared** ("Open questions", 2), and the regime the investigation calls sustained is the expensive one. Writing the list of a recent vector once, when it is healed, is what these counts point at.

**And a smoke with everything running,** in a test that is not kept either: a base of 4 000 vectors and 12 000 arrivals of 144 dimensions, some 215 postings at the end, with 4 callers, 4 workers and 2 readers that query all along, on a machine that ran nothing else. The clock is that of one run, with none of the care of a timed session: it tells that the mode runs, and nothing of what it costs.

| | the insert of today | blocks of the centroids | by demand, queries and searches of the worker |
|---|---:|---:|---:|
| the 12 000 are in | 5.2 s | 1.7 s | 2.8 s |
| nothing left to heal | | 3.9 s | 2.9 s |
| blocks applied, and dropped | | 610, 53 | 1 322, 42 |
| by arrival: postings loaded by the blocks | | 0.44 | 0.57 |
| lists written by the blocks | | 9.5 | 5.2 |
| entries into lists | | 29.1 | 23.2 |
| code distances, exact ones | | 14 957, 962 | 2 361, 168 |
| the slowest query next to it | 17 ms | 24 ms | 17 ms |
| recall at 10, 20 queries | 0.965 | 0.965 | 0.960 |

- **The stop by entries changed settled a posting after it crossed with 60 others of 215,** the most 82, with the default threshold: where the report expects it at a larger size.
- **Healing a burst three times the index, the blocks of the centroids wrote 9.5 lists an arrival,** where the toy index wrote 2.7: a posting is in many blocks before it settles, and the list of a recent vector is written in each that changes it.
- **Of the records of the queries, 397 of 2 069 found the line full and were dropped.**

## Counters

`growHealStats`, read with `Persistent.healStats`, next to those of the index (`growStats`), which go on counting the member, the vector and the rows.

| what the harness asked for | counter |
|---|---|
| entries changed | `Entered`, and by whom: `EnteredRecent`, `EnteredOld`, `HolesFilled`; `EnteredSelf` for those of two vectors of one posting, which the stop rule does not count |
| blocks | `Blocks`, `BlocksAborted`, and by kind `CentroidBlocks`, `QueryBlocks`, `OwnBlocks`; `Pairs`, `SeedPairs`, `NearPairs`, `SelfCrossings` |
| postings loaded | `PostingsLoaded`, `RowsRead`; `VectorsRead`, `DistsRead`; `CodeDistances`, `ExactDistances`; `GraphQueries` |
| bytes written | `ListsWritten`, `MarksWritten`, `BlockPending`, `BlockRows`, `BlockJournal`; of the arrival, `Arrivals` with the counters of the index |
| backlog of recent vectors and of open postings | `RecentVectors`, `OpenPostings`, and `NoticesHeld`, `CandidateLists`, `HoledLists` |
| age of the oldest recent vector | `OldestRecent` |
| how far a posting went before it settled | `Settled`, `SettledVectors`, `SettledPairs`, `SettledPairsMax`, `SettledBlocks`, `SettledByCap`; `healConfig.onSettle` gives each, for a distribution |
| the arrival | `Companions`, `Endpoints`, `ProvisionalEdges`, `Notices`, `ArrivalsReplanned`, `ArrivalRows` |
| the search | `NoticedLoads`, `NoticeEdges` |
| records taken and dropped | `RecordsQueued`, `RecordsDropped`, `RecordsTaken`, `RecordsEmpty`, and `RecordsWaiting` for those in line now |
| queries that triggered a crossing | `QueriesCrossed` |
| the searches of the worker | `OwnSearches`, `OwnSearchLoads`, `OwnSearchTime` |
| vectors crossed and healed by demand | `DemandRecent`, `DemandBad` for those that ranked; `DemandHealed`, `DemandTried` for the recent ones healed and the badly connected ones tried in vain; `DemandEntered` |
| time | `PickTime`, `LoadTime`, `RankTime`, `OfferTime`, `ApplyTime` |
| the votes | `VoteRecounts`, one a block a seed planned; `VoteRows`, the rows of edges they read for the old vectors of their first hop; `VoteFirstHop`, `VoteSecondHop`, the entries they went through; `VoteWaits`, the seeds that waited after counting; `VoteParks` (`voteSeedsParked`), the seeds parked on the posting their block waited for; `VoteKept` (`voteSeedsThatKeptVotes`), the blocks made of the votes their seed kept |
| the crossing by code | `EnteredRecent` counts the entries into deposits; `InverseReads`, the exact vectors read for entries old lists took; `SettleReads`, those read when deposits were read into lists, an entry a read as the simulation counts them; `Deposits` and `KeptEstimators`, the recent vectors that hold one now |
| the completion | `CompleteChecked`, `CompleteBad`, the vectors checked and those badly covered; `Completions`, `CompleteLoads`, `CompleteEntered`, `CompleteGraph`; `CompletionsWaiting`, now |
| the brake | `BrakeWaits` and `BrakeWaitTime`, the callers that waited and for how long in all; `BrakeBacklog`, what it reads now (the recent vectors and those let in that have not arrived), `BrakeAdmitted` of those the second, and `BrakeCap`, B; `BrakeMostRecent`, the most recent vectors at once; `BrakeHelped`, the blocks callers crossed while they waited; `BrakeGaveWay`, the vectors let in past B; `BrakeOver`, the arrivals that left more recent vectors than B, but for what the merges took past it; `BrakeMergesPastB`, the merges whose members, made recent again with no wait, took the backlog past B |

## Open questions and risks

What reading the code and the report did not settle.

1. **An arrival into an open posting starts its crossings again** (*mine*; the simulations of the report never interleave the two). Its recent vectors that were crossed already cross again and change nothing, so `e / (n × p)` is diluted by them, and the vector that just came may be settled with fewer neighbors than it would reach alone. Under a steady ingest a posting may also be reopened faster than it settles. Two fixes are at hand and neither is coded: count in `n` only the recent vectors that came since the crossings last started, or keep by pair the count of arrivals it was crossed at. Part 3 of the investigation is where it shows.
2. **The write per vector may exceed that of the base** (above, and the first counts on a toy index: 1.05 to 1.5 times the journal of an insert of today when the worker keeps up, 0.7 times when it heals a burst at once). If it does at a real size: write the list of a recent vector once, when it is healed, and keep it in memory until then (a crash already starts those again); or count the changes of a block as one for the rule of the rows.
3. **A crash costs the crossings of the backlog again.** With a backlog of hours that is hours. Keeping the crossings on disk is the alternative, with the hole of the stop rule said above.
4. **`rq.cacheMode: none` is refused.** It needs: the halo of its own posting read at the arrival, a third row, since the endpoints of its companions are in it; the routing code of every recent vector in memory for as long as it has notices, and `scoreEndpoints` falling back to it; and the halo of every posting kept up when a block changes a list (`addHalo`), with the codes read from their bucket.
5. **The nearest postings are those of the centroid graph:** approximate, by squared L2, kept by posting and stale after the splits around it. A posting the graph misses is never crossed with. The simulation has the exact ranks.
6. **A merge crosses again more than it needs.** The halves of a split take what their parent crossed that is true of their recent vectors (above); a merge makes every member it moved recent again, and they cross again with whatever their votes take, postings they had crossed with before among them, at the price of the blocks of the receiving posting (`RequeuedOnlyBlocks`, `RequeuedOnlyTime`). That whoever had crossed with the receiving posting never met them (pinned red by 2707a45d3e) is fixed so, by the user's order: they meet from the receiving posting's side, as an arrival meets them (`TestPersistentHealMergeMeetsWhoCrossedTheReceivingPosting`). The other fix, uncrossing the receiving posting, or its ancestor, for whoever had not crossed the one merged away, was not needed and is not coded.
7. **The pick is a scan of the open postings under a mutex,** and asks the centroid graph inside it. With 40 000 open postings and 8 workers it is tens of milliseconds a second of one core, by count; `PickTime` tells. A heap by the policy would take it away.
8. **The apply of a block writes rows with the index held for writing,** as an insert does when a posting reaches its 64 changes, and a block can fill several postings at once: a block by demand, of dozens of postings, the more so. What a query waits for the index then is the measure of `next` ("la parada de 345 ms"), and is not measured here. The quota of rows a hold (`budgetRows`) holds for those the budget asks for, and not for these.
9. **A block that is dropped is computed again, whole.** Every mark of a member of a block in flight, every step of the cleanup over one of its postings and every split of one drops it. A block of the centroids is in flight for tens of milliseconds; one by demand, with a thousand vectors ranking over ten thousand, for a second or more, by the kernel times of the report, over dozens of postings: under an ingest that splits a posting every few milliseconds it may rarely get to its apply. Nothing bounds it, and `BlocksAborted` tells. A block by demand cut into parts by its ranking vectors is the fix at hand.
10. **The distances of a provisional list are estimates,** in the bucket where every other distance is exact. Nothing compares against them while the vector is recent, and its first crossing replaces them. The cleanup appends substitutes with exact distances after them, and a vector that is marked deleted while provisional keeps them for as long as it stays: only a substitute is ever taken from its list.
11. **The holes are an approximation of the capacity of the simulation.** They exist only from the day the mode is on, a list of today that was short from its insert has none, six bits hold up to 63, and whether a list made by blocks should count its entries of its own posting towards its 16 once it is old is my reading of "sus 16 entradas".
12. **An old vector that is offered an entry has its distances read from their bucket,** one read of the store a vector, unless they wait in memory. A block with many recent vectors offers to most of the old ones of its postings.
13. **The exact vectors of a block are read one by one,** on demand: up to `keep` for every vector that ranks, from a file that is in the order of the postings only up to its last layout. In cold they are random reads, which the simulation does not have. A block by demand may hold in memory the vectors of all its members: 16 000 of them are 49 MB at 768 dimensions, a worker.
14. **Memory grows with the backlog** (above), with no cap. An ingest faster than the workers grows the notices without bound.
15. **The mode can be turned off over an index that has recent vectors.** They keep the lists they have, the file stays, and nothing clears the byte of a doc that leaves meanwhile: a doc id given again may be found recent, or with holes, when the mode comes back, and is then healed again or takes a few entries more. Harmless, and not tidy.
16. **The age of the oldest recent vector, and the order of the line, start again when the index opens:** when a vector came is not on disk.
17. **What the stop rules count is what the crossing offered,** over copies of the lists. What is written is that, less the entries that became of its own posting meanwhile. The two differ by little, and are counted apart (`Entered`, `ListsWritten`).
18. **Nobody flushes after the worker** but the worker, once a pace (`healFlushPace`, 200 ms) at most: at the end of a run of blocks, every `healFlushEvery` blocks and when it wakes with nothing to cross, it flushes the index if none did in the last pace, and skips otherwise (`flushesSkippedByWorkers`). A worker that wakes with nothing to cross and an index that is dirty past the pace makes up for a skipped flush; a clean index costs it one `writeMu`. The journal holds every block until a flush, so what a crash replays is bounded by the pace and the tick of the workers (`healCheckEvery`), or by 64 MiB of journal, past which the index empties it by itself. `Settle` flushes before it returns.
19. **An old vector with no edge is found only by the way.** The index knows, without reading a row, which postings hold a recent vector and which a list with holes; it does not know which hold an old vector whose list is empty. Such a vector ranks when a record that has somebody else to heal loads its posting, and a query that loads only postings of old vectors with no edge triggers nothing. Counting them by posting means reading every row once, when the index opens.
20. **A query pays for the record while anything waits to be healed,** and what it pays is not measured. A record is the postings of one query: two queries that load the same postings are two blocks, and the second finds less to do, at the price of loading them.
21. **What a pass takes when more than one kind of block is on is mine,** and so is not counting a crossing by demand as a crossing of pairs. The simulations of the variant measure each kind alone, and then the queries first and the worker's searches for the rest. The third policy of the investigation, the open posting the queries load most, is not coded: it needs a count by posting kept up on the way of every query, which the records could feed.
22. **The search of the worker runs with no rescore.** What it loads is what the ordinary search loads, since the rescore comes after the last posting; what it costs is less than what a query costs, and the CPU the simulation counts for it is that of a whole search.

**Of the form that worked** (2026-12-02, from writing it and its tests, not from a measure):

23. **A recent vector has no edge of its own between its first crossing and its settling**, as in the simulation: its provisional list is written empty when it enters, and its deposit is only in memory. Keeping the provisional list on disk until it settles would give the searches those edges meanwhile, at the price of departing from what was measured.
24. **The deposit keeps the entries of its own posting with the others,** and they go when it is read: a recent vector whose 16 nearest by code are mostly of its posting settles with few edges, and with no hole to take more (the edges rule of the simulation). At the size of the tests every arrival settled with edges, but some with few; the completion adds those of the postings missing, and only those.
25. **At the size of the tests the threshold 0 settled no posting by itself:** every block of a seed put an entry somewhere, and a posting settled once it had crossed with every other (G = 16 is more than their postings), or by the cap. The rule is tested on its own (`TestHealSettled`), and the blocks with a cap and a threshold nothing reaches stand for the postings that settle before crossing every other. How far a posting goes before the rule settles it at 1M is the measure.
26. **A seed whose voted block has a posting in flight waits, after counting its votes.** With 4 workers over a toy index of a few postings a third of the picks waited (`VoteWaits`); every one of those is a recount of its rows charged to nobody in the simulation. The kept votes keep the same seed from being counted again while the posting is in flight, not the first count.
27. **The rows the votes read for the second hop are read with the index held for reading,** a few a hold, every time a seed plans; how many a recount is the measure (`VoteRows`). The prefetch and the bound of the second hop are the levers noted above.
28. **The completion asks the centroid graph** for the 16 nearest postings of every vector of a posting that settles, where the simulation has them exact; and its block takes all its postings at once, or waits for them, which a completion over many missing postings may do often next to busy workers.
29. **The brake lets a caller in a window at a time,** up to 4 vectors, of the room there is: with B = 129 at 1M and 8 callers in batches of 100, at most 129 vectors are let in or recent at once, a caller waits for the workers between its windows, and the batches the index applies gather fewer plans. What that costs the insert of a caller is the measure.
30. **With the brake, a merge that retires postings lowers B under the recent vectors there are,** and the members it makes recent again add to them, past B if they are many: nobody is let in until they fall under it, and the cleanup never waits (the user's order of 3 December). An arrival let in before such a merge, with room, that arrives after it, is not counted in `BrakeOver`, which counted it until `TestHealBrakeArrivalLetInBeforeAMerge`; `BrakeMergesPastB` counts the merges, and `BrakeMostRecent` sees them all.
31. **The brake bounds what item 14 left without a cap** (the notices, and now the deposits and the kept estimators) by B recent vectors, in the form that worked; the form as first written has no brake by default.
