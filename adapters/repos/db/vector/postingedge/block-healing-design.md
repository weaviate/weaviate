# Posting-edge index: healing by blocks on the real index

**Status:** design of the prototype (2026-11-30), written before its code and brought up to what the code ended as, from a reading of the index as it is in `feat/posting-edge-next` (`b50c8362af`). The mechanism is the one the user ordered and the simulations are measuring (`bench-report.md` of `feat/posting-edge-index`, "Sanado por bloques, la investigación", "Mejora incremental por bloques", the amendment that makes the block size a parameter and the stop a rule by pair, and "Sanado por bloques, variante por demanda"): a vector arrives without a search, and a worker in the background heals the lists of edges by blocks of postings, chosen by the centroids or by what a search loaded. This note says how that mechanism sits on the real index: where it departs from the insert of today, what it keeps in memory and on disk, how it is locked, and what a crash leaves. It ends with what could not be settled by reading.

Nothing here is measured but one table of counts over a toy index, which says so. Every other figure of cost is either a count taken from the code or arithmetic over figures of the report, and says which. What is a choice of mine, where the mechanism is silent, is marked *mine*.

The mode is off by default (`PersistentConfig.blockHeal == nil`). With it off no file is created, no goroutine starts, and every hook in the code of today is behind `g.heal != nil`. The variant by demand has two switches of its own inside the mode, both off by default.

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

The mode is in the index that grows (`growIndex.heal`: `grow_heal_rules.go` for its config and the rules of the lists, `grow_heal.go` for its state and the arrival, `grow_heal_block.go` for the crossing and its apply, `grow_heal_demand.go` for the blocks a search chooses), and what drives it in the index a shard opens (`persistent_heal.go`), as the cleanup and the refresh are split today.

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
- **A posting born of a split counts as crossed with whoever crossed its parent** (`growHeal.parent`): its members were in that crossing.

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
- **A merge** (`growClean.join`) moves the members of a posting, the recent ones with them: the posting that receives them is open and has changed (`growHeal.merged`).

**A split** (`growIndex.split`) comes with the arrival that fills the posting, in the same step:

- The two halves are open with the recent vectors each got, counted from their members, and nothing crossed: the arrival had changed the posting already. The notices and the lists with holes are counted again by half. The halves remember their parent.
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

## Open questions and risks

What reading the code and the report did not settle.

1. **An arrival into an open posting starts its crossings again** (*mine*; the simulations of the report never interleave the two). Its recent vectors that were crossed already cross again and change nothing, so `e / (n × p)` is diluted by them, and the vector that just came may be settled with fewer neighbors than it would reach alone. Under a steady ingest a posting may also be reopened faster than it settles. Two fixes are at hand and neither is coded: count in `n` only the recent vectors that came since the crossings last started, or keep by pair the count of arrivals it was crossed at. Part 3 of the investigation is where it shows.
2. **The write per vector may exceed that of the base** (above, and the first counts on a toy index: 1.05 to 1.5 times the journal of an insert of today when the worker keeps up, 0.7 times when it heals a burst at once). If it does at a real size: write the list of a recent vector once, when it is healed, and keep it in memory until then (a crash already starts those again); or count the changes of a block as one for the rule of the rows.
3. **A crash costs the crossings of the backlog again.** With a backlog of hours that is hours. Keeping the crossings on disk is the alternative, with the hole of the stop rule said above.
4. **`rq.cacheMode: none` is refused.** It needs: the halo of its own posting read at the arrival, a third row, since the endpoints of its companions are in it; the routing code of every recent vector in memory for as long as it has notices, and `scoreEndpoints` falling back to it; and the halo of every posting kept up when a block changes a list (`addHalo`), with the codes read from their bucket.
5. **The nearest postings are those of the centroid graph:** approximate, by squared L2, kept by posting and stale after the splits around it. A posting the graph misses is never crossed with. The simulation has the exact ranks.
6. **A split crosses again more than it needs.** The halves start with nothing crossed, and their parent is remembered only on the side of whoever crossed it. A merge moves members that were crossed and are crossed again.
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
18. **Nobody flushes after the worker** but the worker: it flushes the index every `healFlushEvery` blocks and when it has no work, as the passes of today do. The journal holds every block until then.
19. **An old vector with no edge is found only by the way.** The index knows, without reading a row, which postings hold a recent vector and which a list with holes; it does not know which hold an old vector whose list is empty. Such a vector ranks when a record that has somebody else to heal loads its posting, and a query that loads only postings of old vectors with no edge triggers nothing. Counting them by posting means reading every row once, when the index opens.
20. **A query pays for the record while anything waits to be healed,** and what it pays is not measured. A record is the postings of one query: two queries that load the same postings are two blocks, and the second finds less to do, at the price of loading them.
21. **What a pass takes when more than one kind of block is on is mine,** and so is not counting a crossing by demand as a crossing of pairs. The simulations of the variant measure each kind alone, and then the queries first and the worker's searches for the rest. The third policy of the investigation, the open posting the queries load most, is not coded: it needs a count by posting kept up on the way of every query, which the records could feed.
22. **The search of the worker runs with no rescore.** What it loads is what the ordinary search loads, since the rescore comes after the last posting; what it costs is less than what a query costs, and the CPU the simulation counts for it is that of a whole search.
