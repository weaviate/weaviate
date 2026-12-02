# Fix 3 of the diagnosis (the CPU of the block healing as one package): report

Brief: `heal1m/diag/brief-fix3.md`. Worktree
`/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/healfix4`, branch
`local/heal-fix4` from `local/heal-fix2-wip` (`25f3657d69`). Package
`adapters/repos/db/vector/postingedge`. Local commits only, nothing pushed:

- `f1e2b46efe` the package (all three parts, the switch, the tests);
- `1d01368f8b` the invalidation test also splits a posting whose members are
  kept (test only);
- `ac7188911c` **RED ON PURPOSE**: a pre-existing bug of the cleanup found on
  the way (last section). The package is red by that one test, and only by
  it.

**Binary:** `heal1m/diag/postingedge-fix4.test`, built 19:10 by `buildfix.sh`
from `f1e2b46efe` with a clean tree (`postingedge-fix4.test.src.txt`). The two
commits after it change tests only: the binary's code is the tip's.

## Status at a glance

- All three parts are in, behind one switch for the tests.
- Heal tests with `-race`: pass. Whole package with `-race`: pass (173 s, before
  the red test was added). Lint and the goroutine linter: clean.
- The 30 000 smoke (`smokefix4`): grow, points and coverage all exit 0.
  Members rows read a vector: **55.4 → 1.0** (98.3 % of the member loads from
  memory). Its CPU a vector, 11.25 ms, ran on a busy machine, so I added a
  paired run of the fix 2 binary and this one back to back
  (`smokefix4-ab-fix2`, `smokefix4-ab-fix4`): **12.18 → 11.15 ms of CPU a
  vector (−8.5 %), 165.9 → 184.4 inserts a second (+11 %)**, at 30 000 only,
  one draw each, and the two binaries do not share the harness byte for byte
  (fix 2's was built at 17:04, before three harness files changed; see "The
  smoke").
- Heap of the kept codes: **225 B a vector** at 1536 d (6.78 MB for 30 000,
  every live posting kept): about 225 MB at 1M, 2.25 GB at 10M.
- A pre-existing bug, pinned red and escalated: the cleanup leaves lists not
  nearest first.

## Which parts are in

All three, and the apply path of `run` is untouched (`apply`, `write`, the
apply call in `run`: not one line changed), so fix 1b (batched applies,
`local/heal-fix3`) can be laid next to it. I did not merge the two or read
fix 1b's diff: where both touch the same files a merge may still need hands.

### 1. Codes in RAM (`grow_heal_kept.go`)

- **Does the index already keep the scan codes in RAM?** No. With
  `rq.cacheMode` "routing" (what the harness runs) the sidecar keeps the
  *routing* code of every vector (`postings.go:169`; filled at
  `grow.go:1441-1482`, `grow_heal.go:922`), but at 1536 d that is the 512-bit
  code (`persistent.go:186` `DefaultRoutingBits`, used wherever the full code
  is wider, `persistent.go:1170`). The members rows carry the full scan code
  (25 words). So the members are kept apart, as the brief says.
- **What is kept:** `healKept` (`grow_heal_kept.go:49`), by posting: doc ids
  and scan codes as decoded from the members row, with the count of writes to
  that row when read (`seq`) and the posting's size. Never changed in place.
- **The counter:** `growIndex.memberSeq` (`grow.go:493`), next to `rowSeq`,
  bumped by `membersWritten` (`grow_rows.go:449`), which also bumps `rowSeq`
  (fix 1's prefetch checks are as they were) and forgets the kept members.
  Every write to a members row now calls `membersWritten` instead of
  `rowWritten`: base write `grow.go:1075`, insert `grow.go:2523`, the two
  halves of a split `grow.go:3132`, an arrival `grow_heal.go:917`, the
  cleanup's forget `grow_clean.go:674`, the merge target `grow_clean.go:818`.
  Edge-row writes keep calling `rowWritten` alone and do not invalidate the
  codes: keyed by `rowSeq`, every list written would have emptied the cache.
- **Valid when** (`keptOf`, `grow_heal_kept.go:68`): its `seq` is the
  posting's `memberSeq` and its size is `g.size[p]`, read under the index read
  lock.
- **Forgotten:** on every members-row write (`membersWritten`) and on retire
  (`dropPosting`, `grow_heal.go:1208`, which split and retire both call).
  `keepMembers` (`grow_heal_kept.go:87`) also refuses a retired posting.
- **Filled** only at use, under the read hold, from a read that is the
  current row: read under the lock, or read with no lock held and validated
  by fix 1's `prefetched` (`membersOf`, `grow_heal_kept.go:138`).
- **Used by** `loadSome` (`grow_heal_block.go:797`) and the seed's members at
  the start of the votes (`grow_heal_votes.go:247`). `planNext` plans the row
  of edges alone for a posting whose members are kept, and nothing for a
  kept seed (`grow_heal_prefetch.go:94,106`). `prefetched` matches a plan by
  any of the rows asked (`pre.what&what`, `grow_heal_prefetch.go:215`) and
  checks the size only when the plan read members. A seed that was kept when
  planned and whose row was written before its use counts as a prefetch miss
  (`plannedFor`, `grow_heal_prefetch.go:243`; `grow_heal_votes.go:258`).
- **Not used by** `provisional` (one members row per insert, ~2 % of the
  rows): the brief asks for the blocks; easy follow-up.
- **Counts:** `KeptHits`, `KeptSeedHits`, `KeptMisses`, `KeptVerified`
  (summed by block, `grow_heal.go:282`), and `KeptBytes`, `KeptPeakBytes`,
  `KeptPostings` (filled by `snapshot`, `grow_heal.go:1292`): all in
  `healCounts` of `result.json`.

### 2. Reused buffers

- **Blocks:** kept by the healing in a free list (`takeBlock`/`putBlock`,
  `grow_heal_kept.go:304,317`, at most 256), not a `sync.Pool` that the
  collector empties every other cycle.
- **Vote rows read under the lock:** decoded into the block's `dp`
  (`grow_heal_votes.go:326`, `getRow` + `decodeRow`) and taken by `voteTake`,
  as a prefetched row is, instead of `readEdges` (a map, an ids slice and a
  clone of every list, a row).
- **The lists the votes take:** copied into one buffer of the block
  (`voteArena`; `voteSet`, `grow_heal_kept.go:395`), not one clone each.
- **Distance rows:** decoded into a block buffer (`distsOf`,
  `grow_heal_kept.go:536`); both users copy them at once (`newOld`,
  `fromDisk`).
- **`healOld` copies:** kept by the block with their slices (`newOld`,
  `grow_heal_kept.go:510`). Nothing keeps them past the apply: `write` hands
  them to `edgeStore.replace`, which clones.
- **Deposits:** a block starts from the deposit the healing keeps, shared, and
  copies it only when an offer first goes in (`offerDeposit`/`ownDeposit`,
  `grow_heal_kept.go:566,576`; `healDeposit.takes`, `grow_heal_rules.go:533`,
  is `offer` without the change). For this to be race-free, the one place that
  changed a kept deposit in place, `forget`, now replaces it with a copy
  (`healDeposit.without`, `grow_heal_rules.go:553`; `grow_heal.go:1109`).
  Without that, a block reading the shared deposit with nothing held would
  race with a delete.

### 3. Dense arrays instead of the hot maps

- `memberAt`, `extraAt`: an open-addressed table reset by a generation
  (`healIDTable`, `grow_heal_kept.go:185`), O(1) reset, ~5 ns a put.
- `voteWanted`: the same table, doc id to a span of the arena.
- `voteSeen`: an array by posting stamped with a generation (`healStamped`,
  `grow_heal_kept.go:261`).
- `voteCounts`: a dense count by posting, emptied by the postings touched
  (`countVotes`, `grow_heal_kept.go:465`), the same order of first vote as
  `healCountVotes`.
- `decide`'s `takes`: a slice by member (`grow_heal_block.go:1218`).
- `compose`'s `rankOf` and `dists`: stamped arrays by posting
  (`grow_heal_votes.go:397,494`; `healDists`, `grow_heal_votes.go:632`).
- Left as they were: `prepareCompletion`'s small map and its linear scan for
  a member (not in the brief's list; one a completion), and `mergeRow`'s
  fall-back map (only for a row out of order).

## The switch

- `healConfig.noFastPath` (`grow_heal_rules.go:238`): nothing kept, and the
  maps, `readEdges`, the clones and the allocations as they were (the old code
  stays behind it, branch by branch).
- `healConfig.verifyKept` (`grow_heal_rules.go:239`): every member taken from
  memory is checked against its row, read for it, and the block fails with a
  STOP if they differ. `newHealFixture` turns it on for every heal test of the
  package that does not set `noFastPath` (`persistent_heal_test.go`), so the
  whole heal suite now checks the kept members.

## The tests, and how each fails without the code it checks

All in `persistent_heal_kept_test.go` unless named.

- **`TestPersistentHealFastPathHealsTheSame`** (line 83): every form heals
  twice, with the package on (and `verifyKept`) and off (`noFastPath`), and
  requires the same view before, the same view after (posting, lists,
  distances and byte of every vector), and the same work: 42 counters
  (`healWork`, line 29: blocks, dropped, seeds, vote waits, recounts, vote
  entries, rows and bytes of votes, graph questions, centroid distances,
  postings and members loaded, edge rows and bytes, pairs, ranked, kept, code
  and exact distances, offers, inverse reads, every kind of entry, holes,
  settled, settle reads, demand, lists taken and written with their bytes,
  edges written, vectors read, distance rows and bytes, estimators). Also:
  every member taken from memory verified against its row; members rows read
  off = read on + taken from memory; every row read on is kept; nothing kept
  off; the heap counted equals the entries kept, none of a retired posting
  (`keptConsistent`, line 404). Forms: the votes with the defaults; blocks of
  2 with 1 and with 4 postings a seed (the compose test's form); the votes
  with the reads under the lock (fix 1 off); the votes next to deletes and the
  cleanup (one vector in nine deleted after 20 blocks, cleaned, 150 more
  arrive); the centroids; the searches of the worker.
  - Fails without the code: a mutation that has `voteListOf` lose the lists
    the votes took (M7) fails it on "and heal to the same lists" (the defaults
    and the reads under the lock). Two other mutations did not fail it, both
    because the code they remove is redundant in this fixture, not because the
    test misses a change of decision: emptying the dense vote counts at the
    count (M4; `reset` empties them too, by the same touched list), and
    `decide` not noting which old lists take an offer (M6; with this kernel
    every ranker's exact vector is asked for already in `prepare`).
- **`TestPersistentHealKeptForgetsAWrittenRow`** (line 237), through the
  `afterPrefetch` hook as the brief asks: when a block has the row of edges
  alone planned for a posting whose members are kept, the hook rewrites that
  posting's members row in a step of the index, keeping its size (one member's
  code changed in its first word), so only the count of writes tells it. Then:
  the kept members are not used and are forgotten; the block's next hold
  misses its prefetch, reads the members again and keeps the new ones; every
  hold is checked against the index (`prefetchCheck`: doc ids, codes and
  edges). Then the code is written back, and the count check alone is tested
  (kept, the count bumped without forgetting: not used), the heap given back on
  forget, and the index heals to the end with every hold checked. Then a
  posting whose members are kept is split (forgotten, consistent), and it heals
  again to the end.
  - Fails without the code (mutations run on the committed tree, each file put
    back from git after): M1, `membersWritten` without the count and the
    forget, fails on "the members kept of a row written are not used", "they
    are forgotten" and in `prefetchCheck` (the block took the stale code); M2,
    without the forget alone, fails on "they are forgotten"; M3, `keptOf`
    without the count check, fails on "a row written since is not taken from
    memory". M5, `dropPosting` without the forget, does not fail it: every
    retire in the tests is preceded by a members write that already forgot the
    entry (a split by the arrival that triggers it, a merge by the cleanup's
    forget), and `keepMembers` refuses a retired posting; the forget on retire
    is defense of the heap.
- **`TestHealIDTableIsAMap`** (line 438): the table against a map through
  growth, overwrites and four resets.
- **Fix 1's prefetch tests** (`persistent_heal_prefetch_test.go`) now run with
  the kept members on: their invariant counts the loads whose members came from
  memory (`healPrefetchCounted`, line 36), their helpers tell a load planned
  with its row of edges alone from a row of the votes by `b.voting`
  (`planned`, line 183) and take its members from the row
  (`plannedMembers`, line 209), and they read the votes' lists through the new
  accessors. A bug of the helpers found there and fixed: for a row of the votes
  `splitOne` took members from `pre.dp.docIDs`, which a row-only read leaves as
  whatever the buffer held before.
- **`TestHealBlockLoadCost`** (line 467, opt-in `PE_HEAL_LOAD_COST=1`): the
  optional benchmark of one block's load, 8 postings and 1 050 members of a
  healed fixture, again and again: **83.8 µs and 96 allocations with the
  package, 120.0 µs and 160 without** (−30 %); at 1536 d, where a code is 25
  words and not the fixture's 2, the members row is the bigger share.
- **Runs:** heal tests (`-run Heal`) with `-race`: ok, 29.1 s (19:05, and the
  verbose run of the three new tests at 19:36, ok). Whole package with
  `-race`: ok, 173.0 s (19:37-19:40, on `1d01368f8b`). With `ac7188911c` the
  package is red by `TestPersistentCleanupKeepsListsNearestFirst` alone, on
  purpose.

## Heap of the kept codes

- Per member: 8 B of doc id + 25 × 8 B of code, plus the size-class rounding
  of the two arrays and ~64 B a posting: **225 B a vector** in the smoke
  (6 757 376 B for 30 000 vectors, 123 postings; 6 780 000 B and 125 in the
  paired run). At 1M: ~225 MB; at 10M: ~2.25 GB (every live posting stays kept
  once loaded, until its members row is written). If the 10M count heals,
  this needs a budget (an LRU by posting, say) first.
- `KeptBytes`, `KeptPeakBytes`, `KeptPostings` are in `healCounts`.
- The blocks are now kept with their buffers (free list). The RSS at the end
  of the paired runs: 557 MB (fix 2) and 570 MB (fix 4); the first smoke's
  694 MB was on a busy machine and is not repeated in the pair.

## The smoke

`QUALITY_N=30000 Q300K_TIMING=1 … quality300k.sh heal smokefix4`, then the pair
(same command, binaries `postingedge-fix2.test` and `postingedge-fix4.test`,
both run from this tree; results in `heal1m/diag/q300k/<label>/`):

| run | CPU ms a vector | inserts/s | member rows a vector | kept hits / misses | hit rate | kept heap | grow / points / coverage |
|---|---|---|---|---|---|---|---|
| smokefix4 (busy machine) | 11.25 | 149.4 | 1.01 (53 534 B) | 1 129 955 / 20 105 (211 705 of seeds) | 0.983 | 6.76 MB, 123 postings | 0 / 0 / 0 |
| smokefix4-ab-fix2 | 12.18 | 165.9 | 55.87 (2 869 278 B) | — | — | — | 0 / 0 / 0 |
| smokefix4-ab-fix4 | 11.15 | 184.4 | 1.01 (53 238 B) | 1 109 934 / 20 118 | 0.982 | 6.78 MB, 125 postings | 0 / 0 / 0 |

- Quality unchanged within the noise of a 30 000 run: recall 0.95 at ef 10
  (0.9659 / 0.9666 / 0.9689), 0.99 at ef 29 / 30 / 26; edge coverage "all"
  recall 0.7065 / 0.7039 / 0.7073, last tenth 0.7125 / 0.7069 / 0.7144.
- The workers' split (ms a vector settled, the pair): rows read with no lock
  held 2.77 → 2.21, vote rows read with no lock held 2.00 → 2.10, compute held
  1.84 → 1.61. Seeds picked a vector 9.98 → 10.41 and vote waits 7.10 →
  7.52 rise a little with the faster workers (more collisions on busy
  postings), the work a block does not (3.078 → 3.096 blocks a vector).
- What remains of the store's reads: the edges rows (46 a vector, ~0.41 MB)
  and the vote rows (~48 a vector, ~0.42 MB); the members rows were 2.8 MB a
  vector of the 3.6 MB.
- The pair is not a clean A/B of the tree alone: `postingedge-fix2.test`
  (17:04) and `postingedge-fix4.test` (19:10) were built with different
  md5s of `bench_heal1m_test.go`, `bench_heal1m_covscore_test.go` and
  `bench_heal1m_heal_test.go` (the harness changed in between, for the night's
  snapshots and the apply window). Nothing those changes add is on in a smoke
  as far as I can tell, but it is one draw each on a shared machine: read it as
  a direction, not a number.
- The gain at 300 000 is for the 300 000 measure to tell; I did not run it.

## Lint

`~/go/bin/golangci-lint run ./adapters/repos/db/vector/postingedge/...`: 0
issues; then `./tools/linter_go_routines.sh`: exit 0 (19:07 on `f1e2b46efe`,
again at 19:44 on `ac7188911c`).

## The gate

Before every compile, test, lint and smoke: `timed-check.sh` empty, no
`quality300k|simcov300k|run300k` (and, to spare the night's smokes, no
`night1m.sh`), and no compile in flight. The brief's `pgrep -f 'go-build|go
test'` also matches the long-lived `go run` servers (pids 83494, 87261,
83622, days old) and other sessions' waiting shells whose arguments contain
"go test"; my gate (`<scratchpad>/fix4/gate4.sh`) counts a compile as a
process whose executable is go (not `go run`), compile, link, asm, cgo, vet or
a `*.test` binary. Everything waited for three free checks 5 s apart
(`whenfree4.sh`); other sessions' 300 000 measures (f3 and f3w0 of fix 1b,
then fc) and a coverage truth held the gate from 18:12 to 19:00 and from 19:21
to 19:36, which is why the binary came at 19:10 and the tests at 19:37.

## A bug found on the way: the cleanup leaves lists not nearest first (RED, escalated)

- **What:** the cleanup of the deleted vectors (`grow_clean.go`, the pass
  over a posting's lists) keeps the edges a list does not lose, in order, and
  appends the substitutes after them at their exact distances (`kept =
  append(kept, sub)`, no sort). Whoever offers an inverse edge later takes the
  *last* entry of a list for its worst: `healOld.offerAt` ("The worst of a list
  is its last, as for the insert of today (growIndex.enterNeighbors)") and the
  insert path itself (`grow.go:2844`: an offer goes in only if nearer than the
  last entry, and `grow.go:2862` drops the last entry). So, after a cleanup,
  an offer that goes in may evict a substitute that is nearer than an older
  edge, and is placed among entries out of order. The distances stay exact; the order, and so which edge goes, is
  wrong. Silent quality loss after deletes, in the base index too.
- **Reproduced:** `TestPersistentCleanupKeepsListsNearestFirst`
  (`persistent_clean_order_test.go`, commit `ac7188911c`), red on purpose: of
  the lists the cleanup changed that were nearest first before it, **68 of 495**
  are not after it in an index that heals by blocks, **50 of 502** in one that
  inserts with a search (one vector in nine deleted). Example, doc 13: before
  `[0.1746 … 0.2999]`, after `[… 0.2751 0.3367 0.3267 0.3126]`.
- **Not caused by this package:** the equivalence test's deletes form saw it
  with the package off too (7 arrival lists, identical views on and off).
- **Not fixed:** the obvious fix (sort the list by distance after the
  substitutes) changes which edges the cleanup and every later offer keep on
  the base branch, whose delete experiments (v6.x) were measured with the
  order as it is; that decision is the user's. The night's 1M runs have no
  deletes, so they do not meet it.

## Not done, or left out

- `provisional` (the insert's own members read) does not use the kept
  members.
- No budget on the kept members (see the heap at 10M).
- The 300 000 measure (not mine to run).
