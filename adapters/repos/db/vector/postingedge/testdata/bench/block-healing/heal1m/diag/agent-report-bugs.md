# Three defects of the block-healing prototype: red tests and fixes

Worktree `pe-work/scratch/healwt`, branch `feat/posting-edge-heal`, from `a60c719c8a` to `2707a45d3e`. Package `adapters/repos/db/vector/postingedge`. Committed locally, nothing pushed. `healfix` not touched.

## In short

| defect | red commit | fix commit | result |
|---|---|---|---|
| B2, an offer by code makes an old list worse | `a589515dbc` | `242a32b7e0` | fixed |
| B1, the split lineage is lost while a completion is in flight | `a3749754b9` | `976ac74589` | fixed, with a data race next to it |
| B3, the halves of a split start with nothing crossed | `b03f137070` | `7bae88d105` | fixed. The review is right about the effect; the fix had to go further than "copy the parent's list" |
| a merge into a crossed posting stays crossed (found here) | `2707a45d3e` | none | **red test, escalated** |

- **Every test I added was red before its fix and is green after it,** except the escalated merge test, which stays red on purpose.
- **Heal tests under `-race`:** green after each fix (33 s, 22 s, 34 s).
- **Whole package under `-race`:** one failure, the escalated merge test. No data race. 205 s.
- **Lint:** `golangci-lint` reports 0 issues, and `linter_go_routines.sh` passes.

**The gate.**
- I wrote the code blind from 15:48 to 16:22.
- At 16:22 the marker was down, `pgrep -f chain-q1` found nothing and no timed binary ran. That was before the 17:00 you gave.
- From then on, every compile, test and lint ran after a fresh check, one at a time, until 16:36.
- `chain-q1.sh` itself had already left the process list by 16:07. Its log ends at "b1 done 15:53". h1 ran under the marker until about 16:22.
- At 16:35 nothing of the chain was running or waiting. No s1 or f1 started. If they are meant to follow, they have not.

**Runs archived** in the session scratchpad, `.../scratchpad/runs/` (red-all, red-b1, red-b3, red-race-1..3, red-merge, green-*, race-heal-*, race-package, lint). The scratchpad is temporary. Everything that matters is quoted below.

## B2: an offer by code can make an old list worse

**The defect.** `healOld.offerAt` decided by the code distance against the worst exact distance of the list, but stored the entry at its exact distance. An entry decided under the worst but exactly farther than it replaced the worst. The list got worse, and the new, farther worst let the next offers by code in more easily.

**Red, `a589515dbc`** (`grow_heal_rules_test.go`):
- `TestHealOldOfferAt`, the brief's scenario: worst 0.30, 0.29 by code, 0.33 exactly. Also the case at exactly the worst, and the old case that pinned the bad rule (0.6 by code, 0.9 exactly, worst 0.7). That case now expects the worst to stay.
- `TestHealOldOffersByCodeNeverWorsenTheList`: offers in sequence. One refused for its exact distance leaves the worst in place, and the next offer is decided against that worst. It also covers a hole filled first.
- `TestHealBlockOfferByCodeKeepsTheNearerEdge`: through `healBlock.offerByCode`, built in memory. The entry must not count as entered, nor for the stop rule (`entered`).

The red run, failing lines (unfixed code):
```
--- FAIL: TestHealOldOfferAt/a_full_list_whose_worst_is_at_0.30,_offered_at_0.29_by_code_and_0.33_exactly
    expected: []uint32{0x1, 0x2}        actual: []uint32{0x1, 0x3}
    expected: []float32{0.1, 0.3}       actual: []float32{0.1, 0.33}
--- FAIL: TestHealOldOfferAt/by_code_under_the_worst,_farther_than_the_worst_exactly:_the_worst_stays
    expected: []float32{0.5, 0.7}       actual: []float32{0.5, 0.9}
--- FAIL: TestHealOldOffersByCodeNeverWorsenTheList/refused,_then_decided_against_the_worst_it_kept
    offer 0, of doc 3: expected false, actual true
    offer 1, of doc 4: expected false, actual true     (let in by the worse worst, 0.31 < 0.33)
--- FAIL: TestHealBlockOfferByCodeKeepsTheNearerEdge/farther_exactly_than_the_worst
    expected: []uint32{0x12c, 0x12d}    actual: []uint32{0x12c, 0x64}
    entries into the old list: expected 0, actual 1
    entries of the seed into the other posting, for the stop rule: expected 0, actual 1
```

**Fix, `242a32b7e0`.**
- An offer that would replace the worst goes in only if its exact distance also beats the worst (`store >= worst` refuses).
- A hole is filled as before.
- `accepts`, which decides by code whether the exact vector is worth reading, is unchanged. So the exact reads stay the same; only the entries change.
- The design note says the prototype now departs from the simulation here.

**Green:** all 3 tests and their 16 subtests pass. Heal tests under `-race`: ok.

**The simulation keeps the old rule** (`simHeal.offerAt`, `diag/src/.../bench_sim_heal_test.go:855` and `bench_sim_code_test.go:153-163`, whose own test still asserts "decided at 0.6, below the worst 0.7" with 0.9 exactly). It is frozen and I did not change it. So every simulated number, R1 of the code check included, is of the old rule. What the fix is worth in loads at 0.99 is not measured.

## B1: the split lineage is lost while a completion is in flight

**The defect.** `dropPosting` cleared `h.parent` when no posting was open and no completion waited. It ignored the completions in flight (`h.completing`).

**A precision on the review's scenario.** In `split` the map was cleared *before* the halves' own lineage was set. So a split of X alone keeps X's halves. They are lost at the next clear: another split, a split of a half, or a retire, while the completion is still in flight. The tests cover all three.

**Red, `a3749754b9`.**
- `TestHealLineageWhileACompletionNeedsIt`, in memory, uses detectSome's own predicate (`healMissing` with `crossedIn`). Seven journeys:
  - in flight with two splits;
  - in flight with a split of a half;
  - in flight with a retire;
  - waiting;
  - requeued with what it found;
  - in flight with a posting open;
  - done, where the lineage must go, which pins the memory bound.
- `TestPersistentHealCompletionKeepsTheLineageOfWhatItCrossed`, through the index:
  1. A completion is queued for doc 0, having crossed the nearest posting.
  2. Right before its apply, that posting and another posting of its block are split.
  3. The block is dropped (stale), and the completion is found again from the start.
  4. The **second detection** must not take the halves of the crossed posting for missing.

The red run, failing lines (unfixed code):
```
--- FAIL: TestHealLineageWhileACompletionNeedsIt/in_flight;_the_posting_it_crossed_splits,_then_another,_with_none_open
    expected: []uint32{0xc, 0xd, 0x4}   actual: []uint32{0xa, 0xb, 0xc, 0xd, 0x4}
--- FAIL: TestHealLineageWhileACompletionNeedsIt/in_flight;_a_half_of_the_posting_it_crossed_splits_again,_with_none_open
    expected: []uint32{0x4}             actual: []uint32{0xb, 0xc, 0xd, 0x4}
--- FAIL: TestHealLineageWhileACompletionNeedsIt/in_flight;_the_posting_it_crossed_splits,_then_another_is_retired,_with_none_open
    expected: []uint32{0x4}             actual: []uint32{0xa, 0xb, 0x4}
--- FAIL: TestPersistentHealCompletionKeepsTheLineageOfWhatItCrossed
    persistent_heal_lineage_test.go:121: []uint32{0xa, 0x8, 0x9, 0x5, 0x3, 0xb, 0x7, 0x6, 0x1} should not contain 0x8
        posting 8, a half of posting 0 the completion crossed with, is taken for missing
    ... should not contain 0x9 (the other half)
```

**A data race next to it, found while writing the fix.**
- `dropPosting` read `len(h.completions)` without `pickMu`.
- The workers change the completions under `pickMu` with nothing of the index held (`requeueCompletion`, `completed`, in the defer of `runClocked`), while the writer splits or retires.
- `TestHealForgetsPostingsNextToTheWorkers` pins it, in the same red commit. It is red only under `-race`, 3 of 3 runs:
```
WARNING: DATA RACE
Write at 0x00c0002b5160 by goroutine 153:
  postingedge.(*growHeal).requeueCompletion()   grow_heal_complete.go:166
Previous read at 0x00c0002b5160 by goroutine 152:
  postingedge.(*growHeal).dropPosting()         grow_heal.go:1139
--- FAIL: TestHealForgetsPostingsNextToTheWorkers
    testing.go:1865: race detected during execution of test
```

**Fix, `976ac74589`.**
- `dropPosting` calls `forgetLineage`. It clears the lineage only when no posting is open and no completion waits **or is in flight**.
- It reads both under `pickMu`.
- The comment on `completions` and `completing` now says that everyone reads and changes them under `pickMu`. The design note says when the lineage is forgotten.

**Green:** all 8 subtests and the index test pass, and the race test passes 3 of 3 under `-race`. Heal tests under `-race`: ok.

## B3: the halves of a split start with nothing crossed

**What I found first: the review is right about the effect, but the obvious fix would have done nothing.**
- In heal mode every insert is an arrival.
- `arrive` calls `came` → `changed(P)`, which empties `P.crossed`, and then splits P **in the same step**.
- So at every split the parent's `crossed` is empty. Copying it into the halves changes nothing.
- What the review describes is real one level down. The recent vectors of P that came *before* the last arrival had crossed what P crossed before that arrival. The half that holds none of the arrival gets nothing crossed, re-crosses the most voted of those, puts no entry in, and under threshold 0 settles before it reaches a posting new to it.
- That is your "what the parent crossed is true for every member that was in the parent when it crossed".

**Red, `b03f137070`.** `TestPersistentHealHalvesKeepWhatTheirParentCrossed`, through the index, in blocks of 2 with the seed held by a test policy. Three journeys:
- **The split right after the parent crossed:** both halves take what it crossed, and themselves.
- **A vector arrives after the crossing, then the split:** the half that has the vector takes nothing; the other takes it all.
- **A vector arrives, the parent crosses again, then the split:** the half with the vector takes only the second crossing; the other takes both.

The split is the index's own `g.split` in a step of its own, as the arrival does it. The red run, failing lines (unfixed code):
```
--- FAIL: .../split_after_it_crossed
    half 8: the postings it has crossed with (6 recent vectors, the vector that arrived among them: false)
        expected: []uint32{0x0}   actual: []uint32(nil)
    half 8: whether it has crossed with itself: expected true, actual false
    half 8 has crossed with posting 0: Should be true; the votes of half 8 do not take posting 0 again: Should be true
    half 9: (11 recent vectors) expected: []uint32{0x0}   actual: []uint32(nil)   ... the same
--- FAIL: .../a_vector_arrived_after_it_crossed,_then_the_split
    half 9: (10 recent vectors, the vector that arrived among them: false) expected: []uint32{0x0}  actual: nil
--- FAIL: .../a_vector_arrived_after_it_crossed,_it_crossed_again,_then_the_split
    half 8: (8 recent vectors, the vector that arrived among them: true)  expected: []uint32{0x3}       actual: nil
    half 9: (10 recent vectors, ... false)                                expected: []uint32{0x0, 0x3}  actual: nil
```

**Fix, `7bae88d105`** (`growHeal.inherit`; *mine*, since the simulation never splits).

The state it needs:
- A posting keeps the change it crossed each posting at, and itself at (`healPosting.crossedAt`, `selfAt`; `changed` keeps them).
- Every recent vector keeps the change it came at (`healRecent.since`). That is set by the arrival (`cameIn`, now shared by `came`), by the opening, and by a merge that moves it.

What a half takes:
- **Crossed:** what its parent crossed at or after the change its last recent vector came at. Its first block goes to postings not crossed yet.
- **Itself:** crossed too, if the parent crossed itself since then.
- **For its own halves:** it keeps what is true of its first recent vector, with each change.
- **Nothing** if it holds a recent vector of which nothing is kept.

Two more parts of the fix:
- **Order.** `split` forgets the lineage only *after* the halves took what they name by it. Before, the clear at the start of a split could drop the lineage of a posting the parent had crossed, when the parent was the only one open. `TestHealHalvesKeepTheLineageOfWhatTheyTook` pins this order. I checked it: moving the clear back before the loop fails it.
- **Invariant.** `checkHeal` now checks that whatever an open posting has crossed was crossed at or after the change its last recent vector came at. Every heal test runs that check.

In-memory journeys, green-only (they use the new state): never crossed; both halves; an arrival after; a crossing after the arrival; a half with no recent vector; halves of halves; a merge that brought recent vectors; the lineage of what a half took.

**Green:** the index test's 3 journeys and the 4 in-memory tests pass. Heal tests under `-race`: ok.

**Its cost:** one small map a posting while it is open, bounded by the postings it crossed while open. Nothing is on disk; a restart starts from nothing crossed, as before. What it is worth in loads at 0.99 and in CPU is not measured. The code check ranked this R4, small under the brake.

## Runs under `-race`

| run | result |
|---|---|
| heal tests (`-run 'Heal\|Arrive\|Arrival'`) after the B2 fix | ok, 33 s (B1/B3 red tests skipped, then uncommitted) |
| the same after the B1 fix | ok, 22 s (B3 red test skipped) |
| the same after the B3 fix | ok, 34 s, all included |
| whole package, once, at `2707a45d3e` | FAIL only `TestHealMergeIntoACrossedPostingIsNotCrossed` (the escalated red); 0 data races; 205 s |

## Lint

At `2707a45d3e`:
- `~/go/bin/golangci-lint run ./adapters/repos/db/vector/postingedge/...`: 0 issues.
- Then `./tools/linter_go_routines.sh`: exit 0.
- Every file passes `gofumpt`.

## Anything else found

1. **ESCALATED, red test with no fix (`2707a45d3e`, `TestHealMergeIntoACrossedPostingIsNotCrossed`).** A merge into a posting that others count as crossed.
   - The cleanup's merge moves the members of p into a target T.
   - Whoever had crossed T but not p still counts T as crossed, directly or through the lineage of the splits. Its recent vectors never rank the moved members, nor give them inverse edges. A completion that waits counts T as crossed too.
   - Only moved *recent* vectors reopen T, and T then crosses from its own side only if its votes choose that posting.
   - It needs deletes, since merges come only with them. Not measured.
   - I left it unfixed because it is a choice for you: the fix is to uncross T, or its ancestor in the lineage, for whoever had not crossed p, at the cost of more crossings. The design note lists it under its open questions.
   - The package is red on this one test until that is decided.
2. **The data race in `dropPosting`,** above. It is fixed with B1.
3. **The clear-before-inheritance order in `split`,** above. It is fixed with B3.
4. **The simulation is frozen with the old B2 rule.** Its numbers are of that rule.
