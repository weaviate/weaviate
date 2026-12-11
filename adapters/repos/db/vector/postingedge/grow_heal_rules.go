//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package postingedge

import (
	"context"
	"slices"
	"time"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// The rules of the healing by blocks (grow_heal.go, block-healing-design.md):
// what an index that heals is configured with, the kernels that rank the
// members of a block, the policies that choose its seed, the stop by entries
// changed, and the lists, that of a recent vector, which keeps the nearest of
// everything offered to it, and that of an old one, which takes an offer as
// an inverse edge, or anyway while it has holes. Nothing here reads or writes
// an index.

const (
	// The byte of a doc: a recent vector, an old one that a crossing by demand
	// tried and put nothing in its list, and in the bits above them the holes
	// of the list of an old vector.
	healRecentBit  = 1 << 0
	healTriedBit   = 1 << 1
	healHolesShift = 2
	healMaxHoles   = 63
	// healKeptBit, with healRecentBit, tells a recent vector whose list is the
	// one it had as an old vector, which its crossings start from and do not
	// drop: a member a merge moved into another posting and made recent again
	// (growHeal.merged). It is the bit of healTriedBit, which only an old
	// vector has.
	healKeptBit = healTriedBit

	// DefaultHealBlock is how many postings a block of the centroids has, its
	// seed with them, in the form as first written (healFormCentroids), and
	// DefaultHealVotesBlock how many in the form that worked (healFormVotes):
	// the default of the class (constructionPostings), 12, where the
	// simulation had G = 16. A block has from minHealBlock to maxHealBlock:
	// the range of the class.
	DefaultHealBlock      = 8
	DefaultHealVotesBlock = ent.DefaultConstructionPostings
	minHealBlock          = ent.MinimumConstructionPostings
	maxHealBlock          = ent.MaximumConstructionPostings
	// DefaultHealThreshold is the entries a block must put into the lists, by
	// recent vector of its seed, for the seed to go on: quoted for a block of
	// healThresholdPairs neighbors, and taken by pair (healSettled). It is that
	// of the form as first written; the form that worked has the threshold 0,
	// which settles a seed only after a block of its own whose pairs put no
	// entry at all.
	DefaultHealThreshold = 0.5
	healThresholdPairs   = 7
	// DefaultHealCompleteNearest and DefaultHealCompleteMissing are the
	// completion of the form that worked (complete=16/1 of the simulation):
	// when a posting settles, each of its recent vectors whose 16 nearest
	// postings hold one or more its posting has not crossed with is crossed
	// with those.
	DefaultHealCompleteNearest = 16
	DefaultHealCompleteMissing = 1
	// DefaultHealCompleteReach and DefaultHealCompleteKeep are the completion
	// in the form of the rule of the batch (healCompleteBatch, completeBatch of
	// the simulation, simHealBatchReach at 1M): a badly covered vector ranks
	// by code the members of its 256 nearest postings and compares the 64 best
	// exactly. maxHealCompleteReach and maxHealCompleteKeep are the most either
	// may be asked for (the rule of the batch at 10M is 320 and 256).
	DefaultHealCompleteReach = 256
	DefaultHealCompleteKeep  = 64
	maxHealCompleteReach     = 1024
	maxHealCompleteKeep      = 256
	// DefaultHealDeposit is how many entries the deposit of a recent vector
	// keeps when the blocks cross by code (code16 of the simulation), and
	// maxHealDeposit the most it may be asked for.
	DefaultHealDeposit = 16
	maxHealDeposit     = 64
	// DefaultHealBrakeEvery is the D of the brake on the arrivals: they wait
	// while the recent vectors are ceil(live postings / D) or more.
	DefaultHealBrakeEvery = 32
	// DefaultHealWorkers is how many workers cross blocks in the form that
	// worked.
	DefaultHealWorkers = 8
	// DefaultHealEstimatorBudget is the cap on the heap the estimators the
	// recent vectors keep may take, with their vectors
	// (healConfig.estimatorBudget): 1 GiB, by the user's order of 4 December
	// (the reopen of the 1M run in memory of feat/posting-edge-memedges kept
	// 6.4 GB of them). The brake keeps them tiny while vectors arrive; the
	// members a merge past the brake requeues, or a reopen with many recent
	// vectors, are what may reach it.
	DefaultHealEstimatorBudget = 1 << 30
	// DefaultHealCompanions is how many members of its posting give a vector
	// that arrives its provisional list.
	DefaultHealCompanions = 16
	// DefaultHealMaxPairs is how many postings a seed crosses with at most
	// before it is settled whatever its blocks change.
	DefaultHealMaxPairs = 512
	// DefaultHealDemandKeep is how many candidates a vector keeps by the
	// kernel in a block a search chose, DefaultHealDemandHealed the entries
	// such a crossing must put in the list of a recent vector for it to stay
	// recent, and DefaultHealRecords how many records of queries wait for a
	// worker at most.
	DefaultHealDemandKeep   = 64
	DefaultHealDemandHealed = 2
	DefaultHealRecords      = 256
)

// healForm is which set of defaults the fields of a healConfig left at zero
// take.
type healForm uint8

const (
	// healFormVotes is the form that worked in the simulation, the arm
	// 0:hoy:16:votes:complete=16/1:code16 of TestSimTime with the estimator of
	// a recent vector kept, 8 workers and the brake at 1/32 (bench-report.md
	// of feat/posting-edge-index, "El sanado por bloques en el índice real: el
	// prototipo y su medida"): the postings of a block chosen by the votes of
	// the recent vectors of its seed, the threshold 0, the completion of the
	// badly covered, the crossing by code with deposits of 16. It is the zero
	// value.
	healFormVotes healForm = iota
	// healFormCentroids is the form as first written (block-healing-design.md,
	// "The blocks of the centroids"): the next postings of a seed by the
	// centroid graph, the threshold 0.5, exact comparisons, no completion, no
	// deposit, no kept estimator, no brake and one worker.
	healFormCentroids
)

// healCompleteForm is how the completion completes a vector it finds badly
// covered (grow_heal_complete.go). Who is badly covered is found the same way
// in both: completeNearest and completeMissing.
type healCompleteForm uint8

const (
	// healCompleteMissing is the completion of the form that worked
	// (complete=16/1 of the simulation, simHeal.complete): the vector ranks
	// the members of the postings missing for it, those among its
	// completeNearest nearest its posting has not crossed with, and keeps
	// what the kernel keeps. It is the zero value.
	healCompleteMissing healCompleteForm = iota
	// healCompleteBatch is the completion with the rule of the batch
	// (simHeal.completeBatch, the badly covered of batch=16/1): the vector
	// ranks the members of its completeReach nearest postings by the centroid
	// graph, its own left out, whether they were crossed or not, and keeps
	// completeKeep of them by code.
	healCompleteBatch
)

// healCompleteForms names the forms of the completion for the experiments
// (setCompleteForm): 16/1 for today's, batch256 for the rule of the batch
// with its defaults.
var healCompleteForms = map[string]healCompleteForm{
	"16/1":     healCompleteMissing,
	"batch256": healCompleteBatch,
}

// healConfig is how an index heals by blocks. The zero value of every field
// is its default in the form the config is of (form): for the ints, a
// negative value turns off what a positive one sizes.
type healConfig struct {
	// form is the set of defaults of every field left at zero.
	form healForm
	// blockPostings is how many postings a block of the centroids, or of the
	// votes, has, its seed with them: 2 to 32, DefaultHealVotesBlock in the
	// form that worked and DefaultHealBlock in the first one. It is what the
	// healing opens with: the blocks go by growHeal.blockPostings, which a
	// change of the class sets (constructionPostings).
	blockPostings int
	// companions is how many members of its posting give a vector that
	// arrives its provisional list.
	companions int
	// keep is how many candidates a recent vector keeps by the kernel in a
	// block of the centroids: what the kernel says, when zero.
	keep int
	// threshold is the entries a block of a seed must put into the lists, by
	// recent vector of the seed and block of 7 neighbors, for the seed not to
	// be settled: DefaultHealThreshold in the first form. Negative, a seed is
	// settled only when it has nobody left to cross with. In the form that
	// worked it is 0 when left at zero, which settles a seed only after a
	// block of its own whose pairs put no entry at all (healSettled).
	threshold float64
	// completeNearest and completeMissing are the completion of the vectors
	// of a posting that settles (grow_heal_complete.go): of the
	// completeNearest postings nearest to a vector, by the centroid graph, if
	// completeMissing or more were not crossed with its posting, it is
	// crossed with those. 16 and 1 in the form that worked, off in the first
	// one; a negative completeNearest turns it off. It needs the deposits.
	completeNearest int
	completeMissing int
	// completeForm is how a badly covered vector is completed:
	// healCompleteMissing, the zero value, or healCompleteBatch, with
	// completeReach postings ranked (DefaultHealCompleteReach when zero) and
	// completeKeep candidates kept by code and compared exactly
	// (DefaultHealCompleteKeep when zero). Those two are of the batch form
	// alone: today's form refuses them.
	completeForm  healCompleteForm
	completeReach int
	completeKeep  int
	// deposit is how many entries the deposit of a recent vector keeps, when
	// the blocks cross by code (healBlock.decide, offerByCode, flush):
	// DefaultHealDeposit in the form that worked, off in the first one, where
	// the blocks compare every pair exactly; negative turns it off.
	deposit int
	// keepEstimators has a recent vector keep its estimator, and its exact
	// vector, from its first crossing to its settling: on in the form that
	// worked, off in the first one; negative turns it off, positive on.
	keepEstimators int
	// estimatorBudget is the cap on the heap the kept estimators may take,
	// with their vectors (healEstimatorBytes), their peak never past it: one
	// that does not fit is not kept, and is made again in every block its
	// vector ranks in, as with keepEstimators off. DefaultHealEstimatorBudget
	// when zero; negative leaves no cap.
	estimatorBudget int64
	// brakeEvery is the D of the brake on the arrivals (grow_heal_brake.go):
	// they wait while the recent vectors are ceil(live postings / D) or more.
	// DefaultHealBrakeEvery in the form that worked, where the workers heal by
	// themselves; off in the first one, and negative turns it off.
	brakeEvery int
	// maxPairs is how many postings a seed crosses with at most.
	maxPairs int
	// kernel ranks the members of a block for a vector before the exact
	// comparison: healEstimator when nil.
	kernel healKernel
	// seed tells which open posting is the seed of the next block:
	// healSeedMostRecent when nil.
	seed healSeedPolicy
	// settled tells whether a seed is settled after a block that put entered
	// entries into the lists over pairs pairs of the seed, which has recent
	// recent vectors: healSettled when nil.
	settled func(entered, recent, pairs int, threshold float64) bool
	// loose has a seed take the nearest postings that are in no block in
	// flight. Without it a seed one of whose next postings is taken waits.
	loose bool
	// noCentroidBlocks leaves the blocks of the centroids out: only what a
	// search chose is crossed.
	noCentroidBlocks bool
	// demandQueries has every query hand over the postings it loaded, and a
	// worker cross them. demandSearches has a worker with nothing else to do
	// search from the recent vector that waits longest and cross what that
	// search loaded.
	demandQueries  bool
	demandSearches bool
	// demandKeep is how many candidates a vector keeps by the kernel in a
	// block a search chose, demandHealed the entries such a crossing must put
	// in the list of a recent vector for it to stay recent, demandEF the ef of
	// the searches of the worker, that of the index when zero, and records how
	// many records of queries wait for a worker at most.
	demandKeep   int
	demandHealed int
	demandEF     int
	records      int
	// workers is how many goroutines of the index a shard opens cross blocks
	// at once (persistent_heal.go): DefaultHealWorkers in the form that
	// worked, one in the first one.
	workers int
	// onSettle, when set, is called with every posting that is settled: the
	// postings it crossed with since it last changed, the blocks it was the
	// seed of since it opened, and the recent vectors that became old with
	// it. It is called with the lock of the healing held for writing
	// (growHeal.mu), and calls nothing of the index. now is the clock, for
	// the tests.
	onSettle func(posting uint32, pairs, blocks, recent int)
	now      func() time.Time
	// onComplete, when set, is called for every vector a block of a
	// completion ranks, once it compared its candidates exactly and offered
	// them, whether the block is applied or not: the postings it ranked the
	// members of, and the candidates it kept by code with their exact
	// distances. For the tests; the slices are the block's, to be copied.
	onComplete func(docID uint32, scanned []uint32, kept []uint32, dists []float32)
	// beforeApply, when set, is called by a block of a worker right before it
	// takes the index to be applied, with the context of the worker: for the
	// tests, which hold the workers there. brakeStall, when positive, is how
	// long a caller waits for the brake with no block applied before it
	// crosses one itself, healBrakeStall otherwise: for the tests too.
	beforeApply func(ctx context.Context)
	brakeStall  time.Duration
	// beforeFlush, when set, is called by a block whose seed settles once it
	// read its deposits, with no lock of the index held, right before it
	// reads them into its lists (healBlock.flush), with the context of
	// whoever crosses it: for the tests, which change the index there.
	beforeFlush func(ctx context.Context)
	// holdingPostings, when set, is called by the apply of a block that runs
	// next to the searches once the postings of the block are locked, before
	// anything is written (grow_heal_locks.go), with those postings: for the
	// tests, which hold a worker there.
	holdingPostings func(posts []uint32)
	// pickingSeed, when set, is called by a pick of the votes while it works
	// out the postings the votes of a seed would choose, with the seed: for
	// the tests, which look at what the pick holds there, and change the
	// healing under it.
	pickingSeed func(seed uint32)
	// formed, when set, is called once the postings of a block of the
	// centroids, or of the votes, are those it crosses, with pickMu held,
	// with the size the block was picked with and its postings: for the
	// tests of the size of the blocks (constructionPostings).
	formed func(size int, posts []uint32)
	// applyTaking, when set, is called by the apply of a block right before
	// it takes the lock of the healing, and pickMu to queue the completion of
	// a seed that settled, with the name of the lock: for the tests, which
	// look at what the apply holds then.
	applyTaking func(lock string)
	// timing has the workers, and the callers that cross blocks themselves,
	// split their wall time by what they wait for and do
	// (grow_heal_timing.go), for a diagnosis: off by default, when nothing
	// is measured.
	timing bool
	// markCompletions has the completion mark, in memory, the vectors it
	// finds badly covered and those it completes
	// (grow_heal_complete_marks.go), for
	// the edge coverage of a diagnosis: off by default, when nothing is
	// marked.
	markCompletions bool
	// noPrefetch has a block read the rows of the postings it loads, and
	// those of its votes, with the index held as a search holds it, as it
	// did before (grow_heal_prefetch.go): off by default, when it reads them
	// with no lock held between two holds, and uses them if they were not
	// written since. afterPrefetch, when set, is called by a block right
	// after such a read, with no lock held, with the context of whoever
	// crosses it and the block: for the tests, which write between the read
	// and its use.
	noPrefetch    bool
	afterPrefetch func(ctx context.Context, b *healBlock)
	// askNearHeld has compose ask the centroid graph with pickMu held from
	// its first try, as it did before it asked with it released: for the
	// tests that the two make the same blocks. Off by default.
	askNearHeld bool
	// noFastPath has the healing as it was before the CPU of fix 3 of the
	// diagnosis (grow_heal_kept.go): no member kept in memory, the buffers
	// and the maps of a block as they were. For the tests that the two heal
	// the same. verifyKept has every member taken from memory checked
	// against its row, which is read for it: for the tests too.
	noFastPath bool
	verifyKept bool
	// verifyDists has every distance of a list taken from memory
	// (grow_heal_dists.go) checked against its bucket, which is read for it,
	// and distsRead, when set, is told of every doc whose distances a block
	// read from their bucket: for the tests.
	verifyDists bool
	distsRead   func(docID uint64)

	// watch is told of the recent vectors that settle, and of what may end
	// what waits (persistent_heal_watch.go): the Persistent index that heals
	// sets it, and nil tells nothing.
	watch *healWatch
}

// votes tells whether the postings of a block of a seed are chosen by votes.
func (c *healConfig) votes() bool { return c.form == healFormVotes }

// byCode tells whether the blocks cross by code, with deposits.
func (c *healConfig) byCode() bool { return c.deposit > 0 }

// prefetches tells whether the blocks read the rows of their postings, and
// of their votes, with no lock of the index held.
func (c *healConfig) prefetches() bool { return !c.noPrefetch }

// completes tells whether the vectors of a posting that settles are
// completed.
func (c *healConfig) completes() bool { return c.completeNearest > 0 }

// completesByBatch tells whether the badly covered are completed with the
// rule of the batch.
func (c *healConfig) completesByBatch() bool {
	return c.completes() && c.completeForm == healCompleteBatch
}

// setCompleteForm sets the form of the completion by its name in
// healCompleteForms, with the defaults of that form: for the experiments,
// whose harness asks for it by name (PE_HEAL_COMPLETE).
func (c *healConfig) setCompleteForm(name string) error {
	form, known := healCompleteForms[name]
	if !known {
		return errors.Errorf("no form %q of the completion: 16/1 or batch256", name)
	}
	c.completeForm, c.completeReach, c.completeKeep = form, 0, 0
	return nil
}

// keeps tells whether a recent vector keeps its estimator and its vector.
func (c *healConfig) keeps() bool { return c.keepEstimators > 0 }

// healsByItself tells whether the workers find recent vectors to heal
// without being handed anything by the queries: by the blocks of the
// centroids or of the votes, or by searches of their own.
func (c *healConfig) healsByItself() bool { return !c.noCentroidBlocks || c.demandSearches }

// validate gives every field left at zero its default, and refuses what is
// out of range.
func (c *healConfig) validate() error {
	votes := false
	switch c.form {
	case healFormVotes:
		votes = true
	case healFormCentroids:
	default:
		return errors.Errorf("no form %d of the healing", c.form)
	}
	// byForm is the default of a field in each form.
	byForm := func(field *int, inVotes, inCentroids int) {
		if *field != 0 {
			return
		}
		if votes {
			*field = inVotes
		} else {
			*field = inCentroids
		}
	}
	byForm(&c.blockPostings, DefaultHealVotesBlock, DefaultHealBlock)
	if c.blockPostings < minHealBlock || c.blockPostings > maxHealBlock {
		return errors.Errorf("a block of %d postings: a block has from %d to %d", c.blockPostings, minHealBlock, maxHealBlock)
	}
	if c.companions == 0 {
		c.companions = DefaultHealCompanions
	}
	if c.kernel == nil {
		c.kernel = healEstimator{}
	}
	if c.keep == 0 {
		c.keep = c.kernel.keep()
	}
	if c.threshold == 0 && !votes {
		c.threshold = DefaultHealThreshold
	}
	byForm(&c.completeNearest, DefaultHealCompleteNearest, -1)
	if c.completeMissing == 0 {
		c.completeMissing = DefaultHealCompleteMissing
	}
	switch c.completeForm {
	case healCompleteMissing:
		if c.completeReach != 0 || c.completeKeep != 0 {
			return errors.Errorf("a reach of %d postings and %d kept are of the completion with the rule of the batch",
				c.completeReach, c.completeKeep)
		}
	case healCompleteBatch:
		if !c.completes() {
			return errors.New("the completion with the rule of the batch completes the badly covered: the completion is off")
		}
		if c.completeReach == 0 {
			c.completeReach = DefaultHealCompleteReach
		}
		if c.completeKeep == 0 {
			c.completeKeep = DefaultHealCompleteKeep
		}
		if c.completeReach < 1 || c.completeReach > maxHealCompleteReach || c.completeKeep < 1 ||
			c.completeKeep > maxHealCompleteKeep {
			return errors.Errorf("the completion with the rule of the batch over %d postings, %d kept: from 1 to %d "+
				"postings and from 1 to %d kept", c.completeReach, c.completeKeep, maxHealCompleteReach, maxHealCompleteKeep)
		}
	default:
		return errors.Errorf("no form %d of the completion", c.completeForm)
	}
	byForm(&c.deposit, DefaultHealDeposit, -1)
	byForm(&c.keepEstimators, 1, -1)
	if c.estimatorBudget == 0 {
		c.estimatorBudget = DefaultHealEstimatorBudget
	}
	brake := -1
	if c.healsByItself() {
		brake = DefaultHealBrakeEvery
	}
	byForm(&c.brakeEvery, brake, -1)
	byForm(&c.workers, DefaultHealWorkers, 1)
	switch {
	case c.deposit > maxHealDeposit:
		return errors.Errorf("a deposit of %d: %d at most", c.deposit, maxHealDeposit)
	case c.completes() && (c.completeMissing < 1 || c.completeMissing > c.completeNearest):
		return errors.Errorf("completion %d/%d: from 1 to %d postings missing", c.completeNearest, c.completeMissing,
			c.completeNearest)
	case c.completes() && !c.byCode():
		return errors.New("the completion is written for the blocks that cross by code: it needs the deposits")
	case c.byCode() && (c.demandQueries || c.demandSearches):
		return errors.New("the variant by demand crosses exactly: it is not written for the deposits of the crossing by code")
	case c.brakeEvery > 0 && !c.healsByItself():
		return errors.New("the brake waits for workers that heal by themselves: with the blocks of the centroids off, " +
			"only the searches of the worker's own do")
	}
	if c.maxPairs == 0 {
		c.maxPairs = DefaultHealMaxPairs
	}
	if c.seed == nil {
		c.seed = healSeedMostRecent{}
	}
	if c.settled == nil {
		c.settled = healSettled
	}
	if c.demandKeep == 0 {
		c.demandKeep = DefaultHealDemandKeep
	}
	if c.demandHealed == 0 {
		c.demandHealed = DefaultHealDemandHealed
	}
	if c.records == 0 {
		c.records = DefaultHealRecords
	}
	if c.now == nil {
		c.now = time.Now
	}
	switch {
	case c.companions < 1 || c.keep < 1 || c.demandKeep < 1:
		return errors.Errorf("%d companions, %d and %d candidates kept: each is one at least", c.companions, c.keep,
			c.demandKeep)
	case c.maxPairs < 1 || c.records < 1 || c.workers < 1 || c.demandHealed < 0 || c.demandEF < 0:
		return errors.Errorf("%d pairs a seed, %d records, %d workers, %d entries to stay recent, ef %d", c.maxPairs,
			c.records, c.workers, c.demandHealed, c.demandEF)
	}
	return nil
}

// healSettled is the stop by entries changed: a seed is settled after a block
// whose crossings of its pairs put fewer entries into the lists, by recent
// vector of the seed and by pair, than the threshold over the 7 pairs it is
// quoted for. One with no pair crossed, or with no recent vector, is settled.
//
// The threshold 0 is that of the simulation (simHeal.settles): a seed is
// settled only after a block whose pairs of the seed, one at least, put no
// entry at all, in either direction, whatever its recent vectors. A block
// with no pair of the seed, of the seed with itself alone, settles nothing:
// the seed with nobody left to cross with is settled by its next block,
// which has neither (healBlock.exhausted).
func healSettled(entered, recent, pairs int, threshold float64) bool {
	if threshold == 0 {
		return pairs > 0 && entered == 0
	}
	if pairs <= 0 || recent <= 0 {
		return true
	}
	// entered / (recent x pairs) < threshold / 7, with no division: at the
	// threshold itself the two sides are the same number.
	return float64(entered)*healThresholdPairs < threshold*float64(recent)*float64(pairs)
}

// healKernel ranks the members of a block for one of its vectors, cheaply,
// before the best of them are compared exactly.
type healKernel interface {
	name() string
	// keep is how many candidates a vector keeps by it in a block of the
	// centroids, when the index is not told.
	keep() int
	// vectors tells whether it ranks from the exact vector of the one that
	// ranks, which is then read before the ranking.
	vectors() bool
	// ranker returns what estimates the distance from a vector to the members
	// of a block, by their scan codes: scan is the codec of those codes,
	// vector the exact vector of the one that ranks, nil unless vectors, and
	// code its own scan code.
	ranker(scan codec, vector []float32, code []uint64) codeEstimator
}

// healEstimator is the kernel of the index: the estimator of the scan codes
// over the exact vector of the one that ranks, as a search scans a posting.
type healEstimator struct{}

func (healEstimator) name() string  { return "estimator" }
func (healEstimator) keep() int     { return 32 }
func (healEstimator) vectors() bool { return true }

func (healEstimator) ranker(scan codec, vector []float32, _ []uint64) codeEstimator {
	return scan.NewEstimator(vector)
}

// healPrefilter is the cheaper kernel: the bits that differ between two scan
// codes. It reads no vector to rank, and ranks worse: it keeps more.
type healPrefilter struct{}

func (healPrefilter) name() string  { return "prefilter" }
func (healPrefilter) keep() int     { return 64 }
func (healPrefilter) vectors() bool { return false }

func (healPrefilter) ranker(_ codec, _ []float32, code []uint64) codeEstimator {
	return healHamming{mine: code[1:]}
}

// healHamming counts the bits that differ between a code and another: a code
// is a header word and its sign bits.
type healHamming struct {
	mine []uint64
}

func (r healHamming) Distance(code []uint64) (float32, error) {
	if len(code) != len(r.mine)+1 {
		return 0, errors.Errorf("a code of %d words against one of %d", len(code), len(r.mine)+1)
	}
	return compressionhelpers.HammingDistSIMD(r.mine, code[1:]), nil
}

// healSeedPolicy tells which of two open postings is the seed of a block
// first.
type healSeedPolicy interface {
	name() string
	// before tells whether open posting p, with what the healing keeps of it,
	// goes before open posting q.
	before(p uint32, a *healPosting, q uint32, b *healPosting) bool
}

// healSeedMostRecent takes the open posting with the most recent vectors, the
// lowest number first among equals.
type healSeedMostRecent struct{}

func (healSeedMostRecent) name() string { return "most recent vectors" }

func (healSeedMostRecent) before(p uint32, a *healPosting, q uint32, b *healPosting) bool {
	if a.recent != b.recent {
		return a.recent > b.recent
	}
	return p < q
}

// healSeedOldest takes the open posting whose oldest recent vector came
// first, the lowest number first among equals.
type healSeedOldest struct{}

func (healSeedOldest) name() string { return "oldest recent vector" }

func (healSeedOldest) before(p uint32, a *healPosting, q uint32, b *healPosting) bool {
	if a.oldest != b.oldest {
		return a.oldest < b.oldest
	}
	return p < q
}

// healRecent is what the healing keeps in memory of a recent vector.
type healRecent struct {
	// at is when it came, in nanoseconds of the clock of the healing: when
	// the index was opened, for one that was recent then.
	at int64
	// left has the vectors it left a notice with: those of its provisional
	// list. Nil once it entered a crossing.
	left []uint32
	// cand is its nearest of everything offered to it, nil until it enters
	// its first crossing, where the blocks compare exactly.
	cand *healList
	// dep is its deposit, where the blocks cross by code: nil until it enters
	// its first crossing.
	dep *healDeposit
	// est and vec are its estimator and its exact vector, kept from its first
	// crossing to its settling (healConfig.keepEstimators): nil until then.
	// estBytes is what the two take (healEstimatorBytes), counted against the
	// cap of the estimators kept.
	est      codeEstimator
	vec      []float32
	estBytes int64
	// since is the change its posting had once it came into it
	// (healPosting.change): what its posting crossed at that change or after
	// is true of it, what it crossed before is not. One a merge moved came at
	// the change the merge made, and one that was recent when the index
	// opened at the change its posting opened with.
	since uint64
	// keeps tells a vector a merge made recent again (growHeal.merged): its
	// list is the one it had as an old vector, with exact distances, which it
	// keeps as an arrival does not keep its provisional list. Its first
	// crossing starts from it and leaves it on disk, and its posting reads it
	// with its deposit when it settles. Its byte has healKeptBit.
	keeps bool
	// held is the first node of the entries of its deposit in the index of
	// the deposits by member (healHolders), 0 for none.
	held int32
}

// entered tells whether a recent vector entered a crossing: its provisional
// list and its notices are gone.
func (r *healRecent) entered() bool { return r.cand != nil || r.dep != nil }

// healDeposit is what the crossings by code offered a recent vector: the
// nearest by the distance of the codes, at most as many as the deposit
// keeps, in no order, each once. It is read exactly into the list of the
// vector when its posting settles (bench_sim_code_test.go, simHeal.poolOffer
// and simHeal.flushPool).
type healDeposit struct {
	ids   []uint32
	dists []float32
}

// offer offers vector id to the deposit of vector self at a distance by
// code: it goes in when there is room, or in the place of the farthest when
// it is nearer. self, one already there and a distance that is no number go
// nowhere. It tells whether it went in.
func (d *healDeposit) offer(self, id uint32, dist float32, limit int) bool {
	if dist != dist || id == self || limit <= 0 || slices.Contains(d.ids, id) {
		return false
	}
	if len(d.ids) < limit {
		d.ids, d.dists = append(d.ids, id), append(d.dists, dist)
		return true
	}
	worst := 0
	for i := range d.dists {
		if d.dists[i] > d.dists[worst] {
			worst = i
		}
	}
	if dist >= d.dists[worst] {
		return false
	}
	d.ids[worst], d.dists[worst] = id, dist
	return true
}

// takes tells whether offer would take vector id, with the deposit left as
// it is.
func (d *healDeposit) takes(self, id uint32, dist float32, limit int) bool {
	if dist != dist || id == self || limit <= 0 || slices.Contains(d.ids, id) {
		return false
	}
	if len(d.ids) < limit {
		return true
	}
	worst := 0
	for i := range d.dists {
		if d.dists[i] > d.dists[worst] {
			worst = i
		}
	}
	return dist < d.dists[worst]
}

// without returns the deposit without vector id, a copy if it was there: a
// deposit the healing keeps is shared with the blocks that cross its vector,
// which copy it before they change it (healBlock.ownDeposit), and is never
// changed in place.
func (d *healDeposit) without(id uint32) *healDeposit {
	if !slices.Contains(d.ids, id) {
		return d
	}
	c := d.clone(0)
	c.drop(id)
	return c
}

// clone returns a copy of the deposit with room for limit entries.
func (d *healDeposit) clone(limit int) *healDeposit {
	room := max(limit, len(d.ids))
	c := &healDeposit{ids: make([]uint32, len(d.ids), room), dists: make([]float32, len(d.dists), room)}
	copy(c.ids, d.ids)
	copy(c.dists, d.dists)
	return c
}

// drop takes a vector out of the deposit, and tells whether it was there.
func (d *healDeposit) drop(id uint32) bool {
	at := slices.Index(d.ids, id)
	if at < 0 {
		return false
	}
	d.ids, d.dists = slices.Delete(d.ids, at, at+1), slices.Delete(d.dists, at, at+1)
	return true
}

// healPosting is what the healing keeps in memory of an open posting: one
// that holds recent vectors.
type healPosting struct {
	recent int
	// kept is how many of its recent vectors a merge made recent again
	// (healRecent.keeps): the seeds take first an open posting that has one
	// (growHeal.seedBefore).
	kept int
	// change tells its last change apart from every other of any posting: a
	// block that loaded it before does not note what it crossed.
	change uint64
	// crossed has the postings it crossed with since its last change, in
	// order, and self tells that it crossed with itself since.
	crossed []uint32
	self    bool
	// crossedAt has, for every posting it crossed with since it opened, the
	// last change it crossed with it at, and selfAt the last change it crossed
	// with itself at, 0 if never: what of it is true of each of its recent
	// vectors (healRecent.since), which a half of it takes when it is split
	// (growHeal.inherit).
	crossedAt map[uint32]uint64
	selfAt    uint64
	// near has its nearest postings as the centroid graph last gave them,
	// nearest first, asked the limit it was asked with, and whole tells that
	// the graph had no more to give.
	near  []uint32
	asked int
	whole bool
	// nearSeq counts the times near was set: an answer of the graph asked
	// for with pickMu released (healNearQuery) is kept only if near is still
	// the one it was asked from.
	nearSeq uint64
	// blocks counts the blocks it was the seed of since it opened, and
	// oldest is when its oldest recent vector came.
	blocks int
	oldest int64
	// voted has the postings its recent vectors voted for the last time it
	// planned a block as a seed, the most voted first (grow_heal_votes.go),
	// and votedAt the change it had when they started to be counted.
	voted   []healVote
	votedAt uint64
	// votedSeq is the count of the writes of the index when those votes
	// started to be counted, and votesReusable tells that the block made of
	// them waited and no recent vector of it crossed since: the next block of
	// the seed may be made of them (growHeal.votesHold). Written under pickMu
	// with the lock of the healing for reading, or under that lock for
	// writing (apply).
	votedSeq      uint64
	votedDeletes  uint64
	votesReusable bool
	// waits tells that its last block waited for posting waitsFor: it is not
	// a seed while waitsFor is live and taken (bestSeed). Under pickMu.
	waits    bool
	waitsFor uint32
}

// healList is the nearest of everything offered to a recent vector, nearest
// first, those of its own posting with them, and their exact distances.
type healList struct {
	ids   []uint32
	dists []float32
	// seq is the count of the vectors taken out of the index when the list
	// was last known to name none of them (growIndex.removedSeq).
	seq uint64
}

// offer offers a vector at an exact distance to the list, which keeps the
// limit nearest of everything offered to it. It tells whether it went in.
func (l *healList) offer(id uint32, dist float32, limit int) bool {
	n := len(l.ids)
	if dist != dist || limit <= 0 || (n >= limit && dist >= l.dists[n-1]) || slices.Contains(l.ids, id) {
		return false
	}
	at := n
	if n >= limit {
		at = n - 1
	} else {
		l.ids, l.dists = append(l.ids, 0), append(l.dists, 0)
	}
	for at > 0 && l.dists[at-1] > dist {
		l.ids[at], l.dists[at] = l.ids[at-1], l.dists[at-1]
		at--
	}
	l.ids[at], l.dists[at] = id, dist
	return true
}

// clone returns a copy of the list with room for limit entries.
func (l *healList) clone(limit int) *healList {
	room := max(limit, len(l.ids))
	c := &healList{ids: make([]uint32, len(l.ids), room), dists: make([]float32, len(l.dists), room), seq: l.seq}
	copy(c.ids, l.ids)
	copy(c.dists, l.dists)
	return c
}

// healOld is the list of edges of an old vector as a crossing changes it: a
// copy of the one the index holds, with the distances of its edges and its
// holes.
type healOld struct {
	list  []uint32
	dists []float32
	holes int
	// changed tells that an offer went in, and filled how many of them took a
	// hole.
	changed bool
	filled  int
}

// offer offers a vector at an exact distance to the list as an inverse edge
// (growIndex.enterNeighbors): it takes the place its distance gives it if it
// beats the worst edge, which goes. A list with a hole takes it anyway, and
// has one hole less; an empty list without holes takes nobody. limit is the
// most edges a list holds. It tells whether it went in.
func (o *healOld) offer(id uint32, dist float32, limit int) bool {
	return o.offerAt(id, dist, dist, limit)
}

// offerAt is offer with the decision taken at one distance and the entry
// kept at another: crossing by code, an offer to an old list is decided by
// its distance by code against the exact ones of the list, and, when it goes
// in, kept with its exact distance, at the place that one gives it
// (simHeal.offerAt). The worst of a list is its last, as for the insert of
// today (growIndex.enterNeighbors). An offer that would take the place of the
// worst goes in only if its exact distance beats the worst too (*mine*: the
// simulation keeps it whatever its exact distance): the list never trades an
// edge for a farther one, which would also make it easier to enter by the
// next offers by code. A hole takes it whatever its distances.
func (o *healOld) offerAt(id uint32, decide, store float32, limit int) bool {
	n := len(o.list)
	if decide != decide || store != store || slices.Contains(o.list, id) {
		return false
	}
	at := n - 1
	switch {
	case o.holes > 0 && n < limit:
		o.list, o.dists = append(o.list, 0), append(o.dists, 0)
		at = n
		o.holes--
		o.filled++
	case n == 0 || decide >= o.dists[n-1] || store >= o.dists[n-1]:
		return false
	}
	for at > 0 && o.dists[at-1] > store {
		o.list[at], o.dists[at] = o.list[at-1], o.dists[at-1]
		at--
	}
	o.list[at], o.dists[at] = id, store
	o.changed = true
	return true
}

// accepts tells whether the list would take vector id offered at the given
// distance, without taking it: whether it is worth reading its exact vector
// (simHeal.accepts). Decided by code, one it accepts may still be refused by
// its exact distance (offerAt).
func (o *healOld) accepts(id uint32, dist float32, limit int) bool {
	n := len(o.list)
	switch {
	case dist != dist || slices.Contains(o.list, id):
		return false
	case o.holes > 0 && n < limit:
		return true
	case n == 0:
		return false
	}
	return dist < o.dists[n-1]
}

// healHoles is the holes of the list of the vector of a byte.
func healHoles(b uint8) int { return int(b >> healHolesShift) }

// healWaits tells whether the byte is of an old vector whose list has holes
// and that no crossing by demand has tried in vain: one a search may heal.
func healWaits(b uint8) bool {
	return b&(healRecentBit|healTriedBit) == 0 && healHoles(b) > 0
}

// healBadly tells whether an old vector is badly connected: it has no edge,
// or the holes of its list are a quarter of its capacity or more, its edges
// and its holes.
func healBadly(edges, holes int) bool {
	return edges == 0 || 4*holes >= edges+holes
}

// healEstimatorBytes is the heap an estimator kept with its vector takes: the
// vector, the five planes of bits of the query the estimator of a scan code
// holds, a word for every 64 rotated dimensions each (CenteredBinaryRQDistancer,
// compressionhelpers/binary_rq_centered.go), and its fields.
func healEstimatorBytes(dims, scanCodeWords int) int64 {
	return int64(4*dims + 5*8*(scanCodeWords-1) + 96)
}
