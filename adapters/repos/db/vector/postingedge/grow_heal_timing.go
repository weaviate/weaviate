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
	"sync/atomic"
	"time"
)

// Where the wall time of whoever crosses blocks of the healing goes
// (persistent_heal.go), for a diagnosis of the CPU and of the cores the
// healing takes (heal1m/diag of the experiments): off unless the index is
// opened with healConfig.timing, and then nothing here is measured, and
// every clock is nil.
//
// A worker, or a caller that crosses blocks itself, keeps a clock
// (healClock) that adds the time since its last mark to one bucket at every
// boundary between two phases of a block: a lock asked for and taken, a
// read of the store begun and ended, a hold of the index let go. That is a
// time.Now a phase, never one a vector, and the buckets of one goroutine add
// up to its wall time. A clock keeps what it measured until the step it
// measured ends, and adds it then to the totals of the workers or of the
// callers, which are atomics: a step whose pick found nothing goes whole to
// healIdleEmpty.
//
// What the workers and the callers count of themselves, the wakes, the
// steps that found nothing and the flushes, is counted whether the timing
// is on or not (healRunCounts): an atomic a wake or a flush.

// healBucket is what a stretch of the wall time of whoever crosses blocks
// went to.
type healBucket uint8

const (
	// healIdleWait is a worker that waits to be told of work: its select on
	// healWake, the tick or its context.
	healIdleWait healBucket = iota
	// healIdleEmpty is a step whose pick found nothing to cross, whole, the
	// wait for the lock of its read hold too (healTiming.emptyLockWait tells
	// how much of it that was).
	healIdleEmpty
	// The waits for a lock, each named: p.mu for reading, by a hold that
	// reads (read of healStep); p.healWrites and then p.mu, by a hold that
	// writes (write of healStep), for reading while the block is applied and
	// p.mu for writing when what waits past its budget is written after it;
	// p.writeMu and p.healWrites by a Flush; and pickMu and statsMu of the
	// healing. Those of the locks of the apply of a block are last
	// (healWaitStripes).
	healWaitRead
	healWaitWriteMu
	healWaitWriteLock
	healWaitFlushMu
	healWaitPick
	healWaitStats
	// The time inside the reads of the store, within the holds that read, by
	// what is read: the rows of members and of edges of a posting and their
	// join (and the row of members of the seed of the votes); the rows of
	// edges the votes read; the exact vectors, from their file (readSome, and
	// a completion that detects); and the distances of the lists (readSome).
	// readSome is marked once a kind, not once a vector.
	healStoreRows
	healStoreVoteRows
	healStoreVectors
	healStoreDists
	// healComputeHeld is the rest of the holds that read: the picks, the
	// copies of what is loaded, the count of the votes, the centroid graph.
	// healComputeFree is what runs with no lock of the index held: rank,
	// decide, the offers, the completion, the flush of the deposits, and
	// what a block does once applied.
	healComputeHeld
	healComputeFree
	// healWriteStore is, within a hold that writes, the rows of edges
	// written once due (edgeStore.settle) and the end of the step of the
	// journal: its record appended, and its writes handed to the buckets and
	// the files. healWriteRest is the rest of the hold: whether the block is
	// stale, the lists and the bytes of the healing staged, what the healing
	// keeps in memory, the settling of a seed.
	healWriteStore
	healWriteRest
	// healFlushSync is a Flush with writeMu held: the log of the vectors
	// kept aside and the sync of the index (growIndex.sync).
	healFlushSync
	// The reads of the store with no lock of the index held, between two
	// holds (healBlock.prefetch), by what is read: the rows of members and
	// of edges of the postings a block loads, and the row of members of the
	// seed of the votes, decoded; and the rows of edges the votes read,
	// decoded. Where the block uses them, what waits in memory goes over
	// them in the next hold, as healComputeHeld; where it does not, they
	// are read again there, as healStoreRows and healStoreVoteRows. They
	// come last so that the buckets before keep their places.
	healStoreRowsFree
	healStoreVoteRowsFree
	// The waits for the locks of the apply of a block next to the searches
	// (grow_heal_locks.go): the locks of the postings, by the apply and by
	// the reads of rows, and the lock of what the healing keeps in memory.
	// After the others, which keep their places.
	healWaitStripes
	healWaitHealMu
	// healWaitStep is the wait of the apply of a block next to the searches
	// for the step of another (growIndex.stepMu). After the others, which
	// keep their places.
	healWaitStep
	healBuckets
)

// healBucketNames are the names of the buckets in the stats, in their order.
var healBucketNames = [healBuckets]string{
	"idleWait", "idleEmptyStep",
	"waitReadLock", "waitWriteMu", "waitWriteLock", "waitFlushWriteMu", "waitPickMu", "waitStatsMu",
	"storeRows", "storeVoteRows", "storeVectors", "storeDists",
	"computeHeld", "computeFree", "writeStore", "writeRest", "flushSync",
	"storeRowsFree", "storeVoteRowsFree",
	"waitPostingLocks", "waitHealMu", "waitStepMu",
}

// healTimes is the wall time of the workers, or of the callers, by bucket, in
// nanoseconds, and how many stretches went to each: for a wait for a lock,
// how many times the lock was taken.
type healTimes struct {
	ns [healBuckets]atomic.Int64
	n  [healBuckets]atomic.Int64
}

// split returns the totals as the stats tell them.
func (t *healTimes) split() healTimeSplit {
	s := healTimeSplit{Ns: make(map[string]time.Duration, healBuckets), N: make(map[string]int64, healBuckets)}
	for b, name := range healBucketNames {
		ns := time.Duration(t.ns[b].Load())
		s.Ns[name], s.N[name] = ns, t.n[b].Load()
		s.Total += ns
	}
	return s
}

// healTiming is the timing of an index whose healing is timed.
type healTiming struct {
	// began is when the workers started, and workers how many there are:
	// their wall time is workers × the time since began.
	began   time.Time
	workers int
	// byWorkers and byCallers are the totals, and emptyLockWait how much of
	// healIdleEmpty, of either, was spent waiting for p.mu.
	byWorkers, byCallers healTimes
	emptyLockWait        atomic.Int64
}

// clock returns a clock that adds to the given totals, nil when the timing
// is off.
func (t *healTiming) clock(to *healTimes) *healClock {
	if t == nil {
		return nil
	}
	return &healClock{timing: t, to: to, last: time.Now()}
}

// workerClock and callerClock return the clock of a worker and of a caller,
// nil when the timing is off.
func (t *healTiming) workerClock() *healClock {
	if t == nil {
		return nil
	}
	return t.clock(&t.byWorkers)
}

func (t *healTiming) callerClock() *healClock {
	if t == nil {
		return nil
	}
	return t.clock(&t.byCallers)
}

// healClock measures the wall time of one goroutine that crosses blocks. A
// nil clock measures nothing. It is used by its goroutine alone.
type healClock struct {
	timing *healTiming
	to     *healTimes
	last   time.Time
	ns     [healBuckets]time.Duration
	n      [healBuckets]int64
}

// start marks now as the start of what is measured next: the time since the
// last mark goes nowhere.
func (c *healClock) start() {
	if c == nil {
		return
	}
	c.last = time.Now()
}

// lap adds the time since the last mark to bucket b, and marks now.
func (c *healClock) lap(b healBucket) {
	if c == nil {
		return
	}
	now := time.Now()
	c.ns[b] += now.Sub(c.last)
	c.n[b]++
	c.last = now
}

// commit adds what the clock measured since its last commit to its totals.
func (c *healClock) commit() {
	if c == nil {
		return
	}
	for b := range c.ns {
		if c.ns[b] != 0 || c.n[b] != 0 {
			c.to.ns[b].Add(int64(c.ns[b]))
			c.to.n[b].Add(c.n[b])
		}
	}
	c.ns, c.n = [healBuckets]time.Duration{}, [healBuckets]int64{}
}

// commitAs adds what the clock measured since its last commit to bucket b of
// its totals, whole, as one stretch: a step whose pick found nothing.
func (c *healClock) commitAs(b healBucket) {
	if c == nil {
		return
	}
	var sum time.Duration
	for i := range c.ns {
		sum += c.ns[i]
	}
	c.to.ns[b].Add(int64(sum))
	c.to.n[b].Add(1)
	c.timing.emptyLockWait.Add(int64(c.ns[healWaitRead]))
	c.ns, c.n = [healBuckets]time.Duration{}, [healBuckets]int64{}
}

// healFlushSource is who called a Flush.
type healFlushSource uint8

const (
	// healFlushOther is a Flush of whoever uses the index, or of the
	// settling of the index.
	healFlushOther healFlushSource = iota
	// healFlushWorkers is a worker of the healing, at the end of a run of
	// blocks, every healFlushEvery blocks and when it wakes with nothing to
	// cross, once a pace at most (flushByWorker).
	healFlushWorkers
	// healFlushCallers is a caller that crossed blocks itself while it
	// waited for the brake, every healFlushEvery blocks.
	healFlushCallers
	healFlushSources
)

// healRunCounts is what the workers and the callers of an index that heals
// by blocks count of themselves.
type healRunCounts struct {
	// wakes are the times a worker was told of work, ticks those it looked
	// by itself, and wokeEmpty those of either it crossed no block.
	wakes, ticks, wokeEmpty atomic.Int64
	// steps are the steps that crossed a block, or tried one, and empty those
	// whose pick found nothing, of the workers and of the callers.
	steps, empty atomic.Int64
	// flushes are the calls of Flush, by who called, and syncs those of them
	// that synced the index: it had changed since the last one.
	flushes, syncs [healFlushSources]atomic.Int64
	// flushesSkipped are the flushes of the workers left for later, for the
	// pace (Persistent.flushByWorker).
	flushesSkipped atomic.Int64
	// timing is nil unless healConfig.timing.
	timing *healTiming
}

// healTimeSplit is the wall time of the workers, or of the callers, by
// bucket (Ns, by the names of healBucketNames), how many stretches went to
// each (N), and their sum.
type healTimeSplit struct {
	Ns    map[string]time.Duration `json:"ns"`
	N     map[string]int64         `json:"n"`
	Total time.Duration            `json:"totalNs"`
}

// healTimingStats is the timing of the healing, as the stats tell it.
type healTimingStats struct {
	// Workers is how many there are, and WorkerWall their wall time since they
	// started: Workers × the time since then. What the split of the workers
	// does not hold of it (Unaccounted) is the stretch of every worker since
	// its last commit, at most a step or a wait of a second each.
	Workers     int           `json:"workers"`
	WorkerWall  time.Duration `json:"workerWallNs"`
	Unaccounted time.Duration `json:"unaccountedNs"`
	ByWorkers   healTimeSplit `json:"byWorkers"`
	// ByCallers has no wall of its own: a caller crosses blocks while it
	// waits for the brake, whose time is BrakeWaitTime.
	ByCallers healTimeSplit `json:"byCallers"`
	// EmptyLockWait is how much of idleEmptyStep, of the workers and of the
	// callers, was a wait for p.mu.
	EmptyLockWait time.Duration `json:"emptyStepLockWaitNs"`
}

// healWorkerStats is what the workers and the callers counted of themselves.
type healWorkerStats struct {
	Wakes          int64            `json:"wakes"`
	Ticks          int64            `json:"ticks"`
	WokeEmpty      int64            `json:"wokeEmpty"`
	Steps          int64            `json:"steps"`
	EmptySteps     int64            `json:"emptySteps"`
	FlushesWorkers int64            `json:"flushesByWorkers"`
	FlushesSkipped int64            `json:"flushesSkippedByWorkers"`
	FlushesCallers int64            `json:"flushesByCallers"`
	FlushesOther   int64            `json:"flushesOther"`
	SyncsWorkers   int64            `json:"syncsByWorkers"`
	SyncsCallers   int64            `json:"syncsByCallers"`
	SyncsOther     int64            `json:"syncsOther"`
	Timing         *healTimingStats `json:"timing,omitempty"`
}

// snapshot returns what the workers and the callers counted, with the
// timing when it is on.
func (r *healRunCounts) snapshot() healWorkerStats {
	s := healWorkerStats{
		Wakes: r.wakes.Load(), Ticks: r.ticks.Load(), WokeEmpty: r.wokeEmpty.Load(),
		Steps: r.steps.Load(), EmptySteps: r.empty.Load(),
		FlushesWorkers: r.flushes[healFlushWorkers].Load(), FlushesCallers: r.flushes[healFlushCallers].Load(),
		FlushesOther: r.flushes[healFlushOther].Load(), FlushesSkipped: r.flushesSkipped.Load(),
		SyncsWorkers: r.syncs[healFlushWorkers].Load(), SyncsCallers: r.syncs[healFlushCallers].Load(),
		SyncsOther: r.syncs[healFlushOther].Load(),
	}
	if t := r.timing; t != nil {
		ts := &healTimingStats{
			Workers: t.workers, ByWorkers: t.byWorkers.split(), ByCallers: t.byCallers.split(),
			EmptyLockWait: time.Duration(t.emptyLockWait.Load()),
		}
		ts.WorkerWall = time.Duration(t.workers) * time.Since(t.began)
		ts.Unaccounted = ts.WorkerWall - ts.ByWorkers.Total
		s.Timing = ts
	}
	return s
}
