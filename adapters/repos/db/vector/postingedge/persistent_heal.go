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
	"sync"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// The healing by blocks of the index a shard opens (grow_heal.go,
// block-healing-design.md), off unless the index is opened with it
// (PersistentConfig.blockHeal). The vectors come in as ever, through the
// batches of their callers, and without a search: the plan of an insert is
// its provisional list, and its writes are those of an arrival
// (growIndex.plan, growIndex.applyWrites). What is here is the workers that
// heal the edges afterwards.
//
// A worker is a goroutine of the index that crosses one block after another
// while there are any. A block reads the index as a search does, a few
// postings or a few hundred vectors a hold, ranks and compares with nothing
// held, and is applied as the one writer, in one step of the journal
// (healStep). Several workers run at once: they share no posting.
//
// Nobody pays for the healing in line with its writes, as an insert pays for
// the cleanup of the deleted vectors: the workers take what the arrivals
// leave, when they can.

const (
	// healFlushEvery is how many blocks a worker or a caller crosses between
	// two flushes it asks for; a worker's is skipped within a pace of the last
	// flush of the index (flushByWorker).
	healFlushEvery = 64
	// healCheckEvery is how often a worker looks for blocks to cross without
	// being told, and healWait how long whoever settles the index waits when
	// every block there is to cross is in the hands of a worker.
	healCheckEvery = time.Second
	healWait       = time.Millisecond
)

// errHealStopped tells a block that the index it was picked from is closed,
// stopped or gone.
var errHealStopped = errors.New("the index is not there to be healed")

// healStep crosses one block, from its pick to its apply, and tells whether
// there was one. It holds the index as a search does while the block reads
// it, a piece at a time, and as a writer while it is applied, next to the
// searches and to the applies of the other workers: with healWrites and mu
// for reading, the postings of the block locked (grow_heal_locks.go). A write
// that fails halfway stops the index, as that of an insert does. The caller
// holds none of the locks of the index.
func (p *Persistent) healStep(ctx context.Context) (bool, error) {
	return p.healStepClocked(ctx, nil)
}

// healStepClocked is healStep, with the wall time of its holds and of what
// runs between them on the given clock (grow_heal_timing.go): nil measures
// nothing. What the step measured is the caller's to commit.
func (p *Persistent) healStepClocked(ctx context.Context, clock *healClock) (bool, error) {
	clock.lap(healComputeFree)
	p.mu.RLock()
	clock.lap(healWaitRead)
	g := p.g
	on := !p.closed && p.failed == nil && g != nil && g.heal != nil
	p.mu.RUnlock()
	clock.lap(healComputeHeld)
	if !on {
		return false, nil
	}
	read := func(do func() error) error {
		clock.lap(healComputeFree)
		p.mu.RLock()
		clock.lap(healWaitRead)
		defer func() {
			p.mu.RUnlock()
			clock.lap(healComputeHeld)
		}()
		if p.closed || p.failed != nil || p.g != g || g.brokenErr() != nil {
			return errHealStopped
		}
		return do()
	}
	// write applies the block next to the searches, the arrivals that plan,
	// the reads of the other workers and their applies: with healWrites and
	// mu held for reading only (growIndex.sharedWrite). The block locks the
	// postings it writes, and only whoever reads those waits for it; another
	// apply waits for it only for its step of the journal (growIndex.stepMu).
	// What waits past its budget is written after it, in a hold of its own
	// with mu held for writing (growIndex.capOwed). A write that panics stops
	// the index, as one that fails, once it let go of what it held: the
	// apply marked it stopped before it let go of its postings
	// (growIndex.breakOnPanic), and the hold of the rows stops it before it
	// lets go of mu (unlockWrite).
	write := func(do func() error) (err error) {
		defer p.stopOnPanicUnheld()
		clock.lap(healComputeFree)
		p.healWrites.RLock()
		clock.lap(healWaitWriteMu)
		defer func() {
			p.healWrites.RUnlock()
			clock.lap(healWriteRest)
		}()
		stopped, owed := false, false
		err = func() error {
			p.mu.RLock()
			clock.lap(healWaitWriteLock)
			defer p.mu.RUnlock()
			if stopped = p.closed || p.failed != nil || p.g != g || g.brokenErr() != nil; stopped {
				return errHealStopped
			}
			g.sharedWrites.Add(1)
			defer g.sharedWrites.Add(-1)
			if err := do(); err != nil {
				return err
			}
			// What only the writer keeps, read and written as the step does.
			g.stepMu.Lock()
			defer g.stepMu.Unlock()
			owed = g.capOwed()
			p.dirty = true
			return nil
		}()
		if stopped {
			return err
		}
		if owed {
			clock.lap(healWriteRest)
			err = func() (err error) {
				p.mu.Lock()
				defer p.unlockWrite()
				clock.lap(healWaitWriteLock)
				// Another apply may have written it down since.
				if g.capOwed() {
					if err = g.capHold(); err != nil {
						// Before anybody reads what it left.
						p.failed = err
					}
				}
				clock.lap(healWriteStore)
				return err
			}()
		}
		if err != nil {
			// What the index has in memory is not what is on disk. It stops
			// with mu held for writing, for whoever reads under mu to see it
			// (usable). Whoever read next to the write that failed found it
			// stopped as soon as it failed (growIndex.broken).
			p.mu.Lock()
			if p.failed == nil {
				p.failed = err
			}
			p.mu.Unlock()
			return err
		}
		return nil
	}
	worked, err := g.heal.runClocked(ctx, read, write, clock)
	clock.lap(healComputeFree)
	if errors.Is(err, errHealStopped) {
		return false, nil
	}
	return worked, err
}

// healAll crosses blocks in the goroutine of the caller for as long as there
// is one to cross, and tells how many: next to the workers, if there are
// any. It hands what it wrote to the system as it goes, and when it ends.
func (p *Persistent) healAll(ctx context.Context) (blocks int, err error) {
	return p.healAllClocked(ctx, nil, healFlushOther)
}

// healAllClocked is healAll, on the given clock, and with its flushes counted
// as from: a worker's. It commits what the clock measured step by step, a
// step whose pick found nothing as idle.
func (p *Persistent) healAllClocked(ctx context.Context, clock *healClock, from healFlushSource) (blocks int, err error) {
	for ctx.Err() == nil {
		worked, err := p.healStepClocked(ctx, clock)
		p.stepped(worked, err, clock)
		if err != nil {
			return blocks, err
		}
		if !worked {
			break
		}
		if blocks++; blocks%healFlushEvery == 0 {
			err := p.flushHealing(from, clock)
			clock.commit()
			if err != nil {
				return blocks, err
			}
		}
	}
	if blocks == 0 {
		return 0, ctx.Err()
	}
	// Whoever waited for the postings of these blocks may have one now.
	p.wakeHeal()
	err = p.flushHealing(from, clock)
	clock.commit()
	return blocks, err
}

// flushHealing flushes at the end of a run of blocks, or every healFlushEvery:
// paced when it is a worker's.
func (p *Persistent) flushHealing(from healFlushSource, clock *healClock) error {
	if from == healFlushWorkers {
		return p.flushByWorker(clock)
	}
	return p.flush(from, clock)
}

// stepped counts a step of the healing, and commits what the clock measured
// of it: a step whose pick found nothing as idle, whole.
func (p *Persistent) stepped(worked bool, err error, clock *healClock) {
	if !worked && err == nil {
		p.healRun.empty.Add(1)
		clock.commitAs(healIdleEmpty)
		return
	}
	p.healRun.steps.Add(1)
	clock.commit()
}

// healOn tells whether there is anything for a worker to cross.
func (p *Persistent) healOn() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return !p.closed && p.failed == nil && p.g != nil && p.g.heal != nil && p.g.heal.due()
}

// due tells whether there is anything for a worker to cross, or being
// crossed: an open posting, where the blocks of the centroids or of the votes
// are on; a recent vector, where the worker searches from them; what a query
// handed over; a completion that waits; or a block in flight. The caller
// holds what a search holds, or is the writer.
func (h *growHeal) due() bool {
	h.mu.RLock()
	open := (!h.cfg.noCentroidBlocks && len(h.postings) > 0) || (h.cfg.demandSearches && len(h.recents) > 0)
	h.mu.RUnlock()
	if open || len(h.records) > 0 {
		return true
	}
	// What waits to be completed, and a block in flight: whoever settles the
	// index waits for its end too.
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	return len(h.completions) > 0 || len(h.completing) > 0 || len(h.busy) > 0
}

// wakeHeal tells the workers there may be blocks to cross. It never waits.
func (p *Persistent) wakeHeal() {
	for range cap(p.healWake) {
		select {
		case p.healWake <- struct{}{}:
		default:
			return
		}
	}
}

// workerFlushError is a flush of a worker that failed: the worker goes on.
type workerFlushError struct{ err error }

func (e *workerFlushError) Error() string { return e.err.Error() }
func (e *workerFlushError) Unwrap() error { return e.err }

// logHealError logs what ended a run of a worker, unless the workers are
// ending.
func (p *Persistent) logHealError(ctx context.Context, err error) {
	if err == nil || ctx.Err() != nil {
		return
	}
	log := p.logger.WithFields(logrus.Fields{"action": "postingedge_heal", "id": p.cfg.ID})
	var flushErr *workerFlushError
	if errors.As(err, &flushErr) {
		log.Errorf("a worker of the healing by blocks could not flush the index: %v", err)
		return
	}
	log.Errorf("a worker of the healing by blocks stopped before it ended: %v", err)
}

// flushWhenIdle is the flush of a worker that woke with nothing to cross: a
// flush the workers skipped for the pace is made up here, and one that failed
// is tried again. It costs one writeMu a call when the index is clean.
func (p *Persistent) flushWhenIdle(ctx context.Context, clock *healClock) {
	if p.flushPaceOver() {
		p.logHealError(ctx, p.flushByWorker(clock))
	}
}

// startHeal starts the workers of the healing, which end when ctx does, and
// returns what waits for them to have ended.
func (p *Persistent) startHeal(ctx context.Context, workers int) (wait func()) {
	var running sync.WaitGroup
	for range workers {
		running.Add(1)
		p.healWorkers.Add(1)
		enterrors.GoWrapper(func() {
			defer running.Done()
			defer p.healWorkers.Add(-1)
			tick := time.NewTicker(healCheckEvery)
			defer tick.Stop()
			clock := p.healRun.timing.workerClock()
			for {
				select {
				case <-ctx.Done():
					clock.lap(healIdleWait)
					clock.commit()
					return
				case <-p.healWake:
					p.healRun.wakes.Add(1)
				case <-tick.C:
					p.healRun.ticks.Add(1)
				}
				clock.lap(healIdleWait)
				clock.commit()
				blocks, err := p.healAllClocked(ctx, clock, healFlushWorkers)
				if blocks == 0 {
					p.healRun.wokeEmpty.Add(1)
					p.flushWhenIdle(ctx, clock)
					clock.commit()
				}
				p.logHealError(ctx, err)
			}
		}, p.logger)
	}
	return running.Wait
}

// The brake on the arrivals (grow_heal_brake.go), as the callers of the index
// meet it. A caller lets its vectors in before it plans them, as many as the
// backlog has room for (admitHeal); with none, it waits:
//
//   - with workers in the background, for them: until the backlog has room,
//     its context ends, or the index closes or fails, which it looks at every
//     healBrakePoll. If no block was applied in a whole healBrakeStall, the
//     caller crosses one itself, and a failure of that is its own: it does
//     not wait for ever on workers that cannot heal.
//   - with none (noBackground), it crosses blocks itself, as an insert pays in
//     line for the passes that are on, until there is room; another caller
//     may be crossing next to it. When there is nothing to heal at all, or it
//     finds nothing to cross and nothing in flight for healBrakeIdle polls in
//     a row, nothing can heal the backlog, and the vector is let in past B,
//     and counted (*mine*: it does not happen with a config the brake is
//     allowed with, healConfig.validate).
//   - with noMaintenance, nothing heals by itself nor in line: there is no
//     brake (*mine*).
//
// A caller that holds writeMu cannot wait: the workers apply with it. Those
// that would (the vectors kept aside, taken in line with an insert) take the
// room there is, and leave the rest for later.

const (
	// healBrakePoll is how often whoever waits for the brake looks at the
	// index, and healBrakeStall how long it waits for a block to be applied
	// before it crosses one itself.
	healBrakePoll  = 100 * time.Millisecond
	healBrakeStall = 5 * time.Second
	// healBrakeIdle is how many times in a row a caller with nobody in the
	// background finds nothing to cross and nothing in flight, a poll apart,
	// before it is let in past B.
	healBrakeIdle = 50
)

// errHealBrakeClosed is a caller that waited for the brake while the index
// closed.
var errHealBrakeClosed = errors.New("posting-edge index is shut down: an insert that waited for the healing was not let in")

// braked returns the brake of the index, nil without one. The caller holds mu.
func (p *Persistent) braked() *healBrake {
	if p.cfg.noMaintenance || p.g == nil || p.g.heal == nil {
		return nil
	}
	return p.g.heal.brake
}

// admitHeal lets in up to n vectors, waiting for room if there is none, and
// tells how many, one at least, and whether they count with the brake: they
// do not where there is no brake, and are then all of them. The caller holds
// none of the locks of the index, and gives back those let in that do not
// arrive (healBrake.release).
func (p *Persistent) admitHeal(ctx context.Context, n int) (admitted int, counted bool, err error) {
	if p.cfg.blockHeal == nil || p.cfg.blockHeal.brakeEvery <= 0 || p.cfg.noMaintenance {
		return n, false, nil
	}
	var (
		began    time.Time
		waited   bool
		progress int64
		stallAt  time.Time
		helped   int
		// idle counts the times in a row the caller, with nobody in the
		// background, found nothing to cross and nothing in flight.
		idle int
	)
	defer func() {
		if waited {
			if b := p.brakeOf(); b != nil {
				b.waitedFor(time.Since(began))
				b.helpedWith(helped)
			}
		}
	}()
	// clock measures the steps the caller crosses itself, when timed: the
	// time it waits for the brake is BrakeWaitTime, not on it. The timing is
	// set when the index opens, before anybody calls it.
	clock := p.healRun.timing.callerClock()
	// step crosses a block in line, on the clock.
	step := func() (bool, error) {
		clock.start()
		worked, err := p.healStepClocked(ctx, clock)
		p.stepped(worked, err, clock)
		return worked, err
	}
	// crossed counts a block the caller crossed itself, and hands what the
	// callers crossed to the system every so many, as healAll does.
	crossed := func() error {
		helped++
		if p.healedInLine.Add(1)%healFlushEvery == 0 {
			clock.start()
			err := p.flush(healFlushCallers, clock)
			clock.commit()
			return err
		}
		return nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		p.mu.RLock()
		err := p.usable()
		b := p.braked()
		var h *growHeal
		if b != nil {
			h = p.g.heal
		}
		p.mu.RUnlock()
		if err != nil {
			return 0, false, err
		}
		if b == nil {
			return n, false, nil
		}
		taken, changed, stopped := b.take(n)
		switch {
		case stopped:
			return 0, false, errHealBrakeClosed
		case taken > 0:
			return taken, true, nil
		}
		stall := healBrakeStall
		if h.cfg.brakeStall > 0 {
			stall = h.cfg.brakeStall
		}
		if !waited {
			waited, began = true, time.Now()
			progress, stallAt = h.progress.Load(), began.Add(stall)
		}
		if p.healWorkers.Load() > 0 {
			// The workers make the room, and they are told: asleep, they look
			// by themselves only once every healCheckEvery, and whoever waits
			// would take one vector a look (the vectors kept aside, taken one
			// after another, came in at one a second).
			p.wakeHeal()
		} else {
			// Nobody heals in the background: the caller does, in line.
			worked, err := step()
			if err != nil {
				return 0, false, err
			}
			if worked {
				if err := crossed(); err != nil {
					return 0, false, err
				}
				idle = 0
				continue
			}
			if taken, _, _ := b.take(n); taken > 0 {
				// What another caller crossed meanwhile made room.
				return taken, true, nil
			}
			if !h.inFlight() && b.letIn() == 0 {
				// Nothing it could cross, no block in flight, and no vector let
				// in that has yet to arrive and be healed: only with nothing to
				// heal at all, or so for healBrakeIdle polls in a row, the
				// backlog cannot fall, and the caller does not wait for ever.
				if idle++; !p.healOn() || idle >= healBrakeIdle {
					b.force(n)
					return n, true, nil
				}
			}
		}
		timer := time.NewTimer(healBrakePoll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, false, ctx.Err()
		case <-changed:
			timer.Stop()
		case <-timer.C:
			if now := time.Now(); now.After(stallAt) {
				if h.progress.Load() == progress {
					// No block applied in a whole stall: the caller crosses one,
					// and a failure is told to it.
					worked, err := step()
					if err != nil {
						return 0, false, err
					}
					if worked {
						if err := crossed(); err != nil {
							return 0, false, err
						}
					}
				}
				progress, stallAt = h.progress.Load(), now.Add(stall)
			}
		}
	}
}

// tryAdmitHeal lets in up to n vectors if the backlog has room for them now,
// without waiting, and tells how many and whether they count with the brake.
// The caller may hold writeMu.
func (p *Persistent) tryAdmitHeal(n int) (admitted int, counted bool) {
	if p.cfg.blockHeal == nil || p.cfg.blockHeal.brakeEvery <= 0 || p.cfg.noMaintenance {
		return n, false
	}
	b := p.brakeOf()
	if b == nil {
		return n, false
	}
	taken, _, _ := b.take(n)
	return taken, true
}

// releaseHeal gives back to the brake n vectors that were let in and did not
// arrive.
func (p *Persistent) releaseHeal(n int) {
	if n <= 0 {
		return
	}
	if b := p.brakeOf(); b != nil {
		b.release(n)
	}
}

// brakeOf returns the brake of the index, nil without one, taking mu for
// reading itself: the brake of an index that has one stays the same until it
// closes.
func (p *Persistent) brakeOf() *healBrake {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.braked()
}

// inFlight tells whether a block is in flight: its postings are taken.
func (h *growHeal) inFlight() bool {
	h.pickMu.Lock()
	defer h.pickMu.Unlock()
	return len(h.busy) > 0 || len(h.completing) > 0
}

// stopBrake wakes whoever waits for the brake and lets nobody in any more:
// the index is closing. The caller holds mu, for reading at least.
func (p *Persistent) stopBrake() {
	if p.g != nil && p.g.heal != nil && p.g.heal.brake != nil {
		p.g.heal.brake.stop()
	}
}

// healStats returns the counts of the healing by blocks, and whether the
// index heals.
func (p *Persistent) healStats() (growHealStats, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.g == nil || p.g.heal == nil {
		return growHealStats{}, false
	}
	stats := p.g.heal.snapshot()
	stats.Workers = p.healRun.snapshot()
	return stats, true
}
