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
	"os"
	"sync"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	entcfg "github.com/weaviate/weaviate/entities/config"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// What the index a shard opens does in the background: one goroutine of its
// own, which does one thing at a time when it is told there may be work, and
// ends when the index is shut down or dropped.
//
// It is a goroutine of the index and not a queue of the scheduler of the
// node, which is where this work belongs once the index shares the workers
// of the node (integration-plan.md, section 7): a provisional choice.
//
// What it does takes the locks of the index as its other callers do. A pass
// over the vectors reads next to the searches and the inserts, a few vectors
// at a time, and only its end keeps everybody else out.

// layoutStep is how many vectors a pass over the vectors copies between two
// looks at whether anybody waits to write.
const layoutStep = 256

// maintenanceFlushEvery is how many postings or vectors a pass that writes to
// the store goes through between two flushes of the index.
const maintenanceFlushEvery = 256

// startMaintenance starts the goroutine. With noMaintenance there is none,
// and whoever set it calls the work itself.
func (p *Persistent) startMaintenance() {
	p.wake = make(chan struct{}, 1)
	healers := 0
	if p.cfg.blockHeal != nil {
		healers = p.cfg.blockHeal.workers
		if p.cfg.blockHeal.timing {
			// Before any worker or caller crosses a block: the workers that
			// start below are its wall.
			if p.cfg.noMaintenance || p.cfg.noBackground {
				p.healRun.timing = &healTiming{began: time.Now()}
			} else {
				p.healRun.timing = &healTiming{began: time.Now(), workers: healers}
			}
		}
	}
	p.healWake = make(chan struct{}, max(healers, 1))
	if p.cfg.noMaintenance || p.cfg.noBackground {
		p.stopMaintenance = func() {}
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var once sync.Once
	p.stopMaintenance = func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
	enterrors.GoWrapper(func() {
		defer close(done)
		// It looks by itself too, now and then: whether the store has left
		// the bucket of postings as one segment is not something anybody
		// tells it (persistent_merge.go).
		tick := time.NewTicker(mergeCheckEvery)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-p.wake:
			case <-tick.C:
			}
			p.maintainInBackground(ctx)
		}
	}, p.logger)
	if healers > 0 {
		// The workers of the healing by blocks (persistent_heal.go) end with
		// what runs in the background, and are waited for after it.
		healed := p.startHeal(ctx, healers)
		stop := p.stopMaintenance
		p.stopMaintenance = func() {
			stop()
			healed()
		}
		p.wakeHeal()
	}
	if p.watch.heals {
		// The watch of the healing (persistent_heal_watch.go) ends with the
		// rest, and is waited for last.
		watched := p.startWatch(ctx)
		stop := p.stopMaintenance
		p.stopMaintenance = func() {
			stop()
			watched()
		}
		p.watch.poke()
	}
	// Whatever was due when the index was last open.
	p.wakeMaintenance()
}

// maintainInBackground does what is due, for the goroutine of the index. A
// panic of it is logged as the goroutines of a node log theirs, and the
// goroutine goes on: whatever panicked let go of what it held of the index,
// and stopped the index if it was a write left part-way. Without it nothing
// would build the base, take the deleted vectors out or lay the vectors out
// again, until the node opened the index again.
func (p *Persistent) maintainInBackground(ctx context.Context) {
	defer func() {
		if entcfg.Enabled(os.Getenv("DISABLE_RECOVERY_ON_PANIC")) {
			return
		}
		if r := recover(); r != nil {
			p.logger.WithFields(logrus.Fields{
				"action": "postingedge_maintenance",
				"id":     p.cfg.ID,
			}).Errorf("the maintenance of the index panicked: %v", r)
			enterrors.PrintStack(p.logger)
		}
	}()
	if err := p.maintain(ctx, false); err != nil && ctx.Err() == nil {
		p.logger.WithFields(logrus.Fields{
			"action": "postingedge_maintenance",
			"id":     p.cfg.ID,
		}).Errorf("the maintenance of the index stopped before it ended: %v", err)
	}
}

// wakeMaintenance tells the goroutine there may be work. It never waits.
func (p *Persistent) wakeMaintenance() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// errLayoutNoRoom is a pass that lays the vectors out and did not start: the
// disk has no room for what it writes.
var errLayoutNoRoom = errors.New("the disk has no room to lay the vectors out again")

// layoutRoom is how many bytes the disk must have free for a pass that
// writes the given ones to start: its files, and a quarter more for what the
// inserts and the store write while it runs. The files the index has stay
// until the pass ends, so the vectors are on the disk twice by then.
func layoutRoom(writes uint64) uint64 {
	return writes + writes/4
}

// layoutDue tells whether a pass that lays the vectors out is due. An index
// at rest lays them out when it has doubled since the last pass. One that is
// being ingested into, with an insert in the last layoutQuiet, waits until
// it holds four times as many: a pass writes every vector again, and
// competes with the inserts for the disk. atRest asks for the rule of an
// index at rest whatever came last, for whoever settles the index. The
// caller holds mu, for reading at least.
func (p *Persistent) layoutDue(atRest bool) bool {
	if p.g == nil {
		return false
	}
	if atRest || !p.ingesting() {
		return p.g.layoutDue()
	}
	return p.g.layoutDueBy(layoutIngestFactor)
}

// ingesting tells whether an insert was applied in the last layoutQuiet.
func (p *Persistent) ingesting() bool {
	last := p.lastInsert.Load()
	if last == 0 || p.cfg.layoutQuiet < 0 {
		return false
	}
	return p.cfg.now().Sub(time.Unix(0, last)) < p.cfg.layoutQuiet
}

// Settle does whatever maintenance is due now and returns once nothing is:
// for whoever needs the index to stay as it is for a while, which what runs in
// the background does not promise. It returns with the index flushed, whatever
// the workers skipped for their pace. It runs in the goroutine of the caller, one
// pass at a time with the one of the index. Whatever the index is given next
// may make more work due.
func (p *Persistent) Settle(ctx context.Context) error {
	for {
		due, _ := p.layoutDueNow(true)
		if !due && !p.cleanOn() && !p.refreshOn() && !p.baseOn() && !p.healOn() && !p.farOn() {
			return p.Flush()
		}
		if err := p.maintain(ctx, true); err != nil {
			return err
		}
	}
}

// maintain does what is due, one thing after another: first the deleted
// vectors leave, then the edges that are old are built again, and then the
// vectors are laid out. The bucket of postings is asked to be one segment
// when that is due, which the store then sees to.
//
// atRest has the vectors laid out by the rule of an index at rest
// (layoutDue), for whoever settles it: what runs in the background goes by
// whether the index is being ingested into.
func (p *Persistent) maintain(ctx context.Context, atRest bool) error {
	// The base first, and the vectors that came while it was built: until
	// the index has taken them every search reads them all.
	if err := p.settleBase(ctx); err != nil {
		return err
	}
	// The list of far vectors, if the index opened without one: until it
	// is made a far vector may not be found.
	if p.farOn() {
		if err := p.rebuildFar(ctx); err != nil {
			return err
		}
	}
	p.mergeRows()
	if p.cleanOn() {
		if err := p.cleanPasses(ctx, false); err != nil {
			return err
		}
	}
	if p.refreshOn() {
		if err := p.refresh(ctx); err != nil {
			return err
		}
	}
	if atRest && p.healOn() {
		// Whoever settles the index heals it too, in its own goroutine, next
		// to the workers if there are any: what runs in the background is
		// theirs. It is not timed.
		blocks, err := p.healAll(ctx)
		if err != nil {
			return err
		}
		if blocks == 0 {
			// Every block there is to cross is in the hands of a worker.
			time.Sleep(healWait)
		}
	}

	// stillDue is asked again once the pass has its turn: whoever settles
	// the index and what runs in the background may both find it due when
	// the index comes to rest, and the one that waits for the other must not
	// write every vector again once the first has. Nor does it start one
	// while a backup holds the index, if one came to hold it meanwhile.
	stillDue := func() bool {
		due, _ := p.layoutDueLocked(atRest)
		return due
	}
	due, slots := p.layoutDueNow(atRest)
	if !due {
		return nil
	}
	if err := p.layOutOrWait(ctx, stillDue, slots); err != nil {
		if errors.Is(err, errLayoutNoRoom) {
			// Nothing of the index is wrong: its vectors stay in the order
			// they are in, and whoever settles it is not told of an error.
			p.logger.WithFields(logrus.Fields{
				"action": "postingedge_layout",
				"id":     p.cfg.ID,
			}).Warnf("the vectors of the index stay in the order they are in: %v", err)
			return nil
		}
		return err
	}
	return nil
}

// layoutDueLocked tells whether a pass over the vectors is due, by the rule
// of an index at rest or by whether it is being ingested into (layoutDue),
// and not held back since one failed (layoutNotBefore), and how many slots
// the file of vectors has then. None is while a backup holds the index. The
// counts are read under stepMu: an insert of a batch moves them next to
// whoever holds the index for reading (Persistent.writeShared). The caller
// holds mu.
func (p *Persistent) layoutDueLocked(atRest bool) (bool, int64) {
	if p.closed || p.failed != nil || p.g == nil || p.backupHeld {
		return false, 0
	}
	p.g.stepMu.Lock()
	defer p.g.stepMu.Unlock()
	slots := int64(p.g.nextSlot)
	if !p.layoutDue(atRest) || slots < p.layoutNotBefore.Load() {
		return false, 0
	}
	return true, slots
}

// layoutDueNow is layoutDueLocked for whoever does not hold mu.
func (p *Persistent) layoutDueNow(atRest bool) (bool, int64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.layoutDueLocked(atRest)
}

// layOutOrWait is layOutIf for whoever found a pass due over the given slots.
// A pass writes every vector again: one that failed, or panicked, is not
// tried again with every insert, but once the index has grown by a tenth
// more.
func (p *Persistent) layOutOrWait(ctx context.Context, due func() bool, slots int64) (err error) {
	ended := false
	defer func() {
		if !ended || err != nil {
			p.layoutNotBefore.Store(slots + max(slots/10, layoutStep))
		}
	}()
	err = p.layOutIf(ctx, due)
	ended = true
	return err
}

// layOut writes the exact vectors again in the order of their postings
// (grow_layout.go), next to the searches and the inserts. Its end waits for
// the insert that is running and keeps the searches out while it copies what
// came in since it started and swaps the files. If it fails, or the index is
// shut down first, the index keeps the files it had.
func (p *Persistent) layOut(ctx context.Context) error {
	return p.layOutIf(ctx, nil)
}

// layOutIf is layOut for whoever found a pass due before it had its turn:
// once it has it, due tells, under mu, whether the pass still is, and it
// does not start if not. Another pass may have ended meanwhile. With a nil
// due the pass always starts.
func (p *Persistent) layOutIf(ctx context.Context, due func() bool) error {
	// One pass at a time: two would write the files of the same generation.
	p.passMu.Lock()
	defer p.passMu.Unlock()
	g, pass, err := p.beginLayoutIf(due)
	if pass == nil || err != nil {
		return err
	}
	// A pass that panics before its end leaves nothing of it: its files are
	// not the index's. Its end does not abort it: that is what it ended
	// with, or the end aborted it itself.
	ending := false
	defer func() {
		if !ending {
			pass.abort()
		}
	}()
	for step, done := 0, false; !done; step++ {
		if p.cfg.layoutHook != nil {
			p.cfg.layoutHook(step)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		var on bool
		var resumed <-chan struct{}
		if on, done, resumed, err = p.layoutStepRead(pass); !on || err != nil {
			return err
		}
		if resumed != nil {
			// A backup holds the index: the pass waits for it to let go.
			select {
			case <-resumed:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	// The bulk of the new file reaches the disk before anybody waits for it.
	if err := pass.settle(); err != nil {
		return err
	}
	ending = true
	return p.endLayout(ctx, g, pass)
}

// beginLayoutIf starts a pass, if due tells it is still due, and the disk
// has room for it. It tells the pass, nil for none.
func (p *Persistent) beginLayoutIf(due func() bool) (*growIndex, *growLayout, error) {
	// Its start reads every vector the index holds, and its count: with the
	// writers kept out, as its end is. An insert of a batch writes next to
	// the searches (Persistent.applyBatch).
	p.lockWrites()
	defer p.unlockWrites()
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || p.failed != nil || p.g == nil || (due != nil && !due()) {
		return nil, nil, nil
	}
	g := p.g
	// A pass writes every vector again next to the files the index has. One
	// that does not fit would fill the disk before it failed, for the
	// inserts and for everything else that writes to it: it does not start.
	writes := g.layoutBytes()
	if free, err := p.cfg.diskFree(g.dir); err == nil && free < layoutRoom(writes) {
		return nil, nil, errors.Wrapf(errLayoutNoRoom, "%d bytes free in %s, and the pass writes %d", free, g.dir, writes)
	}
	pass, err := g.beginLayout()
	if err != nil {
		return nil, nil, err
	}
	return g, pass, nil
}

// layoutStepRead copies the next vectors of a pass, next to the searches. It
// tells whether the index is still open, and whether the pass has copied
// every vector. While a backup holds the index it copies nothing, and gives
// back what tells that the backup let go: a backup links the files of the
// generation the pass would remove, and the pass waits for it.
func (p *Persistent) layoutStepRead(pass *growLayout) (on, done bool, resumed <-chan struct{}, err error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || p.failed != nil {
		return false, false, nil, nil
	}
	if p.backupHeld {
		return true, false, p.resumed, nil
	}
	p.at("a step of the layout")
	done, err = pass.step(layoutStep)
	return true, done, nil, err
}

// endLayout ends a pass, with everybody else kept out and no backup holding
// the index: it copies what came in since it started and swaps the files. It
// aborts the pass if it does not end it. If it panics part-way the index
// stops.
func (p *Persistent) endLayout(ctx context.Context, g *growIndex, pass *growLayout) error {
	if err := p.lockOutsideBackup(ctx); err != nil {
		pass.abort()
		return err
	}
	defer p.unlockWrites()
	defer p.unlockWrite()
	if p.closed || p.failed != nil || ctx.Err() != nil {
		pass.abort()
		return ctx.Err()
	}
	p.at("the end of the layout")
	if err := pass.finish(); err != nil {
		return err
	}
	p.layouts.Add(1)
	p.logger.WithFields(logrus.Fields{
		"action":     "postingedge_layout",
		"id":         p.cfg.ID,
		"vectors":    g.nextSlot,
		"generation": g.meta.VectorGen,
	}).Info("wrote the vectors of the index again in the order of their postings")
	return nil
}
