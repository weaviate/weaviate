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
	"sync/atomic"
	"time"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// The inserts of the callers that add at once go in batches, as v5.2 had them
// (bench-report.md of feat/posting-edge-index, "inserts con búsquedas en
// paralelo"): the callers are the searchers of a batch, and one of them its
// applier.
//
// Every caller searches for its vectors a window at a time, one vector after
// another, and leaves each plan in the batch that is gathering as soon as it
// is searched, with the index held for reading for that plan alone. A batch
// is applied only when no plan is being searched, and nobody starts the
// search of one while a batch is applied: every plan of a batch searched the
// index as the batch before it left it. Once the batch has insertBatchSize
// plans, or no caller is left in a window, whoever left the last plan waits
// for the plans that are being searched, one a caller at most, takes them
// with the rest, and applies them all in the order they came, with the index
// held for writing once for the whole batch. A caller that is in the middle
// of its window meanwhile waits for the batch, and searches the rest of the
// window over the index the batch left. A caller returns once its vectors are
// applied: a queue counts what AddBatch returned from as indexed.
//
// The window is what tells that a caller is there: a caller alone leaves the
// plans of its window, which it searched one after another over the same
// index, and they are applied together when the window ends, as they were
// when it held the index for the whole window.
//
// The callers of a shard are the shared workers of its node, which bring the
// parts of a chunk of its queue at once, and the goroutines of an import.

// insertBatchSize is how many plans a batch gathers before it is applied:
// the 32 of v5.2, whose loads at 0.95 and 0.99 stayed within 5 % of the
// inserts one at a time.
const insertBatchSize = 32

// insertBatches gathers the plans of the callers into batches.
type insertBatches struct {
	mu   sync.Mutex
	cond *sync.Cond
	// planning counts the callers in a window now: those that will leave
	// more plans in the batch that gathers. searching counts the plans being
	// searched now, each with the index held for reading: one a caller at
	// most.
	planning, searching int
	// applying tells that a batch is being applied, or waits for the plans
	// that are being searched before it is. delivering tells that a batch
	// that let the index go is being delivered (Persistent.applyLate): the
	// entry is open, and the next batch gathers and is not applied until it
	// is delivered.
	applying, delivering bool
	// ready has the plans searched and not applied yet, in the order they
	// came.
	ready []*batchEntry
	// applied counts the batches applied, and largest is the most plans one
	// had.
	applied, largest int
	// size is how many plans a batch gathers before it is applied:
	// insertBatchSize but for the tests. joined, if set, runs once a caller
	// counts as searching, and onApply with every batch before its plans are
	// applied, for the tests.
	size    int
	joined  func()
	onApply func(batch []*batchEntry)
	// onPrefetch, if set, runs with the vectors a batch read ahead of its
	// splits (Persistent.prefetchSplits), nil for none, before the batch takes
	// the index: for the tests, which may take vectors out of them.
	onPrefetch func(vectors map[uint64][]float32)
	// clocks, if set, adds up where the time of the callers goes
	// (batchClocks): an experiment, nil unless the config asks for them.
	clocks *batchClocks
}

// batchPhase is what the batches are doing: gathering the plans of the one
// that comes, waiting for the searches that run to end before one is
// applied, or applying one.
type batchPhase int

const (
	batchGathers batchPhase = iota
	batchDrains
	batchApplies
	batchPhases
)

// batchClocks adds up where the time of the callers of the batches goes
// (bench-report.md of feat/posting-edge-index, "El coste por posting": where
// the callers wait the part of their clock that is not their search). An
// experiment: an index has them only if its config asks for them
// (PersistentConfig.batchClocks). All but plans is read and written with the
// lock of the batches held.
type batchClocks struct {
	// at is when the waits below were last added up, since when the batches
	// are in their phase, and phase that phase.
	at, since time.Time
	phase     batchPhase
	// entering counts the callers that wait to start the searches of a
	// window, and leaving those that wait for the plans they left to be
	// applied.
	entering, leaving int
	// enterWait and appliedWait are what those callers waited, in
	// nanoseconds of caller, by the phase the batches were in meanwhile.
	enterWait, appliedWait [batchPhases]int64
	// phaseTime is how long the batches were in each phase: draining is the
	// wait of whoever applies a batch for the searches that run, and
	// applying the writes of the batches, with the wait for the index.
	phaseTime [batchPhases]int64
	// plans is the searches of the windows, with their wait for the index
	// for reading, in nanoseconds of caller: several run at once.
	plans atomic.Int64
	// windows counts the windows searched, and batches the batches applied.
	windows, batches int64
	// applied counts the plans of the batches applied. held is how long they
	// held the index for writing, in nanoseconds, and delivered how long the
	// batches that delivered after letting it go took for that, in
	// deliveries (persistent_late.go): the phase of applying has both, or the
	// hold alone where the batches deliver late.
	applied         int64
	held, delivered atomic.Int64
	deliveries      atomic.Int64
}

// tick adds what the callers that wait have waited since the last time to
// the phase the batches were in. The caller holds the lock of the batches.
func (c *batchClocks) tick(now time.Time) {
	passed := int64(now.Sub(c.at))
	c.enterWait[c.phase] += int64(c.entering) * passed
	c.appliedWait[c.phase] += int64(c.leaving) * passed
	c.at = now
}

// enter and leave count a caller in, or out, of those that wait to start a
// window and of those that wait for their plans to be applied. turn has the
// batches change phase. None does anything without clocks. The caller holds
// the lock of the batches.
func (c *batchClocks) enter(callers int) {
	if c == nil {
		return
	}
	c.tick(time.Now())
	c.entering += callers
}

func (c *batchClocks) leave(callers int) {
	if c == nil {
		return
	}
	c.tick(time.Now())
	c.leaving += callers
}

func (c *batchClocks) turn(phase batchPhase) {
	if c == nil {
		return
	}
	now := time.Now()
	c.tick(now)
	c.phaseTime[c.phase] += int64(now.Sub(c.since))
	if c.phase == batchApplies {
		c.batches++
	}
	c.phase, c.since = phase, now
}

// batchClockTotals is what the clocks of the batches add up to.
type batchClockTotals struct {
	// PlansNs is the searches of the windows, in nanoseconds of caller.
	PlansNs int64 `json:"plansNs"`
	// EnterWaitNs is the wait of the callers to start a window, and
	// AppliedWaitNs their wait for the plans they left to be applied, in
	// nanoseconds of caller, by what the batches were doing: gathering,
	// waiting for the searches that run, applying.
	EnterWaitNs   [batchPhases]int64 `json:"enterWaitNs"`
	AppliedWaitNs [batchPhases]int64 `json:"appliedWaitNs"`
	// PhaseNs is how long the batches were gathering, waiting for the
	// searches that run and applying: the last two are of whoever applies.
	PhaseNs [batchPhases]int64 `json:"phaseNs"`
	Windows int64              `json:"windows"`
	Batches int64              `json:"batches"`
	// Plans is the plans applied, HeldNs how long their batches held the
	// index for writing, and DeliverNs how long the batches that deliver
	// after letting the index go took to deliver, Deliveries of them.
	Plans      int64 `json:"plans"`
	HeldNs     int64 `json:"heldNs"`
	DeliverNs  int64 `json:"deliverNs"`
	Deliveries int64 `json:"deliveries"`
}

// batchClockTotals returns what the clocks of the batches add up to so far,
// and false if the index has none.
func (p *Persistent) batchClockTotals() (batchClockTotals, bool) {
	b := &p.batches
	b.mu.Lock()
	defer b.mu.Unlock()
	c := b.clocks
	if c == nil {
		return batchClockTotals{}, false
	}
	now := time.Now()
	c.tick(now)
	totals := batchClockTotals{
		PlansNs: c.plans.Load(), EnterWaitNs: c.enterWait, AppliedWaitNs: c.appliedWait, PhaseNs: c.phaseTime,
		Windows: c.windows, Batches: c.batches,
		Plans: c.applied, HeldNs: c.held.Load(), DeliverNs: c.delivered.Load(), Deliveries: c.deliveries.Load(),
	}
	// The phase the batches are in, up to now.
	totals.PhaseNs[c.phase] += int64(now.Sub(c.since))
	return totals, true
}

// batchEntry is an insert in a batch: its plan, and once it is applied, its
// error.
type batchEntry struct {
	id   uint64
	plan *growPlan
	err  error
	done bool
	// inserted tells that its write put the vector in: one whose doc id was
	// given since is left out (Persistent.write).
	inserted bool
}

func (b *insertBatches) init() {
	b.cond = sync.NewCond(&b.mu)
	b.size = insertBatchSize
}

// addInBatches inserts the vectors of a caller once the index has its base:
// window by window, their searches into the batch that gathers, and returns
// once every one of them is applied, with the first error of its own.
//
// Where the index heals by blocks with a brake (grow_heal_brake.go), every
// window is let in by it first, as many of its vectors as the backlog has
// room for, waiting for room if there is none (Persistent.admitHeal); those
// let in that do not arrive are given back once the caller's batches are
// applied.
func (p *Persistent) addInBatches(ctx context.Context, ids []uint64, vectors [][]float32) error {
	entries := make([]*batchEntry, 0, len(ids))
	var err error
	for from := 0; from < len(ids) && err == nil; {
		if err = ctx.Err(); err != nil {
			break
		}
		to := min(from+insertWindow, len(ids))
		admitted, counted, admitErr := p.admitHeal(ctx, to-from)
		if admitErr != nil {
			err = admitErr
			break
		}
		to = from + admitted
		var window []*batchEntry
		window, err = p.searchWindow(ctx, ids[from:to], vectors[from:to], counted)
		if counted {
			// Those that were not planned are given back now.
			p.releaseHeal(admitted - len(window))
		}
		entries = append(entries, window...)
		from = to
	}
	// What this caller left in a batch is applied whatever happens to the
	// rest of its vectors: it waits for it, and gives its plans back after.
	b := &p.batches
	b.mu.Lock()
	b.clocks.leave(1)
	for _, e := range entries {
		for !e.done {
			b.cond.Wait()
		}
	}
	b.clocks.leave(-1)
	b.mu.Unlock()
	unused, inserted := 0, 0
	for _, e := range entries {
		if e.err == nil && e.inserted {
			// In, with the step of its batch.
			inserted++
		}
		if e.plan.admitted {
			// Let in, and left out or failed: it did not arrive.
			e.plan.admitted = false
			unused++
		}
		p.plans.Put(e.plan)
		if err == nil && e.err != nil {
			err = errors.Wrapf(e.err, "add vector of id %d", e.id)
		}
	}
	p.releaseHeal(unused)
	p.watch.inserted(inserted)
	return err
}

// searchWindow searches for a window of a caller's vectors, one after another,
// each over the index as the last batch applied left it, and leaves every
// plan in the batch that gathers as soon as it is searched; it applies the
// batch when it is due. The index is held for reading for a plan and let go
// between two, so that whoever applies a batch waits for the plan that is
// being searched and not for the rest of the window. admitted tells that the
// brake of the healing let the vectors in, which their plans carry.
func (p *Persistent) searchWindow(ctx context.Context, ids []uint64, vectors [][]float32, admitted bool,
) ([]*batchEntry, error) {
	b := &p.batches
	b.mu.Lock()
	b.waitApplied()
	b.planning++
	b.mu.Unlock()
	if b.joined != nil {
		b.joined()
	}

	// The search of an insert reads as the budget of its caller allows, as
	// that of a query does. A budget of one for every insert was worth 3 to
	// 4 % with the files in the page cache, and halved the inserts of a
	// caller alone with them out of it (bench-report.md of
	// feat/posting-edge-index, "El paso 1, con todo").
	entries := make([]*batchEntry, 0, len(ids))
	var err error
	for i, id := range ids {
		b.mu.Lock()
		if i > 0 {
			// A batch that is applied meanwhile has the plans this window left
			// so far: the rest of it searches the index that batch leaves.
			b.waitApplied()
		}
		b.searching++
		b.mu.Unlock()
		var searching time.Time
		if b.clocks != nil {
			searching = time.Now()
		}

		var entry *batchEntry
		p.mu.RLock()
		if err = p.usable(); err == nil {
			plan := p.plans.Get().(*growPlan)
			plan.work = nil
			if err = p.g.plan(ctx, plan, id, distancer.Normalize(vectors[i])); err != nil {
				p.plans.Put(plan)
				err = errors.Wrapf(err, "add vector of id %d", id)
			} else {
				plan.admitted = admitted
				entry = &batchEntry{id: id, plan: plan}
			}
		}
		p.mu.RUnlock()

		last := err != nil || i == len(ids)-1
		b.mu.Lock()
		b.searching--
		if c := b.clocks; c != nil {
			c.plans.Add(int64(time.Since(searching)))
		}
		if entry != nil {
			entries = append(entries, entry)
			b.ready = append(b.ready, entry)
		}
		if last {
			b.planning--
			if c := b.clocks; c != nil {
				c.windows++
			}
		}
		p.applyIfDue(ctx)
		b.mu.Unlock()
		if last {
			break
		}
	}
	return entries, err
}

// waitApplied waits while a batch is applied, or waits to be: nobody starts
// the search of a plan meanwhile. The caller holds mu.
func (b *insertBatches) waitApplied() {
	if !b.applying {
		return
	}
	b.clocks.enter(1)
	for b.applying {
		b.cond.Wait()
	}
	b.clocks.enter(-1)
}

// due tells whether the batch that gathers is applied now: it has its plans,
// or no caller is left in a window, and no other batch is being applied or
// delivered. The caller holds mu.
func (b *insertBatches) due() bool {
	return !b.applying && !b.delivering && len(b.ready) > 0 && (len(b.ready) >= b.size || b.planning == 0)
}

// applyIfDue applies the batch that gathers if it has its plans, or if no
// caller is left in a window, and wakes whoever waits on the batches. Plans
// left once a batch is applied, which nobody searching could apply, are
// applied too. The caller holds batches.mu, which it is given back held.
func (p *Persistent) applyIfDue(ctx context.Context) {
	b := &p.batches
	defer b.cond.Broadcast()
	for b.due() {
		b.applying = true
		b.clocks.turn(batchDrains)
		// The plans that are being searched end on the index as it is, and
		// join this batch: nobody starts the search of one until it is
		// applied, and a caller in the middle of its window waits for it.
		for b.searching > 0 {
			b.cond.Wait()
		}
		b.clocks.turn(batchApplies)
		batch := b.ready
		b.ready = nil
		if b.onApply != nil {
			b.onApply(batch)
		}
		b.mu.Unlock()
		splits := p.applyBatchLetGo(ctx, batch, b.letGo)
		b.mu.Lock()
		for _, e := range batch {
			e.done = true
		}
		b.applied++
		b.largest = max(b.largest, len(batch))
		if c := b.clocks; c != nil {
			c.applied += int64(len(batch))
		}
		if b.delivering {
			// Delivered: the entry was opened when the index was let go.
			b.delivering = false
		} else {
			b.applying = false
			b.clocks.turn(batchGathers)
		}
		b.cond.Broadcast()
		if len(splits) > 0 {
			// Its inserts are told: the splits they noted are this caller's
			// alone, with no lock held (persistent_late.go).
			b.mu.Unlock()
			p.splitLate(ctx, splits)
			b.mu.Lock()
		}
	}
}

// applyBatch applies the plans of a batch, in their order, with the index
// held for writing once for all of them. The error of a plan is its own; the
// index stops at one that leaves it halfway, as it does for a single insert.
//
// The inserts of a batch are one step of the journal: one record with the
// writes of all of them and the meta after them, so that a process that dies
// leaves all of the batch or none of it. A write that fails halfway fails
// the step: nothing of it reached the journal, the index stops, and none of
// the inserts of the step is told it went in.
//
// An insert pays its share of the passes that are on right after its writes,
// as one alone does: while one is on or due, the step ends with the insert
// that owes, the index is let go for it to pay (payInLine), and the rest of
// the batch is another step. Nothing of that runs by default but with
// deletes, or with vectors that came while the base was built.
//
// With applyChunk the index is held for writing for so many inserts at most:
// the step ends after them, as it does with an insert that owes, the index is
// let go and taken again, so that whoever was waiting to search it gets in,
// and the rest of the batch is another step. A process that dies then leaves
// the first so many holds of the batch, whole, and none of the rest; a hold
// that fails fails the inserts of it and those of the holds after it, and
// leaves those of the holds before it in. Nobody else writes meanwhile: the
// writer is the same all along, and no caller searches for an insert until
// the batch is applied (insertBatches.applying).
//
// Every hold is one of the index's (growIndex.beginHold): the rows it writes
// because what waits is past its budget have a quota, where the index was
// given one.
//
// With splitPrefetch the vectors the splits of the batch will read are read
// before the index is taken, once for the whole batch, however many holds it
// is applied in (prefetchSplits): a split, with the index taken, takes those
// that are there and reads the others. What the batch writes is the same.
//
// In an index in memory laid out by posting the batch is applied in one hold
// and delivered after it lets the index go, and the postings it takes past
// their threshold are split after that (persistent_late.go).
func (p *Persistent) applyBatch(ctx context.Context, batch []*batchEntry) {
	p.splitLate(ctx, p.applyBatchLetGo(ctx, batch, nil))
}

// applyBatchLetGo is applyBatch, but for the splits it leaves to its caller
// (splitLate): it returns the postings to split, none unless the batch
// delivered late. letGo, if set, is called once the index is let go before a
// batch that delivers late is delivered, and not otherwise.
func (p *Persistent) applyBatchLetGo(ctx context.Context, batch []*batchEntry, letGo func()) []uint32 {
	applyCtx := context.WithoutCancel(ctx)
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if g := p.g; g != nil && g.late() {
		return p.applyLate(applyCtx, g, batch, letGo)
	}
	ahead := p.prefetchSplits(batch)
	if hook := p.batches.onPrefetch; hook != nil {
		hook(ahead)
	}
	p.mu.Lock()
	clocks := p.batches.clocks
	var held time.Time
	if clocks != nil {
		held = time.Now()
	}
	g := p.g
	g.takePrefetched(ahead)
	chunk := p.cfg.applyChunk
	for at := 0; at < len(batch); {
		from, owes := at, false
		g.beginHold()
		err := g.step(func() error {
			for ; at < len(batch) && !owes && (chunk <= 0 || at-from < chunk); at++ {
				e := batch[at]
				e.inserted, e.err = p.write(applyCtx, g, e.plan)
				if p.failed != nil {
					return p.failed
				}
				owes = e.err == nil && p.owesInLine()
			}
			return nil
		})
		g.endHold()
		if err != nil {
			if p.failed == nil {
				p.failed = err
			}
			for _, e := range batch[from:] {
				if e.err == nil {
					e.err = err
				}
			}
			break
		}
		switch {
		case owes:
			e := batch[at-1]
			p.mu.Unlock()
			clocks.addHeld(time.Since(held))
			e.err = p.payInLine(applyCtx, e.id)
			p.mu.Lock()
			if clocks != nil {
				held = time.Now()
			}
		case at < len(batch):
			// The hold had its inserts (applyChunk). Letting the index go
			// wakes every search that was waiting for it, and taking it again
			// waits for them.
			p.mu.Unlock()
			p.mu.Lock()
		}
	}
	g.dropPrefetched()
	p.mu.Unlock()
	if clocks != nil {
		clocks.addHeld(time.Since(held))
	}
	p.wakeIfDue()
	return nil
}

// prefetchSplits reads, for a batch that is about to be applied, the exact
// vectors its splits will read (growIndex.prefetchSplits): next to the
// searches, before the index is taken for writing, where a split read them
// with everybody else kept out. It returns them by doc id, nil unless the
// index was opened to read ahead (splitPrefetch) and a posting will split.
//
// The caller holds writeMu and not mu. Holding writeMu, it is the one writer:
// every vector it reads is the one its split would read, until the batch
// itself gives the doc id another vector or takes it out, and whoever does
// that takes the vector out of those read ahead (growIndex.prefetched). What
// takes mu for writing without writeMu changes no vector and no member of a
// posting (mergeRows).
func (p *Persistent) prefetchSplits(batch []*batchEntry) map[uint64][]float32 {
	g := p.g
	if g == nil || !g.splitPrefetch {
		return nil
	}
	entries := make([]uint64, 0, len(batch))
	for _, e := range batch {
		if e.plan != nil && len(e.plan.entry) > 0 {
			entries = append(entries, e.plan.entry[0])
		}
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.usable() != nil {
		return nil
	}
	return g.prefetchSplits(entries)
}

// owesInLine tells whether an insert has a share to pay in line
// (payInLine): of the refresh of the edges or of the pass over the deleted
// vectors, on or due, or of the vectors still aside. The caller holds writeMu
// and mu.
func (p *Persistent) owesInLine() bool {
	if p.cfg.noMaintenance || p.g == nil {
		return false
	}
	return p.refreshing != nil || p.refreshDue() || p.cleaning != nil || p.g.cleanDue() || len(p.aside) > 0
}
