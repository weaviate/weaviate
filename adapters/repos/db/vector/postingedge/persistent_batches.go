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

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// The inserts of the callers that add at once go in batches, as v5.2 had them
// (bench-report.md of feat/posting-edge-index, "inserts con búsquedas en
// paralelo"): the callers are the searchers of a batch, and one of them its
// applier.
//
// Every caller searches for a window of its vectors and leaves the plans in
// the batch that is gathering. A batch is applied only when nobody is
// searching, and nobody starts a search while one is applied: every plan of a
// batch searched the index as the batch before it left it. Once the batch has
// insertBatchSize plans, or nobody is left searching, whoever left the last
// plan waits for the searches that are running, takes the plans of all of
// them, and applies them in the order they came, with the index held for
// writing once for the whole batch. A caller returns once its vectors are
// applied: a queue counts what AddBatch returned from as indexed.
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
	// planning counts the callers searching now.
	planning int
	// applying tells that a batch is being applied, or waits for the
	// searches that run to end before it is.
	applying bool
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
	// onWrite, if set, runs with every insert of a batch whose writes are
	// about to start, with what those writes hold of the index held, before
	// their step: for the tests, which look at who else gets in meanwhile.
	onWrite func(plan *growPlan)
}

// batchEntry is an insert in a batch: its plan until it is applied, and then
// what its caller reads of it.
type batchEntry struct {
	id   uint64
	plan *growPlan
	err  error
	done bool
	// inserted tells that its write put the vector in: one whose doc id was
	// given since is left out (Persistent.prepare).
	inserted bool
	// admitted tells, once applied, that the brake of the healing let the
	// vector in and it did not arrive: its caller gives it back.
	admitted bool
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
	// rest of its vectors: it waits for it.
	p.waitApplied(ctx, entries)
	unused, inserted := 0, 0
	for _, e := range entries {
		if e.err == nil && e.inserted {
			// In, with the step of its batch.
			inserted++
		}
		if e.admitted {
			// Let in, and left out or failed.
			unused++
		}
		if err == nil && e.err != nil {
			err = errors.Wrapf(e.err, "add vector of id %d", e.id)
		}
	}
	p.releaseHeal(unused)
	p.watch.inserted(inserted)
	return err
}

// waitApplied waits for the plans of a caller to be applied. A batch that is
// due and that nobody applies, because whoever was to panicked, this caller
// applies.
func (p *Persistent) waitApplied(ctx context.Context, entries []*batchEntry) {
	b := &p.batches
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, e := range entries {
		for !e.done {
			if b.due() {
				p.applyIfDue(ctx)
				continue
			}
			b.cond.Wait()
		}
	}
}

// searchWindow searches for a window of a caller's vectors over the index as
// the last batch applied left it, leaves their plans in the batch that
// gathers, and applies the batch if it is due. admitted tells that the brake
// of the healing let the vectors in, which their plans carry.
func (p *Persistent) searchWindow(ctx context.Context, ids []uint64, vectors [][]float32, admitted bool,
) ([]*batchEntry, error) {
	b := &p.batches
	b.mu.Lock()
	for b.applying {
		b.cond.Wait()
	}
	b.planning++
	b.mu.Unlock()
	entries, err := p.planWindow(ctx, ids, vectors, admitted)

	b.mu.Lock()
	defer b.mu.Unlock()
	b.planning--
	b.ready = append(b.ready, entries...)
	p.applyIfDue(ctx)
	return entries, err
}

// planWindow is the search of a window of a caller's vectors, which counts
// as one of the batches (planning). If it panics it no longer counts, and
// whoever waits for the searches to end is told: its plans are lost with the
// caller, and nothing of the index changed.
func (p *Persistent) planWindow(ctx context.Context, ids []uint64, vectors [][]float32, admitted bool,
) (_ []*batchEntry, err error) {
	b := &p.batches
	ended := false
	defer func() {
		if ended {
			return
		}
		b.mu.Lock()
		b.planning--
		b.cond.Broadcast()
		b.mu.Unlock()
	}()
	if b.joined != nil {
		b.joined()
	}

	// The search of an insert reads as the budget of its caller allows, as
	// that of a query does. A budget of one for every insert was worth 3 to
	// 4 % with the files in the page cache, and halved the inserts of a
	// caller alone with them out of it (bench-report.md of
	// feat/posting-edge-index, "El paso 1, con todo").
	entries := make([]*batchEntry, 0, len(ids))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err = p.usable(); err == nil {
		p.at("the search of an insert")
		g := p.g
		for i, id := range ids {
			plan := p.plans.Get().(*growPlan)
			plan.work = nil
			if err = g.plan(ctx, plan, id, distancer.Normalize(vectors[i])); err != nil {
				p.plans.Put(plan)
				err = errors.Wrapf(err, "add vector of id %d", id)
				break
			}
			plan.admitted = admitted
			entries = append(entries, &batchEntry{id: id, plan: plan})
		}
	}
	ended = true
	return entries, err
}

// due tells whether the batch that gathers is applied now: it has its plans,
// or nobody is left searching, and no other batch is being applied. The
// caller holds mu.
func (b *insertBatches) due() bool {
	return !b.applying && len(b.ready) > 0 && (len(b.ready) >= b.size || b.planning == 0)
}

// applyIfDue applies the batch that gathers if it has its plans, or if
// nobody is left searching, and wakes whoever waits on the batches. Plans
// left once a batch is applied, which nobody searching could apply, are
// applied too. The caller holds batches.mu, which it is given back held, if
// the apply panics too.
func (p *Persistent) applyIfDue(ctx context.Context) {
	b := &p.batches
	defer b.cond.Broadcast()
	for b.due() {
		b.applying = true
		// The searches that run end on the index as it is, and their plans
		// join this batch: nobody starts one until it is applied.
		for b.planning > 0 {
			b.cond.Wait()
		}
		batch := b.ready
		b.ready = nil
		p.applyOne(ctx, batch)
	}
}

// errBatchPanicked is the error of the inserts of a batch whose apply
// panicked before it told them theirs.
var errBatchPanicked = errors.New("the apply of the batch of the insert panicked")

// applyOne applies a batch and marks its inserts done, and that no batch is
// being applied, if the apply panics too: the inserts it did not tell an
// error of get errBatchPanicked, and whoever waits for them is woken. The
// caller holds batches.mu, which it is given back held.
func (p *Persistent) applyOne(ctx context.Context, batch []*batchEntry) {
	b := &p.batches
	ended := false
	defer func() {
		for _, e := range batch {
			if !ended && e.err == nil {
				e.err = errBatchPanicked
			}
			e.done = true
		}
		if ended {
			b.applied++
			b.largest = max(b.largest, len(batch))
		}
		b.applying = false
		b.cond.Broadcast()
	}()
	// The plans go back to the pool, with what their callers read of them
	// left in their entries, before the callers are told: if the apply
	// panics too.
	defer p.releasePlans(batch)
	if b.onApply != nil {
		b.onApply(batch)
	}
	b.mu.Unlock()
	p.applyBatchUnheld(ctx, batch)
	ended = true
}

// applyBatchUnheld is applyBatch for whoever holds batches.mu, which it lets
// go meanwhile and takes again, if the apply panics too.
func (p *Persistent) applyBatchUnheld(ctx context.Context, batch []*batchEntry) {
	defer p.batches.mu.Lock()
	p.applyBatch(ctx, batch)
}

// releasePlans gives the plans of a batch that was applied back to the pool,
// with what their callers read of them left in their entries: a caller holds
// its entries until the last of them is applied, and a plan holds everything
// its search read.
func (p *Persistent) releasePlans(batch []*batchEntry) {
	for _, e := range batch {
		e.admitted, e.plan.admitted = e.plan.admitted, false
		e.plan.release()
		p.plans.Put(e.plan)
		e.plan = nil
	}
}

// applyBatch applies the plans of a batch, in their order, with the index
// held for writing once for all of them. The error of a plan is its own; the
// index stops at one that leaves it halfway, as it does for a single insert.
//
// In an index that heals by blocks an insert that does not split its posting
// does not hold the index for writing: it writes next to the searches, its
// posting locked, as a step of its own, and what it leaves owed is written in
// a hold of the index for writing right after it (writeShared,
// grow_insert_shared.go). The holds below are those of the other inserts:
// every insert of an index that does not heal by blocks, and the inserts of
// one that does that split, or that may not write next to the searches
// (growIndex.sharesInsert). A process that dies leaves every insert written
// next to the searches before it, whole.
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
// leaves those of the holds before it in. No other insert, and no pass,
// writes meanwhile: the writer is the same all along, and no caller searches
// for an insert until the batch is applied (insertBatches.applying); the
// workers of the healing apply their blocks between two holds (below).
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
// The applier holds writeMu for the whole batch, and not healWrites: the
// workers of the healing apply their blocks between two holds of the batch,
// next to its inserts that write next to the searches, and while it reads
// ahead. Their applies write no vector and no member of a
// posting, which is all the batch reads with the index let go; the holds of
// the batch keep them out, and so does healWrites, taken around the passes in
// line.
func (p *Persistent) applyBatch(ctx context.Context, batch []*batchEntry) {
	applyCtx := context.WithoutCancel(ctx)
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	ahead := p.prefetchSplits(batch)
	if hook := p.batches.onPrefetch; hook != nil {
		hook(ahead)
	}
	g := p.takePrefetched(ahead)
	for at := 0; at < len(batch); {
		var owes bool
		var err error
		if at, owes, err = p.applyNext(applyCtx, g, batch, at); err != nil {
			break
		}
		if owes {
			// The passes in line write with the index let go, as the one
			// writer: the workers of the healing do not apply meanwhile.
			e := batch[at-1]
			e.err = p.payInLineAlone(applyCtx, e.id)
		}
	}
	g.dropPrefetched()
	p.wakeIfDue()
}

// takePrefetched hands the index what a batch read ahead of its splits, and
// returns the index. The caller holds writeMu: nobody but whoever holds it
// reads what the batch read ahead.
func (p *Persistent) takePrefetched(ahead map[uint64][]float32) *growIndex {
	p.mu.RLock()
	defer p.mu.RUnlock()
	g := p.g
	g.takePrefetched(ahead)
	return g
}

// applyNext applies the next plans of a batch, from the given one: that
// insert alone, next to the searches, where it may be written there
// (applyShared), and otherwise it and those after it in a hold of the index
// for writing (applyHeld). It tells where the rest of the batch starts, and
// whether the insert before it owes its share of the passes that are on. A
// write that fails halfway stops the index, and fails the inserts of the
// batch from the one it failed: its error is returned. The caller holds
// writeMu.
func (p *Persistent) applyNext(ctx context.Context, g *growIndex, batch []*batchEntry, at int) (int, bool, error) {
	e := batch[at]
	held, written, owed, owes, err := p.applyShared(ctx, g, e)
	switch {
	case held:
		// It holds the index for writing, with those after it that do too
		// (applyChunk), in one hold: it may split, or write what the
		// searches read (sharesInsert).
		return p.applyHeld(ctx, g, batch, at)
	case !written && err == nil:
		// Left out, or failed on its own.
		return at + 1, false, nil
	}
	if err == nil && owed {
		// What it left owed is written in a hold of the index for writing of
		// its own.
		err = p.payOwed(g)
	}
	if err != nil {
		p.fail(err)
		for _, e := range batch[at:] {
			if e.err == nil {
				e.err = err
			}
		}
		return at + 1, false, err
	}
	e.inserted = true
	return at + 1, owes, nil
}

// applyShared prepares the plan of an insert of a batch with the index held
// for reading, and writes it next to the searches where it may be written
// there (growIndex.sharesInsert, writeShared). It tells whether it is to be
// written in a hold of the index for writing instead (held); whether it was
// written; for one written, whether it left owed what such a hold writes
// after it, and whether it owes its share of the passes that are on; and the
// error of a write that failed halfway. One left out, or whose prepare
// failed, is told so in its entry. A panic stops the index. The caller holds
// writeMu.
func (p *Persistent) applyShared(ctx context.Context, g *growIndex, e *batchEntry,
) (held, written, owed, owes bool, err error) {
	defer p.stopOnPanic()
	p.mu.RLock()
	defer p.mu.RUnlock()
	goOn, err := p.prepare(ctx, g, e.plan)
	if err != nil || !goOn {
		e.inserted, e.err = false, err
		return false, false, false, false, nil
	}
	if !g.sharesInsert(e.plan) {
		return true, false, false, false, nil
	}
	if owed, err = p.writeShared(ctx, g, e.plan); err != nil {
		return false, false, false, false, err
	}
	return false, true, owed, p.owesInLine(), nil
}

// payOwed writes what an insert written next to the searches left owed
// (growIndex.owed), with the index held for writing. The caller holds
// writeMu.
func (p *Persistent) payOwed(g *growIndex) error {
	p.mu.Lock()
	defer p.unlockWrite()
	return g.payOwed()
}

// fail marks the index failed with the error of a write that failed halfway,
// unless it is already. The caller holds writeMu.
func (p *Persistent) fail(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failed == nil {
		p.failed = err
	}
}

// applyHeld applies the plans of a batch from the given one on, the first of
// them prepared, as one step of the journal, with the index held for
// writing, until a plan owes its share of the passes that are on, applyChunk
// of them are in, or the next may be written next to the searches. It tells
// where it stopped, and whether the plan before it owes. A step that fails
// stops the index, and fails the inserts of the batch from the first of the
// hold: its error is returned. The caller holds writeMu.
func (p *Persistent) applyHeld(ctx context.Context, g *growIndex, batch []*batchEntry, at int) (int, bool, error) {
	p.mu.Lock()
	defer p.unlockWrite()
	chunk := p.cfg.applyChunk
	from, owes := at, false
	g.beginHold()
	defer g.endHold()
	err := g.step(func() error {
		for ; at < len(batch) && !owes && (chunk <= 0 || at-from < chunk); at++ {
			e := batch[at]
			if at > from {
				goOn, err := p.prepare(ctx, g, e.plan)
				if err != nil || !goOn {
					e.inserted, e.err = false, err
					continue
				}
				if g.sharesInsert(e.plan) {
					break
				}
			}
			e.inserted, e.err = p.writePrepared(ctx, g, e.plan)
			if p.failed != nil {
				return p.failed
			}
			owes = e.err == nil && p.owesInLine()
		}
		return nil
	})
	if err != nil {
		if p.failed == nil {
			p.failed = err
		}
		for _, e := range batch[from:] {
			if e.err == nil {
				e.err = err
			}
		}
		return at, false, err
	}
	return at, owes, nil
}

// payInLineAlone is payInLine for the applier of a batch, which holds writeMu
// and not healWrites: the passes in line write with the index let go, as the
// one writer, and the workers of the healing do not apply meanwhile.
func (p *Persistent) payInLineAlone(ctx context.Context, id uint64) error {
	p.healWrites.Lock()
	defer p.healWrites.Unlock()
	return p.payInLine(ctx, id)
}

// writeShared writes the insert of the given plan, prepared, next to the
// searches (growIndex.sharesInsert, grow_insert_shared.go): with the index
// held for reading, its posting locked for writing from before its step to
// after the step has handed its writes to the store, and the step, with what
// only the writer keeps, under stepMu, as the apply of a block of the healing
// writes (growHeal.apply). Whoever reads its posting waits for it, an apply of
// the healing waits for its step, and nobody else waits. It tells whether it
// left owed what a hold of the index for writing does after it
// (growIndex.owed). If it fails halfway it stops the index before it lets go
// of its posting (breakOff), and the caller marks the index failed. The
// caller holds writeMu, and mu for reading.
func (p *Persistent) writeShared(ctx context.Context, g *growIndex, plan *growPlan) (owed bool, err error) {
	h := g.heal
	q := uint32(plan.entry[0])
	g.sharedWrites.Add(1)
	defer g.sharedWrites.Add(-1)
	if plan.arrival != q {
		// An insert of its batch split the posting its plan read: its
		// provisional list is taken from the one it goes to, read locked for
		// reading before it is locked for writing.
		if err := h.provisional(plan); err != nil {
			return false, err
		}
		h.statsMu.Lock()
		h.stats.ArrivalsReplanned++
		h.statsMu.Unlock()
	}
	h.stripes.lockPosting(q)
	defer h.stripes.unlockPosting(q)
	// A panic stops the index before the posting is let go.
	defer g.breakOnPanic()
	if hook := p.batches.onWrite; hook != nil {
		hook(plan)
	}
	g.stepMu.Lock()
	// Let go before the posting: the deferred calls run last first.
	defer g.stepMu.Unlock()
	g.beginHold()
	err = g.step(func() error { return h.arrive(ctx, plan) })
	g.endHold()
	if err != nil {
		// Before its posting is let go: whoever waits for it finds the index
		// stopped, and reads nothing of what it left.
		g.breakOff(err)
		return false, err
	}
	g.stats.SharedInserts++
	p.dirty = true
	p.lastInsert.Store(p.cfg.now().UnixNano())
	return g.owed(), nil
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
// posting (mergeRows), nor do the applies of the healing, which write next to
// it (healWrites).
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
