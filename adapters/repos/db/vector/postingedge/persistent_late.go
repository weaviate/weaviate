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
	"time"

	"github.com/sirupsen/logrus"
)

// The step 2 of the windows (bench-report.md of feat/posting-edge-index, "El
// paso 2 de las ventanas: pre-registro"), on the side of the batches: in an
// index in memory laid out by posting (growIndex.late), a batch holds the
// index for writing only for what the searches read, and delivers the rest
// after it lets it go.
//
// With the index held, in one hold for the whole batch (applyChunk is not
// used): the writes of every insert in memory, with the exact vector written
// to its file, since the searches read the vectors of the neighbors they
// choose; the codes of the vectors were computed by their plans. Everything
// else a write of the index does is staged in the journal, as a step stages
// it (stepSealed), and what the record will say, its meta and how long the
// log of the lists is with it, is fixed there. Then the index is let go, and
// the entry of the batches opens: the searches of the inserts and the queries
// see the batch. Then, with writeMu still held, the batch is delivered
// (growIndex.deliver): the frame of the log of the lists, the record of the
// journal, the writes to the buckets, in that order, as a step that ends with
// the index held writes them. Only then are the inserts of the batch told
// they went in, and its callers return: what a caller returned from is in the
// journal.
//
// What keeps everybody else away from what is staged, the journal and the
// log of the lists until the batch is delivered is writeMu, which every other
// writer takes, and deliverMu, which the dump of the lists to the rows takes
// with what it reads of them (dumpRoundOf): what is in memory is ahead of the
// disk only while deliverMu is held for writing. The checkpoints of the lists
// start and end with writeMu, and the flush and the sync take it. A search
// that runs in the window reads memory and the files of the vectors, never
// what is staged (growJournal.readBack is off by then).
//
// A process that dies in the window leaves the batch out, whole: nothing of
// it is in the journal, and the bytes of its vectors are in places no record
// tells of. A query may have returned one of its vectors; no caller of it had
// returned. A delivery that fails stops the index and fails the inserts of
// its batch.
//
// The next batch is not applied until this one is delivered
// (insertBatches.delivering), and the entry stays open meanwhile: the plans
// keep gathering. An insert that owes its share of a pass in line ends the
// hold, as before, and that hold is delivered before it pays.

// applyLate applies a batch as above, and returns the postings whose splits
// its inserts noted, for the caller to split once it has let writeMu go
// (splitLate). letGo, if set, opens the entry of the batches once the index is
// let go for the last time. The caller holds writeMu; g is the index, which
// is late.
func (p *Persistent) applyLate(ctx context.Context, g *growIndex, batch []*batchEntry, letGo func()) []uint32 {
	b := &p.batches
	var ahead map[uint64][]float32
	if !g.lateSplits {
		ahead = p.prefetchSplits(batch)
		if hook := b.onPrefetch; hook != nil {
			hook(ahead)
		}
	}
	var splits []uint32
	p.deliverMu.Lock()
	p.mu.Lock()
	held := time.Now()
	g.takePrefetched(ahead)
	for at := 0; at < len(batch); {
		from, owes := at, false
		g.beginHold()
		g.lateHold = true
		sealed, err := g.stepSealed(func() error {
			for ; at < len(batch) && !owes; at++ {
				e := batch[at]
				e.inserted, e.err = p.write(ctx, g, e.plan)
				if p.failed != nil {
					return p.failed
				}
				owes = e.err == nil && p.owesInLine()
			}
			return nil
		})
		g.lateHold = false
		g.endHold()
		splits = append(splits, g.takeNotedSplits()...)
		last := at == len(batch)
		if err != nil || last {
			g.dropPrefetched()
		}
		if err != nil {
			if p.failed == nil {
				p.failed = err
			}
			p.mu.Unlock()
			p.deliverMu.Unlock()
			b.clocks.addHeld(time.Since(held))
			failEntries(batch[from:], err)
			return nil
		}
		p.mu.Unlock()
		b.clocks.addHeld(time.Since(held))
		if last && !owes && letGo != nil {
			letGo()
		}
		if crash := g.journal.crash; crash != nil {
			crash(crashLetGo, 0)
		}
		delivering := time.Now()
		err = g.deliver(sealed)
		b.clocks.addDelivered(time.Since(delivering))
		p.deliverMu.Unlock()
		if err != nil {
			// What the index has in memory is not what is on disk: it stops,
			// with mu held for writing for whoever reads under it to see it.
			p.mu.Lock()
			if p.failed == nil {
				p.failed = err
			}
			p.mu.Unlock()
			failEntries(batch[from:], err)
			return nil
		}
		if owes {
			e := batch[at-1]
			e.err = p.payInLine(ctx, e.id)
		}
		if last {
			if owes && letGo != nil {
				letGo()
			}
			break
		}
		p.deliverMu.Lock()
		p.mu.Lock()
		held = time.Now()
	}
	p.wakeIfDue()
	return splits
}

// failEntries fails, with err, the inserts of a batch that have no error of
// their own: those of a hold that failed or was not delivered, and of those
// after it.
func failEntries(entries []*batchEntry, err error) {
	for _, e := range entries {
		if e.err == nil {
			e.err = err
		}
	}
}

// letGo opens the entry of the batches once the batch that is applied has let
// the index go and is being delivered: the searches of the inserts start
// again, over the index the batch left, and gather plans for the next batch,
// which is not applied until this one is delivered.
func (b *insertBatches) letGo() {
	b.mu.Lock()
	b.applying, b.delivering = false, true
	b.clocks.turn(batchGathers)
	b.cond.Broadcast()
	b.mu.Unlock()
}

// addHeld and addDelivered add to the clocks the time a batch held the index
// for writing and the time it took to deliver it.
func (c *batchClocks) addHeld(d time.Duration) {
	if c != nil {
		c.held.Add(int64(d))
	}
}

func (c *batchClocks) addDelivered(d time.Duration) {
	if c != nil {
		c.delivered.Add(int64(d))
		c.deliveries.Add(1)
	}
}

// splitLate splits the postings a batch that delivered late noted (2b), one
// after another: whoever applied the batch, once it is delivered and its
// inserts are told, holding no lock of the index (splitLateOne). A split
// that fails to be written stops the index, as one with the index held does;
// the inserts of the batch went in all the same.
func (p *Persistent) splitLate(ctx context.Context, postings []uint32) {
	for _, q := range postings {
		if err := p.splitLateOne(ctx, q); err != nil {
			p.logger.WithFields(logrus.Fields{
				"action":  "postingedge_late_split",
				"id":      p.cfg.ID,
				"posting": q,
			}).Errorf("the split of a posting after its batch failed, and the index stopped: %v", err)
			return
		}
	}
}

// splitLateOne splits a posting a batch noted, if it is still to be split:
//
//   - its members, and then their exact vectors, are read as a search reads
//     them, with the index held for reading for lateSplitReads of them at a
//     time and let go between two, and the 2-means is computed on copies,
//     with no lock held (lateSplit.compute). Batches are applied meanwhile;
//   - then, as the one writer, it is published in a hold of its own with a
//     record of its own, delivered once the index is let go, as a batch that
//     delivers late is (publishLateSplit, applyLate).
//
// A process that dies before its record leaves the posting whole and past
// its threshold, and it splits with an insert that comes into it.
func (p *Persistent) splitLateOne(ctx context.Context, q uint32) error {
	ctx = context.WithoutCancel(ctx)
	s := &lateSplit{p: q}
	p.mu.RLock()
	g := p.g
	if p.usable() != nil || g == nil {
		p.mu.RUnlock()
		return nil
	}
	read := g.late() && g.lateSplits && int(q) < len(g.retired) && !g.retired[q]
	dims := g.st.dims
	var crash func(string, int)
	if read {
		var dp diskPosting
		if err := g.fetchMembers(q, &dp); err != nil {
			// Left to the publication, which reads them again and says what
			// failed.
			read = false
		}
		s.docIDs = dp.docIDs
		s.removedSeq = g.removedSeq
		s.seed = g.meta.Seed ^ uint64(g.meta.Splits+g.meta.SplitsFailed)
		crash = g.journal.crash
	}
	p.mu.RUnlock()
	if read {
		s.vectors = make([][]float32, len(s.docIDs))
		var raw []byte
		for from := 0; read && from < len(s.docIDs); from += lateSplitReads {
			p.mu.RLock()
			if p.g != g || p.usable() != nil {
				read = false
			}
			for i := from; read && i < min(from+lateSplitReads, len(s.docIDs)); i++ {
				docID := s.docIDs[i]
				if _, lost := g.lost[docID]; lost || !g.live[docID] {
					continue
				}
				var vector []float32
				var err error
				if raw, vector, err = g.exact(docID, raw, nil); err == nil {
					// One that could not be read is read again when the split
					// is published, and fails it there.
					s.vectors[i] = vector
					s.reads++
				}
			}
			p.mu.RUnlock()
		}
	}
	if read {
		s.compute(dims, g.l2)
		if crash != nil {
			crash(crashSplitComputed, int(q))
		}
	}

	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	p.deliverMu.Lock()
	defer p.deliverMu.Unlock()
	p.mu.Lock()
	if p.g != g || p.usable() != nil {
		p.mu.Unlock()
		return nil
	}
	if !read || !g.late() || !g.lateSplits {
		// Retired, or the index left the mode meanwhile (a switch to rows):
		// an index in rows splits it with its next insert.
		delete(g.splitPending, q)
		p.mu.Unlock()
		return nil
	}
	sealed, err := g.stepSealed(func() error { return g.publishLateSplit(ctx, s) })
	if err != nil {
		if p.failed == nil {
			p.failed = err
		}
		p.mu.Unlock()
		return err
	}
	p.dirty = true
	p.mu.Unlock()
	if err := g.deliver(sealed); err != nil {
		p.mu.Lock()
		if p.failed == nil {
			p.failed = err
		}
		p.mu.Unlock()
		return err
	}
	return nil
}
