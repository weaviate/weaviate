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

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
)

// The switch of an index in memory laid out by posting to rows, in the
// process that holds it (memedges-diag/design-switch.md, adopted by the
// pre-registration of bench-report.md, "El cambio de modo de RAM a filas"):
// its lists dumped once more, and the index served in rows from then on, as
// the index in rows next to its members (v5.3) with the insert of always,
// with its lists in memory let go. Not for a shard yet: for the experiments
// and the tests.
//
// The order, and what each step holds:
//
//  1. the batches of inserts: no plan made in memory is applied in rows. A
//     caller plans its inserts with the index held for reading alone
//     (searchWindow), and the switch waits, as the applier of a batch does,
//     until nobody plans and every plan is applied, and keeps the next ones
//     from starting;
//  2. writeMu, to the end: no insert, delete, flush or pass of the cleanup;
//  3. dumpMu, to the end: no dump in the background next to it;
//  4. the final dump, with the index held for reading a posting at a time,
//     so that the searches go on: every posting dirty, the values of the doc
//     ids gone, and those never dumped (growIndex.dumpRound);
//  5. the bucket of what waits opened, empty, with nothing of the index held;
//  6. the meta written still in memory, with its lists dumped
//     (EdgesDumped): what a process that dies from here on opens again,
//     from its dump, with nothing to repair;
//  7. the turn, with the index held for writing, the only wait of the
//     searches: the index in rows, the log of its lists closed, and its meta
//     (growIndex.becomeRows);
//  8. the files of the log of the lists and of its checkpoint removed, with
//     the index released: the meta says the index is in rows before they
//     go, and an index in rows that finds any when it opens removes them
//     (growIndex.elogLeftover). They are a gigabyte at 10M, and the turn
//     took 28 to 239 ms while it removed them itself.
//
// A switch that fails before the turn leaves the index in memory as it was;
// one that fails in it, with the index turned and its meta not written,
// stops the index, as a write that fails halfway does.

// growSwitchStats is what a switch took, by step.
type growSwitchStats struct {
	// Wait is steps 1 to 3: the batches, writeMu and dumpMu.
	Wait time.Duration `json:"waitNs"`
	// Dump is the final dump: its rounds, the postings and the values it
	// wrote, and its time, of which LockTime with the index held for
	// reading (step 4).
	DumpRounds   int64         `json:"dumpRounds"`
	DumpPostings int64         `json:"dumpPostings"`
	DumpBytes    int64         `json:"dumpBytes"`
	DumpTime     time.Duration `json:"dumpTimeNs"`
	DumpLockTime time.Duration `json:"dumpLockTimeNs"`
	// Open is step 5, Sync step 6.
	Open time.Duration `json:"openNs"`
	Sync time.Duration `json:"syncNs"`
	// TurnWait is the wait for the index held for writing, behind the
	// searches that ran, and Turn the turn itself with the index held: the
	// searches that came wait for both. Of the turn, TurnClose is closing the
	// log of the lists and TurnMeta writing the meta of the index in rows.
	// Forget is step 8, the files of the log removed, after the turn.
	TurnWait  time.Duration `json:"turnWaitNs"`
	Turn      time.Duration `json:"turnNs"`
	TurnClose time.Duration `json:"turnCloseNs"`
	TurnMeta  time.Duration `json:"turnMetaNs"`
	Forget    time.Duration `json:"forgetNs"`
	Total     time.Duration `json:"totalNs"`
	// Released is the heap of the lists in memory let go, as the index
	// counted it: scan codes, lists, members and places.
	Released int64 `json:"releasedBytes"`
}

// errSwitchRefused is a switch the index does not take, as it is: nothing
// was changed.
var errSwitchRefused = errors.New("the index does not switch to rows")

// switchToRows switches the index, in memory laid out by posting, to rows.
// What it refuses, it refuses with errSwitchRefused and nothing changed: an
// index in rows, in pages, one that heals by blocks, one with no base, one
// closed or stopped, and one with a pass of the cleanup on, whose steps are
// of the index in memory.
func (p *Persistent) switchToRows(ctx context.Context) (stats growSwitchStats, err error) {
	begin := time.Now()
	defer func() { stats.Total = time.Since(begin) }()

	// A checkpoint of the lists that is being written ends first, and none
	// starts until the switch is done (checkpointOf): the switch takes the
	// files of the log away, and a checkpoint that got its name while it did
	// would be left behind.
	p.mu.RLock()
	logged := p.g
	p.mu.RUnlock()
	if logged != nil {
		logged.ckptMu.Lock()
		defer logged.ckptMu.Unlock()
	}

	b := &p.batches
	b.mu.Lock()
	for b.applying || b.planning > 0 || len(b.ready) > 0 {
		b.cond.Wait()
	}
	b.applying = true
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.applying = false
		b.cond.Broadcast()
		b.mu.Unlock()
	}()
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	p.mu.RLock()
	g, refused := p.switchable()
	p.mu.RUnlock()
	if refused != nil {
		return stats, refused
	}
	if g != logged {
		return stats, errors.Wrap(errSwitchRefused, "it is not the index it was when the switch started")
	}
	g.dumpMu.Lock()
	defer g.dumpMu.Unlock()
	stats.Wait = time.Since(begin)
	if err := p.switchHook("waited"); err != nil {
		return stats, err
	}

	// The final dump. With writeMu held nothing makes a posting dirty
	// again: one round leaves none, unless it was stopped.
	before := g.dump
	clock := time.Now()
	for round := 0; ; round++ {
		if round == 2 {
			return stats, errors.New("the final dump left postings to dump after two rounds")
		}
		if _, _, err := p.dumpRoundOf(ctx, g); err != nil {
			return stats, errors.Wrap(err, "the final dump")
		}
		p.mu.RLock()
		m := g.mem
		left := p.g != g || m == nil || m.dirtyN.Load() > 0 || len(m.gone) > 0 || m.freshN > 0
		p.mu.RUnlock()
		if !left {
			break
		}
	}
	stats.DumpTime = time.Since(clock)
	stats.DumpRounds, stats.DumpPostings = g.dump.Rounds-before.Rounds, g.dump.Postings-before.Postings
	stats.DumpBytes, stats.DumpLockTime = g.dump.Bytes-before.Bytes, g.dump.LockTime-before.LockTime
	if err := p.switchHook("dumped"); err != nil {
		return stats, err
	}

	clock = time.Now()
	opts := p.growOpen()
	rows := growRowsAfterSwitch{pendingBudget: opts.pendingBudget, budgetRows: opts.budgetRows}
	if opts.keepPending {
		if rows.pending, err = g.openPendingForRows(ctx); err != nil {
			return stats, errors.Wrap(err, "open the bucket of what waits")
		}
	}
	stats.Open = time.Since(clock)

	clock = time.Now()
	if err := g.sync(); err != nil {
		return stats, errors.Wrap(err, "write the meta of the index in memory, its lists dumped")
	}
	stats.Sync = time.Since(clock)
	if err := p.switchHook("synced"); err != nil {
		return stats, err
	}

	clock = time.Now()
	p.mu.Lock()
	stats.TurnWait = time.Since(clock)
	turned := time.Now()
	stats.Released = g.mem.heapReleased()
	var hadLog bool
	hadLog, err = g.becomeRows(rows, &stats)
	if err != nil && g.mem == nil {
		// Turned in memory, and its meta not written: what is on disk is
		// not known to be this index.
		p.failed = errors.Wrap(err, "switch the index to rows")
	}
	stats.Turn = time.Since(turned)
	p.mu.Unlock()
	if err != nil {
		return stats, errors.Wrap(err, "switch the index to rows")
	}
	if hadLog {
		// The files of the log, with the index released: the meta on disk
		// says the index is in rows, and no write or dump runs until the
		// switch returns.
		clock = time.Now()
		g.elogForget()
		stats.Forget = time.Since(clock)
	}
	p.logger.WithFields(logrus.Fields{
		"action":         "postingedge_switch_to_rows",
		"class":          p.cfg.ClassName,
		"shard":          p.cfg.ShardName,
		"id":             p.cfg.ID,
		"dump_postings":  stats.DumpPostings,
		"dump_seconds":   stats.DumpTime.Seconds(),
		"turn_seconds":   stats.Turn.Seconds(),
		"forget_seconds": stats.Forget.Seconds(),
		"total_seconds":  time.Since(begin).Seconds(),
		"released_bytes": stats.Released,
	}).Info("the posting-edge index switched from its edges in memory to its rows on disk")
	_ = p.switchHook("turned")
	return stats, nil
}

// switchable returns the index if it switches to rows, and why not if it
// does not. The caller holds writeMu and mu for reading.
func (p *Persistent) switchable() (*growIndex, error) {
	g := p.dumpable()
	switch {
	case p.closed || p.failed != nil:
		return nil, errors.Wrap(errSwitchRefused, "it is closed or stopped")
	case p.g == nil:
		return nil, errors.Wrap(errSwitchRefused, "it has no base")
	case p.g.heal != nil:
		return nil, errors.Wrap(errSwitchRefused, "it heals by blocks, and does not dump its lists")
	case p.g.mem == nil:
		return nil, errors.Wrap(errSwitchRefused, "it is in rows already")
	case g == nil:
		return nil, errors.Wrap(errSwitchRefused, "it keeps its lists in pages, and does not dump them")
	case p.cleaning != nil:
		return nil, errors.Wrap(errSwitchRefused, "a pass of the cleanup is on")
	}
	return g, nil
}

// dumpRoundOf is one round of the dump of g, as dumpOnce runs it: the index
// held for reading to encode a posting, and let go between two, as long as g
// is the index. The caller holds dumpMu.
func (p *Persistent) dumpRoundOf(ctx context.Context, g *growIndex) (int64, int64, error) {
	return g.dumpRound(ctx, func(fn func() error) error {
		p.mu.RLock()
		defer p.mu.RUnlock()
		if p.dumpable() != g {
			return errDumpStopped
		}
		return fn()
	})
}

// switchHook, in the tests, is called at every step of a switch, and a
// switch stops at an error it returns.
func (p *Persistent) switchHook(step string) error {
	if p.cfg.switchHook != nil {
		return p.cfg.switchHook(step)
	}
	return nil
}
