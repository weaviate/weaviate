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
	// healFlushEvery is how many blocks a worker crosses between two flushes
	// of the index: nobody flushes after what the index writes by itself.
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
// it, a piece at a time, and as the one writer while it is applied; a write
// that fails halfway stops the index, as that of an insert does. The caller
// holds none of the locks of the index.
func (p *Persistent) healStep(ctx context.Context) (bool, error) {
	p.mu.RLock()
	g := p.g
	on := !p.closed && p.failed == nil && g != nil && g.heal != nil
	p.mu.RUnlock()
	if !on {
		return false, nil
	}
	read := func(do func() error) error {
		p.mu.RLock()
		defer p.mu.RUnlock()
		if p.closed || p.failed != nil || p.g != g {
			return errHealStopped
		}
		return do()
	}
	write := func(do func() error) error {
		p.writeMu.Lock()
		defer p.writeMu.Unlock()
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.closed || p.failed != nil || p.g != g {
			return errHealStopped
		}
		if err := do(); err != nil {
			// What the index has in memory is not what is on disk.
			p.failed = err
			return err
		}
		p.dirty = true
		return nil
	}
	worked, err := g.heal.run(ctx, read, write)
	if errors.Is(err, errHealStopped) {
		return false, nil
	}
	return worked, err
}

// healAll crosses blocks in the goroutine of the caller for as long as there
// is one to cross, and tells how many: next to the workers, if there are
// any. It hands what it wrote to the system as it goes, and when it ends.
func (p *Persistent) healAll(ctx context.Context) (blocks int, err error) {
	for ctx.Err() == nil {
		worked, err := p.healStep(ctx)
		if err != nil {
			return blocks, err
		}
		if !worked {
			break
		}
		if blocks++; blocks%healFlushEvery == 0 {
			if err := p.Flush(); err != nil {
				return blocks, err
			}
		}
	}
	if blocks == 0 {
		return 0, ctx.Err()
	}
	// Whoever waited for the postings of these blocks may have one now.
	p.wakeHeal()
	return blocks, p.Flush()
}

// healOn tells whether there is anything for a worker to cross.
func (p *Persistent) healOn() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return !p.closed && p.failed == nil && p.g != nil && p.g.heal != nil && p.g.heal.due()
}

// due tells whether there is anything for a worker to cross: an open posting,
// where the blocks of the centroids are on; a recent vector, where the worker
// searches from them; or what a query handed over. The caller holds what a
// search holds, or is the writer.
func (h *growHeal) due() bool {
	return (!h.cfg.noCentroidBlocks && len(h.postings) > 0) || (h.cfg.demandSearches && len(h.recents) > 0) ||
		len(h.records) > 0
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

// startHeal starts the workers of the healing, which end when ctx does, and
// returns what waits for them to have ended.
func (p *Persistent) startHeal(ctx context.Context, workers int) (wait func()) {
	var running sync.WaitGroup
	for range workers {
		running.Add(1)
		enterrors.GoWrapper(func() {
			defer running.Done()
			tick := time.NewTicker(healCheckEvery)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-p.healWake:
				case <-tick.C:
				}
				if _, err := p.healAll(ctx); err != nil && ctx.Err() == nil {
					p.logger.WithFields(logrus.Fields{
						"action": "postingedge_heal",
						"id":     p.cfg.ID,
					}).Errorf("a worker of the healing by blocks stopped before it ended: %v", err)
				}
			}
		}, p.logger)
	}
	return running.Wait
}

// healStats returns the counts of the healing by blocks, and whether the
// index heals.
func (p *Persistent) healStats() (growHealStats, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.g == nil || p.g.heal == nil {
		return growHealStats{}, false
	}
	return p.g.heal.snapshot(), true
}
