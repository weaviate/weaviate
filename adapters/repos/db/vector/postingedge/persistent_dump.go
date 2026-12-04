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

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// The dumps of an index in memory laid out by posting, as the index runs them
// (grow_dump.go): in the background, before a backup, and at close
// (growIndex.close).

// dumpable returns the index if it dumps its lists: in memory, laid out by
// posting, open and not failed. The caller holds mu, for reading at least.
func (p *Persistent) dumpable() *growIndex {
	g := p.g
	if p.closed || p.failed != nil || g == nil || g.mem == nil || !g.mem.byPosting || g.dumpDists == nil {
		return nil
	}
	return g
}

// dumpOnce runs a dump of the dirty postings of g, with the index held for
// reading to encode each and let go between two, as long as g is the index.
func (p *Persistent) dumpOnce(ctx context.Context, g *growIndex) error {
	g.dumpMu.Lock()
	defer g.dumpMu.Unlock()
	_, _, err := g.dumpRound(ctx, func(fn func() error) error {
		p.mu.RLock()
		defer p.mu.RUnlock()
		if p.dumpable() != g {
			return errDumpStopped
		}
		return fn()
	})
	return err
}

// dumpNow dumps the dirty postings of the index now, if it dumps: what a
// backup is prepared with.
func (p *Persistent) dumpNow(ctx context.Context) error {
	p.mu.RLock()
	g := p.dumpable()
	p.mu.RUnlock()
	if g == nil {
		return nil
	}
	return p.dumpOnce(ctx, g)
}

// dumpCounts returns the counts of the dumps of the index and what it read of
// its dump when it opened, and whether it dumps.
func (p *Persistent) dumpCounts() (growDumpStats, growDumpLoad, bool) {
	p.mu.RLock()
	g := p.g
	p.mu.RUnlock()
	if g == nil || g.mem == nil || !g.mem.byPosting {
		return growDumpStats{}, growDumpLoad{}, false
	}
	return g.dumpStats(), g.dumpLoad, true
}

// startDump starts the goroutine that dumps the lists in the background,
// which ends when ctx does, and returns what waits for it to have ended: every
// dumpCheckEvery it dumps the dirty postings if dumpEvery has passed since the
// last dump, or dumpShare of the live vectors were inserted since. A dump
// that ctx ends leaves what it did not write dirty, for the dump at close.
func (p *Persistent) startDump(ctx context.Context) (wait func()) {
	every, share := p.cfg.dumpEvery, p.cfg.dumpShare
	if every == 0 {
		every = DefaultDumpEvery
	}
	if share == 0 {
		share = DefaultDumpShare
	}
	done := make(chan struct{})
	if every < 0 {
		close(done)
		return func() { <-done }
	}
	enterrors.GoWrapper(func() {
		defer close(done)
		tick := time.NewTicker(min(dumpCheckEvery, every))
		defer tick.Stop()
		last, insertedAt := time.Now(), -1
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			p.mu.RLock()
			g := p.dumpable()
			due := false
			if g != nil {
				inserted := g.stats.Inserted
				if insertedAt < 0 {
					insertedAt = inserted
				}
				due = g.mem.dirtyN > 0 && (time.Since(last) >= every ||
					float64(inserted-insertedAt) >= share*float64(max(g.meta.Live, 1)))
				if due {
					insertedAt = inserted
				}
			}
			p.mu.RUnlock()
			if !due {
				continue
			}
			last = time.Now()
			if err := p.dumpOnce(ctx, g); err != nil && ctx.Err() == nil && !errors.Is(err, errDumpStopped) {
				p.logger.WithFields(logrus.Fields{
					"action": "postingedge_dump",
					"id":     p.cfg.ID,
				}).Errorf("a dump of the lists in the background stopped before it ended: %v", err)
			}
		}
	}, p.logger)
	return func() { <-done }
}
