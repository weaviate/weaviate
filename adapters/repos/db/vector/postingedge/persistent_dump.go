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
	_, _, err := p.dumpRoundOf(ctx, g)
	return err
}

// dumpNow dumps the dirty postings of the index now, if it dumps: what a
// backup is prepared with.
func (p *Persistent) dumpNow(ctx context.Context) error {
	p.mu.RLock()
	g := p.dumpable()
	logged := g != nil && g.elog != nil
	p.mu.RUnlock()
	if g == nil || logged {
		// Nothing to dump, or its lists are in their log and its
		// checkpoints, on disk as they change (grow_edgelog.go).
		return nil
	}
	return p.dumpOnce(ctx, g)
}

// dumpCounts returns the counts of the dumps of the index and what it read of
// its dump when it opened, and whether it dumps.
func (p *Persistent) dumpCounts() (growDumpStats, growDumpLoad, bool) {
	p.mu.RLock()
	g := p.g
	var logged growEdgeLogStats
	if g != nil && g.elog != nil {
		logged = g.elog.stats
	}
	p.mu.RUnlock()
	if g == nil || g.mem == nil || !g.mem.byPosting {
		return growDumpStats{}, growDumpLoad{}, false
	}
	stats := g.dumpStats()
	stats.Log = logged
	return stats, g.dumpLoad, true
}

// startDump starts the goroutine that dumps the lists in the background,
// which ends when ctx does, and returns what waits for it to have ended: every
// dumpCheckEvery it dumps the dirty postings if dumpEvery has passed since the
// last dump, or dumpShare of the live vectors were inserted since. A dump
// that ctx ends leaves what it did not write dirty, for the dump at close.
func (p *Persistent) startDump(ctx context.Context) (wait func()) {
	// The rule, with its defaults (PersistentConfig.validate).
	every, share := p.cfg.dumpEvery, p.cfg.dumpShare
	if !p.cfg.rowDump {
		// The index keeps the log of its lists, and writes checkpoints in the
		// background instead (persistent_edgelog.go).
		return p.startCheckpoints(ctx)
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
		// insertedAt is the count of inserts of the index (growStats.Inserted,
		// since it opened or was built) at the last dump: 0 for an index this
		// loop has not seen yet, so that every insert since it opened counts,
		// those before the first look too.
		last, insertedAt := time.Now(), 0
		var seen *growIndex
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
				if g != seen {
					seen, insertedAt = g, 0
				}
				due = g.mem.dirtyN.Load() > 0 && (time.Since(last) >= every ||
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

// dumpsLists tells whether the index dumps its lists: the one it is, or,
// with no base yet, the one its config builds (buildBase): in memory, laid
// out by posting, where it does not heal by blocks and keeps its codes in
// memory.
func (p *Persistent) dumpsLists() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.g != nil {
		return p.dumpable() != nil
	}
	return !p.closed && !p.cfg.rowEdges && !p.cfg.listEdges && p.cfg.blockHeal == nil && !p.cfg.memPages && !p.noCodes
}

// logDumpOn says, once the index is open, that it keeps its edges in memory
// and dumps them in the background, and by what rule: the percentage of its
// live vectors inserted since the last dump and the seconds since it, the one
// that comes first (PersistentConfig.DumpInsertsPercent and DumpSeconds). A
// rule that dumps only at close says seconds -1.
func (p *Persistent) logDumpOn() {
	if !p.dumpsLists() {
		return
	}
	if !p.cfg.rowDump {
		p.logger.WithFields(logrus.Fields{
			"action": "postingedge_edge_log",
			"class":  p.cfg.ClassName,
			"shard":  p.cfg.ShardName,
			"id":     p.cfg.ID,
		}).Info("the posting-edge index keeps its edges in memory, and logs every change to them, with a checkpoint " +
			"of the lists whenever the log since the last one is as long as it")
		return
	}
	seconds := -1.0
	if p.cfg.dumpEvery > 0 {
		seconds = p.cfg.dumpEvery.Seconds()
	}
	p.logger.WithFields(logrus.Fields{
		"action":          "postingedge_dump",
		"class":           p.cfg.ClassName,
		"shard":           p.cfg.ShardName,
		"id":              p.cfg.ID,
		"inserts_percent": 100 * p.cfg.dumpShare,
		"seconds":         seconds,
	}).Info("the posting-edge index keeps its edges in memory, and dumps the lists that changed to its store in " +
		"the background")
}
