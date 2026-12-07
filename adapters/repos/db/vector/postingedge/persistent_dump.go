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

// dumpsLists tells whether the index keeps its lists in memory and writes
// them to disk on its own, by the log of its lists with its checkpoints or by
// a dump to its rows: the one it is, or, with no base yet, the one its config
// builds (buildBase): in memory, laid out by posting, where it does not heal
// by blocks and keeps its codes in memory.
func (p *Persistent) dumpsLists() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.g != nil {
		return p.dumpable() != nil
	}
	return !p.closed && !p.cfg.rowEdges && !p.cfg.listEdges && p.cfg.blockHeal == nil && !p.cfg.memPages && !p.noCodes
}

// logsLists tells whether the index keeps the log of its lists with
// checkpoints (grow_edgelog.go): the one it is, or, with no base yet, the one
// its config builds. An index that keeps it does not dump its lists to its
// rows in the background; only the tests ask for that dump (rowDump).
func (p *Persistent) logsLists() bool {
	if !p.dumpsLists() {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.g != nil {
		return p.g.elog != nil
	}
	return !p.cfg.rowDump
}

// The modes an index says it opens in (logModeOn).
const (
	// modeRAMBlocks is in memory laid out by posting, with the log of its
	// lists and its checkpoints: the default.
	modeRAMBlocks = "ram_blocks"
	// modeRAMPages is in memory in pages by doc id, which the healing by
	// blocks heals: no log and no dump.
	modeRAMPages = "ram_pages"
	// modeRows is the edges in rows on disk; modeRowsSwitched the same, from
	// an index in memory switched to rows (SwitchToRows).
	modeRows         = "rows"
	modeRowsSwitched = "rows_switched"
)

// QuerySources is the limit of sources of the queries of the index: the most
// members of a loaded posting whose edges a query follows, 0 for no limit.
// It is what the node set (POSTINGEDGE_QUERY_SOURCES), as the index took it.
func (p *Persistent) QuerySources() int {
	return max(p.cfg.querySources, 0)
}

// InsertSources is the limit of sources of the search of an insert of the
// index: the most members of a loaded posting whose edges it follows, 0 for
// no limit. It is what the node set (POSTINGEDGE_INSERT_SOURCES), or the
// default of the index, as the index took it.
func (p *Persistent) InsertSources() int {
	return max(p.cfg.insertSources, 0)
}

// mode is the mode of the index: the one it is, or, with no base yet, the one
// its config builds (buildBase).
func (p *Persistent) mode() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if g := p.g; g != nil {
		switch {
		case g.mem != nil && g.mem.byPosting:
			return modeRAMBlocks
		case g.mem != nil:
			return modeRAMPages
		case g.meta.Version == growFormatRowsDumped:
			return modeRowsSwitched
		}
		return modeRows
	}
	switch {
	case p.cfg.rowEdges || p.cfg.listEdges || p.noCodes:
		return modeRows
	case p.cfg.blockHeal != nil || p.cfg.memPages:
		return modeRAMPages
	}
	return modeRAMBlocks
}

// logModeOn says, once the index is open, in one line, the mode it opens in;
// whether it keeps the log of its lists with its checkpoints (edge_log);
// whether it dumps its lists to its rows in the background instead (dumps,
// which only the tests ask for) and by what rule (the percentage of its live
// vectors inserted since the last dump and the seconds since it, the one that
// comes first: PersistentConfig.DumpInsertsPercent and DumpSeconds; seconds
// -1 for a rule that dumps only at close); its efConstruction; and the most
// members of a loaded posting whose edges the search of an insert and that of
// a query follow (0: no limit, in either).
func (p *Persistent) logModeOn() {
	seconds := -1.0
	if p.cfg.dumpEvery > 0 {
		seconds = p.cfg.dumpEvery.Seconds()
	}
	mode := p.mode()
	logs := p.logsLists()
	dumps := p.dumpsLists() && !logs
	p.logger.WithFields(logrus.Fields{
		"action":          "postingedge_mode",
		"class":           p.cfg.ClassName,
		"shard":           p.cfg.ShardName,
		"id":              p.cfg.ID,
		"mode":            mode,
		"edge_log":        logs,
		"dumps":           dumps,
		"inserts_percent": 100 * p.cfg.dumpShare,
		"seconds":         seconds,
		"ef_construction": p.uc.EFConstruction,
		"insert_sources":  max(p.cfg.insertSources, 0),
		"query_sources":   max(p.cfg.querySources, 0),
		"block_heal":      p.cfg.blockHeal != nil,
	}).Infof("the posting-edge index opened in mode %s (log of its lists with checkpoints: %t, dumps its lists "+
		"to its rows: %t), efConstruction %d, insert sources %d, query sources %d (0: no limit, in either)", mode, logs,
		dumps, p.uc.EFConstruction, max(p.cfg.insertSources, 0), max(p.cfg.querySources, 0))
}
