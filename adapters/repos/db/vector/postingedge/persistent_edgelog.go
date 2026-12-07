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

// The checkpoints of the log of the lists of an index in memory laid out by
// posting (grow_edgelog.go): in the background, when the log since the last
// one is as long as it, and when a test asks for one. The log itself is
// written by whoever writes to the index, with its steps.

// checkpointRetry is how long whoever writes the checkpoints in the
// background waits after one that failed.
const checkpointRetry = 30 * time.Second

// edgeLogCounts returns what the index wrote to the log of its lists and to
// its checkpoints since it opened, where the log stands, and whether it keeps
// one.
func (p *Persistent) edgeLogCounts() (growEdgeLogStats, growEdgeLogMeta, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	g := p.g
	if g == nil || g.elog == nil {
		return growEdgeLogStats{}, growEdgeLogMeta{}, false
	}
	return g.elog.stats, g.meta.EdgeLog, true
}

// checkpointOf writes a checkpoint of the lists of g, as long as g is the
// index and keeps its log: it holds the index for reading to read a few
// postings at a time, and for writing, with nobody else writing, to start and
// to end. A step of the journal that fails there stops the index, as one of
// an insert does.
func (p *Persistent) checkpointOf(ctx context.Context, g *growIndex) error {
	g.ckptMu.Lock()
	defer g.ckptMu.Unlock()
	logged := func() error {
		if p.dumpable() != g || g.elog == nil {
			return errDumpStopped
		}
		return nil
	}
	shared := func(fn func() error) error {
		p.mu.RLock()
		defer p.mu.RUnlock()
		if err := logged(); err != nil {
			return err
		}
		return fn()
	}
	exclusive := func(fn func() error) error {
		p.writeMu.Lock()
		defer p.writeMu.Unlock()
		p.mu.Lock()
		defer p.mu.Unlock()
		if err := logged(); err != nil {
			return err
		}
		// What it writes is flushed with the rest.
		p.dirty = true
		err := fn()
		var step edgeLogStepError
		if errors.As(err, &step) && p.failed == nil {
			p.failed = err
		}
		return err
	}
	// quiet keeps out whoever writes to the index, a flush included, and does
	// not hold the index: the searches go on while what it runs syncs.
	quiet := func(fn func() error) error {
		p.writeMu.Lock()
		defer p.writeMu.Unlock()
		p.mu.RLock()
		err := logged()
		p.mu.RUnlock()
		if err != nil {
			return err
		}
		return fn()
	}
	var l *edgeLog
	if err := shared(func() error {
		l = g.elog
		return nil
	}); err != nil {
		return err
	}
	return g.checkpoint(ctx, l, shared, exclusive, quiet, g.elogHold)
}

// checkpointNow writes a checkpoint of the lists of the index now. An index
// that keeps no log of them has none to write.
func (p *Persistent) checkpointNow(ctx context.Context) error {
	p.mu.RLock()
	g := p.dumpable()
	logged := g != nil && g.elog != nil
	p.mu.RUnlock()
	if !logged {
		return errors.New("the index keeps no log of its lists")
	}
	return p.checkpointOf(ctx, g)
}

// startCheckpoints starts the goroutine that writes the checkpoints of the
// lists in the background, which ends when ctx does, and returns what waits
// for it to have ended: every dumpCheckEvery it writes one if the log since
// the last is as long as it (growIndex.elogDue). A checkpoint that ctx ends
// leaves nothing behind: the log holds everything it would have.
func (p *Persistent) startCheckpoints(ctx context.Context) (wait func()) {
	done := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(done)
		every := dumpCheckEvery
		if p.cfg.edgeLogCheckEvery > 0 {
			every = p.cfg.edgeLogCheckEvery
		}
		tick := time.NewTicker(every)
		defer tick.Stop()
		var failedAt time.Time
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			if !failedAt.IsZero() && time.Since(failedAt) < checkpointRetry {
				continue
			}
			p.mu.RLock()
			g := p.dumpable()
			due := g != nil && g.elogDue()
			p.mu.RUnlock()
			if !due {
				continue
			}
			failedAt = time.Time{}
			if err := p.checkpointOf(ctx, g); err != nil && ctx.Err() == nil && !errors.Is(err, errDumpStopped) {
				failedAt = time.Now()
				p.logger.WithFields(logrus.Fields{
					"action": "postingedge_edge_log",
					"id":     p.cfg.ID,
				}).Errorf("a checkpoint of the lists in the background stopped before it ended: %v", err)
			}
		}
	}, p.logger)
	return func() { <-done }
}
