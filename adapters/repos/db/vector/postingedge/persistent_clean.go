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

	"github.com/sirupsen/logrus"
)

// The cleanup of the deleted vectors of the index a shard opens
// (grow_clean.go): once enough vectors are marked deleted, a pass takes out
// those that are marked when it starts.
//
// A pass goes a step at a time: it reads the lists of the vectors that leave
// as a search reads, and then writes one posting at a time with nobody else
// in. It is one writer with the inserts and the deletes, and it goes in line
// with them, as the refresh of the edges does (persistent_refresh.go): while
// a pass is on, every insert and every delete takes it a step further, so
// that it ends however the writes come. What runs in the background takes
// the turns nobody else wants, and ends the pass when the writes stop.

// cleanGatherStep is how many rows of edges a pass over the deleted vectors
// reads in a step, while it only reads.
const cleanGatherStep = 16

// mergeUnder is the size under which a posting joins its nearest one after a
// cleanup, for a split threshold: 177 members for the 360 of the default,
// three quarters of the mean posting, as the experiments merged (v6.1).
func mergeUnder(threshold int) int {
	return threshold * 177 / DefaultSplitThreshold
}

// cleanStep takes the pass that is on a step further, starting one if it is
// due, or if force is set and a vector is marked, and tells whether a pass is
// still on. The caller holds writeMu and healWrites (lockWrites): it is the
// one writer. A write that fails halfway stops the index, as that of an
// insert does.
func (p *Persistent) cleanStep(ctx context.Context, force bool) (on bool, err error) {
	g := p.g
	if g == nil {
		return false, nil
	}
	pass, gathered, done, err := p.cleanRead(ctx, g, force)
	switch {
	case pass == nil:
		// None is on, or the one that is due did not start.
		return false, err
	case gathered && err != nil:
		return true, err
	case !gathered:
		if done, err = p.cleanWrite(ctx, pass); err != nil {
			return false, err
		}
	}
	if !done {
		return true, nil
	}
	p.cleaning = nil
	p.cleanActive.Store(false)
	p.watch.poke()
	p.cleans.Add(1)
	removed, live := p.cleanedCounts(g)
	p.logger.WithFields(logrus.Fields{
		"action":  "postingedge_clean",
		"id":      p.cfg.ID,
		"removed": removed,
		"vectors": live,
	}).Info("took the deleted vectors out of the index")
	return false, nil
}

// cleanRead starts the pass over the deleted vectors if it is due, and, if
// the pass gathers what it writes, takes a step of it, which only reads:
// next to the searches. It tells the pass that is on, nil for none, and
// whether it gathered. What a step gathers is what the pass writes after
// it: one that panics part-way stops the index. The caller holds writeMu.
func (p *Persistent) cleanRead(ctx context.Context, g *growIndex, force bool,
) (pass *growClean, gathered, done bool, err error) {
	defer p.stopOnPanic()
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || p.failed != nil {
		return nil, false, false, nil
	}
	if p.cleaning == nil {
		if !g.cleanDue() && (!force || g.deletedCount == 0 || !g.consolidated()) {
			return nil, false, false, nil
		}
		if p.cleaning, err = g.beginClean(mergeUnder(g.meta.Threshold), g.meta.Threshold); err != nil {
			return nil, false, false, err
		}
		p.cleanActive.Store(true)
	}
	pass = p.cleaning
	if !pass.gathers() {
		return pass, false, false, nil
	}
	p.at("a step of the cleanup that reads")
	done, err = pass.step(ctx, cleanGatherStep)
	return pass, true, done, err
}

// cleanWrite takes a step of the pass that writes: one posting, with nobody
// else in. The caller holds writeMu.
func (p *Persistent) cleanWrite(ctx context.Context, pass *growClean) (done bool, err error) {
	p.mu.Lock()
	defer p.unlockWrite()
	p.at("a step of the cleanup that writes")
	// What it writes of a posting is not left halfway because whoever asked
	// stopped waiting.
	done, err = pass.step(context.WithoutCancel(ctx), 1)
	if err != nil {
		p.failed = err
	}
	p.dirty = true
	return done, err
}

// cleanedCounts tells how many vectors the passes took out, and how many the
// index holds.
func (p *Persistent) cleanedCounts(g *growIndex) (removed, live int) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return g.cleaned.Removed, g.meta.Live
}

// cleanInLine has a write pay its share of the pass that is on: the given
// number of steps. The caller holds writeMu and healWrites.
func (p *Persistent) cleanInLine(ctx context.Context, steps int) error {
	if p.cfg.noMaintenance {
		return nil
	}
	for range steps {
		if p.g == nil || p.cleaning == nil && !p.g.cleanDue() {
			return nil
		}
		if _, err := p.cleanStep(ctx, false); err != nil {
			return err
		}
	}
	return nil
}

// cleanOn tells whether a pass over the deleted vectors is on or due.
func (p *Persistent) cleanOn() bool {
	p.lockWrites()
	defer p.unlockWrites()
	p.mu.RLock()
	defer p.mu.RUnlock()
	return !p.closed && p.failed == nil && p.g != nil && (p.cleaning != nil || p.g.cleanDue())
}

// cleanPasses takes the pass that is on to its end, and the ones that follow
// while one is due, or, with force, while a vector is marked: a step at a
// time, letting whoever else writes in between. If it is told to stop it
// stops between two steps, where what there is is an index, and whoever comes
// next goes on from there.
func (p *Persistent) cleanPasses(ctx context.Context, force bool) error {
	for steps := 0; ; steps++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		on, err := p.cleanStepAlone(ctx, force)
		if err != nil {
			return err
		}
		if !on {
			// A pass ended, or there is none to start.
			again := p.cleanOn()
			if force && !again {
				again = p.anyMarked()
			}
			if !again {
				break
			}
		}
		// Nobody flushes after what the index writes by itself, as a shard
		// does after a request: the pass hands its writes to the system as
		// it goes.
		if steps%maintenanceFlushEvery == maintenanceFlushEvery-1 {
			if err := p.Flush(); err != nil {
				return err
			}
		}
	}
	return p.Flush()
}

// cleanStepAlone is cleanStep for whoever does not hold writeMu.
func (p *Persistent) cleanStepAlone(ctx context.Context, force bool) (bool, error) {
	p.lockWrites()
	defer p.unlockWrites()
	return p.cleanStep(ctx, force)
}

// anyMarked tells whether a vector is marked deleted in an index whose edges
// are rows, which a pass takes out.
func (p *Persistent) anyMarked() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return !p.closed && p.failed == nil && p.g != nil && p.g.consolidated() && p.g.deletedCount > 0
}

// clean takes out of the index every vector that is marked deleted, however
// few they are: what the tests and the experiments call. With an index whose
// edges are a value per list, which is not cleaned, it says so.
func (p *Persistent) clean(ctx context.Context) error {
	g, unsupported := p.cleanUnsupported()
	if unsupported {
		_, err := g.beginClean(0, 0)
		return err
	}
	return p.cleanPasses(ctx, true)
}

// cleanUnsupported tells whether the index has vectors marked deleted and
// edges that are a value per list, which no pass takes out.
func (p *Persistent) cleanUnsupported() (*growIndex, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	g := p.g
	return g, !p.closed && p.failed == nil && g != nil && !g.consolidated() && g.deletedCount > 0
}
