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
)

// farStep is how many postings the pass that makes the list of far vectors
// again reads between two looks at whether anybody waits to write.
const farStep = 64

// farOn tells whether the list of far vectors is being made again: the
// index opened with no file of it that it could trust, after a restore or a
// crash, or because it had none.
func (p *Persistent) farOn() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.farRebuilding()
}

// rebuildFar makes the list of far vectors again (growIndex.openFar), next to
// the searches and the writes, farStep postings at a time; its end, which
// takes in what the writes did meanwhile, keeps everybody else out. Until it
// ends the searches have no list: a far vector may not be found, and nothing
// else changes. If the index is shut down first, the one that opens next
// makes it again: its file is written by the first sync after the end.
func (p *Persistent) rebuildFar(ctx context.Context) error {
	_, err := p.rebuildFarSteps(ctx, -1, farStep)
	return err
}

// rebuildFarSteps takes at most steps steps of the pass, of postings
// postings each, all of them with a negative steps, and its end once the
// pass has read every posting. It tells whether the pass is over, by this
// caller or another, or none is on.
func (p *Persistent) rebuildFarSteps(ctx context.Context, steps, postings int) (bool, error) {
	p.farMu.Lock()
	defer p.farMu.Unlock()
	for taken := 0; steps < 0 || taken < steps; taken++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		on, read, err := p.farStepRead(postings)
		if !on {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if !read {
			continue
		}
		p.endFar()
		return true, nil
	}
	return false, nil
}

// farRebuilding tells whether the list of far vectors is being made again.
// The caller holds mu.
func (p *Persistent) farRebuilding() bool {
	return !p.closed && p.failed == nil && p.g != nil && p.g.far != nil && p.g.far.rebuild != nil
}

// farStepRead takes a step of the pass, which only reads the index: next to
// the searches. It tells whether the pass is on, and whether it has read
// every posting. What it reads is the list the pass ends with: one that
// panics part-way stops the index. The caller holds farMu.
func (p *Persistent) farStepRead(postings int) (on, read bool, err error) {
	defer p.stopOnPanicUnheld()
	p.mu.RLock()
	defer p.mu.RUnlock()
	if !p.farRebuilding() {
		return false, false, nil
	}
	p.at("a step of the far list")
	read, err = p.g.farRebuildStep(postings)
	return true, read, err
}

// endFar ends the pass, with everybody else kept out, the writes and the
// flush too: it marks the index for the next flush, which the writers' lock
// guards.
func (p *Persistent) endFar() {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	p.mu.Lock()
	defer p.unlockWrite()
	if p.farRebuilding() {
		p.at("the end of the far list")
		p.g.finishFarRebuild()
		// Its file goes to disk with the next flush.
		p.dirty = true
	}
}
