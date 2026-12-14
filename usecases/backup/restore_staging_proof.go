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

package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

const (
	// foreignAttemptFinishWait bounds how long a new attempt waits for an earlier attempt's coordinator to record it finished; its terminal status can be visible first.
	foreignAttemptFinishWait = 2 * time.Minute
	foreignAttemptFinishPoll = 2 * time.Second
)

// appliedIndexProver proves that every committed RAFT entry has applied locally; implemented by *cluster.Raft.
type appliedIndexProver interface {
	AppliedIndexBarrier(ctx context.Context) (uint64, error)
	WaitForUpdate(ctx context.Context, idx uint64) error
}

var errNoAppliedIndexProver = errors.New("no applied index prover configured")

// stagingProof proves foreign staging dead per dir: its attempt finished, then a barrier taken after that check.
type stagingProof struct {
	prover       appliedIndexProver
	backends     BackupBackendProvider // reads a foreign attempt's finished object; nil refuses a dir with a sidecar
	mu           sync.Mutex
	finished     map[string]struct{} // foreign attempts proven finished by their coordinator
	coordAttempt *coordinatorAttempt
	finishWait   time.Duration
	finishPoll   time.Duration
}

func newStagingProof(prover appliedIndexProver, backends BackupBackendProvider, coordAttempt *coordinatorAttempt) *stagingProof {
	return &stagingProof{
		prover: prover, backends: backends, coordAttempt: coordAttempt, finished: map[string]struct{}{},
		finishWait: foreignAttemptFinishWait, finishPoll: foreignAttemptFinishPoll,
	}
}

func (p *stagingProof) withFinishWait(wait, poll time.Duration) *stagingProof {
	p.finishWait, p.finishPoll = wait, poll
	return p
}

// proveAttemptFinished requires a foreign attempt with a sidecar to be finished by its own coordinator; without a sidecar only the barrier proof applies.
func (p *stagingProof) proveAttemptFinished(ctx context.Context, tempDir, marker string) error {
	if p == nil || !validAttemptID(marker) {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.finished[marker]; ok {
		return nil
	}
	sc, err := readAttemptSidecar(tempDir, marker)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read sidecar of restore attempt %q: %w", marker, err)
	}
	if reason := p.awaitAttemptFinished(ctx, tempDir, sc, marker); reason != "" {
		return fmt.Errorf("it belongs to backup %q: %s; remove the dir if that restore is no longer running", sc.BackupID, reason)
	}
	p.finished[marker] = struct{}{}
	return nil
}

// awaitAttemptFinished polls until the foreign attempt is finished, finishWait elapses or ctx ends; it returns the last reason it is not.
func (p *stagingProof) awaitAttemptFinished(ctx context.Context, tempDir string, sc attemptSidecar, marker string) string {
	if p.finishWait <= 0 {
		return attemptFinished(ctx, p.backends, tempDir, sc, marker, p.coordAttempt.get())
	}
	deadline := time.NewTimer(p.finishWait)
	defer deadline.Stop()
	poll := time.NewTicker(p.finishPoll)
	defer poll.Stop()
	for {
		reason := attemptFinished(ctx, p.backends, tempDir, sc, marker, p.coordAttempt.get())
		if reason == "" {
			return ""
		}
		select {
		case <-ctx.Done():
			return fmt.Sprintf("%s (%v)", reason, ctx.Err())
		case <-deadline.C:
			return fmt.Sprintf("%s after waiting %s", reason, p.finishWait)
		case <-poll.C:
		}
	}
}

// prove runs a fresh leader barrier and waits for the local apply; never cached and never under stagingMu.
func (p *stagingProof) prove(ctx context.Context) error {
	if p == nil || p.prover == nil {
		return errNoAppliedIndexProver
	}
	idx, err := p.prover.AppliedIndexBarrier(ctx)
	if err != nil {
		return fmt.Errorf("leader applied index barrier: %w", err)
	}
	if err := p.prover.WaitForUpdate(ctx, idx); err != nil {
		return fmt.Errorf("wait for local apply of index %d: %w", idx, err)
	}
	return nil
}
