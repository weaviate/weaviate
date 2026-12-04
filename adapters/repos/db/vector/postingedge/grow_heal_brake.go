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
	"sync"
	"time"
)

// The brake on the arrivals by backlog (bench-report.md of
// feat/posting-edge-index, "Sanado por bloques: el freno de las llegadas por
// atraso", and simTimeEnterable of the simulation): once the recent vectors
// reach B, a vector that comes waits until they are fewer. B is ceil(live
// postings / D), D = 32 by default, and changes as the splits and the merges
// change the postings.
//
// A vector is let in before its plan is made, and counts from then on: the
// backlog the brake reads is the recent vectors and those let in that have
// not arrived yet, so that callers that plan at once never take it past B
// between them. One let in that does not arrive, because it was left out or
// its write failed, is given back. Who waits, and how, is persistent_heal.go
// (Persistent.admitHeal).
//
// Its lock is taken last, under every lock of the index, and nothing is
// taken while it is held.

// healBrake is the count the brake reads, and what it tells whoever waits.
type healBrake struct {
	mu sync.Mutex
	// every is D, and cap B.
	every, cap int
	// recent is the recent vectors, as many as the healing keeps, and
	// admitted those let in that have not arrived.
	recent, admitted int
	// stopped tells that the index is closing: nobody is let in any more.
	stopped bool
	// changed is closed, and made again, whenever the backlog may have room:
	// the recent vectors fell, a vector let in was given back, B grew, or the
	// index is closing.
	changed chan struct{}

	// past is how far past B the members the merges made recent again took
	// the backlog, while it has not fallen back: room nobody was let in for,
	// which a vector let in before them takes when it arrives.
	past int

	// What it counts: the callers that waited, how long in all, the blocks
	// crossed by callers that waited with no worker to wait for, the vectors
	// let in past B because nothing could heal, the most recent vectors at
	// once, the arrivals that left more recent vectors than B but for what the
	// merges brought, and the merges that took the backlog past B.
	waits  int64
	waited time.Duration
	// firstAdmit is when a vector was first let in, zero for never.
	firstAdmit time.Time
	helped     int64
	gaveWay    int64
	mostSeen   int
	over       int64
	mergesPast int64
}

// newHealBrake returns the brake of an index with the given live postings and
// recent vectors, with D = every.
func newHealBrake(every, live, recent int) *healBrake {
	b := &healBrake{every: every, recent: recent, mostSeen: recent, changed: make(chan struct{})}
	b.cap = healBrakeCap(live, every)
	return b
}

// healBrakeCap is B: ceil(live postings / D), and one at least.
func healBrakeCap(live, every int) int {
	return max((live+every-1)/every, 1)
}

// signal tells whoever waits that the backlog may have room. The caller holds
// mu.
func (b *healBrake) signal() {
	close(b.changed)
	b.changed = make(chan struct{})
}

// fall has what the merges took past B follow the backlog down: it is never
// more than what the backlog is past B now. The caller holds mu.
func (b *healBrake) fall() {
	b.past = min(b.past, max(b.recent+b.admitted-b.cap, 0))
}

// take lets in up to n vectors, as many as the backlog has room for, and
// tells how many. With none it returns what is closed once there may be room,
// and whether the index is closing.
func (b *healBrake) take(n int) (taken int, changed <-chan struct{}, stopped bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stopped {
		return 0, nil, true
	}
	room := b.cap - b.recent - b.admitted
	if room <= 0 {
		return 0, b.changed, false
	}
	taken = min(n, room)
	b.admitted += taken
	if b.firstAdmit.IsZero() {
		b.firstAdmit = time.Now()
	}
	return taken, nil, false
}

// force lets in n vectors whatever the backlog: nothing can heal it, and
// waiting would be for ever.
func (b *healBrake) force(n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.admitted += n
	b.gaveWay += int64(n)
}

// letIn tells how many vectors were let in that have not arrived.
func (b *healBrake) letIn() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.admitted
}

// release gives back n vectors that were let in and did not arrive.
func (b *healBrake) release(n int) {
	if n <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.admitted = max(b.admitted-n, 0)
	b.fall()
	b.signal()
}

// arrived notes that a vector arrived and is recent, with the recent vectors
// now: one let in (admitted) arrives out of what was let in. One that leaves
// more recent vectors than B, and than what the merges took past it, is
// counted: one let in before a merge arrives with the room it was let in for.
func (b *healBrake) arrived(admitted bool, recent int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if admitted {
		b.admitted = max(b.admitted-1, 0)
	}
	b.recent = recent
	b.mostSeen = max(b.mostSeen, recent)
	if recent > b.cap+b.past {
		b.over++
	}
	b.fall()
}

// requeued notes the recent vectors now, once a merge made some recent again
// (growHeal.merged). The cleanup that merges never waits for the brake: it
// holds the locks the workers, and the callers that help, need to heal the
// backlog (the user's order of 3 December). So they count in the backlog at
// once, past B if they are more than its room, and nobody is let in until it
// is under B again; the merge is counted if it took the backlog past B.
func (b *healBrake) requeued(recent int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.recent = recent
	b.mostSeen = max(b.mostSeen, recent)
	if over := b.recent + b.admitted - b.cap; over > 0 {
		b.mergesPast++
		b.past = max(b.past, over)
	}
}

// healed notes the recent vectors now, once some became old.
func (b *healBrake) healed(recent int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	fell := recent < b.recent
	b.recent = recent
	b.fall()
	if fell {
		b.signal()
	}
}

// postings notes the live postings now: B follows them.
func (b *healBrake) postings(live int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	was := b.cap
	b.cap = healBrakeCap(live, b.every)
	b.fall()
	if b.cap > was {
		b.signal()
	}
}

// stop lets nobody in any more, and wakes whoever waits.
func (b *healBrake) stop() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.stopped {
		b.stopped = true
		b.signal()
	}
}

// waitedFor counts a caller that waited, for so long.
func (b *healBrake) waitedFor(d time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.waits++
	b.waited += d
}

// helpedWith counts blocks a caller that waited crossed itself.
func (b *healBrake) helpedWith(blocks int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.helped += int64(blocks)
}

// healBrakeStats is what the brake tells of itself.
type healBrakeStats struct {
	cap, recent, admitted, mostSeen          int
	waits, helped, gaveWay, over, mergesPast int64
	waited                                   time.Duration
	firstAdmit                               time.Time
}

// snapshot returns what the brake counts.
func (b *healBrake) snapshot() healBrakeStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return healBrakeStats{
		cap: b.cap, recent: b.recent, admitted: b.admitted, mostSeen: b.mostSeen,
		waits: b.waits, helped: b.helped, gaveWay: b.gaveWay, over: b.over, mergesPast: b.mergesPast, waited: b.waited,
		firstAdmit: b.firstAdmit,
	}
}
