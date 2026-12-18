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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// readerWait is how long a reader of a posting started while a write holds
// it is given to reach its lock before the write goes on.
const readerWait = 200 * time.Millisecond

// panicOnceAlone has the journal of the index panic the first time a step
// that holds the index to itself, not one next to the searches, reaches the
// point, and tells with fired that it did.
func panicOnceAlone(f *persistentFixture, at string) (fired chan struct{}) {
	fired = make(chan struct{})
	g := f.index.g
	g.journal.crash = func(point string, written int) {
		if point != at || g.sharedWrite() {
			return
		}
		select {
		case <-fired:
		default:
			close(fired)
			panic("a bug in a write of the index")
		}
	}
	return fired
}

// writeThatPanics runs a write that panics in a goroutine that recovers its
// panics, as those of a node do, and waits for it to end.
func writeThatPanics(t *testing.T, f *persistentFixture, fired chan struct{}, write func()) {
	t.Helper()
	gone := make(chan struct{})
	recovering(func() {
		defer close(gone)
		write()
	})
	select {
	case <-gone:
	case <-time.After(panicWait):
		f.index = nil
		t.Fatal("the write that panics never ends")
	}
	select {
	case <-fired:
	default:
		t.Fatal("the write did not reach the point where it panics")
	}
}

// readerSawItStopped waits for the reader of a posting that waited for a write
// that panicked, and checks that it found the index stopped, before it read
// anything of the posting: what it would read is what the panic left.
func readerSawItStopped(t *testing.T, reader chan error, p uint32) {
	t.Helper()
	require.NotNil(t, reader, "a reader of posting %d started while the write held it", p)
	select {
	case err := <-reader:
		// Stopped, and not by what it read: it read nothing.
		require.ErrorContains(t, err, "posting-edge index stopped", "the reader of posting %d, which waited for "+
			"the write that panicked, read what it left half written", p)
	case <-time.After(panicWait):
		t.Fatalf("the reader of posting %d never ended", p)
	}
}

// An insert of a batch that writes next to the searches and panics with its
// posting half written, in a goroutine that recovers its panics: the index
// stops before the posting is let go, as after a write that fails halfway
// (breakOff). A reader that waited for the posting finds it stopped, and so
// does a search of the vector of the insert. It let the posting go first,
// and stopped the index after: the reader read the posting as the panic left
// it, its members one fewer than the index counted, and the search ran on it.
func TestPersistentASharedInsertThatPanicsBreaksOffItsPosting(t *testing.T) {
	t.Parallel()
	f := healedBase(t)
	batch := f.plannedFor(t, []uint64{sharedBase}, f.vectors[sharedBase:sharedBase+1])
	p := uint32(batch[0].plan.entry[0])
	var reader, search chan error
	f.index.batches.onWrite = func(*growPlan) {
		reader = inBackground(func() error {
			_, err := f.readMembersOf(p)
			return err
		})
		search = inBackground(func() error {
			_, _, err := f.index.SearchByVector(persistentCtx(), f.vectors[sharedBase], 10, nil, nil)
			return err
		})
		time.Sleep(readerWait)
	}
	fired := panicOnce(f, "after its record")
	writeThatPanics(t, f, fired, func() { f.index.applyBatch(persistentCtx(), batch) })
	readerSawItStopped(t, reader, p)
	readerSawItStopped(t, search, p)
	_, _, err := f.index.SearchByVector(persistentCtx(), f.queries[0], 10, nil, nil)
	require.Error(t, err, "a search after the insert that panicked")
}

// The apply of a block of the healing that panics with its postings half
// written, in a goroutine that recovers its panics, as the workers do: the
// index stops before the postings are let go, and stays stopped, as after an
// apply that fails. A reader that waited for a posting of the block finds it
// stopped, and so does a search after it. The apply let the postings go and
// left the index open: the reader read what the panic left, and so did every
// search after it.
func TestPersistentAHealApplyThatPanicsStopsTheIndex(t *testing.T) {
	t.Parallel()
	const total = sharedBase + 100
	var armed atomic.Bool
	var reader chan error
	var held atomic.Uint32
	var f *persistentFixture
	heal := healConfig{form: healFormCentroids, blockPostings: 2, loose: true}
	heal.holdingPostings = func(posts []uint32) {
		if !armed.CompareAndSwap(true, false) {
			return
		}
		p := posts[0]
		held.Store(p)
		reader = inBackground(func() error {
			_, err := f.readMembersOf(p)
			return err
		})
		time.Sleep(readerWait)
	}
	f = newHealFixture(t, total, heal, func(cfg *PersistentConfig) { cfg.BaseSize = sharedBase })
	f.add(t, 0, sharedBase)
	f.healed(t, "the base")
	f.add(t, sharedBase, total)
	stats, on := f.index.healStats()
	require.True(t, on)
	require.Positive(t, stats.OpenPostings, "postings left to heal")

	fired := panicOnce(f, "after its record")
	armed.Store(true)
	writeThatPanics(t, f, fired, func() { _, _ = f.index.healStep(persistentCtx()) })
	readerSawItStopped(t, reader, held.Load())
	_, _, err := f.index.SearchByVector(persistentCtx(), f.queries[0], 10, nil, nil)
	require.Error(t, err, "a search after the apply that panicked")
	require.Error(t, f.index.AddBatch(persistentCtx(), []uint64{total - 1}, f.vectors[total-1:total]),
		"an insert after the apply that panicked")
}

// The hold of the index for writing a worker of the healing takes after its
// apply, for the rows past their budget (capHold), that panics, in a
// goroutine that recovers its panics: the index is let go, stopped. It took
// the index for writing and let it go at its end, with no defer: every
// search, insert, delete and the shutdown waited for ever.
func TestPersistentAHealHoldThatPanicsLetsGoOfTheIndex(t *testing.T) {
	t.Parallel()
	for _, tt := range afterAPanic {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const total = sharedBase + 140
			const grown = sharedBase + 100
			f := newHealFixture(t, total, healConfig{form: healFormCentroids, blockPostings: 2, loose: true},
				func(cfg *PersistentConfig) {
					cfg.BaseSize = sharedBase
					// Whatever an apply leaves waiting is past the budget.
					cfg.pendingBudget = 1
				})
			f.add(t, 0, grown)
			stats, on := f.index.healStats()
			require.True(t, on)
			require.Positive(t, stats.OpenPostings, "postings left to heal")

			fired := panicOnceAlone(f, "after its record")
			returnsAfterAPanic(t, f, fired, grown, func() {
				for range 20 {
					worked, err := f.index.healStep(persistentCtx())
					if err != nil || !worked {
						return
					}
				}
			}, tt.name, tt.then)
		})
	}
}
