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
	"runtime"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// memWeak is a weak pointer to every allocation an index in memory laid out
// by posting keeps of its lists: the memEdges, its places, and every block
// with its doc ids, scan codes, degrees, edges and distances. A weak pointer
// does not keep what it points at: once nothing else does, a collection
// frees it, and the pointer reads nil.
type memWeak struct {
	held map[string][]func() bool
}

func weakHeld[T any](ptr *T) func() bool {
	w := weak.Make(ptr)
	return func() bool { return w.Value() != nil }
}

// weakOfMem takes memWeak of the fixture's index.
func (f *persistentFixture) weakOfMem(t *testing.T) *memWeak {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	m := f.index.g.mem
	require.NotNil(t, m)
	require.True(t, m.byPosting)
	w := &memWeak{held: map[string][]func() bool{}}
	add := func(name string, held func() bool) { w.held[name] = append(w.held[name], held) }
	add("memEdges", weakHeld(m))
	add("place", weakHeld(&m.place[0]))
	for _, b := range m.blocks {
		if b == nil || len(b.docIDs) == 0 {
			continue
		}
		add("blocks", weakHeld(b))
		add("docIDs", weakHeld(&b.docIDs[0]))
		add("codes", weakHeld(&b.codes[0]))
		add("deg", weakHeld(&b.deg[0]))
		add("edges", weakHeld(&b.edges[0]))
		add("dists", weakHeld(&b.dists[0]))
	}
	require.NotEmpty(t, w.held["blocks"])
	return w
}

// alive counts, after two collections, what memWeak points at that is still
// held.
func (w *memWeak) alive() map[string]int {
	runtime.GC()
	runtime.GC()
	out := map[string]int{}
	for name, helds := range w.held {
		for _, held := range helds {
			if held() {
				out[name]++
			}
		}
	}
	return out
}

// The switch to rows lets go of everything the index kept of its lists in
// memory: after it, and two collections, no block, no scan code, no list and
// no place is held. The index had searched (the rounds of its searches view
// the blocks) and inserted (the plans of its inserts) before.
func TestPersistentSwitchLetsTheBlocksGo(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 300
	f := dumpFixture(t, total, nil)
	f.add(t, 0, total)
	f.answersWithDists(t, 10)
	w := f.weakOfMem(t)
	f.switched(t)
	require.Empty(t, w.alive(), "held after the switch and two collections")
}

// The same, with searches that never stop, through the switch and after it:
// the rounds of the searches go back to their pool and come out of it again,
// so the pool is never empty when a collection comes, and what a round of
// before the switch kept of a block is kept with it.
func TestPersistentSwitchLetsTheBlocksGoUnderSearches(t *testing.T) {
	t.Parallel()
	ctx := concurrentCtx()
	const total = persistentBase + 600
	f := dumpFixture(t, total, nil)
	f.add(t, 0, total)
	var stop atomic.Bool
	searched := make(chan error, 4)
	for c := range 4 {
		enterrors.GoWrapper(func() {
			for i := c; !stop.Load(); i++ {
				if _, _, err := f.index.SearchByVector(ctx, f.queries[i%len(f.queries)], 10, nil); err != nil {
					searched <- err
					return
				}
			}
			searched <- nil
		}, testLogger())
	}
	time.Sleep(200 * time.Millisecond)
	w := f.weakOfMem(t)
	f.switched(t)
	time.Sleep(200 * time.Millisecond)
	held := w.alive()
	stop.Store(true)
	for range 4 {
		require.NoError(t, <-searched)
	}
	require.Empty(t, held, "held after the switch and two collections, with searches going on")
}

// The other places an index lets its lists in memory go: closed, and closed
// and opened again (the open reads the dump into new blocks), nothing of the
// index of before is held once nothing names it.
func TestPersistentCloseLetsTheBlocksGo(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 300
	for _, reopen := range []bool{false, true} {
		f := dumpFixture(t, total, nil)
		f.add(t, 0, total)
		f.answersWithDists(t, 10)
		w := f.weakOfMem(t)
		if reopen {
			f.restart(t)
			f.answersWithDists(t, 10)
		} else {
			f.close(t)
		}
		require.Empty(t, w.alive(), "held after the close (reopened: %t) and two collections", reopen)
	}
}
