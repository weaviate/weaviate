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
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// panicWait is how long what is asked of an index after a write of its that
// panicked is given to return.
const panicWait = 20 * time.Second

// afterAPanic is what is asked of an index after a write of its panicked in
// a goroutine that recovers its panics: each returns, with its own answer or
// with that the index is stopped.
var afterAPanic = []struct {
	name string
	// then is what is asked of the index; grown is how many vectors it had.
	then func(f *persistentFixture, grown int) error
}{
	{
		name: "a search",
		then: func(f *persistentFixture, grown int) error {
			// What it returns is its own, results or that the index is
			// stopped: it returns.
			_, _, _ = f.index.SearchByVector(persistentCtx(), f.queries[0], 10, nil, nil)
			return nil
		},
	},
	{
		name: "an insert",
		then: func(f *persistentFixture, grown int) error {
			err := f.index.AddBatch(persistentCtx(), sequentialIDs(20, uint64(grown+20)), f.vectors[grown+20:grown+40])
			if err == nil {
				return errors.New("the insert after the write that panicked was taken")
			}
			return nil
		},
	},
	{
		name: "a delete",
		then: func(f *persistentFixture, grown int) error {
			if err := f.index.Delete(uint64(persistentBase + 7)); err == nil {
				return errors.New("the delete after the write that panicked was taken")
			}
			return nil
		},
	},
	{
		name: "the shutdown",
		then: func(f *persistentFixture, grown int) error {
			// What it returns is its own: it returns.
			_ = f.index.Shutdown(persistentCtx())
			return nil
		},
	},
}

// panicOnce has the journal of the index panic the first time a step of its
// reaches the point, and tells with fired that it did.
func panicOnce(f *persistentFixture, at string) (fired chan struct{}) {
	fired = make(chan struct{})
	f.index.g.journal.crash = func(point string, written int) {
		if point != at {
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

// returnsAfterAPanic runs the write that panics in a goroutine that recovers
// its panics, as those of a node do (enterrors.GoWrapper), and then asks the
// index for what then does, which returns.
func returnsAfterAPanic(t *testing.T, f *persistentFixture, fired chan struct{}, grown int, write func(),
	what string, then func(f *persistentFixture, grown int) error,
) {
	t.Helper()
	gone := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(gone)
		write()
	}, testLogger())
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

	returned := make(chan error, 1)
	enterrors.GoWrapper(func() { returned <- then(f, grown) }, testLogger())
	select {
	case err := <-returned:
		require.NoError(t, err)
	case <-time.After(panicWait):
		// The index is taken for ever: closing it would wait too.
		f.index = nil
		t.Fatalf("%s after a write that panicked never returns: the index stays taken", what)
	}
}

// A write of a batch of inserts that panics, in a goroutine that recovers
// its panics, as those of a node do (enterrors.GoWrapper): whoever applies a
// batch takes the index for writing and lets it go at its end, with no defer,
// and the batches count one as being applied until it ends. The goroutine is
// gone, the index stays taken and the batch stays being applied: every
// search, every insert and the shutdown wait for ever. They return instead:
// the index is stopped, as after a write that fails, and says so.
func TestPersistentABatchWriteThatPanics(t *testing.T) {
	t.Parallel()
	for _, tt := range afterAPanic {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const total = persistentBase + 200
			const grown = persistentBase + 100
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) { cfg.noBackground = true })
			f.add(t, 0, grown)
			require.NoError(t, f.index.Flush())

			fired := panicOnce(f, "after a vector")
			returnsAfterAPanic(t, f, fired, grown, func() {
				_ = f.index.AddBatch(persistentCtx(), sequentialIDs(20, grown), f.vectors[grown:grown+20])
			}, tt.name, tt.then)
		})
	}
}

// A step of the pass over the deleted vectors that panics, in a goroutine
// that recovers its panics: the step that writes takes the index for writing
// and lets it go at its end, with no defer, and so does the pass with the
// lock of the writers around every step. The index stays taken, by both.
func TestPersistentACleanupStepThatPanics(t *testing.T) {
	t.Parallel()
	for _, tt := range afterAPanic {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const total = persistentBase + 200
			const grown = persistentBase + 100
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) { cfg.noMaintenance = true })
			f.add(t, 0, grown)
			for id := uint64(0); id < grown; id += 4 {
				if id != uint64(persistentBase+7) {
					require.NoError(t, f.index.Delete(id))
				}
			}
			require.NoError(t, f.index.Flush())

			fired := panicOnce(f, "after its record")
			returnsAfterAPanic(t, f, fired, grown, func() {
				_ = f.index.clean(persistentCtx())
			}, tt.name, tt.then)
		})
	}
}
