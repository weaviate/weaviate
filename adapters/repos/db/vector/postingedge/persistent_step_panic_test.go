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

	"github.com/stretchr/testify/require"
)

// A write of the index that panics, with whoever called it recovering the
// panic and going on with the index, as the goroutines of the background and
// whoever serves a request do. The step of the journal that ran stayed open:
// every write after it ran inside it, with no record written and nothing
// handed to a bucket ever again, and returned no error; and a flush or a
// shutdown wrote the meta the write that panicked left in memory over the one
// on disk, which then tells of writes that never reached it. The next write
// is refused instead and the index is stopped, a flush and a shutdown are
// refused and write nothing over what is on disk, and the index that opens
// from the files has every vector it had.
func TestPersistentAWriteThatPanics(t *testing.T) {
	t.Parallel()
	const (
		aWrite    = "write"
		aFlush    = "flush"
		aShutdown = "shutdown"
	)
	tests := []struct {
		name string
		// nested has the write that panics run in a step inside another.
		nested bool
		// next is what comes after the panic.
		next string
	}{
		{name: "the next write", next: aWrite},
		{name: "the next write, after a panic in a step inside another", nested: true, next: aWrite},
		{name: "the next flush", next: aFlush},
		{name: "the next flush, after a panic in a step inside another", nested: true, next: aFlush},
		{name: "the shutdown", next: aShutdown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total = persistentBase + 200
			const grown = persistentBase + 100
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) { cfg.noBackground = true })
			f.add(t, 0, grown)
			require.NoError(t, f.index.Flush())

			func() {
				defer func() { require.NotNil(t, recover(), "the write panicked") }()
				f.index.writeMu.Lock()
				defer f.index.writeMu.Unlock()
				f.index.mu.Lock()
				defer f.index.mu.Unlock()
				f.index.dirty = true
				g := f.index.g
				write := func() error {
					// What a write changes in memory before it dies: the
					// meta counts a vector no bucket was given.
					g.meta.Live++
					panic("a bug in a write")
				}
				if tt.nested {
					_ = g.step(func() error { return g.step(write) })
					return
				}
				_ = g.step(write)
			}()

			ids := sequentialIDs(20, grown)
			switch tt.next {
			case aFlush:
				require.ErrorContains(t, f.index.Flush(), "panicked", "the flush after the write that panicked")
			case aShutdown:
				require.ErrorContains(t, f.index.Shutdown(ctx), "panicked", "the shutdown after the write that panicked")
			}
			err := f.index.AddBatch(ctx, ids, f.vectors[grown:grown+20])
			if tt.next == aShutdown {
				require.Error(t, err, "a write to an index that is shut down")
			} else {
				require.ErrorContains(t, err, "panicked", "the write after the one that panicked")
				f.index.mu.RLock()
				stopped := f.index.usable()
				f.index.mu.RUnlock()
				require.Error(t, stopped, "the index is stopped")
				require.Error(t, f.index.AddBatch(ctx, ids, f.vectors[grown:grown+20]), "a write to an index that is stopped")
				require.NoError(t, f.index.Flush(), "the flush of an index that is stopped writes nothing")
			}

			c := f.crashed(t)
			c.covered(t, "opened from the files the index left")
			for id := range uint64(grown) {
				require.True(t, c.index.ContainsDoc(id), "doc %d, in before the write that panicked", id)
			}
			for _, id := range ids {
				require.False(t, c.index.ContainsDoc(id), "doc %d, whose write was refused", id)
			}
		})
	}
}

// The end of a step that panics, with whoever called recovering: the writes
// of the step are in memory, and its record is in the journal or not, with
// some of its writes handed to their buckets or none. The step was counted
// ended by then, so the index went on: the next flush emptied the journal,
// and with it the only place the writes that never reached a bucket were in,
// and wrote the meta that counts them. A panic at the end of a step stops the
// index as one in its write does: the flush is refused, the journal stays,
// and the index that opens from the files has the step whole if its record
// was written and nothing of it if not.
func TestPersistentAStepWhoseEndPanics(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// point is where the end of the step panics (growJournal.crash).
		point string
		// happened tells that the record of the step was written by then: the
		// step is one of the index's.
		happened bool
	}{
		{name: "before its record is written", point: "before its record"},
		{name: "after its record, with no write handed to a bucket", point: "after its record", happened: true},
		{name: "after its first write is handed to its bucket", point: "after a write", happened: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total = persistentBase + 200
			const grown = persistentBase + 100
			const deleted = uint64(persistentBase + 7)
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) { cfg.noBackground = true })
			f.add(t, 0, grown)
			require.NoError(t, f.index.Flush())

			fired := false
			f.index.g.journal.crash = func(point string, written int) {
				if point == tt.point && !fired {
					fired = true
					panic("a bug at the end of a write")
				}
			}
			func() {
				defer func() { require.NotNil(t, recover(), "the delete panicked") }()
				_ = f.index.Delete(deleted)
			}()
			require.True(t, fired, "the end of the step reached the point")
			f.index.g.journal.crash = nil

			// The delete that panicked stopped the index, as a write that
			// fails does: the flush writes nothing, which the index opened
			// from the files it left shows below.
			f.index.mu.RLock()
			afterPanic := f.index.usable()
			f.index.mu.RUnlock()
			require.ErrorContains(t, afterPanic, "panicked", "the index after the write that panicked")
			require.NoError(t, f.index.Flush(), "the flush after the write that panicked")
			ids := sequentialIDs(20, grown)
			err := f.index.AddBatch(ctx, ids, f.vectors[grown:grown+20])
			require.ErrorContains(t, err, "panicked", "the write after the one that panicked")
			f.index.mu.RLock()
			stopped := f.index.usable()
			f.index.mu.RUnlock()
			require.Error(t, stopped, "the index is stopped")

			c := f.crashed(t)
			c.covered(t, "opened from the files the index left")
			for id := range uint64(grown) {
				held := id != deleted || !tt.happened
				require.Equal(t, held, c.index.ContainsDoc(id), "doc %d", id)
			}
			for _, id := range ids {
				require.False(t, c.index.ContainsDoc(id), "doc %d, whose write was refused", id)
			}
		})
	}
}
