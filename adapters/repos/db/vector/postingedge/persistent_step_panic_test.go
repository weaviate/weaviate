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
// handed to a bucket ever again, and returned no error. The next write is
// refused instead, the index is stopped, a flush writes nothing over what is
// on disk, and the index that opens from the files has every vector it had.
func TestPersistentAWriteThatPanics(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		mem  bool
	}{
		{name: "in rows"},
		{name: "in memory, with the log of its lists", mem: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total = persistentBase + 200
			const grown = persistentBase + 100
			var f *persistentFixture
			if tt.mem {
				f = edgeLogFixture(t, total, nil)
			} else {
				f = newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) { cfg.noBackground = true })
			}
			f.add(t, 0, grown)
			require.NoError(t, f.index.Flush())

			func() {
				defer func() { require.NotNil(t, recover(), "the write panicked") }()
				f.index.writeMu.Lock()
				defer f.index.writeMu.Unlock()
				f.index.mu.Lock()
				defer f.index.mu.Unlock()
				f.index.dirty = true
				_ = f.index.g.step(func() error { panic("a bug in a write") })
			}()

			ids := sequentialIDs(20, grown)
			err := f.index.AddBatch(ctx, ids, f.vectors[grown:grown+20])
			require.ErrorContains(t, err, "panicked", "the write after the one that panicked")
			f.index.mu.RLock()
			stopped := f.index.usable()
			f.index.mu.RUnlock()
			require.Error(t, stopped, "the index is stopped")
			require.Error(t, f.index.AddBatch(ctx, ids, f.vectors[grown:grown+20]), "a write to an index that is stopped")

			c := f.crashed(t)
			c.covered(t, "opened from the files the index left")
			for id := range uint64(grown) {
				require.True(t, c.index.ContainsDoc(id), "doc %d, in before the write that panicked", id)
			}
			if tt.mem {
				_, load, _ := c.dumpState(t)
				require.Zero(t, load.Repaired, "vectors repaired with the search of the insert")
			}
		})
	}
}
