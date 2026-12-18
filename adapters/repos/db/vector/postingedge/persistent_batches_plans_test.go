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
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// planModes are the ways an insert of the tests of the plans of a batch comes
// in: by a search with no codes in memory, by a search with the codes in
// memory, and without a search, healed by blocks afterwards.
var planModes = []struct {
	name      string
	cacheMode string
	heal      bool
}{
	{name: "searched, no codes in memory", cacheMode: ent.CacheModeNone},
	{name: "searched, codes in memory", cacheMode: ent.CacheModeRouting},
	{name: "healed by blocks", cacheMode: ent.CacheModeRouting, heal: true},
}

func newPlanFixture(t *testing.T, total int, cacheMode string, heal bool) *persistentFixture {
	t.Helper()
	f := newPersistentFixtureMode(t, total, cacheMode, func(cfg *PersistentConfig) {
		if heal {
			cfg.blockHeal = &healConfig{brakeEvery: 2, workers: 2}
		} else {
			cfg.noBackground = true
		}
	})
	f.add(t, 0, persistentBase)
	_, healing := f.index.healStats()
	require.Equal(t, heal, healing)
	return f
}

// A batch gives its plans back once it is applied: when a batch of a caller is
// about to be applied, no entry of a batch applied before it holds a plan, and
// a plan given back holds nothing of what it read.
func TestPersistentBatchGivesItsPlansBackOnceApplied(t *testing.T) {
	t.Parallel()
	for _, mode := range planModes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			const windows = 6
			const total = persistentBase + windows*insertWindow
			f := newPlanFixture(t, total, mode.cacheMode, mode.heal)

			var applied []*batchEntry
			var batches int
			var held []uint64
			plans := map[*growPlan]bool{}
			b := &f.index.batches
			b.mu.Lock()
			b.onApply = func(batch []*batchEntry) {
				// Under batches.mu, which the applier of a batch takes once it
				// has given its plans back.
				for _, e := range applied {
					if e.plan != nil {
						held = append(held, e.id)
					}
				}
				for _, e := range batch {
					assert.True(t, e.plan != nil, "doc %d comes to its batch with its plan", e.id)
					plans[e.plan] = true
				}
				applied = append(applied, batch...)
				batches++
			}
			b.mu.Unlock()

			require.NoError(t, f.index.AddBatch(persistentCtx(), sequentialIDs(total-persistentBase, persistentBase),
				f.vectors[persistentBase:total]))
			b.mu.Lock()
			defer b.mu.Unlock()
			require.Greater(t, batches, 1, "the caller's vectors went in several batches")
			assert.Empty(t, held, "doc ids whose plans were held after their batch was applied")
			var after []uint64
			for _, e := range applied {
				if e.plan != nil {
					after = append(after, e.id)
				}
			}
			assert.Empty(t, after, "doc ids whose plans were held after the call")
			// The caller applied every batch itself: what it gave back last of
			// every plan is in the pool, untouched since.
			for plan := range plans {
				assert.Empty(t, plan.captured, "the vectors a plan given back read")
				assert.Empty(t, plan.kept, "the edges a plan given back read")
				assert.Nil(t, plan.vector, "the vector of a plan given back")
			}
		})
	}
}

// The plans a caller takes are few: those of a window and of the batch being
// applied, used again, not one for every vector it adds. The inserts search,
// whose plans hold what the search read.
func TestPersistentBatchPlansAreUsedAgain(t *testing.T) {
	t.Parallel()
	const vectors = 1000
	// The pool drops what it holds at a collection, and under the race
	// detector a quarter of what it is given.
	bound := int64(vectors / 4)
	if raceDetectorEnabled {
		bound = vectors / 2
	}
	for _, mode := range planModes[:2] {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			const total = persistentBase + vectors
			f := newPlanFixture(t, total, mode.cacheMode, false)
			var made atomic.Int64
			f.index.plans.New = func() any {
				made.Add(1)
				return newGrowPlan()
			}
			require.NoError(t, f.index.AddBatch(persistentCtx(), sequentialIDs(vectors, persistentBase),
				f.vectors[persistentBase:total]))
			assert.Less(t, made.Load(), bound, "plans made for %d vectors", vectors)
		})
	}
}

// What the brake let in and did not arrive is given back however the vectors
// of the batch end: left out because another caller gave the doc id first, or
// failed with the writes of the batch.
func TestPersistentBatchGivesBackWhatTheBrakeLetInAndDidNotArrive(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// same has every caller give the same doc ids: the first applied
		// goes in, the others are left out.
		same bool
		// fail has the writes of the batch fail.
		fail bool
	}{
		{name: "left out", same: true},
		{name: "failed", fail: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const callers, each = 2, 2
			const total = brakeBase + callers*each
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
				cfg.BaseSize = brakeBase
				cfg.blockHeal = &healConfig{brakeEvery: 1, workers: 1}
			})
			f.add(t, 0, brakeBase)
			stats, on := f.index.healStats()
			require.True(t, on)
			require.GreaterOrEqual(t, stats.BrakeCap, callers*each, "room for every caller")

			if tt.fail {
				g := f.index.g
				readOnly, err := os.Open(filepath.Join(g.dir, growVectorsName(g.meta.VectorGen)))
				require.NoError(t, err)
				f.index.mu.Lock()
				require.NoError(t, g.vectors.Close())
				g.vectors = readOnly
				f.index.mu.Unlock()
			}

			// Every caller searches before any batch is applied: none of them
			// finds the doc ids of another placed when it is let in.
			var joined atomic.Int32
			all := make(chan struct{})
			b := &f.index.batches
			b.mu.Lock()
			b.size = 1000
			b.joined = func() {
				if joined.Add(1) == callers {
					close(all)
				}
				<-all
			}
			b.mu.Unlock()

			errs := make([]error, callers)
			var wg sync.WaitGroup
			for c := range callers {
				from := brakeBase + c*each
				if tt.same {
					from = brakeBase
				}
				wg.Add(1)
				enterrors.GoWrapper(func() {
					defer wg.Done()
					errs[c] = f.index.AddBatch(context.Background(), sequentialIDs(each, uint64(from)), f.vectors[from:from+each])
				}, testLogger())
			}
			returned := make(chan struct{})
			enterrors.GoWrapper(func() {
				wg.Wait()
				close(returned)
			}, testLogger())
			select {
			case <-returned:
			case <-time.After(batchTestPatience):
				require.FailNow(t, "the callers did not return")
			}
			for c, err := range errs {
				if tt.fail {
					assert.Error(t, err, "caller %d", c)
				} else {
					assert.NoError(t, err, "caller %d", c)
				}
			}
			b.mu.Lock()
			applied, largest := b.applied, b.largest
			b.mu.Unlock()
			require.Equal(t, 1, applied, "one batch")
			require.Equal(t, callers*each, largest, "with the plans of every caller")

			stats, _ = f.index.healStats()
			assert.Zero(t, stats.BrakeAdmitted, "let in, and neither arrived nor given back")
			if tt.fail {
				require.NoError(t, f.index.Shutdown(context.Background()))
				require.NoError(t, f.store.Shutdown(context.Background()))
				f.index, f.store = nil, nil
			}
		})
	}
}

// mapData is the identity of a map: two maps are the same if they share it.
func mapData[K comparable, V any](m map[K]V) unsafe.Pointer {
	return reflect.ValueOf(m).UnsafePointer()
}

// Once a batch is applied the index keeps nothing of its plans: what an insert
// keeps while it is applied is the index's own again, and not the buffers of a
// plan the next search may fill.
func TestPersistentIndexKeepsNothingOfAppliedPlans(t *testing.T) {
	t.Parallel()
	for _, mode := range planModes[:2] {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			const total = persistentBase + 3*insertWindow
			f := newPlanFixture(t, total, mode.cacheMode, false)
			planMaps := map[unsafe.Pointer]bool{}
			b := &f.index.batches
			b.mu.Lock()
			b.onApply = func(batch []*batchEntry) {
				for _, e := range batch {
					planMaps[mapData(e.plan.captured)] = true
					planMaps[mapData(e.plan.keptAt)] = true
				}
			}
			b.mu.Unlock()
			require.NoError(t, f.index.AddBatch(persistentCtx(), sequentialIDs(total-persistentBase, persistentBase),
				f.vectors[persistentBase:total]))

			b.mu.Lock()
			require.NotEmpty(t, planMaps)
			b.mu.Unlock()
			p := f.index
			p.mu.RLock()
			defer p.mu.RUnlock()
			g := p.g
			assert.False(t, planMaps[mapData(g.captured)], "the index keeps the vectors a plan read")
			assert.False(t, planMaps[mapData(g.keptAt)], "the index keeps where a plan has the edges it read")
			assert.Equal(t, mapData(g.own.captured), mapData(g.captured))
			assert.Equal(t, mapData(g.own.keptAt), mapData(g.keptAt))
			assert.Equal(t, unsafe.SliceData(g.own.kept), unsafe.SliceData(g.kept))
		})
	}
}

// Several callers add at once next to searches, every plan going back to the
// pool as its batch is applied and taken again by the next search: run with
// -race.
func TestPersistentPlansUsedAgainNextToSearches(t *testing.T) {
	t.Parallel()
	for _, mode := range planModes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			const callers, size = 4, 10
			const total = persistentBase + 240
			f := newPlanFixture(t, total, mode.cacheMode, mode.heal)
			ctx := concurrentCtx()
			var searches atomic.Int64
			errs, watched := f.addConcurrently(ctx, persistentBase, total, callers, size, func(stop *atomic.Bool) error {
				for i := 0; !stop.Load(); i++ {
					if _, _, err := f.index.SearchByVector(ctx, f.queries[i%len(f.queries)], 10, nil, nil); err != nil {
						return err
					}
					searches.Add(1)
				}
				return nil
			})
			for _, err := range errs {
				require.NoError(t, err)
			}
			require.NoError(t, watched)
			assert.Positive(t, searches.Load())
			for id := range uint64(total) {
				require.True(t, f.index.ContainsDoc(id), "doc %d", id)
			}
			f.covered(t, "added next to searches")
		})
	}
}
