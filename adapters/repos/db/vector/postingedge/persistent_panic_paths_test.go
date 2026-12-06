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
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	entcfg "github.com/weaviate/weaviate/entities/config"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// recovering runs f in a goroutine that recovers its panics, as the
// goroutines of a node do (enterrors.GoWrapper). A node can be told to let a
// panic reach the runtime instead (DISABLE_RECOVERY_ON_PANIC), and the
// integration tests of the CI run with that set: the goroutines of these
// tests recover theirs whatever the environment says, since what they check
// is what the index is like after somebody recovered.
func recovering(f func()) {
	enterrors.GoWrapper(func() {
		defer func() { _ = recover() }()
		f()
	}, testLogger())
}

// panicsReachTheRuntime tells that the goroutines of a node, those of the
// index among them, do not recover their panics here: one in the goroutine
// of the maintenance of the index ends the process, as the node asked.
func panicsReachTheRuntime() bool {
	return entcfg.Enabled(os.Getenv("DISABLE_RECOVERY_ON_PANIC"))
}

// panicPoint panics at the points it is armed with, as many times as it is
// told, and tells with fired that it did once.
type panicPoint struct {
	points atomic.Pointer[[]string]
	left   atomic.Int32
	fired  chan struct{}
	once   sync.Once
}

func newPanicPoint() *panicPoint {
	return &panicPoint{fired: make(chan struct{})}
}

func (h *panicPoint) arm(times int, points ...string) {
	h.left.Store(int32(times))
	h.points.Store(&points)
}

func (h *panicPoint) hook(point string) {
	if points := h.points.Load(); points == nil || !slices.Contains(*points, point) {
		return
	}
	if h.left.Add(-1) < 0 {
		return
	}
	h.once.Do(func() { close(h.fired) })
	panic("a bug at " + point)
}

func (h *panicPoint) baseHook(point string) error {
	h.hook(point)
	return nil
}

func (h *panicPoint) crash(point string, _ int) {
	h.hook(point)
}

// panicSite is a place where a panic leaves something of the index held.
type panicSite struct {
	name string
	// stops tells that what panics is a write of the index, left part-way:
	// the index stops, as after a write that fails halfway, and refuses what
	// it is asked after it. A panic in a read only lets go what it held: the
	// index goes on.
	stops bool
	// config changes the config of the index before it opens.
	config func(cfg *PersistentConfig, h *panicPoint)
	// setup brings the index to where the panic is and arms the point. It
	// tells the first doc id that the steps after the panic insert from.
	setup func(t *testing.T, f *persistentFixture, h *panicPoint) (next int)
	// write is what panics, run in a goroutine that recovers its panics, as
	// those of a node do. Nil for a panic in a goroutine of the index, which
	// setup set going.
	write func(f *persistentFixture, h *panicPoint)
	// times is how many times write runs and panics, once if 0.
	times int
	// background tells that the panic may be in a goroutine of the index
	// though write is given, whichever of the two gets there first.
	background bool
	// after checks what is particular to the site, before the index is shut
	// down.
	after func(t *testing.T, f *persistentFixture)
}

const (
	// panicTotal is how many vectors the fixtures of the panics have, and
	// panicGrown how many an index that has grown past its base holds.
	panicTotal = persistentBase + 300
	panicGrown = persistentBase + 100
)

// grownTo adds the vectors of the doc ids [0, n) and flushes.
func grownTo(t *testing.T, f *persistentFixture, n int) {
	t.Helper()
	f.add(t, 0, n)
	require.NoError(t, f.index.Flush())
}

// deleteEveryFourth marks deleted every fourth vector of the first n, but one
// that the steps after the panic delete, so that a pass over the deleted
// vectors is due.
func deleteEveryFourth(t *testing.T, f *persistentFixture, n int) {
	t.Helper()
	for id := uint64(0); id < uint64(n); id += 4 {
		if id != 7 {
			require.NoError(t, f.index.Delete(id))
		}
	}
}

// addFrom adds n vectors of the fixture from doc id from, and tells nothing.
func addFrom(f *persistentFixture, from, n int) {
	_ = f.index.AddBatch(persistentCtx(), sequentialIDs(n, uint64(from)), f.vectors[from:from+n])
}

// baseGate has the build of the base wait, in the background, once it has
// read its vectors, until the test has added vectors that stay aside next to
// it.
type baseGate struct {
	reached, open chan struct{}
	once          *sync.Once
}

func newBaseGate() baseGate {
	return baseGate{reached: make(chan struct{}), open: make(chan struct{}), once: &sync.Once{}}
}

// baseAside has the build of the base wait at the gate.
func baseAside(gate baseGate) func(cfg *PersistentConfig, h *panicPoint) {
	return func(cfg *PersistentConfig, h *panicPoint) {
		cfg.baseHook = func(point string) error {
			if point == "the vectors of the base are read" {
				gate.once.Do(func() { close(gate.reached) })
				<-gate.open
			}
			h.hook(point)
			return nil
		}
		cfg.testPoint = h.hook
	}
}

// eventually waits for cond to hold, for at most panicWait.
func eventually(t *testing.T, f *persistentFixture, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(panicWait)
	for !cond() {
		if time.Now().After(deadline) {
			f.index = nil
			t.Fatalf("%s never happens", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func hasBase(f *persistentFixture) bool {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	return f.index.g != nil
}

func nothingAside(f *persistentFixture) bool {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	return f.index.g != nil && len(f.index.staged) == 0
}

func noBackground(cfg *PersistentConfig, h *panicPoint) {
	cfg.noBackground = true
	cfg.testPoint = h.hook
}

func noMaintenance(cfg *PersistentConfig, h *panicPoint) {
	cfg.noMaintenance = true
	cfg.testPoint = h.hook
}

func panicSites() []panicSite {
	// The gates of the sites that keep vectors aside next to a base.
	drainGate, takenGate := newBaseGate(), newBaseGate()
	asideNextToBase := func(gate baseGate, point string) func(*testing.T, *persistentFixture, *panicPoint) int {
		return func(t *testing.T, f *persistentFixture, h *panicPoint) int {
			// The base is read and waits; ten vectors come meanwhile, and
			// stay aside once the base is the index, which takes them in the
			// background.
			require.NoError(t, f.index.AddBatch(persistentCtx(), sequentialIDs(persistentBase, 0),
				f.vectors[:persistentBase]))
			select {
			case <-gate.reached:
			case <-time.After(panicWait):
				require.FailNow(t, "the base is not built")
			}
			require.NoError(t, f.index.AddBatch(persistentCtx(), sequentialIDs(10, persistentBase),
				f.vectors[persistentBase:persistentBase+10]))
			h.arm(1, point)
			close(gate.open)
			return persistentBase + 20
		}
	}

	return []panicSite{
		{
			name:   "a write of a batch of inserts",
			stops:  true,
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				f.index.g.journal.crash = h.crash
				h.arm(1, "after a vector")
				return panicGrown + 20
			},
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, panicGrown, 20) },
		},
		{
			name:   "the writes of a single insert",
			stops:  true,
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				h.arm(1, "the writes of a single insert")
				return persistentBase + 20
			},
			// The base is built by the 200th, and the five after it go in one
			// at a time.
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, 0, persistentBase+5) },
		},
		{
			name:   "widening the tables by doc id",
			stops:  true,
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				h.arm(1, "widen the tables")
				return panicGrown + 20
			},
			write: func(f *persistentFixture, h *panicPoint) {
				f.index.mu.RLock()
				keys := f.index.g.meta.Keys
				f.index.mu.RUnlock()
				_ = f.index.AddBatch(persistentCtx(), []uint64{uint64(keys) + 1}, f.vectors[panicGrown:panicGrown+1])
			},
		},
		{
			name:   "widening the tables in a single insert",
			stops:  true,
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				h.arm(1, "widen the tables")
				return persistentBase + 20
			},
			// The base is built by the 200th, and the doc id after it is past
			// its tables.
			write: func(f *persistentFixture, h *panicPoint) {
				ids := append(sequentialIDs(persistentBase, 0), 9000)
				_ = f.index.AddBatch(persistentCtx(), ids, f.vectors[:persistentBase+1])
			},
		},
		{
			name:   "setting a vector aside",
			stops:  true,
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				h.arm(1, "keep a vector aside")
				return 20
			},
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, 0, 10) },
		},
		{
			name:   "reading the vectors aside for the base",
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				h.arm(1, "read the vectors aside")
				return persistentBase
			},
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, 0, persistentBase) },
			// The insert after it builds the base.
			after: func(t *testing.T, f *persistentFixture) {
				require.True(t, hasBase(f), "the base is built")
			},
		},
		{
			name: "building the base",
			config: func(cfg *PersistentConfig, h *panicPoint) {
				noBackground(cfg, h)
				cfg.baseHook = h.baseHook
			},
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				h.arm(1, "the vectors of the base are read")
				return persistentBase
			},
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, 0, persistentBase) },
			// The build is one that failed: the insert after it builds the
			// base again.
			after: func(t *testing.T, f *persistentFixture) {
				require.True(t, hasBase(f), "the base is built")
			},
		},
		{
			name: "building the base in the background",
			config: func(cfg *PersistentConfig, h *panicPoint) {
				cfg.baseHook = h.baseHook
				cfg.testPoint = h.hook
			},
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				h.arm(1, "the vectors of the base are read")
				addFrom(f, 0, persistentBase)
				return persistentBase
			},
			// What runs in the background goes on after it, and builds the
			// base once the insert after it has come.
			after: func(t *testing.T, f *persistentFixture) {
				eventually(t, f, "the base built in the background", func() bool { return nothingAside(f) })
			},
		},
		{
			name: "the base becomes the index",
			// The base is whole on disk; what the index holds in memory is
			// not known to be it.
			stops: true,
			config: func(cfg *PersistentConfig, h *panicPoint) {
				noBackground(cfg, h)
				cfg.baseHook = h.baseHook
			},
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				h.arm(1, "the base is the index")
				return persistentBase
			},
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, 0, persistentBase) },
		},
		{
			name:   "the search of an insert",
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				h.arm(1, "the search of an insert")
				return panicGrown + 20
			},
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, panicGrown, 20) },
		},
		{
			name:   "the search of an insert, twice",
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				h.arm(2, "the search of an insert")
				return panicGrown + 20
			},
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, panicGrown, 20) },
			times: 2,
		},
		{
			name:   "a caller that joins the batches",
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				f.index.batches.joined = func() { h.hook("joined") }
				h.arm(1, "joined")
				return panicGrown + 20
			},
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, panicGrown, 20) },
		},
		{
			name:   "a batch before it is applied",
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				f.index.batches.onApply = func([]*batchEntry) { h.hook("apply") }
				h.arm(1, "apply")
				return panicGrown + 20
			},
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, panicGrown, 20) },
		},
		{
			name:   "the search of a single insert",
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				h.arm(1, "the search of a single insert")
				return persistentBase + 20
			},
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, 0, persistentBase+5) },
		},
		{
			name:   "listing the doc ids",
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				h.arm(1, "list the doc ids")
				return panicGrown
			},
			write: func(f *persistentFixture, h *panicPoint) { f.index.Iterate(func(uint64) bool { return true }) },
		},
		{
			name:   "a delete",
			stops:  true,
			config: noMaintenance,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				f.index.g.journal.crash = h.crash
				h.arm(1, "after its record")
				return panicGrown
			},
			write: func(f *persistentFixture, h *panicPoint) { _ = f.index.Delete(5) },
		},
		{
			name:   "a step of the cleanup that reads",
			stops:  true,
			config: noMaintenance,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				deleteEveryFourth(t, f, panicGrown)
				require.NoError(t, f.index.Flush())
				h.arm(1, "a step of the cleanup that reads")
				return panicGrown
			},
			write: func(f *persistentFixture, h *panicPoint) { _ = f.index.clean(persistentCtx()) },
		},
		{
			name:   "a step of the cleanup that an insert pays",
			stops:  true,
			config: noBackground,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				deleteEveryFourth(t, f, panicGrown)
				require.NoError(t, f.index.Flush())
				h.arm(1, "a step of the cleanup that reads", "a step of the cleanup that writes")
				return panicGrown + 20
			},
			write: func(f *persistentFixture, h *panicPoint) { addFrom(f, panicGrown, 20) },
		},
		{
			name: "a step of the cleanup in the background",
			// Next to the deletes, which pay their share of it too: it panics
			// in whichever comes first.
			stops:      true,
			background: true,
			config: func(cfg *PersistentConfig, h *panicPoint) {
				cfg.testPoint = h.hook
			},
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				h.arm(1, "a step of the cleanup that reads", "a step of the cleanup that writes")
				return panicGrown
			},
			write: func(f *persistentFixture, h *panicPoint) {
				for id := uint64(0); id < panicGrown; id += 4 {
					if id == 7 {
						continue
					}
					if err := f.index.Delete(id); err != nil {
						return
					}
				}
				// The pass goes on in the background, if the deletes did not
				// take it to where it panics.
				select {
				case <-h.fired:
				case <-time.After(panicWait):
				}
			},
		},
		{
			name: "the vectors laid out: the room on the disk",
			config: func(cfg *PersistentConfig, h *panicPoint) {
				noMaintenance(cfg, h)
				cfg.diskFree = func(dir string) (uint64, error) {
					h.hook("disk free")
					return diskFree(dir)
				}
			},
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				h.arm(1, "disk free")
				return panicGrown
			},
			write: func(f *persistentFixture, h *panicPoint) { _ = f.index.layOut(persistentCtx()) },
			after: func(t *testing.T, f *persistentFixture) {
				require.NoError(t, f.index.layOut(persistentCtx()), "a pass after it")
			},
		},
		{
			name:   "a step of the vectors laid out",
			config: noMaintenance,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				h.arm(1, "a step of the layout")
				return panicGrown
			},
			write: func(f *persistentFixture, h *panicPoint) { _ = f.index.layOut(persistentCtx()) },
			after: func(t *testing.T, f *persistentFixture) {
				// The pass that panicked left nothing of it, and the one
				// after it ends.
				require.Equal(t, []string{"slots-1.u32", "vectors-1.f32"}, generationFiles(t, f.index.dir))
				require.NoError(t, f.index.layOut(persistentCtx()), "a pass after it")
				require.Equal(t, []string{"slots-2.u32", "vectors-2.f32"}, generationFiles(t, f.index.dir))
			},
		},
		{
			name:   "the end of the vectors laid out",
			stops:  true,
			config: noMaintenance,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, panicGrown)
				h.arm(1, "the end of the layout")
				return panicGrown
			},
			write: func(f *persistentFixture, h *panicPoint) { _ = f.index.layOut(persistentCtx()) },
		},
		{
			name:   "a step of the list of far vectors",
			stops:  true,
			config: noMaintenance,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				farFromScratch(t, f)
				h.arm(1, "a step of the far list")
				return panicGrown
			},
			write: func(f *persistentFixture, h *panicPoint) { _ = f.index.rebuildFar(persistentCtx()) },
		},
		{
			name:   "the end of the list of far vectors",
			stops:  true,
			config: noMaintenance,
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				farFromScratch(t, f)
				h.arm(1, "the end of the far list")
				return panicGrown
			},
			write: func(f *persistentFixture, h *panicPoint) { _ = f.index.rebuildFar(persistentCtx()) },
		},
		{
			name: "a step of the refresh that reads",
			config: func(cfg *PersistentConfig, h *panicPoint) {
				noMaintenance(cfg, h)
				cfg.BaseSize, cfg.refreshEdges = refreshBase, true
			},
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, 2*refreshBase+10)
				h.arm(1, "a step of the refresh that reads")
				return 2*refreshBase + 10
			},
			write: func(f *persistentFixture, h *panicPoint) { _ = f.index.refresh(persistentCtx()) },
			after: func(t *testing.T, f *persistentFixture) {
				require.NoError(t, f.index.refresh(persistentCtx()), "a refresh after it")
			},
		},
		{
			name:  "a write of the refresh",
			stops: true,
			config: func(cfg *PersistentConfig, h *panicPoint) {
				noMaintenance(cfg, h)
				cfg.BaseSize, cfg.refreshEdges = refreshBase, true
			},
			setup: func(t *testing.T, f *persistentFixture, h *panicPoint) int {
				grownTo(t, f, 2*refreshBase+10)
				f.index.g.journal.crash = h.crash
				h.arm(1, "after its record")
				return 2*refreshBase + 10
			},
			write: func(f *persistentFixture, h *panicPoint) { _ = f.index.refresh(persistentCtx()) },
		},
		{
			name:   "a step of the drain that reads, in the background",
			config: baseAside(drainGate),
			setup:  asideNextToBase(drainGate, "a step of the drain that reads"),
			// What runs in the background goes on after it, and takes in
			// what is aside.
			after: func(t *testing.T, f *persistentFixture) {
				eventually(t, f, "the vectors aside taken in", func() bool { return nothingAside(f) })
			},
		},
		{
			name:   "taking in a vector kept aside, in the background",
			stops:  true,
			config: baseAside(takenGate),
			setup:  asideNextToBase(takenGate, "a vector kept aside is in the index"),
		},
	}
}

// farFromScratch grows the index, and opens it again without the file of its
// list of far vectors, which it then makes again.
func farFromScratch(t *testing.T, f *persistentFixture) {
	t.Helper()
	grownTo(t, f, panicGrown)
	f.restart(t)
	require.NoError(t, os.Remove(filepath.Join(f.index.dir, farFileName)))
	f.restart(t)
	require.True(t, f.index.farOn(), "the list of far vectors is made again")
}

// A panic anywhere the index is held, in a goroutine that recovers its
// panics as those of a node do (recovering), lets go of all it
// held: a search, a flush, an insert, a delete and the shutdown after it
// return. A panic in a write left part-way stops the index, as a write that
// fails halfway does, and the index refuses every read and write after it;
// one in a read does not, and the index goes on.
func TestPersistentPanicLetsTheIndexGo(t *testing.T) {
	t.Parallel()
	for _, site := range panicSites() {
		t.Run(site.name, func(t *testing.T) {
			t.Parallel()
			if (site.write == nil || site.background) && panicsReachTheRuntime() {
				t.Skip("the panic is, or may be, in the goroutine of the maintenance of the index, which lets it " +
					"reach the runtime where the node is told not to recover (DISABLE_RECOVERY_ON_PANIC)")
			}
			h := newPanicPoint()
			f := newPersistentFixtureWith(t, panicTotal, func(cfg *PersistentConfig) { site.config(cfg, h) })
			leaveHeldIfFailed(t, f)
			next := site.setup(t, f, h)

			for range max(site.times, 1) {
				if site.write == nil {
					break
				}
				gone := make(chan struct{})
				recovering(func() {
					defer close(gone)
					site.write(f, h)
				})
				select {
				case <-gone:
				case <-time.After(panicWait):
					f.index = nil
					t.Fatal("the write that panics never ends")
				}
			}
			select {
			case <-h.fired:
			case <-time.After(panicWait):
				f.index = nil
				t.Fatal("nothing reached the point where it panics")
			}

			within(t, f, "a search", func() error {
				_, _, err := f.index.SearchByVector(persistentCtx(), f.queries[0], 10, nil, nil)
				return refusedIf(site.stops, err)
			})
			within(t, f, "a flush", func() error {
				err := f.index.Flush()
				if site.stops {
					return nil
				}
				return err
			})
			within(t, f, "an insert", func() error {
				err := f.index.AddBatch(persistentCtx(), sequentialIDs(20, uint64(next)), f.vectors[next:next+20])
				return refusedIf(site.stops, err)
			})
			within(t, f, "a delete", func() error {
				return refusedIf(site.stops, f.index.Delete(7))
			})
			if site.after != nil {
				site.after(t, f)
			}
			within(t, f, "the shutdown", func() error {
				_ = f.index.Shutdown(persistentCtx())
				return nil
			})
		})
	}
}

// leaveHeldIfFailed has a test that fails leave its index as it is: one a
// panic left held would keep the shutdown of the fixture waiting for ever.
// It runs before the cleanup of the fixture.
func leaveHeldIfFailed(t *testing.T, f *persistentFixture) {
	t.Cleanup(func() {
		if t.Failed() {
			f.index = nil
		}
	})
}

// refusedIf tells what is wrong with the answer of a call after a panic: one
// that stopped the index refuses it, and one that did not takes it.
func refusedIf(stopped bool, err error) error {
	switch {
	case stopped && err == nil:
		return errors.New("taken by an index that a write that panicked part-way should have stopped")
	case !stopped && err != nil:
		return errors.Wrap(err, "refused by an index that a panic in a read should not have stopped")
	}
	return nil
}

// within runs a call in a goroutine of its own and fails the test if it does
// not return within panicWait, or returns an error.
func within(t *testing.T, f *persistentFixture, what string, call func() error) {
	t.Helper()
	returned := make(chan error, 1)
	enterrors.GoWrapper(func() { returned <- call() }, testLogger())
	select {
	case err := <-returned:
		require.NoError(t, err, what)
	case <-time.After(panicWait):
		// The index is held for ever: closing it would wait too.
		f.index = nil
		t.Fatalf("%s after the panic never returns: the index stays held", what)
	}
}

// A write of a batch that panics while other callers wait: those whose plans
// are in the batch, those that wait for it to be applied to start their
// searches, and the searches of queries that wait for the index. Every one
// of them returns, and the index is stopped.
func TestPersistentPanicInABatchWithOtherCallers(t *testing.T) {
	t.Parallel()
	const callers, each = 4, 20
	h := newPanicPoint()
	f := newPersistentFixtureWith(t, panicTotal, func(cfg *PersistentConfig) { noBackground(cfg, h) })
	leaveHeldIfFailed(t, f)
	grownTo(t, f, panicGrown)
	f.index.g.journal.crash = h.crash
	h.arm(1, "after a vector")

	var stop atomic.Bool
	ended := make(chan struct{}, callers+2)
	for c := range callers {
		recovering(func() {
			defer func() { ended <- struct{}{} }()
			addFrom(f, panicGrown+c*each, each)
		})
	}
	for range 2 {
		enterrors.GoWrapper(func() {
			defer func() { ended <- struct{}{} }()
			for q := 0; !stop.Load(); q++ {
				_, _, _ = f.index.SearchByVector(persistentCtx(), f.queries[q%len(f.queries)], 10, nil, nil)
			}
		}, testLogger())
	}
	deadline := time.After(panicWait)
	for range callers {
		select {
		case <-ended:
		case <-deadline:
			f.index = nil
			t.Fatal("a caller next to the batch that panicked never returns")
		}
	}
	stop.Store(true)
	for range 2 {
		select {
		case <-ended:
		case <-deadline:
			f.index = nil
			t.Fatal("a search next to the batch that panicked never returns")
		}
	}
	select {
	case <-h.fired:
	default:
		t.Fatal("no write reached the point where it panics")
	}
	within(t, f, "a search", func() error {
		_, _, err := f.index.SearchByVector(persistentCtx(), f.queries[0], 10, nil, nil)
		return refusedIf(true, err)
	})
}
