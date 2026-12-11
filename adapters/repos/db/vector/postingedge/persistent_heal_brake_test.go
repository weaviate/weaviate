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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// brakeBase is the base of the indexes of the tests of the brake: some
// postings, for a B of a few with a D of 2.
const brakeBase = 900

// addConcurrently adds the vectors of the doc ids [from, to) from the given
// callers at once, in batches of size, each caller its own share, and returns
// the error of every caller, and what watch, which runs next to them until
// they end, returned.
func (f *persistentFixture) addConcurrently(ctx context.Context, from, to, callers, size int,
	watch func(stop *atomic.Bool) error,
) (errs []error, watched error) {
	var stop atomic.Bool
	watching := make(chan error, 1)
	enterrors.GoWrapper(func() {
		if watch == nil {
			watching <- nil
			return
		}
		watching <- watch(&stop)
	}, testLogger())
	errs = make([]error, callers)
	var wg sync.WaitGroup
	for c := range callers {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			for start := from + c*size; start < to; start += callers * size {
				end := min(start+size, to)
				if err := f.index.AddBatch(ctx, sequentialIDs(end-start, uint64(start)), f.vectors[start:end]); err != nil {
					errs[c] = errors.Wrapf(err, "add docs [%d, %d)", start, end)
					return
				}
			}
		}, testLogger())
	}
	wg.Wait()
	stop.Store(true)
	return errs, <-watching
}

// With workers in the background and callers that add at once, the backlog
// the brake reads, the recent vectors and those let in that have not arrived,
// never passes B, and no arrival leaves more recent vectors than B: B follows
// the postings as they split. The callers wait for the workers, and all of
// them end; the index heals to the end, whole.
func TestPersistentHealBrakeHoldsTheBacklog(t *testing.T) {
	t.Parallel()
	ctx := concurrentCtx()
	const total = brakeBase + 400
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.BaseSize = brakeBase
		cfg.blockHeal = &healConfig{brakeEvery: 2, workers: 2}
	})
	f.add(t, 0, brakeBase)
	samples := 0
	errs, watched := f.addConcurrently(ctx, brakeBase, total, 4, 10, func(stop *atomic.Bool) error {
		for !stop.Load() {
			stats, _ := f.index.healStats()
			if stats.BrakeBacklog > stats.BrakeCap {
				return errors.Errorf("a backlog of %d over B %d", stats.BrakeBacklog, stats.BrakeCap)
			}
			samples++
			time.Sleep(time.Millisecond)
		}
		return nil
	})
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, watched)
	stats, on := f.index.healStats()
	require.True(t, on)
	assert.Zero(t, stats.BrakeOver, "arrivals that left more recent vectors than B")
	assert.Zero(t, stats.BrakeGaveWay)
	assert.Positive(t, stats.BrakeWaits, "the callers waited")
	assert.Positive(t, stats.BrakeWaitTime)
	assert.LessOrEqual(t, stats.BrakeMostRecent, stats.BrakeCap, "the most recent vectors at once")
	assert.Zero(t, stats.BrakeAdmitted, "every vector let in arrived")
	t.Logf("B %d, the most recent vectors at once %d, %d waits for %s, %d samples", stats.BrakeCap, stats.BrakeMostRecent,
		stats.BrakeWaits, stats.BrakeWaitTime, samples)

	require.NoError(t, f.index.Settle(persistentCtx()))
	stats, _ = f.index.healStats()
	require.Zero(t, stats.RecentVectors)
	f.covered(t, "settled")
	f.healChecked(t, "settled")
	for id := range uint64(total) {
		require.True(t, f.index.ContainsDoc(id), "doc %d", id)
	}
	assert.Greater(t, f.recall(t, total, 10, nil), 0.8)
}

// heldWorkers is a hook of the workers of the healing that holds them before
// they apply a block, while it is on, or until their context ends.
type heldWorkers struct {
	held    atomic.Bool
	release chan struct{}
	waiting atomic.Int32
}

func newHeldWorkers() *heldWorkers {
	w := &heldWorkers{release: make(chan struct{})}
	w.held.Store(true)
	return w
}

func (w *heldWorkers) hook(ctx context.Context) {
	if !w.held.Load() {
		return
	}
	w.waiting.Add(1)
	defer w.waiting.Add(-1)
	select {
	case <-w.release:
	case <-ctx.Done():
	}
}

// let lets the workers go, for good.
func (w *heldWorkers) let() {
	w.held.Store(false)
	close(w.release)
}

// newHeldFixture opens an index with workers in the background that the
// returned hook holds before they apply a block, with B of one, and adds its
// base.
func newHeldFixture(t *testing.T, total int) (*persistentFixture, *heldWorkers) {
	t.Helper()
	workers := newHeldWorkers()
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.BaseSize = brakeBase
		cfg.blockHeal = &healConfig{workers: 2, beforeApply: workers.hook, brakeStall: time.Hour}
	})
	f.add(t, 0, brakeBase)
	return f, workers
}

// waitFull waits until the brake reads a full backlog and callers wait.
func waitFull(t *testing.T, f *persistentFixture, waiting func() bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		stats, _ := f.index.healStats()
		return stats.BrakeBacklog >= stats.BrakeCap && waiting()
	}, time.Minute, time.Millisecond, "callers wait for the brake")
}

// With the workers held, the callers wait once the backlog reaches B: one
// whose context ends returns with it, and lets nothing in; the others resume
// once the workers heal, and all their vectors arrive.
func TestPersistentHealBrakeWaitsForTheWorkers(t *testing.T) {
	t.Parallel()
	const total = brakeBase + 40
	f, workers := newHeldFixture(t, total)
	defer func() {
		if workers.held.Load() {
			workers.let()
		}
	}()

	done := make(chan []error, 1)
	enterrors.GoWrapper(func() {
		errs, _ := f.addConcurrently(concurrentCtx(), brakeBase, brakeBase+30, 3, 5, nil)
		done <- errs
	}, testLogger())
	waitFull(t, f, func() bool { return workers.waiting.Load() > 0 })
	select {
	case <-done:
		require.Fail(t, "the callers returned with the workers held")
	case <-time.After(200 * time.Millisecond):
	}
	stats, _ := f.index.healStats()
	require.Less(t, stats.RecentVectors, 30, "not every vector came in")

	// A caller whose context ends while it waits returns with it.
	ctx, cancel := context.WithCancel(concurrentCtx())
	canceled := make(chan error, 1)
	enterrors.GoWrapper(func() {
		canceled <- f.index.AddBatch(ctx, sequentialIDs(10, brakeBase+30), f.vectors[brakeBase+30:total])
	}, testLogger())
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-canceled:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Minute):
		require.Fail(t, "a caller whose context ended still waits")
	}
	for id := uint64(brakeBase + 30); id < total; id++ {
		require.False(t, f.index.ContainsDoc(id), "doc %d, of the caller whose context ended, came in", id)
	}

	// The workers heal: the callers resume, and every vector arrives.
	workers.let()
	select {
	case errs := <-done:
		for _, err := range errs {
			require.NoError(t, err)
		}
	case <-time.After(time.Minute):
		require.Fail(t, "the callers did not resume")
	}
	for id := range uint64(brakeBase + 30) {
		require.True(t, f.index.ContainsDoc(id), "doc %d", id)
	}
	stats, _ = f.index.healStats()
	assert.Zero(t, stats.BrakeOver)
	assert.Positive(t, stats.BrakeWaits)
	assert.Zero(t, stats.BrakeAdmitted, "what the caller whose context ended was let in was given back")
	require.NoError(t, f.index.Settle(persistentCtx()))
	f.covered(t, "settled")
	f.healChecked(t, "settled")
}

// An index that closes while callers wait for its brake lets them go, with an
// error: the workers they wait for are ending. What came in before is in the
// index when it opens again, and nothing else.
func TestPersistentHealBrakeClosesWhileCallersWait(t *testing.T) {
	t.Parallel()
	const total = brakeBase + 30
	f, workers := newHeldFixture(t, total)
	done := make(chan []error, 1)
	enterrors.GoWrapper(func() {
		errs, _ := f.addConcurrently(concurrentCtx(), brakeBase, total, 3, 5, nil)
		done <- errs
	}, testLogger())
	waitFull(t, f, func() bool { return workers.waiting.Load() > 0 })

	shut := make(chan error, 1)
	enterrors.GoWrapper(func() { shut <- f.index.Shutdown(context.Background()) }, testLogger())
	var errs []error
	select {
	case errs = <-done:
	case <-time.After(time.Minute):
		require.Fail(t, "callers still wait for the brake of an index that closes")
	}
	closed := 0
	for _, err := range errs {
		if err != nil {
			closed++
			require.ErrorContains(t, err, "shut down")
		}
	}
	require.Positive(t, closed, "callers that waited were let go with an error")
	select {
	case err := <-shut:
		require.NoError(t, err)
	case <-time.After(time.Minute):
		require.Fail(t, "the index did not close")
	}
	workers.held.Store(false)
	require.NoError(t, f.store.Shutdown(context.Background()))

	// Opened again, it holds the base and whatever came in, whole.
	f.open(t)
	came := 0
	for id := uint64(brakeBase); id < total; id++ {
		if f.index.ContainsDoc(id) {
			came++
		}
	}
	assert.Less(t, came, total-brakeBase, "not every vector came in")
	for id := range uint64(brakeBase) {
		require.True(t, f.index.ContainsDoc(id), "doc %d", id)
	}
	f.covered(t, "opened again")
	require.NoError(t, f.index.Settle(persistentCtx()))
	f.healChecked(t, "settled")
}

// An index that stops on a write that failed halfway lets go the callers that
// wait for its brake, with that error: the backlog will not fall.
func TestPersistentHealBrakeFailsWhileCallersWait(t *testing.T) {
	t.Parallel()
	const total = brakeBase + 30
	f, workers := newHeldFixture(t, total)
	done := make(chan []error, 1)
	enterrors.GoWrapper(func() {
		errs, _ := f.addConcurrently(concurrentCtx(), brakeBase, total, 3, 5, nil)
		done <- errs
	}, testLogger())
	waitFull(t, f, func() bool { return workers.waiting.Load() > 0 })
	// The callers wait for the brake without writeMu, and the held workers
	// have not taken it: it is free in a moment.
	f.failIndex(errors.New("a write that failed halfway, for the test"))
	select {
	case errs := <-done:
		failed := 0
		for _, err := range errs {
			if err != nil {
				failed++
				require.ErrorContains(t, err, "for the test")
			}
		}
		require.Positive(t, failed, "callers that waited were let go with the error")
	case <-time.After(time.Minute):
		require.Fail(t, "callers still wait for the brake of an index that stopped")
	}
	// The fixture closes the index, which stopped, when the test ends.
	workers.let()
}

// failIndex stops the index as a write that fails halfway does: with writeMu
// and mu held, so that whoever reads the failure under either sees it
// (Persistent.usable).
func (f *persistentFixture) failIndex(err error) {
	f.index.lockWrites()
	defer f.index.unlockWrites()
	f.index.mu.Lock()
	defer f.index.mu.Unlock()
	f.index.failed = err
}

// An index stopped by a write that failed halfway tells the next caller,
// whatever orders the two: here nothing but the locks of the index, the
// caller waiting by the clock, which orders nothing. A caller reads the
// failure with writeMu alone (AddBatch, admit), so whoever stops the index
// holds writeMu too, as every write of the index does; a test that stopped it
// with mu alone raced with such a caller (TestPersistentHealBrakeFailsWhile
// CallersWait, -race, flaky).
func TestPersistentHealFailedIndexTellsTheNextCaller(t *testing.T) {
	t.Parallel()
	const total = brakeBase + 1
	f := newHealFixture(t, total, healConfig{}, func(cfg *PersistentConfig) {
		cfg.BaseSize = brakeBase
	})
	f.add(t, 0, brakeBase)
	var ready atomic.Bool
	result := make(chan error, 1)
	enterrors.GoWrapper(func() {
		for !ready.Load() {
			time.Sleep(time.Millisecond)
		}
		// The failure comes right after ready: a wait by the clock, no
		// synchronization.
		time.Sleep(100 * time.Millisecond)
		result <- f.index.AddBatch(persistentCtx(), sequentialIDs(1, brakeBase), f.vectors[brakeBase:])
	}, testLogger())
	ready.Store(true)
	f.failIndex(errors.New("a write that failed halfway, for the test"))
	require.ErrorContains(t, <-result, "for the test")
}

// With nothing in the background, a caller that finds the backlog at B
// crosses blocks itself until there is room, as an insert pays in line for
// the passes that are on: one caller, two at once, and one whose batch builds
// the base and goes on with the vectors after it in line. The backlog never
// passes B, and the index heals to the end.
func TestPersistentHealBrakeInLine(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = brakeBase + 120
	tests := []struct {
		name    string
		callers int
		// whole adds every vector in one call, the base with them.
		whole bool
	}{
		{name: "one caller", callers: 1},
		{name: "two callers at once", callers: 2},
		{name: "the batch that builds the base", whole: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			f := newHealFixture(t, total, healConfig{brakeEvery: 2}, func(cfg *PersistentConfig) {
				cfg.BaseSize = brakeBase
			})
			if test.whole {
				require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(total, 0), f.vectors))
			} else {
				f.add(t, 0, brakeBase)
				errs, _ := f.addConcurrently(ctx, brakeBase, total, test.callers, 10, nil)
				for _, err := range errs {
					require.NoError(t, err)
				}
			}
			stats, _ := f.index.healStats()
			assert.Zero(t, stats.BrakeOver, "arrivals that left more recent vectors than B")
			assert.Zero(t, stats.BrakeGaveWay)
			assert.LessOrEqual(t, stats.BrakeMostRecent, stats.BrakeCap)
			assert.LessOrEqual(t, stats.RecentVectors, stats.BrakeCap)
			assert.Positive(t, stats.BrakeHelped, "the callers crossed blocks")
			assert.Zero(t, stats.BrakeAdmitted)
			for id := range uint64(total) {
				require.True(t, f.index.ContainsDoc(id), "doc %d", id)
			}
			f.covered(t, "added")
			f.healChecked(t, "added")
			f.healed(t, "healed")
		})
	}
}

// The vectors kept aside while the base was built come into the index through
// the brake too, whoever takes them, with workers in the background that heal
// meanwhile: the backlog never passes B.
func TestPersistentHealBrakeTakesTheVectorsKeptAside(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = brakeBase + 60
	steps := newBaseSteps()
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.BaseSize = brakeBase
		cfg.baseHook = steps.hook
		cfg.blockHeal = &healConfig{brakeEvery: 2, workers: 2}
	})
	for start := 0; start < brakeBase; start += 50 {
		require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(50, uint64(start)), f.vectors[start:start+50]))
	}
	steps.at(t, "the vectors of the base are read")
	require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(total-brakeBase, brakeBase), f.vectors[brakeBase:total]))
	steps.stopping.Store(false)
	steps.proceed <- struct{}{}
	require.NoError(t, f.index.Settle(ctx))
	f.index.mu.RLock()
	require.Empty(t, f.index.staged, "nothing is left aside")
	f.index.mu.RUnlock()
	stats, _ := f.index.healStats()
	assert.Zero(t, stats.BrakeOver, "arrivals that left more recent vectors than B")
	assert.Zero(t, stats.BrakeGaveWay)
	assert.LessOrEqual(t, stats.BrakeMostRecent, stats.BrakeCap)
	// What runs in the background may have been let in for a vector the
	// settle took first: it gives that back once it finds nothing aside.
	assert.Eventually(t, func() bool {
		stats, _ := f.index.healStats()
		return stats.BrakeAdmitted == 0
	}, 10*time.Second, time.Millisecond, "what the brake let in and did not arrive is given back")
	assert.Zero(t, stats.RecentVectors)
	for id := range uint64(total) {
		require.True(t, f.index.ContainsDoc(id), "doc %d", id)
	}
	f.covered(t, "settled")
	f.vectorsIntact(t, "settled")
	f.healChecked(t, "settled")
	assert.Greater(t, f.recall(t, total, 10, nil), 0.8)
}

// The vectors kept aside while the base was built are taken in by what runs
// in the background, one after another, through the brake, with the workers
// of the healing in the background: a vector that finds no room in the
// backlog waits for the workers to make it. They must be told: asleep, they
// look by themselves once every healCheckEvery, and the vectors kept aside
// came in at one a second with the brake at its default B, one at this size,
// however fast the workers heal.
func TestPersistentHealKeptAsideComeInAtThePaceOfTheWorkers(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const (
		aside = 40
		total = brakeBase + aside
	)
	steps := newBaseSteps()
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.BaseSize = brakeBase
		cfg.baseHook = steps.hook
		cfg.blockHeal = &healConfig{workers: 2}
	})
	for start := 0; start < brakeBase; start += 50 {
		require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(50, uint64(start)), f.vectors[start:start+50]))
	}
	steps.at(t, "the vectors of the base are read")
	require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(aside, brakeBase), f.vectors[brakeBase:total]))
	f.index.mu.RLock()
	require.Len(t, f.index.staged, total, "the base and the vectors that came while it was built are aside")
	f.index.mu.RUnlock()
	began := time.Now()
	steps.stopping.Store(false)
	steps.proceed <- struct{}{}
	require.Eventually(t, func() bool {
		f.index.mu.RLock()
		left := len(f.index.staged)
		f.index.mu.RUnlock()
		stats, healing := f.index.healStats()
		return healing && left == 0 && stats.RecentVectors == 0
	}, 2*time.Minute, time.Millisecond, "the vectors kept aside come in and heal")
	took := time.Since(began)
	stats, _ := f.index.healStats()
	t.Logf("%d vectors kept aside came in and healed in %s with B %d: %s a vector", aside, took, stats.BrakeCap,
		took/aside)
	require.Equal(t, 1, stats.BrakeCap)
	assert.Less(t, took, aside*healCheckEvery/4,
		"the vectors kept aside come in at the pace the workers heal them, not at one a look of theirs")
	f.healChecked(t, "settled")
}
