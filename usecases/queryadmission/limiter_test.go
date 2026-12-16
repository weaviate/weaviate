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

package queryadmission

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/concurrency"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

// --- test helpers -----------------------------------------------------------

func newLimiter(t *testing.T, cfg Config) *Limiter {
	t.Helper()
	// A fresh registry per limiter avoids duplicate-registration panics.
	return New(prometheus.NewRegistry(), cfg)
}

func (l *Limiter) usedForTest() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

func (l *Limiter) inflightForTest() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inflight
}

func (l *Limiter) waitersLenForTest() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.waiters.Len()
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not met within timeout")
}

// saturate admits n want-1 requests, fully consuming a capacity-n limiter, and
// returns their release funcs.
func saturate(t *testing.T, l *Limiter, n int) []func() {
	t.Helper()
	releases := make([]func(), 0, n)
	for i := 0; i < n; i++ {
		_, rel, err := l.Admit(context.Background(), 1)
		require.NoError(t, err)
		releases = append(releases, rel)
	}
	return releases
}

// --- grant curve ------------------------------------------------------------

func TestGrantCurve(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 608})
	want := int64(76)
	// The degrade-first curve min(want, max(remaining/4, 1)) evaluated as a
	// single query keeps re-granting against shrinking remaining capacity.
	expected := []int64{76, 76, 76, 76, 76, 57, 42, 32, 24, 18, 13, 10, 8, 6, 4, 3, 2, 2, 1}

	l.mu.Lock()
	defer l.mu.Unlock()
	for i, exp := range expected {
		g := l.grantLocked(want, nil)
		require.Equalf(t, exp, g, "grant %d", i)
		l.used += g
	}
}

func TestGrantFloorOfOne(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 10})
	l.mu.Lock()
	defer l.mu.Unlock()

	// remaining below 4 still yields a grant of at least 1 for a huge want.
	l.used = 9 // remaining 1
	require.Equal(t, int64(1), l.grantLocked(1000, nil))
	l.used = 7 // remaining 3
	require.Equal(t, int64(1), l.grantLocked(1000, nil))
	require.Equal(t, int64(1), evenShare(3, 1000, 4), "4 siblings over 3 free units")
	require.Equal(t, int64(1), evenShare(25, 12, 13), "13 siblings drain 25 free units after 12 grants")
	require.Equal(t, int64(3), l.grantLocked(1000, &shardGroup{shards: 4, workers: 4, share: 8}), "a share above what remains")
	l.used = 10 // remaining 0 -> saturated
	require.Equal(t, int64(0), l.grantLocked(1000, nil))
	sg := &shardGroup{shards: 4, workers: 4}
	require.Equal(t, int64(0), l.grantLocked(1000, sg))
	require.Zero(t, sg.share, "a saturated sibling queues without fixing the share")
}

func TestAdmitSiblingsGetEvenShare(t *testing.T) {
	const capacity, want = 64, 76
	tests := []struct {
		name    string
		used    int64
		shards  int // 0 for no group
		workers int
		admits  int
		grants  []int64
	}{
		// the curve alone grants 10 7 5 4 3 2 from 40 free units
		{name: "siblings get an even share", used: 24, shards: 6, workers: 6, admits: 6, grants: []int64{5, 5, 5, 5, 5, 5}},
		{name: "a share is sized for the workers, not every shard", used: 24, shards: 10, workers: 6, admits: 6, grants: []int64{5, 5, 5, 5, 5, 5}},
		{name: "a group of one is not grouped", used: 24, shards: 1, workers: 6, admits: 3, grants: []int64{10, 7, 5}},
		{name: "one worker is not grouped", used: 24, shards: 6, workers: 1, admits: 3, grants: []int64{10, 7, 5}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			admit := func(shards, workers int) ([]int64, *Limiter) {
				l := newLimiter(t, Config{Capacity: capacity})
				l.used = tt.used
				// a sibling that queues fails the test instead of hanging it
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				t.Cleanup(cancel)
				ctx = WithShardGroup(ctx, shards, workers)
				grants := make([]int64, tt.admits)
				for i := range grants {
					admitted, release, err := l.Admit(ctx, want)
					require.NoError(t, err)
					t.Cleanup(release)
					grants[i] = int64(concurrency.BudgetFromCtx(admitted, -1))
				}
				return grants, l
			}

			grants, l := admit(tt.shards, tt.workers)
			require.Equal(t, tt.grants, grants)
			base, _ := admit(0, 0)
			require.LessOrEqual(t, sum(grants), sum(base))
			require.Equal(t, tt.used+sum(grants), l.usedForTest())
		})
	}
}

// TestWakeSplitsSiblingGrantsEvenly frees units before each wake pass over
// parked waiters, and checks each pass hands out the total the same queue
// without groups gets.
func TestWakeSplitsSiblingGrantsEvenly(t *testing.T) {
	const capacity, want = 64, 76
	tests := []struct {
		name   string
		groups []int   // group of each parked waiter in FIFO order, 0 for none
		frees  []int64 // units freed before each wake pass
		grants []int64
	}{
		// the curve alone grants 10 7 5 4 3 from 40 free units
		{name: "interleaved groups split within one pass", groups: []int{1, 2, 3, 1, 3}, frees: []int64{40}, grants: []int64{7, 7, 4, 7, 4}},
		{name: "an uneven sum gives the remainder to the first", groups: []int{1, 1, 1}, frees: []int64{40}, grants: []int64{8, 7, 7}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wake := func(grouped bool) ([]int64, *Limiter) {
				l := newLimiter(t, Config{Capacity: capacity, MaxQueue: 8})
				l.used = capacity
				groups := map[int]*shardGroup{}
				waiters := make([]*waiter, len(tt.groups))
				for i, id := range tt.groups {
					w := &waiter{want: want, ready: make(chan int64, 1)}
					if grouped && id != 0 {
						if groups[id] == nil {
							groups[id] = &shardGroup{shards: 2, workers: 2}
						}
						w.group = groups[id]
					}
					l.waiters.PushBack(w)
					waiters[i] = w
				}
				l.mu.Lock()
				for _, f := range tt.frees {
					l.used -= f
					l.wakeLocked()
				}
				l.mu.Unlock()

				grants := make([]int64, len(waiters))
				for i, w := range waiters {
					select {
					case grants[i] = <-w.ready:
					default:
						t.Fatalf("waiter %d not woken", i)
					}
				}
				for _, sg := range groups {
					require.Zero(t, sg.wakeSum)
					require.Zero(t, sg.wakeCount)
				}
				return grants, l
			}

			grants, l := wake(true)
			require.Equal(t, tt.grants, grants)
			base, _ := wake(false)
			require.Equal(t, sum(base), sum(grants), "a pass hands out what it would without groups")
			for i, id := range tt.groups {
				if id == 0 || count(tt.groups, id) == 1 {
					require.Equalf(t, base[i], grants[i], "waiter %d has no woken sibling", i)
				}
			}
			require.Equal(t, capacity-sum(tt.frees)+sum(grants), l.usedForTest())
			require.Equal(t, grantSizeBuckets(grants), histogramBuckets(t, l.grantSize))
		})
	}
}

func TestQueuedSiblingsSplitTheirWakeGrants(t *testing.T) {
	const capacity, want = 64, 76
	l := newLimiter(t, Config{Capacity: capacity, MaxQueue: 8})
	l.mu.Lock()
	l.used = capacity
	l.mu.Unlock()
	ctx := WithShardGroup(context.Background(), 2, 2)
	type res struct {
		g   int
		rel func()
	}
	out := make(chan res, 2)
	for i := 0; i < 2; i++ {
		go func() {
			admitted, rel, err := l.Admit(ctx, want)
			if err != nil {
				out <- res{-1, func() {}}
				return
			}
			out <- res{concurrency.BudgetFromCtx(admitted, -1), rel}
		}()
		waitFor(t, func() bool { return l.waitersLenForTest() == i+1 })
	}
	l.mu.Lock()
	l.used -= 40
	l.wakeLocked()
	l.mu.Unlock()
	a, b := <-out, <-out
	// the curve alone grants 10 7 from 40 free units
	require.ElementsMatch(t, []int{9, 8}, []int{a.g, b.g})
	a.rel()
	b.rel()
	require.Equal(t, int64(capacity-40), l.usedForTest())
	require.Equal(t, int64(0), l.inflightForTest())
}

// Siblings woken before the share is fixed must not be counted again when it is.
func TestShareExcludesSiblingsWokenBeforeIt(t *testing.T) {
	const capacity, want = 64, 76
	tests := []struct {
		name            string
		shards, workers int64
		passes          [][]int64 // per wake pass: units freed, then siblings it wakes
		admits          int       // siblings admitted without queueing afterwards
		grants          []int64
	}{
		{name: "one woken alone", shards: 3, workers: 3, passes: [][]int64{{40, 1}}, admits: 2, grants: []int64{10, 6, 6}},
		{name: "two woken in one pass", shards: 3, workers: 3, passes: [][]int64{{40, 2}}, admits: 1, grants: []int64{9, 8, 5}},
		{name: "two woken by separate releases", shards: 3, workers: 3, passes: [][]int64{{20, 1}, {20, 1}}, admits: 1, grants: []int64{5, 8, 6}},
		{name: "the last sibling is sized for itself", shards: 3, workers: 2, passes: [][]int64{{40, 2}}, admits: 1, grants: []int64{9, 8, 5}},
		{name: "a woken sibling frees its worker for a later one", shards: 5, workers: 2, passes: [][]int64{{40, 1}}, admits: 2, grants: []int64{10, 6, 6}},
		{name: "more woken than workers", shards: 5, workers: 2, passes: [][]int64{{40, 2}, {10, 1}}, admits: 2, grants: []int64{9, 8, 8, 5, 5}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newLimiter(t, Config{Capacity: capacity, MaxQueue: 8})
			sg := &shardGroup{shards: tt.shards, workers: tt.workers}
			var grants []int64

			l.mu.Lock()
			l.used = capacity
			for _, p := range tt.passes {
				freed, wakes := p[0], int(p[1])
				waiters := make([]*waiter, wakes)
				for i := range waiters {
					waiters[i] = &waiter{want: want, group: sg, ready: make(chan int64, 1)}
					l.waiters.PushBack(waiters[i])
				}
				l.used -= freed
				l.wakeLocked()
				require.Zero(t, l.waiters.Len(), "every parked sibling is woken")
				for _, w := range waiters {
					grants = append(grants, <-w.ready)
				}
			}
			l.mu.Unlock()

			// a sibling that queues fails the test instead of hanging it
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			ctx = context.WithValue(ctx, shardGroupKey{}, sg)
			for range tt.admits {
				admitted, release, err := l.Admit(ctx, want)
				require.NoError(t, err)
				t.Cleanup(release)
				grants = append(grants, int64(concurrency.BudgetFromCtx(admitted, -1)))
			}
			require.Equal(t, tt.grants, grants)
		})
	}
}

// A wake pass's scratch must stay on the stack, or every release that wakes waiters allocates.
func TestWakePassDoesNotAllocate(t *testing.T) {
	const capacity = 64
	l := newLimiter(t, Config{Capacity: capacity, MaxQueue: 16})
	sg := &shardGroup{shards: 3, workers: 3}
	waiters := make([]*waiter, 8)
	for i := range waiters {
		waiters[i] = &waiter{want: 4, ready: make(chan int64, 1)}
		if i%2 == 0 {
			waiters[i].group = sg
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	park := func() {
		l.used = capacity
		for _, w := range waiters {
			l.waiters.PushBack(w)
		}
	}

	// Parking allocates one list element per waiter, so compare against parking alone.
	parkOnly := testing.AllocsPerRun(100, func() {
		park()
		l.waiters.Init()
	})
	parkAndWake := testing.AllocsPerRun(100, func() {
		park()
		l.used = 0
		l.wakeLocked()
		for _, w := range waiters {
			<-w.ready
		}
		l.inflight = 0
	})
	require.Equal(t, parkOnly, parkAndWake)
}

func sum(s []int64) int64 {
	var total int64
	for _, v := range s {
		total += v
	}
	return total
}

func count(s []int, v int) int {
	n := 0
	for _, x := range s {
		if x == v {
			n++
		}
	}
	return n
}

// grantSizeBuckets is the cumulative count of grants at or below each
// query_admission_grant_size bucket bound.
func grantSizeBuckets(grants []int64) map[float64]uint64 {
	buckets := map[float64]uint64{}
	for _, bound := range prometheus.ExponentialBuckets(1, 2, 11) {
		for _, g := range grants {
			if float64(g) <= bound {
				buckets[bound]++
			}
		}
	}
	return buckets
}

func histogramBuckets(t *testing.T, h prometheus.Histogram) map[float64]uint64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, h.Write(&m))
	buckets := map[float64]uint64{}
	for _, b := range m.GetHistogram().GetBucket() {
		if b.GetCumulativeCount() > 0 {
			buckets[b.GetUpperBound()] = b.GetCumulativeCount()
		}
	}
	return buckets
}

// --- uncontended path -------------------------------------------------------

func TestAdmitFullGrantUncontended(t *testing.T) {
	// capacity/4 >= want, so an uncontended query receives its full ask.
	l := newLimiter(t, Config{Capacity: 400})

	ctx, release, err := l.Admit(context.Background(), 76)
	require.NoError(t, err)
	require.Equal(t, 76, concurrency.BudgetFromCtx(ctx, -1))
	require.Equal(t, int64(76), l.usedForTest())
	require.Equal(t, int64(1), l.inflightForTest())

	release()
	require.Equal(t, int64(0), l.usedForTest())
	require.Equal(t, int64(0), l.inflightForTest())
}

func TestReleaseIsIdempotent(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 400})
	_, release, err := l.Admit(context.Background(), 8)
	require.NoError(t, err)
	require.Equal(t, int64(8), l.usedForTest())

	release()
	release() // second call must be a no-op, not a double-decrement
	require.Equal(t, int64(0), l.usedForTest())
}

// --- queueing & FIFO --------------------------------------------------------

func TestAdmitQueuesWhenSaturated(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 4, MaxQueue: 8})
	releases := saturate(t, l, 4)
	require.Equal(t, int64(4), l.usedForTest())

	admitted := make(chan struct{})
	go func() {
		_, rel, err := l.Admit(context.Background(), 1)
		if err == nil {
			rel()
		}
		close(admitted)
	}()

	waitFor(t, func() bool { return l.waitersLenForTest() == 1 })
	select {
	case <-admitted:
		t.Fatal("admit returned while node saturated")
	case <-time.After(50 * time.Millisecond):
	}

	releases[0]() // frees capacity, wakes the waiter
	select {
	case <-admitted:
	case <-time.After(2 * time.Second):
		t.Fatal("waiter not woken after release")
	}

	for _, r := range releases[1:] {
		r()
	}
	require.Equal(t, int64(0), l.usedForTest())
	require.Equal(t, 0, l.waitersLenForTest())
}

func TestFIFOWakeOnRelease(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 4, MaxQueue: 8})
	releases := saturate(t, l, 4)

	woke := make(chan int, 2)
	start := func(id int) {
		_, rel, err := l.Admit(context.Background(), 1)
		require.NoError(t, err)
		woke <- id
		rel()
	}

	// Enqueue W1, wait until it is parked, then W2, for deterministic FIFO order.
	go start(1)
	waitFor(t, func() bool { return l.waitersLenForTest() == 1 })
	go start(2)
	waitFor(t, func() bool { return l.waitersLenForTest() == 2 })

	// One release frees exactly 1 unit: only the head waiter (W1) can be woken.
	releases[0]()
	select {
	case id := <-woke:
		require.Equal(t, 1, id, "head-of-line waiter must wake first")
	case <-time.After(2 * time.Second):
		t.Fatal("no waiter woken")
	}

	// W1's release (from start) plus the remaining grants drain W2.
	for _, r := range releases[1:] {
		r()
	}
	select {
	case id := <-woke:
		require.Equal(t, 2, id)
	case <-time.After(2 * time.Second):
		t.Fatal("second waiter not woken")
	}
	// start signals woke before releasing, so W2's grant may still be held.
	waitFor(t, func() bool { return l.usedForTest() == 0 })
}

// --- cancellation & shedding ------------------------------------------------

func TestCancelledWhileQueuedLeaksNothing(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 4, MaxQueue: 8})
	releases := saturate(t, l, 4)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, rel, err := l.Admit(ctx, 1)
		if err == nil {
			rel()
		}
		done <- err
	}()

	waitFor(t, func() bool { return l.waitersLenForTest() == 1 })
	cancel()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled waiter did not return")
	}

	// The cancelled waiter took no capacity and left the queue.
	require.Equal(t, int64(4), l.usedForTest())
	require.Equal(t, 0, l.waitersLenForTest())

	for _, r := range releases {
		r()
	}
	require.Equal(t, int64(0), l.usedForTest())
}

func TestExpiredCtxNeverAdmitted(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 400})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, release, err := l.Admit(ctx, 4)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int64(0), l.usedForTest())
	release() // no-op, must not panic
}

func TestShedAtMaxQueue(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 4, MaxQueue: 2})
	releases := saturate(t, l, 4)

	// Fill the queue with two blocked waiters.
	ctxA, cancelA := context.WithCancel(context.Background())
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelA()
	defer cancelB()
	go l.Admit(ctxA, 1) //nolint:errcheck // blocks until cancelled
	go l.Admit(ctxB, 1) //nolint:errcheck // blocks until cancelled
	waitFor(t, func() bool { return l.waitersLenForTest() == 2 })

	// Queue is full: the next arrival is shed immediately.
	_, release, err := l.Admit(context.Background(), 1)
	require.ErrorIs(t, err, ErrOverloaded)
	release() // no-op

	cancelA()
	cancelB()
	waitFor(t, func() bool { return l.waitersLenForTest() == 0 })
	for _, r := range releases {
		r()
	}
	require.Equal(t, int64(0), l.usedForTest())
}

// TestWakeCancelRaceHandsGrantBack pins the race where a release wakes a
// waiter that is simultaneously cancelling; cancelWaiter must reclaim the
// grant instead of leaking it.
func TestWakeCancelRaceHandsGrantBack(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 4, MaxQueue: 8})
	releases := saturate(t, l, 4)

	// Park a waiter exactly as Admit would.
	w := &waiter{want: 1, ready: make(chan int64, 1)}
	l.mu.Lock()
	elem := l.waiters.PushBack(w)
	l.mu.Unlock()

	// Wake it: used 4->3 (release) then 3->4 (grant to w), grant on w.ready.
	releases[0]()
	require.Equal(t, int64(4), l.usedForTest())

	// The query races Done and abandons the grant; cancelWaiter reclaims it.
	l.cancelWaiter(w, elem)
	require.Equal(t, int64(3), l.usedForTest())
	require.Equal(t, 0, l.waitersLenForTest())

	for _, r := range releases[1:] {
		r()
	}
	require.Equal(t, int64(0), l.usedForTest())
}

// --- re-entrancy, nil, disabled ---------------------------------------------

func TestReEntrantCtxSkipsAcquire(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 400})
	ctx1, rel1, err := l.Admit(context.Background(), 4)
	require.NoError(t, err)
	usedAfterFirst := l.usedForTest()
	require.Positive(t, usedAfterFirst)

	// A nested admit on the granted ctx runs on a copy of the parent grant.
	ctx2, rel2, err := l.Admit(ctx1, 16)
	require.NoError(t, err)
	require.Equal(t, usedAfterFirst, l.usedForTest(), "re-entrant admit must not acquire again")
	require.Equal(t, concurrency.BudgetFromCtx(ctx1, -1), concurrency.BudgetFromCtx(ctx2, -2))

	// Resizing the nested copy must reach neither the parent nor the pool.
	parentBudget := concurrency.BudgetFromCtx(ctx1, -1)
	require.Equal(t, parentBudget, concurrency.ResizeBudget(ctx2, 1))
	require.Equal(t, parentBudget, concurrency.BudgetFromCtx(ctx1, -1))
	require.Equal(t, usedAfterFirst, l.usedForTest())

	rel2() // no-op release for the inherited grant
	require.Equal(t, usedAfterFirst, l.usedForTest())
	rel1()
	require.Equal(t, int64(0), l.usedForTest())
}

func TestNilReceiverPassthrough(t *testing.T) {
	var l *Limiter
	ctx := context.Background()
	got, release, err := l.Admit(ctx, 4)
	require.NoError(t, err)
	require.Equal(t, ctx, got)
	require.NotNil(t, release)
	release() // must not panic
}

func TestDisabledPassthrough(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 4, Disabled: configRuntime.NewDynamicValue(true)})
	ctx := context.Background()
	got, release, err := l.Admit(ctx, 4)
	require.NoError(t, err)
	require.Equal(t, ctx, got, "disabled limiter must not seed budget")
	require.Equal(t, int64(0), l.usedForTest(), "disabled limiter must not account")
	release()
	require.Equal(t, int64(0), l.usedForTest())
}

func TestDynamicValueFlipMidFlight(t *testing.T) {
	d := configRuntime.NewDynamicValue(false)
	l := newLimiter(t, Config{Capacity: 8, Disabled: d})

	_, rel1, err := l.Admit(context.Background(), 2)
	require.NoError(t, err)
	require.Positive(t, l.usedForTest())
	accounted := l.usedForTest()

	// Flip to disabled: subsequent admits are passthrough.
	require.NoError(t, d.SetValue(true))
	_, rel2, err := l.Admit(context.Background(), 2)
	require.NoError(t, err)
	require.Equal(t, accounted, l.usedForTest(), "admit while disabled must not account")

	// Flip back to enabled: accounting resumes.
	require.NoError(t, d.SetValue(false))
	_, rel3, err := l.Admit(context.Background(), 2)
	require.NoError(t, err)
	require.Greater(t, l.usedForTest(), accounted)

	rel2() // no-op
	rel1()
	rel3()
	require.Equal(t, int64(0), l.usedForTest())
}

// A nested admit after the kill switch flips must not share the parent's
// pooled budget.
func TestReEntrantAfterDisableGetsFixedCopy(t *testing.T) {
	d := configRuntime.NewDynamicValue(false)
	l := newLimiter(t, Config{Capacity: 400, Disabled: d})
	ctx1, rel1, err := l.Admit(context.Background(), 8)
	require.NoError(t, err)
	used := l.usedForTest()

	require.NoError(t, d.SetValue(true))
	ctx2, rel2, err := l.Admit(ctx1, 3)
	require.NoError(t, err)
	require.Equal(t, 8, concurrency.ResizeBudget(ctx2, 1))
	require.Equal(t, 8, concurrency.BudgetFromCtx(ctx1, -1))
	require.Equal(t, used, l.usedForTest())

	rel2()
	rel1()
	require.Equal(t, int64(0), l.usedForTest())
}

// --- defaults ---------------------------------------------------------------

func TestAutoDefaults(t *testing.T) {
	l := newLimiter(t, Config{}) // zero config -> auto capacity & queue
	require.Equal(t, int64(concurrency.TimesGOMAXPROCS(16)), l.capacity)
	require.Equal(t, concurrency.TimesGOMAXPROCS(10), l.maxQueue)
}

// --- race stress ------------------------------------------------------------

func TestConcurrentStress(t *testing.T) {
	const (
		capacity   = 32
		goroutines = 64
		iters      = 500
	)
	l := newLimiter(t, Config{Capacity: capacity, MaxQueue: goroutines})

	var maxUsed atomic.Int64
	record := func(u int64) {
		for {
			m := maxUsed.Load()
			if u <= m || maxUsed.CompareAndSwap(m, u) {
				return
			}
		}
	}

	admitOnce := func(ctx context.Context, want int, r uint32) {
		admitted, rel, err := l.Admit(ctx, want)
		if err != nil {
			return // shed or cancelled: nothing held
		}
		concurrency.ResizeBudget(admitted, int(r%5)+1)
		record(l.usedForTest())
		// a resize racing the release must neither leak nor double-free
		resized := make(chan struct{})
		go func() {
			concurrency.ResizeBudget(admitted, int(r%7)+1)
			close(resized)
		}()
		rel()
		<-resized
	}

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			r := uint32(seed*2654435761 + 1)
			for i := 0; i < iters; i++ {
				r = r*1664525 + 1013904223
				want := int(r%8) + 1

				timeout := time.Minute
				if r%4 == 0 {
					// Occasionally use a tight deadline to exercise the
					// queue -> cancel reclaim path under contention.
					timeout = time.Duration(r%3) * time.Millisecond
				}
				ctx, cancel := context.WithTimeout(context.Background(), timeout)

				// siblings share a group, so a wake pass can split grants among them
				siblings := 1 + int(r%3)
				ctx = WithShardGroup(ctx, siblings, siblings)
				var sw sync.WaitGroup
				for range siblings {
					sw.Add(1)
					go func() {
						defer sw.Done()
						admitOnce(ctx, want, r)
					}()
				}
				sw.Wait()
				cancel()
			}
		}(g)
	}
	wg.Wait()

	require.LessOrEqual(t, maxUsed.Load(), int64(capacity), "used exceeded capacity")
	require.Equal(t, int64(0), l.usedForTest(), "capacity leaked")
	require.Equal(t, int64(0), l.inflightForTest(), "inflight leaked")
	require.Equal(t, 0, l.waitersLenForTest(), "waiters leaked")
}

// --- unit-test gaps ---------------------------------------------------------

// TestAdmitZeroOrNegativeWantGrantsOne pins that a non-positive want floors to a
// grant of exactly 1 (the per-query progress floor), never 0 or negative.
func TestAdmitZeroOrNegativeWantGrantsOne(t *testing.T) {
	for _, want := range []int{0, -5} {
		l := newLimiter(t, Config{Capacity: 400})
		_, rel, err := l.Admit(context.Background(), want)
		require.NoError(t, err)
		require.Equal(t, int64(1), l.usedForTest(), "want=%d must floor to a grant of 1", want)
		rel()
		require.Equal(t, int64(0), l.usedForTest())
	}
}

// TestSingleReleaseWakesMultipleWaiters pins that one releaseLocked pass wakes
// several FIFO waiters when the released grant frees several units at once.
func TestSingleReleaseWakesMultipleWaiters(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 16, MaxQueue: 16})

	// One query holds a grant of 4 (remaining/4 == 4 on an empty cap-16 pool).
	_, relBig, err := l.Admit(context.Background(), 4)
	require.NoError(t, err)
	require.Equal(t, int64(4), l.usedForTest())

	// Fill the remaining 12 units with want-1 grants so the node is saturated.
	fill := saturate(t, l, 12)
	require.Equal(t, int64(16), l.usedForTest())

	// Park 5 want-1 waiters that HOLD their grant once woken (via the barrier),
	// so the wake count reflects a single releaseLocked pass and cannot cascade.
	const nWaiters = 5
	woke := make(chan struct{}, nWaiters)
	barrier := make(chan struct{})
	for i := 0; i < nWaiters; i++ {
		go func() {
			_, rel, err := l.Admit(context.Background(), 1)
			if err != nil {
				return
			}
			woke <- struct{}{}
			<-barrier
			rel()
		}()
	}
	waitFor(t, func() bool { return l.waitersLenForTest() == nWaiters })

	// Releasing the grant of 4 frees 4 units; releaseLocked wakes 4 waiters FIFO
	// in this single pass, then stops (capacity exhausted at 16 again).
	relBig()
	for i := 0; i < 4; i++ {
		select {
		case <-woke:
		case <-time.After(2 * time.Second):
			t.Fatalf("expected 4 waiters woken in one release pass, only got %d", i)
		}
	}
	// The 5th waiter cannot be woken: capacity is full and the woken 4 hold theirs.
	select {
	case <-woke:
		t.Fatal("a 5th waiter woke, but the freed capacity was only 4 units")
	case <-time.After(100 * time.Millisecond):
	}
	require.Equal(t, 1, l.waitersLenForTest(), "the 5th waiter must remain queued")

	// Drain: release the held grants and the fill grants; everything unwinds.
	close(barrier)
	for _, r := range fill {
		r()
	}
	waitFor(t, func() bool { return l.usedForTest() == 0 && l.waitersLenForTest() == 0 })
}

// TestShedIncrementsShedTotalMetric asserts a shed bumps query_admission_shed_total.
func TestShedIncrementsShedTotalMetric(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 4, MaxQueue: 1})
	releases := saturate(t, l, 4)

	// Fill the single queue slot with a blocked waiter.
	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	go l.Admit(ctxA, 1) //nolint:errcheck // blocks until cancelled
	waitFor(t, func() bool { return l.waitersLenForTest() == 1 })

	require.Equal(t, float64(0), testutil.ToFloat64(l.shedTotal))

	// Saturated + queue full -> shed.
	_, rel, err := l.Admit(context.Background(), 1)
	require.ErrorIs(t, err, ErrOverloaded)
	rel() // no-op
	require.Equal(t, float64(1), testutil.ToFloat64(l.shedTotal),
		"a shed must increment query_admission_shed_total")

	cancelA()
	waitFor(t, func() bool { return l.waitersLenForTest() == 0 })
	for _, r := range releases {
		r()
	}
	require.Equal(t, int64(0), l.usedForTest())
}

// TestFlipToDisabledDrainsQueuedWaiters is the S3 guard: disabling admission
// does not wake parked waiters, but they still drain via normal releases.
func TestFlipToDisabledDrainsQueuedWaiters(t *testing.T) {
	d := configRuntime.NewDynamicValue(false)
	l := newLimiter(t, Config{Capacity: 2, MaxQueue: 8, Disabled: d})
	releases := saturate(t, l, 2)
	require.Equal(t, int64(2), l.usedForTest())

	// Park two waiters while admission is enabled.
	done := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			_, rel, err := l.Admit(context.Background(), 1)
			if err == nil {
				rel()
			}
			done <- err
		}()
	}
	waitFor(t, func() bool { return l.waitersLenForTest() == 2 })

	// Flip to disabled. The parked waiters are NOT actively woken by the flip.
	require.NoError(t, d.SetValue(true))

	// A new arrival is a passthrough and must not enqueue behind the parked two.
	_, relNew, err := l.Admit(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 2, l.waitersLenForTest(), "disabled passthrough must not enqueue")
	relNew()

	// The parked waiters still drain as the saturating grants are released.
	for _, r := range releases {
		r()
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("a queued waiter did not drain after flip-to-disabled")
		}
	}
	require.Equal(t, int64(0), l.usedForTest())
	require.Equal(t, 0, l.waitersLenForTest())
}

// --- resize -----------------------------------------------------------------

func TestResize(t *testing.T) {
	tests := []struct {
		name     string
		others   int  // want-1 grants admitted after the query's grant of 8
		queued   bool // a query admitted after others, which waits for capacity
		resizeTo int
		wantSize int
		wantUsed int64
	}{
		{name: "shrink keeps units while nobody waits", resizeTo: 3, wantSize: 8, wantUsed: 8},
		// the waiter's grant of 1 comes out of the 5 the shrink frees
		{name: "shrink returns units to a waiting query", others: 56, queued: true, resizeTo: 3, wantSize: 3, wantUsed: 4},
		{name: "grow takes free units", resizeTo: 20, wantSize: 20, wantUsed: 20},
		{name: "grow is capped at capacity", others: 50, resizeTo: 30, wantSize: 14, wantUsed: 14},
		{name: "grow gets nothing while a query waits", others: 56, queued: true, resizeTo: 20, wantSize: 8, wantUsed: 8},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newLimiter(t, Config{Capacity: 64, MaxQueue: 8})
			ctx, release, err := l.Admit(context.Background(), 8)
			require.NoError(t, err)
			require.Equal(t, 8, concurrency.BudgetFromCtx(ctx, -1))
			others := saturate(t, l, tt.others)
			queuedRelease := make(chan func(), 1)
			if tt.queued {
				go func() {
					if _, rel, err := l.Admit(context.Background(), 1); err == nil {
						queuedRelease <- rel
					}
				}()
				waitFor(t, func() bool { return l.waitersLenForTest() == 1 })
			}

			require.Equal(t, tt.wantSize, concurrency.ResizeBudget(ctx, tt.resizeTo))
			require.Equal(t, tt.wantSize, concurrency.BudgetFromCtx(ctx, -1))
			require.Equal(t, tt.wantUsed, l.usedForTest()-int64(tt.others))
			require.Equal(t, float64(l.usedForTest()), testutil.ToFloat64(l.usedGauge))

			// release hands back what the query holds now, not its grant
			release()
			for _, r := range others {
				r()
			}
			if tt.queued {
				select {
				case rel := <-queuedRelease:
					rel()
				case <-time.After(2 * time.Second):
					t.Fatal("queued query not admitted once capacity was released")
				}
			}
			require.Equal(t, int64(0), l.usedForTest())
			// a released budget is fixed, so resizing it no longer reaches the pool
			require.Equal(t, tt.wantSize, concurrency.ResizeBudget(ctx, 20))
			require.Equal(t, int64(0), l.usedForTest())
			require.Equal(t, int64(0), l.inflightForTest())
		})
	}
}

func TestResizeShrinkWakesWaiter(t *testing.T) {
	l := newLimiter(t, Config{Capacity: 16, MaxQueue: 8})
	ctx, release, err := l.Admit(context.Background(), 4)
	require.NoError(t, err)
	fill := saturate(t, l, 12)

	admitted := make(chan func(), 1)
	go func() {
		_, rel, err := l.Admit(context.Background(), 1)
		if err == nil {
			admitted <- rel
		}
	}()
	waitFor(t, func() bool { return l.waitersLenForTest() == 1 })

	concurrency.ResizeBudget(ctx, 1)
	var waiterRelease func()
	select {
	case waiterRelease = <-admitted:
	case <-time.After(2 * time.Second):
		t.Fatal("waiter not woken by a shrink")
	}
	require.Equal(t, int64(14), l.usedForTest(), "the shrink freed 3 units, the waiter took 1")

	// with nobody queued, a grow takes the 2 still free and no more
	require.Equal(t, 3, concurrency.ResizeBudget(ctx, 4))

	release()
	waiterRelease()
	for _, r := range fill {
		r()
	}
	require.Equal(t, int64(0), l.usedForTest())
	require.Equal(t, 0, l.waitersLenForTest())
}
