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

//go:build postingedgebench && darwin

package postingedge

import (
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/concurrency"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// The switch to rows at 1M (memedges-diag/brief-switch.md and the
// pre-registration of bench-report.md, "El cambio de modo de RAM a filas"),
// with PE_SWITCH=1, in place of B, in the process of A: the answers of the
// queries at ef 160 before; the switch, timed whole and by step
// (growSwitchStats), with a probe of one caller searching at ef 160 back to
// back next to it, whose longest query is the longest wait of a search; the
// heap after two collections; the answers at ef 160 after, and how many
// changed; the points and the cold queries in rows; and the index closed, the
// heap after it the floor of both heaps of the index (before: the heap right
// before the switch less closed; after: switched less closed). With
// PE_REOPEN_SWITCH (run a) at 10M, memedges-diag/brief-10m.md) the same step
// runs after B, on the index B opened again from its dump.

// memSwitchProbe is the probe: queries one at a time at ef 160, from before
// the switch to after it.
type memSwitchProbe struct {
	// Before is the queries that ended before the switch began, During those
	// that ran while it ran (any part of them), After the rest.
	Before int `json:"before"`
	During int `json:"during"`
	After  int `json:"after"`
	// The latencies of each, in ms: the p50 before, and the longest during,
	// which is the longest wait of a search behind the switch (the turn) with
	// the search itself.
	BeforeP50     float64   `json:"beforeP50ms"`
	BeforeMax     float64   `json:"beforeMaxMs"`
	DuringP50     float64   `json:"duringP50ms"`
	DuringMax     float64   `json:"duringMaxMs"`
	AfterP50      float64   `json:"afterP50ms"`
	AfterMax      float64   `json:"afterMaxMs"`
	DuringQueries []float64 `json:"duringMs,omitempty"`
}

// memSwitch is the step.
type memSwitch struct {
	Ef      int `json:"ef"`
	Queries int `json:"queries"`
	// Differ is how many of the queries at ef 160 gave other ids after the
	// switch, DifferDists other distances.
	Differ      int `json:"differ"`
	DifferDists int `json:"differDists"`
	// Seconds is the call of the switch, Stats its steps.
	Seconds float64         `json:"seconds"`
	Stats   growSwitchStats `json:"stats"`
	Probe   memSwitchProbe  `json:"probe"`
	// HeapBefore is the heap after two collections right before the switch,
	// after the answers before it and before its probe starts, with the
	// cycles of the store running as they run through the switch; HeapAfter
	// the same once switched; ClosedHeap after the index and its store
	// closed. The heap of the index before is HeapBefore less ClosedHeap,
	// and after HeapAfter less ClosedHeap. (At 1M, before HeapBefore, the
	// heap of before was that of settled, taken some 60 s earlier: what grew
	// in between was put on the switch.)
	// Both are taken once the index and the memtables of the store are
	// flushed, with what the flush let go (HeapBeforeFlush, HeapAfterFlush:
	// the heap before it, and the write-ahead logs).
	HeapBefore      memHeapMeasure `json:"heapBefore"`
	HeapBeforeFlush *memStoreFlush `json:"heapBeforeFlush,omitempty"`
	HeapAfter       memHeapMeasure `json:"heapAfter"`
	HeapAfterFlush  *memStoreFlush `json:"heapAfterFlush,omitempty"`
	// AfterReopen tells that the index switched is the one B opened again
	// from its dump (PE_REOPEN_SWITCH), not that of A.
	AfterReopen  bool           `json:"afterReopen,omitempty"`
	CloseSeconds float64        `json:"closeSeconds"`
	ClosedHeap   memHeapMeasure `json:"closedHeap"`
	// Rows is the index measured in rows: the heap, the points and the cold
	// queries. RowsQuerySources is the same measure once more with a limit
	// of sources in the queries (PE_ROWS_QUERY_SOURCES, bench_exp_test.go).
	Rows             memPhase  `json:"rows"`
	RowsQuerySources *memPhase `json:"rowsQuerySources,omitempty"`
	// Held is what of the lists in memory a collection did not free after the
	// switch, by kind (weak pointers taken before it): the memEdges, its
	// places, and the blocks with their arrays, of how many (Taken).
	Held  map[string]int `json:"heldAfterSwitch"`
	Taken map[string]int `json:"weakTaken"`
}

// memSwitchWeak takes a weak pointer to everything the index keeps of its
// lists in memory, and returns what counts those a collection did not free.
func memSwitchWeak(p *Persistent) (taken map[string]int, held func() map[string]int) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	m := p.g.mem
	all := map[string][]func() bool{}
	add := func(name string, alive func() bool) { all[name] = append(all[name], alive) }
	weakOf := func(name string, ptr any) {
		switch v := ptr.(type) {
		case *memEdges:
			w := weak.Make(v)
			add(name, func() bool { return w.Value() != nil })
		case *memBlock:
			w := weak.Make(v)
			add(name, func() bool { return w.Value() != nil })
		case *uint64:
			w := weak.Make(v)
			add(name, func() bool { return w.Value() != nil })
		case *uint32:
			w := weak.Make(v)
			add(name, func() bool { return w.Value() != nil })
		case *uint8:
			w := weak.Make(v)
			add(name, func() bool { return w.Value() != nil })
		case *float32:
			w := weak.Make(v)
			add(name, func() bool { return w.Value() != nil })
		}
	}
	weakOf("memEdges", m)
	if len(m.place) > 0 {
		weakOf("place", &m.place[0])
	}
	for _, b := range m.blocks {
		if b == nil || len(b.docIDs) == 0 {
			continue
		}
		weakOf("blocks", b)
		weakOf("docIDs", &b.docIDs[0])
		weakOf("codes", &b.codes[0])
		weakOf("deg", &b.deg[0])
		weakOf("edges", &b.edges[0])
		weakOf("dists", &b.dists[0])
	}
	taken = map[string]int{}
	for name, alive := range all {
		taken[name] = len(alive)
	}
	return taken, func() map[string]int {
		runtime.GC()
		runtime.GC()
		out := map[string]int{}
		for name, alives := range all {
			for _, alive := range alives {
				if alive() {
					out[name]++
				}
			}
		}
		return out
	}
}

// memHeapProfile writes the heap profile, after two collections, to
// PE_SWITCH_PROFILE/<name>.pprof, if PE_SWITCH_PROFILE is set.
func memHeapProfile(t *testing.T, name string) {
	t.Helper()
	dir := os.Getenv("PE_SWITCH_PROFILE")
	if dir == "" {
		return
	}
	runtime.GC()
	runtime.GC()
	f, err := os.Create(filepath.Join(dir, name+".pprof"))
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, pprof.Lookup("heap").WriteTo(f, 0))
}

// memAnswersWithDists is memAnswers with the distances of the answers.
func memAnswersWithDists(t *testing.T, env *memEnv, p *Persistent, ef int) ([][]uint64, [][]float32) {
	t.Helper()
	searching := env.uc
	searching.EF = ef
	require.NoError(t, p.UpdateUserConfig(searching, func() {}))
	defer func() { require.NoError(t, p.UpdateUserConfig(env.uc, func() {})) }()
	qctx := concurrency.CtxWithBudget(env.ctx, env.qbudget)
	ids, dists := make([][]uint64, len(env.queries)), make([][]float32, len(env.queries))
	errs := make([]error, env.threads)
	var mu sync.Mutex
	next := 0
	var wg sync.WaitGroup
	for worker := range env.threads {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			for {
				mu.Lock()
				q := next
				next++
				mu.Unlock()
				if q >= len(env.queries) {
					return
				}
				found, d, err := p.SearchByVector(qctx, env.queries[q], heal1mK, nil)
				if err != nil {
					errs[worker] = err
					return
				}
				ids[q], dists[q] = found, d
			}
		}, env.logger)
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	return ids, dists
}

// memSwitchToRows is the step: p and st are the index and the store of A,
// shut closes them.
func memSwitchToRows(t *testing.T, env *memEnv, p *Persistent, st *nightStore, shut func()) {
	t.Helper()
	const ef = 160
	r := &memSwitch{Ef: ef, Queries: len(env.queries), AfterReopen: env.result.DumpReopen != nil}
	env.result.Switch = r
	beforeIDs, beforeDists := memAnswersWithDists(t, env, p, ef)
	// The heap right before the switch, before its probe starts, with the
	// store flushed.
	r.HeapBefore, r.HeapBeforeFlush = memHeapFlushed(t, env, p, st, "right before the switch")
	t.Logf("heap right before the switch: %.1f MB allocated, %.1f MB in use", mb(r.HeapBefore.HeapAlloc),
		mb(r.HeapBefore.HeapInuse))
	env.write()

	// The probe: one caller, ef 160, back to back.
	searching := env.uc
	searching.EF = ef
	require.NoError(t, p.UpdateUserConfig(searching, func() {}))
	type probed struct {
		start, end time.Time
	}
	var runs []probed
	var probeErr error
	stop := make(chan struct{})
	done := make(chan struct{})
	qctx := concurrency.CtxWithBudget(env.ctx, env.qbudget)
	enterrors.GoWrapper(func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			var stats diskSearchStats
			start := time.Now()
			if _, err := heal1mSearch(qctx, p, env.queries[i%len(env.queries)], heal1mK, &stats); err != nil {
				probeErr = err
				return
			}
			runs = append(runs, probed{start: start, end: time.Now()})
		}
	}, env.logger)
	time.Sleep(time.Second)

	memHeapProfile(t, "before-switch")
	var held func() map[string]int
	r.Taken, held = memSwitchWeak(p)
	env.phases.enter("switch")
	switchAt := time.Now()
	stats, err := p.switchToRows(env.ctx)
	switchEnd := time.Now()
	require.NoError(t, err, "the switch")
	r.Seconds, r.Stats = switchEnd.Sub(switchAt).Seconds(), stats
	time.Sleep(time.Second)
	close(stop)
	<-done
	require.NoError(t, probeErr, "the probe")
	require.NoError(t, p.UpdateUserConfig(env.uc, func() {}))
	var before, during, after []float64
	for _, run := range runs {
		ms := heal1mMs(run.end.Sub(run.start))
		switch {
		case run.end.Before(switchAt):
			before = append(before, ms)
		case run.start.After(switchEnd):
			after = append(after, ms)
		default:
			during = append(during, ms)
		}
	}
	pr := &r.Probe
	pr.Before, pr.During, pr.After = len(before), len(during), len(after)
	stat := func(ms []float64) (p50, maxMs float64) {
		if len(ms) == 0 {
			return 0, 0
		}
		p50, _, _, _, maxMs = heal1mPercentiles(ms)
		return p50, maxMs
	}
	pr.BeforeP50, pr.BeforeMax = stat(before)
	pr.DuringP50, pr.DuringMax = stat(during)
	pr.AfterP50, pr.AfterMax = stat(after)
	pr.DuringQueries = during
	t.Logf("switched in %.3f s: final dump %d rounds, %d postings, %.1f MB in %.3f s (%.3f s held for reading); bucket "+
		"of what waits %.3f s; meta of memory %.3f s; the turn %.2f ms after %.2f ms waiting for the searches; %.1f MB "+
		"released", r.Seconds, stats.DumpRounds, stats.DumpPostings, float64(stats.DumpBytes)/1e6, stats.DumpTime.Seconds(),
		stats.DumpLockTime.Seconds(), stats.Open.Seconds(), stats.Sync.Seconds(), heal1mMs(stats.Turn),
		heal1mMs(stats.TurnWait), mb(stats.Released))
	t.Logf("the probe at ef %d: %d queries before (p50 %.2f ms, max %.2f), %d during (p50 %.2f, max %.2f), %d after "+
		"(p50 %.2f, max %.2f)", ef, pr.Before, pr.BeforeP50, pr.BeforeMax, pr.During, pr.DuringP50, pr.DuringMax, pr.After,
		pr.AfterP50, pr.AfterMax)
	env.write()

	r.HeapAfter, r.HeapAfterFlush = memHeapFlushed(t, env, p, st, "switched")
	r.Held = held()
	memHeapProfile(t, "switched")
	t.Logf("held after the switch and two collections, of %v: %v", r.Taken, r.Held)
	t.Logf("heap after the switch: %.1f MB allocated, against %.1f MB right before it (%.1f MB at settled); what waits "+
		"%d members, %.1f MB", mb(r.HeapAfter.HeapAlloc), mb(r.HeapBefore.HeapAlloc), mb(env.result.Settled.Heap.HeapAlloc),
		r.HeapAfter.Index.PendingMembers, mb(r.HeapAfter.Index.PendingBytes))
	afterIDs, afterDists := memAnswersWithDists(t, env, p, ef)
	for q := range beforeIDs {
		if !slices.Equal(beforeIDs[q], afterIDs[q]) {
			r.Differ++
		}
		if !slices.Equal(beforeDists[q], afterDists[q]) {
			r.DifferDists++
		}
	}
	t.Logf("the %d queries at ef %d: %d give other ids after the switch, %d other distances", r.Queries, ef, r.Differ,
		r.DifferDists)
	env.write()

	env.phases.enter("rows")
	r.Rows = memMeasure(t, env, p, st, "rows")
	env.write()
	r.RowsQuerySources = expRowsQuerySources(t, env, p, st)
	env.write()

	env.phases.enter("close")
	clock := time.Now()
	shut()
	r.CloseSeconds = time.Since(clock).Seconds()
	r.ClosedHeap = memHeapNow(t, nil)
	heapBefore := int64(r.HeapBefore.HeapAlloc)
	closed := int64(r.ClosedHeap.HeapAlloc)
	t.Logf("closed: %.1f MB allocated; the index took %.1f MB in memory right before the switch and %.1f MB in rows",
		mb(r.ClosedHeap.HeapAlloc), mb(heapBefore-closed), mb(int64(r.HeapAfter.HeapAlloc)-closed))
	env.write()
}
