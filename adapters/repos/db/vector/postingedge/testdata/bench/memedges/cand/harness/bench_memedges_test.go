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
	"context"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/entities/concurrency"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// The measure of the index in memory (memedges-diag/brief-impl.md, the
// amendment 1 of its pre-registration and the user's change of 4 December at
// 11:28), in the process that grew the index, once it settled, with
// PE_INPROC=1 (memInProc): the heap after two collections, with the split of
// what the index keeps (Persistent.memHeap); the quality points, ef 160 among
// them, the warm ones in two passes, the second kept; with PE_COLD=1, cold
// queries one at a time, the files of the index evicted from the page cache
// before each; then the index closed and opened again in this process, the
// time until nothing is pending (the whole healing again), a probe insert
// that waits for the brake, the points at ef 160 midway, and the heap, the
// points and the cold queries once more.

// memHeapMeasure is the heap of the process at one moment, after two
// collections, with what the index counts it keeps.
type memHeapMeasure struct {
	HeapAlloc uint64            `json:"heapAlloc"`
	HeapInuse uint64            `json:"heapInuse"`
	HeapSys   uint64            `json:"heapSys"`
	Sys       uint64            `json:"sys"`
	NumGC     uint32            `json:"numGC"`
	Footprint uint64            `json:"physFootprint"`
	Index     persistentMemHeap `json:"index"`
}

func memHeapNow(t *testing.T, p *Persistent) memHeapMeasure {
	t.Helper()
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	m := memHeapMeasure{HeapAlloc: ms.HeapAlloc, HeapInuse: ms.HeapInuse, HeapSys: ms.HeapSys, Sys: ms.Sys, NumGC: ms.NumGC}
	if usage, err := readNightRusage(); err == nil {
		m.Footprint = usage.Footprint
	}
	if p != nil {
		m.Index = p.memHeap()
	}
	return m
}

// memStoreFlush is the index and the memtables of its store flushed before a
// heap measure taken after the index settled (the coordinator's change of 4
// December at 21:0x, from the heap profiles of m1m-switch2): the rows the
// dump writes stay in the memtables until a flush, and a heap taken with them
// in counts them as the index's. Unflushed is the heap with the memtables as
// they were, after two collections; the measure it goes with is taken after
// the flush, and the one less the other is what the memtables held in the
// heap. WALBytes is what the write-ahead logs of the store held before the
// flush, in WALs files: the content of the memtables, as written to disk.
type memStoreFlush struct {
	Unflushed memHeapMeasure `json:"unflushed"`
	WALBytes  int64          `json:"walBytes"`
	WALs      int            `json:"wals"`
	Seconds   float64        `json:"flushSeconds"`
}

// memWALBytes sums the write-ahead logs of the store of the index in dir.
func memWALBytes(dir string) (bytes int64, files int, err error) {
	err = filepath.WalkDir(filepath.Join(dir, "lsm"), func(_ string, d os.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".wal") {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		bytes += info.Size()
		files++
		return nil
	})
	return bytes, files, err
}

// memHeapFlushed is memHeapNow once the index and the memtables of its store
// are flushed, with the heap before the flush and what the write-ahead logs
// held.
func memHeapFlushed(t *testing.T, env *memEnv, p *Persistent, st *nightStore, at string) (memHeapMeasure, *memStoreFlush) {
	t.Helper()
	f := &memStoreFlush{Unflushed: memHeapNow(t, p)}
	var err error
	f.WALBytes, f.WALs, err = memWALBytes(env.dir)
	require.NoError(t, err)
	clock := time.Now()
	require.NoError(t, p.Flush())
	require.NoError(t, st.store.FlushMemtables(env.ctx))
	f.Seconds = time.Since(clock).Seconds()
	heap := memHeapNow(t, p)
	t.Logf("%s: the store flushed in %.2f s; the heap %.1f MB allocated before the flush, with %d write-ahead logs of "+
		"%.1f MB, and %.1f MB after it (%.1f MB let go)", at, f.Seconds, mb(f.Unflushed.HeapAlloc), f.WALs,
		mb(f.WALBytes), mb(heap.HeapAlloc), mb(int64(f.Unflushed.HeapAlloc)-int64(heap.HeapAlloc)))
	return heap, f
}

// memColdPoint is cold queries at one ef, one at a time, every file the
// search may read evicted from the page cache before each.
type memColdPoint struct {
	Ef      int     `json:"ef"`
	Queries int     `json:"queries"`
	Recall  float64 `json:"recall"`
	P50     float64 `json:"p50ms"`
	P99     float64 `json:"p99ms"`
	Mean    float64 `json:"meanms"`
	// What the system counted as read from disk, and the page-ins, a query.
	BytesRead float64 `json:"diskBytesReadPerQuery"`
	Pageins   float64 `json:"pageinsPerQuery"`
	// The exact vectors a query read in its rescore, and its time.
	Rescored  float64 `json:"rescoredPerQuery"`
	RescoreMs float64 `json:"rescoreMsPerQuery"`
	// Pages resident after the eviction before the first query, of how many,
	// and the mean time of an eviction.
	Resident     int     `json:"residentAfterEviction"`
	Pages        int     `json:"pages"`
	EvictSeconds float64 `json:"evictSecondsMean"`
	Files        int     `json:"files"`
}

// memPhase is the measure of the index at one moment: settled after the
// ingest, or healed again after a reopen.
type memPhase struct {
	// Heap is taken once the store is flushed (StoreFlush).
	Heap       memHeapMeasure `json:"heap"`
	StoreFlush *memStoreFlush `json:"storeFlush,omitempty"`
	Points     *heal1mAfter   `json:"points,omitempty"`
	Cold       []memColdPoint `json:"cold,omitempty"`
}

// memProbe is the insert that comes right after the reopen: the normalized
// mean of two vectors of the base, under a doc id no row has, held by the
// brake until the healing has room for it, and deleted once in.
type memProbe struct {
	DocID uint64 `json:"docID"`
	// HeldSeconds is the time its Add took; AddedAtSeconds when it returned,
	// and FirstAdmitSeconds when the brake first let a vector in, both from
	// the start of the open.
	HeldSeconds       float64 `json:"heldSeconds"`
	AddedAtSeconds    float64 `json:"addedAtSeconds"`
	FirstAdmitSeconds float64 `json:"firstAdmitSeconds"`
	Err               string  `json:"err,omitempty"`
}

// memMidway is the queries at ef 160 run once what is pending of the healing
// again fell to half of what it was right after the open, with 8 threads,
// while the healing goes on.
type memMidway struct {
	AtSeconds      float64     `json:"atSeconds"`
	Pending        int64       `json:"pending"`
	InitialPending int64       `json:"initialPending"`
	Point          heal1mPoint `json:"point"`
	Seconds        float64     `json:"seconds"`
}

// memReopen is the index closed and opened again in the process that grew it.
type memReopen struct {
	ClosedHeap     memHeapMeasure `json:"closedHeap"`
	OpenSeconds    float64        `json:"openSeconds"`
	InitialPending int64          `json:"initialPending"`
	// From the start of the open: when the recent vectors fell to 0, and
	// when nothing was pending (the whole healing again, the interference of
	// the midway queries in it).
	RecentZeroSeconds  float64        `json:"recentZeroSeconds"`
	PendingZeroSeconds float64        `json:"pendingZeroSeconds"`
	TimedOut           bool           `json:"timedOut,omitempty"`
	CPUSeconds         float64        `json:"cpuSeconds"`
	Cores              float64        `json:"cores"`
	CPUMsPerVector     float64        `json:"cpuMsPerVector"`
	Marks              []heal1mMark   `json:"marks"`
	HealCounts         any            `json:"healCounts,omitempty"`
	Probe              memProbe       `json:"probe"`
	Midway             *memMidway     `json:"midway,omitempty"`
	Healed             memPhase       `json:"healed"`
	StoreReads         int64          `json:"storeReadsSinceOpen"`
	StoreReadBytes     int64          `json:"storeReadBytesSinceOpen"`
	Samples            []heal1mSample `json:"samples"`
}

// memInProcResult is what PE_INPROC adds to the result of the grow.
type memInProcResult struct {
	RowEdges bool       `json:"rowEdges"`
	Settled  memPhase   `json:"settled"`
	Reopen   *memReopen `json:"reopen,omitempty"`
	// DumpReopen is B of the dump (memedges-diag/brief-dump.md): the control
	// laid out by posting closed in order and opened again from its dump.
	DumpReopen *memDumpReopen `json:"dumpReopen,omitempty"`
	// Switch is the switch to rows (PE_SWITCH, memedges-diag/brief-switch.md),
	// in place of B.
	Switch  *memSwitch `json:"switch,omitempty"`
	Seconds float64    `json:"seconds"`
	// Of the experiments on the search of an insert (bench_exp_test.go):
	// PlanCounts is the work of the searches of PE_PLAN_COUNTS plans, and
	// QuerySources the points with a limit of sources in the queries
	// (PE_POINTS_QUERY_SOURCES).
	PlanCounts   *expPlanCounts `json:"planCounts,omitempty"`
	QuerySources *heal1mAfter   `json:"querySources,omitempty"`
}

// memEnv is what memInProc needs of the grow.
type memEnv struct {
	ctx       context.Context
	dir       string
	logger    logrus.FieldLogger
	uc        ent.UserConfig
	queries   [][]float32
	shipped   [][]uint64
	trainRows int
	present   int
	truth     *heal1mTruth
	threads   int
	qbudget   int
	settleMax time.Duration
	healSet   any
	// vector reads a row of the dataset; base are two rows of the base.
	vector  func(row uint64) ([]float32, error)
	base    [2]uint64
	write   func()
	result  *memInProcResult
	healing bool
	// phases follows the phases of the run (bench_memedges_phases_test.go).
	phases *memPhases
}

// memWant is the truth of every query over the vectors in, and whether the
// index holds every row (the recall is then against what the dataset ships).
func memWant(env *memEnv) ([][]uint64, bool) {
	want := make([][]uint64, len(env.queries))
	var near []heal1mRecord
	for q := range want {
		near = env.truth.nearest(q, env.present, near)
		for _, r := range near {
			want[q] = append(want[q], uint64(r.row))
		}
	}
	return want, env.present == env.trainRows
}

// memScore is the recall of the answers, against the truth over the vectors
// in or what the dataset ships.
func memScore(env *memEnv, want [][]uint64, full bool, ids [][]uint64) (recall, records, dataset float64) {
	hits, truths, shippedHits := 0, 0, 0
	for q := range ids {
		truths += len(want[q])
		for _, w := range want[q] {
			if slices.Contains(ids[q], w) {
				hits++
			}
		}
		for _, w := range env.shipped[q] {
			if slices.Contains(ids[q], w) {
				shippedHits++
			}
		}
	}
	records = float64(hits) / float64(max(truths, 1))
	recall = records
	if full {
		dataset = float64(shippedHits) / float64(len(ids)*heal1mK)
		recall = dataset
	}
	return recall, records, dataset
}

// memAt searches every query at an ef with the given threads, as the points
// step does (TestHeal1MPoints), with the rescore of every query.
func memAt(t *testing.T, env *memEnv, p *Persistent, want [][]uint64, full bool, ef, threads int) heal1mPoint {
	t.Helper()
	searching := env.uc
	searching.EF = ef
	require.NoError(t, p.UpdateUserConfig(searching, func() {}))
	qctx := concurrency.CtxWithBudget(env.ctx, env.qbudget)
	stats := make([]diskSearchStats, len(env.queries))
	ids := make([][]uint64, len(env.queries))
	latencies := make([]float64, len(env.queries))
	errs := make([]error, threads)
	var next atomic.Int64
	var wg sync.WaitGroup
	clock := time.Now()
	for worker := range threads {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			for {
				q := int(next.Add(1)) - 1
				if q >= len(env.queries) {
					return
				}
				start := time.Now()
				found, err := heal1mSearch(qctx, p, env.queries[q], heal1mK, &stats[q])
				latencies[q] = heal1mMs(time.Since(start))
				if err != nil {
					errs[worker] = err
					return
				}
				ids[q] = found
			}
		}, env.logger)
	}
	wg.Wait()
	wall := time.Since(clock)
	for _, err := range errs {
		require.NoError(t, err)
	}
	point := heal1mPoint{Value: ef}
	point.Recall, point.RecordsRecall, point.DatasetRecall = memScore(env, want, full, ids)
	var loads, rounds, members, rescored, rescoreMs float64
	for q := range env.queries {
		loads += float64(stats[q].Postings)
		rounds += float64(stats[q].Rounds)
		members += float64(stats[q].Members)
		rescored += float64(stats[q].Rescored)
		rescoreMs += heal1mMs(stats[q].RescoreTime)
	}
	nq := float64(len(env.queries))
	loads, rounds, members, rescored, rescoreMs = loads/nq, rounds/nq, members/nq, rescored/nq, rescoreMs/nq
	point.Loads, point.Rounds, point.Members, point.Rescored, point.RescoreMs = &loads, &rounds, &members, &rescored, &rescoreMs
	point.P50, point.P95, point.P99, point.Mean, _ = heal1mPercentiles(latencies)
	point.QPS = nq / wall.Seconds()
	return point
}

// memPoints finds the smallest ef at 0.95 and at 0.99 as the points step does,
// one pass an ef, and then runs those two and ef 160 twice each, warm, and
// keeps the second pass of each.
func memPoints(t *testing.T, env *memEnv, p *Persistent, at string) *heal1mAfter {
	t.Helper()
	want, full := memWant(env)
	after := &heal1mAfter{
		Param: "ef", RecallBasis: "the truth over the vectors in", Present: env.present, Queries: len(env.queries),
		Threads: env.threads, Budget: env.qbudget, Heal: env.healSet,
	}
	if full {
		after.RecallBasis = "the neighbours the dataset ships"
	}
	begin := time.Now()
	one := func(ef int) heal1mPoint {
		point := memAt(t, env, p, want, full, ef, env.threads)
		after.Tried = append(after.Tried, point)
		return point
	}
	warm := func(ef int) heal1mPoint {
		one(ef)
		point := one(ef)
		t.Logf("%s ef %d, warm: recall %.4f, %.2f loads, %.1f rescored (%.3f ms), p50 %.2f ms, p99 %.2f, %.0f qps", at, ef,
			point.Recall, *point.Loads, *point.Rescored, *point.RescoreMs, point.P50, point.P99, point.QPS)
		return point
	}
	for _, target := range []float64{0.95, 0.99} {
		low, high := heal1mK-1, heal1mK
		reached := one(high)
		for reached.Recall < target && high <= 4096 {
			low, high = high, 2*high
			if high > 4096 {
				break
			}
			reached = one(high)
		}
		if reached.Recall < target {
			t.Logf("%s recall %.2f: not reached at ef 4096", at, target)
			after.Points = append(after.Points, heal1mPoint{Target: target})
			continue
		}
		for high-low > 1 {
			mid := (low + high) / 2
			if point := one(mid); point.Recall >= target {
				high = mid
			} else {
				low = mid
			}
		}
		point := warm(high)
		point.Target, point.Reached = target, point.Recall >= target
		after.Points = append(after.Points, point)
	}
	point := warm(160)
	after.Points = append(after.Points, point)
	after.Seconds = time.Since(begin).Seconds()
	return after
}

// memColdFiles is the files a search of the index may read: the segments of
// the bucket of the postings, and the file of the exact vectors.
func memColdFiles(t *testing.T, p *Persistent) []string {
	t.Helper()
	p.mu.RLock()
	defer p.mu.RUnlock()
	segments, err := filepath.Glob(filepath.Join(p.g.postings.Bucket.GetDir(), "*.db"))
	require.NoError(t, err)
	return append(segments, p.g.vectors.Name())
}

// memCold runs cold queries at the efs of the 0.95 and the 0.99 points, one at
// a time, every file the search may read evicted before each (memEvictAll,
// bench_memedges_cold_test.go): PE_COLD_QUERIES of them, 200 by default.
func memCold(t *testing.T, env *memEnv, p *Persistent, points *heal1mAfter, at string) []memColdPoint {
	t.Helper()
	count := min(int(nightEnvInt(t, "PE_COLD_QUERIES", 200)), len(env.queries))
	want, full := memWant(env)
	var efs []int
	for _, point := range points.Points {
		if point.Target > 0 && point.Reached {
			efs = append(efs, point.Value)
		}
	}
	qctx := concurrency.CtxWithBudget(env.ctx, env.qbudget)
	var out []memColdPoint
	for _, ef := range efs {
		searching := env.uc
		searching.EF = ef
		require.NoError(t, p.UpdateUserConfig(searching, func() {}))
		files := memColdFiles(t, p)
		cp := memColdPoint{Ef: ef, Queries: count, Files: len(files)}
		ids := make([][]uint64, count)
		latencies := make([]float64, count)
		var evict time.Duration
		var bytesRead, pageins uint64
		var rescored, rescoreMs float64
		for q := range count {
			clock := time.Now()
			resident, pages, err := memEvictAll(files)
			require.NoError(t, err)
			evict += time.Since(clock)
			if q == 0 {
				cp.Resident, cp.Pages = resident, pages
			}
			before, err := readNightRusage()
			require.NoError(t, err)
			var stats diskSearchStats
			start := time.Now()
			found, err := heal1mSearch(qctx, p, env.queries[q], heal1mK, &stats)
			latencies[q] = heal1mMs(time.Since(start))
			require.NoError(t, err)
			after, err := readNightRusage()
			require.NoError(t, err)
			ids[q] = found
			bytesRead += after.BytesRead - before.BytesRead
			pageins += after.Pageins - before.Pageins
			rescored += float64(stats.Rescored)
			rescoreMs += heal1mMs(stats.RescoreTime)
		}
		wantSome := want[:count]
		envSome := *env
		envSome.shipped = env.shipped[:count]
		cp.Recall, _, _ = memScore(&envSome, wantSome, full, ids)
		cp.P50, _, cp.P99, cp.Mean, _ = heal1mPercentiles(latencies)
		cp.BytesRead, cp.Pageins = float64(bytesRead)/float64(count), float64(pageins)/float64(count)
		cp.Rescored, cp.RescoreMs = rescored/float64(count), rescoreMs/float64(count)
		cp.EvictSeconds = evict.Seconds() / float64(count)
		t.Logf("%s cold ef %d: %d queries, recall %.4f, p50 %.2f ms, p99 %.2f, %.0f KB read and %.1f page-ins a query, "+
			"%.1f rescored (%.2f ms); %d of %d pages resident after the eviction, %.3f s an eviction", at, ef, count,
			cp.Recall, cp.P50, cp.P99, cp.BytesRead/1024, cp.Pageins, cp.Rescored, cp.RescoreMs, cp.Resident, cp.Pages,
			cp.EvictSeconds)
		out = append(out, cp)
	}
	searching := env.uc
	require.NoError(t, p.UpdateUserConfig(searching, func() {}))
	return out
}

// memMeasure is the phase of an index that settled: the heap, the points and,
// with PE_COLD, the cold queries, with the cycles of the store stopped.
func memMeasure(t *testing.T, env *memEnv, p *Persistent, st *nightStore, at string) memPhase {
	t.Helper()
	for _, m := range st.managers {
		require.True(t, <-m.Stop(env.ctx), "%s: a cycle of the store kept running", at)
	}
	defer func() {
		for _, m := range st.managers {
			m.Start()
		}
	}()
	var phase memPhase
	phase.Heap, phase.StoreFlush = memHeapFlushed(t, env, p, st, at)
	// With PE_SWITCH_PROFILE, the heap profile of the moment
	// (bench_memedges_switch_test.go).
	memHeapProfile(t, strings.ReplaceAll(at, " ", "-"))
	t.Logf("%s heap: %.1f MB allocated, %.1f MB in use; the index: routing codes %.1f MB, scan codes %.1f MB, lists "+
		"%.1f MB, kept estimators %.1f MB (at most %.1f MB), members %.1f MB", at, mb(phase.Heap.HeapAlloc),
		mb(phase.Heap.HeapInuse), mb(phase.Heap.Index.RoutingCodeBytes), mb(phase.Heap.Index.Mem.CodeBytes),
		mb(phase.Heap.Index.Mem.ListBytes), mb(phase.Heap.Index.KeptEstimatorBytes),
		mb(phase.Heap.Index.KeptEstimatorPeakBytes), mb(phase.Heap.Index.Mem.MemberBytes))
	env.write()
	phase.Points = memPoints(t, env, p, at)
	env.write()
	if os.Getenv("PE_COLD") != "" {
		phase.Cold = memCold(t, env, p, phase.Points, at)
	}
	return phase
}

func mb[T int64 | uint64 | int](x T) float64 { return float64(x) / (1 << 20) }

// memInProc measures the index in the process that grew it, once settled, and
// then closes it, opens it again and measures it once healed again (the
// reopen of an index in memory heals every vector; that of the rows mode,
// which keeps its edges, has nothing to heal). pp and sst are the index and
// its store of the grow, which it replaces with those it opens; shut closes
// them.
func memInProc(t *testing.T, env *memEnv, pp **Persistent, sst **nightStore, shut func()) {
	t.Helper()
	begin := time.Now()
	res := env.result
	env.phases.enter("points")
	res.Settled = memMeasure(t, env, *pp, *sst, "settled")
	env.write()
	// The experiments on the search of an insert, after the measure of
	// always and before the index is closed (bench_exp_test.go): nothing
	// without their variables.
	res.PlanCounts = expCountPlans(t, env, *pp)
	res.QuerySources = expQuerySources(t, env, *pp)
	env.write()

	if !env.healing {
		// The control: laid out by posting it dumps its lists, and is closed
		// in order and opened again from the dump (B), or, with PE_SWITCH,
		// switched to rows in this process (bench_memedges_switch_test.go),
		// or, with PE_REOPEN_SWITCH, both: B, and then the index B opened
		// again switched to rows (run a) of memedges-diag/brief-10m.md); in
		// pages nothing would build its lists again, and it is not opened
		// again.
		_, _, dumps := (*pp).dumpCounts()
		switch {
		case dumps && os.Getenv("PE_REOPEN_SWITCH") != "":
			memReopenDump(t, env, pp, sst, shut)
			memSwitchToRows(t, env, *pp, *sst, shut)
		case dumps && os.Getenv("PE_SWITCH") != "":
			memSwitchToRows(t, env, *pp, *sst, shut)
		case dumps:
			memReopenDump(t, env, pp, sst, shut)
		default:
			env.phases.enter("close")
			shut()
		}
		res.Seconds = time.Since(begin).Seconds()
		env.write()
		return
	}
	env.phases.enter("close")
	shut()
	reopen := &memReopen{ClosedHeap: memHeapNow(t, nil)}
	res.Reopen = reopen
	t.Logf("closed: %.1f MB allocated", mb(reopen.ClosedHeap.HeapAlloc))
	st := openNightStore(t, env.dir, env.logger, true)
	*sst = st
	cfg, _ := heal1mConfig(t, st, env.dir, env.logger)
	// The index opens again healing as ever, a mass load's too.
	cfg.healPaused = false
	env.phases.enter("reopen")
	startMark := heal1mMarkNow(t, begin, time.Now(), int64(env.present), env.dir, nil)
	openAt := time.Now()
	p, err := Open(cfg, env.uc, st.store)
	require.NoError(t, err)
	*pp = p
	reopen.OpenSeconds = time.Since(openAt).Seconds()
	since := func() float64 { return time.Since(openAt).Seconds() }
	heapOpen := p.memHeap()
	reopen.InitialPending = p.healPending().total()
	t.Logf("reopened in %.1f s: %d pending", reopen.OpenSeconds, reopen.InitialPending)

	// The probe: an insert right after the open.
	a, err := env.vector(env.base[0])
	require.NoError(t, err)
	b, err := env.vector(env.base[1])
	require.NoError(t, err)
	mean := make([]float32, len(a))
	for i := range mean {
		mean[i] = (a[i] + b[i]) / 2
	}
	probe := &reopen.Probe
	probe.DocID = uint64(env.trainRows)
	probed := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(probed)
		start := time.Now()
		err := p.Add(env.ctx, probe.DocID, distancer.Normalize(mean))
		probe.HeldSeconds, probe.AddedAtSeconds = time.Since(start).Seconds(), since()
		if err != nil {
			probe.Err = err.Error()
		}
	}, env.logger)

	// What is pending is counted in the open: an index in memory has every
	// vector recent once Open returns, and one of the rows mode, settled
	// before it closed, nothing.
	deadline := openAt.Add(env.settleMax)
	lastLog := time.Now()
	for {
		pending := p.healPending().total()
		if recent, _, _ := heal1mHealing(p); recent == 0 && reopen.RecentZeroSeconds == 0 {
			reopen.RecentZeroSeconds = since()
		}
		if pending == 0 {
			break
		}
		if reopen.Midway == nil && pending*2 <= reopen.InitialPending {
			want, full := memWant(env)
			mid := &memMidway{AtSeconds: since(), Pending: pending, InitialPending: reopen.InitialPending}
			clock := time.Now()
			mid.Point = memAt(t, env, p, want, full, 160, env.threads)
			mid.Seconds = time.Since(clock).Seconds()
			reopen.Midway = mid
			searching := env.uc
			require.NoError(t, p.UpdateUserConfig(searching, func() {}))
			t.Logf("midway, %.1f s after the open, %d pending of %d: ef 160 recall %.4f, %.2f loads, %.0f qps, %.1f s",
				mid.AtSeconds, pending, reopen.InitialPending, mid.Point.Recall, *mid.Point.Loads, mid.Point.QPS, mid.Seconds)
		}
		if time.Now().After(deadline) {
			reopen.TimedOut = true
			t.Logf("NOT HEALED AGAIN: %d pending %s after the open", pending, env.settleMax)
			break
		}
		if time.Since(lastLog) >= time.Minute {
			t.Logf("%s healing again: %d pending", time.Now().Format("15:04:05"), pending)
			lastLog = time.Now()
		}
		reopen.Samples = append(reopen.Samples, heal1mSample{Seconds: since(), Backlog: pending})
		time.Sleep(20 * time.Millisecond)
	}
	reopen.PendingZeroSeconds = since()
	endMark := heal1mMarkNow(t, begin, time.Now(), int64(env.present), env.dir, nil)
	reopen.Marks = []heal1mMark{startMark, endMark}
	cpu := float64(heal1mCPU(endMark)-heal1mCPU(startMark)) / 1e9
	reopen.CPUSeconds, reopen.Cores = cpu, cpu/max(endMark.Seconds-startMark.Seconds, 1e-9)
	reopen.CPUMsPerVector = 1e3 * cpu / float64(max(env.present, 1))
	_, reopen.HealCounts, _ = heal1mHealing(p)
	if counts, ok := reopen.HealCounts.(growHealStats); ok && counts.BrakeFirstAdmit > 0 {
		probe.FirstAdmitSeconds = time.Unix(0, counts.BrakeFirstAdmit).Sub(openAt).Seconds()
	}
	t.Logf("healed again: pending 0 %.1f s after the open (recent 0 at %.1f s), %.1f s of CPU, %.2f cores, %.2f ms a vector",
		reopen.PendingZeroSeconds, reopen.RecentZeroSeconds, cpu, reopen.Cores, reopen.CPUMsPerVector)
	select {
	case <-probed:
	case <-time.After(env.settleMax):
		require.FailNow(t, "the probe insert did not return")
	}
	t.Logf("the probe: held %.2f s, in at %.1f s after the open; the brake first let a vector in at %.1f s; %s",
		probe.HeldSeconds, probe.AddedAtSeconds, probe.FirstAdmitSeconds, probe.Err)
	if probe.Err == "" {
		require.NoError(t, p.Delete(probe.DocID))
	}
	env.write()
	require.NoError(t, p.Settle(env.ctx))
	env.phases.enter("healedAgain")
	reopen.Healed = memMeasure(t, env, p, st, "healed again")
	heapNow := p.memHeap()
	reopen.StoreReads = heapNow.StoreReads - heapOpen.StoreReads
	reopen.StoreReadBytes = heapNow.StoreReadBytes - heapOpen.StoreReadBytes
	res.Seconds = time.Since(begin).Seconds()
	env.write()
}

// TestMemEdgesCountersRace, with PE_D1: the counters of the index, as the
// harness of heal1m reads them (heal1mCounters), next to the apply of blocks of
// the healing that writes them, in the rows mode, where they are written. Under
// the race detector, with heal1mCounters reading them with only the lock of
// the index held for reading, it reports a race (D1 of the audit); reading
// them with writeMu too, nothing.
func TestMemEdgesCountersRace(t *testing.T) {
	if os.Getenv("PE_D1") == "" {
		t.Skip("PE_D1 not set")
	}
	const total = persistentBase + 400
	f := newHealFixture(t, total, healConfig{workers: 2}, func(cfg *PersistentConfig) {
		cfg.noBackground = false
		cfg.rowEdges = true
	})
	f.add(t, 0, persistentBase)
	stop := make(chan struct{})
	var reads atomic.Int64
	read := make(chan error, 1)
	enterrors.GoWrapper(func() {
		defer close(read)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := heal1mCounters(f.index); err != nil {
				read <- err
				return
			}
			reads.Add(1)
		}
	}, testLogger())
	ctx := concurrentCtx()
	for start := persistentBase; start < total; start += 20 {
		end := min(start+20, total)
		require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(end-start, uint64(start)), f.vectors[start:end]))
	}
	require.NoError(t, f.index.Settle(ctx))
	close(stop)
	require.NoError(t, <-read)
	require.Positive(t, reads.Load())
	stats, _ := f.index.healStats()
	require.Positive(t, stats.Blocks, "blocks were applied next to the reads")
}

// memDumpReopen is B of the dump: the index closed in order, its dump at
// close timed, opened again in this process from the dump until it is
// searchable, the answers of the queries at ef 160 before and after, and the
// index measured again.
type memDumpReopen struct {
	// AtSettled is the counts of the dumps in the background up to the close.
	AtSettled growDumpStats `json:"atSettled"`
	// CloseSeconds is the whole close (flush, dump at close, store); Dump
	// the counts of the dumps after it, the dump at close among them
	// (ClosePostings, CloseBytes, CloseTimeNs).
	CloseSeconds float64       `json:"closeSeconds"`
	Dump         growDumpStats `json:"dump"`
	// ClosedHeap is the heap of the process with the index closed, after two
	// collections: the heap of the index is that of settled less this one
	// (the heap step of brief-phase6.md).
	ClosedHeap memHeapMeasure `json:"closedHeap"`
	// OpenSeconds is Open, the store aside, until it returns: the dump read
	// and what it did not have repaired, searchable; StoreSeconds is the
	// store opening before it.
	OpenSeconds  float64      `json:"openSeconds"`
	StoreSeconds float64      `json:"storeSeconds"`
	Load         growDumpLoad `json:"load"`
	// The answers of the queries at ef 160, before the close and after the
	// open: how many queries, and how many gave other ids.
	Ef      int `json:"ef"`
	Queries int `json:"queries"`
	Differ  int `json:"differ"`
	// Reopened is the index measured again: the heap, the points and the cold
	// queries.
	Reopened memPhase `json:"reopened"`
}

// memAnswers returns the ids every query finds at an ef, with the threads of
// the points.
func memAnswers(t *testing.T, env *memEnv, p *Persistent, ef int) [][]uint64 {
	t.Helper()
	searching := env.uc
	searching.EF = ef
	require.NoError(t, p.UpdateUserConfig(searching, func() {}))
	qctx := concurrency.CtxWithBudget(env.ctx, env.qbudget)
	ids := make([][]uint64, len(env.queries))
	errs := make([]error, env.threads)
	var next atomic.Int64
	var wg sync.WaitGroup
	for worker := range env.threads {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			for {
				q := int(next.Add(1)) - 1
				if q >= len(env.queries) {
					return
				}
				var stats diskSearchStats
				found, err := heal1mSearch(qctx, p, env.queries[q], heal1mK, &stats)
				if err != nil {
					errs[worker] = err
					return
				}
				ids[q] = found
			}
		}, env.logger)
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, p.UpdateUserConfig(env.uc, func() {}))
	return ids
}

// memReopenDump is B: the index, which dumps its lists, closed in order and
// opened again from its dump in this process.
func memReopenDump(t *testing.T, env *memEnv, pp **Persistent, sst **nightStore, shut func()) {
	t.Helper()
	const ef = 160
	r := &memDumpReopen{Ef: ef, Queries: len(env.queries)}
	env.result.DumpReopen = r
	prev := *pp
	r.AtSettled, _, _ = prev.dumpCounts()
	before := memAnswers(t, env, prev, ef)

	// The index the close lets go of: a closed Persistent has none, and
	// dumpCounts then reads no counts, those of the dump at close among them.
	// They are read of the index it was, which is held no longer than that.
	prev.mu.RLock()
	closing := prev.g
	prev.mu.RUnlock()

	env.phases.enter("close")
	clock := time.Now()
	shut()
	r.CloseSeconds = time.Since(clock).Seconds()
	r.Dump, _, _ = prev.dumpCounts()
	if closing != nil && closing.dumpDists != nil {
		r.Dump = closing.dumpStats()
	}
	closing = nil
	r.ClosedHeap = memHeapNow(t, nil)
	t.Logf("closed: %.1f MB allocated, against %.1f MB at settled: the index took %.1f MB", mb(r.ClosedHeap.HeapAlloc),
		mb(env.result.Settled.Heap.HeapAlloc), mb(env.result.Settled.Heap.HeapAlloc)-mb(r.ClosedHeap.HeapAlloc))
	t.Logf("closed in order in %.2f s: the dump at close wrote %d postings, %.1f MB, in %.2f s", r.CloseSeconds,
		r.Dump.ClosePostings, float64(r.Dump.CloseBytes)/1e6, r.Dump.CloseTime.Seconds())
	env.write()

	env.phases.enter("reopen")
	clock = time.Now()
	st := openNightStore(t, env.dir, env.logger, true)
	*sst = st
	r.StoreSeconds = time.Since(clock).Seconds()
	cfg, _ := heal1mConfig(t, st, env.dir, env.logger)
	clock = time.Now()
	p, err := Open(cfg, env.uc, st.store)
	require.NoError(t, err)
	r.OpenSeconds = time.Since(clock).Seconds()
	*pp = p
	_, r.Load, _ = p.dumpCounts()
	t.Logf("opened again from the dump in %.2f s (the store %.2f s before): %d lists loaded, %d dropped, %d edges dropped, "+
		"%d repaired in %.2f s", r.OpenSeconds, r.StoreSeconds, r.Load.ListsLoaded, r.Load.ListsDropped(),
		r.Load.EdgesNotLive+r.Load.EdgesStale, r.Load.Repaired, r.Load.RepairTime.Seconds())
	after := memAnswers(t, env, p, ef)
	for q := range before {
		if !slices.Equal(before[q], after[q]) {
			r.Differ++
		}
	}
	t.Logf("the %d queries at ef %d: %d give other answers after the open", r.Queries, ef, r.Differ)
	env.write()

	env.phases.enter("reopened")
	r.Reopened = memMeasure(t, env, p, st, "reopened")
	env.write()
}
