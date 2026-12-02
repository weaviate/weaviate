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

package hfresh

import (
	"bufio"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	"github.com/weaviate/weaviate/usecases/byteops"
)

// HFresh in the measure of the ingest at 1M with queries running
// (bench-report.md of feat/posting-edge-index, "El sanado por bloques en el
// índice real: el prototipo y su medida", 2 December), next to
// TestHeal1MGrow of the posting-edge package, whose JSON it writes and whose
// truth it reads (TestHeal1MTruth there).
//
// TestHFreshHeal1M is TestHFreshDiskInserts with the vectors in the order of
// the posting-edge harness and the queries of that harness: the exact
// vectors go to their bucket before the clock, then -bench.hfresh.writers
// goroutines add one vector at a time, in the PCG(1, 1) shuffle of the rows
// with the row as doc id, while one goroutine searches a fixed set of queries
// at a fixed pace with a fixed searchProbe, until the background queues of the
// index are empty. Then, untimed, the smallest searchProbe of 0.95 and 0.99
// with the rescore limit of the queries, as TestHFreshDiskBuild sweeps it,
// with the latencies.

var (
	healTruth   = flag.String("bench.heal.truth", "", "the truth of the queries TestHeal1MTruth of the posting-edge package wrote")
	healLabel   = flag.String("bench.heal.label", "hfresh", "the name of the run in its JSON")
	healN       = flag.Int("bench.heal.n", 0, "how many vectors of the order go in (0 = all)")
	healProbe   = flag.Int("bench.heal.probe", 145, "the searchProbe of the queries during the ingest")
	healRescore = flag.Int("bench.heal.rescore", 0, "the rescore limit of every query (0 = the default)")
	healPace    = flag.Float64("bench.heal.pace", 50, "queries started a second during the ingest (0 = back to back)")
	healQSet    = flag.Int("bench.heal.qset", 1000, "the queries are the first so many of the dataset")
	healQStart  = flag.Int("bench.heal.qstart", 10000, "the queries start once this many vectors are in")
	healMinFree = flag.Int("bench.heal.minfree", 3, "the GB the disk must keep free; under it the run stops")
	healThreads = flag.Int("bench.heal.threads", 8, "the queries at once of the sweep after the ingest")
	healStretch = flag.Int("bench.heal.stretch", 30, "the seconds between two lines of the log")
	healNoAfter = flag.Bool("bench.heal.noafter", false, "leave the sweep after the ingest out")
)

const (
	healK          = 10
	healTruthMagic = "H1MTRTH1"
)

// The JSON of the run, as TestHeal1MGrow of the posting-edge package writes
// it: the same names, field by field.

type healMark struct {
	Seconds     float64  `json:"seconds"`
	Inserted    int64    `json:"inserted"`
	UserNs      uint64   `json:"userNs"`
	SystemNs    uint64   `json:"systemNs"`
	ProcWritten uint64   `json:"processBytesWritten"`
	ProcRead    uint64   `json:"processBytesRead"`
	SysWritten  uint64   `json:"systemBytesWritten"`
	SysDrivers  []uint64 `json:"systemBytesWrittenByDriver"`
	Footprint   uint64   `json:"physFootprint"`
	FreeBytes   uint64   `json:"freeBytes"`
}

type healPhase struct {
	Phase    string   `json:"phase"`
	From     int64    `json:"from"`
	To       int64    `json:"to"`
	Queries  int      `json:"queries"`
	Truths   int      `json:"truths"`
	Hits     int      `json:"hits"`
	Recall   float64  `json:"recall"`
	InFlight int      `json:"inFlightHits"`
	P50      float64  `json:"p50ms"`
	P95      float64  `json:"p95ms"`
	P99      float64  `json:"p99ms"`
	Mean     float64  `json:"meanms"`
	Max      float64  `json:"maxms"`
	Loads    *float64 `json:"loads,omitempty"`
	Rounds   *float64 `json:"rounds,omitempty"`
}

type healPoint struct {
	Target        float64  `json:"target,omitempty"`
	Reached       bool     `json:"reached,omitempty"`
	Value         int      `json:"value"`
	Recall        float64  `json:"recall"`
	RecordsRecall float64  `json:"recordsRecall"`
	DatasetRecall float64  `json:"datasetRecall,omitempty"`
	Loads         *float64 `json:"loads,omitempty"`
	P50           float64  `json:"p50ms"`
	P95           float64  `json:"p95ms"`
	P99           float64  `json:"p99ms"`
	Mean          float64  `json:"meanms"`
	QPS           float64  `json:"qps"`
}

type healAfter struct {
	Param        string      `json:"param"`
	RecallBasis  string      `json:"recallBasis"`
	RescoreLimit int         `json:"rescoreLimit,omitempty"`
	Present      int         `json:"present"`
	Queries      int         `json:"queries"`
	Threads      int         `json:"threads"`
	Budget       int         `json:"budget"`
	Points       []healPoint `json:"points"`
	Tried        []healPoint `json:"tried"`
	Seconds      float64     `json:"seconds"`
	// MergeRounds is the searches at the default configuration and the waits
	// for the merges they left before the sweep, as TestHFreshDiskBuild does.
	MergeRounds int `json:"mergeRounds"`
}

type healSample struct {
	Seconds  float64 `json:"s"`
	Inserted int64   `json:"inserted"`
	Backlog  int64   `json:"backlog"`
}

type healResult struct {
	Label        string         `json:"label"`
	Kind         string         `json:"kind"`
	Dataset      string         `json:"dataset"`
	Vectors      int            `json:"vectors"`
	Base         int            `json:"base"`
	TimedVectors int            `json:"timedVectors"`
	Callers      int            `json:"callers"`
	BatchSize    int            `json:"batchSize"`
	Procs        int            `json:"procs"`
	Order        string         `json:"order"`
	Heal         map[string]any `json:"heal,omitempty"`

	QueryParam   string  `json:"queryParam"`
	QueryValue   int     `json:"queryValue"`
	RescoreLimit int     `json:"rescoreLimit,omitempty"`
	QueryBudget  int     `json:"queryBudget"`
	PaceQPS      float64 `json:"paceQPS"`
	QuerySet     int     `json:"querySet"`
	QueryStart   int     `json:"queryStart"`
	K            int     `json:"k"`

	BaseSeconds      float64 `json:"baseSeconds,omitempty"`
	InsertSeconds    float64 `json:"insertSeconds"`
	RoundSeconds     float64 `json:"roundSeconds,omitempty"`
	InsertsPerSecond float64 `json:"insertsPerSecond"`

	SettledBy              string  `json:"settledBy"`
	SettledSeconds         float64 `json:"settledSeconds"`
	SettledAfterLastInsert float64 `json:"settledAfterLastInsertSeconds"`
	SettleTimedOut         bool    `json:"settleTimedOut,omitempty"`

	Marks                      map[string]healMark `json:"marks"`
	CPUMsPerVector             float64             `json:"cpuMsPerVector"`
	CPUMsPerVectorToLastInsert float64             `json:"cpuMsPerVectorToLastInsert"`
	ProcessBytesPerVector      float64             `json:"processBytesWrittenPerVector"`
	SystemBytesPerVector       float64             `json:"systemBytesWrittenPerVector"`
	IndexCounters              map[string]any      `json:"indexCounters,omitempty"`
	HealCounts                 any                 `json:"healCounts,omitempty"`

	During              []healPhase  `json:"during"`
	DuringQueries       int          `json:"duringQueries"`
	QueriesAfterSettled int          `json:"queriesAfterSettled"`
	QueriesSkipped      int          `json:"queriesSkipped"`
	QueryBusySeconds    float64      `json:"queryBusySeconds"`
	Phantoms            int          `json:"phantoms"`
	Samples             []healSample `json:"samples"`

	SettleCallSeconds float64        `json:"settleCallSeconds,omitempty"`
	DirBytes          int64          `json:"dirBytes"`
	Extra             map[string]any `json:"extra,omitempty"`
	After             *healAfter     `json:"after,omitempty"`
	Done              bool           `json:"done"`
}

// The dataset, as the posting-edge harness reads it: meta.txt, train.f32 or
// train.embedded with a train_offset line, test.f32 and neighbors.i32.

func healShapes(dir string) (map[string][2]int, error) {
	meta, err := os.Open(filepath.Join(dir, "meta.txt"))
	if err != nil {
		return nil, err
	}
	defer meta.Close()
	shapes := map[string][2]int{}
	scanner := bufio.NewScanner(meta)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) != 3 {
			continue
		}
		a, errA := strconv.Atoi(fields[1])
		b, errB := strconv.Atoi(fields[2])
		if errA == nil && errB == nil {
			shapes[fields[0]] = [2]int{a, b}
		}
	}
	return shapes, scanner.Err()
}

// healQueries reads the first count queries, normalized, and the first k
// neighbours the dataset ships for each.
func healQueries(dir string, shapes map[string][2]int, count int) ([][]float32, [][]uint64, error) {
	test, neighbors := shapes["test"], shapes["neighbors"]
	if test[0] < count || neighbors[0] < count || neighbors[1] < healK {
		return nil, nil, errors.Errorf("%s: %d queries and %d by %d neighbours, %d asked for", dir, test[0], neighbors[0],
			neighbors[1], count)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "test.f32"))
	if err != nil {
		return nil, nil, err
	}
	dims := test[1]
	queries := make([][]float32, count)
	for q := range queries {
		vec := make([]float32, dims)
		byteops.CopyBytesToSlice(vec, raw[4*q*dims:4*(q+1)*dims])
		queries[q] = distancer.Normalize(vec)
	}
	raw, err = os.ReadFile(filepath.Join(dir, "neighbors.i32"))
	if err != nil {
		return nil, nil, err
	}
	width := neighbors[1]
	shipped := make([][]uint64, count)
	for q := range shipped {
		shipped[q] = make([]uint64, healK)
		for i := range shipped[q] {
			shipped[q][i] = uint64(binary.LittleEndian.Uint32(raw[4*(q*width+i):]))
		}
	}
	return queries, shipped, nil
}

// healTrain reads the rows of the dataset that go in, normalized, into a
// slice by row: a row that does not go in is nil.
func healTrain(dir string, shapes map[string][2]int, rows []uint64) ([][]float32, error) {
	shape := shapes["train"]
	path := filepath.Join(dir, "train.f32")
	if _, err := os.Stat(path); err != nil {
		path = filepath.Join(dir, "train.embedded")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	offset, dims := int64(shapes["train_offset"][0]), shape[1]
	needed := make([]bool, shape[0])
	for _, row := range rows {
		needed[row] = true
	}
	train := make([][]float32, shape[0])
	const chunk = 4096
	size := 4 * dims
	buf := make([]byte, chunk*size)
	for from := 0; from < shape[0]; from += chunk {
		upto := min(from+chunk, shape[0])
		if !slices.Contains(needed[from:upto], true) {
			continue
		}
		part := buf[:(upto-from)*size]
		if _, err := file.ReadAt(part, offset+int64(from)*int64(size)); err != nil {
			return nil, errors.Wrapf(err, "read train rows %d to %d", from, upto)
		}
		for row := from; row < upto; row++ {
			if !needed[row] {
				continue
			}
			vec := make([]float32, dims)
			byteops.CopyBytesToSlice(vec, part[(row-from)*size:(row-from+1)*size])
			distancer.NormalizeInPlace(vec)
			train[row] = vec
		}
	}
	return train, nil
}

// healOrder is nightOrder of the posting-edge harness: the order the rows go
// in.
func healOrder(rows int) []uint64 {
	order := make([]uint64, rows)
	for i := range order {
		order[i] = uint64(i)
	}
	rand.New(rand.NewPCG(1, 1)).Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	return order
}

type healRecord struct {
	pos, row uint32
	dist     float32
}

type healTruthFile struct {
	rows, covered, k int
	records          [][]healRecord
}

func (tr *healTruthFile) nearest(q, present int, into []healRecord) []healRecord {
	into = into[:0]
	for _, r := range tr.records[q] {
		if int(r.pos) >= present {
			break
		}
		into = append(into, r)
	}
	slices.SortFunc(into, func(a, b healRecord) int { return cmp.Compare(a.dist, b.dist) })
	if len(into) > tr.k {
		into = into[:tr.k]
	}
	return into
}

func healReadTruth(path string) (*healTruthFile, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(raw) < len(healTruthMagic)+16 || string(raw[:len(healTruthMagic)]) != healTruthMagic {
		return nil, errors.Errorf("%s is not a file of TestHeal1MTruth", path)
	}
	at := len(healTruthMagic)
	next := func() (uint32, error) {
		if at+4 > len(raw) {
			return 0, errors.Errorf("%s ends at byte %d, in the middle", path, at)
		}
		v := binary.LittleEndian.Uint32(raw[at:])
		at += 4
		return v, nil
	}
	var head [4]uint32
	for i := range head {
		if head[i], err = next(); err != nil {
			return nil, err
		}
	}
	tr := &healTruthFile{k: int(head[1]), rows: int(head[2]), covered: int(head[3]), records: make([][]healRecord, head[0])}
	for q := range tr.records {
		count, err := next()
		if err != nil {
			return nil, err
		}
		tr.records[q] = make([]healRecord, count)
		for i := range tr.records[q] {
			r := &tr.records[q][i]
			if r.pos, err = next(); err != nil {
				return nil, err
			}
			if r.row, err = next(); err != nil {
				return nil, err
			}
			bits, err := next()
			if err != nil {
				return nil, err
			}
			r.dist = math.Float32frombits(bits)
		}
	}
	if at != len(raw) {
		return nil, errors.Errorf("%s has %d bytes past its last record", path, len(raw)-at)
	}
	return tr, nil
}

// healRusage is what the system accounted to this process so far
// (proc_pid_rusage, RUSAGE_INFO_V2), as readNightRusage of the posting-edge
// harness reads it.
type healRusage struct {
	bytesRead, bytesWritten, footprint, userNs, systemNs uint64
}

func healReadRusage() (healRusage, error) {
	const procInfoCallPidRusage, rusageInfoV2 = 9, 2
	var buf [256]byte
	_, _, errno := syscall.Syscall6(syscall.SYS_PROC_INFO, procInfoCallPidRusage, uintptr(os.Getpid()), rusageInfoV2, 0,
		uintptr(unsafe.Pointer(&buf[0])), 0)
	if errno != 0 {
		return healRusage{}, errors.Wrap(errno, "read the resource usage of the process")
	}
	word := func(i int) uint64 { return binary.LittleEndian.Uint64(buf[16+8*i:]) }
	ns := func(i int) uint64 {
		if runtime.GOARCH == "arm64" {
			return word(i) * 125 / 3
		}
		return word(i)
	}
	return healRusage{
		userNs: ns(0), systemNs: ns(1), footprint: word(7), bytesRead: word(16), bytesWritten: word(17),
	}, nil
}

var healIoregWrite = regexp.MustCompile(`"Bytes \(Write\)"=([0-9]+)`)

func healIoreg() ([]uint64, error) {
	out, err := exec.CommandContext(context.Background(), "ioreg", "-c", "IOBlockStorageDriver", "-r", "-w0").Output()
	if err != nil {
		return nil, errors.Wrap(err, "ioreg")
	}
	var drivers []uint64
	for _, match := range healIoregWrite.FindAllSubmatch(out, -1) {
		v, err := strconv.ParseUint(string(match[1]), 10, 64)
		if err != nil {
			return nil, err
		}
		drivers = append(drivers, v)
	}
	return drivers, nil
}

func healFree(dir string) (uint64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return st.Bavail * uint64(st.Bsize), nil
}

func healMarkNow(t *testing.T, begin, at time.Time, inserted int64, dir string, drivers []uint64) healMark {
	t.Helper()
	usage, err := healReadRusage()
	require.NoError(t, err)
	if drivers == nil {
		drivers, err = healIoreg()
		require.NoError(t, err)
	}
	free, err := healFree(dir)
	require.NoError(t, err)
	m := healMark{
		Seconds: at.Sub(begin).Seconds(), Inserted: inserted, UserNs: usage.userNs, SystemNs: usage.systemNs,
		ProcWritten: usage.bytesWritten, ProcRead: usage.bytesRead, SysDrivers: drivers, Footprint: usage.footprint,
		FreeBytes: free,
	}
	for _, d := range drivers {
		m.SysWritten += d
	}
	return m
}

func healCPU(m healMark) uint64 { return m.UserNs + m.SystemNs }

type healPacer struct {
	interval time.Duration
	next     time.Time
	skipped  int
}

func (pc *healPacer) wait(stop <-chan struct{}) bool {
	if pc.interval > 0 {
		now := time.Now()
		if pc.next.IsZero() {
			pc.next = now
		}
		if d := pc.next.Sub(now); d > 0 {
			timer := time.NewTimer(d)
			select {
			case <-stop:
				timer.Stop()
				return false
			case <-timer.C:
			}
		} else if late := -d; late >= pc.interval {
			missed := late / pc.interval
			pc.skipped += int(missed)
			pc.next = pc.next.Add(missed * pc.interval)
		}
		pc.next = pc.next.Add(pc.interval)
	}
	select {
	case <-stop:
		return false
	default:
		return true
	}
}

type healQuery struct {
	query          int32
	n              int8
	start, latency time.Duration
	present, upto  int64
	ids            [healK]uint64
}

func healPercentiles(ms []float64) (p50, p95, p99, mean, maxMs float64) {
	if len(ms) == 0 {
		return 0, 0, 0, 0, 0
	}
	sorted := slices.Clone(ms)
	slices.Sort(sorted)
	at := func(q float64) float64 {
		return sorted[max(0, min(len(sorted)-1, int(math.Ceil(q*float64(len(sorted))))-1))]
	}
	for _, v := range sorted {
		mean += v
	}
	return at(0.50), at(0.95), at(0.99), mean / float64(len(sorted)), sorted[len(sorted)-1]
}

func healMs(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// healDuring is heal1mDuring of the posting-edge harness: the recall of every
// query of the ingest against the vectors in when it started, a vector it
// found whose insert ran while it did counted in with its exact distance, by
// tenth of the vectors in, those after the last insert apart.
func healDuring(truth *healTruthFile, queries [][]float32, log []healQuery, pos []int32, n int, lastInsert time.Duration,
	train [][]float32,
) ([]healPhase, int, error) {
	provider := distancer.NewCosineDistanceProvider()
	type bucket struct {
		latencies    []float64
		hits, truths int
		inflight     int
	}
	buckets := make([]bucket, 11)
	phantoms := 0
	var near []healRecord
	for _, rec := range log {
		which := 10
		if rec.start < lastInsert {
			which = min(9, max(0, int(rec.present*10/int64(n))))
		}
		b := &buckets[which]
		b.latencies = append(b.latencies, healMs(rec.latency))
		near = truth.nearest(int(rec.query), int(rec.present), near)
		found := rec.ids[:rec.n]
		inflight := map[uint64]bool{}
		for _, id := range found {
			if id >= uint64(len(pos)) || pos[id] < 0 {
				phantoms++
				continue
			}
			at := int64(pos[id])
			switch {
			case at < rec.present:
			case at < rec.upto:
				d, err := provider.SingleDist(queries[rec.query], train[id])
				if err != nil {
					return nil, 0, err
				}
				near = append(near, healRecord{pos: uint32(at), row: uint32(id), dist: d})
				inflight[id] = true
			default:
				phantoms++
			}
		}
		if len(inflight) > 0 {
			slices.SortFunc(near, func(a, b healRecord) int { return cmp.Compare(a.dist, b.dist) })
			if len(near) > truth.k {
				near = near[:truth.k]
			}
		}
		b.truths += len(near)
		for _, r := range near {
			if slices.Contains(found, uint64(r.row)) {
				b.hits++
				if inflight[uint64(r.row)] {
					b.inflight++
				}
			}
		}
	}
	var phases []healPhase
	for which, b := range buckets {
		if len(b.latencies) == 0 {
			continue
		}
		ph := healPhase{Phase: "settling", Queries: len(b.latencies), Truths: b.truths, Hits: b.hits, InFlight: b.inflight}
		if which < 10 {
			ph.Phase = fmt.Sprintf("%d-%d%%", 10*which, 10*(which+1))
			ph.From, ph.To = int64(n)*int64(which)/10, int64(n)*int64(which+1)/10
		} else {
			ph.From, ph.To = int64(n), int64(n)
		}
		if b.truths > 0 {
			ph.Recall = float64(b.hits) / float64(b.truths)
		}
		ph.P50, ph.P95, ph.P99, ph.Mean, ph.Max = healPercentiles(b.latencies)
		phases = append(phases, ph)
	}
	return phases, phantoms, nil
}

// TestHFreshHeal1M grows HFresh by the inserts of -bench.hfresh.writers
// goroutines, in the order of the posting-edge harness, with the queries of
// that harness running, and writes -bench.hfresh.out.
func TestHFreshHeal1M(t *testing.T) {
	if *diskDataset == "" || *diskDir == "" || *healTruth == "" {
		t.Skip("no -bench.hfresh.dataset, -bench.hfresh.dir and -bench.heal.truth given")
	}
	require.NotEmpty(t, *diskOut, "TestHFreshHeal1M writes its result to -bench.hfresh.out")
	diskQuiet(t)
	ctx := context.Background()
	shapes, err := healShapes(*diskDataset)
	require.NoError(t, err)
	rows, dims := shapes["train"][0], shapes["train"][1]
	require.Positive(t, rows, "%s: no train line in meta.txt", *diskDataset)
	n := rows
	if *healN > 0 {
		n = min(n, *healN)
	}
	truth, err := healReadTruth(*healTruth)
	require.NoError(t, err)
	require.Equal(t, rows, truth.rows, "the truth is of another order")
	require.Equal(t, healK, truth.k)
	require.GreaterOrEqual(t, truth.covered, n, "the truth covers fewer places than go in")
	require.GreaterOrEqual(t, len(truth.records), *healQSet, "the truth has fewer queries")
	queries, shipped, err := healQueries(*diskDataset, shapes, *healQSet)
	require.NoError(t, err)
	order := healOrder(rows)[:n]
	pos := make([]int32, rows)
	for i := range pos {
		pos[i] = -1
	}
	for at, row := range order {
		pos[row] = int32(at)
	}
	clock := time.Now()
	train, err := healTrain(*diskDataset, shapes, order)
	require.NoError(t, err)
	t.Logf("read %d of %d rows in %s", n, rows, time.Since(clock).Round(time.Second))

	if entries, err := os.ReadDir(*diskDir); err == nil {
		require.Empty(t, entries, "%s is not empty: this test does not write over an index", *diskDir)
	}
	require.NoError(t, os.MkdirAll(*diskDir, 0o755))
	b := openDiskBench(t, *diskDir, dims, train, true, false, nil)
	closed := false
	defer func() {
		if !closed {
			b.close()
		}
	}()
	uc := ent.NewDefaultUserConfig()
	rescore := uc.RQ.RescoreLimit
	if *healRescore > 0 {
		rescore = *healRescore
	}
	b.setSearch(*healProbe, rescore)
	writers := *diskWriters
	if writers == 0 {
		writers = runtime.GOMAXPROCS(0)
	}
	result := &healResult{
		Label: *healLabel, Kind: "hfresh", Dataset: *diskDataset, Vectors: n, TimedVectors: n, Callers: writers,
		BatchSize: 1, Procs: runtime.GOMAXPROCS(0),
		Order: fmt.Sprintf("PCG(1, 1) shuffle of the %d rows, doc id = row", rows), QueryParam: "searchProbe",
		QueryValue: *healProbe, RescoreLimit: rescore, QueryBudget: *diskBudget, PaceQPS: *healPace, QuerySet: *healQSet,
		QueryStart: *healQStart, K: healK, Marks: map[string]healMark{},
		Extra: map[string]any{"backgroundWorkers": b.scheduler.Workers, "config": uc},
	}
	write := func() {
		out, err := json.MarshalIndent(result, "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(*diskOut, out, 0o644))
	}

	// The exact vectors, where a search reads them, out of the time.
	objects := b.store.Bucket(helpers.ObjectsBucketLSM)
	clock = time.Now()
	for _, row := range order {
		value := make([]byte, 4*dims)
		for i, x := range train[row] {
			binary.LittleEndian.PutUint32(value[4*i:], math.Float32bits(x))
		}
		require.NoError(t, objects.Put(diskObjectKey(row), value, lsmkv.WithSecondaryKey(0, diskDocIDKey(row))))
	}
	require.NoError(t, objects.FlushAndSwitch())
	result.Extra["objectsSeconds"] = time.Since(clock).Seconds()
	t.Logf("objects: %d vectors written in %s. The timed inserts start: %d writers, %d background workers, the "+
		"queries at searchProbe %d and rescoreLimit %d", n, time.Since(clock).Round(time.Second), writers,
		b.scheduler.Workers, *healProbe, rescore)

	// What is in: every place under the lowest one a writer holds, and under
	// next. A writer notes next before it takes a place, so that it never
	// holds one under what it noted.
	var next atomic.Int64
	holding := make([]atomic.Int64, writers)
	for w := range holding {
		holding[w].Store(math.MaxInt64)
	}
	present := func() int64 {
		floor := next.Load()
		for w := range holding {
			floor = min(floor, holding[w].Load())
		}
		return min(floor, int64(n))
	}
	minFree := uint64(*healMinFree) << 30
	var lowDisk atomic.Bool
	stop := make(chan struct{})
	var background sync.WaitGroup
	var qlog []healQuery
	var qerr error
	var skipped int
	var samples []healSample
	interval := time.Duration(0)
	if *healPace > 0 {
		interval = time.Duration(float64(time.Second) / *healPace)
	}
	stopBackground := func() {
		select {
		case <-stop:
		default:
			close(stop)
		}
		background.Wait()
	}
	defer stopBackground()

	drivers, err := healIoreg()
	require.NoError(t, err)
	begin := time.Now()
	result.Marks["start"] = healMarkNow(t, begin, begin, 0, *diskDir, drivers)
	background.Add(2)
	enterrors.GoWrapper(func() {
		defer background.Done()
		pacer := healPacer{interval: interval}
		defer func() { skipped = pacer.skipped }()
		for i := 0; ; i++ {
			for present() < int64(*healQStart) && present() < int64(n) {
				select {
				case <-stop:
					return
				case <-time.After(10 * time.Millisecond):
				}
			}
			if !pacer.wait(stop) {
				return
			}
			q := i % len(queries)
			rec := healQuery{query: int32(q), present: present()}
			clock := time.Now()
			rec.start = clock.Sub(begin)
			ids, _, err := b.search(ctx, queries[q], healK)
			rec.latency = time.Since(clock)
			rec.upto = min(next.Load(), int64(n))
			if err != nil {
				qerr = errors.Wrapf(err, "query %d at %s", q, rec.start)
				return
			}
			rec.n = int8(copy(rec.ids[:], ids))
			qlog = append(qlog, rec)
		}
	}, b.logger)
	enterrors.GoWrapper(func() {
		defer background.Done()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case now := <-tick.C:
				samples = append(samples, healSample{
					Seconds: now.Sub(begin).Seconds(), Inserted: present(), Backlog: b.index.taskQueue.Size(),
				})
				if free, err := healFree(*diskDir); err == nil && free < minFree {
					lowDisk.Store(true)
				}
			}
		}
	}, b.logger)

	eg := enterrors.NewErrorGroupWrapper(b.logger)
	for w := range writers {
		eg.Go(func() error {
			for {
				if lowDisk.Load() {
					return errors.Errorf("STOP: under %d GB free on the disk of %s", *healMinFree, *diskDir)
				}
				holding[w].Store(next.Load())
				i := next.Add(1) - 1
				if i >= int64(n) {
					holding[w].Store(math.MaxInt64)
					return nil
				}
				holding[w].Store(i)
				row := order[i]
				if err := b.index.Add(ctx, row, train[row]); err != nil {
					return errors.Wrapf(err, "insert %d (row %d)", i, row)
				}
				holding[w].Store(math.MaxInt64)
			}
		})
	}
	logDone := make(chan struct{})
	background.Add(1)
	enterrors.GoWrapper(func() {
		defer background.Done()
		tick := time.NewTicker(time.Duration(*healStretch) * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-logDone:
				return
			case <-stop:
				return
			case <-tick.C:
				free, _ := healFree(*diskDir)
				t.Logf("%s %d of %d in | %d waiting in the queues | %.1f GB free", time.Now().Format("15:04:05"),
					present(), n, b.index.taskQueue.Size(), float64(free)/1e9)
			}
		}
	}, b.logger)
	err = eg.Wait()
	lastAt := time.Now()
	close(logDone)
	if err != nil {
		stopBackground()
		t.Fatalf("inserts: %v", err)
	}
	result.Marks["lastInsert"] = healMarkNow(t, begin, lastAt, present(), *diskDir, nil)
	result.InsertSeconds = lastAt.Sub(begin).Seconds()
	result.InsertsPerSecond = float64(n) / result.InsertSeconds
	result.Extra["pendingAtLastInsert"] = b.pending()
	result.Extra["graphAtLastInsert"] = b.centroidGraph()
	write()
	t.Logf("last insert: %d vectors in %.1f s, %.0f a second", n, result.InsertSeconds, result.InsertsPerSecond)

	result.SettledBy = "the background queues empty (waitForMaintenance)"
	b.index.waitForMaintenance(t)
	settledAt := time.Now()
	result.Marks["settled"] = healMarkNow(t, begin, settledAt, present(), *diskDir, nil)
	stopBackground()
	require.NoError(t, qerr, "the queries")
	result.SettledSeconds = settledAt.Sub(begin).Seconds()
	result.SettledAfterLastInsert = settledAt.Sub(lastAt).Seconds()
	for len(qlog) > 0 && qlog[len(qlog)-1].start >= settledAt.Sub(begin) {
		qlog = qlog[:len(qlog)-1]
		result.QueriesAfterSettled++
	}
	result.QueriesSkipped, result.DuringQueries, result.Samples = skipped, len(qlog), samples
	for _, rec := range qlog {
		result.QueryBusySeconds += rec.latency.Seconds()
	}
	result.Extra["graphAtEmpty"] = b.centroidGraph()

	require.NoError(t, b.store.FlushMemtables(ctx))
	result.Marks["flushed"] = healMarkNow(t, begin, time.Now(), present(), *diskDir, nil)
	start, last, settled, flushed := result.Marks["start"], result.Marks["lastInsert"], result.Marks["settled"],
		result.Marks["flushed"]
	timed := float64(n)
	result.CPUMsPerVector = float64(healCPU(settled)-healCPU(start)) / 1e6 / timed
	result.CPUMsPerVectorToLastInsert = float64(healCPU(last)-healCPU(start)) / 1e6 / timed
	result.ProcessBytesPerVector = float64(flushed.ProcWritten-start.ProcWritten) / timed
	result.SystemBytesPerVector = float64(flushed.SysWritten-start.SysWritten) / timed
	result.Extra["postings"], result.Extra["entries"] = b.index.PostingSizes.Count(), b.index.PostingSizes.totalSize.Load()
	write()
	t.Logf("settled (%s) %.1f s after the start, %.1f s after the last insert | %.2f ms of CPU a vector | %.0f B written "+
		"a vector by the process, %.0f by the system | %d queries during, %d instants skipped", result.SettledBy,
		result.SettledSeconds, result.SettledAfterLastInsert, result.CPUMsPerVector, result.ProcessBytesPerVector,
		result.SystemBytesPerVector, len(qlog), skipped)

	result.During, result.Phantoms, err = healDuring(truth, queries, qlog, pos, n, lastAt.Sub(begin), train)
	require.NoError(t, err)
	for _, ph := range result.During {
		t.Logf("during %-8s: %6d queries, recall %.4f (%d hits on vectors in flight), p50 %.2f ms, p99 %.2f", ph.Phase,
			ph.Queries, ph.Recall, ph.InFlight, ph.P50, ph.P99)
	}
	write()

	if !*healNoAfter {
		result.After = healSweep(t, b, truth, queries, shipped, n, rows, rescore)
		write()
	}
	b.close()
	closed = true
	files, segments, err := diskFiles(*diskDir)
	require.NoError(t, err)
	result.Extra["files"], result.Extra["segments"] = files, segments
	for _, size := range files {
		result.DirBytes += size
	}
	result.Done = true
	write()
}

// healSweep finds, untimed, the smallest searchProbe that reaches 0.95 and
// 0.99 with the rescore limit of the queries, doubling and then halving as
// TestHFreshDiskBuild and TestNightPoints do, over the index as the ingest
// left it, with the latency of every query at 8 at once. First, as
// TestHFreshDiskBuild, the index is searched at the default configuration
// until no search leaves a merge to do.
func healSweep(t *testing.T, b *diskBench, truth *healTruthFile, queries [][]float32, shipped [][]uint64, present, rows,
	rescore int,
) *healAfter {
	ctx := context.Background()
	threads := *healThreads
	after := &healAfter{
		Param: "searchProbe", RecallBasis: "the truth over the vectors in", RescoreLimit: rescore, Present: present,
		Queries: len(queries), Threads: threads, Budget: *diskBudget,
	}
	if present == rows {
		after.RecallBasis = "the neighbours the dataset ships"
	}
	begin := time.Now()
	want := make([][]uint64, len(queries))
	var near []healRecord
	for q := range want {
		near = truth.nearest(q, present, near)
		for _, r := range near {
			want[q] = append(want[q], uint64(r.row))
		}
	}
	uc := ent.NewDefaultUserConfig()
	for ; after.MergeRounds < 20; after.MergeRounds++ {
		b.setSearch(int(uc.SearchProbe), uc.RQ.RescoreLimit)
		require.NoError(t, healSearchAll(b, queries))
		if b.index.taskQueue.Size() == 0 {
			break
		}
		b.index.waitForMaintenance(t)
	}
	at := func(probe int) healPoint {
		b.setSearch(probe, rescore)
		ids := make([][]uint64, len(queries))
		latencies := make([]float64, len(queries))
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
					if q >= len(queries) {
						return
					}
					start := time.Now()
					found, _, err := b.search(ctx, queries[q], healK)
					latencies[q] = healMs(time.Since(start))
					if err != nil {
						errs[worker] = err
						return
					}
					ids[q] = found
				}
			}, b.logger)
		}
		wg.Wait()
		wall := time.Since(clock)
		for _, err := range errs {
			require.NoError(t, err)
		}
		point := healPoint{Value: probe}
		hits, truths, shippedHits := 0, 0, 0
		for q := range queries {
			truths += len(want[q])
			for _, w := range want[q] {
				if slices.Contains(ids[q], w) {
					hits++
				}
			}
			for _, w := range shipped[q] {
				if slices.Contains(ids[q], w) {
					shippedHits++
				}
			}
		}
		point.RecordsRecall = float64(hits) / float64(truths)
		point.Recall = point.RecordsRecall
		if present == rows {
			point.DatasetRecall = float64(shippedHits) / float64(len(queries)*healK)
			point.Recall = point.DatasetRecall
		}
		point.P50, point.P95, point.P99, point.Mean, _ = healPercentiles(latencies)
		point.QPS = float64(len(queries)) / wall.Seconds()
		after.Tried = append(after.Tried, point)
		t.Logf("searchProbe %d, rescoreLimit %d: recall %.4f (%.4f against the truth, %.4f against the dataset), p50 %.2f "+
			"ms, p99 %.2f", probe, rescore, point.Recall, point.RecordsRecall, point.DatasetRecall, point.P50, point.P99)
		return point
	}
	for _, target := range []float64{0.95, 0.99} {
		low, high := healK-1, healK
		reached := at(high)
		for reached.Recall < target {
			low, high = high, 2*high
			if high > diskFullProbe {
				break
			}
			reached = at(high)
		}
		if reached.Recall < target {
			t.Logf("recall %.2f: not reached at searchProbe %d", target, diskFullProbe)
			after.Points = append(after.Points, healPoint{Target: target})
			continue
		}
		for high-low > 1 {
			mid := (low + high) / 2
			if point := at(mid); point.Recall >= target {
				high, reached = mid, point
			} else {
				low = mid
			}
		}
		reached.Target, reached.Reached = target, true
		after.Points = append(after.Points, reached)
		t.Logf("recall %.2f: searchProbe %d, recall %.4f, p50 %.2f ms, p99 %.2f", target, reached.Value, reached.Recall,
			reached.P50, reached.P99)
	}
	after.Seconds = time.Since(begin).Seconds()
	return after
}

// healSearchAll searches every query once, 8 at a time, as
// diskBench.recall does, without the truth.
func healSearchAll(b *diskBench, queries [][]float32) error {
	var next atomic.Int64
	eg := enterrors.NewErrorGroupWrapper(b.logger)
	for range 8 {
		eg.Go(func() error {
			for {
				q := int(next.Add(1)) - 1
				if q >= len(queries) {
					return nil
				}
				if _, _, err := b.search(context.Background(), queries[q], healK); err != nil {
					return err
				}
			}
		})
	}
	return eg.Wait()
}
