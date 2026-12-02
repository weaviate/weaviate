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
	"bufio"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/entities/concurrency"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
	"github.com/weaviate/weaviate/usecases/byteops"
)

// The ingest of one shard at 1M with queries running next to it
// (bench-report.md of feat/posting-edge-index, "El sanado por bloques en el
// índice real: el prototipo y su medida", 2 December): the same measure for
// the base, next and the prototype that heals by blocks, and in the HFresh
// package (bench_heal1m_test.go there) for HFresh.
//
//   - TestHeal1MTruth writes, once, the true neighbours of the queries at every
//     point of the ingest: for each query, every vector that was among its k
//     nearest of those in when it arrived, in the order of arrival. The k
//     nearest among the first m are then the k nearest of those records with a
//     place under m, exactly.
//   - TestHeal1MGrow grows the index as TestNightGrow does (the base of the
//     index, then PE_CALLERS callers adding a batch of 100 each and a Flush
//     after every round) with one goroutine searching a fixed set of queries
//     at a fixed pace from the end of the base until the index is settled.
//   - TestHeal1MPoints is TestNightPoints over the index it left, with the
//     latencies, merged into the same JSON.
//
// Parameters, from the environment, besides PE_DATASET, PE_DIR, PE_CALLERS,
// PE_CACHE, PE_BUDGET, PE_STRETCH and PE_MINFREE of TestNightGrow:
//   - PE_OUT: the JSON of the run, which TestHeal1MPoints adds to.
//   - PE_TRUTH: the file of TestHeal1MTruth.
//   - PE_LABEL: the name of the run in its JSON (base-a, base-b, next, heal).
//   - PE_N: how many vectors of the order go in (all of them if 0).
//   - PE_QUERIES: the queries are the first so many of the dataset (1000).
//   - PE_EF: the ef of the queries during the ingest (21, the smallest that
//     reaches 0.95 on the base grown at 1M by 8 callers on 28 November).
//   - PE_PACE: queries started a second during the ingest (50); 0 runs them
//     back to back.
//   - PE_QSTART: the queries start once this many vectors are in (10000, the
//     base of the index).
//   - PE_QBUDGET: the concurrency budget of a query (8, the fixed budget of the
//     HFresh harness).
//   - PE_HEAL: heal by blocks, in a tree whose index can
//     (bench_heal1m_heal_test.go there); PE_HEAL_WORKERS its workers.
//   - PE_SETTLEMAX: the seconds the healing is waited for at most (7200).
//   - PE_SAMPLE: the seconds between two samples of the backlog (1).
//   - PE_THREADS (TestHeal1MPoints): queries at once (8).

const (
	heal1mK          = 10
	heal1mTruthMagic = "H1MTRTH1"
)

// heal1mHooksT is what a tree whose index heals by blocks gives this harness,
// from a file only that tree has (bench_heal1m_heal_test.go). heal1mHooks is
// nil in the others, which have no healing.
type heal1mHooksT struct {
	// configure turns the healing on in cfg as the environment asks, and
	// returns what it set, for the JSON.
	configure func(t *testing.T, cfg *PersistentConfig) map[string]any
	// stats returns the recent vectors left to heal and the counts of the
	// healing, and false when the index does not heal.
	stats func(p *Persistent) (recent int, counts any, on bool)
	// searcher readies the search of a query as SearchByVector does in that
	// tree. The caller holds what a search holds.
	searcher func(g *growIndex, s *fetchedSearch)
	// report, when set, logs the counts of the healing at settled, as stats
	// returned them, with the final lines of the run.
	report func(t *testing.T, counts any)
}

var heal1mHooks *heal1mHooksT

// heal1mConfig is the config of the index of TestNightGrow, with the healing
// by blocks when PE_HEAL asks for it.
func heal1mConfig(t *testing.T, st *nightStore, dir string, logger logrus.FieldLogger) (PersistentConfig, map[string]any) {
	t.Helper()
	cfg := st.config(dir, logger, nightEnvInt(t, "PE_BUDGET", 0))
	if os.Getenv("PE_HEAL") == "" {
		return cfg, nil
	}
	require.NotNil(t, heal1mHooks, "PE_HEAL is set, and this tree has no healing by blocks: build the binary "+
		"of the prototype with bench_heal1m_heal_test.go")
	return cfg, heal1mHooks.configure(t, &cfg)
}

// heal1mHealing returns the recent vectors left and the counts of the
// healing, and false when the index does not heal.
func heal1mHealing(p *Persistent) (int, any, bool) {
	if heal1mHooks == nil {
		return 0, nil, false
	}
	return heal1mHooks.stats(p)
}

// heal1mSearch is the search of a query as SearchByVector does it, with its
// stats.
func heal1mSearch(ctx context.Context, p *Persistent, query []float32, k int, stats *diskSearchStats) ([]uint64, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.usable(); err != nil {
		return nil, err
	}
	if p.g == nil {
		return nil, errors.New("the index has no base")
	}
	search := p.g.searcher()
	if heal1mHooks != nil && heal1mHooks.searcher != nil {
		heal1mHooks.searcher(p.g, search)
	}
	ids, dists, err := search.run(ctx, query, k, nil, stats)
	if err != nil || len(p.staged) == 0 {
		return ids, err
	}
	aside, asideDists, err := p.searchStaged(ctx, distancer.Normalize(query), k)
	if err != nil {
		return nil, err
	}
	ids, _ = mergeNearest(ids, dists, aside, asideDists, k)
	return ids, nil
}

// The truth.

type heal1mRecord struct {
	pos, row uint32
	dist     float32
}

// heal1mTruth is what TestHeal1MTruth wrote: for every query, the vectors
// that were among its k nearest when they arrived, in the order of arrival,
// over the first covered places of the order of rows rows.
type heal1mTruth struct {
	rows, covered, k int
	records          [][]heal1mRecord
}

// nearest returns the k nearest of query q among the first present vectors
// of the order, nearest first, in into.
func (tr *heal1mTruth) nearest(q, present int, into []heal1mRecord) []heal1mRecord {
	into = into[:0]
	for _, r := range tr.records[q] {
		if int(r.pos) >= present {
			break
		}
		into = append(into, r)
	}
	slices.SortFunc(into, func(a, b heal1mRecord) int { return cmp.Compare(a.dist, b.dist) })
	if len(into) > tr.k {
		into = into[:tr.k]
	}
	return into
}

func writeHeal1mTruth(path string, tr *heal1mTruth) error {
	file, err := os.Create(path + ".tmp")
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(file, 1<<20)
	var word [4]byte
	put := func(v uint32) {
		binary.LittleEndian.PutUint32(word[:], v)
		_, _ = w.Write(word[:])
	}
	_, _ = w.WriteString(heal1mTruthMagic)
	put(uint32(len(tr.records)))
	put(uint32(tr.k))
	put(uint32(tr.rows))
	put(uint32(tr.covered))
	for _, records := range tr.records {
		put(uint32(len(records)))
		for _, r := range records {
			put(r.pos)
			put(r.row)
			put(math.Float32bits(r.dist))
		}
	}
	if err := w.Flush(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

func readHeal1mTruth(path string) (*heal1mTruth, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(raw) < len(heal1mTruthMagic)+16 || string(raw[:len(heal1mTruthMagic)]) != heal1mTruthMagic {
		return nil, errors.Errorf("%s is not a file of TestHeal1MTruth", path)
	}
	at := len(heal1mTruthMagic)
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
	tr := &heal1mTruth{k: int(head[1]), rows: int(head[2]), covered: int(head[3]), records: make([][]heal1mRecord, head[0])}
	for q := range tr.records {
		count, err := next()
		if err != nil {
			return nil, err
		}
		tr.records[q] = make([]heal1mRecord, count)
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

// heal1mTop is the k nearest of one query so far, as a max-heap of their
// distances, and the records.
type heal1mTop struct {
	dists   [heal1mK]float32
	n       int
	records []heal1mRecord
}

func (s *heal1mTop) offer(pos, row uint32, d float32) {
	if s.n < heal1mK {
		i := s.n
		s.dists[i] = d
		s.n++
		for i > 0 {
			parent := (i - 1) / 2
			if s.dists[parent] >= s.dists[i] {
				break
			}
			s.dists[parent], s.dists[i] = s.dists[i], s.dists[parent]
			i = parent
		}
		s.records = append(s.records, heal1mRecord{pos: pos, row: row, dist: d})
		return
	}
	if d > s.dists[0] {
		return
	}
	// A tie with the farthest is recorded too: either may be among the k
	// nearest of a later prefix.
	s.records = append(s.records, heal1mRecord{pos: pos, row: row, dist: d})
	if d == s.dists[0] {
		return
	}
	s.dists[0] = d
	for i := 0; ; {
		largest, l, r := i, 2*i+1, 2*i+2
		if l < heal1mK && s.dists[l] > s.dists[largest] {
			largest = l
		}
		if r < heal1mK && s.dists[r] > s.dists[largest] {
			largest = r
		}
		if largest == i {
			return
		}
		s.dists[i], s.dists[largest] = s.dists[largest], s.dists[i]
		i = largest
	}
}

// TestHeal1MTruth writes the truth of the queries over the order of the
// rows TestNightGrow inserts in, untimed. A file that is there already and
// covers as much is kept.
func TestHeal1MTruth(t *testing.T) {
	datasetDir, out := os.Getenv("PE_DATASET"), os.Getenv("PE_TRUTH")
	if datasetDir == "" || out == "" || os.Getenv("PE_DIR") != "" {
		t.Skip("no PE_DATASET and PE_TRUTH given, or PE_DIR given")
	}
	train, err := openNightTrain(datasetDir)
	require.NoError(t, err)
	defer train.file.Close()
	set := int(nightEnvInt(t, "PE_QUERIES", 1000))
	covered := train.rows
	if limit := int(nightEnvInt(t, "PE_N", 0)); limit > 0 {
		covered = min(covered, limit)
	}
	if old, err := readHeal1mTruth(out); err == nil && old.rows == train.rows && old.k == heal1mK &&
		len(old.records) >= set && old.covered >= covered {
		t.Logf("%s is there and covers %d places of %d rows for %d queries: kept", out, old.covered, old.rows,
			len(old.records))
		return
	}
	queries, _, _ := readNightQueries(t, datasetDir, heal1mK)
	require.LessOrEqual(t, set, len(queries))
	queries = queries[:set]
	order := nightOrder(train.rows)
	provider := distancer.NewCosineDistanceProvider()
	logger := logrus.New()
	logger.SetLevel(logrus.WarnLevel)
	workers := runtime.GOMAXPROCS(0)

	tops := make([]heal1mTop, len(queries))
	const block = 1024
	size := 4 * train.dims
	begin := time.Now()
	// The whole train set in memory, read in order: the rows of the order are
	// all over the file, and one read a row is what takes the time when the
	// file is not cached.
	all := make([]byte, train.rows*size)
	for from := 0; from < len(all); from += 64 << 20 {
		part := all[from:min(from+64<<20, len(all))]
		_, err := train.file.ReadAt(part, train.offset+int64(from))
		require.NoError(t, err, "read the train set at byte %d", from)
	}
	t.Logf("truth: the train set read in %s", time.Since(begin).Round(time.Second))
	vectors := make([][]float32, block)
	for i := range vectors {
		vectors[i] = make([]float32, train.dims)
	}
	nextLog := covered / 10
	for from := 0; from < covered; from += block {
		upto := min(from+block, covered)
		rows := order[from:upto]
		for i, row := range rows {
			byteops.CopyBytesToSlice(vectors[i], all[int(row)*size:(int(row)+1)*size])
			distancer.NormalizeInPlace(vectors[i])
		}
		eg := enterrors.NewErrorGroupWrapper(logger)
		for w := range workers {
			eg.Go(func() error {
				// A tile of rows at a time for all the queries of the worker,
				// so that what it reads stays in the cache of its core.
				const tile = 32
				for t0 := 0; t0 < len(rows); t0 += tile {
					t1 := min(t0+tile, len(rows))
					for q := w; q < len(queries); q += workers {
						top := &tops[q]
						for i := t0; i < t1; i++ {
							d, err := provider.SingleDist(queries[q], vectors[i])
							if err != nil {
								return err
							}
							top.offer(uint32(from+i), uint32(rows[i]), d)
						}
					}
				}
				return nil
			})
		}
		require.NoError(t, eg.Wait())
		if upto >= nextLog {
			t.Logf("truth: %d of %d places in %s", upto, covered, time.Since(begin).Round(time.Second))
			nextLog += covered / 10
		}
	}
	tr := &heal1mTruth{rows: train.rows, covered: covered, k: heal1mK, records: make([][]heal1mRecord, len(queries))}
	total := 0
	for q := range tops {
		tr.records[q] = tops[q].records
		total += len(tops[q].records)
	}
	require.NoError(t, writeHeal1mTruth(out, tr))
	t.Logf("truth: %d queries over %d places of the order of %d rows in %s, %.1f records a query, in %s", len(queries),
		covered, train.rows, time.Since(begin).Round(time.Second), float64(total)/float64(len(queries)), out)
}

// The measure.

// heal1mMark is the process and the system at one instant of the run.
type heal1mMark struct {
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

// heal1mPhase is the queries that started in one tenth of the ingest, or
// after its last insert and before the index was settled.
type heal1mPhase struct {
	Phase string `json:"phase"`
	// From and To bound the vectors in when the queries started.
	From    int64   `json:"from"`
	To      int64   `json:"to"`
	Queries int     `json:"queries"`
	Truths  int     `json:"truths"`
	Hits    int     `json:"hits"`
	Recall  float64 `json:"recall"`
	// InFlight is the hits on vectors whose insert ran while the query did.
	InFlight int      `json:"inFlightHits"`
	P50      float64  `json:"p50ms"`
	P95      float64  `json:"p95ms"`
	P99      float64  `json:"p99ms"`
	Mean     float64  `json:"meanms"`
	Max      float64  `json:"maxms"`
	Loads    *float64 `json:"loads,omitempty"`
	Rounds   *float64 `json:"rounds,omitempty"`
}

// heal1mPoint is the index searched at one ef or searchProbe after it
// settled, by every query of the set.
type heal1mPoint struct {
	Target  float64 `json:"target,omitempty"`
	Reached bool    `json:"reached,omitempty"`
	Value   int     `json:"value"`
	Recall  float64 `json:"recall"`
	// Recall is DatasetRecall, against the neighbours the dataset ships, when
	// the index holds every row, and RecordsRecall, against the truth over
	// the vectors in, otherwise.
	RecordsRecall float64  `json:"recordsRecall"`
	DatasetRecall float64  `json:"datasetRecall,omitempty"`
	Loads         *float64 `json:"loads,omitempty"`
	Rounds        *float64 `json:"rounds,omitempty"`
	Members       *float64 `json:"members,omitempty"`
	Rescored      *float64 `json:"rescored,omitempty"`
	P50           float64  `json:"p50ms"`
	P95           float64  `json:"p95ms"`
	P99           float64  `json:"p99ms"`
	Mean          float64  `json:"meanms"`
	QPS           float64  `json:"qps"`
}

type heal1mAfter struct {
	Param        string        `json:"param"`
	RecallBasis  string        `json:"recallBasis"`
	RescoreLimit int           `json:"rescoreLimit,omitempty"`
	Present      int           `json:"present"`
	Queries      int           `json:"queries"`
	Threads      int           `json:"threads"`
	Budget       int           `json:"budget"`
	Heal         any           `json:"heal,omitempty"`
	Points       []heal1mPoint `json:"points"`
	Tried        []heal1mPoint `json:"tried"`
	Seconds      float64       `json:"seconds"`
}

type heal1mSample struct {
	Seconds  float64 `json:"s"`
	Inserted int64   `json:"inserted"`
	Backlog  int64   `json:"backlog"`
}

type heal1mResult struct {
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

	BaseSeconds float64 `json:"baseSeconds,omitempty"`
	// InsertSeconds goes from the start of the timed inserts to the return
	// of the last one, which for the posting-edge index is the Flush after
	// its last round; RoundSeconds adds up the rounds alone, as TestNightGrow.
	InsertSeconds    float64 `json:"insertSeconds"`
	RoundSeconds     float64 `json:"roundSeconds,omitempty"`
	InsertsPerSecond float64 `json:"insertsPerSecond"`
	// SettledSeconds goes from the same start to the index settled, as
	// SettledBy says.
	SettledBy              string  `json:"settledBy"`
	SettledSeconds         float64 `json:"settledSeconds"`
	SettledAfterLastInsert float64 `json:"settledAfterLastInsertSeconds"`
	SettleTimedOut         bool    `json:"settleTimedOut,omitempty"`
	// Marks: start, lastInsert, settled, and flushed, after the index and the
	// memtables of its store were flushed once it settled.
	Marks map[string]heal1mMark `json:"marks"`
	// CPU of the process from the start to the index settled, and to the
	// last insert; bytes written from the start to flushed, by the process
	// and by the whole system, a vector of the timed ones.
	CPUMsPerVector             float64 `json:"cpuMsPerVector"`
	CPUMsPerVectorToLastInsert float64 `json:"cpuMsPerVectorToLastInsert"`
	ProcessBytesPerVector      float64 `json:"processBytesWrittenPerVector"`
	SystemBytesPerVector       float64 `json:"systemBytesWrittenPerVector"`
	// IndexCounters is what the counters of the index added from the start
	// to the index settled; HealCounts the counts of the healing at settled.
	IndexCounters map[string]any `json:"indexCounters,omitempty"`
	HealCounts    any            `json:"healCounts,omitempty"`

	During              []heal1mPhase `json:"during"`
	DuringQueries       int           `json:"duringQueries"`
	QueriesAfterSettled int           `json:"queriesAfterSettled"`
	// QueriesSkipped is the instants of the pace a query missed because the
	// one before ran late.
	QueriesSkipped   int            `json:"queriesSkipped"`
	QueryBusySeconds float64        `json:"queryBusySeconds"`
	Phantoms         int            `json:"phantoms"`
	Samples          []heal1mSample `json:"samples"`

	SettleCallSeconds float64        `json:"settleCallSeconds,omitempty"`
	DirBytes          int64          `json:"dirBytes"`
	Extra             map[string]any `json:"extra,omitempty"`
	After             *heal1mAfter   `json:"after,omitempty"`
	Done              bool           `json:"done"`
}

var heal1mIoregWrite = regexp.MustCompile(`"Bytes \(Write\)"=([0-9]+)`)

// heal1mIoreg is the cumulative bytes every block storage driver of the
// system wrote.
func heal1mIoreg() ([]uint64, error) {
	out, err := exec.CommandContext(context.Background(), "ioreg", "-c", "IOBlockStorageDriver", "-r", "-w0").Output()
	if err != nil {
		return nil, errors.Wrap(err, "ioreg")
	}
	var drivers []uint64
	for _, match := range heal1mIoregWrite.FindAllSubmatch(out, -1) {
		v, err := strconv.ParseUint(string(match[1]), 10, 64)
		if err != nil {
			return nil, err
		}
		drivers = append(drivers, v)
	}
	return drivers, nil
}

// heal1mMarkNow is the process now, and the system with drivers, or sampled
// after the process when drivers is nil.
func heal1mMarkNow(t *testing.T, begin, at time.Time, inserted int64, dir string, drivers []uint64) heal1mMark {
	t.Helper()
	usage, err := readNightRusage()
	require.NoError(t, err)
	if drivers == nil {
		drivers, err = heal1mIoreg()
		require.NoError(t, err)
	}
	free, err := nightFreeBytes(dir)
	require.NoError(t, err)
	m := heal1mMark{
		Seconds: at.Sub(begin).Seconds(), Inserted: inserted, UserNs: usage.UserNs, SystemNs: usage.SystemNs,
		ProcWritten: usage.BytesWritten, ProcRead: usage.BytesRead, SysDrivers: drivers, Footprint: usage.Footprint,
		FreeBytes: free,
	}
	for _, d := range drivers {
		m.SysWritten += d
	}
	return m
}

func heal1mCPU(m heal1mMark) uint64 { return m.UserNs + m.SystemNs }

// heal1mPacer starts the queries on a fixed grid of instants, interval apart:
// a query that starts late by a whole interval or more drops the instants it
// missed, so that the queries never come faster than the pace.
type heal1mPacer struct {
	interval time.Duration
	next     time.Time
	skipped  int
}

func (pc *heal1mPacer) wait(stop <-chan struct{}) bool {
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

// heal1mQuery is one query of the ingest as it ran: present is the vectors of
// the order that were in when it started, upto those whose insert had begun
// when it ended.
type heal1mQuery struct {
	query          int32
	n              int8
	loads, rounds  int32
	start, latency time.Duration
	present, upto  int64
	ids            [heal1mK]uint64
}

// heal1mPercentiles are the percentiles as TestDiskTimed takes them.
func heal1mPercentiles(ms []float64) (p50, p95, p99, mean, maxMs float64) {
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

func heal1mMs(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// heal1mDuring gives the queries of the ingest their recall against the
// vectors that were in when each started, the truth, and a vector it found
// whose insert ran while it did counted in with its exact distance, and
// groups them by the tenth of the vectors in when they started, those after
// the last insert apart. vector reads the vector of a row.
func heal1mDuring(truth *heal1mTruth, queries [][]float32, log []heal1mQuery, pos []int32, n int, lastInsert time.Duration,
	vector func(row uint64) ([]float32, error), withLoads bool,
) ([]heal1mPhase, int, error) {
	provider := distancer.NewCosineDistanceProvider()
	type bucket struct {
		latencies     []float64
		hits, truths  int
		inflight      int
		loads, rounds float64
	}
	buckets := make([]bucket, 11)
	phantoms := 0
	var near []heal1mRecord
	for _, rec := range log {
		which := 10
		if rec.start < lastInsert {
			which = min(9, max(0, int(rec.present*10/int64(n))))
		}
		b := &buckets[which]
		b.latencies = append(b.latencies, heal1mMs(rec.latency))
		b.loads += float64(rec.loads)
		b.rounds += float64(rec.rounds)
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
				vec, err := vector(id)
				if err != nil {
					return nil, 0, err
				}
				d, err := provider.SingleDist(queries[rec.query], distancer.Normalize(vec))
				if err != nil {
					return nil, 0, err
				}
				near = append(near, heal1mRecord{pos: uint32(at), row: uint32(id), dist: d})
				inflight[id] = true
			default:
				phantoms++
			}
		}
		if len(inflight) > 0 {
			slices.SortFunc(near, func(a, b heal1mRecord) int { return cmp.Compare(a.dist, b.dist) })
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
	var phases []heal1mPhase
	for which, b := range buckets {
		if len(b.latencies) == 0 {
			continue
		}
		ph := heal1mPhase{Phase: "settling", Queries: len(b.latencies), Truths: b.truths, Hits: b.hits, InFlight: b.inflight}
		if which < 10 {
			ph.Phase = fmt.Sprintf("%d-%d%%", 10*which, 10*(which+1))
			ph.From, ph.To = int64(n)*int64(which)/10, int64(n)*int64(which+1)/10
		} else {
			ph.From, ph.To = int64(n), int64(n)
		}
		if b.truths > 0 {
			ph.Recall = float64(b.hits) / float64(b.truths)
		}
		ph.P50, ph.P95, ph.P99, ph.Mean, ph.Max = heal1mPercentiles(b.latencies)
		if withLoads {
			loads, rounds := b.loads/float64(len(b.latencies)), b.rounds/float64(len(b.latencies))
			ph.Loads, ph.Rounds = &loads, &rounds
		}
		phases = append(phases, ph)
	}
	return phases, phantoms, nil
}

func heal1mJSONMap(v any) (map[string]any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	out := map[string]any{}
	return out, json.Unmarshal(raw, &out)
}

// heal1mDelta is after less before, number by number.
func heal1mDelta(before, after map[string]any) map[string]any {
	out := map[string]any{}
	for key, a := range after {
		switch av := a.(type) {
		case float64:
			if bv, ok := before[key].(float64); ok {
				out[key] = av - bv
			} else {
				out[key] = av
			}
		case map[string]any:
			bm, _ := before[key].(map[string]any)
			out[key] = heal1mDelta(bm, av)
		default:
			out[key] = a
		}
	}
	return out
}

// heal1mCounters is the counters of the index: what the inserts handed to
// the store, and the bytes of its journal.
func heal1mCounters(p *Persistent) (map[string]any, error) {
	p.mu.RLock()
	g := p.g
	stats := g.stats
	var records, bytes int64
	if g.journal != nil {
		records, bytes = g.journal.records, g.journal.bytes
	}
	postings, splits := g.meta.Postings, g.meta.Splits
	p.mu.RUnlock()
	m, err := heal1mJSONMap(stats)
	if err != nil {
		return nil, err
	}
	m["journalRecords"], m["journalBytes"] = float64(records), float64(bytes)
	m["postingsGivenOut"], m["metaSplits"] = float64(postings), float64(splits)
	return m, nil
}

// TestHeal1MGrow grows the index by inserts in the order of TestNightGrow,
// with the queries running, and writes PE_OUT. Nothing but the queries runs
// next to the inserts that TestNightGrow does not run.
func TestHeal1MGrow(t *testing.T) {
	datasetDir, dir, out, truthPath := os.Getenv("PE_DATASET"), os.Getenv("PE_DIR"), os.Getenv("PE_OUT"),
		os.Getenv("PE_TRUTH")
	if datasetDir == "" || dir == "" || out == "" || truthPath == "" {
		t.Skip("no PE_DATASET, PE_DIR, PE_OUT and PE_TRUTH given")
	}
	require.Empty(t, os.Getenv("PE_DENSE"), "the doc id of a vector is its row here")
	ctx := context.Background()
	train, err := openNightTrain(datasetDir)
	require.NoError(t, err)
	defer train.file.Close()
	n := train.rows
	if limit := int(nightEnvInt(t, "PE_N", 0)); limit > 0 {
		n = min(n, limit)
	}
	callers := int(nightEnvInt(t, "PE_CALLERS", 8))
	stretchEvery := time.Duration(nightEnvInt(t, "PE_STRETCH", 60)) * time.Second
	minFree := uint64(nightEnvInt(t, "PE_MINFREE", 8)) << 30
	ef := int(nightEnvInt(t, "PE_EF", 21))
	pace := float64(nightEnvInt(t, "PE_PACE", 50))
	set := int(nightEnvInt(t, "PE_QUERIES", 1000))
	qstart := nightEnvInt(t, "PE_QSTART", 10000)
	qbudget := int(nightEnvInt(t, "PE_QBUDGET", 8))
	settleMax := time.Duration(nightEnvInt(t, "PE_SETTLEMAX", 7200)) * time.Second
	sampleEvery := time.Duration(nightEnvInt(t, "PE_SAMPLE", 1)) * time.Second

	truth, err := readHeal1mTruth(truthPath)
	require.NoError(t, err)
	require.Equal(t, train.rows, truth.rows, "the truth is of another order")
	require.Equal(t, heal1mK, truth.k)
	require.GreaterOrEqual(t, truth.covered, n, "the truth covers fewer places than go in")
	require.GreaterOrEqual(t, len(truth.records), set, "the truth has fewer queries")
	queries, _, _ := readNightQueries(t, datasetDir, heal1mK)
	queries = queries[:set]

	require.NoError(t, os.MkdirAll(dir, 0o755))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "%s is not empty", dir)

	logger := logrus.New()
	logger.SetLevel(logrus.WarnLevel)
	uc := ent.NewDefaultUserConfig()
	uc.RQ.CacheMode = nightEnv("PE_CACHE", ent.CacheModeRouting)
	uc.EF = ef
	st := openNightStore(t, dir, logger, true)
	cfg, healSet := heal1mConfig(t, st, dir, logger)
	p, err := Open(cfg, uc, st.store)
	require.NoError(t, err)
	shut := func() {
		if p == nil {
			return
		}
		require.NoError(t, p.Flush())
		require.NoError(t, p.Shutdown(ctx))
		st.stopCycles(ctx)
		require.NoError(t, st.store.Shutdown(ctx))
		p = nil
	}
	defer shut()

	order := nightOrder(train.rows)[:n]
	pos := make([]int32, train.rows)
	for i := range pos {
		pos[i] = -1
	}
	for at, row := range order {
		pos[row] = int32(at)
	}
	result := &heal1mResult{
		Label: nightEnv("PE_LABEL", "postingedge"), Kind: "postingedge", Dataset: datasetDir, Vectors: n,
		Callers: callers, BatchSize: 100, Procs: runtime.GOMAXPROCS(0),
		Order: fmt.Sprintf("PCG(1, 1) shuffle of the %d rows, doc id = row", train.rows), Heal: healSet,
		QueryParam: "ef", QueryValue: ef, QueryBudget: qbudget, PaceQPS: pace, QuerySet: set, QueryStart: int(qstart),
		K: heal1mK, Marks: map[string]heal1mMark{}, Extra: map[string]any{"cacheMode": uc.RQ.CacheMode},
	}
	write := func() {
		writeNightJSON(t, out, result)
	}

	var done, started atomic.Int64
	var lowDisk atomic.Bool
	var begin time.Time
	stop := make(chan struct{})
	var background sync.WaitGroup
	var qlog []heal1mQuery
	var qerr error
	var skipped int
	var samples []heal1mSample
	var countersAtStart map[string]any
	interval := time.Duration(0)
	if pace > 0 {
		interval = time.Duration(float64(time.Second) / pace)
	}
	// startTimed marks the start of the timed inserts, once the base is in,
	// and starts the queries and the sampler.
	startTimed := func() {
		drivers, err := heal1mIoreg()
		require.NoError(t, err)
		begin = time.Now()
		result.Marks["start"] = heal1mMarkNow(t, begin, begin, done.Load(), dir, drivers)
		countersAtStart, err = heal1mCounters(p)
		require.NoError(t, err)
		background.Add(2)
		enterrors.GoWrapper(func() {
			defer background.Done()
			pacer := heal1mPacer{interval: interval}
			defer func() { skipped = pacer.skipped }()
			qctx := concurrency.CtxWithBudget(ctx, qbudget)
			for i := 0; ; i++ {
				for done.Load() < qstart {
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
				rec := heal1mQuery{query: int32(q), present: done.Load()}
				clock := time.Now()
				rec.start = clock.Sub(begin)
				var stats diskSearchStats
				ids, err := heal1mSearch(qctx, p, queries[q], heal1mK, &stats)
				rec.latency = time.Since(clock)
				rec.upto = started.Load()
				if err != nil {
					qerr = errors.Wrapf(err, "query %d at %s", q, rec.start)
					return
				}
				rec.n = int8(copy(rec.ids[:], ids))
				rec.loads, rec.rounds = int32(stats.Postings), int32(stats.Rounds)
				qlog = append(qlog, rec)
			}
		}, logger)
		enterrors.GoWrapper(func() {
			defer background.Done()
			tick := time.NewTicker(sampleEvery)
			defer tick.Stop()
			for {
				select {
				case <-stop:
					return
				case now := <-tick.C:
					recent, _, _ := heal1mHealing(p)
					samples = append(samples, heal1mSample{
						Seconds: now.Sub(begin).Seconds(), Inserted: done.Load(), Backlog: int64(recent),
					})
					if free, err := nightFreeBytes(dir); err == nil && free < minFree {
						lowDisk.Store(true)
					}
				}
			}
		}, logger)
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
	checkDisk := func() {
		if lowDisk.Load() {
			stopBackground()
			free, _ := nightFreeBytes(dir)
			shut()
			t.Fatalf("STOP: %.1f GB free on the disk of %s, under %d GB: the index is shut with %d of %d in",
				float64(free)/1e9, dir, minFree>>30, done.Load(), n)
		}
	}

	const batch = 100
	inserted := 0
	var roundTime time.Duration
	lastLog, lastLogged := time.Now(), 0
	bufs := make([][]byte, callers)
	for inserted < n {
		checkDisk()
		wasBuilt := p.g != nil
		round := 1
		if wasBuilt {
			round = callers
		}
		to := min(inserted+batch*round, n)
		started.Store(int64(to))
		clock := time.Now()
		adding := enterrors.NewErrorGroupWrapper(logger)
		for from, c := inserted, 0; from < to; from, c = from+batch, c+1 {
			upto := min(from+batch, to)
			adding.Go(func() error {
				vectors, buf, err := train.read(order[from:upto], bufs[c])
				bufs[c] = buf
				if err != nil {
					return err
				}
				return p.AddBatch(ctx, order[from:upto], vectors)
			})
		}
		if err := adding.Wait(); err != nil {
			stopBackground()
			shut()
			t.Fatalf("inserts %d to %d: %v", inserted, to, err)
		}
		if !wasBuilt {
			require.NoError(t, p.settleBase(ctx))
		}
		require.NoError(t, p.Flush())
		took := time.Since(clock)
		done.Store(int64(to))
		inserted = to
		switch {
		case !wasBuilt && p.g != nil:
			result.BaseSeconds, result.Base = took.Seconds(), to
			t.Logf("the base: %d vectors in %d postings, built in %s; the timed inserts and the queries start",
				p.g.meta.Live, p.g.meta.Postings, took.Round(time.Millisecond))
			startTimed()
			lastLog, lastLogged = time.Now(), to
		case wasBuilt:
			roundTime += took
		}
		if p.g != nil && time.Since(lastLog) >= stretchEvery {
			recent, _, _ := heal1mHealing(p)
			free, _ := nightFreeBytes(dir)
			t.Logf("%s %d of %d in (%.1f %%): %.0f inserts a second | %d recent to heal | %.1f GB free",
				time.Now().Format("15:04:05"), inserted, n, 100*float64(inserted)/float64(n),
				float64(inserted-lastLogged)/time.Since(lastLog).Seconds(), recent, float64(free)/1e9)
			lastLog, lastLogged = time.Now(), inserted
		}
	}
	require.NotNil(t, p.g, "the index built no base with %d vectors", n)
	lastAt := time.Now()
	result.Marks["lastInsert"] = heal1mMarkNow(t, begin, lastAt, done.Load(), dir, nil)
	result.RoundSeconds = roundTime.Seconds()
	result.TimedVectors = n - result.Base
	result.InsertSeconds = lastAt.Sub(begin).Seconds()
	result.InsertsPerSecond = float64(result.TimedVectors) / result.InsertSeconds
	write()
	t.Logf("last insert: %d vectors after the base in %.1f s, %.0f a second", result.TimedVectors, result.InsertSeconds,
		result.InsertsPerSecond)

	// Settled: for an index that heals, once no recent vector is left; for
	// the others at the Flush after the last round, which is behind.
	settledAt := lastAt
	result.SettledBy = "the Flush after the last round"
	if _, _, on := heal1mHealing(p); on {
		result.SettledBy = "no recent vector left (healStats)"
		deadline := lastAt.Add(settleMax)
		lastLog = time.Now()
		for {
			recent, _, _ := heal1mHealing(p)
			if recent == 0 {
				break
			}
			if time.Now().After(deadline) {
				result.SettleTimedOut = true
				t.Logf("NOT SETTLED: %d recent vectors left %s after the last insert", recent, settleMax)
				break
			}
			checkDisk()
			if time.Since(lastLog) >= stretchEvery {
				t.Logf("%s settling: %d recent to heal", time.Now().Format("15:04:05"), recent)
				lastLog = time.Now()
			}
			time.Sleep(20 * time.Millisecond)
		}
		settledAt = time.Now()
	}
	result.Marks["settled"] = heal1mMarkNow(t, begin, settledAt, done.Load(), dir, nil)
	countersAtSettled, err := heal1mCounters(p)
	require.NoError(t, err)
	result.IndexCounters = heal1mDelta(countersAtStart, countersAtSettled)
	_, result.HealCounts, _ = heal1mHealing(p)
	stopBackground()
	require.NoError(t, qerr, "the queries")
	result.SettledSeconds = settledAt.Sub(begin).Seconds()
	result.SettledAfterLastInsert = settledAt.Sub(lastAt).Seconds()
	// The queries that started once the index was settled are not of the
	// ingest: they ran while the marks above were taken.
	for len(qlog) > 0 && qlog[len(qlog)-1].start >= settledAt.Sub(begin) {
		qlog = qlog[:len(qlog)-1]
		result.QueriesAfterSettled++
	}
	result.QueriesSkipped, result.DuringQueries, result.Samples = skipped, len(qlog), samples
	for _, rec := range qlog {
		result.QueryBusySeconds += rec.latency.Seconds()
	}

	// Everything the ingest wrote, on disk.
	require.NoError(t, p.Flush())
	require.NoError(t, st.store.FlushMemtables(ctx))
	result.Marks["flushed"] = heal1mMarkNow(t, begin, time.Now(), done.Load(), dir, nil)
	start, last, settled, flushed := result.Marks["start"], result.Marks["lastInsert"], result.Marks["settled"],
		result.Marks["flushed"]
	timed := float64(result.TimedVectors)
	result.CPUMsPerVector = float64(heal1mCPU(settled)-heal1mCPU(start)) / 1e6 / timed
	result.CPUMsPerVectorToLastInsert = float64(heal1mCPU(last)-heal1mCPU(start)) / 1e6 / timed
	result.ProcessBytesPerVector = float64(flushed.ProcWritten-start.ProcWritten) / timed
	result.SystemBytesPerVector = float64(flushed.SysWritten-start.SysWritten) / timed
	write()
	t.Logf("settled (%s) %.1f s after the start, %.1f s after the last insert | %.2f ms of CPU a vector | %.0f B written "+
		"a vector by the process, %.0f by the system | %d queries during, %d instants skipped", result.SettledBy,
		result.SettledSeconds, result.SettledAfterLastInsert, result.CPUMsPerVector, result.ProcessBytesPerVector,
		result.SystemBytesPerVector, len(qlog), skipped)
	if heal1mHooks != nil && heal1mHooks.report != nil && result.HealCounts != nil {
		heal1mHooks.report(t, result.HealCounts)
	}

	// Untimed from here: the index settled as TestNightGrow leaves it.
	settleCall := time.Now()
	require.NoError(t, p.Settle(ctx))
	result.SettleCallSeconds = time.Since(settleCall).Seconds()
	p.mu.RLock()
	result.Extra["livePostings"] = livePostings(p.g)
	result.Extra["meta"] = p.g.meta
	p.mu.RUnlock()
	shut()
	result.DirBytes, err = nightDirBytes(dir)
	require.NoError(t, err)

	var vbuf []byte
	vector := func(row uint64) ([]float32, error) {
		vectors, buf, err := train.read([]uint64{row}, vbuf)
		vbuf = buf
		if err != nil {
			return nil, err
		}
		return vectors[0], nil
	}
	result.During, result.Phantoms, err = heal1mDuring(truth, queries, qlog, pos, n, lastAt.Sub(begin), vector, true)
	require.NoError(t, err)
	result.Done = true
	write()
	for _, ph := range result.During {
		t.Logf("during %-8s: %6d queries, recall %.4f (%d hits on vectors in flight), p50 %.2f ms, p99 %.2f, %.1f loads",
			ph.Phase, ph.Queries, ph.Recall, ph.InFlight, ph.P50, ph.P99, *ph.Loads)
	}
	t.Logf("done: %.1f GB on disk", float64(result.DirBytes)/1e9)
}

// TestHeal1MPoints is TestNightPoints over the index TestHeal1MGrow left,
// with the latency of every query, the recall against the truth over the
// vectors in, and the budget of the queries of the ingest; it adds them to
// PE_OUT as "after".
func TestHeal1MPoints(t *testing.T) {
	datasetDir, dir, out, truthPath := os.Getenv("PE_DATASET"), os.Getenv("PE_DIR"), os.Getenv("PE_OUT"),
		os.Getenv("PE_TRUTH")
	if datasetDir == "" || dir == "" || out == "" || truthPath == "" || os.Getenv("PE_AFTER") == "" {
		t.Skip("no PE_DATASET, PE_DIR, PE_OUT, PE_TRUTH and PE_AFTER given")
	}
	ctx := context.Background()
	threads := int(nightEnvInt(t, "PE_THREADS", 8))
	set := int(nightEnvInt(t, "PE_QUERIES", 1000))
	qbudget := int(nightEnvInt(t, "PE_QBUDGET", 8))
	truth, err := readHeal1mTruth(truthPath)
	require.NoError(t, err)
	queries, shipped, trainRows := readNightQueries(t, datasetDir, heal1mK)
	require.LessOrEqual(t, set, len(truth.records))
	queries, shipped = queries[:set], shipped[:set]
	raw, err := os.ReadFile(out)
	require.NoError(t, err)
	doc := map[string]json.RawMessage{}
	require.NoError(t, json.Unmarshal(raw, &doc))

	logger := logrus.New()
	logger.SetLevel(logrus.WarnLevel)
	uc := ent.NewDefaultUserConfig()
	uc.RQ.CacheMode = nightEnv("PE_CACHE", ent.CacheModeRouting)
	st := openNightStore(t, dir, logger, false)
	cfg, healSet := heal1mConfig(t, st, dir, logger)
	cfg.noMaintenance = true
	p, err := Open(cfg, uc, st.store)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, p.Shutdown(ctx))
		require.NoError(t, st.store.Shutdown(ctx))
	}()
	p.mu.RLock()
	require.NotNil(t, p.g, "the index has a base")
	present, deleted := p.g.meta.Live, nightDeleted(p.g)
	p.mu.RUnlock()
	require.Zero(t, deleted)
	require.LessOrEqual(t, present, truth.covered)
	full := present == trainRows
	want := make([][]uint64, len(queries))
	var near []heal1mRecord
	for q := range want {
		near = truth.nearest(q, present, near)
		for _, r := range near {
			want[q] = append(want[q], uint64(r.row))
		}
	}
	after := &heal1mAfter{
		Param: "ef", RecallBasis: "the truth over the vectors in", Present: present, Queries: len(queries),
		Threads: threads, Budget: qbudget,
	}
	if full {
		after.RecallBasis = "the neighbours the dataset ships"
	}
	if healSet != nil {
		after.Heal = healSet
	}
	begin := time.Now()
	qctx := concurrency.CtxWithBudget(ctx, qbudget)
	at := func(ef int) heal1mPoint {
		searching := uc
		searching.EF = ef
		require.NoError(t, p.UpdateUserConfig(searching, func() {}))
		stats := make([]diskSearchStats, len(queries))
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
					found, err := heal1mSearch(qctx, p, queries[q], heal1mK, &stats[q])
					latencies[q] = heal1mMs(time.Since(start))
					if err != nil {
						errs[worker] = err
						return
					}
					ids[q] = found
				}
			}, logger)
		}
		wg.Wait()
		wall := time.Since(clock)
		for _, err := range errs {
			require.NoError(t, err)
		}
		point := heal1mPoint{Value: ef}
		hits, truths, shippedHits := 0, 0, 0
		var loads, rounds, members, rescored float64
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
			loads += float64(stats[q].Postings)
			rounds += float64(stats[q].Rounds)
			members += float64(stats[q].Members)
			rescored += float64(stats[q].Rescored)
		}
		nq := float64(len(queries))
		// The recall the points are found by is that of TestNightPoints,
		// against the neighbours the dataset ships, when the index holds
		// every row; against the truth over the vectors in otherwise.
		point.RecordsRecall = float64(hits) / float64(truths)
		point.Recall = point.RecordsRecall
		if full {
			point.DatasetRecall = float64(shippedHits) / (nq * heal1mK)
			point.Recall = point.DatasetRecall
		}
		loads, rounds, members, rescored = loads/nq, rounds/nq, members/nq, rescored/nq
		point.Loads, point.Rounds, point.Members, point.Rescored = &loads, &rounds, &members, &rescored
		point.P50, point.P95, point.P99, point.Mean, _ = heal1mPercentiles(latencies)
		point.QPS = nq / wall.Seconds()
		after.Tried = append(after.Tried, point)
		t.Logf("ef %d: recall %.4f (%.4f against the truth, %.4f against the dataset), %.2f loads a query, p50 %.2f ms, "+
			"p99 %.2f", ef, point.Recall, point.RecordsRecall, point.DatasetRecall, loads, point.P50, point.P99)
		return point
	}
	for _, target := range []float64{0.95, 0.99} {
		low, high := heal1mK-1, heal1mK
		reached := at(high)
		for reached.Recall < target && high <= 4096 {
			low, high = high, 2*high
			if high > 4096 {
				break
			}
			reached = at(high)
		}
		if reached.Recall < target {
			t.Logf("recall %.2f: not reached at ef 4096", target)
			after.Points = append(after.Points, heal1mPoint{Target: target})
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
		t.Logf("recall %.2f: ef %d, recall %.4f, %.2f loads a query, p50 %.2f ms, p99 %.2f", target, reached.Value,
			reached.Recall, *reached.Loads, reached.P50, reached.P99)
	}
	after.Seconds = time.Since(begin).Seconds()
	encoded, err := json.Marshal(after)
	require.NoError(t, err)
	doc["after"] = encoded
	merged, err := json.MarshalIndent(doc, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(out, merged, 0o644))
}
