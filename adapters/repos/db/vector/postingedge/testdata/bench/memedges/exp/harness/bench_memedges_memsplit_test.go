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
	"runtime/metrics"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
)

// The split of the footprint of a run of TestHeal1MGrow while it ingests
// (PE_MEMSPLIT; the 10M run without the dump in the background, which asks
// what raises the peak of the footprint): every memSplitEvery, a line of
// memsplit.tsv next to PE_OUT with the footprint of the process, what the Go
// runtime says of its memory (runtime/metrics) and the counters of the index,
// those of the searches of its inserts among them, so that the loads an insert
// and the time a posting are known by stretch of the growth; and whenever the
// footprint is a new high by memSplitStep, the heap profile,
// memsplit-peak.pprof, which is then that of the collection before the
// highest footprint, to within memSplitStep.

const (
	// memSplitEvery is how often a line is written.
	memSplitEvery = 10 * time.Second
	// memSplitStep is by how much the footprint must pass that of the last
	// heap profile for another to be written.
	memSplitStep = 256 << 20
)

// memSplitMetrics are the metrics of the runtime a line has: the classes of
// its memory in bytes, the collections so far, and, for the experiments on
// the search of an insert (bench_exp_test.go), what the process has allocated
// since it started, in bytes and in objects, and the CPU of the collector and
// of the goroutines that assist it, in seconds (estimates of the runtime).
var memSplitMetrics = []string{
	"/memory/classes/total:bytes",
	"/memory/classes/heap/objects:bytes",
	"/memory/classes/heap/free:bytes",
	"/memory/classes/heap/unused:bytes",
	"/memory/classes/heap/released:bytes",
	"/memory/classes/heap/stacks:bytes",
	"/memory/classes/os-stacks:bytes",
	"/memory/classes/metadata/mspan/inuse:bytes",
	"/memory/classes/metadata/mspan/free:bytes",
	"/memory/classes/metadata/mcache/inuse:bytes",
	"/memory/classes/metadata/mcache/free:bytes",
	"/memory/classes/metadata/other:bytes",
	"/memory/classes/profiling/buckets:bytes",
	"/memory/classes/other:bytes",
	"/gc/heap/live:bytes",
	"/gc/heap/goal:bytes",
	"/gc/cycles/total:gc-cycles",
	"/gc/heap/allocs:bytes",
	"/gc/heap/allocs:objects",
	"/cpu/classes/gc/total:cpu-seconds",
	"/cpu/classes/gc/mark/assist:cpu-seconds",
}

// memSplitCounters are the counters of the index a line has (heal1mCounters).
var memSplitCounters = []string{
	"inserted", "searchLoads", "searchNs", "searchRounds", "assignNs", "writeNs", "splitNs", "inverseNs",
	"inverseEdges", "inversePostings", "splits", "layouts", "layoutVectors", "journalBytes",
	// The postings the centroid graph returned that the index had retired,
	// which it leaves out (the fix of the failure of t10-a3).
	"retiredEntries",
}

// memSplitRun writes memsplit.tsv into dir until stop is closed. begin is the
// start of the timed inserts and done how many vectors are in.
func memSplitRun(stop <-chan struct{}, begin time.Time, done *atomic.Int64, p *Persistent, dir string,
	logger logrus.FieldLogger,
) {
	fail := func(err error) {
		logger.WithField("action", "memsplit").Errorf("the split of the footprint stops here: %v", err)
	}
	f, err := os.Create(filepath.Join(dir, "memsplit.tsv"))
	if err != nil {
		fail(err)
		return
	}
	defer f.Close()
	header := []string{"seconds", "done", "footprint", "lifetimePeak", "profiled"}
	header = append(header, memSplitMetrics...)
	header = append(header, memSplitCounters...)
	if _, err := f.WriteString(strings.Join(header, "\t") + "\n"); err != nil {
		fail(err)
		return
	}
	samples := make([]metrics.Sample, len(memSplitMetrics))
	for i, name := range memSplitMetrics {
		samples[i].Name = name
	}
	profiledAt := uint64(0)
	tick := time.NewTicker(memSplitEvery)
	defer tick.Stop()
	line := make([]string, 0, len(header))
	// A line when the timed inserts start, one every memSplitEvery, and one
	// when stop is closed: what the runtime counts from its start (what the
	// process allocated, the CPU of its collector) is read over the whole
	// ingest by the difference of the last line and the first.
	write := func() bool {
		_, footprint, lifetime, err := memRusageV4()
		if err != nil {
			fail(err)
			return false
		}
		profiled := "0"
		if footprint >= profiledAt+memSplitStep {
			if err := memSplitProfile(filepath.Join(dir, "memsplit-peak.pprof")); err != nil {
				fail(err)
				return false
			}
			profiledAt, profiled = footprint, "1"
		}
		metrics.Read(samples)
		counters, err := heal1mCounters(p)
		if err != nil {
			fail(err)
			return false
		}
		line = append(line[:0], strconv.FormatFloat(time.Since(begin).Seconds(), 'f', 1, 64),
			strconv.FormatInt(done.Load(), 10), strconv.FormatUint(footprint, 10),
			strconv.FormatUint(lifetime, 10), profiled)
		for _, s := range samples {
			switch s.Value.Kind() {
			case metrics.KindUint64:
				line = append(line, strconv.FormatUint(s.Value.Uint64(), 10))
			case metrics.KindFloat64:
				line = append(line, strconv.FormatFloat(s.Value.Float64(), 'f', 3, 64))
			default:
				line = append(line, "0")
			}
		}
		for _, name := range memSplitCounters {
			v, _ := counters[name].(float64)
			line = append(line, strconv.FormatFloat(v, 'f', 0, 64))
		}
		if _, err := f.WriteString(strings.Join(line, "\t") + "\n"); err != nil {
			fail(err)
			return false
		}
		return true
	}
	if !write() {
		return
	}
	for {
		select {
		case <-stop:
			write()
			return
		case <-tick.C:
		}
		if !write() {
			return
		}
	}
}

// memSplitProfile writes the heap profile to path, whole or not at all.
func memSplitProfile(path string) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if err := pprof.Lookup("heap").WriteTo(f, 0); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
