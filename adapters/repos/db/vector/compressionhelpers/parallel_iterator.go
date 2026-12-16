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

package compressionhelpers

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
)

type parallelIterator[T byte | uint64] struct {
	bucket              *lsmkv.Bucket
	parallel            int
	logger              logrus.FieldLogger
	loadId              func([]byte) uint64
	fromCompressedBytes func(compressed []byte, buf *[]T) []T

	// a simple counter that each routine can write to atomically. It is used to
	// track progress and display it to the user.
	loaded atomic.Int64
	// rather than tracking every tick which adds a lot of synchronization overhead,
	// only track every trackInterval-th tick.
	trackInterval int64
	// how often to report progress to the user (via logs)
	reportProgressInterval time.Duration
	// how often to check for context cancellation
	checkContextEveryN int

	// the length in bytes that every compressed vector in the bucket is
	// expected to have, zero if not known. See WithExpectedCompressedLength.
	expectedCompressedLen int
	// counts the compressed vectors skipped for not having that length
	unexpectedLen atomic.Int64
}

// maxUnexpectedLenLogs limits how many compressed vectors of unexpected
// length a single iteration logs individually. A bucket that was written with
// another quantizer can hold millions of them.
const maxUnexpectedLenLogs = 10

type parallelIteratorConfig struct {
	expectedCompressedLen int
}

// ParallelIteratorOption configures an optional behavior of the iterator
// that NewParallelIterator creates.
type ParallelIteratorOption func(*parallelIteratorConfig)

// WithExpectedCompressedLength tells the iterator the length in bytes of the
// compressed vectors the bucket is supposed to hold. A compressed vector of
// any other length was not written by the quantizer that is about to read it.
// The iterator leaves it out of the results and logs an error with its id, the
// iteration itself carries on. A length of zero or less disables the check.
func WithExpectedCompressedLength(length int) ParallelIteratorOption {
	return func(cfg *parallelIteratorConfig) {
		cfg.expectedCompressedLen = length
	}
}

func NewParallelIterator[T byte | uint64](bucket *lsmkv.Bucket, parallel int, loadId func([]byte) uint64, fromCompressedBytes func(compressed []byte, buf *[]T) []T,
	logger logrus.FieldLogger, opts ...ParallelIteratorOption,
) *parallelIterator[T] {
	var cfg parallelIteratorConfig
	for _, opt := range opts {
		opt(&cfg)
	}

	return &parallelIterator[T]{
		bucket:                 bucket,
		parallel:               parallel,
		logger:                 logger,
		loadId:                 loadId,
		fromCompressedBytes:    fromCompressedBytes,
		trackInterval:          1000,
		reportProgressInterval: 5 * time.Second,
		checkContextEveryN:     1000,
		expectedCompressedLen:  cfg.expectedCompressedLen,
	}
}

func (cpi *parallelIterator[T]) IterateAll(ctx context.Context) (out chan []VecAndID[T], aborted chan bool) {
	out = make(chan []VecAndID[T])
	aborted = make(chan bool, 1)
	cpi.unexpectedLen.Store(0)

	if ctx.Err() != nil {
		aborted <- true
		close(aborted)
		close(out)
		return out, aborted
	}

	if cpi.parallel <= 1 {
		// caller explicitly wants no parallelism, fallback to regular cursor
		return cpi.iterateAllNoConcurrency(ctx)
	}

	// We need one fewer seed than our desired parallel factor, that is because
	// we will add one routine that starts with cursor.First() and reads to the
	// first checkpoint, therefore we will have len(checkpoints) + 1 routines in
	// total.
	seedCount := cpi.parallel - 1
	seeds := cpi.bucket.QuantileKeys(seedCount)
	if len(seeds) == 0 {
		// quantile keys are derived from flushed segments only, so an absence
		// of seeds means no segments — not necessarily no data: the bucket may
		// still hold entries in the memtable (e.g. recovered from the WAL
		// after a restart). Fall back to a single sequential cursor, which
		// also covers the memtable.
		return cpi.iterateAllNoConcurrency(ctx)
	}

	// only start tracking once we know this path does the iteration itself
	// (the fallbacks above track their own progress)
	stopTracking := cpi.startTracking()

	wg := sync.WaitGroup{}
	abort := &atomic.Bool{}

	// There are three scenarios:
	// 1. Read from beginning to first checkpoint
	// 2. Read from checkpoint n to checkpoint n+1
	// 3. Read from last checkpoint to end

	extract := func(k, v []byte, buf *[]T) VecAndID[T] {
		id := cpi.loadId(k)
		vec := cpi.fromCompressedBytes(v, buf)
		return VecAndID[T]{Id: id, Vec: vec}
	}

	// S1: Read from beginning to first checkpoint:
	wg.Add(1)
	enterrors.GoWrapper(func() {
		defer wg.Done()

		c := cpi.bucket.Cursor()
		defer c.Close()

		// The first call of cpi.fromCompressedBytes will allocate a buffer into localBuf
		// which can then be used for the rest of the calls. Once the buffer runs
		// out, the next call will allocate a new buffer.
		var localBuf []T
		localResults := make([]VecAndID[T], 0, 10_000)

		n := 1
		for k, v := c.First(); k != nil && bytes.Compare(k, seeds[0]) < 0; k, v = c.Next() {
			if n%cpi.checkContextEveryN == 0 && ctx.Err() != nil {
				abort.Store(true)
				break
			}
			n++

			if len(k) == 0 {
				cpi.logger.WithFields(logrus.Fields{
					"action": "hnsw_compressed_vector_cache_prefill",
					"len":    len(v),
					"lenk":   len(k),
				}).Debug("skipping compressed vector with unexpected length")
				continue
			}
			if cpi.loadId(k) > MaxValidID {
				cpi.logger.WithFields(logrus.Fields{
					"action": "hnsw_compressed_vector_cache_prefill",
					"len":    len(v),
					"lenk":   len(k),
				}).Debug("skipping compressed vector with unexpected key endianness")
				continue
			}
			if cpi.hasUnexpectedLength(k, v) {
				continue
			}

			localResults = append(localResults, extract(k, v, &localBuf))
			cpi.trackIndividual(len(localResults))
		}
		localResults = cpi.cleanUpTempAllocs(localResults, &localBuf)

		out <- localResults
	}, cpi.logger)

	// S2: Read from checkpoint n to checkpoint n+1, stop at last checkpoint:
	for i := 0; i < len(seeds)-1; i++ {
		wg.Add(1)
		start := seeds[i]
		end := seeds[i+1]

		enterrors.GoWrapper(func() {
			defer wg.Done()

			c := cpi.bucket.Cursor()
			defer c.Close()

			// The first call of cpi.fromCompressedBytes will allocate a buffer into localBuf
			// which can then be used for the rest of the calls. Once the buffer runs
			// out, the next call will allocate a new buffer.
			var localBuf []T
			localResults := make([]VecAndID[T], 0, 10_000)

			n := 1
			for k, v := c.Seek(start); k != nil && bytes.Compare(k, end) < 0; k, v = c.Next() {
				if n%cpi.checkContextEveryN == 0 && ctx.Err() != nil {
					abort.Store(true)
					break
				}
				n++

				if len(k) == 0 {
					cpi.logger.WithFields(logrus.Fields{
						"action": "hnsw_compressed_vector_cache_prefill",
						"len":    len(v),
						"lenk":   len(k),
					}).Debug("skipping compressed vector with unexpected length")
					continue
				}
				if cpi.loadId(k) > MaxValidID {
					cpi.logger.WithFields(logrus.Fields{
						"action": "hnsw_compressed_vector_cache_prefill",
						"len":    len(v),
						"lenk":   len(k),
					}).Debug("skipping compressed vector with unexpected key endianness")
					continue
				}
				if cpi.hasUnexpectedLength(k, v) {
					continue
				}

				localResults = append(localResults, extract(k, v, &localBuf))
				cpi.trackIndividual(len(localResults))
			}
			localResults = cpi.cleanUpTempAllocs(localResults, &localBuf)

			out <- localResults
		}, cpi.logger)
	}

	// S3: Read from last checkpoint to end:
	wg.Add(1)
	enterrors.GoWrapper(func() {
		defer wg.Done()

		c := cpi.bucket.Cursor()
		defer c.Close()

		// The first call of cpi.fromCompressedBytes will allocate a buffer into localBuf
		// which can then be used for the rest of the calls. Once the buffer runs
		// out, the next call will allocate a new buffer.
		var localBuf []T
		localResults := make([]VecAndID[T], 0, 10_000)

		n := 1
		for k, v := c.Seek(seeds[len(seeds)-1]); k != nil; k, v = c.Next() {
			if n%cpi.checkContextEveryN == 0 && ctx.Err() != nil {
				abort.Store(true)
				break
			}
			n++

			if len(k) == 0 {
				cpi.logger.WithFields(logrus.Fields{
					"action": "hnsw_compressed_vector_cache_prefill",
					"len":    len(v),
					"lenk":   len(k),
				}).Debug("skipping compressed vector with unexpected length")
				continue
			}
			if cpi.loadId(k) > MaxValidID {
				cpi.logger.WithFields(logrus.Fields{
					"action": "hnsw_compressed_vector_cache_prefill",
					"len":    len(v),
					"lenk":   len(k),
				}).Debug("skipping compressed vector with unexpected key endianness")
				continue
			}
			if cpi.hasUnexpectedLength(k, v) {
				continue
			}

			localResults = append(localResults, extract(k, v, &localBuf))
			cpi.trackIndividual(len(localResults))
		}
		localResults = cpi.cleanUpTempAllocs(localResults, &localBuf)

		out <- localResults
	}, cpi.logger)

	enterrors.GoWrapper(func() {
		wg.Wait()
		stopTracking()
		cpi.reportUnexpectedLengths()
		aborted <- abort.Load()
		close(aborted)
		close(out)
	}, cpi.logger)

	return out, aborted
}

func (cpi *parallelIterator[T]) iterateAllNoConcurrency(ctx context.Context) (out chan []VecAndID[T], aborted chan bool) {
	out = make(chan []VecAndID[T])
	aborted = make(chan bool, 1)
	stopTracking := cpi.startTracking()

	enterrors.GoWrapper(func() {
		defer close(out)
		defer close(aborted)
		defer stopTracking()

		c := cpi.bucket.Cursor()
		defer c.Close()

		// The first call of cpi.fromCompressedBytes will allocate a buffer into localBuf
		// which can then be used for the rest of the calls. Once the buffer runs
		// out, the next call will allocate a new buffer.
		var localBuf []T
		localResults := make([]VecAndID[T], 0, 10_000)

		checkEveryN := 10
		n := 1
		abort := false
		for k, v := c.First(); k != nil; k, v = c.Next() {
			if n%checkEveryN == 0 && ctx.Err() != nil {
				abort = true
				break
			}
			n++

			if len(k) == 0 {
				cpi.logger.WithFields(logrus.Fields{
					"action": "hnsw_compressed_vector_cache_prefill",
					"len":    len(v),
					"lenk":   len(k),
				}).Debug("skipping compressed vector with unexpected length")
				continue
			}
			if cpi.hasUnexpectedLength(k, v) {
				continue
			}
			id := cpi.loadId(k)
			vec := cpi.fromCompressedBytes(v, &localBuf)
			localResults = append(localResults, VecAndID[T]{Id: id, Vec: vec})
			cpi.trackIndividual(len(localResults))
		}
		cpi.reportUnexpectedLengths()

		out <- localResults
		aborted <- abort
	}, cpi.logger)

	return out, aborted
}

func (cpi *parallelIterator[T]) startTracking() func() {
	cpi.loaded.Store(0)

	t := time.NewTicker(cpi.reportProgressInterval)
	cancel := make(chan struct{})

	enterrors.GoWrapper(func() {
		start := time.Now()
		lastReported := start
		last := int64(0)

		p := message.NewPrinter(language.English)

		for {
			select {
			case now := <-t.C:
				loaded := cpi.loaded.Load()
				elapsed := now.Sub(start)
				elapsedSinceLast := now.Sub(lastReported)
				rate := float64(loaded-last) / elapsedSinceLast.Seconds()
				totalRate := float64(loaded) / elapsed.Seconds()

				cpi.logger.WithFields(logrus.Fields{
					"action":                "hnsw_compressed_vector_cache_prefill_progress",
					"loaded":                loaded,
					"rate_per_second":       int(rate),
					"total_rate_per_second": int(totalRate),
					"elapsed_total":         elapsed,
				}).Infof("loaded %s vectors in %s, current rate is %s vectors/s, total rate is %s vectors/s",
					p.Sprintf("%d", loaded), elapsed.Round(10*time.Millisecond),
					p.Sprintf("%.0f", rate), p.Sprintf("%.0f", totalRate))

				last = loaded
			case <-cancel:
				t.Stop()
				close(cancel)
				return
			}
		}
	}, cpi.logger)

	return func() {
		cancel <- struct{}{}
	}
}

func (cpi *parallelIterator[T]) trackIndividual(loaded int) {
	// Possibly a premature optimization, the idea is to reduce the necessary
	// synchronization when we load from hundreds of goroutines in parallel.
	// Rather than tracking every single tick, we track in chunks of
	// cpi.trackInterval.
	if int64(loaded)%cpi.trackInterval == 0 {
		cpi.loaded.Add(cpi.trackInterval)
	}
}

// hasUnexpectedLength reports whether the compressed vector v stored under
// key k must be left out because it does not have the length the caller
// announced with WithExpectedCompressedLength. Such a vector is logged, but
// it does not stop the iteration: whoever needs it can still read it from the
// bucket, where it remains untouched.
func (cpi *parallelIterator[T]) hasUnexpectedLength(k, v []byte) bool {
	if cpi.expectedCompressedLen <= 0 || len(v) == cpi.expectedCompressedLen {
		return false
	}

	if cpi.unexpectedLen.Add(1) <= maxUnexpectedLenLogs {
		id := cpi.loadId(k)
		cpi.logger.WithFields(logrus.Fields{
			"action":       "hnsw_compressed_vector_cache_prefill",
			"id":           id,
			"len":          len(v),
			"expected_len": cpi.expectedCompressedLen,
		}).Errorf("skipping compressed vector of id %d: its length of %d bytes does not match the %d bytes of the quantizer's codes",
			id, len(v), cpi.expectedCompressedLen)
	}
	return true
}

// reportUnexpectedLengths logs how many compressed vectors the iteration
// skipped in total, as only the first few are logged individually.
func (cpi *parallelIterator[T]) reportUnexpectedLengths() {
	skipped := cpi.unexpectedLen.Load()
	if skipped == 0 {
		return
	}

	cpi.logger.WithFields(logrus.Fields{
		"action":       "hnsw_compressed_vector_cache_prefill",
		"skipped":      skipped,
		"expected_len": cpi.expectedCompressedLen,
	}).Errorf("skipped %d compressed vectors whose length does not match the %d bytes of the quantizer's codes",
		skipped, cpi.expectedCompressedLen)
}

type VecAndID[T uint64 | byte] struct {
	Id  uint64
	Vec []T
}

func (cpi *parallelIterator[T]) cleanUpTempAllocs(localResults []VecAndID[T], localBuf *[]T) []VecAndID[T] {
	usedSpaceInBuffer := cap(*localBuf) - len(*localBuf)
	if len(localResults) == 0 || usedSpaceInBuffer == cap(*localBuf) {
		return localResults
	}

	// We allocate localBuf in chunks of 1000 vectors to avoid allocations for every single vector we load, which is a
	// big performance improvement.
	// However, we allocate that per go-routine and in the worst case we'd waste 1000*lengthOneVec*num_cores*2 bytes per
	// index. For MT with many small tenants this can add up to quite a bit of memory
	// This function creates a slice that exactly fits all elements in the last iteration, copies all data over from
	// localBuf and reassigns everything to the new buffer

	// localBuf is written to from the back => there is unused space at the front
	// and the used space holds the most recent entries in reverse order: the
	// last entry of localResults sits at the front of the used space.
	used := (*localBuf)[len(*localBuf):cap(*localBuf)]

	// Find the entries that live in this buffer by walking localResults from
	// the back and the used space from the front. Every entry is measured by
	// its own length: the entries are not guaranteed to be equally long, and
	// cutting the buffer by a single length would hand every entry behind a
	// differently sized one the bytes of its neighbours.
	firstToRecopy := len(localResults)
	offset := 0
	for offset < len(used) && firstToRecopy > 0 {
		vec := localResults[firstToRecopy-1].Vec
		if len(vec) > len(used)-offset || (len(vec) > 0 && &vec[0] != &used[offset]) {
			break
		}
		offset += len(vec)
		firstToRecopy--
	}
	if offset != len(used) {
		// The entries do not line up with the buffer. That is unexpected, but
		// keeping the oversized buffer only costs memory, whereas re-pointing
		// an entry at the wrong bytes would silently corrupt it.
		return localResults
	}

	// copy used data over to new buf
	fittingLocalBuf := make([]T, len(used))
	copy(fittingLocalBuf, used)

	// order is important. To get the correct mapping we need to iterate:
	// - localResults from the back
	// - fittingLocalBuf from the front
	// Only entries that already exist are re-pointed, localResults never grows.
	for i := len(localResults) - 1; i >= firstToRecopy; i-- {
		length := len(localResults[i].Vec)
		localResults[i].Vec = fittingLocalBuf[:length]
		fittingLocalBuf = fittingLocalBuf[length:]
	}

	// explicitly tell GC that the old buffer can go away
	*localBuf = nil

	return localResults
}
