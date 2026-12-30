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
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

func TestCompressedParallelIterator(t *testing.T) {
	// enough vectors so that ctx will be checked while cursor is running
	testsCancellable := []iteratorTestCase{
		{
			name:      "many vectors, many parallel routines",
			totalVecs: 1000,
			parallel:  16,
		},
		{
			name:      "many vectors, more than allocation size per routine, two routines",
			totalVecs: 2020,
			parallel:  2,
		},
		{
			name:      "many vectors, single routine",
			totalVecs: 1000,
			parallel:  1,
		},
	}

	tests := append(testsCancellable, []iteratorTestCase{
		{
			name:      "single vector, many parallel routines",
			totalVecs: 1,
			parallel:  16,
		},
		{
			name:      "two vectors, many parallel routines",
			totalVecs: 2,
			parallel:  16,
		},
		{
			name:      "three vectors, many parallel routines",
			totalVecs: 3,
			parallel:  16,
		},
		{
			name:      "one fewer vectors than routines",
			totalVecs: 5,
			parallel:  6,
		},
		{
			name:      "matching vectors and routines",
			totalVecs: 6,
			parallel:  6,
		},
		{
			name:      "one more vector than routines",
			totalVecs: 7,
			parallel:  6,
		},
	}...)

	quantization := []string{"pq", "bq", "sq"}
	testsWithQuantization := make([]iteratorTestCase, len(tests)*len(quantization))
	for i, test := range tests {
		for j, q := range quantization {
			test.quantization = q
			testsWithQuantization[i*len(quantization)+j] = test
		}
	}

	for _, test := range testsWithQuantization {
		t.Run(fmt.Sprintf("%s: %s", test.quantization, test.name), func(t *testing.T) {
			bucket := buildCompressedBucketForTest(t, test.totalVecs, true)
			defer bucket.Shutdown(context.Background())

			logger, _ := logrustest.NewNullLogger()
			loadId := binary.BigEndian.Uint64
			switch test.quantization {
			case "pq":
				assertValue := func(t *testing.T, vec VecAndID[byte]) {
					valAsUint64 := binary.LittleEndian.Uint64(vec.Vec)
					assert.Equal(t, vec.Id, valAsUint64)
				}
				q := &ProductQuantizer{}
				fromCompressed := q.FromCompressedBytesWithSubsliceBuffer
				cpi := NewParallelIterator(bucket, test.parallel, loadId, fromCompressed, logger)
				testIterator(t, cpi, test, assertValue)

			case "bq":
				assertValue := func(t *testing.T, vec VecAndID[uint64]) {
					assert.Equal(t, vec.Id, vec.Vec[0])
				}
				q := NewBinaryQuantizer(nil)
				fromCompressed := q.FromCompressedBytesWithSubsliceBuffer
				cpi := NewParallelIterator(bucket, test.parallel, loadId, fromCompressed, logger)
				testIterator(t, cpi, test, assertValue)

			case "sq":
				assertValue := func(t *testing.T, vec VecAndID[byte]) {
					valAsUint64 := binary.LittleEndian.Uint64(vec.Vec)
					assert.Equal(t, vec.Id, valAsUint64)
				}
				q := &ScalarQuantizer{}
				fromCompressed := q.FromCompressedBytesWithSubsliceBuffer
				cpi := NewParallelIterator(bucket, test.parallel, loadId, fromCompressed, logger)
				testIterator(t, cpi, test, assertValue)

			default:
				t.Fatalf("unknown quantization: %s", test.quantization)
			}
		})
	}

	t.Run("aborted pq", func(t *testing.T) {
		logger, _ := logrustest.NewNullLogger()
		loadId := binary.BigEndian.Uint64
		q := &ProductQuantizer{}
		fromCompressed := q.FromCompressedBytesWithSubsliceBuffer

		t.Run("context already cancelled", func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					bucket := buildCompressedBucketForTest(t, test.totalVecs, true)
					defer bucket.Shutdown(context.Background())

					cpi := NewParallelIterator(bucket, test.parallel, loadId, fromCompressed, logger)
					ctxCancelled, cancel := context.WithCancel(context.Background())
					cancel()

					vecsCh, abortedCh := cpi.IterateAll(ctxCancelled)
					require.True(t, <-abortedCh, "iterator should have been aborted")

					_, ok := <-vecsCh
					require.False(t, ok, "vectors channel should be empty")
				})
			}
		})

		t.Run("context cancelled in the meantime", func(t *testing.T) {
			for _, test := range testsCancellable {
				t.Run(test.name, func(t *testing.T) {
					bucket := buildCompressedBucketForTest(t, test.totalVecs, true)
					defer bucket.Shutdown(context.Background())

					cpi := NewParallelIterator(bucket, test.parallel, loadId, fromCompressed, logger)
					cpi.checkContextEveryN = 10 // make sure we check context often enough for this test
					ctxCancellable, cancel := context.WithCancel(context.Background())

					vecsCh, abortedCh := cpi.IterateAll(ctxCancellable)
					cancel()

					var allVecs []VecAndID[byte]
					for vecs := range vecsCh {
						allVecs = append(allVecs, vecs...)
					}

					require.True(t, <-abortedCh, "iterator should have been aborted")

					idsFound := make(map[uint64]struct{})
					for _, vec := range allVecs {
						_, ok := idsFound[vec.Id]
						require.False(t, ok, "id %d found more than once", vec.Id)
						idsFound[vec.Id] = struct{}{}

						valAsUint64 := binary.LittleEndian.Uint64(vec.Vec)
						assert.Equal(t, vec.Id, valAsUint64)
					}
					require.Greater(t, test.totalVecs, len(idsFound))
				})
			}
		})
	})
}

type iteratorTestCase struct {
	name         string
	totalVecs    int
	parallel     int
	quantization string
}

func testIterator[T uint64 | byte](t *testing.T, cpi *parallelIterator[T], test iteratorTestCase,
	assertValue func(t *testing.T, vec VecAndID[T]),
) {
	require.NotNil(t, cpi)

	vecsCh, abortedCh := cpi.IterateAll(context.Background())
	idsFound := make(map[uint64]struct{})
	for vecs := range vecsCh {
		for _, vec := range vecs {
			if _, ok := idsFound[vec.Id]; ok {
				t.Errorf("id %d found more than once", vec.Id)
			}
			idsFound[vec.Id] = struct{}{}

			assertValue(t, vec)
		}
	}

	// assert all ids are found
	// we already know that the ids are unique, so we can just check the
	// length
	require.Len(t, idsFound, test.totalVecs)
	require.False(t, <-abortedCh)
}

func buildCompressedBucketForTest(t *testing.T, totalVecs int, flush bool) *lsmkv.Bucket {
	ctx := context.Background()
	logger, _ := logrustest.NewNullLogger()
	bucket, err := lsmkv.NewBucketCreator().NewBucket(ctx, t.TempDir(), "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
		lsmkv.WithPread(true), lsmkv.WithSegmentsChecksumValidationEnabled(false), lsmkv.WithStrategy(lsmkv.StrategyReplace))
	require.Nil(t, err)

	for i := 0; i < totalVecs; i++ {
		key := make([]byte, 8)
		val := make([]byte, 8)

		binary.BigEndian.PutUint64(key, uint64(i))
		// make the actual vector the same as the key that makes it easy to do some
		// basic checks
		binary.LittleEndian.PutUint64(val, uint64(i))

		err := bucket.Put(key, val)
		require.Nil(t, err)
	}

	if flush {
		require.Nil(t, bucket.FlushAndSwitch())
	}

	return bucket
}

// TestCleanUpTempAllocsMixedCodeLengths pins that the last buffer chunk of a
// range is recopied code by code. cleanUpTempAllocs used to cut the recopied
// chunk into codes of the length of the range's first code, so a single code
// of another length in the chunk shifted every neighbouring code, and a short
// first code additionally grew the results with zero-value (Id 0) entries.
func TestCleanUpTempAllocsMixedCodeLengths(t *testing.T) {
	const (
		short   = 4
		regular = 8
		long    = 16
	)

	repeat := func(length, n int) []int {
		out := make([]int, n)
		for i := range out {
			out[i] = length
		}
		return out
	}

	tests := []struct {
		name string
		// length of each code in insertion order. The decoders allocate a
		// chunk of 1000x the length of the code that does not fit anymore.
		lengths []int
	}{
		{
			name:    "uniform lengths",
			lengths: repeat(regular, 5),
		},
		{
			name:    "short code first",
			lengths: []int{short, regular, regular, regular, regular},
		},
		{
			name:    "short code in the middle",
			lengths: []int{regular, regular, short, regular, regular},
		},
		{
			name:    "long code first",
			lengths: []int{long, regular, regular, regular, regular},
		},
		{
			name:    "empty code first",
			lengths: []int{0, regular, regular},
		},
		{
			// the first 1000 codes fill their chunk completely, the mixed
			// lengths live in a second chunk and only those must be recopied
			name:    "mixed lengths after a full chunk",
			lengths: append(repeat(regular, 1000), short, regular, long),
		},
		{
			// the second code does not fit into what is left of the first
			// chunk, which is abandoned with a single code in it
			name:    "mixed lengths after an abandoned chunk",
			lengths: []int{1, 1000, regular, short, regular},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Run("byte codes", func(t *testing.T) {
				q := &ProductQuantizer{}
				testCleanUpTempAllocs(t, test.lengths, 1, q.FromCompressedBytesWithSubsliceBuffer)
			})
			t.Run("uint64 codes", func(t *testing.T) {
				q := NewBinaryQuantizer(nil)
				testCleanUpTempAllocs(t, test.lengths, 8, q.FromCompressedBytesWithSubsliceBuffer)
			})
		})
	}
}

// testCleanUpTempAllocs carves one code per entry of lengths out of a local
// buffer, the same way the iterator's cursor loops do, and asserts that
// cleanUpTempAllocs hands every code back unchanged.
func testCleanUpTempAllocs[T byte | uint64](t *testing.T, lengths []int, bytesPerElement int,
	fromCompressed func(compressed []byte, buf *[]T) []T,
) {
	logger, _ := logrustest.NewNullLogger()
	cpi := NewParallelIterator(nil, 1, binary.BigEndian.Uint64, fromCompressed, logger)

	var localBuf []T
	localResults := make([]VecAndID[T], 0, len(lengths))
	want := make([]VecAndID[T], 0, len(lengths))
	for i, length := range lengths {
		compressed := make([]byte, length*bytesPerElement)
		for j := range compressed {
			// 251 is prime, so codes of different entries differ in content
			compressed[j] = byte((i*31 + j) % 251)
		}

		// ids start at 1 so that a zero-value entry can not hide
		id := uint64(i + 1)
		vec := fromCompressed(compressed, &localBuf)
		localResults = append(localResults, VecAndID[T]{Id: id, Vec: vec})
		want = append(want, VecAndID[T]{Id: id, Vec: slices.Clone(vec)})
	}
	lastChunk := localBuf[:cap(localBuf)]
	require.NotEmpty(t, localBuf, "test setup: the last chunk must have unused space to give back")

	got := cpi.cleanUpTempAllocs(localResults, &localBuf)

	// The codes of the last chunk must have moved to their own allocation,
	// otherwise the oversized chunk stays reachable. Overwriting the chunk
	// proves that no returned code still points into it.
	for i := range lastChunk {
		lastChunk[i] = ^T(0)
	}

	require.Len(t, got, len(want), "cleanup must neither add nor drop entries")
	for i := range want {
		require.Equal(t, want[i].Id, got[i].Id, "entry %d", i)
		require.Len(t, got[i].Vec, len(want[i].Vec), "code length of id %d", want[i].Id)
		require.True(t, slices.Equal(want[i].Vec, got[i].Vec),
			"code of id %d: want %v, got %v", want[i].Id, want[i].Vec, got[i].Vec)
	}
	require.Nil(t, localBuf, "the oversized chunk must be released")
}

// A decoder is free to ignore the buffer it is offered. If the entries do not
// sit in the buffer back to back, cleanUpTempAllocs can not tell which bytes
// belong to which entry and must leave all of them alone.
func TestCleanUpTempAllocsEntriesOutsideOfBuffer(t *testing.T) {
	logger, _ := logrustest.NewNullLogger()
	q := &ProductQuantizer{}
	cpi := NewParallelIterator(nil, 1, binary.BigEndian.Uint64, q.FromCompressedBytesWithSubsliceBuffer, logger)

	// 16 of the 64 bytes of the buffer are in use, by nobody we know of
	buf := make([]byte, 64)
	for i := range buf {
		buf[i] = 0xAA
	}
	localBuf := buf[:48]

	// the lengths add up to the used space, the locations do not match
	localResults := []VecAndID[byte]{
		{Id: 1, Vec: []byte{1, 2, 3, 4, 5, 6, 7, 8}},
		{Id: 2, Vec: []byte{9, 10, 11, 12, 13, 14, 15, 16}},
	}
	want := []VecAndID[byte]{
		{Id: 1, Vec: slices.Clone(localResults[0].Vec)},
		{Id: 2, Vec: slices.Clone(localResults[1].Vec)},
	}

	got := cpi.cleanUpTempAllocs(localResults, &localBuf)

	require.Equal(t, want, got)
	require.Len(t, localBuf, 48, "the buffer must stay as it is")
}

// TestCompressedParallelIteratorMixedLengths iterates over a bucket in which
// a few compressed vectors have another length than the rest, as if another
// quantizer had written into the same bucket.
func TestCompressedParallelIteratorMixedLengths(t *testing.T) {
	const (
		// more than one buffer chunk per routine for the low parallel factors
		totalVecs = 2500
		regular   = 8
	)
	// id -> length of its compressed vector, covering both ends of the bucket
	odd := map[uint64]int{0: 4, 1: 16, 999: 4, 1000: 16, 1777: 4, 2499: 16}

	lengthOf := func(id uint64) int {
		if length, ok := odd[id]; ok {
			return length
		}
		return regular
	}
	loadId := binary.BigEndian.Uint64
	q := &ProductQuantizer{}
	fromCompressed := q.FromCompressedBytesWithSubsliceBuffer

	for _, parallel := range []int{1, 2, 16} {
		t.Run(fmt.Sprintf("parallel %d", parallel), func(t *testing.T) {
			bucket, want := buildMixedLengthBucketForTest(t, totalVecs, lengthOf)
			defer bucket.Shutdown(context.Background())

			t.Run("every vector comes back unchanged", func(t *testing.T) {
				logger, hook := logrustest.NewNullLogger()
				cpi := NewParallelIterator(bucket, parallel, loadId, fromCompressed, logger)

				got, aborted := collectIteratorForTest(t, cpi)

				require.False(t, aborted)
				require.Len(t, got, totalVecs)
				for id, vec := range want {
					require.Equal(t, vec, got[id], "compressed vector of id %d", id)
				}
				require.Empty(t, errorEntries(hook))
			})

			t.Run("vectors of unexpected length are skipped and reported", func(t *testing.T) {
				logger, hook := logrustest.NewNullLogger()
				cpi := NewParallelIterator(bucket, parallel, loadId, fromCompressed, logger,
					WithExpectedCompressedLength(regular))

				got, aborted := collectIteratorForTest(t, cpi)

				require.False(t, aborted, "an unexpected length must not abort the iteration")
				require.Len(t, got, totalVecs-len(odd))
				for id, vec := range want {
					if _, ok := odd[id]; ok {
						require.NotContains(t, got, id)
						continue
					}
					require.Equal(t, vec, got[id], "compressed vector of id %d", id)
				}

				// one error per skipped vector naming its id, and the total
				reported := map[uint64]int{}
				var totals []int64
				for _, entry := range errorEntries(hook) {
					if skipped, ok := entry.Data["skipped"]; ok {
						totals = append(totals, skipped.(int64))
						continue
					}
					id := entry.Data["id"].(uint64)
					reported[id] = entry.Data["len"].(int)
					require.Equal(t, regular, entry.Data["expected_len"])
					require.Contains(t, entry.Message, fmt.Sprintf("id %d", id))
				}
				require.Equal(t, odd, reported)
				require.Equal(t, []int64{int64(len(odd))}, totals)
			})
		})
	}

	t.Run("no vector has the expected length", func(t *testing.T) {
		// e.g. a bucket that was written entirely by another quantizer: the
		// iteration completes empty-handed and does not flood the log
		for _, parallel := range []int{1, 16} {
			t.Run(fmt.Sprintf("parallel %d", parallel), func(t *testing.T) {
				bucket, _ := buildMixedLengthBucketForTest(t, 100, func(uint64) int { return regular })
				defer bucket.Shutdown(context.Background())

				logger, hook := logrustest.NewNullLogger()
				cpi := NewParallelIterator(bucket, parallel, loadId, fromCompressed, logger,
					WithExpectedCompressedLength(regular+1))

				got, aborted := collectIteratorForTest(t, cpi)

				require.False(t, aborted)
				require.Empty(t, got)

				entries := errorEntries(hook)
				require.Len(t, entries, maxUnexpectedLenLogs+1)
				var totals []int64
				for _, entry := range entries {
					if skipped, ok := entry.Data["skipped"]; ok {
						totals = append(totals, skipped.(int64))
					}
				}
				require.Equal(t, []int64{100}, totals)
			})
		}
	})
}

// buildMixedLengthBucketForTest creates a flushed bucket of totalVecs
// compressed vectors with ids from zero. The vector of an id is lengthOf(id)
// bytes long and derived from the id. It returns the vectors by id.
func buildMixedLengthBucketForTest(t *testing.T, totalVecs int, lengthOf func(id uint64) int,
) (*lsmkv.Bucket, map[uint64][]byte) {
	ctx := context.Background()
	logger, _ := logrustest.NewNullLogger()
	bucket, err := lsmkv.NewBucketCreator().NewBucket(ctx, t.TempDir(), "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
		lsmkv.WithPread(true), lsmkv.WithSegmentsChecksumValidationEnabled(false), lsmkv.WithStrategy(lsmkv.StrategyReplace))
	require.Nil(t, err)

	vecs := make(map[uint64][]byte, totalVecs)
	for i := 0; i < totalVecs; i++ {
		id := uint64(i)
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, id)

		val := make([]byte, lengthOf(id))
		for j := range val {
			val[j] = byte((i*31 + j) % 251)
		}

		require.Nil(t, bucket.Put(key, val))
		vecs[id] = val
	}
	require.Nil(t, bucket.FlushAndSwitch())

	return bucket, vecs
}

// collectIteratorForTest drains the iterator into a map by id and fails the
// test if an id shows up more than once.
func collectIteratorForTest(t *testing.T, cpi *parallelIterator[byte]) (vecs map[uint64][]byte, aborted bool) {
	vecsCh, abortedCh := cpi.IterateAll(context.Background())

	vecs = map[uint64][]byte{}
	for chunk := range vecsCh {
		for _, vec := range chunk {
			// Do not stop the test in here: the routines of the iterator hold
			// their cursors until the channel is drained, and an open cursor
			// blocks the shutdown of the bucket.
			if _, ok := vecs[vec.Id]; ok {
				t.Errorf("id %d found more than once", vec.Id)
			}
			vecs[vec.Id] = vec.Vec
		}
	}
	return vecs, <-abortedCh
}

func errorEntries(hook *logrustest.Hook) []*logrus.Entry {
	var entries []*logrus.Entry
	for _, entry := range hook.AllEntries() {
		if entry.Level == logrus.ErrorLevel {
			entries = append(entries, entry)
		}
	}
	return entries
}

func TestCompressedParallelIteratorMemtableOnly(t *testing.T) {
	// data that only lives in the memtable (e.g. recovered from the WAL after
	// a restart, never flushed to a segment) yields no quantile-key seeds;
	// the iterator must fall back to a sequential cursor instead of reporting
	// an empty bucket
	logger, _ := logrustest.NewNullLogger()
	loadId := binary.BigEndian.Uint64
	q := NewBinaryQuantizer(nil)

	for _, totalVecs := range []int{1, 100, 3000} {
		t.Run(fmt.Sprintf("%d unflushed vectors", totalVecs), func(t *testing.T) {
			bucket := buildCompressedBucketForTest(t, totalVecs, false)
			defer bucket.Shutdown(context.Background())

			cpi := NewParallelIterator(bucket, 16, loadId,
				q.FromCompressedBytesWithSubsliceBuffer, logger)
			testIterator(t, cpi, iteratorTestCase{totalVecs: totalVecs, parallel: 16},
				func(t *testing.T, vec VecAndID[uint64]) {
					assert.Equal(t, vec.Id, vec.Vec[0])
				})
		})
	}
}
