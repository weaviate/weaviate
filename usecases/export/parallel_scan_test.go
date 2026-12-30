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

package export

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/byteops"
)

func createTestStore(t *testing.T, numObjects int) (*lsmkv.Store, int) {
	t.Helper()
	dir := t.TempDir()
	ctx := context.Background()
	logger, _ := test.NewNullLogger()

	store, err := lsmkv.New(dir, dir, logger, nil, nil,
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop())
	require.NoError(t, err)

	err = store.CreateOrLoadBucket(ctx, helpers.ObjectsBucketLSM,
		lsmkv.WithStrategy(lsmkv.StrategyReplace), lsmkv.WithCalcCountNetAdditions(true))
	require.NoError(t, err)

	bucket := store.Bucket(helpers.ObjectsBucketLSM)
	require.NotNil(t, bucket)

	inserted := 0
	// Insert objects in batches across multiple segments.
	batchSize := numObjects / 3
	if batchSize == 0 {
		batchSize = numObjects
	}

	for i := range numObjects {
		obj := createTestStorObj(t, uint64(i), "TestClass")
		data, err := obj.MarshalBinary()
		require.NoError(t, err)

		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, uint64(i))
		require.NoError(t, bucket.Put(key, data))
		inserted++

		if inserted%batchSize == 0 && inserted < numObjects {
			require.NoError(t, bucket.FlushAndSwitch())
		}
	}

	if inserted > 0 {
		require.NoError(t, bucket.FlushAndSwitch())
	}

	return store, inserted
}

func createTestStorObj(t *testing.T, id uint64, className string) *storobj.Object {
	t.Helper()
	uid := strfmt.UUID(fmt.Sprintf("00000000-0000-0000-0000-%012d", id))
	obj := &models.Object{
		ID:    uid,
		Class: className,
	}
	return storobj.FromObject(obj, nil, nil, nil)
}

// TestComputeRanges exercises the integration with real LSM buckets,
// verifying that QuantileKeys produces contiguous, well-formed ranges.
// The range-count math is covered by TestComputeNumRanges.
func TestComputeRanges(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		objects     int
		parallelism int
		minRanges   int // lower bound on expected range count
		maxRanges   int // upper bound on expected range count
	}{
		{
			name:        "single object falls back to one range",
			objects:     1,
			parallelism: runtime.GOMAXPROCS(0) * 2,
			minRanges:   1,
			maxRanges:   1,
		},
		{
			name:        "few objects falls back to one range",
			objects:     5,
			parallelism: runtime.GOMAXPROCS(0) * 2,
			minRanges:   1,
			maxRanges:   1,
		},
		{
			name:        "splitting with two ranges",
			objects:     100_000,
			parallelism: runtime.GOMAXPROCS(0) * 2,
			minRanges:   1,
			maxRanges:   2,
		},
		{
			name:        "multiple ranges from large bucket",
			objects:     250_000,
			parallelism: runtime.GOMAXPROCS(0) * 2,
			minRanges:   2,
			maxRanges:   250_000 / minObjectsPerRange,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := createTestStore(t, tc.objects)
			defer store.Shutdown(context.Background())

			bucket := store.Bucket(helpers.ObjectsBucketLSM)
			require.NotNil(t, bucket)

			ranges := computeRanges(bucket, tc.parallelism)
			require.NotEmpty(t, ranges)
			assert.GreaterOrEqual(t, len(ranges), tc.minRanges, "too few ranges")
			assert.LessOrEqual(t, len(ranges), tc.maxRanges, "too many ranges")

			// First range always starts at nil, last always ends at nil.
			assert.Nil(t, ranges[0].start)
			assert.Nil(t, ranges[len(ranges)-1].end)

			// Ranges must be contiguous: each range's end == next range's start.
			for i := 1; i < len(ranges); i++ {
				assert.Equal(t, ranges[i-1].end, ranges[i].start,
					"gap between range %d and %d", i-1, i)
			}
		})
	}
}

func TestComputeNumRanges(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		count       int
		parallelism int
		expected    int
	}{
		{
			name:        "empty bucket returns parallelism",
			count:       0,
			parallelism: 8,
			expected:    8, // computeRanges handles the empty-bucket fallback via QuantileKeys
		},
		{
			name:        "zero parallelism returns 1",
			count:       100_000,
			parallelism: 0,
			expected:    1,
		},
		{
			name:        "below minObjectsPerRange",
			count:       5_000,
			parallelism: 8,
			expected:    1,
		},
		{
			name:        "parallelism capped by minObjectsPerRange",
			count:       150_000,
			parallelism: 16,
			expected:    3, // 150k / 50k = 3
		},
		{
			name:        "parallelism is the limit",
			count:       1_000_000,
			parallelism: 4,
			expected:    4, // 1M / 50k = 20, but parallelism caps at 4
		},
		{
			name:        "maxObjectsPerRange forces more ranges than parallelism",
			count:       1_500_001,
			parallelism: 2,
			expected:    4, // ceil(1_500_001 / 500_000) = 4, exceeds parallelism
		},
		{
			name:        "exactly at maxObjectsPerRange boundary",
			count:       1_000_000,
			parallelism: 1,
			expected:    2, // 1M / 500K = 2
		},
		{
			name:        "just over one maxObjectsPerRange",
			count:       500_001,
			parallelism: 1,
			expected:    2, // ceil(500_001 / 500_000) = 2
		},
		{
			name:        "exactly one maxObjectsPerRange",
			count:       500_000,
			parallelism: 1,
			expected:    1, // 500K / 500K = 1
		},
		{
			name:        "very large shard",
			count:       5_000_000,
			parallelism: 4,
			expected:    10, // ceil(5M / 500K) = 10, exceeds parallelism of 4
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.expected, computeNumRanges(tc.count, tc.parallelism))
		})
	}
}

// scanToRows is a test helper that calls scanRangeToWriter with an in-memory
// ParquetWriter and returns the decoded rows (or error). The writer is
// created lazily on first row, matching production behavior.
func scanToRows(t *testing.T, ctx context.Context, bucket *lsmkv.Bucket, start, end []byte) ([]ParquetRow, error) {
	t.Helper()
	var buf bytes.Buffer
	var writer *ParquetWriter

	scanErr := scanRangeToWriter(ctx, bucket, start, end, func() (*ParquetWriter, error) {
		if writer != nil {
			return writer, nil
		}
		var err error
		writer, err = NewParquetWriter(&buf)
		return writer, err
	})
	if writer != nil {
		require.NoError(t, writer.Close())
	}
	if scanErr != nil {
		return nil, scanErr
	}
	if writer == nil {
		// Empty range — no writer was created.
		return nil, nil
	}
	return readParquetRows(t, buf.Bytes()), nil
}

func TestScanRangeToWriter(t *testing.T) {
	t.Parallel()

	const numObjects = 100
	store, _ := createTestStore(t, numObjects)
	t.Cleanup(func() { store.Shutdown(context.Background()) })

	bucket := store.Bucket(helpers.ObjectsBucketLSM)
	require.NotNil(t, bucket)

	makeKey := func(i int) []byte {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(i))
		return k
	}

	optKey := func(i int) []byte {
		if i < 0 {
			return nil
		}
		return makeKey(i)
	}

	expectedID := func(i int) string {
		return fmt.Sprintf("00000000-0000-0000-0000-%012d", i)
	}

	boundaryTests := []struct {
		name    string
		startAt int // negative means nil
		endAt   int // negative means nil
		count   int
		firstID string
		lastID  string
	}{
		{
			name:    "full scan with nil start and nil end",
			startAt: -1, endAt: -1,
			count: numObjects,
		},
		{
			name:    "bounded range excludes endKey",
			startAt: 10, endAt: 20,
			count:   10,
			firstID: expectedID(10),
			lastID:  expectedID(19),
		},
		{
			name:    "nil start scans from beginning",
			startAt: -1, endAt: 5,
			count:   5,
			firstID: expectedID(0),
			lastID:  expectedID(4),
		},
		{
			name:    "nil end scans to end of bucket",
			startAt: 95, endAt: -1,
			count:   5,
			firstID: expectedID(95),
			lastID:  expectedID(99),
		},
		{
			name:    "start equals end produces zero rows",
			startAt: 50, endAt: 50,
			count: 0,
		},
		{
			name:    "start beyond last key produces zero rows",
			startAt: numObjects + 10, endAt: -1,
			count: 0,
		},
	}

	for _, tc := range boundaryTests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rows, err := scanToRows(t, context.Background(), bucket, optKey(tc.startAt), optKey(tc.endAt))
			require.NoError(t, err)
			require.Len(t, rows, tc.count)
			if tc.firstID != "" {
				assert.Equal(t, tc.firstID, rows[0].ID)
			}
			if tc.lastID != "" {
				assert.Equal(t, tc.lastID, rows[len(rows)-1].ID)
			}
		})
	}

	t.Run("adjacent ranges have no overlap and no gaps", func(t *testing.T) {
		t.Parallel()
		boundary := makeKey(50)
		left, err := scanToRows(t, context.Background(), bucket, nil, boundary)
		require.NoError(t, err)
		right, err := scanToRows(t, context.Background(), bucket, boundary, nil)
		require.NoError(t, err)

		combined := append(left, right...)
		assert.Len(t, combined, numObjects)
		assertUniqueIDs(t, combined)
	})

	t.Run("canceled context returns context.Canceled", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := scanToRows(t, ctx, bucket, nil, nil)
		require.ErrorIs(t, err, context.Canceled)
	})

	// Regression for the lazy pipeline change: getWriter must NOT be
	// invoked when the range is empty, otherwise an upload pipeline
	// would be created (and its upload goroutine started) for nothing.
	t.Run("getWriter is not called for empty range", func(t *testing.T) {
		t.Parallel()
		var calls int
		err := scanRangeToWriter(context.Background(), bucket,
			makeKey(numObjects+10), makeKey(numObjects+20),
			func() (*ParquetWriter, error) {
				calls++
				return nil, fmt.Errorf("getWriter must not be called for empty range")
			})
		require.NoError(t, err)
		assert.Equal(t, 0, calls)
	})

	t.Run("getWriter is not called for entirely empty bucket", func(t *testing.T) {
		t.Parallel()
		emptyStore, _ := createTestStore(t, 0)
		t.Cleanup(func() { emptyStore.Shutdown(context.Background()) })
		emptyBucket := emptyStore.Bucket(helpers.ObjectsBucketLSM)
		require.NotNil(t, emptyBucket)

		var calls int
		err := scanRangeToWriter(context.Background(), emptyBucket, nil, nil,
			func() (*ParquetWriter, error) {
				calls++
				return nil, fmt.Errorf("getWriter must not be called for empty bucket")
			})
		require.NoError(t, err)
		assert.Equal(t, 0, calls)
	})

	// getWriter failure on the first row must propagate as a scan error.
	t.Run("getWriter failure propagates as scan error", func(t *testing.T) {
		t.Parallel()
		wantErr := fmt.Errorf("create writer failed")
		err := scanRangeToWriter(context.Background(), bucket, nil, nil,
			func() (*ParquetWriter, error) {
				return nil, wantErr
			})
		require.ErrorIs(t, err, wantErr)
	})

	// Regression: when ExportFieldsFromBinary fails before getWriter is
	// ever invoked, the lazy pipeline must not be created.
	t.Run("corrupt first object never calls getWriter", func(t *testing.T) {
		t.Parallel()

		corruptStore, _ := createTestStore(t, 0)
		t.Cleanup(func() { corruptStore.Shutdown(context.Background()) })
		corruptBucket := corruptStore.Bucket(helpers.ObjectsBucketLSM)

		corruptKey := make([]byte, 8)
		binary.BigEndian.PutUint64(corruptKey, 0)
		require.NoError(t, corruptBucket.Put(corruptKey, []byte("corrupt")))
		require.NoError(t, corruptBucket.FlushAndSwitch())

		var calls int
		err := scanRangeToWriter(context.Background(), corruptBucket, nil, nil,
			func() (*ParquetWriter, error) {
				calls++
				return nil, fmt.Errorf("should not be called")
			})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "extract export fields")
		assert.Equal(t, 0, calls, "getWriter must not be called when first object is corrupt")
	})

	t.Run("computed ranges cover all objects without duplicates or gaps", func(t *testing.T) {
		t.Parallel()

		const largeObjects = 250_000
		const parallelism = 10

		largeStore, inserted := createTestStore(t, largeObjects)
		t.Cleanup(func() { largeStore.Shutdown(context.Background()) })
		require.Equal(t, largeObjects, inserted)

		largeBucket := largeStore.Bucket(helpers.ObjectsBucketLSM)
		require.NotNil(t, largeBucket)

		ranges := computeRanges(largeBucket, parallelism)
		require.Greater(t, len(ranges), 1, "test requires multiple ranges to be meaningful")

		// Scan each range into its own in-memory parquet file.
		var allRows []ParquetRow
		for i, r := range ranges {
			rows, scanErr := scanToRows(t, context.Background(), largeBucket, r.start, r.end)
			require.NoError(t, scanErr)
			t.Logf("range %d: %d rows", i, len(rows))
			allRows = append(allRows, rows...)
		}

		assert.Len(t, allRows, largeObjects, "total rows should match inserted objects")
		assertUniqueIDs(t, allRows)

		// Verify every expected ID is present (no gaps).
		expected := make(map[string]struct{}, largeObjects)
		for i := range largeObjects {
			expected[fmt.Sprintf("00000000-0000-0000-0000-%012d", i)] = struct{}{}
		}
		for _, row := range allRows {
			delete(expected, row.ID)
		}
		assert.Empty(t, expected, "missing %d IDs from scan output", len(expected))
	})
}

// TestScanFieldRoundTrip verifies that all ParquetRow fields (vectors,
// named vectors, multi vectors, properties, timestamps) survive the full
// pipeline: bucket → cursor scan → ExportFieldsFromBinary → ParquetRow →
// parquet write → parquet read.
func TestScanFieldRoundTrip(t *testing.T) {
	t.Parallel()

	type objectSpec struct {
		name       string
		createTime int64
		updateTime int64
		vector     []float32
		namedVecs  map[string][]float32
		multiVecs  map[string][][]float32
		props      map[string]any
	}

	specs := []objectSpec{
		{
			name: "minimal",
		},
		{
			name:   "with vector",
			vector: []float32{1.5, 2.5, 3.5, 4.5},
		},
		{
			name:  "with properties",
			props: map[string]any{"title": "Hello", "count": float64(42), "active": true},
		},
		{
			name:      "with named vectors",
			namedVecs: map[string][]float32{"title": {0.1, 0.2, 0.3}, "body": {0.4, 0.5, 0.6}},
		},
		{
			name:      "with multi vectors",
			multiVecs: map[string][][]float32{"colbert": {{1.0, 2.0}, {3.0, 4.0}}},
		},
		{
			name:       "all fields",
			createTime: 1700000000000,
			updateTime: 1700000001000,
			vector:     []float32{0.1, 0.2, 0.3},
			namedVecs:  map[string][]float32{"semantic": {0.4, 0.5}},
			multiVecs:  map[string][][]float32{"colbert": {{0.6, 0.7}}},
			props:      map[string]any{"name": "full", "score": float64(0.99)},
		},
	}

	// Build a store with one object per spec.
	dir := t.TempDir()
	logger, _ := test.NewNullLogger()
	store, err := lsmkv.New(dir, dir, logger, nil, nil,
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop())
	require.NoError(t, err)
	t.Cleanup(func() { store.Shutdown(context.Background()) })

	err = store.CreateOrLoadBucket(context.Background(), helpers.ObjectsBucketLSM,
		lsmkv.WithStrategy(lsmkv.StrategyReplace))
	require.NoError(t, err)
	bucket := store.Bucket(helpers.ObjectsBucketLSM)
	require.NotNil(t, bucket)

	ids := make([]string, len(specs))
	for i, spec := range specs {
		uid := strfmt.UUID(fmt.Sprintf("00000000-0000-0000-0000-%012d", i))
		ids[i] = string(uid)

		obj := &models.Object{
			ID:                 uid,
			Class:              "TestClass",
			CreationTimeUnix:   spec.createTime,
			LastUpdateTimeUnix: spec.updateTime,
			Properties:         spec.props,
		}
		sobj := storobj.FromObject(obj, spec.vector, spec.namedVecs, spec.multiVecs)
		data, marshalErr := sobj.MarshalBinary()
		require.NoError(t, marshalErr)

		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, uint64(i))
		require.NoError(t, bucket.Put(key, data))
	}
	require.NoError(t, bucket.FlushAndSwitch())

	rows, err := scanToRows(t, context.Background(), bucket, nil, nil)
	require.NoError(t, err)
	require.Len(t, rows, len(specs))

	rowByID := make(map[string]ParquetRow, len(rows))
	for _, r := range rows {
		rowByID[r.ID] = r
	}

	for i, spec := range specs {
		t.Run(spec.name, func(t *testing.T) {
			t.Parallel()
			row, ok := rowByID[ids[i]]
			require.True(t, ok, "row not found for ID %s", ids[i])

			assert.Equal(t, spec.createTime, row.CreationTime)
			assert.Equal(t, spec.updateTime, row.UpdateTime)

			if spec.vector == nil {
				assert.Empty(t, row.Vector)
			} else {
				assert.Equal(t, byteops.Fp32SliceToBytes(spec.vector), row.Vector)
			}

			if spec.namedVecs == nil {
				assert.Empty(t, row.NamedVectors)
			} else {
				var actual map[string][]float32
				require.NoError(t, json.Unmarshal(row.NamedVectors, &actual))
				assert.Equal(t, spec.namedVecs, actual)
			}

			if spec.multiVecs == nil {
				assert.Empty(t, row.MultiVectors)
			} else {
				var actual map[string][][]float32
				require.NoError(t, json.Unmarshal(row.MultiVectors, &actual))
				assert.Equal(t, spec.multiVecs, actual)
			}

			if spec.props == nil {
				assert.Empty(t, row.Properties)
			} else {
				expected, jsonErr := json.Marshal(spec.props)
				require.NoError(t, jsonErr)
				assert.JSONEq(t, string(expected), string(row.Properties))
			}
		})
	}
}

// newTestPipeline creates a rangePipeline backed by a buffered pipe and
// ParquetWriter. The upload goroutine drains the pipe reader and sends
// uploadErr to the done channel. The bufferedPipeReader is returned so
// callers can break the pipe for error-path tests.
func newTestPipeline(t *testing.T, uploadErr error) (*rangePipeline, *bufferedPipeReader) {
	t.Helper()
	pr, pw := newBufferedPipe(defaultPipeBufferSize)
	uploadDone := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, pr)
		pr.CloseWithError(err)
		uploadDone <- uploadErr
	}()
	writer, err := NewParquetWriter(pw)
	require.NoError(t, err)
	return &rangePipeline{pw: pw, writer: writer, uploadDone: uploadDone}, pr
}

func TestRangePipelineShutdown(t *testing.T) {
	t.Parallel()

	t.Run("scanErr is returned as-is", func(t *testing.T) {
		t.Parallel()
		rp, _ := newTestPipeline(t, nil)
		scanErr := fmt.Errorf("scan failed")

		err := rp.Shutdown(scanErr)
		assert.Equal(t, scanErr, err)
	})

	t.Run("upload error propagated on clean scan", func(t *testing.T) {
		t.Parallel()
		uploadErr := fmt.Errorf("upload failed")
		rp, _ := newTestPipeline(t, uploadErr)

		err := rp.Shutdown(nil)
		assert.Equal(t, uploadErr, err)
	})

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		rp, _ := newTestPipeline(t, nil)
		require.NoError(t, rp.writer.WriteRow(ParquetRow{ID: "a"}))
		require.NoError(t, rp.writer.WriteRow(ParquetRow{ID: "b"}))

		err := rp.Shutdown(nil)
		assert.NoError(t, err)
	})

	t.Run("writer close error propagated", func(t *testing.T) {
		t.Parallel()
		rp, pr := newTestPipeline(t, nil)
		// Buffer a row so Close has work to do (flush + footer).
		require.NoError(t, rp.writer.WriteRow(ParquetRow{ID: "x"}))
		// Break the pipe so the flush write fails.
		pr.Close()

		err := rp.Shutdown(nil)
		assert.Error(t, err)
	})
}

// failingWriteBackend embeds fakeBackend but returns an error from Write
// after draining the reader (so the pipe doesn't deadlock). WriteCalls
// counts how many times Write was invoked.
type failingWriteBackend struct {
	fakeBackend
	writeErr   error
	writeCalls atomic.Int64
}

func (b *failingWriteBackend) Write(_ context.Context, _, _, _, _ string, r backup.ReadCloserWithError) (int64, error) {
	b.writeCalls.Add(1)
	_, err := io.ReadAll(r)
	r.CloseWithError(err)
	return 0, b.writeErr
}

func TestScanJobExecute(t *testing.T) {
	t.Parallel()

	// A maxFileBytes of 1 ends each file after its first flushed batch of
	// defaultBatchSize rows. Ranges split at splitKeys run concurrently on one
	// rangeWriterConfig, as a shard's ranges do, and each ends at a full file.
	writeTests := []struct {
		name         string
		numObjects   int
		maxFileBytes int64
		splitKeys    []uint64
		wantFiles    int
	}{
		{
			name:         "range below the cap writes one file",
			numObjects:   10,
			maxFileBytes: maxFileBytes,
			wantFiles:    1,
		},
		{
			name:         "range past the cap continues in new files",
			numObjects:   2*defaultBatchSize + 88,
			maxFileBytes: 1,
			wantFiles:    3,
		},
		{
			name:         "unset cap falls back to the default",
			numObjects:   2*defaultBatchSize + 88,
			maxFileBytes: 0,
			wantFiles:    1,
		},
		{
			name:         "negative cap falls back to the default",
			numObjects:   2*defaultBatchSize + 88,
			maxFileBytes: -1,
			wantFiles:    1,
		},
		{
			name:         "ranges of one shard number their files without collisions",
			numObjects:   4 * defaultBatchSize,
			maxFileBytes: 1,
			splitKeys:    []uint64{2 * defaultBatchSize},
			wantFiles:    4,
		},
	}

	for _, tc := range writeTests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := createTestStore(t, tc.numObjects)
			t.Cleanup(func() { store.Shutdown(context.Background()) })
			bucket := store.Bucket(helpers.ObjectsBucketLSM)

			backend := &fakeBackend{}
			logger, _ := test.NewNullLogger()
			cfg := &rangeWriterConfig{
				backend:      backend,
				req:          &ExportRequest{ID: "test", Bucket: "b", Path: "p"},
				className:    "TestClass",
				shardName:    "shard0",
				maxFileBytes: tc.maxFileBytes,
				logger:       logger,
			}
			var written atomic.Int64
			cfg.onFlush = func(n int64) { written.Add(n) }

			ranges := []keyRange{{}}
			for _, k := range tc.splitKeys {
				key := make([]byte, 8)
				binary.BigEndian.PutUint64(key, k)
				ranges[len(ranges)-1].end = key
				ranges = append(ranges, keyRange{start: key})
			}

			var wg sync.WaitGroup
			for i, r := range ranges {
				wg.Add(1)
				job := scanJob{
					ctx:        context.Background(),
					bucket:     bucket,
					keyRange:   r,
					rangeIndex: i,
					writerCfg:  cfg,
					wg:         &wg,
					setErr:     func(err error) { t.Errorf("range %d: %v", i, err) },
				}
				go job.execute()
			}
			wg.Wait()

			assert.Equal(t, int64(tc.numObjects), written.Load())

			var rows []ParquetRow
			for i := range tc.wantFiles {
				data := backend.getWritten("test", fmt.Sprintf("TestClass_shard0_%04d.parquet", i))
				require.NotNil(t, data, "file %d", i)
				rows = append(rows, readParquetRows(t, data)...)
			}
			assert.Nil(t, backend.getWritten("test", fmt.Sprintf("TestClass_shard0_%04d.parquet", tc.wantFiles)))
			assert.Len(t, rows, tc.numObjects)
			assertUniqueIDs(t, rows)
		})
	}

	uploadErrorTests := []struct {
		name         string
		numObjects   int
		maxFileBytes int64
		wantWritten  int64
	}{
		{
			// onFlush counts the last batch when Shutdown closes the writer,
			// before it reads the upload error.
			name:         "upload error calls setErr",
			numObjects:   10,
			maxFileBytes: maxFileBytes,
			wantWritten:  10,
		},
		{
			// The range waits for the full file's upload before it opens the
			// next file, so it stops after the first batch.
			name:         "upload error on a full file stops the range",
			numObjects:   2*defaultBatchSize + 88,
			maxFileBytes: 1,
			wantWritten:  defaultBatchSize,
		},
	}

	for _, tc := range uploadErrorTests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := createTestStore(t, tc.numObjects)
			t.Cleanup(func() { store.Shutdown(context.Background()) })
			bucket := store.Bucket(helpers.ObjectsBucketLSM)

			backend := &failingWriteBackend{writeErr: fmt.Errorf("s3 upload failed")}
			logger, _ := test.NewNullLogger()
			cfg := &rangeWriterConfig{
				backend:      backend,
				req:          &ExportRequest{ID: "test", Bucket: "b", Path: "p"},
				className:    "TestClass",
				shardName:    "shard0",
				maxFileBytes: tc.maxFileBytes,
				logger:       logger,
			}

			var wg sync.WaitGroup
			var gotErr error
			var written int64
			cfg.onFlush = func(n int64) { written += n }

			wg.Add(1)
			job := scanJob{
				ctx:        context.Background(),
				bucket:     bucket,
				keyRange:   keyRange{start: nil, end: nil},
				rangeIndex: 0,
				writerCfg:  cfg,
				wg:         &wg,
				setErr:     func(err error) { gotErr = err },
			}
			job.execute()
			wg.Wait()

			require.ErrorContains(t, gotErr, "s3 upload failed")
			assert.Equal(t, int64(1), backend.writeCalls.Load(), "backend.Write call count")
			assert.Equal(t, tc.wantWritten, written)
		})
	}

	// An empty range must not create the upload pipeline or call
	// backend.Write at all.
	t.Run("empty range never touches the backend", func(t *testing.T) {
		t.Parallel()

		// Bucket with zero objects — the lazy pipeline must not start.
		store, _ := createTestStore(t, 0)
		t.Cleanup(func() { store.Shutdown(context.Background()) })
		bucket := store.Bucket(helpers.ObjectsBucketLSM)

		// A backend that counts Write calls. The assertion below verifies
		// that no Write is ever made for an empty range.
		backend := &failingWriteBackend{writeErr: fmt.Errorf("unexpected Write on empty range")}
		logger, _ := test.NewNullLogger()
		cfg := &rangeWriterConfig{
			backend:      backend,
			req:          &ExportRequest{ID: "test", Bucket: "b", Path: "p"},
			className:    "TestClass",
			shardName:    "Tenant-134",
			isMT:         true,
			maxFileBytes: maxFileBytes,
			logger:       logger,
		}

		var wg sync.WaitGroup
		var gotErr error
		var written int64
		cfg.onFlush = func(n int64) { written += n }

		wg.Add(1)
		job := scanJob{
			ctx:        context.Background(),
			bucket:     bucket,
			keyRange:   keyRange{start: nil, end: nil},
			rangeIndex: 0,
			writerCfg:  cfg,
			wg:         &wg,
			setErr:     func(err error) { gotErr = err },
		}
		job.execute()
		wg.Wait()

		require.NoError(t, gotErr, "empty range must not produce a setErr call")
		assert.Equal(t, int64(0), written, "empty range must not write any rows")
		assert.Zero(t, backend.writeCalls.Load(), "empty range must not call backend.Write")
	})

	// Regression for the lazy pipeline: corrupt data at different positions
	// must propagate the scan error and only create the pipeline when at
	// least one valid row was scanned first.
	corruptDataTests := []struct {
		name             string
		validObjects     int   // valid objects inserted before the corrupt one
		expectWriteCalls int64 // 0 = pipeline never created, 1 = pipeline created and shut down
	}{
		{
			name:             "corrupt first object — pipeline never created",
			validObjects:     0,
			expectWriteCalls: 0,
		},
		{
			name:             "corrupt later object — pipeline created and shut down",
			validObjects:     5,
			expectWriteCalls: 1,
		},
	}

	for _, tc := range corruptDataTests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := createTestStore(t, tc.validObjects)
			t.Cleanup(func() { store.Shutdown(context.Background()) })
			bucket := store.Bucket(helpers.ObjectsBucketLSM)

			corruptKey := make([]byte, 8)
			binary.BigEndian.PutUint64(corruptKey, uint64(tc.validObjects))
			require.NoError(t, bucket.Put(corruptKey, []byte("corrupt")))
			require.NoError(t, bucket.FlushAndSwitch())

			backend := &failingWriteBackend{writeErr: fmt.Errorf("upload error")}
			logger, _ := test.NewNullLogger()
			cfg := &rangeWriterConfig{
				backend:      backend,
				req:          &ExportRequest{ID: "test", Bucket: "b", Path: "p"},
				className:    "TestClass",
				shardName:    "shard0",
				maxFileBytes: maxFileBytes,
				logger:       logger,
			}

			var wg sync.WaitGroup
			var gotErr error
			cfg.onFlush = func(n int64) {}

			wg.Add(1)
			job := scanJob{
				ctx:        context.Background(),
				bucket:     bucket,
				keyRange:   keyRange{start: nil, end: nil},
				rangeIndex: 0,
				writerCfg:  cfg,
				wg:         &wg,
				setErr:     func(err error) { gotErr = err },
			}
			job.execute()
			wg.Wait()

			require.Error(t, gotErr)
			assert.Contains(t, gotErr.Error(), "extract export fields")
			assert.Equal(t, tc.expectWriteCalls, backend.writeCalls.Load(),
				"backend.Write call count")
		})
	}
}

// readParquetRows reads all ParquetRow entries from a parquet file in memory.
func readParquetRows(t *testing.T, data []byte) []ParquetRow {
	t.Helper()

	reader := parquet.NewGenericReader[ParquetRow](bytes.NewReader(data))
	defer reader.Close()

	rows := make([]ParquetRow, reader.NumRows())
	n, err := reader.Read(rows)
	if err != nil && !errors.Is(err, io.EOF) {
		require.NoError(t, err, "failed to read parquet rows")
	}
	require.Equal(t, int(reader.NumRows()), n, "did not read all parquet rows")
	return rows[:n]
}

// assertUniqueIDs verifies that all ParquetRow IDs are unique.
func assertUniqueIDs(t *testing.T, rows []ParquetRow) {
	t.Helper()
	seen := make(map[string]struct{}, len(rows))
	for _, r := range rows {
		if _, exists := seen[r.ID]; exists {
			t.Errorf("duplicate ID found: %s", r.ID)
		}
		seen[r.ID] = struct{}{}
	}
}

func TestParquetWriter_OnFlush(t *testing.T) {
	t.Parallel()

	const numObjects = 25
	const batchSize = 10

	t.Run("fires on each batch and final close", func(t *testing.T) {
		t.Parallel()

		store, _ := createTestStore(t, numObjects)
		t.Cleanup(func() { store.Shutdown(context.Background()) })
		bucket := store.Bucket(helpers.ObjectsBucketLSM)
		require.NotNil(t, bucket)

		var callbacks []int64

		var buf bytes.Buffer
		writer, err := NewParquetWriter(&buf)
		require.NoError(t, err)
		writer.batchSize = batchSize
		writer.onFlush = func(n int64) {
			callbacks = append(callbacks, n)
		}

		err = scanRangeToWriter(context.Background(), bucket, nil, nil, func() (*ParquetWriter, error) {
			return writer, nil
		})
		require.NoError(t, err)
		require.NoError(t, writer.Close())

		// With 25 objects and batchSize=10, we get flushes at 10, 20, then
		// 5 remaining on Close.
		require.Equal(t, []int64{10, 10, 5}, callbacks)

		rows := readParquetRows(t, buf.Bytes())
		assert.Len(t, rows, numObjects)
	})

	t.Run("suppressed after scan error", func(t *testing.T) {
		t.Parallel()

		store, _ := createTestStore(t, numObjects)
		t.Cleanup(func() { store.Shutdown(context.Background()) })
		bucket := store.Bucket(helpers.ObjectsBucketLSM)
		require.NotNil(t, bucket)

		// Insert a corrupt value after the valid objects.
		corruptKey := make([]byte, 8)
		binary.BigEndian.PutUint64(corruptKey, uint64(numObjects))
		require.NoError(t, bucket.Put(corruptKey, []byte("not a valid storobj")))
		require.NoError(t, bucket.FlushAndSwitch())

		var callbacks []int64

		var buf bytes.Buffer
		writer, err := NewParquetWriter(&buf)
		require.NoError(t, err)
		writer.batchSize = batchSize
		writer.onFlush = func(n int64) {
			callbacks = append(callbacks, n)
		}

		err = scanRangeToWriter(context.Background(), bucket, nil, nil, func() (*ParquetWriter, error) {
			return writer, nil
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "extract export fields")

		// Two batch flushes (10 each) fired during scanning.
		// The remaining 5 objects were buffered but not flushed before the error.
		require.Equal(t, []int64{10, 10}, callbacks)
	})

	t.Run("batch closes at the byte limit", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name            string
			rows            int
			propertiesBytes int
			vectorBytes     int
			want            []int64
		}{
			{
				name:            "large rows",
				rows:            10,
				propertiesBytes: maxBatchBytes / 4,
				want:            []int64{4, 4, 2},
			},
			{
				name:            "large rows across every blob column",
				rows:            10,
				propertiesBytes: maxBatchBytes / 16,
				vectorBytes:     maxBatchBytes / 16,
				want:            []int64{4, 4, 2},
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				writer, err := NewParquetWriter(io.Discard)
				require.NoError(t, err)
				var callbacks []int64
				writer.onFlush = func(n int64) {
					callbacks = append(callbacks, n)
				}

				for i := range tc.rows {
					row := ParquetRow{
						ID:           fmt.Sprint(i),
						Vector:       make([]byte, tc.vectorBytes),
						NamedVectors: make([]byte, tc.vectorBytes),
						MultiVectors: make([]byte, tc.vectorBytes),
						Properties:   make([]byte, tc.propertiesBytes),
					}
					require.NoError(t, writer.WriteRow(row))
				}
				require.NoError(t, writer.Close())
				assert.Equal(t, tc.want, callbacks)
			})
		}
	})
}

func TestParquetWriter_RowGroups(t *testing.T) {
	t.Parallel()

	// Random properties don't compress, so each row adds rowBytes to the row group.
	const rowBytes = 1024 * 1024
	const numRows = 80
	properties := make([]byte, numRows*rowBytes)
	_, err := rand.Read(properties)
	require.NoError(t, err)
	row := func(i int) ParquetRow {
		return ParquetRow{ID: fmt.Sprint(i), Properties: properties[i*rowBytes : (i+1)*rowBytes]}
	}

	t.Run("each row group reaches the io.Writer when it ends", func(t *testing.T) {
		t.Parallel()

		var buf bytes.Buffer
		writer, err := NewParquetWriter(&buf)
		require.NoError(t, err)
		for i := range numRows {
			require.NoError(t, writer.WriteRow(row(i)))
		}
		writtenBeforeClose := int64(buf.Len())
		require.NoError(t, writer.Close())

		file, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		require.NoError(t, err)
		rowGroups := file.Metadata().RowGroups
		require.Greater(t, len(rowGroups), 1)

		var closedBeforeLast int64
		for i, rowGroup := range rowGroups {
			assert.LessOrEqual(t, rowGroup.TotalCompressedSize, int64(maxRowGroupBytes+maxBatchBytes+rowBytes),
				"row group %d", i)
			if i < len(rowGroups)-1 {
				assert.GreaterOrEqual(t, rowGroup.TotalCompressedSize, int64(maxRowGroupBytes), "row group %d", i)
				closedBeforeLast += rowGroup.TotalCompressedSize
			}
		}
		// parquet-go's write buffer can still hold the end of the last row group it closed.
		assert.GreaterOrEqual(t, writtenBeforeClose, closedBeforeLast-parquet.DefaultWriteBufferSize,
			"every row group but the last reaches the io.Writer before Close")

		rows := readParquetRows(t, buf.Bytes())
		require.Len(t, rows, numRows)
		for i, got := range rows {
			assert.True(t, bytes.Equal(row(i).Properties, got.Properties), "properties of row %d", i)
		}
	})

	t.Run("failed upload fails WriteRow at the end of a row group", func(t *testing.T) {
		t.Parallel()

		uploadErr := errors.New("upload failed")
		pr, pw := newBufferedPipe(defaultPipeBufferSize)
		pr.CloseWithError(uploadErr)
		writer, err := NewParquetWriter(pw)
		require.NoError(t, err)

		var writeErr error
		for i := range numRows {
			if writeErr = writer.WriteRow(row(i)); writeErr != nil {
				break
			}
		}
		require.ErrorIs(t, writeErr, uploadErr)
	})
}

func TestParquetWriter_Statistics(t *testing.T) {
	t.Parallel()

	rows := make([]ParquetRow, 0, 3)
	for i := range 3 {
		rows = append(rows, ParquetRow{
			ID:           fmt.Sprintf("00000000-0000-0000-0000-00000000000%d", i),
			Vector:       []byte{byte(i), 1, 2, 3},
			NamedVectors: fmt.Appendf(nil, `{"a":[%d]}`, i),
			MultiVectors: fmt.Appendf(nil, `{"b":[[%d]]}`, i),
			Properties:   fmt.Appendf(nil, `{"p":%d}`, i),
		})
	}
	// A row without vectors or properties puts one null in each blob column.
	nullRow := ParquetRow{ID: "00000000-0000-0000-0000-000000000003"}

	var buf bytes.Buffer
	writer, err := NewParquetWriter(&buf)
	require.NoError(t, err)
	for _, row := range append(rows, nullRow) {
		require.NoError(t, writer.WriteRow(row))
	}
	require.NoError(t, writer.Close())

	file, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	require.Len(t, file.RowGroups(), 1)

	tests := []struct {
		column        string
		value         func(ParquetRow) any
		wantPageStats bool
		wantNulls     int64
	}{
		{column: "id", value: func(r ParquetRow) any { return r.ID }, wantPageStats: true},
		{column: "vector", value: func(r ParquetRow) any { return r.Vector }, wantNulls: 1},
		{column: "named_vectors", value: func(r ParquetRow) any { return r.NamedVectors }, wantNulls: 1},
		{column: "multi_vectors", value: func(r ParquetRow) any { return r.MultiVectors }, wantNulls: 1},
		{column: "properties", value: func(r ParquetRow) any { return r.Properties }, wantNulls: 1},
	}
	for _, tc := range tests {
		t.Run(tc.column, func(t *testing.T) {
			leaf, ok := file.Schema().Lookup(tc.column)
			require.True(t, ok)
			i := leaf.ColumnIndex
			chunk := file.RowGroups()[0].ColumnChunks()[i]

			// A reader pruning pages by the column index must find every value the file holds.
			columnIndex, err := chunk.ColumnIndex()
			require.NoError(t, err)
			for _, row := range rows {
				value := parquet.ValueOf(tc.value(row))
				assert.Less(t, parquet.Search(columnIndex, value, chunk.Type()), columnIndex.NumPages(),
					"column index search for %v", value)
			}
			assert.Equal(t, []int64{tc.wantNulls}, []int64(file.ColumnIndexes()[i].NullCounts), "column index null counts")

			chunkStats := file.Metadata().RowGroups[0].Columns[i].MetaData.Statistics
			assert.NotEmpty(t, chunkStats.MaxValue, "column chunk bounds")
			assert.Equal(t, tc.wantNulls, chunkStats.NullCount, "column chunk null count")

			pages := file.OffsetIndexes()[i].PageLocations
			require.NotEmpty(t, pages)
			for _, page := range pages {
				pageStats := readPageHeaderStatistics(t, buf.Bytes()[page.Offset:])
				assert.Equal(t, tc.wantPageStats, len(pageStats.MaxValue) > 0, "page header statistics")
			}
		})
	}
}

// readPageHeaderStatistics decodes the data page header at the start of data
// and returns the statistics it carries.
func readPageHeaderStatistics(t *testing.T, data []byte) format.Statistics {
	t.Helper()

	var header format.PageHeader
	reader := new(thrift.CompactProtocol).NewReader(bytes.NewReader(data))
	require.NoError(t, thrift.NewDecoder(reader).Decode(&header))
	if header.DataPageHeaderV2.Valid {
		return header.DataPageHeaderV2.V.Statistics
	}
	require.True(t, header.DataPageHeader.Valid, "page type %v is not a data page", header.Type)
	return header.DataPageHeader.V.Statistics
}
