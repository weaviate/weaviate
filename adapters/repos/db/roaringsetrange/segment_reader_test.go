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

package roaringsetrange

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/filters"
)

func TestSegmentReader(t *testing.T) {
	logger, _ := test.NewNullLogger()

	mem := NewMemtable(logger)
	mem.Insert(13, []uint64{113, 213}) // ...1101
	mem.Insert(5, []uint64{15, 25})    // ...0101
	mem.Insert(0, []uint64{10, 20})    // ...0000
	mem.Delete(20, []uint64{120, 220})

	cursor := NewGaplessSegmentCursor(newFakeSegmentCursor(mem))
	reader := NewSegmentReader(cursor, logger, "")

	type testCase struct {
		value       uint64
		operator    filters.Operator
		expectedAdd []uint64
		expectedDel []uint64
	}

	testCases := []testCase{
		{
			value:       0,
			operator:    filters.OperatorGreaterThanEqual,
			expectedAdd: []uint64{10, 20, 15, 25, 113, 213},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       0,
			operator:    filters.OperatorGreaterThan,
			expectedAdd: []uint64{15, 25, 113, 213},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       0,
			operator:    filters.OperatorLessThanEqual,
			expectedAdd: []uint64{10, 20},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       0,
			operator:    filters.OperatorLessThan,
			expectedAdd: []uint64{},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       0,
			operator:    filters.OperatorEqual,
			expectedAdd: []uint64{10, 20},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       0,
			operator:    filters.OperatorNotEqual,
			expectedAdd: []uint64{15, 25, 113, 213},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},

		{
			value:       5,
			operator:    filters.OperatorGreaterThanEqual,
			expectedAdd: []uint64{15, 25, 113, 213},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       5,
			operator:    filters.OperatorGreaterThan,
			expectedAdd: []uint64{113, 213},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       5,
			operator:    filters.OperatorLessThanEqual,
			expectedAdd: []uint64{10, 20, 15, 25},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       5,
			operator:    filters.OperatorLessThan,
			expectedAdd: []uint64{10, 20},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       5,
			operator:    filters.OperatorEqual,
			expectedAdd: []uint64{15, 25},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       5,
			operator:    filters.OperatorNotEqual,
			expectedAdd: []uint64{10, 20, 113, 213},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},

		{
			value:       13,
			operator:    filters.OperatorGreaterThanEqual,
			expectedAdd: []uint64{113, 213},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       13,
			operator:    filters.OperatorGreaterThan,
			expectedAdd: []uint64{},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       13,
			operator:    filters.OperatorLessThanEqual,
			expectedAdd: []uint64{10, 20, 15, 25, 113, 213},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       13,
			operator:    filters.OperatorLessThan,
			expectedAdd: []uint64{10, 20, 15, 25},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       13,
			operator:    filters.OperatorEqual,
			expectedAdd: []uint64{113, 213},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
		{
			value:       13,
			operator:    filters.OperatorNotEqual,
			expectedAdd: []uint64{10, 20, 15, 25},
			expectedDel: []uint64{10, 20, 15, 25, 113, 213, 120, 220},
		},
	}

	// results must not depend on the merge budget carried in ctx
	ctxs := map[string]context.Context{
		"no budget in ctx":     context.Background(),
		"merge budget of 1":    concurrency.CtxWithBudget(context.Background(), 1),
		"merge budget above 1": concurrency.CtxWithBudget(context.Background(), 4),
	}

	for ctxName, ctx := range ctxs {
		for _, tc := range testCases {
			t.Run("read with "+ctxName, func(t *testing.T) {
				bm, release, err := reader.Read(ctx, tc.value, tc.operator)
				assert.NoError(t, err)
				defer release()
				assert.ElementsMatch(t, bm.Additions.ToArray(), tc.expectedAdd)
				assert.ElementsMatch(t, bm.Deletions.ToArray(), tc.expectedDel)
			})
		}
	}
}

// Pins a read cancelled mid-merge returning a partial result with no error.
func TestSegmentReaderCancelledMidMerge(t *testing.T) {
	logger, _ := test.NewNullLogger()
	mem := NewMemtable(logger)
	mem.Insert(5, []uint64{1})
	mem.Insert(4, []uint64{2})
	mem.Insert(1, []uint64{3})

	for _, op := range segmentReaderOperators {
		t.Run(op.Name(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cursor := &cancelOnNextCursor{
				SegmentCursor: NewGaplessSegmentCursor(newFakeSegmentCursor(mem)),
				cancel:        cancel,
				cancelAt:      2,
			}

			_, release, err := (&SegmentReader{cursor: cursor}).Read(ctx, 5, op)
			defer release()
			require.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, cursor.cancelAt, cursor.calls, "producer kept reading after ctx was cancelled")
		})
	}
}

// Pins a truncated segment failing the node instead of the read, or failing it without naming the file.
func TestSegmentReaderCursorPanics(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false") // the integration job disables recovery
	seg := createDummySegment(t, 5)
	const path = "/data/segment-123.db"

	readCombined := func(ctx context.Context, segment []byte, op filters.Operator) (*sroar.Bitmap, *test.Hook, error) {
		logger, hook := test.NewNullLogger()
		cursor := NewSegmentCursorPread(bytes.NewReader(segment), int64(len(segment)), 2)
		reader := NewSegmentReader(NewGaplessSegmentCursor(cursor), logger, path)
		bm, release, err := NewCombinedReader([]InnerReader{reader}, func() {}, 1, logger).Read(ctx, 3, op)
		release()
		return bm, hook, err
	}

	testCases := []struct {
		name      string
		truncated []byte
	}{
		{name: "in the first layer, on the reading goroutine", truncated: seg[:12]},
		{name: "in a later layer, while merging", truncated: seg[:len(seg)-3]},
	}

	for _, tc := range testCases {
		for _, op := range segmentReaderOperators {
			t.Run(tc.name+"/"+op.Name(), func(t *testing.T) {
				bm, hook, err := readCombined(context.Background(), tc.truncated, op)
				require.ErrorContains(t, err, "reading node")
				assert.ErrorContains(t, err, path)
				assert.Nil(t, bm)

				var logged []interface{}
				for _, entry := range hook.AllEntries() {
					if vars, ok := entry.Data["local_vars"]; ok {
						logged = append(logged, vars)
					}
				}
				assert.Equal(t, []interface{}{[]string{"path:", path}}, logged, "the panic is logged once, with the path")
			})
		}
	}

	t.Run("a cancelled read names no path", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := readCombined(ctx, seg, filters.OperatorEqual)
		require.ErrorIs(t, err, context.Canceled)
		assert.NotContains(t, err.Error(), path)
	})
}

// Pins a merge panic returning while the producer still reads the segment, or letting it read another
// layer into a buffer the panicked merge may still use.
func TestSegmentReaderMergePanicStopsProducer(t *testing.T) {
	logger, _ := test.NewNullLogger()
	mem := NewMemtable(logger)
	mem.Insert(5, []uint64{1})

	testCases := []struct {
		name        string
		panicOnSend bool
	}{
		{name: "panic while the producer reads the next layer", panicOnSend: false},
		{name: "panic while the producer sends the next layer", panicOnSend: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cursor := &gatedCursor{
				SegmentCursor: NewGaplessSegmentCursor(newFakeSegmentCursor(mem)),
				entered:       make(chan struct{}),
				release:       make(chan struct{}),
				returned:      make(chan struct{}),
			}
			cursor.First()
			reader := &SegmentReader{cursor: cursor, logger: logger}
			if tc.panicOnSend {
				close(cursor.release)
			} else {
				time.AfterFunc(50*time.Millisecond, func() { close(cursor.release) })
			}

			require.Panics(t, func() {
				_ = reader.mergeLayers(context.Background(), func(uint8, roaringset.BitmapLayer) {
					if tc.panicOnSend {
						<-cursor.returned
						time.Sleep(20 * time.Millisecond) // lets the producer block on its send
					} else {
						<-cursor.entered
					}
					panic("corrupt bitmap")
				})
			})
			select {
			case <-cursor.returned:
			default:
				assert.Fail(t, "mergeLayers returned while the producer was inside Next")
			}
			assert.Equal(t, int32(2), cursor.calls.Load(), "producer read on after the merge panicked")
		})
	}
}

// gatedCursor holds its second Next until release is closed, and closes returned once it returns.
type gatedCursor struct {
	SegmentCursor
	calls    atomic.Int32
	entered  chan struct{}
	release  chan struct{}
	returned chan struct{}
}

func (c *gatedCursor) Next() (uint8, roaringset.BitmapLayer, bool) {
	if c.calls.Add(1) == 2 {
		close(c.entered)
		<-c.release
		defer close(c.returned)
	}
	return c.SegmentCursor.Next()
}

// cancelOnNextCursor cancels the read's ctx on its cancelAt-th Next().
type cancelOnNextCursor struct {
	SegmentCursor
	cancel   context.CancelFunc
	calls    int
	cancelAt int
}

func (c *cancelOnNextCursor) Next() (uint8, roaringset.BitmapLayer, bool) {
	c.calls++
	if c.calls == c.cancelAt {
		c.cancel()
	}
	return c.SegmentCursor.Next()
}

// segmentReaderOperators lists every operator, since each read function checks the merge error itself.
var segmentReaderOperators = []filters.Operator{
	filters.OperatorEqual,
	filters.OperatorNotEqual,
	filters.OperatorLessThan,
	filters.OperatorLessThanEqual,
	filters.OperatorGreaterThan,
	filters.OperatorGreaterThanEqual,
}
