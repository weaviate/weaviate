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
	"context"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	reader := NewSegmentReader(cursor)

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
