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

package geopoints

import (
	"bytes"
	"errors"
	"math/rand"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
)

type countingReaderAt struct {
	body  []byte
	reads atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.reads.Add(1)
	return bytes.NewReader(c.body).ReadAt(p, off)
}

func TestOpenChecksItsAllocationBeforeReadingTheNodes(t *testing.T) {
	deletions := sroar.NewBitmap()
	deletions.SetMany([]uint64{3, 5, 1 << 20})
	body := Build(genPoints(rand.New(rand.NewSource(3)), 2000), deletions.ToBuffer())
	d := decodeBody(t, body)
	nodes := int64(d.nodeCount) * nodeSize
	require.NotZero(t, d.delLen)

	errPressure := errors.New("pressure")
	tests := []struct {
		name      string
		open      func(opts ...OpenOption) (*SegmentReader, *countingReaderAt, error)
		wantBytes int64
		wantReads int64 // reads of a refused open
	}{
		{
			name: "mmap",
			open: func(opts ...OpenOption) (*SegmentReader, *countingReaderAt, error) {
				r, err := NewSegmentReader(body, opts...)
				return r, nil, err
			},
			wantBytes: nodes,
		},
		{
			name: "pread",
			open: func(opts ...OpenOption) (*SegmentReader, *countingReaderAt, error) {
				ra := &countingReaderAt{body: body}
				r, err := NewSegmentReaderPread(ra, 0, int64(len(body)), opts...)
				return r, ra, err
			},
			wantBytes: 2*nodes + int64(d.delLen),
			wantReads: 1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var asked []int64
			r, _, err := test.open(WithAllocCheck(func(n int64) error { asked = append(asked, n); return nil }))
			require.NoError(t, err)
			require.NotNil(t, r)
			assert.Equal(t, []int64{test.wantBytes}, asked)

			asked = nil
			r, ra, err := test.open(WithAllocCheck(func(n int64) error { asked = append(asked, n); return errPressure }))
			require.ErrorIs(t, err, errPressure)
			assert.Nil(t, r)
			assert.Equal(t, []int64{test.wantBytes}, asked)
			if ra != nil {
				assert.Equal(t, test.wantReads, ra.reads.Load(), "only the header is read")
			}
		})
	}
}
