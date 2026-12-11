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
	"context"
	"math/rand"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// leafDataReader counts the reads that fall in the leaf data of a body and
// calls onLeafRead after each.
type leafDataReader struct {
	body       []byte
	from, to   int64
	reads      atomic.Int64
	onLeafRead func(reads int64)
}

func newLeafDataReader(t *testing.T, body []byte) *leafDataReader {
	t.Helper()
	d := decodeBody(t, body)
	from := int64(bodyHeaderSize + uint64(d.nodeCount)*nodeSize)
	return &leafDataReader{body: body, from: from, to: from + int64(d.leafLen)}
}

func (l *leafDataReader) ReadAt(p []byte, off int64) (int, error) {
	if off >= l.from && off < l.to {
		n := l.reads.Add(1)
		if l.onLeafRead != nil {
			l.onLeafRead(n)
		}
	}
	return bytes.NewReader(l.body).ReadAt(p, off)
}

// specWindow is the scan window the reads are bounded by, spelled out apart from the constant.
const specWindow = 256 << 10

type scanShape struct {
	leaves   int
	leafData uint64
}

// scanBody builds a body of more than one scan window of leaf data.
func scanBody(t *testing.T) ([]byte, scanShape) {
	t.Helper()
	body := Build(genPoints(rand.New(rand.NewSource(11)), 50000), nil)
	d := decodeBody(t, body)
	shape := scanShape{leafData: d.leafLen}
	for _, nd := range d.nodes {
		if nd.isLeafNode {
			shape.leaves++
		}
	}
	return body, shape
}

func TestFullScanReadsLeafDataInWindows(t *testing.T) {
	body, shape := scanBody(t)
	require.GreaterOrEqual(t, shape.leaves, 200)
	leafData := shape.leafData
	require.Greater(t, leafData, uint64(specWindow), "the scan must span several windows")

	mapped, err := NewSegmentReader(body)
	require.NoError(t, err)
	want, err := mapped.Points()
	require.NoError(t, err)

	ra := newLeafDataReader(t, body)
	pread, err := NewSegmentReaderPread(ra, 0, int64(len(body)))
	require.NoError(t, err)
	got, err := pread.Points()
	require.NoError(t, err)

	assert.Equal(t, want, got)
	assert.LessOrEqual(t, ra.reads.Load(), int64((leafData+specWindow-1)/specWindow+1),
		"%d leaves in %d bytes of leaf data", shape.leaves, leafData)
}

func TestMergeStopsAtTheWindowAfterCancellation(t *testing.T) {
	body, shape := scanBody(t)
	require.Greater(t, shape.leafData, uint64(specWindow))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ra := newLeafDataReader(t, body)
	ra.onLeafRead = func(int64) { cancel() }
	left, err := NewSegmentReaderPread(ra, 0, int64(len(body)))
	require.NoError(t, err)
	right, err := NewSegmentReader(body)
	require.NoError(t, err)

	_, err = Merge(ctx, left, right, false)
	require.ErrorIs(t, err, context.Canceled)
	assert.EqualValues(t, 1, ra.reads.Load())
}
