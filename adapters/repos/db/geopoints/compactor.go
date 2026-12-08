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
	"context"
	"fmt"
	"io"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/weaviate/weaviate/adapters/repos/db/compactor"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv/segmentindex"
	"github.com/weaviate/weaviate/entities/diskio"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

// Compactor merges two segments into one tree, holding the surviving points in
// memory once; MergeMemoryEstimate sizes that for the caller.
type Compactor struct {
	left, right              *SegmentReader // right is the newer one
	currentLevel             uint16
	cleanupDeletions         bool // left is the oldest segment, so no deletion is kept
	enableChecksumValidation bool

	w    io.WriteSeeker
	bufw compactor.Writer
	mw   *compactor.MemoryWriter
}

func NewCompactor(w io.WriteSeeker, left, right *SegmentReader,
	level uint16, cleanupDeletions bool, enableChecksumValidation bool, maxNewFileSize int64,
) *Compactor {
	observeWrite := monitoring.GetMetrics().FileIOWrites.With(prometheus.Labels{
		"operation": "compaction",
		"strategy":  segmentindex.StrategyGeoPoints.String(),
	})
	meteredW := diskio.NewMeteredWriter(w, func(written int64) {
		observeWrite.Observe(float64(written))
	})
	writer, mw := compactor.NewWriter(meteredW, maxNewFileSize)

	return &Compactor{
		left:                     left,
		right:                    right,
		w:                        meteredW,
		bufw:                     writer,
		mw:                       mw,
		currentLevel:             level,
		cleanupDeletions:         cleanupDeletions,
		enableChecksumValidation: enableChecksumValidation,
	}
}

func (c *Compactor) Do(ctx context.Context) error {
	// placeholder header, rewritten once the body size is known
	if _, err := c.bufw.Write(make([]byte, segmentindex.HeaderSize)); err != nil {
		return fmt.Errorf("write empty header: %w", err)
	}

	body, err := Merge(ctx, c.left, c.right, c.cleanupDeletions)
	if err != nil {
		return fmt.Errorf("merge segments: %w", err)
	}

	segmentFile := segmentindex.NewSegmentFile(
		segmentindex.WithBufferedWriter(c.bufw),
		segmentindex.WithChecksumsDisabled(!c.enableChecksumValidation),
	)
	if _, err := body.WriteTo(ctx, segmentFile.BodyWriter()); err != nil {
		return fmt.Errorf("write body: %w", err)
	}

	// flush buffered, so we can safely seek on underlying writer
	if c.mw == nil {
		if err := c.bufw.Flush(); err != nil {
			return fmt.Errorf("flush buffered: %w", err)
		}
	}

	dataEnd := segmentindex.HeaderSize + uint64(body.Size())
	version := segmentindex.ChooseHeaderVersion(c.enableChecksumValidation)
	if err := compactor.WriteHeader(c.mw, c.w, c.bufw, segmentFile, c.currentLevel, version,
		0, dataEnd, segmentindex.StrategyGeoPoints); err != nil {
		return fmt.Errorf("write header: %w", err)
	}

	if _, err := segmentFile.WriteChecksum(); err != nil {
		return fmt.Errorf("write geopoints segment checksum: %w", err)
	}
	return nil
}

// MergeMemoryEstimate is the heap Merge needs: the points at 16 bytes each,
// the nodes over them, the deletion bitmaps and the write scratch.
func MergeMemoryEstimate(left, right *SegmentReader) int64 {
	points := left.hdr.pointCount + right.hdr.pointCount
	nodes := 2*(points/(MaxPointsPerLeaf/2)) + 1 // a leaf holds at least half the maximum (257 points split 128 and 129), two nodes per leaf
	deletions := 2 * (left.hdr.deletionsLen + right.hdr.deletionsLen)
	return int64(points*16 + nodes*nodeSize + deletions + scratchSize + 2*maxBlockSize)
}

// Merge computes the body of the segment replacing left and right. A point
// deleted by either segment is dropped. Every deletion is carried unless left
// is the oldest segment: the doc ID may be stored again in an older layer, and
// a later add of it is stale.
func Merge(ctx context.Context, left, right *SegmentReader, cleanupDeletions bool) (*Body, error) {
	leftDel, err := left.Deletions()
	if err != nil {
		return nil, fmt.Errorf("left deletions: %w", err)
	}
	rightDel, err := right.Deletions()
	if err != nil {
		return nil, fmt.Errorf("right deletions: %w", err)
	}
	deleted := leftDel.Clone()
	deleted.Or(rightDel)

	var drop func(docID uint64) bool
	if !deleted.IsEmpty() {
		drop = deleted.Contains
	}

	points := make([]Point, 0, left.PointCount()+right.PointCount())
	points, err = left.appendPoints(points, drop)
	if err != nil {
		return nil, fmt.Errorf("left points: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	points, err = right.appendPoints(points, drop)
	if err != nil {
		return nil, fmt.Errorf("right points: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	body := &Body{Points: points}
	if !cleanupDeletions && !deleted.IsEmpty() {
		body.Deletions = deleted.ToBuffer()
	}
	return body, nil
}
