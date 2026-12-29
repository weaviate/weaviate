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
	"fmt"
	"math"
	"sync/atomic"

	"github.com/sirupsen/logrus"
	"github.com/weaviate/sroar"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
)

type SegmentReader struct {
	cursor SegmentCursor
	logger logrus.FieldLogger
	// names the segment file in a recovered panic; built once so reads don't allocate it
	panicVars []interface{}
}

// TODO aliszka:roaringrange add buf pool?
func NewSegmentReader(cursor *GaplessSegmentCursor, logger logrus.FieldLogger, path string) *SegmentReader {
	return &SegmentReader{cursor: cursor, logger: logger, panicVars: []interface{}{"path:", path}}
}

// Read recovers its own panic, so the panic names the segment's path and a
// corrupt file can be found.
func (r *SegmentReader) Read(ctx context.Context, value uint64, operator filters.Operator,
) (roaringset.BitmapLayer, func(), error) {
	var layer roaringset.BitmapLayer
	release := noopRelease
	err := errors.RunRecovered(r.logger, func() (readErr error) {
		layer, release, readErr = r.read(ctx, value, operator)
		return readErr
	}, r.panicVars...)
	return layer, release, err
}

func (r *SegmentReader) read(ctx context.Context, value uint64, operator filters.Operator,
) (roaringset.BitmapLayer, func(), error) {
	if err := ctx.Err(); err != nil {
		return roaringset.BitmapLayer{}, noopRelease, err
	}

	// conc is the per-query merge budget, threaded through every read/merge helper below.
	conc := concurrency.BudgetFromCtxCapped(ctx, concurrency.SROAR_MERGE)

	switch operator {
	case filters.OperatorEqual:
		bm, err := r.readEqual(ctx, value, conc)
		return bm, noopRelease, err

	case filters.OperatorNotEqual:
		bm, err := r.readNotEqual(ctx, value, conc)
		return bm, noopRelease, err

	case filters.OperatorLessThan:
		bm, err := r.readLessThan(ctx, value, conc)
		return bm, noopRelease, err

	case filters.OperatorLessThanEqual:
		bm, err := r.readLessThanEqual(ctx, value, conc)
		return bm, noopRelease, err

	case filters.OperatorGreaterThan:
		bm, err := r.readGreaterThan(ctx, value, conc)
		return bm, noopRelease, err

	case filters.OperatorGreaterThanEqual:
		bm, err := r.readGreaterThanEqual(ctx, value, conc)
		return bm, noopRelease, err

	default:
		// TODO move strategies to separate package?
		return roaringset.BitmapLayer{}, noopRelease,
			fmt.Errorf("operator %v not supported for segments of strategy %q", operator.Name(), "roaringsetrange")
	}
}

func (r *SegmentReader) firstLayer() (roaringset.BitmapLayer, bool) {
	// bitmaps' cloning is necessary for both types of cursors: mmap and pread
	// (pread cursor use buffers to read entire nodes from file, therefore nodes already read
	// are later overwritten with nodes being read later)
	_, layer, ok := r.cursor.First()
	if !ok {
		return roaringset.BitmapLayer{
			Additions: sroar.NewBitmap(),
			Deletions: sroar.NewBitmap(),
		}, false
	}

	var deletions *sroar.Bitmap
	if layer.Deletions == nil {
		deletions = sroar.NewBitmap()
	} else {
		deletions = layer.Deletions.Clone()
	}

	if layer.Additions.IsEmpty() {
		return roaringset.BitmapLayer{
			Additions: sroar.NewBitmap(),
			Deletions: deletions,
		}, false
	}
	return roaringset.BitmapLayer{
		Additions: layer.Additions.Clone(),
		Deletions: deletions,
	}, true
}

func (r *SegmentReader) readEqual(ctx context.Context, value uint64, conc int,
) (roaringset.BitmapLayer, error) {
	if value == 0 {
		return r.readLessThanEqual(ctx, value, conc)
	}
	if value == math.MaxUint64 {
		return r.readGreaterThanEqual(ctx, value, conc)
	}

	firstLayer, ok := r.firstLayer()
	if !ok {
		return firstLayer, nil
	}

	eq, err := r.mergeBetween(ctx, value, value+1, firstLayer.Additions, conc)
	if err != nil {
		return roaringset.BitmapLayer{}, err
	}

	return roaringset.BitmapLayer{
		Additions: eq,
		Deletions: firstLayer.Deletions,
	}, nil
}

func (r *SegmentReader) readNotEqual(ctx context.Context, value uint64, conc int,
) (roaringset.BitmapLayer, error) {
	if value == 0 {
		return r.readGreaterThan(ctx, value, conc)
	}
	if value == math.MaxUint64 {
		return r.readLessThan(ctx, value, conc)
	}

	firstLayer, ok := r.firstLayer()
	if !ok {
		return firstLayer, nil
	}

	neq := firstLayer.Additions.Clone()
	eq, err := r.mergeBetween(ctx, value, value+1, firstLayer.Additions, conc)
	if err != nil {
		return roaringset.BitmapLayer{}, err
	}

	neq.AndNotConc(eq, conc)
	return roaringset.BitmapLayer{
		Additions: neq,
		Deletions: firstLayer.Deletions,
	}, nil
}

func (r *SegmentReader) readLessThan(ctx context.Context, value uint64, conc int,
) (roaringset.BitmapLayer, error) {
	firstLayer, ok := r.firstLayer()
	if !ok {
		return firstLayer, nil
	}

	if value == 0 {
		// no value is < 0
		return roaringset.BitmapLayer{
			Additions: sroar.NewBitmap(),
			Deletions: firstLayer.Deletions,
		}, nil
	}

	lt := firstLayer.Additions.Clone()
	gte, err := r.mergeGreaterThanEqual(ctx, value, firstLayer.Additions, conc)
	if err != nil {
		return roaringset.BitmapLayer{}, err
	}

	lt.AndNotConc(gte, conc)
	return roaringset.BitmapLayer{
		Additions: lt,
		Deletions: firstLayer.Deletions,
	}, nil
}

func (r *SegmentReader) readLessThanEqual(ctx context.Context, value uint64, conc int,
) (roaringset.BitmapLayer, error) {
	firstLayer, ok := r.firstLayer()
	if !ok {
		return firstLayer, nil
	}

	if value == math.MaxUint64 {
		// all values are <= max uint64
		return firstLayer, nil
	}

	lte := firstLayer.Additions.Clone()
	gte1, err := r.mergeGreaterThanEqual(ctx, value+1, firstLayer.Additions, conc)
	if err != nil {
		return roaringset.BitmapLayer{}, err
	}

	lte.AndNotConc(gte1, conc)
	return roaringset.BitmapLayer{
		Additions: lte,
		Deletions: firstLayer.Deletions,
	}, nil
}

func (r *SegmentReader) readGreaterThan(ctx context.Context, value uint64, conc int,
) (roaringset.BitmapLayer, error) {
	firstLayer, ok := r.firstLayer()
	if !ok {
		return firstLayer, nil
	}

	if value == math.MaxUint64 {
		// no value is > max uint64
		return roaringset.BitmapLayer{
			Additions: sroar.NewBitmap(),
			Deletions: firstLayer.Deletions,
		}, nil
	}

	gte1, err := r.mergeGreaterThanEqual(ctx, value+1, firstLayer.Additions, conc)
	if err != nil {
		return roaringset.BitmapLayer{}, err
	}

	return roaringset.BitmapLayer{
		Additions: gte1,
		Deletions: firstLayer.Deletions,
	}, nil
}

func (r *SegmentReader) readGreaterThanEqual(ctx context.Context, value uint64, conc int,
) (roaringset.BitmapLayer, error) {
	firstLayer, ok := r.firstLayer()
	if !ok {
		return firstLayer, nil
	}

	if value == 0 {
		// all values are >= 0
		return firstLayer, nil
	}

	gte, err := r.mergeGreaterThanEqual(ctx, value, firstLayer.Additions, conc)
	if err != nil {
		return roaringset.BitmapLayer{}, err
	}

	return roaringset.BitmapLayer{
		Additions: gte,
		Deletions: firstLayer.Deletions,
	}, nil
}

func (r *SegmentReader) mergeGreaterThanEqual(ctx context.Context, value uint64,
	all *sroar.Bitmap, conc int,
) (*sroar.Bitmap, error) {
	ANDed := false
	result := all

	err := r.mergeLayers(ctx, func(bit uint8, layer roaringset.BitmapLayer) {
		if value&(1<<(bit-1)) != 0 {
			ANDed = true
			result.AndConc(layer.Additions, conc)
		} else if ANDed {
			result.OrConc(layer.Additions, conc)
		}
	})
	if err != nil {
		return nil, err
	}

	return result, nil
}

func (r *SegmentReader) mergeBetween(ctx context.Context, valueMinInc, valueMaxExc uint64,
	all *sroar.Bitmap, conc int,
) (*sroar.Bitmap, error) {
	ANDedMin := false
	ANDedMax := false
	resultMin := all.Clone()
	resultMax := all

	err := r.mergeLayers(ctx, func(bit uint8, layer roaringset.BitmapLayer) {
		var b uint64 = 1 << (bit - 1)

		if valueMinInc&b != 0 {
			ANDedMin = true
			resultMin.AndConc(layer.Additions, conc)
		} else if ANDedMin {
			resultMin.OrConc(layer.Additions, conc)
		}

		if valueMaxExc&b != 0 {
			ANDedMax = true
			resultMax.AndConc(layer.Additions, conc)
		} else if ANDedMax {
			resultMax.OrConc(layer.Additions, conc)
		}
	})
	if err != nil {
		return nil, err
	}

	resultMin.AndNotConc(resultMax, conc)

	return resultMin, nil
}

// mergeLayers calls merge with each cursor layer after layer 0, reading the next
// layer while merge runs. A cursor panic fails the read instead of cutting it short,
// and a cancelled ctx fails it even if every layer was merged.
func (r *SegmentReader) mergeLayers(ctx context.Context, merge func(bit uint8, layer roaringset.BitmapLayer)) error {
	var stopped atomic.Bool
	entriesCh := make(chan *cursorEntry)
	errCh := errors.GoWrapperWithErrorCh(func() {
		defer close(entriesCh)
		for {
			// checked before Next: a pread cursor reads into a buffer a panicked merge's sroar workers may still read
			if ctx.Err() != nil || stopped.Load() {
				return
			}
			bit, layer, ok := r.cursor.Next()
			if !ok {
				return
			}
			entriesCh <- &cursorEntry{bit: bit, layer: layer}
		}
	}, r.logger, r.panicVars...)
	// a merge panic must not release the segment while the producer still reads it
	defer func() {
		stopped.Store(true)
		for range entriesCh {
		}
	}()

	for entry := range entriesCh {
		merge(entry.bit, entry.layer)
	}
	if err := <-errCh; err != nil {
		return err
	}
	return ctx.Err()
}

type cursorEntry struct {
	bit   uint8
	layer roaringset.BitmapLayer
}
