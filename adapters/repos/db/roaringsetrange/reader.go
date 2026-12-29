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
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/weaviate/sroar"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	"github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
)

type InnerReader interface {
	Read(ctx context.Context, value uint64, operator filters.Operator) (layer roaringset.BitmapLayer, release func(), err error)
}

type CombinedReader struct {
	logger         logrus.FieldLogger
	readers        []InnerReader
	releaseReaders func()
	// segmentConcurrency caps how many inner readers run at once; the
	// bitmap-merge budget is a separate per-query axis carried in ctx.
	segmentConcurrency int
}

func NewCombinedReader(readers []InnerReader, releaseReaders func(), segmentConcurrency int,
	logger logrus.FieldLogger,
) *CombinedReader {
	return &CombinedReader{
		logger:             logger,
		readers:            readers,
		releaseReaders:     releaseReaders,
		segmentConcurrency: segmentConcurrency,
	}
}

func (r *CombinedReader) Read(ctx context.Context, value uint64, operator filters.Operator,
) (*sroar.Bitmap, func(), error) {
	before := time.Now()
	count := len(r.readers)

	var subresultsReadSum time.Duration
	var mergingSum time.Duration

	defer helpers.AnnotateSlowQueryLogSlowest(ctx, "build_allow_list_doc_bitmap_rangeable", before, func() map[string]any {
		return map[string]any{
			"readers":                         count,
			"subresults_read_sum_took":        subresultsReadSum,
			"subresults_read_sum_took_string": subresultsReadSum.String(),
			"merging_sum_took":                mergingSum,
			"merging_sum_took_string":         mergingSum.String(),
		}
	})

	switch count {
	case 0:
		return sroar.NewBitmap(), noopRelease, nil
	case 1:
		t := time.Now()
		layer, release, err := r.readRecovered(ctx, 0, value, operator)
		subresultsReadSum = time.Since(t)

		if err != nil {
			return nil, noopRelease, err
		}
		return layer.Additions, release, nil
	}

	// outerBudget bounds bitmap-merge parallelism; segmentConcurrency (below)
	// bounds reader fan-out instead.
	outerBudget := concurrency.BudgetFromCtxCapped(ctx, concurrency.SROAR_MERGE)

	lock := new(sync.Mutex)
	addReadTime := func(d time.Duration) {
		lock.Lock()
		subresultsReadSum += d
		lock.Unlock()
	}

	// all readers but last one. it will be processed by current goroutine
	responseChans := make([]chan *readerResponse, count-1)
	for i := range responseChans {
		responseChans[i] = make(chan *readerResponse, 1)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// innerCtx splits outerBudget across the readers running at once; skipped
	// when the kill switch is set so readers fall back to the fixed constant.
	innerCtx := ctx
	if !concurrency.BudgetCapDisabled() {
		conc := min(count, r.segmentConcurrency+1)
		innerCtx = concurrency.CtxWithBudget(ctx, max(1, outerBudget/conc))
	}

	errors.GoWrapper(func() {
		eg, gctx := errors.NewErrorGroupWithContextWrapper(r.logger, innerCtx)
		eg.SetLimit(r.segmentConcurrency)

		for i := 1; i < count; i++ {
			i := i
			eg.Go(func() error {
				t := time.Now()
				layer, release, err := r.readRecovered(gctx, i, value, operator)
				addReadTime(time.Since(t))
				responseChans[i-1] <- &readerResponse{layer, release, err}
				return err
			})
		}
	}, r.logger)

	t := time.Now()
	layer, release, err := r.readRecovered(innerCtx, 0, value, operator)
	addReadTime(time.Since(t))

	ec := errorcompounder.New()
	ec.Add(err)

	for i := 1; i < count; i++ {
		response := <-responseChans[i-1]
		ec.Add(response.err)

		if ec.Len() == 0 {
			// full budget rather than the inner share: remaining readers are
			// draining while this merge runs, so a mild overshoot is acceptable
			t := time.Now()
			mergeErr := errors.RunRecovered(r.logger, func() error {
				layer.Additions.AndNotConc(response.layer.Deletions, outerBudget)
				layer.Additions.OrConc(response.layer.Additions, outerBudget)
				return nil
			})
			mergingSum += time.Since(t)
			if mergeErr != nil {
				// no early return, as the caller frees what the readers use once Read returns
				ec.Add(mergeErr)
				// TODO aliszka:sroar_panic_wait drop once sroar waits for its workers on a panic
				release, response.release = noopRelease, noopRelease // a panicking merge leaves both to the GC
			}
		}
		response.release()
	}

	if ec.Len() > 0 {
		release()
		return nil, noopRelease, ec.ToError()
	}

	return layer.Additions, release, nil
}

// readRecovered reads inner reader i, turning a panic into an error so Read
// still receives and releases every reader's result.
func (r *CombinedReader) readRecovered(ctx context.Context, i int, value uint64, operator filters.Operator,
) (roaringset.BitmapLayer, func(), error) {
	var layer roaringset.BitmapLayer
	release := noopRelease
	err := errors.RunRecovered(r.logger, func() (readErr error) {
		layer, release, readErr = r.readers[i].Read(ctx, value, operator)
		return readErr
	})
	// a segment's panic carries its file path, which the caller needs to find a corrupt file
	return layer, release, errors.WithPanicLocalVars(err)
}

func (r *CombinedReader) Close() {
	r.releaseReaders()
}

type readerResponse struct {
	layer   roaringset.BitmapLayer
	release func()
	err     error
}
