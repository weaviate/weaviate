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

package classification

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/usecases/objects"
)

var logger, _ = test.NewNullLogger()

func testParallelBatchWrite(batchWriter Writer, items search.Results, resultChannel chan<- WriterResults) {
	batchWriter.Start()
	for _, item := range items {
		batchWriter.Store(item)
	}
	res := batchWriter.Stop()
	resultChannel <- res
}

func generateSearchResultsToSave(size int) search.Results {
	items := make(search.Results, 0)
	for i := 0; i < size; i++ {
		res := search.Result{
			ID:        strfmt.UUID(fmt.Sprintf("75ba35af-6a08-40ae-b442-3bec69b35%03d", i)),
			ClassName: "Article",
			Vector:    []float32{0.78, 0, 0},
			Schema: map[string]interface{}{
				"description": "Barack Obama is a former US president",
			},
		}
		items = append(items, res)
	}
	return items
}

func TestWriter_SimpleWrite(t *testing.T) {
	// given
	searchResultsToBeSaved := testDataToBeClassified()
	vectorRepo := newFakeVectorRepoKNN(searchResultsToBeSaved, testDataAlreadyClassified())
	batchWriter := newBatchWriter(context.Background(), vectorRepo, logger)
	// when
	batchWriter.Start()
	for _, item := range searchResultsToBeSaved {
		batchWriter.Store(item)
	}
	res := batchWriter.Stop()
	// then
	assert.Equal(t, int64(len(searchResultsToBeSaved)), res.SuccessCount())
	assert.Equal(t, int64(0), res.ErrorCount())
	assert.Equal(t, nil, res.Err())
}

func TestWriter_LoadWrites(t *testing.T) {
	// given
	searchResultsCount := 640
	searchResultsToBeSaved := generateSearchResultsToSave(searchResultsCount)
	vectorRepo := newFakeVectorRepoKNN(searchResultsToBeSaved, testDataAlreadyClassified())
	batchWriter := newBatchWriter(context.Background(), vectorRepo, logger)
	// when
	batchWriter.Start()
	for _, item := range searchResultsToBeSaved {
		batchWriter.Store(item)
	}
	res := batchWriter.Stop()
	// then
	assert.Equal(t, int64(searchResultsCount), res.SuccessCount())
	assert.Equal(t, int64(0), res.ErrorCount())
	assert.Equal(t, nil, res.Err())
}

func TestWriter_ParallelLoadWrites(t *testing.T) {
	// given
	searchResultsToBeSavedCount1 := 600
	searchResultsToBeSavedCount2 := 440
	searchResultsToBeSaved1 := generateSearchResultsToSave(searchResultsToBeSavedCount1)
	searchResultsToBeSaved2 := generateSearchResultsToSave(searchResultsToBeSavedCount2)
	vectorRepo1 := newFakeVectorRepoKNN(searchResultsToBeSaved1, testDataAlreadyClassified())
	batchWriter1 := newBatchWriter(context.Background(), vectorRepo1, logger)
	resChannel1 := make(chan WriterResults)
	vectorRepo2 := newFakeVectorRepoKNN(searchResultsToBeSaved2, testDataAlreadyClassified())
	batchWriter2 := newBatchWriter(context.Background(), vectorRepo2, logger)
	resChannel2 := make(chan WriterResults)
	// when
	go testParallelBatchWrite(batchWriter1, searchResultsToBeSaved1, resChannel1)
	go testParallelBatchWrite(batchWriter2, searchResultsToBeSaved2, resChannel2)
	res1 := <-resChannel1
	res2 := <-resChannel2
	// then
	assert.Equal(t, int64(searchResultsToBeSavedCount1), res1.SuccessCount())
	assert.Equal(t, int64(0), res1.ErrorCount())
	assert.Equal(t, nil, res1.Err())
	assert.Equal(t, int64(searchResultsToBeSavedCount2), res2.SuccessCount())
	assert.Equal(t, int64(0), res2.ErrorCount())
	assert.Equal(t, nil, res2.Err())
}

type recordingVectorRepo struct {
	vectorRepo
	mu      sync.Mutex
	merges  []objects.MergeDocument
	mergeFn func(ctx context.Context, call int) error
}

func (f *recordingVectorRepo) Merge(ctx context.Context, merge objects.MergeDocument,
	_ *additional.ReplicationProperties, _ string, _ uint64,
) error {
	f.mu.Lock()
	f.merges = append(f.merges, merge)
	call := len(f.merges)
	f.mu.Unlock()
	if f.mergeFn == nil {
		return nil
	}
	return f.mergeFn(ctx, call)
}

func (f *recordingVectorRepo) Exists(ctx context.Context, _ string, _ strfmt.UUID,
	_ *additional.ReplicationProperties, _ string,
) (bool, error) {
	return true, ctx.Err()
}

func TestBatchWriter_EachMergeHasItsOwnTimeout(t *testing.T) {
	repo := &recordingVectorRepo{mergeFn: func(ctx context.Context, call int) error {
		if call == 1 {
			<-ctx.Done()
		}
		return ctx.Err()
	}}
	w, ok := newBatchWriter(context.Background(), repo, logger).(*batchWriter)
	require.True(t, ok)
	w.mergeTimeout = 200 * time.Millisecond

	w.Start()
	for _, item := range generateSearchResultsToSave(5) {
		require.Nil(t, w.Store(item))
	}
	res := w.Stop()

	assert.Equal(t, int64(1), res.ErrorCount())
	assert.Equal(t, int64(4), res.SuccessCount())
}

func TestBatchWriter_StampsUpdateTimeAtWrite(t *testing.T) {
	repo := &recordingVectorRepo{}
	w := newBatchWriter(context.Background(), repo, logger)

	w.Start()
	require.Nil(t, w.Store(generateSearchResultsToSave(1)[0]))
	time.Sleep(5 * time.Millisecond)
	before := time.Now().UnixMilli()
	w.Stop()

	repo.mu.Lock()
	defer repo.mu.Unlock()
	require.Len(t, repo.merges, 1)
	assert.GreaterOrEqual(t, repo.merges[0].UpdateTime, before)
}

func TestBatchWriter_MergesABatchConcurrentlyUpToTheLimit(t *testing.T) {
	const limit = 4
	var inFlight, maxInFlight atomic.Int64
	barrier := make(chan struct{})
	var openBarrier sync.Once

	repo := &recordingVectorRepo{mergeFn: func(ctx context.Context, _ int) error {
		n := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			cur := maxInFlight.Load()
			if n <= cur || maxInFlight.CompareAndSwap(cur, n) {
				break
			}
		}
		if n == limit {
			openBarrier.Do(func() { close(barrier) })
		}
		select {
		case <-barrier:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	w, ok := newBatchWriter(context.Background(), repo, logger).(*batchWriter)
	require.True(t, ok)
	w.mergeConcurrency = limit
	w.mergeTimeout = 2 * time.Second

	w.Start()
	for _, item := range generateSearchResultsToSave(20) {
		require.Nil(t, w.Store(item))
	}
	res := w.Stop()

	assert.Equal(t, int64(0), res.ErrorCount())
	assert.Equal(t, int64(20), res.SuccessCount())
	assert.Equal(t, int64(limit), maxInFlight.Load())
}

func TestBatchWriter_RunContextEndsTheWrites(t *testing.T) {
	tests := []struct {
		name             string
		cancelBeforeStop bool
	}{
		{name: "cancelled before the flush", cancelBeforeStop: true},
		{name: "cancelled during a merge", cancelBeforeStop: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runCtx, cancel := context.WithCancel(context.Background())
			defer cancel()

			started := make(chan struct{}, 100)
			repo := &recordingVectorRepo{mergeFn: func(ctx context.Context, _ int) error {
				started <- struct{}{}
				<-ctx.Done()
				return ctx.Err()
			}}
			w := newBatchWriter(runCtx, repo, logger)

			w.Start()
			items := generateSearchResultsToSave(10)
			for _, item := range items {
				require.Nil(t, w.Store(item))
			}

			if tt.cancelBeforeStop {
				cancel()
			}
			done := make(chan WriterResults, 1)
			go func() { done <- w.Stop() }()
			if !tt.cancelBeforeStop {
				select {
				case <-started:
				case <-time.After(5 * time.Second):
					t.Fatal("no merge started")
				}
				cancel()
			}

			select {
			case res := <-done:
				assert.Equal(t, int64(len(items)), res.ErrorCount())
				assert.Equal(t, int64(0), res.SuccessCount())
			case <-time.After(5 * time.Second):
				t.Fatal("Stop did not return after the run context ended")
			}
		})
	}
}
