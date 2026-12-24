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
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
	enterrors "github.com/weaviate/weaviate/entities/errors"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/usecases/objects"
)

type batchWriterResults struct {
	successCount int64
	errorCount   int64
	err          error
}

func (w batchWriterResults) SuccessCount() int64 {
	return w.successCount
}

func (w batchWriterResults) ErrorCount() int64 {
	return w.errorCount
}

func (w batchWriterResults) Err() error {
	return w.err
}

type batchWriter struct {
	mutex            sync.RWMutex
	ctx              context.Context
	vectorRepo       vectorRepo
	classExists      func(class string) bool
	batchItemsCount  int
	batchObjects     []objects.MergeDocument
	saveObjectItems  chan []objects.MergeDocument
	errorCount       atomic.Int64
	ec               errorcompounder.ErrorCompounder
	cancel           chan struct{}
	batchThreshold   int
	logger           logrus.FieldLogger
	mergeTimeout     time.Duration
	mergeConcurrency int
}

func newBatchWriter(ctx context.Context, vectorRepo vectorRepo, classExists func(class string) bool,
	logger logrus.FieldLogger,
) Writer {
	return &batchWriter{
		ctx:              ctx,
		vectorRepo:       vectorRepo,
		classExists:      classExists,
		batchItemsCount:  0,
		batchObjects:     []objects.MergeDocument{},
		saveObjectItems:  make(chan []objects.MergeDocument),
		ec:               errorcompounder.NewSafe(),
		cancel:           make(chan struct{}),
		batchThreshold:   100,
		logger:           logger,
		mergeTimeout:     30 * time.Second,
		mergeConcurrency: 2 * runtime.GOMAXPROCS(0),
	}
}

// Store puts an item to batch list
func (r *batchWriter) Store(item search.Result) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.storeObject(item)
}

// Start starts the batch save goroutine
func (r *batchWriter) Start() {
	enterrors.GoWrapper(func() { r.batchSave() }, r.logger)
}

// Stop stops the batch save goroutine and saves the last items
func (r *batchWriter) Stop() WriterResults {
	r.cancel <- struct{}{}
	r.saveObjects(r.batchObjects)
	errorCount := r.errorCount.Load()
	return batchWriterResults{int64(r.batchItemsCount) - errorCount, errorCount, r.ec.ToError()}
}

func (r *batchWriter) storeObject(item search.Result) error {
	r.batchItemsCount++
	r.batchObjects = append(r.batchObjects, mergeDocumentFor(item))
	if len(r.batchObjects) >= r.batchThreshold {
		r.saveObjectItems <- r.batchObjects
		r.batchObjects = []objects.MergeDocument{}
	}
	return nil
}

// This goroutine is created in order to make possible the batch save operation to be run in background
// and not to block the Store(item) operation invocation which is being done by the worker threads
func (r *batchWriter) batchSave() {
	for {
		select {
		case <-r.cancel:
			return
		case items := <-r.saveObjectItems:
			r.saveObjects(items)
		}
	}
}

func (r *batchWriter) saveObjects(items []objects.MergeDocument) {
	eg := enterrors.NewErrorGroupWrapper(r.logger)
	eg.SetLimit(r.mergeConcurrency)
	for _, doc := range items {
		eg.Go(func() error {
			r.saveObject(doc)
			return nil
		})
	}
	_ = eg.WaitAndCollect(func(err error, _ ...string) { r.fail(err) })
}

func (r *batchWriter) fail(err error) {
	r.ec.Add(err)
	r.errorCount.Add(1)
}

func (r *batchWriter) saveObject(doc objects.MergeDocument) {
	if err := r.ctx.Err(); err != nil {
		r.fail(err)
		return
	}

	ctx, cancel := context.WithTimeout(r.ctx, r.mergeTimeout)
	defer cancel()

	doc.UpdateTime = time.Now().UnixMilli()
	if err := r.vectorRepo.Merge(ctx, doc, nil, "", 0); err != nil {
		// An object deleted during the run has nothing left to classify. Exists
		// also reports a dropped collection as missing, so the class is checked
		// after it.
		if exists, existsErr := r.vectorRepo.Exists(ctx, doc.Class, doc.ID, nil, ""); existsErr == nil && !exists &&
			r.ctx.Err() == nil && r.classExists(doc.Class) {
			return
		}
		r.fail(err)
	}
}

// mergeDocumentFor builds a merge carrying only what the run classified on the
// item, so everything else on the stored object is left untouched.
func mergeDocumentFor(item search.Result) objects.MergeDocument {
	doc := objects.MergeDocument{
		Class: item.ClassName,
		ID:    item.ID,
	}

	schemaMap, _ := item.Schema.(map[string]interface{})
	if meta, ok := item.AdditionalProperties["classification"].(additional.Classification); ok {
		doc.AdditionalProperties = models.AdditionalProperties{"classification": meta}
		doc.PrimitiveSchema = make(map[string]interface{}, len(meta.ClassifiedFields))
		for _, prop := range meta.ClassifiedFields {
			if refs, ok := schemaMap[prop].(models.MultipleRef); ok && len(refs) > 0 {
				doc.PrimitiveSchema[prop] = refs
			}
		}
	}

	return doc
}
