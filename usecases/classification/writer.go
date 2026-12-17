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
	"sync"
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
	mutex           sync.RWMutex
	vectorRepo      vectorRepo
	batchItemsCount int
	batchObjects    []objects.MergeDocument
	saveObjectItems chan []objects.MergeDocument
	errorCount      int64
	ec              errorcompounder.ErrorCompounder
	cancel          chan struct{}
	batchThreshold  int
	logger          logrus.FieldLogger
}

func newBatchWriter(vectorRepo vectorRepo, logger logrus.FieldLogger) Writer {
	return &batchWriter{
		vectorRepo:      vectorRepo,
		batchItemsCount: 0,
		batchObjects:    []objects.MergeDocument{},
		saveObjectItems: make(chan []objects.MergeDocument),
		errorCount:      0,
		ec:              errorcompounder.NewSafe(),
		cancel:          make(chan struct{}),
		batchThreshold:  100,
		logger:          logger,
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
	return batchWriterResults{int64(r.batchItemsCount) - r.errorCount, r.errorCount, r.ec.ToError()}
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
	// we need to allow quite some time as this is now a batch, no longer just a
	// single item and we don't have any control over what other load is
	// currently going on, such as imports. TODO: should this be
	// user-configurable?
	ctx, cancel := contextWithTimeout(30 * time.Second)
	defer cancel()

	for _, doc := range items {
		if err := r.vectorRepo.Merge(ctx, doc, nil, "", 0); err != nil {
			// an object deleted during the run has nothing left to classify
			if exists, existsErr := r.vectorRepo.Exists(ctx, doc.Class, doc.ID, nil, ""); existsErr == nil && !exists {
				continue
			}
			r.ec.Add(err)
			r.errorCount++
		}
	}
}

// mergeDocumentFor builds a merge carrying only what the run classified on the
// item, so everything else on the stored object is left untouched.
func mergeDocumentFor(item search.Result) objects.MergeDocument {
	doc := objects.MergeDocument{
		Class:      item.ClassName,
		ID:         item.ID,
		UpdateTime: time.Now().UnixMilli(),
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
