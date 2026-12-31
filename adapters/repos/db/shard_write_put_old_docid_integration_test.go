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

//go:build integrationTest

package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/propertyspecific"
	"github.com/weaviate/weaviate/adapters/repos/db/queue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/cache"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/compact"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
)

// A write that changes the doc ID must leave the new row and the old doc ID's
// delete on disk when it returns, also when an index insert failed. The delete
// without the row would hide the object after a restart.
func TestShard_OldDocIDDelete_ProcessCrash(t *testing.T) {
	put := func(change func(*storobj.Object)) func(context.Context, *Shard, *storobj.Object) error {
		return func(ctx context.Context, s *Shard, prev *storobj.Object) error {
			next := oldDocIDTestObject()
			next.Object.ID = prev.ID()
			change(next)
			return s.PutObject(ctx, next)
		}
	}

	tests := []struct {
		name     string
		write    func(context.Context, *Shard, *storobj.Object) error
		log      string
		inserted bool
	}{
		{
			name:  "put without a named vector",
			write: put(func(o *storobj.Object) { delete(o.Vectors, "b") }),
			log:   vectorLogDir("b"),
		},
		{
			name:  "put without the legacy vector",
			write: put(func(o *storobj.Object) { o.Vector = nil }),
			log:   vectorLogDir(""),
		},
		{
			name:     "put with a changed named vector",
			write:    put(func(o *storobj.Object) { o.Vectors["a"] = []float32{1, 2, 4} }),
			log:      vectorLogDir("a"),
			inserted: true,
		},
		{
			name:     "put with a changed geo property",
			write:    put(func(o *storobj.Object) { setGeo(o, 3) }),
			log:      geoLogDir,
			inserted: true,
		},
		{
			name: "merge with a changed named vector",
			write: func(ctx context.Context, s *Shard, prev *storobj.Object) error {
				return s.MergeObject(ctx, objects.MergeDocument{
					Class: oldDocIDTestClass, ID: prev.ID(), UpdateTime: prev.LastUpdateTimeUnix() + 1,
					Vectors: models.Vectors{"a": []float32{1, 2, 4}},
				})
			},
			log:      vectorLogDir("a"),
			inserted: true,
		},
	}
	for _, tt := range tests {
		for _, fails := range []bool{false, true} {
			name := tt.name
			if fails {
				name += ", failing at an index insert"
			}
			t.Run(name, func(t *testing.T) {
				ctx := testCtx()
				s := oldDocIDTestShard(t, false)

				// the second object keeps the delete off hnsw's reset-if-only-node path
				var obj *storobj.Object
				for range 2 {
					obj = oldDocIDTestObject()
					require.NoError(t, s.PutObject(ctx, obj))
				}
				prev, err := s.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
				require.NoError(t, err)
				nodes := hnswStateAfterCrash(t, s, tt.log).Nodes
				require.True(t, uint64(len(nodes)) > prev.DocID && nodes[prev.DocID] != nil,
					"an acknowledged insert must survive a crash")

				if fails {
					cancelled, cancel := context.WithCancel(ctx)
					cancel()
					require.ErrorIs(t, tt.write(cancelled, s, prev), context.Canceled)
				} else {
					require.NoError(t, tt.write(ctx, s, prev))
				}

				next, err := s.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
				require.NoError(t, err)
				require.NotEqual(t, prev.DocID, next.DocID)
				assert.Equal(t, next.DocID, rowDocIDAfterCrash(t, s, obj.ID()), "the new row is not on disk")
				state := hnswStateAfterCrash(t, s, tt.log)
				assert.Contains(t, state.Tombstones, prev.DocID,
					"the old doc ID's delete is not on disk")
				if tt.inserted && !fails {
					assert.True(t, uint64(len(state.Nodes)) > next.DocID && state.Nodes[next.DocID] != nil,
						"the new doc ID's insert is not on disk")
				}
			})
		}
	}
}

// With a cold vector cache the insert itself finds the old doc ID gone and
// tombstones it. Deleting it again must work.
func TestShard_OldDocIDDelete_ColdVectorCache(t *testing.T) {
	ctx := testCtx()
	cfg := hnsw.UserConfig{}
	cfg.SetDefaults()
	cfg.VectorCacheMaxObjects = 1
	shd, idx := testShard(t, ctx, "TestClass", func(i *Index) { i.vectorIndexUserConfig = cfg })
	s := shd.(*Shard)
	defer func() {
		require.NoError(t, idx.drop())
		require.NoError(t, os.RemoveAll(idx.Config.RootPath))
	}()

	var obj *storobj.Object
	for i := range 6 {
		obj = testObject("TestClass")
		obj.Vector = []float32{1, 2, 3 + float32(i)}
		require.NoError(t, s.PutObject(ctx, obj))
	}
	oldDocID := obj.DocID
	index, ok := s.GetVectorIndex("")
	require.True(t, ok)
	time.Sleep(2 * cache.DefaultDeletionInterval) // the full cache is emptied on this interval

	next := testObject("TestClass")
	next.Object.ID = obj.ID()
	next.Vector = []float32{1, 2, 8.5}
	idBytes, err := uuid.MustParse(obj.ID().String()).MarshalBinary()
	require.NoError(t, err)
	status, err := s.putObjectLSM(ctx, next, idBytes)
	require.NoError(t, err)
	class := idx.getClass()
	require.NoError(t, s.insertIntoIndexes(ctx, next, status))
	require.NoError(t, s.flushIndexQueues(class))
	require.False(t, index.ContainsDoc(oldDocID), "precondition: the insert must have tombstoned the old doc ID")

	log := vectorLogDir("")
	require.NoError(t, s.persistRowThenDeleteOldDocID(status, class))
	assert.Equal(t, status.docID, rowDocIDAfterCrash(t, s, obj.ID()))
	assert.Contains(t, hnswStateAfterCrash(t, s, log).Tombstones, oldDocID)
}

// Until the new row is on disk, no index may have the old doc ID's delete there.
func TestShard_OldDocIDDelete_NotBeforeRow(t *testing.T) {
	ctx := testCtx()
	s := oldDocIDTestShard(t, false)
	var prev *storobj.Object
	for range 2 {
		prev = oldDocIDTestObject()
		require.NoError(t, s.PutObject(ctx, prev))
	}

	next := oldDocIDTestObject()
	next.Object.ID = prev.ID()
	next.Vectors = map[string][]float32{"a": {1, 2, 4}}
	idBytes, err := uuid.MustParse(prev.ID().String()).MarshalBinary()
	require.NoError(t, err)
	status, err := s.putObjectLSM(ctx, next, idBytes)
	require.NoError(t, err)
	require.True(t, status.docIDChanged)
	class := s.index.getClass()
	require.NoError(t, s.insertIntoIndexes(ctx, next, status))
	require.NoError(t, s.flushIndexQueues(class))

	logs := map[string]string{
		"kept vector": vectorLogDir("a"), "missing vector": vectorLogDir("b"),
		"legacy vector": vectorLogDir(""), "geo": geoLogDir,
	}
	require.Equal(t, prev.DocID, rowDocIDAfterCrash(t, s, prev.ID()))
	for name, log := range logs {
		assert.NotContains(t, hnswStateAfterCrash(t, s, log).Tombstones, prev.DocID, name)
	}

	require.NoError(t, s.persistRowThenDeleteOldDocID(status, class))
	require.Equal(t, status.docID, rowDocIDAfterCrash(t, s, prev.ID()))
	for name, log := range logs {
		assert.Contains(t, hnswStateAfterCrash(t, s, log).Tombstones, prev.DocID, name)
	}
}

// A vector dropped between the old doc ID's delete and the flush must not fail
// the write, its row is already stored.
func TestShard_OldDocIDDelete_ConcurrentVectorDrop(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%v", async), func(t *testing.T) {
			ctx := testCtx()
			s := oldDocIDTestShard(t, async)
			if async {
				require.NoError(t, s.forEachIndexQueue(nil, func(_ string, queue *VectorIndexQueue) error {
					return queue.Pause(ctx)
				}))
			}
			var prev *storobj.Object
			for range 2 {
				prev = oldDocIDTestObject()
				require.NoError(t, s.PutObject(ctx, prev))
			}
			dropped, ok := s.GetVectorIndexQueue("b")
			require.True(t, ok)

			next := oldDocIDTestObject()
			next.Object.ID = prev.ID()
			next.Vectors = map[string][]float32{"a": {1, 2, 4}}
			idBytes, err := uuid.MustParse(prev.ID().String()).MarshalBinary()
			require.NoError(t, err)
			status, err := s.putObjectLSM(ctx, next, idBytes)
			require.NoError(t, err)
			class := s.index.getClass()
			require.NoError(t, s.insertIntoIndexes(ctx, next, status))
			require.NoError(t, s.flushIndexQueues(class))

			// holds the write at the geo index, after the deletes from the vector indexes
			s.propertyIndicesLock.Lock()
			done := make(chan error, 1)
			enterrors.GoWrapper(func() { done <- s.persistRowThenDeleteOldDocID(status, class) }, s.index.logger)
			deleted := assert.Eventually(t, func() bool {
				if async {
					return dropped.Size() == 3 // two inserts and the delete
				}
				return !dropped.vectorIndex.ContainsDoc(prev.DocID)
			}, 10*time.Second, time.Millisecond)
			rowDocID := rowDocIDAfterCrash(t, s, prev.ID())
			dropErr := s.DropVectorIndex(ctx, "b")
			s.propertyIndicesLock.Unlock()

			require.True(t, deleted)
			assert.Equal(t, status.docID, rowDocID, "the old doc ID was deleted before the new row was on disk")
			require.NoError(t, dropErr)
			require.NoError(t, <-done)
			if async {
				assert.Contains(t, queuedOpsAfterCrash(t, s, "a"), queuedOp{vectorIndexQueueDeleteOp, prev.DocID})
			} else {
				assert.Contains(t, hnswStateAfterCrash(t, s, vectorLogDir("a")).Tombstones, prev.DocID)
			}
		})
	}
}

// brokenIndex fails one kind of operation.
type brokenIndex struct {
	VectorIndex
	op string
}

var errBrokenIndex = errors.New("broken index")

func (i *brokenIndex) AddBatch(ctx context.Context, ids []uint64, vectors [][]float32) error {
	if i.op == "insert" {
		return errBrokenIndex
	}
	return i.VectorIndex.AddBatch(ctx, ids, vectors)
}

func (i *brokenIndex) Delete(ids ...uint64) error {
	if i.op == "delete" {
		return errBrokenIndex
	}
	return i.VectorIndex.Delete(ids...)
}

func (i *brokenIndex) Flush() error {
	if i.op == "flush" {
		return errBrokenIndex
	}
	return i.VectorIndex.Flush()
}

// The row is stored and a retry skips the indexes, so an index that fails must
// not keep the write from reaching the others, on disk.
func TestShard_PutObject_BrokenIndexDoesNotAffectOthers(t *testing.T) {
	for _, op := range []string{"insert", "delete", "flush"} {
		for _, replace := range []bool{false, true} {
			if op == "delete" && !replace {
				continue
			}
			t.Run(fmt.Sprintf("%s, replace=%v", op, replace), func(t *testing.T) {
				ctx := testCtx()
				s := oldDocIDTestShard(t, false)
				var prev *storobj.Object
				for range 2 {
					prev = oldDocIDTestObject()
					require.NoError(t, s.PutObject(ctx, prev))
				}

				// "a" comes before the legacy vector and the geo property
				queue, ok := s.GetVectorIndexQueue("a")
				require.True(t, ok)
				index := queue.vectorIndex
				queue.ResetWith(&brokenIndex{VectorIndex: index, op: op})
				defer queue.ResetWith(index)

				obj := oldDocIDTestObject()
				if replace {
					obj.Object.ID = prev.ID()
					obj.Vectors["a"] = []float32{1, 2, 4}
				}
				require.ErrorIs(t, s.PutObject(ctx, obj), errBrokenIndex)

				require.Equal(t, obj.DocID, rowDocIDAfterCrash(t, s, obj.ID()))
				for _, log := range []string{vectorLogDir("b"), vectorLogDir(""), geoLogDir} {
					state := hnswStateAfterCrash(t, s, log)
					assert.True(t, uint64(len(state.Nodes)) > obj.DocID && state.Nodes[obj.DocID] != nil,
						"%s: the new doc ID's insert is not on disk", log)
					if replace {
						assert.Contains(t, state.Tombstones, prev.DocID, "%s: the old doc ID's delete is not on disk", log)
					}
				}
			})
		}
	}
}

// The row is gone and a retry finds nothing to delete, so an index that fails
// must not keep the delete from reaching the others, on disk.
func TestShard_DeleteObject_BrokenIndexDoesNotAffectOthers(t *testing.T) {
	for _, op := range []string{"delete", "flush"} {
		t.Run(op, func(t *testing.T) {
			ctx := testCtx()
			s := oldDocIDTestShard(t, false)
			var obj *storobj.Object
			for range 2 {
				obj = oldDocIDTestObject()
				require.NoError(t, s.PutObject(ctx, obj))
			}
			queue, ok := s.GetVectorIndexQueue("a")
			require.True(t, ok)
			index := queue.vectorIndex
			queue.ResetWith(&brokenIndex{VectorIndex: index, op: op})
			defer queue.ResetWith(index)

			require.ErrorIs(t, s.DeleteObject(ctx, obj.ID(), time.Now()), errBrokenIndex)

			for _, log := range []string{vectorLogDir("b"), vectorLogDir(""), geoLogDir} {
				assert.Contains(t, hnswStateAfterCrash(t, s, log).Tombstones, obj.DocID, log)
			}
		})
	}
}

// closingIndex closes the store while the old doc ID is being deleted, so that
// the WAL write after the deletes fails.
type closingIndex struct {
	VectorIndex
	store *lsmkv.Store
}

func (i *closingIndex) Delete(ids ...uint64) error {
	return errors.Join(i.VectorIndex.Delete(ids...), i.store.Shutdown(testCtx()))
}

// The row is on disk, so the deletes must get there even if the store's buckets
// can't be written: a retry no longer knows the old doc ID.
func TestShard_OldDocIDDelete_FailingWAL(t *testing.T) {
	ctx := testCtx()
	s := oldDocIDTestShard(t, false)
	var prev *storobj.Object
	for range 2 {
		prev = oldDocIDTestObject()
		require.NoError(t, s.PutObject(ctx, prev))
	}
	queue, ok := s.GetVectorIndexQueue("a")
	require.True(t, ok)
	index := queue.vectorIndex
	queue.ResetWith(&closingIndex{VectorIndex: index, store: s.store})
	defer queue.ResetWith(index)

	next := oldDocIDTestObject()
	next.Object.ID = prev.ID()
	next.Vectors["a"] = []float32{1, 2, 4}
	require.ErrorIs(t, s.PutObject(ctx, next), lsmkv.ErrAlreadyClosed)

	require.Equal(t, next.DocID, rowDocIDAfterCrash(t, s, prev.ID()))
	for _, log := range []string{vectorLogDir("a"), vectorLogDir("b"), vectorLogDir(""), geoLogDir} {
		assert.Contains(t, hnswStateAfterCrash(t, s, log).Tombstones, prev.DocID, log)
	}
}

// With async indexing the write must leave its operations in the queues on
// disk, in an order that removes the old doc ID and keeps the new one.
func TestShard_OldDocIDDelete_AsyncIndexing(t *testing.T) {
	put := func(ctx context.Context, s *Shard, prev *storobj.Object) error {
		next := oldDocIDTestObject()
		next.Object.ID = prev.ID()
		next.Vectors = map[string][]float32{"a": {1, 2, 4}}
		return s.PutObject(ctx, next)
	}
	tests := []struct {
		name     string
		write    func(context.Context, *Shard, *storobj.Object) error
		inserted []string
		fails    bool
	}{
		{name: "put", write: put, inserted: []string{"a", "", geoPropID(oldDocIDGeoProp)}},
		{name: "put, failing at the geo insert", write: put, inserted: []string{"a", ""}, fails: true},
		{
			name: "merge",
			write: func(ctx context.Context, s *Shard, prev *storobj.Object) error {
				return s.MergeObject(ctx, objects.MergeDocument{
					Class: oldDocIDTestClass, ID: prev.ID(), UpdateTime: prev.LastUpdateTimeUnix() + 1,
					Vectors: models.Vectors{"a": []float32{1, 2, 4}},
				})
			},
			inserted: []string{"a", "", geoPropID(oldDocIDGeoProp)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			s := oldDocIDTestShard(t, true)
			queues := map[string]*VectorIndexQueue{}
			require.NoError(t, s.forEachIndexQueue(nil, func(name string, queue *VectorIndexQueue) error {
				queues[name] = queue
				return queue.Pause(ctx)
			}))
			require.Len(t, queues, 4)
			var prev *storobj.Object
			for range 2 {
				prev = oldDocIDTestObject()
				require.NoError(t, s.PutObject(ctx, prev))
			}

			if tt.fails {
				geoIndex := s.propertyIndices[oldDocIDGeoProp]
				s.propertyIndices[oldDocIDGeoProp] = propertyspecific.Index{Type: schema.DataTypeText}
				defer func() { s.propertyIndices[oldDocIDGeoProp] = geoIndex }()
				require.ErrorContains(t, tt.write(ctx, s, prev), "unsupported per-property index type")
			} else {
				require.NoError(t, tt.write(ctx, s, prev))
			}

			next, err := s.ObjectByID(ctx, prev.ID(), nil, additional.Properties{})
			require.NoError(t, err)
			require.Equal(t, next.DocID, rowDocIDAfterCrash(t, s, prev.ID()))
			for name, queue := range queues {
				want := []queuedOp{{vectorIndexQueueDeleteOp, prev.DocID}}
				if slices.Contains(tt.inserted, name) {
					want = []queuedOp{{vectorIndexQueueInsertOp, next.DocID}, want[0]}
				}
				// the first two are the inserts of the setup
				assert.Equal(t, want, queuedOpsAfterCrash(t, s, name)[2:], "index %q", name)
				queue.Resume()
			}
			for name, queue := range queues {
				assert.Eventually(t, func() bool {
					return queue.Size() == 0 && !queue.vectorIndex.ContainsDoc(prev.DocID) &&
						queue.vectorIndex.ContainsDoc(next.DocID) == slices.Contains(tt.inserted, name)
				}, 20*time.Second, 10*time.Millisecond, "index %q after draining", name)
			}
		})
	}
}

type queuedOp struct {
	op    uint8
	docID uint64
}

// queuedOpsAfterCrash is hnswStateAfterCrash for the async queue of an index.
func queuedOpsAfterCrash(t *testing.T, s *Shard, name string) []queuedOp {
	t.Helper()
	id := name
	if !strings.HasPrefix(name, "geo.") {
		id = helpers.VectorIndexIDForTarget(name)
	}
	crashed := filepath.Join(t.TempDir(), "queue")
	copyDirTree(t, filepath.Join(s.path(), id+".queue.d"), crashed)
	q, err := queue.NewDiskQueue(queue.DiskQueueOptions{
		ID: "crashed", Dir: crashed, Scheduler: s.scheduler, StaleTimeout: time.Nanosecond,
		TaskDecoder: &vectorIndexQueueDecoder{q: &VectorIndexQueue{}}, Logger: s.index.logger,
	})
	require.NoError(t, err)
	require.NoError(t, q.Init())
	defer func() { require.NoError(t, q.Close(testCtx())) }()
	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, batch, "no operations on disk")
	ops := make([]queuedOp, len(batch.Tasks))
	for i, task := range batch.Tasks {
		ops[i] = queuedOp{task.Op(), task.Key()}
	}
	return ops
}

const (
	oldDocIDTestClass = "TestClass"
	oldDocIDGeoProp   = "location"
)

var geoLogDir = helpers.HNSWCommitLogDirNameForID(geoPropID(oldDocIDGeoProp))

func vectorLogDir(targetVector string) string {
	return helpers.HNSWCommitLogDirNameForID(helpers.VectorIndexIDForTarget(targetVector))
}

// oldDocIDTestShard has the legacy vector, the named vectors a and b, and a geo property.
func oldDocIDTestShard(t *testing.T, async bool) *Shard {
	t.Helper()
	class := &models.Class{
		Class: oldDocIDTestClass, InvertedIndexConfig: &models.InvertedIndexConfig{},
		Properties: []*models.Property{{Name: oldDocIDGeoProp, DataType: []string{"geoCoordinates"}}},
	}
	shd, idx := testShardWithSettings(t, testCtx(), class, hnsw.UserConfig{}, false, async, async, func(i *Index) {
		i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
			"a": hnsw.UserConfig{},
			"b": hnsw.UserConfig{},
		}
	})
	t.Cleanup(func() {
		require.NoError(t, idx.drop())
		require.NoError(t, os.RemoveAll(idx.Config.RootPath))
	})
	return shd.(*Shard)
}

func oldDocIDTestObject() *storobj.Object {
	o := testObject(oldDocIDTestClass)
	o.Vector = []float32{1, 2, 3}
	o.Vectors = map[string][]float32{"a": {1, 2, 3}, "b": {4, 5, 6}}
	setGeo(o, 1)
	return o
}

func setGeo(o *storobj.Object, lat float32) {
	lon := float32(2)
	o.Object.Properties = map[string]interface{}{
		oldDocIDGeoProp: &models.GeoCoordinates{Latitude: &lat, Longitude: &lon},
	}
}

// hnswStateAfterCrash loads what a restart after a kill at this moment would:
// the index's commit log directory as it stands on disk, nothing buffered.
func hnswStateAfterCrash(t *testing.T, s *Shard, dirName string) *hnsw.GraphState {
	t.Helper()
	crashed := filepath.Join(t.TempDir(), dirName)
	copyDirTree(t, filepath.Join(s.path(), dirName), crashed)
	res, err := compact.NewLoader(compact.LoaderConfig{Dir: crashed, Logger: logrus.New()}).Load()
	require.NoError(t, err)
	if res == nil || res.State == nil {
		return &hnsw.GraphState{}
	}
	return res.State.Graph
}

// rowDocIDAfterCrash is hnswStateAfterCrash for the object row.
func rowDocIDAfterCrash(t *testing.T, s *Shard, id strfmt.UUID) uint64 {
	t.Helper()
	crashed := filepath.Join(t.TempDir(), helpers.ObjectsBucketLSM)
	copyDirTree(t, filepath.Join(s.path(), "lsm", helpers.ObjectsBucketLSM), crashed)
	noop := cyclemanager.NewCallbackGroupNoop()
	bucket, err := lsmkv.NewBucketCreator().NewBucket(testCtx(), crashed, crashed, logrus.New(), nil, noop, noop,
		lsmkv.WithStrategy(lsmkv.StrategyReplace), lsmkv.WithSecondaryIndices(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, bucket.Shutdown(testCtx())) }()
	idBytes, err := uuid.MustParse(id.String()).MarshalBinary()
	require.NoError(t, err)
	row, err := bucket.Get(idBytes)
	require.NoError(t, err)
	docID, _, err := storobj.DocIDAndTimeFromBinary(row)
	require.NoError(t, err)
	return docID
}
