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
	"os"
	"path/filepath"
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
				s := oldDocIDTestShard(t)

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
	s := oldDocIDTestShard(t)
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
	ctx := testCtx()
	s := oldDocIDTestShard(t)
	var prev *storobj.Object
	for range 2 {
		prev = oldDocIDTestObject()
		require.NoError(t, s.PutObject(ctx, prev))
	}
	dropped, ok := s.GetVectorIndex("b")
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
	deleted := assert.Eventually(t, func() bool { return !dropped.ContainsDoc(prev.DocID) },
		10*time.Second, time.Millisecond)
	rowDocID := rowDocIDAfterCrash(t, s, prev.ID())
	dropErr := s.DropVectorIndex(ctx, "b")
	s.propertyIndicesLock.Unlock()

	require.True(t, deleted)
	assert.Equal(t, status.docID, rowDocID, "the old doc ID was deleted before the new row was on disk")
	require.NoError(t, dropErr)
	require.NoError(t, <-done)
	assert.Contains(t, hnswStateAfterCrash(t, s, vectorLogDir("a")).Tombstones, prev.DocID)
}

// The inserts that worked must be on disk even if a later one failed: the row
// is, and a retry skips the indexes.
func TestShard_PutObject_PartlyFailedInsertsAreFlushed(t *testing.T) {
	ctx := testCtx()
	s := oldDocIDTestShard(t)
	require.NoError(t, s.PutObject(ctx, oldDocIDTestObject()))

	geoIndex := s.propertyIndices[oldDocIDGeoProp]
	s.propertyIndices[oldDocIDGeoProp] = propertyspecific.Index{Type: schema.DataTypeText}
	defer func() { s.propertyIndices[oldDocIDGeoProp] = geoIndex }()

	obj := oldDocIDTestObject()
	require.ErrorContains(t, s.PutObject(ctx, obj), "unsupported per-property index type")

	require.Equal(t, obj.DocID, rowDocIDAfterCrash(t, s, obj.ID()))
	for _, targetVector := range []string{"a", "b", ""} {
		nodes := hnswStateAfterCrash(t, s, vectorLogDir(targetVector)).Nodes
		assert.True(t, uint64(len(nodes)) > obj.DocID && nodes[obj.DocID] != nil, "vector %q", targetVector)
	}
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
func oldDocIDTestShard(t *testing.T) *Shard {
	t.Helper()
	class := &models.Class{
		Class: oldDocIDTestClass, InvertedIndexConfig: &models.InvertedIndexConfig{},
		Properties: []*models.Property{{Name: oldDocIDGeoProp, DataType: []string{"geoCoordinates"}}},
	}
	shd, idx := testShardWithSettings(t, testCtx(), class, hnsw.UserConfig{}, false, false, false, func(i *Index) {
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
