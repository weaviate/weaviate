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
	"github.com/weaviate/weaviate/adapters/repos/db/vector/cache"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/compact"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/models"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
)

// A write that changes the doc ID must leave the new row and the old doc ID's
// delete on disk when it returns, also when an index insert failed. The delete
// without the row would hide the object after a restart.
func TestShard_OldDocIDDelete_ProcessCrash(t *testing.T) {
	const (
		className = "TestClass"
		geoProp   = "location"
	)
	vectorLog := func(targetVector string) string {
		return helpers.HNSWCommitLogDirNameForID(helpers.VectorIndexIDForTarget(targetVector))
	}
	geoLog := helpers.HNSWCommitLogDirNameForID(geoPropID(geoProp))
	setGeo := func(o *storobj.Object, lat float32) {
		lon := float32(2)
		o.Object.Properties = map[string]interface{}{
			geoProp: &models.GeoCoordinates{Latitude: &lat, Longitude: &lon},
		}
	}
	put := func(change func(*storobj.Object)) func(context.Context, *Shard, *storobj.Object) error {
		return func(ctx context.Context, s *Shard, prev *storobj.Object) error {
			next := testObject(className)
			next.Object.ID = prev.ID()
			next.Vector = []float32{1, 2, 3}
			next.Vectors = map[string][]float32{"a": {1, 2, 3}, "b": {4, 5, 6}}
			setGeo(next, 1)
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
			log:   vectorLog("b"),
		},
		{
			name:  "put without the legacy vector",
			write: put(func(o *storobj.Object) { o.Vector = nil }),
			log:   vectorLog(""),
		},
		{
			name:     "put with a changed named vector",
			write:    put(func(o *storobj.Object) { o.Vectors["a"] = []float32{1, 2, 4} }),
			log:      vectorLog("a"),
			inserted: true,
		},
		{
			name:     "put with a changed geo property",
			write:    put(func(o *storobj.Object) { setGeo(o, 3) }),
			log:      geoLog,
			inserted: true,
		},
		{
			name: "merge with a changed named vector",
			write: func(ctx context.Context, s *Shard, prev *storobj.Object) error {
				return s.MergeObject(ctx, objects.MergeDocument{
					Class: className, ID: prev.ID(), UpdateTime: prev.LastUpdateTimeUnix() + 1,
					Vectors: models.Vectors{"a": []float32{1, 2, 4}},
				})
			},
			log:      vectorLog("a"),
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
				class := &models.Class{
					Class: className, InvertedIndexConfig: &models.InvertedIndexConfig{},
					Properties: []*models.Property{{Name: geoProp, DataType: []string{"geoCoordinates"}}},
				}
				shd, idx := testShardWithSettings(t, ctx, class, hnsw.UserConfig{}, false, false, false, func(i *Index) {
					i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
						"a": hnsw.UserConfig{},
						"b": hnsw.UserConfig{},
					}
				})
				s := shd.(*Shard)
				defer func() {
					require.NoError(t, idx.drop())
					require.NoError(t, os.RemoveAll(idx.Config.RootPath))
				}()

				// the second object keeps the delete off hnsw's reset-if-only-node path
				var obj *storobj.Object
				for range 2 {
					obj = testObject(className)
					obj.Vector = []float32{1, 2, 3}
					obj.Vectors = map[string][]float32{"a": {1, 2, 3}, "b": {4, 5, 6}}
					setGeo(obj, 1)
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
// tombstones it, which must not be on disk before the new row is.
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
	require.NoError(t, s.updateVectorIndex(ctx, next.Vector, status, ""))
	require.False(t, index.ContainsDoc(oldDocID), "precondition: the insert must have tombstoned the old doc ID")

	log := helpers.HNSWCommitLogDirNameForID(helpers.VectorIndexIDForTarget(""))
	require.Equal(t, oldDocID, rowDocIDAfterCrash(t, s, obj.ID()))
	assert.NotContains(t, hnswStateAfterCrash(t, s, log).Tombstones, oldDocID)

	require.NoError(t, s.persistRowThenDeleteOldDocID(status))
	assert.Equal(t, status.docID, rowDocIDAfterCrash(t, s, obj.ID()))
	assert.Contains(t, hnswStateAfterCrash(t, s, log).Tombstones, oldDocID)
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
