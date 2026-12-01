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
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/compact"
	"github.com/weaviate/weaviate/entities/additional"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// The old doc ID's delete must be on disk when the write returns: a crash
// before the next flush would otherwise keep it in the index for good.
func TestShard_PutObject_OldDocIDDeleteSurvivesProcessCrash(t *testing.T) {
	tests := []struct {
		name         string
		targetVector string
		prev         func(*storobj.Object)
		next         func(*storobj.Object)
	}{
		{
			name:         "named vector missing from the new object",
			targetVector: "removed",
			prev: func(o *storobj.Object) {
				o.Vectors = map[string][]float32{"kept": {1, 2, 3}, "removed": {4, 5, 6}}
			},
			next: func(o *storobj.Object) { o.Vectors = map[string][]float32{"kept": {1, 2, 4}} },
		},
		{
			name:         "legacy vector missing from the new object",
			targetVector: "",
			prev:         func(o *storobj.Object) { o.Vector = []float32{1, 2, 3} },
			next:         func(o *storobj.Object) {},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			className := "TestClass"
			shd, idx := testShard(t, ctx, className, func(i *Index) {
				i.vectorIndexUserConfig = hnsw.UserConfig{}
				i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
					"kept":    hnsw.UserConfig{},
					"removed": hnsw.UserConfig{},
				}
			})
			defer func() {
				require.NoError(t, idx.drop())
				require.NoError(t, os.RemoveAll(idx.Config.RootPath))
			}()

			// a second node keeps the delete off hnsw's reset-if-only-node path
			other := testObject(className)
			tt.prev(other)
			require.NoError(t, shd.PutObject(ctx, other))

			obj := testObject(className)
			tt.prev(obj)
			require.NoError(t, shd.PutObject(ctx, obj))
			prev, err := shd.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
			require.NoError(t, err)
			nodes := hnswStateAfterCrash(t, shd.(*Shard), tt.targetVector).Nodes
			require.True(t, uint64(len(nodes)) > prev.DocID && nodes[prev.DocID] != nil,
				"precondition: the inserted node must survive a crash, or the assertion below proves nothing")

			next := testObject(className)
			next.Object.ID = obj.ID()
			tt.next(next)
			require.NoError(t, shd.PutObject(ctx, next))

			assert.Contains(t, hnswStateAfterCrash(t, shd.(*Shard), tt.targetVector).Tombstones, prev.DocID,
				"the old doc ID's delete was still buffered when the write returned")
		})
	}
}

// hnswStateAfterCrash loads what a restart after a kill at this moment would:
// the index's commit log directory as it stands on disk, nothing buffered.
func hnswStateAfterCrash(t *testing.T, s *Shard, targetVector string) *hnsw.GraphState {
	t.Helper()
	dirName := helpers.HNSWCommitLogDirNameForID(helpers.VectorIndexIDForTarget(targetVector))
	crashed := filepath.Join(t.TempDir(), dirName)
	copyDirTree(t, filepath.Join(s.path(), dirName), crashed)
	res, err := compact.NewLoader(compact.LoaderConfig{Dir: crashed, Logger: logrus.New()}).Load()
	require.NoError(t, err)
	require.NotNil(t, res.State)
	return res.State.Graph
}
