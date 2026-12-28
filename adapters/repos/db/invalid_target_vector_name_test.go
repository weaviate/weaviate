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

package db

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	dynamicent "github.com/weaviate/weaviate/adapters/repos/db/vector/dynamic"
	"github.com/weaviate/weaviate/cluster/usage/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storobj"
	entdynamic "github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	entflat "github.com/weaviate/weaviate/entities/vectorindex/flat"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
)

// Every name resolves to somewhere inside the test's root dir, never above it.
var unindexableTargetVectorNames = []struct {
	name         string
	targetVector string
	onDisk       bool
}{
	{name: "escapes the shard", targetVector: "../../../escaped", onDisk: true},
	{name: "escapes the index", targetVector: "../../../../escaped", onDisk: true},
	{name: "slash inside the shard", targetVector: "a/b", onDisk: true},
	{name: "NUL", targetVector: "a\x00b"},
	{name: "empty", targetVector: ""},
	// "vectors_<name>.hnsw.commitlog.d" is 256 bytes
	{name: "too long for the hnsw commit log", targetVector: strings.Repeat("a", schema.TargetVectorNameMaxLength+1)},
}

// Names that fail schema validation but whose index files stay inside the
// shard and fit a file name: their indexes load.
var indexableInvalidTargetVectors = []struct {
	name         string
	targetVector string
	cfg          schemaConfig.VectorIndexConfig
}{
	{name: "dash", targetVector: "my-vec", cfg: enthnsw.NewDefaultUserConfig()},
	{name: "leading digit", targetVector: "1vec", cfg: enthnsw.NewDefaultUserConfig()},
	{name: "dot", targetVector: "a.b", cfg: enthnsw.NewDefaultUserConfig()},
	{name: "backslash", targetVector: `a\b`, cfg: enthnsw.NewDefaultUserConfig()},
	{name: "dot dot", targetVector: "..", cfg: enthnsw.NewDefaultUserConfig()},
	{name: "single dot", targetVector: ".", cfg: enthnsw.NewDefaultUserConfig()},
	// the longest flat file name, "vectors_compressed_<name>", is 255 bytes
	{name: "too long for hnsw, fits flat", targetVector: strings.Repeat("a", 236), cfg: entflat.NewDefaultUserConfig()},
}

func storedClassWithTargetVectors(className string, targetVectors ...string) *models.Class {
	cfgs := map[string]schemaConfig.VectorIndexConfig{}
	for _, targetVector := range targetVectors {
		cfgs[targetVector] = enthnsw.NewDefaultUserConfig()
	}
	return storedClassWithVectorConfigs(className, cfgs)
}

func storedClassWithVectorConfigs(className string, cfgs map[string]schemaConfig.VectorIndexConfig) *models.Class {
	vectorConfig := map[string]models.VectorConfig{}
	for targetVector, cfg := range cfgs {
		vectorConfig[targetVector] = models.VectorConfig{
			Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
			VectorIndexType:   cfg.IndexType(),
			VectorIndexConfig: cfg,
		}
	}
	return &models.Class{
		Class:               className,
		Properties:          []*models.Property{{Name: "title", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWord}},
		VectorConfig:        vectorConfig,
		InvertedIndexConfig: invertedConfig(),
		ReplicationConfig:   &models.ReplicationConfig{Factor: 1},
	}
}

func singleLoadedShard(t *testing.T, index *Index) *Shard {
	t.Helper()
	var shard *Shard
	require.NoError(t, index.ForEachShard(func(_ string, sl ShardLike) error {
		shard = underlyingShard(t, sl)
		return nil
	}))
	require.NotNil(t, shard)
	return shard
}

func newRepoWithStoredClass(t *testing.T, class *models.Class) (*DB, *Index, *Shard) {
	t.Helper()
	repo := newRepoWithStoredClasses(t, singleShardState(), []*models.Class{class})
	t.Cleanup(func() { repo.Shutdown(context.Background()) })
	index := repo.GetIndex(context.Background(), schema.ClassName(class.Class))
	require.NotNil(t, index)
	return repo, index, singleLoadedShard(t, index)
}

// requireNoVectorIndexArtifacts checks every path a vector index for
// targetVector would occupy, wherever it resolves to.
func requireNoVectorIndexArtifacts(t *testing.T, shard *Shard, targetVector string) {
	t.Helper()
	for _, dir := range []string{
		helpers.GetHNSWCommitLogDirName(targetVector),
		helpers.GetHNSWSnapshotDirName(targetVector),
		shard.vectorIndexID(targetVector) + ".queue.d",
	} {
		_, err := os.Stat(filepath.Join(shard.path(), dir))
		require.Error(t, err, dir)
	}
	_, err := os.Stat(filepath.Join(shard.pathLSM(), helpers.GetVectorsBucketName(targetVector)))
	require.Error(t, err)
}

func TestUnindexableTargetVectorName_NoIndexOnLoad(t *testing.T) {
	for _, tc := range unindexableTargetVectorNames {
		t.Run(tc.name, func(t *testing.T) {
			_, index, shard := newRepoWithStoredClass(t,
				storedClassWithTargetVectors("PoisonedLoad", "good", tc.targetVector))

			require.NotContains(t, index.GetVectorIndexConfigs(), tc.targetVector)
			_, ok := shardVectorIndex(shard, "good")
			require.True(t, ok, "the valid vector must still load")
			_, ok = shardVectorIndex(shard, tc.targetVector)
			require.False(t, ok)
			if tc.targetVector != "" {
				requireNoVectorIndexArtifacts(t, shard, tc.targetVector)
			}
		})
	}
}

func TestUnindexableTargetVectorName_NoIndexOnUpdate(t *testing.T) {
	for _, tc := range unindexableTargetVectorNames {
		t.Run(tc.name, func(t *testing.T) {
			class := storedClassWithTargetVectors("PoisonedUpdate", "good")
			repo, index, shard := newRepoWithStoredClass(t, class)

			err := NewMigrator(repo, repo.logger, "node1").UpdateVectorIndexConfigs(testCtx(), class.Class,
				map[string]schemaConfig.VectorIndexConfig{
					"good":          enthnsw.NewDefaultUserConfig(),
					"added":         enthnsw.NewDefaultUserConfig(),
					tc.targetVector: enthnsw.NewDefaultUserConfig(),
				})
			require.NoError(t, err)

			require.NotContains(t, index.GetVectorIndexConfigs(), tc.targetVector)
			_, ok := shardVectorIndex(shard, "added")
			require.True(t, ok, "a valid vector added in the same update must still be built")
			_, ok = shardVectorIndex(shard, tc.targetVector)
			require.False(t, ok)
			if tc.targetVector != "" {
				requireNoVectorIndexArtifacts(t, shard, tc.targetVector)
			}
		})
	}
}

// Whatever sits at the paths an unindexable name resolves to belongs to
// something else; a drop of that name must leave it alone.
func TestUnindexableTargetVectorName_DropLeavesForeignPathsAlone(t *testing.T) {
	for _, tc := range unindexableTargetVectorNames {
		if !tc.onDisk {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			class := storedClassWithTargetVectors("PoisonedDrop", "good", tc.targetVector)
			repo, index, shard := newRepoWithStoredClass(t, class)

			foreign := filepath.Join(shard.path(), helpers.GetHNSWCommitLogDirName(tc.targetVector))
			require.True(t, strings.HasPrefix(filepath.Clean(foreign), repo.config.RootPath),
				"test name must stay inside the test root")
			require.NoError(t, os.MkdirAll(foreign, 0o755))

			t.Run("live drop", func(t *testing.T) {
				require.NoError(t, shard.DropVectorIndex(testCtx(), tc.targetVector))
				require.DirExists(t, foreign)
				_, ok := shardVectorIndex(shard, "good")
				require.True(t, ok)
			})

			// the sweep runs on a shard that is not loaded
			t.Run("dropped-vector sweep", func(t *testing.T) {
				require.NoError(t, shard.Shutdown(testCtx()))
				require.NoError(t, newVectorDropIndexHelper().ensureFilesAreRemovedForDroppedVectorIndexes(
					index.path(), shard.name, droppedClass(class.Class, tc.targetVector)))
				require.DirExists(t, foreign)
			})
		})
	}
}

func droppedClass(className, targetVector string) *models.Class {
	class := storedClassWithTargetVectors(className, "good")
	class.VectorConfig[targetVector] = models.VectorConfig{
		Vectorizer:      map[string]interface{}{"none": map[string]interface{}{}},
		VectorIndexType: modelsext.VectorIndexTypeNone,
	}
	return class
}

// emptyNamedVectorFixture is a shard with a legacy vector holding one object,
// a named vector called "" next to it, and the legacy vector's on-disk state.
type emptyNamedVectorFixture struct {
	class         *models.Class
	index         *Index
	shard         *Shard
	id            strfmt.UUID
	legacyDirs    []string
	metaDB        string
	legacyVerdict []byte
}

func newEmptyNamedVectorFixture(t *testing.T) *emptyNamedVectorFixture {
	t.Helper()
	legacyCfg := enthnsw.NewDefaultUserConfig()
	class := storedClassWithTargetVectors("PoisonedEmpty", "good", "")
	class.Vectorizer = "none"
	class.VectorIndexType = legacyCfg.IndexType()
	class.VectorIndexConfig = legacyCfg
	_, index, shard := newRepoWithStoredClass(t, class)

	f := &emptyNamedVectorFixture{
		class: class,
		index: index,
		shard: shard,
		id:    strfmt.UUID("a0000000-0000-0000-0000-000000000007"),
		legacyDirs: []string{
			filepath.Join(shard.path(), "vectors.queue.d"),
			filepath.Join(shard.path(), "vectors.hfresh.d"),
			filepath.Join(shard.pathLSM(), helpers.VectorsBucketLSM),
			filepath.Join(shard.pathLSM(), helpers.VectorsCompressedBucketLSM),
		},
		metaDB: filepath.Join(shard.path(), "meta.db"),
		// the legacy dynamic index's verdict (see dynamic.dbKeyForID)
		legacyVerdict: []byte("upgraded"),
	}
	obj := newObjectWithVectors(class.Class, f.id, vectorsWith("good"))
	obj.Vector = []float32{0.1, 0.2, 0.3}
	require.NoError(t, shard.PutObject(testCtx(), obj))
	for _, dir := range f.legacyDirs {
		require.NoError(t, os.MkdirAll(dir, 0o755))
	}
	require.NoError(t, os.WriteFile(f.metaDB, []byte("x"), 0o600))
	require.NoError(t, shard.metadataDB.Namespace(dynamicent.StateNamespace).Put(f.legacyVerdict, []byte{1}))
	return f
}

// droppedEmptyNamedVectorConfig is the schema's entry for "" once dropped.
func (f *emptyNamedVectorFixture) droppedEmptyNamedVectorConfig() models.VectorConfig {
	return droppedClass(f.class.Class, "").VectorConfig[""]
}

func (f *emptyNamedVectorFixture) requireLegacyIntact(t *testing.T) {
	t.Helper()
	for _, dir := range f.legacyDirs {
		require.DirExists(t, dir)
	}
	require.FileExists(t, f.metaDB)
	_, ok, err := f.shard.manifest.Get("")
	require.NoError(t, err)
	require.True(t, ok, "the legacy vector's record must survive")
	verdict, err := f.shard.metadataDB.Namespace(dynamicent.StateNamespace).Get(f.legacyVerdict)
	require.NoError(t, err)
	require.NotNil(t, verdict, "the legacy vector's dynamic state must survive")
	stored, err := f.shard.ObjectByID(testCtx(), f.id, nil, additional.Properties{})
	require.NoError(t, err)
	legacy, ok := shardVectorIndex(f.shard, "")
	require.True(t, ok, "the legacy vector's index must survive")
	require.True(t, legacy.ContainsDoc(stored.DocID))
}

// A named vector called "" spells the legacy vector's mapping record, file
// names and dynamic state key; a live drop of it must touch none of them.
func TestEmptyTargetVectorName_DropLeavesLegacyStateAlone(t *testing.T) {
	f := newEmptyNamedVectorFixture(t)

	require.NoError(t, f.shard.DropVectorIndex(testCtx(), ""))
	f.requireLegacyIntact(t)
}

// shardVectorIndex looks targetVector's index up without a lease.
func shardVectorIndex(shard *Shard, targetVector string) (VectorIndex, bool) {
	slot, ok := shard.vectors.get(targetVector)
	if !ok {
		return nil, false
	}
	return slot.index, true
}

// A restart reads the shard's vector index mapping back, so a record written
// for the name must be readable too.
func TestIndexableInvalidTargetVectorName_SurvivesRestart(t *testing.T) {
	for _, tc := range indexableInvalidTargetVectors {
		t.Run(tc.name, func(t *testing.T) {
			class := storedClassWithVectorConfigs("GrandfatheredRestart",
				map[string]schemaConfig.VectorIndexConfig{"good": enthnsw.NewDefaultUserConfig(), tc.targetVector: tc.cfg})
			dir, state := t.TempDir(), singleShardState()
			id := strfmt.UUID("b0000000-0000-0000-0000-000000000001")

			repo := newRepoWithStoredClassesAt(t, dir, state, []*models.Class{class})
			shard := singleLoadedShard(t, repo.GetIndex(context.Background(), schema.ClassName(class.Class)))
			require.NoError(t, shard.PutObject(testCtx(), storobj.FromObject(
				&models.Object{Class: class.Class, ID: id},
				nil, map[string][]float32{tc.targetVector: {0.1, 0.2, 0.3}}, nil)))
			require.NoError(t, repo.Shutdown(context.Background()))

			repo = newRepoWithStoredClassesAt(t, dir, state, []*models.Class{class})
			t.Cleanup(func() { repo.Shutdown(context.Background()) })
			shard = singleLoadedShard(t, repo.GetIndex(context.Background(), schema.ClassName(class.Class)))
			obj, err := shard.ObjectByID(testCtx(), id, nil, additional.Properties{})
			require.NoError(t, err)
			require.NotNil(t, obj)
			index, ok := shardVectorIndex(shard, tc.targetVector)
			require.True(t, ok)
			require.True(t, index.ContainsDoc(obj.DocID))
		})
	}
}

func TestIndexableInvalidTargetVectorName_StillLoads(t *testing.T) {
	for _, tc := range indexableInvalidTargetVectors {
		t.Run(tc.name, func(t *testing.T) {
			_, _, shard := newRepoWithStoredClass(t, storedClassWithVectorConfigs("GrandfatheredLoad",
				map[string]schemaConfig.VectorIndexConfig{"good": enthnsw.NewDefaultUserConfig(), tc.targetVector: tc.cfg}))

			_, ok := shardVectorIndex(shard, tc.targetVector)
			require.True(t, ok)
			_, ok = shardVectorIndex(shard, "good")
			require.True(t, ok)

			require.NoError(t, shard.PutObject(testCtx(), storobj.FromObject(
				&models.Object{Class: "GrandfatheredLoad", ID: "b0000000-0000-0000-0000-000000000001"},
				nil, map[string][]float32{tc.targetVector: {0.1, 0.2, 0.3}}, nil)))

			require.NoError(t, shard.DropVectorIndex(testCtx(), tc.targetVector))
			_, ok = shardVectorIndex(shard, tc.targetVector)
			require.False(t, ok)
		})
	}
}

const unindexableWriteTarget = "../../../escaped"

func vectorsWith(targetVectors ...string) map[string][]float32 {
	vectors := map[string][]float32{}
	for _, targetVector := range targetVectors {
		vectors[targetVector] = []float32{0.1, 0.2, 0.3}
	}
	return vectors
}

func newObjectWithVectors(className string, id strfmt.UUID, vectors map[string][]float32) *storobj.Object {
	return storobj.FromObject(&models.Object{Class: className, ID: id, Properties: map[string]interface{}{}},
		nil, vectors, nil)
}

func requireIndexedInGood(t *testing.T, shard *Shard, id strfmt.UUID) {
	t.Helper()
	obj, err := shard.ObjectByID(testCtx(), id, nil, additional.Properties{})
	require.NoError(t, err)
	require.NotNil(t, obj)
	good, ok := shardVectorIndex(shard, "good")
	require.True(t, ok)
	require.True(t, good.ContainsDoc(obj.DocID))
}

func requireStoredWithVector(t *testing.T, shard *Shard, id strfmt.UUID, targetVector string) {
	t.Helper()
	obj, err := shard.ObjectByID(testCtx(), id, nil, additional.Properties{})
	require.NoError(t, err)
	require.NotNil(t, obj, "the object must be stored")
	require.Contains(t, obj.Vectors, targetVector, "the vector without an index must be stored, not discarded")
}

// requirePropertyIndexed checks the write ran past the vector indexes: the
// object's "title" is in the filterable property index.
func requirePropertyIndexed(t *testing.T, shard *Shard, title string) {
	t.Helper()
	bucket := shard.store.Bucket(helpers.BucketFromPropNameLSM("title"))
	require.NotNil(t, bucket)
	bitmap, release, err := bucket.RoaringSetGet(testCtx(), []byte(title))
	require.NoError(t, err)
	defer release()
	require.Equal(t, 1, bitmap.GetCardinality())
}

// Objects can carry a vector that has no index: stored by a client before the
// name was refused, or by a replica. Every shard-level write stores such an
// object in full and skips indexing that one vector; client writes are
// refused earlier, at request validation.
func TestUnindexableTargetVectorName_ShardWritesStoreAndSkip(t *testing.T) {
	const className = "PoisonedWrite"
	id := strfmt.UUID("a0000000-0000-0000-0000-000000000001")
	newObject := func() *storobj.Object {
		return storobj.FromObject(&models.Object{
			Class: className, ID: id,
			Properties: map[string]interface{}{"title": "hello"},
		}, nil, vectorsWith("good", unindexableWriteTarget), nil)
	}
	newShard := func(t *testing.T) (*Index, *Shard) {
		_, index, shard := newRepoWithStoredClass(t, storedClassWithTargetVectors(className, "good", unindexableWriteTarget))
		return index, shard
	}

	tests := []struct {
		name  string
		write func(t *testing.T, index *Index, shard *Shard)
	}{
		{
			name: "single put",
			write: func(t *testing.T, _ *Index, shard *Shard) {
				require.NoError(t, shard.PutObject(testCtx(), newObject()))
			},
		},
		{
			name: "batch",
			write: func(t *testing.T, _ *Index, shard *Shard) {
				for _, err := range shard.PutObjectBatch(testCtx(), []*storobj.Object{newObject()}) {
					require.NoError(t, err)
				}
			},
		},
		{
			// with async indexing the batch hands vectors to the queues itself
			name: "batch, async indexing path",
			write: func(t *testing.T, index *Index, shard *Shard) {
				index.AsyncIndexingEnabled = true
				t.Cleanup(func() { index.AsyncIndexingEnabled = false })
				for _, err := range shard.PutObjectBatch(testCtx(), []*storobj.Object{newObject()}) {
					require.NoError(t, err)
				}
			},
		},
		{
			name: "replication: two-phase put",
			write: func(t *testing.T, _ *Index, shard *Shard) {
				require.Empty(t, shard.preparePutObject(testCtx(), "req", newObject()).Errors)
				resp, ok := shard.commitReplication(testCtx(), "req").(replica.SimpleResponse)
				require.True(t, ok)
				require.Empty(t, resp.Errors)
			},
		},
		{
			name: "replication: repair through OverwriteObjects",
			write: func(t *testing.T, index *Index, shard *Shard) {
				now := time.Now().UnixMilli()
				resp, err := index.OverwriteObjects(testCtx(), shard.name, []*objects.VObject{{
					ID:                      id,
					LastUpdateTimeUnixMilli: now,
					LatestObject: &models.Object{
						Class: className, ID: id, Properties: map[string]interface{}{"title": "hello"},
						LastUpdateTimeUnix: now, CreationTimeUnix: now,
					},
					Vectors: vectorsWith("good", unindexableWriteTarget),
				}})
				require.NoError(t, err)
				for _, r := range resp {
					require.Empty(t, r.Err)
				}
			},
		},
		{
			name: "replication: change-log replay",
			write: func(t *testing.T, index *Index, shard *Shard) {
				payload, err := newObject().MarshalBinary()
				require.NoError(t, err)
				require.NoError(t, index.OverwriteObjectsFromChangeLog(testCtx(), shard.name, []ChangeLogReplayEntry{{
					ID: id, LastUpdateTimeUnixMilli: time.Now().UnixMilli(), Payload: payload,
				}}))
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			index, shard := newShard(t)
			tt.write(t, index, shard)

			requireStoredWithVector(t, shard, id, unindexableWriteTarget)
			requireIndexedInGood(t, shard, id)
			requirePropertyIndexed(t, shard, "hello")
		})
	}
}

// Merging into an object, or supplying the vector in a merge, stores the
// vector without an index and keeps everything else working.
func TestUnindexableTargetVectorName_Merge(t *testing.T) {
	const className = "PoisonedMerge"
	id := strfmt.UUID("a0000000-0000-0000-0000-000000000002")
	idBytes, err := uuid.MustParse(id.String()).MarshalBinary()
	require.NoError(t, err)

	tests := []struct {
		name   string
		stored *storobj.Object
		merge  objects.MergeDocument
	}{
		{
			name:   "carried vector, property-only merge",
			stored: newObjectWithVectors(className, id, vectorsWith("good", unindexableWriteTarget)),
			merge:  objects.MergeDocument{Class: className, ID: id, PrimitiveSchema: map[string]interface{}{"title": "merged"}},
		},
		{
			name: "carried multi-vector, property-only merge",
			stored: storobj.FromObject(&models.Object{Class: className, ID: id, Properties: map[string]interface{}{}},
				nil, vectorsWith("good"), map[string][][]float32{unindexableWriteTarget: {{0.1, 0.2, 0.3}}}),
			merge: objects.MergeDocument{Class: className, ID: id, PrimitiveSchema: map[string]interface{}{"title": "merged"}},
		},
		{
			name:   "carried vector, merge changing the good vector",
			stored: newObjectWithVectors(className, id, vectorsWith("good", unindexableWriteTarget)),
			merge: objects.MergeDocument{Class: className, ID: id, Vectors: models.Vectors{
				"good": []float32{0.3, 0.2, 0.1}, unindexableWriteTarget: []float32{0.1, 0.2, 0.3},
			}},
		},
		{
			name:   "merge supplying the vector",
			stored: newObjectWithVectors(className, id, vectorsWith("good")),
			merge: objects.MergeDocument{Class: className, ID: id, Vectors: models.Vectors{
				unindexableWriteTarget: []float32{0.3, 0.2, 0.1},
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, shard := newRepoWithStoredClass(t, storedClassWithTargetVectors(className, "good", unindexableWriteTarget))
			_, err := shard.putObjectLSM(testCtx(), tt.stored, idBytes)
			require.NoError(t, err)

			tt.merge.UpdateTime = time.Now().UnixMilli()
			require.NoError(t, shard.MergeObject(testCtx(), tt.merge))

			stored, err := shard.ObjectByID(testCtx(), id, nil, additional.Properties{})
			require.NoError(t, err)
			_, hasVector := stored.Vectors[unindexableWriteTarget]
			_, hasMultiVector := stored.MultiVectors[unindexableWriteTarget]
			require.True(t, hasVector || hasMultiVector, "a merge must not discard the vector without an index")
			if _, ok := tt.merge.Vectors["good"]; ok {
				requireIndexedInGood(t, shard, id)
			}
		})
	}
}

// The dropped-vector refusal is unchanged: a write carrying a dropped vector
// is refused before anything is stored.
func TestDroppedTargetVector_ShardWriteStillRefused(t *testing.T) {
	const className = "DroppedWrite"
	id := strfmt.UUID("a0000000-0000-0000-0000-000000000003")
	_, _, shard := newRepoWithStoredClass(t, droppedClass(className, "dropped"))

	err := shard.PutObject(testCtx(), newObjectWithVectors(className, id, vectorsWith("good", "dropped")))
	require.ErrorContains(t, err, "vector index not found for dropped")
	exists, err := shard.Exists(testCtx(), id)
	require.NoError(t, err)
	require.False(t, exists)
}

// The drop task payload decoder runs at RAFT apply time; its accepted set of
// target names must not change.
func TestDropVectorIndexPayloadDecoderTargetNames(t *testing.T) {
	for targetVector, accepted := range map[string]bool{
		"good": true, "my-vec": true, "1vec": true, "a.b": true, ".": true, strings.Repeat("a", 300): true,
		"": false, "..": false, "a..b": false, `a\b`: false, "a/b": false, "../x": false,
	} {
		t.Run(targetVector, func(t *testing.T) {
			data, err := json.Marshal(DropVectorIndexTaskPayload{Collection: "C", Targets: []string{targetVector}, OpID: "op"})
			require.NoError(t, err)
			_, err = decodeDropVectorIndexPayload(data)
			require.Equal(t, accepted, err == nil)
		})
	}
}

// A valid name near the length limit still derives some artifact names too
// long to exist (e.g. "vectors_compressed_<name>_centroids"). Removing those
// fails, which must not fail the sweep that runs on every shard load.
func TestDroppedLongTargetVectorName_SweepSucceeds(t *testing.T) {
	targetVector := strings.Repeat("a", schema.TargetVectorNameMaxLength)
	require.NoError(t, schema.ValidateTargetVectorName(targetVector))
	_, index, shard := newRepoWithStoredClass(t, storedClassWithTargetVectors("LongDrop", "good", targetVector))

	commitLog := filepath.Join(shard.path(), helpers.GetHNSWCommitLogDirName(targetVector))
	require.NoError(t, os.MkdirAll(commitLog, 0o755))

	// the sweep runs on a shard that is not loaded
	require.NoError(t, shard.Shutdown(testCtx()))
	require.NoError(t, newVectorDropIndexHelper().ensureFilesAreRemovedForDroppedVectorIndexes(
		index.path(), shard.name, droppedClass("LongDrop", targetVector)))
	require.NoDirExists(t, commitLog)
}

// isUnindexableTargetVector is consulted on the write path whenever a vector
// has no index queue.
func TestIsUnindexableTargetVectorDoesNotAllocate(t *testing.T) {
	_, index, _ := newRepoWithStoredClass(t, storedClassWithTargetVectors("AllocCheck", "good", unindexableWriteTarget))
	require.True(t, index.isUnindexableTargetVector(unindexableWriteTarget))
	require.False(t, index.isUnindexableTargetVector("good"))
	allocs := testing.AllocsPerRun(100, func() {
		_ = index.isUnindexableTargetVector(unindexableWriteTarget)
		_ = index.isUnindexableTargetVector("good")
	})
	require.Zero(t, allocs)
}

// "" names the legacy vector on the write and usage paths; a named vector
// called "" next to a legacy vector must leave it fully working.
func TestEmptyTargetVectorName_LegacyVectorKeepsItsIndex(t *testing.T) {
	const className = "PoisonedEmptyLegacy"
	id := strfmt.UUID("a0000000-0000-0000-0000-000000000005")
	legacyCfg := enthnsw.NewDefaultUserConfig()
	class := storedClassWithTargetVectors(className, "good", "")
	class.Vectorizer = "none"
	class.VectorIndexType = legacyCfg.IndexType()
	class.VectorIndexConfig = legacyCfg
	_, index, shard := newRepoWithStoredClass(t, class)
	require.False(t, index.isUnindexableTargetVector(""))

	obj := newObjectWithVectors(className, id, vectorsWith("good"))
	obj.Vector = []float32{0.1, 0.2, 0.3}
	require.NoError(t, shard.PutObject(testCtx(), obj))
	stored, err := shard.ObjectByID(testCtx(), id, nil, additional.Properties{})
	require.NoError(t, err)
	legacy, ok := shardVectorIndex(shard, "")
	require.True(t, ok)
	require.True(t, legacy.ContainsDoc(stored.DocID), "the legacy write must be indexed")
	requireIndexedInGood(t, shard, id)

	usage, err := index.usageForCollection(testCtx(), semaphore.NewWeighted(1), true, map[string]models.VectorConfig{
		"good": class.VectorConfig["good"],
		"":     {Vectorizer: class.Vectorizer, VectorIndexType: class.VectorIndexType, VectorIndexConfig: legacyCfg},
	})
	require.NoError(t, err)
	require.Len(t, usage.Shards, 1)
	var reported []string
	for _, vector := range usage.Shards[0].NamedVectors {
		reported = append(reported, vector.Name)
	}
	require.Contains(t, reported, "", "usage must still report the legacy vector")
}

// With a legacy vector, a write carrying a named vector called "" behaves as
// it always has: the legacy index takes it.
func TestEmptyTargetVectorName_WriteWithLegacyVectorUnchanged(t *testing.T) {
	const className = "PoisonedEmptyLegacyWrite"
	id := strfmt.UUID("a0000000-0000-0000-0000-000000000006")
	legacyCfg := enthnsw.NewDefaultUserConfig()
	class := storedClassWithTargetVectors(className, "good", "")
	class.Vectorizer = "none"
	class.VectorIndexType = legacyCfg.IndexType()
	class.VectorIndexConfig = legacyCfg
	_, _, shard := newRepoWithStoredClass(t, class)

	require.NoError(t, shard.PutObject(testCtx(), newObjectWithVectors(className, id, vectorsWith("good", ""))))
	stored, err := shard.ObjectByID(testCtx(), id, nil, additional.Properties{})
	require.NoError(t, err)
	legacy, ok := shardVectorIndex(shard, "")
	require.True(t, ok)
	require.True(t, legacy.ContainsDoc(stored.DocID))
}

// A vector without an index has nothing to bill. The loaded path has no index
// to enumerate for it, so the unloaded path must leave it out too.
func TestUsageForCollection_UnindexableVectorAgreesLoadedAndUnloaded(t *testing.T) {
	ctx := context.Background()
	const tenantName = "test-tenant"
	cfg := enthnsw.NewDefaultUserConfig()
	index, vectorConfigs := setupPopulatedLazyIndex(ctx, t, usageIndexParams{
		namedVectors: map[string]models.VectorConfig{
			"good":                 {VectorIndexType: cfg.IndexType(), VectorIndexConfig: cfg},
			unindexableWriteTarget: {VectorIndexType: cfg.IndexType(), VectorIndexConfig: cfg},
		},
		vectorDimensions: 8,
	})
	t.Cleanup(func() { _ = index.Shutdown(ctx) })

	_, release, err := index.GetShard(ctx, tenantName)
	require.NoError(t, err)
	loaded, err := index.usageForCollection(ctx, semaphore.NewWeighted(4), true, vectorConfigs)
	release()
	require.NoError(t, err)
	require.Len(t, loaded.Shards, 1)

	loadedShard, ok := index.shards.LoadAndDelete(tenantName)
	require.True(t, ok)
	require.NoError(t, loadedShard.Shutdown(ctx))

	unloaded, err := index.usageForCollection(ctx, semaphore.NewWeighted(4), true, vectorConfigs)
	require.NoError(t, err)
	require.Len(t, unloaded.Shards, 1)

	names := func(usage *types.ShardUsage) []string {
		var out []string
		for _, vector := range usage.NamedVectors {
			out = append(out, vector.Name)
		}
		return out
	}
	require.Contains(t, names(loaded.Shards[0]), "good")
	require.NotContains(t, names(loaded.Shards[0]), unindexableWriteTarget)
	require.ElementsMatch(t, names(loaded.Shards[0]), names(unloaded.Shards[0]))
}

// A named vector called "" has no index of its own. Without a legacy vector a
// write carrying it is stored in full and that vector is not indexed, on the
// single-put, merge and batch paths.
func TestEmptyTargetVectorName_WriteWithoutLegacyVector(t *testing.T) {
	const className = "PoisonedEmptyWrite"
	id := strfmt.UUID("a0000000-0000-0000-0000-000000000004")
	idBytes, err := uuid.MustParse(id.String()).MarshalBinary()
	require.NoError(t, err)

	t.Run("single put", func(t *testing.T) {
		_, _, shard := newRepoWithStoredClass(t, storedClassWithTargetVectors(className, "good", ""))
		require.NoError(t, shard.PutObject(testCtx(), newObjectWithVectors(className, id, vectorsWith("good", ""))))
		requireStoredWithVector(t, shard, id, "")
		requireIndexedInGood(t, shard, id)
	})

	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("batch, async indexing %v", async), func(t *testing.T) {
			_, index, shard := newRepoWithStoredClass(t, storedClassWithTargetVectors(className, "good", ""))
			index.AsyncIndexingEnabled = async
			for _, err := range shard.PutObjectBatch(testCtx(), []*storobj.Object{newObjectWithVectors(className, id, vectorsWith("good", ""))}) {
				require.NoError(t, err)
			}
			requireStoredWithVector(t, shard, id, "")
			requireIndexedInGood(t, shard, id)
		})
	}

	t.Run("merge", func(t *testing.T) {
		_, _, shard := newRepoWithStoredClass(t, storedClassWithTargetVectors(className, "good", ""))
		_, err := shard.putObjectLSM(testCtx(), newObjectWithVectors(className, id, vectorsWith("good", "")), idBytes)
		require.NoError(t, err)
		require.NoError(t, shard.MergeObject(testCtx(), objects.MergeDocument{
			Class: className, ID: id, UpdateTime: time.Now().UnixMilli(),
			Vectors: models.Vectors{"good": []float32{0.3, 0.2, 0.1}, "": []float32{0.1, 0.2, 0.3}},
		}))
		requireStoredWithVector(t, shard, id, "")
		requireIndexedInGood(t, shard, id)
	})
}

// The unindexable set follows the vector config: each config update carries
// the full config, so a name it no longer has (e.g. dropped) leaves the set.
func TestUnindexableTargetVectorSetFollowsConfig(t *testing.T) {
	class := storedClassWithTargetVectors("UnindexableSet", "good", unindexableWriteTarget)
	repo, index, _ := newRepoWithStoredClass(t, class)
	require.True(t, index.isUnindexableTargetVector(unindexableWriteTarget))

	require.NoError(t, NewMigrator(repo, repo.logger, "node1").UpdateVectorIndexConfigs(testCtx(), class.Class,
		map[string]schemaConfig.VectorIndexConfig{"good": enthnsw.NewDefaultUserConfig()}))
	require.False(t, index.isUnindexableTargetVector(unindexableWriteTarget))
}

// "." and ".." derive the legacy vector's flat metadata file name, "meta.db".
// Dropping a vector of either name must leave that file alone, and a flat or
// dynamic index, which would share it, is not built for them.
func TestDotTargetVectorName_LegacyFlatMetadataFile(t *testing.T) {
	for _, targetVector := range []string{".", ".."} {
		t.Run(targetVector+" drop", func(t *testing.T) {
			class := storedClassWithTargetVectors("DotDrop", "good", targetVector)
			_, index, shard := newRepoWithStoredClass(t, class)
			_, ok := shardVectorIndex(shard, targetVector)
			require.True(t, ok)
			metaDB := filepath.Join(shard.path(), helpers.FlatMetadataFileName(""))
			require.NoError(t, os.WriteFile(metaDB, []byte("x"), 0o600))

			require.NoError(t, shard.DropVectorIndex(testCtx(), targetVector))
			require.FileExists(t, metaDB, "live drop")

			require.NoError(t, shard.Shutdown(testCtx()))
			require.NoError(t, newVectorDropIndexHelper().ensureFilesAreRemovedForDroppedVectorIndexes(
				index.path(), shard.name, droppedClass(class.Class, targetVector)))
			require.FileExists(t, metaDB, "dropped-vector sweep")
		})

		for _, cfg := range []schemaConfig.VectorIndexConfig{entflat.NewDefaultUserConfig(), entdynamic.NewDefaultUserConfig()} {
			t.Run(targetVector+" "+cfg.IndexType()+" has no index", func(t *testing.T) {
				_, index, shard := newRepoWithStoredClass(t, storedClassWithVectorConfigs("DotFlat",
					map[string]schemaConfig.VectorIndexConfig{"good": enthnsw.NewDefaultUserConfig(), targetVector: cfg}))
				require.True(t, index.isUnindexableTargetVector(targetVector))
				_, ok := shardVectorIndex(shard, targetVector)
				require.False(t, ok)
			})
		}
	}
}
