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
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	dynamicent "github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	flatent "github.com/weaviate/weaviate/entities/vectorindex/flat"
	hfreshent "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func Benchmark_Migration(b *testing.B) {
	fmt.Printf("Running benchmark %v times\n", b.N)
	for i := 0; i < b.N; i++ {
		func() {
			r := getRandomSeed()
			dirName := b.TempDir()

			shardState := singleShardState()
			logger := logrus.New()
			schemaGetter := &fakeSchemaGetter{
				schema:     schema.Schema{Objects: &models.Schema{Classes: nil}},
				shardState: shardState,
			}
			mockSchemaReader := local.NewMockSchemaReader(b)
			mockSchemaReader.EXPECT().Shards(mock.Anything).Return(shardState.AllPhysicalShards(), nil).Maybe()
			mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
				class := &models.Class{Class: className}
				return readFunc(class, shardState)
			}).Maybe()
			mockSchemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{Classes: nil}).Maybe()
			mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
			mockSchemaReader.EXPECT().ShardFromUUID(mock.Anything, mock.Anything).RunAndReturn(
				func(_ string, uuid []byte) string { return shardState.Shard("", string(uuid)) }).Maybe()
			mockSchemaReader.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).Return(nil).Maybe()
			mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(b)
			mockReplicationFSMReader.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
			mockReplicationFSMReader.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
			mockReplicationFSMReader.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
			mockNodeSelector := cluster.NewMockNodeSelector(b)
			mockNodeSelector.EXPECT().LocalName().Return("node1").Maybe()
			mockNodeSelector.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()
			repo, err := New(logger, "node1", Config{
				RootPath:                  dirName,
				QueryMaximumResults:       1000,
				MaxImportGoroutinesFactor: 1,
				TrackVectorDimensions:     true,
			}, &FakeRemoteClient{}, mockNodeSelector, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, nil, memwatch.NewDummyMonitor(),
				mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil)
			require.Nil(b, err)
			setTestSchema(repo, schemaGetter)
			require.Nil(b, repo.WaitForStartup(testCtx()))
			defer repo.Shutdown(context.Background())

			migrator := NewMigrator(repo, logger, "node1")

			class := &models.Class{
				Class:               "Test",
				VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
				InvertedIndexConfig: invertedConfig(),
			}
			schema := schema.Schema{
				Objects: &models.Schema{
					Classes: []*models.Class{class},
				},
			}

			migrator.AddClass(context.Background(), class)

			schemaGetter.schema = schema

			repo.config.TrackVectorDimensions = false

			dim := 128
			for i := 0; i < 100; i++ {
				vec := make([]float32, dim)
				for j := range vec {
					vec[j] = r.Float32()
				}

				id := strfmt.UUID(uuid.MustParse(fmt.Sprintf("%032d", i)).String())
				obj := &models.Object{Class: "Test", ID: id}
				err := repo.PutObject(context.Background(), obj, vec, nil, nil, nil, 0)
				if err != nil {
					b.Fatal(err)
				}
			}

			fmt.Printf("Added vectors, now migrating\n")

			repo.config.TrackVectorDimensions = true
			require.NoError(b, repo.GetIndex(context.Background(), "Test").ForEachShard(func(_ string, shard ShardLike) error {
				if lazy, ok := shard.(*LazyLoadShard); ok {
					loaded, _, err := lazy.loadIfCold(context.TODO())
					if err != nil {
						return err
					}
					shard = loaded
				}
				_, err := shard.(*Shard).recalculateDimensions(context.TODO())
				return err
			}))
			fmt.Printf("Benchmark complete")
		}()
	}
}

// Rebuild dimensions at startup
func Test_Migration(t *testing.T) {
	r := getRandomSeed()
	dirName := t.TempDir()

	shardState := singleShardState()
	logger := logrus.New()
	schemaGetter := &fakeSchemaGetter{
		schema:     schema.Schema{Objects: &models.Schema{Classes: nil}},
		shardState: shardState,
	}
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(shardState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, shardState)
	}).Maybe()
	mockSchemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{Classes: nil}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
	mockSchemaReader.EXPECT().ShardFromUUID(mock.Anything, mock.Anything).RunAndReturn(
		func(_ string, uuid []byte) string { return shardState.Shard("", string(uuid)) }).Maybe()
	mockSchemaReader.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(t)
	mockReplicationFSMReader.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockNodeSelector.EXPECT().LocalName().Return("node1").Maybe()
	mockNodeSelector.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()
	repo, err := New(logger, "node1", Config{
		RootPath:                  dirName,
		QueryMaximumResults:       1000,
		MaxImportGoroutinesFactor: 1,
		TrackVectorDimensions:     true,
	}, &FakeRemoteClient{}, mockNodeSelector, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, nil, nil,
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil)
	require.Nil(t, err)
	setTestSchema(repo, schemaGetter)
	require.Nil(t, repo.WaitForStartup(testCtx()))

	migrator := NewMigrator(repo, logger, "node1")

	class := &models.Class{
		Class:               "Test",
		VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
		InvertedIndexConfig: invertedConfig(),
	}
	schema := schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{class},
		},
	}

	require.Nil(t,
		migrator.AddClass(context.Background(), class))

	schemaGetter.schema = schema

	repo.config.TrackVectorDimensions = false

	// import with dim=128
	dim := 128
	for i := 0; i < 100; i++ {
		vec := make([]float32, dim)
		for j := range vec {
			vec[j] = r.Float32()
		}

		id := strfmt.UUID(uuid.MustParse(fmt.Sprintf("%032d", i)).String())
		obj := &models.Object{Class: "Test", ID: id}
		err := repo.PutObject(context.Background(), obj, vec, nil, nil, nil, 0)
		require.Nil(t, err)
	}
	dimAfter := getDimensionsFromRepo(context.Background(), repo, "Test")
	require.Equal(t, 0, dimAfter, "dimensions should not have been calculated")

	dimBefore := getDimensionsFromRepo(context.Background(), repo, "Test")
	require.Equal(t, 0, dimBefore, "dimensions should not have been calculated")

	require.NoError(t, repo.Shutdown(context.Background()))
	repoReindex, err := New(logger, "node1", Config{
		RootPath:                  dirName,
		QueryMaximumResults:       1000,
		MaxImportGoroutinesFactor: 1,
		TrackVectorDimensions:     true,
		ReindexVectorDimensions:   true,
		EnableLazyLoadShards:      boolPtr(false),
	}, &FakeRemoteClient{}, mockNodeSelector, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, nil, nil,
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil)
	require.Nil(t, err)
	setTestSchema(repoReindex, schemaGetter)
	require.Nil(t, repoReindex.WaitForStartup(testCtx()))
	dimAfterRecalculation := getDimensionsFromRepo(context.Background(), repoReindex, "Test")
	require.Equal(t, 12800, dimAfterRecalculation, "dimensions should be counted now")
	require.NoError(t, NewMigrator(repoReindex, logger, "node1").ReportVectorDimensionsReindex(testCtx()))

	// shut down and test calculation from unloaded shard with new repo
	require.NoError(t, repoReindex.Shutdown(context.Background()))
	repoNew, err := New(logger, "node1", Config{
		RootPath:                  dirName,
		QueryMaximumResults:       1000,
		MaxImportGoroutinesFactor: 1,
		TrackVectorDimensions:     true,
		EnableLazyLoadShards:      boolPtr(true),
	}, &FakeRemoteClient{}, mockNodeSelector, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, nil, nil,
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil)
	require.Nil(t, err)
	defer repoNew.Shutdown(context.Background())
	setTestSchema(repoNew, schemaGetter)

	require.Nil(t, repoNew.WaitForStartup(testCtx()))

	dimUnloadedAfter := getDimensionsFromRepo(context.Background(), repoNew, "Test")
	require.Equal(t, 12800, dimUnloadedAfter, "dimensions should be counted now")
}

func Test_DimensionTracking(t *testing.T) {
	r := getRandomSeed()
	dirName := t.TempDir()

	shardState := singleShardState()
	logger := logrus.New()
	schemaGetter := &fakeSchemaGetter{
		schema:     schema.Schema{Objects: &models.Schema{Classes: nil}},
		shardState: shardState,
	}
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(shardState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, shardState)
	}).Maybe()
	mockSchemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{Classes: nil}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
	mockSchemaReader.EXPECT().ShardFromUUID(mock.Anything, mock.Anything).RunAndReturn(
		func(_ string, uuid []byte) string { return shardState.Shard("", string(uuid)) }).Maybe()
	mockSchemaReader.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(t)
	mockReplicationFSMReader.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockNodeSelector.EXPECT().LocalName().Return("node1").Maybe()
	mockNodeSelector.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()
	repo, err := New(logger, "node1", Config{
		RootPath:                  dirName,
		QueryMaximumResults:       10000,
		MaxImportGoroutinesFactor: 1,
		TrackVectorDimensions:     true,
	}, &FakeRemoteClient{}, mockNodeSelector, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, monitoring.GetMetrics(), memwatch.NewDummyMonitor(),
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil)
	require.Nil(t, err)
	setTestSchema(repo, schemaGetter)
	require.Nil(t, repo.WaitForStartup(testCtx()))
	defer repo.Shutdown(context.Background())

	migrator := NewMigrator(repo, logger, "node1")

	t.Run("set schema", func(t *testing.T) {
		class := &models.Class{
			Class:               "Test",
			VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
			InvertedIndexConfig: invertedConfig(),
		}
		schema := schema.Schema{
			Objects: &models.Schema{
				Classes: []*models.Class{class},
			},
		}

		require.Nil(t, migrator.AddClass(context.Background(), class))

		schemaGetter.schema = schema
	})

	t.Run("import objects with d=128", func(t *testing.T) {
		dim := 128
		for i := 0; i < 100; i++ {
			vec := make([]float32, dim)
			for j := range vec {
				vec[j] = r.Float32()
			}

			id := strfmt.UUID(uuid.MustParse(fmt.Sprintf("%032d", i)).String())
			obj := &models.Object{Class: "Test", ID: id}
			err := repo.PutObject(context.Background(), obj, vec, nil, nil, nil, 0)
			require.Nil(t, err)
		}
		dimAfter := getDimensionsFromRepo(context.Background(), repo, "Test")
		require.Equal(t, 12800, dimAfter, "dimensions should not have changed")
		quantDimAfter := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 64)
		require.Equal(t, 6400, quantDimAfter, "quantized dimensions should not have changed")
	})

	t.Run("import objects with d=0", func(t *testing.T) {
		dimBefore := getDimensionsFromRepo(context.Background(), repo, "Test")
		quantDimBefore := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 64)
		for i := 100; i < 200; i++ {
			id := strfmt.UUID(uuid.MustParse(fmt.Sprintf("%032d", i)).String())
			obj := &models.Object{Class: "Test", ID: id}
			err := repo.PutObject(context.Background(), obj, nil, nil, nil, nil, 0)
			require.Nil(t, err)
		}
		dimAfter := getDimensionsFromRepo(context.Background(), repo, "Test")
		require.Equal(t, dimBefore, dimAfter, "dimensions should not have changed")
		quantDimAfter := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 64)
		require.Equal(t, quantDimBefore, quantDimAfter, "quantized dimensions should not have changed")
	})

	t.Run("verify dimensions after initial import", func(t *testing.T) {
		idx := repo.GetIndex(context.Background(), "Test")
		idx.ForEachShard(func(name string, shard ShardLike) error {
			dim, err := shard.Dimensions(context.Background(), "")
			assert.NoError(t, err)
			assert.Equal(t, 12800, dim)
			qdim, err := shard.QuantizedDimensions(context.Background(), "", 64)
			assert.NoError(t, err)
			assert.Equal(t, 6400, qdim)
			return nil
		})
	})

	t.Run("delete 10 objects with d=128", func(t *testing.T) {
		dimBefore := getDimensionsFromRepo(context.Background(), repo, "Test")
		quantDimBefore := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 64)
		for i := 0; i < 10; i++ {
			id := strfmt.UUID(uuid.MustParse(fmt.Sprintf("%032d", i)).String())
			err := repo.DeleteObject(context.Background(), "Test", id, time.Now(), nil, "", 0)
			require.Nil(t, err)
		}
		dimAfter := getDimensionsFromRepo(context.Background(), repo, "Test")
		require.Equal(t, dimBefore, dimAfter+10*128, "dimensions should have decreased")
		quantDimAfter := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 64)
		require.Equal(t, quantDimBefore, quantDimAfter+10*64, "dimensions should have decreased")
	})

	t.Run("verify dimensions after delete", func(t *testing.T) {
		idx := repo.GetIndex(context.Background(), "Test")
		idx.ForEachShard(func(name string, shard ShardLike) error {
			dim, err := shard.Dimensions(context.Background(), "")
			assert.NoError(t, err)
			assert.Equal(t, 11520, dim)
			qdim, err := shard.QuantizedDimensions(context.Background(), "", 64)
			assert.NoError(t, err)
			assert.Equal(t, 5760, qdim)
			return nil
		})
	})

	t.Run("update some of the d=128 objects with a new vector", func(t *testing.T) {
		dimBefore := getDimensionsFromRepo(context.Background(), repo, "Test")
		quantDimBefore := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 64)
		dim := 128
		for i := 0; i < 50; i++ {
			vec := make([]float32, dim)
			for j := range vec {
				vec[j] = rand.Float32()
			}

			id := strfmt.UUID(uuid.MustParse(fmt.Sprintf("%032d", i)).String())
			obj := &models.Object{Class: "Test", ID: id}
			// Put is idempotent, but since the IDs exist now, this is an update
			// under the hood and a "reinstert" for the already deleted ones
			err := repo.PutObject(context.Background(), obj, vec, nil, nil, nil, 0)
			require.Nil(t, err)
		}
		dimAfter := getDimensionsFromRepo(context.Background(), repo, "Test")
		quantDimAfter := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 64)
		require.Equal(t, dimBefore+10*128, dimAfter, "dimensions should have been restored")
		require.Equal(t, quantDimBefore+10*64, quantDimAfter, "dimensions should have been restored")
	})

	t.Run("update some of the d=128 objects with a nil vector", func(t *testing.T) {
		dimBefore := getDimensionsFromRepo(context.Background(), repo, "Test")
		quantDimBefore := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 32)
		for i := 50; i < 100; i++ {
			id := strfmt.UUID(uuid.MustParse(fmt.Sprintf("%032d", i)).String())
			obj := &models.Object{Class: "Test", ID: id}
			// Put is idempotent, but since the IDs exist now, this is an update
			// under the hood and a "reinsert" for the already deleted ones
			err := repo.PutObject(context.Background(), obj, nil, nil, nil, nil, 0)
			require.Nil(t, err)
		}
		dimAfter := getDimensionsFromRepo(context.Background(), repo, "Test")
		quantDimAfter := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 32)
		require.Equal(t, dimBefore, dimAfter+50*128, "dimensions should decrease")
		require.Equal(t, quantDimBefore, quantDimAfter+50*32, "dimensions should decrease")
	})

	t.Run("verify dimensions after first set of updates", func(t *testing.T) {
		idx := repo.GetIndex(context.Background(), "Test")
		idx.ForEachShard(func(name string, shard ShardLike) error {
			dim, err := shard.Dimensions(context.Background(), "")
			assert.NoError(t, err)
			assert.Equal(t, 6400, dim)
			qdim, err := shard.QuantizedDimensions(context.Background(), "", 64)
			assert.NoError(t, err)
			assert.Equal(t, 3200, qdim)
			qdim, err = shard.QuantizedDimensions(context.Background(), "", 32)
			assert.NoError(t, err)
			assert.Equal(t, 1600, qdim)
			qdim, err = shard.QuantizedDimensions(context.Background(), "", 0)
			assert.NoError(t, err)
			assert.Equal(t, 3200, qdim)
			return nil
		})
	})

	t.Run("update some of the origin nil vector objects with a d=128 vector", func(t *testing.T) {
		dimBefore := getDimensionsFromRepo(context.Background(), repo, "Test")
		quantDimBefore := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 64)
		dim := 128
		for i := 100; i < 150; i++ {
			vec := make([]float32, dim)
			for j := range vec {
				vec[j] = rand.Float32()
			}

			id := strfmt.UUID(uuid.MustParse(fmt.Sprintf("%032d", i)).String())
			obj := &models.Object{Class: "Test", ID: id}
			// Put is idempotent, but since the IDs exist now, this is an update
			// under the hood and a "reinsert" for the already deleted ones
			err := repo.PutObject(context.Background(), obj, vec, nil, nil, nil, 0)
			require.Nil(t, err)
		}
		dimAfter := getDimensionsFromRepo(context.Background(), repo, "Test")
		quantDimAfter := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 64)
		require.Equal(t, dimBefore+50*128, dimAfter, "dimensions should increase")
		require.Equal(t, quantDimBefore+50*64, quantDimAfter, "dimensions should increase")
	})

	t.Run("update some of the nil objects with another nil vector", func(t *testing.T) {
		dimBefore := getDimensionsFromRepo(context.Background(), repo, "Test")
		quantDimBefore := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 64)
		for i := 150; i < 200; i++ {
			id := strfmt.UUID(uuid.MustParse(fmt.Sprintf("%032d", i)).String())
			obj := &models.Object{Class: "Test", ID: id}
			// Put is idempotent, but since the IDs exist now, this is an update
			// under the hood and a "reinstert" for the already deleted ones
			err := repo.PutObject(context.Background(), obj, nil, nil, nil, nil, 0)
			require.Nil(t, err)
		}
		dimAfter := getDimensionsFromRepo(context.Background(), repo, "Test")
		quantDimAfter := GetQuantizedDimensionsFromRepo(context.Background(), repo, "Test", 64)
		require.Equal(t, dimBefore, dimAfter, "dimensions should not have changed")
		require.Equal(t, quantDimBefore, quantDimAfter, "dimensions should not have changed")
	})

	t.Run("verify dimensions after more updates", func(t *testing.T) {
		idx := repo.GetIndex(context.Background(), "Test")
		idx.ForEachShard(func(name string, shard ShardLike) error {
			dim, err := shard.Dimensions(context.Background(), "")
			assert.NoError(t, err)
			assert.Equal(t, 12800, dim)
			qdim, err := shard.QuantizedDimensions(context.Background(), "", 64)
			assert.NoError(t, err)
			assert.Equal(t, 6400, qdim)
			qdim, err = shard.QuantizedDimensions(context.Background(), "", 32)
			assert.NoError(t, err)
			assert.Equal(t, 3200, qdim)
			// segments = 0, will use 128/2 = 64 segments and so value should be 6400
			qdim, err = shard.QuantizedDimensions(context.Background(), "", 0)
			assert.NoError(t, err)
			assert.Equal(t, 6400, qdim)
			return nil
		})
	})
}

func Test_DisableDimensionTracking(t *testing.T) {
	r := getRandomSeed()
	dirName := t.TempDir()

	metricsCopy := *monitoring.GetMetrics()
	metricsCopy.Registerer = monitoring.NoopRegisterer

	shardState := singleShardState()
	logger := logrus.New()
	schemaGetter := &fakeSchemaGetter{
		schema:     schema.Schema{Objects: &models.Schema{Classes: nil}},
		shardState: shardState,
	}
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(shardState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, shardState)
	}).Maybe()
	mockSchemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{Classes: nil}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
	mockSchemaReader.EXPECT().ShardFromUUID(mock.Anything, mock.Anything).RunAndReturn(
		func(_ string, uuid []byte) string { return shardState.Shard("", string(uuid)) }).Maybe()
	mockSchemaReader.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(t)
	mockReplicationFSMReader.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockNodeSelector.EXPECT().LocalName().Return("node1").Maybe()
	mockNodeSelector.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()
	db, err := New(logger, "node1", Config{
		RootPath:                  dirName,
		QueryMaximumResults:       10000,
		MaxImportGoroutinesFactor: 1,
		TrackVectorDimensions:     true,
		DisableDimensionMetrics:   runtime.NewDynamicValue(true),
	}, &FakeRemoteClient{}, &FakeNodeResolver{}, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, &metricsCopy, memwatch.NewDummyMonitor(),
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil)
	require.Nil(t, err)
	setTestSchema(db, schemaGetter)
	require.Nil(t, db.WaitForStartup(testCtx()))
	defer db.Shutdown(context.Background())

	migrator := NewMigrator(db, logger, "node1")

	t.Run("set schema", func(t *testing.T) {
		class := &models.Class{
			Class:               "Test",
			VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
			InvertedIndexConfig: invertedConfig(),
		}
		schema := schema.Schema{
			Objects: &models.Schema{
				Classes: []*models.Class{class},
			},
		}

		require.Nil(t, migrator.AddClass(context.Background(), class))

		schemaGetter.schema = schema
	})

	t.Run("import objects with d=128", func(t *testing.T) {
		dim := 128
		for i := 0; i < 100; i++ {
			vec := make([]float32, dim)
			for j := range vec {
				vec[j] = r.Float32()
			}

			id := strfmt.UUID(uuid.MustParse(fmt.Sprintf("%032d", i)).String())
			obj := &models.Object{Class: "Test", ID: id}
			err := db.PutObject(context.Background(), obj, vec, nil, nil, nil, 0)
			require.Nil(t, err)
		}
		dimAfter := getDimensionsFromRepo(context.Background(), db, "Test")
		require.Equal(t, 12800, dimAfter, "dimensions are still tracked, expect 100*128 dims")
		quantDimAfter := GetQuantizedDimensionsFromRepo(context.Background(), db, "Test", 64)
		require.Equal(t, 6400, quantDimAfter, "quantized dimensions are still tracked, expect 100*64 dims")
	})

	publishVectorMetricsFromDB(t, db)
	shardName := getSingleShardNameFromRepo(db, "Test")
	t.Run("observe that dimension tracking metrics are not updated", func(t *testing.T) {
		metric, err := db.promMetrics.VectorDimensionsSum.GetMetricWithLabelValues("Test", shardName, "")
		require.NoError(t, err)
		assert.Equal(t, 0.0, testutil.ToFloat64(metric), "dimensions should not be reported, expect 0")
	})
}

func TestTotalDimensionTrackingMetrics(t *testing.T) {
	const (
		objectCount         = 100
		multiVecCard        = 3
		dimensionsPerVector = 64
	)

	for _, tt := range []struct {
		name              string
		vectorConfig      func() enthnsw.UserConfig
		namedVectorConfig func() enthnsw.UserConfig
		multiVectorConfig func() enthnsw.UserConfig
		// multiVecCardFn gives object i's token count; nil keeps the fixed multiVecCard
		multiVecCardFn func(i int) int

		expectDimensions float64
		expectSegments   float64
	}{
		{
			name:         "legacy",
			vectorConfig: func() enthnsw.UserConfig { return enthnsw.NewDefaultUserConfig() },

			expectDimensions: dimensionsPerVector * objectCount,
		},
		{
			name:              "named",
			namedVectorConfig: func() enthnsw.UserConfig { return enthnsw.NewDefaultUserConfig() },

			expectDimensions: dimensionsPerVector * objectCount,
		},
		{
			name:              "multi",
			multiVectorConfig: func() enthnsw.UserConfig { return enthnsw.NewDefaultUserConfig() },

			expectDimensions: multiVecCard * dimensionsPerVector * objectCount,
		},
		{
			name:              "mixed",
			vectorConfig:      func() enthnsw.UserConfig { return enthnsw.NewDefaultUserConfig() },
			namedVectorConfig: func() enthnsw.UserConfig { return enthnsw.NewDefaultUserConfig() },

			expectDimensions: 2 * dimensionsPerVector * objectCount,
		},
		{
			name: "named_with_bq",
			namedVectorConfig: func() enthnsw.UserConfig {
				cfg := enthnsw.NewDefaultUserConfig()
				cfg.BQ.Enabled = true
				return cfg
			},

			expectSegments: (dimensionsPerVector / 8) * objectCount,
		},
		{
			name: "named_with_pq",
			namedVectorConfig: func() enthnsw.UserConfig {
				cfg := enthnsw.NewDefaultUserConfig()
				cfg.PQ.Enabled = true
				cfg.PQ.Segments = 16 // segments should be a divisor of dimensions
				return cfg
			},

			expectSegments: 16 * objectCount,
		},
		{
			name: "named_with_pq_zero_segments",
			namedVectorConfig: func() enthnsw.UserConfig {
				cfg := enthnsw.NewDefaultUserConfig()
				cfg.PQ.Enabled = true
				return cfg
			},
			expectSegments: (dimensionsPerVector / 2) * objectCount,
		},
		{
			name: "multi_and_bq_named",
			namedVectorConfig: func() enthnsw.UserConfig {
				cfg := enthnsw.NewDefaultUserConfig()
				cfg.BQ.Enabled = true
				return cfg
			},
			multiVectorConfig: func() enthnsw.UserConfig { return enthnsw.NewDefaultUserConfig() },
			expectDimensions:  multiVecCard * dimensionsPerVector * objectCount,
			expectSegments:    (dimensionsPerVector / 8) * objectCount,
		},
		{
			name: "named_with_rq_8bit",
			namedVectorConfig: func() enthnsw.UserConfig {
				cfg := enthnsw.NewDefaultUserConfig()
				cfg.RQ.Enabled = true
				cfg.RQ.Bits = 8
				return cfg
			},

			expectDimensions: dimensionsPerVector * objectCount,
		},
		{
			name: "named_with_rq_4bit",
			namedVectorConfig: func() enthnsw.UserConfig {
				cfg := enthnsw.NewDefaultUserConfig()
				cfg.RQ.Enabled = true
				cfg.RQ.Bits = 4
				return cfg
			},
			expectSegments: (dimensionsPerVector / 2) * objectCount,
		},
		{
			name: "named_with_rq_1bit",
			namedVectorConfig: func() enthnsw.UserConfig {
				cfg := enthnsw.NewDefaultUserConfig()
				cfg.RQ.Enabled = true
				cfg.RQ.Bits = 1
				return cfg
			},
			expectSegments: (dimensionsPerVector / 8) * objectCount,
		},
		{
			// differing token counts spread the objects over several dimensions rows
			name:              "multi_varying_tokens",
			multiVectorConfig: func() enthnsw.UserConfig { return enthnsw.NewDefaultUserConfig() },
			multiVecCardFn:    func(i int) int { return 1 + i%4 },

			// 100 objects hold 25 * (1+2+3+4) = 250 token vectors
			expectDimensions: 250 * dimensionsPerVector,
		},
		{
			// MUVERA does not change the stored vectors
			name: "multi_muvera_varying_tokens",
			multiVectorConfig: func() enthnsw.UserConfig {
				cfg := enthnsw.NewDefaultUserConfig()
				cfg.Multivector.MuveraConfig = enthnsw.MuveraConfig{
					Enabled: true, KSim: 1, Repetitions: 2, DProjections: 5,
				}
				return cfg
			},
			multiVecCardFn: func(i int) int { return 1 + i%4 },

			expectDimensions: 250 * dimensionsPerVector,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				class = &models.Class{
					Class:               tt.name,
					InvertedIndexConfig: invertedConfig(),
					VectorConfig:        map[string]models.VectorConfig{},
				}

				namedVectorName = "namedVector"
				multiVectorName = "multiVector"

				legacyVec []float32
				namedVecs map[string][]float32
				multiVecs map[string][][]float32
			)

			if tt.vectorConfig != nil {
				class.VectorIndexConfig = tt.vectorConfig()
				legacyVec = randVector(dimensionsPerVector)
			}

			if tt.namedVectorConfig != nil {
				class.VectorConfig[namedVectorName] = models.VectorConfig{
					VectorIndexConfig: tt.namedVectorConfig(),
				}
				namedVecs = map[string][]float32{
					namedVectorName: randVector(dimensionsPerVector),
				}
			}

			if tt.multiVectorConfig != nil {
				config := tt.multiVectorConfig()
				config.Multivector.Enabled = true
				class.VectorConfig[multiVectorName] = models.VectorConfig{
					VectorIndexConfig: config,
				}

				multiVecs = map[string][][]float32{}
				for range multiVecCard {
					multiVecs[multiVectorName] = append(multiVecs[multiVectorName], randVector(dimensionsPerVector))
				}
			}

			var (
				db        = createTestDatabaseWithClass(t, monitoring.GetMetrics(), class)
				shardName = getSingleShardNameFromRepo(db, class.Class)

				insertData = func() {
					for i := range objectCount {
						obj := &models.Object{
							Class: tt.name,
							ID:    intToUUID(i),
						}
						objMultiVecs := multiVecs
						if tt.multiVecCardFn != nil {
							objMultiVecs = map[string][][]float32{}
							for range tt.multiVecCardFn(i) {
								objMultiVecs[multiVectorName] = append(objMultiVecs[multiVectorName],
									randVector(dimensionsPerVector))
							}
						}
						err := db.PutObject(context.Background(), obj, legacyVec, namedVecs, objMultiVecs, nil, 0)
						require.Nil(t, err)
					}
					publishVectorMetricsFromDB(t, db)
				}

				removeData = func() {
					for i := range objectCount {
						err := db.DeleteObject(context.Background(), class.Class, intToUUID(i), time.Now(), nil, "", 0)
						require.NoError(t, err)
					}
					publishVectorMetricsFromDB(t, db)
				}

				assertTotalMetrics = func(expectDims, expectSegs float64) {
					metrics := monitoring.GetMetrics()
					metric, err := metrics.VectorDimensionsSum.GetMetricWithLabelValues(class.Class, shardName, "")
					require.NoError(t, err)
					require.Equal(t, expectDims, testutil.ToFloat64(metric))

					metric, err = metrics.VectorSegmentsSum.GetMetricWithLabelValues(class.Class, shardName, "")
					require.NoError(t, err)
					require.Equal(t, expectSegs, testutil.ToFloat64(metric))
				}
			)

			insertData()
			assertTotalMetrics(tt.expectDimensions, tt.expectSegments)
			removeData()
			assertTotalMetrics(0, 0)
			insertData()
			assertTotalMetrics(tt.expectDimensions, tt.expectSegments)
			err := db.GetIndex(context.Background(), schema.ClassName(class.Class)).drop()
			require.NoError(t, err)
			require.NoError(t, db.DeleteIndex(schema.ClassName(class.Class)))
			assertTotalMetrics(0, 0)
		})
	}
}

func intToUUID(i int) strfmt.UUID {
	return strfmt.UUID(uuid.MustParse(fmt.Sprintf("%032d", i)).String())
}

func TestGetDimensionCategory(t *testing.T) {
	tests := []struct {
		name             string
		config           schemaConfig.VectorIndexConfig
		expectedCategory DimensionCategory
		expectedSegments int
		expectedBits     int16
		upgradedDynamic  bool
	}{
		// HNSW Tests
		{
			name: "HNSW default (no compression)",
			config: enthnsw.UserConfig{
				PQ: enthnsw.PQConfig{Enabled: false},
				BQ: enthnsw.BQConfig{Enabled: false},
				SQ: enthnsw.SQConfig{Enabled: false},
				RQ: enthnsw.RQConfig{Enabled: false},
			},
			expectedCategory: DimensionCategoryStandard,
			expectedSegments: 0,
			expectedBits:     0,
		},
		{
			name: "HNSW with PQ enabled",
			config: enthnsw.UserConfig{
				PQ: enthnsw.PQConfig{Enabled: true, Segments: 16},
				BQ: enthnsw.BQConfig{Enabled: false},
				SQ: enthnsw.SQConfig{Enabled: false},
				RQ: enthnsw.RQConfig{Enabled: false},
			},
			expectedCategory: DimensionCategoryPQ,
			expectedSegments: 16,
			expectedBits:     0,
		},
		{
			name: "HNSW with PQ enabled (zero segments)",
			config: enthnsw.UserConfig{
				PQ: enthnsw.PQConfig{Enabled: true, Segments: 0},
				BQ: enthnsw.BQConfig{Enabled: false},
				SQ: enthnsw.SQConfig{Enabled: false},
				RQ: enthnsw.RQConfig{Enabled: false},
			},
			expectedCategory: DimensionCategoryPQ,
			expectedSegments: 0,
			expectedBits:     0,
		},
		{
			name: "HNSW with BQ enabled",
			config: enthnsw.UserConfig{
				PQ: enthnsw.PQConfig{Enabled: false},
				BQ: enthnsw.BQConfig{Enabled: true},
				SQ: enthnsw.SQConfig{Enabled: false},
				RQ: enthnsw.RQConfig{Enabled: false},
			},
			expectedCategory: DimensionCategoryBQ,
			expectedSegments: 0,
			expectedBits:     0,
		},
		{
			name: "HNSW with SQ enabled",
			config: enthnsw.UserConfig{
				PQ: enthnsw.PQConfig{Enabled: false},
				BQ: enthnsw.BQConfig{Enabled: false},
				SQ: enthnsw.SQConfig{Enabled: true},
				RQ: enthnsw.RQConfig{Enabled: false},
			},
			expectedCategory: DimensionCategorySQ,
			expectedSegments: 0,
			expectedBits:     0,
		},
		{
			name: "HNSW with RQ-1 enabled",
			config: enthnsw.UserConfig{
				PQ: enthnsw.PQConfig{Enabled: false},
				BQ: enthnsw.BQConfig{Enabled: false},
				SQ: enthnsw.SQConfig{Enabled: false},
				RQ: enthnsw.RQConfig{Enabled: true, Bits: 1},
			},
			expectedCategory: DimensionCategoryRQ,
			expectedSegments: 0,
			expectedBits:     1,
		},
		{
			name: "HNSW with RQ-4 enabled",
			config: enthnsw.UserConfig{
				PQ: enthnsw.PQConfig{Enabled: false},
				BQ: enthnsw.BQConfig{Enabled: false},
				SQ: enthnsw.SQConfig{Enabled: false},
				RQ: enthnsw.RQConfig{Enabled: true, Bits: 4},
			},
			expectedCategory: DimensionCategoryRQ,
			expectedSegments: 0,
			expectedBits:     4,
		},
		{
			name: "HNSW with RQ-8 enabled",
			config: enthnsw.UserConfig{
				PQ: enthnsw.PQConfig{Enabled: false},
				BQ: enthnsw.BQConfig{Enabled: false},
				SQ: enthnsw.SQConfig{Enabled: false},
				RQ: enthnsw.RQConfig{Enabled: true, Bits: 8},
			},
			expectedCategory: DimensionCategoryRQ,
			expectedSegments: 0,
			expectedBits:     8,
		},
		{
			name: "HNSW with multiple compression methods (PQ takes priority)",
			config: enthnsw.UserConfig{
				PQ: enthnsw.PQConfig{Enabled: true, Segments: 8},
				BQ: enthnsw.BQConfig{Enabled: true},
				SQ: enthnsw.SQConfig{Enabled: true},
				RQ: enthnsw.RQConfig{Enabled: true},
			},
			expectedCategory: DimensionCategoryPQ,
			expectedSegments: 8,
			expectedBits:     0,
		},

		// Flat Tests
		{
			name: "Flat default (no compression)",
			config: flatent.UserConfig{
				BQ: flatent.CompressionUserConfig{Enabled: false},
			},
			expectedCategory: DimensionCategoryStandard,
			expectedSegments: 0,
			expectedBits:     0,
		},
		{
			name: "Flat with BQ enabled",
			config: flatent.UserConfig{
				BQ: flatent.CompressionUserConfig{Enabled: true},
			},
			expectedCategory: DimensionCategoryBQ,
			expectedSegments: 0,
			expectedBits:     0,
		},

		// Dynamic Tests
		{
			name: "Dynamic default (no compression)",
			config: dynamicent.UserConfig{
				HnswUC: enthnsw.UserConfig{
					PQ: enthnsw.PQConfig{Enabled: false},
					BQ: enthnsw.BQConfig{Enabled: false},
					SQ: enthnsw.SQConfig{Enabled: false},
					RQ: enthnsw.RQConfig{Enabled: false},
				},
				FlatUC: flatent.UserConfig{
					BQ: flatent.CompressionUserConfig{Enabled: false},
				},
			},
			expectedCategory: DimensionCategoryStandard,
			expectedSegments: 0,
			expectedBits:     0,
		},
		{
			name: "upgraded Dynamic with HNSW PQ enabled",
			config: dynamicent.UserConfig{
				HnswUC: enthnsw.UserConfig{
					PQ: enthnsw.PQConfig{Enabled: true, Segments: 12},
					BQ: enthnsw.BQConfig{Enabled: false},
					SQ: enthnsw.SQConfig{Enabled: false},
					RQ: enthnsw.RQConfig{Enabled: false},
				},
				FlatUC: flatent.UserConfig{
					BQ: flatent.CompressionUserConfig{Enabled: true},
				},
			},
			expectedCategory: DimensionCategoryPQ,
			expectedSegments: 12,
			upgradedDynamic:  true,
			expectedBits:     0,
		},
		{
			name: "upgraded Dynamic with HNSW RQ enabled",
			config: dynamicent.UserConfig{
				HnswUC: enthnsw.UserConfig{
					PQ: enthnsw.PQConfig{Enabled: false},
					BQ: enthnsw.BQConfig{Enabled: false},
					SQ: enthnsw.SQConfig{Enabled: false},
					RQ: enthnsw.RQConfig{Enabled: true, Bits: 8},
				},
				FlatUC: flatent.UserConfig{
					BQ: flatent.CompressionUserConfig{Enabled: true},
				},
			},
			expectedCategory: DimensionCategoryRQ,
			expectedSegments: 0,
			upgradedDynamic:  true,
			expectedBits:     8,
		},
		{
			name: "Dynamic with HNSW BQ enabled",
			config: dynamicent.UserConfig{
				HnswUC: enthnsw.UserConfig{
					PQ: enthnsw.PQConfig{Enabled: false},
					BQ: enthnsw.BQConfig{Enabled: true},
					SQ: enthnsw.SQConfig{Enabled: false},
					RQ: enthnsw.RQConfig{Enabled: false},
				},
				FlatUC: flatent.UserConfig{
					BQ: flatent.CompressionUserConfig{Enabled: true},
				},
			},
			upgradedDynamic:  true,
			expectedCategory: DimensionCategoryBQ,
			expectedSegments: 0,
			expectedBits:     0,
		},
		{
			name: "not-upgraded Dynamic with HNSW RQ, Flat BQ enabled",
			config: dynamicent.UserConfig{
				HnswUC: enthnsw.UserConfig{
					PQ: enthnsw.PQConfig{Enabled: false},
					BQ: enthnsw.BQConfig{Enabled: false},
					SQ: enthnsw.SQConfig{Enabled: false},
					RQ: enthnsw.RQConfig{Enabled: true},
				},
				FlatUC: flatent.UserConfig{
					BQ: flatent.CompressionUserConfig{Enabled: true},
				},
			},
			expectedCategory: DimensionCategoryBQ,
			expectedSegments: 0,
			expectedBits:     0,
		},
		{
			name: "Dynamic with HNSW standard, Flat standard (falls back to Flat standard)",
			config: dynamicent.UserConfig{
				HnswUC: enthnsw.UserConfig{
					PQ: enthnsw.PQConfig{Enabled: false},
					BQ: enthnsw.BQConfig{Enabled: false},
					SQ: enthnsw.SQConfig{Enabled: false},
					RQ: enthnsw.RQConfig{Enabled: false},
				},
				FlatUC: flatent.UserConfig{
					BQ: flatent.CompressionUserConfig{Enabled: false},
				},
			},
			expectedCategory: DimensionCategoryStandard,
			expectedSegments: 0,
			expectedBits:     0,
		},

		// Hfresh Tests
		{
			name:             "Hfresh returns auto category",
			config:           hfreshent.UserConfig{},
			expectedCategory: DimensionCategoryAuto,
			expectedSegments: 0,
			expectedBits:     0,
		},

		// Edge Cases
		{
			name: "Unknown config type (default case)",
			config: struct {
				schemaConfig.VectorIndexConfig
			}{},
			expectedCategory: DimensionCategoryStandard,
			expectedSegments: 0,
			expectedBits:     0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dimInfo := GetDimensionCategory(tt.config, tt.upgradedDynamic)

			assert.Equal(t, tt.expectedCategory, dimInfo.category,
				"Expected category %v, got %v", tt.expectedCategory, dimInfo.category)
			assert.Equal(t, tt.expectedSegments, dimInfo.segments,
				"Expected segments %d, got %d", tt.expectedSegments, dimInfo.segments)
			assert.Equal(t, tt.expectedBits, dimInfo.bits,
				"Expected bits %d, got %d", tt.expectedBits, dimInfo.bits)

			// Verify that the category string representation is correct
			expectedString := tt.expectedCategory.String()
			assert.NotEmpty(t, expectedString, "Category string should not be empty")

			// Verify specific string representations
			switch tt.expectedCategory {
			case DimensionCategoryStandard:
				assert.Equal(t, "standard", expectedString)
			case DimensionCategoryPQ:
				assert.Equal(t, "pq", expectedString)
			case DimensionCategoryBQ:
				assert.Equal(t, "bq", expectedString)
			case DimensionCategorySQ:
				assert.Equal(t, "sq", expectedString)
			case DimensionCategoryRQ:
				assert.Equal(t, "rq", expectedString)
			case DimensionCategoryAuto:
				assert.Equal(t, "auto", expectedString)
			}
		})
	}
}

// activeNamespaces is a namespace lookup reporting the named namespaces as
// Active. An unqualified class never reaches this lookup: stateForShardDecision
// returns early for an empty namespace, so the zero value stands in for a
// cluster with namespaces off.
type activeNamespaces []string

func (a activeNamespaces) GetNamespace(name string) (cmd.Namespace, bool) {
	for _, known := range a {
		if known == name {
			return cmd.Namespace{
				Name:      name,
				HomeNodes: []string{"node1"},
				State:     cmd.NamespaceStateActive,
			}, true
		}
	}
	return cmd.Namespace{}, false
}

func TestDimensionTrackingWithGrouping(t *testing.T) {
	const (
		nClasses          = 2
		shardsPerClass    = 1 // createTestDatabaseWithClass does not support multi-tenancy
		objectCount       = 5
		dimPerVector      = 64
		expectDimPerShard = objectCount * dimPerVector
		expectTotalDim    = nClasses * shardsPerClass * expectDimPerShard
	)

	testCases := []struct {
		name            string
		groupingEnabled bool
		// classNamespace qualifies every class as "<ns>:<class>", the shape a
		// namespaced cluster stores.
		classNamespace     string
		expectedLabels     []string // class-shard-namespace label triples
		expectedDimensions []int    // expectedDimensions for a label triple
	}{
		{
			name:            "with_grouping_enabled",
			groupingEnabled: true,
			// Without namespaces every index sits in the empty one, so grouping
			// still publishes the single series it always did.
			expectedLabels:     []string{"n/a", "n/a", ""},
			expectedDimensions: []int{expectTotalDim},
		},
		{
			name:            "with_grouping_disabled",
			groupingEnabled: false,
			// Will be set dynamically
			expectedLabels:     nil,
			expectedDimensions: nil,
		},
		{
			name:               "namespaced_class_with_grouping_disabled",
			groupingEnabled:    false,
			classNamespace:     "ns_a",
			expectedLabels:     nil,
			expectedDimensions: nil,
		},
		{
			name:            "namespaced_class_with_grouping_enabled",
			groupingEnabled: true,
			classNamespace:  "ns_a",
			// Grouping drops the class and shard, never the namespace: the
			// namespace carries the total and the empty bucket stays at 0.
			expectedLabels:     []string{"n/a", "n/a", "ns_a", "n/a", "n/a", ""},
			expectedDimensions: []int{expectTotalDim, 0},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Setup metrics grouping (copy to avoid race condition)
			metrics := *monitoring.GetMetrics()
			metrics.Group = tc.groupingEnabled

			// Create test class and database
			classes := make([]*models.Class, nClasses)
			for i := range classes {
				classes[i] = &models.Class{
					Class:               namespacing.QualifiedName(tc.classNamespace, fmt.Sprintf("%s_%d", tc.name, i)),
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					MultiTenancyConfig: &models.MultiTenancyConfig{
						Enabled:              shardsPerClass > 1,
						AutoTenantCreation:   true,
						AutoTenantActivation: true,
					},
				}
			}

			db := createTestDatabaseWithNamespaces(t, &metrics,
				activeNamespaces{tc.classNamespace}, classes...)

			// Insert test data
			for _, class := range classes {
				for range shardsPerClass {
					shardName := getSingleShardNameFromRepo(db, class.Class)

					for i := range objectCount {
						obj := &models.Object{
							Class: class.Class,
							ID:    intToUUID(i),
						}

						if shardsPerClass > 1 {
							obj.Tenant = shardName
						}

						vec := randVector(dimPerVector)
						err := db.PutObject(context.Background(), obj, vec, nil, nil, nil, 0)
						require.NoError(t, err, "put object")
					}

					// Set expected labels for non-grouping case
					if !tc.groupingEnabled {
						tc.expectedLabels = append(tc.expectedLabels, class.Class, shardName, tc.classNamespace)
						tc.expectedDimensions = append(tc.expectedDimensions, expectDimPerShard)
					}
				}
			}

			// Publish metrics
			publishVectorMetricsFromDB(t, db)

			// Check expected dimensions for each triple of labels
			for i := 0; i < len(tc.expectedLabels); i += 3 {
				className, shardName, namespace := tc.expectedLabels[i], tc.expectedLabels[i+1], tc.expectedLabels[i+2]

				// Verify dimension metrics
				dim, err := metrics.VectorDimensionsSum.GetMetricWithLabelValues(className, shardName, namespace)
				require.NoError(t, err, "get vector_dimensions_sum metric")
				require.Equal(t, float64(tc.expectedDimensions[i/3]), testutil.ToFloat64(dim),
					"vector_dimensions_sum{class=%s,shard=%s,collection_namespace=%s}", className, shardName, namespace)

				// Verify segment metrics (should be 0 for standard vectors)
				segments, err := metrics.VectorSegmentsSum.GetMetricWithLabelValues(className, shardName, namespace)
				require.NoError(t, err, "get vector_segments_sum metric")
				require.Equal(t, float64(0), testutil.ToFloat64(segments),
					"vector_segments_sum{class=%s,shard=%s,collection_namespace=%s}", className, shardName, namespace)
			}
		})
	}
}

// TestPublishVectorMetrics covers what a single publish cannot: the grouped
// observer's view of a namespace across two passes.
func TestPublishVectorMetrics(t *testing.T) {
	const (
		objectCount  = 5
		dimPerVector = 64
		expectDim    = objectCount * dimPerVector
	)

	metrics := *monitoring.GetMetrics()
	metrics.Group = true
	takeGroupedSeries(t, metrics.VectorDimensionsSum, metrics.VectorSegmentsSum)

	classes := make([]*models.Class, 0, 2)
	for _, ns := range []string{"ns_a", "ns_b"} {
		classes = append(classes, &models.Class{
			Class:               namespacing.QualifiedName(ns, "Docs"),
			VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
			InvertedIndexConfig: invertedConfig(),
		})
	}

	db := createTestDatabaseWithNamespaces(t, &metrics,
		activeNamespaces{"ns_a", "ns_b"}, classes...)

	for _, class := range classes {
		for i := range objectCount {
			err := db.PutObject(context.Background(),
				&models.Object{Class: class.Class, ID: intToUUID(i)},
				randVector(dimPerVector), nil, nil, nil, 0)
			require.NoError(t, err, "put object")
		}
	}

	// One observer across both passes: the second pass prunes what the first
	// published. It is not db.metricsObserver, whose own goroutine publishes on
	// a timer and owns that state.
	observer := &nodeWideMetricsObserver{db: db}

	t.Run("grouped: one series per namespace plus the empty bucket", func(t *testing.T) {
		observer.publishVectorMetrics(t.Context())

		assert.Equal(t, map[string]float64{"": 0, "ns_a": expectDim, "ns_b": expectDim},
			groupedGaugeValues(t, metrics.VectorDimensionsSum))
		assert.Equal(t, map[string]float64{"": 0, "ns_a": 0, "ns_b": 0},
			groupedGaugeValues(t, metrics.VectorSegmentsSum))
	})

	t.Run("grouped: a namespace whose last index is dropped is zeroed, not deleted", func(t *testing.T) {
		require.NoError(t, db.DeleteIndex(schema.ClassName(classes[1].Class)))

		observer.publishVectorMetrics(t.Context())

		// Zeroed rather than deleted: billing reads these two gauges after the
		// data is gone, which is the same reason a dropped shard zeroes them.
		assert.Equal(t, map[string]float64{"": 0, "ns_a": expectDim, "ns_b": 0},
			groupedGaugeValues(t, metrics.VectorDimensionsSum))
	})
}
