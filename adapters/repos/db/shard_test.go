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
	"encoding/binary"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	hnswindex "github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/models"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	"github.com/weaviate/weaviate/entities/vectorindex/flat"
	"github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
)

func TestShard_UpdateStatus(t *testing.T) {
	ctx := testCtx()
	className := "TestClass"
	shd, idx := testShard(t, ctx, className)

	amount := 10

	defer func(path string) {
		err := os.RemoveAll(path)
		if err != nil {
			fmt.Println(err)
		}
	}(shd.Index().Config.RootPath)

	t.Run("insert data into shard", func(t *testing.T) {
		for i := 0; i < amount; i++ {
			obj := testObject(className)

			err := shd.PutObject(ctx, obj)
			require.Nil(t, err)
		}

		objs, err := shd.ObjectList(ctx, amount, nil, nil, additional.Properties{}, shd.Index().Config.ClassName)
		require.Nil(t, err)
		require.Equal(t, amount, len(objs))
	})

	t.Run("mark shard readonly and fail to insert", func(t *testing.T) {
		err := shd.SetStatusReadonly("testing")
		require.Nil(t, err)

		err = shd.PutObject(ctx, testObject(className))
		require.Contains(t, err.Error(), storagestate.ErrStatusReadOnly.Error())
		require.Contains(t, err.Error(), "testing")
	})

	t.Run("mark shard ready and insert successfully", func(t *testing.T) {
		err := shd.UpdateStatus(storagestate.StatusReady.String(), "test ready")
		require.Nil(t, err)

		err = shd.PutObject(ctx, testObject(className))
		require.Nil(t, err)
	})

	require.Nil(t, idx.drop())
	require.Nil(t, os.RemoveAll(idx.Config.RootPath))
}

// tests adding multiple larger batches in parallel using different settings of the goroutine factor.
// In all cases all objects should be added
func TestShard_ParallelBatches(t *testing.T) {
	r := getRandomSeed()
	batches := make([][]*storobj.Object, 4)
	for i := range batches {
		batches[i] = createRandomObjects(r, "TestClass", 1000, 4)
	}
	totalObjects := 1000 * len(batches)
	ctx := testCtx()
	shd, idx := testShard(t, context.Background(), "TestClass")

	// add batches in parallel
	wg := sync.WaitGroup{}
	wg.Add(len(batches))
	for _, batch := range batches {
		go func(localBatch []*storobj.Object) {
			shd.PutObjectBatch(ctx, localBatch)
			wg.Done()
		}(batch)
	}
	wg.Wait()

	require.Equal(t, totalObjects, int(shd.Counter().Get()))
	require.Nil(t, idx.drop())
}

func TestShard_InvalidVectorBatches(t *testing.T) {
	ctx := testCtx()

	class := &models.Class{Class: "TestClass"}

	shd, idx := testShardWithSettings(t, ctx, class, hnsw.NewDefaultUserConfig(), false, false, false)

	testShard(t, context.Background(), class.Class)

	r := getRandomSeed()

	batchSize := 1000

	validBatch := createRandomObjects(r, class.Class, batchSize, 4)

	shd.PutObjectBatch(ctx, validBatch)
	require.Equal(t, batchSize, int(shd.Counter().Get()))

	invalidBatch := createRandomObjects(r, class.Class, batchSize, 5)

	errs := shd.PutObjectBatch(ctx, invalidBatch)
	require.Len(t, errs, batchSize)
	for _, err := range errs {
		require.ErrorContains(t, err, "new node has a vector with length 5. Existing nodes have vectors with length 4")
	}
	require.Equal(t, batchSize, int(shd.Counter().Get()))

	require.Nil(t, idx.drop())
}

func TestShard_InvalidHFreshBatches(t *testing.T) {
	ctx := testCtx()

	class := &models.Class{Class: "TestClass"}

	shd, idx := testShardWithSettings(t, ctx, class, hfresh.NewDefaultUserConfig(), false, false, false)

	testShard(t, context.Background(), class.Class)

	r := getRandomSeed()

	batchSize := 1000

	validBatch := createRandomObjects(r, class.Class, batchSize, 4)

	shd.PutObjectBatch(ctx, validBatch)
	require.Equal(t, batchSize, int(shd.Counter().Get()))

	invalidBatch := createRandomObjects(r, class.Class, batchSize, 5)

	errs := shd.PutObjectBatch(ctx, invalidBatch)
	require.Len(t, errs, batchSize)
	for _, err := range errs {
		require.ErrorContains(t, err, "new node has a vector with length 5. Existing nodes have vectors with length 4")
	}
	require.Equal(t, batchSize, int(shd.Counter().Get()))

	require.Nil(t, idx.drop())
}

func TestShard_InvalidMultiVectorBatches(t *testing.T) {
	t.Run("regular multivector", func(t *testing.T) {
		ctx := testCtx()
		class := &models.Class{Class: "TestClass"}
		vectorIndexConfig := hnsw.NewDefaultMultiVectorUserConfig()
		shd, idx := testShardWithSettings(t, ctx, class, vectorIndexConfig, false, false, false)
		testShard(t, context.Background(), class.Class)
		r := getRandomSeed()
		batchSize := 100
		validBatch := createRandomMultiVectorObjects(r, class.Class, batchSize, 4, 4)
		shd.PutObjectBatch(ctx, validBatch)
		require.Equal(t, batchSize, int(shd.Counter().Get()))
		invalidBatch := createRandomMultiVectorObjects(r, class.Class, batchSize, 2, 5)
		errs := shd.PutObjectBatch(ctx, invalidBatch)
		require.Len(t, errs, batchSize)
		for _, err := range errs {
			require.ErrorContains(t, err, "new node has a multi vector with length 5 at position 0. Existing nodes have vectors with length 4")
		}
		require.Equal(t, batchSize, int(shd.Counter().Get()))
		require.Nil(t, idx.drop())
	})

	t.Run("muvera multivector", func(t *testing.T) {
		ctx := testCtx()
		class := &models.Class{Class: "TestClass"}
		vectorIndexConfig := hnsw.NewDefaultMultiVectorUserConfig()
		vectorIndexConfig.Multivector = hnsw.MultivectorConfig{
			Enabled:      true,
			MuveraConfig: hnsw.MuveraConfig{Enabled: true, KSim: 1, Repetitions: 2, DProjections: 5},
		}
		shd, idx := testShardWithSettings(t, ctx, class, vectorIndexConfig, false, false, false)
		testShard(t, context.Background(), class.Class)
		r := getRandomSeed()
		batchSize := 100
		validBatch := createRandomMultiVectorObjects(r, class.Class, batchSize, 4, 4)
		shd.PutObjectBatch(ctx, validBatch)
		require.Equal(t, batchSize, int(shd.Counter().Get()))
		invalidBatch := createRandomMultiVectorObjects(r, class.Class, batchSize, 2, 5)
		errs := shd.PutObjectBatch(ctx, invalidBatch)
		require.Len(t, errs, batchSize)
		for _, err := range errs {
			require.ErrorContains(t, err, "new node has a multi vector with length 5 at position 0. Existing nodes have vectors with length 4")
		}
		require.Equal(t, batchSize, int(shd.Counter().Get()))
		require.Nil(t, idx.drop())
	})
}

func TestShard_DebugResetVectorIndex(t *testing.T) {
	t.Setenv("ASYNC_INDEXING_STALE_TIMEOUT", "200ms")

	ctx := testCtx()
	className := "TestClass"
	shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: className}, hnsw.UserConfig{}, false, true, true /* withCheckpoints */)

	amount := 1500

	defer func(path string) {
		err := os.RemoveAll(path)
		if err != nil {
			fmt.Println(err)
		}
	}(shd.Index().Config.RootPath)

	var objs []*storobj.Object
	for i := 0; i < amount; i++ {
		obj := testObject(className)
		objs = append(objs, obj)
	}

	errs := shd.PutObjectBatch(ctx, objs)
	for _, err := range errs {
		require.Nil(t, err)
	}

	// wait for the first batch to be indexed
	oldIdx, q := getVectorIndexAndQueue(t, shd, "")
	for i := 0; i < 10; i++ {
		time.Sleep(500 * time.Millisecond)
		if q.Size() <= 500 {
			break
		}
	}

	err := shd.DebugResetVectorIndex(ctx, "")
	require.Nil(t, err)

	newIdx, q := getVectorIndexAndQueue(t, shd, "")

	// the new index should be different from the old one.
	// pointer comparison is enough here
	require.NotEqual(t, oldIdx, newIdx)

	// queue should be empty after reset
	require.EqualValues(t, 0, q.Size())

	// make sure the new index does not contain any of the objects
	for _, obj := range objs {
		if newIdx.ContainsDoc(obj.DocID) {
			t.Fatalf("node %d should not be in the vector index", obj.DocID)
		}
	}

	require.Nil(t, idx.drop())
	require.Nil(t, os.RemoveAll(idx.Config.RootPath))
}

func TestShard_DebugResetVectorIndex_WithTargetVectors(t *testing.T) {
	t.Setenv("ASYNC_INDEXING_STALE_TIMEOUT", "200ms")

	ctx := testCtx()
	className := "TestClass"
	shd, idx := testShardWithSettings(
		t,
		ctx,
		&models.Class{Class: className},
		hnsw.UserConfig{},
		false,
		true,
		true,
		func(i *Index) {
			i.vectorIndexUserConfigs = make(map[string]schemaConfig.VectorIndexConfig)
			i.vectorIndexUserConfigs["foo"] = hnsw.UserConfig{}
		},
	)

	amount := 1500

	defer func(path string) {
		err := os.RemoveAll(path)
		if err != nil {
			fmt.Println(err)
		}
	}(shd.Index().Config.RootPath)

	var objs []*storobj.Object
	for i := 0; i < amount; i++ {
		obj := testObject(className)
		obj.Vectors = map[string][]float32{
			"foo": {1, 2, 3},
		}
		objs = append(objs, obj)
	}

	errs := shd.PutObjectBatch(ctx, objs)
	for _, err := range errs {
		require.Nil(t, err)
	}

	oldIdx, q := getVectorIndexAndQueue(t, shd, "foo")

	// wait for the first batch to be indexed
	for i := 0; i < 10; i++ {
		time.Sleep(500 * time.Millisecond)
		if q.Size() <= 500 {
			break
		}
	}

	err := shd.DebugResetVectorIndex(ctx, "foo")
	require.Nil(t, err)

	newIdx, q := getVectorIndexAndQueue(t, shd, "foo")

	// the new index should be different from the old one.
	// pointer comparison is enough here
	require.NotEqual(t, oldIdx, newIdx)

	// queue should be empty after reset
	require.EqualValues(t, 0, q.Size())

	// make sure the new index does not contain any of the objects
	for _, obj := range objs {
		if newIdx.ContainsDoc(obj.DocID) {
			t.Fatalf("node %d should not be in the vector index", obj.DocID)
		}
	}

	require.Nil(t, idx.drop())
	require.Nil(t, os.RemoveAll(idx.Config.RootPath))
}

func TestShard_UpgradeIndex(t *testing.T) {
	t.Setenv("QUEUE_SCHEDULER_INTERVAL", "1ms")

	cfg := dynamic.NewDefaultUserConfig()
	cfg.Threshold = 400

	ctx := context.Background()
	className := "SomeClass"
	var opts []func(*Index)
	opts = append(opts, func(i *Index) {
		i.vectorIndexUserConfig = cfg
	})

	shd, _ := testShardWithSettings(t, ctx, &models.Class{Class: className}, cfg, false, true, true /* withCheckpoints */, opts...)

	defer func(path string) {
		err := os.RemoveAll(path)
		if err != nil {
			fmt.Println(err)
		}
	}(shd.Index().Config.RootPath)

	amount := 400
	for i := 0; i < 3; i++ {
		objs := make([]*storobj.Object, 0, amount)
		for j := 0; j < amount; j++ {
			objs = append(objs, &storobj.Object{
				MarshallerVersion: 1,
				Object: models.Object{
					ID:    strfmt.UUID(uuid.NewString()),
					Class: className,
				},
				Vector: make([]float32, 1536),
			})
		}

		errs := shd.PutObjectBatch(ctx, objs)
		for _, err := range errs {
			require.Nil(t, err)
		}
	}

	q, ok := shd.GetVectorIndexQueue("")
	require.True(t, ok)

	// wait for the queue to be empty
	require.EventuallyWithT(t, func(t *assert.CollectT) {
		assert.Zero(t, q.Size())
	}, 300*time.Second, 1*time.Second)
}

func TestShard_DynamicIndexStartsTombstoneCleanupCycle(t *testing.T) {
	ctx := context.Background()
	className := "TombstoneClass"

	tests := []struct {
		name          string
		config        schemaConfig.VectorIndexConfig
		expectRunning bool
	}{
		{
			name:          "dynamic starts tombstone cleanup cycle",
			config:        dynamic.NewDefaultUserConfig(),
			expectRunning: true,
		},
		{
			name:          "hnsw starts tombstone cleanup cycle",
			config:        hnsw.NewDefaultUserConfig(),
			expectRunning: true,
		},
		{
			name:          "flat does not start tombstone cleanup cycle",
			config:        flat.NewDefaultUserConfig(),
			expectRunning: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var tombstoneCycle cyclemanager.CycleManager

			asyncIndexingEnabled := true
			opts := []func(*Index){
				func(i *Index) {
					i.vectorIndexUserConfig = tt.config
					tombstoneCycle = i.cycleCallbacks.vectorTombstoneCleanupCycle
				},
			}
			shd, _ := testShardWithSettings(t, ctx, &models.Class{Class: className}, tt.config, false, true, asyncIndexingEnabled, opts...)

			defer func(path string) {
				err := os.RemoveAll(path)
				if err != nil {
					fmt.Println(err)
				}
			}(shd.Index().Config.RootPath)

			require.Equal(t, tt.expectRunning, tombstoneCycle.Running(),
				"vectorTombstoneCleanupCycle.Running()")
		})
	}
}

func TestShard_RequantizeIndex(t *testing.T) {
	hnswConfig := hnsw.NewDefaultUserConfig()
	hnswConfig.BQ = hnsw.BQConfig{Enabled: true}

	flatConfig := flat.NewDefaultUserConfig()
	flatConfig.BQ = flat.CompressionUserConfig{Enabled: true, Cache: true}

	tests := []struct {
		name                   string
		targetVector           string
		multiVector            bool
		cfg                    schemaConfig.VectorIndexConfig
		idxOpt                 func(*Index)
		getVectorIndexAndQueue func(ShardLike) (VectorIndex, *VectorIndexQueue)
	}{
		{
			name:         "hnsw",
			cfg:          hnswConfig,
			targetVector: "",
			getVectorIndexAndQueue: func(shd ShardLike) (VectorIndex, *VectorIndexQueue) {
				return getVectorIndexAndQueue(t, shd, "")
			},
		},
		{
			name:         "hnsw with target vectors",
			targetVector: "foo",
			cfg:          hnswConfig,
			idxOpt: func(i *Index) {
				i.vectorIndexUserConfigs = make(map[string]schemaConfig.VectorIndexConfig)
				i.vectorIndexUserConfigs["foo"] = hnswConfig
			},
			getVectorIndexAndQueue: func(shd ShardLike) (VectorIndex, *VectorIndexQueue) {
				return getVectorIndexAndQueue(t, shd, "foo")
			},
		},
		{
			name:         "flat",
			cfg:          flatConfig,
			targetVector: "",
			getVectorIndexAndQueue: func(shd ShardLike) (VectorIndex, *VectorIndexQueue) {
				return getVectorIndexAndQueue(t, shd, "")
			},
		},
		{
			name:         "flat with target vectors",
			targetVector: "foo",
			cfg:          flatConfig,
			idxOpt: func(i *Index) {
				i.vectorIndexUserConfigs = make(map[string]schemaConfig.VectorIndexConfig)
				i.vectorIndexUserConfigs["foo"] = flatConfig
			},
			getVectorIndexAndQueue: func(shd ShardLike) (VectorIndex, *VectorIndexQueue) {
				return getVectorIndexAndQueue(t, shd, "foo")
			},
		},
	}

	for testIndex, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			className := fmt.Sprintf("TestClass%d", testIndex)
			var opts []func(*Index)
			if test.idxOpt != nil {
				opts = append(opts, test.idxOpt)
			}
			shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: className}, test.cfg, false, true, false, opts...)

			amount := 50

			defer func(path string) {
				err := os.RemoveAll(path)
				if err != nil {
					fmt.Println(err)
				}
			}(shd.Index().Config.RootPath)

			var objs []*storobj.Object
			for i := 0; i < amount; i++ {
				obj := testObject(className)
				if test.targetVector != "" {
					obj.Vectors = map[string][]float32{
						test.targetVector: randVector(3),
					}
				} else {
					obj.Vector = randVector(3)
				}
				objs = append(objs, obj)
			}

			errs := shd.PutObjectBatch(ctx, objs)
			for _, err := range errs {
				require.Nil(t, err)
			}

			vidx, _ := test.getVectorIndexAndQueue(shd)

			// For HNSW, the compressed bucket name uses the index name, not the target vector
			compressedBucketName := helpers.GetCompressedBucketName(test.targetVector)
			compressedBucket := shd.Store().Bucket(compressedBucketName)
			require.NotNil(t, compressedBucket)

			// store original vectors for comparison
			originalVectors := make(map[uint64][]byte)
			for i := 10; i < amount; i++ {
				idBytes := make([]byte, 8)
				binary.BigEndian.PutUint64(idBytes, uint64(i))
				compressedVector, err := compressedBucket.Get(idBytes)
				require.NoError(t, err)
				require.NotEmpty(t, compressedVector)
				originalVectors[uint64(i)] = compressedVector
			}

			// delete those IDs from the vector index
			for i := 10; i < amount; i++ {
				if test.multiVector {
					err := vidx.Delete(uint64(i))
					require.NoError(t, err)
				} else {
					err := vidx.Delete(uint64(i))
					require.NoError(t, err)
				}
			}

			// run requantize index
			err := shd.RequantizeIndex(ctx, test.targetVector)
			require.NoError(t, err)

			// check that vectors are identical after requantization
			for i := 10; i < amount; i++ {
				idBytes := make([]byte, 8)
				binary.BigEndian.PutUint64(idBytes, uint64(i))
				compressedVector, err := compressedBucket.Get(idBytes)
				require.NoError(t, err)
				require.NotEmpty(t, compressedVector)

				originalVector, exists := originalVectors[uint64(i)]
				require.True(t, exists, "original vector should exist for ID %d", i)
				require.Equal(t, originalVector, compressedVector, "vectors should be identical for ID %d", i)
			}

			require.Nil(t, idx.drop())
			require.Nil(t, os.RemoveAll(idx.Config.RootPath))
		})
	}
}

func getVectorIndexAndQueue(t *testing.T, shard ShardLike, targetVector string) (VectorIndex, *VectorIndexQueue) {
	idx, vok := shard.GetVectorIndex(targetVector)
	q, qok := shard.GetVectorIndexQueue(targetVector)
	require.True(t, vok && qok)
	return idx, q
}

func TestShard_TombstoneCleanupInterval_NamedVector(t *testing.T) {
	ctx := testCtx()
	className := "TestClass"
	shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: className},
		hnsw.UserConfig{}, false, false, false,
		func(i *Index) {
			i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
				"foo": hnsw.UserConfig{
					CleanupIntervalSeconds: 1,
					MaxConnections:         16,
					EFConstruction:         64,
					VectorCacheMaxObjects:  100000,
				},
			}
			// the helper installs noop cycle callbacks; the real ticker is under test
			i.initCycleCallbacks()
		},
	)
	defer func() {
		require.NoError(t, idx.drop())
		require.NoError(t, os.RemoveAll(idx.Config.RootPath))
	}()

	amount := 100
	objs := make([]*storobj.Object, 0, amount)
	for i := 0; i < amount; i++ {
		obj := testObject(className)
		obj.Vectors = map[string][]float32{
			"foo": {float32(i), float32(i % 7), float32(i % 3)},
		}
		objs = append(objs, obj)
	}
	for _, err := range shd.PutObjectBatch(ctx, objs) {
		require.NoError(t, err)
	}

	deleted := 20
	for _, obj := range objs[:deleted] {
		require.NoError(t, shd.DeleteObject(ctx, obj.ID(), time.Now()))
	}

	vi, ok := shd.GetVectorIndex("foo")
	require.True(t, ok)
	hnswIdx, ok := vi.(*hnswindex.HNSW)
	require.True(t, ok)

	numTombstones := func() int {
		stats, err := hnswIdx.Stats()
		require.NoError(t, err)
		return stats.NumTombstones
	}

	// Cleanup runs every second, so the tombstones must drain well before the
	// 300s default would have fired.
	require.Eventually(t, func() bool { return numTombstones() == 0 },
		20*time.Second, 200*time.Millisecond,
		"tombstones did not drain: %d remaining", numTombstones())
}

func TestShard_PutObject_RemovesOldDocIDFromMissingNamedVector(t *testing.T) {
	tests := []struct {
		name string
		cfg  schemaConfig.VectorIndexConfig
	}{
		{name: "hnsw", cfg: hnsw.UserConfig{}},
		{name: "flat", cfg: flat.UserConfig{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			className := "TestClass"
			shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: className},
				hnsw.UserConfig{}, false, false, false,
				func(i *Index) {
					i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
						"kept":    tt.cfg,
						"removed": tt.cfg,
					}
				},
			)
			defer func() {
				require.NoError(t, idx.drop())
				require.NoError(t, os.RemoveAll(idx.Config.RootPath))
			}()

			obj := testObject(className)
			obj.Vectors = map[string][]float32{"kept": {1, 2, 3}, "removed": {4, 5, 6}}
			require.NoError(t, shd.PutObject(ctx, obj))
			prev, err := shd.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
			require.NoError(t, err)

			next := testObject(className)
			next.Object.ID = obj.ID()
			next.Vectors = map[string][]float32{"kept": {1, 2, 4}}
			require.NoError(t, shd.PutObject(ctx, next))
			cur, err := shd.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
			require.NoError(t, err)
			require.NotEqual(t, prev.DocID, cur.DocID)

			kept, _ := getVectorIndexAndQueue(t, shd, "kept")
			removed, _ := getVectorIndexAndQueue(t, shd, "removed")
			assert.True(t, kept.ContainsDoc(cur.DocID))
			assert.False(t, kept.ContainsDoc(prev.DocID))
			assert.False(t, removed.ContainsDoc(prev.DocID))
			assert.False(t, removed.ContainsDoc(cur.DocID))
		})
	}
}

// A merge keeps the legacy vector when it sends none, and clears it when it
// sends an empty one.
func TestShard_MergeObject_LegacyVector(t *testing.T) {
	tests := []struct {
		name       string
		vector     []float32
		wantVector []float32
	}{
		{name: "nil keeps the stored vector", vector: nil, wantVector: []float32{1, 2, 3}},
		{name: "empty clears it", vector: []float32{}, wantVector: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			className := "TestClass"
			shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: className},
				hnsw.UserConfig{}, false, false, false)
			defer func() {
				require.NoError(t, idx.drop())
				require.NoError(t, os.RemoveAll(idx.Config.RootPath))
			}()

			obj := testObject(className)
			obj.Vector = []float32{1, 2, 3}
			require.NoError(t, shd.PutObject(ctx, obj))
			prev, err := shd.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
			require.NoError(t, err)

			require.NoError(t, shd.MergeObject(ctx, objects.MergeDocument{
				Class:           className,
				ID:              obj.ID(),
				PrimitiveSchema: map[string]interface{}{"changed": "yes"},
				Vector:          tt.vector,
				UpdateTime:      time.Now().UnixMilli(),
			}))
			cur, err := shd.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
			require.NoError(t, err)
			if len(tt.wantVector) == 0 {
				assert.Empty(t, cur.Vector)
			} else {
				assert.Equal(t, tt.wantVector, cur.Vector)
			}

			index, _ := getVectorIndexAndQueue(t, shd, "")
			assert.Equal(t, tt.wantVector != nil, index.ContainsDoc(cur.DocID), "index holds the current doc id")
			if prev.DocID != cur.DocID {
				assert.False(t, index.ContainsDoc(prev.DocID), "index holds the previous doc id")
			}
		})
	}
}

func TestShard_MergeObject_NamedVectors(t *testing.T) {
	stored := map[string][]float32{"kept": {1, 2, 3}, "centroid": {4, 5, 6}}
	storedMulti := map[string][][]float32{"multi": {{1, 2}, {3, 4}}}
	tests := []struct {
		name             string
		vectors          models.Vectors
		vectorsToUpdate  []string
		wantVectors      map[string][]float32
		wantMultiVectors map[string][][]float32
	}{
		{
			name:             "update one vector, keep the stored others",
			vectors:          models.Vectors{"kept": []float32{9, 9, 9}, "centroid": []float32{7, 7, 7}},
			vectorsToUpdate:  []string{"centroid"},
			wantVectors:      map[string][]float32{"kept": {1, 2, 3}, "centroid": {7, 7, 7}},
			wantMultiVectors: storedMulti,
		},
		{
			name:             "remove one vector, keep the stored others",
			vectors:          models.Vectors{"kept": []float32{9, 9, 9}},
			vectorsToUpdate:  []string{"centroid"},
			wantVectors:      map[string][]float32{"kept": {1, 2, 3}},
			wantMultiVectors: storedMulti,
		},
		{
			name:             "remove one vector without any vectors sent",
			vectorsToUpdate:  []string{"centroid"},
			wantVectors:      map[string][]float32{"kept": {1, 2, 3}},
			wantMultiVectors: storedMulti,
		},
		{
			name:             "update a multi-vector",
			vectors:          models.Vectors{"multi": [][]float32{{5, 6}}},
			vectorsToUpdate:  []string{"multi"},
			wantVectors:      stored,
			wantMultiVectors: map[string][][]float32{"multi": {{5, 6}}},
		},
		{
			name:            "remove a multi-vector",
			vectorsToUpdate: []string{"multi"},
			wantVectors:     stored,
		},
		{
			name:        "replace all vectors",
			vectors:     models.Vectors{"kept": []float32{9, 9, 9}},
			wantVectors: map[string][]float32{"kept": {9, 9, 9}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			className := "TestClass"
			multiCfg := hnsw.NewDefaultUserConfig()
			multiCfg.Multivector = hnsw.MultivectorConfig{Enabled: true}
			shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: className},
				hnsw.UserConfig{}, false, false, false,
				func(i *Index) {
					i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
						"kept":     hnsw.UserConfig{},
						"centroid": hnsw.UserConfig{},
						"multi":    multiCfg,
					}
				},
			)
			defer func() {
				require.NoError(t, idx.drop())
				require.NoError(t, os.RemoveAll(idx.Config.RootPath))
			}()

			obj := testObject(className)
			obj.Vectors = stored
			obj.MultiVectors = storedMulti
			require.NoError(t, shd.PutObject(ctx, obj))
			prev, err := shd.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
			require.NoError(t, err)

			require.NoError(t, shd.MergeObject(ctx, objects.MergeDocument{
				Class:           className,
				ID:              obj.ID(),
				Vectors:         tt.vectors,
				VectorsToUpdate: tt.vectorsToUpdate,
				UpdateTime:      time.Now().UnixMilli(),
			}))
			cur, err := shd.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
			require.NoError(t, err)
			require.NotEqual(t, prev.DocID, cur.DocID)
			assert.Equal(t, tt.wantVectors, cur.Vectors)
			assert.Equal(t, tt.wantMultiVectors, cur.MultiVectors)

			for _, targetVector := range []string{"kept", "centroid", "multi"} {
				index, _ := getVectorIndexAndQueue(t, shd, targetVector)
				_, single := tt.wantVectors[targetVector]
				_, multi := tt.wantMultiVectors[targetVector]
				assert.Equal(t, single || multi, index.ContainsDoc(cur.DocID), "%s holds the current doc id", targetVector)
				assert.False(t, index.ContainsDoc(prev.DocID), "%s holds the previous doc id", targetVector)
			}
		})
	}
}

// A vector payload whose shape does not match the target's index must be
// refused before anything is written, never panic or fail later in indexing.
// Flat, dynamic and hfresh never take multi-vectors; hnsw only takes the kind
// its multivector setting selects.
func TestShard_MultiVectorOnIndexWithoutMultiSupport(t *testing.T) {
	singleVector := []float32{0.1, 0.2, 0.3, 0.4}
	multiVector := [][]float32{{0.1, 0.2, 0.3, 0.4}, {0.5, 0.6, 0.7, 0.8}}

	// The dynamic index can only be created with async indexing enabled.
	indexes := []struct {
		name    string
		cfg     schemaConfig.VectorIndexConfig
		async   []bool
		payload models.Vector
	}{
		{name: "flat", cfg: flat.NewDefaultUserConfig(), async: []bool{false, true}, payload: multiVector},
		{name: "dynamic", cfg: dynamic.NewDefaultUserConfig(), async: []bool{true}, payload: multiVector},
		{name: "hfresh", cfg: hfresh.NewDefaultUserConfig(), async: []bool{false, true}, payload: multiVector},
		{name: "hnsw", cfg: hnsw.NewDefaultUserConfig(), async: []bool{false, true}, payload: multiVector},
		{name: "hnsw multivector", cfg: hnsw.NewDefaultMultiVectorUserConfig(), async: []bool{false, true}, payload: singleVector},
	}

	objWith := func(payload models.Vector) *storobj.Object {
		obj := testObject("TestClass")
		switch v := payload.(type) {
		case []float32:
			obj.Vectors = map[string][]float32{"foo": v}
		case [][]float32:
			obj.MultiVectors = map[string][][]float32{"foo": v}
		}
		return obj
	}

	ops := map[string]func(t *testing.T, ctx context.Context, shd ShardLike, payload models.Vector) error{
		"put": func(t *testing.T, ctx context.Context, shd ShardLike, payload models.Vector) error {
			return shd.PutObject(ctx, objWith(payload))
		},
		"merge": func(t *testing.T, ctx context.Context, shd ShardLike, payload models.Vector) error {
			return shd.MergeObject(ctx, objects.MergeDocument{
				Class:   "TestClass",
				ID:      strfmt.UUID(uuid.NewString()),
				Vectors: models.Vectors{"foo": payload},
			})
		},
		"batch": func(t *testing.T, ctx context.Context, shd ShardLike, payload models.Vector) error {
			errs := shd.PutObjectBatch(ctx, []*storobj.Object{objWith(payload)})
			require.Len(t, errs, 1)
			return errs[0]
		},
		"search": func(t *testing.T, ctx context.Context, shd ShardLike, payload models.Vector) error {
			_, _, err := shd.ObjectVectorSearch(ctx, []models.Vector{payload}, []string{"foo"}, 0, 10,
				nil, nil, nil, additional.Properties{}, nil, nil)
			return err
		},
		"search by distance": func(t *testing.T, ctx context.Context, shd ShardLike, payload models.Vector) error {
			_, _, err := shd.ObjectVectorSearch(ctx, []models.Vector{payload}, []string{"foo"}, 0.5, -1,
				nil, nil, nil, additional.Properties{}, nil, nil)
			return err
		},
		"distance for query": func(t *testing.T, ctx context.Context, shd ShardLike, payload models.Vector) error {
			_, err := shd.VectorDistanceForQuery(ctx, 0, []models.Vector{payload}, []string{"foo"})
			return err
		},
		"aggregate": func(t *testing.T, ctx context.Context, shd ShardLike, payload models.Vector) error {
			limit := 10
			_, err := shd.Aggregate(ctx, aggregation.Params{
				ClassName: "TestClass", IncludeMetaCount: true,
				SearchVector: payload, TargetVector: "foo", ObjectLimit: &limit,
			}, nil)
			return err
		},
		"aggregate by distance": func(t *testing.T, ctx context.Context, shd ShardLike, payload models.Vector) error {
			_, err := shd.Aggregate(ctx, aggregation.Params{
				ClassName: "TestClass", IncludeMetaCount: true,
				SearchVector: payload, TargetVector: "foo", Certainty: 0.5,
			}, nil)
			return err
		},
	}

	for _, index := range indexes {
		for _, async := range index.async {
			for opName, op := range ops {
				t.Run(fmt.Sprintf("%s/async=%t/%s", index.name, async, opName), func(t *testing.T) {
					ctx := testCtx()
					class := &models.Class{Class: "TestClass"}
					shd, idx := testShardWithSettings(t, ctx, class, hnsw.NewDefaultUserConfig(), false, async /* withCheckpoints */, async,
						func(i *Index) {
							i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{"foo": index.cfg}
						})
					defer func() { require.NoError(t, idx.drop()) }()

					err := op(t, ctx, shd, index.payload)
					require.ErrorContains(t, err, "multi-vector")
					require.Equal(t, 0, int(shd.Counter().Get()))
				})
			}
		}
	}
}
