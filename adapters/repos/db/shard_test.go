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
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/indexcounter"
	"github.com/weaviate/weaviate/adapters/repos/db/shardmeta"
	dynamicindex "github.com/weaviate/weaviate/adapters/repos/db/vector/dynamic"
	hnswindex "github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/loadlimiter"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/objectcount"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	"github.com/weaviate/weaviate/entities/vectorindex/flat"
	"github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/versioned"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
	"github.com/weaviate/weaviate/usecases/sharding"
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

	shd, idx := testShardWithSettings(t, ctx, class, hnsw.NewDefaultUserConfig(), false, false)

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

	shd, idx := testShardWithSettings(t, ctx, class, hfresh.NewDefaultUserConfig(), false, false)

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
		shd, idx := testShardWithSettings(t, ctx, class, vectorIndexConfig, false, false)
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
		shd, idx := testShardWithSettings(t, ctx, class, vectorIndexConfig, false, false)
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
	shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: className}, hnsw.UserConfig{}, false, true)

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
		obj.Vector = randVector(3)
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

	newIdx, _ := getVectorIndexAndQueue(t, shd, "")

	// the new index should be different from the old one.
	// pointer comparison is enough here
	require.NotEqual(t, oldIdx, newIdx)

	// the reset refills the new index from the object store in the background
	require.Eventually(t, func() bool {
		for _, obj := range objs {
			if !newIdx.ContainsDoc(obj.DocID) {
				return false
			}
		}
		return true
	}, time.Minute, 100*time.Millisecond, "not every object made it into the rebuilt index")
	waitForVectorQueue(t, shd, "")

	// the reset rebuilt at the recorded ID: record ready, storage present
	s := underlyingShard(t, shd)
	rec, ok, err := recordsOf(s).Get("")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, recorded(s, "", "main", "ready"), rec)
	assert.True(t, storageExistsFor(t, s, rec))

	require.Nil(t, idx.drop())
	require.Nil(t, os.RemoveAll(idx.Config.RootPath))
}

// A debug reset that fails once it dropped the index leaves the record
// creating, which the next load builds again.
func TestShard_DebugResetVectorIndex_FailedRebuildLeavesCreating(t *testing.T) {
	ctx := testCtx()
	shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: "TestClass"}, hnsw.UserConfig{}, false, true)
	require.NoError(t, idx.updateVectorIndexConfigs(ctx, map[string]schemaConfig.VectorIndexConfig{"added": hnsw.UserConfig{}}))
	s := underlyingShard(t, shd)
	want, _, err := recordsOf(s).Get("added")
	require.NoError(t, err)
	want.State = "creating"

	idx.vectorIndexUserConfigLock.Lock()
	idx.vectorIndexUserConfigs["added"] = hnsw.UserConfig{Distance: "bogus"}
	idx.vectorIndexUserConfigLock.Unlock()
	require.ErrorContains(t, shd.DebugResetVectorIndex(ctx, "added"), "bogus")

	rec, ok, err := recordsOf(s).Get("added")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, want, rec)
}

// A vector added on a running shard is recorded, so the reset finds its
// record and rebuilds at its ID; the record is ready again afterwards.
func TestShard_DebugResetVectorIndex_AddedVector(t *testing.T) {
	ctx := testCtx()
	className := "TestClass"
	shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: className}, hnsw.UserConfig{}, false, true)
	defer func(path string) {
		require.NoError(t, os.RemoveAll(path))
	}(idx.Config.RootPath)

	require.NoError(t, idx.updateVectorIndexConfigs(ctx, map[string]schemaConfig.VectorIndexConfig{"added": hnsw.UserConfig{}}))
	s := underlyingShard(t, shd)
	want, ok, err := recordsOf(s).Get("added")
	require.NoError(t, err)
	require.True(t, ok)

	// the record holds the config the new index is built with, not the old one's
	updated := hnsw.UserConfig{EF: 42}
	require.NoError(t, idx.updateVectorIndexConfigs(ctx, map[string]schemaConfig.VectorIndexConfig{"added": updated}))
	require.NotEqual(t, updated, want.Config)
	want.Config = updated

	require.NoError(t, shd.DebugResetVectorIndex(ctx, "added"))

	after, ok, err := recordsOf(s).Get("added")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, want, after)
	assert.True(t, storageExistsFor(t, s, after))

	// a vector without a record cannot be reset
	require.NoError(t, idx.updateVectorIndexConfigs(ctx, map[string]schemaConfig.VectorIndexConfig{"skipped": hnsw.UserConfig{Skip: true}}))
	require.ErrorContains(t, shd.DebugResetVectorIndex(ctx, "skipped"), "no mapping record")

	require.Nil(t, idx.drop())
}

// TestShard_DebugResetVectorIndex_Dynamic pins a bug where resetting a
// dynamic index broke the shard: dynamic.Drop closed and deleted the
// shard-SHARED index.db, and the re-init reused the shard's stale closed
// handle, so the reset errored with bolt's "database not open" and every
// sibling dynamic vector lost its state DB.
func TestShard_DebugResetVectorIndex_Dynamic(t *testing.T) {
	ctx := testCtx()
	className := "TestClass"
	dist := distancer.NewL2SquaredProvider()
	fuc := flat.UserConfig{}
	fuc.SetDefaults()
	uc := dynamic.UserConfig{
		Threshold: 1_000_000,
		Distance:  dist.Type(),
		HnswUC:    hnsw.UserConfig{MaxConnections: 8, EFConstruction: 16, EF: 8, VectorCacheMaxObjects: 1000},
		FlatUC:    fuc,
	}
	shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: className}, uc,
		false, true /* async indexing on: required by the dynamic index */)

	defer func(path string) {
		err := os.RemoveAll(path)
		if err != nil {
			fmt.Println(err)
		}
	}(shd.Index().Config.RootPath)

	require.NoError(t, shd.DebugResetVectorIndex(ctx, ""))

	// a second reset proves the first left the shard metadata DB usable
	require.NoError(t, shd.DebugResetVectorIndex(ctx, ""))

	require.Nil(t, idx.drop())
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

	newIdx, _ := getVectorIndexAndQueue(t, shd, "foo")

	// the new index should be different from the old one.
	// pointer comparison is enough here
	require.NotEqual(t, oldIdx, newIdx)

	// the reset refills the new index from the object store in the background
	require.Eventually(t, func() bool {
		for _, obj := range objs {
			if !newIdx.ContainsDoc(obj.DocID) {
				return false
			}
		}
		return true
	}, time.Minute, 100*time.Millisecond, "not every object made it into the rebuilt index")
	waitForVectorQueue(t, shd, "foo")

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

	shd, _ := testShardWithSettings(t, ctx, &models.Class{Class: className}, cfg, false, true, opts...)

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

	q, release, ok := shd.AcquireVectorIndexQueue("")
	require.True(t, ok)
	defer release()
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
			shd, _ := testShardWithSettings(t, ctx, &models.Class{Class: className}, tt.config, false, asyncIndexingEnabled, opts...)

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
			shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: className}, test.cfg, false, false, opts...)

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
	idx, releaseIdx, vok := shard.AcquireVectorIndex(targetVector)
	if vok {
		defer releaseIdx()
	}
	q, releaseQ, qok := shard.AcquireVectorIndexQueue(targetVector)
	if qok {
		defer releaseQ()
	}
	require.True(t, vok && qok)
	return idx, q
}

// Every shard opens index.db at load, and its lock makes an offline read fail.
func TestShard_OpensMetadataDBForEveryShard(t *testing.T) {
	ctx := testCtx()
	shd, _ := testShard(t, ctx, "MetaDBEveryShard")
	s := shd.(*Shard)

	require.NotNil(t, s.metadataDB)
	_, err := os.Stat(path.Join(s.path(), shardmeta.FileName))
	require.NoError(t, err)

	// the loaded shard holds the lock
	_, _, err = shardmeta.GetOffline(s.path(), dynamicindex.StateNamespace, []byte("upgraded"))
	require.Error(t, err)
}

func TestShard_TombstoneCleanupInterval_NamedVector(t *testing.T) {
	ctx := testCtx()
	className := "TestClass"
	shd, idx := testShardWithSettings(t, ctx, &models.Class{Class: className},
		hnsw.UserConfig{}, false, false,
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

	vi, release, ok := shd.AcquireVectorIndex("foo")
	require.True(t, ok)
	defer release()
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
				hnsw.UserConfig{}, false, false,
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

// A write failing after its row delete or replace must not strand the old doc id in the universe.
func TestShard_RemovesOldDocIDWhenALaterWriteStepFails(t *testing.T) {
	const className = "TestClass"
	newVector := []float32{4, 5, 6}
	tests := []struct {
		name  string
		write func(ctx context.Context, shd ShardLike, id strfmt.UUID) error
	}{
		{
			name: "delete",
			write: func(ctx context.Context, shd ShardLike, id strfmt.UUID) error {
				return shd.DeleteObject(ctx, id, time.Time{})
			},
		},
		{
			name: "batch delete",
			write: func(ctx context.Context, shd ShardLike, id strfmt.UUID) error {
				return shd.DeleteObjectBatch(ctx, []strfmt.UUID{id}, time.Time{}, false)[0].Err
			},
		},
		{
			name: "put with a new doc id",
			write: func(ctx context.Context, shd ShardLike, id strfmt.UUID) error {
				next := testObject(className)
				next.Object.ID = id
				next.Vector = newVector
				return shd.PutObject(ctx, next)
			},
		},
		{
			name: "merge with a new doc id",
			write: func(ctx context.Context, shd ShardLike, id strfmt.UUID) error {
				return shd.MergeObject(ctx, objects.MergeDocument{Class: className, ID: id, Vector: newVector})
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			shd, idx := testShard(t, ctx, className)
			t.Cleanup(func() {
				require.NoError(t, idx.drop())
				require.NoError(t, os.RemoveAll(idx.Config.RootPath))
			})

			obj := testObject(className)
			obj.Vector = []float32{1, 2, 3}
			require.NoError(t, shd.PutObject(ctx, obj))
			prev, err := shd.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
			require.NoError(t, err)

			// The object has no update time, so the hashtree step after the row write fails.
			s := concreteShard(t, shd)
			s.hashtree, err = hashtree.NewHashTree(defaultHashtreeHeightSingleTenant)
			require.NoError(t, err)
			t.Cleanup(func() { s.hashtree = nil }) // drop stops async replication, never started here
			require.ErrorContains(t, tt.write(ctx, shd, obj.ID()), "hashtree")

			universe, release := s.bitmapFactory.GetBitmap()
			defer release()
			assert.False(t, universe.Contains(prev.DocID),
				"the old doc id has no row, and a search keeps one at or above the watermark until reload")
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
				nil, nil, nil, additional.Properties{}, nil, nil, nil)
			return err
		},
		"search by distance": func(t *testing.T, ctx context.Context, shd ShardLike, payload models.Vector) error {
			_, _, err := shd.ObjectVectorSearch(ctx, []models.Vector{payload}, []string{"foo"}, 0.5, -1,
				nil, nil, nil, additional.Properties{}, nil, nil, nil)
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
					shd, idx := testShardWithSettings(t, ctx, class, hnsw.NewDefaultUserConfig(), false, async,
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

// The shard's object count follows every write that creates or deletes an
// object, under concurrent writers too, and a reload seeds the same count.
func TestShard_LiveObjects(t *testing.T) {
	ctx := context.Background()
	const className = "LiveObjects"
	shd, idx := testShard(t, ctx, className)
	shard := underlyingShard(t, shd)
	objs := createRandomObjects(rand.New(rand.NewSource(1)), className, 40, 4)

	requireCount := func(t *testing.T, s *Shard, want int64) {
		t.Helper()
		got, ok := s.liveObjects.get()
		require.True(t, ok, "the count is unknown")
		require.Equal(t, want, got)
		exact, err := s.ObjectCount(ctx)
		require.NoError(t, err)
		require.Equal(t, want, int64(exact), "the count drifted from Bucket.Count")
	}
	put := func(t *testing.T, o *storobj.Object) { require.NoError(t, shd.PutObject(ctx, o)) }
	del := func(t *testing.T, o *storobj.Object) { require.NoError(t, shd.DeleteObject(ctx, o.ID(), time.Time{})) }

	for _, step := range []struct {
		name  string
		write func(t *testing.T)
		want  int64
	}{
		{name: "batch of new objects", want: 30, write: func(t *testing.T) {
			for _, err := range shd.PutObjectBatch(ctx, objs[:30]) {
				require.NoError(t, err)
			}
		}},
		{name: "put of a new object", want: 31, write: func(t *testing.T) { put(t, objs[30]) }},
		{name: "put over a live object", want: 31, write: func(t *testing.T) {
			objs[0].Vector = []float32{1, 2, 3, 4}
			put(t, objs[0])
		}},
		{name: "merge", want: 31, write: func(t *testing.T) {
			require.NoError(t, shd.MergeObject(ctx, objects.MergeDocument{
				Class: className, ID: objs[1].ID(), Vector: []float32{4, 3, 2, 1}, UpdateTime: time.Now().UnixMilli(),
			}))
		}},
		{name: "delete", want: 30, write: func(t *testing.T) { del(t, objs[2]) }},
		{name: "delete of a deleted object", want: 30, write: func(t *testing.T) { del(t, objs[2]) }},
		{name: "batch delete with a deleted and an unknown id", want: 25, write: func(t *testing.T) {
			ids := []strfmt.UUID{objs[2].ID(), strfmt.UUID(uuid.NewString())}
			for _, o := range objs[3:8] {
				ids = append(ids, o.ID())
			}
			for _, res := range shd.DeleteObjectBatch(ctx, ids, time.Time{}, false) {
				require.NoError(t, res.Err)
			}
		}},
		{name: "put of a deleted object", want: 26, write: func(t *testing.T) { put(t, objs[2]) }},
	} {
		t.Run(step.name, func(t *testing.T) {
			step.write(t)
			requireCount(t, shard, step.want)
		})
	}

	t.Run("concurrent writers", func(t *testing.T) {
		var wg sync.WaitGroup
		for w := range 8 {
			wg.Add(1)
			enterrors.GoWrapper(func() {
				defer wg.Done()
				batch := createRandomObjects(rand.New(rand.NewSource(int64(w+2))), className, 10, 4)
				for _, o := range batch {
					assert.NoError(t, shd.PutObject(ctx, o))
				}
				for _, o := range batch[:5] {
					assert.NoError(t, shd.DeleteObject(ctx, o.ID(), time.Time{}))
				}
			}, idx.logger)
		}
		wg.Wait()
		requireCount(t, shard, 26+8*5)
	})

	t.Run("a cancelled load ctx still seeds", func(t *testing.T) {
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		require.NoError(t, shard.seedLiveObjects(cancelled))
		requireCount(t, shard, 26+8*5)
	})

	t.Run("reload seeds the count", func(t *testing.T) {
		require.NoError(t, shard.Shutdown(ctx))
		restored, err := idx.initShard(ctx, shard.name, idx.getClass(), nil, true, true)
		require.NoError(t, err)
		idx.shards.Store(shard.name, restored)
		requireCount(t, underlyingShard(t, restored), 26+8*5)
	})
}

func TestShard_LiveObjectsUnknown(t *testing.T) {
	var unseeded liveObjects
	unseeded.add(1)
	_, ok := unseeded.get()
	require.False(t, ok, "a count never seeded is unknown")

	var negative liveObjects
	negative.seed(0)
	negative.add(-1)
	_, ok = negative.get()
	require.False(t, ok, "a count that went negative is unknown")
	negative.add(1)
	_, ok = negative.get()
	require.False(t, ok, "a count that drifted stays unknown until the next seed")
}

// A cold shard's saved count is trusted only while the objects bucket is as
// the last clean teardown left it, with or without a reused WAL.
func TestShard_SavedObjectCount(t *testing.T) {
	for _, walReuse := range []int64{0, 4096} {
		t.Run(fmt.Sprintf("wal reuse %d", walReuse), func(t *testing.T) {
			testSavedObjectCount(t, walReuse)
		})
	}
}

func testSavedObjectCount(t *testing.T, walReuse int64) {
	ctx := context.Background()
	const className = "SavedObjectCount"
	shd, idx := testShard(t, ctx, className, func(i *Index) { i.Config.MaxReuseWalSize = walReuse })
	shard := underlyingShard(t, shd)
	newObjects := func(seed int64, n int) []*storobj.Object {
		return createRandomObjects(rand.New(rand.NewSource(seed)), className, n, 4)
	}
	for _, err := range shd.PutObjectBatch(ctx, newObjects(1, 5)) {
		require.NoError(t, err)
	}
	countFile := path.Join(shardPath(idx.path(), shard.name), objectCountFile)
	requireSaved := func(t *testing.T, want int64) {
		t.Helper()
		count, ok, err := readObjectCount(idx.path(), shard.name)
		require.NoError(t, err)
		require.True(t, ok, "no saved count")
		require.Equal(t, want, count)
	}
	requireNotSaved := func(t *testing.T) {
		t.Helper()
		_, ok, err := readObjectCount(idx.path(), shard.name)
		require.NoError(t, err)
		require.False(t, ok, "a saved count is trusted")
	}
	reload := func(t *testing.T) {
		t.Helper()
		restored, err := idx.initShard(ctx, shard.name, idx.getClass(), nil, true, true)
		require.NoError(t, err)
		idx.shards.Store(shard.name, restored)
		shard = underlyingShard(t, restored)
	}
	writeOne := func(t *testing.T, seed int64) {
		t.Helper()
		require.NoError(t, shard.PutObject(ctx, newObjects(seed, 1)[0]))
		require.NoError(t, shard.store.WriteWALs())
	}

	require.NoError(t, shard.Shutdown(ctx))
	requireSaved(t, 5)
	wals, err := filepath.Glob(path.Join(shardPathLSM(idx.path(), shard.name), helpers.ObjectsBucketLSM, "*.wal"))
	require.NoError(t, err)
	require.Equal(t, walReuse > 0, len(wals) > 0, "the teardown keeps the WAL only when it is reused")

	t.Run("a load removes it, so a copy of a loaded shard carries none", func(t *testing.T) {
		reload(t)
		_, err := os.Stat(countFile)
		require.ErrorIs(t, err, os.ErrNotExist)
	})
	t.Run("the next teardown saves the new count", func(t *testing.T) {
		writeOne(t, 2)
		require.NoError(t, shard.Shutdown(ctx))
		requireSaved(t, 6)
	})
	t.Run("the startup rebuild's open saves it", func(t *testing.T) {
		require.NoError(t, os.Remove(countFile))
		_, closeShard, err := idx.openUnloadedShard(ctx, idx.getClass(), shard.name, idx.bucketLoadLimiter)
		require.NoError(t, err)
		require.NoError(t, closeShard())
		requireSaved(t, 6)
	})
	t.Run("an unknown count removes the saved one", func(t *testing.T) {
		reload(t)
		shard.liveObjects.known.Store(false)
		writeOne(t, 3)
		require.NoError(t, shard.Shutdown(ctx))
		_, err := os.Stat(countFile)
		require.ErrorIs(t, err, os.ErrNotExist)
	})
	t.Run("a file of another version is ignored", func(t *testing.T) {
		require.NoError(t, writeObjectCount(idx.path(), shard.name, 7))
		requireSaved(t, 7)
		buf, err := os.ReadFile(countFile)
		require.NoError(t, err)
		buf[0]++
		require.NoError(t, os.WriteFile(countFile, buf, 0o644))
		requireNotSaved(t)
	})
	t.Run("a flipped count byte is ignored", func(t *testing.T) {
		require.NoError(t, writeObjectCount(idx.path(), shard.name, 7))
		buf, err := os.ReadFile(countFile)
		require.NoError(t, err)
		buf[1] ^= 1
		require.NoError(t, os.WriteFile(countFile, buf, 0o644))
		requireNotSaved(t)
	})
	t.Run("a torn file is ignored", func(t *testing.T) {
		require.NoError(t, os.WriteFile(countFile, []byte{1, 2, 3}, 0o644))
		requireNotSaved(t)
	})
	t.Run("a load that cannot remove it fails", func(t *testing.T) {
		require.NoError(t, os.RemoveAll(countFile))
		// a folder in its place, which cannot be removed
		require.NoError(t, os.MkdirAll(path.Join(countFile, "blocked"), 0o755))
		_, err := idx.initShard(ctx, shard.name, idx.getClass(), nil, true, true)
		require.Error(t, err)

		require.NoError(t, os.RemoveAll(countFile))
		reload(t)
		require.NoError(t, shard.Shutdown(ctx))
		requireSaved(t, 7)
	})
	for _, file := range []string{"segment-1.db", "segment-1_2.db.tmp"} {
		t.Run("a new "+file+" leaves it untrusted", func(t *testing.T) {
			require.NoError(t, writeObjectCount(idx.path(), shard.name, 7))
			requireSaved(t, 7)
			segment := path.Join(shardPathLSM(idx.path(), shard.name), helpers.ObjectsBucketLSM, file)
			require.NoError(t, os.WriteFile(segment, []byte{1}, 0o644))
			requireNotSaved(t)
		})
	}
}

// A count at load that panics on a corrupt segment leaves the count unknown
// instead of failing the load.
func TestRecoverPanic(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count func() (int, error)
		want  int
		err   string
	}{
		{name: "a count", count: func() (int, error) { return 7, nil }, want: 7},
		{name: "an error", count: func() (int, error) { return 0, errors.New("unreadable") }, err: "unreadable"},
		{name: "a panic", count: func() (int, error) { panic("index out of range") }, err: "panic: index out of range"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := recoverPanic(tc.count)
			if tc.err != "" {
				require.EqualError(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, n)
		})
	}
}

// A shard with no trusted saved count is counted by opening only its objects
// bucket, never while an instance exists or the shard is busy.
func TestIndex_BackfillObjectCount(t *testing.T) {
	for _, walReuse := range []int64{0, 4096} {
		t.Run(fmt.Sprintf("wal reuse %d", walReuse), func(t *testing.T) {
			testBackfillObjectCount(t, walReuse)
		})
	}
}

func testBackfillObjectCount(t *testing.T, walReuse int64) {
	ctx := context.Background()
	const className = "BackfillObjectCount"
	shd, idx := testShard(t, ctx, className, func(i *Index) { i.Config.MaxReuseWalSize = walReuse })
	name := shd.Name()
	for _, err := range shd.PutObjectBatch(ctx, createRandomObjects(rand.New(rand.NewSource(1)), className, 7, 4)) {
		require.NoError(t, err)
	}
	requireNotBackfilled := func(t *testing.T) {
		t.Helper()
		_, ok, err := idx.backfillObjectCount(ctx, name, time.Now().Add(time.Minute))
		require.NoError(t, err)
		require.False(t, ok)
	}

	t.Run("a loaded shard is not backfilled", requireNotBackfilled)
	require.NoError(t, shd.Shutdown(ctx))

	lazy := NewLazyLoadShard(ctx, nil, name, idx, idx.getClass(), idx.centralJobQueue,
		nil, idx.shardLoadLimiter, idx.shardReindexer, false, idx.bitmapBufPool)
	for _, tc := range []struct {
		name  string
		lazy  *LazyLoadShard
		setup func()
	}{
		{name: "an unloaded lazy shard", lazy: lazy, setup: func() { idx.shards.Store(name, lazy) }},
		{name: "a COLD tenant", setup: func() { idx.shards.LoadAndDelete(name) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.setup()
			require.NoError(t, os.Remove(path.Join(shardPath(idx.path(), name), objectCountFile)))

			t.Run("busy creating the shard", func(t *testing.T) {
				idx.shardCreateLocks.Lock(name)
				defer idx.shardCreateLocks.Unlock(name)
				requireNotBackfilled(t)
			})
			if tc.lazy != nil {
				t.Run("busy loading the shard", func(t *testing.T) {
					tc.lazy.mutex.Lock()
					defer tc.lazy.mutex.Unlock()
					requireNotBackfilled(t)
				})
				t.Run("a load queued on the shard is announced", func(t *testing.T) {
					loaded := make(chan error, 1)
					tc.lazy.mutex.Lock()
					tc.lazy.loadBlocked, tc.lazy.loadBlockedErr = true, errors.New("blocked") // so it fails instead of loading
					enterrors.GoWrapper(func() {
						_, _, err := tc.lazy.loadIfCold(ctx)
						loaded <- err
					}, idx.logger)
					assert.Eventually(t, func() bool { return tc.lazy.loadWaiters.Load() == 1 }, 5*time.Second, time.Millisecond)
					tc.lazy.mutex.Unlock()
					require.Error(t, <-loaded)
					tc.lazy.loadBlocked, tc.lazy.loadBlockedErr = false, nil
				})
				t.Run("a load waits for the shard", func(t *testing.T) {
					tc.lazy.loadWaiters.Add(1)
					defer tc.lazy.loadWaiters.Add(-1)
					requireNotBackfilled(t)
				})
				t.Run("loading is blocked", func(t *testing.T) {
					tc.lazy.loadBlocked = true
					defer func() { tc.lazy.loadBlocked = false }()
					requireNotBackfilled(t)
				})
			}

			count, ok, err := idx.backfillObjectCount(ctx, name, time.Now().Add(time.Minute))
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, int64(7), count)
			saved, ok, err := readObjectCount(idx.path(), name)
			require.NoError(t, err)
			require.True(t, ok, "the backfill saves the count")
			require.Equal(t, int64(7), saved)
			require.False(t, lazy.isLoaded())
			if tc.lazy != nil {
				require.Equal(t, int64(7), tc.lazy.coldCount.Load(), "the cold count is the exact one")
			}
		})
	}

	t.Run("not under disk pressure or in a suspended namespace", func(t *testing.T) {
		require.NoError(t, os.Remove(path.Join(shardPath(idx.path(), name), objectCountFile)))
		idx.db.resourceScanState.isReadOnly.Store(true)
		requireNotBackfilled(t)
		idx.db.resourceScanState.isReadOnly.Store(false)

		namespace, exister := idx.namespace, idx.namespacesExister
		idx.namespace, idx.namespacesExister = "alpha", existerWithState(t, api.NamespaceStateSuspended)
		requireNotBackfilled(t)
		idx.namespace, idx.namespacesExister = namespace, exister
		_, ok, err := readObjectCount(idx.path(), name)
		require.NoError(t, err)
		require.False(t, ok, "nothing was opened")
	})

	t.Run("a count its teardown cannot save is a failure", func(t *testing.T) {
		countFile := path.Join(shardPath(idx.path(), name), objectCountFile)
		require.NoError(t, os.RemoveAll(countFile))
		// a folder in the count file's place, which the teardown can neither replace nor remove
		require.NoError(t, os.MkdirAll(path.Join(countFile, "blocked"), 0o755))
		_, ok, err := idx.backfillObjectCount(ctx, name, time.Now().Add(time.Minute))
		require.Error(t, err)
		require.False(t, ok)
		require.NoError(t, os.RemoveAll(countFile))
	})

	t.Run("a shard with no folder is not created", func(t *testing.T) {
		count, ok, err := idx.backfillObjectCount(ctx, "never-created", time.Now().Add(time.Minute))
		require.NoError(t, err)
		require.True(t, ok)
		require.Zero(t, count)
		_, err = os.Stat(shardPath(idx.path(), "never-created"))
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("only a shard it opens takes memory mappings", func(t *testing.T) {
		t.Setenv("MAX_MEMORY_MAPPINGS", "0")
		monitor := idx.db.memMonitor
		idx.db.memMonitor = memwatch.NewMonitor(func() int64 { return 0 }, func(int64) int64 { return 100 }, 1.0)
		defer func() { idx.db.memMonitor = monitor }()

		count, ok, err := idx.backfillObjectCount(ctx, "never-created", time.Now().Add(time.Minute))
		require.NoError(t, err)
		require.True(t, ok, "an empty shard needs no mappings")
		require.Zero(t, count)
		requireNotBackfilled(t)
	})

	t.Run("counts without a readable counter or a version file", func(t *testing.T) {
		dir := shardPath(idx.path(), name)
		for _, counter := range [][]byte{make([]byte, 8), {1, 2, 3}} {
			require.NoError(t, os.WriteFile(path.Join(dir, "indexcount"), counter, 0o644))
			require.NoError(t, os.Remove(path.Join(dir, "version")))
			count, ok, err := idx.backfillObjectCount(ctx, name, time.Now().Add(time.Minute))
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, int64(7), count)
			versioner, err := newShardVersioner(path.Join(dir, "version"), false)
			require.NoError(t, err)
			require.Equal(t, uint16(1), versioner.Version(), "a shard with data and no version file is a legacy one")
		}
	})

	t.Run("a backfill keeps no mappings reserved once it returns", func(t *testing.T) {
		t.Setenv("MAX_MEMORY_MAPPINGS", "5")
		monitor := idx.db.memMonitor
		idx.db.memMonitor = memwatch.NewMonitor(func() int64 { return 0 }, func(int64) int64 { return 100 }, 1.0)
		defer func() { idx.db.memMonitor = monitor }()
		for range 2 {
			_, ok, err := idx.backfillObjectCount(ctx, name, time.Now().Add(time.Minute))
			require.NoError(t, err)
			require.True(t, ok)
		}
	})
}

// A backfill that finds a lazy shard loaded never shows it to readers as
// unloaded, so a walk over loaded shards, such as addProperty's, sees it.
func TestIndex_BackfillObjectCountKeepsLoadedShardLoaded(t *testing.T) {
	ctx := context.Background()
	const className = "BackfillLoaded"
	shd, idx := testShard(t, ctx, className)
	name := shd.Name()
	require.NoError(t, shd.Shutdown(ctx))
	lazy := NewLazyLoadShard(ctx, nil, name, idx, idx.getClass(), idx.centralJobQueue,
		nil, idx.shardLoadLimiter, idx.shardReindexer, false, idx.bitmapBufPool)
	idx.shards.Store(name, lazy)
	lazy.mustLoad(ctx)
	t.Cleanup(func() { require.NoError(t, lazy.Shutdown(ctx)) })

	stop := make(chan struct{})
	done := make(chan error, 1)
	enterrors.GoWrapper(func() {
		for {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			if _, ok, err := idx.backfillObjectCount(ctx, name, time.Now().Add(time.Minute)); err != nil || ok {
				done <- fmt.Errorf("a loaded shard was backfilled: ok %v, err %w", ok, err)
				return
			}
		}
	}, idx.logger)
	unloaded := 0
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); {
		if !lazy.isLoaded() {
			unloaded++
		}
	}
	close(stop)
	require.NoError(t, <-done)
	require.Zero(t, unloaded, "readers saw the loaded shard as unloaded")
}

// A backfill holds no lock while it waits for a bucket permit, checks again
// after that wait whether it may open the shard, and readers of a lazy shard it
// holds take it as cold instead of waiting for it, with or without an unloader.
func TestIndex_BackfillObjectCountLeavesReadersAlone(t *testing.T) {
	for _, tc := range []struct {
		name     string
		unloader ShardUnloader
	}{
		{name: "with an unloader", unloader: newFakeShardUnloader()},
		{name: "without an unloader"},
	} {
		t.Run(tc.name, func(t *testing.T) { testBackfillLeavesReadersAlone(t, tc.unloader) })
	}
}

func testBackfillLeavesReadersAlone(t *testing.T, unloader ShardUnloader) {
	ctx := context.Background()
	const className = "BackfillReaders"
	shd, idx := testShard(t, ctx, className)
	name := shd.Name()
	for _, err := range shd.PutObjectBatch(ctx, createRandomObjects(rand.New(rand.NewSource(1)), className, 3, 4)) {
		require.NoError(t, err)
	}
	require.NoError(t, shd.Shutdown(ctx))
	countFile := path.Join(shardPath(idx.path(), name), objectCountFile)
	idx.Config.ShardUnloader = unloader
	lazy := NewLazyLoadShard(ctx, nil, name, idx, idx.getClass(), idx.centralJobQueue,
		nil, idx.shardLoadLimiter, idx.shardReindexer, false, idx.bitmapBufPool)
	idx.shards.Store(name, lazy)

	type result struct {
		count int64
		ok    bool
		err   error
	}
	backfill := func() <-chan result {
		done := make(chan result, 1)
		enterrors.GoWrapper(func() {
			count, ok, err := idx.backfillObjectCount(ctx, name, time.Now().Add(time.Minute))
			done <- result{count, ok, err}
		}, idx.logger)
		return done
	}
	requireReadersAnswer := func(t *testing.T) {
		t.Helper()
		answered := make(chan bool, 1)
		enterrors.GoWrapper(func() {
			_ = lazy.GetStatus()
			loaded := lazy.isLoaded()
			idx.ForEachLoadedShard(func(string, ShardLike) error { return nil })
			answered <- loaded
		}, idx.logger)
		select {
		case loaded := <-answered:
			require.False(t, loaded)
		case <-time.After(5 * time.Second):
			t.Fatal("a reader waits for the backfill")
		}
	}

	t.Run("queued for a bucket permit", func(t *testing.T) {
		require.NoError(t, os.Remove(countFile))
		limiter := loadlimiter.NewLoadLimiter(nil, "backfill_test", 1)
		require.NoError(t, limiter.Acquire(ctx))
		prev := idx.bucketLoadLimiter
		idx.bucketLoadLimiter = limiter
		defer func() { idx.bucketLoadLimiter = prev }()

		done := backfill()
		require.Never(t, func() bool {
			if !idx.shardCreateLocks.TryLock(name) {
				return true
			}
			idx.shardCreateLocks.Unlock(name)
			return false
		}, 200*time.Millisecond, 5*time.Millisecond, "a lock is held while queued")
		requireReadersAnswer(t)

		// the namespace suspends while the backfill waits
		namespace, exister := idx.namespace, idx.namespacesExister
		idx.namespace, idx.namespacesExister = "alpha", existerWithState(t, api.NamespaceStateSuspended)
		limiter.Release()
		res := <-done
		idx.namespace, idx.namespacesExister = namespace, exister
		require.NoError(t, res.err)
		require.False(t, res.ok, "the gates are read again after the wait")
		_, err := os.Stat(countFile)
		require.ErrorIs(t, err, os.ErrNotExist, "the shard was not opened")

		count, ok, err := idx.backfillObjectCount(ctx, name, time.Now().Add(time.Minute))
		require.NoError(t, err)
		require.True(t, ok, "it opens once the namespace is active again")
		require.Equal(t, int64(3), count)
	})

	t.Run("no bucket permit in time", func(t *testing.T) {
		require.NoError(t, os.Remove(countFile))
		limiter := loadlimiter.NewLoadLimiter(nil, "backfill_test", 1)
		require.NoError(t, limiter.Acquire(ctx))
		release := sync.OnceFunc(limiter.Release)
		defer release()
		prev := idx.bucketLoadLimiter
		idx.bucketLoadLimiter = limiter
		defer func() { idx.bucketLoadLimiter = prev }()

		done := make(chan result, 1)
		enterrors.GoWrapper(func() {
			count, ok, err := idx.backfillObjectCount(ctx, name, time.Now().Add(50*time.Millisecond))
			done <- result{count, ok, err}
		}, idx.logger)
		var res result
		select {
		case res = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the backfill waits for a permit past its time")
		}
		require.NoError(t, res.err, "a load storm is not a failure")
		require.False(t, res.ok, "the shard is left for a later pass")
		_, err := os.Stat(countFile)
		require.ErrorIs(t, err, os.ErrNotExist, "the shard was not opened")

		release()
		count, ok, err := idx.backfillObjectCount(ctx, name, time.Now().Add(time.Minute))
		require.NoError(t, err)
		require.True(t, ok, "the next pass counts it")
		require.Equal(t, int64(3), count)
	})

	t.Run("parked in the open while a request loads the shard", func(t *testing.T) {
		require.NoError(t, os.Remove(countFile))
		sidecars, err := filepath.Glob(path.Join(shardPathLSM(idx.path(), name), helpers.ObjectsBucketLSM, "*.cna"))
		require.NoError(t, err)
		require.Len(t, sidecars, 1)
		// opening it blocks, like a hung disk, until a writer answers with an invalid sidecar
		require.NoError(t, os.Remove(sidecars[0]))
		require.NoError(t, syscall.Mkfifo(sidecars[0], 0o600))
		// Answers only a parked reader. Repeated, since a signal can restart the reader's open after the answer.
		answer := func() {
			if w, err := os.OpenFile(sidecars[0], os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
				_ = w.Close()
			}
		}
		t.Cleanup(answer)

		done := backfill()
		require.Eventually(t, func() bool { return lazy.unloadPhase.Load() == unloadPhaseTearing },
			5*time.Second, time.Millisecond)
		requireReadersAnswer(t)
		loaded := make(chan error, 1)
		enterrors.GoWrapper(func() {
			_, _, err := lazy.loadIfCold(ctx)
			loaded <- err
		}, idx.logger)

		// the request's load may open the sidecar too, so answer until both end
		var res result
		var loadErr error
		backfilled, requested := false, false
		require.Eventually(t, func() bool {
			answer()
			select {
			case res = <-done:
				backfilled = true
			case loadErr = <-loaded:
				requested = true
			default:
			}
			return backfilled && requested
		}, 30*time.Second, 5*time.Millisecond, "the backfill and the request end once answered")
		require.NoError(t, res.err)
		require.True(t, res.ok)
		require.Equal(t, int64(3), res.count)

		require.NoError(t, loadErr, "the request loads the shard after the backfill")
		live, ok := lazy.currentShard().liveObjects.get()
		require.True(t, ok)
		require.Equal(t, int64(3), live)
	})
}

// schemaWithState answers Read for one class with a fixed sharding state.
type schemaWithState struct {
	local.SchemaReader
	class string
	state func() *sharding.State
}

func (r schemaWithState) Read(class string, retry bool, read func(*models.Class, *sharding.State) error) error {
	if class != r.class {
		return r.SchemaReader.Read(class, retry, read)
	}
	return read(nil, r.state())
}

// The object counter publishes each local HOT or COLD shard's exact count, so
// reading counts never counts, and backfills cold shards it cannot count.
func TestObjectCounter(t *testing.T) {
	ctx := context.Background()
	const className = "ObjectCounter"
	shd, idx := testShard(t, ctx, className)
	name := shd.Name()
	for _, err := range shd.PutObjectBatch(ctx, createRandomObjects(rand.New(rand.NewSource(1)), className, 5, 4)) {
		require.NoError(t, err)
	}
	countFile := path.Join(shardPath(idx.path(), name), objectCountFile)
	node := idx.db.localNodeName

	statuses := map[string]string{
		name:            models.TenantActivityStatusHOT,
		"never-written": models.TenantActivityStatusHOT,
		"frozen":        models.TenantActivityStatusFROZEN,
	}
	idx.schemaReader = schemaWithState{SchemaReader: idx.schemaReader, class: className, state: func() *sharding.State {
		state := &sharding.State{PartitioningEnabled: true, Physical: map[string]sharding.Physical{
			"elsewhere": {Name: "elsewhere", BelongsToNodes: []string{"other-node"}},
		}}
		for tenant, status := range statuses {
			state.Physical[tenant] = sharding.Physical{Name: tenant, BelongsToNodes: []string{node}, Status: status}
		}
		return state
	}}
	idx.db.indexLock.Lock()
	idx.db.indices[idx.ID()] = idx
	idx.db.indexLock.Unlock()
	t.Cleanup(func() {
		idx.db.indexLock.Lock()
		delete(idx.db.indices, idx.ID())
		idx.db.indexLock.Unlock()
	})
	counter := newObjectCounter(idx.db, nil)
	idx.db.objectCounter = counter
	t.Cleanup(func() { idx.db.objectCounter = nil })

	_, ok := localObjectCounts(idx.db, className)
	require.False(t, ok, "nothing is counted before the first pass")
	requireCounts := func(t *testing.T, count int64, uncounted ...string) {
		t.Helper()
		counter.pass(time.Now().Add(time.Minute))
		counts, ok := localObjectCounts(idx.db, className)
		require.True(t, ok)
		require.Len(t, counts, 1, "this node owns every shard")
		want := map[string]int64{"never-written": 0}
		if len(uncounted) == 0 {
			want[name] = count
		}
		require.Equal(t, want, countsOf(counts[node].Buckets))
		require.Equal(t, uncounted, counts[node].Uncounted)
	}

	t.Run("a loaded shard counts live", func(t *testing.T) {
		requireCounts(t, 5)
		require.NoError(t, shd.PutObject(ctx, createRandomObjects(rand.New(rand.NewSource(2)), className, 1, 4)[0]))
		requireCounts(t, 6)
	})
	t.Run("a never-written tenant with an unusable count file counts 0", func(t *testing.T) {
		dir := shardPath(idx.path(), "never-written")
		require.NoError(t, os.MkdirAll(dir, 0o755))
		t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
		otherVersion := make([]byte, objectCountSize)
		otherVersion[0] = objectCountVersion + 1
		stale := make([]byte, objectCountSize)
		stale[0] = objectCountVersion
		for _, raw := range [][]byte{{objectCountVersion, 1, 2}, otherVersion, stale} {
			require.NoError(t, os.WriteFile(path.Join(dir, objectCountFile), raw, 0o644))
			requireCounts(t, 6)
			requireCounts(t, 6)
		}
	})
	t.Run("a loaded shard without a count is uncounted", func(t *testing.T) {
		live := underlyingShard(t, shd)
		live.liveObjects.known.Store(false)
		defer live.liveObjects.known.Store(true)
		requireCounts(t, 0, name)
	})
	require.NoError(t, shd.Shutdown(ctx))

	lazy := NewLazyLoadShard(ctx, nil, name, idx, idx.getClass(), idx.centralJobQueue,
		nil, idx.shardLoadLimiter, idx.shardReindexer, false, idx.bitmapBufPool)
	for _, tc := range []struct {
		name  string
		setup func()
	}{
		{name: "an unloaded lazy shard", setup: func() { idx.shards.Store(name, lazy) }},
		{name: "a COLD tenant", setup: func() {
			idx.shards.LoadAndDelete(name)
			statuses[name] = models.TenantActivityStatusCOLD
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.setup()
			t.Run("counts from its saved count", func(t *testing.T) {
				requireCounts(t, 6)
				requireCounts(t, 6)
			})
			t.Run("a changed count file is checked again", func(t *testing.T) {
				require.NoError(t, writeObjectCount(idx.path(), name, 9))
				requireCounts(t, 9)
			})
			t.Run("a missing count is backfilled, even past the pass's time", func(t *testing.T) {
				require.NoError(t, os.Remove(countFile))
				counter.pass(time.Now().Add(-time.Second))
				counts, _ := localObjectCounts(idx.db, className)
				require.Equal(t, []string{name}, counts[node].Uncounted)
				requireCounts(t, 6)
			})
			t.Run("a load storm leaves it for a later pass", func(t *testing.T) {
				require.NoError(t, os.Remove(countFile))
				limiter := loadlimiter.NewLoadLimiter(nil, "object_counter_test", 1)
				require.NoError(t, limiter.Acquire(ctx))
				release := sync.OnceFunc(limiter.Release)
				defer release()
				prev := idx.bucketLoadLimiter
				idx.bucketLoadLimiter = limiter
				defer func() { idx.bucketLoadLimiter = prev }()

				passed := make(chan struct{})
				enterrors.GoWrapper(func() {
					counter.pass(time.Now().Add(100 * time.Millisecond))
					close(passed)
				}, idx.logger)
				select {
				case <-passed:
				case <-time.After(10 * time.Second):
					t.Fatal("the pass waits for a load permit past the next pass")
				}
				counts, _ := localObjectCounts(idx.db, className)
				require.Equal(t, []string{name}, counts[node].Uncounted)
				release()
				requireCounts(t, 0, name)
				requireCounts(t, 6)
			})
			t.Run("a count that no longer matches its files is backfilled", func(t *testing.T) {
				buf, err := os.ReadFile(countFile)
				require.NoError(t, err)
				buf[1], buf[9] = 99, buf[9]+1
				binary.LittleEndian.PutUint32(buf[17:], crc32.ChecksumIEEE(buf[:17]))
				require.NoError(t, os.WriteFile(countFile, buf, 0o644))
				requireCounts(t, 0, name)
				requireCounts(t, 6)
			})
			require.False(t, lazy.isLoaded(), "counting never loads the shard")
		})
	}

	t.Run("a freeze round trip between passes leaves no stale count", func(t *testing.T) {
		requireCounts(t, 6)
		// activated and written, then uploaded while loaded, as a freeze does
		loaded, err := idx.initShard(ctx, name, idx.getClass(), nil, true, true)
		require.NoError(t, err)
		live := underlyingShard(t, loaded)
		require.NoError(t, live.PutObject(ctx, createRandomObjects(rand.New(rand.NewSource(3)), className, 1, 4)[0]))
		require.NoError(t, live.store.WriteWALs())
		dir := shardPath(idx.path(), name)
		uploaded := t.TempDir()
		require.NoError(t, os.CopyFS(uploaded, os.DirFS(dir)))
		require.NoError(t, loaded.Shutdown(ctx))
		// unfrozen to COLD, from the upload
		require.NoError(t, os.RemoveAll(dir))
		require.NoError(t, os.CopyFS(dir, os.DirFS(uploaded)))
		requireCounts(t, 0, name)
		requireCounts(t, 7)
	})

	t.Run("a FROZEN tenant is not counted", func(t *testing.T) {
		statuses[name] = models.TenantActivityStatusFROZEN
		counter.pass(time.Now().Add(time.Minute))
		counts, ok := localObjectCounts(idx.db, className)
		require.True(t, ok)
		require.Equal(t, map[string]int64{"never-written": 0}, countsOf(counts[node].Buckets))
		require.Empty(t, counts[node].Uncounted)
	})

	t.Run("a shard whose backfill fails waits longer each time", func(t *testing.T) {
		const broken = "broken"
		// a written shard with an objects bucket that cannot open
		lsm := shardPathLSM(idx.path(), broken)
		require.NoError(t, os.MkdirAll(lsm, 0o755))
		t.Cleanup(func() { require.NoError(t, os.RemoveAll(shardPath(idx.path(), broken))) })
		require.NoError(t, os.WriteFile(filepath.Join(lsm, helpers.ObjectsBucketLSM), nil, 0o644))
		written, err := indexcounter.New(shardPath(idx.path(), broken))
		require.NoError(t, err)
		_, err = written.GetAndInc()
		require.NoError(t, err)
		require.NoError(t, written.Close())
		statuses[broken] = models.TenantActivityStatusCOLD
		t.Cleanup(func() { delete(statuses, broken) })

		key := coldShard{index: idx, name: broken}
		var fails []int
		for range 8 {
			counter.pass(time.Now().Add(time.Minute))
			counts, _ := localObjectCounts(idx.db, className)
			require.Equal(t, []string{broken}, counts[node].Uncounted)
			fails = append(fails, counter.retries[key].fails)
		}
		require.Equal(t, []int{1, 1, 2, 2, 2, 2, 3, 3}, fails, "tried on passes 1, 3 and 7")

		delete(statuses, broken)
		counter.pass(time.Now().Add(time.Minute))
		require.NotContains(t, counter.retries, key, "a shard no longer cold drops its retry")
	})
}

// A db configured with an interval counts its shards from startup on.
func TestDB_ObjectCounterRunsFromStartup(t *testing.T) {
	class := &models.Class{Class: "CountedFromStartup", InvertedIndexConfig: invertedConfig()}
	db := openTestDatabase(t, t.TempDir(), singleShardState(), monitoring.GetMetrics(), func(c *Config) {
		c.ObjectCountSyncInterval = configRuntime.NewDynamicValue(time.Millisecond)
	}, nil, class)
	require.Eventually(t, func() bool {
		counts, ok := localObjectCounts(db, class.Class)
		return ok && counts[db.localNodeName] != nil && len(countsOf(counts[db.localNodeName].Buckets)) == 1
	}, 10*time.Second, 10*time.Millisecond)
}

// A runtime change of the interval applies to the wait under way.
func TestDB_ObjectCounterFollowsARuntimeIntervalChange(t *testing.T) {
	class := &models.Class{Class: "CountedOnIntervalChange", InvertedIndexConfig: invertedConfig()}
	interval := configRuntime.NewDynamicValue(time.Hour)
	db := openTestDatabase(t, t.TempDir(), singleShardState(), monitoring.GetMetrics(), func(c *Config) {
		c.ObjectCountSyncInterval = interval
	}, nil, class)
	counted := func(want int64) func() bool {
		return func() bool {
			counts, ok := localObjectCounts(db, class.Class)
			own := counts[db.localNodeName]
			return ok && own != nil && slices.Equal(slices.Collect(maps.Values(countsOf(own.Buckets))), []int64{want})
		}
	}
	require.Eventually(t, counted(0), 10*time.Second, 10*time.Millisecond, "the pass at startup")

	obj := &models.Object{Class: class.Class, ID: strfmt.UUID(uuid.NewString())}
	require.NoError(t, db.PutObject(context.Background(), obj, nil, nil, nil, nil, 0))
	interval.SetValue(time.Second)
	require.Eventually(t, counted(1), 10*time.Second, 10*time.Millisecond, "a pass within the new interval")
}

// A pass that panics does not stop the counter.
func TestObjectCounter_SurvivesAPanickingPass(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	ctx := context.Background()
	const className = "ObjectCounterPanic"
	shd, idx := testShard(t, ctx, className)
	panics := true
	idx.schemaReader = schemaWithState{SchemaReader: idx.schemaReader, class: className, state: func() *sharding.State {
		if panics {
			panic("a broken sharding state")
		}
		return &sharding.State{Physical: map[string]sharding.Physical{
			shd.Name(): {Name: shd.Name(), BelongsToNodes: []string{idx.db.localNodeName}},
		}}
	}}
	idx.db.indexLock.Lock()
	idx.db.indices[idx.ID()] = idx
	idx.db.indexLock.Unlock()
	t.Cleanup(func() {
		idx.db.indexLock.Lock()
		delete(idx.db.indices, idx.ID())
		idx.db.indexLock.Unlock()
	})
	counter := newObjectCounter(idx.db, nil)

	require.NotPanics(t, func() { counter.recoveredPass(time.Now().Add(time.Minute)) })
	panics = false
	counter.recoveredPass(time.Now().Add(time.Minute))
	counts := *counter.counts.Load()
	require.Equal(t, map[string]int64{shd.Name(): 0}, countsOf(counts[className][idx.db.localNodeName].Buckets))
}

// localObjectCounts is db's count of class as of its counter's last pass.
func localObjectCounts(db *DB, class string) (LocalObjectCounts, bool) {
	counts, ok := (*db.objectCounter.counts.Load())[class]
	return counts, ok
}

// countsOf is every shard's count in b.
func countsOf(b objectcount.Buckets) map[string]int64 {
	all := map[string]int64{}
	for _, bucket := range b {
		for shard, count := range bucket.Shards {
			all[shard] = count
		}
	}
	return all
}

// nodeNames resolves every node to a host of the same name.
type nodeNames struct{}

func (nodeNames) NodeHostname(name string) (string, bool) { return name, true }

type reply func(ctx context.Context) (objectcount.Response, error)

// scriptedObjectCounts answers each pull with the next scripted reply.
type scriptedObjectCounts struct {
	FakeRemoteNodeClient
	hosts    []string
	requests []objectcount.Request
	replies  []reply
}

func (s *scriptedObjectCounts) GetObjectCounts(ctx context.Context, host string, req objectcount.Request) (objectcount.Response, error) {
	s.hosts = append(s.hosts, host)
	s.requests = append(s.requests, req)
	next := s.replies[0]
	s.replies = s.replies[1:]
	return next(ctx)
}

// A shard's owner, one of its replicas, pulls the shard's count from the
// other replicas, which answer from their last pass with the buckets of
// counts that changed.
func TestObjectCounter_OwnersAndPull(t *testing.T) {
	ctx := context.Background()
	const className = "ObjectCounterOwners"
	shd, idx := testShard(t, ctx, className)
	name := shd.Name()
	for _, err := range shd.PutObjectBatch(ctx, createRandomObjects(rand.New(rand.NewSource(1)), className, 5, 4)) {
		require.NoError(t, err)
	}
	node := idx.db.localNodeName
	// replicaOf is a node holding shard with this node, owning it unless this node does
	replicaOf := func(shard string, localOwns bool) string {
		for i := 0; ; i++ {
			peer := fmt.Sprintf("%s-replica-%d", shard, i)
			if (objectcount.Owner(shard, []string{node, peer}) == node) == localOwns {
				return peer
			}
		}
	}
	mine, theirs := replicaOf(name, true), replicaOf("theirs", false)
	replicas := map[string][]string{name: {mine, node}, "theirs": {node, theirs}, "solo": {node}}
	idx.schemaReader = schemaWithState{SchemaReader: idx.schemaReader, class: className, state: func() *sharding.State {
		state := &sharding.State{Physical: map[string]sharding.Physical{}}
		for shard, nodes := range replicas {
			state.Physical[shard] = sharding.Physical{Name: shard, BelongsToNodes: nodes}
		}
		return state
	}}
	idx.db.indexLock.Lock()
	idx.db.indices[idx.ID()] = idx
	idx.db.indexLock.Unlock()
	t.Cleanup(func() {
		idx.db.indexLock.Lock()
		delete(idx.db.indices, idx.ID())
		idx.db.indexLock.Unlock()
	})
	peer := &scriptedObjectCounts{}
	remoteNode := idx.db.remoteNode
	idx.db.remoteNode = sharding.NewRemoteNode(nodeNames{}, peer)
	counter := newObjectCounter(idx.db, nil)
	idx.db.objectCounter = counter
	t.Cleanup(func() { idx.db.objectCounter, idx.db.remoteNode = nil, remoteNode })
	pass := func(replies ...reply) {
		peer.replies = replies
		counter.pass(time.Now().Add(time.Minute))
		require.Empty(t, peer.replies, "every peer was pulled")
	}
	answer := func(resp objectcount.Response, err error) reply {
		return func(context.Context) (objectcount.Response, error) { return resp, err }
	}
	pulled := func() map[string]int64 { return countsOf(idx.db.objectCounter.pulled[mine][className]) }
	theirCounts := func(count int64) objectcount.Response {
		b := objectcount.NewBuckets([]objectcount.Entry{{Shard: name, Count: count}})
		return objectcount.Response{className: {Buckets: len(b), Changed: b.Changed(nil)}}
	}

	var whilePulled objectcount.Total
	var answering bool
	pass(func(context.Context) (objectcount.Response, error) {
		whilePulled, answering = idx.db.ObjectCountTotal(className)
		return theirCounts(7), nil
	})
	require.True(t, answering, "it answers for its total before its first pull ends")
	require.Equal(t, objectcount.Total{Count: 5, Counted: 2}, whilePulled, "its own counts until then")
	counts, ok := localObjectCounts(idx.db, className)
	require.True(t, ok)
	require.Equal(t, map[string]int64{name: 5, "solo": 0}, countsOf(counts[node].Buckets))
	require.Equal(t, map[string]int64{"theirs": 0}, countsOf(counts[theirs].Buckets))
	require.Equal(t, []string{mine}, peer.hosts, "only the replicas of the shards this node owns are pulled")
	require.Equal(t, objectcount.Request{Owner: node, ETags: map[string][]uint64{}}, peer.requests[0])
	require.Equal(t, map[string]int64{name: 7}, pulled())

	t.Run("a peer answers from its last pass, only for the owner's shards", func(t *testing.T) {
		owned := counts[theirs].Buckets
		require.Equal(t, objectcount.Response{className: {Buckets: 1, Changed: owned.Changed(nil)}},
			idx.db.PeerObjectCounts(objectcount.Request{Owner: theirs}))
		require.Equal(t, objectcount.Response{className: {Buckets: 1}},
			idx.db.PeerObjectCounts(objectcount.Request{Owner: theirs, ETags: map[string][]uint64{className: owned.ETags()}}))
		require.Empty(t, idx.db.PeerObjectCounts(objectcount.Request{Owner: mine}), "it owns nothing here")
		require.Equal(t, objectcount.Response{className: {Buckets: 1, Changed: owned.Changed(nil)}},
			idx.db.PeerObjectCounts(objectcount.Request{Owner: theirs, Collection: className}))
		require.Empty(t, idx.db.PeerObjectCounts(objectcount.Request{Owner: theirs, Collection: "Other"}))
	})
	t.Run("the owner's total takes each owned shard's max over its replicas", func(t *testing.T) {
		total, ok := idx.db.ObjectCountTotal(className)
		require.True(t, ok)
		require.Equal(t, objectcount.Total{Count: 7, Counted: 2}, total, "the peer's 7 over this node's 5, and solo's 0")
		_, ok = idx.db.ObjectCountTotal("Other")
		require.False(t, ok, "not a collection this node counted")
	})
	t.Run("a count changes only its owner's ETags", func(t *testing.T) {
		require.NoError(t, shd.PutObject(ctx, createRandomObjects(rand.New(rand.NewSource(2)), className, 1, 4)[0]))
		pass(answer(objectcount.Response{className: {Buckets: 1}}, nil))
		after, _ := localObjectCounts(idx.db, className)
		require.NotEqual(t, counts[node].Buckets.ETags(), after[node].Buckets.ETags())
		require.Equal(t, counts[theirs].Buckets.ETags(), after[theirs].Buckets.ETags())
	})
	t.Run("the owner sends the ETags it has and keeps unchanged buckets", func(t *testing.T) {
		pass(answer(objectcount.Response{className: {Buckets: 1}}, nil))
		require.Equal(t, map[string][]uint64{className: {theirCounts(7)[className].Changed[0].ETag}},
			peer.requests[len(peer.requests)-1].ETags)
		require.Equal(t, map[string]int64{name: 7}, pulled())
	})
	t.Run("a changed bucket replaces the owner's", func(t *testing.T) {
		pass(answer(theirCounts(8), nil))
		require.Equal(t, map[string]int64{name: 8}, pulled())
	})
	t.Run("a collection the peer no longer answers for is dropped", func(t *testing.T) {
		pass(answer(objectcount.Response{}, nil))
		require.Empty(t, pulled())
		pass(answer(theirCounts(8), nil))
	})
	t.Run("a failing peer is left out, then sends only what changed", func(t *testing.T) {
		pass(answer(nil, errors.New("404: an older peer")))
		require.Empty(t, idx.db.objectCounter.pulled)
		pass(answer(objectcount.Response{className: {Buckets: 1}}, nil))
		require.Equal(t, map[string][]uint64{className: {theirCounts(8)[className].Changed[0].ETag}},
			peer.requests[len(peer.requests)-1].ETags, "the ETags of the counts it had")
		require.Equal(t, map[string]int64{name: 8}, pulled())
	})
	t.Run("a broken answer fails the peer", func(t *testing.T) {
		pass(answer(objectcount.Response{className: {Buckets: 3}}, nil))
		require.Empty(t, idx.db.objectCounter.pulled)
	})
	t.Run("a peer that does not answer ends its pull by the next pass", func(t *testing.T) {
		started := time.Now()
		peer.replies = []reply{func(ctx context.Context) (objectcount.Response, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		counter.pass(time.Now().Add(100 * time.Millisecond))
		require.Less(t, time.Since(started), 10*time.Second)
		require.Empty(t, idx.db.objectCounter.pulled)
	})
	t.Run("a replica that no longer shares an owned shard is not pulled", func(t *testing.T) {
		replicas[name] = []string{node}
		pass()
		require.Empty(t, idx.db.objectCounter.pulled)
		require.Empty(t, counter.held, "nor kept")
	})
}

func TestOwnedTotals(t *testing.T) {
	const node, peer, other, class = "node", "peer", "other", "C"
	owned := func(counts map[string]int64, uncounted ...string) LocalObjectCounts {
		var entries []objectcount.Entry
		for shard, count := range counts {
			entries = append(entries, objectcount.Entry{Shard: shard, Count: count})
		}
		return LocalObjectCounts{node: {Buckets: objectcount.NewBuckets(entries), Uncounted: uncounted}}
	}
	peerHas := func(counts map[string]int64) map[string]peerCounts {
		var entries []objectcount.Entry
		for shard, count := range counts {
			entries = append(entries, objectcount.Entry{Shard: shard, Count: count})
		}
		return map[string]peerCounts{peer: {class: objectcount.NewBuckets(entries)}}
	}
	for _, tc := range []struct {
		name  string
		local LocalObjectCounts
		peers map[string]peerCounts
		want  objectcount.Total
	}{
		{name: "its own count without peers", local: owned(map[string]int64{"a": 5}), want: objectcount.Total{Count: 5, Counted: 1}},
		{name: "a peer's higher count", local: owned(map[string]int64{"a": 5}), peers: peerHas(map[string]int64{"a": 7}), want: objectcount.Total{Count: 7, Counted: 1}},
		{name: "its own higher count", local: owned(map[string]int64{"a": 5}), peers: peerHas(map[string]int64{"a": 3}), want: objectcount.Total{Count: 5, Counted: 1}},
		{name: "a peer counts a shard it has not", local: owned(nil, "a"), peers: peerHas(map[string]int64{"a": 3}), want: objectcount.Total{Count: 3, Counted: 1}},
		{name: "a shard no replica counted", local: owned(nil, "a"), want: objectcount.Total{Uncounted: 1}},
		{name: "a peer's count of a shard it does not own here", local: owned(map[string]int64{"a": 5}), peers: peerHas(map[string]int64{"b": 9}), want: objectcount.Total{Count: 5, Counted: 1}},
		{name: "another node's shards", local: LocalObjectCounts{other: {Buckets: objectcount.NewBuckets([]objectcount.Entry{{Shard: "a", Count: 5}})}}, want: objectcount.Total{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			totals := ownedTotals(node, map[string]LocalObjectCounts{class: tc.local}, tc.peers)
			require.Equal(t, map[string]objectcount.Total{class: tc.want}, totals)
		})
	}
}

type totalAnswer func(ctx context.Context) (objectcount.Total, error)

// clusterObjectCounts answers each node's total, and its counts of each owner's shards.
type clusterObjectCounts struct {
	FakeRemoteNodeClient
	totals  map[string]totalAnswer
	counts  map[string]map[string]map[string]int64 // by node, then owner
	stalls  map[string]bool                        // "node for owner" requests that never answer
	mu      sync.Mutex
	asked   []string // the nodes asked for an owner's counts of a collection
	totaled []string // the nodes asked for their totals
}

func (c *clusterObjectCounts) GetObjectCountTotal(ctx context.Context, host string, _ objectcount.TotalRequest) (objectcount.Total, error) {
	c.mu.Lock()
	c.totaled = append(c.totaled, host)
	c.mu.Unlock()
	answer, ok := c.totals[host]
	if !ok {
		return objectcount.Total{}, errors.New("404: not counted here yet")
	}
	return answer(ctx)
}

func (c *clusterObjectCounts) GetObjectCounts(ctx context.Context, host string, req objectcount.Request) (objectcount.Response, error) {
	if req.Collection != "" {
		c.mu.Lock()
		c.asked = append(c.asked, host+" for "+req.Owner)
		c.mu.Unlock()
	}
	if c.stalls[host+" for "+req.Owner] {
		<-ctx.Done()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	counts, ok := c.counts[host][req.Owner]
	if !ok {
		return nil, errors.New("404: an older node")
	}
	var entries []objectcount.Entry
	for shard, count := range counts {
		entries = append(entries, objectcount.Entry{Shard: shard, Count: count})
	}
	b := objectcount.NewBuckets(entries)
	return objectcount.Response{"ObjectCountTotal": {Buckets: len(b), Changed: b.Changed(nil)}}, nil
}

// A collection's total sums what each node holding its shards answers for the
// shards it owns. For a node that does not answer, the others send their
// counts of the shards it owns, and each counts with its max.
func TestDB_TotalDistinctObjectCount(t *testing.T) {
	ctx := context.Background()
	const className = "ObjectCountTotal"
	shd, idx := testShard(t, ctx, className)
	name := shd.Name()
	for _, err := range shd.PutObjectBatch(ctx, createRandomObjects(rand.New(rand.NewSource(1)), className, 5, 4)) {
		require.NoError(t, err)
	}
	node := idx.db.localNodeName
	var p1 string
	for i := 0; p1 == "" || objectcount.Owner(name, []string{node, p1}) != node; i++ {
		p1 = fmt.Sprintf("p1-%d", i)
	}
	ownedBy := func(prefix, owner string, replicas ...string) string {
		for i := 0; ; i++ {
			if shard := fmt.Sprintf("%s-%d", prefix, i); objectcount.Owner(shard, replicas) == owner {
				return shard
			}
		}
	}
	b, c := ownedBy("b", "p2", p1, "p2"), ownedBy("c", "p2", p1, "p2", "p3")
	var schemaReads atomic.Int32
	idx.schemaReader = schemaWithState{SchemaReader: idx.schemaReader, class: className, state: func() *sharding.State {
		schemaReads.Add(1)
		return &sharding.State{Physical: map[string]sharding.Physical{
			name:     {Name: name, BelongsToNodes: []string{node, p1}},
			b:        {Name: b, BelongsToNodes: []string{p1, "p2"}},
			c:        {Name: c, BelongsToNodes: []string{p1, "p2", "p3"}},
			"frozen": {Name: "frozen", BelongsToNodes: []string{"p2"}, Status: models.TenantActivityStatusFROZEN},
			"orphan": {Name: "orphan"},
		}}
	}}
	idx.db.indexLock.Lock()
	idx.db.indices[idx.ID()] = idx
	idx.db.indexLock.Unlock()
	t.Cleanup(func() {
		idx.db.indexLock.Lock()
		delete(idx.db.indices, idx.ID())
		idx.db.indexLock.Unlock()
	})
	cluster := &clusterObjectCounts{counts: map[string]map[string]map[string]int64{p1: {node: {name: 7}}}}
	remoteNode := idx.db.remoteNode
	idx.db.remoteNode = sharding.NewRemoteNode(nodeNames{}, cluster)
	counter := newObjectCounter(idx.db, nil)
	idx.db.objectCounter = counter
	t.Cleanup(func() { idx.db.objectCounter, idx.db.remoteNode = nil, remoteNode })
	counter.pass(time.Now().Add(time.Minute))
	own, ok := idx.db.ObjectCountTotal(className)
	require.True(t, ok)
	require.Equal(t, objectcount.Total{Count: 7, Counted: 1}, own, "the peer's 7 over this node's 5")

	answers := func(total objectcount.Total) totalAnswer {
		return func(context.Context) (objectcount.Total, error) { return total, nil }
	}
	hangs := func(ctx context.Context) (objectcount.Total, error) {
		<-ctx.Done()
		return objectcount.Total{}, ctx.Err()
	}
	none := answers(objectcount.Total{})
	for _, tc := range []struct {
		name           string
		totals         map[string]totalAnswer
		counts         map[string]map[string]map[string]int64
		stalls         map[string]bool
		localUncounted bool
		noView         bool
		want           TotalObjectCount
		wantAsked      []string
	}{
		{
			name:   "every node answers for the shards it owns",
			totals: map[string]totalAnswer{p1: none, "p2": answers(objectcount.Total{Count: 13, Counted: 2}), "p3": none},
			want:   TotalObjectCount{Count: 20, MissingShards: 1},
		},
		{
			name:   "a shard no replica counted yet",
			totals: map[string]totalAnswer{p1: none, "p2": answers(objectcount.Total{Count: 4, Counted: 1, Uncounted: 1}), "p3": none},
			want:   TotalObjectCount{Count: 11, UncountedShards: 1, MissingShards: 1},
		},
		{
			name:      "the other replicas answer for a node that does not, each shard with its max",
			totals:    map[string]totalAnswer{p1: none, "p3": none},
			counts:    map[string]map[string]map[string]int64{p1: {"p2": {b: 4, c: 6}}, "p3": {"p2": {c: 9}}},
			want:      TotalObjectCount{Count: 20, MissingShards: 1},
			wantAsked: []string{p1 + " for p2", "p3 for p2"},
		},
		{
			name:      "a shard no other replica counted is missing",
			totals:    map[string]totalAnswer{p1: none, "p3": none},
			counts:    map[string]map[string]map[string]int64{p1: {"p2": {c: 6}}},
			want:      TotalObjectCount{Count: 13, MissingShards: 2},
			wantAsked: []string{p1 + " for p2", "p3 for p2"},
		},
		{
			name:      "a node without a total is not asked for the others' shards",
			totals:    map[string]totalAnswer{p1: none},
			counts:    map[string]map[string]map[string]int64{p1: {"p2": {b: 4, c: 6}}},
			want:      TotalObjectCount{Count: 17, MissingShards: 1},
			wantAsked: []string{p1 + " for p2", p1 + " for p3"},
		},
		{
			name:           "the others answer for this node while it has not counted the collection",
			totals:         map[string]totalAnswer{p1: none, "p2": answers(objectcount.Total{Count: 13, Counted: 2}), "p3": none},
			counts:         map[string]map[string]map[string]int64{p1: {node: {name: 7}}},
			localUncounted: true,
			want:           TotalObjectCount{Count: 20, MissingShards: 1},
			wantAsked:      []string{p1 + " for " + node, "p2 for " + node, "p3 for " + node},
		},
		{
			name:           "a replica that stalls on one node's shards still answers for another's",
			totals:         map[string]totalAnswer{p1: none, "p3": none},
			counts:         map[string]map[string]map[string]int64{p1: {"p2": {b: 4, c: 6}}},
			stalls:         map[string]bool{p1 + " for " + node: true},
			localUncounted: true,
			want:           TotalObjectCount{Count: 10, MissingShards: 2},
			wantAsked:      []string{p1 + " for " + node, p1 + " for p2", "p3 for " + node, "p3 for p2"},
		},
		{
			name:   "a coordinator that has not counted the collection reads its shards from the schema",
			totals: map[string]totalAnswer{p1: none, "p2": answers(objectcount.Total{Count: 13, Counted: 2}), "p3": none},
			noView: true,
			want:   TotalObjectCount{Count: 20, MissingShards: 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster.totals, cluster.counts, cluster.stalls, cluster.asked = tc.totals, tc.counts, tc.stalls, nil
			if tc.stalls != nil {
				had := maxReplicaCountsTime
				maxReplicaCountsTime = 200 * time.Millisecond
				t.Cleanup(func() { maxReplicaCountsTime = had })
			}
			if tc.localUncounted {
				had := counter.totals.Load()
				counter.totals.Store(&map[string]objectcount.Total{})
				t.Cleanup(func() { counter.totals.Store(had) })
			}
			if tc.noView {
				had := counter.views.Load()
				counter.views.Store(&map[string]collectionView{})
				t.Cleanup(func() { counter.views.Store(had) })
			}
			reads := schemaReads.Load()
			got, err := idx.db.TotalDistinctObjectCount(ctx, className)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			if !tc.noView {
				require.Equal(t, reads, schemaReads.Load(), "the shards as the last pass saw them, not the schema")
			}
			slices.Sort(cluster.asked)
			require.Equal(t, tc.wantAsked, cluster.asked)
		})
	}
	t.Run("a name in another case is not the collection", func(t *testing.T) {
		// callers authorize the name they pass, so it must not read the collection
		_, err := idx.db.TotalDistinctObjectCount(ctx, strings.ToUpper(className))
		require.ErrorIs(t, err, ErrCollectionNotFound)
	})
	t.Run("a caller that gives up gets its error, and the others share the answer", func(t *testing.T) {
		cluster.totals, cluster.totaled = map[string]totalAnswer{p1: none, "p2": hangs, "p3": none}, nil
		cluster.counts = map[string]map[string]map[string]int64{p1: {"p2": {b: 4, c: 6}}}
		short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		started := time.Now()
		_, err := idx.db.TotalDistinctObjectCount(short, className)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, time.Since(started), 2*time.Second)

		results := make(chan TotalObjectCount, 2)
		for range 2 {
			go func() {
				got, err := idx.db.TotalDistinctObjectCount(ctx, className)
				assert.NoError(t, err)
				results <- got
			}()
		}
		for range 2 {
			require.Equal(t, TotalObjectCount{Count: 17, MissingShards: 1}, <-results, "p2 gave no total by the round's end")
		}
		asked := 0
		for _, host := range cluster.totaled {
			if host == "p2" {
				asked++
			}
		}
		require.Equal(t, 1, asked, "one fan-out for every caller")
	})
	t.Run("a collection this node does not know", func(t *testing.T) {
		reader := local.NewMockSchemaReader(t)
		reader.EXPECT().ReadOnlyVersionedClass("Unknown").Return(versioned.Class{})
		dbReader := idx.db.schemaReader
		idx.db.schemaReader = reader
		t.Cleanup(func() { idx.db.schemaReader = dbReader })
		_, err := idx.db.TotalDistinctObjectCount(ctx, "Unknown")
		require.ErrorIs(t, err, ErrCollectionNotFound)
	})
}
