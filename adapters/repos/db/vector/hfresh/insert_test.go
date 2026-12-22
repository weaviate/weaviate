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

package hfresh

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/queue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	"github.com/weaviate/weaviate/usecases/memwatch"
)

func TestHFreshOptimizedPostingSize(t *testing.T) {
	tests := []struct {
		name                   string
		maxPostingSizeKB       uint32
		vectorDim              int
		expectedMaxPostingSize int
	}{
		{
			name:                   "max posting size kb defaults 1536 dim",
			maxPostingSizeKB:       48,
			vectorDim:              1536,
			expectedMaxPostingSize: 227,
		},
		{
			name:                   "max posting size kb defaults 768 dim",
			maxPostingSizeKB:       48,
			vectorDim:              768,
			expectedMaxPostingSize: 407,
		},
		{
			name:                   "max posting size kb defaults 512 dim",
			maxPostingSizeKB:       48,
			vectorDim:              512,
			expectedMaxPostingSize: 553,
		},
		{
			name:                   "max posting size kb defaults 256 dim",
			maxPostingSizeKB:       48,
			vectorDim:              256,
			expectedMaxPostingSize: 863,
		},
		{
			name:                   "max posting size kb set by the user",
			maxPostingSizeKB:       56,
			vectorDim:              256,
			expectedMaxPostingSize: 1007,
		},
		{
			name:                   "max posting size kb large vector",
			maxPostingSizeKB:       8,
			vectorDim:              4096,
			expectedMaxPostingSize: 192,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.VectorForIDThunk = func(context.Context, uint64) ([]float32, error) {
				return nil, fmt.Errorf("no vector store wired in this test")
			}
			scheduler := queue.NewScheduler(
				queue.SchedulerOptions{
					Logger: logrus.New(),
				},
			)
			cfg.Scheduler = scheduler
			cfg.RootPath = t.TempDir()
			cfg.Centroids.HNSWConfig = &hnsw.Config{
				RootPath:              t.TempDir(),
				ID:                    "hfresh",
				MakeCommitLoggerThunk: makeNoopCommitLogger,
				DistanceProvider:      distancer.NewCosineDistanceProvider(),
				MakeBucketOptions:     lsmkv.MakeNoopBucketOptions,
				AllocChecker:          memwatch.NewDummyMonitor(),
				GetViewThunk:          getViewThunk,
			}
			cfg.TombstoneCallbacks = cyclemanager.NewCallbackGroupNoop()
			setDelegatingTempThunk(cfg)

			scheduler.Start()
			defer scheduler.Close(t.Context())

			uc := ent.NewDefaultUserConfig()
			uc.MaxPostingSizeKB = tt.maxPostingSizeKB
			store := testinghelpers.NewDummyStore(t)

			index, err := New(cfg, uc, store)
			require.NoError(t, err)
			defer index.Shutdown(t.Context())

			vector := make([]float32, tt.vectorDim)
			err = index.Add(t.Context(), 0, vector)
			require.NoError(t, err)

			maxPostingSize := index.maxPostingSize
			require.Equal(t, tt.expectedMaxPostingSize, int(maxPostingSize))
		})
	}
}

func TestValidateBeforeInsert(t *testing.T) {
	t.Run("accepts any vector when dims not yet set", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		err := tf.Index.ValidateBeforeInsert([]float32{1, 2, 3})
		require.NoError(t, err)
	})

	t.Run("accepts matching dimensions", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		vectors, _ := testinghelpers.RandomVecs(2, 0, 32)
		err := tf.Index.Add(t.Context(), 0, vectors[0])
		require.NoError(t, err)

		err = tf.Index.ValidateBeforeInsert(vectors[1])
		require.NoError(t, err)
	})

	t.Run("rejects mismatched dimensions", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		vectors32, _ := testinghelpers.RandomVecs(1, 0, 32)
		vectors64, _ := testinghelpers.RandomVecs(1, 0, 64)

		err := tf.Index.Add(t.Context(), 0, vectors32[0])
		require.NoError(t, err)

		err = tf.Index.ValidateBeforeInsert(vectors64[0])
		require.Error(t, err)
		assert.Contains(t, err.Error(), "length 64")
		assert.Contains(t, err.Error(), "length 32")
	})

	t.Run("rejects mismatched dimensions after restart", func(t *testing.T) {
		store := testinghelpers.NewDummyStore(t)
		cfg, uc := makeHFreshConfig(t)

		index := makeHFreshWithConfig(t, store, cfg, uc)

		vectors32, _ := testinghelpers.RandomVecs(1, 0, 32)
		vectors64, _ := testinghelpers.RandomVecs(1, 0, 64)

		err := index.Add(t.Context(), 0, vectors32[0])
		require.NoError(t, err)
		require.Equal(t, uint32(32), index.dims)

		err = index.Shutdown(t.Context())
		require.NoError(t, err)

		index2 := makeHFreshWithConfig(t, store, cfg, uc)

		require.Equal(t, uint32(32), index2.dims)

		err = index2.ValidateBeforeInsert(vectors64[0])
		require.Error(t, err)
		assert.Contains(t, err.Error(), "length 64")
		assert.Contains(t, err.Error(), "length 32")

		err = index2.ValidateBeforeInsert(vectors32[0])
		require.NoError(t, err)
	})
}

func TestAdd(t *testing.T) {
	t.Run("add single vector", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		vectors, _ := testinghelpers.RandomVecs(1, 0, 32)

		err := tf.Index.Add(t.Context(), 1, vectors[0])
		require.NoError(t, err)

		// verify dimensions were initialized
		require.Equal(t, uint32(32), tf.Index.dims)
	})

	t.Run("add multiple vectors sequentially", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		count := 20
		vectors, _ := testinghelpers.RandomVecs(count, 0, 32)
		for i := range count {
			err := tf.Index.Add(t.Context(), uint64(i), vectors[i])
			require.NoError(t, err)
		}

		for i := range count {
			require.True(t, tf.Index.ContainsDoc(uint64(i)), "vector %d should exist", i)
		}
	})

	t.Run("add with cancelled context", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		vectors, _ := testinghelpers.RandomVecs(1, 0, 32)
		err := tf.Index.Add(ctx, 1, vectors[0])
		require.Error(t, err)
	})
}

func TestAppendImmediatelySplitsWhenPostingFarAboveThreshold(t *testing.T) {
	tf := createHFreshIndex(t)
	defer tf.Index.Shutdown(t.Context())

	vectors := createTestVectors(4, 16)
	postingID, posting := createPostingWithVectors(t, &tf, vectors[:15], 100)
	tf.Index.distancer = NewDistancer(tf.Index.quantizer, tf.Index.config.DistanceProvider)

	uncompressed := make([]float32, 4)
	for _, vec := range vectors[:15] {
		for i := range vec {
			uncompressed[i] += vec[i]
		}
	}
	for i := range uncompressed {
		uncompressed[i] /= float32(len(vectors[:15]))
	}

	compressed := tf.Index.quantizer.CompressedBytes(tf.Index.quantizer.Encode(uncompressed))
	err := tf.Index.Centroids.Insert(postingID, &Centroid{
		Uncompressed: uncompressed,
		Compressed:   compressed,
		Deleted:      false,
	})
	require.NoError(t, err)

	err = tf.Index.PostingStore.Put(t.Context(), postingID, posting)
	require.NoError(t, err)

	err = tf.Index.setPostingVectorIDs(t.Context(), postingID, posting)
	require.NoError(t, err)

	// not restored: queued child splits read it until Shutdown
	tf.Index.maxPostingSize = 3

	vectorID := uint64(10_000)
	version := VectorVersion(1)
	tf.Vectors.put(vectorID, vectors[15])
	err = tf.Index.VersionMap.store.Set(t.Context(), vectorID, version)
	require.NoError(t, err)

	vector := NewVector(vectorID, version, tf.Index.quantizer.CompressedBytes(tf.Index.quantizer.Encode(vectors[15])))
	ok, err := tf.Index.append(t.Context(), vector, postingID, false)
	require.NoError(t, err)
	require.True(t, ok)

	require.False(t, tf.Index.Centroids.Exists(postingID))
	// only the oversized children may be queued, never the split posting
	require.False(t, tf.Index.taskQueue.splitList.Contains(postingID))

	size, err := tf.Index.PostingSizes.Get(t.Context(), postingID)
	require.NoError(t, err)
	require.Equal(t, uint32(0), size)
}

func TestAppendMissingPostingDoesNotEnqueueReassign(t *testing.T) {
	tf := createHFreshIndex(t)
	defer tf.Index.Shutdown(t.Context())

	vector := NewVector(777, VectorVersion(1), nil)
	added, err := tf.Index.append(t.Context(), vector, 4242, true)
	require.NoError(t, err)
	require.False(t, added)
	require.Equal(t, int64(0), tf.Index.taskQueue.reassignQueue.Size())
}

func TestAddBatch(t *testing.T) {
	t.Run("add batch of vectors", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		count := 10
		vectors, _ := testinghelpers.RandomVecs(count, 0, 32)
		ids := make([]uint64, count)
		for i := range count {
			ids[i] = uint64(i)
		}

		err := tf.Index.AddBatch(t.Context(), ids, vectors)
		require.NoError(t, err)

		for _, id := range ids {
			require.True(t, tf.Index.ContainsDoc(id), "vector %d should exist", id)
		}
	})

	t.Run("error on mismatched ids and vectors length", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		vectors, _ := testinghelpers.RandomVecs(2, 0, 32)
		ids := []uint64{0, 1, 2}

		err := tf.Index.AddBatch(t.Context(), ids, vectors)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "does not match")
	})

	t.Run("error on empty lists", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		err := tf.Index.AddBatch(t.Context(), []uint64{}, [][]float32{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "empty")
	})

	t.Run("cancelled context stops batch midway", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		count := 20
		vectors, _ := testinghelpers.RandomVecs(count, 0, 32)
		ids := make([]uint64, count)
		for i := range count {
			ids[i] = uint64(i)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 1*time.Nanosecond)
		defer cancel()
		// Give it a moment so the context actually expires
		time.Sleep(1 * time.Millisecond)

		err := tf.Index.AddBatch(ctx, ids, vectors)
		require.Error(t, err)
	})
}

func TestDelete(t *testing.T) {
	t.Run("delete existing vector", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		vectors, _ := testinghelpers.RandomVecs(1, 0, 32)
		err := tf.Index.Add(t.Context(), 1, vectors[0])
		require.NoError(t, err)
		require.True(t, tf.Index.ContainsDoc(1))

		err = tf.Index.Delete(1)
		require.NoError(t, err)
		require.False(t, tf.Index.ContainsDoc(1))
	})

	t.Run("delete non-existing vector marks as deleted", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		// deleting a never-inserted ID creates a tombstone without error
		err := tf.Index.Delete(999)
		require.NoError(t, err)

		deleted, err := tf.Index.VersionMap.IsDeleted(t.Context(), 999)
		require.NoError(t, err)
		require.True(t, deleted)
	})

	t.Run("delete multiple vectors", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		vectors, _ := testinghelpers.RandomVecs(5, 0, 32)
		for i := range 5 {
			err := tf.Index.Add(t.Context(), uint64(i), vectors[i])
			require.NoError(t, err)
		}

		err := tf.Index.Delete(1, 3)
		require.NoError(t, err)

		require.True(t, tf.Index.ContainsDoc(0))
		require.False(t, tf.Index.ContainsDoc(1))
		require.True(t, tf.Index.ContainsDoc(2))
		require.False(t, tf.Index.ContainsDoc(3))
		require.True(t, tf.Index.ContainsDoc(4))
	})

	t.Run("delete is idempotent after first call", func(t *testing.T) {
		tf := createHFreshIndex(t)
		defer tf.Index.Shutdown(t.Context())

		vectors, _ := testinghelpers.RandomVecs(1, 0, 32)
		err := tf.Index.Add(t.Context(), 1, vectors[0])
		require.NoError(t, err)

		err = tf.Index.Delete(1)
		require.NoError(t, err)
		require.False(t, tf.Index.ContainsDoc(1))

		// Second delete should still succeed (tombstone already set)
		err = tf.Index.Delete(1)
		require.NoError(t, err)
	})
}

// Regression tests: single vectors must never reach a muvera
// index. Before this guard, a single vector inserted into an empty muvera
// index initialized dims with the token dimensionality instead of the FDE
// dimensionality, corrupting every subsequent AddMulti.
func TestSingleVectorRejectedOnMuveraIndex(t *testing.T) {
	tf := createMuveraHFreshIndex(t)
	vec := []float32{0.1, 0.2, 0.3}

	t.Run("Add", func(t *testing.T) {
		err := tf.Index.Add(t.Context(), 0, vec)
		require.ErrorContains(t, err, "single vectors are not supported")
	})

	t.Run("AddBatch", func(t *testing.T) {
		err := tf.Index.AddBatch(t.Context(), []uint64{0}, [][]float32{vec})
		require.ErrorContains(t, err, "single vectors are not supported")
	})

	t.Run("ValidateBeforeInsert", func(t *testing.T) {
		err := tf.Index.ValidateBeforeInsert(vec)
		require.ErrorContains(t, err, "single vectors are not supported")
	})

	t.Run("index left untouched", func(t *testing.T) {
		// the rejected inserts must not have initialized dimensions
		require.Zero(t, tf.Index.dims)

		// and a proper multi-vector insert still works afterwards
		require.NoError(t, tf.Index.AddMulti(t.Context(), 1, [][]float32{{0.1, 0.2, 0.3, 0.4}}))
	})
}

// Regression tests: ValidateMultiBeforeInsert must mirror
// AddMulti's empty checks so that async-indexing enqueue rejects the same
// payloads the sync path does.
func TestValidateMultiBeforeInsertEmpty(t *testing.T) {
	tests := []struct {
		name   string
		vec    [][]float32
		expErr string
	}{
		{name: "no tokens", vec: [][]float32{}, expErr: "cannot be empty"},
		{name: "nil", vec: nil, expErr: "cannot be empty"},
		{name: "empty token", vec: [][]float32{{}}, expErr: "cannot be empty"},
		{name: "empty tokens", vec: [][]float32{{}, {}}, expErr: "cannot be empty"},
		{name: "inconsistent dims", vec: [][]float32{{0.1, 0.2}, {0.3}}, expErr: "inconsistent dimensions"},
		{name: "valid", vec: [][]float32{{0.1, 0.2}, {0.3, 0.4}}},
	}

	tf := createMuveraHFreshIndex(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tf.Index.ValidateMultiBeforeInsert(tt.vec)
			if tt.expErr != "" {
				require.ErrorContains(t, err, tt.expErr)
				return
			}
			require.NoError(t, err)
		})
	}

	t.Run("multi-vector rejected on single-vector index", func(t *testing.T) {
		single := createHFreshIndex(t)
		err := single.Index.ValidateMultiBeforeInsert([][]float32{{0.1, 0.2}})
		require.ErrorContains(t, err, "muvera is not enabled")
	})
}

// A muvera config persisted before the bounds existed must fail every insert
// with an error instead of encoding with an uninitialized encoder.
func TestAddMultiRejectsInvalidMuveraConfig(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(uc *ent.UserConfig)
	}{
		{name: "negative ksim", mutate: func(uc *ent.UserConfig) { uc.Multivector.MuveraConfig.KSim = -1 }},
		{name: "ksim above the maximum", mutate: func(uc *ent.UserConfig) { uc.Multivector.MuveraConfig.KSim = 11 }},
		{name: "zero dprojections", mutate: func(uc *ent.UserConfig) { uc.Multivector.MuveraConfig.DProjections = 0 }},
		{name: "negative repetitions", mutate: func(uc *ent.UserConfig) { uc.Multivector.MuveraConfig.Repetitions = -1 }},
		{name: "encoded length above the maximum", mutate: func(uc *ent.UserConfig) {
			uc.Multivector.MuveraConfig.KSim = 10
			uc.Multivector.MuveraConfig.DProjections = 1024
			uc.Multivector.MuveraConfig.Repetitions = 2
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uc := muveraUserConfig()
			tt.mutate(&uc)
			tf := newTestIndex(t, uc, newMuveraTestStore())

			// the second insert must not get past the once and panic
			for docID := uint64(0); docID < 2; docID++ {
				err := tf.Index.AddMulti(t.Context(), docID, [][]float32{{0.1, 0.2, 0.3, 0.4}})
				require.ErrorContains(t, err, "invalid muvera config")
			}
			require.Zero(t, tf.Index.dims)
		})
	}
}

// AddMulti must not rely on ValidateMultiBeforeInsert alone: two first inserts
// of different dimensionality both pass it while the index is empty. Tokens of
// another length than the encoder's used to panic or be silently truncated.
func TestAddMultiRejectsWrongDimensions(t *testing.T) {
	valid := [][]float32{{0.1, 0.2, 0.3}, {0.4, 0.5, 0.6}}

	t.Run("inconsistent tokens on an empty index", func(t *testing.T) {
		tests := []struct {
			name string
			vec  [][]float32
		}{
			{name: "first token shorter", vec: [][]float32{{0.1, 0.2}, {0.1, 0.2, 0.3}}},
			{name: "first token longer", vec: [][]float32{{0.1, 0.2, 0.3, 0.4}, {0.1, 0.2, 0.3}}},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				tf := createMuveraHFreshIndex(t)
				err := tf.Index.AddMulti(t.Context(), 0, tt.vec)
				require.ErrorContains(t, err, "inconsistent dimensions")

				// the rejected insert must not have fixed the dimensions
				require.Zero(t, tf.Index.muveraEncoder.Dimensions())
				require.NoError(t, tf.Index.AddMulti(t.Context(), 1, valid))
			})
		}
	})

	t.Run("other dimensions than the existing nodes", func(t *testing.T) {
		tests := []struct {
			name string
			vec  [][]float32
		}{
			{name: "shorter", vec: [][]float32{{0.1, 0.2}}},
			{name: "longer", vec: [][]float32{{0.1, 0.2, 0.3, 0.4}}},
		}
		tf := createMuveraHFreshIndex(t)
		require.NoError(t, tf.Index.AddMulti(t.Context(), 0, valid))
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				err := tf.Index.AddMulti(t.Context(), 1, tt.vec)
				require.ErrorContains(t, err, "Existing nodes have dimensions 3")
			})
		}
		require.NoError(t, tf.Index.AddMulti(t.Context(), 2, valid))
	})
}

func TestMuveraEmptyFilterConcurrentFirstInsert(t *testing.T) {
	tf := createMuveraHFreshIndex(t)
	vectors := [][]float32{{0.1, 0.2, 0.3}}
	allow := helpers.NewAllowList()
	defer allow.Close()

	// Keep querying with an empty allowlist while the first insert publishes
	// the encoder dimensions. Running with -race catches unsynchronized reads.
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		<-started
		done <- tf.Index.AddMulti(t.Context(), 0, [][]float32{{0.1, 0.2, 0.3}})
	}()
	close(started)
	timeout := time.After(30 * time.Second)

	for {
		ids, dists, err := tf.Index.SearchByMultiVector(t.Context(), vectors, 1, allow, nil)
		require.NoError(t, err)
		require.Empty(t, ids)
		require.Empty(t, dists)
		select {
		case err := <-done:
			require.NoError(t, err)
			_, _, err = tf.Index.SearchByMultiVector(t.Context(), [][]float32{{0.1, 0.2}}, 1, allow, nil)
			require.ErrorIs(t, err, common.ErrWrongDimensions)
			return
		case <-timeout:
			t.Fatal("first insert did not finish")
		default:
		}
	}
}
