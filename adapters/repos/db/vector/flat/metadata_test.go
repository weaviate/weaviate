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

package flat

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
	bolt "go.etcd.io/bbolt"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	flatent "github.com/weaviate/weaviate/entities/vectorindex/flat"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
)

func Test_FlatDimensions(t *testing.T) {
	ctx := context.TODO()
	store := testinghelpers.NewDummyStore(t)
	rootPath := t.TempDir()
	defer store.Shutdown(context.Background())
	indexID := "init-dimensions-zero"
	distancer := distancer.NewCosineDistanceProvider()

	config := flatent.UserConfig{}
	config.SetDefaults()

	index, err := New(Config{
		ID:                indexID,
		RootPath:          rootPath,
		DistanceProvider:  distancer,
		MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
	}, config, store)

	t.Run("initial dimensions zero", func(t *testing.T) {
		require.Nil(t, err)
		require.Equal(t, int32(0), index.dims)
	})

	t.Run("metadata is closed after index creation", func(t *testing.T) {
		require.Nil(t, index.metadata, "metadata file should be closed")
	})

	t.Run("dimensions updated", func(t *testing.T) {
		err = index.Add(ctx, 1, []float32{1, 2, 3})
		require.Nil(t, err)
		require.Equal(t, int32(3), index.dims)
	})

	t.Run("metadata is closed after insert", func(t *testing.T) {
		require.Nil(t, index.metadata, "metadata file should be closed")
	})

	t.Run("error when adding vector with wrong dimensions", func(t *testing.T) {
		err = index.Add(ctx, 2, []float32{1, 2, 3, 4})
		require.NotNil(t, err)
		require.ErrorContains(t, err, "insert called with a vector of the wrong size")
	})

	t.Run("backup metadata file exists", func(t *testing.T) {
		files, err := index.ListFiles(context.Background(), rootPath)
		require.Nil(t, err)
		require.Len(t, files, 1)
		require.Equal(t, "meta.db", files[0])
	})

	t.Run("can restore dimensions", func(t *testing.T) {
		index.Shutdown(context.Background())
		index = nil

		index, err = New(Config{
			ID:                indexID,
			RootPath:          rootPath,
			DistanceProvider:  distancer,
			MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
		}, config, store)

		require.Nil(t, err)
		require.Equal(t, index.dims, int32(3))

		err = index.Add(ctx, 2, []float32{1, 2, 3, 4})
		require.NotNil(t, err)
		require.ErrorContains(t, err, "insert called with a vector of the wrong size")
	})

	t.Run("can restore dimensions without root path", func(t *testing.T) {
		emptyRoot := t.TempDir()
		index.Shutdown(context.Background())
		index = nil

		index, err = New(Config{
			ID:                indexID,
			RootPath:          emptyRoot,
			DistanceProvider:  distancer,
			MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
		}, config, store)

		require.Nil(t, err)
		require.Equal(t, index.dims, int32(3))

		err = index.Add(ctx, 2, []float32{1, 2, 3, 4})
		require.NotNil(t, err)
		require.ErrorContains(t, err, "insert called with a vector of the wrong size")
	})
}

func Test_FlatDimensionsTargetVector(t *testing.T) {
	ctx := context.TODO()
	store := testinghelpers.NewDummyStore(t)
	rootPath := t.TempDir()
	defer store.Shutdown(context.Background())
	indexID := "test"
	distancer := distancer.NewCosineDistanceProvider()

	config := flatent.UserConfig{}
	config.SetDefaults()

	index, err := New(Config{
		ID:                indexID,
		RootPath:          rootPath,
		DistanceProvider:  distancer,
		MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
	}, config, store)

	t.Run("initial dimensions zero", func(t *testing.T) {
		require.Nil(t, err)
		require.Equal(t, int32(0), index.dims)
	})

	t.Run("dimensions updated", func(t *testing.T) {
		err = index.Add(ctx, 1, []float32{1, 2})
		require.Nil(t, err)
		require.Equal(t, int32(2), index.dims)
	})

	t.Run("can restore dimensions", func(t *testing.T) {
		index.Shutdown(context.Background())
		index = nil

		index, err = New(Config{
			ID:                indexID,
			RootPath:          rootPath,
			DistanceProvider:  distancer,
			MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
		}, config, store)

		require.Nil(t, err)
		require.Equal(t, index.dims, int32(2))

		err = index.Add(ctx, 2, []float32{1, 2, 3, 4})
		require.NotNil(t, err)
		require.ErrorContains(t, err, "insert called with a vector of the wrong size")
	})

	t.Run("target vector file validation", func(t *testing.T) {
		// getMetadataFile derives from the physical ID
		// directly, so the path-escaping value arrives via the ID's
		// "vectors_<suffix>" shape. helpers.FlatMetadataFileName delegates to
		// flatent.MetadataFileName, so the Clean/Base sanitization still runs.
		index.id = "vectors_./../foo"
		require.Equal(t, "meta_foo.db", index.getMetadataFile())
	})
}

func Test_RQDataSerialization(t *testing.T) {
	ctx := context.TODO()
	store := testinghelpers.NewDummyStore(t)
	rootPath := t.TempDir()
	defer store.Shutdown(context.Background())
	indexID := "rq-data-serialization"
	distancer := distancer.NewCosineDistanceProvider()

	config := flatent.UserConfig{}
	config.SetDefaults()
	rq := flatent.RQUserConfig{
		Enabled:      true,
		Cache:        false,
		RescoreLimit: 10,
	}
	config.RQ = rq

	index, err := New(Config{
		ID:                indexID,
		RootPath:          rootPath,
		DistanceProvider:  distancer,
		MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
	}, config, store)
	require.Nil(t, err)

	t.Run("serialize and deserialize RQ1 data", func(t *testing.T) {
		// Add some vectors to create quantizer data
		err = index.Add(ctx, 1, []float32{1.0, 2.0, 3.0, 4.0})
		require.Nil(t, err)
		err = index.Add(ctx, 2, []float32{5.0, 6.0, 7.0, 8.0})
		require.Nil(t, err)

		// Test serialization
		originalRQ1Data, err := index.serializeRQ1Data()
		require.Nil(t, err)
		require.NotNil(t, originalRQ1Data)
		// InputDim must be the true (unpadded) vector dimension, not the
		// internal padded-to-minCodeBits rotation size (256 here). Persisting
		// the padded value corrupted BinaryRotationalQuantizer.originalDim on
		// restore (see BinaryRotationalQuantizer.PersistCompression).
		require.Equal(t, uint32(4), originalRQ1Data.InputDim)
		require.Greater(t, originalRQ1Data.OutputDim, uint32(0))
		require.Greater(t, originalRQ1Data.Rounds, uint32(0))

		// Test container creation and serialization
		container := &RQDataContainer{
			Version:         RQDataVersion,
			CompressionType: CompressionTypeRQ1,
			Data:            originalRQ1Data,
		}

		// Serialize to msgpack
		data, err := msgpack.Marshal(container)
		require.Nil(t, err)
		require.NotEmpty(t, data)

		// Deserialize from msgpack
		var restoredContainer RQDataContainer
		err = msgpack.Unmarshal(data, &restoredContainer)
		require.Nil(t, err)
		require.Equal(t, container.Version, restoredContainer.Version)
		require.Equal(t, container.CompressionType, restoredContainer.CompressionType)

		// Test manual deserialization of Data field
		err = index.handleDeserializedData(&restoredContainer)
		require.Nil(t, err)

		restoredRQ1Data, err := index.serializeRQ1Data()
		require.Nil(t, err)
		require.NotNil(t, restoredRQ1Data)

		require.Equal(t, originalRQ1Data.InputDim, restoredRQ1Data.InputDim)
		require.Equal(t, originalRQ1Data.OutputDim, restoredRQ1Data.OutputDim)
		require.Equal(t, originalRQ1Data.Rounds, restoredRQ1Data.Rounds)
		require.Equal(t, originalRQ1Data.Swaps, restoredRQ1Data.Swaps)
		require.Equal(t, originalRQ1Data.Signs, restoredRQ1Data.Signs)
		require.Equal(t, originalRQ1Data.Rounding, restoredRQ1Data.Rounding)
	})

	t.Run("compression type validation", func(t *testing.T) {
		// Test with wrong compression type
		wrongContainer := &RQDataContainer{
			Version:         RQDataVersion,
			CompressionType: CompressionTypeRQ8, // Wrong type
			Data:            &RQ1Data{},
		}

		err = index.handleDeserializedData(wrongContainer)
		require.NotNil(t, err)
		require.ErrorContains(t, err, "compression type mismatch")
	})

	t.Run("version validation", func(t *testing.T) {
		// Test with unsupported version
		wrongVersionContainer := &RQDataContainer{
			Version:         999, // Unsupported version
			CompressionType: CompressionTypeRQ1,
			Data:            &RQ1Data{},
		}

		err = index.handleDeserializedData(wrongVersionContainer)
		require.NotNil(t, err)
		require.ErrorContains(t, err, "unsupported RQ data version")
	})
}

func Test_RQ8DataSerialization(t *testing.T) {
	ctx := context.TODO()
	store := testinghelpers.NewDummyStore(t)
	rootPath := t.TempDir()
	defer store.Shutdown(context.Background())
	indexID := "rq8-data-serialization"
	distancer := distancer.NewCosineDistanceProvider()

	config := flatent.UserConfig{}
	config.SetDefaults()
	rq := flatent.RQUserConfig{
		Enabled:      true,
		Cache:        false,
		RescoreLimit: 10,
		Bits:         8,
	}
	config.RQ = rq

	index, err := New(Config{
		ID:                indexID,
		RootPath:          rootPath,
		DistanceProvider:  distancer,
		MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
	}, config, store)
	require.Nil(t, err)

	t.Run("serialize and deserialize RQ8 data", func(t *testing.T) {
		// Add some vectors to create quantizer data
		err = index.Add(ctx, 1, []float32{1.0, 2.0, 3.0, 4.0})
		require.Nil(t, err)
		err = index.Add(ctx, 2, []float32{5.0, 6.0, 7.0, 8.0})
		require.Nil(t, err)

		// Test serialization
		originalRQ8Data, err := index.serializeRQ8Data()
		require.Nil(t, err)
		require.NotNil(t, originalRQ8Data)
		require.Equal(t, uint32(4), originalRQ8Data.InputDim)
		require.Equal(t, uint32(8), originalRQ8Data.Bits)
		require.Greater(t, originalRQ8Data.OutputDim, uint32(0))
		require.Greater(t, originalRQ8Data.Rounds, uint32(0))

		// Test container creation and serialization
		container := &RQDataContainer{
			Version:         RQDataVersion,
			CompressionType: CompressionTypeRQ8,
			Data:            originalRQ8Data,
		}

		// Serialize to msgpack
		data, err := msgpack.Marshal(container)
		require.Nil(t, err)
		require.NotEmpty(t, data)

		// Deserialize from msgpack
		var restoredContainer RQDataContainer
		err = msgpack.Unmarshal(data, &restoredContainer)
		require.Nil(t, err)
		require.Equal(t, container.Version, restoredContainer.Version)
		require.Equal(t, container.CompressionType, restoredContainer.CompressionType)

		// Test manual deserialization of Data field
		err = index.handleDeserializedData(&restoredContainer)
		require.Nil(t, err)

		restoredRQ8Data, err := index.serializeRQ8Data()
		require.Nil(t, err)
		require.NotNil(t, restoredRQ8Data)

		require.Equal(t, originalRQ8Data.InputDim, restoredRQ8Data.InputDim)
		require.Equal(t, originalRQ8Data.Bits, restoredRQ8Data.Bits)
		require.Equal(t, originalRQ8Data.OutputDim, restoredRQ8Data.OutputDim)
		require.Equal(t, originalRQ8Data.Rounds, restoredRQ8Data.Rounds)
		require.Equal(t, originalRQ8Data.Swaps, restoredRQ8Data.Swaps)
		require.Equal(t, originalRQ8Data.Signs, restoredRQ8Data.Signs)
	})
}

// ino returns path's inode: equal inodes mean a hardlink, different inodes an independent copy.
func ino(t *testing.T, path string) uint64 {
	t.Helper()
	info, err := os.Stat(path)
	require.NoError(t, err)
	return info.Sys().(*syscall.Stat_t).Ino
}

// readStagedDimensions returns the dimensions persisted in a staged meta.db copy.
func readStagedDimensions(t *testing.T, path string) (int32, bool) {
	t.Helper()
	db, err := bolt.Open(path, 0o600, &bolt.Options{ReadOnly: true, Timeout: 5 * time.Second})
	require.NoError(t, err)
	defer db.Close()

	var (
		dims  int32
		found bool
	)
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(vectorMetadataBucket))
		if b == nil {
			return nil
		}
		v := b.Get([]byte("dimensions"))
		if v == nil {
			return nil
		}
		dims = int32(binary.LittleEndian.Uint32(v))
		found = true
		return nil
	}))
	return dims, found
}

// TestSnapshotMutableFiles is the primary regression for the torn-bbolt backup bug:
// a post-snapshot write to meta.db must not alter the staged copy, which must be an
// independent file, not a hardlink of the live meta.db.
func TestSnapshotMutableFiles(t *testing.T) {
	ctx := context.Background()
	dp := distancer.NewCosineDistanceProvider()

	newIndex := func(t *testing.T, rootPath, target string, uc flatent.UserConfig) *flat {
		store := testinghelpers.NewDummyStore(t)
		t.Cleanup(func() { store.Shutdown(context.Background()) })
		index, err := New(Config{
			ID:                helpers.VectorIndexIDForTarget(target),
			RootPath:          rootPath,
			DistanceProvider:  dp,
			MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
		}, uc, store)
		require.NoError(t, err)
		return index
	}
	dstUnder := func(dir string) func(string) string {
		return func(relPath string) string { return filepath.Join(dir, relPath) }
	}

	t.Run("staged copy is independent of post-snapshot setDimensions write", func(t *testing.T) {
		rootPath := t.TempDir()
		uc := flatent.UserConfig{}
		uc.SetDefaults()
		index := newIndex(t, rootPath, "", uc)

		// First Add persists dimensions into meta.db.
		require.NoError(t, index.Add(ctx, 1, []float32{1, 2, 3}))

		staging := t.TempDir()
		relPaths, err := index.SnapshotMutableFiles(ctx, rootPath, dstUnder(staging))
		require.NoError(t, err)
		require.Equal(t, []string{"meta.db"}, relPaths)

		liveMeta := filepath.Join(rootPath, "meta.db")
		stagedMeta := filepath.Join(staging, "meta.db")

		require.NotEqual(t, ino(t, liveMeta), ino(t, stagedMeta),
			"staged meta.db must be an independent copy, not a hardlink")

		stagedDims, found := readStagedDimensions(t, stagedMeta)
		require.True(t, found)
		require.Equal(t, int32(3), stagedDims)

		// Mutate the live meta.db after the snapshot.
		require.NoError(t, index.setDimensions(99))

		stagedDimsAfter, found := readStagedDimensions(t, stagedMeta)
		require.True(t, found)
		require.Equal(t, int32(3), stagedDimsAfter,
			"staged copy must reflect pre-snapshot state, not the post-snapshot write")
	})

	t.Run("staged copy is independent of post-snapshot RQ8 persist write", func(t *testing.T) {
		rootPath := t.TempDir()
		uc := flatent.UserConfig{}
		uc.SetDefaults()
		uc.RQ = flatent.RQUserConfig{Enabled: true, Bits: 8, RescoreLimit: 10}
		index := newIndex(t, rootPath, "", uc)

		// First Add persists dimensions and RQ data into meta.db.
		require.NoError(t, index.Add(ctx, 1, []float32{1, 2, 3, 4}))

		staging := t.TempDir()
		relPaths, err := index.SnapshotMutableFiles(ctx, rootPath, dstUnder(staging))
		require.NoError(t, err)
		require.Equal(t, []string{"meta.db"}, relPaths)

		stagedMeta := filepath.Join(staging, "meta.db")
		require.NotEqual(t, ino(t, filepath.Join(rootPath, "meta.db")), ino(t, stagedMeta),
			"staged meta.db must be an independent copy, not a hardlink")

		stagedBefore, err := os.ReadFile(stagedMeta)
		require.NoError(t, err)

		// persistRQData mutates meta.db in place after the snapshot.
		require.NoError(t, index.persistRQData())

		stagedAfter, err := os.ReadFile(stagedMeta)
		require.NoError(t, err)
		require.Equal(t, stagedBefore, stagedAfter,
			"staged copy bytes must be unchanged by the post-snapshot RQ8 write")

		_, found := readStagedDimensions(t, stagedMeta)
		require.True(t, found)
	})

	t.Run("multi-target meta file snapshots to the correct relpath", func(t *testing.T) {
		rootPath := t.TempDir()
		uc := flatent.UserConfig{}
		uc.SetDefaults()
		index := newIndex(t, rootPath, "custom", uc)

		require.NoError(t, index.Add(ctx, 1, []float32{1, 2}))

		staging := t.TempDir()
		relPaths, err := index.SnapshotMutableFiles(ctx, rootPath, dstUnder(staging))
		require.NoError(t, err)
		require.Equal(t, []string{"meta_custom.db"}, relPaths)

		stagedMeta := filepath.Join(staging, "meta_custom.db")
		require.NotEqual(t, ino(t, filepath.Join(rootPath, "meta_custom.db")), ino(t, stagedMeta))
		dims, found := readStagedDimensions(t, stagedMeta)
		require.True(t, found)
		require.Equal(t, int32(2), dims)
	})

	t.Run("snapshots from a closed (nil) metadata handle", func(t *testing.T) {
		rootPath := t.TempDir()
		uc := flatent.UserConfig{}
		uc.SetDefaults()
		index := newIndex(t, rootPath, "", uc)

		require.NoError(t, index.Add(ctx, 1, []float32{5, 6, 7}))
		// The open-close-per-operation pattern leaves the handle nil between ops.
		require.Nil(t, index.metadata, "precondition: metadata handle is closed")

		staging := t.TempDir()
		relPaths, err := index.SnapshotMutableFiles(ctx, rootPath, dstUnder(staging))
		require.NoError(t, err)
		require.Equal(t, []string{"meta.db"}, relPaths)
		require.Nil(t, index.metadata, "snapshot must not assign a handle to index.metadata")

		dims, found := readStagedDimensions(t, filepath.Join(staging, "meta.db"))
		require.True(t, found)
		require.Equal(t, int32(3), dims)
	})

	t.Run("no metadata file yet returns nil", func(t *testing.T) {
		rootPath := t.TempDir()
		// Simulate a never-written index by removing the meta.db that New created.
		uc := flatent.UserConfig{}
		uc.SetDefaults()
		index := newIndex(t, rootPath, "", uc)
		require.NoError(t, os.Remove(filepath.Join(rootPath, "meta.db")))

		staging := t.TempDir()
		relPaths, err := index.SnapshotMutableFiles(ctx, rootPath, dstUnder(staging))
		require.NoError(t, err)
		require.Nil(t, relPaths)
	})

	t.Run("rejects a metadata path outside the backup base", func(t *testing.T) {
		rootPath := t.TempDir()
		uc := flatent.UserConfig{}
		uc.SetDefaults()
		index := newIndex(t, rootPath, "", uc)
		require.NoError(t, index.Add(ctx, 1, []float32{1, 2, 3}))

		tests := []struct {
			name     string
			basePath string
		}{
			{name: "base is unrelated to the index root", basePath: t.TempDir()},
			{name: "base is below the index root", basePath: filepath.Join(rootPath, "sub")},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				// staging sits deep enough that an escaping copy still lands in sandbox
				sandbox := t.TempDir()
				staging := filepath.Join(sandbox, "a", "b", "c", "d", "staging")

				relPaths, err := index.SnapshotMutableFiles(ctx, tt.basePath, dstUnder(staging))
				require.ErrorContains(t, err, "outside backup base")
				require.Nil(t, relPaths)

				entries, err := os.ReadDir(sandbox)
				require.NoError(t, err)
				require.Empty(t, entries, "the guard must trip before anything is written")

				files, err := index.ListFiles(ctx, tt.basePath)
				require.ErrorContains(t, err, "outside backup base")
				require.Nil(t, files)
			})
		}
	})
}

// Test_FlatStorageNamesDeriveFromID pins every storage name for the two
// shipped ID shapes; the index has no other name to derive them from.
func Test_FlatStorageNamesDeriveFromID(t *testing.T) {
	tests := []struct {
		name           string
		id             string
		wantBucket     string
		wantCompressed string
		wantMetadata   string
	}{
		{
			name:           "legacy",
			id:             "main",
			wantBucket:     "vectors",
			wantCompressed: "vectors_compressed",
			wantMetadata:   "meta.db",
		},
		{
			name:           "named",
			id:             "vectors_title",
			wantBucket:     "vectors_title",
			wantCompressed: "vectors_compressed_title",
			wantMetadata:   "meta_title.db",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := testinghelpers.NewDummyStore(t)
			t.Cleanup(func() { store.Shutdown(context.Background()) })
			uc := flatent.UserConfig{}
			uc.SetDefaults()
			index, err := New(Config{
				ID:                tt.id,
				RootPath:          t.TempDir(),
				DistanceProvider:  distancer.NewCosineDistanceProvider(),
				MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
			}, uc, store)
			require.NoError(t, err)
			t.Cleanup(func() { index.Shutdown(context.Background()) })

			assert.Equal(t, tt.wantBucket, index.getBucketName())
			assert.Equal(t, tt.wantCompressed, index.getCompressedBucketName())
			assert.Equal(t, tt.wantMetadata, index.getMetadataFile())
		})
	}
}
