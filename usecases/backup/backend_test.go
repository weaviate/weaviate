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

package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/usecases/config"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

func TestCalculateShardPreCompressionSize(t *testing.T) {
	// Create a temporary directory for test files
	tempDir := t.TempDir()

	// Create test files with known sizes
	testFiles := []string{
		"test1.db",
		"test2.db",
		"test3.db",
	}

	// Create files with specific content
	fileSizes := make(map[string]int64)
	for i, filename := range testFiles {
		content := make([]byte, 100*(i+1)) // 100, 200, 300 bytes
		filePath := filepath.Join(tempDir, filename)
		err := os.WriteFile(filePath, content, 0o644)
		require.NoError(t, err)
		fileSizes[filename] = int64(len(content))
	}

	// Create a test shard descriptor
	shard := &backup.ShardDescriptor{
		Name:  "test-shard",
		Node:  "test-node",
		Files: testFiles,
	}

	// Create a mock backend with expectations
	mockBackend := modulecapabilities.NewMockBackupBackend(t)
	mockBackend.EXPECT().SourceDataPath().Return(tempDir)

	// Create a mock uploader with the temp directory as source path
	uploader := &uploader{
		backend: nodeStore{
			objectStore: objectStore{
				backend: mockBackend,
			},
		},
		log: logrus.New(),
	}

	// Calculate pre-compression size
	preCompressionSize := uploader.calculateShardPreCompressionSize(shard)

	assert.Equal(t, int64(100+200+300), preCompressionSize)
}

func TestCreateFileList(t *testing.T) {
	t.Run("success with existing files", func(t *testing.T) {
		t.Parallel()
		tempDir := t.TempDir()

		testFiles := []string{"file1.db", "file2.db"}
		for i, filename := range testFiles {
			content := make([]byte, 100*(i+1))
			err := os.WriteFile(filepath.Join(tempDir, filename), content, 0o644)
			require.NoError(t, err)
		}

		shard := &backup.ShardDescriptor{
			Name:  "test-shard",
			Node:  "test-node",
			Files: testFiles,
		}

		u := &uploader{
			log: logrus.New(),
		}

		fileList, err := u.createFileList(shard, tempDir)
		require.NoError(t, err)
		require.NotNil(t, fileList)
		assert.Equal(t, testFiles, fileList.Files)
		assert.Equal(t, int64(100), fileList.FileSizes["file1.db"])
		assert.Equal(t, int64(200), fileList.FileSizes["file2.db"])
	})

	t.Run("success with delete marker file", func(t *testing.T) {
		t.Parallel()
		tempDir := t.TempDir()

		// Create a file with delete marker prefix
		deletedFile := "deleted.db"
		deletedFilePath := filepath.Join(tempDir, backup.DeleteMarkerAdd(deletedFile))
		err := os.WriteFile(deletedFilePath, make([]byte, 150), 0o644)
		require.NoError(t, err)

		shard := &backup.ShardDescriptor{
			Name:  "test-shard",
			Node:  "test-node",
			Files: []string{deletedFile},
		}

		u := &uploader{
			log: logrus.New(),
		}

		fileList, err := u.createFileList(shard, tempDir)
		require.NoError(t, err)
		require.NotNil(t, fileList)
		assert.Equal(t, int64(150), fileList.FileSizes[deletedFile])
	})

	t.Run("error when file not found at either path", func(t *testing.T) {
		t.Parallel()
		tempDir := t.TempDir()

		// Create one existing file
		existingFile := "existing.db"
		err := os.WriteFile(filepath.Join(tempDir, existingFile), make([]byte, 100), 0o644)
		require.NoError(t, err)

		// Reference a file that doesn't exist
		missingFile := "missing.db"
		shard := &backup.ShardDescriptor{
			Name:  "test-shard",
			Node:  "test-node",
			Files: []string{existingFile, missingFile},
		}

		u := &uploader{
			log: logrus.New(),
		}

		fileList, err := u.createFileList(shard, tempDir)
		require.Error(t, err)
		require.Nil(t, fileList)
		assert.Contains(t, err.Error(), "missing.db")
		assert.Contains(t, err.Error(), "not found")
	})

	// Three files sized 100/200/300 with MinChunkSize=0, so BigFilesThreshold is the n-th
	// biggest size unclamped.
	bigFilesThresholdTests := []struct {
		name               string
		maxIndividualFiles *configRuntime.DynamicValue[int]
		expected           int64
	}{
		{
			name:               "only the biggest file gets its own chunk",
			maxIndividualFiles: configRuntime.NewDynamicValue(1),
			expected:           300,
		},
		{
			name:               "every file gets its own chunk",
			maxIndividualFiles: configRuntime.NewDynamicValue(3),
			expected:           100,
		},
		{
			name:               "limit above the file count lets every file qualify",
			maxIndividualFiles: configRuntime.NewDynamicValue(500),
			expected:           100,
		},
		{
			name:               "nil config value falls back to the default",
			maxIndividualFiles: nil,
			expected:           100, // default of 100 exceeds the 3 files, so the smallest wins
		},
	}

	writeSizedFiles := func(t *testing.T) (string, []string) {
		t.Helper()
		tempDir := t.TempDir()
		testFiles := []string{"file1.db", "file2.db", "file3.db"}
		for i, filename := range testFiles {
			err := os.WriteFile(filepath.Join(tempDir, filename), make([]byte, 100*(i+1)), 0o644)
			require.NoError(t, err)
		}
		return tempDir, testFiles
	}

	for _, tc := range bigFilesThresholdTests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tempDir, testFiles := writeSizedFiles(t)

			shard := &backup.ShardDescriptor{Name: "test-shard", Node: "test-node", Files: testFiles}
			u := &uploader{
				log: logrus.New(),
				cfg: config.Backup{MaxIndividualFiles: tc.maxIndividualFiles},
			}

			fileList, err := u.createFileList(shard, tempDir)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, fileList.BigFilesThreshold)
		})
	}

	// The uploader copies config.Backup, so an in-place override only reaches it if the
	// DynamicValue pointer survives that copy.
	t.Run("runtime override reaches an existing uploader", func(t *testing.T) {
		t.Parallel()
		tempDir, testFiles := writeSizedFiles(t)

		shard := &backup.ShardDescriptor{Name: "test-shard", Node: "test-node", Files: testFiles}
		cfg := config.Backup{MaxIndividualFiles: configRuntime.NewDynamicValue(3)}
		u := &uploader{log: logrus.New(), cfg: cfg}

		fileList, err := u.createFileList(shard, tempDir)
		require.NoError(t, err)
		require.Equal(t, int64(100), fileList.BigFilesThreshold)

		require.NoError(t, cfg.MaxIndividualFiles.SetValue(1))

		fileList, err = u.createFileList(shard, tempDir)
		require.NoError(t, err)
		assert.Equal(t, int64(300), fileList.BigFilesThreshold)
	})
}

// TestProcessShard tests the full write path from shard files to chunks with only
// the storage backend mocked. Real files are created on disk, and the real compress
// + createFileList logic runs end-to-end.
//
// Sizing note: with fewer than 100 files, BigFilesThreshold equals the smallest file size
// (clamped to MinChunkSize). bigFilesThreshold = max(MinChunkSize, BigFilesThreshold).
// Files >= bigFilesThreshold are "big" and get their own chunk.
// chunkTargetSize = max(ChunkTargetSize, bigFilesThreshold).
// To have small files pack together, set MinChunkSize above the file sizes.
//
// Cases with expectChunkFiles also verify chunk isolation: metadata files never
// leak into big/split-file chunks, and big files never appear in the metadata chunk.
func TestProcessShard(t *testing.T) {
	type testFile struct {
		relPath string
		size    int
	}

	inMemData := bytes.Repeat([]byte("M"), 50) // 3 in-memory files × 50 = 150 bytes total
	inMemFiles := map[string]struct{}{
		"shard1/counter.bin":    {},
		"shard1/proplength.bin": {},
		"shard1/version.bin":    {},
	}

	tests := []struct {
		name                 string
		files                []testFile
		chunkTargetSize      int64
		minChunkSize         int64
		splitFileSize        int64
		expectChunks         int
		expectBigFilesChunks map[string]int   // relPath → expected number of chunk keys in BigFilesChunk
		expectChunkFiles     map[int][]string // chunk index (0-based) → tar entry names (nil map = skip tar verification)
	}{
		{
			name: "all files fit in one chunk",
			files: []testFile{
				{"shard1/a.db", 100},
				{"shard1/b.db", 100},
				{"shard1/c.db", 100},
			},
			// MinChunkSize=500 > file sizes → files are "small" and pack together.
			// chunkTargetSize = max(5000, 500) = 5000.
			// in-mem(150) + 3×100 = 450 < 5000 → all in one chunk.
			minChunkSize:    500,
			chunkTargetSize: 5000,
			expectChunks:    1,
		},
		{
			name: "files split across multiple chunks",
			files: []testFile{
				{"shard1/a.db", 200},
				{"shard1/b.db", 200},
				{"shard1/c.db", 200},
				{"shard1/d.db", 200},
			},
			// MinChunkSize=500 → bigFilesThreshold=500, chunkTargetSize=500.
			// Files (200 each) < 500 → pack together.
			// Chunk 1: in-mem(150) + a(200) = 350. b: 550 > 500 → full.
			// Chunk 2: b(200) + c(200) = 400. d: 600 > 500 → full.
			// Chunk 3: d(200).
			minChunkSize:    500,
			chunkTargetSize: 500,
			expectChunks:    3,
		},
		{
			name: "big file gets own chunk",
			files: []testFile{
				{"shard1/small.db", 50},
				{"shard1/big.db", 500},
				{"shard1/small2.db", 50},
			},
			// MinChunkSize=200 → BigFilesThreshold=max(50,200)=200, minIndiv=200, chunkTarget=5000.
			// small(50) < 200 → packs. big(500) >= 200 → big → deferred.
			// Chunk 1: in-mem(150) + small(50) = 200. big is next but "big" and !firstFile
			//   → fillChunkWithSmallFiles picks up small2(50) = 250.
			// Chunk 2: big(500) alone.
			minChunkSize:         200,
			chunkTargetSize:      5000,
			expectChunks:         2,
			expectBigFilesChunks: map[string]int{"shard1/big.db": 1},
			expectChunkFiles: map[int][]string{
				0: {"shard1/counter.bin", "shard1/proplength.bin", "shard1/version.bin", "shard1/small.db", "shard1/small2.db"},
				1: {"shard1/big.db"},
			},
		},
		{
			name: "file split across chunks via splitFile mechanism",
			files: []testFile{
				{"shard1/small.db", 50},
				{"shard1/huge.db", 1000},
			},
			// MinChunkSize=200 → BigFilesThreshold=max(50,200)=200, minIndiv=200, chunkTarget=300.
			// small(50) < 200 → packs. huge(1000) >= 200 → big.
			// Chunk 1: in-mem(150) + small(50) = 200. huge deferred (big, !firstFile).
			// Chunk 2: huge is first file, big → WriteRegular: 1000 > 300 (splitFileSize)
			//   → WriteSplitFile writes first 300 bytes, returns SplitFile{AW:300}.
			// Chunk 3: WriteSplitFile writes 300 bytes (300-600).
			// Chunk 4: WriteSplitFile writes 300 bytes (600-900).
			// Chunk 5: WriteSplitFile writes remaining 100 bytes.
			minChunkSize:         200,
			chunkTargetSize:      300,
			splitFileSize:        300,
			expectChunks:         5,
			expectBigFilesChunks: map[string]int{"shard1/huge.db": 4}, // 4 chunk keys (chunks 2-5)
			expectChunkFiles: map[int][]string{
				0: {"shard1/counter.bin", "shard1/proplength.bin", "shard1/version.bin", "shard1/small.db"},
				1: {"shard1/huge.db"},
				2: {"shard1/huge.db"},
				3: {"shard1/huge.db"},
				4: {"shard1/huge.db"},
			},
		},
		{
			name: "first and only file is big non-split",
			files: []testFile{
				{"shard1/big.db", 500},
			},
			// MinChunkSize=200 → BigFilesThreshold=max(500,200)=500, minIndiv=500, chunkTarget=5000.
			// Chunk 1 (firstChunk=true): in-mem(150). big.db(500) >= 500 → big, !firstFile → deferred.
			// Chunk 2 (firstChunk=false): big.db first, big → written alone. Tracked in BigFilesChunk.
			minChunkSize:         200,
			chunkTargetSize:      5000,
			expectChunks:         2,
			expectBigFilesChunks: map[string]int{"shard1/big.db": 1},
			expectChunkFiles: map[int][]string{
				0: {"shard1/counter.bin", "shard1/proplength.bin", "shard1/version.bin"},
				1: {"shard1/big.db"},
			},
		},
		{
			name: "first real file is big and triggers split",
			files: []testFile{
				{"shard1/huge.db", 1000},
				{"shard1/small.db", 50},
			},
			// small.db brings BigFilesThreshold down: max(50, 200) = 200.
			// minIndiv=200, chunkTarget=max(300, 200)=300, splitFileSize=300.
			// huge(1000) >= 200 → big. small(50) < 200 → packs.
			// Chunk 1: in-mem(150). huge is first but big & !firstFile → fillSmall picks small(50)=200.
			// Chunk 2: huge first, big → WriteRegular: 1000 > 300 → WriteSplitFile writes first 300.
			// Chunks 3-4: split parts of 300 bytes each.
			// Chunk 5: final split part of 100 bytes.
			minChunkSize:         200,
			chunkTargetSize:      300,
			splitFileSize:        300,
			expectChunks:         5,
			expectBigFilesChunks: map[string]int{"shard1/huge.db": 4},
		},
		{
			name: "single big file is never split because chunkTarget adapts",
			files: []testFile{
				{"shard1/huge.db", 1000},
			},
			// With a single file, BigFilesThreshold = max(fileSize, MinChunkSize) >= fileSize.
			// So chunkTargetSize >= bigFilesThreshold >= fileSize, and
			// 0+fileSize > chunkTargetSize is always false → file is written whole.
			minChunkSize:    200,
			chunkTargetSize: 300,
			splitFileSize:   300,
			expectChunks:    2, // in-mem + big file written whole
		},
		{
			name: "multiple files each requiring splitting",
			files: []testFile{
				{"shard1/small.db", 50},
				{"shard1/huge1.db", 900},
				{"shard1/huge2.db", 900},
			},
			// MinChunkSize=200 → BigFilesThreshold=max(50,200)=200, minIndiv=200, chunkTarget=300.
			// small(50) < 200 → packs. huge1(900) >= 200 → big. huge2(900) >= 200 → big.
			// Chunk 1: in-mem(150) + small(50) = 200. huge1 deferred (big, !firstFile).
			// Chunk 2: huge1 first, big → WriteRegular: 900 > 300 → WriteSplitFile writes first 300.
			// Chunks 3-4: split parts of huge1 (300, 300 bytes). huge1 done, filesInShard has huge2.
			// Chunk 5: huge2 first, big → WriteRegular: 900 > 300 → WriteSplitFile writes first 300.
			// Chunks 6-7: split parts of huge2 (300, 300 bytes). huge2 done.
			minChunkSize:         200,
			chunkTargetSize:      300,
			splitFileSize:        300,
			expectChunks:         7,
			expectBigFilesChunks: map[string]int{"shard1/huge1.db": 3, "shard1/huge2.db": 3},
		},
		{
			name: "each file is big and gets own chunk",
			files: []testFile{
				{"shard1/a.db", 100},
				{"shard1/b.db", 200},
				{"shard1/c.db", 300},
			},
			// MinChunkSize=0 → BigFilesThreshold=100 (smallest), minIndiv=100, chunkTarget=10000.
			// All files >= 100 → all "big" → each gets own chunk.
			// Chunk 1: in-mem(150). a.db is big, !firstFile → fillSmall: none → return.
			// Chunk 2: a.db alone. Chunk 3: b.db alone. Chunk 4: c.db alone.
			minChunkSize:         0,
			chunkTargetSize:      10000,
			expectChunks:         4,
			expectBigFilesChunks: map[string]int{"shard1/a.db": 1, "shard1/b.db": 1, "shard1/c.db": 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tempDir := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(tempDir, "shard1"), os.ModePerm))

			var fileNames []string
			for _, f := range tt.files {
				require.NoError(t, os.WriteFile(
					filepath.Join(tempDir, f.relPath),
					bytes.Repeat([]byte("X"), f.size), 0o644))
				fileNames = append(fileNames, f.relPath)
			}

			var mu sync.Mutex
			chunkData := make(map[string]*bytes.Buffer)

			mockBackend := modulecapabilities.NewMockBackupBackend(t)
			mockBackend.EXPECT().SourceDataPath().Return(tempDir)
			mockBackend.EXPECT().Write(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, _ string, key string, _ string, _ string, r backup.ReadCloserWithError) (int64, error) {
					buf := &bytes.Buffer{}
					n, _ := io.Copy(buf, r)
					r.Close()
					mu.Lock()
					chunkData[key] = buf
					mu.Unlock()
					return n, nil
				})

			shard := &backup.ShardDescriptor{
				Name:                  "shard1",
				Node:                  "node1",
				Files:                 fileNames,
				DocIDCounterPath:      "shard1/counter.bin",
				DocIDCounter:          inMemData,
				PropLengthTrackerPath: "shard1/proplength.bin",
				PropLengthTracker:     inMemData,
				ShardVersionPath:      "shard1/version.bin",
				Version:               inMemData,
			}

			u := &uploader{
				cfg: config.Backup{
					ChunkTargetSize: tt.chunkTargetSize,
					MinChunkSize:    tt.minChunkSize,
					SplitFileSize:   tt.splitFileSize,
				},
				backend: nodeStore{
					objectStore: objectStore{
						backend: mockBackend,
					},
				},
				zipConfig: zipConfig{
					Level:      int(NoCompression),
					GoPoolSize: 1,
				},
				log: logrus.New(),
			}

			var lastChunk atomic.Int32
			results, err := u.processShard(context.Background(), shard, "TestClass", &lastChunk, "", "", u.backend.SourceDataPath())
			require.NoError(t, err)
			require.Len(t, results, tt.expectChunks, "expected %d chunks", tt.expectChunks)

			// Verify sequential chunk IDs.
			for i, r := range results {
				assert.Equal(t, int32(i+1), r.chunk, "chunk ID at index %d", i)
				assert.Equal(t, []string{"shard1"}, r.shards)
			}
			assert.Equal(t, int32(tt.expectChunks), lastChunk.Load())
			assert.Len(t, chunkData, tt.expectChunks, "backend.Write call count")

			// Verify BigFilesChunk tracking.
			if tt.expectBigFilesChunks != nil {
				require.NotNil(t, shard.BigFilesChunk, "expected BigFilesChunk to be populated")
				assert.Len(t, shard.BigFilesChunk, len(tt.expectBigFilesChunks), "BigFilesChunk entry count")
				for relPath, expectedKeyCount := range tt.expectBigFilesChunks {
					info, ok := shard.BigFilesChunk[relPath]
					require.True(t, ok, "expected %s in BigFilesChunk", relPath)
					assert.Len(t, info.ChunkKeys, expectedKeyCount, "chunk key count for %s", relPath)
				}
			}

			// Verify tar entry names per chunk (chunk isolation).
			for chunkIdx, expectedFiles := range tt.expectChunkFiles {
				chunkID := int32(chunkIdx + 1)
				key := fmt.Sprintf("TestClass/chunk-%d", chunkID)
				buf, ok := chunkData[key]
				require.True(t, ok, "chunk %d data not captured (key=%s)", chunkIdx, key)

				var tarFiles []string
				tr := tar.NewReader(buf) // NoCompression: raw tar, no gzip wrapper
				for {
					hdr, err := tr.Next()
					if err == io.EOF {
						break
					}
					require.NoError(t, err, "reading tar entry in chunk %d", chunkIdx)
					tarFiles = append(tarFiles, hdr.Name)
				}

				require.ElementsMatch(t, expectedFiles, tarFiles,
					"chunk %d: expected files %v, got %v", chunkIdx, expectedFiles, tarFiles)

				// For the metadata-only chunk (chunk 0), verify no big/split files leaked in.
				if chunkIdx == 0 {
					for _, f := range tarFiles {
						if _, isMeta := inMemFiles[f]; !isMeta {
							for _, tf := range tt.files {
								if tf.relPath == f {
									assert.Less(t, int64(tf.size), tt.minChunkSize,
										"chunk 0 contains big file %s (size=%d) alongside metadata", f, tf.size)
								}
							}
						}
					}
				}

				// For non-first chunks, verify metadata files never appear.
				if chunkIdx > 0 {
					for _, f := range tarFiles {
						_, isMeta := inMemFiles[f]
						assert.False(t, isMeta,
							"chunk %d contains metadata file %s — metadata must only be in the first chunk", chunkIdx, f)
					}
				}
			}
		})
	}

	t.Run("shared lastChunk counter across shards", func(t *testing.T) {
		t.Parallel()
		// drainWriter is a mock Write implementation that drains the reader to unblock the pipe.
		drainWriter := func(_ context.Context, _ string, _ string, _ string, _ string, r backup.ReadCloserWithError) (int64, error) {
			n, _ := io.Copy(io.Discard, r)
			r.Close()
			return n, nil
		}

		tempDir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(tempDir, "s1"), os.ModePerm))
		require.NoError(t, os.MkdirAll(filepath.Join(tempDir, "s2"), os.ModePerm))
		require.NoError(t, os.WriteFile(filepath.Join(tempDir, "s1", "a.db"), bytes.Repeat([]byte("A"), 100), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(tempDir, "s2", "b.db"), bytes.Repeat([]byte("B"), 100), 0o644))

		mockBackend := modulecapabilities.NewMockBackupBackend(t)
		mockBackend.EXPECT().SourceDataPath().Return(tempDir)
		mockBackend.EXPECT().Write(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(drainWriter)

		u := &uploader{
			cfg: config.Backup{ChunkTargetSize: 10000, MinChunkSize: 500},
			backend: nodeStore{
				objectStore: objectStore{backend: mockBackend},
			},
			zipConfig: zipConfig{Level: int(NoCompression), GoPoolSize: 1},
			log:       logrus.New(),
		}

		var lastChunk atomic.Int32

		results1, err := u.processShard(context.Background(),
			&backup.ShardDescriptor{
				Name: "s1", Node: "node1", Files: []string{"s1/a.db"},
				DocIDCounterPath: "s1/c.bin", DocIDCounter: inMemData,
				PropLengthTrackerPath: "s1/p.bin", PropLengthTracker: inMemData,
				ShardVersionPath: "s1/v.bin", Version: inMemData,
			},
			"TestClass", &lastChunk, "", "", u.backend.SourceDataPath())
		require.NoError(t, err)

		results2, err := u.processShard(context.Background(),
			&backup.ShardDescriptor{
				Name: "s2", Node: "node1", Files: []string{"s2/b.db"},
				DocIDCounterPath: "s2/c.bin", DocIDCounter: inMemData,
				PropLengthTrackerPath: "s2/p.bin", PropLengthTracker: inMemData,
				ShardVersionPath: "s2/v.bin", Version: inMemData,
			},
			"TestClass", &lastChunk, "", "", u.backend.SourceDataPath())
		require.NoError(t, err)

		assert.Equal(t, int32(1), results1[0].chunk)
		assert.Equal(t, int32(2), results2[0].chunk)
		assert.Equal(t, int32(2), lastChunk.Load())
	})
}

// TestProcessShardEvenSplitSizes verifies that split file chunks are roughly
// the same size rather than producing one large chunk and a tiny remainder.
// Uses NoCompression so archive sizes directly reflect data sizes.
func TestProcessShardEvenSplitSizes(t *testing.T) {
	inMemData := bytes.Repeat([]byte("M"), 50)

	tests := []struct {
		name          string
		fileSize      int
		splitFileSize int64
		chunkTarget   int64
		minChunkSize  int64
		wantParts     int
	}{
		{
			name:          "6000 split by 5000 → 2 even chunks",
			fileSize:      6000,
			splitFileSize: 5000,
			chunkTarget:   5000,
			minChunkSize:  200,
			wantParts:     2,
		},
		{
			name:          "1000 split by 300 → 4 even chunks",
			fileSize:      1000,
			splitFileSize: 300,
			chunkTarget:   300,
			minChunkSize:  200,
			wantParts:     4,
		},
		{
			name:          "700 split by 300 → 3 even chunks",
			fileSize:      700,
			splitFileSize: 300,
			chunkTarget:   300,
			minChunkSize:  200,
			wantParts:     3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tempDir := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(tempDir, "shard1"), os.ModePerm))

			// Small file pulls bigFilesThreshold down so the large file takes the split path.
			require.NoError(t, os.WriteFile(
				filepath.Join(tempDir, "shard1", "small.db"),
				bytes.Repeat([]byte("s"), 50), 0o644))
			require.NoError(t, os.WriteFile(
				filepath.Join(tempDir, "shard1", "big.db"),
				bytes.Repeat([]byte("B"), tt.fileSize), 0o644))

			var mu sync.Mutex
			chunkSizes := make(map[string]int64)

			mockBackend := modulecapabilities.NewMockBackupBackend(t)
			mockBackend.EXPECT().SourceDataPath().Return(tempDir)
			mockBackend.EXPECT().Write(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, _ string, key string, _ string, _ string, r backup.ReadCloserWithError) (int64, error) {
					n, _ := io.Copy(io.Discard, r)
					r.Close()
					mu.Lock()
					chunkSizes[key] = n
					mu.Unlock()
					return n, nil
				})

			shard := &backup.ShardDescriptor{
				Name:                  "shard1",
				Node:                  "node1",
				Files:                 []string{"shard1/small.db", "shard1/big.db"},
				DocIDCounterPath:      "shard1/counter.bin",
				DocIDCounter:          inMemData,
				PropLengthTrackerPath: "shard1/proplength.bin",
				PropLengthTracker:     inMemData,
				ShardVersionPath:      "shard1/version.bin",
				Version:               inMemData,
			}

			u := &uploader{
				cfg: config.Backup{
					ChunkTargetSize: tt.chunkTarget,
					MinChunkSize:    tt.minChunkSize,
					SplitFileSize:   tt.splitFileSize,
				},
				backend: nodeStore{
					objectStore: objectStore{backend: mockBackend},
				},
				zipConfig: zipConfig{Level: int(NoCompression), GoPoolSize: 1},
				log:       logrus.New(),
			}

			var lastChunk atomic.Int32
			results, err := u.processShard(context.Background(), shard, "TestClass", &lastChunk, "", "", u.backend.SourceDataPath())
			require.NoError(t, err)

			// First chunk has small files + in-memory data; skip it.
			// The remaining chunks contain the split parts of big.db.
			require.True(t, len(results) > 1, "expected more than 1 chunk")
			splitChunks := results[1:]
			require.Len(t, splitChunks, tt.wantParts, "number of split chunks")

			// Collect sizes of the split-file chunks.
			var sizes []int64
			for _, r := range splitChunks {
				key := fmt.Sprintf("TestClass/chunk-%d", r.chunk)
				sizes = append(sizes, chunkSizes[key])
			}

			// Assert all split chunks are roughly the same size.
			// With no compression and tar overhead being small relative to data,
			// the largest chunk should be at most 20% bigger than the smallest.
			minSize, maxSize := sizes[0], sizes[0]
			for _, s := range sizes[1:] {
				if s < minSize {
					minSize = s
				}
				if s > maxSize {
					maxSize = s
				}
			}
			assert.True(t, float64(maxSize) <= float64(minSize)*1.2,
				"chunks should be roughly equal: min=%d max=%d (ratio %.1f%%)",
				minSize, maxSize, float64(maxSize)*100/float64(minSize))
		})
	}
}

func TestCalculateBigFilesThreshold(t *testing.T) {
	const mb = 1 << 20

	// Helper to create fileSizes map with n files of increasing size starting at 2MB
	makeFiles := func(n int) map[string]int64 {
		files := make(map[string]int64, n)
		for i := range n {
			files[filepath.Join("dir", filepath.Base(
				filepath.Join("f", string(rune('a'+i%26))+string(rune('0'+i/26))),
			))] = int64((i + 2)) * mb
		}
		return files
	}

	tests := []struct {
		name               string
		fileSizes          map[string]int64
		numSkippedFiles    int
		maxIndividualFiles int
		expected           int64
	}{
		{
			name:               "empty files returns minSize",
			fileSizes:          map[string]int64{},
			numSkippedFiles:    0,
			maxIndividualFiles: 100,
			expected:           mb,
		},
		{
			name:               "empty files with skipped returns minSize",
			fileSizes:          map[string]int64{},
			numSkippedFiles:    50,
			maxIndividualFiles: 100,
			expected:           mb,
		},
		{
			name:               "single small file no skipped",
			fileSizes:          map[string]int64{"a.db": 500},
			numSkippedFiles:    0,
			maxIndividualFiles: 100,
			expected:           mb, // below minSize
		},
		{
			name:               "single large file no skipped",
			fileSizes:          map[string]int64{"a.db": 5 * mb},
			numSkippedFiles:    0,
			maxIndividualFiles: 100,
			expected:           5 * mb,
		},
		{
			name:               "fewer than k files - returns smallest",
			fileSizes:          map[string]int64{"a.db": 2 * mb, "b.db": 5 * mb, "c.db": 3 * mb},
			numSkippedFiles:    0,
			maxIndividualFiles: 100,
			expected:           2 * mb, // k=100, only 3 files, smallest is 2MB
		},
		{
			name:               "skipped reduces k - changes result",
			fileSizes:          makeFiles(105), // files from 2MB to 106MB
			numSkippedFiles:    0,
			maxIndividualFiles: 100,
			expected:           7 * mb, // k=100, 105 files, 100th largest = 6th smallest (index 5) = 7MB
		},
		{
			name:               "skipped 50 reduces k to 50",
			fileSizes:          makeFiles(105), // files from 2MB to 106MB
			numSkippedFiles:    50,
			maxIndividualFiles: 100,
			expected:           57 * mb, // k=50, 50th largest = 56th smallest (index 55) = 57MB
		},
		{
			name:               "skipped 99 reduces k to 1 - returns largest",
			fileSizes:          makeFiles(105),
			numSkippedFiles:    99,
			maxIndividualFiles: 100,
			expected:           106 * mb, // k=1, returns the largest file
		},
		{
			name:               "skipped >= 100 clamps k to 1",
			fileSizes:          makeFiles(105),
			numSkippedFiles:    100,
			maxIndividualFiles: 100,
			expected:           106 * mb, // k=max(100-100,1)=1, returns largest
		},
		{
			name:               "skipped > 100 clamps k to 1",
			fileSizes:          makeFiles(105),
			numSkippedFiles:    200,
			maxIndividualFiles: 100,
			expected:           106 * mb,
		},
		{
			name:               "limit below default shrinks k",
			fileSizes:          makeFiles(105), // files from 2MB to 106MB
			numSkippedFiles:    0,
			maxIndividualFiles: 10,
			expected:           97 * mb, // k=10, 10th largest = 96th smallest (index 95) = 97MB
		},
		{
			name:               "limit above default grows k",
			fileSizes:          makeFiles(105), // files from 2MB to 106MB
			numSkippedFiles:    0,
			maxIndividualFiles: 105,
			expected:           2 * mb, // k=105, all files qualify, smallest is 2MB
		},
		{
			name:               "limit above file count returns smallest",
			fileSizes:          makeFiles(105),
			numSkippedFiles:    0,
			maxIndividualFiles: 500,
			expected:           2 * mb,
		},
		{
			name:               "raised limit still clamps to minSize",
			fileSizes:          map[string]int64{"a.db": 500, "b.db": 800, "c.db": 1200},
			numSkippedFiles:    0,
			maxIndividualFiles: 500, // every file qualifies, but all are below minSize
			expected:           mb,
		},
		{
			name:               "lowered limit still clamps to minSize",
			fileSizes:          map[string]int64{"a.db": 500, "b.db": 800, "c.db": 1200},
			numSkippedFiles:    0,
			maxIndividualFiles: 1, // biggest file is still below minSize
			expected:           mb,
		},
		{
			name:               "limit of 1 returns largest",
			fileSizes:          makeFiles(105),
			numSkippedFiles:    0,
			maxIndividualFiles: 1,
			expected:           106 * mb,
		},
		{
			name:               "skipped exceeds raised limit clamps k to 1",
			fileSizes:          makeFiles(105),
			numSkippedFiles:    200,
			maxIndividualFiles: 150,
			expected:           106 * mb, // k=max(150-200,1)=1, returns largest
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			result := calculateBigFilesThreshold(tc.fileSizes, tc.numSkippedFiles, tc.maxIndividualFiles, mb)
			assert.Equal(t, tc.expected, result)
		})
	}
}

// TestReadAndUnzipChunk_TrailingBytes verifies that readAndUnzipChunk does not
// deadlock when the backend sends trailing bytes after a valid compressed tar
// stream. This reproduces a real-world hang where the gzip/zstd decompressor
// detects end-of-stream and ReadChunk returns, but io.Copy in the readFn
// goroutine is still trying to write remaining bytes to the pipe. Without the
// fix (closing the pipe reader after ReadChunk), the write blocks forever
// because nobody reads from the pipe anymore.
func TestReadAndUnzipChunk_TrailingBytes(t *testing.T) {
	// Build a valid gzip-compressed tar archive containing one small file.
	var archiveBuf bytes.Buffer
	gw := gzip.NewWriter(&archiveBuf)
	tw := tar.NewWriter(gw)
	fileContent := []byte("hello world")
	require.NoError(t, tw.WriteHeader(&tar.Header{
		Name: "testfile.txt",
		Mode: 0o644,
		Size: int64(len(fileContent)),
	}))
	_, err := tw.Write(fileContent)
	require.NoError(t, err)
	require.NoError(t, tw.Close())
	require.NoError(t, gw.Close())

	// Append trailing bytes after the valid gzip stream. This simulates
	// extra data on the wire (padding, second gzip member, etc.) that the
	// decompressor does not need. The pipe write of these bytes will block
	// if the pipe reader is not closed after ReadChunk returns.
	trailing := make([]byte, 4096)
	archiveBuf.Write(trailing)
	archiveData := archiveBuf.Bytes()

	destDir := t.TempDir()
	fw := &fileWriter{
		logger: logrus.New(),
	}

	done := make(chan error, 1)
	go func() {
		done <- fw.readAndUnzipChunk(destDir, backup.CompressionGZIP, "test-chunk",
			func(w io.WriteCloser) error {
				defer w.Close()
				_, err := io.Copy(w, bytes.NewReader(archiveData))
				return err
			})
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("readAndUnzipChunk deadlocked: pipe reader was not closed after ReadChunk returned")
	}

	// Verify the file was extracted correctly.
	got, err := os.ReadFile(filepath.Join(destDir, "testfile.txt"))
	require.NoError(t, err)
	assert.Equal(t, fileContent, got)
}

// TestFileWriter_Write_MaterializedNameAlignment pins the asymmetry:
// staging dir uses the post-strip name (so RAFT's RestoreClassDir
// finds it), chunk-key uses the source name (immutable object-storage path).
// Crossing them makes RestoreClassDir silently no-op — schema applies, no data.
func TestFileWriter_Write_MaterializedNameAlignment(t *testing.T) {
	tempDir := t.TempDir()

	var capturedKey string
	mockBackend := modulecapabilities.NewMockBackupBackend(t)
	mockBackend.EXPECT().SourceDataPath().Return(tempDir)
	mockBackend.EXPECT().
		Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _, key, _, _ string, w io.WriteCloser) (int64, error) {
			capturedKey = key
			_ = w.Close() // signal EOF to the tar reader
			return 0, nil
		})

	fw := newFileWriter(nil, nodeStore{
		objectStore: objectStore{backend: mockBackend},
	}, logrus.New())

	desc := &backup.ClassDescriptor{
		Name:   "ns1:Foo",
		Shards: []*backup.ShardDescriptor{{Name: "s1", Node: "n1"}},
		Chunks: map[int32][]string{0: nil},
	}

	// Write may error on the empty stream; the side effects we assert below
	// both happen before that point.
	_ = fw.Write(context.Background(), desc, "Foo", "", "", backup.CompressionNone)

	info, err := os.Stat(filepath.Join(tempDir, TempDirectory, "Foo"))
	require.NoError(t, err, "staging dir must be created at the materialized name")
	require.True(t, info.IsDir())

	_, err = os.Stat(filepath.Join(tempDir, TempDirectory, "ns1:Foo"))
	require.True(t, os.IsNotExist(err),
		"staging dir must not be created at the source name (would break RestoreClassDir)")

	require.Equal(t, "ns1:Foo/chunk-0", capturedKey,
		"chunk key must use desc.Name, not the materialized name")
}

// TestFileWriter_Write_StripRenamesInnerIndexDir pins the second half of the
// strip plumbing. Tarball entries were uploaded keyed by the source class's
// lowercased indexID (adapters/repos/db/index.go:indexID); RestoreClassDir
// moves classTempDir contents into dataPath verbatim. Without an in-place
// rename of <tempDir>/Foo/ns1:foo -> <tempDir>/Foo/foo the schema applies
// at name "Foo" while data sits at dataPath/ns1:foo — silent corruption.
func TestFileWriter_Write_StripRenamesInnerIndexDir(t *testing.T) {
	tempDir := t.TempDir()
	shardPayload := []byte("shard-bytes")

	// Tar entry is keyed under the source class's lowercased indexID; the
	// reader in readAndUnzipChunk needs the chunk to end on a clean tar EOF.
	var tarBuf bytes.Buffer
	tw := tar.NewWriter(&tarBuf)
	require.NoError(t, tw.WriteHeader(&tar.Header{
		Name:    "ns1:foo/shard1/segment.db",
		Mode:    0o644,
		Size:    int64(len(shardPayload)),
		ModTime: time.Now(),
	}))
	_, err := tw.Write(shardPayload)
	require.NoError(t, err)
	require.NoError(t, tw.Close())

	mockBackend := modulecapabilities.NewMockBackupBackend(t)
	mockBackend.EXPECT().SourceDataPath().Return(tempDir)
	mockBackend.EXPECT().
		Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _, _, _, _ string, w io.WriteCloser) (int64, error) {
			n, err := io.Copy(w, bytes.NewReader(tarBuf.Bytes()))
			_ = w.Close()
			return n, err
		})

	fw := newFileWriter(nil, nodeStore{
		objectStore: objectStore{backend: mockBackend},
	}, logrus.New())

	desc := &backup.ClassDescriptor{
		Name:   "ns1:Foo",
		Shards: []*backup.ShardDescriptor{{Name: "shard1", Node: "n1"}},
		Chunks: map[int32][]string{0: {"shard1"}},
	}

	require.NoError(t, fw.Write(context.Background(), desc, "Foo", "", "", backup.CompressionNone))

	renamed := filepath.Join(tempDir, TempDirectory, "Foo", "foo", "shard1", "segment.db")
	got, err := os.ReadFile(renamed)
	require.NoError(t, err, "shard file must be reachable under the materialized indexID")
	require.Equal(t, shardPayload, got)

	// The source-named directory must be gone — otherwise RestoreClassDir
	// would move data to both old and new index paths.
	_, err = os.Stat(filepath.Join(tempDir, TempDirectory, "Foo", "ns1:foo"))
	require.True(t, os.IsNotExist(err),
		"source-indexID dir must not survive the strip rename")
}

func tarOfEntries(t *testing.T, entries ...string) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, name := range entries {
		if strings.HasSuffix(name, "/") {
			require.NoError(t, tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeDir, Mode: 0o755}))
			continue
		}
		body := []byte("evil")
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(body))}))
		_, err := tw.Write(body)
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())
	return buf.Bytes()
}

func TestFileWriter_Write_RefusesForeignTopLevelEntries(t *testing.T) {
	tests := []struct {
		name         string
		descName     string
		materialized string
		entries      []string
		baseEntries  []string
		attemptID    string
		wantErr      string
		wantStaged   string
	}{
		{name: "marker stamped", descName: "Movies", materialized: "Movies", attemptID: "a1", entries: []string{"movies/s1/seg.db"}, wantStaged: "movies/s1/seg.db"},
		{name: "archive marker overwrites own", descName: "Movies", materialized: "Movies", attemptID: "a1", entries: []string{"movies/s1/seg.db", stagingMarkerFile}, wantErr: stagingMarkerFile},
		{name: "archive marker without attempt", descName: "Movies", materialized: "Movies", entries: []string{"movies/s1/seg.db", stagingMarkerFile}, wantErr: stagingMarkerFile},
		{name: "only index dir", descName: "Movies", materialized: "Movies", entries: []string{"movies/s1/seg.db"}, wantStaged: "movies/s1/seg.db"},
		{name: "root file", descName: "Movies", materialized: "Movies", entries: []string{"classifications.db"}, wantErr: "classifications.db"},
		{name: "other class dir", descName: "Movies", materialized: "Movies", entries: []string{"otherclass/x"}, wantErr: "otherclass"},
		{name: "index name as regular file", descName: "Movies", materialized: "Movies", entries: []string{"movies"}, wantErr: "movies"},
		{name: "case variant", descName: "Movies", materialized: "Movies", entries: []string{"Movies/x"}, wantErr: "Movies"},
		{name: "index dir plus root file", descName: "Movies", materialized: "Movies", entries: []string{"movies/s1/seg.db", "classifications.db"}, wantErr: "classifications.db"},
		{name: "strip", descName: "ns1:Foo", materialized: "Foo", entries: []string{"ns1:foo/s1/seg.db"}, wantStaged: "foo/s1/seg.db"},
		{name: "strip plus root file", descName: "ns1:Foo", materialized: "Foo", entries: []string{"ns1:foo/s1/seg.db", "evil.db"}, wantErr: "evil.db"},
		{name: "root file from base backup", descName: "Movies", materialized: "Movies", entries: []string{"movies/s1/seg.db"}, baseEntries: []string{"classifications.db"}, wantErr: "classifications.db"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			served := map[string][]byte{"cur/n1/" + chunkKey(tc.descName, 0): tarOfEntries(t, tc.entries...)}
			shard := &backup.ShardDescriptor{Name: "s1", Node: "n1"}
			if tc.baseEntries != nil {
				baseKey := chunkKey(tc.descName, 9)
				served["base/n1/"+baseKey] = tarOfEntries(t, tc.baseEntries...)
				shard.IncrementalBackupInfo.FilesPerBackup = map[string][]backup.IncrementalBackupInfo{
					"base": {{File: "x", ChunkKeys: []string{baseKey}}},
				}
			}

			mockBackend := modulecapabilities.NewMockBackupBackend(t)
			mockBackend.EXPECT().SourceDataPath().Return(tempDir)
			mockBackend.EXPECT().
				Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, backupID, key, _, _ string, w io.WriteCloser) (int64, error) {
					defer w.Close()
					data, ok := served[backupID+"/"+key]
					if !ok {
						return 0, fmt.Errorf("chunk not found: %s/%s", backupID, key)
					}
					return io.Copy(w, bytes.NewReader(data))
				})

			fw := newFileWriter(nil, nodeStore{
				objectStore: objectStore{backend: mockBackend, backupId: "cur/n1", node: "n1"},
			}, logrus.New()).withAttemptID(tc.attemptID)
			desc := &backup.ClassDescriptor{
				Name:   tc.descName,
				Shards: []*backup.ShardDescriptor{shard},
				Chunks: map[int32][]string{0: {"s1"}},
			}

			err := fw.Write(context.Background(), desc, tc.materialized, "", "", backup.CompressionNone)
			classTempDir := filepath.Join(tempDir, TempDirectory, tc.materialized)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				_, statErr := os.Stat(classTempDir)
				require.True(t, os.IsNotExist(statErr), "staging dir must be removed, got %v", statErr)
				return
			}
			require.NoError(t, err)
			require.FileExists(t, filepath.Join(classTempDir, tc.wantStaged))
			marker, err := os.ReadFile(filepath.Join(classTempDir, stagingMarkerFile))
			if tc.attemptID == "" {
				require.True(t, os.IsNotExist(err), "no marker without an attempt, got %v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.attemptID, string(marker))
		})
	}
}

func TestRestoreClassDir_OnlyAdoptsIndexDir(t *testing.T) {
	writeFile := func(t *testing.T, p, content string) {
		t.Helper()
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
		require.NoError(t, os.WriteFile(p, []byte(content), 0o644))
	}
	assertAbsent := func(t *testing.T, p string) {
		t.Helper()
		_, err := os.Lstat(p)
		require.True(t, os.IsNotExist(err), "%s must not exist, got %v", p, err)
	}
	tests := []struct {
		name    string
		setup   func(t *testing.T, stage, data string)
		wantErr string
		check   func(t *testing.T, data string)
	}{
		{
			name: "index dir moved",
			setup: func(t *testing.T, stage, _ string) {
				writeFile(t, filepath.Join(stage, "movies", "s1", "seg.db"), "seg")
			},
			check: func(t *testing.T, data string) {
				require.FileExists(t, filepath.Join(data, "movies", "s1", "seg.db"))
			},
		},
		{
			name: "root file refused",
			setup: func(t *testing.T, stage, data string) {
				writeFile(t, filepath.Join(data, "classifications.db"), "good")
				writeFile(t, filepath.Join(stage, "classifications.db"), "evil")
			},
			wantErr: "classifications.db",
			check: func(t *testing.T, data string) {
				got, err := os.ReadFile(filepath.Join(data, "classifications.db"))
				require.NoError(t, err)
				require.Equal(t, "good", string(got))
			},
		},
		{
			name: "other class dir refused",
			setup: func(t *testing.T, stage, _ string) {
				writeFile(t, filepath.Join(stage, "otherclass", "x"), "evil")
			},
			wantErr: "otherclass",
			check: func(t *testing.T, data string) {
				assertAbsent(t, filepath.Join(data, "otherclass"))
			},
		},
		{
			name: "index name as regular file refused",
			setup: func(t *testing.T, stage, _ string) {
				writeFile(t, filepath.Join(stage, "movies"), "evil")
			},
			wantErr: "movies",
			check: func(t *testing.T, data string) {
				assertAbsent(t, filepath.Join(data, "movies"))
			},
		},
		{
			name: "index name as symlink refused",
			setup: func(t *testing.T, stage, _ string) {
				target := t.TempDir()
				writeFile(t, filepath.Join(target, "s1", "seg.db"), "evil")
				require.NoError(t, os.MkdirAll(stage, 0o755))
				require.NoError(t, os.Symlink(target, filepath.Join(stage, "movies")))
			},
			wantErr: "movies",
			check: func(t *testing.T, data string) {
				assertAbsent(t, filepath.Join(data, "movies"))
			},
		},
		{
			name: "index dir moved and root file refused",
			setup: func(t *testing.T, stage, _ string) {
				writeFile(t, filepath.Join(stage, "movies", "s1", "seg.db"), "seg")
				writeFile(t, filepath.Join(stage, "classifications.db"), "evil")
			},
			wantErr: "classifications.db",
			check: func(t *testing.T, data string) {
				require.FileExists(t, filepath.Join(data, "movies", "s1", "seg.db"))
				assertAbsent(t, filepath.Join(data, "classifications.db"))
			},
		},
		{
			name:  "no staging dir",
			check: func(t *testing.T, data string) {},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data := t.TempDir()
			stage := filepath.Join(data, TempDirectory, "Movies")
			if tc.setup != nil {
				tc.setup(t, stage, data)
			}
			err := RestoreClassDir(data)("Movies")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			tc.check(t, data)
			assertAbsent(t, stage)
		})
	}
}

// TestFileWriter_Write_ZeroShardsResetsStaleStaging pins that a class with no local shards leaves no stale staging behind.
func TestFileWriter_Write_ZeroShardsResetsStaleStaging(t *testing.T) {
	tests := []struct {
		name         string
		descName     string
		materialized string
		shards       []*backup.ShardDescriptor
	}{
		{name: "nil shards", descName: "Movies", materialized: "Movies"},
		{name: "empty shards", descName: "Movies", materialized: "Movies", shards: []*backup.ShardDescriptor{}},
		{name: "strip nil shards", descName: "ns1:Foo", materialized: "Foo"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			classTempDir := filepath.Join(tempDir, TempDirectory, tc.materialized)
			stale := filepath.Join(classTempDir, strings.ToLower(tc.materialized), "somefile")
			require.NoError(t, os.MkdirAll(filepath.Dir(stale), 0o755))
			require.NoError(t, os.WriteFile(stale, []byte("stale"), 0o644))

			mockBackend := modulecapabilities.NewMockBackupBackend(t)
			mockBackend.EXPECT().SourceDataPath().Return(tempDir)
			fw := newFileWriter(nil, nodeStore{
				objectStore: objectStore{backend: mockBackend, backupId: "cur/n1", node: "n1"},
			}, logrus.New()).withStagingProof(newStagingProof(&fakeProver{}, nil, nil))
			desc := &backup.ClassDescriptor{Name: tc.descName, Shards: tc.shards}

			require.NoError(t, fw.Write(context.Background(), desc, tc.materialized, "", "", backup.CompressionNone))
			_, err := os.Lstat(classTempDir)
			require.True(t, os.IsNotExist(err), "stale staging dir %s must be removed, got %v", classTempDir, err)
		})
	}
}

func TestFileWriter_WriteTempFilesJoinsExtractorsBeforeReturning(t *testing.T) {
	errChunk := errors.New("chunk unavailable")
	tests := []struct {
		name         string
		cancelCaller bool
		wantErr      error
	}{
		{name: "another chunk fails", wantErr: errChunk},
		{name: "caller cancels", cancelCaller: true, wantErr: context.Canceled},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			classTempDir := filepath.Join(t.TempDir(), TempDirectory, "Movies")
			require.NoError(t, os.MkdirAll(classTempDir, 0o755))
			parked, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			mockBackend := modulecapabilities.NewMockBackupBackend(t)
			mockBackend.EXPECT().SourceDataPath().Return(t.TempDir()).Maybe()
			mockBackend.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(ctx context.Context, _, _, _, _ string, w io.WriteCloser) (int64, error) {
					defer w.Close()
					switch calls.Add(1) {
					case 1:
						close(parked)
						<-release
						return 0, ctx.Err()
					default:
						if tc.cancelCaller {
							<-ctx.Done()
							return 0, ctx.Err()
						}
						return 0, errChunk
					}
				})
			fw := newFileWriter(nil, nodeStore{objectStore: objectStore{backend: mockBackend, backupId: "b1", node: "n1"}}, logrus.New())
			fw.GoPoolSize = 2
			joining := make(chan struct{})
			fw.beforeJoin = func() { close(joining) }
			desc := &backup.ClassDescriptor{Name: "Movies", Chunks: map[int32][]string{0: nil, 1: nil, 2: nil, 3: nil}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			done := make(chan error, 1)
			enterrors.GoWrapper(func() {
				done <- fw.writeTempFiles(ctx, classTempDir, "", "", desc, backup.CompressionNone)
			}, logrus.New())
			select {
			case <-parked:
			case <-time.After(testHangGuard):
				t.Fatal("no extractor started")
			}
			if tc.cancelCaller {
				cancel()
			}
			select {
			case err := <-done:
				close(release)
				t.Fatalf("writeTempFiles returned while an extractor was still running: %v", err)
			case <-joining:
			case <-time.After(testHangGuard):
				t.Fatal("writeTempFiles neither returned nor joined")
			}
			close(release)
			select {
			case err := <-done:
				require.ErrorIs(t, err, tc.wantErr)
			case <-time.After(testHangGuard):
				t.Fatal("writeTempFiles never returned")
			}
		})
	}
}

// TestFileWriter_Write_KeepsStagingOfPendingAttempt pins that a new attempt resets foreign staging only after proving no committed RESTORE_CLASS needs it.
func TestFileWriter_Write_KeepsStagingOfPendingAttempt(t *testing.T) {
	staged := []*backup.ShardDescriptor{{Name: "s1", Node: "n1"}}
	errBarrier := errors.New("no leader")
	tests := []struct {
		name        string
		shards      []*backup.ShardDescriptor
		noDir       bool
		marker      string
		noProver    bool
		barrierErr  error
		waitErr     error
		applyA1     bool
		wantProofs  int
		wantErr     bool
		wantAdopted bool
	}{
		{name: "pending a1 applies during the proof, no local shard", marker: "a1", applyA1: true, wantProofs: 1, wantAdopted: true},
		{name: "pending a1 applies during the proof, class staged", shards: staged, marker: "a1", applyA1: true, wantProofs: 1, wantAdopted: true},
		{name: "barrier error keeps a1 staging, no local shard", marker: "a1", barrierErr: errBarrier, wantProofs: 1, wantErr: true},
		{name: "barrier error keeps a1 staging, class staged", shards: staged, marker: "a1", barrierErr: errBarrier, wantProofs: 1, wantErr: true},
		{name: "wait error keeps a1 staging", shards: staged, marker: "a1", waitErr: context.DeadlineExceeded, wantProofs: 1, wantErr: true},
		{name: "no prover keeps a1 staging", shards: staged, marker: "a1", noProver: true, wantErr: true},
		{name: "never committed a1 is reset, no local shard", marker: "a1", wantProofs: 1},
		{name: "never committed a1 is reset, class staged", shards: staged, marker: "a1", wantProofs: 1},
		{name: "unmarked dir is reset after the proof", shards: staged, wantProofs: 1},
		{name: "own marker needs no proof", shards: staged, marker: "a2", barrierErr: errBarrier},
		{name: "own marker needs no proof, no local shard", marker: "a2", barrierErr: errBarrier},
		{name: "missing dir needs no proof", shards: staged, noDir: true, barrierErr: errBarrier},
		{name: "missing dir needs no proof, no local shard", noDir: true, barrierErr: errBarrier},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			pending := filepath.Join(tempDir, TempDirectory, "Movies")
			seg := filepath.Join(pending, "movies", "s1", "seg.db")
			if !tc.noDir {
				require.NoError(t, os.MkdirAll(filepath.Dir(seg), 0o755))
				require.NoError(t, os.WriteFile(seg, []byte("pending"), 0o644))
				if tc.marker != "" {
					require.NoError(t, os.WriteFile(filepath.Join(pending, stagingMarkerFile), []byte(tc.marker), 0o644))
				}
			}

			prover := &fakeProver{index: 7, barrierErr: tc.barrierErr}
			prover.onWait = func() error {
				if tc.applyA1 {
					return RestoreClassDir(tempDir)("Movies")
				}
				return tc.waitErr
			}
			var proof *stagingProof
			if !tc.noProver {
				proof = newStagingProof(prover, nil, nil)
			}

			mockBackend := modulecapabilities.NewMockBackupBackend(t)
			mockBackend.EXPECT().SourceDataPath().Return(tempDir)
			served := tarOfEntries(t, "movies/s1/other.db")
			mockBackend.EXPECT().
				Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, _, _, _, _ string, w io.WriteCloser) (int64, error) {
					defer w.Close()
					return io.Copy(w, bytes.NewReader(served))
				}).Maybe()
			fw := newFileWriter(nil, nodeStore{
				objectStore: objectStore{backend: mockBackend, backupId: "cur/n1", node: "n1"},
			}, logrus.New()).withAttemptID("a2").withStagingLock(&sync.Mutex{}).withStagingProof(proof)
			desc := &backup.ClassDescriptor{Name: "Movies", Shards: tc.shards, Chunks: map[int32][]string{0: {"s1"}}}
			err := fw.Write(context.Background(), desc, "Movies", "", "", backup.CompressionNone)

			require.Equal(t, tc.wantProofs, prover.barrierCalls())
			if tc.wantErr {
				require.ErrorContains(t, err, pending)
				got, rerr := os.ReadFile(seg)
				require.NoError(t, rerr, "a1 staging must be kept")
				require.Equal(t, "pending", string(got))
				marker, rerr := os.ReadFile(filepath.Join(pending, stagingMarkerFile))
				require.NoError(t, rerr)
				require.Equal(t, tc.marker, string(marker))
				return
			}
			require.NoError(t, err)

			adopted, rerr := os.ReadFile(filepath.Join(tempDir, "movies", "s1", "seg.db"))
			if tc.wantAdopted {
				require.NoError(t, rerr, "the applied RESTORE_CLASS of attempt a1 lost its staged data")
				require.Equal(t, "pending", string(adopted))
			} else {
				require.ErrorIs(t, rerr, os.ErrNotExist)
			}

			if tc.shards == nil {
				_, serr := os.Lstat(pending)
				require.ErrorIs(t, serr, os.ErrNotExist)
				return
			}
			marker, rerr := os.ReadFile(filepath.Join(pending, stagingMarkerFile))
			require.NoError(t, rerr)
			require.Equal(t, "a2", string(marker))
			require.FileExists(t, filepath.Join(pending, "movies", "s1", "other.db"))
			require.NoFileExists(t, seg)
		})
	}
}

// TestFileWriter_Write_LegacyAttemptAlwaysProves pins that a request without an attempt id never treats an existing dir as its own.
func TestFileWriter_Write_LegacyAttemptAlwaysProves(t *testing.T) {
	tempDir := t.TempDir()
	dir := filepath.Join(tempDir, TempDirectory, "Movies")
	require.NoError(t, os.MkdirAll(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), nil, 0o644))
	prover := &fakeProver{barrierErr: errors.New("no leader")}
	mockBackend := modulecapabilities.NewMockBackupBackend(t)
	mockBackend.EXPECT().SourceDataPath().Return(tempDir)
	fw := newFileWriter(nil, nodeStore{
		objectStore: objectStore{backend: mockBackend, backupId: "cur/n1", node: "n1"},
	}, logrus.New()).withStagingProof(newStagingProof(prover, nil, nil))

	require.ErrorContains(t, fw.Write(context.Background(), &backup.ClassDescriptor{Name: "Movies"}, "Movies", "", "", backup.CompressionNone), dir)
	require.Equal(t, 1, prover.barrierCalls())
	require.DirExists(t, dir)
}

// TestFileWriter_Write_ProvesPerForeignDir pins a fresh barrier for every class holding foreign staging.
func TestFileWriter_Write_ProvesPerForeignDir(t *testing.T) {
	tempDir := t.TempDir()
	classes := []string{"Movies", "Books", "Songs"}
	for _, cls := range classes {
		dir := filepath.Join(tempDir, TempDirectory, cls)
		require.NoError(t, os.MkdirAll(dir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte("a1"), 0o644))
	}
	prover := &fakeProver{index: 3}
	proof := newStagingProof(prover, nil, nil)
	mockBackend := modulecapabilities.NewMockBackupBackend(t)
	mockBackend.EXPECT().SourceDataPath().Return(tempDir)
	for _, cls := range classes {
		fw := newFileWriter(nil, nodeStore{
			objectStore: objectStore{backend: mockBackend, backupId: "cur/n1", node: "n1"},
		}, logrus.New()).withAttemptID("a2").withStagingProof(proof)
		require.NoError(t, fw.Write(context.Background(), &backup.ClassDescriptor{Name: cls}, cls, "", "", backup.CompressionNone))
		require.NoDirExists(t, filepath.Join(tempDir, TempDirectory, cls))
	}
	require.Equal(t, 3, prover.barrierCalls())
	require.Equal(t, []uint64{3, 3, 3}, prover.waits)
}

// TestFileWriter_Write_BarrierAfterEachFinishedCheck pins that a dir whose entry commits after an earlier dir's barrier is applied before its reset.
func TestFileWriter_Write_BarrierAfterEachFinishedCheck(t *testing.T) {
	tests := []struct {
		name          string
		first, second string
	}{
		{name: "second attempt finished after the first barrier", first: "a1", second: "a3"},
		{name: "barrier-only first dir, second attempt finished after its barrier", first: "", second: "a3"},
		{name: "second dir barrier-only, its entry committed after the first barrier", first: "a1", second: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			stagingRoot := filepath.Join(tempDir, TempDirectory)
			for cls, marker := range map[string]string{"Books": tc.first, "Movies": tc.second} {
				seg := filepath.Join(stagingRoot, cls, strings.ToLower(cls), "s1", "seg.db")
				require.NoError(t, os.MkdirAll(filepath.Dir(seg), 0o755))
				require.NoError(t, os.WriteFile(seg, []byte(cls), 0o644))
				if marker != "" {
					require.NoError(t, os.WriteFile(filepath.Join(stagingRoot, cls, stagingMarkerFile), []byte(marker), 0o644))
					require.NoError(t, writeAttemptSidecar(stagingRoot, marker, attemptSidecar{BackupID: "b0", Backend: "s3"}))
				}
			}
			prover := &fakeProver{index: 5}
			mockBackend := modulecapabilities.NewMockBackupBackend(t)
			mockBackend.EXPECT().SourceDataPath().Return(tempDir)
			finishedAfterBarrier := func(id string) {
				raw, err := json.Marshal(&attemptFinishedRecord{AttemptID: id, Status: backup.Success})
				require.NoError(t, err)
				mockBackend.EXPECT().GetObject(mock.Anything, "b0", restoreAttemptKey(id), "", "").RunAndReturn(
					func(context.Context, string, string, string, string) ([]byte, error) {
						if id == tc.second && prover.barrierCalls() == 0 {
							return nil, backup.NewErrNotFound(errors.New("not finished yet"))
						}
						return raw, nil
					}).Maybe()
			}
			finishedAfterBarrier("a1")
			finishedAfterBarrier("a3")
			var waits atomic.Int32
			prover.onWait = func() error {
				if waits.Add(1) == 2 {
					return RestoreClassDir(tempDir)("Movies")
				}
				return nil
			}
			proof := newStagingProof(prover, &fakeBackupBackendProvider{backend: mockBackend}, nil).withFinishWait(0, 0)
			for _, cls := range []string{"Books", "Movies"} {
				fw := newFileWriter(nil, nodeStore{
					objectStore: objectStore{backend: mockBackend, backupId: "cur/n1", node: "n1"},
				}, logrus.New()).withAttemptID("a2").withStagingLock(&sync.Mutex{}).withStagingProof(proof)
				require.NoError(t, fw.Write(context.Background(), &backup.ClassDescriptor{Name: cls}, cls, "", "", backup.CompressionNone))
				require.NoDirExists(t, filepath.Join(stagingRoot, cls))
			}

			got, err := os.ReadFile(filepath.Join(tempDir, "movies", "s1", "seg.db"))
			require.NoError(t, err, "the RESTORE_CLASS of Movies lost its staged data")
			require.Equal(t, "Movies", string(got))
			require.Equal(t, 2, prover.barrierCalls())
		})
	}
}

// TestFileWriter_Write_BarrierFollowsFinishedCheck pins that a barrier taken before the finished check never covers the dir.
func TestFileWriter_Write_BarrierFollowsFinishedCheck(t *testing.T) {
	tempDir := t.TempDir()
	stagingRoot := filepath.Join(tempDir, TempDirectory)
	seg := filepath.Join(stagingRoot, "Movies", "movies", "s1", "seg.db")
	require.NoError(t, os.MkdirAll(filepath.Dir(seg), 0o755))
	require.NoError(t, os.WriteFile(seg, []byte("pending"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(stagingRoot, "Movies", stagingMarkerFile), []byte("a1"), 0o644))
	require.NoError(t, writeAttemptSidecar(stagingRoot, "a1", attemptSidecar{BackupID: "b0", Backend: "s3"}))
	raw, err := json.Marshal(&attemptFinishedRecord{AttemptID: "a1", Status: backup.Success})
	require.NoError(t, err)
	race := &commitRace{}
	mockBackend := modulecapabilities.NewMockBackupBackend(t)
	mockBackend.EXPECT().SourceDataPath().Return(tempDir)
	mockBackend.EXPECT().GetObject(mock.Anything, "b0", restoreAttemptKey("a1"), "", "").RunAndReturn(
		func(context.Context, string, string, string, string) ([]byte, error) { return race.finishedObject(raw) }).Maybe()
	prover := &fakeProver{onBarrier: race.barrier}
	prover.onWaitIdx = func(idx uint64) error {
		if idx < 2 {
			return nil
		}
		return RestoreClassDir(tempDir)("Movies")
	}
	proof := newStagingProof(prover, &fakeBackupBackendProvider{backend: mockBackend}, nil).withFinishWait(0, 0)
	write := func() error {
		fw := newFileWriter(nil, nodeStore{
			objectStore: objectStore{backend: mockBackend, backupId: "cur/n1", node: "n1"},
		}, logrus.New()).withAttemptID("a2").withStagingLock(&sync.Mutex{}).withStagingProof(proof)
		return fw.Write(context.Background(), &backup.ClassDescriptor{Name: "Movies"}, "Movies", "", "", backup.CompressionNone)
	}

	require.ErrorContains(t, write(), "has not been finished")
	require.NoError(t, write())

	got, err := os.ReadFile(filepath.Join(tempDir, "movies", "s1", "seg.db"))
	require.NoError(t, err, "the RESTORE_CLASS of Movies lost its staged data")
	require.Equal(t, "pending", string(got))
}

// TestFileWriter_Write_KeepsDirChangedAfterProofCheck pins the marker re-check under stagingMu.
func TestFileWriter_Write_KeepsDirChangedAfterProofCheck(t *testing.T) {
	staged := []*backup.ShardDescriptor{{Name: "s1", Node: "n1"}}
	tests := []struct {
		name    string
		shards  []*backup.ShardDescriptor
		noDir   bool
		foreign bool
		swapTo  string
	}{
		{name: "own marker swapped, no local shard"},
		{name: "own marker swapped, class staged", shards: staged},
		{name: "dir appeared, no local shard", noDir: true},
		{name: "dir appeared, class staged", shards: staged, noDir: true},
		{name: "proven foreign marker swapped, no local shard", foreign: true},
		{name: "proven foreign marker swapped, class staged", shards: staged, foreign: true},
		{name: "unmarked dir appeared, no local shard", noDir: true, swapTo: "none"},
		{name: "unmarked dir appeared, class staged", shards: staged, noDir: true, swapTo: "none"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			dir := filepath.Join(tempDir, TempDirectory, "Movies")
			marker := "a2"
			if tc.foreign {
				marker = "a1"
			}
			if !tc.noDir {
				require.NoError(t, os.MkdirAll(dir, 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte(marker), 0o644))
			}
			prover := &fakeProver{}
			mockBackend := modulecapabilities.NewMockBackupBackend(t)
			mockBackend.EXPECT().SourceDataPath().Return(tempDir)
			fw := newFileWriter(nil, nodeStore{
				objectStore: objectStore{backend: mockBackend, backupId: "cur/n1", node: "n1"},
			}, logrus.New()).withAttemptID("a2").withStagingLock(&sync.Mutex{}).withStagingProof(newStagingProof(prover, nil, nil))
			mockBackend.EXPECT().
				Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, _, _, _, _ string, w io.WriteCloser) (int64, error) {
					return 0, errors.Join(errors.New("staging must not be read"), w.Close())
				}).Maybe()
			fw.afterProof = func() {
				require.NoError(t, os.MkdirAll(dir, 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "keep"), []byte("x"), 0o644))
				if tc.swapTo != "none" {
					require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte("a9"), 0o644))
				}
			}
			desc := &backup.ClassDescriptor{Name: "Movies", Shards: tc.shards, Chunks: map[int32][]string{0: {"s1"}}}

			require.ErrorContains(t, fw.Write(context.Background(), desc, "Movies", "", "", backup.CompressionNone), dir)
			require.FileExists(t, filepath.Join(dir, "keep"))
			if tc.swapTo != "none" {
				got, err := os.ReadFile(filepath.Join(dir, stagingMarkerFile))
				require.NoError(t, err)
				require.Equal(t, "a9", string(got))
			}
			wantProofs := 0
			if tc.foreign {
				wantProofs = 1
			}
			require.Equal(t, wantProofs, prover.barrierCalls())
		})
	}
}

// incrementalTestEnv provides shared infrastructure for incremental backup round-trip tests.
// It holds an in-memory chunk store (mock backend) and helpers for running production
// processShard (backup) and writeTempFiles (restore) code paths.
type incrementalTestEnv struct {
	t          *testing.T
	sourceDir  string
	className  string
	chunkMu    sync.Mutex
	chunkStore map[string][]byte
	cfg        config.Backup
	inMemData  []byte
}

func newIncrementalTestEnv(t *testing.T, cfg config.Backup) *incrementalTestEnv {
	return &incrementalTestEnv{
		t:          t,
		sourceDir:  t.TempDir(),
		className:  "TestClass",
		chunkStore: make(map[string][]byte),
		cfg:        cfg,
		inMemData:  bytes.Repeat([]byte("M"), 50),
	}
}

func (e *incrementalTestEnv) writeFile(relPath string, data []byte) {
	e.t.Helper()
	fullPath := filepath.Join(e.sourceDir, relPath)
	require.NoError(e.t, os.MkdirAll(filepath.Dir(fullPath), os.ModePerm))
	require.NoError(e.t, os.WriteFile(fullPath, data, 0o644))
}

func (e *incrementalTestEnv) makeShardDesc(name string, files []string) *backup.ShardDescriptor {
	return &backup.ShardDescriptor{
		Name:                  name,
		Node:                  "node1",
		Files:                 files,
		DocIDCounterPath:      filepath.Join(name, "counter.bin"),
		DocIDCounter:          append([]byte{}, e.inMemData...),
		PropLengthTrackerPath: filepath.Join(name, "proplength.bin"),
		PropLengthTracker:     append([]byte{}, e.inMemData...),
		ShardVersionPath:      filepath.Join(name, "version.bin"),
		Version:               append([]byte{}, e.inMemData...),
	}
}

// baseShard keeps the part of sd that FillFileInfo reads once sd's backup is a base.
func baseShard(sd *backup.ShardDescriptor) *backup.BaseShardDescriptor {
	return &backup.BaseShardDescriptor{Name: sd.Name, BigFilesChunk: sd.BigFilesChunk}
}

func (e *incrementalTestEnv) storeWriterFn(backupID string) func(context.Context, string, string, string, string, backup.ReadCloserWithError) (int64, error) {
	return func(_ context.Context, _ string, key string, _ string, _ string, r backup.ReadCloserWithError) (int64, error) {
		data, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			return 0, err
		}
		e.chunkMu.Lock()
		e.chunkStore[backupID+"/"+key] = data
		e.chunkMu.Unlock()
		return int64(len(data)), nil
	}
}

func (e *incrementalTestEnv) serveReaderFn() func(context.Context, string, string, string, string, io.WriteCloser) (int64, error) {
	return func(_ context.Context, backupID, key, _, _ string, w io.WriteCloser) (int64, error) {
		storeKey := backupID + "/" + key
		e.chunkMu.Lock()
		data, ok := e.chunkStore[storeKey]
		e.chunkMu.Unlock()
		if !ok {
			w.Close()
			return 0, fmt.Errorf("chunk not found: %s", storeKey)
		}
		n, err := io.Copy(w, bytes.NewReader(data))
		w.Close()
		return n, err
	}
}

func (e *incrementalTestEnv) backup(backupID string, shardDescs []*backup.ShardDescriptor) map[int32][]string {
	e.t.Helper()
	mockBackend := modulecapabilities.NewMockBackupBackend(e.t)
	mockBackend.EXPECT().SourceDataPath().Return(e.sourceDir)
	mockBackend.EXPECT().Write(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(e.storeWriterFn(backupID + "/node1"))

	u := &uploader{
		cfg: e.cfg,
		backend: nodeStore{
			objectStore: objectStore{
				backend:  mockBackend,
				backupId: backupID + "/node1",
			},
		},
		zipConfig: zipConfig{Level: int(NoCompression), GoPoolSize: 1},
		log:       logrus.New(),
	}

	var lastChunk atomic.Int32
	chunksMap := make(map[int32][]string)
	for _, sd := range shardDescs {
		results, err := u.processShard(context.Background(), sd, e.className, &lastChunk, "", "", u.backend.SourceDataPath())
		require.NoError(e.t, err)
		for _, r := range results {
			chunksMap[r.chunk] = r.shards
		}
	}
	return chunksMap
}

func (e *incrementalTestEnv) restore(backupID string, desc *backup.ClassDescriptor) string {
	e.t.Helper()
	restoreDir := e.t.TempDir()
	restoreMock := modulecapabilities.NewMockBackupBackend(e.t)
	// writeTempFiles never calls SourceDataPath — it uses classTempDir directly.
	restoreMock.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(e.serveReaderFn())

	fw := &fileWriter{
		backend: nodeStore{
			objectStore: objectStore{
				backend:  restoreMock,
				backupId: backupID + "/node1",
				node:     "node1",
			},
		},
		destDir:    restoreDir,
		tempDir:    filepath.Join(restoreDir, TempDirectory),
		GoPoolSize: 4,
		logger:     logrus.New(),
	}

	classTempDir := filepath.Join(fw.tempDir, e.className)
	require.NoError(e.t, fw.prepare(classTempDir))
	err := fw.writeTempFiles(context.Background(), classTempDir, "", "", desc, backup.CompressionNone)
	require.NoError(e.t, err)
	return classTempDir
}

func (e *incrementalTestEnv) verify(restoredDir string, files []string) {
	e.t.Helper()
	for _, relPath := range files {
		originalData, err := os.ReadFile(filepath.Join(e.sourceDir, relPath))
		require.NoError(e.t, err, "read original %s", relPath)
		restoredData, err := os.ReadFile(filepath.Join(restoredDir, relPath))
		require.NoError(e.t, err, "read restored %s (missing from restore)", relPath)
		require.Equal(e.t, originalData, restoredData,
			"file content mismatch for %s", relPath)
	}
}

// TestIncrementalBackupWithChanges tests the full backup→mutate→incremental backup→restore
// cycle using production processShard (backup) and writeTempFiles (restore) code paths.
// Only the storage backend is mocked — chunks are stored in memory.
//
// This test verifies that new segment files (e.g. produced by flushing after changes)
// are correctly included in incremental backups and that restoring base+incremental
// chunks produces the same file state as the live shard directory.
func TestIncrementalBackupWithChanges(t *testing.T) {
	t.Run("single shard", func(t *testing.T) {
		t.Parallel()
		testIncrementalBackupWithChanges(t, 1)
	})
	t.Run("multi shard", func(t *testing.T) {
		t.Parallel()
		testIncrementalBackupWithChanges(t, 3)
	})
}

func testIncrementalBackupWithChanges(t *testing.T, numShards int) {
	env := newIncrementalTestEnv(t, config.Backup{
		ChunkTargetSize: 512,
		MinChunkSize:    500,
		SplitFileSize:   256,
	})
	shard := func(i int) string { return fmt.Sprintf("shard%d", i) }

	// --- Step 1: Create initial shard files on disk ---
	type shardSetup struct {
		name  string
		files []string
	}
	shards := make([]shardSetup, numShards)
	for si := range shards {
		name := shard(si)
		files := []string{
			filepath.Join(name, "segment-001.db"),
			filepath.Join(name, "segment-002.db"),
			filepath.Join(name, "segment-003.db"),
			filepath.Join(name, "big-segment.db"),
		}
		sizes := []int{100, 150, 80, 600}
		for i, f := range files {
			env.writeFile(f, bytes.Repeat([]byte{byte('A' + i)}, sizes[i]))
		}
		shards[si] = shardSetup{name: name, files: files}
	}

	// --- Step 2: Base backup ---
	baseShardDescs := make([]*backup.ShardDescriptor, numShards)
	for si, ss := range shards {
		baseShardDescs[si] = env.makeShardDesc(ss.name, ss.files)
	}
	env.backup("base-backup", baseShardDescs)
	t.Logf("base backup done")

	// --- Step 3: Simulate deletes by adding new segment files ---
	// In a real LSM store, deleting objects writes tombstone entries to the memtable.
	// Flushing produces a new segment file on disk containing those entries.
	// Here we simulate that by creating new segment files per shard.
	newSegments := make(map[string][]string)
	for _, ss := range shards {
		newFile := filepath.Join(ss.name, "segment-004.db")
		env.writeFile(newFile, bytes.Repeat([]byte("S"), 200))
		newSegments[ss.name] = []string{newFile}
	}

	// --- Step 4: Incremental dedup via FillFileInfo ---
	incrShardDescs := make([]*backup.ShardDescriptor, numShards)
	allFilesByDesc := make(map[string][]string)

	for si, ss := range shards {
		allFiles := append(append([]string{}, ss.files...), newSegments[ss.name]...)
		allFilesByDesc[ss.name] = allFiles

		sd := env.makeShardDesc(ss.name, nil)
		require.NoError(t, sd.FillFileInfo(allFiles, []backup.ShardAndID{
			{ShardDesc: baseShard(baseShardDescs[si]), BackupID: "base-backup"},
		}, env.sourceDir))

		t.Logf("shard %s: %d new files, %d skipped",
			ss.name, len(sd.Files), sd.IncrementalBackupInfo.NumFilesSkipped)
		require.NotEmpty(t, sd.Files, "shard %s must have new files", ss.name)
		incrShardDescs[si] = sd
	}

	// --- Step 5: Incremental backup ---
	incrChunks := env.backup("incr-backup", incrShardDescs)
	t.Logf("incremental backup: %d chunks", len(incrChunks))

	// --- Step 6: Restore ---
	restoredDir := env.restore("incr-backup", &backup.ClassDescriptor{
		Name:   env.className,
		Chunks: incrChunks,
		Shards: incrShardDescs,
	})

	// --- Step 7: Verify ---
	for _, ss := range shards {
		env.verify(restoredDir, allFilesByDesc[ss.name])
	}
}

// TestIncrementalBackupSplitFileVariants exercises three split-file scenarios that
// the basic tombstone test does not cover:
//  1. A split file that changes between base and incremental (size/content differ).
//  2. A small file that grows past the split threshold in the incremental.
//  3. A brand-new split file added only in the incremental (not in base at all).
//
// Each scenario uses production processShard + writeTempFiles with a mock backend.
func TestIncrementalBackupSplitFileVariants(t *testing.T) {
	t.Run("modified split file forces re-backup", func(t *testing.T) {
		t.Parallel()
		env := newIncrementalTestEnv(t, config.Backup{
			ChunkTargetSize: 512,
			MinChunkSize:    500,
			SplitFileSize:   256,
		})
		s := "shard0"

		// Base: small file packs into chunk 1; big file (600B) gets split across chunks 2-3.
		env.writeFile(s+"/small.db", bytes.Repeat([]byte("A"), 100))
		env.writeFile(s+"/big.db", bytes.Repeat([]byte("B"), 600))

		baseSd := env.makeShardDesc(s, []string{s + "/small.db", s + "/big.db"})
		env.backup("base", []*backup.ShardDescriptor{baseSd})

		// Verify big.db was split (multiple chunk keys in BigFilesChunk).
		require.NotNil(t, baseSd.BigFilesChunk)
		require.Contains(t, baseSd.BigFilesChunk, s+"/big.db")
		require.Greater(t, len(baseSd.BigFilesChunk[s+"/big.db"].ChunkKeys), 1,
			"big.db should be split across multiple chunks")

		// Modify big.db — different size forces FillFileInfo to re-include it.
		env.writeFile(s+"/big.db", bytes.Repeat([]byte("X"), 800))

		allFiles := []string{s + "/small.db", s + "/big.db"}
		incrSd := env.makeShardDesc(s, nil)
		require.NoError(t, incrSd.FillFileInfo(allFiles, []backup.ShardAndID{
			{ShardDesc: baseShard(baseSd), BackupID: "base"},
		}, env.sourceDir))

		// big.db size changed → must be re-backed-up, not skipped.
		require.Contains(t, incrSd.Files, s+"/big.db")

		incrChunks := env.backup("incr", []*backup.ShardDescriptor{incrSd})

		// Verify big.db is split again in the incremental.
		require.NotNil(t, incrSd.BigFilesChunk)
		require.Contains(t, incrSd.BigFilesChunk, s+"/big.db")
		require.Greater(t, len(incrSd.BigFilesChunk[s+"/big.db"].ChunkKeys), 1,
			"modified big.db should be re-split in incremental")

		restoredDir := env.restore("incr", &backup.ClassDescriptor{
			Name: env.className, Chunks: incrChunks, Shards: []*backup.ShardDescriptor{incrSd},
		})
		env.verify(restoredDir, allFiles)
	})

	t.Run("small file grows into split territory", func(t *testing.T) {
		t.Parallel()
		env := newIncrementalTestEnv(t, config.Backup{
			ChunkTargetSize: 512,
			MinChunkSize:    500,
			SplitFileSize:   256,
		})
		s := "shard0"

		// Base: two small files, both pack into one chunk. Neither is big.
		env.writeFile(s+"/small.db", bytes.Repeat([]byte("A"), 100))
		env.writeFile(s+"/medium.db", bytes.Repeat([]byte("B"), 200))

		baseSd := env.makeShardDesc(s, []string{s + "/small.db", s + "/medium.db"})
		env.backup("base", []*backup.ShardDescriptor{baseSd})

		// medium.db was small → not tracked in BigFilesChunk.
		if baseSd.BigFilesChunk != nil {
			require.NotContains(t, baseSd.BigFilesChunk, s+"/medium.db")
		}

		// Grow medium.db past big-file + split thresholds (700B > minChunkSize=500, > splitFileSize=256).
		env.writeFile(s+"/medium.db", bytes.Repeat([]byte("G"), 700))

		allFiles := []string{s + "/small.db", s + "/medium.db"}
		incrSd := env.makeShardDesc(s, nil)
		require.NoError(t, incrSd.FillFileInfo(allFiles, []backup.ShardAndID{
			{ShardDesc: baseShard(baseSd), BackupID: "base"},
		}, env.sourceDir))

		// medium.db was never in BigFilesChunk → FillFileInfo always includes it.
		require.Contains(t, incrSd.Files, s+"/medium.db")

		incrChunks := env.backup("incr", []*backup.ShardDescriptor{incrSd})

		// Verify medium.db is now tracked as big/split in the incremental.
		require.NotNil(t, incrSd.BigFilesChunk)
		require.Contains(t, incrSd.BigFilesChunk, s+"/medium.db")

		restoredDir := env.restore("incr", &backup.ClassDescriptor{
			Name: env.className, Chunks: incrChunks, Shards: []*backup.ShardDescriptor{incrSd},
		})
		env.verify(restoredDir, allFiles)
	})

	t.Run("new split file in incremental only", func(t *testing.T) {
		t.Parallel()
		env := newIncrementalTestEnv(t, config.Backup{
			ChunkTargetSize: 512,
			MinChunkSize:    500,
			SplitFileSize:   256,
		})
		s := "shard0"

		// Base: only a small file.
		env.writeFile(s+"/small.db", bytes.Repeat([]byte("A"), 100))

		baseSd := env.makeShardDesc(s, []string{s + "/small.db"})
		env.backup("base", []*backup.ShardDescriptor{baseSd})

		// Add a brand-new big file that did not exist in the base backup at all.
		env.writeFile(s+"/new-big.db", bytes.Repeat([]byte("N"), 700))

		allFiles := []string{s + "/small.db", s + "/new-big.db"}
		incrSd := env.makeShardDesc(s, nil)
		require.NoError(t, incrSd.FillFileInfo(allFiles, []backup.ShardAndID{
			{ShardDesc: baseShard(baseSd), BackupID: "base"},
		}, env.sourceDir))

		// new-big.db not in base → must be in Files.
		require.Contains(t, incrSd.Files, s+"/new-big.db")
		// Nothing should be skipped (small.db wasn't big in base either).
		require.Empty(t, incrSd.IncrementalBackupInfo.FilesPerBackup)

		incrChunks := env.backup("incr", []*backup.ShardDescriptor{incrSd})

		// new-big.db should be split across multiple chunks.
		require.NotNil(t, incrSd.BigFilesChunk)
		require.Contains(t, incrSd.BigFilesChunk, s+"/new-big.db")
		require.Greater(t, len(incrSd.BigFilesChunk[s+"/new-big.db"].ChunkKeys), 1,
			"new-big.db should be split across multiple chunks")

		// Restore reads all chunks from the incremental backup only (no ReadFromOtherBackup).
		restoredDir := env.restore("incr", &backup.ClassDescriptor{
			Name: env.className, Chunks: incrChunks, Shards: []*backup.ShardDescriptor{incrSd},
		})
		env.verify(restoredDir, allFiles)
	})
}

// TestIncrementalBackupChainWithManySplitFiles exercises concurrent restoration of many
// split-file parts fetched from a 3-deep incremental backup chain.
//
// Layout: 4 shards × 8 large split files each, 3 backup generations.
// The restore must concurrently fetch split-file chunks from all three backups via
// Read (current) and ReadFromOtherBackup (two different base backups), reassembling
// each file at the correct offsets with WriteAt.
//
// With splitFileSize=100 and files of 300-2000 bytes, each file produces 3-20 split
// chunks. The total chunk count across all backups reaches 200+, all extracted
// concurrently during restore.
func TestIncrementalBackupChainWithManySplitFiles(t *testing.T) {
	// Use small split/chunk sizes to maximize the number of split parts.
	env := newIncrementalTestEnv(t, config.Backup{
		ChunkTargetSize: 300,
		MinChunkSize:    100,
		SplitFileSize:   100,
	})

	type fileSpec struct {
		rel  string
		size int
	}

	writeSpecs := func(specs []fileSpec, fill byte) {
		for _, f := range specs {
			env.writeFile(f.rel, bytes.Repeat([]byte{fill}, f.size))
		}
	}
	relPaths := func(specs []fileSpec) []string {
		out := make([]string, len(specs))
		for i, f := range specs {
			out[i] = f.rel
		}
		return out
	}

	// --- Shard layout ---
	// Each shard has a small anchor file (keeps BigFilesThreshold low so bigFilesThreshold=100)
	// and 8 large files that will each be split into many chunks (3-20 parts).
	// 4 shards × 8 split files = 32 split files total.
	mkShard := func(name string) []fileSpec {
		return []fileSpec{
			{name + "/small.db", 50},     // anchor: keeps bigFilesThreshold=100
			{name + "/seg-001.db", 800},  // 8 parts
			{name + "/seg-002.db", 600},  // 6 parts
			{name + "/seg-003.db", 1200}, // 12 parts
			{name + "/seg-004.db", 500},  // 5 parts
			{name + "/seg-005.db", 1500}, // 15 parts
			{name + "/seg-006.db", 300},  // 3 parts
			{name + "/seg-007.db", 2000}, // 20 parts
			{name + "/seg-008.db", 1000}, // 10 parts
		}
	}

	shardSpecs := [][]fileSpec{
		mkShard("shard0"),
		mkShard("shard1"),
		mkShard("shard2"),
		mkShard("shard3"),
	}
	shardNames := []string{"shard0", "shard1", "shard2", "shard3"}

	for _, specs := range shardSpecs {
		writeSpecs(specs, 'A')
	}

	// ========== Backup 1 (base): all files ==========
	baseDescs := make([]*backup.ShardDescriptor, len(shardNames))
	for i, specs := range shardSpecs {
		baseDescs[i] = env.makeShardDesc(shardNames[i], relPaths(specs))
	}
	env.backup("backup-1", baseDescs)

	totalSplitParts := 0
	for _, sd := range baseDescs {
		require.NotNil(t, sd.BigFilesChunk, "shard %s: BigFilesChunk should be populated", sd.Name)
		for relPath, info := range sd.BigFilesChunk {
			require.Greater(t, len(info.ChunkKeys), 1,
				"shard %s: %s should be split", sd.Name, relPath)
			totalSplitParts += len(info.ChunkKeys)
		}
	}
	t.Logf("backup-1: %d total split-file parts across %d shards", totalSplitParts, len(shardNames))

	// ========== Between backup-1 and backup-2 ==========
	// Per shard: modify seg-001, seg-003 (different size), add seg-009.
	for _, name := range shardNames {
		env.writeFile(name+"/seg-001.db", bytes.Repeat([]byte("X"), 850))
		env.writeFile(name+"/seg-003.db", bytes.Repeat([]byte("Y"), 1400))
		env.writeFile(name+"/seg-009.db", bytes.Repeat([]byte("N"), 700))
	}

	// Build all-files lists (original + new file).
	allFiles := make([][]string, len(shardNames))
	for i, specs := range shardSpecs {
		allFiles[i] = append(relPaths(specs), shardNames[i]+"/seg-009.db")
	}

	// Incremental dedup for backup-2.
	incrDescs2 := make([]*backup.ShardDescriptor, len(shardNames))
	for i := range shardNames {
		sd := env.makeShardDesc(shardNames[i], nil)
		require.NoError(t, sd.FillFileInfo(allFiles[i], []backup.ShardAndID{
			{ShardDesc: baseShard(baseDescs[i]), BackupID: "backup-1"},
		}, env.sourceDir))
		incrDescs2[i] = sd
	}

	totalNew2, totalSkipped2 := 0, 0
	for _, sd := range incrDescs2 {
		totalNew2 += len(sd.Files)
		totalSkipped2 += sd.IncrementalBackupInfo.NumFilesSkipped
	}
	t.Logf("backup-2 dedup: %d new files, %d skipped", totalNew2, totalSkipped2)

	env.backup("backup-2", incrDescs2)

	// ========== Between backup-2 and backup-3 ==========
	// Per shard: modify seg-002, seg-005 (unchanged since backup-1), add seg-010.
	for _, name := range shardNames {
		env.writeFile(name+"/seg-002.db", bytes.Repeat([]byte("Z"), 650))
		env.writeFile(name+"/seg-005.db", bytes.Repeat([]byte("W"), 1600))
		env.writeFile(name+"/seg-010.db", bytes.Repeat([]byte("Q"), 900))
	}

	for i := range shardNames {
		allFiles[i] = append(allFiles[i], shardNames[i]+"/seg-010.db")
	}

	// For backup-3, base references include BOTH backup-2 AND backup-1 (the full chain).
	incrDescs3 := make([]*backup.ShardDescriptor, len(shardNames))
	for i := range shardNames {
		sd := env.makeShardDesc(shardNames[i], nil)
		require.NoError(t, sd.FillFileInfo(allFiles[i], []backup.ShardAndID{
			{ShardDesc: baseShard(incrDescs2[i]), BackupID: "backup-2"},
			{ShardDesc: baseShard(baseDescs[i]), BackupID: "backup-1"},
		}, env.sourceDir))
		incrDescs3[i] = sd
	}

	totalNew3, totalSkipped3 := 0, 0
	for _, sd := range incrDescs3 {
		totalNew3 += len(sd.Files)
		totalSkipped3 += sd.IncrementalBackupInfo.NumFilesSkipped
	}
	t.Logf("backup-3 dedup: %d new files, %d skipped", totalNew3, totalSkipped3)

	// Verify the chain references both backup-1 and backup-2.
	allFilesPerBackup := make(map[string]int)
	for _, sd := range incrDescs3 {
		for backupID, infos := range sd.IncrementalBackupInfo.FilesPerBackup {
			allFilesPerBackup[backupID] += len(infos)
		}
	}
	require.Contains(t, allFilesPerBackup, "backup-1", "restore must reference backup-1")
	require.Contains(t, allFilesPerBackup, "backup-2", "restore must reference backup-2")
	t.Logf("backup-3 references: backup-1=%d files, backup-2=%d files",
		allFilesPerBackup["backup-1"], allFilesPerBackup["backup-2"])

	incrChunks3 := env.backup("backup-3", incrDescs3)
	t.Logf("backup-3: %d incremental chunks", len(incrChunks3))
	t.Logf("total chunks in store: %d", len(env.chunkStore))

	// ========== Restore from backup-3 ==========
	// Concurrently fetches split-file chunks from all three backups:
	//   - backup-3: modified seg-002, seg-005, new seg-010, small files
	//   - backup-2 via ReadFromOtherBackup: modified seg-001, seg-003, new seg-009
	//   - backup-1 via ReadFromOtherBackup: unchanged seg-004, seg-006, seg-007, seg-008
	restoredDir := env.restore("backup-3", &backup.ClassDescriptor{
		Name:   env.className,
		Chunks: incrChunks3,
		Shards: incrDescs3,
	})

	// Verify every file across all shards matches the current live state.
	for i := range shardNames {
		env.verify(restoredDir, allFiles[i])
	}
}

func TestCoordStoreMeta(t *testing.T) {
	var (
		ctx      = context.Background()
		backupID = "1234"
		global   = marshalCoordinatorMeta(backup.DistributedBackupDescriptor{ID: backupID})
		single   = marshalMeta(backup.BackupDescriptor{ID: backupID})
	)
	tests := []struct {
		name       string
		filename   string
		globalMeta []byte
		singleMeta []byte
		wantErr    error
	}{
		{name: "current layout", filename: GlobalBackupFile, globalMeta: global},
		{
			name: "single-node layout only", filename: GlobalBackupFile,
			singleMeta: single, wantErr: errLegacySingleNode,
		},
		{name: "no metadata at all", filename: GlobalBackupFile, wantErr: backup.ErrNotFound{}},
		{
			// Only a backup read probes for the single-node layout; a restore-status read
			// of a legacy backup reports the missing file rather than the legacy reject.
			name: "restore status read never rejects", filename: GlobalRestoreFile,
			singleMeta: single, wantErr: backup.ErrNotFound{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockBackend := newFakeBackend()
			returnOrNotFound(mockBackend, ctx, backupID, tc.filename, tc.globalMeta)
			returnOrNotFound(mockBackend, ctx, backupID, BackupFile, tc.singleMeta)

			store := coordStore{objectStore{backend: mockBackend, backupId: backupID}}
			got, err := store.Meta(ctx, tc.filename, "", "")

			if tc.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, backupID, got.ID)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestNodeStoreMeta(t *testing.T) {
	var (
		ctx      = context.Background()
		backupID = "1234"
		node     = "Node-1"
		nodeHome = backupID + "/" + node
		meta     = marshalMeta(backup.BackupDescriptor{ID: backupID})
		baseMeta = marshalMeta(backup.BackupDescriptor{ID: "from-base-path"})
	)
	tests := []struct {
		name     string
		nodeMeta []byte
		baseMeta []byte
		wantErr  error
	}{
		{name: "current layout", nodeMeta: meta},
		{name: "single-node layout only", baseMeta: baseMeta, wantErr: errLegacySingleNode},
		{name: "no metadata at all", wantErr: backup.ErrNotFound{}},
		{name: "both layouts present", nodeMeta: meta, baseMeta: baseMeta},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockBackend := newFakeBackend()
			returnOrNotFound(mockBackend, ctx, nodeHome, BackupFile, tc.nodeMeta)
			returnOrNotFound(mockBackend, ctx, backupID, BackupFile, tc.baseMeta)

			store := nodeStore{objectStore{backend: mockBackend, backupId: nodeHome, node: node}}
			got, err := store.Meta(ctx, backupID, "", "")

			if tc.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, backupID, got.ID)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestNodeStoreBaseMetaForBackupID(t *testing.T) {
	var (
		ctx       = context.Background()
		backupID  = "base"
		node      = "Node-1"
		nodeHome  = backupID + "/" + node
		zstd      = backup.CompressionZSTD
		startedAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		bigFiles  = map[string]backup.BigFileInfo{
			"shard1/big.db": {ChunkKeys: []string{"chunk-1", "chunk-2"}, Size: 600, ModifiedAt: startedAt},
		}
	)
	full := backup.BackupDescriptor{
		StartedAt: startedAt, CompletedAt: startedAt.Add(time.Minute), ID: backupID,
		RbacBackups: []byte("rbac"), UserBackups: []byte("users"),
		Status: backup.Success, Version: Version, ServerVersion: "1.39.0",
		PreCompressionSizeBytes: 1000, CompressionType: &zstd, BaseBackupID: "older",
		Classes: []backup.ClassDescriptor{
			{
				Name: "Article", BackupID: backupID, Schema: []byte("schema"),
				ShardingState: []byte("state"), Aliases: []byte("aliases"), AliasesIncluded: true,
				Chunks: map[int32][]string{1: {"shard1/segment-1.db"}}, PreCompressionSizeBytes: 1000,
				Shards: []*backup.ShardDescriptor{
					{
						Name: "shard1", Node: node, Files: []string{"shard1/segment-1.db"}, BigFilesChunk: bigFiles,
						IncrementalBackupInfo: backup.IncrementalBackupInfos{FilesPerBackup: map[string][]backup.IncrementalBackupInfo{
							"older": {{File: "shard1/old.db", ChunkKeys: []string{"chunk-0"}}},
						}},
						DocIDCounterPath: "shard1/counter.bin", DocIDCounter: []byte("1"),
					},
					{Name: "shard2", Node: node, Files: []string{"shard2/segment-1.db"}},
				},
			},
			{
				Name: "Paragraph", BackupID: backupID, Schema: []byte("schema"),
				Shards: []*backup.ShardDescriptor{{Name: "shard3", Node: node, Files: []string{"shard3/segment-1.db"}}},
			},
		},
	}
	base := backup.BaseBackupDescriptor{
		StartedAt: startedAt, Status: backup.Success, Version: Version, ServerVersion: "1.39.0",
		CompressionType: &zstd, BaseBackupID: "older",
		Classes: []backup.BaseClassDescriptor{
			{Name: "Article", BackupID: backupID, Shards: []backup.BaseShardDescriptor{
				{Name: "shard1", BigFilesChunk: bigFiles}, {Name: "shard2"},
			}},
			{Name: "Paragraph", BackupID: backupID, Shards: []backup.BaseShardDescriptor{{Name: "shard3"}}},
		},
	}
	fullNoCompression, baseNoCompression := full, base
	fullNoCompression.CompressionType, baseNoCompression.CompressionType = nil, nil
	tests := []struct {
		name            string
		body            []byte
		want            *backup.BaseBackupDescriptor
		wantCompression backup.CompressionType
	}{
		{name: "decodes every field an incremental backup reads", body: marshalMeta(full), want: &base, wantCompression: zstd},
		{name: "base written without compressionType", body: marshalMeta(fullNoCompression), want: &baseNoCompression, wantCompression: backup.CompressionGZIP},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockBackend := newFakeBackend()
			returnOrNotFound(mockBackend, ctx, nodeHome, BackupFile, tc.body)

			store := nodeStore{objectStore{backend: mockBackend, node: node}}
			got, err := store.BaseMetaForBackupID(ctx, backupID, "", "")
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.wantCompression, got.GetCompressionType())
		})
	}
}

func TestNodeStoreBaseMetaChain(t *testing.T) {
	ctx, gz, node := context.Background(), backup.CompressionGZIP, "Node-1"
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	meta := func(id, base string, at time.Time) backup.BackupDescriptor {
		return backup.BackupDescriptor{
			ID: id, StartedAt: at, Status: backup.Success, Version: Version,
			ServerVersion: "1.39.0", CompressionType: &gz, BaseBackupID: base,
		}
	}
	fb := newFakeBackend()
	returnOrNotFound(fb, ctx, "inc-1/"+node, BackupFile, marshalMeta(meta("inc-1", "base-1", t0.Add(time.Hour))))
	returnOrNotFound(fb, ctx, "base-1/"+node, BackupFile, marshalMeta(meta("base-1", "", t0)))
	store := nodeStore{objectStore{backend: fb, node: node}}

	got, err := resolveBaseBackupChain(ctx, "inc-1", t0.Add(2*time.Hour), "", "", gz, store.BaseMetaForBackupID)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "base-1", got[0].GetBaseBackupID())
	assert.Equal(t, "", got[1].GetBaseBackupID())
}

// returnOrNotFound mocks a metadata read that succeeds with body, or reports the object
// missing when body is nil.
func returnOrNotFound(fb *fakeBackend, ctx context.Context, backupID, key string, body []byte) {
	if body == nil {
		fb.On("GetObject", ctx, backupID, key).Return(nil, backup.ErrNotFound{})
		return
	}
	fb.On("GetObject", ctx, backupID, key).Return(body, nil)
}

// TestLabelErr pins labelErr's own contract. A step that succeeded has to drop
// out entirely, since its callers hand the result to errors.Join. A step that
// failed has to stay unwrappable. The publishing defer picks cancelled over
// failed by reading context.Canceled back out.
func TestLabelErr(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "the step succeeded"},
		{
			name: "the step failed",
			err:  errors.New(backendFullMsg),
			want: "producer: " + backendFullMsg,
		},
		{
			name: "the step was cancelled",
			err:  context.Canceled,
			want: "producer: context canceled",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := labelErr("producer", tt.err)
			if tt.want == "" {
				require.NoError(t, got)
				return
			}
			require.EqualError(t, got, tt.want)
			require.ErrorIs(t, got, tt.err)
		})
	}
}

// A skip flag excludes the corresponding snapshot. Restore leaves a backend
// untouched when its blob is absent and replaces its state when one is present.
func TestUploaderSnapshotSkip(t *testing.T) {
	const class = "Article"

	tests := []struct {
		name                string
		sel                 snapshotSelection
		wantUsers, wantRBAC bool
	}{
		{name: "whole-cluster default", sel: snapshotSelection{}, wantUsers: true, wantRBAC: true},
		{name: "explicit selection", sel: snapshotSelection{users: []string{"u"}, roles: []string{"r"}}, wantUsers: true, wantRBAC: true},
		{name: "users missed", sel: snapshotSelection{skipUsers: true, roles: []string{"r"}}, wantUsers: false, wantRBAC: true},
		{name: "roles missed", sel: snapshotSelection{users: []string{"u"}, skipRoles: true}, wantUsers: true, wantRBAC: false},
		{name: "both missed", sel: snapshotSelection{skipUsers: true, skipRoles: true}, wantUsers: false, wantRBAC: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backupID := "skip-" + tt.name
			descriptors := make(chan backup.ClassDescriptor, 1)
			descriptors <- backup.ClassDescriptor{Name: class}
			close(descriptors)

			sourcer := &fakeSourcer{}
			sourcer.On("BackupDescriptors", mock.Anything, backupID, []string{class}, mock.Anything).
				Return((<-chan backup.ClassDescriptor)(descriptors))
			sourcer.On("ReleaseBackup", mock.Anything, backupID, class).Return(nil)

			backend := newFakeBackend()
			backend.On("SourceDataPath").Return(t.TempDir())
			backend.On("PutObject", mock.Anything, backupID, BackupFile, mock.Anything).Return(nil)

			logger := logrus.New()
			logger.Out = io.Discard
			bp := &backupper{logger: logger}
			require.Empty(t, bp.lastOp.renew(backupID, "", "bucket/backups/"+backupID, "", ""))

			rbac, users := &countingSnapshotter{}, &countingSnapshotter{}
			store := nodeStore{objectStore{backend: backend, backupId: backupID}}
			u := newUploader(config.Backup{}, sourcer, rbac, users, tt.sel, store, backupID, &bp.lastOp, logger)
			desc := backup.BackupDescriptor{ID: backupID}
			require.NoError(t, u.all(context.Background(), []string{class}, &desc, nil, "", ""))

			assert.Equal(t, tt.wantRBAC, rbac.calls == 1, "rbac snapshotter calls: %d", rbac.calls)
			assert.Equal(t, tt.wantRBAC, len(desc.RbacBackups) > 0)
			assert.Equal(t, tt.wantUsers, users.calls == 1, "user snapshotter calls: %d", users.calls)
			assert.Equal(t, tt.wantUsers, len(desc.UserBackups) > 0)
		})
	}
}

type countingSnapshotter struct{ calls int }

func (s *countingSnapshotter) Snapshot(...string) ([]byte, error) {
	s.calls++
	return []byte(`{"v":1}`), nil
}

func (s *countingSnapshotter) Restore([]byte, bool) error { return nil }

func TestValidateIncrementalRefs(t *testing.T) {
	descWith := func(class, baseID, key string) *backup.BackupDescriptor {
		return &backup.BackupDescriptor{Classes: []backup.ClassDescriptor{{
			Name: class,
			Shards: []*backup.ShardDescriptor{{
				Name: "s1", Node: "n1",
				IncrementalBackupInfo: backup.IncrementalBackupInfos{FilesPerBackup: map[string][]backup.IncrementalBackupInfo{
					baseID: {{File: "s1/big.db", ChunkKeys: []string{chunkKey(class, 1), key}}},
				}},
			}},
		}}}
	}
	tests := []struct {
		name    string
		desc    *backup.BackupDescriptor
		wantErr []string
	}{
		{name: "first chunk", desc: descWith("Class", "base-1", "Class/chunk-0")},
		{name: "later chunk", desc: descWith("Class", "base_1", "Class/chunk-17")},
		{name: "namespace-qualified class", desc: descWith("ns1:Foo", "base-1", "ns1:Foo/chunk-3")},
		{name: "no incremental info", desc: &backup.BackupDescriptor{Classes: []backup.ClassDescriptor{{
			Name: "Class", Shards: []*backup.ShardDescriptor{{Name: "s1", Node: "n1"}},
		}}}},
		{name: "traversal key", desc: descWith("Class", "base-1", "../../../secret.tar"), wantErr: []string{"Class", "s1", "base-1", "../../../secret.tar"}},
		{name: "other class key", desc: descWith("Class", "base-1", "Other/chunk-1"), wantErr: []string{"Other/chunk-1"}},
		{name: "leading zero", desc: descWith("Class", "base-1", "Class/chunk-01"), wantErr: []string{"Class/chunk-01"}},
		{name: "plus sign", desc: descWith("Class", "base-1", "Class/chunk-+1"), wantErr: []string{"Class/chunk-+1"}},
		{name: "negative chunk", desc: descWith("Class", "base-1", "Class/chunk--1"), wantErr: []string{"Class/chunk--1"}},
		{name: "trailing path", desc: descWith("Class", "base-1", "Class/chunk-1/../../x"), wantErr: []string{"Class/chunk-1/../../x"}},
		{name: "int32 overflow", desc: descWith("Class", "base-1", "Class/chunk-99999999999"), wantErr: []string{"Class/chunk-99999999999"}},
		{name: "empty key", desc: descWith("Class", "base-1", ""), wantErr: []string{`""`}},
		{name: "traversal base id", desc: descWith("Class", "../escape", "Class/chunk-1"), wantErr: []string{"../escape"}},
		{name: "nested base id", desc: descWith("Class", "a/b", "Class/chunk-1"), wantErr: []string{"a/b"}},
		{name: "uppercase base id", desc: descWith("Class", "UPPER", "Class/chunk-1"), wantErr: []string{"UPPER"}},
		{name: "empty base id", desc: descWith("Class", "", "Class/chunk-1"), wantErr: []string{"base backup id"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateIncrementalRefs(tc.desc)
			if len(tc.wantErr) == 0 {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, want := range tc.wantErr {
				assert.Contains(t, err.Error(), want)
			}
		})
	}
}

func TestIsChunkKeyOf(t *testing.T) {
	tests := []struct {
		class, key string
		want       bool
	}{
		{"Class", "Class/chunk-0", true},
		{"Class", "Class/chunk-2147483647", true},
		{"ns1:Foo", "ns1:Foo/chunk-1", true},
		{"Class", "Class/chunk-2147483648", false},
		{"Class", "Class/chunk-", false},
		{"Class", "Class/chunk-1 ", false},
		{"Class", "Class/chunk-0x1", false},
		{"Class", "ClassX/chunk-1", false},
		{"Class", "/Class/chunk-1", false},
	}
	for _, tc := range tests {
		t.Run(tc.class+"|"+tc.key, func(t *testing.T) {
			assert.Equal(t, tc.want, isChunkKeyOf(tc.class, tc.key))
		})
	}
}

func TestValidateBaseChunkKeys(t *testing.T) {
	baseOf := func(backupID, key string) *backup.BaseBackupDescriptor {
		return &backup.BaseBackupDescriptor{Classes: []backup.BaseClassDescriptor{{
			Name:     "Class",
			BackupID: backupID,
			Shards: []backup.BaseShardDescriptor{{Name: "s1", BigFilesChunk: map[string]backup.BigFileInfo{
				"s1/big.db": {ChunkKeys: []string{"Class/chunk-1", key}},
			}}},
		}}}
	}
	baseWith := func(key string) *backup.BaseBackupDescriptor { return baseOf("backup-1", key) }
	tests := []struct {
		name    string
		descrs  []*backup.BaseBackupDescriptor
		wantErr string
	}{
		{name: "none"},
		{name: "canonical", descrs: []*backup.BaseBackupDescriptor{baseWith("Class/chunk-2")}},
		{name: "traversal", descrs: []*backup.BaseBackupDescriptor{baseWith("Class/chunk-2"), baseWith("../../evil")}, wantErr: "../../evil"},
		{name: "other class", descrs: []*backup.BaseBackupDescriptor{baseWith("Other/chunk-2")}, wantErr: "Other/chunk-2"},
		{name: "backup id traversal", descrs: []*backup.BaseBackupDescriptor{baseWith("Class/chunk-2"), baseOf("../escape", "Class/chunk-2")}, wantErr: "../escape"},
		{name: "empty backup id", descrs: []*backup.BaseBackupDescriptor{baseOf("", "Class/chunk-2")}, wantErr: `backup id ""`},
		{name: "uppercase backup id", descrs: []*backup.BaseBackupDescriptor{baseOf("UPPER", "Class/chunk-2")}, wantErr: "UPPER"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateBaseChunkKeys(tc.descrs)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// TestFileWriter_Write_RequiresForeignAttemptFinished pins that foreign staging with a sidecar is reset only after its own coordinator finished that attempt.
func TestFileWriter_Write_RequiresForeignAttemptFinished(t *testing.T) {
	staged := []*backup.ShardDescriptor{{Name: "s1", Node: "n1"}}
	tests := []struct {
		name           string
		shards         []*backup.ShardDescriptor
		noSidecar      bool
		finished       *attemptFinishedRecord
		readErr        error
		providerErr    error
		noBackends     bool
		corruptSidecar bool
		record         string
		coord          func() string
		wantErr        []string
		wantProofs     int
	}{
		{name: "finished attempt is reset", finished: &attemptFinishedRecord{AttemptID: "a1", Status: backup.Success}, wantProofs: 1},
		{name: "finished attempt is reset, class staged", shards: staged, finished: &attemptFinishedRecord{AttemptID: "a1", Status: backup.Failed}, wantProofs: 1},
		{name: "unfinished attempt keeps staging", wantErr: []string{`backup "b0"`, `"a1"`, "has not been finished by its coordinator", "remove the dir if that restore is no longer running"}},
		{name: "unfinished attempt keeps staging, class staged", shards: staged, wantErr: []string{"remove the dir"}},
		{name: "finished object of another attempt keeps staging", finished: &attemptFinishedRecord{AttemptID: "a9", Status: backup.Success}, wantErr: []string{"remove the dir"}},
		{name: "backend read error keeps staging", readErr: errors.New("timeout"), wantErr: []string{"timeout"}},
		{name: "backend disabled keeps staging", providerErr: errors.New("no module"), wantErr: []string{"no module"}},
		{name: "no backends to check keeps staging", noBackends: true, wantErr: []string{"no backup backend"}},
		{name: "no sidecar falls back to the barrier", noSidecar: true, wantProofs: 1},
		{name: "unreadable sidecar keeps staging", noSidecar: true, corruptSidecar: true, wantErr: []string{"read sidecar"}},
		{name: "coordinated here by a process that is gone", record: "gone", readErr: errors.New("must not be read"), wantProofs: 1},
		{name: "coordinated here by a process that is gone, no backends", record: "gone", noBackends: true, wantProofs: 1},
		{name: "coordinated here and still running", record: "this", coord: func() string { return "a1" }, wantErr: []string{"has not been finished"}},
		{name: "coordinated here, coordinator moved on", record: "this", coord: func() string { return "" }, readErr: errors.New("must not be read"), wantProofs: 1},
		{name: "coordinated here, coordinator not wired", record: "this", wantErr: []string{"has not been finished"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			stagingRoot := filepath.Join(tempDir, TempDirectory)
			dir := filepath.Join(stagingRoot, "Movies")
			seg := filepath.Join(dir, "movies", "s1", "seg.db")
			require.NoError(t, os.MkdirAll(filepath.Dir(seg), 0o755))
			require.NoError(t, os.WriteFile(seg, []byte("pending"), 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte("a1"), 0o644))
			if !tc.noSidecar {
				require.NoError(t, writeAttemptSidecar(stagingRoot, "a1", attemptSidecar{BackupID: "b0", Backend: "s3", Bucket: "bkt", Path: "pfx"}))
			}
			if tc.corruptSidecar {
				require.NoError(t, os.MkdirAll(filepath.Join(stagingRoot, stagingSidecarDir), 0o755))
				require.NoError(t, os.WriteFile(sidecarPath(stagingRoot, "a1"), []byte("{"), 0o644))
			}

			mockBackend := modulecapabilities.NewMockBackupBackend(t)
			mockBackend.EXPECT().SourceDataPath().Return(tempDir)
			var raw []byte
			readErr := tc.readErr
			if tc.finished != nil {
				var err error
				raw, err = json.Marshal(tc.finished)
				require.NoError(t, err)
			} else if readErr == nil {
				readErr = backup.NewErrNotFound(errors.New("no finished record"))
			}
			mockBackend.EXPECT().GetObject(mock.Anything, "b0", restoreAttemptKey("a1"), "bkt", "pfx").Return(raw, readErr).Maybe()
			switch tc.record {
			case "gone":
				require.NoError(t, writeCoordinatingRecord(stagingRoot, "a1", coordinatingRecord{BackupID: "b0", Process: "an-earlier-process"}))
			case "this":
				require.NoError(t, writeCoordinatingRecord(stagingRoot, "a1", coordinatingRecord{BackupID: "b0", Process: processIncarnation}))
			default:
			}
			coord := &coordinatorAttempt{}
			if tc.coord != nil {
				coord.set(tc.coord)
			}
			served := tarOfEntries(t, "movies/s1/other.db")
			mockBackend.EXPECT().
				Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, _, _, _, _ string, w io.WriteCloser) (int64, error) {
					defer w.Close()
					return io.Copy(w, bytes.NewReader(served))
				}).Maybe()
			var backends BackupBackendProvider = &fakeBackupBackendProvider{backend: mockBackend, err: tc.providerErr}
			if tc.noBackends {
				backends = nil
			}
			prover := &fakeProver{}
			fw := newFileWriter(nil, nodeStore{
				objectStore: objectStore{backend: mockBackend, backupId: "cur/n1", node: "n1"},
			}, logrus.New()).withAttemptID("a2").withStagingLock(&sync.Mutex{}).withStagingProof(newStagingProof(prover, backends, coord).withFinishWait(0, 0))
			desc := &backup.ClassDescriptor{Name: "Movies", Shards: tc.shards, Chunks: map[int32][]string{0: {"s1"}}}

			err := fw.Write(context.Background(), desc, "Movies", "", "", backup.CompressionNone)

			require.Equal(t, tc.wantProofs, prover.barrierCalls())
			if len(tc.wantErr) > 0 {
				require.ErrorContains(t, err, dir)
				for _, want := range tc.wantErr {
					require.ErrorContains(t, err, want)
				}
				require.FileExists(t, seg)
				marker, rerr := os.ReadFile(filepath.Join(dir, stagingMarkerFile))
				require.NoError(t, rerr)
				require.Equal(t, "a1", string(marker))
				return
			}
			require.NoError(t, err)
			require.NoFileExists(t, seg)
		})
	}
}

// TestFileWriter_Write_ChecksForeignAttemptOncePerAttempt pins one backend read per foreign attempt however many of its dirs an attempt resets.
func TestFileWriter_Write_ChecksForeignAttemptOncePerAttempt(t *testing.T) {
	tempDir := t.TempDir()
	stagingRoot := filepath.Join(tempDir, TempDirectory)
	classes := []string{"Movies", "Books"}
	for _, cls := range classes {
		dir := filepath.Join(stagingRoot, cls)
		require.NoError(t, os.MkdirAll(dir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte("a1"), 0o644))
	}
	require.NoError(t, writeAttemptSidecar(stagingRoot, "a1", attemptSidecar{BackupID: "b0", Backend: "s3"}))
	raw, err := json.Marshal(&attemptFinishedRecord{AttemptID: "a1", Status: backup.Success})
	require.NoError(t, err)
	mockBackend := modulecapabilities.NewMockBackupBackend(t)
	mockBackend.EXPECT().SourceDataPath().Return(tempDir)
	mockBackend.EXPECT().GetObject(mock.Anything, "b0", restoreAttemptKey("a1"), "", "").Return(raw, nil).Once()
	proof := newStagingProof(&fakeProver{}, &fakeBackupBackendProvider{backend: mockBackend}, nil)
	for _, cls := range classes {
		fw := newFileWriter(nil, nodeStore{
			objectStore: objectStore{backend: mockBackend, backupId: "cur/n1", node: "n1"},
		}, logrus.New()).withAttemptID("a2").withStagingProof(proof)
		require.NoError(t, fw.Write(context.Background(), &backup.ClassDescriptor{Name: cls}, cls, "", "", backup.CompressionNone))
		require.NoDirExists(t, filepath.Join(stagingRoot, cls))
	}
}

// TestStagingProof_AwaitsForeignAttemptFinished pins that a new attempt waits, bounded, for an earlier attempt's finished object.
func TestStagingProof_AwaitsForeignAttemptFinished(t *testing.T) {
	tests := []struct {
		name        string
		finishAfter int
		wait        time.Duration
		cancelCtx   bool
		wantErr     string
	}{
		{name: "finished on first read", finishAfter: 0, wait: time.Minute},
		{name: "finished after two polls", finishAfter: 2, wait: time.Minute},
		{name: "never finished within the wait", finishAfter: -1, wait: 50 * time.Millisecond, wantErr: "after waiting"},
		{name: "ctx ends while waiting", finishAfter: -1, wait: time.Minute, cancelCtx: true, wantErr: context.Canceled.Error()},
		{name: "no wait reads once", finishAfter: 1, wait: 0, wantErr: "has not been finished"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			stagingRoot := filepath.Join(tempDir, TempDirectory)
			require.NoError(t, writeAttemptSidecar(stagingRoot, "a1", attemptSidecar{BackupID: "b0", Backend: "s3"}))
			raw, err := json.Marshal(&attemptFinishedRecord{AttemptID: "a1", Status: backup.Failed})
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var reads atomic.Int32
			mockBackend := modulecapabilities.NewMockBackupBackend(t)
			mockBackend.EXPECT().GetObject(mock.Anything, "b0", restoreAttemptKey("a1"), "", "").RunAndReturn(
				func(context.Context, string, string, string, string) ([]byte, error) {
					n := int(reads.Add(1)) - 1
					if tc.finishAfter >= 0 && n >= tc.finishAfter {
						return raw, nil
					}
					if tc.cancelCtx {
						cancel()
					}
					return nil, backup.NewErrNotFound(errors.New("missing"))
				})
			proof := newStagingProof(&fakeProver{}, &fakeBackupBackendProvider{backend: mockBackend}, nil).withFinishWait(tc.wait, time.Millisecond)

			start := time.Now()
			err = proof.proveAttemptFinished(ctx, stagingRoot, "a1")

			require.Less(t, time.Since(start), 30*time.Second)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, tc.finishAfter+1, reads.Load())
		})
	}
}
