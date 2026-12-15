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

package compact

import (
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/multivector"
	"github.com/weaviate/weaviate/entities/vectorindex/compression"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

func loaderTestLogger() logrus.FieldLogger {
	logger := logrus.New()
	logger.SetLevel(logrus.DebugLevel)
	return logger
}

func TestLoader_EmptyDirectory(t *testing.T) {
	dir := t.TempDir()

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	assert.Nil(t, result, "empty directory should return nil state")
}

func TestLoader_NonExistentDirectory(t *testing.T) {
	loader := NewLoader(LoaderConfig{
		Dir:    "/non/existent/path",
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	assert.Nil(t, result, "non-existent directory should return nil state")
}

func TestLoader_SnapshotOnly(t *testing.T) {
	dir := t.TempDir()

	// Create a snapshot file with test data
	snapshotPath := filepath.Join(dir, "1000.snapshot")
	createTestSnapshot(t, snapshotPath, 42, 2, []testNode{
		{id: 0, level: 1, connections: [][]uint64{{1, 2}}, tombstone: false},
		{id: 1, level: 0, connections: [][]uint64{{0, 2}}, tombstone: false},
		{id: 2, level: 0, connections: [][]uint64{{0, 1}}, tombstone: false},
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	assert.Equal(t, uint64(42), result.State.Graph.Entrypoint)
	assert.Equal(t, uint16(2), result.State.Graph.Level)
	assert.True(t, result.State.Graph.EntrypointChanged)

	// Verify nodes were loaded
	require.True(t, len(result.State.Graph.Nodes) > 2)
	require.NotNil(t, result.State.Graph.Nodes[0])
	require.NotNil(t, result.State.Graph.Nodes[1])
	require.NotNil(t, result.State.Graph.Nodes[2])
}

func TestLoader_WALFilesOnly(t *testing.T) {
	dir := t.TempDir()

	// Create a WAL file with test commits
	walPath := filepath.Join(dir, "1000")
	createTestWALFile(t, walPath, func(w *WALWriter) {
		require.NoError(t, w.WriteSetEntryPointMaxLevel(0, 1))
		require.NoError(t, w.WriteAddNode(0, 1))
		require.NoError(t, w.WriteAddNode(1, 0))
		require.NoError(t, w.WriteAddLinkAtLevel(0, 0, 1))
		require.NoError(t, w.WriteAddLinkAtLevel(1, 0, 0))
		require.NoError(t, w.WriteAddLinkAtLevel(0, 1, 1))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	assert.Equal(t, uint64(0), result.State.Graph.Entrypoint)
	assert.Equal(t, uint16(1), result.State.Graph.Level)
	assert.True(t, result.State.Graph.EntrypointChanged)

	// Verify nodes were loaded
	require.True(t, len(result.State.Graph.Nodes) > 1)
	require.NotNil(t, result.State.Graph.Nodes[0])
	require.NotNil(t, result.State.Graph.Nodes[1])
}

func TestLoader_SnapshotPlusWALFiles(t *testing.T) {
	dir := t.TempDir()

	// Create a snapshot file
	snapshotPath := filepath.Join(dir, "1000.snapshot")
	createTestSnapshot(t, snapshotPath, 0, 1, []testNode{
		{id: 0, level: 1, connections: [][]uint64{{1}, {}}, tombstone: false},
		{id: 1, level: 0, connections: [][]uint64{{0}}, tombstone: false},
	})

	// Create a WAL file with additional data (timestamp > snapshot)
	walPath := filepath.Join(dir, "2000")
	createTestWALFile(t, walPath, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(2, 0))
		require.NoError(t, w.WriteAddLinkAtLevel(2, 0, 0))
		require.NoError(t, w.WriteAddLinkAtLevel(0, 0, 2))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	// Verify snapshot + WAL data combined
	require.True(t, len(result.State.Graph.Nodes) > 2)
	require.NotNil(t, result.State.Graph.Nodes[0])
	require.NotNil(t, result.State.Graph.Nodes[1])
	require.NotNil(t, result.State.Graph.Nodes[2])
}

func TestLoader_MultipleWALFiles(t *testing.T) {
	dir := t.TempDir()

	// Create multiple WAL files with sequential timestamps
	walPath1 := filepath.Join(dir, "1000")
	createTestWALFile(t, walPath1, func(w *WALWriter) {
		require.NoError(t, w.WriteSetEntryPointMaxLevel(0, 0))
		require.NoError(t, w.WriteAddNode(0, 0))
	})

	walPath2 := filepath.Join(dir, "2000")
	createTestWALFile(t, walPath2, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(1, 0))
		require.NoError(t, w.WriteAddLinkAtLevel(0, 0, 1))
		require.NoError(t, w.WriteAddLinkAtLevel(1, 0, 0))
	})

	walPath3 := filepath.Join(dir, "3000") // This is LiveFile
	createTestWALFile(t, walPath3, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(2, 1))
		require.NoError(t, w.WriteSetEntryPointMaxLevel(2, 1))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	// Verify all data combined, including LiveFile
	assert.Equal(t, uint64(2), result.State.Graph.Entrypoint)
	assert.Equal(t, uint16(1), result.State.Graph.Level)

	require.True(t, len(result.State.Graph.Nodes) > 2)
	require.NotNil(t, result.State.Graph.Nodes[0])
	require.NotNil(t, result.State.Graph.Nodes[1])
	require.NotNil(t, result.State.Graph.Nodes[2])
}

func TestLoader_LiveFileIncluded(t *testing.T) {
	dir := t.TempDir()

	// Create a regular WAL file
	walPath1 := filepath.Join(dir, "1000")
	createTestWALFile(t, walPath1, func(w *WALWriter) {
		require.NoError(t, w.WriteSetEntryPointMaxLevel(0, 0))
		require.NoError(t, w.WriteAddNode(0, 0))
	})

	// Create a live file (highest timestamp raw file)
	liveFilePath := filepath.Join(dir, "2000") // This is LiveFile
	createTestWALFile(t, liveFilePath, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(1, 1))
		require.NoError(t, w.WriteSetEntryPointMaxLevel(1, 1))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	// Verify LiveFile was loaded (node 1 with level 1)
	assert.Equal(t, uint64(1), result.State.Graph.Entrypoint)
	assert.Equal(t, uint16(1), result.State.Graph.Level)
	require.True(t, len(result.State.Graph.Nodes) > 1)
	require.NotNil(t, result.State.Graph.Nodes[1])
	assert.Equal(t, 1, result.State.Graph.Nodes[1].Level)
}

func TestLoader_OverlapFiltering(t *testing.T) {
	dir := t.TempDir()

	// Create a merged file (7_9.sorted) that contains timestamp 8
	mergedPath := filepath.Join(dir, "7_9.sorted")
	createTestWALFile(t, mergedPath, func(w *WALWriter) {
		require.NoError(t, w.WriteSetEntryPointMaxLevel(0, 0))
		require.NoError(t, w.WriteAddNode(0, 0))
		require.NoError(t, w.WriteAddNode(1, 0))
	})

	// Create a file that would be overlapped (8.sorted)
	overlappedPath := filepath.Join(dir, "8.sorted")
	createTestWALFile(t, overlappedPath, func(w *WALWriter) {
		// This adds a different node that should NOT appear if filtered correctly
		require.NoError(t, w.WriteAddNode(99, 0))
	})

	// Create a live file
	livePath := filepath.Join(dir, "10")
	createTestWALFile(t, livePath, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(2, 0))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	// Verify the overlapped file's data was excluded
	// Node 99 should NOT exist if overlap filtering works
	if len(result.State.Graph.Nodes) > 99 {
		assert.Nil(t, result.State.Graph.Nodes[99], "overlapped file should be excluded")
	}

	// But nodes 0, 1, 2 should exist
	require.True(t, len(result.State.Graph.Nodes) > 2)
	require.NotNil(t, result.State.Graph.Nodes[0])
	require.NotNil(t, result.State.Graph.Nodes[1])
	require.NotNil(t, result.State.Graph.Nodes[2])
}

func TestLoader_FilesProcessedInOrder(t *testing.T) {
	dir := t.TempDir()

	// Create files in non-chronological order but they should be processed by timestamp
	// Earlier file sets entrypoint to 0
	walPath1 := filepath.Join(dir, "1000")
	createTestWALFile(t, walPath1, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(0, 0))
		require.NoError(t, w.WriteSetEntryPointMaxLevel(0, 0))
	})

	// Later file changes entrypoint to 1
	walPath2 := filepath.Join(dir, "2000")
	createTestWALFile(t, walPath2, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(1, 1))
		require.NoError(t, w.WriteSetEntryPointMaxLevel(1, 1))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	// Final entrypoint should be 1 (from the later file)
	assert.Equal(t, uint64(1), result.State.Graph.Entrypoint)
	assert.Equal(t, uint16(1), result.State.Graph.Level)
}

func TestLoader_TombstonesHandled(t *testing.T) {
	dir := t.TempDir()

	walPath := filepath.Join(dir, "1000")
	createTestWALFile(t, walPath, func(w *WALWriter) {
		require.NoError(t, w.WriteSetEntryPointMaxLevel(0, 0))
		require.NoError(t, w.WriteAddNode(0, 0))
		require.NoError(t, w.WriteAddNode(1, 0))
		require.NoError(t, w.WriteAddTombstone(1))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	// Verify tombstone was recorded
	_, hasTombstone := result.State.Graph.Tombstones[1]
	assert.True(t, hasTombstone, "node 1 should have tombstone")
}

func TestLoader_OrphanedTmpFilesCleanedUp(t *testing.T) {
	dir := t.TempDir()

	// Create orphaned temp file
	tmpPath := filepath.Join(dir, "1000.snapshot.tmp")
	err := os.WriteFile(tmpPath, []byte("orphaned data"), 0o644)
	require.NoError(t, err)

	// Create a valid WAL file
	walPath := filepath.Join(dir, "1000")
	createTestWALFile(t, walPath, func(w *WALWriter) {
		require.NoError(t, w.WriteSetEntryPointMaxLevel(0, 0))
		require.NoError(t, w.WriteAddNode(0, 0))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	// Verify temp file was cleaned up
	_, err = os.Stat(tmpPath)
	assert.True(t, os.IsNotExist(err), "orphaned temp file should be removed")
}

func TestLoader_DefaultBufferSize(t *testing.T) {
	dir := t.TempDir()

	// Test with zero buffer size (should use default)
	loader := NewLoader(LoaderConfig{
		Dir:        dir,
		Logger:     loaderTestLogger(),
		BufferSize: 0,
	})
	assert.Equal(t, DefaultLoaderBufferSize, loader.config.BufferSize)

	// Test with negative buffer size (should use default)
	loader = NewLoader(LoaderConfig{
		Dir:        dir,
		Logger:     loaderTestLogger(),
		BufferSize: -1,
	})
	assert.Equal(t, DefaultLoaderBufferSize, loader.config.BufferSize)

	// Test with custom buffer size
	loader = NewLoader(LoaderConfig{
		Dir:        dir,
		Logger:     loaderTestLogger(),
		BufferSize: 1024,
	})
	assert.Equal(t, 1024, loader.config.BufferSize)
}

func TestLoader_CondensedFiles(t *testing.T) {
	dir := t.TempDir()

	// Create a condensed file
	condensedPath := filepath.Join(dir, "1000.condensed")
	createTestWALFile(t, condensedPath, func(w *WALWriter) {
		require.NoError(t, w.WriteSetEntryPointMaxLevel(0, 0))
		require.NoError(t, w.WriteAddNode(0, 0))
		require.NoError(t, w.WriteAddNode(1, 0))
	})

	// Create a live file (higher timestamp)
	livePath := filepath.Join(dir, "2000")
	createTestWALFile(t, livePath, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(2, 0))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	// Verify all nodes loaded
	require.True(t, len(result.State.Graph.Nodes) > 2)
	require.NotNil(t, result.State.Graph.Nodes[0])
	require.NotNil(t, result.State.Graph.Nodes[1])
	require.NotNil(t, result.State.Graph.Nodes[2])
}

func TestLoader_SortedFiles(t *testing.T) {
	dir := t.TempDir()

	// Create a sorted file
	sortedPath := filepath.Join(dir, "1000.sorted")
	createTestWALFile(t, sortedPath, func(w *WALWriter) {
		require.NoError(t, w.WriteSetEntryPointMaxLevel(0, 0))
		require.NoError(t, w.WriteAddNode(0, 0))
	})

	// Create a live file
	livePath := filepath.Join(dir, "2000")
	createTestWALFile(t, livePath, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(1, 0))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	require.True(t, len(result.State.Graph.Nodes) > 1)
	require.NotNil(t, result.State.Graph.Nodes[0])
	require.NotNil(t, result.State.Graph.Nodes[1])
}

func TestLoader_WALFilesFilteredBySnapshot(t *testing.T) {
	dir := t.TempDir()

	// Create a snapshot with EndTS=1500
	snapshotPath := filepath.Join(dir, "1000_1500.snapshot")
	createTestSnapshot(t, snapshotPath, 0, 0, []testNode{
		{id: 0, level: 0, connections: [][]uint64{{}}, tombstone: false},
	})

	// Create a WAL file with EndTS <= snapshot (should be filtered)
	oldWALPath := filepath.Join(dir, "1200.sorted")
	createTestWALFile(t, oldWALPath, func(w *WALWriter) {
		// This should be ignored because EndTS (1200) <= snapshot EndTS (1500)
		require.NoError(t, w.WriteAddNode(99, 0))
	})

	// Create a WAL file with EndTS > snapshot (should be included)
	newWALPath := filepath.Join(dir, "2000")
	createTestWALFile(t, newWALPath, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(1, 0))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	// Node 99 should NOT exist if filtering works correctly
	if len(result.State.Graph.Nodes) > 99 {
		assert.Nil(t, result.State.Graph.Nodes[99], "old WAL file should be filtered")
	}

	// Node 1 from new WAL should exist
	require.True(t, len(result.State.Graph.Nodes) > 1)
	require.NotNil(t, result.State.Graph.Nodes[1])
}

func TestLoader_MixedFileTypes(t *testing.T) {
	dir := t.TempDir()

	// Create a snapshot
	snapshotPath := filepath.Join(dir, "1000.snapshot")
	createTestSnapshot(t, snapshotPath, 0, 0, []testNode{
		{id: 0, level: 0, connections: [][]uint64{{}}, tombstone: false},
	})

	// Create a condensed file
	condensedPath := filepath.Join(dir, "2000.condensed")
	createTestWALFile(t, condensedPath, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(1, 0))
	})

	// Create a sorted file
	sortedPath := filepath.Join(dir, "3000.sorted")
	createTestWALFile(t, sortedPath, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(2, 0))
	})

	// Create a raw file
	rawPath := filepath.Join(dir, "4000")
	createTestWALFile(t, rawPath, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(3, 0))
	})

	// Create a live file
	livePath := filepath.Join(dir, "5000")
	createTestWALFile(t, livePath, func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(4, 0))
	})

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	// All nodes should exist
	require.True(t, len(result.State.Graph.Nodes) > 4)
	require.NotNil(t, result.State.Graph.Nodes[0])
	require.NotNil(t, result.State.Graph.Nodes[1])
	require.NotNil(t, result.State.Graph.Nodes[2])
	require.NotNil(t, result.State.Graph.Nodes[3])
	require.NotNil(t, result.State.Graph.Nodes[4])
}

// TestLoader_CrashRecovery_TwoSnapshotsUsesNewest is a regression test for a
// bug in FileDiscovery.Scan where, when two snapshots coexist, the snapshot
// with the lowest StartTS was selected instead of the one with the highest EndTS.
//
// Crash scenario that triggers the bug:
//  1. Compactor merges old snapshot A (1000_3000) with sorted files 4000.sorted
//     and 5000.sorted into new snapshot B (1000_5000).
//  2. B is written atomically via SafeFileWriter rename. ✓
//  3. Compactor starts deleting sources. The sorted files are deleted first
//     (they come after A in StartTS order when there is a gap), or A's removal
//     fails transiently while the sorted file removals succeed.
//  4. Result on disk: A (1000_3000) and B (1000_5000) — no sorted files.
//
// On the next startup with the buggy selection:
//   - FileDiscovery picks A (alphabetically first: "1000_3000" < "1000_5000").
//   - No WAL files remain — the sorted files are gone.
//   - Only A is loaded → nodes 3 and 4 are missing. Data loss.
//
// With the fix (select highest EndTS):
//   - FileDiscovery picks B.
//   - B contains nodes 0-4. All data present.
func TestLoader_CrashRecovery_TwoSnapshotsUsesNewest(t *testing.T) {
	dir := t.TempDir()

	// Old snapshot A: contains nodes 0, 1, 2 — written in an earlier compaction.
	oldSnapshotPath := filepath.Join(dir, "1000_3000.snapshot")
	createTestSnapshot(t, oldSnapshotPath, 0, 0, []testNode{
		{id: 0, level: 0, connections: [][]uint64{{}}, tombstone: false},
		{id: 1, level: 0, connections: [][]uint64{{}}, tombstone: false},
		{id: 2, level: 0, connections: [][]uint64{{}}, tombstone: false},
	})

	// New snapshot B: contains nodes 0-4 — the compactor merged A + sorted files
	// into B. The sorted files were deleted but A's deletion failed.
	newSnapshotPath := filepath.Join(dir, "1000_5000.snapshot")
	createTestSnapshot(t, newSnapshotPath, 0, 0, []testNode{
		{id: 0, level: 0, connections: [][]uint64{{}}, tombstone: false},
		{id: 1, level: 0, connections: [][]uint64{{}}, tombstone: false},
		{id: 2, level: 0, connections: [][]uint64{{}}, tombstone: false},
		{id: 3, level: 0, connections: [][]uint64{{}}, tombstone: false},
		{id: 4, level: 0, connections: [][]uint64{{}}, tombstone: false},
	})

	// The source sorted files (4000.sorted, 5000.sorted) are intentionally absent:
	// they were already deleted before the crash / removal failure for A.
	// Without any WAL files, the loader must rely entirely on whichever snapshot
	// it selects — choosing A means nodes 3 and 4 are permanently lost.

	loader := NewLoader(LoaderConfig{
		Dir:    dir,
		Logger: loaderTestLogger(),
	})

	result, err := loader.Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	// All five nodes must be present. With the buggy snapshot selection the
	// loader picks A (nodes 0-2 only) and finds no WAL files to compensate,
	// so nodes 3 and 4 are permanently lost.
	require.True(t, len(result.State.Graph.Nodes) > 4,
		"expected nodes 0-4 to be present; loader may have selected the old snapshot")
	for i := uint64(0); i <= 4; i++ {
		require.NotNilf(t, result.State.Graph.Nodes[i],
			"node %d is missing — loader likely selected the old snapshot (1000_3000) "+
				"instead of the new one (1000_5000)", i)
	}
}

// Helper types and functions for creating test files

type testNode struct {
	id          uint64
	level       uint16
	connections [][]uint64
	tombstone   bool
}

func createTestWALFile(t *testing.T, path string, writeFunc func(w *WALWriter)) {
	t.Helper()

	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()

	w := NewWALWriter(f)
	writeFunc(w)
}

func createTestSnapshot(t *testing.T, path string, entrypoint uint64, level uint16, nodes []testNode) {
	t.Helper()

	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()

	sw := NewSnapshotWriterWithBlockSize(f, 1024)
	sw.SetEntrypoint(entrypoint, level)

	for _, n := range nodes {
		sw.AddNode(n.id, n.level, n.connections, n.tombstone)
	}

	err = sw.Flush()
	require.NoError(t, err)
}

// TestLoader_PresizedReplayEquivalence pins issue #264's AC1: the pre-sized
// in-place WAL replay must produce the same graph as before. It drives a rich
// commit mix — a node well past the snapshot's max (exercising the pre-sized
// path), link adds/replace, clear-links, a tombstone, and a delete — and
// asserts the resulting nodes, connections, tombstones, and slice length.
func TestLoader_PresizedReplayEquivalence(t *testing.T) {
	dir := t.TempDir()

	// Snapshot: sparse, max ID 10 (slice length 11).
	createTestSnapshot(t, filepath.Join(dir, "1000.snapshot"), 0, 1, []testNode{
		{id: 0, level: 1, connections: [][]uint64{{5}, {10}}, tombstone: false},
		{id: 5, level: 0, connections: [][]uint64{{0, 10}}, tombstone: false},
		{id: 10, level: 0, connections: [][]uint64{{0}}, tombstone: false},
	})

	// WAL: add node 100 (far past the snapshot max → pre-sized path), replace
	// node 5's links, clear node 10's links, tombstone node 0, delete node 5.
	createTestWALFile(t, filepath.Join(dir, "2000"), func(w *WALWriter) {
		require.NoError(t, w.WriteAddNode(100, 0))
		require.NoError(t, w.WriteAddLinkAtLevel(100, 0, 0))
		require.NoError(t, w.WriteReplaceLinksAtLevel(5, 0, []uint64{100}))
		require.NoError(t, w.WriteClearLinksAtLevel(10, 0))
		require.NoError(t, w.WriteAddTombstone(0))
		require.NoError(t, w.WriteDeleteNode(5))
	})

	result, err := NewLoader(LoaderConfig{Dir: dir, Logger: loaderTestLogger()}).Load()
	require.NoError(t, err)
	require.NotNil(t, result)

	g := result.State.Graph
	require.Equal(t, 101, len(g.Nodes), "slice must be sized to cover node 100")

	require.NotNil(t, g.Nodes[0])
	assert.Equal(t, []uint64{5}, g.Nodes[0].Connections.GetLayer(0))
	assert.Equal(t, []uint64{10}, g.Nodes[0].Connections.GetLayer(1))
	_, tomb0 := g.Tombstones[0]
	assert.True(t, tomb0, "node 0 tombstoned")

	assert.Nil(t, g.Nodes[5], "node 5 deleted")

	require.NotNil(t, g.Nodes[10])
	assert.Empty(t, g.Nodes[10].Connections.GetLayer(0), "node 10 links cleared")

	require.NotNil(t, g.Nodes[100], "node past snapshot max loaded via pre-sized path")
	assert.Equal(t, []uint64{0}, g.Nodes[100].Connections.GetLayer(0))
}

// TestLoader_CompressionSurvivesPresizedReplay covers issue #264's AC1 across
// compression/encoder types: a compressed snapshot plus a WAL whose node lands
// past the snapshot max (the pre-sized path) must load with both the
// compression metadata and the beyond-snapshot node intact. Compression is
// snapshot metadata and never touches Graph.Nodes, so the pre-sizing cannot
// regress it; this pins that.
func TestLoader_CompressionSurvivesPresizedReplay(t *testing.T) {
	rot := compression.FastRotation{
		OutputDim: 4, Rounds: 2,
		Swaps: [][]compression.Swap{{{I: 0, J: 1}, {I: 2, J: 3}}, {{I: 0, J: 1}, {I: 2, J: 3}}},
		Signs: [][]float32{{0.1, 0.2, 0.3, 0.4}, {0.5, 0.6, 0.7, 0.8}},
	}
	cases := []struct {
		name   string
		set    func(*SnapshotWriter)
		verify func(*testing.T, *ent.DeserializationResult)
	}{
		{
			"SQ", func(sw *SnapshotWriter) { sw.SetSQData(&compression.SQData{A: 0.5, B: 1.5, Dimensions: 128}) },
			func(t *testing.T, r *ent.DeserializationResult) {
				require.True(t, r.Compressed())
				require.NotNil(t, r.CompressionSQData())
				assert.Equal(t, uint16(128), r.CompressionSQData().Dimensions)
			},
		},
		{
			"PQ", func(sw *SnapshotWriter) {
				sw.SetPQData(&compression.PQData{
					Dimensions: 2, Ks: 1, M: 1, EncoderType: compression.UseKMeansEncoder,
					Encoders: []compression.PQSegmentEncoder{
						compressionhelpers.NewKMeansEncoderWithCenters(1, 2, 0, [][]float32{{0.1, 0.2}}),
					},
				})
			},
			func(t *testing.T, r *ent.DeserializationResult) {
				require.True(t, r.Compressed())
				require.NotNil(t, r.CompressionPQData())
				assert.Equal(t, uint16(2), r.CompressionPQData().Dimensions)
			},
		},
		{
			"RQ", func(sw *SnapshotWriter) { sw.SetRQData(&compression.RQData{InputDim: 128, Bits: 4, Rotation: rot}) },
			func(t *testing.T, r *ent.DeserializationResult) {
				require.True(t, r.Compressed())
				require.NotNil(t, r.CompressionRQData())
				assert.Equal(t, uint32(128), r.CompressionRQData().InputDim)
			},
		},
		{"BRQ", func(sw *SnapshotWriter) {
			sw.SetBRQData(&compression.BRQData{InputDim: 128, Rotation: rot, Rounding: []float32{1, 2, 3, 4}})
		}, func(t *testing.T, r *ent.DeserializationResult) {
			require.True(t, r.Compressed())
			require.NotNil(t, r.CompressionBRQData())
			assert.Equal(t, uint32(128), r.CompressionBRQData().InputDim)
		}},
		{"Muvera", func(sw *SnapshotWriter) {
			sw.SetMuveraData(&multivector.MuveraData{
				Dimensions: 2, KSim: 1, NumClusters: 2, DProjections: 1, Repetitions: 1,
				Gaussians: [][][]float32{{{0.1, 0.2}}}, S: [][][]float32{{{0.3, 0.4}}},
			})
		}, func(t *testing.T, r *ent.DeserializationResult) {
			require.True(t, r.MuveraEnabled())
			require.NotNil(t, r.EncoderMuvera())
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()

			f, err := os.Create(filepath.Join(dir, "1000.snapshot"))
			require.NoError(t, err)
			sw := NewSnapshotWriter(f) // default block size, matches the loader's reader
			sw.SetEntrypoint(0, 0)
			tc.set(sw)
			sw.AddNode(0, 0, [][]uint64{{10}}, false)
			sw.AddNode(10, 0, [][]uint64{{0}}, false)
			require.NoError(t, sw.Flush())
			require.NoError(t, f.Close())

			// WAL node 100 lands past the snapshot's max (10) → pre-sized path.
			createTestWALFile(t, filepath.Join(dir, "2000"), func(w *WALWriter) {
				require.NoError(t, w.WriteAddNode(100, 0))
				require.NoError(t, w.WriteAddLinkAtLevel(100, 0, 0))
			})

			res, err := NewLoader(LoaderConfig{Dir: dir, Logger: loaderTestLogger()}).Load()
			require.NoError(t, err)
			require.NotNil(t, res)
			require.Equal(t, 101, len(res.State.Graph.Nodes), "slice pre-sized to cover node 100")
			require.NotNil(t, res.State.Graph.Nodes[100], "beyond-snapshot node loaded")
			tc.verify(t, res.State)
		})
	}
}

func TestLoader_NodeIDLimit(t *testing.T) {
	counter := func(n uint64) []byte { return binary.LittleEndian.AppendUint64(nil, n) }
	tests := []struct {
		name        string
		docIDs      bool
		counterFile []byte
		want        uint64
	}{
		{name: "node IDs are not document IDs", counterFile: counter(10), want: 0},
		{name: "no counter file", docIDs: true, want: 0},
		{name: "zero counter", docIDs: true, counterFile: counter(0), want: 0},
		{name: "unreadable counter", docIDs: true, counterFile: []byte{1, 2, 3}, want: 0},
		{name: "counter beyond maxNodeID", docIDs: true, counterFile: counter(math.MaxUint64), want: 0},
		{name: "counter plus slack", docIDs: true, counterFile: counter(10), want: 10 + docIDCounterSlack},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			shardDir := t.TempDir()
			if tc.counterFile != nil {
				require.NoError(t, os.WriteFile(filepath.Join(shardDir, "indexcount"), tc.counterFile, 0o644))
			}
			dir := filepath.Join(shardDir, "main.hnsw.commitlog.d")
			assert.Equal(t, tc.want, nodeIDLimit(dir, tc.docIDs, loaderTestLogger()))
		})
	}
}

func TestLoader_LayerPastMaxLinks(t *testing.T) {
	// a layer's count holds 4095 links: more in a log or snapshot load as the first 4095
	const (
		maxLinks = 4095
		base     = uint64(1) << 24 // four bytes per link
	)
	ids := func(from, n int) []uint64 {
		out := make([]uint64, n)
		for i := range out {
			out[i] = base + uint64(from+i)
		}
		return out
	}
	want := ids(0, maxLinks)

	tests := []struct {
		name  string
		write func(t *testing.T, dir string)
	}{
		{
			name: "commit log: four AddLinksAtLevel records of 4096 links",
			write: func(t *testing.T, dir string) {
				createTestWALFile(t, filepath.Join(dir, "1000"), func(w *WALWriter) {
					require.NoError(t, w.WriteAddNode(0, 0))
					for i := 0; i < 4; i++ {
						require.NoError(t, w.WriteAddLinksAtLevel(0, 0, ids(i*4096, 4096)))
					}
				})
			},
		},
		{
			name: "commit log: 16384 AddLinkAtLevel records",
			write: func(t *testing.T, dir string) {
				createTestWALFile(t, filepath.Join(dir, "1000"), func(w *WALWriter) {
					require.NoError(t, w.WriteAddNode(0, 0))
					for _, id := range ids(0, 16384) {
						require.NoError(t, w.WriteAddLinkAtLevel(0, 0, id))
					}
				})
			},
		},
		{
			name: "commit log: ReplaceLinksAtLevel of 4096 links, then 12288 AddLinkAtLevel records",
			write: func(t *testing.T, dir string) {
				createTestWALFile(t, filepath.Join(dir, "1000"), func(w *WALWriter) {
					require.NoError(t, w.WriteAddNode(0, 0))
					require.NoError(t, w.WriteReplaceLinksAtLevel(0, 0, ids(0, 4096)))
					for _, id := range ids(4096, 12288) {
						require.NoError(t, w.WriteAddLinkAtLevel(0, 0, id))
					}
				})
			},
		},
		{
			name: "snapshot: a node with 16384 links",
			write: func(t *testing.T, dir string) {
				// default block size: the helper's 1024-byte blocks cannot hold this node
				f, err := os.Create(filepath.Join(dir, "1000.snapshot"))
				require.NoError(t, err)
				defer f.Close()

				sw := NewSnapshotWriter(f)
				sw.SetEntrypoint(0, 0)
				sw.AddNode(0, 0, [][]uint64{ids(0, 16384)}, false)
				require.NoError(t, sw.Flush())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			tt.write(t, dir)

			result, err := NewLoader(LoaderConfig{Dir: dir, Logger: loaderTestLogger()}).Load()
			require.NoError(t, err)
			require.NotNil(t, result)

			node := result.State.Graph.Nodes[0]
			require.NotNil(t, node)
			require.Equal(t, maxLinks, node.Connections.LenAtLayer(0))
			require.Equal(t, want, node.Connections.GetLayer(0))
		})
	}
}
