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
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
)

// TestMigrator_RecoveryAfterRenameFailure verifies migrator recovery
// when rename fails during snapshot migration.
func TestMigrator_RecoveryAfterRenameFailure(t *testing.T) {
	baseDir := t.TempDir()
	commitlogDir := filepath.Join(baseDir, "main.hnsw.commitlog.d")
	snapshotDir := filepath.Join(baseDir, "main.hnsw.snapshot.d")

	// Create directories
	require.NoError(t, os.MkdirAll(commitlogDir, 0o755))
	require.NoError(t, os.MkdirAll(snapshotDir, 0o755))

	// Create a V3 snapshot in the old location
	snapshotPath := filepath.Join(snapshotDir, "1000.snapshot")
	writeV3Snapshot(t, snapshotPath)

	// Create TestFS that always fails on rename (simulating cross-filesystem move failure)
	fs := common.NewTestFS()
	renameCount := atomic.Int32{}
	fs.OnRename = func(oldpath, newpath string) error {
		count := renameCount.Add(1)
		// Fail on the first rename (direct rename fails, triggers copy+rename)
		// And fail on the second rename too (the copy+rename step)
		if count <= 2 {
			return os.ErrPermission
		}
		return os.Rename(oldpath, newpath)
	}

	logger := logrus.New()
	logger.SetLevel(logrus.DebugLevel)

	// First attempt - should fail
	// The first rename fails, then it falls back to copy+rename which also fails
	migrator := NewMigratorWithFS(commitlogDir, logger, fs)
	err := migrator.MigrateSnapshotDirectory()
	require.Error(t, err, "first attempt should fail")

	// Verify snapshot still in old location (migration failed)
	_, err = os.Stat(snapshotPath)
	require.NoError(t, err, "snapshot should still be in old location after failed migration")

	// Second attempt with working FS should succeed
	migrator2 := NewMigrator(commitlogDir, logger)
	err = migrator2.MigrateSnapshotDirectory()
	require.NoError(t, err, "second attempt should succeed")

	// Verify snapshot was moved
	newSnapshotPath := filepath.Join(commitlogDir, "1000.snapshot")
	_, err = os.Stat(newSnapshotPath)
	require.NoError(t, err, "snapshot should be in new location")

	// Old location should be empty
	_, err = os.Stat(snapshotPath)
	assert.True(t, os.IsNotExist(err), "snapshot should not be in old location")
}

// TestMigrator_OrphanedMigratingFilesCleanedUp verifies that orphaned
// .migrating files are cleaned up on startup.
func TestMigrator_OrphanedMigratingFilesCleanedUp(t *testing.T) {
	dir := t.TempDir()

	// Create an orphaned .migrating file
	orphanPath := filepath.Join(dir, "snapshot.migrating")
	err := os.WriteFile(orphanPath, []byte("orphaned"), 0o666)
	require.NoError(t, err)

	// Create a valid file
	validPath := filepath.Join(dir, "data.txt")
	err = os.WriteFile(validPath, []byte("valid"), 0o666)
	require.NoError(t, err)

	// Cleanup should remove orphaned migrating file
	err = CleanupMigratingFiles(dir)
	require.NoError(t, err)

	// Verify orphaned file is removed
	_, err = os.Stat(orphanPath)
	assert.True(t, os.IsNotExist(err), "orphaned .migrating file should be removed")

	// Verify valid file still exists
	_, err = os.Stat(validPath)
	require.NoError(t, err, "valid file should still exist")
}

// writeV3Snapshot creates a minimal V3 snapshot for testing.
func writeV3Snapshot(t *testing.T, path string) {
	t.Helper()

	sfw, err := NewSafeFileWriter(path, DefaultBufferSize)
	require.NoError(t, err)
	defer sfw.Abort()

	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)

	writer := NewSnapshotWriter(sfw.Writer())
	writer.SetEntrypoint(0, 0)
	err = writer.Flush()
	require.NoError(t, err)

	err = sfw.Commit()
	require.NoError(t, err)
}
