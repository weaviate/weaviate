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
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
)

const (
	// migratingFileSuffix is used during file moves for crash safety.
	migratingFileSuffix = ".migrating"

	// oldSnapshotDirSuffix is the old directory suffix for snapshots.
	oldSnapshotDirSuffix = ".hnsw.snapshot.d"

	// commitlogDirSuffix is the new unified directory suffix for all files.
	commitlogDirSuffix = ".hnsw.commitlog.d"
)

// Migrator moves snapshots from a .hnsw.snapshot.d/ directory into the matching
// .hnsw.commitlog.d/ directory.
type Migrator struct {
	dir    string
	logger logrus.FieldLogger
	fs     common.FS
}

// NewMigrator creates a new migrator for the given commitlog directory.
func NewMigrator(dir string, logger logrus.FieldLogger) *Migrator {
	return NewMigratorWithFS(dir, logger, common.NewOSFS())
}

// NewMigratorWithFS creates a new migrator with a custom filesystem.
func NewMigratorWithFS(dir string, logger logrus.FieldLogger, fs common.FS) *Migrator {
	return &Migrator{
		dir:    dir,
		logger: logger,
		fs:     fs,
	}
}

// MigrateSnapshotDirectory moves snapshots from old directory to commitlog directory.
// V1/V2 snapshots are deleted instead of moved.
// This MUST be called before Loader.Load() to ensure snapshots are found.
func (m *Migrator) MigrateSnapshotDirectory() error {
	// 1. Derive old snapshot directory path from commitlog dir
	//    e.g., .../main.hnsw.commitlog.d/ -> .../main.hnsw.snapshot.d/
	if !strings.HasSuffix(m.dir, commitlogDirSuffix) {
		// Directory doesn't follow expected naming pattern, skip
		return nil
	}

	oldSnapshotDir := strings.TrimSuffix(m.dir, commitlogDirSuffix) + oldSnapshotDirSuffix

	// 2. Check if old directory exists
	entries, err := m.fs.ReadDir(oldSnapshotDir)
	if os.IsNotExist(err) {
		return nil // No old directory, nothing to migrate
	}
	if err != nil {
		return errors.Wrap(err, "read old snapshot directory")
	}

	// 3. Find .snapshot files (ignore .checkpoints)
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), suffixSnapshot) {
			continue
		}

		oldPath := filepath.Join(oldSnapshotDir, entry.Name())

		// 4. Check snapshot version
		version, err := m.detectSnapshotVersion(oldPath)
		if err != nil {
			return errors.Wrapf(err, "detect version of %s", oldPath)
		}

		// Versions before v1.34 wrote V1/V2 and never deleted the commit logs a
		// snapshot covered, so dropping it only means replaying those logs.
		if version < snapshotVersionV3 {
			if err := m.fs.Remove(oldPath); err != nil {
				return errors.Wrapf(err, "remove legacy snapshot %s", oldPath)
			}
			m.logger.WithFields(logrus.Fields{
				"action":  "hnsw_migrator",
				"path":    oldPath,
				"version": version,
			}).Warn("discarded legacy snapshot, rebuilding the index from commit logs")
			continue
		}

		// 5. Move V3 snapshot to new location (atomic on same filesystem)
		newPath := filepath.Join(m.dir, entry.Name())
		if err := m.atomicMoveFile(oldPath, newPath); err != nil {
			return errors.Wrapf(err, "move snapshot %s to %s", oldPath, newPath)
		}

		m.logger.WithFields(logrus.Fields{
			"action":   "hnsw_migrator",
			"old_path": oldPath,
			"new_path": newPath,
		}).Info("migrated snapshot to commitlog directory")
	}

	// 6. Delete .checkpoints files (not needed for V3)
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".checkpoints") {
			oldPath := filepath.Join(oldSnapshotDir, entry.Name())
			m.fs.Remove(oldPath) // Best effort, ignore errors
		}
	}

	// 7. Try to remove old directory (will fail if not empty, that's OK)
	m.fs.Remove(oldSnapshotDir)

	return nil
}

// detectSnapshotVersion reads the first byte of a snapshot file to get its version.
func (m *Migrator) detectSnapshotVersion(path string) (uint8, error) {
	f, err := m.fs.Open(path)
	if err != nil {
		return 0, errors.Wrap(err, "open snapshot file")
	}
	defer f.Close()

	var version [1]byte
	if _, err := io.ReadFull(f, version[:]); err != nil {
		return 0, errors.Wrap(err, "read version byte")
	}

	return version[0], nil
}

// atomicMoveFile moves a file atomically if on same filesystem,
// or falls back to copy+delete with crash safety.
func (m *Migrator) atomicMoveFile(src, dst string) error {
	// Try rename first (atomic on same filesystem)
	if err := m.fs.Rename(src, dst); err == nil {
		return nil
	}

	// Fall back to copy + delete
	// 1. Copy to temp file in destination directory
	tmpDst := dst + migratingFileSuffix
	if err := m.copyFile(src, tmpDst); err != nil {
		return errors.Wrap(err, "copy file")
	}

	// 2. Atomic rename temp to final
	if err := m.fs.Rename(tmpDst, dst); err != nil {
		m.fs.Remove(tmpDst) // Cleanup on failure
		return errors.Wrap(err, "rename temp file")
	}

	// 3. Delete original
	return m.fs.Remove(src)
}

// copyFile copies a file from src to dst.
func (m *Migrator) copyFile(src, dst string) error {
	srcFile, err := m.fs.Open(src)
	if err != nil {
		return errors.Wrap(err, "open source")
	}
	defer srcFile.Close()

	dstFile, err := m.fs.Create(dst)
	if err != nil {
		return errors.Wrap(err, "create destination")
	}
	defer dstFile.Close()

	if _, err := io.Copy(dstFile, srcFile); err != nil {
		return errors.Wrap(err, "copy data")
	}

	return dstFile.Sync()
}

// CleanupMigratingFiles removes any orphaned .migrating files in the directory.
// This should be called during startup to clean up from incomplete migrations.
func CleanupMigratingFiles(dir string) error {
	return CleanupMigratingFilesWithFS(dir, common.NewOSFS())
}

// CleanupMigratingFilesWithFS removes any orphaned .migrating files using a custom filesystem.
func CleanupMigratingFilesWithFS(dir string, fs common.FS) error {
	entries, err := fs.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.Wrapf(err, "read directory %s", dir)
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		name := entry.Name()
		if strings.HasSuffix(name, migratingFileSuffix) {
			migPath := filepath.Join(dir, name)
			if err := fs.Remove(migPath); err != nil && !os.IsNotExist(err) {
				return errors.Wrapf(err, "remove orphaned migrating file %s", migPath)
			}
		}
	}

	return nil
}
