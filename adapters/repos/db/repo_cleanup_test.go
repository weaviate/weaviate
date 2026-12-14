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
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	logrusTest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
)

// cleanupRootPathOnStartup removes the dirs a crash left behind. Replica
// staging holds hardlinks that pin compaction reclamation. Backup staging holds
// file.CopyFile copies, which skip fsync because no restart keeps them. A delete
// marker dir is what a node upgraded from an earlier version can still hold.
func TestStartupRemovesOrphanedDirs(t *testing.T) {
	tests := []struct {
		name      string
		orphanDir func(root string) string
	}{
		{
			name:      "replica staging",
			orphanDir: func(root string) string { return replicaStagingDir(root, "op1", "MyClass") },
		},
		{
			name:      "backup staging",
			orphanDir: func(root string) string { return backupStagingDir(root, "backup1", "MyClass") },
		},
		{
			name:      "backup delete marker",
			orphanDir: func(root string) string { return filepath.Join(root, backup.DeleteMarker+"myclass") },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()

			keepClassDir := filepath.Join(root, "MyClass")
			require.NoError(t, os.MkdirAll(keepClassDir, 0o755))

			orphanDir := tt.orphanDir(root)
			require.NoError(t, os.MkdirAll(filepath.Join(orphanDir, "lsm", "objects"), 0o755))
			require.NoError(t, os.WriteFile(
				filepath.Join(orphanDir, "lsm", "objects", "segment-x.db"),
				[]byte("staged-content"), 0o644))

			logger, _ := logrusTest.NewNullLogger()
			require.NoError(t, cleanupRootPathOnStartup(root, logger))

			_, err := os.Stat(orphanDir)
			require.Truef(t, errors.Is(err, os.ErrNotExist),
				"orphan dir was not removed: %v", err)

			_, err = os.Stat(keepClassDir)
			require.NoError(t, err, "legit class dir was removed by cleanup")
		})
	}
}

// Initial startup: missing rootPath isn't an error.
func TestStartupCleanupIsNoOpOnMissingRootPath(t *testing.T) {
	root := filepath.Join(t.TempDir(), "never-created")
	logger, _ := logrusTest.NewNullLogger()
	require.NoError(t, cleanupRootPathOnStartup(root, logger))
}

func TestWarnUnownedIndexDirs(t *testing.T) {
	shardStore := func(t *testing.T, root, dir string) {
		require.NoError(t, os.MkdirAll(filepath.Join(root, dir, "shardA", "lsm"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, dir, "shardA", "version"), []byte("v"), 0o644))
	}

	tests := []struct {
		name    string
		classes []string
		setup   func(t *testing.T, root string)
		want    []string
	}{
		{
			name:    "reports only unowned directories with shard data",
			classes: []string{"Owned"},
			setup: func(t *testing.T, root string) {
				shardStore(t, root, "owned")
				shardStore(t, root, "orders_stranded")
				shardStore(t, root, ".hidden")
				shardStore(t, root, "_reserved")
				shardStore(t, root, replicaStagingPrefix+"op1_x")
				shardStore(t, root, ".backup-staging-b1_x")
				shardStore(t, root, "__DELETE_ME_AFTER_BACKUP__y")
				shardStore(t, root, "dropped.1765000000.ab12"+asyncDeleteSuffix)
				require.NoError(t, os.MkdirAll(filepath.Join(root, "backups"), 0o755))
				require.NoError(t, os.MkdirAll(filepath.Join(root, "empty"), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(root, "file.txt"), nil, 0o644))
			},
			want: []string{"orders_stranded"},
		},
		{
			name:    "class names match case-insensitively",
			classes: []string{"Orders"},
			setup:   func(t *testing.T, root string) { shardStore(t, root, "orders") },
		},
		{
			name:    "no classes reports every shard directory",
			classes: nil,
			setup: func(t *testing.T, root string) {
				shardStore(t, root, "a")
				shardStore(t, root, "b")
			},
			want: []string{"a", "b"},
		},
		{
			name:  "missing root",
			setup: func(t *testing.T, root string) { require.NoError(t, os.RemoveAll(root)) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			tt.setup(t, root)
			logger, hook := logrusTest.NewNullLogger()
			db := &DB{logger: logger, config: Config{RootPath: root}}

			db.warnUnownedIndexDirs(tt.classes)

			var got []string
			for _, e := range hook.AllEntries() {
				require.Equal(t, logrus.WarnLevel, e.Level)
				got = append(got, e.Data["directory"].(string))
			}
			require.ElementsMatch(t, tt.want, got)
			if len(tt.want) > 0 {
				require.True(t, strings.Contains(hook.AllEntries()[0].Message, "no collection"))
			}
		})
	}
}

func TestStartupCleanupKeepsRestoreStaging(t *testing.T) {
	root := t.TempDir()
	kept := []string{
		filepath.Join(root, ".backup.tmp", "Movies", "movies", "s1", "lsm", "segment-y.db"),
		filepath.Join(root, ".backup.tmp", ".attempts", "a1.json"),
		filepath.Join(root, ".backup.tmp", ".coordinating", "a1.json"),
	}
	for _, p := range kept {
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
		require.NoError(t, os.WriteFile(p, []byte("x"), 0o644))
	}
	logger, _ := logrusTest.NewNullLogger()
	require.NoError(t, cleanupRootPathOnStartup(root, logger))
	for _, p := range kept {
		require.FileExists(t, p)
	}
}
