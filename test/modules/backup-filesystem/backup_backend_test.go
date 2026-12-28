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

package test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/moduletools"
	mod "github.com/weaviate/weaviate/modules/backup-filesystem"
	moduleshelper "github.com/weaviate/weaviate/test/helper/modules"
	ubak "github.com/weaviate/weaviate/usecases/backup"
)

func Test_FilesystemBackend_Start(t *testing.T) {
	backupsPath := t.TempDir()
	allowedPath := t.TempDir()

	tests := []struct {
		name         string
		allowedPaths string // BACKUP_FILESYSTEM_ALLOWED_PATHS
		overridePath string // path sent with the request
		wantRoot     string // directory the backup must land in
	}{
		{
			name:     "no override",
			wantRoot: backupsPath,
		},
		{
			name:         "absolute override in allowed paths",
			allowedPaths: allowedPath,
			overridePath: allowedPath,
			wantRoot:     allowedPath,
		},
		{
			name:         "relative override",
			overridePath: "sub",
			wantRoot:     filepath.Join(backupsPath, "sub"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("BACKUP_FILESYSTEM_PATH", backupsPath)
			t.Setenv("BACKUP_FILESYSTEM_ALLOWED_PATHS", tt.allowedPaths)

			t.Run("store backup meta", func(t *testing.T) {
				moduleLevelStoreBackupMeta(t, tt.overridePath, tt.wantRoot)
			})
			t.Run("copy objects", func(t *testing.T) {
				moduleLevelCopyObjects(t, tt.overridePath)
			})
			t.Run("copy files", func(t *testing.T) {
				moduleLevelCopyFiles(t, tt.overridePath)
			})
		})
	}
}

// newModule inits the filesystem module from the environment.
func newModule(t *testing.T, dataPath string) *mod.Module {
	fs := mod.New()
	params := moduletools.NewMockModuleInitParams(t)
	params.EXPECT().GetLogger().Return(logrus.New())
	params.EXPECT().GetDataPath().Return(dataPath)
	require.NoError(t, fs.Init(context.Background(), params))
	return fs
}

func moduleLevelStoreBackupMeta(t *testing.T, overridePath, wantRoot string) {
	testCtx := context.Background()

	className := "BackupClass"
	backupID := "backup_id"
	metadataFilename := "backup.json"

	fs := newModule(t, t.TempDir())

	t.Run("access permissions", func(t *testing.T) {
		err := fs.Initialize(testCtx, backupID, "", overridePath)
		assert.NoError(t, err)
	})

	t.Run("backup meta does not exist yet", func(t *testing.T) {
		meta, err := fs.GetObject(testCtx, backupID, metadataFilename, "", overridePath)
		assert.Nil(t, meta)
		require.Error(t, err)
		assert.IsType(t, backup.ErrNotFound{}, err)
	})

	t.Run("put backup meta in backend", func(t *testing.T) {
		desc := &backup.BackupDescriptor{
			StartedAt:   time.Now(),
			CompletedAt: time.Time{},
			ID:          backupID,
			Classes: []backup.ClassDescriptor{
				{
					Name: className,
				},
			},
			Status:  backup.Started,
			Version: ubak.Version,
		}

		b, err := json.Marshal(desc)
		require.NoError(t, err)

		err = fs.PutObject(testCtx, backupID, metadataFilename, "", overridePath, b)
		require.NoError(t, err)

		dest := fs.HomeDir(backupID, "", overridePath)
		assert.Equal(t, filepath.Join(wantRoot, backupID), dest)
		_, err = os.Stat(filepath.Join(dest, metadataFilename))
		require.NoError(t, err, "backup meta must land in the reported home dir")
	})

	t.Run("assert backup meta contents", func(t *testing.T) {
		obj, err := fs.GetObject(testCtx, backupID, metadataFilename, "", overridePath)
		require.NoError(t, err)

		var meta backup.BackupDescriptor
		err = json.Unmarshal(obj, &meta)
		require.NoError(t, err)
		assert.NotEmpty(t, meta.StartedAt)
		assert.Empty(t, meta.CompletedAt)
		assert.Equal(t, meta.Status, backup.Started)
		assert.Empty(t, meta.Error)
		assert.Len(t, meta.Classes, 1)
		assert.Equal(t, meta.Classes[0].Name, className)
		assert.Equal(t, meta.Version, ubak.Version)
		assert.Nil(t, meta.Classes[0].Error)
	})
}

func moduleLevelCopyObjects(t *testing.T, overridePath string) {
	testCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	key := "moduleLevelCopyObjects"
	backupID := "backup_id"

	fs := newModule(t, t.TempDir())

	t.Run("put object to filesystem", func(t *testing.T) {
		err := fs.PutObject(testCtx, backupID, key, "", overridePath, []byte("hello"))
		assert.NoError(t, err)
	})

	t.Run("get object from filesystem", func(t *testing.T) {
		meta, err := fs.GetObject(testCtx, backupID, key, "", overridePath)
		assert.NoError(t, err)
		assert.Equal(t, []byte("hello"), meta)
	})
}

func moduleLevelCopyFiles(t *testing.T, overridePath string) {
	testCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	dataDir := t.TempDir()
	key := "moduleLevelCopyFiles"
	backupID := "backup_id"

	fpaths := moduleshelper.CreateTestFiles(t, dataDir)
	expectedContents, err := os.ReadFile(fpaths[0])
	require.NoError(t, err)
	require.NotNil(t, expectedContents)

	fs := newModule(t, dataDir)

	t.Run("verify source data path", func(t *testing.T) {
		assert.Equal(t, dataDir, fs.SourceDataPath())
	})

	t.Run("copy file to backend", func(t *testing.T) {
		err := fs.PutObject(testCtx, backupID, key, "", overridePath, expectedContents)
		require.NoError(t, err)

		contents, err := fs.GetObject(testCtx, backupID, key, "", overridePath)
		require.NoError(t, err)
		assert.Equal(t, expectedContents, contents)
	})
}
