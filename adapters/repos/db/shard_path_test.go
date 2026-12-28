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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/backup"
)

func TestShardFileSanitize(t *testing.T) {
	// create a secret path that would be used in a malicious file path
	secretPath := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(secretPath, "secret.txt"), []byte("secret"), 0o600))

	ctx := testCtx()
	className := "TestClass"
	shd, idx := testShard(t, ctx, className)
	require.NoError(t, shd.HaltForTransfer(ctx, false))
	amount := 10

	for range amount {
		obj := testObject(className)

		err := shd.PutObject(ctx, obj)
		require.Nil(t, err)
	}

	objs, err := shd.ObjectList(ctx, amount, nil, nil, additional.Properties{}, shd.Index().Config.ClassName)
	require.Nil(t, err)
	require.Equal(t, amount, len(objs))

	// try to read outside of the shard directory
	_, err = shd.GetFile(ctx, "../001/secret.txt")
	require.Error(t, err)
	_, err = shd.GetFileMetadata(ctx, "../001/secret.txt")
	require.Error(t, err)

	// create a second "fake" index and shard and try to read it
	otherShardDir := filepath.Join(idx.Config.RootPath, "otherIndex", "otherShard")
	require.NoError(t, os.MkdirAll(otherShardDir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(otherShardDir, "secret.txt"), []byte("secret"), 0o700))

	file, err := shd.GetFile(ctx, filepath.Join(otherShardDir, "secret.txt"))
	require.Error(t, err)
	require.Nil(t, file)
	_, err = shd.GetFileMetadata(ctx, filepath.Join(otherShardDir, "secret.txt"))
	require.Error(t, err)

	// now read a valid file
	ret := &backup.ShardDescriptor{}
	_, err = shd.ListBackupFiles(ctx, ret)
	require.NoError(t, err)

	file, err = shd.GetFile(ctx, ret.ShardVersionPath)
	require.NoError(t, err)
	require.NotNil(t, file)
}

func TestShardFilePutterSanitize(t *testing.T) {
	ctx := testCtx()
	className := "TestClassFilePutter"
	shd, idx := testShard(t, ctx, className)
	rootPath := idx.Config.RootPath
	shardDir := filepath.Join(rootPath, idx.ID(), shd.Name())
	shardPrefix := filepath.Join(idx.ID(), shd.Name())

	requireRejected := func(t *testing.T, name string) {
		t.Helper()
		wc, err := idx.IncomingFilePutter(ctx, shd.Name(), name)
		require.Error(t, err)
		require.Nil(t, wc)
	}

	t.Run("traversal out of the data root", func(t *testing.T) {
		escapeName := "escape-outside-root.txt"
		requireRejected(t, filepath.Join("..", escapeName))
		requireRejected(t, filepath.Join(shardPrefix, "..", "..", "..", escapeName))
		_, err := os.Stat(filepath.Join(filepath.Dir(rootPath), escapeName))
		require.True(t, os.IsNotExist(err), "file must not be written outside the data root")
	})

	t.Run("absolute path", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "abs.txt")
		requireRejected(t, target)
		_, err := os.Stat(target)
		require.True(t, os.IsNotExist(err))
	})

	t.Run("sibling collection", func(t *testing.T) {
		requireRejected(t, filepath.Join("otherclass", "othershard", "injected.txt"))
		_, err := os.Stat(filepath.Join(rootPath, "otherclass"))
		require.True(t, os.IsNotExist(err), "another collection's directory must not be created")
	})

	t.Run("sibling collection with existing file", func(t *testing.T) {
		otherDir := filepath.Join(rootPath, "victimclass", "victimshard")
		require.NoError(t, os.MkdirAll(otherDir, 0o700))
		victim := filepath.Join(otherDir, "data.txt")
		require.NoError(t, os.WriteFile(victim, []byte("keep"), 0o600))

		requireRejected(t, filepath.Join("victimclass", "victimshard", "data.txt"))
		content, err := os.ReadFile(victim)
		require.NoError(t, err)
		require.Equal(t, "keep", string(content), "another collection's file must not be truncated")
	})

	t.Run("sibling shard of the same collection", func(t *testing.T) {
		requireRejected(t, filepath.Join(idx.ID(), "othershard", "injected.txt"))
		_, err := os.Stat(filepath.Join(rootPath, idx.ID(), "othershard"))
		require.True(t, os.IsNotExist(err))
	})

	t.Run("shard directory itself", func(t *testing.T) {
		requireRejected(t, shardPrefix)
		requireRejected(t, idx.ID())
	})

	t.Run("symlinked parent directory escaping the shard", func(t *testing.T) {
		outside := t.TempDir()
		require.NoError(t, os.Symlink(outside, filepath.Join(shardDir, "linkdir")))

		requireRejected(t, filepath.Join(shardPrefix, "linkdir", "pwned.txt"))
		requireRejected(t, filepath.Join(shardPrefix, "linkdir", "sub", "pwned.txt"))
		entries, err := os.ReadDir(outside)
		require.NoError(t, err)
		require.Empty(t, entries, "nothing may be created through an escaping symlink")
	})

	t.Run("symlinked destination file escaping the shard", func(t *testing.T) {
		victim := filepath.Join(t.TempDir(), "victim.txt")
		require.NoError(t, os.WriteFile(victim, []byte("keep"), 0o600))
		require.NoError(t, os.Symlink(victim, filepath.Join(shardDir, "linkfile.txt")))

		requireRejected(t, filepath.Join(shardPrefix, "linkfile.txt"))
		content, err := os.ReadFile(victim)
		require.NoError(t, err)
		require.Equal(t, "keep", string(content), "file behind a symlink must not be truncated")
	})

	t.Run("valid paths inside the shard", func(t *testing.T) {
		for _, name := range []string{
			filepath.Join(shardPrefix, "valid.txt"),
			filepath.Join(shardPrefix, "lsm", "objects", "segment-1.db"),
		} {
			wc, err := idx.IncomingFilePutter(ctx, shd.Name(), name)
			require.NoError(t, err)
			require.NotNil(t, wc)
			_, err = wc.Write([]byte("data"))
			require.NoError(t, err)
			require.NoError(t, wc.Close())

			content, err := os.ReadFile(filepath.Join(rootPath, name))
			require.NoError(t, err)
			require.Equal(t, "data", string(content))
		}
	})
}
