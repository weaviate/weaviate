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

package shardmeta

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"

	entbackup "github.com/weaviate/weaviate/entities/backup"
	entlsmkv "github.com/weaviate/weaviate/entities/lsmkv"
)

// TestFileNameMatchesEntitiesBackupCopy pins the two copies of "index.db"
// together: this package owns the canonical name, and entities/backup keeps
// its own copy for the immutability filter because entities cannot import
// adapters. If either side renames, this fails instead of backups silently
// treating the metadata DB as an immutable file.
func TestFileNameMatchesEntitiesBackupCopy(t *testing.T) {
	assert.Equal(t, FileName, entbackup.ShardMetadataDBFileName)
}

func openTestDB(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(dir, entlsmkv.BoltFlockTimeout)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}

func TestNamespace_GetPutDelete(t *testing.T) {
	db := openTestDB(t, t.TempDir())
	ns := db.Namespace("dynamic")

	// reads before any write: nil, no error, and the bucket is NOT created
	v, err := ns.Get([]byte("k"))
	require.NoError(t, err)
	assert.Nil(t, v)

	// delete before any write is a no-op
	require.NoError(t, ns.Delete([]byte("k")))

	require.NoError(t, ns.Put([]byte("k"), []byte{1}))
	v, err = ns.Get([]byte("k"))
	require.NoError(t, err)
	assert.Equal(t, []byte{1}, v)

	// namespaces are isolated
	other := db.Namespace("other")
	v, err = other.Get([]byte("k"))
	require.NoError(t, err)
	assert.Nil(t, v)

	require.NoError(t, ns.Delete([]byte("k")))
	v, err = ns.Get([]byte("k"))
	require.NoError(t, err)
	assert.Nil(t, v)
}

func TestNamespace_PutEmptyValue(t *testing.T) {
	db := openTestDB(t, t.TempDir())
	ns := db.Namespace("dynamic")

	// a bare marker key: stored empty value, distinct from never-written (nil)
	require.NoError(t, ns.Put([]byte("k"), []byte{}))
	v, err := ns.Get([]byte("k"))
	require.NoError(t, err)
	assert.NotNil(t, v)
	assert.Empty(t, v)
}

func TestIsClosed(t *testing.T) {
	assert.False(t, IsClosed(nil))

	db := openTestDB(t, t.TempDir())
	ns := db.Namespace("dynamic")
	require.NoError(t, db.Close())

	_, err := ns.Get([]byte("k"))
	require.Error(t, err)
	assert.True(t, IsClosed(err))

	err = ns.Put([]byte("k"), []byte{1})
	require.Error(t, err)
	assert.True(t, IsClosed(err))
}

func TestSnapshot_ConsistentCopy(t *testing.T) {
	base := t.TempDir()
	shardDir := filepath.Join(base, "cls", "shard1")
	require.NoError(t, os.MkdirAll(shardDir, 0o755))
	staging := t.TempDir()

	db := openTestDB(t, shardDir)
	require.NoError(t, db.Namespace("dynamic").Put([]byte("k"), []byte{1}))

	relPath, err := db.Snapshot(base, func(relPath string) string {
		return filepath.Join(staging, relPath)
	})
	require.NoError(t, err)
	assert.Equal(t, filepath.Join("cls", "shard1", FileName), relPath)

	// the copy opens standalone and holds the data
	copied, err := bbolt.Open(filepath.Join(staging, relPath), 0o600, nil)
	require.NoError(t, err)
	defer copied.Close()
	require.NoError(t, copied.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("dynamic"))
		require.NotNil(t, b)
		assert.Equal(t, []byte{1}, b.Get([]byte("k")))
		return nil
	}))
}

func TestSnapshot_RejectsEscapeFromStagingDir(t *testing.T) {
	shardDir := t.TempDir()
	unrelatedBase := t.TempDir() // NOT an ancestor of shardDir
	staging := t.TempDir()

	db := openTestDB(t, shardDir)
	require.NoError(t, db.Namespace("dynamic").Put([]byte("k"), []byte{1}))

	_, err := db.Snapshot(unrelatedBase, func(relPath string) string {
		return filepath.Join(staging, relPath)
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "outside backup base", "must fail via the IsLocal guard, not incidentally")

	// the guard trips before any filesystem write, so stagingDir must stay
	// completely empty — nothing was written inside it, and (since nothing
	// was written at all) nothing escaped it either.
	entries, err := os.ReadDir(staging)
	require.NoError(t, err)
	assert.Empty(t, entries, "Snapshot must not write anything when relPath would escape stagingDir")
}

func TestGetOffline(t *testing.T) {
	t.Run("missing file means positively absent", func(t *testing.T) {
		v, ok, err := GetOffline(t.TempDir(), "dynamic", []byte("k"))
		require.NoError(t, err)
		assert.False(t, ok)
		assert.Nil(t, v)
	})

	t.Run("reads a value without creating buckets", func(t *testing.T) {
		dir := t.TempDir()
		db := openTestDB(t, dir)
		require.NoError(t, db.Namespace("dynamic").Put([]byte("k"), []byte{1}))
		require.NoError(t, db.Close())

		v, ok, err := GetOffline(dir, "dynamic", []byte("k"))
		require.NoError(t, err)
		assert.True(t, ok)
		assert.Equal(t, []byte{1}, v)

		// present file, absent key: ok=true, nil value
		v, ok, err = GetOffline(dir, "dynamic", []byte("other"))
		require.NoError(t, err)
		assert.True(t, ok)
		assert.Nil(t, v)
	})

	t.Run("locked by a loaded shard is an error, not a silent false", func(t *testing.T) {
		dir := t.TempDir()
		db := openTestDB(t, dir) // holds the flock
		require.NoError(t, db.Namespace("dynamic").Put([]byte("k"), []byte{1}))

		_, _, err := GetOffline(dir, "dynamic", []byte("k"))
		require.Error(t, err)
	})
}

// Several keys come back from one open, absent ones as nil.
func TestGetOfflineMulti(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)
	require.NoError(t, db.Namespace("dynamic").Put([]byte("a"), []byte{1}))
	require.NoError(t, db.Namespace("dynamic").Put([]byte("c"), []byte{3}))
	require.NoError(t, db.Close())

	vals, ok, err := GetOfflineMulti(dir, "dynamic", []byte("a"), []byte("b"), []byte("c"))
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, [][]byte{{1}, nil, {3}}, vals)

	vals, ok, err = GetOfflineMulti(t.TempDir(), "dynamic", []byte("a"))
	require.NoError(t, err)
	assert.False(t, ok, "a missing file is positively absent")
	assert.Nil(t, vals)
}

// Every key of one namespace comes back from one open, in order.
func TestForEachOffline(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)
	require.NoError(t, db.Namespace("mapping").Put([]byte("b"), []byte{2}))
	require.NoError(t, db.Namespace("mapping").Put([]byte("a"), []byte{1}))
	require.NoError(t, db.Namespace("other").Put([]byte("c"), []byte{3}))

	err := ForEachOffline(dir, "mapping", func(_, _ []byte) error { return nil })
	require.Error(t, err)
	assert.True(t, IsLocked(err), "a loaded shard holds the file")
	require.NoError(t, db.Close())

	var keys []string
	var values [][]byte
	collect := func(k, v []byte) error {
		keys = append(keys, string(k))
		values = append(values, v)
		return nil
	}
	require.NoError(t, ForEachOffline(dir, "mapping", collect))
	assert.Equal(t, []string{"a", "b"}, keys)
	assert.Equal(t, [][]byte{{1}, {2}}, values)

	boom := errors.New("boom")
	require.ErrorIs(t, ForEachOffline(dir, "mapping", func(_, _ []byte) error { return boom }), boom)

	keys = nil
	require.NoError(t, ForEachOffline(dir, "never written", collect))
	absent := t.TempDir()
	require.NoError(t, ForEachOffline(absent, "mapping", collect))
	assert.Empty(t, keys)
	assert.NoFileExists(t, filepath.Join(absent, FileName))
}

func TestDeleteOffline(t *testing.T) {
	t.Run("missing file is success and stays missing", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, DeleteOffline(dir, "dynamic", []byte("k")))
		_, err := os.Stat(filepath.Join(dir, FileName))
		assert.True(t, os.IsNotExist(err), "DeleteOffline must never create the file")
	})

	t.Run("deletes the key", func(t *testing.T) {
		dir := t.TempDir()
		db := openTestDB(t, dir)
		require.NoError(t, db.Namespace("dynamic").Put([]byte("k"), []byte{1}))
		require.NoError(t, db.Close())

		require.NoError(t, DeleteOffline(dir, "dynamic", []byte("k")))

		v, ok, err := GetOffline(dir, "dynamic", []byte("k"))
		require.NoError(t, err)
		assert.True(t, ok)
		assert.Nil(t, v)
	})

	t.Run("locked by a loaded shard is success and leaves the key", func(t *testing.T) {
		dir := t.TempDir()
		db := openTestDB(t, dir) // holds the flock
		ns := db.Namespace("dynamic")
		require.NoError(t, ns.Put([]byte("k"), []byte{1}))

		require.NoError(t, DeleteOffline(dir, "dynamic", []byte("k")))

		v, err := ns.Get([]byte("k"))
		require.NoError(t, err)
		assert.Equal(t, []byte{1}, v, "the loaded owner's state must be untouched")
	})
}

func TestNamespace_Update(t *testing.T) {
	db := openTestDB(t, t.TempDir())
	ns := db.Namespace("mapping")

	// all writes of one Update land together
	err := ns.Update(func(b *Batch) error {
		if err := b.Put([]byte("a"), []byte{1}); err != nil {
			return err
		}
		return b.Put([]byte("b"), []byte{2})
	})
	require.NoError(t, err)
	a, err := ns.Get([]byte("a"))
	require.NoError(t, err)
	assert.Equal(t, []byte{1}, a)
	b, err := ns.Get([]byte("b"))
	require.NoError(t, err)
	assert.Equal(t, []byte{2}, b)

	// a batch sees its own writes and the state before it
	err = ns.Update(func(b *Batch) error {
		v, err := b.Get([]byte("a"))
		if err != nil {
			return err
		}
		assert.Equal(t, []byte{1}, v)
		if err := b.Put([]byte("c"), []byte{3}); err != nil {
			return err
		}
		v, err = b.Get([]byte("c"))
		if err != nil {
			return err
		}
		assert.Equal(t, []byte{3}, v)
		missing, err := b.Get([]byte("nope"))
		if err != nil {
			return err
		}
		assert.Nil(t, missing)
		return b.Delete([]byte("b"))
	})
	require.NoError(t, err)
	b, err = ns.Get([]byte("b"))
	require.NoError(t, err)
	assert.Nil(t, b)

	// an error from the callback rolls every write of the batch back
	boom := errors.New("boom")
	err = ns.Update(func(b *Batch) error {
		if err := b.Put([]byte("d"), []byte{4}); err != nil {
			return err
		}
		if err := b.Delete([]byte("a")); err != nil {
			return err
		}
		return boom
	})
	require.ErrorIs(t, err, boom)
	d, err := ns.Get([]byte("d"))
	require.NoError(t, err)
	assert.Nil(t, d)
	a, err = ns.Get([]byte("a"))
	require.NoError(t, err)
	assert.Equal(t, []byte{1}, a)

	// other namespaces are untouched
	v, err := db.Namespace("other").Get([]byte("a"))
	require.NoError(t, err)
	assert.Nil(t, v)
}

func TestUpdate_SeveralNamespaces(t *testing.T) {
	// seeded is a DB whose two namespaces each hold title, 1 and 2
	seeded := func(t *testing.T) (db *DB, mapping, tasks *Namespace) {
		t.Helper()
		db = openTestDB(t, t.TempDir())
		mapping, tasks = db.Namespace("mapping"), db.Namespace("tasks")
		require.NoError(t, mapping.Put([]byte("title"), []byte{1}))
		require.NoError(t, tasks.Put([]byte("title"), []byte{2}))
		return db, mapping, tasks
	}

	t.Run("writes to every namespace land together", func(t *testing.T) {
		_, mapping, tasks := seeded(t)
		err := Update([]*Namespace{mapping, tasks}, func(batches []*Batch) error {
			if err := batches[0].Put([]byte("body"), []byte{3}); err != nil {
				return err
			}
			return batches[1].Delete([]byte("title"))
		})
		require.NoError(t, err)
		v, err := mapping.Get([]byte("body"))
		require.NoError(t, err)
		assert.Equal(t, []byte{3}, v)
		v, err = tasks.Get([]byte("title"))
		require.NoError(t, err)
		assert.Nil(t, v)
	})

	t.Run("each batch reaches its own namespace only", func(t *testing.T) {
		_, mapping, tasks := seeded(t)
		require.NoError(t, mapping.Put([]byte("body"), []byte{3}))
		err := Update([]*Namespace{mapping, tasks}, func(batches []*Batch) error {
			v, err := batches[1].Get([]byte("body"))
			if err != nil {
				return err
			}
			assert.Nil(t, v)
			return batches[1].Put([]byte("only-tasks"), []byte{4})
		})
		require.NoError(t, err)
		v, err := mapping.Get([]byte("only-tasks"))
		require.NoError(t, err)
		assert.Nil(t, v)
	})

	t.Run("an error rolls back every namespace", func(t *testing.T) {
		_, mapping, tasks := seeded(t)
		boom := errors.New("boom")
		err := Update([]*Namespace{mapping, tasks}, func(batches []*Batch) error {
			if err := batches[0].Delete([]byte("title")); err != nil {
				return err
			}
			if err := batches[1].Put([]byte("title"), []byte{5}); err != nil {
				return err
			}
			return boom
		})
		require.ErrorIs(t, err, boom)
		v, err := mapping.Get([]byte("title"))
		require.NoError(t, err)
		assert.Equal(t, []byte{1}, v)
		v, err = tasks.Get([]byte("title"))
		require.NoError(t, err)
		assert.Equal(t, []byte{2}, v)
	})

	t.Run("refuses namespaces of another DB", func(t *testing.T) {
		_, mapping, _ := seeded(t)
		other := openTestDB(t, t.TempDir())
		err := Update([]*Namespace{mapping, other.Namespace("tasks")}, func([]*Batch) error { return nil })
		require.ErrorContains(t, err, "another shard metadata db")
	})

	t.Run("refuses a namespace named twice", func(t *testing.T) {
		db, mapping, _ := seeded(t)
		err := Update([]*Namespace{mapping, db.Namespace("mapping")}, func([]*Batch) error { return nil })
		require.ErrorContains(t, err, "twice")
	})

	t.Run("refuses no namespace", func(t *testing.T) {
		err := Update(nil, func([]*Batch) error { return nil })
		require.Error(t, err)
	})
}

// TestNamespace_Update_CopiesValues pins that a batch does not keep the
// caller's buffer: bolt retains a Put value until the transaction commits,
// and the callback keeps running in between.
func TestNamespace_Update_CopiesValues(t *testing.T) {
	db := openTestDB(t, t.TempDir())
	ns := db.Namespace("mapping")

	err := ns.Update(func(b *Batch) error {
		buf := []byte{1}
		if err := b.Put([]byte("a"), buf); err != nil {
			return err
		}
		buf[0] = 2
		return b.Put([]byte("b"), buf)
	})
	require.NoError(t, err)

	a, err := ns.Get([]byte("a"))
	require.NoError(t, err)
	assert.Equal(t, []byte{1}, a)
	b, err := ns.Get([]byte("b"))
	require.NoError(t, err)
	assert.Equal(t, []byte{2}, b)
}

func TestNamespace_ForEach(t *testing.T) {
	db := openTestDB(t, t.TempDir())
	ns := db.Namespace("mapping")

	// a namespace never written iterates nothing
	calls := 0
	err := ns.ForEach(func(key, value []byte) error {
		calls++
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, 0, calls)

	require.NoError(t, ns.Put([]byte("b"), []byte{2}))
	require.NoError(t, ns.Put([]byte("a"), []byte{1}))
	require.NoError(t, db.Namespace("other").Put([]byte("z"), []byte{9}))

	// keys come in byte order, copies survive the call, other namespaces are not visited
	var keys []string
	var values [][]byte
	err = ns.ForEach(func(key, value []byte) error {
		keys = append(keys, string(key))
		values = append(values, value)
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, keys)
	assert.Equal(t, [][]byte{{1}, {2}}, values)

	// the callback's error stops the walk and is returned
	boom := errors.New("boom")
	calls = 0
	err = ns.ForEach(func(key, value []byte) error {
		calls++
		return boom
	})
	require.ErrorIs(t, err, boom)
	assert.Equal(t, 1, calls)
}
