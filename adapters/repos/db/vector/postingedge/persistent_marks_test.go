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

package postingedge

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/diskio"
)

// The marks of an index (persistent_marks.go): what tells a base whose build
// did not end and an index whose drop did not end from an index that has lost
// its meta.

// indexDir is the directory of the index of a fixture under a root.
func (f *persistentFixture) indexDir(root string) string {
	return filepath.Join(root, helpers.PostingEdgeDirName(f.cfg.ID))
}

// bucketDirs lists the directories under a root of the buckets of the index
// of a fixture that are there.
func (f *persistentFixture) bucketDirs(t *testing.T, root string) []string {
	t.Helper()
	var there []string
	for _, name := range helpers.PostingEdgeBucketNames(f.cfg.ID) {
		path := filepath.Join(root, "lsm", name)
		if _, err := os.Stat(path); err == nil {
			there = append(there, path)
		} else {
			require.True(t, os.IsNotExist(err), "%s: %v", path, err)
		}
	}
	return there
}

// everythingUnder lists every file and directory under a root, by its path
// from it.
func everythingUnder(t *testing.T, root string) []string {
	t.Helper()
	var paths []string
	require.NoError(t, filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		paths = append(paths, rel)
		return err
	}))
	return paths
}

// rootCopy copies what there is under a root to a new one.
func rootCopy(t *testing.T, root string) string {
	t.Helper()
	to := t.TempDir()
	require.NoError(t, os.CopyFS(to, os.DirFS(root)))
	return to
}

// isNew checks that the index of a fixture is one with nothing in it: no
// base, nothing kept aside, none of the docs of the fixture, and nothing on
// disk of a base.
func (f *persistentFixture) isNew(t *testing.T, at string) {
	t.Helper()
	f.index.mu.RLock()
	g, staged := f.index.g, len(f.index.staged)
	f.index.mu.RUnlock()
	require.Nil(t, g, "%s: a base", at)
	require.Zero(t, staged, "%s: vectors kept aside", at)
	for id := range uint64(len(f.vectors)) {
		require.False(t, f.index.ContainsDoc(id), "%s: doc %d", at, id)
	}
	left, err := f.index.leftOfABase()
	require.NoError(t, err, at)
	require.Empty(t, left, "%s: left on disk of a base", at)
	for _, mark := range []string{buildMarkFile, dropMarkFile} {
		_, err := os.Stat(filepath.Join(f.index.dir, mark))
		require.True(t, os.IsNotExist(err), "%s: the mark %s: %v", at, mark, err)
	}
}

// The build of the first base leaves its mark, on disk, before it writes
// anything of the base, and takes it away once the meta has reached the disk,
// with the vectors it was built from still kept aside. What a process, or a
// machine, that dies in between leaves opens as the index it was to be:
//
//   - with the meta and the mark, the base is the index;
//   - with the mark and no meta, the base is removed and built again from the
//     vectors kept aside;
//   - with neither, and what was written of the base there, it does not
//     open, and nothing of it is touched.
func TestPersistentBuildOfTheBaseUnderItsMark(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total, k = persistentBase + 40, 10
	steps := newBaseSteps()
	var (
		mu sync.Mutex
		// synced has, in their order, what was handed to the disk.
		synced []string
		// atMark is what the directory of the index held when the mark of
		// the build was handed to the disk, and atMeta and bucketsAtMeta
		// what it and the store held when the meta was.
		atMark, atMeta, bucketsAtMeta []string
		// died is a copy of everything as the sync of the meta found it.
		died   string
		fx     *persistentFixture
		armed  atomic.Bool
		hookOK = true
	)
	armed.Store(true)
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.baseHook = steps.hook
		cfg.fsync = func(path string) error {
			if !armed.Load() {
				return diskio.Fsync(path)
			}
			mu.Lock()
			defer mu.Unlock()
			f := fx
			names := func(dir string) []string {
				entries, err := os.ReadDir(dir)
				hookOK = hookOK && err == nil
				var out []string
				for _, entry := range entries {
					out = append(out, entry.Name())
				}
				return out
			}
			synced = append(synced, filepath.Base(path))
			switch filepath.Base(path) {
			case buildMarkFile:
				atMark = names(filepath.Dir(path))
			case diskMetaFile:
				atMeta = names(filepath.Dir(path))
				for _, name := range helpers.PostingEdgeBucketNames(f.cfg.ID) {
					if _, err := os.Stat(filepath.Join(f.root, "lsm", name)); err == nil {
						bucketsAtMeta = append(bucketsAtMeta, name)
					}
				}
				to, err := os.MkdirTemp(filepath.Dir(f.root), "died")
				hookOK = hookOK && err == nil && os.CopyFS(to, os.DirFS(f.root)) == nil
				died = to
			}
			return diskio.Fsync(path)
		}
	})
	mu.Lock()
	fx = f
	mu.Unlock()

	// The vectors go in as a shard gives them, so that the base is built in
	// the background (the fixture's add builds it in line).
	for start := 0; start < total; start += 50 {
		end := min(start+50, total)
		require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(end-start, uint64(start)), f.vectors[start:end]))
	}
	// What is kept aside reaches its segments before the base is written: a
	// copy of the files has every vector, as the disk of a machine that went
	// down later would.
	steps.at(t, "the vectors of the base are read")
	require.NoError(t, f.index.Flush())
	steps.stopping.Store(false)
	steps.proceed <- struct{}{}
	require.NoError(t, f.index.settleBase(ctx))
	armed.Store(false)
	f.expect(t, "built", total, func(uint64) bool { return true })
	ids, dists := f.answersWithDists(t, k)

	mu.Lock()
	require.True(t, hookOK, "what the hook read and copied")
	dirName := filepath.Base(f.index.dir)
	markAt, metaAt := slices.Index(synced, buildMarkFile), slices.Index(synced, diskMetaFile)
	require.GreaterOrEqual(t, markAt, 0, "the mark of the build was handed to the disk: %v", synced)
	require.Greater(t, metaAt, markAt, "the meta was handed to the disk after the mark: %v", synced)
	require.Equal(t, dirName, synced[markAt+1], "the directory that names the mark, after it: %v", synced)
	require.Equal(t, dirName, synced[metaAt+1], "the directory that names the meta, after it: %v", synced)
	require.Equal(t, []string{buildMarkFile}, atMark, "the mark is on disk before anything of the base is written")
	require.Contains(t, atMeta, buildMarkFile, "the mark is there until the meta is on disk")
	require.Contains(t, atMeta, diskMetaFile)
	require.Contains(t, bucketsAtMeta, f.index.stagingName(),
		"the vectors the base was built from are kept aside until the meta is on disk")
	root := died
	mu.Unlock()
	_, err := os.Stat(filepath.Join(f.index.dir, buildMarkFile))
	require.True(t, os.IsNotExist(err), "the mark of the build is taken away: %v", err)

	t.Run("with the meta and the mark, the base is the index", func(t *testing.T) {
		c, _, err := f.openedOrRefused(t, rootCopy(t, root))
		require.NoError(t, err)
		require.NoError(t, c.index.settleBase(ctx))
		c.expect(t, "opened", total, func(uint64) bool { return true })
		gotIDs, gotDists := c.answersWithDists(t, k)
		require.Equal(t, ids, gotIDs, "the answers")
		require.Equal(t, dists, gotDists, "the distances of the answers")
		_, err = os.Stat(filepath.Join(c.index.dir, buildMarkFile))
		require.True(t, os.IsNotExist(err), "the mark of the build is taken away: %v", err)
	})

	t.Run("with the mark and no meta, the base is built again", func(t *testing.T) {
		at := rootCopy(t, root)
		require.NoError(t, os.Remove(filepath.Join(f.indexDir(at), diskMetaFile)))
		require.NotEmpty(t, f.bucketDirs(t, at))
		c, _, err := f.openedOrRefused(t, at)
		require.NoError(t, err)
		require.NoError(t, c.index.settleBase(ctx))
		c.expect(t, "built again", total, func(uint64) bool { return true })
		_, err = os.Stat(filepath.Join(c.index.dir, buildMarkFile))
		require.True(t, os.IsNotExist(err), "the mark of the build is taken away: %v", err)
	})

	// The mark is the last thing the removal of a base that was not built
	// takes away: one that fails halfway is gone on with by the next open.
	t.Run("with the mark and no meta, a removal that fails leaves the mark", func(t *testing.T) {
		at := rootCopy(t, root)
		require.NoError(t, os.Remove(filepath.Join(f.indexDir(at), diskMetaFile)))
		// What the removal cannot remove: a file in a directory of a bucket
		// that cannot be written to.
		bucket := filepath.Join(at, "lsm", helpers.PostingEdgeBucketName(helpers.PostingEdgeBucketPostings, f.cfg.ID))
		locked := filepath.Join(bucket, "locked")
		require.NoError(t, os.MkdirAll(locked, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(locked, "file"), []byte{1}, 0o644))
		require.NoError(t, os.Chmod(locked, 0o555))
		unlock := func() { _ = os.Chmod(locked, 0o755) }
		t.Cleanup(unlock)
		_, _, err := f.openedOrRefused(t, at)
		unlock()
		if err == nil {
			t.Skip("whoever runs the tests removes a file from a directory that cannot be written to")
		}
		require.ErrorContains(t, err, "remove the bucket")
		_, err = os.Stat(filepath.Join(f.indexDir(at), buildMarkFile))
		require.NoError(t, err, "the mark of the build is still there")
		c, _, err := f.openedOrRefused(t, at)
		require.NoError(t, err)
		require.NoError(t, c.index.settleBase(ctx))
		c.expect(t, "built again", total, func(uint64) bool { return true })
	})

	t.Run("with neither, it does not open", func(t *testing.T) {
		at := rootCopy(t, root)
		require.NoError(t, os.Remove(filepath.Join(f.indexDir(at), diskMetaFile)))
		require.NoError(t, os.Remove(filepath.Join(f.indexDir(at), buildMarkFile)))
		before, sums := everythingUnder(t, at), filesOf(t, at)
		_, _, err := f.openedOrRefused(t, at)
		require.ErrorContains(t, err, "has no meta")
		require.ErrorContains(t, err, "neither being built nor being dropped")
		require.Equal(t, before, everythingUnder(t, at), "nothing is removed or created")
		require.Equal(t, sums, filesOf(t, at), "nothing is changed")
	})
}

// An index that has no meta and no mark, and of which anything is left on
// disk, does not open, whatever it is that is left: its buckets with its
// directory gone, its directory with its buckets gone, or one file. The error
// names the meta and what is left, and nothing is removed, changed or created:
// not the directory of the index either.
func TestPersistentRefusesWhatIsLeftOfAnIndexWithoutItsMeta(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 150
	f := newPersistentFixture(t, total)
	f.add(t, 0, total)
	require.NoError(t, f.index.Flush())
	f.covered(t, "grown")
	f.close(t)

	tests := []struct {
		name string
		// leave makes, of a copy of the index, what is left of it.
		leave func(t *testing.T, root string)
		// names is something the error names.
		names string
	}{
		{
			name:  "its buckets, with its directory gone",
			leave: func(t *testing.T, root string) { require.NoError(t, os.RemoveAll(f.indexDir(root))) },
			names: filepath.Join("lsm", helpers.PostingEdgeBucketName(helpers.PostingEdgeBucketPostings, f.cfg.ID)),
		},
		{
			name: "its directory without the meta, with its buckets gone",
			leave: func(t *testing.T, root string) {
				require.NoError(t, os.Remove(filepath.Join(f.indexDir(root), diskMetaFile)))
				for _, dir := range f.bucketDirs(t, root) {
					require.NoError(t, os.RemoveAll(dir))
				}
			},
			names: helpers.PostingEdgeDirName(f.cfg.ID),
		},
		{
			name: "one file in its directory",
			leave: func(t *testing.T, root string) {
				for _, dir := range f.bucketDirs(t, root) {
					require.NoError(t, os.RemoveAll(dir))
				}
				require.NoError(t, os.RemoveAll(f.indexDir(root)))
				require.NoError(t, os.MkdirAll(f.indexDir(root), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(f.indexDir(root), "vectors.bin"), []byte{1}, 0o644))
			},
			names: "vectors.bin",
		},
		{
			name: "one bucket",
			leave: func(t *testing.T, root string) {
				dirs := f.bucketDirs(t, root)
				for _, dir := range dirs[1:] {
					require.NoError(t, os.RemoveAll(dir))
				}
				require.NoError(t, os.RemoveAll(f.indexDir(root)))
			},
			names: "lsm",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			root := rootCopy(t, f.root)
			tt.leave(t, root)
			before, sums := everythingUnder(t, root), filesOf(t, root)
			_, _, err := f.openedOrRefused(t, root)
			require.ErrorContains(t, err, "has no meta")
			require.ErrorContains(t, err, filepath.Join(f.indexDir(root), diskMetaFile), "the error names the meta")
			require.ErrorContains(t, err, tt.names, "the error names what is left")
			require.Equal(t, before, everythingUnder(t, root), "nothing is removed or created")
			require.Equal(t, sums, filesOf(t, root), "nothing is changed")
		})
	}

	// With nothing left of it, it is an index that starts.
	t.Run("nothing", func(t *testing.T) {
		t.Parallel()
		root := rootCopy(t, f.root)
		for _, dir := range f.bucketDirs(t, root) {
			require.NoError(t, os.RemoveAll(dir))
		}
		require.NoError(t, os.RemoveAll(f.indexDir(root)))
		c, _, err := f.openedOrRefused(t, root)
		require.NoError(t, err)
		c.isNew(t, "opened")
	})
}

// A drop leaves its mark, on disk, before it removes anything, and the mark
// is the last thing it removes. An index whose drop did not end, whatever the
// drop had removed, opens as a new one, with the rest of the dropped one
// removed: not as the index it was, not as one that lost its meta, and not as
// one whose meta tells of buckets that are gone.
func TestPersistentDropThatDidNotEnd(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total, k = persistentBase + 150, 10
	var (
		mu sync.Mutex
		// marked is a copy of everything as the sync of the mark of the drop
		// found it, and atMark what there was then.
		marked string
		atMark []string
		fx     *persistentFixture
		hookOK = true
	)
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.fsync = func(path string) error {
			mu.Lock()
			defer mu.Unlock()
			if f := fx; f != nil && filepath.Base(path) == dropMarkFile && marked == "" {
				to, err := os.MkdirTemp(filepath.Dir(f.root), "marked")
				hookOK = hookOK && err == nil && os.CopyFS(to, os.DirFS(f.root)) == nil
				marked = to
				hookOK = hookOK && filepath.WalkDir(f.root, func(path string, _ fs.DirEntry, err error) error {
					atMark = append(atMark, path)
					return err
				}) == nil
			}
			return diskio.Fsync(path)
		}
	})
	f.add(t, 0, total)
	require.NoError(t, f.index.Flush())
	f.covered(t, "grown")
	require.Greater(t, f.recall(t, total, k, nil), 0.9)
	// What a drop removes, as it is before one: the buckets of the index and
	// what its directory holds. The files inside a bucket are not compared:
	// the index is closed before it is dropped, which writes some of them
	// again.
	before := f.bucketDirs(t, f.root)
	require.NotEmpty(t, before)
	entries, err := os.ReadDir(f.indexDir(f.root))
	require.NoError(t, err)
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".tmp") {
			before = append(before, filepath.Join(f.indexDir(f.root), entry.Name()))
		}
	}
	require.Contains(t, before, filepath.Join(f.indexDir(f.root), diskMetaFile))
	mu.Lock()
	fx = f
	mu.Unlock()

	require.NoError(t, f.index.Drop(ctx))
	f.index = nil
	require.NoError(t, f.store.Shutdown(ctx))
	mu.Lock()
	require.True(t, hookOK, "what the hook read and copied")
	root := marked
	fx = nil
	for _, path := range before {
		require.Contains(t, atMark, path, "nothing is removed before the mark is on disk")
	}
	mu.Unlock()
	require.NotEmpty(t, root, "the mark of the drop was handed to the disk")
	_, err = os.Stat(f.indexDir(f.root))
	require.True(t, os.IsNotExist(err), "the directory of the index is removed: %v", err)
	require.Empty(t, f.bucketDirs(t, f.root), "the buckets of the index are removed")

	tests := []struct {
		name string
		// removed is what the drop had removed when it died.
		removed func(t *testing.T, root string)
	}{
		{name: "nothing", removed: func(*testing.T, string) {}},
		{
			name: "its buckets",
			removed: func(t *testing.T, root string) {
				for _, dir := range f.bucketDirs(t, root) {
					require.NoError(t, os.RemoveAll(dir))
				}
			},
		},
		{
			name: "some of its buckets",
			removed: func(t *testing.T, root string) {
				dirs := f.bucketDirs(t, root)
				for _, dir := range dirs[:len(dirs)/2] {
					require.NoError(t, os.RemoveAll(dir))
				}
			},
		},
		{
			name: "its buckets and its meta",
			removed: func(t *testing.T, root string) {
				for _, dir := range f.bucketDirs(t, root) {
					require.NoError(t, os.RemoveAll(dir))
				}
				require.NoError(t, os.Remove(filepath.Join(f.indexDir(root), diskMetaFile)))
			},
		},
		{
			name: "everything but the mark",
			removed: func(t *testing.T, root string) {
				for _, dir := range f.bucketDirs(t, root) {
					require.NoError(t, os.RemoveAll(dir))
				}
				entries, err := os.ReadDir(f.indexDir(root))
				require.NoError(t, err)
				for _, entry := range entries {
					if entry.Name() != dropMarkFile {
						require.NoError(t, os.RemoveAll(filepath.Join(f.indexDir(root), entry.Name())))
					}
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			at := rootCopy(t, root)
			_, err := os.Stat(filepath.Join(f.indexDir(at), dropMarkFile))
			require.NoError(t, err, "the mark of the drop")
			tt.removed(t, at)
			c, _, err := f.openedOrRefused(t, at)
			require.NoError(t, err)
			c.isNew(t, "opened after a drop that did not end")
			// And it is an index like any other from here on.
			c.add(t, 0, total)
			require.NoError(t, c.index.settleBase(ctx))
			c.expect(t, "filled again", total, func(uint64) bool { return true })
			c.restart(t)
			c.expect(t, "filled again and opened again", total, func(uint64) bool { return true })
		})
	}
}

// A drop that fails halfway, with some of the index removed and some not,
// leaves its mark: it is the last thing a drop removes. Whoever opens the
// index next ends the drop.
func TestPersistentDropThatFailsLeavesItsMark(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 150
	f := newPersistentFixture(t, total)
	f.add(t, 0, total)
	require.NoError(t, f.index.Flush())
	f.covered(t, "grown")

	// What a drop cannot remove, between the buckets and the directory of the
	// index in its order: a file in a directory that cannot be written to.
	locked := filepath.Join(f.index.buildDir, "locked")
	require.NoError(t, os.MkdirAll(locked, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(locked, "file"), []byte{1}, 0o644))
	require.NoError(t, os.Chmod(locked, 0o555))
	unlock := func() { _ = os.Chmod(locked, 0o755) }
	t.Cleanup(unlock)

	dir := f.index.dir
	err := f.index.Drop(ctx)
	f.index = nil
	require.NoError(t, f.store.Shutdown(ctx))
	unlock()
	if err == nil {
		t.Skip("whoever runs the tests removes a file from a directory that cannot be written to")
	}
	require.ErrorContains(t, err, "remove what a build left")
	_, err = os.Stat(filepath.Join(dir, dropMarkFile))
	require.NoError(t, err, "the mark of the drop is still there")
	_, err = os.Stat(filepath.Join(dir, diskMetaFile))
	require.NoError(t, err, "the drop failed before it got to the directory of the index")
	require.Empty(t, f.bucketDirs(t, f.root), "the drop failed after it removed the buckets")

	c, _, err := f.openedOrRefused(t, f.root)
	require.NoError(t, err)
	c.isNew(t, "opened after a drop that failed")
}
