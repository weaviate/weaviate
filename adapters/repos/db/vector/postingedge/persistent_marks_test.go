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
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/diskio"
)

// The mark of a drop and the sync of the first meta (persistent_marks.go):
// with the list a build of the base leaves (persistent_build.go), what tells
// a base whose build did not end and an index whose drop did not end from an
// index that has lost its meta.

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
	files, buckets, err := f.index.baseLeft()
	require.NoError(t, err, at)
	require.Empty(t, files, "%s: left on disk of a base, in the directory of the index", at)
	require.Empty(t, buckets, "%s: left on disk of a base, in the store", at)
	_, err = os.Stat(filepath.Join(f.index.dir, dropMarkFile))
	require.True(t, os.IsNotExist(err), "%s: the mark of the drop: %v", at, err)
	_, err = os.Stat(f.index.buildDir)
	require.True(t, os.IsNotExist(err), "%s: the directory of a build of the base: %v", at, err)
}

// The first meta of the index reaches the disk, its file and the directory
// that names it, after the base is written and before the list of its build
// goes and before the vectors it was built from are let go of: a machine that
// went down after either with the meta not on disk would be left with a base
// and no meta, which does not open. A base whose meta cannot be synced was
// not written: what it wrote is removed by its list, the vectors stay aside,
// and the next build writes it.
func TestPersistentBaseSyncsItsFirstMetaBeforeItLetsGoOfItsVectors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// fails is the sync that fails, from 1, and 0 for none.
		fails int
	}{
		{name: "the meta and its directory are synced"},
		{name: "the sync of the meta fails", fails: 1},
		{name: "the sync of its directory fails", fails: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const total, k = persistentBase + 40, 10
			var (
				mu sync.Mutex
				// synced has what was handed to the disk, in its order, and for
				// each: whether the list of the build was there, and whether the
				// bucket of the vectors kept aside was.
				synced        []string
				listed, aside []bool
				fx            *persistentFixture
				armed         atomic.Bool
			)
			armed.Store(true)
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
				cfg.fsync = func(path string) error {
					if !armed.Load() {
						return diskio.Fsync(path)
					}
					mu.Lock()
					defer mu.Unlock()
					f := fx
					synced = append(synced, filepath.Base(path))
					_, err := os.Stat(filepath.Join(f.index.buildDir, buildListFile))
					listed = append(listed, err == nil)
					_, err = os.Stat(filepath.Join(f.root, "lsm", f.index.stagingName()))
					aside = append(aside, err == nil)
					if len(synced) == tt.fails {
						return os.ErrInvalid
					}
					return diskio.Fsync(path)
				}
			})
			mu.Lock()
			fx = f
			mu.Unlock()

			add := func(from, to int) {
				t.Helper()
				for start := from; start < to; start += 50 {
					end := min(start+50, to)
					require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(end-start, uint64(start)), f.vectors[start:end]))
				}
			}
			// The vectors of the base and no more: its one build, in the
			// background or by whoever settles it, is the one that syncs.
			add(0, persistentBase)
			err := f.index.settleBase(ctx)
			armed.Store(false)
			mu.Lock()
			want := []string{diskMetaFile, filepath.Base(f.index.dir)}
			if tt.fails == 1 {
				want = want[:1]
			}
			require.GreaterOrEqual(t, len(synced), len(want), "what was synced: %v", synced)
			require.Equal(t, want, synced[:len(want)], "the meta, and then the directory that names it")
			for i := range want {
				require.True(t, listed[i], "the list of the build is there while %s is synced", synced[i])
				require.True(t, aside[i], "the vectors the base was built from are kept aside while %s is synced", synced[i])
			}
			mu.Unlock()

			if tt.fails == 0 {
				require.NoError(t, err)
				add(persistentBase, total)
				require.NoError(t, f.index.settleBase(ctx))
				f.expect(t, "built", total, func(uint64) bool { return true })
				return
			}
			// The base was not written: nothing of it is left, every vector
			// is still aside and found, and the index builds its base once
			// more vectors come.
			f.index.mu.RLock()
			g := f.index.g
			f.index.mu.RUnlock()
			require.Nil(t, g, "no base")
			files, buckets, left := f.index.baseLeft()
			require.NoError(t, left)
			require.Empty(t, files, "left of the base in the directory of the index")
			require.Empty(t, buckets, "left of the base in the store")
			for id := range uint64(persistentBase) {
				require.True(t, f.index.ContainsDoc(id), "doc %d is still aside", id)
			}
			add(persistentBase, total)
			require.NoError(t, f.index.settleBase(ctx))
			f.expect(t, "built by the next build", total, func(uint64) bool { return true })
			require.Greater(t, f.recall(t, total, k, nil), 0.9)
		})
	}
}

// A build that died after it wrote the meta of its base and before the list
// of the build went may not have handed the meta to the disk. The index that
// opens from what it left has a meta, and is the index; but before it removes
// the list and lets go of the vectors the base was built from, it syncs the
// meta, its file and its directory: a machine that went down after those two
// with the meta not on disk would be left with a base and no meta, which does
// not open.
func TestPersistentOpenSyncsTheMetaOfABuildThatDiedWithItsList(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 40
	var (
		mu sync.Mutex
		// died is a copy of everything as the sync of the meta by the build
		// found it: the meta written, the list of the build still there.
		died string
		// synced, listed and aside are of the index that opens from the copy:
		// what it handed to the disk, in its order, and for each whether the
		// list of the build and the bucket of the vectors kept aside were
		// there.
		synced        []string
		listed, aside []bool
		fx, opened    *persistentFixture
		hookOK        = true
	)
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.fsync = func(path string) error {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case opened != nil:
				synced = append(synced, filepath.Base(path))
				_, err := os.Stat(filepath.Join(opened.root, helpers.PostingEdgeBuildDirName(opened.cfg.ID), buildListFile))
				listed = append(listed, err == nil)
				_, err = os.Stat(filepath.Join(opened.root, "lsm",
					helpers.PostingEdgeBucketName(helpers.PostingEdgeBucketStaging, opened.cfg.ID)))
				aside = append(aside, err == nil)
			case fx != nil && died == "" && filepath.Base(path) == diskMetaFile:
				to, err := os.MkdirTemp(filepath.Dir(fx.root), "died")
				hookOK = hookOK && err == nil && os.CopyFS(to, os.DirFS(fx.root)) == nil
				died = to
			}
			return diskio.Fsync(path)
		}
	})
	mu.Lock()
	fx = f
	mu.Unlock()
	// What is kept aside reaches its segments before the base is written: the
	// copy has every vector.
	for start := 0; start < persistentBase-1; start += 50 {
		end := min(start+50, persistentBase-1)
		require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(end-start, uint64(start)), f.vectors[start:end]))
	}
	require.NoError(t, f.index.Flush())
	require.NoError(t, f.index.AddBatch(ctx, []uint64{persistentBase - 1}, f.vectors[persistentBase-1:persistentBase]))
	require.NoError(t, f.index.Flush())
	require.NoError(t, f.index.settleBase(ctx))
	mu.Lock()
	require.True(t, hookOK, "what the hook copied")
	root := died
	fx = nil
	mu.Unlock()
	require.NotEmpty(t, root, "the build synced its meta")
	_, err := os.Stat(filepath.Join(root, helpers.PostingEdgeBuildDirName(f.cfg.ID), buildListFile))
	require.NoError(t, err, "the list of the build is in what the build left")

	c := &persistentFixture{
		root: root, cfg: f.cfg, uc: f.uc, vectors: f.vectors, normalized: f.normalized, queries: f.queries,
		provider: f.provider,
	}
	c.cfg.RootPath = root
	mu.Lock()
	opened = c
	mu.Unlock()
	c.open(t)
	t.Cleanup(func() {
		if c.index != nil {
			c.close(t)
		}
	})
	mu.Lock()
	want := []string{diskMetaFile, filepath.Base(c.index.dir)}
	require.GreaterOrEqual(t, len(synced), len(want), "what the open synced: %v", synced)
	require.Equal(t, want, synced[:len(want)], "the meta, and then the directory that names it")
	for i := range want {
		require.True(t, listed[i], "the list of the build is there while %s is synced", synced[i])
		require.True(t, aside[i], "the vectors the base was built from are kept aside while %s is synced", synced[i])
	}
	opened = nil
	mu.Unlock()
	_, err = os.Stat(c.index.buildDir)
	require.True(t, os.IsNotExist(err), "the directory of the build is removed once the meta is synced: %v", err)
	require.NoError(t, c.index.settleBase(ctx))
	c.expect(t, "opened", persistentBase, func(uint64) bool { return true })
}

// An index that has no meta and no list of a build, and of which anything is
// left on disk, does not open, whatever it is that is left: its buckets with
// its directory gone, its directory with its buckets gone, or one file. The
// error names the meta and what is left, and nothing is removed, changed or
// created: not the directory of the index either.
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
			_, err := f.openedOrRefused(t, root)
			require.ErrorContains(t, err, "has no "+diskMetaFile, "the error names the meta")
			require.ErrorContains(t, err, "nothing is removed")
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
		c, err := f.openedOrRefused(t, root)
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
	// A base and fifty inserts past it: what a drop removes is the same for
	// any index that grew past its base, and with the race detector and the
	// coverage of the CI the inserts were most of what the test cost.
	const total, k = persistentBase + 50, 10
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
			c, err := f.openedOrRefused(t, at)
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
	require.ErrorContains(t, err, "remove the directory of a build of the base")
	_, err = os.Stat(filepath.Join(dir, dropMarkFile))
	require.NoError(t, err, "the mark of the drop is still there")
	_, err = os.Stat(filepath.Join(dir, diskMetaFile))
	require.NoError(t, err, "the drop failed before it got to the directory of the index")
	require.Empty(t, f.bucketDirs(t, f.root), "the drop failed after it removed the buckets")

	c, err := f.openedOrRefused(t, f.root)
	require.NoError(t, err)
	c.isNew(t, "opened after a drop that failed")
}
