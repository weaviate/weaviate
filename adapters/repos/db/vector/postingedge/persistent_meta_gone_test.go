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
	"context"
	"crypto/sha256"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

// openedOrRefused opens, as the fixture's index, the files under root, and
// returns the fixture of the index that opened, closed when the test ends, or
// the error of the one that did not.
func (f *persistentFixture) openedOrRefused(t *testing.T, root string) (*persistentFixture, error) {
	t.Helper()
	c := &persistentFixture{
		root: root, cfg: f.cfg, uc: f.uc, vectors: f.vectors, normalized: f.normalized, queries: f.queries,
		provider: f.provider,
	}
	c.cfg.RootPath = root
	c.flush = cyclemanager.NewCallbackGroup("flush", testLogger(), 1)
	c.compaction = cyclemanager.NewCallbackGroup("compaction", testLogger(), 1)
	store, err := lsmkv.New(filepath.Join(root, "lsm"), root, testLogger(), nil, nil, c.compaction,
		cyclemanager.NewCallbackGroupNoop(), c.flush)
	require.NoError(t, err)
	index, err := Open(c.cfg, c.uc, store)
	if err != nil {
		require.NoError(t, store.Shutdown(context.Background()))
		return nil, err
	}
	c.store, c.index = store, index
	t.Cleanup(func() {
		if c.index != nil {
			c.close(t)
		}
	})
	return c, nil
}

// filesOf returns the sum of every file under root, by its path from it.
func filesOf(t *testing.T, root string) map[string][sha256.Size]byte {
	t.Helper()
	sums := make(map[string][sha256.Size]byte)
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		sums[rel] = sha256.Sum256(content)
		return nil
	}))
	return sums
}

// nothingLost checks that no file there was before is gone or changed.
func nothingLost(t *testing.T, at string, before, after map[string][sha256.Size]byte) {
	t.Helper()
	for path, sum := range before {
		now, there := after[path]
		require.True(t, there, "%s: %s is gone", at, path)
		require.Equal(t, sum, now, "%s: %s was written over", at, path)
	}
}

// answersWithDists returns the answers of the fixture's queries with their
// distances.
func (f *persistentFixture) answersWithDists(t *testing.T, k int) ([][]uint64, [][]float32) {
	t.Helper()
	ctx := persistentCtx()
	ids, dists := make([][]uint64, len(f.queries)), make([][]float32, len(f.queries))
	for i, query := range f.queries {
		var err error
		ids[i], dists[i], err = f.index.SearchByVector(ctx, query, k, nil, nil)
		require.NoError(t, err, "query %d", i)
	}
	return ids, dists
}

// An index whose meta is gone, with everything else of it there and nothing
// kept aside to build it from: it does not open, and nothing of it is
// removed. The meta is never without its name once it had it, since it is
// given it by a rename; but someone or something may remove the file, and a
// machine that goes down may keep less than was written.
//
// Without a meta the index took what there was for a base whose build did not
// end, and removed it: it opened empty, its directory and its buckets gone,
// and said nothing. What tells the two apart now is the list a build of the
// base leaves of what it creates, before it creates any of it
// (persistent_build.go): what no list names is not touched.
func TestPersistentOpenWithItsMetaGoneRemovesNothing(t *testing.T) {
	t.Parallel()
	const k = 10
	const total = persistentBase + 260
	tests := []struct {
		name string
		// next tells that the meta is left whole under the name it is written
		// to before it is given its own.
		next bool
	}{
		{name: "the meta is not there"},
		{name: "the meta is under the name it is written to", next: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newPersistentFixture(t, total)
			f.add(t, 0, total)
			require.NoError(t, f.index.Flush())
			f.covered(t, "grown")
			ids, dists := f.answersWithDists(t, k)

			root := t.TempDir()
			require.NoError(t, os.CopyFS(root, os.DirFS(f.root)))
			var metas []string
			require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
				if err == nil && !entry.IsDir() && entry.Name() == diskMetaFile {
					metas = append(metas, path)
				}
				return err
			}))
			require.Len(t, metas, 1, "the meta of the index")
			meta := metas[0]
			whole, err := os.ReadFile(meta)
			require.NoError(t, err)
			require.NoError(t, os.Remove(meta))
			if tt.next {
				require.NoError(t, os.WriteFile(meta+".tmp", whole, 0o644))
			}
			left := filesOf(t, root)

			c, err := f.openedOrRefused(t, root)
			if err == nil {
				live := 0
				c.index.mu.RLock()
				if g := c.index.g; g != nil {
					live = g.meta.Live
				}
				c.index.mu.RUnlock()
				require.Failf(t, "the index opened", "with %d of its %d vectors, and of %d files %d are left", live, total,
					len(left), len(filesOf(t, root)))
			}
			require.ErrorContains(t, err, "meta", "the error names the meta")
			nothingLost(t, "the open that refused", left, filesOf(t, root))
			// Given its meta back, it is the index it was.
			require.NoError(t, os.WriteFile(meta, whole, 0o644))
			c, err = f.openedOrRefused(t, root)
			require.NoError(t, err, "the index, given its meta back")
			c.covered(t, "given its meta back")
			gotIDs, gotDists := c.answersWithDists(t, k)
			require.Equal(t, ids, gotIDs, "given its meta back: the answers")
			require.Equal(t, dists, gotDists, "given its meta back: the distances of the answers")
		})
	}
}
