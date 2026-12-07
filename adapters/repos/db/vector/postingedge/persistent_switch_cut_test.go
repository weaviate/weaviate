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
	"time"

	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// edgeLogPaths returns the files of the log of the lists and of its
// checkpoints under a root, with their paths.
func edgeLogPaths(t *testing.T, root string) []string {
	t.Helper()
	var paths []string
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), "edges-") {
			paths = append(paths, path)
		}
		return nil
	}))
	return paths
}

// A switch to rows that is cut after its turn and before the files of the log
// of the lists are gone: the meta on disk says the index is in rows, and the
// log and its checkpoint are still there. Opened again, the index is in rows
// with the lists the switch dumped: it applies nothing of the log or of the
// checkpoint that were left, whatever they hold, and it removes them. An
// index in rows never looks at the files of a log otherwise, so that what
// such a cut left stayed for good.
func TestPersistentSwitchCutBeforeItsLogIsRemoved(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const k = 10
	// The last vectors are kept for the index that opens again.
	const spare = 40
	const total = persistentBase + 300 + spare
	image := t.TempDir()
	var f *persistentFixture
	var armed atomic.Bool
	var once sync.Once
	var imageErr error
	f = edgeLogFixture(t, total, func(cfg *PersistentConfig) {
		cfg.edgeLogCrash = func(point string, _ int) {
			if point == "forget listed" && armed.Load() {
				// What a process that dies here leaves: the meta of the index in
				// rows, written, and every file of the log.
				once.Do(func() { imageErr = os.CopyFS(image, os.DirFS(f.root)) })
			}
		}
	})
	f.add(t, 0, persistentBase+200)
	edgeLogChurn(t, f, persistentBase+200, persistentBase+260, 5)
	require.NoError(t, f.index.checkpointNow(ctx))
	// The log and the checkpoint of the index as it is now, which will be an
	// older index than the one that switches.
	older := map[string][]byte{}
	for _, path := range edgeLogPaths(t, f.root) {
		content, err := os.ReadFile(path)
		require.NoError(t, err)
		older[filepath.Base(path)] = content
	}
	require.NotEmpty(t, older, "the index has a log and a checkpoint")
	f.add(t, persistentBase+260, total-spare)
	require.NoError(t, f.index.Flush())
	f.covered(t, "grown")
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, k)

	armed.Store(true)
	_, err := f.index.SwitchToRows(ctx)
	require.NoError(t, err, "the switch")
	armed.Store(false)
	require.NoError(t, imageErr, "the copy of the index at the cut")
	require.False(t, f.isMem(t), "the index is in rows")
	require.Empty(t, f.edgeLogFiles(t), "files of the log left behind by the switch")

	left := edgeLogPaths(t, image)
	var logs, checkpoints int
	for _, path := range left {
		switch filepath.Ext(path) {
		case ".log":
			logs++
		case ".ckpt":
			checkpoints++
		}
	}
	require.Positive(t, logs, "the cut leaves the log")
	require.Positive(t, checkpoints, "the cut leaves the checkpoint")

	tests := []struct {
		name string
		// change is what becomes of the files the cut left, given their paths
		// in the copy that is opened.
		change func(t *testing.T, paths []string)
	}{
		{name: "the log and its checkpoint, as the cut left them", change: func(*testing.T, []string) {}},
		{
			name: "the checkpoint alone",
			change: func(t *testing.T, paths []string) {
				for _, path := range paths {
					if filepath.Ext(path) == ".log" {
						require.NoError(t, os.Remove(path))
					}
				}
			},
		},
		{
			name: "the log alone",
			change: func(t *testing.T, paths []string) {
				for _, path := range paths {
					if filepath.Ext(path) == ".ckpt" {
						require.NoError(t, os.Remove(path))
					}
				}
			},
		},
		{
			name: "files that are no log",
			change: func(t *testing.T, paths []string) {
				for _, path := range paths {
					require.NoError(t, os.WriteFile(path, []byte("not a log of the lists"), 0o644))
				}
			},
		},
		{
			name: "the log and the checkpoint of an older index",
			change: func(t *testing.T, paths []string) {
				dir := filepath.Dir(paths[0])
				for _, path := range paths {
					require.NoError(t, os.Remove(path))
				}
				for name, content := range older {
					require.NoError(t, os.WriteFile(filepath.Join(dir, name), content, 0o644))
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			require.NoError(t, os.CopyFS(root, os.DirFS(image)))
			paths := edgeLogPaths(t, root)
			require.Len(t, paths, len(left))
			tt.change(t, paths)
			require.NotEmpty(t, edgeLogPaths(t, root), "files of a log are left for the index that opens")

			c := &persistentFixture{
				root: root, cfg: f.cfg, uc: f.uc, vectors: f.vectors, normalized: f.normalized, queries: f.queries,
				provider: f.provider,
			}
			c.cfg.RootPath, c.cfg.edgeLogCrash = root, nil
			c.open(t)
			t.Cleanup(func() {
				if c.index != nil {
					c.close(t)
				}
			})

			same := func(c *persistentFixture, at string) {
				t.Helper()
				require.False(t, c.isMem(t), "%s: the index is in rows", at)
				c.covered(t, at)
				again := c.healView(t)
				require.Equal(t, view.posting, again.posting, "%s: the postings", at)
				require.Equal(t, view.edges, again.edges, "%s: the lists", at)
				require.Equal(t, view.dists, again.dists, "%s: the distances", at)
				gotIDs, gotDists := c.answersWithDists(t, k)
				require.Equal(t, ids, gotIDs, "%s: the answers", at)
				require.Equal(t, dists, gotDists, "%s: the distances of the answers", at)
				require.Empty(t, c.edgeLogFiles(t), "%s: files of the log left behind", at)
			}
			same(c, "opened again")
			// Killed again right after the open that removed them.
			same(c.crashed(t), "opened again, and killed right after")

			// And it goes on as an index in rows does.
			c.add(t, total-spare, total)
			require.NoError(t, c.index.Flush())
			c.covered(t, "grown in rows")
			c.restart(t)
			require.False(t, c.isMem(t), "restarted: the index is in rows")
			c.covered(t, "restarted")
			require.Empty(t, c.edgeLogFiles(t), "restarted: files of the log left behind")
		})
	}
}

// The switch to rows removes the files of the log of the lists once its turn
// is over, with the index released: a search that starts while they are being
// removed returns, where it waited for the removal of a gigabyte of files at
// 10M when the turn did it with the index held for writing (bench-report.md
// of feat/posting-edge-index, "El giro del cambio a filas sujeta el índice
// más tiempo con el registro").
func TestPersistentSwitchRemovesItsLogWithTheIndexReleased(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 300
	var f *persistentFixture
	var armed atomic.Bool
	var once sync.Once
	searched := make(chan error, 1)
	returned := false
	f = edgeLogFixture(t, total, func(cfg *PersistentConfig) {
		cfg.edgeLogCrash = func(point string, _ int) {
			if point != "forget listed" || !armed.Load() {
				return
			}
			// The files are listed and none is removed yet: a search starts
			// here, and the removal waits for it for a while.
			once.Do(func() {
				enterrors.GoWrapper(func() {
					_, _, err := f.index.SearchByVector(ctx, f.queries[0], 10, nil)
					searched <- err
				}, f.index.logger)
				select {
				case err := <-searched:
					returned = true
					searched <- err
				case <-time.After(5 * time.Second):
				}
			})
		}
	})
	f.add(t, 0, persistentBase+200)
	edgeLogChurn(t, f, persistentBase+200, total, 5)
	require.NoError(t, f.index.checkpointNow(ctx))
	require.NotEmpty(t, f.edgeLogFiles(t), "the index has a log and a checkpoint")

	armed.Store(true)
	stats, err := f.index.SwitchToRows(ctx)
	require.NoError(t, err, "the switch")
	armed.Store(false)
	require.NoError(t, <-searched, "the search next to the removal")
	require.True(t, returned, "a search that started while the switch removed the files of its log waited for it")
	require.False(t, f.isMem(t), "the index is in rows")
	require.Empty(t, f.edgeLogFiles(t), "files of the log left behind by the switch")
	f.covered(t, "switched")
	require.Less(t, stats.Turn, 5*time.Second, "the turn does not hold the index while the files are removed")
}
