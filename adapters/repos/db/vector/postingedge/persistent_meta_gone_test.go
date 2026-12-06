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
	"testing"

	"github.com/stretchr/testify/require"
)

// An index whose meta is gone, with everything else of it there and nothing
// kept aside to build it from: it does not open, and nothing of it is
// removed. Without a meta the index takes what there is for a base whose build
// did not end, and removes it (discardBase): the build keeps its vectors aside
// until the base is the index, so a base with no meta and nothing aside is not
// one of those. The meta is never without its name once it had it, since it
// is given it by a rename; the first one of an index is not synced before
// what was kept aside is dropped, and a machine that goes down then may keep
// neither.
//
// RED, pinned (6 December): the index opens empty, its directory and its
// buckets removed, and says nothing. Not fixed: telling this from an index
// whose drop did not end, which leaves the same on disk and must open as a new
// one, needs a mark the drop does not leave yet. Escalated to the user in
// bench-report.md of feat/posting-edge-index, «La durabilidad del meta».
func TestPersistentOpenWithItsMetaGoneRemovesNothing(t *testing.T) {
	t.Parallel()
	const k = 10
	const total = persistentBase + 260
	tests := []struct {
		name string
		// fixture makes the index, grown past its base.
		fixture func(t *testing.T) *persistentFixture
		// next tells that the meta is left whole under the name it is written
		// to before it is given its own.
		next bool
	}{
		{name: "in rows", fixture: func(t *testing.T) *persistentFixture { return newPersistentFixture(t, total) }},
		{name: "in memory", fixture: func(t *testing.T) *persistentFixture { return edgeLogFixture(t, total, nil) }},
		{
			name:    "in rows, the meta under the name it is written to",
			fixture: func(t *testing.T) *persistentFixture { return newPersistentFixture(t, total) },
			next:    true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := tt.fixture(t)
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

			c, _, err := f.openedOrRefused(t, root)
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
			c, _, err = f.openedOrRefused(t, root)
			require.NoError(t, err, "the index, given its meta back")
			c.covered(t, "given its meta back")
			gotIDs, gotDists := c.answersWithDists(t, k)
			require.Equal(t, ids, gotIDs, "given its meta back: the answers")
			require.Equal(t, dists, gotDists, "given its meta back: the distances of the answers")
		})
	}
}
