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
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
)

// fileNameLimit is what file systems allow a name.
const fileNameLimit = 255

// longestIndexID is the longest id of an index whose every file the other
// index types can name: the one with which the commit log of the centroids
// of HFresh, the longest name any of them has, is at the limit. It is the
// limit the manifest of the vectors of a shard puts to an id it generates
// (vectormanifest.validateID).
func longestIndexID(t *testing.T) string {
	t.Helper()
	id := helpers.VectorsBucketLSM + "_" + strings.Repeat("x", 100) + "-"
	for len(helpers.HNSWCommitLogDirNameForID(helpers.CentroidsID(id+"x"))) <= fileNameLimit {
		id += "x"
	}
	require.Len(t, helpers.HNSWCommitLogDirNameForID(helpers.CentroidsID(id)), fileNameLimit)
	return id
}

// An index with the longest id the other index types can have builds its
// base, takes vectors past it, closes and opens again, and finds what it
// held: no file or bucket of it has a name longer than a file system takes.
func TestPersistentWithTheLongestIDAnIndexCanHave(t *testing.T) {
	t.Parallel()
	id := longestIndexID(t)
	for _, mode := range cacheModes {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			const total, k = persistentBase + 150, 10
			f := newPersistentFixtureMode(t, total, mode, func(cfg *PersistentConfig) { cfg.ID = id })
			f.add(t, 0, total)
			require.Zero(t, f.keptAside(t), "the base is built")
			before := f.recall(t, total, k, nil)
			require.Greater(t, before, 0.9)
			require.NoError(t, f.index.Flush())
			f.restart(t)
			require.InDelta(t, before, f.recall(t, total, k, nil), 0.02, "after it opens again")

			names := 0
			require.NoError(t, filepath.WalkDir(f.root, func(path string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if path != f.root {
					names++
					require.LessOrEqual(t, len(d.Name()), fileNameLimit, path)
				}
				return nil
			}))
			require.NotZero(t, names)
		})
	}
}
