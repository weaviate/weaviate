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
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/schema"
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

// openAgain opens the index of a fixture that is closed, with its config
// changed, and closes it if it opens: the error of the open.
func (f *persistentFixture) openAgain(t *testing.T, change func(cfg *PersistentConfig)) error {
	t.Helper()
	ctx := context.Background()
	cfg := f.cfg
	if change != nil {
		change(&cfg)
	}
	noop := cyclemanager.NewCallbackGroupNoop()
	store, err := lsmkv.New(filepath.Join(f.root, "lsm"), f.root, testLogger(), nil, nil, noop, noop, noop)
	require.NoError(t, err)
	index, err := Open(cfg, f.uc, store)
	if err == nil {
		require.NoError(t, index.Shutdown(ctx))
	}
	require.NoError(t, store.Shutdown(ctx))
	return err
}

// The schema lets the name of a vector be longer than the files of an index
// of this type can be named by: HNSW has room for all of it, and neither
// HFresh nor this index has. With such an id the index does not open, says
// which name does not fit, and creates nothing: not some of its directories
// and buckets and not others.
func TestPersistentRefusesAnIDItsFilesCannotBeNamedBy(t *testing.T) {
	t.Parallel()
	f := newPersistentFixture(t, persistentBase)
	f.close(t)

	// The longest id whose names all fit.
	own := longestIndexID(t)
	fits := func(id string) bool {
		for _, name := range helpers.PostingEdgeNames(id) {
			if len(name) > fileNameLimit {
				return false
			}
		}
		return true
	}
	require.True(t, fits(own), "an id another index type takes")
	for fits(own + "x") {
		own += "x"
		require.Less(t, len(own), 1000, "no limit")
	}
	tests := []struct {
		name string
		id   string
		fits bool
	}{
		{name: "the longest another index type takes", id: longestIndexID(t), fits: true},
		{name: "the longest its own names fit with", id: own, fits: true},
		{name: "one character more", id: own + "x"},
		{
			name: "the longest name the schema lets a vector have",
			id:   helpers.VectorsBucketLSM + "_" + strings.Repeat("n", schema.TargetVectorNameMaxLength),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := filesUnder(t, f.root)
			err := f.openAgain(t, func(cfg *PersistentConfig) { cfg.ID = tt.id })
			if tt.fits {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "is too long")
			require.ErrorContains(t, err, "a file system takes 255")
			require.Equal(t, before, filesUnder(t, f.root), "nothing is created")
		})
	}
}

// filesUnder lists what there is under root, by its path from it.
func filesUnder(t *testing.T, root string) []string {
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

// An index written when the graph over its centroids had another id has the
// commit log of that graph, and the bucket of its codes, under names this
// version does not look for: opened, its graph would have no centroid and
// every search would come back empty. It does not open, and says why.
func TestPersistentDoesNotOpenNextToAGraphOfAnotherID(t *testing.T) {
	t.Parallel()
	const total, k = persistentBase + 150, 10
	f := newPersistentFixture(t, total)
	f.add(t, 0, total)
	require.Greater(t, f.recall(t, total, k, nil), 0.9)
	graphDir := filepath.Join(f.index.g.dir, diskGraphDir)
	f.close(t)

	own := helpers.HNSWCommitLogDirNameForID(helpers.PostingEdgeCentroidsID(f.cfg.ID))
	other := helpers.HNSWCommitLogDirNameForID("vectors_postingedge_centroids_" + f.cfg.ID)
	require.NoError(t, os.Rename(filepath.Join(graphDir, own), filepath.Join(graphDir, other)))
	err := f.openAgain(t, nil)
	require.ErrorContains(t, err, "the commit log of a graph of another id")
	require.ErrorContains(t, err, other)

	// Its own log back, it opens as it was.
	require.NoError(t, os.Rename(filepath.Join(graphDir, other), filepath.Join(graphDir, own)))
	f.open(t)
	require.Greater(t, f.recall(t, total, k, nil), 0.9)
}
