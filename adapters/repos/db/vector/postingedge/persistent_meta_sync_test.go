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
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/diskio"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// The switch to rows syncs the meta of the index in rows, its file and then
// the directory that gives it its name, after its turn and before the files
// of the log of the lists go: a machine that goes down keeps of the two what
// was synced, and the files went with nothing synced. It syncs with the index
// released: a search that starts meanwhile returns. A meta that cannot be
// synced keeps the files of the log, which the index in rows removes when it
// opens again.
func TestPersistentSwitchSyncsItsMetaBeforeItsLogGoes(t *testing.T) {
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
			const k = 10
			const total = persistentBase + 300
			var f *persistentFixture
			var armed atomic.Bool
			var metaPath string
			// What was synced, in its order, and for each: whether the meta on
			// disk was the one of the index in rows, and how many files of the
			// log there were.
			var synced []string
			var rowsMeta []bool
			var logFiles []int
			var hookErr error
			searched := make(chan error, 1)
			returned := false
			f = edgeLogFixture(t, total, func(cfg *PersistentConfig) {
				cfg.fsync = func(path string) error {
					if !armed.Load() {
						return diskio.Fsync(path)
					}
					synced = append(synced, path)
					raw, err := os.ReadFile(metaPath)
					var meta growMeta
					if err == nil {
						err = json.Unmarshal(raw, &meta)
					}
					if err != nil && hookErr == nil {
						hookErr = err
					}
					rowsMeta = append(rowsMeta, err == nil && !meta.MemEdges)
					entries, _ := filepath.Glob(filepath.Join(filepath.Dir(metaPath), "edges-*"))
					logFiles = append(logFiles, len(entries))
					if len(synced) == 1 {
						// A search starts here, and the sync waits for it for a
						// while.
						enterrors.GoWrapper(func() {
							_, _, err := f.index.SearchByVector(ctx, f.queries[0], k, nil)
							searched <- err
						}, f.index.logger)
						select {
						case err := <-searched:
							returned = true
							searched <- err
						case <-time.After(5 * time.Second):
						}
					}
					if len(synced) == tt.fails {
						return errors.New("the disk does not sync")
					}
					return diskio.Fsync(path)
				}
			})
			f.add(t, 0, persistentBase+200)
			edgeLogChurn(t, f, persistentBase+200, total, 5)
			require.NoError(t, f.index.checkpointNow(ctx))
			require.NoError(t, f.index.Flush())
			logs := edgeLogPaths(t, f.root)
			require.NotEmpty(t, logs, "the index has a log and a checkpoint")
			metaPath = filepath.Join(filepath.Dir(logs[0]), diskMetaFile)
			ids, dists := f.answersWithDists(t, k)

			armed.Store(true)
			stats, err := f.index.SwitchToRows(ctx)
			require.NoError(t, err, "the switch")
			armed.Store(false)
			require.NoError(t, hookErr, "the meta on disk while it was synced")
			want := []string{metaPath, filepath.Dir(metaPath)}
			if tt.fails == 1 {
				want = want[:1]
			}
			require.Equal(t, want, synced, "the meta is synced, and then its directory")
			for i, path := range synced {
				require.True(t, rowsMeta[i], "%s is synced with the meta of the index in rows written", path)
				require.Positive(t, logFiles[i], "the files of the log are there while %s is synced", path)
			}
			require.NoError(t, <-searched, "the search next to the sync")
			require.True(t, returned, "a search that started while the switch synced its meta waited for it")
			require.Less(t, stats.Turn, 5*time.Second, "the turn does not hold the index while the meta is synced")

			same := func(at string) {
				t.Helper()
				require.False(t, f.isMem(t), "%s: the index is in rows", at)
				f.covered(t, at)
				gotIDs, gotDists := f.answersWithDists(t, k)
				require.Equal(t, ids, gotIDs, "%s: the answers", at)
				require.Equal(t, dists, gotDists, "%s: the distances of the answers", at)
			}
			same("switched")
			if tt.fails == 0 {
				require.Empty(t, f.edgeLogFiles(t), "files of the log left behind by the switch")
				return
			}
			require.NotEmpty(t, f.edgeLogFiles(t), "the files of the log go with a meta that could not be synced")
			f.restart(t)
			same("opened again")
			require.Empty(t, f.edgeLogFiles(t), "opened again: files of the log left behind")
		})
	}
}
