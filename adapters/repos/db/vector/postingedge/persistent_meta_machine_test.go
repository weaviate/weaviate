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
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

// The meta of the index around a switch to rows, on a machine that went down
// (the user's order of 6 December, «durabilidad del meta»). The meta is
// written to a file next to it and given its name: a process that dies leaves
// the meta of before or the one of after, whole, and the tests of the switch
// cut there. A machine that goes down may leave neither: what the system had
// not written yet is lost, each file on its own, so the meta may be the one
// of before with the files of the log of the lists gone already, or a file of
// the right name that is empty, cut or full of zeros. The tests build what
// such a machine leaves from the files of a switch, with no power cut.
//
// An index opened from any of it opens as the index it was, with nothing
// repaired with a search, or does not open, with an error that names the
// meta and nothing on disk changed. It never serves lists that are not its
// own, never drops what it holds, and never sets out to build every list
// again without saying so first.

// openedOrRefused opens, as the fixture's index, the files under root, and
// returns the fixture of the index that opened, closed when the test ends, or
// the error of the one that did not. What the index logs goes to the hook.
func (f *persistentFixture) openedOrRefused(t *testing.T, root string) (*persistentFixture, *logrustest.Hook, error) {
	t.Helper()
	logger, hook := logrustest.NewNullLogger()
	c := &persistentFixture{
		root: root, cfg: f.cfg, uc: f.uc, vectors: f.vectors, normalized: f.normalized, queries: f.queries,
		provider: f.provider,
	}
	c.cfg.RootPath, c.cfg.Logger, c.cfg.switchHook, c.cfg.edgeLogCrash = root, logger, nil, nil
	c.flush = cyclemanager.NewCallbackGroup("flush", testLogger(), 1)
	c.compaction = cyclemanager.NewCallbackGroup("compaction", testLogger(), 1)
	store, err := lsmkv.New(filepath.Join(root, "lsm"), root, testLogger(), nil, nil, c.compaction,
		cyclemanager.NewCallbackGroupNoop(), c.flush)
	require.NoError(t, err)
	index, err := Open(c.cfg, c.uc, store)
	if err != nil {
		require.NoError(t, store.Shutdown(context.Background()))
		return nil, hook, err
	}
	c.store, c.index = store, index
	t.Cleanup(func() {
		if c.index != nil {
			c.close(t)
		}
	})
	return c, hook, nil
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

// metaMachineOutcome is what an index does with what the machine left.
type metaMachineOutcome int

const (
	// opensInMemory: the index opens in memory with every posting, list and
	// distance it had, and none repaired with a search.
	opensInMemory metaMachineOutcome = iota
	// opensInRows: it opens in rows, the same.
	opensInRows
	// refuses: it does not open, its error names the meta, and no file is
	// gone or changed; given its meta back, it opens as the index it was.
	refuses
)

func TestPersistentMetaAfterTheMachineWentDownAtTheSwitch(t *testing.T) {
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
	var imageErr, metaErr error
	var metaPath string
	var metaOfMemory []byte
	f = edgeLogFixture(t, total, func(cfg *PersistentConfig) {
		cfg.switchHook = func(step string) error {
			if step == "synced" && armed.Load() {
				// The meta of before the turn: of the index in memory, with its
				// lists dumped and its log.
				metaOfMemory, metaErr = os.ReadFile(metaPath)
			}
			return nil
		}
		cfg.edgeLogCrash = func(point string, _ int) {
			if point == "forget listed" && armed.Load() {
				// After the turn, with the meta of the index in rows written and
				// every file of the log still there.
				once.Do(func() { imageErr = os.CopyFS(image, os.DirFS(f.root)) })
			}
		}
	})
	f.add(t, 0, persistentBase+200)
	edgeLogChurn(t, f, persistentBase+200, persistentBase+260, 5)
	require.NoError(t, f.index.checkpointNow(ctx))
	f.add(t, persistentBase+260, total-spare)
	require.NoError(t, f.index.Flush())
	f.covered(t, "grown")
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, k)
	logs := edgeLogPaths(t, f.root)
	require.NotEmpty(t, logs, "the index has a log and a checkpoint")
	metaPath = filepath.Join(filepath.Dir(logs[0]), diskMetaFile)
	metaFrom, err := filepath.Rel(f.root, metaPath)
	require.NoError(t, err)

	armed.Store(true)
	_, err = f.index.switchToRows(ctx)
	require.NoError(t, err, "the switch")
	armed.Store(false)
	require.NoError(t, imageErr, "the copy of the index after the turn")
	require.NoError(t, metaErr, "the meta of before the turn")
	metaOfRows, err := os.ReadFile(filepath.Join(image, metaFrom))
	require.NoError(t, err)
	var before, after growMeta
	require.NoError(t, json.Unmarshal(metaOfMemory, &before))
	require.NoError(t, json.Unmarshal(metaOfRows, &after))
	require.True(t, before.MemEdges, "the meta of before is of the index in memory")
	require.Positive(t, before.EdgeLog.Checkpoint, "the meta of before names the log of the lists")
	require.False(t, after.MemEdges, "the meta of after is of the index in rows")
	require.NotEmpty(t, edgeLogPaths(t, image), "the files of the log are there after the turn")
	half := metaOfRows[:len(metaOfRows)/2]

	tests := []struct {
		name string
		// meta is what the machine left under the name of the meta.
		meta []byte
		// next is what it left of the file the meta is written to before it is
		// given its name, nil for nothing.
		next []byte
		// logGone tells that the files of the log of the lists are gone.
		logGone bool
		want    metaMachineOutcome
	}{
		// a) of the user's order.
		{name: "the meta of before, the files of the log gone", meta: metaOfMemory, logGone: true, want: opensInMemory},
		{name: "the meta of before, the files of the log there", meta: metaOfMemory, want: opensInMemory},
		{
			name: "the meta of before, the one of after half written next to it, the files of the log there",
			meta: metaOfMemory, next: half, want: opensInMemory,
		},
		{
			name: "the meta of before, the one of after half written next to it, the files of the log gone",
			meta: metaOfMemory, next: half, logGone: true, want: opensInMemory,
		},
		// b) of the user's order.
		{name: "the meta empty, the files of the log there", meta: []byte{}, want: refuses},
		{name: "the meta empty, the files of the log gone", meta: []byte{}, logGone: true, want: refuses},
		{name: "the meta cut halfway, the files of the log there", meta: half, want: refuses},
		{name: "the meta cut halfway, the files of the log gone", meta: half, logGone: true, want: refuses},
		{name: "the meta full of zeros, the files of the log there", meta: make([]byte, len(metaOfRows)), want: refuses},
		{name: "the meta full of zeros, the files of the log gone", meta: make([]byte, len(metaOfRows)), logGone: true, want: refuses},
		// Next to them: the meta of after, as it should be.
		{name: "the meta of after, the files of the log there", meta: metaOfRows, want: opensInRows},
		{name: "the meta of after, the files of the log gone", meta: metaOfRows, logGone: true, want: opensInRows},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			require.NoError(t, os.CopyFS(root, os.DirFS(image)))
			meta := filepath.Join(root, metaFrom)
			require.NoError(t, os.WriteFile(meta, tt.meta, 0o644))
			if tt.next != nil {
				require.NoError(t, os.WriteFile(meta+".tmp", tt.next, 0o644))
			}
			if tt.logGone {
				for _, path := range edgeLogPaths(t, root) {
					require.NoError(t, os.Remove(path))
				}
			}
			left := filesOf(t, root)

			same := func(c *persistentFixture, at string, inMemory bool) {
				t.Helper()
				require.Equal(t, inMemory, c.isMem(t), "%s: the index in memory", at)
				c.covered(t, at)
				again := c.healView(t)
				require.Equal(t, view.posting, again.posting, "%s: the postings", at)
				require.Equal(t, view.edges, again.edges, "%s: the lists", at)
				require.Equal(t, view.dists, again.dists, "%s: the distances", at)
				gotIDs, gotDists := c.answersWithDists(t, k)
				require.Equal(t, ids, gotIDs, "%s: the answers", at)
				require.Equal(t, dists, gotDists, "%s: the distances of the answers", at)
				if inMemory {
					_, load, _ := c.dumpState(t)
					require.Zero(t, load.Repaired, "%s: vectors repaired with the search of the insert", at)
					require.Zero(t, load.ListsDropped(), "%s: lists dropped", at)
					require.NotEmpty(t, c.edgeLogFiles(t), "%s: the index keeps the log of its lists", at)
				} else {
					require.Empty(t, c.edgeLogFiles(t), "%s: files of the log left behind", at)
				}
			}
			goesOn := func(c *persistentFixture, inMemory bool) {
				t.Helper()
				// Killed right after the open, and then it goes on.
				same(c.crashed(t), "opened again, and killed right after", inMemory)
				c.add(t, total-spare, total)
				require.NoError(t, c.index.Flush())
				c.covered(t, "grown after the open")
				c.restart(t)
				require.Equal(t, inMemory, c.isMem(t), "restarted: the index in memory")
				c.covered(t, "restarted")
			}

			c, _, err := f.openedOrRefused(t, root)
			switch tt.want {
			case opensInMemory, opensInRows:
				require.NoError(t, err, "the index does not open")
				same(c, "opened again", tt.want == opensInMemory)
				goesOn(c, tt.want == opensInMemory)
			case refuses:
				if err == nil {
					live := 0
					c.index.mu.RLock()
					if g := c.index.g; g != nil {
						live = g.meta.Live
					}
					c.index.mu.RUnlock()
					require.Failf(t, "the index opened", "with %d vectors, of %d files %d are left", live, len(left),
						len(filesOf(t, root)))
				}
				require.ErrorContains(t, err, "meta", "the error names the meta")
				nothingLost(t, "the open that refused", left, filesOf(t, root))
				// Nothing was lost: given the meta of the index in rows back, it
				// opens as the index it was.
				require.NoError(t, os.WriteFile(meta, metaOfRows, 0o644))
				c, _, err = f.openedOrRefused(t, root)
				require.NoError(t, err, "the index, given its meta back")
				same(c, "given its meta back", false)
				goesOn(c, false)
			}
		})
	}
}

// An index in memory whose meta names a log of the lists that is not there,
// and whose rows do not hold them: every list is built again with the search
// of the insert, before the index opens, which at 10M is hours. It says so
// before it starts, with how many, and not only once it is done.
func TestPersistentOpenTellsBeforeItBuildsEveryListAgain(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 260
	f := edgeLogFixture(t, total, nil)
	f.add(t, 0, persistentBase+200)
	edgeLogChurn(t, f, persistentBase+200, total, 5)
	require.NoError(t, f.index.checkpointNow(ctx))
	require.NoError(t, f.index.Flush())
	f.covered(t, "grown")
	f.index.mu.RLock()
	live := f.index.g.meta.Live
	f.index.mu.RUnlock()

	tests := []struct {
		name string
		// lose takes away files of the log, given their paths.
		lose func(t *testing.T, paths []string)
	}{
		{
			name: "the log and its checkpoint gone",
			lose: func(t *testing.T, paths []string) {
				for _, path := range paths {
					require.NoError(t, os.Remove(path))
				}
			},
		},
		{
			name: "the checkpoint gone",
			lose: func(t *testing.T, paths []string) {
				for _, path := range paths {
					if filepath.Ext(path) == ".ckpt" {
						require.NoError(t, os.Remove(path))
					}
				}
			},
		},
		{
			name: "the checkpoint cut halfway",
			lose: func(t *testing.T, paths []string) {
				for _, path := range paths {
					if filepath.Ext(path) == ".ckpt" {
						info, err := os.Stat(path)
						require.NoError(t, err)
						require.NoError(t, os.Truncate(path, info.Size()/2))
					}
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			require.NoError(t, os.CopyFS(root, os.DirFS(f.root)))
			paths := edgeLogPaths(t, root)
			require.NotEmpty(t, paths)
			tt.lose(t, paths)

			c, hook, err := f.openedOrRefused(t, root)
			require.NoError(t, err, "the index does not open")
			c.covered(t, "opened again")
			_, load, _ := c.dumpState(t)
			require.EqualValues(t, live, load.Repaired, "every vector is repaired with the search of the insert")
			told, done := -1, -1
			for i, entry := range hook.AllEntries() {
				switch entry.Data["action"] {
				case "postingedge_lists_rebuild":
					require.LessOrEqual(t, entry.Level, logrus.WarnLevel, "told as a warning at least")
					require.EqualValues(t, live, entry.Data["vectors"], "how many lists are built again")
					told = i
				case "postingedge_dump_load":
					done = i
				}
			}
			require.GreaterOrEqual(t, told, 0, "the index built every list again and did not say so before")
			require.Greater(t, done, told, "it says so before it starts, not once it is done")
		})
	}
}

// A switch to rows that stops after it wrote the meta that says its rows hold
// every list, and before its turn: the index goes on in memory, with its log,
// and its rows are not its lists any more once one changes. Its meta stops
// saying that they are before any does, in memory and on disk: an index that
// opened from that meta with its log gone would take the rows for its lists
// (openMem).
func TestPersistentSwitchThatStopsTakesBackWhatItsMetaSaid(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const k = 10
	const spare = 40
	const total = persistentBase + 300 + spare
	var f *persistentFixture
	var armed atomic.Bool
	var metaPath string
	var saidAtSync bool
	stop := errors.New("stopped by the test")
	f = edgeLogFixture(t, total, func(cfg *PersistentConfig) {
		cfg.switchHook = func(step string) error {
			if step != "synced" || !armed.Load() {
				return nil
			}
			raw, err := os.ReadFile(metaPath)
			if err != nil {
				return err
			}
			var meta growMeta
			if err := json.Unmarshal(raw, &meta); err != nil {
				return err
			}
			saidAtSync = meta.EdgesDumped && meta.EdgeLog.Checkpoint > 0
			return stop
		}
	})
	f.add(t, 0, persistentBase+200)
	edgeLogChurn(t, f, persistentBase+200, total-spare, 5)
	require.NoError(t, f.index.checkpointNow(ctx))
	require.NoError(t, f.index.Flush())
	logs := edgeLogPaths(t, f.root)
	require.NotEmpty(t, logs, "the index has a log and a checkpoint")
	metaPath = filepath.Join(filepath.Dir(logs[0]), diskMetaFile)

	armed.Store(true)
	_, err := f.index.switchToRows(ctx)
	require.ErrorIs(t, err, stop, "the switch stops")
	armed.Store(false)
	require.True(t, saidAtSync, "the meta written before the turn says the rows hold the lists, and names the log")
	require.True(t, f.isMem(t), "the index goes on in memory")
	said := func(at string) {
		t.Helper()
		raw, err := os.ReadFile(metaPath)
		require.NoError(t, err)
		var meta growMeta
		require.NoError(t, json.Unmarshal(raw, &meta))
		require.False(t, meta.EdgesDumped, "%s: the meta on disk says the rows hold the lists", at)
		require.Positive(t, meta.EdgeLog.Checkpoint, "%s: the meta on disk names the log", at)
	}
	said("after the switch that stopped")

	// It goes on: its lists change in its log alone.
	f.add(t, total-spare, total)
	require.NoError(t, f.index.Flush())
	said("grown after the switch that stopped")
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, k)
	f.index.mu.RLock()
	live := f.index.g.meta.Live
	f.index.mu.RUnlock()
	// Killed here, it opens from its log, the index it was: the rows the
	// switch that stopped dumped are still in the store, and are not read.
	c := f.crashed(t)
	_, load, _ := c.dumpState(t)
	require.True(t, load.Valid, "killed after it went on: the lists are read from the checkpoint and the log")
	require.Zero(t, load.Repaired, "killed after it went on: vectors repaired with the search of the insert")
	require.Zero(t, load.ListsDropped(), "killed after it went on: lists dropped")
	c.covered(t, "killed after it went on")
	again := c.healView(t)
	require.Equal(t, view.posting, again.posting, "killed after it went on: the postings")
	require.Equal(t, view.edges, again.edges, "killed after it went on: the lists")
	require.Equal(t, view.dists, again.dists, "killed after it went on: the distances")
	gotIDs, gotDists := c.answersWithDists(t, k)
	require.Equal(t, ids, gotIDs, "killed after it went on: the answers")
	require.Equal(t, dists, gotDists, "killed after it went on: the distances of the answers")

	// With its log lost too, it does not take those rows for its lists, which
	// they were before it went on: it builds every list again, and says so
	// first.
	root := t.TempDir()
	require.NoError(t, os.CopyFS(root, os.DirFS(f.root)))
	for _, path := range edgeLogPaths(t, root) {
		require.NoError(t, os.Remove(path))
	}
	lost, hook, err := f.openedOrRefused(t, root)
	require.NoError(t, err, "the index whose log is lost does not open")
	lost.covered(t, "its log lost")
	_, load, _ = lost.dumpState(t)
	require.EqualValues(t, live, load.Repaired, "its log lost: every vector is repaired with the search of the insert")
	told := false
	for _, entry := range hook.AllEntries() {
		require.NotEqual(t, "postingedge_lists_from_rows", entry.Data["action"],
			"its log lost: the index read its lists from the rows of the switch that stopped")
		if entry.Data["action"] == "postingedge_lists_rebuild" {
			told = true
		}
	}
	require.True(t, told, "its log lost: the index built every list again and did not say so before")

	// And it switches after all. A posting retired since the switch that
	// stopped may keep the row that one dumped: the first switch flushed it to
	// a segment, and the store leaves out of a flush what is written of a
	// retired posting, the row taken out with it (skipKey). Nothing reads it,
	// and a compaction drops it.
	_, err = f.index.switchToRows(ctx)
	require.NoError(t, err, "the switch, after all")
	f.isRows(t, "switched", false)
	f.covered(t, "switched")
	gotIDs, gotDists = f.answersWithDists(t, k)
	require.Equal(t, ids, gotIDs, "switched: the answers")
	require.Equal(t, dists, gotDists, "switched: the distances of the answers")
}
