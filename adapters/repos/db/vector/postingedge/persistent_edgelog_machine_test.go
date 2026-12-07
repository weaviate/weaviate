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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/diskio"
)

// A machine that goes down around a checkpoint of the lists, with no power
// cut: the tests make, of the files of an index, what a disk would hold.
//
// A process that dies leaves every file as it wrote it. A machine that goes
// down leaves less: of a file, what it held when it was last synced, and of a
// name, the one the directory had when the directory was last synced. Once a
// checkpoint is the one of the index, the checkpoint and the segment of the
// log before it are removed, and a removal is the one thing that cannot be
// taken back: if what names the new checkpoint is not on disk by then, the
// index that opens is told of files that are gone, and builds the list of
// every vector again with a search, hours at 10M.

// machineDisk is what the disk has of the files of an index that tell where
// the log of its lists stands: the meta, the journal and the segments of the
// log by what they held when they were last synced, and the name of a
// checkpoint by whether its directory was synced since it was given.
type machineDisk struct {
	mu sync.Mutex
	// held has, by the name of a file, what the disk has of it.
	held map[string][]byte
	// named tells that the directory was synced since watch.
	named bool
	// synced has what was synced since watch, in its order.
	synced []string
	// fails, if not 0, is which sync since watch fails, from 1.
	fails int
	// during, if set, runs with every sync since watch, before it.
	during func(path string)
	// watching tells that syncs are recorded.
	watching bool
}

// tracked tells whether the disk keeps what a file of this name held.
func (d *machineDisk) tracked(name string) bool {
	return name == diskMetaFile || name == growJournalFile ||
		(strings.HasPrefix(name, "edges-") && strings.HasSuffix(name, ".log"))
}

// watch starts with the disk holding what the files under dir hold now: the
// most a machine that went down later can have lost.
func (d *machineDisk) watch(t *testing.T, dir string) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	d.held, d.named, d.synced, d.watching = map[string][]byte{}, false, nil, true
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, entry := range entries {
		if d.tracked(entry.Name()) {
			raw, err := os.ReadFile(filepath.Join(dir, entry.Name()))
			require.NoError(t, err)
			d.held[entry.Name()] = raw
		}
	}
}

// fsync is the sync of the index (PersistentConfig.fsync): the disk has what
// the file holds now, or the names of the directory.
func (d *machineDisk) fsync(path string) error {
	d.mu.Lock()
	if !d.watching {
		d.mu.Unlock()
		return diskio.Fsync(path)
	}
	d.synced = append(d.synced, filepath.Base(path))
	n, during := len(d.synced), d.during
	d.mu.Unlock()
	if during != nil {
		during(path)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if n == d.fails {
		return os.ErrInvalid
	}
	if info, err := os.Stat(path); err == nil && info.IsDir() {
		d.named = true
	} else if d.tracked(filepath.Base(path)) {
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		d.held[filepath.Base(path)] = raw
	}
	return diskio.Fsync(path)
}

// image copies root as it is now, removals included, and leaves in the copy
// what the disk has: of the files it keeps, what they held when last synced,
// and the checkpoint of the generation gen under the name it was written to
// unless its directory was synced since it was given its own.
func (d *machineDisk) image(t *testing.T, root string, gen int) string {
	t.Helper()
	to := t.TempDir()
	require.NoError(t, os.CopyFS(to, os.DirFS(root)))
	logs := edgeLogPaths(t, to)
	require.NotEmpty(t, logs)
	dir := filepath.Dir(logs[0])
	d.mu.Lock()
	defer d.mu.Unlock()
	d.watching = false
	for name, raw := range d.held {
		path := filepath.Join(dir, name)
		if _, err := os.Stat(path); os.IsNotExist(err) && name != diskMetaFile && name != growJournalFile {
			// A segment that was removed stays removed.
			continue
		}
		require.NoError(t, os.WriteFile(path, raw, 0o644))
	}
	if !d.named {
		ckpt := filepath.Join(dir, edgeCkptName(gen))
		if _, err := os.Stat(ckpt); err == nil {
			require.NoError(t, os.Rename(ckpt, ckpt+".tmp"))
		}
	}
	return to
}

// The machine goes down right after a checkpoint removed the one before it.
// The index that opens from what the disk has is the one the checkpoint was
// written of, with every list read from the checkpoint and the log, none built
// again with a search: what names the new checkpoint, and what it is read
// with, was on disk before anything of the one before was removed.
func TestPersistentEdgeLogMachineDownAfterACheckpointSweeps(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// during is how many vectors go in while the checkpoint is written,
		// after its first posting.
		during int
		// flushAt, if set, is the point of the checkpoint at which the index
		// is flushed: its meta is written again and its journal emptied.
		flushAt string
	}{
		{name: "nothing changes while the checkpoint is written"},
		{name: "vectors go in while the checkpoint is written", during: 40},
		{
			// The journal is empty by the time anything is synced: what names
			// the checkpoint is the meta alone.
			name:    "a flush once the checkpoint is the one of the index",
			flushAt: "checkpoint published",
		},
		{
			name:    "vectors go in while the checkpoint is written, and a flush after them",
			during:  40,
			flushAt: "checkpoint written",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const grown = persistentBase + 400
			const total = grown + 60
			var f *persistentFixture
			disk := &machineDisk{}
			armed, down, added := false, "", false
			f = edgeLogFixture(t, total, func(cfg *PersistentConfig) {
				cfg.fsync = disk.fsync
				cfg.edgeLogCrash = func(point string, n int) {
					if !armed {
						return
					}
					switch {
					case point == "checkpoint begun":
						// The disk has, at most, what there is now.
						disk.watch(t, f.index.g.dir)
					case point == "checkpoint block" && n == 1 && tt.during > 0 && !added:
						added = true
						f.add(t, grown, grown+tt.during)
					case point == tt.flushAt:
						require.NoError(t, f.index.Flush())
					case point == "checkpoint swept" && down == "":
						_, state, _ := f.index.edgeLogCounts()
						down = disk.image(t, f.root, state.Checkpoint)
					}
				}
			})
			f.add(t, 0, persistentBase+160)
			require.NoError(t, f.index.checkpointNow(ctx))
			edgeLogChurn(t, f, persistentBase+160, grown, 5)
			require.NoError(t, f.index.Flush())
			_, before, _ := f.index.edgeLogCounts()
			require.Positive(t, before.Checkpoint, "the index has a checkpoint, which the next one removes")
			require.Len(t, f.edgeLogFiles(t), 2, "a checkpoint and a segment of the log")

			armed = true
			require.NoError(t, f.index.checkpointNow(ctx))
			armed = false
			require.NotEmpty(t, down, "the checkpoint never got to remove the one before it")
			require.Equal(t, tt.during > 0, added)
			_, after, _ := f.index.edgeLogCounts()
			require.Equal(t, before.Checkpoint+1, after.Checkpoint, "the checkpoint that was written is the next one")
			files := f.edgeLogFiles(t)
			require.Len(t, files, 2, "the checkpoint and the segment before these are removed: %v", files)
			view := f.healView(t)
			ids, dists := f.answersWithDists(t, 10)

			c := f.openedFrom(t, down)
			c.edgeLogSame(t, "after the machine went down", view, ids, dists)
			_, state, _ := c.index.edgeLogCounts()
			require.Equal(t, after.Checkpoint, state.Checkpoint, "the index opens from the checkpoint that was written")
			// And it goes on: its next checkpoint, and what a process that dies
			// leaves of it.
			edgeLogChurn(t, c, grown+tt.during, total, 9)
			require.NoError(t, c.index.checkpointNow(ctx))
			view = c.healView(t)
			ids, dists = c.answersWithDists(t, 10)
			c.restart(t)
			c.edgeLogSame(t, "after its next checkpoint, opened again", view, ids, dists)
		})
	}
}

// A process dies with a checkpoint the one of the index and the files of the
// one before still there, and the index that opens next removes them. The
// machine goes down right after that open. What the disk has then opens as
// the index it was, with no list built again: the open, too, has what names
// the checkpoint on disk before it removes anything.
func TestPersistentEdgeLogMachineDownAfterAnOpenSweeps(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const grown = persistentBase + 400
	var f *persistentFixture
	disk := &machineDisk{}
	armed, killed := false, ""
	f = edgeLogFixture(t, grown, func(cfg *PersistentConfig) {
		cfg.fsync = disk.fsync
		cfg.edgeLogCrash = func(point string, _ int) {
			if !armed {
				return
			}
			switch {
			case point == "checkpoint begun":
				disk.watch(t, f.index.g.dir)
			case point == "checkpoint published" && killed == "":
				// The process dies here. What the disk has of the meta and the
				// journal is what it had when the checkpoint began, at most:
				// nothing was synced since.
				killed = t.TempDir()
				require.NoError(t, os.CopyFS(killed, os.DirFS(f.root)))
				disk.mu.Lock()
				disk.watching = false
				disk.mu.Unlock()
			}
		}
	})
	f.add(t, 0, persistentBase+160)
	require.NoError(t, f.index.checkpointNow(ctx))
	edgeLogChurn(t, f, persistentBase+160, grown, 5)
	require.NoError(t, f.index.Flush())
	_, before, _ := f.index.edgeLogCounts()

	armed = true
	require.NoError(t, f.index.checkpointNow(ctx))
	armed = false
	require.NotEmpty(t, killed, "the checkpoint never was the one of the index")
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, 10)
	require.Len(t, edgeLogPaths(t, killed), 4, "the files of two generations, as the process that died left them")

	// The index that opens from what the process left removes the files of
	// the generation before, and the disk is watched from before it opens.
	disk.mu.Lock()
	disk.watching, disk.named, disk.synced = true, false, nil
	disk.mu.Unlock()
	c := f.openedFrom(t, killed)
	c.edgeLogSame(t, "after the kill", view, ids, dists)
	_, state, _ := c.index.edgeLogCounts()
	require.Equal(t, before.Checkpoint+1, state.Checkpoint)
	require.Len(t, edgeLogPaths(t, killed), 2, "the open removes the files of the generation before")
	down := disk.image(t, killed, state.Checkpoint)

	m := f.openedFrom(t, down)
	m.edgeLogSame(t, "after the machine went down", view, ids, dists)
	_, state, _ = m.index.edgeLogCounts()
	require.Equal(t, before.Checkpoint+1, state.Checkpoint, "the index opens from the checkpoint that was written")
}

// A checkpoint hands to the disk what names it, and what the index is read
// with from it, before it removes the checkpoint and the segment before it:
// the journal, the meta, the segment of the log, and their directory, in that
// order, with the files of both generations there all the while and the index
// not held, so that the searches go on. If any of it cannot be synced the old
// files stay, the index says so and goes on, and the next checkpoint removes
// them.
func TestPersistentEdgeLogCheckpointSyncsBeforeItSweeps(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// fails is the sync that fails, from 1, and 0 for none.
		fails int
	}{
		{name: "everything is synced"},
		{name: "the sync of the journal fails", fails: 1},
		{name: "the sync of the meta fails", fails: 2},
		{name: "the sync of the segment of the log fails", fails: 3},
		{name: "the sync of the directory fails", fails: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const grown = persistentBase + 400
			const total = grown + 60
			var f *persistentFixture
			disk := &machineDisk{fails: tt.fails}
			logger, logged := logrustest.NewNullLogger()
			armed := false
			// With every sync: whether the index could be taken, and how many
			// files of the log and of its checkpoints there were.
			var free []bool
			var files []int
			disk.during = func(string) {
				taken := f.index.mu.TryLock()
				if taken {
					f.index.mu.Unlock()
				}
				free = append(free, taken)
				files = append(files, len(edgeLogPaths(t, f.root)))
			}
			f = edgeLogFixture(t, total, func(cfg *PersistentConfig) {
				cfg.Logger = logger
				cfg.fsync = disk.fsync
				cfg.edgeLogCrash = func(point string, _ int) {
					if armed && point == "checkpoint published" {
						disk.watch(t, f.index.g.dir)
					}
				}
			})
			f.add(t, 0, persistentBase+160)
			require.NoError(t, f.index.checkpointNow(ctx))
			edgeLogChurn(t, f, persistentBase+160, grown, 5)
			_, before, _ := f.index.edgeLogCounts()
			view := f.healView(t)
			ids, dists := f.answersWithDists(t, 10)

			armed = true
			require.NoError(t, f.index.checkpointNow(ctx), "the checkpoint is the one of the index whatever its sweep does")
			armed = false
			disk.mu.Lock()
			synced := disk.synced
			disk.watching = false
			disk.mu.Unlock()
			_, after, _ := f.index.edgeLogCounts()
			require.Equal(t, before.Checkpoint+1, after.Checkpoint)
			want := []string{
				growJournalFile, diskMetaFile, edgeLogName(after.Segment), filepath.Base(f.index.g.dir),
			}
			if tt.fails > 0 {
				want = want[:tt.fails]
			}
			require.Equal(t, want, synced, "the journal, the meta, the segment of the log and their directory")
			for i, name := range synced {
				require.True(t, free[i], "the index is not held while %s is synced", name)
				require.Equal(t, 4, files[i], "the files of both generations are there while %s is synced", name)
			}
			warned := 0
			for _, entry := range logged.AllEntries() {
				if entry.Level == logrus.WarnLevel && strings.Contains(entry.Message, "are not removed") {
					warned++
				}
			}
			if tt.fails == 0 {
				require.Len(t, f.edgeLogFiles(t), 2, "the checkpoint and the segment before these are removed")
				require.Zero(t, warned)
			} else {
				require.Len(t, f.edgeLogFiles(t), 4, "nothing is removed with what names the checkpoint not synced")
				require.Equal(t, 1, warned, "the index says that the files stay")
			}
			f.edgeLogUnchanged(t, "after the checkpoint", view, ids, dists)

			// The next checkpoint removes everything before it.
			edgeLogChurn(t, f, grown, total, 9)
			require.NoError(t, f.index.checkpointNow(ctx))
			require.Len(t, f.edgeLogFiles(t), 2, "the next checkpoint removes what was left")
			view = f.healView(t)
			ids, dists = f.answersWithDists(t, 10)
			f.restart(t)
			f.edgeLogSame(t, "opened again", view, ids, dists)
		})
	}
}
