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

package backup

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
)

func stageTombstoneFixture(t *testing.T, dataPath string) string {
	t.Helper()
	dir := filepath.Join(dataPath, TempDirectory, "Movies")
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "movies", "s1"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "movies", "s1", "seg.db"), []byte("data"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte("a1"), 0o644))
	return dir
}

func tombstones(t *testing.T, dataPath string) []string {
	t.Helper()
	found, err := filepath.Glob(filepath.Join(dataPath, TempDirectory, stagingTombstonePrefix+"*"))
	require.NoError(t, err)
	return found
}

func tombstoneFileWriter(t *testing.T, dataPath string, mu *sync.Mutex, hook func(string)) *fileWriter {
	mockBackend := modulecapabilities.NewMockBackupBackend(t)
	mockBackend.EXPECT().SourceDataPath().Return(dataPath)
	served := tarOfEntries(t, "movies/s1/other.db")
	mockBackend.EXPECT().
		Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _, _, _, _ string, w io.WriteCloser) (int64, error) {
			defer w.Close()
			return io.Copy(w, bytes.NewReader(served))
		}).Maybe()
	fw := newFileWriter(nil, nodeStore{
		objectStore: objectStore{backend: mockBackend, backupId: "cur/n1", node: "n1"},
	}, logrus.New()).withAttemptID("a2").withStagingLock(mu).withStagingProof(newStagingProof(&fakeProver{}, nil, nil))
	fw.afterTombstone = hook
	return fw
}

// TestStagingRemoval_RenamesUnderLockRemovesOutside pins that every staging removal only renames under stagingMu and that the tombstone is never adoptable.
func TestStagingRemoval_RenamesUnderLockRemovesOutside(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, hook func(string)) (dataPath string, mu *sync.Mutex, run func())
	}{
		{name: "janitor", setup: func(t *testing.T, hook func(string)) (string, *sync.Mutex, func()) {
			f := newJanitorFixture(t)
			stageTombstoneFixture(t, f.dataPath)
			f.sidecar("a1", janitorBackupID)
			f.finished(janitorBackupID, "a1", finishedRec("a1"), nil)
			f.j.afterTombstone = hook
			return f.dataPath, f.j.stagingMu, func() { f.j.runOnce(context.Background()) }
		}},
		{name: "release worker", setup: func(t *testing.T, hook func(string)) (string, *sync.Mutex, func()) {
			dataPath := t.TempDir()
			dir := stageTombstoneFixture(t, dataPath)
			r := newRestorer(nodeName, logrus.New(), nil, nil, false)
			r.releaser.afterTombstone = hook
			return dataPath, &r.stagingMu, func() { r.releaser.process(releaseJob{backupID: "b1", attemptID: "a1", dirs: []string{dir}}) }
		}},
		{name: "failed attempt cleanup", setup: func(t *testing.T, hook func(string)) (string, *sync.Mutex, func()) {
			dataPath := t.TempDir()
			dir := stageTombstoneFixture(t, dataPath)
			r := newRestorer(nodeName, logrus.New(), nil, nil, false)
			r.afterTombstone = hook
			staged := &stagedDirs{attemptID: "a1"}
			staged.record(dir)
			return dataPath, &r.stagingMu, func() { r.removeStaged("b1", staged) }
		}},
		{name: "new attempt reset, no local shard", setup: func(t *testing.T, hook func(string)) (string, *sync.Mutex, func()) {
			dataPath := t.TempDir()
			stageTombstoneFixture(t, dataPath)
			mu := &sync.Mutex{}
			fw := tombstoneFileWriter(t, dataPath, mu, hook)
			return dataPath, mu, func() {
				require.NoError(t, fw.Write(context.Background(), &backup.ClassDescriptor{Name: "Movies"}, "Movies", "", "", backup.CompressionNone))
			}
		}},
		{name: "new attempt prepare, class staged", setup: func(t *testing.T, hook func(string)) (string, *sync.Mutex, func()) {
			dataPath := t.TempDir()
			stageTombstoneFixture(t, dataPath)
			mu := &sync.Mutex{}
			fw := tombstoneFileWriter(t, dataPath, mu, hook)
			desc := &backup.ClassDescriptor{Name: "Movies", Shards: []*backup.ShardDescriptor{{Name: "s1", Node: "n1"}}, Chunks: map[int32][]string{0: {"s1"}}}
			return dataPath, mu, func() {
				require.NoError(t, fw.Write(context.Background(), desc, "Movies", "", "", backup.CompressionNone))
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var dataPath string
			var mu *sync.Mutex
			var calls int
			hook := func(tomb string) {
				calls++
				require.True(t, mu.TryLock(), "the tombstone must be removed outside stagingMu")
				mu.Unlock()
				require.Equal(t, filepath.Join(dataPath, TempDirectory), filepath.Dir(tomb))
				require.True(t, strings.HasPrefix(filepath.Base(tomb), stagingTombstonePrefix))
				require.FileExists(t, filepath.Join(tomb, "movies", "s1", "seg.db"))
				require.NoFileExists(t, filepath.Join(dataPath, TempDirectory, "Movies", "movies", "s1", "seg.db"))
				require.NoDirExists(t, filepath.Join(dataPath, TempDirectory, "Movies", "movies"), "a crash before the tombstone is removed must leave nothing adoptable")
				require.FileExists(t, filepath.Join(tomb, "movies", "s1", "seg.db"))
			}
			var run func()
			dataPath, mu, run = tc.setup(t, hook)

			run()

			require.Equal(t, 1, calls)
			require.Empty(t, tombstones(t, dataPath))
			require.NoFileExists(t, filepath.Join(dataPath, TempDirectory, "Movies", "movies", "s1", "seg.db"))
		})
	}
}

// TestRemoveStagingTombstones pins that the startup sweep removes only tombstones, never a class staging dir.
func TestRemoveStagingTombstones(t *testing.T) {
	tests := []struct {
		name   string
		dir    bool
		marker string
	}{
		{name: "dir with a marker", dir: true, marker: "a1"},
		{name: "dir without a marker", dir: true},
		{name: "regular file"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			classDir := stageTombstoneFixture(t, dataPath)
			tomb := filepath.Join(dataPath, TempDirectory, stagingTombstonePrefix+"leftover")
			if tc.dir {
				require.NoError(t, os.MkdirAll(filepath.Join(tomb, "movies", "s1"), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(tomb, "movies", "s1", "seg.db"), []byte("data"), 0o644))
				if tc.marker != "" {
					require.NoError(t, os.WriteFile(filepath.Join(tomb, stagingMarkerFile), []byte(tc.marker), 0o644))
				}
			} else {
				require.NoError(t, os.WriteFile(tomb, []byte("x"), 0o644))
			}
			logger, hook := logrustest.NewNullLogger()

			removeStagingTombstones(filepath.Join(dataPath, TempDirectory), logger)

			require.Empty(t, tombstones(t, dataPath))
			require.FileExists(t, filepath.Join(classDir, "movies", "s1", "seg.db"))
			require.Empty(t, hook.AllEntries())
		})
	}
}

// TestRemoveStagingTombstonesWithoutTempDir pins that a node that never restored logs nothing.
func TestRemoveStagingTombstonesWithoutTempDir(t *testing.T) {
	logger, hook := logrustest.NewNullLogger()

	removeStagingTombstones(filepath.Join(t.TempDir(), TempDirectory), logger)

	require.Empty(t, hook.AllEntries())
}

// TestRestoreStagingJanitor_RemovesLeftoverTombstones pins that tombstones left by a crash are removed without any proof and never handled as class dirs.
func TestRestoreStagingJanitor_RemovesLeftoverTombstones(t *testing.T) {
	tests := []struct {
		name     string
		dir      bool
		marker   string
		inFlight string
	}{
		{name: "dir with a marker", dir: true, marker: "a1"},
		{name: "dir of the attempt in flight", dir: true, marker: "a1", inFlight: "a1"},
		{name: "dir without a marker", dir: true},
		{name: "regular file"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newJanitorFixture(t)
			logger, hook := logrustest.NewNullLogger()
			f.j.logger = logger
			tomb := filepath.Join(f.tempDir(), stagingTombstonePrefix+"leftover")
			if tc.dir {
				require.NoError(t, os.MkdirAll(filepath.Join(tomb, "movies", "s1"), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(tomb, "movies", "s1", "seg.db"), []byte("data"), 0o644))
				if tc.marker != "" {
					require.NoError(t, os.WriteFile(filepath.Join(tomb, stagingMarkerFile), []byte(tc.marker), 0o644))
				}
			} else {
				require.NoError(t, os.MkdirAll(f.tempDir(), 0o755))
				require.NoError(t, os.WriteFile(tomb, []byte("x"), 0o644))
			}
			f.stage("Movies", "a9")
			f.inFlight.Store(tc.inFlight)

			f.j.runOnce(context.Background())

			_, err := os.Lstat(tomb)
			require.ErrorIs(t, err, os.ErrNotExist)
			require.DirExists(t, f.classDir("Movies"))
			require.Zero(t, f.prover.barrierCalls())
			require.Zero(t, f.reads.Load())
			for _, e := range hook.AllEntries() {
				require.NotContains(t, e.Message, tomb)
			}
		})
	}
}

// TestRestoreStagingJanitor_ChecksEachAttemptOncePerRun pins one finished check per marker per run however many of its dirs exist.
func TestRestoreStagingJanitor_ChecksEachAttemptOncePerRun(t *testing.T) {
	tests := []struct {
		name        string
		finished    *attemptFinishedRecord
		wantRemoved bool
	}{
		{name: "finished attempt", finished: finishedRec("a1"), wantRemoved: true},
		{name: "unfinished attempt"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newJanitorFixture(t)
			classes := []string{"Books", "Movies", "Songs"}
			for _, cls := range classes {
				f.stage(cls, "a1")
			}
			f.sidecar("a1", janitorBackupID)
			f.finished(janitorBackupID, "a1", tc.finished, nil)

			f.j.runOnce(context.Background())
			require.EqualValues(t, 1, f.reads.Load())
			f.j.runOnce(context.Background())

			wantReads := 2
			if tc.wantRemoved {
				wantReads = 1
			}
			require.EqualValues(t, wantReads, f.reads.Load(), "the memo must not outlive a run")
			for _, cls := range classes {
				if tc.wantRemoved {
					require.NoDirExists(t, f.classDir(cls))
				} else {
					require.DirExists(t, f.classDir(cls))
				}
			}
		})
	}
}

// TestRestoreStagingJanitor_KeepLogSkipsTreeWalk pins that keeping a dir never walks its tree for a size.
func TestRestoreStagingJanitor_KeepLogSkipsTreeWalk(t *testing.T) {
	f := newJanitorFixture(t)
	logger, hook := logrustest.NewNullLogger()
	f.j.logger = logger
	f.stage("Movies", "")

	f.j.runOnce(context.Background())

	require.NotNil(t, hook.LastEntry())
	require.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
	require.Contains(t, hook.LastEntry().Message, f.classDir("Movies"))
	require.NotContains(t, hook.LastEntry().Data, "size_bytes")
}
