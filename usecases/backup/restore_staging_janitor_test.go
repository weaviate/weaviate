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
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

// TestStagingRemoval_RenamesUnderLockRemovesOutside pins that every staging removal only renames under stagingMu, that the tombstone is never adoptable, and that it is removed afterwards.
func TestStagingRemoval_RenamesUnderLockRemovesOutside(t *testing.T) {
	type removal struct {
		mu        *sync.Mutex
		tombstone func() string
		run       func()
	}
	newAttempt := func(staged bool) func(e *stagingEnv) removal {
		return func(e *stagingEnv) removal {
			e.stage("Movies", "a1")
			fw := e.writer("a2")
			return removal{e.mu, func() string {
				tomb, err := fw.replaceLocked(e.classDir("Movies"), &provenStaging{marker: "a1"}, staged)
				require.NoError(e.t, err)
				return tomb
			}, func() { require.NoError(e.t, e.write(fw, "Movies", staged)) }}
		}
	}
	tests := map[string]func(e *stagingEnv) removal{
		"janitor": func(e *stagingEnv) removal {
			e.stageFinished("Movies")
			return removal{e.mu, func() string {
				tomb, kept := e.j.tombstoneIfStill(e.classDir("Movies"), "a1", "b0")
				require.Empty(e.t, kept)
				return tomb
			}, func() { e.j.runOnce(context.Background()) }}
		},
		"release worker": func(e *stagingEnv) removal {
			e.stage("Movies", "a1")
			r := newRestorer(nodeName, logrus.New(), nil, nil, false)
			job := releaseJob{backupID: "b1", attemptID: "a1", dirs: []string{e.classDir("Movies")}}
			return removal{&r.stagingMu, func() string {
				tomb, ok := r.releaser.tombstone(job, e.classDir("Movies"), r.logger)
				require.True(e.t, ok)
				return tomb
			}, func() { r.releaser.process(job) }}
		},
		"failed attempt cleanup": func(e *stagingEnv) removal {
			e.stage("Movies", "a1")
			r := newRestorer(nodeName, logrus.New(), nil, nil, false)
			staged := &stagedDirs{attemptID: "a1"}
			staged.record(e.classDir("Movies"))
			return removal{&r.stagingMu, func() string {
				return r.tombstoneOwnStaging(e.classDir("Movies"), "a1", r.logger)
			}, func() { r.removeStaged("b1", staged) }}
		},
		"new attempt reset, " + modeReset:     newAttempt(false),
		"new attempt prepare, " + modePrepare: newAttempt(true),
	}
	for name, setup := range tests {
		t.Run(name, func(t *testing.T) {
			e := newStagingEnv(t)
			locked := setup(e)

			tomb := locked.tombstone()

			require.True(t, locked.mu.TryLock(), "the tombstone must be left for removal outside stagingMu")
			locked.mu.Unlock()
			require.Equal(t, e.root, filepath.Dir(tomb))
			require.True(t, strings.HasPrefix(filepath.Base(tomb), stagingTombstonePrefix))
			require.FileExists(t, filepath.Join(tomb, "movies", "s1", "seg.db"))
			require.NoDirExists(t, filepath.Join(e.classDir("Movies"), "movies"), "a crash before the tombstone is removed must leave nothing adoptable")

			whole := newStagingEnv(t)
			setup(whole).run()

			found, err := filepath.Glob(filepath.Join(whole.root, stagingTombstonePrefix+"*"))
			require.NoError(t, err)
			require.Empty(t, found)
			require.NoFileExists(t, filepath.Join(whole.classDir("Movies"), "movies", "s1", "seg.db"))
		})
	}
}

// TestRemoveStagingTombstones pins that the startup sweep and the janitor remove leftover tombstones silently and without proof, never a class or reserved dir.
func TestRemoveStagingTombstones(t *testing.T) {
	tests := []struct {
		name, marker string
		dir, none    bool
	}{
		{name: "dir with the marker of the attempt in flight", dir: true, marker: "a1"},
		{name: "dir without a marker", dir: true, marker: "-"},
		{name: "regular file"},
		{name: "no temp dir", none: true},
	}
	for _, tc := range tests {
		for _, janitor := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, janitor=%v", tc.name, janitor), func(t *testing.T) {
				e := newStagingEnv(t)
				tomb := filepath.Join(e.root, stagingTombstonePrefix+"leftover")
				seg := filepath.Join(e.classDir("Movies"), "movies", "s1", "seg.db")
				if !tc.none {
					e.stage("Movies", "a1")
					e.inFlight.Store("a1")
					e.coordinating("a1", processIncarnation)
					e.sidecar("a1")
				}
				if tc.dir {
					e.stage(filepath.Base(tomb), tc.marker)
				} else if !tc.none {
					require.NoError(t, os.WriteFile(tomb, []byte("x"), 0o644))
				}

				if janitor {
					e.j.runOnce(context.Background())
				} else {
					removeStagingTombstones(e.root, e.j.logger)
				}

				_, err := os.Lstat(tomb)
				require.ErrorIs(t, err, os.ErrNotExist)
				require.Empty(t, e.logs.AllEntries())
				require.Zero(t, e.prover.barrierCalls())
				require.Zero(t, e.reads.Load())
				if !tc.none {
					require.FileExists(t, seg)
					require.FileExists(t, coordinatingPath(e.root, "a1"))
				}
			})
		}
	}
}

// TestRestoreStagingJanitor_CollectsSidecars pins which sidecars and temp files a run removes.
func TestRestoreStagingJanitor_CollectsSidecars(t *testing.T) {
	sidecar := filepath.Join(stagingSidecarDir, "a1"+sidecarExt)
	temp, coordTemp := filepath.Join(stagingSidecarDir, "a1.123.tmp"), filepath.Join(coordinatingDir, "a1.123.tmp")
	tests := []struct {
		name, file, inFlight string
		age                  time.Duration
		staged, finished     bool
		wantKept             bool
	}{
		{name: "unreferenced sidecar", file: sidecar, age: time.Hour},
		{name: "sidecar referenced by a kept dir", file: sidecar, age: time.Hour, staged: true, wantKept: true},
		{name: "sidecar of a dir reclaimed in the same run", file: sidecar, age: time.Hour, staged: true, finished: true},
		{name: "sidecar of the attempt in flight", file: sidecar, age: time.Hour, inFlight: "a1", wantKept: true},
		{name: "sidecar written during the run", file: sidecar, age: -time.Hour, wantKept: true},
		{name: "sidecar stamped just before the run", file: sidecar, age: time.Second, wantKept: true},
		{name: "stale temp file", file: temp, age: time.Hour},
		{name: "temp file stamped just before the run", file: temp, age: time.Second, wantKept: true},
		{name: "temp file while an attempt is in flight", file: temp, age: time.Hour, inFlight: "a2", wantKept: true},
		{name: "stale coordinating temp file", file: coordTemp, age: time.Hour},
		{name: "fresh coordinating temp file", file: coordTemp, age: time.Second, wantKept: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStagingEnv(t)
			p := filepath.Join(e.root, tc.file)
			if tc.file == sidecar {
				e.sidecar("a1")
			} else {
				require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
				require.NoError(t, os.WriteFile(p, []byte("{"), 0o644))
			}
			at := e.now.Add(-tc.age)
			require.NoError(t, os.Chtimes(p, at, at))
			if tc.staged {
				e.stage("Movies", "a1")
			}
			if tc.finished {
				e.finished("a1", found)
			}
			e.inFlight.Store(tc.inFlight)

			e.j.runOnce(context.Background())

			_, err := os.Stat(p)
			require.Equal(t, tc.wantKept, err == nil, err)
		})
	}
}

// TestRestoreStagingJanitor_Lifecycle pins a boot run, interval runs, a shutdown that waits for the current run which touches no further dir, and no run after an early shutdown.
func TestRestoreStagingJanitor_Lifecycle(t *testing.T) {
	e := newStagingEnv(t)
	inWait, release := make(chan struct{}), make(chan struct{})
	var block sync.Once
	e.prover.onWait = func(uint64) error {
		block.Do(func() { close(inWait); <-release })
		return nil
	}
	e.stageFinished("Books", "Movies")
	e.j.startOn(e.dataPath)
	awaitSignal(t, inWait)
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, e.j.shutdown(expired), context.Canceled, "shutdown must not report done while a run is in progress")
	close(release)
	require.NoError(t, e.j.shutdown(boundedCtx(t)))
	require.NoDirExists(t, e.classDir("Books"))
	require.DirExists(t, e.classDir("Movies"))
	require.FileExists(t, sidecarPath(e.root, "a1"))

	ticking := newStagingEnv(t)
	ticking.j.interval = time.Millisecond
	ticking.stageFinished("Movies")
	ticking.j.startOn(ticking.dataPath)
	t.Cleanup(func() { require.NoError(t, ticking.j.shutdown(boundedCtx(t))) })
	gone := func(p string) func() bool {
		return func() bool { _, err := os.Lstat(p); return errors.Is(err, os.ErrNotExist) }
	}
	require.Eventually(t, gone(ticking.classDir("Movies")), testHangGuard, time.Millisecond)
	tomb := filepath.Join(ticking.root, stagingTombstonePrefix+"late")
	require.NoError(t, os.Mkdir(tomb, 0o755))
	require.Eventually(t, gone(tomb), testHangGuard, time.Millisecond)

	idle := newStagingEnv(t)
	idle.stageFinished("Movies")
	require.NoError(t, idle.j.shutdown(context.Background()))
	idle.j.startOn(idle.dataPath)
	require.Zero(t, idle.prover.barrierCalls())
	require.DirExists(t, idle.classDir("Movies"))
}

// TestWriteAttemptRecordsRejectUnsafeIDs pins the file name guard of every attempt record write.
func TestWriteAttemptRecordsRejectUnsafeIDs(t *testing.T) {
	for _, id := range []string{"../x", "a/b", "", "."} {
		tempDir := t.TempDir()
		require.Error(t, writeAttemptSidecar(tempDir, id, attemptSidecar{}), id)
		require.Error(t, writeCoordinatingRecord(tempDir, id, coordinatingRecord{}), id)
		entries, err := os.ReadDir(tempDir)
		require.NoError(t, err)
		require.Empty(t, entries, id)
	}
}

// TestHandlerWiresRestoreStagingJanitor pins that the scheduler's restore attempt reaches the participant proof and the janitor, and that handler shutdown stops the janitor.
func TestHandlerWiresRestoreStagingJanitor(t *testing.T) {
	m := createManager(nil, nil, newFakeBackend(), nil)
	require.Equal(t, time.Hour, m.janitor.interval)
	require.Nil(t, m.janitor.coordAttempt.get())
	s := newFakeScheduler(nil).scheduler()
	m.SetCoordinatorCanceller(s)
	for _, want := range []string{"", "a1", ""} {
		if want != "" {
			require.Empty(t, s.restorer.lastOp.renew("b1", want, "p", "", ""))
		} else {
			s.restorer.lastOp.reset()
		}
		require.Equal(t, want, m.janitor.coordAttempt.get()())
		require.Equal(t, want, m.restorer.coordAttempt.get()())
	}

	m.StartRestoreStagingJanitor(t.TempDir())
	require.NoError(t, m.Shutdown(context.Background()))
	select {
	case <-m.janitor.done:
	default:
		require.FailNow(t, "janitor still running after handler shutdown")
	}
}
