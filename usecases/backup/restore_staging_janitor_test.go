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
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
)

const (
	janitorBackend  = "s3"
	janitorBucket   = "bkt"
	janitorPath     = "pfx"
	janitorBackupID = "b1"
)

type janitorFixture struct {
	t        *testing.T
	dataPath string
	backend  *modulecapabilities.MockBackupBackend
	provider *fakeBackupBackendProvider
	prover   *fakeProver
	inFlight atomic.Value
	reads    atomic.Int32
	coord    *coordinatorAttempt
	putMu    sync.Mutex
	puts     []attemptFinishedRecord
	putErr   error
	now      time.Time
	j        *restoreStagingJanitor
}

func newJanitorFixture(t *testing.T) *janitorFixture {
	t.Helper()
	f := &janitorFixture{t: t, dataPath: t.TempDir(), prover: &fakeProver{index: 11}, now: time.Now()}
	f.backend = modulecapabilities.NewMockBackupBackend(t)
	f.provider = &fakeBackupBackendProvider{backend: f.backend}
	f.inFlight.Store("")
	f.coord = &coordinatorAttempt{}
	f.j = newRestoreStagingJanitor(logrus.New(), f.provider, f.prover, func() string { return f.inFlight.Load().(string) }, f.coord, &sync.Mutex{}, time.Hour)
	f.j.dataPath = f.dataPath
	f.j.node = "n1"
	f.j.now = func() time.Time { return f.now }
	f.backend.EXPECT().PutObject(mock.Anything, mock.Anything, mock.Anything, janitorBucket, janitorPath, mock.Anything).
		RunAndReturn(func(_ context.Context, backupID, key, _, _ string, raw []byte) error {
			f.putMu.Lock()
			defer f.putMu.Unlock()
			if f.putErr != nil {
				return f.putErr
			}
			require.Equal(t, janitorBackupID, backupID)
			var rec attemptFinishedRecord
			require.NoError(t, json.Unmarshal(raw, &rec))
			require.Equal(t, restoreAttemptKey(rec.AttemptID), key)
			f.puts = append(f.puts, rec)
			return nil
		}).Maybe()
	return f
}

func (f *janitorFixture) putRecords() []attemptFinishedRecord {
	f.putMu.Lock()
	defer f.putMu.Unlock()
	return append([]attemptFinishedRecord(nil), f.puts...)
}

func (f *janitorFixture) coordinating(attemptID, process string) {
	f.t.Helper()
	require.NoError(f.t, writeCoordinatingRecord(f.tempDir(), attemptID, coordinatingRecord{
		BackupID: janitorBackupID, Backend: janitorBackend, Bucket: janitorBucket, Path: janitorPath, Process: process,
	}))
}

func (f *janitorFixture) tempDir() string { return filepath.Join(f.dataPath, TempDirectory) }

func (f *janitorFixture) classDir(cls string) string { return filepath.Join(f.tempDir(), cls) }

func (f *janitorFixture) stage(cls, marker string) {
	f.t.Helper()
	dir := f.classDir(cls)
	require.NoError(f.t, os.MkdirAll(filepath.Join(dir, "movies", "s1"), 0o755))
	require.NoError(f.t, os.WriteFile(filepath.Join(dir, "movies", "s1", "seg.db"), []byte("data"), 0o644))
	if marker != "" {
		require.NoError(f.t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte(marker), 0o644))
	}
}

func (f *janitorFixture) sidecar(attemptID, backupID string) {
	f.t.Helper()
	require.NoError(f.t, writeAttemptSidecar(f.tempDir(), attemptID, attemptSidecar{
		BackupID: backupID, Backend: janitorBackend, Bucket: janitorBucket, Path: janitorPath, CreatedAt: time.Now().UTC(),
	}))
	past := f.now.Add(-time.Hour)
	require.NoError(f.t, os.Chtimes(sidecarPath(f.tempDir(), attemptID), past, past))
}

func (f *janitorFixture) finished(backupID, attemptID string, rec *attemptFinishedRecord, err error) {
	f.t.Helper()
	var raw []byte
	if rec != nil {
		var merr error
		raw, merr = json.Marshal(rec)
		require.NoError(f.t, merr)
	}
	if rec == nil && err == nil {
		err = backup.NewErrNotFound(errors.New("no finished record"))
	}
	f.backend.EXPECT().GetObject(mock.Anything, backupID, restoreAttemptKey(attemptID), janitorBucket, janitorPath).
		RunAndReturn(func(context.Context, string, string, string, string) ([]byte, error) {
			f.reads.Add(1)
			for _, put := range f.putRecords() {
				if put.AttemptID == attemptID {
					return json.Marshal(put)
				}
			}
			return raw, err
		}).Maybe()
}

func finishedRec(attemptID string) *attemptFinishedRecord {
	return &attemptFinishedRecord{AttemptID: attemptID, Status: backup.Success}
}

// TestRestoreStagingJanitor_DeletionMatrix pins that only a backend-verified ended attempt with a successful barrier loses its staging.
func TestRestoreStagingJanitor_DeletionMatrix(t *testing.T) {
	tests := []struct {
		name        string
		marker      string
		noSidecar   bool
		traversal   bool
		finished    *attemptFinishedRecord
		readErr     error
		providerErr error
		barrierErr  error
		inFlight    string
		record      string
		coord       func() string
		wantRemoved bool
		wantProofs  int
	}{
		{name: "finished by its coordinator", marker: "a1", finished: finishedRec("a1"), wantRemoved: true, wantProofs: 1},
		{name: "no finished object", marker: "a1"},
		{name: "finished object of another attempt", marker: "a1", finished: finishedRec("a9")},
		{name: "backend read error", marker: "a1", readErr: errors.New("timeout")},
		{name: "backend not enabled", marker: "a1", providerErr: errors.New("no module")},
		{name: "legacy dir without marker", finished: finishedRec("a1")},
		{name: "no sidecar", marker: "a1", noSidecar: true, finished: finishedRec("a1")},
		{name: "unsafe marker", marker: "../a1", noSidecar: true, traversal: true, finished: finishedRec("../a1")},
		{name: "barrier error", marker: "a1", finished: finishedRec("a1"), barrierErr: errors.New("unknown query type"), wantProofs: 1},
		{name: "attempt in flight", marker: "a1", finished: finishedRec("a1"), inFlight: "a1"},
		{name: "coordinated here by a process that is gone", marker: "a1", record: "gone", wantRemoved: true, wantProofs: 1},
		{name: "coordinated here and still running", marker: "a1", record: "this", coord: func() string { return "a1" }},
		{name: "coordinated here, coordinator moved on", marker: "a1", record: "this", coord: func() string { return "" }, wantRemoved: true, wantProofs: 1},
		{name: "coordinated here, coordinator not wired", marker: "a1", record: "this"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newJanitorFixture(t)
			f.stage("Movies", tc.marker)
			if !tc.noSidecar {
				f.sidecar("a1", janitorBackupID)
			}
			if tc.traversal {
				raw, err := json.Marshal(attemptSidecar{BackupID: janitorBackupID, Backend: janitorBackend, Bucket: janitorBucket, Path: janitorPath})
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(f.tempDir(), "a1"+sidecarExt), raw, 0o644))
			}
			switch tc.record {
			case "gone":
				f.coordinating("a1", "an-earlier-process")
			case "this":
				f.coordinating("a1", processIncarnation)
			default:
			}
			if tc.coord != nil {
				f.coord.set(tc.coord)
			}
			f.finished(janitorBackupID, "a1", tc.finished, tc.readErr)
			f.finished(janitorBackupID, "../a1", tc.finished, tc.readErr)
			f.provider.err = tc.providerErr
			f.prover.barrierErr = tc.barrierErr
			f.inFlight.Store(tc.inFlight)

			f.j.runOnce(context.Background())

			if tc.wantRemoved {
				require.NoDirExists(t, f.classDir("Movies"))
			} else {
				require.FileExists(t, filepath.Join(f.classDir("Movies"), "movies", "s1", "seg.db"))
			}
			require.Equal(t, tc.wantProofs, f.prover.barrierCalls())
		})
	}
}

// TestRestoreStagingJanitor_BarrierBeforeRemoval pins that the local apply wait completes before the dir is removed.
func TestRestoreStagingJanitor_BarrierBeforeRemoval(t *testing.T) {
	f := newJanitorFixture(t)
	f.stage("Movies", "a1")
	f.sidecar("a1", janitorBackupID)
	f.finished(janitorBackupID, "a1", finishedRec("a1"), nil)
	var existedDuringWait bool
	f.prover.onWait = func() error {
		_, err := os.Stat(f.classDir("Movies"))
		existedDuringWait = err == nil
		return nil
	}

	f.j.runOnce(context.Background())

	require.True(t, existedDuringWait)
	require.Equal(t, []uint64{11}, f.prover.waits)
	require.NoDirExists(t, f.classDir("Movies"))
}

// TestRestoreStagingJanitor_PendingEntryAppliesDuringProof pins that a RESTORE_CLASS applied during the wait adopts the staging first.
func TestRestoreStagingJanitor_PendingEntryAppliesDuringProof(t *testing.T) {
	f := newJanitorFixture(t)
	f.stage("Movies", "a1")
	f.sidecar("a1", janitorBackupID)
	f.finished(janitorBackupID, "a1", finishedRec("a1"), nil)
	f.prover.onWait = func() error {
		return RestoreClassDir(f.dataPath)("Movies")
	}

	f.j.runOnce(context.Background())

	got, err := os.ReadFile(filepath.Join(f.dataPath, "movies", "s1", "seg.db"))
	require.NoError(t, err)
	require.Equal(t, "data", string(got))
	require.NoDirExists(t, f.classDir("Movies"))
}

// TestRestoreStagingJanitor_ProvesPerRemovedDir pins a fresh barrier for every dead dir.
func TestRestoreStagingJanitor_ProvesPerRemovedDir(t *testing.T) {
	f := newJanitorFixture(t)
	for _, cls := range []string{"Movies", "Books", "Songs"} {
		f.stage(cls, "a1")
	}
	f.sidecar("a1", janitorBackupID)
	f.finished(janitorBackupID, "a1", finishedRec("a1"), nil)

	f.j.runOnce(context.Background())

	require.Equal(t, 3, f.prover.barrierCalls())
	for _, cls := range []string{"Movies", "Books", "Songs"} {
		require.NoDirExists(t, f.classDir(cls))
	}
}

// TestRestoreStagingJanitor_BarrierAfterEachFinishedCheck pins that a dir whose attempt is proven finished after an earlier barrier is applied before removal.
func TestRestoreStagingJanitor_BarrierAfterEachFinishedCheck(t *testing.T) {
	tests := []struct {
		name          string
		first, second string
	}{
		{name: "second attempt finished after the first barrier", first: "a1", second: "a2"},
		{name: "first attempt coordinated here by a process that is gone", first: "a3", second: "a2"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newJanitorFixture(t)
			f.stage("Books", tc.first)
			f.stage("Movies", tc.second)
			f.sidecar(tc.first, janitorBackupID)
			f.sidecar(tc.second, janitorBackupID)
			if tc.first == "a3" {
				f.coordinating("a3", "an-earlier-process")
			}
			f.finished(janitorBackupID, tc.first, finishedRec(tc.first), nil)
			raw, err := json.Marshal(finishedRec(tc.second))
			require.NoError(t, err)
			f.backend.EXPECT().GetObject(mock.Anything, janitorBackupID, restoreAttemptKey(tc.second), janitorBucket, janitorPath).
				RunAndReturn(func(context.Context, string, string, string, string) ([]byte, error) {
					if f.prover.barrierCalls() == 0 {
						return nil, backup.NewErrNotFound(errors.New("not finished yet"))
					}
					return raw, nil
				}).Maybe()
			var waits atomic.Int32
			f.prover.onWait = func() error {
				if waits.Add(1) == 2 {
					return RestoreClassDir(f.dataPath)("Movies")
				}
				return nil
			}

			f.j.runOnce(context.Background())

			got, err := os.ReadFile(filepath.Join(f.dataPath, "movies", "s1", "seg.db"))
			require.NoError(t, err, "the RESTORE_CLASS of Movies lost its staged data")
			require.Equal(t, "data", string(got))
			require.NoDirExists(t, f.classDir("Books"))
			require.NoDirExists(t, f.classDir("Movies"))
			require.Equal(t, 2, f.prover.barrierCalls())
		})
	}
}

// TestRestoreStagingJanitor_BarrierFollowsFinishedCheck pins that a barrier taken before the finished check never covers the dir.
func TestRestoreStagingJanitor_BarrierFollowsFinishedCheck(t *testing.T) {
	f := newJanitorFixture(t)
	f.stage("Movies", "a1")
	f.sidecar("a1", janitorBackupID)
	raw, err := json.Marshal(finishedRec("a1"))
	require.NoError(t, err)
	race := &commitRace{}
	f.backend.EXPECT().GetObject(mock.Anything, janitorBackupID, restoreAttemptKey("a1"), janitorBucket, janitorPath).
		RunAndReturn(func(context.Context, string, string, string, string) ([]byte, error) { return race.finishedObject(raw) }).Maybe()
	f.prover.onBarrier = race.barrier
	f.prover.onWaitIdx = func(idx uint64) error {
		if idx < 2 {
			return nil
		}
		return RestoreClassDir(f.dataPath)("Movies")
	}

	f.j.runOnce(context.Background())
	f.j.runOnce(context.Background())

	got, err := os.ReadFile(filepath.Join(f.dataPath, "movies", "s1", "seg.db"))
	require.NoError(t, err, "the RESTORE_CLASS of Movies lost its staged data")
	require.Equal(t, "data", string(got))
	require.NoDirExists(t, f.classDir("Movies"))
}

// TestRestoreStagingJanitor_RechecksUnderLock pins that a dir changed between the proof and the lock is kept.
func TestRestoreStagingJanitor_RechecksUnderLock(t *testing.T) {
	tests := []struct {
		name       string
		change     func(f *janitorFixture)
		wantMarker string
	}{
		{name: "marker swapped", change: func(f *janitorFixture) {
			require.NoError(f.t, os.WriteFile(filepath.Join(f.classDir("Movies"), stagingMarkerFile), []byte("a9"), 0o644))
		}, wantMarker: "a9"},
		{name: "attempt became in flight", change: func(f *janitorFixture) { f.inFlight.Store("a1") }, wantMarker: "a1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newJanitorFixture(t)
			f.stage("Movies", "a1")
			f.sidecar("a1", janitorBackupID)
			f.finished(janitorBackupID, "a1", finishedRec("a1"), nil)
			f.j.afterProof = func() { tc.change(f) }

			f.j.runOnce(context.Background())

			marker, err := os.ReadFile(filepath.Join(f.classDir("Movies"), stagingMarkerFile))
			require.NoError(t, err)
			require.Equal(t, tc.wantMarker, string(marker))
			require.FileExists(t, filepath.Join(f.classDir("Movies"), "movies", "s1", "seg.db"))
		})
	}
}

// TestRestoreStagingJanitor_StopsBetweenDirsOnShutdown pins that a cancelled run touches no further dir.
func TestRestoreStagingJanitor_StopsBetweenDirsOnShutdown(t *testing.T) {
	f := newJanitorFixture(t)
	f.stage("Books", "a1")
	f.stage("Movies", "a1")
	f.sidecar("a1", janitorBackupID)
	f.finished(janitorBackupID, "a1", finishedRec("a1"), nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.j.afterProof = cancel

	f.j.runOnce(ctx)

	require.NoDirExists(t, f.classDir("Books"))
	require.DirExists(t, f.classDir("Movies"))
	require.EqualValues(t, 1, f.reads.Load())
	require.FileExists(t, sidecarPath(f.tempDir(), "a1"))
}

// TestRestoreStagingJanitor_ShutdownWaitsForRun pins that shutdown returns only after the current run ends.
func TestRestoreStagingJanitor_ShutdownWaitsForRun(t *testing.T) {
	f := newJanitorFixture(t)
	f.stage("Movies", "a1")
	f.sidecar("a1", janitorBackupID)
	f.finished(janitorBackupID, "a1", finishedRec("a1"), nil)
	inWait := make(chan struct{})
	release := make(chan struct{})
	f.prover.onWait = func() error {
		close(inWait)
		<-release
		return nil
	}
	f.j.startOn(f.dataPath)
	select {
	case <-inWait:
	case <-time.After(testHangGuard):
		require.FailNow(t, "janitor run never reached the proof")
	}

	expired, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, f.j.shutdown(expired), context.Canceled, "shutdown must not report done while a run is in progress")
	close(release)
	require.NoError(t, f.j.shutdown(boundedCtx(t)))
}

// TestRestoreStagingJanitor_StartAfterShutdownIsNoop pins that a janitor shut down before start never runs.
func TestRestoreStagingJanitor_StartAfterShutdownIsNoop(t *testing.T) {
	f := newJanitorFixture(t)
	f.stage("Movies", "a1")
	f.sidecar("a1", janitorBackupID)
	f.finished(janitorBackupID, "a1", finishedRec("a1"), nil)

	require.NoError(t, f.j.shutdown(context.Background()))
	f.j.startOn(f.dataPath)

	require.Zero(t, f.prover.barrierCalls())
	require.DirExists(t, f.classDir("Movies"))
}

// TestRestoreStagingJanitor_RunsPeriodically pins a boot run followed by interval runs.
func TestRestoreStagingJanitor_RunsPeriodically(t *testing.T) {
	f := newJanitorFixture(t)
	ticks := make(chan time.Time)
	var interval time.Duration
	f.j.newTicker = func(d time.Duration) (<-chan time.Time, func()) {
		interval = d
		return ticks, func() {}
	}
	f.sidecar("a1", janitorBackupID)
	f.finished(janitorBackupID, "a1", finishedRec("a1"), nil)
	f.stage("Movies", "a1")
	f.j.startOn(f.dataPath)
	require.Eventually(t, func() bool { _, err := os.Stat(f.classDir("Movies")); return os.IsNotExist(err) }, testHangGuard, time.Millisecond)

	f.stage("Movies", "a1")
	require.NoError(t, writeAttemptSidecar(f.tempDir(), "a1", attemptSidecar{BackupID: janitorBackupID, Backend: janitorBackend, Bucket: janitorBucket, Path: janitorPath}))
	select {
	case ticks <- f.now:
	case <-time.After(testHangGuard):
		require.FailNow(t, "janitor never waited for its next interval")
	}
	require.Eventually(t, func() bool { _, err := os.Stat(f.classDir("Movies")); return os.IsNotExist(err) }, testHangGuard, time.Millisecond)
	require.NoError(t, f.j.shutdown(boundedCtx(t)))
	require.Equal(t, time.Hour, interval)
}

// TestRestoreStagingJanitor_CollectsSidecars pins which sidecars a run removes.
func TestRestoreStagingJanitor_CollectsSidecars(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(f *janitorFixture)
		inFlight string
		file     string
		wantKept bool
	}{
		{name: "unreferenced", setup: func(f *janitorFixture) { f.sidecar("a1", janitorBackupID) }, file: "a1.json"},
		{name: "referenced by a kept dir", setup: func(f *janitorFixture) {
			f.sidecar("a1", janitorBackupID)
			f.stage("Movies", "a1")
			f.finished(janitorBackupID, "a1", nil, nil)
		}, file: "a1.json", wantKept: true},
		{name: "dir reclaimed in the same run", setup: func(f *janitorFixture) {
			f.sidecar("a1", janitorBackupID)
			f.stage("Movies", "a1")
			f.finished(janitorBackupID, "a1", finishedRec("a1"), nil)
		}, file: "a1.json"},
		{name: "in flight attempt", setup: func(f *janitorFixture) { f.sidecar("a1", janitorBackupID) }, inFlight: "a1", file: "a1.json", wantKept: true},
		{name: "written during the run", setup: func(f *janitorFixture) {
			f.sidecar("a1", janitorBackupID)
			future := f.now.Add(time.Hour)
			require.NoError(f.t, os.Chtimes(sidecarPath(f.tempDir(), "a1"), future, future))
		}, file: "a1.json", wantKept: true},
		{name: "stale temp file", setup: func(f *janitorFixture) { f.tempFile("a1.123.tmp") }, file: "a1.123.tmp"},
		{name: "temp file stamped just before the run", setup: func(f *janitorFixture) {
			f.tempFile("a1.123.tmp")
			f.stamp("a1.123.tmp", f.now.Add(-time.Second))
		}, file: "a1.123.tmp", wantKept: true},
		{name: "sidecar stamped just before the run", setup: func(f *janitorFixture) {
			f.sidecar("a1", janitorBackupID)
			f.stamp("a1.json", f.now.Add(-time.Second))
		}, file: "a1.json", wantKept: true},
		{name: "temp file while an attempt is in flight", setup: func(f *janitorFixture) { f.tempFile("a2.123.tmp") }, inFlight: "a2", file: "a2.123.tmp", wantKept: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newJanitorFixture(t)
			tc.setup(f)
			f.inFlight.Store(tc.inFlight)

			f.j.runOnce(context.Background())

			p := filepath.Join(f.tempDir(), stagingSidecarDir, tc.file)
			if tc.wantKept {
				require.FileExists(t, p)
			} else {
				require.NoFileExists(t, p)
			}
		})
	}
}

func (f *janitorFixture) stamp(name string, at time.Time) {
	f.t.Helper()
	require.NoError(f.t, os.Chtimes(filepath.Join(f.tempDir(), stagingSidecarDir, name), at, at))
}

func (f *janitorFixture) tempFile(name string) {
	f.t.Helper()
	dir := filepath.Join(f.tempDir(), stagingSidecarDir)
	require.NoError(f.t, os.MkdirAll(dir, 0o755))
	p := filepath.Join(dir, name)
	require.NoError(f.t, os.WriteFile(p, []byte("{"), 0o644))
	past := f.now.Add(-time.Hour)
	require.NoError(f.t, os.Chtimes(p, past, past))
}

// TestWriteAttemptSidecar pins the atomic sidecar round trip and the file name guard.
func TestWriteAttemptSidecar(t *testing.T) {
	tests := []struct {
		name      string
		attemptID string
		wantErr   bool
	}{
		{name: "uuid", attemptID: "3f1c2b9e-8a7d-4c1e-9b2a-6d5e4f3a2b1c"},
		{name: "traversal", attemptID: "../x", wantErr: true},
		{name: "separator", attemptID: "a/b", wantErr: true},
		{name: "empty", attemptID: "", wantErr: true},
		{name: "reserved dot", attemptID: ".", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			want := attemptSidecar{BackupID: "b1", Backend: "s3", Bucket: "bkt", Path: "pfx", CreatedAt: time.Now().UTC().Truncate(time.Second)}
			err := writeAttemptSidecar(tempDir, tc.attemptID, want)
			if tc.wantErr {
				require.Error(t, err)
				require.NoDirExists(t, filepath.Join(tempDir, stagingSidecarDir))
				return
			}
			require.NoError(t, err)
			got, err := readAttemptSidecar(tempDir, tc.attemptID)
			require.NoError(t, err)
			require.Equal(t, want, got)
			entries, err := os.ReadDir(filepath.Join(tempDir, stagingSidecarDir))
			require.NoError(t, err)
			require.Len(t, entries, 1)
		})
	}
}

// TestHandlerShutdownStopsRestoreStagingJanitor pins that the handler starts the janitor and its shutdown waits for it.
func TestHandlerShutdownStopsRestoreStagingJanitor(t *testing.T) {
	m := createManager(nil, nil, newFakeBackend(), nil)
	require.Equal(t, time.Hour, m.janitor.interval)
	m.StartRestoreStagingJanitor(t.TempDir())

	require.NoError(t, m.Shutdown(context.Background()))
	select {
	case <-m.janitor.done:
	default:
		require.FailNow(t, "janitor still running after handler shutdown")
	}
}

// TestRestoreStagingJanitor_CancelRacingFinalizeKeepsStaging pins that a CANCELED status written while the coordinator still submits never lets the janitor remove staging a later entry adopts.
func TestRestoreStagingJanitor_CancelRacingFinalizeKeepsStaging(t *testing.T) {
	f := newJanitorFixture(t)
	f.stage("Movies", "a1")
	f.sidecar("a1", janitorBackupID)
	f.finished(janitorBackupID, "a1", nil, nil)

	f.j.runOnce(context.Background())

	require.NoError(t, RestoreClassDir(f.dataPath)("Movies"))
	got, err := os.ReadFile(filepath.Join(f.dataPath, "movies", "s1", "seg.db"))
	require.NoError(t, err)
	require.Equal(t, "data", string(got))
	require.Zero(t, f.prover.barrierCalls())
}

// TestRestoreStagingJanitor_RecoversCrashedCoordinator pins that attempts this node coordinated in a process that is gone are finished, so their staging is reclaimed.
func TestRestoreStagingJanitor_RecoversCrashedCoordinator(t *testing.T) {
	tests := []struct {
		name        string
		process     string
		coord       func() string
		existing    *attemptFinishedRecord
		readErr     error
		putErr      error
		wantPut     bool
		wantRecord  bool
		wantReclaim bool
	}{
		{name: "crashed coordinator", process: "an-earlier-process", wantPut: true, wantReclaim: true},
		{name: "crashed after its finished object", process: "an-earlier-process", existing: &attemptFinishedRecord{AttemptID: "a1", Status: backup.Success}, wantReclaim: true},
		{name: "finished object unreadable", process: "an-earlier-process", readErr: errors.New("timeout"), wantRecord: true, wantReclaim: true},
		{name: "finished object unwritable", process: "an-earlier-process", putErr: errors.New("denied"), wantRecord: true, wantReclaim: true},
		{name: "this process still coordinates it", process: processIncarnation, coord: func() string { return "a1" }, wantRecord: true},
		{name: "this process moved on", process: processIncarnation, coord: func() string { return "" }, wantPut: true, wantReclaim: true},
		{name: "this process, coordinator not wired", process: processIncarnation, wantRecord: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newJanitorFixture(t)
			f.stage("Movies", "a1")
			f.sidecar("a1", janitorBackupID)
			f.coordinating("a1", tc.process)
			if tc.coord != nil {
				f.coord.set(tc.coord)
			}
			f.finished(janitorBackupID, "a1", tc.existing, tc.readErr)
			f.putErr = tc.putErr

			f.j.runOnce(context.Background())

			if tc.wantPut {
				puts := f.putRecords()
				require.Len(t, puts, 1)
				require.Equal(t, "a1", puts[0].AttemptID)
				require.Equal(t, backup.Failed, puts[0].Status)
				require.Equal(t, "n1", puts[0].Coordinator)
			} else {
				require.Empty(t, f.putRecords())
			}
			if tc.wantRecord {
				require.FileExists(t, coordinatingPath(f.tempDir(), "a1"))
			} else {
				require.NoFileExists(t, coordinatingPath(f.tempDir(), "a1"))
			}
			if tc.wantReclaim {
				require.NoDirExists(t, f.classDir("Movies"))
			} else {
				require.DirExists(t, f.classDir("Movies"))
			}
		})
	}
}

// TestRestoreStagingJanitor_RecoversRetriedBackupAfterCrash pins that a crashed attempt is finished by its own object even after a same-id retry replaced the restore descriptor.
func TestRestoreStagingJanitor_RecoversRetriedBackupAfterCrash(t *testing.T) {
	f := newJanitorFixture(t)
	f.stage("Movies", "a1")
	f.sidecar("a1", janitorBackupID)
	f.coordinating("a1", "an-earlier-process")
	f.finished(janitorBackupID, "a1", nil, nil)
	f.finished(janitorBackupID, "a2", finishedRec("a2"), nil)

	f.j.runOnce(context.Background())

	require.NoDirExists(t, f.classDir("Movies"))
	require.NoFileExists(t, coordinatingPath(f.tempDir(), "a1"))
}

// TestRestoreStagingJanitor_CollectsCoordinatingTempFiles pins that only an old leftover of an atomic record write is removed.
func TestRestoreStagingJanitor_CollectsCoordinatingTempFiles(t *testing.T) {
	f := newJanitorFixture(t)
	dir := filepath.Join(f.tempDir(), coordinatingDir)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	stale := filepath.Join(dir, "a1.123.tmp")
	fresh := filepath.Join(dir, "a2.456.tmp")
	require.NoError(t, os.WriteFile(stale, []byte("{"), 0o644))
	require.NoError(t, os.WriteFile(fresh, []byte("{"), 0o644))
	past := f.now.Add(-time.Hour)
	require.NoError(t, os.Chtimes(stale, past, past))

	f.j.runOnce(context.Background())

	require.NoFileExists(t, stale)
	require.FileExists(t, fresh)
}

// TestRestoreStagingJanitor_SkipsReservedDirs pins that the sidecar and coordinating dirs are never treated as class staging.
func TestRestoreStagingJanitor_SkipsReservedDirs(t *testing.T) {
	f := newJanitorFixture(t)
	logger, hook := logrustest.NewNullLogger()
	f.j.logger = logger
	f.coordinating("a1", processIncarnation)
	f.sidecar("a1", janitorBackupID)

	f.j.runOnce(context.Background())

	for _, e := range hook.AllEntries() {
		require.NotContains(t, e.Message, "keep restore staging dir")
	}
	require.FileExists(t, coordinatingPath(f.tempDir(), "a1"))
}
