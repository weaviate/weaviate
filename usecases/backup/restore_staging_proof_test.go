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
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
	modeJanitor = "janitor"
	modeReset   = "no local shard"
	modePrepare = "class staged"
)

var allModes = []string{modeReset, modePrepare, modeJanitor}

func stageClass(t *testing.T, tempDir, cls, marker string) string {
	t.Helper()
	seg := filepath.Join(tempDir, cls, strings.ToLower(cls), "s1", "seg.db")
	require.NoError(t, os.MkdirAll(filepath.Dir(seg), 0o755))
	require.NoError(t, os.WriteFile(seg, []byte(cls), 0o644))
	if marker != "-" {
		require.NoError(t, os.WriteFile(filepath.Join(tempDir, cls, stagingMarkerFile), []byte(marker), 0o644))
	}
	return seg
}

func servingBackend(t *testing.T, dataPath string) *modulecapabilities.MockBackupBackend {
	b := modulecapabilities.NewMockBackupBackend(t)
	b.EXPECT().SourceDataPath().Return(dataPath).Maybe()
	served := tarOfEntries(t, "movies/s1/other.db")
	b.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _, _, _, _ string, w io.WriteCloser) (int64, error) {
			defer w.Close()
			return io.Copy(w, bytes.NewReader(served))
		}).Maybe()
	return b
}

// stagingEnv drives the janitor and a new attempt's writer over the same staging, backend and prover.
type stagingEnv struct {
	t        *testing.T
	dataPath string
	root     string
	backend  *modulecapabilities.MockBackupBackend
	provider *fakeBackupBackendProvider
	prover   *fakeProver
	coord    *coordinatorAttempt
	mu       *sync.Mutex
	proof    *stagingProof
	j        *restoreStagingJanitor
	logs     *logrustest.Hook
	inFlight atomic.Value
	reads    atomic.Int32
	objMu    sync.Mutex
	objects  map[string]func() ([]byte, error)
	puts     [][]byte
	putErr   error
	now      time.Time
}

func newStagingEnv(t *testing.T) *stagingEnv {
	t.Helper()
	e := &stagingEnv{t: t, dataPath: t.TempDir(), prover: &fakeProver{index: 7}, coord: &coordinatorAttempt{}, mu: &sync.Mutex{}, now: time.Now()}
	e.root, e.objects = filepath.Join(e.dataPath, TempDirectory), map[string]func() ([]byte, error){}
	e.backend = servingBackend(t, e.dataPath)
	e.provider = &fakeBackupBackendProvider{backend: e.backend}
	e.proof = newStagingProof(e.prover, e.provider, e.coord).withFinishWait(0, 0)
	e.inFlight.Store("")
	var logger *logrus.Logger
	logger, e.logs = logrustest.NewNullLogger()
	e.j = newRestoreStagingJanitor(logger, e.provider, e.prover, func() string { return e.inFlight.Load().(string) }, e.coord, e.mu, time.Hour)
	e.j.dataPath = e.dataPath
	e.backend.EXPECT().GetObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(e.getObject).Maybe()
	e.backend.EXPECT().PutObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(e.putObject).Maybe()
	return e
}

func (e *stagingEnv) getObject(_ context.Context, backupID, key, bucket, path string) ([]byte, error) {
	e.reads.Add(1)
	e.objMu.Lock()
	read := e.objects[backupID+"/"+bucket+"/"+path+"/"+key]
	e.objMu.Unlock()
	if read == nil {
		return notFinished(nil)
	}
	return read()
}

func (e *stagingEnv) putObject(_ context.Context, backupID, key, bucket, path string, raw []byte) error {
	e.objMu.Lock()
	defer e.objMu.Unlock()
	if e.putErr == nil {
		e.puts = append(e.puts, raw)
		e.objects[backupID+"/"+bucket+"/"+path+"/"+key] = func() ([]byte, error) { return raw, nil }
	}
	return e.putErr
}

func (e *stagingEnv) finished(attemptID string, read func(raw []byte) ([]byte, error)) {
	raw, err := json.Marshal(&attemptFinishedRecord{AttemptID: attemptID, Status: backup.Success})
	require.NoError(e.t, err)
	e.objMu.Lock()
	defer e.objMu.Unlock()
	e.objects["b0/bkt/pfx/restore_attempts/"+attemptID+".json"] = func() ([]byte, error) { return read(raw) }
}

func (e *stagingEnv) stage(cls, marker string) string { return stageClass(e.t, e.root, cls, marker) }

func (e *stagingEnv) classDir(cls string) string { return filepath.Join(e.root, cls) }

func (e *stagingEnv) sidecar(attemptID string) {
	e.t.Helper()
	raw, err := json.Marshal(attemptSidecar{BackupID: "b0", Backend: "s3", Bucket: "bkt", Path: "pfx", CreatedAt: e.now.UTC()})
	require.NoError(e.t, err)
	p := sidecarPath(e.root, attemptID)
	require.NoError(e.t, os.MkdirAll(filepath.Dir(p), 0o755))
	require.NoError(e.t, os.WriteFile(p, raw, 0o644))
	past := e.now.Add(-time.Hour)
	require.NoError(e.t, os.Chtimes(p, past, past))
}

func (e *stagingEnv) coordinating(attemptID, process string) {
	e.t.Helper()
	require.NoError(e.t, writeCoordinatingRecord(e.root, attemptID, coordinatingRecord{BackupID: "b0", Backend: "s3", Bucket: "bkt", Path: "pfx", Process: process}))
}

func (e *stagingEnv) stageFinished(classes ...string) {
	for _, cls := range classes {
		e.stage(cls, "a1")
	}
	e.sidecar("a1")
	e.finished("a1", found)
}

func (e *stagingEnv) writer(attemptID string) *fileWriter {
	return newFileWriter(nil, nodeStore{objectStore: objectStore{backend: e.backend, backupId: "cur/n1", node: "n1"}}, logrus.New()).
		withAttemptID(attemptID).withStagingLock(e.mu).withStagingProof(e.proof)
}

func (e *stagingEnv) write(fw *fileWriter, cls string, staged bool) error {
	desc := &backup.ClassDescriptor{Name: cls, Chunks: map[int32][]string{0: {"s1"}}}
	if staged {
		desc.Shards = []*backup.ShardDescriptor{{Name: "s1", Node: "n1"}}
	}
	return fw.Write(context.Background(), desc, cls, "", "", backup.CompressionNone)
}

// reclaim runs the janitor once, or has attempt a2 write each class.
func (e *stagingEnv) reclaim(mode string, classes ...string) error {
	if mode == modeJanitor {
		e.j.runOnce(context.Background())
		return nil
	}
	var errs []error
	for _, cls := range classes {
		errs = append(errs, e.write(e.writer("a2"), cls, mode == modePrepare))
	}
	return errors.Join(errs...)
}

func (e *stagingEnv) applyRestore(cls string) error { return RestoreClassDir(e.dataPath)(cls) }

func (e *stagingEnv) requireAdopted(cls string) {
	e.t.Helper()
	got, err := os.ReadFile(filepath.Join(e.dataPath, strings.ToLower(cls), "s1", "seg.db"))
	require.NoError(e.t, err, "the RESTORE_CLASS of %s lost its staged data", cls)
	require.Equal(e.t, cls, string(got))
}

func found(raw []byte) ([]byte, error) { return raw, nil }

func notFinished([]byte) ([]byte, error) {
	return nil, backup.NewErrNotFound(errors.New("no finished record"))
}

// TestStagingReclaim_ProofMatrix pins when the janitor removes, and a new attempt resets, staging it does not own.
func TestStagingReclaim_ProofMatrix(t *testing.T) {
	const (
		kept        = "kept"
		keptProven  = "kept after a barrier"
		removed     = "removed after a barrier"
		removedFree = "removed without a barrier"
	)
	errBarrier := errors.New("no leader")
	finishedAs := func(id string) func([]byte) ([]byte, error) {
		return func([]byte) ([]byte, error) { return json.Marshal(attemptFinishedRecord{AttemptID: id}) }
	}
	failRead := func([]byte) ([]byte, error) { return nil, errors.New("timeout") }
	tests := []struct {
		name                             string
		attempt, marker                  string
		noSidecar, corruptSidecar, noDir bool
		read                             func([]byte) ([]byte, error)
		providerErr, barrierErr, waitErr error
		noProver, noBackends, adopt      bool
		inFlight, record                 string
		coord                            func() string
		putErr                           error
		janitor, writer, wantErr         string
		wantPut, recordGone              bool
	}{
		{name: "finished by its coordinator", read: found, janitor: removed, writer: removed},
		{name: "pending entry applies during the proof", read: found, adopt: true, janitor: removed, writer: removed},
		{name: "not finished", janitor: kept, writer: kept, wantErr: `it belongs to backup "b0": restore attempt "a1" has not been finished by its coordinator; remove the dir if that restore is no longer running`},
		{name: "finished object of another attempt", read: finishedAs("a9"), janitor: kept, writer: kept, wantErr: "has not been finished"},
		{name: "backend read error", read: failRead, janitor: kept, writer: kept, wantErr: "timeout"},
		{name: "backend internal error", read: func([]byte) ([]byte, error) { return nil, backup.NewErrInternal(errors.New("disk")) }, janitor: kept, writer: kept, wantErr: "disk"},
		{name: "wrapped not found", read: func([]byte) ([]byte, error) {
			return nil, errors.Join(errors.New("ctx"), backup.NewErrNotFound(errors.New("gone")))
		}, janitor: kept, writer: kept, wantErr: "has not been finished"},
		{name: "corrupt finished object", read: func([]byte) ([]byte, error) { return []byte("{"), nil }, janitor: kept, writer: kept, wantErr: "decode finished record"},
		{name: "backend not enabled", read: found, providerErr: errors.New("no module"), janitor: kept, writer: kept, wantErr: "no module"},
		{name: "no backends", read: found, noBackends: true, janitor: kept, writer: kept, wantErr: "no backup backend"},
		{name: "no sidecar", read: found, noSidecar: true, janitor: kept, writer: removed},
		{name: "unreadable sidecar", read: found, noSidecar: true, corruptSidecar: true, janitor: kept, writer: kept, wantErr: "read sidecar"},
		{name: "unmarked dir", marker: "-", janitor: kept, writer: removed},
		{name: "unsafe marker", marker: "../a1", read: found, janitor: kept, writer: removed},
		{name: "empty marker of an attempt without id", attempt: "-", marker: "empty", barrierErr: errBarrier, janitor: kept, writer: keptProven, wantErr: "no leader"},
		{name: "own marker", marker: "a2", barrierErr: errBarrier, writer: removedFree},
		{name: "missing dir", noDir: true, barrierErr: errBarrier, writer: removedFree},
		{name: "barrier error", read: found, barrierErr: errBarrier, janitor: keptProven, writer: keptProven, wantErr: "a committed restore may still need it: leader applied index barrier: no leader"},
		{name: "wait error", read: found, waitErr: context.DeadlineExceeded, janitor: keptProven, writer: keptProven, wantErr: "wait for local apply of index 7"},
		{name: "no prover", read: found, noProver: true, janitor: kept, writer: kept, wantErr: errNoAppliedIndexProver.Error()},
		{name: "attempt in flight", read: found, inFlight: "a1", janitor: kept},
		{name: "coordinated by a process that is gone", record: "gone", coord: func() string { return "a1" }, janitor: removed, writer: removed, wantPut: true, recordGone: true},
		{name: "gone coordinator, finished object exists", record: "gone", read: found, janitor: removed, writer: removed, recordGone: true},
		{name: "gone coordinator, finished object unreadable", record: "gone", read: failRead, janitor: removed, writer: removed},
		{name: "gone coordinator, finished object unwritable", record: "gone", putErr: errors.New("denied"), janitor: removed, writer: removed},
		{name: "gone coordinator, no backends", record: "gone", noBackends: true, janitor: removed, writer: removed},
		{name: "coordinated here and still running", record: "this", coord: func() string { return "a1" }, janitor: kept, writer: kept, wantErr: "has not been finished"},
		{name: "coordinated here, coordinator runs another attempt", record: "this", coord: func() string { return "a3" }, janitor: removed, writer: removed, wantPut: true, recordGone: true},
		{name: "coordinated here, coordinator moved on", record: "this", coord: func() string { return "" }, janitor: removed, writer: removed, wantPut: true, recordGone: true},
		{name: "coordinated here, coordinator not wired", record: "this", janitor: kept, writer: kept, wantErr: "has not been finished"},
	}
	for _, tc := range tests {
		for _, mode := range allModes {
			want := map[bool]string{true: tc.janitor, false: tc.writer}[mode == modeJanitor]
			if want == "" {
				continue
			}
			t.Run(tc.name+", "+mode, func(t *testing.T) {
				e := newStagingEnv(t)
				marker := strings.TrimSuffix(cmp.Or(tc.marker, "a1"), "empty")
				seg := filepath.Join(e.classDir("Movies"), "movies", "s1", "seg.db")
				if !tc.noDir {
					e.stage("Movies", marker)
				}
				if !tc.noSidecar && marker != "-" && marker != "" {
					e.sidecar(marker)
				}
				if tc.corruptSidecar {
					require.NoError(t, os.MkdirAll(filepath.Dir(sidecarPath(e.root, marker)), 0o755))
					require.NoError(t, os.WriteFile(sidecarPath(e.root, marker), []byte("{"), 0o644))
				}
				if tc.read != nil {
					e.finished(marker, tc.read)
				}
				if tc.record != "" {
					e.coordinating(marker, map[string]string{"gone": "an-earlier-process", "this": processIncarnation}[tc.record])
				}
				if tc.coord != nil {
					e.coord.set(tc.coord)
				}
				if tc.noProver {
					e.proof.prover, e.j.prover = nil, nil
				}
				if tc.noBackends {
					e.proof.backends, e.j.backends = nil, nil
				}
				e.provider.err, e.putErr = tc.providerErr, tc.putErr
				e.prover.barrierErr = tc.barrierErr
				e.prover.onWait = func(uint64) error {
					if tc.adopt {
						return e.applyRestore("Movies")
					}
					return tc.waitErr
				}
				e.inFlight.Store(tc.inFlight)

				var err error
				if mode == modeJanitor {
					e.j.runOnce(context.Background())
				} else {
					err = e.write(e.writer(map[string]string{"": "a2", "-": ""}[tc.attempt]), "Movies", mode == modePrepare)
				}

				proofs := map[string]int{kept: 0, removedFree: 0, keptProven: 1, removed: 1}[want]
				require.Equal(t, proofs, e.prover.barrierCalls())
				if proofs > 0 && tc.barrierErr == nil {
					require.Equal(t, []uint64{7}, e.prover.waits)
				}
				if tc.adopt {
					e.requireAdopted("Movies")
				}
				if want == kept || want == keptProven {
					require.FileExists(t, seg)
					if mode != modeJanitor {
						require.ErrorContains(t, err, e.classDir("Movies"))
						require.ErrorContains(t, err, tc.wantErr)
					} else if tc.inFlight == "" {
						require.True(t, slices.ContainsFunc(e.logs.AllEntries(), func(en *logrus.Entry) bool {
							_, sized := en.Data["size_bytes"]
							return en.Level == logrus.WarnLevel && strings.Contains(en.Message, "keep restore staging dir "+e.classDir("Movies")) && !sized
						}))
					}
				} else {
					require.NoError(t, err)
					require.NoFileExists(t, seg)
					if mode == modePrepare {
						require.FileExists(t, filepath.Join(e.classDir("Movies"), "movies", "s1", "other.db"))
					} else {
						require.NoDirExists(t, e.classDir("Movies"))
					}
				}
				require.Len(t, e.puts, map[bool]int{true: 1}[tc.wantPut && mode == modeJanitor])
				for _, raw := range e.puts {
					var rec attemptFinishedRecord
					require.NoError(t, json.Unmarshal(raw, &rec))
					require.Equal(t, attemptFinishedRecord{AttemptID: marker, Status: backup.Failed}, attemptFinishedRecord{AttemptID: rec.AttemptID, Status: rec.Status})
				}
				if tc.record != "" {
					_, serr := os.Stat(coordinatingPath(e.root, marker))
					require.Equal(t, tc.recordGone && mode == modeJanitor, os.IsNotExist(serr), serr)
				}
			})
		}
	}
}

// TestStagingReclaim_BarrierFollowsFinishedCheck pins that a barrier taken before the finished check never covers the dir.
func TestStagingReclaim_BarrierFollowsFinishedCheck(t *testing.T) {
	for _, mode := range []string{modeJanitor, modeReset} {
		t.Run(mode, func(t *testing.T) {
			e := newStagingEnv(t)
			e.stage("Movies", "a1")
			e.sidecar("a1")
			var committed atomic.Bool
			e.finished("a1", func(raw []byte) ([]byte, error) {
				if !committed.Swap(true) {
					return notFinished(raw)
				}
				return raw, nil
			})
			e.prover.onBarrier = func() uint64 { return map[bool]uint64{false: 1, true: 2}[committed.Swap(true)] }
			e.prover.onWait = func(idx uint64) error {
				if idx < 2 {
					return nil
				}
				return e.applyRestore("Movies")
			}

			require.Equal(t, mode == modeReset, e.reclaim(mode, "Movies") != nil)
			require.NoError(t, e.reclaim(mode, "Movies"))

			e.requireAdopted("Movies")
			require.NoDirExists(t, e.classDir("Movies"))
		})
	}
}

// TestStagingReclaim_BarrierAfterEachFinishedCheck pins that a dir whose entry commits after an earlier dir's barrier is applied before its removal.
func TestStagingReclaim_BarrierAfterEachFinishedCheck(t *testing.T) {
	tests := []struct {
		name          string
		first, second string
		gone          bool
		modes         []string
	}{
		{name: "second attempt finished after the first barrier", first: "a1", second: "a3", modes: []string{modeJanitor, modeReset}},
		{name: "first attempt's coordinator is gone", first: "a1", second: "a3", gone: true, modes: []string{modeJanitor, modeReset}},
		{name: "barrier-only first dir", first: "-", second: "a3", modes: []string{modeReset}},
		{name: "barrier-only second dir committed after the first barrier", first: "a1", second: "-", modes: []string{modeReset}},
	}
	for _, tc := range tests {
		for _, mode := range tc.modes {
			t.Run(tc.name+", "+mode, func(t *testing.T) {
				e := newStagingEnv(t)
				for cls, marker := range map[string]string{"Books": tc.first, "Movies": tc.second} {
					e.stage(cls, marker)
					if marker != "-" {
						e.sidecar(marker)
						e.finished(marker, func(raw []byte) ([]byte, error) {
							if cls == "Movies" && e.prover.barrierCalls() == 0 {
								return notFinished(raw)
							}
							return raw, nil
						})
					}
				}
				if tc.gone {
					e.coordinating(tc.first, "an-earlier-process")
				}
				var waits atomic.Int32
				e.prover.onWait = func(uint64) error {
					if waits.Add(1) == 2 {
						return e.applyRestore("Movies")
					}
					return nil
				}

				require.NoError(t, e.reclaim(mode, "Books", "Movies"))

				e.requireAdopted("Movies")
				require.NoDirExists(t, e.classDir("Books"))
				require.NoDirExists(t, e.classDir("Movies"))
				require.Equal(t, 2, e.prover.barrierCalls())
			})
		}
	}
}

// TestStagingReclaim_ProvesEachDirChecksAttemptOnce pins a fresh barrier per dir but one finished check per attempt, which never outlives a janitor run.
func TestStagingReclaim_ProvesEachDirChecksAttemptOnce(t *testing.T) {
	tests := []struct {
		mode     string
		finished bool
		reads    [2]int32
	}{
		{mode: modeJanitor, finished: true, reads: [2]int32{1, 1}},
		{mode: modeJanitor, reads: [2]int32{1, 2}},
		{mode: modeReset, finished: true, reads: [2]int32{1, 1}},
	}
	classes := []string{"Books", "Movies", "Songs"}
	for _, tc := range tests {
		t.Run(tc.mode+map[bool]string{true: ", finished", false: ", not finished"}[tc.finished], func(t *testing.T) {
			e := newStagingEnv(t)
			for _, cls := range classes {
				e.stage(cls, "a1")
			}
			e.sidecar("a1")
			if tc.finished {
				e.finished("a1", found)
			}

			require.NoError(t, e.reclaim(tc.mode, classes...))
			require.Equal(t, tc.reads[0], e.reads.Load())
			require.NoError(t, e.reclaim(tc.mode, classes...))
			require.Equal(t, tc.reads[1], e.reads.Load(), "the finished check must not outlive a janitor run")

			proofs := map[bool]int{true: len(classes)}[tc.finished]
			require.Equal(t, slices.Repeat([]uint64{7}, proofs), append([]uint64{}, e.prover.waits...))
			for _, cls := range classes {
				_, err := os.Stat(e.classDir(cls))
				require.Equal(t, tc.finished, errors.Is(err, os.ErrNotExist), err)
			}
		})
	}
}

// TestStagingReclaim_KeepsDirChangedAfterProof pins the marker and in-flight re-check under stagingMu.
func TestStagingReclaim_KeepsDirChangedAfterProof(t *testing.T) {
	tests := []struct {
		name, swapTo, inFlight string
		modes                  []string
	}{
		{name: "proven foreign marker swapped", swapTo: "a9", modes: allModes},
		{name: "proven foreign marker removed", swapTo: "-", modes: allModes},
		{name: "attempt became in flight", swapTo: "a1", inFlight: "a1", modes: []string{modeJanitor}},
	}
	for _, tc := range tests {
		for _, mode := range tc.modes {
			t.Run(tc.name+", "+mode, func(t *testing.T) {
				e := newStagingEnv(t)
				dir := e.classDir("Movies")
				e.stageFinished("Movies")
				e.prover.onWait = func(uint64) error {
					require.NoError(t, os.WriteFile(filepath.Join(dir, "keep"), []byte("x"), 0o644))
					require.NoError(t, os.RemoveAll(filepath.Join(dir, stagingMarkerFile)))
					if tc.swapTo != "-" {
						require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte(tc.swapTo), 0o644))
					}
					e.inFlight.Store(tc.inFlight)
					return nil
				}

				err := e.reclaim(mode, "Movies")

				if mode != modeJanitor {
					require.ErrorContains(t, err, dir)
				}
				require.FileExists(t, filepath.Join(dir, "keep"))
				require.Equal(t, 1, e.prover.barrierCalls())
				if tc.swapTo != "-" {
					got, rerr := os.ReadFile(filepath.Join(dir, stagingMarkerFile))
					require.NoError(t, rerr)
					require.Equal(t, tc.swapTo, string(got))
				}
			})
		}
	}
}

// TestStagingProof_AwaitsForeignAttemptFinished pins that a new attempt waits, bounded, for an earlier attempt's finished object.
func TestStagingProof_AwaitsForeignAttemptFinished(t *testing.T) {
	tests := []struct {
		name        string
		finishAfter int32
		wait        time.Duration
		cancelCtx   bool
		wantErr     string
	}{
		{name: "finished on first read", finishAfter: 0, wait: time.Minute},
		{name: "finished after two polls", finishAfter: 2, wait: time.Minute},
		{name: "never finished within the wait", finishAfter: -1, wait: 50 * time.Millisecond, wantErr: "after waiting"},
		{name: "ctx ends while waiting", finishAfter: -1, wait: time.Minute, cancelCtx: true, wantErr: context.Canceled.Error()},
		{name: "no wait reads once", finishAfter: 1, wait: 0, wantErr: "has not been finished"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStagingEnv(t)
			e.sidecar("a1")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			e.finished("a1", func(raw []byte) ([]byte, error) {
				if tc.finishAfter >= 0 && e.reads.Load() > tc.finishAfter {
					return raw, nil
				}
				if tc.cancelCtx {
					cancel()
				}
				return notFinished(raw)
			})

			err := e.proof.withFinishWait(tc.wait, time.Millisecond).proveAttemptFinished(ctx, e.root, "a1")

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.finishAfter+1, e.reads.Load())
		})
	}
}
