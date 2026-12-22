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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
)

const (
	attemptX = "0b5f3d4e-8c1a-4d5e-9f00-1a2b3c4d5e6f"
	attemptY = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
)

func writeTestFile(t *testing.T, p, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
	require.NoError(t, os.WriteFile(p, []byte(content), 0o644))
}

func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func attemptsEntries(t *testing.T, data string) []string {
	return dirNames(t, filepath.Join(data, TempDirectory, attemptsDir))
}

func TestRestoreClassDir_AttemptLayout(t *testing.T) {
	legacy := func(d string) string { return filepath.Join(d, TempDirectory, "Movies") }
	inAttempt := func(id string) func(string) string {
		return func(d string) string { return filepath.Join(attemptStagingDir(d, id), "Movies") }
	}
	type staging struct {
		dir          func(string) string
		data, marker string
	}
	tests := []struct {
		name      string
		attemptID string
		staged    []staging
		wantErr   string
		wantData  string
	}{
		{name: "attempt dir adopted", attemptID: attemptX, staged: []staging{{inAttempt(attemptX), "x", ""}}, wantData: "x"},
		{
			name: "attempt dir preferred over a matching legacy dir", attemptID: attemptX,
			staged: []staging{{inAttempt(attemptX), "x", ""}, {legacy, "legacy", attemptX}}, wantData: "x",
		},
		{name: "legacy dir with the attempt's marker adopted", attemptID: attemptX, staged: []staging{{legacy, "legacy", attemptX}}, wantData: "legacy"},
		{name: "other attempts' staging not adopted", attemptID: attemptX, staged: []staging{{legacy, "legacy", attemptY}, {inAttempt(attemptY), "y", ""}}},
		{
			name: "an invalid attempt id adopts nothing", attemptID: "../x", wantErr: "invalid restore attempt id",
			staged: []staging{{func(d string) string { return filepath.Join(d, TempDirectory, "x", "Movies") }, "evil", ""}},
		},
		{
			name:   "no attempt id adopts the legacy dir whatever its marker",
			staged: []staging{{legacy, "legacy", attemptY}, {inAttempt(attemptY), "y", ""}}, wantData: "legacy",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := t.TempDir()
			for _, s := range tt.staged {
				writeTestFile(t, filepath.Join(s.dir(data), "movies", "s1", "seg.db"), s.data)
				if s.marker != "" {
					writeTestFile(t, filepath.Join(s.dir(data), stagingMarkerFile), s.marker)
				}
			}

			err := RestoreClassDir(data)("Movies", tt.attemptID)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			got, rerr := os.ReadFile(filepath.Join(data, "movies", "s1", "seg.db"))
			if tt.wantData == "" {
				assert.True(t, os.IsNotExist(rerr), "nothing must be adopted, got %v", rerr)
			} else {
				require.NoError(t, rerr)
				assert.Equal(t, tt.wantData, string(got))
			}
			for _, s := range tt.staged {
				if s.data == tt.wantData {
					assert.NoDirExists(t, s.dir(data))
				} else {
					assert.DirExists(t, s.dir(data))
				}
			}
		})
	}
}

func TestReleaseRestoreAttempt(t *testing.T) {
	legacy := func(d string) string { return filepath.Join(d, TempDirectory, "Movies") }
	inAttemptX := func(d string) string { return filepath.Join(attemptStagingDir(d, attemptX), "Movies") }
	type staging struct {
		dir    func(string) string
		marker string
	}
	tests := []struct {
		name         string
		attemptID    string
		staged       []staging
		wantReleased int
		wantKept     bool
	}{
		{name: "the attempt dir is released", attemptID: attemptX, staged: []staging{{inAttemptX, ""}}, wantReleased: 1},
		{name: "a legacy dir with the attempt's marker is released", attemptID: attemptX, staged: []staging{{legacy, attemptX}}, wantReleased: 1},
		{name: "both layouts are released", attemptID: attemptX, staged: []staging{{inAttemptX, ""}, {legacy, attemptX}}, wantReleased: 2},
		{name: "a legacy dir with another attempt's marker is kept", attemptID: attemptX, staged: []staging{{legacy, attemptY}}, wantKept: true},
		{name: "a legacy dir without a marker is kept", attemptID: attemptX, staged: []staging{{legacy, ""}}, wantKept: true},
		{name: "an absent dir is a no-op", attemptID: attemptX},
		{name: "an invalid attempt id is ignored", attemptID: "..", staged: []staging{{legacy, ".."}}, wantKept: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newJanitorFixture(t)
			data := f.root
			for _, s := range tt.staged {
				writeTestFile(t, filepath.Join(s.dir(data), "movies", "seg.db"), "x")
				if s.marker != "" {
					writeTestFile(t, filepath.Join(s.dir(data), stagingMarkerFile), s.marker)
				}
			}
			writeTestFile(t, filepath.Join(attemptStagingDir(data, attemptY), attemptFile), "{}")
			release := ReleaseRestoreAttempt(data)

			require.NoError(t, release(tt.attemptID))
			require.NoError(t, release(tt.attemptID))

			require.NoError(t, RestoreClassDir(data)("Movies", attemptX))
			assert.NoDirExists(t, filepath.Join(data, "movies"))
			assert.DirExists(t, attemptStagingDir(data, attemptY))
			assert.NoDirExists(t, inAttemptX(data))
			if tt.wantKept {
				assert.DirExists(t, legacy(data))
			} else {
				assert.NoDirExists(t, legacy(data))
			}
			released := func() int {
				n := 0
				for _, name := range attemptsEntries(t, data) {
					if strings.HasPrefix(name, attemptX+releasedAttemptMark) {
						n++
					}
				}
				return n
			}
			assert.Equal(t, tt.wantReleased, released())
			f.j.sweep(context.Background())
			assert.Zero(t, released())
			assert.DirExists(t, attemptStagingDir(data, attemptY))
		})
	}
}

func TestAttemptLayoutStaging(t *testing.T) {
	const class = "Article"
	tests := []struct {
		name    string
		fanout  bool
		archive []string
		wantErr string
	}{
		{name: "single source stages under the attempt dir", archive: []string{"article/S1/seg"}},
		{name: "fan-out stages under the attempt dir", fanout: true, archive: []string{"article/S1/seg"}},
		{name: "an archived staging marker is refused", archive: []string{"article/S1/seg", stagingMarkerFile}, wantErr: stagingMarkerFile},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, data := context.Background(), t.TempDir()
			backend := newFakeBackend()
			backend.chunks = map[string][]byte{chunkKey(class, 1): tarGzWithFile(t, tt.archive...)}
			backend.On("SourceDataPath").Return(data)
			backend.On("Read", mock.Anything, "b/Node-1", chunkKey(class, 1), mock.Anything).Return(int64(0), nil)
			store := nodeStore{objectStore{backend: backend, backupId: "b/Node-1", node: "Node-1"}}
			logger, _ := test.NewNullLogger()
			sourcer := &fakeSourcer{}
			r := &restorer{node: "Node-1", logger: logger, sourcer: sourcer, namespacesEnabled: true}
			staged := &stagedDirs{attemptID: attemptX, attemptDir: attemptStagingDir(data, attemptX)}
			desc := &backup.ClassDescriptor{Name: class, Shards: []*backup.ShardDescriptor{{Name: "S1"}}, Chunks: map[int32][]string{1: {"S1"}}}

			var err error
			if tt.fanout {
				cp := classPlan{name: class, sources: []classSource{{node: "Node-1", store: store, desc: desc}}}
				err = r.restoreOneFanout(ctx, cp, store, backup.CompressionGZIP, &Request{Compression: Compression{CPUPercentage: 1}}, staged)
			} else {
				err = r.restoreOne(ctx, desc, backup.CompressionGZIP, 1, store, "", "", false, staged)
			}

			classDir := filepath.Join(attemptStagingDir(data, attemptX), class)
			assert.NoDirExists(t, filepath.Join(data, TempDirectory, class))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.NoDirExists(t, classDir)
				return
			}
			require.NoError(t, err)
			assert.FileExists(t, filepath.Join(classDir, "article", "S1", "seg"))
			assert.NoFileExists(t, filepath.Join(classDir, stagingMarkerFile))
			if !tt.fanout {
				calls := sourcer.adoptedCalls()
				require.Len(t, calls, 1)
				assert.Equal(t, filepath.Join(classDir, "article"), calls[0].indexPath)
			}
		})
	}
}

func TestStartRestoreAttemptStaging(t *testing.T) {
	tests := []struct {
		name        string
		attemptID   string
		staging     bool
		busy        bool
		blockRecord bool
		workErr     error
		wantErr     string
		wantStatus  backup.Status
		wantKept    bool
	}{
		{name: "success keeps the attempt dir for RESTORE_CLASS", attemptID: attemptX, staging: true, wantStatus: backup.Success, wantKept: true},
		{name: "failure removes the whole attempt dir", attemptID: attemptX, staging: true, workErr: ErrAny, wantStatus: backup.Failed},
		{name: "legacy failure removes its own staging", attemptID: attemptX, workErr: ErrAny, wantStatus: backup.Failed},
		{name: "a non-uuid attempt is refused", attemptID: "attempt-1", staging: true, wantErr: "invalid restore attempt id"},
		{name: "an unwritable record refuses the attempt and frees the slot", attemptID: attemptX, staging: true, blockRecord: true, wantErr: "create attempt dir"},
		{name: "a busy slot writes no record", attemptID: attemptX, staging: true, busy: true, wantErr: "already in progress"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				data := t.TempDir()
				backend := newFakeBackend()
				backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/backups/1")
				backend.On("SourceDataPath").Return(data)
				logger, _ := test.NewNullLogger()
				r := newRestorer(nodeName, logger, &fakeSourcer{}, nil, false)
				store := nodeStore{objectStore{backend, "1/" + nodeName, "", "", nodeName}}
				if tt.blockRecord {
					writeTestFile(t, filepath.Join(data, TempDirectory), "not a dir")
				}
				if tt.busy {
					require.Empty(t, r.lastOp.renew("other", attemptY, "", "", ""))
				}
				var (
					atStart []string
					raw     []byte
					readErr error
				)
				req := &Request{Method: OpRestore, ID: "1", AttemptID: tt.attemptID, AttemptStaging: tt.staging, Coordinator: "coord-node"}

				_, err := r.startRestore(req, store, func(_ context.Context, staged *stagedDirs) error {
					atStart = dirNames(t, attemptStagingDir(data, attemptX))
					raw, readErr = os.ReadFile(filepath.Join(attemptStagingDir(data, attemptX), attemptFile))
					fw := staged.writer(newFileWriter(&fakeSourcer{}, store, logger))
					if err := fw.prepare(filepath.Join(fw.tempDir, "Article")); err != nil {
						return err
					}
					return tt.workErr
				})
				synctest.Wait()

				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr)
					assert.NotEqual(t, "1", r.lastOp.get().ID)
					if !tt.blockRecord {
						assert.Empty(t, attemptsEntries(t, data))
					}
					return
				}
				require.NoError(t, err)
				st, err := r.status("", "1", attemptX)
				require.NoError(t, err)
				assert.Equal(t, tt.wantStatus, st.Status)
				_, err = r.status("", "1", attemptY)
				assert.Error(t, err)
				assert.NoDirExists(t, filepath.Join(data, TempDirectory, "Article"))
				if !tt.staging {
					assert.Empty(t, attemptsEntries(t, data))
					return
				}
				assert.Equal(t, []string{attemptFile}, atStart)
				require.NoError(t, readErr)
				var rec attemptRecord
				require.NoError(t, json.Unmarshal(raw, &rec))
				assert.Equal(t, attemptRecord{BackupID: "1", Coordinator: "coord-node"}, rec)
				if tt.wantKept {
					assert.DirExists(t, filepath.Join(attemptStagingDir(data, attemptX), "Article"))
					assert.FileExists(t, filepath.Join(attemptStagingDir(data, attemptX), attemptFile))
				} else {
					assert.NoDirExists(t, attemptStagingDir(data, attemptX))
				}
			})
		})
	}
}

func TestRestoreStatusMatchesTheAttempt(t *testing.T) {
	const id = "status-attempt"
	tests := []struct {
		name       string
		stored     string
		inFlight   string
		requested  string
		wantStatus backup.Status
	}{
		{name: "same attempt", stored: attemptX, requested: attemptX, wantStatus: backup.Success},
		{name: "another attempt never reads success", stored: attemptX, requested: attemptY, wantStatus: backup.Failed},
		{name: "a request without an attempt", stored: attemptX, wantStatus: backup.Success},
		{name: "a status stored without an attempt", requested: attemptY, wantStatus: backup.Success},
		{name: "another attempt in flight falls back to the stored status", stored: attemptY, inFlight: attemptX, requested: attemptY, wantStatus: backup.Success},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := createManager(nil, nil, nil, nil)
			m.restorer.restoreStatusMap.Store(basePath("s3", id), Status{Status: backup.Success, attemptID: tt.stored})
			if tt.inFlight != "" {
				m.restorer.lastOp.reqState = reqState{ID: id, AttemptID: tt.inFlight, Status: backup.Transferring}
			}

			got := m.OnStatus(context.Background(), &StatusRequest{Method: OpRestore, ID: id, Backend: "s3", AttemptID: tt.requested})

			assert.Equal(t, tt.wantStatus, got.Status)
			if tt.wantStatus == backup.Failed {
				assert.Contains(t, got.Err, "not found")
			}
		})
	}
}
