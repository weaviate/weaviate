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
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// ErrAny represent a random error
var (
	ErrAny = errors.New("any error")
	any    = mock.Anything
)

func (r *restorer) waitForCompletion(backend, id string, n, ms int) Status {
	for i := 0; i < n; i++ {
		delay := time.Millisecond * time.Duration(ms)
		time.Sleep(delay)
		status, err := r.status(backend, id)
		if err != nil {
			continue
		}
		if status.Status == backup.Success || status.Status == backup.Failed {
			return status
		}
	}
	return Status{}
}

func TestRestoreStatus(t *testing.T) {
	t.Parallel()
	var (
		backendType = "s3"
		id          = "1234"
		m           = createManager(nil, nil, nil, nil)
		starTime    = time.Now().UTC()
		nodeHome    = id + "/" + nodeName
		path        = "bucket/backups/" + nodeHome
	)
	// initial state
	_, err := m.restorer.status(backendType, id)
	if err == nil || !strings.Contains(err.Error(), "not found") {
		t.Errorf("must return an error if backup doesn't exist")
	}
	// active state
	m.restorer.lastOp.reqState = reqState{
		Starttime: starTime,
		ID:        id,
		Status:    backup.Transferring,
		Path:      path,
	}
	st, err := m.restorer.status(backendType, id)
	if err != nil {
		t.Errorf("get active status: %v", err)
	}
	expected := Status{Path: path, StartedAt: starTime, Status: backup.Transferring}
	if expected != st {
		t.Errorf("get active status: got=%v want=%v", st, expected)
	}
	// cached status
	m.restorer.lastOp.reset()
	st.CompletedAt = starTime
	m.restorer.restoreStatusMap.Store("s3/"+id, st)
	st, err = m.restorer.status(backendType, id)
	if err != nil {
		t.Errorf("fetch status from map: %v", err)
	}
	expected.CompletedAt = starTime
	if expected != st {
		t.Errorf("fetch status from map got=%v want=%v", st, expected)
	}
}

func TestManagerCoordinatedRestore(t *testing.T) {
	var (
		backendName = "gcs"
		rawbytes    = []byte("hello")
		timept      = time.Now().UTC()
		// Article matches the chunk fixture registered in fakes_test.go.
		cls      = "Article"
		backupID = "2"
		ctx      = context.Background()
		nodeHome = backupID + "/" + nodeName
		path     = "bucket/backups/" + nodeHome
		req      = Request{
			Method:   OpRestore,
			ID:       backupID,
			Classes:  []string{cls},
			Backend:  backendName,
			Duration: time.Millisecond * 20,
		}
	)
	rawShardingStateBytes, _ := json.Marshal(&sharding.State{
		IndexID: cls,
		Physical: map[string]sharding.Physical{"cT9eTErXgmTX": {
			Name:           "cT9eTErXgmTX",
			BelongsToNodes: []string{nodeName},
		}},
	})
	rawClassBytes, _ := json.Marshal(&models.Class{
		Class: cls,
	})

	metadata := backup.BackupDescriptor{
		ID:            backupID,
		StartedAt:     timept,
		Version:       Version,
		ServerVersion: "1.23",
		Status:        backup.Success,
		Classes: []backup.ClassDescriptor{{
			Name:          cls,
			Schema:        rawClassBytes,
			ShardingState: rawShardingStateBytes,
			Chunks:        map[int32][]string{1: {"dir1/file1", "dir2/file2"}},
			Shards: []*backup.ShardDescriptor{
				{
					Name: "Shard1", Node: "Node-1",
					Files:                 []string{"dir1/file1", "dir2/file2"},
					DocIDCounterPath:      "counter.txt",
					ShardVersionPath:      "version.txt",
					PropLengthTrackerPath: "prop.txt",
					DocIDCounter:          rawbytes,
					Version:               rawbytes,
					PropLengthTracker:     rawbytes,
				},
			},
		}},
	}

	t.Run("GetMetadataFile", func(t *testing.T) {
		backend := newFakeBackend()
		backend.On("GetObject", ctx, nodeHome, BackupFile).Return(nil, backup.ErrNotFound{})
		backend.On("GetObject", ctx, backupID, BackupFile).Return(nil, backup.ErrNotFound{})
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		bm := createManager(nil, nil, backend, nil)
		resp := bm.OnCanCommit(ctx, &req)
		assert.Contains(t, resp.Err, errMetaNotFound.Error())
		assert.Equal(t, resp.Timeout, time.Duration(0))
	})

	t.Run("RejectSingleNodeBackup", func(t *testing.T) {
		backend := newFakeBackend()
		backend.On("GetObject", ctx, nodeHome, BackupFile).Return(nil, backup.ErrNotFound{})
		backend.On("GetObject", ctx, backupID, BackupFile).Return(marshalMeta(metadata), nil)
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		bm := createManager(nil, nil, backend, nil)
		resp := bm.OnCanCommit(ctx, &req)
		assert.Contains(t, resp.Err, errLegacySingleNode.Error())
		assert.Equal(t, time.Duration(0), resp.Timeout)
	})

	t.Run("RejectLegacyBackup", func(t *testing.T) {
		tests := []struct {
			name          string
			version       string
			serverVersion string
			wantErr       error
		}{
			{name: "uncompressed 1.0", version: "1.0", serverVersion: metadata.ServerVersion, wantErr: errLegacyUncompressed},
			{name: "uncompressed 1", version: "1", serverVersion: metadata.ServerVersion, wantErr: errLegacyUncompressed},
			{name: "flat file structure", version: metadata.Version, serverVersion: "1.22", wantErr: errLegacyFlatFS},
			{name: "unreadable server version", version: metadata.Version, serverVersion: "1", wantErr: errUnreadableServerVersion},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				legacy := metadata
				legacy.Version = tc.version
				legacy.ServerVersion = tc.serverVersion
				backend := newFakeBackend()
				backend.On("GetObject", ctx, nodeHome, BackupFile).Return(marshalMeta(legacy), nil)
				backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
				bm := createManager(nil, nil, backend, nil)
				resp := bm.OnCanCommit(ctx, &req)
				assert.Contains(t, resp.Err, tc.wantErr.Error())
				assert.Equal(t, time.Duration(0), resp.Timeout)
			})
		}
	})

	t.Run("RejectDedupedDescriptorOnLegacyPath", func(t *testing.T) {
		deduped := metadata
		deduped.Version = "3.0"
		deduped.DedupeReplicas = true
		backend := newFakeBackend()
		backend.On("GetObject", ctx, nodeHome, BackupFile).Return(marshalMeta(deduped), nil)
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		bm := createManager(nil, nil, backend, nil)
		resp := bm.OnCanCommit(ctx, &req)
		assert.Contains(t, resp.Err, "not planned as a fan-out")
		assert.Equal(t, time.Duration(0), resp.Timeout)
	})

	t.Run("RejectClassNameOutsideStagingDir", func(t *testing.T) {
		crafted := metadata
		crafted.Classes = []backup.ClassDescriptor{metadata.Classes[0]}
		crafted.Classes[0].Name = "../../../../bin"
		backend := newFakeBackend()
		backend.On("GetObject", ctx, nodeHome, BackupFile).Return(marshalMeta(crafted), nil)
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		bm := createManager(nil, nil, backend, nil)
		resp := bm.OnCanCommit(ctx, &Request{
			Method: OpRestore, ID: backupID, Backend: backendName, Duration: time.Millisecond * 20,
		})
		assert.Contains(t, resp.Err, "is not a valid class name")
		assert.Equal(t, time.Duration(0), resp.Timeout)
	})

	t.Run("RejectIncrementalRefsOutsideBackup", func(t *testing.T) {
		tests := []struct {
			name, baseID, key string
		}{
			{name: "chunk key", baseID: "base-1", key: "../../../secret.tar"},
			{name: "base id", baseID: "../escape", key: chunkKey(cls, 1)},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				shard := *metadata.Classes[0].Shards[0]
				shard.IncrementalBackupInfo = backup.IncrementalBackupInfos{FilesPerBackup: map[string][]backup.IncrementalBackupInfo{
					tc.baseID: {{File: "dir3/big", ChunkKeys: []string{tc.key}}},
				}}
				crafted := metadata
				crafted.Classes = []backup.ClassDescriptor{metadata.Classes[0]}
				crafted.Classes[0].Shards = []*backup.ShardDescriptor{&shard}
				req := req
				req.Duration = time.Hour
				backend := newFakeBackend()
				backend.On("GetObject", ctx, nodeHome, BackupFile).Return(marshalMeta(crafted), nil)
				backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
				backend.On("SourceDataPath").Return(t.TempDir())
				backend.On("Read", any, any, any, any).Return(int64(0), ErrAny)
				m := createManager(&fakeSourcer{}, nil, backend, nil)
				resp := m.OnCanCommit(ctx, &req)
				assert.Contains(t, resp.Err, "corrupted backup file")
				assert.Contains(t, resp.Err, tc.baseID)
				assert.Equal(t, time.Duration(0), resp.Timeout)
				assert.Error(t, m.OnCommit(ctx, &StatusRequest{Method: OpRestore, ID: req.ID, Backend: req.Backend}))
				m.restorer.waitForCompletion(req.Backend, req.ID, 10, 20)
				backend.AssertNotCalled(t, "Read", any, any, any, any)
			})
		}
	})

	t.Run("AnotherBackupIsInProgress", func(t *testing.T) {
		backend := newFakeBackend()
		sourcer := &fakeSourcer{}
		bytes := marshalMeta(metadata)
		backend.On("GetObject", ctx, nodeHome, BackupFile).Return(bytes, nil)
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		// simulate work by delaying return of SourceDataPath()
		backend.On("SourceDataPath").Return(t.TempDir()).After(time.Minute * 2)
		m := createManager(sourcer, nil, backend, nil)
		resp := m.OnCanCommit(ctx, &req)
		assert.Equal(t, resp.Err, "")
		resp = m.OnCanCommit(ctx, &req)
		assert.Contains(t, resp.Err, "already in progress")
		assert.Equal(t, time.Duration(0), resp.Timeout)
	})

	t.Run("Success", func(t *testing.T) {
		req := req
		req.Duration = time.Hour
		backend := newFakeBackend()
		backend.chunks = map[string][]byte{chunkKey(cls, 1): tarGzWithFile(t, strings.ToLower(cls)+"/cT9eTErXgmTX/marker")}
		sourcer := &fakeSourcer{}
		bytes := marshalMeta(metadata)
		backend.On("GetObject", ctx, nodeHome, BackupFile).Return(bytes, nil)
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		backend.On("SourceDataPath").Return(t.TempDir())
		backend.On("Read", any, nodeHome, chunkKey(cls, 1), mock.Anything).Return(int64(0), nil)
		m := createManager(sourcer, nil, backend, nil)
		resp1 := m.OnCanCommit(ctx, &req)
		want1 := &CanCommitResponse{
			Method:  OpRestore,
			ID:      req.ID,
			Timeout: maxBooking(false),
		}
		assert.Equal(t, want1, resp1)
		err := m.OnCommit(ctx, &StatusRequest{Method: OpRestore, ID: req.ID, Backend: req.Backend})
		assert.Nil(t, err)
		lastStatus := m.restorer.waitForCompletion(req.Backend, req.ID, 12, 50)
		assert.Nil(t, err)
		assert.Equal(t, lastStatus.Status, backup.Success)
	})

	t.Run("AdoptsMigrationRecordsFromTheBackupNode", func(t *testing.T) {
		const sourceNode = "Node-0"
		req := req
		req.Duration = time.Hour
		req.NodeMapping = map[string]string{sourceNode: nodeName}
		sourceHome := backupID + "/" + sourceNode
		dataPath := t.TempDir()
		backend := newFakeBackend()
		backend.chunks = map[string][]byte{chunkKey(cls, 1): tarGzWithFile(t, strings.ToLower(cls)+"/Shard1/marker")}
		sourcer := &fakeSourcer{}
		backend.On("GetObject", ctx, sourceHome, BackupFile).Return(marshalMeta(metadata), nil)
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		backend.On("SourceDataPath").Return(dataPath)
		backend.On("Read", any, sourceHome, chunkKey(cls, 1), mock.Anything).Return(int64(0), nil)
		m := createManager(sourcer, nil, backend, nil)
		assert.Empty(t, m.OnCanCommit(ctx, &req).Err)
		assert.Nil(t, m.OnCommit(ctx, &StatusRequest{Method: OpRestore, ID: req.ID, Backend: req.Backend}))
		assert.Equal(t, backup.Success, m.restorer.waitForCompletion(req.Backend, req.ID, 12, 50).Status)
		assert.Equal(t, []adoptedRecords{{
			indexPath:    filepath.Join(dataPath, TempDirectory, cls, strings.ToLower(cls)),
			node:         nodeName,
			sourceNode:   sourceNode,
			stagedShards: []string{"Shard1"},
		}}, sourcer.adoptedCalls())
	})

	t.Run("RefusesForeignTopLevelStagedEntries", func(t *testing.T) {
		req := req
		req.Duration = time.Hour
		dataPath := t.TempDir()
		rootFile := filepath.Join(dataPath, "classifications.db")
		require.NoError(t, os.WriteFile(rootFile, []byte("good"), 0o644))
		backend := newFakeBackend()
		backend.chunks = map[string][]byte{chunkKey(cls, 1): tarGzWithFile(t,
			strings.ToLower(cls)+"/Shard1/marker", "classifications.db", "otherclass/x")}
		sourcer := &fakeSourcer{}
		backend.On("GetObject", ctx, nodeHome, BackupFile).Return(marshalMeta(metadata), nil)
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		backend.On("SourceDataPath").Return(dataPath)
		backend.On("Read", any, nodeHome, chunkKey(cls, 1), mock.Anything).Return(int64(0), nil)
		m := createManager(sourcer, nil, backend, nil)
		assert.Empty(t, m.OnCanCommit(ctx, &req).Err)
		assert.Nil(t, m.OnCommit(ctx, &StatusRequest{Method: OpRestore, ID: req.ID, Backend: req.Backend}))
		st := m.restorer.waitForCompletion(req.Backend, req.ID, 12, 50)
		assert.Equal(t, backup.Failed, st.Status)
		assert.Contains(t, st.Err, "classifications.db")
		_, err := os.Stat(filepath.Join(dataPath, TempDirectory, cls))
		assert.True(t, os.IsNotExist(err), "staging dir must be removed, got %v", err)
		require.NoError(t, RestoreClassDir(dataPath)(cls))
		got, err := os.ReadFile(rootFile)
		require.NoError(t, err)
		assert.Equal(t, "good", string(got))
		_, err = os.Stat(filepath.Join(dataPath, "otherclass"))
		assert.True(t, os.IsNotExist(err), "otherclass must not reach the data root, got %v", err)
	})

	t.Run("Abort", func(t *testing.T) {
		req := req
		req.Duration = time.Hour
		backend := newFakeBackend()
		sourcer := &fakeSourcer{}
		bytes := marshalMeta(metadata)
		backend.On("GetObject", ctx, nodeHome, BackupFile).Return(bytes, nil)
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		backend.On("SourceDataPath").Return(t.TempDir())
		backend.On("Read", any, nodeHome, chunkKey(cls, 1), mock.Anything).Return(int64(0), nil)
		m := createManager(sourcer, nil, backend, nil)
		resp1 := m.OnCanCommit(ctx, &req)
		want1 := &CanCommitResponse{
			Method:  OpRestore,
			ID:      req.ID,
			Timeout: maxBooking(false),
		}
		assert.Equal(t, want1, resp1)
		err := m.OnAbort(ctx, &AbortRequest{Method: OpRestore, ID: req.ID})
		assert.Nil(t, err)
		lastStatus := m.restorer.waitForCompletion(req.Backend, req.ID, 10, 50)

		assert.Nil(t, err)
		assert.Equal(t, lastStatus.Status, backup.Failed)
	})
}

func TestRestoreOnStatus(t *testing.T) {
	t.Parallel()
	var (
		backendType = "s3"
		id          = "1234"
		m           = createManager(nil, nil, nil, nil)
		ctx         = context.Background()
		starTime    = time.Now().UTC()
		nodeHome    = id + "/" + nodeName
		path        = "bucket/backups/" + nodeHome
		req         = StatusRequest{
			Method:  OpRestore,
			ID:      id,
			Backend: backendType,
		}
	)
	// initial state
	got := m.OnStatus(ctx, &req)
	if !strings.Contains(got.Err, "not found") {
		t.Errorf("must return an error if backup doesn't exist")
	}
	// active state
	m.restorer.lastOp.reqState = reqState{
		Starttime: starTime,
		ID:        id,
		Status:    backup.Transferring,
		Path:      path,
	}
	got = m.OnStatus(ctx, &req)
	expected := StatusResponse{Method: OpRestore, ID: req.ID, Status: backup.Transferring}
	if expected != *got {
		t.Errorf("get active status: got=%v want=%v", got, expected)
	}
	// cached status
	m.restorer.lastOp.reset()
	st := Status{Path: path, StartedAt: starTime, Status: backup.Transferring, CompletedAt: starTime}
	m.restorer.restoreStatusMap.Store("s3/"+id, st)
	got = m.OnStatus(ctx, &req)
	if expected != *got {
		t.Errorf("fetch status from map got=%v want=%v", st, expected)
	}
}

func marshalMeta(m backup.BackupDescriptor) []byte {
	bytes, _ := json.MarshalIndent(m, "", "")
	return bytes
}

func TestRestoreAllCancellation(t *testing.T) {
	t.Parallel()
	var (
		ctx      = context.Background()
		backupID = "test-backup"
		cls      = "TestClass"
	)

	t.Run("CancellationBeforeRestore", func(t *testing.T) {
		backend := newFakeBackend()
		sourcer := &fakeSourcer{}
		backend.On("SourceDataPath").Return(t.TempDir())
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("test/path")

		restorer := newRestorer("node1", nil, sourcer, &fakeBackupBackendProvider{backend: backend}, false)
		restorer.lastOp.set(backup.Transferring)

		desc := &backup.BackupDescriptor{
			ID:            backupID,
			ServerVersion: "1.23",
			Version:       "1",
			StartedAt:     time.Now().UTC(),
			Classes: []backup.ClassDescriptor{
				{Name: cls, Shards: []*backup.ShardDescriptor{}},
			},
		}

		// Create a cancelled context
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel() // Cancel immediately

		err := restorer.restoreAll(cancelledCtx, desc, 50, nodeStore{
			objectStore: objectStore{backend: backend, backupId: backupID},
		}, "", "", false, &stagedDirs{})

		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "restore cancelled")
		assert.Equal(t, backup.Cancelled, restorer.lastOp.get().Status)
	})
}

func TestWithCancellation(t *testing.T) {
	t.Parallel()
	var (
		ctx      = context.Background()
		backupID = "test-backup"
	)

	t.Run("OnAbortSendsSignal", func(t *testing.T) {
		shardChan := shardSyncChan{coordChan: make(chan interface{}, 5)}
		shardChan.lastOp.reqState = reqState{ID: backupID}

		abortReq := AbortRequest{Method: OpRestore, ID: backupID}
		err := shardChan.OnAbort(ctx, &abortReq)
		assert.Nil(t, err)

		// Check that signal was sent
		select {
		case received := <-shardChan.coordChan:
			assert.Equal(t, abortReq, received)
		case <-time.After(100 * time.Millisecond):
			t.Error("abort signal should have been sent")
		}
	})
}

func TestRestoreBookingExpiration(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		dedupe  bool
		want    time.Duration
		booking time.Duration
	}{
		{name: "legacy clamped to the booking limit", booking: 10 * time.Minute, want: _TimeoutCanCommit + _BookingPeriod},
		{name: "legacy below the clamp", booking: 5 * time.Second, want: 5 * time.Second},
		{name: "dedupe honors the widened booking", dedupe: true, booking: _TimeoutDedupeRestoreCanCommit + _BookingPeriod, want: _TimeoutDedupeRestoreCanCommit + _BookingPeriod},
		{name: "dedupe clamped to the widened limit", dedupe: true, booking: 10 * time.Minute, want: _TimeoutDedupeRestoreCanCommit + _BookingPeriod},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			backend := newFakeBackend()
			backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/backups/1")
			backend.On("SourceDataPath").Return(t.TempDir())
			r := newRestorer(nodeName, logrus.New(), &fakeSourcer{}, nil, false)
			store := nodeStore{objectStore{backend, "1/" + nodeName, "", "", nodeName}}
			req := &Request{Method: OpRestore, ID: "1", Duration: tc.booking, DedupeReplicas: tc.dedupe}

			ret, err := r.startRestore(req, store, func(context.Context, *stagedDirs) error { return nil })
			require.NoError(t, err)
			assert.Equal(t, tc.want, ret.Timeout)

			require.NoError(t, r.OnAbort(context.Background(), &AbortRequest{ID: req.ID}))
			require.Eventually(t, func() bool { return r.lastOp.get().ID == "" }, 5*time.Second, 10*time.Millisecond)
		})
	}
}

func TestRestoreFailureCleansStaging(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		stage   bool
		workErr error
		wantOwn bool
	}{
		{name: "failure removes only dirs this attempt staged", stage: true, workErr: ErrAny, wantOwn: false},
		{name: "failure before staging removes nothing", workErr: ErrAny, wantOwn: false},
		{name: "success keeps staged dirs for raft apply", stage: true, wantOwn: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dataPath := t.TempDir()
			backend := newFakeBackend()
			backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/backups/1")
			backend.On("SourceDataPath").Return(dataPath)
			r := newRestorer(nodeName, logrus.New(), &fakeSourcer{}, nil, false)
			store := nodeStore{objectStore{backend, "1/" + nodeName, "", "", nodeName}}

			foreign := filepath.Join(dataPath, TempDirectory, "Class-Foreign")
			require.NoError(t, os.MkdirAll(foreign, os.ModePerm))
			require.NoError(t, os.WriteFile(filepath.Join(foreign, "chunk-1"), []byte("stale"), 0o644))
			own := filepath.Join(dataPath, TempDirectory, "Class-A")

			req := &Request{Method: OpRestore, ID: "1"}
			_, err := r.startRestore(req, store, func(_ context.Context, staged *stagedDirs) error {
				if tc.stage {
					staged.record(own)
					if err := os.MkdirAll(own, os.ModePerm); err != nil {
						return err
					}
					if err := os.WriteFile(filepath.Join(own, "chunk-1"), []byte("data"), 0o644); err != nil {
						return err
					}
				}
				return tc.workErr
			})
			require.NoError(t, err)
			require.Eventually(t, func() bool { return r.lastOp.get().ID == "" }, 5*time.Second, 10*time.Millisecond)

			_, statErr := os.Stat(foreign)
			require.NoError(t, statErr)
			_, statErr = os.Stat(own)
			if tc.wantOwn {
				require.NoError(t, statErr)
			} else {
				require.ErrorIs(t, statErr, os.ErrNotExist)
			}
		})
	}
}

func TestRestoreFailureKeepsPriorAttemptStaging(t *testing.T) {
	t.Parallel()
	dataPath := t.TempDir()
	backend := newFakeBackend()
	backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/backups/1")
	backend.On("SourceDataPath").Return(dataPath)
	r := newRestorer(nodeName, logrus.New(), &fakeSourcer{}, nil, false)
	store := nodeStore{objectStore{backend, "1/" + nodeName, "", "", nodeName}}

	staged := filepath.Join(dataPath, TempDirectory, "Class-A")
	req1 := &Request{Method: OpRestore, ID: "1"}
	_, err := r.startRestore(req1, store, func(_ context.Context, s *stagedDirs) error {
		s.record(staged)
		if err := os.MkdirAll(staged, os.ModePerm); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(staged, "chunk-1"), []byte("data"), 0o644)
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return r.lastOp.get().ID == "" }, 5*time.Second, 10*time.Millisecond)
	require.DirExists(t, staged)

	req2 := &Request{Method: OpRestore, ID: "2", Duration: 20 * time.Millisecond}
	_, err = r.startRestore(req2, store, func(context.Context, *stagedDirs) error { return nil })
	require.NoError(t, err)
	require.Eventually(t, func() bool { return r.lastOp.get().ID == "" }, 5*time.Second, 10*time.Millisecond)

	require.DirExists(t, staged)
	require.FileExists(t, filepath.Join(staged, "chunk-1"))
}

func TestRestoreFailureKeepsSameClassStagingOfPriorAttempt(t *testing.T) {
	t.Parallel()
	dataPath := t.TempDir()
	backend := newFakeBackend()
	backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/backups/1")
	backend.On("SourceDataPath").Return(dataPath)
	r := newRestorer(nodeName, logrus.New(), &fakeSourcer{}, nil, false)
	store := nodeStore{objectStore{backend, "1/" + nodeName, "", "", nodeName}}

	staged := filepath.Join(dataPath, TempDirectory, "Class-A")
	req1 := &Request{Method: OpRestore, ID: "1", AttemptID: "a1"}
	_, err := r.startRestore(req1, store, func(_ context.Context, s *stagedDirs) error {
		fw := newFileWriter(&fakeSourcer{}, store, logrus.New()).withStagedRecorder(s.record).withAttemptID(s.attemptID)
		if err := fw.prepare(context.Background(), staged); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(staged, "chunk-1"), []byte("data"), 0o644)
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return r.lastOp.get().ID == "" }, 5*time.Second, 10*time.Millisecond)
	require.DirExists(t, staged)

	req2 := &Request{Method: OpRestore, ID: "2", AttemptID: "a2"}
	_, err = r.startRestore(req2, store, func(_ context.Context, s *stagedDirs) error {
		s.record(staged)
		return ErrAny
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return r.lastOp.get().ID == "" }, 5*time.Second, 10*time.Millisecond)

	require.FileExists(t, filepath.Join(staged, "chunk-1"))
	marker, err := os.ReadFile(filepath.Join(staged, stagingMarkerFile))
	require.NoError(t, err)
	assert.Equal(t, "a1", string(marker))
}

// TestAttemptGates pins OnCommit and OnAbort attempt gating: only a foreign-attempt OnCommit errors, but neither op may signal for one.
func TestAttemptGates(t *testing.T) {
	t.Parallel()
	ops := []struct {
		name   string
		invoke func(c *shardSyncChan, reqAttempt string) error
	}{
		{name: "commit", invoke: func(c *shardSyncChan, reqAttempt string) error {
			c.waitingForCoordinatorToCommit.Store(true)
			return c.OnCommit(context.Background(), &StatusRequest{ID: "1", AttemptID: reqAttempt})
		}},
		{name: "abort", invoke: func(c *shardSyncChan, reqAttempt string) error {
			return c.OnAbort(context.Background(), &AbortRequest{ID: "1", AttemptID: reqAttempt})
		}},
	}
	tests := []struct {
		name        string
		slotAttempt string
		reqAttempt  string
		wantSignal  bool
	}{
		{name: "same attempt passes", slotAttempt: "a1", reqAttempt: "a1", wantSignal: true},
		{name: "foreign attempt never signals", slotAttempt: "a1", reqAttempt: "a2", wantSignal: false},
		{name: "legacy request without attempt", slotAttempt: "a1", reqAttempt: "", wantSignal: true},
		{name: "legacy slot without attempt", slotAttempt: "", reqAttempt: "a2", wantSignal: true},
	}
	for _, op := range ops {
		for _, tc := range tests {
			t.Run(op.name+" "+tc.name, func(t *testing.T) {
				t.Parallel()
				c := shardSyncChan{coordChan: make(chan interface{}, 5), logger: logrus.New()}
				require.Empty(t, c.lastOp.renew("1", tc.slotAttempt, "p", "", ""))
				err := op.invoke(&c, tc.reqAttempt)
				if op.name == "commit" && !tc.wantSignal {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
				assert.Equal(t, tc.wantSignal, len(c.coordChan) == 1)
			})
		}
	}
}

func tarGzWithFile(t *testing.T, names ...string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, name := range names {
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644}))
	}
	require.NoError(t, tw.Close())
	require.NoError(t, gz.Close())
	return buf.Bytes()
}

const testHangGuard = 30 * time.Second

func awaitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testHangGuard):
		require.FailNow(t, "signal never arrived")
	}
}

func boundedCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), testHangGuard)
	t.Cleanup(cancel)
	return ctx
}

func TestTransportAttemptIDWire(t *testing.T) {
	wire := func(v interface{}) string { raw, err := json.Marshal(v); require.NoError(t, err); return string(raw) }
	assert.Contains(t, wire(Request{AttemptID: "a1"}), `"attemptId":"a1"`)
	assert.Contains(t, wire(AbortRequest{AttemptID: "a1", ReleaseClasses: []string{"A"}}), `"attemptId":"a1","releaseClasses":["A"]`)
	assert.NotRegexp(t, "attemptId|releaseClasses", wire(Request{})+wire(AbortRequest{}))
}

func localClassDesc(cls string) backup.ClassDescriptor {
	return backup.ClassDescriptor{
		Name: cls, Schema: []byte(`{"class":"` + cls + `"}`), ShardingState: []byte(`{}`), Chunks: map[int32][]string{1: {"dir1/file1"}},
		Shards: []*backup.ShardDescriptor{{Name: "Shard1", Node: nodeName, Files: []string{"dir1/file1"}}},
	}
}

func TestParticipantRestoreLeavesNoOwnStagingOnFailure(t *testing.T) {
	tests := []struct {
		name               string
		abort              bool
		attemptID, restage string
	}{
		{name: "second class read fails"},
		{name: "coordinator aborts after first class staged", abort: true},
		{name: "second class read fails with attempt", attemptID: "a1"},
		{name: "coordinator aborts attempt after first class staged", abort: true, attemptID: "a1"},
		{name: "first class restaged by a newer attempt", abort: true, attemptID: "a1", restage: "a2"},
		{name: "first class marker missing", abort: true, attemptID: "a1", restage: "-"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, dataPath, nodeHome := context.Background(), t.TempDir(), "b1/"+nodeName
			meta := backup.BackupDescriptor{
				ID: "b1", StartedAt: time.Now().UTC(), Version: Version, ServerVersion: "1.23", Status: backup.Success,
				Classes: []backup.ClassDescriptor{localClassDesc("Article"), localClassDesc("Paragraph")},
			}
			started := make(chan struct{})
			backend := newFakeBackend()
			backend.chunks = map[string][]byte{chunkKey("Article", 1): tarGzWithFile(t, "article/Shard1/marker")}
			backend.On("GetObject", ctx, nodeHome, BackupFile).Return(marshalMeta(meta), nil)
			backend.On("HomeDir", any, any, any).Return("bucket/backups/" + nodeHome)
			backend.On("SourceDataPath").Return(dataPath)
			backend.On("Read", any, nodeHome, chunkKey("Article", 1), any).Return(int64(0), nil)
			backend.On("Read", any, nodeHome, chunkKey("Paragraph", 1), any).Run(func(args mock.Arguments) {
				if tc.abort {
					close(started)
					<-args.Get(0).(context.Context).Done()
				}
			}).Return(int64(0), ErrAny)
			m := createManager(&fakeSourcer{}, nil, backend, nil)
			article := filepath.Join(dataPath, TempDirectory, "Article")

			req := Request{Method: OpRestore, ID: "b1", Backend: "gcs", Classes: []string{"Article", "Paragraph"}, Duration: time.Hour, AttemptID: tc.attemptID}
			require.Empty(t, m.OnCanCommit(ctx, &req).Err)
			require.NoError(t, m.OnCommit(ctx, &StatusRequest{Method: OpRestore, ID: "b1", Backend: "gcs", AttemptID: tc.attemptID}))
			if tc.abort {
				awaitSignal(t, started)
				if tc.restage != "" {
					require.NoError(t, os.Remove(filepath.Join(article, stagingMarkerFile)))
					stageDir(t, article, tc.restage)
				}
				require.NoError(t, m.OnAbort(ctx, &AbortRequest{Method: OpRestore, ID: "b1", AttemptID: tc.attemptID}))
			}

			require.Eventually(t, func() bool { return m.restorer.lastOp.get().ID == "" }, testHangGuard, time.Millisecond)
			_, err := os.Lstat(filepath.Join(dataPath, TempDirectory, "Paragraph"))
			assert.True(t, os.IsNotExist(err), "got %v", err)
			_, err = os.Lstat(article)
			assert.Equal(t, tc.restage == "", os.IsNotExist(err), "got %v", err)
		})
	}
}

func stageDir(t *testing.T, dir, marker string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "idx"), 0o755))
	if marker != "-" {
		require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte(marker), 0o644))
	}
}

func awaitReleaserIdle(t *testing.T, s *stagingReleaser, dataPath string) {
	t.Helper()
	sentinel := filepath.Join(dataPath, TempDirectory, "Sentinel")
	stageDir(t, sentinel, "sentinel")
	require.NoError(t, s.enqueue(releaseJob{backupID: "sentinel", attemptID: "sentinel", dirs: []string{sentinel}}))
	require.Eventually(t, func() bool { _, err := os.Lstat(sentinel); return os.IsNotExist(err) }, testHangGuard, time.Millisecond)
}

func parkReleaser(t *testing.T, r *restorer, inFlight string) {
	t.Helper()
	require.Empty(t, r.lastOp.renew("b1", inFlight, "p", "", ""))
	r.releaser.pollInterval = time.Millisecond
}

func TestHandlerReleasesOnlyItsAttemptsStaging(t *testing.T) {
	tests := []struct {
		name, class, dir, marker, attemptID string
		inFlight, wantRemoved               bool
	}{
		{"own marker", "Movies", ".backup.tmp/Movies", "a1", "a1", false, true},
		{"newer attempt", "Movies", ".backup.tmp/Movies", "a2", "a1", false, false},
		{"no marker", "Movies", ".backup.tmp/Movies", "-", "a1", false, false},
		{"release without attempt", "Movies", ".backup.tmp/Movies", "", "", false, false},
		{"parent dir", "..", ".", "a1", "a1", false, false},
		{"nested path", "Movies/movies", ".backup.tmp/Movies/movies", "a1", "a1", false, false},
		{"temp dir itself", ".", ".backup.tmp", "a1", "a1", false, false},
		{"sidecar dir", stagingSidecarDir, ".backup.tmp/" + stagingSidecarDir, "a1", "a1", false, false},
		{"coordinating dir", coordinatingDir, ".backup.tmp/" + coordinatingDir, "a1", "a1", false, false},
		{"tombstone", stagingTombstonePrefix + "6f1c", ".backup.tmp/" + stagingTombstonePrefix + "6f1c", "a1", "a1", false, false},
		{"own attempt in flight", "Movies", ".backup.tmp/Movies", "a1", "a1", true, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			target := filepath.Join(dataPath, tc.dir)
			stageDir(t, target, tc.marker)
			done := filepath.Join(dataPath, TempDirectory, "Done")
			stageDir(t, done, tc.attemptID)
			backend := newFakeBackend()
			backend.On("SourceDataPath").Return(dataPath)
			m := createManager(nil, nil, backend, nil)
			t.Cleanup(func() { require.NoError(t, m.Shutdown(boundedCtx(t))) })
			inFlight := "a0"
			if tc.inFlight {
				inFlight = tc.attemptID
			}
			parkReleaser(t, m.restorer, inFlight)

			require.NoError(t, m.OnAbort(context.Background(), newReleaseRequest("b1", "s3", "", "", tc.attemptID, []string{tc.class, "Done"})))
			if tc.inFlight {
				require.Eventually(t, func() bool { return len(m.restorer.releaser.jobs) == 0 }, testHangGuard, time.Millisecond)
				m.restorer.lastOp.reset()
			}
			awaitReleaserIdle(t, m.restorer.releaser, dataPath)

			require.Zero(t, len(m.restorer.coordChan))
			_, err := os.Lstat(done)
			assert.Equal(t, tc.attemptID != "", os.IsNotExist(err), "got %v", err)
			_, err = os.Lstat(filepath.Join(target, "idx"))
			assert.Equal(t, tc.wantRemoved, os.IsNotExist(err), "got %v", err)
		})
	}
}

func TestHandlerReportsUnqueuedStagingRelease(t *testing.T) {
	dataPath := t.TempDir()
	movies := filepath.Join(dataPath, TempDirectory, "Movies")
	stageDir(t, movies, "a1")
	backend := newFakeBackend()
	backend.On("SourceDataPath").Return(dataPath)
	m := createManager(nil, nil, backend, nil)
	parkReleaser(t, m.restorer, "a1")
	release := func() error {
		return m.OnAbort(context.Background(), newReleaseRequest("b1", "s3", "", "", "a1", []string{"Movies"}))
	}
	var full error
	for range releaseQueueSize + 2 {
		if full = release(); full != nil {
			break
		}
	}
	require.NoError(t, m.Shutdown(boundedCtx(t)))
	m.restorer.lastOp.reset()
	stopped := release()

	require.ErrorIs(t, full, errReleaseQueueFull)
	require.ErrorIs(t, stopped, errReleaserStopped)
	for _, err := range []error{full, stopped} {
		require.False(t, isUnknownOpErr(errors.New("unexpected status code 500 (abort: "+err.Error()+")")))
	}
	require.DirExists(t, movies)
	require.Empty(t, m.restorer.releaser.jobs)
}

// TestParticipantRestoreProvesForeignStaging pins that a participant resets staging of another attempt only once that attempt is finished and the handler's prover proved it dead.
func TestParticipantRestoreProvesForeignStaging(t *testing.T) {
	tests := []struct {
		name              string
		sidecar, finished bool
		barrierErr        error
		wantProofs        int
		wantInErr         []string
	}{
		{name: "barrier refused", barrierErr: errors.New("no leader"), wantProofs: 1, wantInErr: []string{"a committed restore may still need it", "no leader"}},
		{name: "barrier applied", wantProofs: 1},
		{name: "attempt not finished", sidecar: true, wantInErr: []string{`backup "b0"`, "has not been finished", "remove the dir"}},
		{name: "attempt finished by its coordinator", sidecar: true, finished: true, wantProofs: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			tempDir := filepath.Join(dataPath, TempDirectory)
			seg := stageClass(t, tempDir, "Article", "a0")
			if tc.sidecar {
				require.NoError(t, writeAttemptSidecar(tempDir, "a0", attemptSidecar{BackupID: "b0", Backend: "gcs"}))
			}
			backend := newFakeBackend()
			if tc.finished {
				raw, err := json.Marshal(attemptFinishedRecord{AttemptID: "a0", Status: backup.Failed})
				require.NoError(t, err)
				backend.attempts["b0/"+restoreAttemptKey("a0")] = raw
			}
			backend.On("HomeDir", any, any, any).Return("bucket/b1")
			backend.On("SourceDataPath").Return(dataPath)
			prover := &fakeProver{barrierErr: tc.barrierErr}
			m := NewHandler(logrus.New(), config.Backup{}, nil, &fakeSchemaManger{nodeName: nodeName}, nodeName, &fakeSourcer{},
				&fakeBackupBackendProvider{backend: backend}, &fakeRbacBackupWrapper{}, &fakeDynUserBackupWrapper{}, prover)
			m.restorer.finishWait = 0
			t.Cleanup(func() { require.NoError(t, m.Shutdown(boundedCtx(t))) })
			desc := &backup.BackupDescriptor{ID: "b1", Classes: []backup.ClassDescriptor{{Name: "Article"}}}

			_, err := m.restorer.restore(&Request{Method: OpRestore, ID: "b1", Backend: "gcs", AttemptID: "a1"}, desc, nodeStore{objectStore{backend, "b1/" + nodeName, "", "", nodeName}})
			require.NoError(t, err)
			require.Eventually(t, func() bool { return m.restorer.lastOp.get().ID == "" }, testHangGuard, time.Millisecond)
			st, err := m.restorer.status("gcs", "b1")
			require.NoError(t, err)

			require.Equal(t, tc.wantProofs, prover.barrierCalls())
			if len(tc.wantInErr) == 0 {
				require.Equal(t, backup.Success, st.Status, st.Err)
				require.NoFileExists(t, seg)
				return
			}
			require.Equal(t, backup.Failed, st.Status)
			for _, want := range append(tc.wantInErr, filepath.Join(tempDir, "Article")) {
				require.Contains(t, st.Err, want)
			}
			require.FileExists(t, seg)
		})
	}
}

// TestParticipantRestoreWritesAttemptSidecar pins the sidecar every participant entry writes before staging.
func TestParticipantRestoreWritesAttemptSidecar(t *testing.T) {
	entries := map[string]func(r *restorer, req *Request, store nodeStore) error{
		"single source": func(r *restorer, req *Request, store nodeStore) error {
			_, err := r.restore(req, &backup.BackupDescriptor{ID: req.ID}, store)
			return err
		},
		"fan-out": func(r *restorer, req *Request, store nodeStore) error {
			_, err := r.restoreFanout(req, &restorePlan{}, store)
			return err
		},
		"staging work": func(r *restorer, req *Request, store nodeStore) error {
			_, err := r.startRestore(req, store, func(context.Context, *stagedDirs) error {
				if !validAttemptID(req.AttemptID) {
					return nil
				}
				_, err := readAttemptSidecar(filepath.Join(store.SourceDataPath(), TempDirectory), req.AttemptID)
				return err
			})
			return err
		},
	}
	tests := []struct {
		name        string
		attemptID   string
		blockWrite  bool
		wantSidecar bool
	}{
		{name: "attempt", attemptID: "a1", wantSidecar: true},
		{name: "no attempt"},
		{name: "unsafe attempt id", attemptID: "../a1"},
		{name: "sidecar write fails before staging", attemptID: "a1", blockWrite: true},
	}
	for entry, run := range entries {
		for _, tc := range tests {
			t.Run(entry+", "+tc.name, func(t *testing.T) {
				dataPath := t.TempDir()
				tempDir := filepath.Join(dataPath, TempDirectory)
				sidecars := filepath.Join(tempDir, stagingSidecarDir)
				if tc.blockWrite {
					require.NoError(t, os.MkdirAll(tempDir, 0o755))
					require.NoError(t, os.WriteFile(sidecars, nil, 0o644))
				}
				backend := newFakeBackend()
				backend.On("HomeDir", any, any, any).Return("bucket/b1")
				backend.On("SourceDataPath").Return(dataPath)
				r := newRestorer(nodeName, logrus.New(), &fakeSourcer{}, nil, false)
				req := &Request{Method: OpRestore, ID: "b1", Backend: "s3", Bucket: "bkt", Path: "pfx", AttemptID: tc.attemptID}

				require.NoError(t, run(r, req, nodeStore{objectStore{backend, "b1/" + nodeName, "", "", nodeName}}))
				require.Eventually(t, func() bool { return r.lastOp.get().ID == "" }, testHangGuard, time.Millisecond)

				st, err := r.status("s3", "b1")
				require.NoError(t, err)
				if tc.blockWrite {
					require.Equal(t, backup.Failed, st.Status)
					require.Contains(t, st.Err, "record restore attempt a1")
					return
				}
				require.Equal(t, backup.Success, st.Status, st.Err)
				if !tc.wantSidecar {
					require.NoDirExists(t, sidecars)
					return
				}
				entries, err := os.ReadDir(sidecars)
				require.NoError(t, err)
				require.Len(t, entries, 1)
				sc, err := readAttemptSidecar(tempDir, tc.attemptID)
				require.NoError(t, err)
				require.Equal(t, attemptSidecar{BackupID: "b1", Backend: "s3", Bucket: "bkt", Path: "pfx", CreatedAt: sc.CreatedAt}, sc)
				require.False(t, sc.CreatedAt.IsZero())
			})
		}
	}
}
