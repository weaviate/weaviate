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
			Timeout: _TimeoutShardCommit,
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
			Timeout: _TimeoutShardCommit,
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

func (r *restorer) waitForTerminalStatus(t *testing.T, backend, id string) Status {
	t.Helper()
	var st Status
	require.Eventually(t, func() bool {
		if r.lastOp.get().ID == id {
			return false
		}
		got, err := r.status(backend, id)
		if err != nil {
			return false
		}
		st = got
		return got.Status == backup.Success || got.Status == backup.Failed || got.Status == backup.Cancelled
	}, testHangGuard, 10*time.Millisecond)
	return st
}

const (
	twoClassBackend  = "gcs"
	twoClassBackupID = "staging-cleanup"
	twoClassGood     = "Article"
	twoClassBad      = "Paragraph"
)

func twoClassDesc(t *testing.T, cls string) backup.ClassDescriptor {
	t.Helper()
	state, err := json.Marshal(&sharding.State{
		IndexID: cls,
		Physical: map[string]sharding.Physical{"Shard1": {
			Name:           "Shard1",
			BelongsToNodes: []string{nodeName},
		}},
	})
	require.NoError(t, err)
	schema, err := json.Marshal(&models.Class{Class: cls})
	require.NoError(t, err)
	return backup.ClassDescriptor{
		Name:          cls,
		Schema:        schema,
		ShardingState: state,
		Chunks:        map[int32][]string{1: {"dir1/file1"}},
		Shards:        []*backup.ShardDescriptor{{Name: "Shard1", Node: nodeName, Files: []string{"dir1/file1"}}},
	}
}

// runTwoClassParticipantRestore stages twoClassGood, then fails (or, with abort, cancels) the read of twoClassBad.
func runTwoClassParticipantRestore(t *testing.T, dataPath string, abort bool, attemptID string, prover appliedIndexProver, setup ...func(*fakeBackend)) Status {
	t.Helper()
	ctx := context.Background()
	nodeHome := twoClassBackupID + "/" + nodeName
	meta := backup.BackupDescriptor{
		ID:            twoClassBackupID,
		StartedAt:     time.Now().UTC(),
		Version:       Version,
		ServerVersion: "1.23",
		Status:        backup.Success,
		Classes:       []backup.ClassDescriptor{twoClassDesc(t, twoClassGood), twoClassDesc(t, twoClassBad)},
	}
	started := make(chan struct{})
	badRead := func(mock.Arguments) {}
	if abort {
		badRead = func(args mock.Arguments) {
			close(started)
			<-args.Get(0).(context.Context).Done()
		}
	}
	backend := newFakeBackend()
	backend.chunks = map[string][]byte{chunkKey(twoClassGood, 1): tarGzWithFile(t, strings.ToLower(twoClassGood)+"/Shard1/marker")}
	backend.On("GetObject", ctx, nodeHome, BackupFile).Return(marshalMeta(meta), nil)
	backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/backups/" + nodeHome)
	backend.On("SourceDataPath").Return(dataPath)
	backend.On("Read", any, nodeHome, chunkKey(twoClassGood, 1), mock.Anything).Return(int64(0), nil)
	backend.On("Read", any, nodeHome, chunkKey(twoClassBad, 1), mock.Anything).Run(badRead).Return(int64(0), ErrAny)
	for _, f := range setup {
		f(backend)
	}
	m := createManager(&fakeSourcer{}, nil, backend, nil)
	m.restorer.prover = prover

	req := Request{Method: OpRestore, ID: twoClassBackupID, Backend: twoClassBackend, Classes: []string{twoClassGood, twoClassBad}, Duration: time.Hour, AttemptID: attemptID}
	require.Empty(t, m.OnCanCommit(ctx, &req).Err)
	require.NoError(t, m.OnCommit(ctx, &StatusRequest{Method: OpRestore, ID: twoClassBackupID, Backend: twoClassBackend}))
	if abort {
		select {
		case <-started:
		case <-time.After(testHangGuard):
			require.FailNow(t, "second class read never started")
		}
		require.NoError(t, m.OnAbort(ctx, &AbortRequest{Method: OpRestore, ID: twoClassBackupID, AttemptID: attemptID}))
	}
	return m.restorer.waitForTerminalStatus(t, twoClassBackend, twoClassBackupID)
}

func TestParticipantRestoreLeavesNoStagingOnFailure(t *testing.T) {
	tests := []struct {
		name      string
		abort     bool
		attemptID string
	}{
		{name: "second class read fails"},
		{name: "coordinator aborts after first class staged", abort: true},
		{name: "second class read fails with attempt", attemptID: "a1"},
		{name: "coordinator aborts attempt after first class staged", abort: true, attemptID: "a1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			st := runTwoClassParticipantRestore(t, dataPath, tc.abort, tc.attemptID, nil)
			require.NotEqual(t, backup.Success, st.Status)
			for _, cls := range []string{twoClassGood, twoClassBad} {
				_, err := os.Lstat(filepath.Join(dataPath, TempDirectory, cls))
				assert.True(t, os.IsNotExist(err), "staging dir for %s must be removed, got %v", cls, err)
			}
		})
	}
}

// TestParticipantRestoreProvesForeignStagingWithHandlerProver pins that a participant attempt proves foreign staging dead with the handler's prover.
func TestParticipantRestoreProvesForeignStagingWithHandlerProver(t *testing.T) {
	dataPath := t.TempDir()
	foreign := filepath.Join(dataPath, TempDirectory, twoClassGood)
	require.NoError(t, os.MkdirAll(foreign, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(foreign, stagingMarkerFile), []byte("a0"), 0o644))
	prover := &fakeProver{barrierErr: errors.New("no leader")}

	st := runTwoClassParticipantRestore(t, dataPath, false, "a1", prover)

	require.Equal(t, backup.Failed, st.Status)
	require.Contains(t, st.Err, foreign)
	require.Equal(t, 1, prover.barrierCalls())
	marker, err := os.ReadFile(filepath.Join(foreign, stagingMarkerFile))
	require.NoError(t, err)
	require.Equal(t, "a0", string(marker))
}

func TestRestorerRemoveStagedKeepsOtherAttempts(t *testing.T) {
	tests := []struct {
		name        string
		attemptID   string
		marker      string
		wantRemoved bool
	}{
		{name: "own marker", attemptID: "a1", marker: "a1", wantRemoved: true},
		{name: "newer attempt marker", attemptID: "a1", marker: "a2"},
		{name: "marker missing", attemptID: "a1"},
		{name: "legacy attempt", wantRemoved: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), TempDirectory, "Movies")
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "movies"), 0o755))
			if tc.marker != "" {
				require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte(tc.marker), 0o644))
			}
			r := newRestorer(nodeName, logrus.New(), nil, nil, false)
			staged := &stagedDirs{attemptID: tc.attemptID}
			staged.record(dir)

			r.removeStaged(twoClassBackupID, staged)

			_, err := os.Lstat(dir)
			if tc.wantRemoved {
				require.True(t, os.IsNotExist(err), "staging dir must be removed, got %v", err)
				return
			}
			require.NoError(t, err)
		})
	}
}

const testHangGuard = 30 * time.Second

func boundedCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), testHangGuard)
	t.Cleanup(cancel)
	return ctx
}

func stageDir(t *testing.T, dir, marker string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "idx"), 0o755))
	if marker != "-" {
		require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte(marker), 0o644))
	}
}

func TestHandlerReleasesOnlyItsAttemptsStaging(t *testing.T) {
	tests := []struct {
		name        string
		class       string
		dir         string
		marker      string
		attemptID   string
		wantRemoved bool
	}{
		{name: "own marker", class: "Movies", dir: ".backup.tmp/Movies", marker: "a1", attemptID: "a1", wantRemoved: true},
		{name: "newer attempt", class: "Movies", dir: ".backup.tmp/Movies", marker: "a2", attemptID: "a1"},
		{name: "no marker", class: "Movies", dir: ".backup.tmp/Movies", marker: "-", attemptID: "a1"},
		{name: "release without attempt", class: "Movies", dir: ".backup.tmp/Movies", marker: ""},
		{name: "parent escape", class: "../victim", dir: "victim", marker: "a1", attemptID: "a1"},
		{name: "nested path", class: "Movies/movies", dir: ".backup.tmp/Movies/movies", marker: "a1", attemptID: "a1"},
		{name: "sidecar dir", class: stagingSidecarDir, dir: ".backup.tmp/" + stagingSidecarDir, marker: "a1", attemptID: "a1"},
		{name: "temp dir itself", class: ".", dir: ".backup.tmp", marker: "a1", attemptID: "a1"},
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

			require.NoError(t, m.OnAbort(context.Background(), &AbortRequest{
				Method: OpReleaseStaging, ID: "b1", Backend: "s3", AttemptID: tc.attemptID, ReleaseClasses: []string{tc.class, "Done"},
			}))
			awaitReleaserIdle(t, m.restorer.releaser, dataPath)

			_, err := os.Lstat(done)
			assert.Equal(t, tc.attemptID != "", os.IsNotExist(err), "a release with an attempt id removes its own staging, got %v", err)
			_, err = os.Lstat(filepath.Join(target, "idx"))
			if tc.wantRemoved {
				require.True(t, os.IsNotExist(err), "released staging must be removed, got %v", err)
				return
			}
			require.NoError(t, err, "staging of another owner must be kept")
		})
	}
}

func awaitReleaserIdle(t *testing.T, s *stagingReleaser, dataPath string) {
	t.Helper()
	sentinel := filepath.Join(dataPath, TempDirectory, "Sentinel")
	stageDir(t, sentinel, "sentinel")
	require.NoError(t, s.enqueue(releaseJob{backupID: "sentinel", attemptID: "sentinel", dirs: []string{sentinel}}))
	require.Eventually(t, func() bool { _, err := os.Lstat(sentinel); return os.IsNotExist(err) }, testHangGuard, time.Millisecond)
}

func TestStagingReleaserWaitsForInFlightAttempt(t *testing.T) {
	tests := []struct {
		name        string
		swapMarker  bool
		wantRemoved bool
	}{
		{name: "removed once the attempt ends", wantRemoved: true},
		{name: "kept when restaged meanwhile", swapMarker: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			dir := filepath.Join(dataPath, TempDirectory, "Movies")
			done := filepath.Join(dataPath, TempDirectory, "Done")
			stageDir(t, dir, "a1")
			stageDir(t, done, "a1")
			r := newRestorer(nodeName, logrus.New(), nil, nil, false)
			r.releaser.pollInterval = time.Millisecond
			waiting := make(chan struct{}, 1)
			r.releaser.onInFlightWait = func(string) {
				select {
				case waiting <- struct{}{}:
				default:
				}
			}
			t.Cleanup(func() { require.NoError(t, r.releaser.shutdown(boundedCtx(t))) })
			require.Empty(t, r.lastOp.renew("b1", "a1", "path", "", ""))

			require.NoError(t, r.releaser.enqueue(releaseJob{backupID: "b1", attemptID: "a1", dirs: []string{dir}}))
			require.NoError(t, r.releaser.enqueue(releaseJob{backupID: "b1", attemptID: "a1", dirs: []string{done}}))

			select {
			case <-waiting:
			case <-time.After(testHangGuard):
				require.FailNow(t, "the release never waited for the in-flight attempt")
			}
			require.DirExists(t, dir)
			if tc.swapMarker {
				require.NoError(t, os.WriteFile(filepath.Join(dir, stagingMarkerFile), []byte("a2"), 0o644))
			}
			r.lastOp.reset()

			require.Eventually(t, func() bool { _, err := os.Lstat(done); return os.IsNotExist(err) }, testHangGuard, time.Millisecond)
			_, err := os.Lstat(dir)
			if tc.wantRemoved {
				require.True(t, os.IsNotExist(err), "got %v", err)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestStagingReleaserShutdownDropsQueuedJobs(t *testing.T) {
	dataPath := t.TempDir()
	queued := filepath.Join(dataPath, TempDirectory, "Queued")
	late := filepath.Join(dataPath, TempDirectory, "Late")
	stageDir(t, queued, "a1")
	stageDir(t, late, "a1")
	r := newRestorer(nodeName, logrus.New(), nil, nil, false)
	require.Empty(t, r.lastOp.renew("b1", "a1", "path", "", ""))
	require.NoError(t, r.releaser.enqueue(releaseJob{backupID: "b1", attemptID: "a1", dirs: []string{queued}}))
	require.NoError(t, r.releaser.enqueue(releaseJob{backupID: "b1", attemptID: "a1", dirs: []string{queued}}))

	require.NoError(t, r.releaser.shutdown(boundedCtx(t)))
	r.lastOp.reset()
	require.ErrorIs(t, r.releaser.enqueue(releaseJob{backupID: "b1", attemptID: "a1", dirs: []string{late}}), errReleaserStopped)

	assert.DirExists(t, queued)
	assert.DirExists(t, late)
	assert.Empty(t, r.releaser.jobs)
}

func TestHandlerReportsUnqueuedStagingRelease(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(t *testing.T, m *Handler, dataPath string)
		wantErr error
	}{
		{name: "queue full", prepare: fillReleaseQueue, wantErr: errReleaseQueueFull},
		{name: "releaser stopped", prepare: func(t *testing.T, m *Handler, _ string) {
			require.NoError(t, m.restorer.releaser.shutdown(boundedCtx(t)))
		}, wantErr: errReleaserStopped},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			backend := newFakeBackend()
			backend.On("SourceDataPath").Return(dataPath)
			stageDir(t, filepath.Join(dataPath, TempDirectory, "Movies"), "a1")
			m := createManager(nil, nil, backend, nil)
			t.Cleanup(func() {
				m.restorer.lastOp.reset()
				require.NoError(t, m.Shutdown(boundedCtx(t)))
			})
			tc.prepare(t, m, dataPath)

			err := m.OnAbort(context.Background(), &AbortRequest{
				Method: OpReleaseStaging, ID: "b1", Backend: "s3", AttemptID: "a1", ReleaseClasses: []string{"Movies"},
			})

			require.ErrorIs(t, err, tc.wantErr)
			require.False(t, isUnknownOpErr(err))
			require.False(t, isUnknownOpErr(errors.New("unexpected status code 500 (abort: "+err.Error()+")")))
			require.DirExists(t, filepath.Join(dataPath, TempDirectory, "Movies"))
		})
	}
}

func fillReleaseQueue(t *testing.T, m *Handler, _ string) {
	t.Helper()
	require.Empty(t, m.restorer.lastOp.renew("b1", "a1", "path", "", ""))
	waiting := make(chan struct{}, 1)
	m.restorer.releaser.onInFlightWait = func(string) {
		select {
		case waiting <- struct{}{}:
		default:
		}
	}
	release := &AbortRequest{Method: OpReleaseStaging, ID: "b1", Backend: "s3", AttemptID: "a1", ReleaseClasses: []string{"Movies"}}
	require.NoError(t, m.OnAbort(context.Background(), release))
	select {
	case <-waiting:
	case <-time.After(testHangGuard):
		require.FailNow(t, "the release worker never picked up the first job")
	}
	for i := 0; i < releaseQueueSize; i++ {
		require.NoError(t, m.OnAbort(context.Background(), release))
	}
}

func TestValidReleaseClass(t *testing.T) {
	tests := []struct {
		name string
		want bool
	}{
		{name: "Movies", want: true},
		{name: "Movies_2", want: true},
		{name: ""},
		{name: "."},
		{name: ".."},
		{name: "../x"},
		{name: "a/b"},
		{name: `a\b`},
		{name: "/abs"},
		{name: stagingSidecarDir},
		{name: coordinatingDir},
		{name: stagingTombstonePrefix + "6f1c"},
		{name: stagingTombstonePrefix},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, validReleaseClass(tc.name))
		})
	}
}

// TestParticipantRestoreWritesAttemptSidecar pins the sidecar a participant writes before staging.
func TestParticipantRestoreWritesAttemptSidecar(t *testing.T) {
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
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			sidecars := filepath.Join(dataPath, TempDirectory, stagingSidecarDir)
			if tc.blockWrite {
				require.NoError(t, os.MkdirAll(filepath.Dir(sidecars), 0o755))
				require.NoError(t, os.WriteFile(sidecars, nil, 0o644))
			}

			st := runTwoClassParticipantRestore(t, dataPath, false, tc.attemptID, nil)

			require.Equal(t, backup.Failed, st.Status)
			if tc.blockWrite {
				require.Contains(t, st.Err, "record restore attempt a1")
				require.NoDirExists(t, filepath.Join(dataPath, TempDirectory, twoClassGood))
				return
			}
			if !tc.wantSidecar {
				require.NoDirExists(t, sidecars)
				return
			}
			sc, err := readAttemptSidecar(filepath.Join(dataPath, TempDirectory), tc.attemptID)
			require.NoError(t, err)
			require.Equal(t, twoClassBackupID, sc.BackupID)
			require.Equal(t, twoClassBackend, sc.Backend)
			require.False(t, sc.CreatedAt.IsZero())
		})
	}
}

// TestParticipantRestoreKeepsStagingOfLiveAttempt pins that a new attempt keeps staging of an attempt its coordinator has not finished.
func TestParticipantRestoreKeepsStagingOfLiveAttempt(t *testing.T) {
	tests := []struct {
		name      string
		live      backup.DistributedBackupDescriptor
		finished  bool
		wantKept  bool
		wantInErr []string
	}{
		{name: "still finalizing", live: backup.DistributedBackupDescriptor{ID: "b0", AttemptID: "a0", Status: backup.Finalizing}, wantKept: true, wantInErr: []string{`backup "b0"`, "has not been finished", "remove the dir"}},
		{name: "canceled while finalizing", live: backup.DistributedBackupDescriptor{ID: "b0", AttemptID: "a0", Status: backup.Cancelled, FinishedAttemptID: "a0"}, wantKept: true, wantInErr: []string{"has not been finished"}},
		{name: "finished by its coordinator", live: backup.DistributedBackupDescriptor{ID: "b0", AttemptID: "a0", Status: backup.Failed}, finished: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			tempDir := filepath.Join(dataPath, TempDirectory)
			live := filepath.Join(tempDir, twoClassGood)
			seg := filepath.Join(live, strings.ToLower(twoClassGood), "Shard1", "seg.db")
			require.NoError(t, os.MkdirAll(filepath.Dir(seg), 0o755))
			require.NoError(t, os.WriteFile(seg, []byte("live"), 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(live, stagingMarkerFile), []byte("a0"), 0o644))
			require.NoError(t, writeAttemptSidecar(tempDir, "a0", attemptSidecar{BackupID: "b0", Backend: twoClassBackend}))

			st := runTwoClassParticipantRestore(t, dataPath, false, "a1", &fakeProver{}, func(fb *fakeBackend) {
				fb.glMeta = tc.live
				if tc.finished {
					fb.setFinishedAttempt("b0", attemptFinishedRecord{AttemptID: "a0", Status: backup.Failed})
				}
			})
			require.NotEqual(t, backup.Success, st.Status)

			if !tc.wantKept {
				require.NoFileExists(t, seg)
				return
			}
			require.Contains(t, st.Err, live)
			for _, want := range tc.wantInErr {
				require.Contains(t, st.Err, want)
			}
			require.NoError(t, RestoreClassDir(dataPath)(twoClassGood))
			got, err := os.ReadFile(filepath.Join(dataPath, strings.ToLower(twoClassGood), "Shard1", "seg.db"))
			require.NoError(t, err, "attempt a0 is not finished, yet a1 wiped the staging its RESTORE_CLASS adopts")
			require.Equal(t, "live", string(got))
		})
	}
}

// TestRestoreReleaseNeverReachesAbortChannel pins that a staging release never lands in the running attempt's coordinator channel.
func TestRestoreReleaseNeverReachesAbortChannel(t *testing.T) {
	backend := newFakeBackend()
	backend.On("SourceDataPath").Return(t.TempDir())
	m := createManager(nil, nil, backend, nil)
	t.Cleanup(func() { require.NoError(t, m.Shutdown(boundedCtx(t))) })
	require.Empty(t, m.restorer.lastOp.renew("b1", "a1", "p", "", ""))

	require.NoError(t, m.OnAbort(context.Background(), newReleaseRequest("b1", twoClassBackend, "", "", "a1", []string{"Movies"})))

	require.Zero(t, len(m.restorer.coordChan))
}
