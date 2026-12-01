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
		}, "", "", false)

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
		got, err := r.status(backend, id)
		if err != nil {
			return false
		}
		st = got
		return got.Status == backup.Success || got.Status == backup.Failed || got.Status == backup.Cancelled
	}, testHangGuard, 10*time.Millisecond)
	return st
}

const testHangGuard = 30 * time.Second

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
func runTwoClassParticipantRestore(t *testing.T, dataPath string, abort bool) Status {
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
	m := createManager(&fakeSourcer{}, nil, backend, nil)

	req := Request{Method: OpRestore, ID: twoClassBackupID, Backend: twoClassBackend, Classes: []string{twoClassGood, twoClassBad}, Duration: time.Hour}
	require.Empty(t, m.OnCanCommit(ctx, &req).Err)
	require.NoError(t, m.OnCommit(ctx, &StatusRequest{Method: OpRestore, ID: twoClassBackupID, Backend: twoClassBackend}))
	if abort {
		select {
		case <-started:
		case <-time.After(testHangGuard):
			require.FailNow(t, "second class read never started")
		}
		require.NoError(t, m.OnAbort(ctx, &AbortRequest{Method: OpRestore, ID: twoClassBackupID}))
	}
	return m.restorer.waitForTerminalStatus(t, twoClassBackend, twoClassBackupID)
}

func TestParticipantRestoreLeavesNoStagingOnFailure(t *testing.T) {
	tests := []struct {
		name  string
		abort bool
	}{
		{name: "second class read fails"},
		{name: "coordinator aborts after first class staged", abort: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			st := runTwoClassParticipantRestore(t, dataPath, tc.abort)
			require.NotEqual(t, backup.Success, st.Status)
			for _, cls := range []string{twoClassGood, twoClassBad} {
				_, err := os.Lstat(filepath.Join(dataPath, TempDirectory, cls))
				assert.True(t, os.IsNotExist(err), "staging dir for %s must be removed, got %v", cls, err)
			}
		})
	}
}
