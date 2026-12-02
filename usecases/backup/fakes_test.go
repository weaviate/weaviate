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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/stretchr/testify/mock"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
)

var chunks map[string][]byte

func init() {
	path := "test_data/chunk-1.tar.gz"
	data, err := os.ReadFile(path)
	if err != nil {
		panic("missing test file: " + path)
	}

	chunks = map[string][]byte{
		chunkKey("Article", 1): data,
	}
}

type fakeBackupBackendProvider struct {
	backend modulecapabilities.BackupBackend
	err     error
}

func (bsp *fakeBackupBackendProvider) BackupBackend(backend string, _ modulecapabilities.BackendUseCase) (modulecapabilities.BackupBackend, error) {
	return bsp.backend, bsp.err
}

func (bsp *fakeBackupBackendProvider) EnabledBackupBackends() []modulecapabilities.BackupBackend {
	return []modulecapabilities.BackupBackend{bsp.backend}
}

type fakeSourcer struct {
	mock.Mock
	adoptMu sync.Mutex
	adopted []adoptedRecords
}

type adoptedRecords struct {
	indexPath, node, sourceNode string
	// Shards already staged under indexPath when the call ran.
	stagedShards []string
}

func (s *fakeSourcer) AdoptRestoredMigrationRecords(indexPath string, desc *backup.ClassDescriptor,
	node, sourceNode string,
) error {
	var staged []string
	for _, shard := range desc.Shards {
		if _, err := os.Stat(filepath.Join(indexPath, shard.Name)); err == nil {
			staged = append(staged, shard.Name)
		}
	}
	s.adoptMu.Lock()
	defer s.adoptMu.Unlock()
	s.adopted = append(s.adopted, adoptedRecords{indexPath, node, sourceNode, staged})
	return nil
}

func (s *fakeSourcer) adoptedCalls() []adoptedRecords {
	s.adoptMu.Lock()
	defer s.adoptMu.Unlock()
	return append([]adoptedRecords(nil), s.adopted...)
}

func (s *fakeSourcer) ReleaseBackup(ctx context.Context, id, class string) error {
	args := s.Called(ctx, id, class)
	return args.Error(0)
}

func (s *fakeSourcer) Backupable(ctx context.Context, classes []string) error {
	args := s.Called(ctx, classes)
	return args.Error(0)
}

func (s *fakeSourcer) BackupDescriptors(ctx context.Context, bakid string, classes []string, baseDescr []*backup.BaseBackupDescriptor,
) <-chan backup.ClassDescriptor {
	args := s.Called(ctx, bakid, classes, baseDescr)
	return args.Get(0).(<-chan backup.ClassDescriptor)
}

type fakeBackend struct {
	mock.Mock
	sync.RWMutex
	meta     backup.BackupDescriptor
	glMeta   backup.DistributedBackupDescriptor
	files    map[string][]byte
	chunks   map[string][]byte
	doneChan chan bool
	// attempts holds restore attempt finished objects by backup id and key, outside the mock.
	attempts       map[string][]byte
	attemptPutErr  error
	attemptGetErr  error
	attemptPutHook func()
}

func (fb *fakeBackend) finishedAttempt(backupID, attemptID string) (attemptFinishedRecord, bool) {
	fb.RLock()
	defer fb.RUnlock()
	var rec attemptFinishedRecord
	raw, ok := fb.attempts[backupID+"/"+restoreAttemptKey(attemptID)]
	if !ok {
		return rec, false
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return rec, false
	}
	return rec, true
}

func (fb *fakeBackend) setFinishedAttempt(backupID string, rec attemptFinishedRecord) {
	fb.Lock()
	defer fb.Unlock()
	raw, err := json.Marshal(rec)
	if err != nil {
		panic(err)
	}
	fb.attempts[backupID+"/"+restoreAttemptKey(rec.AttemptID)] = raw
}

func (fb *fakeBackend) getMetaStatus() (backup.Status, string) {
	fb.RLock()
	defer fb.RUnlock()
	return fb.meta.Status, fb.meta.Error
}

func (fb *fakeBackend) getMetaBaseBackupID() string {
	fb.RLock()
	defer fb.RUnlock()
	return fb.meta.BaseBackupID
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		doneChan: make(chan bool),
		files:    map[string][]byte{},
		chunks:   chunks,
		attempts: map[string][]byte{},
	}
}

func (fb *fakeBackend) HomeDir(backupID, overrideBucket, overridePath string) string {
	fb.RLock()
	defer fb.RUnlock()
	args := fb.Called(overrideBucket, overridePath, backupID)
	return args.String(0)
}

func (fb *fakeBackend) AllBackups(ctx context.Context) ([]*backup.DistributedBackupDescriptor, error) {
	fb.RLock()
	defer fb.RUnlock()
	args := fb.Called(ctx)
	if args.Get(0) != nil {
		return args.Get(0).([]*backup.DistributedBackupDescriptor), args.Error(1)
	}
	return nil, args.Error(1)
}

func (fb *fakeBackend) PutFile(ctx context.Context, backupID, key, srcPath, overrideBucket, overridePath string) error {
	fb.Lock()
	defer fb.Unlock()
	args := fb.Called(ctx, backupID, key, srcPath)
	return args.Error(0)
}

func (fb *fakeBackend) PutObject(ctx context.Context, backupID, key, overrideBucket, overridePath string, bytes []byte) error {
	if fb.attemptPutHook != nil && strings.HasPrefix(key, restoreAttemptsKeyDir+"/") {
		fb.attemptPutHook()
	}
	fb.Lock()
	defer fb.Unlock()
	if strings.HasPrefix(key, restoreAttemptsKeyDir+"/") {
		if err := ctx.Err(); err != nil {
			return err
		}
		if fb.attemptPutErr != nil {
			return fb.attemptPutErr
		}
		fb.attempts[backupID+"/"+key] = bytes
		return nil
	}
	args := fb.Called(ctx, backupID, key, bytes)
	if args.Error(0) != nil {
		// A write that fails leaves the previous object in place, which is the
		// whole point of the tests that make one fail.
		return args.Error(0)
	}
	switch key {
	case BackupFile:
		json.Unmarshal(bytes, &fb.meta)
	case GlobalBackupFile, GlobalRestoreFile:
		json.Unmarshal(bytes, &fb.glMeta)
		if fb.glMeta.Status == backup.Success || fb.glMeta.Status == backup.Failed {
			close(fb.doneChan)
		}
	default:
		// do nothing
	}
	return args.Error(0)
}

func (fb *fakeBackend) GetObject(ctx context.Context, backupID, key, overrideBucket, overridePath string) ([]byte, error) {
	fb.RLock()
	defer fb.RUnlock()

	// For GlobalRestoreFile, dynamically return current glMeta state if it has been set
	// by PutObject during an active restore. This allows coordinator code to read the
	// current status (e.g., to check for cancellation) without requiring explicit mock
	// expectations for each read. Falls back to mock expectations for tests that
	// explicitly set them (like status check tests).
	if strings.HasPrefix(key, restoreAttemptsKeyDir+"/") {
		if fb.attemptGetErr != nil {
			return nil, fb.attemptGetErr
		}
		raw, ok := fb.attempts[backupID+"/"+key]
		if !ok {
			return nil, backup.NewErrNotFound(fmt.Errorf("no %s", key))
		}
		return raw, nil
	}
	if key == GlobalRestoreFile && fb.glMeta.ID != "" {
		bytes, err := json.Marshal(fb.glMeta)
		if err != nil {
			return nil, err
		}
		return bytes, nil
	}

	args := fb.Called(ctx, backupID, key)
	if args.Get(0) != nil {
		return args.Get(0).([]byte), args.Error(1)
	}
	return nil, args.Error(1)
}

func (fb *fakeBackend) Initialize(ctx context.Context, backupID, overrideBucket, overridePath string) error {
	fb.Lock()
	defer fb.Unlock()
	args := fb.Called(ctx, backupID)
	return args.Error(0)
}

func (fb *fakeBackend) SourceDataPath() string {
	fb.RLock()
	defer fb.RUnlock()
	if !slices.ContainsFunc(fb.ExpectedCalls, func(c *mock.Call) bool { return c.Method == "SourceDataPath" }) {
		return ""
	}
	args := fb.Called()
	return args.String(0)
}

func (fb *fakeBackend) IsExternal() bool {
	return true
}

func (fb *fakeBackend) Name() string {
	return "fakeBackend"
}

func (fb *fakeBackend) Read(ctx context.Context, backupID, key, overrideBucket, overridePath string, w io.WriteCloser) (int64, error) {
	fb.Lock()
	defer fb.Unlock()
	defer w.Close()

	args := fb.Called(ctx, backupID, key, w)
	if err := args.Error(1); err != nil {
		return 0, err
	}

	if data := fb.chunks[key]; data != nil {
		io.Copy(w, bytes.NewReader(data))
	}
	return 0, args.Error(1)
}

func (fb *fakeBackend) Write(ctx context.Context, backupID, key, overrideBucket, overridePath string, r backup.ReadCloserWithError) (int64, error) {
	fb.Lock()
	defer fb.Unlock()
	defer r.Close()

	args := fb.Called(ctx, backupID, key, r)
	if err := args.Error(1); err != nil {
		return 0, err
	}
	buf := bytes.Buffer{}
	n, err := io.Copy(&buf, r)
	fb.files[backupID+"/"+key] = buf.Bytes()

	return n, err
}

// fakeProver records proof calls; onWait runs inside WaitForUpdate, like a local FSM catching up.
type fakeProver struct {
	mu         sync.Mutex
	index      uint64
	barrierErr error
	onWait     func() error
	onBarrier  func() uint64 // replaces index when set
	onWaitIdx  func(idx uint64) error
	barriers   int
	waits      []uint64
}

func (p *fakeProver) AppliedIndexBarrier(context.Context) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.barriers++
	if p.onBarrier != nil {
		return p.onBarrier(), p.barrierErr
	}
	return p.index, p.barrierErr
}

func (p *fakeProver) WaitForUpdate(_ context.Context, idx uint64) error {
	p.mu.Lock()
	p.waits = append(p.waits, idx)
	onWait, onWaitIdx := p.onWait, p.onWaitIdx
	p.mu.Unlock()
	if onWaitIdx != nil {
		return onWaitIdx(idx)
	}
	if onWait != nil {
		return onWait()
	}
	return nil
}

// commitRace models an entry committing at index 2, and its attempt's finished object appearing, right after the first proof call returns.
type commitRace struct {
	committed atomic.Bool
}

func (c *commitRace) barrier() uint64 {
	if c.committed.Swap(true) {
		return 2
	}
	return 1
}

func (c *commitRace) finishedObject(raw []byte) ([]byte, error) {
	if !c.committed.Swap(true) {
		return nil, backup.NewErrNotFound(errors.New("not finished yet"))
	}
	return raw, nil
}

func (p *fakeProver) barrierCalls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.barriers
}
