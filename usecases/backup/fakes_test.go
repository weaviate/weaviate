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
	"time"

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
	shardDesignations map[string]map[string]string,
) <-chan backup.ClassDescriptor {
	args := s.Called(ctx, bakid, classes, baseDescr, shardDesignations)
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
	// serveWrittenGlobalBackupMeta opts a test into reading GlobalBackupFile back as written, like GlobalRestoreFile already is.
	serveWrittenGlobalBackupMeta bool
	// attempts holds restore attempt finished objects by backup id and key, outside the mock.
	attempts       map[string][]byte
	attemptPutErr  error
	attemptPutHook func()
}

func (fb *fakeBackend) finishedAttempt(backupID, attemptID string) (attemptFinishedRecord, bool) {
	fb.RLock()
	defer fb.RUnlock()
	var rec attemptFinishedRecord
	raw, ok := fb.attempts[backupID+"/"+restoreAttemptKey(attemptID)]
	return rec, ok && json.Unmarshal(raw, &rec) == nil
}

func (fb *fakeBackend) globalMetaStatus() backup.Status {
	fb.RLock()
	defer fb.RUnlock()
	return fb.glMeta.Status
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

func (fb *fakeBackend) getMetaStamp() (string, bool) {
	fb.RLock()
	defer fb.RUnlock()
	return fb.meta.Version, fb.meta.DedupeReplicas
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
		if err := errors.Join(ctx.Err(), fb.attemptPutErr); err != nil {
			return err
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

	if strings.HasPrefix(key, restoreAttemptsKeyDir+"/") {
		if raw, ok := fb.attempts[backupID+"/"+key]; ok {
			return raw, nil
		}
		return nil, backup.NewErrNotFound(fmt.Errorf("no %s", key))
	}

	// For GlobalRestoreFile, dynamically return current glMeta state if it has been set
	// by PutObject during an active restore. This allows coordinator code to read the
	// current status (e.g., to check for cancellation) without requiring explicit mock
	// expectations for each read. Falls back to mock expectations for tests that
	// explicitly set them (like status check tests).
	if key == GlobalRestoreFile && fb.glMeta.ID != "" {
		bytes, err := json.Marshal(fb.glMeta)
		if err != nil {
			return nil, err
		}
		return bytes, nil
	}

	if key == GlobalBackupFile && fb.serveWrittenGlobalBackupMeta && fb.glMeta.ID != "" {
		return json.Marshal(fb.glMeta)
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

// fakeDedupePlanner returns a canned plan and records every call's arguments.
type fakeDedupePlanner struct {
	plan                *DedupePlan
	panicWith           interface{}
	blockUntilCancelled bool
	onPlan              func()

	mu           sync.Mutex
	calls        []dedupePlanCall
	sawCancelled bool
}

type dedupePlanCall struct {
	classes      []string
	budget       time.Duration
	participants map[string]struct{}
	preferred    map[string]map[string]string
	cancelled    func() bool
}

func (f *fakeDedupePlanner) PlanDesignatedShards(ctx context.Context, classes []string, budget time.Duration,
	participants map[string]struct{}, preferred map[string]map[string]string, cancelled func() bool,
) *DedupePlan {
	f.mu.Lock()
	f.calls = append(f.calls, dedupePlanCall{classes: classes, budget: budget, participants: participants, preferred: preferred, cancelled: cancelled})
	f.mu.Unlock()
	if f.onPlan != nil {
		f.onPlan()
	}
	if f.panicWith != nil {
		panic(f.panicWith)
	}
	for f.blockUntilCancelled && !cancelled() {
		select {
		case <-ctx.Done():
			return f.plan
		case <-time.After(5 * time.Millisecond):
		}
	}
	if f.blockUntilCancelled {
		f.mu.Lock()
		f.sawCancelled = true
		f.mu.Unlock()
	}
	return f.plan
}

func (f *fakeDedupePlanner) recordedCalls() []dedupePlanCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeDedupePlanner) observedCancel() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sawCancelled
}

// fakeProver records proof calls; onWait runs inside WaitForUpdate, like a local FSM catching up.
type fakeProver struct {
	mu         sync.Mutex
	index      uint64
	barrierErr error
	onBarrier  func() uint64
	onWait     func(idx uint64) error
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
	onWait := p.onWait
	p.mu.Unlock()
	if onWait != nil {
		return onWait(idx)
	}
	return nil
}

func (p *fakeProver) barrierCalls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.barriers
}
