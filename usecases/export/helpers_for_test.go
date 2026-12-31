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

package export

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/export"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/usecases/config"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

// testMetrics creates a fresh ExportMetrics registered on an isolated
// Prometheus registry so parallel tests don't interfere.
func testMetrics() *ExportMetrics {
	return NewExportMetrics(prometheus.NewRegistry())
}

// fakeNodeResolver resolves node names to hostnames from a static map.
type fakeNodeResolver struct {
	nodes     map[string]string
	nodeCount int
}

func (r *fakeNodeResolver) NodeHostname(nodeName string) (string, bool) {
	host, ok := r.nodes[nodeName]
	return host, ok
}

func (r *fakeNodeResolver) NodeCount() int {
	if r.nodeCount > 0 {
		return r.nodeCount
	}
	return len(r.nodes) + 1 // +1 for local node
}

// blockingSelector blocks SnapshotShards until blockCh is closed.
type blockingSelector struct {
	blockCh   chan struct{}
	classList []string
	called    bool
	calledMu  sync.Mutex
	calledCh  chan struct{}
	once      sync.Once
}

func newBlockingSelector() *blockingSelector {
	return &blockingSelector{
		blockCh:  make(chan struct{}),
		calledCh: make(chan struct{}),
	}
}

func (s *blockingSelector) initCalledCh() {
	s.once.Do(func() {
		if s.calledCh == nil {
			s.calledCh = make(chan struct{})
		}
	})
}

// waitForCall blocks until SnapshotShards has been called or the timeout
// expires.
func (s *blockingSelector) waitForCall(t *testing.T) {
	t.Helper()
	select {
	case <-s.calledCh:
	case <-time.After(5 * time.Second):
		t.Fatal("SnapshotShards was not called within timeout")
	}
}

func (s *blockingSelector) ListClasses(_ context.Context) []string {
	return s.classList
}

func (s *blockingSelector) ShardOwnership(_ context.Context, _ string) (map[string][]string, error) {
	return nil, nil
}

func (s *blockingSelector) IsMultiTenant(_ context.Context, _ string) bool {
	return false
}

func (s *blockingSelector) IsAsyncReplicationEnabled(_ context.Context, _ string) bool {
	return true
}

func (s *blockingSelector) SnapshotShards(ctx context.Context, _ string, _ []string, _ string) ([]ShardSnapshotResult, error) {
	s.initCalledCh()
	s.calledMu.Lock()
	if !s.called {
		s.called = true
		close(s.calledCh)
	}
	s.calledMu.Unlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.blockCh:
		return nil, fmt.Errorf("test: blocking selector unblocked")
	}
}

// fakeSelector is a configurable test Selector. With no shards configured it
// acts as a no-op (export completes immediately when the request has no
// shards). With shards/skipped/mt configured it snapshots and returns results.
type fakeSelector struct {
	classList     []string
	shards        map[string]map[string]*testShard
	skipped       map[string]map[string]string
	mt            map[string]bool
	asyncDisabled map[string]bool
	snapshotsRoot string
	ownership     map[string][]string // node → shard names, the same for every class
}

func (s *fakeSelector) ListClasses(context.Context) []string {
	return s.classList
}

func (s *fakeSelector) ShardOwnership(context.Context, string) (map[string][]string, error) {
	return s.ownership, nil
}

func (s *fakeSelector) IsMultiTenant(_ context.Context, className string) bool {
	return s.mt[className]
}

func (s *fakeSelector) IsAsyncReplicationEnabled(_ context.Context, className string) bool {
	return !s.asyncDisabled[className]
}

func (s *fakeSelector) SnapshotShards(ctx context.Context, className string, shardNames []string, _ string) ([]ShardSnapshotResult, error) {
	var results []ShardSnapshotResult
	for _, shardName := range shardNames {
		result := ShardSnapshotResult{ShardName: shardName}

		if s.skipped != nil {
			if reasons, ok := s.skipped[className]; ok {
				if reason, ok := reasons[shardName]; ok {
					result.SkipReason = reason
					results = append(results, result)
					continue
				}
			}
		}

		if s.shards == nil {
			result.SkipReason = "no shards configured"
			results = append(results, result)
			continue
		}
		classShards, ok := s.shards[className]
		if !ok {
			result.SkipReason = "class not found"
			results = append(results, result)
			continue
		}
		shard, ok := classShards[shardName]
		if !ok {
			result.SkipReason = "shard not found"
			results = append(results, result)
			continue
		}

		store := shard.Store()
		if store == nil {
			return results, fmt.Errorf("store not found for shard %s/%s", className, shardName)
		}
		bucket := store.Bucket(helpers.ObjectsBucketLSM)
		if bucket == nil {
			return results, fmt.Errorf("objects bucket not found for shard %s/%s", className, shardName)
		}
		snapshotDir, err := bucket.CreateSnapshot(ctx, s.snapshotsRoot,
			fmt.Sprintf("test-%s-%s", className, shardName))
		if err != nil {
			return results, err
		}
		result.SnapshotDir = snapshotDir
		result.Strategy = bucket.GetDesiredStrategy()
		results = append(results, result)
	}
	return results, nil
}

// fakeBackend captures Write calls so tests can verify what was written.
type fakeBackend struct {
	mu                 sync.Mutex
	written            map[string][]byte // by writtenKey
	interceptGetObject func(key string) ([]byte, error, bool)
}

func writtenKey(exportID, key string) string { return exportID + "/" + key }

func (b *fakeBackend) Write(_ context.Context, exportID, key, _, _ string, r backup.ReadCloserWithError) (int64, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.written == nil {
		b.written = make(map[string][]byte)
	}
	b.written[writtenKey(exportID, key)] = data
	return int64(len(data)), nil
}

func (b *fakeBackend) getWritten(exportID, key string) []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.written[writtenKey(exportID, key)]
}

func (b *fakeBackend) HomeDir(_, _, _ string) string { return "" }
func (b *fakeBackend) Initialize(context.Context, string, string, string) error {
	return nil
}

func (b *fakeBackend) GetObject(ctx context.Context, exportID, key, _, _ string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.interceptGetObject != nil {
		if data, err, handled := b.interceptGetObject(key); handled {
			return data, err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if data, ok := b.written[writtenKey(exportID, key)]; ok {
		return data, nil
	}
	return nil, backup.NewErrNotFound(fmt.Errorf("not found: %s", key))
}

func (b *fakeBackend) IsExternal() bool       { return true }
func (b *fakeBackend) Name() string           { return "fake" }
func (b *fakeBackend) SourceDataPath() string { return "" }
func (b *fakeBackend) PutObject(context.Context, string, string, string, string, []byte) error {
	return nil
}

func (b *fakeBackend) Read(context.Context, string, string, string, string, io.WriteCloser) (int64, error) {
	return 0, nil
}

func (b *fakeBackend) AllBackups(context.Context) ([]*backup.DistributedBackupDescriptor, error) {
	return nil, nil
}

// fakeBackendProvider returns the same backend and error for any backend name,
// and refuses a caller that does not ask for the export client.
type fakeBackendProvider struct {
	backend modulecapabilities.BackupBackend
	err     error
}

func (p *fakeBackendProvider) BackupBackend(_ string, useCase modulecapabilities.BackendUseCase) (modulecapabilities.BackupBackend, error) {
	if useCase != modulecapabilities.BackendUseCaseExport {
		return nil, fmt.Errorf("got backend use case %d, want the export one", useCase)
	}
	return p.backend, p.err
}

// fakeExportClient implements ExportClient for tests.
type fakeExportClient struct {
	isRunningFn func(ctx context.Context, host, exportID string) (bool, error)
	abortFn     func(ctx context.Context, host, exportID, attemptID string) error
}

func (c *fakeExportClient) Prepare(_ context.Context, _ string, _ *ExportRequest) error {
	return nil
}

func (c *fakeExportClient) Commit(_ context.Context, _, _, _ string) error {
	return nil
}

func (c *fakeExportClient) Abort(ctx context.Context, host, exportID, attemptID string) error {
	if c.abortFn != nil {
		return c.abortFn(ctx, host, exportID, attemptID)
	}
	return nil
}

func (c *fakeExportClient) IsRunning(ctx context.Context, host, exportID string) (bool, error) {
	if c.isRunningFn != nil {
		return c.isRunningFn(ctx, host, exportID)
	}
	return false, nil
}

// participantsClient implements ExportClient by calling the participant that the
// host names.
type participantsClient map[string]*Participant

func (c participantsClient) Prepare(ctx context.Context, host string, req *ExportRequest) error {
	return c[host].Prepare(ctx, req)
}

func (c participantsClient) Commit(ctx context.Context, host, exportID, attemptID string) error {
	return c[host].Commit(ctx, exportID, attemptID)
}

func (c participantsClient) Abort(_ context.Context, host, exportID, attemptID string) error {
	c[host].Abort(exportID, attemptID)
	return nil
}

func (c participantsClient) IsRunning(_ context.Context, host, exportID string) (bool, error) {
	return c[host].IsRunning(exportID), nil
}

// shardSpec defines a shard with its object count for table-driven tests.
type shardSpec struct {
	name       string
	numObjects int
}

// expectedFile defines an expected parquet output file and its row count.
type expectedFile struct {
	key     string
	numRows int
}

// testShard is a minimal shard backed by an lsmkv.Store for tests.
type testShard struct {
	store *lsmkv.Store
	name  string
}

func (s *testShard) Store() *lsmkv.Store { return s.store }
func (s *testShard) Name() string        { return s.name }

// newTestNodeStatus creates a NodeStatus in Transferring state for tests.
func newTestNodeStatus(nodeName string) *NodeStatus {
	return &NodeStatus{
		NodeName:      nodeName,
		Status:        export.Transferring,
		ShardProgress: make(map[string]map[string]*ShardProgress),
	}
}

// oneShardRequest returns node1's request for export-1, which covers the shard of
// newOneShardSelector.
func oneShardRequest(attemptID string) *ExportRequest {
	return &ExportRequest{
		ID:        "export-1",
		Backend:   "s3",
		Bucket:    "test-bucket",
		Classes:   []string{"TestClass"},
		Shards:    map[string][]string{"TestClass": {"shard0"}},
		NodeName:  "node1",
		AttemptID: attemptID,
	}
}

// newOneShardSelector returns a selector whose TestClass has one shard with 100 objects.
func newOneShardSelector(t *testing.T) *fakeSelector {
	t.Helper()
	store, _ := createTestStore(t, 100)
	t.Cleanup(func() { store.Shutdown(context.Background()) })
	return &fakeSelector{
		classList: []string{"TestClass"},
		shards: map[string]map[string]*testShard{
			"TestClass": {"shard0": {store: store, name: "shard0"}},
		},
		snapshotsRoot: t.TempDir(),
	}
}

// requireNodeSucceeds waits until p has finished export-1 and checks that node1's
// status file reports success.
func requireNodeSucceeds(t *testing.T, p *Participant, backend *fakeBackend) {
	t.Helper()
	require.Eventually(t, func() bool { return !p.IsRunning("export-1") }, 5*time.Second, 10*time.Millisecond)

	var status NodeStatus
	require.NoError(t, json.Unmarshal(backend.getWritten("export-1", nodeStatusKey("node1")), &status))
	require.Equal(t, export.Success, status.Status, status.Error)
}

// writeBlockingBackend wraps a fakeBackend and blocks parquet writes until
// either blockParquet is closed or the write's context is canceled. Status
// writes (keys ending in "_status.json") pass through immediately. The
// parquetReady channel is closed when the first parquet write has been fully
// read from the pipe and is about to block.
type writeBlockingBackend struct {
	*fakeBackend
	blockParquet chan struct{} // close to unblock parquet writes
	parquetReady chan struct{} // closed when first parquet write is attempted
	readyOnce    sync.Once
}

func newWriteBlockingBackend() *writeBlockingBackend {
	return &writeBlockingBackend{
		fakeBackend:  &fakeBackend{},
		blockParquet: make(chan struct{}),
		parquetReady: make(chan struct{}),
	}
}

func (b *writeBlockingBackend) Write(ctx context.Context, id, key, bucket, path string, r backup.ReadCloserWithError) (int64, error) {
	if !strings.HasSuffix(key, ".parquet") {
		return b.fakeBackend.Write(ctx, id, key, bucket, path, r)
	}

	// Read all data from the pipe so the scan job can progress to
	// pipeline.Shutdown, where it will block waiting for uploadDone.
	data, err := io.ReadAll(r)
	if err != nil {
		return 0, err
	}

	b.readyOnce.Do(func() { close(b.parquetReady) })

	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-b.blockParquet:
	}

	b.mu.Lock()
	if b.written == nil {
		b.written = make(map[string][]byte)
	}
	b.written[writtenKey(id, key)] = data
	b.mu.Unlock()
	return int64(len(data)), nil
}

func (b *writeBlockingBackend) waitForParquetWrite(t *testing.T) {
	t.Helper()
	select {
	case <-b.parquetReady:
	case <-time.After(10 * time.Second):
		t.Fatal("no parquet write attempted within timeout")
	}
}

// testExportConfig returns an Export config with export enabled and a test bucket,
// suitable for unit tests that need a non-nil exportConfig.
func testExportConfig() config.Export {
	return config.Export{
		Enabled:       configRuntime.NewDynamicValue(true),
		DefaultBucket: configRuntime.NewDynamicValue("test-bucket"),
		DefaultPath:   configRuntime.NewDynamicValue(""),
	}
}
