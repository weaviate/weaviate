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
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/export"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/usecases/config"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

func TestParticipant_PrepareValidation(t *testing.T) {
	errUnreadable := errors.New("permission denied")

	tests := []struct {
		name     string
		config   func(cfg *config.Export)
		request  func(req *ExportRequest)
		backends *fakeBackendProvider // nil for storage that holds nothing
		canceled bool                 // the coordinator gave up before the storage answered
		wantErr  error
	}{
		{
			name:    "ID leads out of its folder",
			request: func(req *ExportRequest) { req.ID = "a/../../x" },
			wantErr: ErrExportValidation,
		},
		{
			name:    "node name leads to another export's status file",
			request: func(req *ExportRequest) { req.NodeName = "x/../../victim/node_node1" },
			wantErr: ErrExportValidation,
		},
		{
			name:    "sibling name leads to another export's status file",
			request: func(req *ExportRequest) { req.SiblingNodes = []string{"node2", "x/../../victim/node_node2"} },
			wantErr: ErrExportValidation,
		},
		{
			name:    "bucket is not the configured one",
			request: func(req *ExportRequest) { req.Bucket = "other-bucket" },
			wantErr: ErrExportValidation,
		},
		{
			name:    "no bucket configured",
			config:  func(cfg *config.Export) { cfg.DefaultBucket = configRuntime.NewDynamicValue("") },
			request: func(req *ExportRequest) { req.Bucket = "" },
			wantErr: ErrExportValidation,
		},
		{
			name:     "backend not available",
			backends: &fakeBackendProvider{err: errors.New("not found")},
			wantErr:  ErrExportValidation,
		},
		{
			name: "status file cannot be read",
			backends: &fakeBackendProvider{backend: &fakeBackend{
				interceptGetObject: func(key string) ([]byte, error, bool) {
					return nil, errUnreadable, key == "node_node1_status.json"
				},
			}},
			wantErr: errUnreadable,
		},
		{
			name:     "coordinator gave up",
			canceled: true,
			wantErr:  context.Canceled,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			cfg := testExportConfig()
			if tc.config != nil {
				tc.config(&cfg)
			}
			backends := tc.backends
			if backends == nil {
				backends = &fakeBackendProvider{backend: &fakeBackend{}}
			}
			req := &ExportRequest{
				ID:       "export-1",
				Backend:  "s3",
				Bucket:   "test-bucket",
				Classes:  []string{"TestClass"},
				Shards:   map[string][]string{"TestClass": {"shard0"}},
				NodeName: "node1",
			}
			if tc.request != nil {
				tc.request(req)
			}
			p := NewParticipant(newBlockingSelector(), backends, cfg, logger,
				&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			require.ErrorIs(t, p.Prepare(ctx, req), tc.wantErr)
			assert.Empty(t, p.activeExport, "a refused request must not reserve the slot")
			assert.Nil(t, p.pending, "a refused request must not start a snapshot")
		})
	}
}

// TestParticipant_PrepareDuringIDCheck sends other requests to the participant
// while Prepare waits for the storage to say whether export-1 exists.
func TestParticipant_PrepareDuringIDCheck(t *testing.T) {
	newReq := func() *ExportRequest {
		return &ExportRequest{
			ID:       "export-1",
			Backend:  "s3",
			Bucket:   "test-bucket",
			Classes:  []string{"TestClass"},
			Shards:   map[string][]string{"TestClass": {"shard0"}},
			NodeName: "node1",
		}
	}
	// The retry keeps the ID, so only the request tells it from the aborted one.
	abortAndRetry := func(t *testing.T, p *Participant) {
		p.Abort("export-1", "")
		require.NoError(t, p.Prepare(t.Context(), newReq()))
	}

	tests := []struct {
		name       string
		during     func(t *testing.T, p *Participant)
		storageErr error  // nil for an ID that has no export yet
		wantErr    string // empty for a request that is prepared
		wantActive string
	}{
		{
			name: "export with the same ID cannot take the slot",
			during: func(t *testing.T, p *Participant) {
				require.ErrorIs(t, p.Prepare(t.Context(), newReq()), ErrExportAlreadyActive)
			},
			wantActive: "export-1",
		},
		{
			name: "commit cannot start the export",
			during: func(t *testing.T, p *Participant) {
				require.ErrorContains(t, p.Commit(t.Context(), "export-1", ""), "no matching export prepared")
			},
			wantActive: "export-1",
		},
		{
			name:    "aborted",
			during:  func(_ *testing.T, p *Participant) { p.Abort("export-1", "") },
			wantErr: "was released",
		},
		{
			name:       "aborted and retried",
			during:     abortAndRetry,
			wantErr:    "was released",
			wantActive: "export-1",
		},
		{
			name:       "aborted and retried before the storage fails",
			during:     abortAndRetry,
			storageErr: errors.New("storage unavailable"),
			wantErr:    "storage unavailable",
			wantActive: "export-1",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			backend := &fakeBackend{}
			p := NewParticipant(newBlockingSelector(), &fakeBackendProvider{backend: backend}, testExportConfig(), logger,
				&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil)

			checks := 0
			backend.interceptGetObject = func(string) ([]byte, error, bool) {
				checks++
				if checks > 1 {
					return nil, nil, false
				}
				tc.during(t, p)
				return nil, tc.storageErr, tc.storageErr != nil
			}

			err := p.Prepare(t.Context(), newReq())
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
			assert.Equal(t, tc.wantActive, p.activeExport)
			assert.Equal(t, tc.wantActive != "", p.pending != nil, "only a prepared export has a snapshot")

			p.Abort(tc.wantActive, "")
		})
	}
}

// stalledBackend answers no read until the caller gives up.
type stalledBackend struct{ *fakeBackend }

func (stalledBackend) GetObject(ctx context.Context, _, _, _, _ string) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestParticipant_PrepareReleasesSlotWhenStorageStalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger, _ := test.NewNullLogger()
		p := NewParticipant(newBlockingSelector(), &fakeBackendProvider{backend: stalledBackend{}}, testExportConfig(), logger,
			&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil)

		start := time.Now()
		err := p.Prepare(context.Background(), &ExportRequest{
			ID: "export-1", Backend: "s3", Bucket: "test-bucket", NodeName: "node1",
		})

		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Less(t, time.Since(start), time.Minute, "a stalled storage must not hold the slot until the reservation times out")
		assert.False(t, p.IsRunning("export-1"))
	})
}

func TestParticipant_RejectsSecondExport(t *testing.T) {
	logger, _ := test.NewNullLogger()

	p := NewParticipant(
		&blockingSelector{blockCh: make(chan struct{})},
		&fakeBackendProvider{backend: &fakeBackend{}},
		testExportConfig(), logger,
		&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil,
	)

	req1 := &ExportRequest{
		ID:       "export-1",
		Backend:  "s3",
		Bucket:   "test-bucket",
		Classes:  []string{"TestClass"},
		Shards:   map[string][]string{"TestClass": {"shard0"}},
		NodeName: "node1",
	}

	err := p.Prepare(context.Background(), req1)
	require.NoError(t, err)

	req2 := &ExportRequest{
		ID:       "export-2",
		Backend:  "s3",
		Bucket:   "test-bucket",
		Classes:  []string{"TestClass"},
		Shards:   map[string][]string{"TestClass": {"shard0"}},
		NodeName: "node1",
	}

	err = p.Prepare(context.Background(), req2)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrExportAlreadyActive)
	assert.Contains(t, err.Error(), "already in progress")

	// Clean up
	p.Abort("export-1", "")
}

func TestParticipant_IsRunning(t *testing.T) {
	logger, _ := test.NewNullLogger()

	p := NewParticipant(
		&blockingSelector{blockCh: make(chan struct{})},
		&fakeBackendProvider{backend: &fakeBackend{}},
		testExportConfig(), logger,
		&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil,
	)

	// Nothing running yet
	assert.False(t, p.IsRunning("export-1"))

	req := &ExportRequest{
		ID:       "export-1",
		Backend:  "s3",
		Bucket:   "test-bucket",
		Classes:  []string{"TestClass"},
		Shards:   map[string][]string{"TestClass": {"shard0"}},
		NodeName: "node1",
	}

	err := p.Prepare(context.Background(), req)
	require.NoError(t, err)

	// After Prepare the slot is reserved — IsRunning should be true
	assert.True(t, p.IsRunning("export-1"))
	// Different ID should not match
	assert.False(t, p.IsRunning("export-other"))

	// Clean up
	p.Abort("export-1", "")
}

func TestParticipant_ConcurrentPrepareOnlyOneSucceeds(t *testing.T) {
	logger, _ := test.NewNullLogger()

	p := NewParticipant(
		&blockingSelector{blockCh: make(chan struct{})},
		&fakeBackendProvider{backend: &fakeBackend{}},
		testExportConfig(), logger,
		&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil,
	)

	const n = 50
	results := make(chan error, n)
	var wg sync.WaitGroup
	wg.Add(n)

	for i := range n {
		go func(id int) {
			defer wg.Done()
			req := &ExportRequest{
				ID:       fmt.Sprintf("export-%d", id),
				Backend:  "s3",
				Bucket:   "test-bucket",
				Classes:  []string{"TestClass"},
				Shards:   map[string][]string{"TestClass": {"shard0"}},
				NodeName: "node1",
			}
			results <- p.Prepare(context.Background(), req)
		}(i)
	}

	wg.Wait()
	close(results)

	var successes int
	for err := range results {
		if err == nil {
			successes++
		} else {
			assert.ErrorIs(t, err, ErrExportAlreadyActive)
		}
	}

	assert.Equal(t, 1, successes, "exactly one Prepare should succeed")

	// Clean up
	p.mu.Lock()
	activeID := p.activeExport
	p.mu.Unlock()
	p.Abort(activeID, "")
}

func TestParticipant_PrepareAfterAbort(t *testing.T) {
	logger, _ := test.NewNullLogger()

	p := NewParticipant(
		&blockingSelector{blockCh: make(chan struct{})},
		&fakeBackendProvider{backend: &fakeBackend{}},
		testExportConfig(), logger,
		&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil,
	)

	req1 := &ExportRequest{
		ID:       "export-1",
		Backend:  "s3",
		Bucket:   "test-bucket",
		Classes:  []string{"TestClass"},
		Shards:   map[string][]string{"TestClass": {"shard0"}},
		NodeName: "node1",
	}

	require.NoError(t, p.Prepare(context.Background(), req1))
	p.Abort("export-1", "")

	// Slot should be free now
	assert.False(t, p.IsRunning("export-1"))

	req2 := &ExportRequest{
		ID:       "export-2",
		Backend:  "s3",
		Bucket:   "test-bucket",
		Classes:  []string{"TestClass"},
		Shards:   map[string][]string{"TestClass": {"shard0"}},
		NodeName: "node1",
	}

	require.NoError(t, p.Prepare(context.Background(), req2))
	assert.True(t, p.IsRunning("export-2"))

	// Clean up
	p.Abort("export-2", "")
}

func TestParticipant_PrepareAfterCommitCompletes(t *testing.T) {
	logger, _ := test.NewNullLogger()
	backend := &fakeBackend{}

	// fakeSelector with no shards configured — executeExport completes immediately
	selector := &fakeSelector{classList: []string{"TestClass"}}

	p := NewParticipant(
		selector,
		&fakeBackendProvider{backend: backend},
		testExportConfig(), logger,
		&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil,
	)

	req1 := &ExportRequest{
		ID:       "export-1",
		Backend:  "s3",
		Bucket:   "test-bucket",
		Classes:  []string{"TestClass"},
		Shards:   map[string][]string{},
		NodeName: "node1",
	}

	require.NoError(t, p.Prepare(context.Background(), req1))
	require.NoError(t, p.Commit(context.Background(), "export-1", ""))

	// Wait for executeExport goroutine to finish and release the slot
	require.Eventually(t, func() bool {
		return !p.IsRunning("export-1")
	}, 5*time.Second, 10*time.Millisecond)

	assert.Equal(t, float64(1), testutil.ToFloat64(p.metrics.OperationsTotal.WithLabelValues("success")), "ExportOperationsTotal success")
	assert.Equal(t, uint64(1), histogramCount(t, p.metrics.Duration), "ExportDuration should have one observation")

	// A participant without siblings never writes the metadata file, so the backend
	// has just this node's status file, as on a filesystem that the nodes do not share.
	require.Nil(t, backend.getWritten("export-1", exportMetadataFile))
	require.ErrorIs(t, p.Prepare(context.Background(), req1), ErrExportAlreadyExists)

	// Now a new Prepare should succeed
	req2 := &ExportRequest{
		ID:       "export-2",
		Backend:  "s3",
		Bucket:   "test-bucket",
		Classes:  []string{"TestClass"},
		Shards:   map[string][]string{},
		NodeName: "node1",
	}

	require.NoError(t, p.Prepare(context.Background(), req2))
	assert.True(t, p.IsRunning("export-2"))

	p.Abort("export-2", "")
}

func TestParticipant_ReservationTimeoutReleasesSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger, _ := test.NewNullLogger()
		slowStorage := &fakeBackend{interceptGetObject: func(string) ([]byte, error, bool) {
			time.Sleep(10 * time.Second) // Prepare reads two files
			return nil, nil, false
		}}
		p := NewParticipant(newBlockingSelector(), &fakeBackendProvider{backend: slowStorage}, testExportConfig(), logger,
			&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil)
		defer p.Abort("export-1", "")

		require.NoError(t, p.Prepare(context.Background(), &ExportRequest{
			ID:       "export-1",
			Backend:  "s3",
			Bucket:   "test-bucket",
			Classes:  []string{"TestClass"},
			Shards:   map[string][]string{"TestClass": {"shard0"}},
			NodeName: "node1",
		}))

		time.Sleep(110 * time.Second)
		require.True(t, p.IsRunning("export-1"), "slow storage must not shorten the 2 minutes the snapshot has")

		time.Sleep(20 * time.Second)
		assert.False(t, p.IsRunning("export-1"))
		assert.Nil(t, p.pending, "the timeout must cancel the snapshot")
	})
}

func TestParticipant_AbortPreparedExport(t *testing.T) {
	tests := []struct {
		name       string
		exportID   string
		attemptID  string
		wantActive bool
	}{
		{name: "another export", exportID: "export-2", attemptID: "first", wantActive: true},
		{name: "another attempt", exportID: "export-1", attemptID: "second", wantActive: true},
		{name: "same attempt", exportID: "export-1", attemptID: "first"},
		{name: "cancel by a user", exportID: "export-1"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			p := NewParticipant(newBlockingSelector(), &fakeBackendProvider{backend: &fakeBackend{}}, testExportConfig(), logger,
				&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil)
			defer p.Abort("export-1", "")
			require.NoError(t, p.Prepare(t.Context(), oneShardRequest("first")))

			p.Abort(tc.exportID, tc.attemptID)

			assert.Equal(t, tc.wantActive, p.IsRunning("export-1"))
		})
	}
}

func TestParticipant_CommitErrors(t *testing.T) {
	tests := []struct {
		name      string
		prepared  bool
		exportID  string
		attemptID string
	}{
		{name: "without prepare", exportID: "export-1", attemptID: "first"},
		{name: "another export", prepared: true, exportID: "export-2", attemptID: "first"},
		{name: "another attempt", prepared: true, exportID: "export-1", attemptID: "second"},
		{name: "no attempt", prepared: true, exportID: "export-1"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			p := NewParticipant(&fakeSelector{}, &fakeBackendProvider{backend: &fakeBackend{}}, testExportConfig(), logger,
				&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil)
			defer p.Abort("export-1", "")
			if tc.prepared {
				require.NoError(t, p.Prepare(t.Context(), oneShardRequest("first")))
			}

			require.ErrorContains(t, p.Commit(t.Context(), tc.exportID, tc.attemptID), "no matching export prepared")
			assert.Equal(t, tc.prepared, p.IsRunning("export-1"), "a refused commit must leave the slot alone")
		})
	}
}

// initHookBackend calls onInit when Commit initializes the storage.
type initHookBackend struct {
	*fakeBackend
	onInit func() error
}

func (b initHookBackend) Initialize(context.Context, string, string, string) error {
	return b.onInit()
}

// TestParticipant_CommitOfReplacedAttempt aborts the first attempt while its
// Commit initializes the storage, and prepares a second one with the same ID.
func TestParticipant_CommitOfReplacedAttempt(t *testing.T) {
	tests := []struct {
		name     string
		selector Selector
		initErr  error
		wantErr  string
	}{
		{name: "snapshot still running", selector: newBlockingSelector(), wantErr: "snapshot phase failed"},
		{name: "snapshot finished", selector: &fakeSelector{}, wantErr: "was released"},
		{name: "storage fails", selector: &fakeSelector{}, initErr: errors.New("no bucket"), wantErr: "was released"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			var p *Participant
			backend := initHookBackend{fakeBackend: &fakeBackend{}, onInit: func() error {
				p.Abort("export-1", "first")
				require.NoError(t, p.Prepare(t.Context(), oneShardRequest("second")))
				return tc.initErr
			}}
			p = NewParticipant(tc.selector, &fakeBackendProvider{backend: backend}, testExportConfig(), logger,
				&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil)
			defer p.Abort("export-1", "")
			require.NoError(t, p.Prepare(t.Context(), oneShardRequest("first")))

			require.ErrorContains(t, p.Commit(t.Context(), "export-1", "first"), tc.wantErr)

			require.NotNil(t, p.preparedReq, "the second attempt must stay prepared")
			assert.Equal(t, "second", p.preparedReq.AttemptID)
		})
	}
}

func TestParticipant_CommitReleasesSlotWhenStorageFails(t *testing.T) {
	logger, _ := test.NewNullLogger()
	selector := newOneShardSelector(t)
	backend := &failInitBackend{err: errors.New("no bucket")}
	p := NewParticipant(selector, &fakeBackendProvider{backend: backend}, testExportConfig(), logger,
		&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil)
	require.NoError(t, p.Prepare(t.Context(), oneShardRequest("first")))
	<-p.pending.done
	require.Len(t, p.pending.snapshots, 1)

	require.ErrorIs(t, p.Commit(t.Context(), "export-1", "first"), backend.err)

	assert.False(t, p.IsRunning("export-1"))
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		left, err := os.ReadDir(selector.snapshotsRoot)
		require.NoError(c, err)
		assert.Empty(c, left, "the snapshot must be removed")
	}, 5*time.Second, 10*time.Millisecond)
}

func TestParticipant_RepeatedCommitLeavesExportRunning(t *testing.T) {
	logger, _ := test.NewNullLogger()
	backend := newWriteBlockingBackend()
	p := NewParticipant(newOneShardSelector(t), &fakeBackendProvider{backend: backend}, testExportConfig(), logger,
		&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil)
	require.NoError(t, p.Prepare(t.Context(), oneShardRequest("first")))
	require.NoError(t, p.Commit(t.Context(), "export-1", "first"))
	backend.waitForParquetWrite(t)

	require.ErrorContains(t, p.Commit(t.Context(), "export-1", "first"), "no matching export prepared")

	assert.True(t, p.IsRunning("export-1"))
	close(backend.blockParquet)
	requireNodeSucceeds(t, p, backend.fakeBackend)
}

func TestParticipant_AbortRunningExport(t *testing.T) {
	logger, _ := test.NewNullLogger()
	backend := newWriteBlockingBackend()

	// Use a real store so snapshots complete during Prepare and Commit
	// proceeds to the scan phase, which blocks on the parquet write.
	store, _ := createTestStore(t, 100)
	defer store.Shutdown(context.Background())
	selector := &fakeSelector{
		shards: map[string]map[string]*testShard{
			"TestClass": {"shard0": {store: store, name: "shard0"}},
		},
		snapshotsRoot: t.TempDir(),
	}

	p := NewParticipant(
		selector,
		&fakeBackendProvider{backend: backend},
		testExportConfig(), logger,
		&fakeExportClient{}, &fakeNodeResolver{}, "node1", testMetrics(), nil,
	)

	req := &ExportRequest{
		ID:       "export-1",
		Backend:  "s3",
		Bucket:   "test-bucket",
		Classes:  []string{"TestClass"},
		Shards:   map[string][]string{"TestClass": {"shard0"}},
		NodeName: "node1",
	}

	require.NoError(t, p.Prepare(context.Background(), req))
	require.NoError(t, p.Commit(context.Background(), "export-1", ""))

	// Wait for the scan phase to reach the backend write
	backend.waitForParquetWrite(t)

	// Abort the running export
	p.Abort("export-1", "")

	// The goroutine should detect cancellation and release the slot
	require.Eventually(t, func() bool {
		return !p.IsRunning("export-1")
	}, 5*time.Second, 10*time.Millisecond)

	// Verify failed status was written
	written := backend.getWritten("export-1", "node_node1_status.json")
	require.NotNil(t, written, "expected node status to be written")

	var nodeStatus NodeStatus
	require.NoError(t, json.Unmarshal(written, &nodeStatus))
	assert.Equal(t, export.Failed, nodeStatus.Status)

	assert.Equal(t, float64(1), testutil.ToFloat64(p.metrics.OperationsTotal.WithLabelValues("canceled")), "ExportOperationsTotal canceled")
}

func TestParticipant_FailedExportAbortsSiblings(t *testing.T) {
	tests := []struct {
		name               string
		siblingNodes       []string
		resolverNodes      map[string]string
		failExport         bool // true: cancel shutdownCtx; false: empty shards → success
		expectedAbortHosts []string
	}{
		{
			name:               "failed export aborts all siblings",
			siblingNodes:       []string{"node2", "node3"},
			resolverNodes:      map[string]string{"node2": "host2:8080", "node3": "host3:8080"},
			failExport:         true,
			expectedAbortHosts: []string{"host2:8080", "host3:8080"},
		},
		{
			name:       "failed export without siblings sends no aborts",
			failExport: true,
		},
		{
			name:          "successful export does not abort siblings",
			siblingNodes:  []string{"node2"},
			resolverNodes: map[string]string{"node2": "host2:8080"},
			failExport:    false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()

			var abortMu sync.Mutex
			var abortedHosts []string
			client := &fakeExportClient{
				abortFn: func(_ context.Context, host, _, attemptID string) error {
					assert.Equal(t, "first", attemptID)
					abortMu.Lock()
					abortedHosts = append(abortedHosts, host)
					abortMu.Unlock()
					return nil
				},
			}

			var backend modulecapabilities.BackupBackend
			var blockingBE *writeBlockingBackend
			var sel Selector
			if tc.failExport {
				// Use a real store so snapshots complete during Prepare
				// and Commit proceeds to the scan phase, which blocks on
				// the parquet write. StartShutdown then cancels the export.
				store, _ := createTestStore(t, 100)
				t.Cleanup(func() { store.Shutdown(context.Background()) })
				sel = &fakeSelector{
					shards: map[string]map[string]*testShard{
						"TestClass": {"shard0": {store: store, name: "shard0"}},
					},
					snapshotsRoot: t.TempDir(),
				}
				blockingBE = newWriteBlockingBackend()
				backend = blockingBE
			} else {
				sel = &fakeSelector{classList: []string{"TestClass"}}
				backend = &fakeBackend{}
			}

			p := NewParticipant(sel, &fakeBackendProvider{backend: backend}, testExportConfig(), logger,
				client, &fakeNodeResolver{nodes: tc.resolverNodes}, "node1", testMetrics(), nil)

			shards := map[string][]string{"TestClass": {"shard0"}}
			if !tc.failExport {
				shards = map[string][]string{}
			}

			req := &ExportRequest{
				ID:           "test-export",
				Backend:      "s3",
				Bucket:       "test-bucket",
				Classes:      []string{"TestClass"},
				Shards:       shards,
				NodeName:     "node1",
				SiblingNodes: tc.siblingNodes,
				AttemptID:    "first",
			}

			require.NoError(t, p.Prepare(context.Background(), req))
			require.NoError(t, p.Commit(context.Background(), "test-export", "first"))

			if tc.failExport {
				blockingBE.waitForParquetWrite(t)
				p.StartShutdown()
			}

			require.Eventually(t, func() bool {
				return !p.IsRunning("test-export")
			}, 5*time.Second, 10*time.Millisecond)

			if len(tc.expectedAbortHosts) > 0 {
				require.Eventually(t, func() bool {
					abortMu.Lock()
					defer abortMu.Unlock()
					return len(abortedHosts) == len(tc.expectedAbortHosts)
				}, 5*time.Second, 10*time.Millisecond, "expected %d abort calls", len(tc.expectedAbortHosts))

				abortMu.Lock()
				defer abortMu.Unlock()
				assert.ElementsMatch(t, tc.expectedAbortHosts, abortedHosts)
			} else {
				assert.Never(t, func() bool {
					abortMu.Lock()
					defer abortMu.Unlock()
					return len(abortedHosts) > 0
				}, 200*time.Millisecond, 10*time.Millisecond, "expected no abort calls")
			}
		})
	}
}

func TestParticipant_SiblingFailureCancelsAndSetsStatusFailed(t *testing.T) {
	logger, _ := test.NewNullLogger()
	backend := newWriteBlockingBackend()

	// Use a real store so snapshots complete during Prepare and Commit
	// proceeds to the scan phase, where the sibling check can fire.
	store, _ := createTestStore(t, 100)
	defer store.Shutdown(context.Background())
	selector := &fakeSelector{
		shards: map[string]map[string]*testShard{
			"TestClass": {"shard0": {store: store, name: "shard0"}},
		},
		snapshotsRoot: t.TempDir(),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p := &Participant{
		shutdownCtx:          ctx,
		shutdownCancel:       cancel,
		selector:             selector,
		backends:             &fakeBackendProvider{backend: backend},
		exportConfig:         testExportConfig(),
		logger:               logger,
		client:               &fakeExportClient{},
		nodeResolver:         &fakeNodeResolver{},
		localNode:            "node1",
		siblingCheckInterval: 50 * time.Millisecond,
		metrics:              testMetrics(),
	}

	// Write a Failed status for the sibling node
	siblingStatus := &NodeStatus{
		NodeName: "node2",
		Status:   export.Failed,
		Error:    "disk full",
	}
	sibData, err := json.Marshal(siblingStatus)
	require.NoError(t, err)
	_, err = backend.Write(context.Background(), "test-export", "node_node2_status.json", "", "", newBytesReadCloser(sibData))
	require.NoError(t, err)

	req := &ExportRequest{
		ID:           "test-export",
		Backend:      "s3",
		Bucket:       "test-bucket",
		Classes:      []string{"TestClass"},
		Shards:       map[string][]string{"TestClass": {"shard0"}},
		NodeName:     "node1",
		SiblingNodes: []string{"node2"},
	}

	require.NoError(t, p.Prepare(context.Background(), req))
	require.NoError(t, p.Commit(context.Background(), "test-export", ""))

	// Wait for the scan phase to reach the backend write
	backend.waitForParquetWrite(t)

	// The status writer goroutine should detect the sibling failure and
	// auto-cancel the export without an explicit Abort call.
	require.Eventually(t, func() bool {
		return !p.IsRunning("test-export")
	}, 5*time.Second, 10*time.Millisecond, "expected export to stop after sibling failure")

	// Verify the persisted node status has BOTH Status=Failed AND the
	// sibling error message.
	written := backend.getWritten("test-export", "node_node1_status.json")
	require.NotNil(t, written, "expected node status to be written")

	var nodeStatus NodeStatus
	require.NoError(t, json.Unmarshal(written, &nodeStatus))
	assert.Equal(t, export.Failed, nodeStatus.Status, "status must be Failed, not Transferring")
	assert.Contains(t, nodeStatus.Error, "sibling node")
	assert.Contains(t, nodeStatus.Error, "disk full")
}

func TestParticipant_CheckSiblingHealth(t *testing.T) {
	tests := []struct {
		name          string
		siblingNodes  []string
		siblingStatus *NodeStatus // nil means don't write a sibling status file
		resolverNodes map[string]string
		isRunningFn   func(context.Context, string, string) (bool, error) // nil defaults to (false, nil)
		cancelCtx     bool                                                // if true, pass an already-canceled context
		expectFailed  bool
	}{
		{
			name:          "healthy sibling continues",
			siblingNodes:  []string{"node2"},
			siblingStatus: &NodeStatus{NodeName: "node2", Status: export.Transferring},
			resolverNodes: map[string]string{"node2": "host2:8080"},
			isRunningFn: func(context.Context, string, string) (bool, error) {
				return true, nil
			},
			expectFailed: false,
		},
		{
			name:          "failed sibling detected via status file",
			siblingNodes:  []string{"node2"},
			siblingStatus: &NodeStatus{NodeName: "node2", Status: export.Failed, Error: "disk full"},
			expectFailed:  true,
		},
		{
			name:          "successful sibling continues",
			siblingNodes:  []string{"node2"},
			siblingStatus: &NodeStatus{NodeName: "node2", Status: export.Success},
			expectFailed:  false,
		},
		{
			name:         "no siblings skips check",
			siblingNodes: nil,
			expectFailed: false,
		},
		{
			name:          "missing status but node alive and running",
			siblingNodes:  []string{"node2"},
			resolverNodes: map[string]string{"node2": "host2:8080"},
			isRunningFn: func(context.Context, string, string) (bool, error) {
				return true, nil
			},
			expectFailed: false,
		},
		{
			name:         "missing status and node left cluster",
			siblingNodes: []string{"node2"},
			// resolver has no entry for node2 → NodeHostname returns false
			expectFailed: true,
		},
		{
			name:          "non-terminal status and node not running",
			siblingNodes:  []string{"node2"},
			siblingStatus: &NodeStatus{NodeName: "node2", Status: export.Transferring},
			resolverNodes: map[string]string{"node2": "host2:8080"},
			isRunningFn: func(context.Context, string, string) (bool, error) {
				return false, nil
			},
			expectFailed: true,
		},
		{
			name:          "IsRunning error treated as inconclusive",
			siblingNodes:  []string{"node2"},
			siblingStatus: &NodeStatus{NodeName: "node2", Status: export.Transferring},
			resolverNodes: map[string]string{"node2": "host2:8080"},
			isRunningFn: func(context.Context, string, string) (bool, error) {
				return false, fmt.Errorf("connection refused")
			},
			expectFailed: false,
		},
		{
			name:          "canceled context does not blame sibling",
			siblingNodes:  []string{"node2"},
			siblingStatus: &NodeStatus{NodeName: "node2", Status: export.Transferring},
			resolverNodes: map[string]string{"node2": "host2:8080"},
			cancelCtx:     true,
			expectFailed:  false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			backend := &fakeBackend{}

			client := &fakeExportClient{
				isRunningFn: tc.isRunningFn,
			}

			p := NewParticipant(
				&blockingSelector{blockCh: make(chan struct{})},
				&fakeBackendProvider{backend: backend},
				testExportConfig(), logger,
				client, &fakeNodeResolver{nodes: tc.resolverNodes}, "node1", testMetrics(), nil,
			)

			if tc.siblingStatus != nil {
				sibData, err := json.Marshal(tc.siblingStatus)
				require.NoError(t, err)
				key := fmt.Sprintf("node_%s_status.json", tc.siblingStatus.NodeName)
				_, err = backend.Write(context.Background(), "test-export", key, "", "", newBytesReadCloser(sibData))
				require.NoError(t, err)
			}

			req := &ExportRequest{
				ID:           "test-export",
				Backend:      "s3",
				NodeName:     "node1",
				SiblingNodes: tc.siblingNodes,
			}

			ctx := context.Background()
			if tc.cancelCtx {
				cctx, cancel := context.WithCancel(ctx)
				cancel()
				ctx = cctx
			}

			_, _, failed := p.siblingHasFailed(ctx, backend, req)
			assert.Equal(t, tc.expectFailed, failed)
		})
	}
}

// histogramCount extracts the sample_count from a prometheus.Histogram.
func histogramCount(t *testing.T, h prometheus.Histogram) uint64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, h.(prometheus.Metric).Write(&m))
	return m.GetHistogram().GetSampleCount()
}

func TestParticipant_getExportParallelism(t *testing.T) {
	maxP := runtime.GOMAXPROCS(0)
	limit := maxP * maxExportParallelismMultiplier

	tests := []struct {
		name       string
		configured *configRuntime.DynamicValue[int]
		want       int
		wantWarn   bool
	}{
		{
			name:       "nil config falls back to GOMAXPROCS",
			configured: nil,
			want:       maxP,
		},
		{
			name:       "zero config falls back to GOMAXPROCS",
			configured: configRuntime.NewDynamicValue[int](0),
			want:       maxP,
		},
		{
			name:       "explicit value of 1",
			configured: configRuntime.NewDynamicValue[int](1),
			want:       1,
		},
		{
			name:       "explicit value below cap",
			configured: configRuntime.NewDynamicValue[int](maxP),
			want:       maxP,
		},
		{
			name:       "explicit value at cap",
			configured: configRuntime.NewDynamicValue[int](limit),
			want:       limit,
		},
		{
			name:       "explicit value above cap is clamped",
			configured: configRuntime.NewDynamicValue[int](limit + 1),
			want:       limit,
			wantWarn:   true,
		},
		{
			name:       "pathologically large value is clamped",
			configured: configRuntime.NewDynamicValue[int](10_000),
			want:       limit,
			wantWarn:   true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, hook := test.NewNullLogger()
			p := &Participant{
				logger:            logger,
				exportParallelism: tc.configured,
			}

			got := p.getExportParallelism()
			assert.Equal(t, tc.want, got)

			if tc.wantWarn {
				require.Len(t, hook.Entries, 1, "expected a warning to be logged")
				assert.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
				assert.Contains(t, hook.LastEntry().Message, "EXPORT_PARALLELISM")
			} else {
				assert.Empty(t, hook.Entries, "no warning should be logged")
			}
		})
	}
}
