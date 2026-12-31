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
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/export"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

// errorBackend embeds fakeBackend but overrides GetObject to always return
// a non-not-found error, simulating transient backend failures.
type errorBackend struct {
	fakeBackend
	err error
}

func (b *errorBackend) GetObject(context.Context, string, string, string, string) ([]byte, error) {
	return nil, b.err
}

// failInitBackend embeds fakeBackend but overrides Initialize to return an error.
type failInitBackend struct {
	fakeBackend
	err error
}

func (b *failInitBackend) Initialize(context.Context, string, string, string) error {
	return b.err
}

func TestScheduler_ResolveClasses(t *testing.T) {
	selector := &fakeSelector{classList: []string{"Article", "Product", "Author"}}

	s := &Scheduler{selector: selector}
	ctx := context.Background()

	t.Run("include valid", func(t *testing.T) {
		classes, err := s.resolveClasses(ctx, []string{"Article", "Product"}, nil)
		require.NoError(t, err)
		assert.Equal(t, []string{"Article", "Product"}, classes)
	})

	t.Run("include nonexistent silently ignored", func(t *testing.T) {
		classes, err := s.resolveClasses(ctx, []string{"DoesNotExist"}, nil)
		require.NoError(t, err)
		assert.Empty(t, classes)
	})

	t.Run("include mix of existent and nonexistent", func(t *testing.T) {
		classes, err := s.resolveClasses(ctx, []string{"Article", "DoesNotExist"}, nil)
		require.NoError(t, err)
		assert.Equal(t, []string{"Article"}, classes)
	})

	t.Run("exclude valid", func(t *testing.T) {
		classes, err := s.resolveClasses(ctx, nil, []string{"Product"})
		require.NoError(t, err)
		assert.Equal(t, []string{"Article", "Author"}, classes)
	})

	t.Run("exclude nonexistent silently ignored", func(t *testing.T) {
		classes, err := s.resolveClasses(ctx, nil, []string{"DoesNotExist"})
		require.NoError(t, err)
		assert.Equal(t, []string{"Article", "Product", "Author"}, classes)
	})

	t.Run("both include and exclude", func(t *testing.T) {
		_, err := s.resolveClasses(ctx, []string{"Article"}, []string{"Product"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "cannot specify both")
	})

	t.Run("neither returns all", func(t *testing.T) {
		classes, err := s.resolveClasses(ctx, nil, nil)
		require.NoError(t, err)
		assert.Equal(t, []string{"Article", "Product", "Author"}, classes)
	})
}

func TestScheduler_ExportDisabled(t *testing.T) {
	s := &Scheduler{} // zero-value: Enabled defaults to false

	t.Run("Export", func(t *testing.T) {
		_, err := s.Export(context.Background(), nil, "test", "s3", nil, nil)
		require.ErrorIs(t, err, ErrExportDisabled)
	})
	t.Run("Status", func(t *testing.T) {
		_, err := s.Status(context.Background(), nil, "s3", "test")
		require.ErrorIs(t, err, ErrExportDisabled)
	})
	t.Run("Cancel", func(t *testing.T) {
		err := s.Cancel(context.Background(), nil, "s3", "test")
		require.ErrorIs(t, err, ErrExportDisabled)
	})
}

func TestScheduler_ExportIDValidation(t *testing.T) {
	logger, _ := test.NewNullLogger()
	s := &Scheduler{
		logger:       logger,
		authorizer:   mocks.NewMockAuthorizer(),
		exportConfig: testExportConfig(),
		backends:     &fakeBackendProvider{backend: &fakeBackend{}},
		client:       &fakeExportClient{},
		nodeResolver: &fakeNodeResolver{nodes: map[string]string{}},
		selector:     &fakeSelector{classList: []string{"Article"}},
		metrics:      testMetrics(),
	}

	tests := []struct {
		name         string
		id           string
		wantErr      bool
		wantContains string
	}{
		{name: "valid short id", id: "my-export", wantErr: false},
		{name: "valid 128 chars", id: strings.Repeat("a", 128), wantErr: false},
		{name: "too long 129 chars", id: strings.Repeat("a", 129), wantErr: true, wantContains: "too long"},
		{name: "too long 256 chars", id: strings.Repeat("a", 256), wantErr: true, wantContains: "too long"},
		{name: "invalid chars uppercase", id: "MyExport", wantErr: true, wantContains: "invalid export id"},
		{name: "invalid chars space", id: "my export", wantErr: true, wantContains: "invalid export id"},
		{name: "empty id", id: "", wantErr: true, wantContains: "invalid export id"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, method := range []string{"export", "status", "cancel"} {
				t.Run(method, func(t *testing.T) {
					var err error
					switch method {
					case "export":
						_, err = s.Export(context.Background(), nil, tc.id, "s3", nil, nil)
					case "status":
						_, err = s.Status(context.Background(), nil, "s3", tc.id)
					case "cancel":
						err = s.Cancel(context.Background(), nil, "s3", tc.id)
					}
					if tc.wantErr {
						require.Error(t, err)
						assert.ErrorIs(t, err, ErrExportValidation)
						assert.Contains(t, err.Error(), tc.wantContains)
					} else if err != nil {
						// Valid IDs may still fail downstream (e.g. no metadata found),
						// but they must NOT fail on validation.
						assert.NotErrorIs(t, err, ErrExportValidation)
					}
				})
			}
		})
	}
}

func TestScheduler_StorageConfigValidation(t *testing.T) {
	logger, _ := test.NewNullLogger()
	newScheduler := func() *Scheduler {
		return &Scheduler{
			logger:       logger,
			authorizer:   mocks.NewMockAuthorizer(),
			exportConfig: testExportConfig(),
			backends:     &fakeBackendProvider{backend: &fakeBackend{}},
			client:       &fakeExportClient{},
			nodeResolver: &fakeNodeResolver{nodes: map[string]string{}},
			selector:     &fakeSelector{classList: []string{"Article"}},
			metrics:      testMetrics(),
		}
	}

	// callAll invokes Export, Status and Cancel and returns all three errors so
	// tests can assert the same validation behavior across the three endpoints.
	callAll := func(s *Scheduler) map[string]error {
		_, exportErr := s.Export(context.Background(), nil, "my-export", "s3", nil, nil)
		_, statusErr := s.Status(context.Background(), nil, "s3", "my-export")
		cancelErr := s.Cancel(context.Background(), nil, "s3", "my-export")
		return map[string]error{
			"Export": exportErr,
			"Status": statusErr,
			"Cancel": cancelErr,
		}
	}

	t.Run("fails on all endpoints when bucket is missing for bucket-backed backend", func(t *testing.T) {
		s := newScheduler()
		s.exportConfig.DefaultBucket = configRuntime.NewDynamicValue("")
		for name, err := range callAll(s) {
			require.Errorf(t, err, "%s should error", name)
			assert.ErrorIsf(t, err, ErrExportValidation, "%s should wrap ErrExportValidation", name)
			assert.Containsf(t, err.Error(), "EXPORT_DEFAULT_BUCKET", "%s error should mention EXPORT_DEFAULT_BUCKET", name)
		}
	})

	t.Run("passes validation when path is empty", func(t *testing.T) {
		s := newScheduler()
		s.exportConfig.DefaultPath = configRuntime.NewDynamicValue("")
		// Empty path is a valid default. Downstream errors are fine because
		// this scheduler is stubbed and may fail later for unrelated reasons.
		for name, err := range callAll(s) {
			if err != nil {
				assert.NotContainsf(t, err.Error(), "EXPORT_DEFAULT_PATH", "%s should not fail on path validation", name)
				assert.NotContainsf(t, err.Error(), "EXPORT_DEFAULT_BUCKET", "%s should not fail on bucket validation", name)
			}
		}
	})
}

// TestScheduler_RejectsWhenAsyncReplicationDisabled verifies that Export is
// rejected when a class with replication factor > 1 has async replication
// disabled cluster-wide. Async replication is on by default for RF > 1, so the
// only way to reach this path is the cluster-wide ASYNC_REPLICATION_DISABLED
// kill-switch — surfaced here via fakeSelector.asyncDisabled.
func TestScheduler_RejectsWhenAsyncReplicationDisabled(t *testing.T) {
	logger, _ := test.NewNullLogger()
	s := &Scheduler{
		logger:       logger,
		authorizer:   mocks.NewMockAuthorizer(),
		exportConfig: testExportConfig(),
		backends:     &fakeBackendProvider{backend: &fakeBackend{}},
		client:       &fakeExportClient{},
		nodeResolver: &fakeNodeResolver{nodes: map[string]string{}},
		selector: &fakeSelector{
			classList:     []string{"Article"},
			asyncDisabled: map[string]bool{"Article": true},
		},
		metrics: testMetrics(),
	}

	_, err := s.Export(context.Background(), nil, "my-export", "s3", nil, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrExportValidation)
	assert.Contains(t, err.Error(), "ASYNC_REPLICATION_DISABLED")
	assert.Contains(t, err.Error(), "Article")
}

func TestScheduler_ErrorPaths(t *testing.T) {
	tests := []struct {
		name         string
		backend      modulecapabilities.BackupBackend
		method       string // "status", "cancel" or "export"
		wantIs       error  // nil means no ErrorIs check
		wantNotIs    error  // nil means no NotErrorIs check
		wantContains string // substring the error must contain
	}{
		{
			name:         "status returns not found when nothing exists",
			backend:      &fakeBackend{},
			method:       "status",
			wantContains: "not found",
		},
		{
			name:    "status init failure wraps validation",
			backend: &failInitBackend{err: fmt.Errorf("permission denied")},
			method:  "status",
			wantIs:  ErrExportValidation,
		},
		{
			name:    "cancel init failure wraps validation",
			backend: &failInitBackend{err: fmt.Errorf("permission denied")},
			method:  "cancel",
			wantIs:  ErrExportValidation,
		},
		{
			name:         "status propagates backend error",
			backend:      &errorBackend{err: fmt.Errorf("connection refused")},
			method:       "status",
			wantContains: "connection refused",
		},
		{
			name:      "cancel propagates backend error",
			backend:   &errorBackend{err: fmt.Errorf("permission denied")},
			method:    "cancel",
			wantNotIs: ErrExportNotFound,
		},
		{
			name:    "cancel returns not found when metadata missing",
			backend: &fakeBackend{},
			method:  "cancel",
			wantIs:  ErrExportNotFound,
		},
		{
			name: "export refuses an ID that another node coordinated",
			backend: &fakeBackend{written: map[string][]byte{
				writtenKey("test-export", "node_node1_status.json"): []byte("{}"),
			}},
			method: "export",
			wantIs: ErrExportAlreadyExists,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			s := &Scheduler{
				logger:       logger,
				authorizer:   mocks.NewMockAuthorizer(),
				exportConfig: testExportConfig(),
				backends:     &fakeBackendProvider{backend: tc.backend},
				client:       &fakeExportClient{},
				nodeResolver: &fakeNodeResolver{nodes: map[string]string{}},
				localNode:    "node1",
				selector:     &fakeSelector{classList: []string{"Article"}},
				metrics:      testMetrics(),
			}

			var err error
			switch tc.method {
			case "status":
				_, err = s.Status(context.Background(), nil, "s3", "test-export")
			case "cancel":
				err = s.Cancel(context.Background(), nil, "s3", "test-export")
			case "export":
				_, err = s.Export(context.Background(), nil, "test-export", "s3", nil, nil)
			}

			require.Error(t, err)
			if tc.wantIs != nil {
				assert.ErrorIs(t, err, tc.wantIs)
			}
			if tc.wantNotIs != nil {
				assert.NotErrorIs(t, err, tc.wantNotIs)
			}
			if tc.wantContains != "" {
				assert.Contains(t, err.Error(), tc.wantContains)
			}
		})
	}
}

// newNode returns the scheduler of one of two nodes, and adds its participant to
// participants. The ownership names the shards of TestClass that each node exports.
func newNode(t *testing.T, participants participantsClient, name string, disk modulecapabilities.BackupBackend, ownership map[string][]string) *Scheduler {
	t.Helper()
	logger, _ := test.NewNullLogger()
	resolver := &fakeNodeResolver{nodes: map[string]string{"node1": "node1", "node2": "node2"}}
	selector := newOneShardSelector(t)
	selector.ownership = ownership
	backends := &fakeBackendProvider{backend: disk}
	participants[name] = NewParticipant(selector, backends, testExportConfig(), logger,
		participants, resolver, name, testMetrics(), nil)
	return NewScheduler(mocks.NewMockAuthorizer(), rbacconf.Config{}, testExportConfig(), selector, backends, logger,
		participants, resolver, name, participants[name], testMetrics())
}

// metadataHookBackend calls onMetadata before it writes the metadata file.
type metadataHookBackend struct {
	*writeBlockingBackend
	onMetadata func()
}

func (b *metadataHookBackend) Write(ctx context.Context, id, key, bucket, path string, r backup.ReadCloserWithError) (int64, error) {
	if key == exportMetadataFile {
		b.onMetadata()
	}
	return b.writeBlockingBackend.Write(ctx, id, key, bucket, path, r)
}

// uncancelableBackend finishes a read whose context was canceled.
type uncancelableBackend struct{ *fakeBackend }

func (b uncancelableBackend) GetObject(ctx context.Context, id, key, bucket, path string) ([]byte, error) {
	return b.fakeBackend.GetObject(context.WithoutCancel(ctx), id, key, bucket, path)
}

// TestScheduler_DuplicateExportLeavesFirstRunning creates export-1 through node1,
// again through node1 before the first one has written its metadata, then through
// node2, whose own disk shows no trace of the first one.
func TestScheduler_DuplicateExportLeavesFirstRunning(t *testing.T) {
	participants := participantsClient{}
	disk1 := &metadataHookBackend{writeBlockingBackend: newWriteBlockingBackend()}
	node1 := newNode(t, participants, "node1", disk1, map[string][]string{"node1": {"shard0"}})
	// Node1's refusal cannot end node2's Prepare, so only the abort releases node2.
	node2 := newNode(t, participants, "node2", uncancelableBackend{&fakeBackend{}},
		map[string][]string{"node1": {"shard0"}, "node2": {"shard0"}})
	disk1.onMetadata = func() {
		_, err := node1.Export(t.Context(), nil, "export-1", "s3", nil, nil)
		require.ErrorIs(t, err, ErrExportAlreadyActive)
	}

	_, err := node1.Export(t.Context(), nil, "export-1", "s3", nil, nil)
	require.NoError(t, err)
	disk1.waitForParquetWrite(t)

	_, err = node2.Export(t.Context(), nil, "export-1", "s3", nil, nil)
	require.ErrorIs(t, err, ErrExportAlreadyActive)

	assert.True(t, participants["node1"].IsRunning("export-1"))
	assert.False(t, participants["node2"].IsRunning("export-1"), "the refused export must release the nodes it reserved")
	close(disk1.blockParquet)
	requireNodeSucceeds(t, participants["node1"], disk1.fakeBackend)
}

func TestScheduler_FailedNodeStopsTheOther(t *testing.T) {
	participants := participantsClient{}
	ownership := map[string][]string{"node1": {"shard0"}, "node2": {"shard0"}}
	disk1, disk2 := newWriteBlockingBackend(), newWriteBlockingBackend()
	node1 := newNode(t, participants, "node1", disk1, ownership)
	newNode(t, participants, "node2", disk2, ownership)
	_, err := node1.Export(t.Context(), nil, "export-1", "s3", nil, nil)
	require.NoError(t, err)
	disk1.waitForParquetWrite(t)
	disk2.waitForParquetWrite(t)

	participants["node2"].StartShutdown()

	require.Eventually(t, func() bool { return !participants["node1"].IsRunning("export-1") }, 5*time.Second, 10*time.Millisecond)
}

// TestScheduler_LastNodeStoresOutcome requests no status, which would store the outcome too.
func TestScheduler_LastNodeStoresOutcome(t *testing.T) {
	participants := participantsClient{}
	ownership := map[string][]string{"node1": {"shard0"}, "node2": {"shard0"}}
	disk := &fakeBackend{}
	node1 := newNode(t, participants, "node1", disk, ownership)
	newNode(t, participants, "node2", disk, ownership)

	_, err := node1.Export(t.Context(), nil, "export-1", "s3", nil, nil)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return !participants["node1"].IsRunning("export-1") && !participants["node2"].IsRunning("export-1")
	}, 5*time.Second, 10*time.Millisecond)
	meta, err := getExportMetadata(t.Context(), disk, "export-1", "", "")
	require.NoError(t, err)
	assert.Equal(t, export.Success, meta.Status, meta.Error)
}

type failingCommitClient struct{ participantsClient }

func (c failingCommitClient) Commit(context.Context, string, string, string) error {
	return errors.New("connection reset")
}

func TestScheduler_FailedCommitStoresFailed(t *testing.T) {
	participants := participantsClient{}
	disk := &fakeBackend{}
	ownership := map[string][]string{"node1": {"shard0"}, "node2": {"shard0"}}
	node1 := newNode(t, participants, "node1", disk, ownership)
	newNode(t, participants, "node2", disk, ownership)
	node1.client = failingCommitClient{participants}

	_, err := node1.Export(t.Context(), nil, "export-1", "s3", nil, nil)
	require.ErrorContains(t, err, "connection reset")
	meta, err := getExportMetadata(t.Context(), disk, "export-1", "", "")
	require.NoError(t, err)
	assert.Equal(t, export.Failed, meta.Status)
	assert.Contains(t, meta.Error, "connection reset")
}

// cancelBackend holds back a node's FAILED status file until Cancel has returned, so
// the nodes that a cancel stops always finish after it.
type cancelBackend struct {
	*writeBlockingBackend
	canceled     chan struct{} // closed once Cancel has returned
	afterStarted func()        // called once STARTED is stored
}

func (b *cancelBackend) Write(ctx context.Context, id, key, bucket, path string, r backup.ReadCloserWithError) (int64, error) {
	if !strings.HasSuffix(key, ".json") {
		return b.writeBlockingBackend.Write(ctx, id, key, bucket, path, r)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return 0, err
	}
	var file struct{ Status export.Status }
	if err := json.Unmarshal(data, &file); err != nil {
		return 0, err
	}
	if key != exportMetadataFile && file.Status == export.Failed {
		select {
		case <-b.canceled:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}

	n, err := b.writeBlockingBackend.Write(ctx, id, key, bucket, path, newBytesReadCloser(data))
	if key == exportMetadataFile && file.Status == export.Started && b.afterStarted != nil {
		b.afterStarted()
	}
	return n, err
}

// TestScheduler_CanceledExportStaysCanceled cancels an export of two nodes while
// something else is about to store how that export ended.
func TestScheduler_CanceledExportStaysCanceled(t *testing.T) {
	startExport := func(t *testing.T, node1 *Scheduler, disk *cancelBackend) {
		_, err := node1.Export(t.Context(), nil, "export-1", "s3", nil, nil)
		require.NoError(t, err)
		disk.waitForParquetWrite(t)
	}

	tests := []struct {
		name string
		// run creates export-1 and has cancel called at the moment the case is about.
		run func(t *testing.T, node1 *Scheduler, disk *cancelBackend, cancel func())
	}{
		{
			name: "last node to stop",
			run: func(t *testing.T, node1 *Scheduler, disk *cancelBackend, cancel func()) {
				startExport(t, node1, disk)
				cancel()
			},
		},
		{
			name: "status request that began before the cancel",
			run: func(t *testing.T, node1 *Scheduler, disk *cancelBackend, cancel func()) {
				startExport(t, node1, disk)
				disk.interceptGetObject = func(key string) ([]byte, error, bool) {
					if key != exportMetadataFile {
						disk.interceptGetObject = nil
						cancel()
					}
					return nil, nil, false
				}
				status, err := node1.Status(t.Context(), nil, "s3", "export-1")
				require.NoError(t, err)
				assert.Equal(t, string(export.Canceled), status.Status, status.Error)
			},
		},
		{
			name: "create request that has not committed the nodes yet",
			run: func(t *testing.T, node1 *Scheduler, disk *cancelBackend, cancel func()) {
				disk.afterStarted = cancel
				_, err := node1.Export(t.Context(), nil, "export-1", "s3", nil, nil)
				require.ErrorContains(t, err, "no matching export prepared")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			participants := participantsClient{}
			disk := &cancelBackend{writeBlockingBackend: newWriteBlockingBackend(), canceled: make(chan struct{})}
			ownership := map[string][]string{"node1": {"shard0"}, "node2": {"shard0"}}
			node1 := newNode(t, participants, "node1", disk, ownership)
			newNode(t, participants, "node2", disk, ownership)

			tc.run(t, node1, disk, func() {
				require.NoError(t, node1.Cancel(t.Context(), nil, "s3", "export-1"))
				close(disk.canceled)
				require.Eventually(t, func() bool {
					return !participants["node1"].IsRunning("export-1") && !participants["node2"].IsRunning("export-1")
				}, 5*time.Second, 10*time.Millisecond)
			})

			status, err := node1.Status(t.Context(), nil, "s3", "export-1")
			require.NoError(t, err)
			assert.Equal(t, string(export.Canceled), status.Status, status.Error)
		})
	}
}

// TestScheduler_CancelStoresCanceledBeforeStoppingNodes pins the order that
// writeExportOutcome relies on, and what a cancel leaves when a part of it fails.
func TestScheduler_CancelStoresCanceledBeforeStoppingNodes(t *testing.T) {
	started, err := json.Marshal(&ExportMetadata{
		ID:              "export-1",
		Status:          export.Started,
		NodeAssignments: map[string]map[string][]string{"node1": {"TestClass": {"shard0"}}},
		AttemptID:       "first",
	})
	require.NoError(t, err)

	tests := []struct {
		name            string
		refuseWrite     func(attempt int) bool
		abortErr        error
		lateOutcome     bool          // FAILED replaces CANCELED while node1 is told to stop
		wantAtAbort     export.Status // stored when node1 is told to stop
		wantStatus      export.Status
		wantStoredError string
		wantErr         string
	}{
		{
			name:            "node stops",
			wantAtAbort:     export.Canceled,
			wantStatus:      export.Canceled,
			wantStoredError: "export was canceled",
		},
		{
			name:            "node cannot be reached",
			abortErr:        errors.New("connection refused"),
			wantAtAbort:     export.Canceled,
			wantStatus:      export.Canceled,
			wantStoredError: "some nodes could not be reached: node node1",
		},
		{
			name:            "outcome checked before the cancel is written after it",
			lateOutcome:     true,
			wantAtAbort:     export.Canceled,
			wantStatus:      export.Canceled,
			wantStoredError: "export was canceled",
		},
		{
			name:        "storage refuses every write",
			refuseWrite: func(int) bool { return true },
			wantAtAbort: export.Started,
			wantStatus:  export.Started,
			wantErr:     "failed to persist status",
		},
		{
			name:            "storage refuses only the first CANCELED",
			refuseWrite:     func(attempt int) bool { return attempt <= 3 },
			wantAtAbort:     export.Started,
			wantStatus:      export.Canceled,
			wantStoredError: "export was canceled",
		},
		{
			name:            "storage refuses only the second CANCELED",
			refuseWrite:     func(attempt int) bool { return attempt > 1 },
			wantAtAbort:     export.Canceled,
			wantStatus:      export.Canceled,
			wantStoredError: "export was canceled",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logger, _ := test.NewNullLogger()
				backend := &refusingBackend{
					fakeBackend: fakeBackend{written: map[string][]byte{writtenKey("export-1", exportMetadataFile): started}},
					refuse:      tc.refuseWrite,
				}
				readStored := func() *ExportMetadata {
					meta, err := getExportMetadata(t.Context(), backend, "export-1", "", "")
					require.NoError(t, err)
					return meta
				}
				var statusAtAbort export.Status
				s := &Scheduler{
					logger:       logger,
					authorizer:   mocks.NewMockAuthorizer(),
					exportConfig: testExportConfig(),
					backends:     &fakeBackendProvider{backend: backend},
					client: &fakeExportClient{
						isRunningFn: func(context.Context, string, string) (bool, error) { return true, nil },
						abortFn: func(context.Context, string, string, string) error {
							statusAtAbort = readStored().Status
							if tc.lateOutcome {
								require.NoError(t, writeExportMetadata(backend, "export-1", "", "", &ExportMetadata{Status: export.Failed}, logger))
							}
							return tc.abortErr
						},
					},
					nodeResolver: &fakeNodeResolver{nodes: map[string]string{"node1": "host1:8080"}},
				}

				err := s.Cancel(t.Context(), nil, "s3", "export-1")
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
				} else {
					require.NoError(t, err)
				}
				assert.Equal(t, tc.wantAtAbort, statusAtAbort)
				assert.Equal(t, tc.wantStatus, readStored().Status)
				assert.Contains(t, readStored().Error, tc.wantStoredError)
				assert.Equal(t, "first", readStored().AttemptID, "a repeated cancel stops the attempt stored here")
			})
		})
	}
}

// TestScheduler_StatusAuthorizesReplacedMetadata replaces the metadata of ClassA with
// that of a canceled export of ClassB while a status request runs.
func TestScheduler_StatusAuthorizesReplacedMetadata(t *testing.T) {
	logger, _ := test.NewNullLogger()
	key := writtenKey("export-1", exportMetadataFile)
	backend := &fakeBackend{written: map[string][]byte{
		key: []byte(`{"status":"STARTED","classes":["ClassA"],"nodeAssignments":{"node1":{"ClassA":["shard0"]}}}`),
	}}
	backend.interceptGetObject = func(k string) ([]byte, error, bool) {
		if k != nodeStatusKey("node1") {
			return nil, nil, false
		}
		backend.written[key] = []byte(`{"status":"CANCELED","classes":["ClassB"]}`)
		return []byte(`{"status":"SUCCESS"}`), nil, true
	}
	authorizer := mocks.NewMockAuthorizer()
	authorizer.Deny(authorization.Backups("ClassB")...)
	s := &Scheduler{
		logger:       logger,
		authorizer:   authorizer,
		exportConfig: testExportConfig(),
		backends:     &fakeBackendProvider{backend: backend},
	}

	_, err := s.Status(t.Context(), nil, "s3", "export-1")
	require.ErrorAs(t, err, &authzerrors.Forbidden{})
}

// TestScheduler_RepeatedCancel covers a first cancel that ended after it stored
// CANCELED and before it stopped the nodes.
func TestScheduler_RepeatedCancel(t *testing.T) {
	tests := []struct {
		name           string
		changeAttempt  func(meta *ExportMetadata)
		wantNodeStatus export.Status
	}{
		{
			name:           "nodes still run the canceled export",
			changeAttempt:  func(*ExportMetadata) {},
			wantNodeStatus: export.Failed,
		},
		{
			name:           "nodes run another export with the same ID",
			changeAttempt:  func(meta *ExportMetadata) { meta.AttemptID = "another attempt" },
			wantNodeStatus: export.Success,
		},
		{
			name:           "metadata of a release without attempt IDs",
			changeAttempt:  func(meta *ExportMetadata) { meta.AttemptID = "" },
			wantNodeStatus: export.Success,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			participants := participantsClient{}
			disk := newWriteBlockingBackend()
			ownership := map[string][]string{"node1": {"shard0"}, "node2": {"shard0"}}
			node1 := newNode(t, participants, "node1", disk, ownership)
			newNode(t, participants, "node2", disk, ownership)
			_, err := node1.Export(t.Context(), nil, "export-1", "s3", nil, nil)
			require.NoError(t, err)
			disk.waitForParquetWrite(t)

			logger, _ := test.NewNullLogger()
			meta, err := getExportMetadata(t.Context(), disk, "export-1", "", "")
			require.NoError(t, err)
			meta.Status = export.Canceled
			tc.changeAttempt(meta)
			require.NoError(t, writeExportMetadata(disk, "export-1", "", "", meta, logger))

			require.ErrorIs(t, node1.Cancel(t.Context(), nil, "s3", "export-1"), ErrExportAlreadyFinished)
			if tc.wantNodeStatus == export.Success {
				close(disk.blockParquet)
			}
			for _, node := range []string{"node1", "node2"} {
				require.Eventually(t, func() bool { return !participants[node].IsRunning("export-1") }, 5*time.Second, 10*time.Millisecond)
				status, err := readNodeStatus(t.Context(), disk, "export-1", "", "", node)
				require.NoError(t, err)
				assert.Equal(t, tc.wantNodeStatus, status.Status)
			}
		})
	}
}

// refusingBackend refuses the writes for which refuse returns true. The attempts
// count from 1.
type refusingBackend struct {
	fakeBackend
	refuse   func(attempt int) bool
	attempts int
}

func (b *refusingBackend) Write(ctx context.Context, id, key, bucket, path string, r backup.ReadCloserWithError) (int64, error) {
	b.attempts++
	if b.refuse != nil && b.refuse(b.attempts) {
		return 0, errors.New("disk full")
	}
	return b.fakeBackend.Write(ctx, id, key, bucket, path, r)
}

func TestScheduler_StatusAnswersWhenOutcomeCannotBeStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger, _ := test.NewNullLogger()
		backend := &refusingBackend{
			fakeBackend: fakeBackend{written: map[string][]byte{
				writtenKey("export-1", exportMetadataFile):     []byte(`{"status":"STARTED","nodeAssignments":{"node1":{"TestClass":["shard0"]}}}`),
				writtenKey("export-1", nodeStatusKey("node1")): []byte(`{"status":"SUCCESS"}`),
			}},
			refuse: func(int) bool { return true },
		}
		s := &Scheduler{
			logger:       logger,
			authorizer:   mocks.NewMockAuthorizer(),
			exportConfig: testExportConfig(),
			backends:     &fakeBackendProvider{backend: backend},
		}

		status, err := s.Status(t.Context(), nil, "s3", "export-1")
		require.NoError(t, err)
		assert.Equal(t, string(export.Success), status.Status)
	})
}

func TestWriteExportOutcome(t *testing.T) {
	tests := []struct {
		name               string
		stored             string
		storedAfterRefusal string // the first write is refused, and this stored before the next one
		wantErr            string
		wantStored         string
	}{
		{
			name:       "the last node succeeds after a status request took it for dead",
			stored:     `{"status":"FAILED"}`,
			wantStored: `"status": "SUCCESS"`,
		},
		{
			name:       "metadata is unreadable",
			stored:     `{"status":"CANC`,
			wantErr:    "check whether the export was canceled",
			wantStored: `{"status":"CANC`,
		},
		{
			name:               "cancel stored between two write attempts",
			stored:             `{"status":"STARTED"}`,
			storedAfterRefusal: `{"status":"CANCELED"}`,
			wantStored:         `{"status":"CANCELED"}`,
		},
		{
			name:               "metadata becomes unreadable between two write attempts",
			stored:             `{"status":"STARTED"}`,
			storedAfterRefusal: `{"status":"CANC`,
			wantStored:         `"status": "SUCCESS"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logger, _ := test.NewNullLogger()
				key := writtenKey("export-1", exportMetadataFile)
				backend := &refusingBackend{fakeBackend: fakeBackend{written: map[string][]byte{key: []byte(tc.stored)}}}
				backend.refuse = func(attempt int) bool {
					if tc.storedAfterRefusal == "" || attempt > 1 {
						return false
					}
					backend.written[key] = []byte(tc.storedAfterRefusal)
					return true
				}

				_, err := writeExportOutcome(backend, "export-1", "", "", &ExportMetadata{Status: export.Success}, logger)
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
				} else {
					require.NoError(t, err)
				}
				assert.Contains(t, string(backend.getWritten("export-1", exportMetadataFile)), tc.wantStored)
			})
		})
	}
}

// TestScheduler_CancelReturnsAlreadyFinishedWhenAllNodesFailed verifies that
// Cancel() returns ErrExportAlreadyFinished when all nodes have genuinely
// reported a terminal (Failed) status, rather than overwriting the FAILED
// status with CANCELED metadata.
func TestScheduler_CancelReturnsAlreadyFinishedWhenAllNodesFailed(t *testing.T) {
	logger, _ := test.NewNullLogger()
	backend := &fakeBackend{
		written: map[string][]byte{},
	}

	// Store initial metadata so Cancel() can find it.
	initialMeta := &ExportMetadata{
		ID:      "test-export",
		Backend: "s3",
		Status:  export.Started,
		Classes: []string{"TestClass"},
		NodeAssignments: map[string]map[string][]string{
			"node1": {"TestClass": {"shard0"}},
			"node2": {"TestClass": {"shard1"}},
		},
		StartedAt: time.Now().UTC(),
	}
	metaData, err := json.Marshal(initialMeta)
	require.NoError(t, err)
	backend.written[writtenKey("test-export", exportMetadataFile)] = metaData

	// Both nodes reported terminal Failed status.
	for _, nodeName := range []string{"node1", "node2"} {
		ns := &NodeStatus{
			NodeName: nodeName,
			Status:   export.Failed,
			Error:    "disk full",
		}
		data, err := json.Marshal(ns)
		require.NoError(t, err)
		backend.written[writtenKey("test-export", fmt.Sprintf("node_%s_status.json", nodeName))] = data
	}

	s := &Scheduler{
		logger:       logger,
		authorizer:   mocks.NewMockAuthorizer(),
		exportConfig: testExportConfig(),
		backends:     &fakeBackendProvider{backend: backend},
		client:       &fakeExportClient{},
		nodeResolver: &fakeNodeResolver{nodes: map[string]string{
			"node1": "host1:8080",
			"node2": "host2:8080",
		}},
	}

	err = s.Cancel(context.Background(), nil, "s3", "test-export")
	require.ErrorIs(t, err, ErrExportAlreadyFinished)

	// Verify the status is still FAILED, not overwritten with CANCELED.
	resp, err := s.Status(context.Background(), nil, "s3", "test-export")
	require.NoError(t, err)
	assert.Equal(t, string(export.Failed), resp.Status)
}

func TestScheduler_StatusPromotesTerminalMetadata(t *testing.T) {
	for _, tc := range []struct {
		name           string
		nodeStatus     export.Status
		expectedStatus export.Status
	}{
		{"success", export.Success, export.Success},
		{"failed", export.Failed, export.Failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			backend := &fakeBackend{}

			// Write STARTED metadata with NodeAssignments — the stale state we want promoted.
			startedMeta := &ExportMetadata{
				ID:      "test-export",
				Backend: "s3",
				Status:  export.Started,
				Classes: []string{"TestClass"},
				NodeAssignments: map[string]map[string][]string{
					"node1": {"TestClass": {"shard0"}},
				},
				StartedAt: time.Now().UTC().Add(-10 * time.Second),
			}
			metaData, err := json.Marshal(startedMeta)
			require.NoError(t, err)
			_, err = backend.Write(context.Background(), "test-export", exportMetadataFile, "", "", newBytesReadCloser(metaData))
			require.NoError(t, err)

			// Write node status showing terminal state.
			ns := &NodeStatus{
				NodeName:    "node1",
				Status:      tc.nodeStatus,
				CompletedAt: time.Now().UTC(),
				ShardProgress: map[string]map[string]*ShardProgress{
					"TestClass": {
						"shard0": {Status: export.ShardSuccess, ObjectsExported: 100},
					},
				},
			}
			if tc.nodeStatus == export.Failed {
				ns.Error = "disk full"
				ns.ShardProgress["TestClass"]["shard0"].Status = export.ShardFailed
			}
			nsData, err := json.Marshal(ns)
			require.NoError(t, err)
			_, err = backend.Write(context.Background(), "test-export", "node_node1_status.json", "", "", newBytesReadCloser(nsData))
			require.NoError(t, err)

			resolver := &fakeNodeResolver{nodes: map[string]string{"node1": "host1:8080"}}
			client := &fakeExportClient{
				isRunningFn: func(_ context.Context, _ string, _ string) (bool, error) {
					return false, nil
				},
			}

			s := &Scheduler{
				logger:       logger,
				authorizer:   mocks.NewMockAuthorizer(),
				exportConfig: testExportConfig(),
				backends:     &fakeBackendProvider{backend: backend},
				client:       client,
				nodeResolver: resolver,
			}

			status, err := s.Status(context.Background(), nil, "s3", "test-export")
			require.NoError(t, err)
			assert.Equal(t, string(tc.expectedStatus), status.Status)

			// Verify that terminal metadata was promoted (written to backend).
			written := backend.getWritten("test-export", exportMetadataFile)
			require.NotNil(t, written, "expected metadata to be promoted")

			var meta ExportMetadata
			require.NoError(t, json.Unmarshal(written, &meta))
			assert.Equal(t, tc.expectedStatus, meta.Status)
		})
	}
}
