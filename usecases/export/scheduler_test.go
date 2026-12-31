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
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/export"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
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
