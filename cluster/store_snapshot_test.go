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

package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/cluster/mocks"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/fakes"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// TestSchemaSnapshotPersistAndRestore tests snapshot persistence and restoration
func TestSchemaSnapshotPersistAndRestore(t *testing.T) {
	// Setup test schema data directly using the Store's Apply method
	source := NewMockStore(t, "source-node", utils.MustGetFreeTCPPort())
	setupTestSchema(t, source)
	snapshotSink := &mocks.SnapshotSink{
		Buffer: bytes.NewBuffer(nil),
	}

	snapshot, err := source.store.Snapshot()
	assert.NoError(t, err)

	err = snapshot.Persist(snapshotSink)
	assert.NoError(t, err)

	target := NewMockStore(t, "target-node", utils.MustGetFreeTCPPort())
	target.store.init()
	target.parser.On("ParseClass", mock.Anything).Return(nil)
	target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
	target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
	target.indexer.On("AddClass", mock.Anything).Return(nil)

	snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))

	err = target.store.Restore(snapshotReader)
	assert.NoError(t, err)

	verifySchemaRestoration(t, source, target)
}

// TestSnapshotCapturesStateAtSnapshotTime pins the FSM snapshot cut: raft
// calls Snapshot() apply-thread-serialized but runs Persist concurrently with
// later applies, so state committed after Snapshot() must NOT leak into the
// persisted bytes. A snapshot newer than its raft index (and torn across
// sub-FSMs, each captured at a different instant) makes replayed entries hit
// state they already assume — and the DTM-reading apply verdicts (drop-vector
// marker purge-refusal, removal gate) then reject on the restoring node what
// its peers accepted: silent per-node schema divergence.
func TestSnapshotCapturesStateAtSnapshotTime(t *testing.T) {
	source := NewMockStore(t, "cut-source-node", utils.MustGetFreeTCPPort())
	setupTestSchema(t, source)

	snapshot, err := source.store.Snapshot()
	require.NoError(t, err)

	// Committed after Snapshot(), i.e. "while Persist runs".
	payloadBytes, err := json.Marshal(map[string]string{"collection": "Product"})
	require.NoError(t, err)
	lateTask := raft.Log{
		Data: cmdAsBytes("", cmd.ApplyRequest_TYPE_DISTRIBUTED_TASK_ADD,
			&cmd.AddDistributedTaskRequest{
				Namespace:             "test-namespace",
				Id:                    "committed-after-snapshot",
				Payload:               payloadBytes,
				SubmittedAtUnixMillis: 1,
				UnitIds:               []string{"u-1"},
			}, nil),
	}
	if resp, ok := source.store.Apply(&lateTask).(Response); !ok || resp.Error != nil {
		t.Fatalf("apply late task: ok=%v err=%v", ok, resp.Error)
	}

	sink := &mocks.SnapshotSink{Buffer: bytes.NewBuffer(nil)}
	require.NoError(t, snapshot.Persist(sink))

	// The DTM section of the snapshot is nested as base64-encoded bytes, so a
	// substring probe on the raw sink can never fail — restore the persisted
	// bytes into a fresh store and check the actual post-restore state.
	target := NewMockStore(t, "cut-target-node", utils.MustGetFreeTCPPort())
	target.store.init()
	target.parser.On("ParseClass", mock.Anything).Return(nil)
	target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
	target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
	target.indexer.On("AddClass", mock.Anything).Return(nil)
	require.NoError(t, target.store.Restore(io.NopCloser(bytes.NewReader(sink.Buffer.Bytes()))))

	restored, err := target.store.distributedTasksManager.ListDistributedTasks(context.Background())
	require.NoError(t, err)
	for _, task := range restored["test-namespace"] {
		require.NotEqual(t, "committed-after-snapshot", task.ID,
			"state committed after Snapshot() leaked into the persisted snapshot")
	}
}

// TestSnapshotRestore_DistributedTaskStateRoundTrip pins that DTM state — the
// records the drop-vector purge-refusal and removal-gate verdicts read —
// survives an actual Persist→Restore round trip, and that Restore REPLACES
// the target's DTM state rather than merging: a pre-existing task on the
// restoring node that the snapshot's producer never had must be gone, or this
// node alone would refuse applies its peers accept.
func TestSnapshotRestore_DistributedTaskStateRoundTrip(t *testing.T) {
	source := NewMockStore(t, "dtm-source-node", utils.MustGetFreeTCPPort())
	setupTestSchema(t, source)

	payloadBytes, err := json.Marshal(map[string]string{"collection": "Product"})
	require.NoError(t, err)
	applyDTM := func(ms MockStore, typ cmd.ApplyRequest_Type, sub any) {
		t.Helper()
		log := raft.Log{Data: cmdAsBytes("", typ, sub, nil)}
		resp, ok := ms.store.Apply(&log).(Response)
		require.True(t, ok)
		require.NoError(t, resp.Error)
	}

	// One task with two units, one unit completed — the exact per-unit shape
	// coverage inheritance keys off.
	applyDTM(source, cmd.ApplyRequest_TYPE_DISTRIBUTED_TASK_ADD,
		&cmd.AddDistributedTaskRequest{
			Namespace: "test-namespace", Id: "drop-a", Payload: payloadBytes,
			SubmittedAtUnixMillis: 1, UnitIds: []string{"s1", "s2"},
		})
	applyDTM(source, cmd.ApplyRequest_TYPE_DISTRIBUTED_TASK_RECORD_UNIT_COMPLETED,
		&cmd.RecordDistributedTaskUnitCompletionRequest{
			Namespace: "test-namespace", Id: "drop-a",
			NodeId: "dtm-source-node", UnitId: "s1", FinishedAtUnixMillis: 2,
		})

	snapshot, err := source.store.Snapshot()
	require.NoError(t, err)
	sink := &mocks.SnapshotSink{Buffer: bytes.NewBuffer(nil)}
	require.NoError(t, snapshot.Persist(sink))

	target := NewMockStore(t, "dtm-target-node", utils.MustGetFreeTCPPort())
	target.store.init()
	target.parser.On("ParseClass", mock.Anything).Return(nil)
	target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
	target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
	target.indexer.On("AddClass", mock.Anything).Return(nil)
	// Pre-existing task the snapshot producer never had: must NOT survive.
	applyDTM(target, cmd.ApplyRequest_TYPE_DISTRIBUTED_TASK_ADD,
		&cmd.AddDistributedTaskRequest{
			Namespace: "test-namespace", Id: "pre-existing", Payload: payloadBytes,
			SubmittedAtUnixMillis: 1, UnitIds: []string{"u-1"},
		})

	require.NoError(t, target.store.Restore(io.NopCloser(bytes.NewReader(sink.Buffer.Bytes()))))

	tasks, err := target.store.distributedTasksManager.ListDistributedTasks(context.Background())
	require.NoError(t, err)
	require.Len(t, tasks["test-namespace"], 1, "post-Restore state must equal the snapshot, not pre-state ∪ snapshot")
	restored := tasks["test-namespace"][0]
	require.Equal(t, "drop-a", restored.ID)
	require.Equal(t, distributedtask.UnitStatusCompleted, restored.Units["s1"].Status,
		"per-unit completion state must survive the round trip")
	require.Equal(t, distributedtask.UnitStatusPending, restored.Units["s2"].Status)
}

func TestSnapshotRestoreRBAC(t *testing.T) {
	// newRBACStore builds a store whose RBAC manager comes from a conf with
	// Enabled set to enabled.
	newRBACStore := func(t *testing.T, nodeID string, enabled bool) (*Store, *rbac.Manager) {
		ms := NewMockStore(t, nodeID, utils.MustGetFreeTCPPort())
		authZ, err := rbac.New(t.TempDir(), rbacconf.Config{Enabled: enabled}, config.Authentication{}, false, nil, ms.logger, ms.logger)
		require.NoError(t, err)
		cfg := ms.cfg
		cfg.RBAC = authZ
		s := NewFSM(cfg, prometheus.NewPedanticRegistry())
		s.schemaManager.SetReplicationFSM(ms.replicationFSM)
		ms.parser.On("ParseClass", mock.Anything).Return(nil)
		ms.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		return &s, authZ
	}

	t.Run("a snapshot taken with RBAC disabled restores into an enabled store", func(t *testing.T) {
		source, _ := newRBACStore(t, "rbac-disabled-source", false)
		reader := authorization.Policy{Resource: authorization.CollectionsMetadata("Movies")[0], Verb: authorization.READ, Domain: authorization.SchemaDomain}
		entries := []struct {
			typ cmd.ApplyRequest_Type
			sub any
		}{
			{cmd.ApplyRequest_TYPE_UPSERT_ROLES_PERMISSIONS, &cmd.CreateRolesRequest{
				Roles: map[string][]authorization.Policy{"reader": {reader}}, Version: cmd.RBACLatestCommandPolicyVersion, RoleCreation: true,
			}},
			{cmd.ApplyRequest_TYPE_ADD_ROLES_FOR_USER, &cmd.AddRolesForUsersRequest{
				User: "db:alice", Roles: []string{"reader"}, Version: cmd.RBACAssignRevokeLatestCommandPolicyVersion,
			}},
			{cmd.ApplyRequest_TYPE_ADD_ROLES_FOR_USER, &cmd.AddRolesForUsersRequest{
				User: "db:bob", Roles: []string{authorization.Admin}, Version: cmd.RBACAssignRevokeLatestCommandPolicyVersion,
			}},
		}
		for _, e := range entries {
			resp, ok := source.Apply(&raft.Log{Data: cmdAsBytes("", e.typ, e.sub, nil)}).(Response)
			require.True(t, ok)
			require.NoError(t, resp.Error)
		}

		snapshot, err := source.Snapshot()
		require.NoError(t, err)
		sink := &mocks.SnapshotSink{Buffer: bytes.NewBuffer(nil)}
		require.NoError(t, snapshot.Persist(sink))

		// The restore stands in for the node restarting with RBAC enabled after
		// the snapshot compacted the entries away.
		target, authZ := newRBACStore(t, "rbac-enabled-target", true)
		require.NoError(t, target.init())
		require.NoError(t, target.Restore(io.NopCloser(bytes.NewReader(sink.Buffer.Bytes()))))

		roles, err := authZ.GetRoles("reader")
		require.NoError(t, err)
		assert.Equal(t, map[string][]authorization.Policy{"reader": {reader}}, roles)
		require.NoError(t, authZ.Authorize(context.Background(),
			&models.Principal{Username: "alice", UserType: models.UserTypeInputDb}, authorization.READ, reader.Resource))
		bobRoles, err := authZ.GetRolesForUserOrGroup("bob", authentication.AuthTypeDb, false)
		require.NoError(t, err)
		assert.Contains(t, bobRoles, authorization.Admin)
	})
}

// TestSchemaSnapshotEmptyStore tests snapshot persistence and restoration with an empty store
func TestSchemaSnapshotEmptyStore(t *testing.T) {
	source := NewMockStore(t, "empty-source-node", utils.MustGetFreeTCPPort())

	snapshotSink := &mocks.SnapshotSink{
		Buffer: bytes.NewBuffer(nil),
	}

	snapshot, err := source.store.Snapshot()
	assert.NoError(t, err)

	err = snapshot.Persist(snapshotSink)
	assert.NoError(t, err)

	target := NewMockStore(t, "empty-target-node", utils.MustGetFreeTCPPort())
	target.store.init()

	target.parser.On("ParseClass", mock.Anything).Return(nil)
	target.indexer.On("TriggerSchemaUpdateCallbacks").Return()

	snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))

	err = target.store.Restore(snapshotReader)
	assert.NoError(t, err)

	assert.Equal(t, 0, source.store.SchemaReader().Len(), "Source schema should be empty")
	assert.Equal(t, 0, target.store.SchemaReader().Len(), "Target schema should be empty")
}

// TestSchemaSnapshotPersistError tests handling errors during snapshot persistence
func TestSchemaSnapshotPersistError(t *testing.T) {
	// Create source store with schema data
	source := NewMockStore(t, "error-source-node", utils.MustGetFreeTCPPort())

	errorSink := &mocks.SnapshotSink{
		Buffer:     bytes.NewBuffer(nil),
		WriteError: errors.New("simulated write error"),
	}

	snapshot, err := source.store.Snapshot()
	assert.NoError(t, err)

	// Persist the snapshot - should return an error
	err = snapshot.Persist(errorSink)
	assert.Error(t, err, "Expected an error during snapshot persistence")
	assert.Contains(t, err.Error(), "simulated write error", "Error should contain the specific write error")
}

// TestSchemaSnapshotRestoreError tests handling errors during snapshot restoration
func TestSchemaSnapshotRestoreError(t *testing.T) {
	// Create source store with schema data
	source := NewMockStore(t, "restore-error-source-node", utils.MustGetFreeTCPPort())
	setupTestSchema(t, source)

	snapshotSink := &mocks.SnapshotSink{
		Buffer: bytes.NewBuffer(nil),
	}

	snapshot, err := source.store.Snapshot()
	assert.NoError(t, err)

	err = snapshot.Persist(snapshotSink)
	assert.NoError(t, err)

	target := NewMockStore(t, "restore-error-target-node", utils.MustGetFreeTCPPort())
	target.store.init()

	snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))

	// Restore from snapshot - should return an error
	target.parser.On("ParseClass", mock.Anything).Return(errors.New("simulated parse error"))
	err = target.store.Restore(snapshotReader)
	assert.Error(t, err, "Expected an error during snapshot restoration")
	assert.Contains(t, err.Error(), "simulated parse error", "Error should contain the specific parse error")
}

// TestSchemaSnapshotCorruptedData tests restoration from corrupted snapshot data
func TestSchemaSnapshotCorruptedData(t *testing.T) {
	target := NewMockStore(t, "corrupt-target-node", utils.MustGetFreeTCPPort())

	target.parser.On("ParseClass", mock.Anything).Return(nil)
	target.indexer.On("TriggerSchemaUpdateCallbacks").Return()

	corruptedData := bytes.NewBufferString(`{invalid`)
	snapshotReader := io.NopCloser(corruptedData)

	// Restore from snapshot - should return an error
	err := target.store.Restore(snapshotReader)
	assert.Error(t, err, "Expected an error when restoring from corrupted data")
}

// TestConcurrentSnapshotOperations tests the thread safety of snapshot operations
// when performed concurrently
func TestConcurrentSnapshotOperations(t *testing.T) {
	source := NewMockStore(t, "concurrent-snapshot-node", utils.MustGetFreeTCPPort())
	setupTestSchema(t, source)
	source.store.init()
	const numGoroutines = 10
	const iterations = 100

	var wg sync.WaitGroup
	wg.Add(numGoroutines * 3)

	// Test concurrent Persist operations
	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				sink := &mocks.SnapshotSink{
					Buffer: &bytes.Buffer{},
				}
				snapshot, err := source.store.Snapshot()
				if !assert.NoError(t, err) {
					continue
				}
				assert.NoError(t, snapshot.Persist(sink))
				time.Sleep(time.Microsecond)
			}
		}()
	}
	target := NewMockStore(t, "concurrent-snapshot-node", utils.MustGetFreeTCPPort())
	target.store.init()
	// Restore clears the target schema before repopulating it, so a goroutine
	// verifying the target while a sibling is mid-Restore legitimately observes
	// zero classes. restoreMu makes each restore-then-verify pair atomic against
	// the other restorers. Concurrency with the Persist and reader goroutines
	// below, which is what this test is about, is unaffected. RAFT never issues
	// concurrent Restores against one FSM.
	var restoreMu sync.Mutex
	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				sink := &mocks.SnapshotSink{
					Buffer: &bytes.Buffer{},
				}
				snapshot, err := source.store.Snapshot()
				if !assert.NoError(t, err) {
					continue
				}
				err = snapshot.Persist(sink)
				assert.NoError(t, err)

				target.parser.On("ParseClass", mock.Anything).Return(nil)
				target.indexer.On("TriggerSchemaUpdateCallbacks").Return()

				restoreMu.Lock()
				err = target.store.Restore(io.NopCloser(bytes.NewBuffer(sink.Buffer.Bytes())))
				assert.NoError(t, err)
				verifySchemaRestoration(t, source, target)
				sourceSchema := source.store.SchemaReader().ReadOnlySchema()
				targetSchema := target.store.SchemaReader().ReadOnlySchema()
				assert.Greater(t, len(sourceSchema.Classes), 0)
				assert.Equal(t, len(sourceSchema.Classes), len(targetSchema.Classes))
				restoreMu.Unlock()

				time.Sleep(time.Microsecond)
			}
		}()
	}

	// Test concurrent reads while snapshot operations are happening
	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				schema := source.store.SchemaReader().ReadOnlySchema()
				assert.NotNil(t, schema)
				time.Sleep(time.Microsecond)
			}
		}()
	}

	wg.Wait()
}

func setupTestSchema(t *testing.T, ms MockStore) {
	// Set up mock behaviors
	ms.parser.On("ParseClass", mock.Anything).Return(nil)
	ms.indexer.On("AddClass", mock.Anything).Return(nil)
	ms.indexer.On("TriggerSchemaUpdateCallbacks").Return()

	productClass := &models.Class{
		Class: "Product",
		MultiTenancyConfig: &models.MultiTenancyConfig{
			Enabled: true,
		},
	}

	shardingState := &sharding.State{
		Physical: map[string]sharding.Physical{
			"tenant1": {
				Name:           "tenant1",
				BelongsToNodes: []string{ms.cfg.NodeID},
				Status:         models.TenantActivityStatusHOT,
			},
			"tenant2": {
				Name:           "tenant2",
				BelongsToNodes: []string{ms.cfg.NodeID},
				Status:         models.TenantActivityStatusCOLD,
			},
		},
		PartitioningEnabled: productClass.MultiTenancyConfig.Enabled,
	}

	categoryClass := &models.Class{
		Class: "Category",
		MultiTenancyConfig: &models.MultiTenancyConfig{
			Enabled: true,
		},
	}

	categoryShardingState := &sharding.State{
		Physical: map[string]sharding.Physical{
			"tenant3": {
				Name:           "tenant3",
				BelongsToNodes: []string{ms.cfg.NodeID},
				Status:         models.TenantActivityStatusHOT,
			},
		},
		PartitioningEnabled: categoryClass.MultiTenancyConfig.Enabled,
	}

	// Create mock raft logs to use with the Store's Apply method
	productLog := raft.Log{
		Data: cmdAsBytes("Product",
			cmd.ApplyRequest_TYPE_ADD_CLASS,
			cmd.AddClassRequest{
				Class: productClass,
				State: shardingState,
			}, nil),
	}

	categoryLog := raft.Log{
		Data: cmdAsBytes("Category",
			cmd.ApplyRequest_TYPE_ADD_CLASS,
			cmd.AddClassRequest{
				Class: categoryClass,
				State: categoryShardingState,
			}, nil),
	}

	// Apply the logs to add the classes
	ms.store.Apply(&productLog)
	ms.store.Apply(&categoryLog)

	// Verify classes were added
	assert.NotNil(t, ms.store.SchemaReader().ReadOnlyClass("Product"), "Product class should be added")
	assert.NotNil(t, ms.store.SchemaReader().ReadOnlyClass("Category"), "Category class should be added")
}

// reloadRecordingIndexer records the store's state when a snapshot restore
// reloads the DB. The fake's ReloadLocalDB is otherwise a silent no-op, so this
// is the only way to observe that moment.
type reloadRecordingIndexer struct {
	*fakes.MockSchemaExecutor
	onReload func()
}

func (r *reloadRecordingIndexer) ReloadLocalDB(ctx context.Context, all []cmd.UpdateClassRequest) error {
	if r.onReload != nil {
		r.onReload()
	}
	return r.MockSchemaExecutor.ReloadLocalDB(ctx, all)
}

// TestSnapshotRestoreNamespacesBeforeDBReload pins that a snapshot restore
// restores namespace state before it reloads the DB, so a shard decision that
// reads namespace state during the reload sees the restored value.
func TestSnapshotRestoreNamespacesBeforeDBReload(t *testing.T) {
	source := NewMockStore(t, "ns-restore-source", utils.MustGetFreeTCPPort())
	setupTestSchema(t, source)
	require.NoError(t, source.cfg.NamespacesController.Create(
		cmd.Namespace{Name: "alpha", HomeNodes: []string{source.cfg.NodeID}}, nsCreateIndex))

	sink := &mocks.SnapshotSink{Buffer: bytes.NewBuffer(nil)}
	snapshot, err := source.store.Snapshot()
	require.NoError(t, err)
	require.NoError(t, snapshot.Persist(sink))

	// Rebuild the target over a recording DB; the DB is baked into the store at
	// construction, so it can't be swapped after NewMockStore.
	target := NewMockStore(t, "ns-restore-target", utils.MustGetFreeTCPPort())
	rec := &reloadRecordingIndexer{MockSchemaExecutor: fakes.NewMockSchemaExecutor()}
	cfg := target.cfg
	cfg.DB = rec
	replicationFSM := schema.NewMockreplicationFSM(t)
	replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()
	replicationFSM.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	ts := NewFSM(cfg, prometheus.NewPedanticRegistry())
	ts.schemaManager.SetReplicationFSM(replicationFSM)
	require.NoError(t, ts.init())
	target.parser.On("ParseClass", mock.Anything).Return(nil)
	rec.On("TriggerSchemaUpdateCallbacks").Return()

	var reloaded, namespaceKnownAtReload bool
	rec.onReload = func() {
		reloaded = true
		_, namespaceKnownAtReload = cfg.NamespacesController.GetNamespace("alpha")
	}

	require.NoError(t, ts.Restore(io.NopCloser(bytes.NewReader(sink.Buffer.Bytes()))))

	require.True(t, reloaded, "the restore must reload the DB")
	require.True(t, namespaceKnownAtReload,
		"the namespace must already be restored when the reload starts")

	// The namespace round-trips through the snapshot.
	restored, ok := cfg.NamespacesController.GetNamespace("alpha")
	require.True(t, ok)
	require.Equal(t, []string{source.cfg.NodeID}, restored.HomeNodes)
}

func verifySchemaRestoration(t *testing.T, source, target MockStore) {
	// Get source and target schema readers
	sourceSchema := source.store.SchemaReader()
	targetSchema := target.store.SchemaReader()

	// Verify classes count
	assert.Equal(t, sourceSchema.Len(), targetSchema.Len(), "Schema class count should match")

	// Get all classes via ReadOnlySchema
	sourceClasses := sourceSchema.ReadOnlySchema().Classes
	targetClasses := targetSchema.ReadOnlySchema().Classes

	// Verify class count
	assert.Equal(t, len(sourceClasses), len(targetClasses), "Number of classes should match")

	// Create a map for easier lookup of target classes
	targetClassMap := make(map[string]*models.Class)
	for _, class := range targetClasses {
		targetClassMap[class.Class] = class
	}

	// Verify class properties and configuration
	for _, sourceClass := range sourceClasses {
		targetClass, exists := targetClassMap[sourceClass.Class]
		assert.True(t, exists, "Class %s should exist in target", sourceClass.Class)

		if exists {
			// Compare properties
			assert.Equal(t, len(sourceClass.Properties), len(targetClass.Properties),
				"Number of properties should match for class %s", sourceClass.Class)

			// Compare vector configs
			assert.Equal(t, len(sourceClass.VectorConfig), len(targetClass.VectorConfig),
				"Vector config count should match for class %s", sourceClass.Class)

			// Compare sharding state
			sourceShardingState, err := readShardingState(sourceSchema, sourceClass.Class)
			require.Nil(t, err)

			targetShardingState, err := readShardingState(targetSchema, targetClass.Class)
			require.Nil(t, err)

			if sourceShardingState != nil && targetShardingState != nil {
				assert.Equal(t, len(sourceShardingState.Physical), len(targetShardingState.Physical),
					"Number of tenants should match for class %s", sourceClass.Class)

				assert.Equal(t, sourceShardingState.ReplicationFactor, targetShardingState.ReplicationFactor,
					"Replication factor should match for class %s", sourceClass.Class)
				// Compare each tenant's configuration
				for tenantName, sourceTenant := range sourceShardingState.Physical {
					targetTenant, exists := targetShardingState.Physical[tenantName]
					assert.True(t, exists, "Tenant %s should exist in target for class %s", tenantName, sourceClass.Class)

					if exists {
						assert.Equal(t, sourceTenant.Status, targetTenant.Status,
							"Tenant status should match for %s in class %s", tenantName, sourceClass.Class)
						assert.Equal(t, len(sourceTenant.BelongsToNodes), len(targetTenant.BelongsToNodes),
							"Node count should match for tenant %s in class %s", tenantName, sourceClass.Class)
						sourceTenantNumberOfReplicas, err := sourceShardingState.NumberOfReplicas(sourceTenant.Name)
						assert.Nil(t, err, "error while getting number of replicas for source tenant %s", sourceTenant.Name)
						targetTenantNumberOfReplicas, err := targetShardingState.NumberOfReplicas(targetTenant.Name)
						assert.Nil(t, err, "error while getting number of replicas for target tenant %s", targetTenant.Name)
						assert.Equal(t, sourceTenantNumberOfReplicas, targetTenantNumberOfReplicas)
					}
				}
			}
		}
	}
}

func TestReplicationFactorMigration(t *testing.T) {
	t.Run("copy sharding state with uninitialized replication factor and partitioning disabled", func(t *testing.T) {
		source := NewMockStore(t, "replication-source-node", utils.MustGetFreeTCPPort())

		source.parser.On("ParseClass", mock.Anything).Return(nil)
		source.indexer.On("AddClass", mock.Anything).Return(nil)
		source.indexer.On("TriggerSchemaUpdateCallbacks").Return()

		className := "TestClass"
		class := &models.Class{
			Class: className,
			MultiTenancyConfig: &models.MultiTenancyConfig{
				Enabled: true,
			},
		}

		shardState := &sharding.State{
			IndexID: className,
			Physical: map[string]sharding.Physical{
				"tenant1": {
					Name:           "tenant1",
					BelongsToNodes: []string{source.cfg.NodeID},
					Status:         models.TenantActivityStatusHOT,
				},
			},
			PartitioningEnabled: class.MultiTenancyConfig.Enabled,
			// uninitialized ReplicationFactor
		}

		createClassLog := raft.Log{
			Data: cmdAsBytes(
				className,
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: class,
					State: shardState,
				}, nil),
		}

		source.store.Apply(&createClassLog)

		require.NotNil(t, source.store.SchemaReader().ReadOnlyClass(className),
			"error while reading class schema")

		sourceState, err := readShardingState(source.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.Equal(t, int64(1), sourceState.ReplicationFactor,
			"error while copying sharding state")

		snapshotSink := &mocks.SnapshotSink{
			Buffer: bytes.NewBuffer(nil),
		}

		snapshot, err := source.store.Snapshot()
		require.NoError(t, err, "error while creating snapshot")

		err = snapshot.Persist(snapshotSink)
		require.NoError(t, err, "error while persisting snapshot")

		target := NewMockStore(t, "replication-target-node", utils.MustGetFreeTCPPort())
		target.store.init()

		target.parser.On("ParseClass", mock.Anything).Return(nil)
		target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
		target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
		target.indexer.On("AddClass", mock.Anything).Return(nil)

		snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))
		err = target.store.Restore(snapshotReader)
		require.NoError(t, err)

		targetClass := target.store.SchemaReader().ReadOnlyClass(className)
		require.NotNil(t, targetClass, "Class should be restored")

		targetState, err := readShardingState(target.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.NotNil(t, targetState, "Sharding state should be restored")
		require.Equal(t, int64(1), targetState.ReplicationFactor,
			"Replication factor should be migrated to match the number of nodes (1)")

		for tenantName, targetTenant := range targetState.Physical {
			require.Equal(t, 1, len(targetTenant.BelongsToNodes),
				"Tenant %s should still have 1 replicas", tenantName)
		}
	})

	t.Run("copy sharding state with uninitialized replication factor and partitioning enabled", func(t *testing.T) {
		source := NewMockStore(t, "partitioning-source-node", utils.MustGetFreeTCPPort())

		source.parser.On("ParseClass", mock.Anything).Return(nil)
		source.indexer.On("AddClass", mock.Anything).Return(nil)
		source.indexer.On("TriggerSchemaUpdateCallbacks").Return()

		className := "TestClass"
		class := &models.Class{
			Class: className,
			MultiTenancyConfig: &models.MultiTenancyConfig{
				Enabled: true,
			},
		}

		shardState := &sharding.State{
			IndexID:             className,
			Physical:            map[string]sharding.Physical{},
			PartitioningEnabled: class.MultiTenancyConfig.Enabled,
			// uninitialized ReplicationFactor
		}

		createClassLog := raft.Log{
			Data: cmdAsBytes(
				className,
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: class,
					State: shardState,
				}, nil),
		}

		source.store.Apply(&createClassLog)

		// Verify class was added
		require.NotNil(t, source.store.SchemaReader().ReadOnlyClass(className),
			"error while reading class schema")

		sourceState, err := readShardingState(source.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.Equal(t, int64(1), sourceState.ReplicationFactor,
			"source replication factor should be 1 before snapshot")
		require.True(t, sourceState.PartitioningEnabled,
			"partitioning should be enabled")

		snapshotSink := &mocks.SnapshotSink{
			Buffer: bytes.NewBuffer(nil),
		}

		snapshot, err := source.store.Snapshot()
		require.NoError(t, err, "error while creating snapshot")

		err = snapshot.Persist(snapshotSink)
		require.NoError(t, err, "error while persisting snapshot")

		target := NewMockStore(t, "partitioning-target-node", utils.MustGetFreeTCPPort())
		err = target.store.init()
		require.NoError(t, err, "error while initializing target store")

		target.parser.On("ParseClass", mock.Anything).Return(nil)
		target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
		target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
		target.indexer.On("AddClass", mock.Anything).Return(nil)

		snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))
		err = target.store.Restore(snapshotReader)
		require.NoError(t, err, "error while restoring snapshot")

		targetClass := target.store.SchemaReader().ReadOnlyClass(className)
		require.NotNil(t, targetClass, "error while reading class")

		targetState, err := readShardingState(target.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.NotNil(t, targetState, "Sharding state should be restored")
		require.True(t, targetState.PartitioningEnabled,
			"partitioning should still be enabled after restoring the snapshot")
		require.Equal(t, int64(1), targetState.ReplicationFactor,
			"replication factor should be 1 as a result of migrating a sharding state which is missing the replication factor")
	})

	t.Run("copy sharding state with default replication factor and partitioning disabled", func(t *testing.T) {
		source := NewMockStore(t, "replication-source-node", utils.MustGetFreeTCPPort())

		source.parser.On("ParseClass", mock.Anything).Return(nil)
		source.indexer.On("AddClass", mock.Anything).Return(nil)
		source.indexer.On("TriggerSchemaUpdateCallbacks").Return()

		className := "TestClass"
		class := &models.Class{
			Class: className,
			MultiTenancyConfig: &models.MultiTenancyConfig{
				Enabled: true,
			},
		}

		shardState := &sharding.State{
			IndexID: className,
			Physical: map[string]sharding.Physical{
				"tenant1": {
					Name:           "tenant1",
					BelongsToNodes: []string{source.cfg.NodeID},
					Status:         models.TenantActivityStatusHOT,
				},
			},
			PartitioningEnabled: class.MultiTenancyConfig.Enabled,
			ReplicationFactor:   0,
		}

		createClassLog := raft.Log{
			Data: cmdAsBytes(
				className,
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: class,
					State: shardState,
				}, nil),
		}

		source.store.Apply(&createClassLog)

		require.NotNil(t, source.store.SchemaReader().ReadOnlyClass(className),
			"error while reading class schema")

		sourceState, err := readShardingState(source.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.Equal(t, int64(1), sourceState.ReplicationFactor,
			"error while copying sharding state")

		snapshotSink := &mocks.SnapshotSink{
			Buffer: bytes.NewBuffer(nil),
		}

		snapshot, err := source.store.Snapshot()
		require.NoError(t, err, "error while creating snapshot")

		err = snapshot.Persist(snapshotSink)
		require.NoError(t, err, "error while persisting snapshot")

		target := NewMockStore(t, "replication-target-node", utils.MustGetFreeTCPPort())
		target.store.init()

		target.parser.On("ParseClass", mock.Anything).Return(nil)
		target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
		target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
		target.indexer.On("AddClass", mock.Anything).Return(nil)

		snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))
		err = target.store.Restore(snapshotReader)
		require.NoError(t, err)

		targetClass := target.store.SchemaReader().ReadOnlyClass(className)
		require.NotNil(t, targetClass, "Class should be restored")

		targetState, err := readShardingState(target.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.NotNil(t, targetState, "Sharding state should be restored")
		require.Equal(t, int64(1), targetState.ReplicationFactor,
			"Replication factor should be migrated to match the number of nodes (1)")

		for tenantName, targetTenant := range targetState.Physical {
			require.Equal(t, 1, len(targetTenant.BelongsToNodes),
				"Tenant %s should still have 1 replicas", tenantName)
		}
	})

	t.Run("copy sharding state with default replication factor and partitioning enabled", func(t *testing.T) {
		source := NewMockStore(t, "partitioning-source-node", utils.MustGetFreeTCPPort())

		source.parser.On("ParseClass", mock.Anything).Return(nil)
		source.indexer.On("AddClass", mock.Anything).Return(nil)
		source.indexer.On("TriggerSchemaUpdateCallbacks").Return()

		className := "TestClass"
		class := &models.Class{
			Class: className,
			MultiTenancyConfig: &models.MultiTenancyConfig{
				Enabled: true,
			},
		}

		shardState := &sharding.State{
			IndexID:             className,
			Physical:            map[string]sharding.Physical{},
			PartitioningEnabled: true,
			ReplicationFactor:   0,
		}

		createClassLog := raft.Log{
			Data: cmdAsBytes(
				className,
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: class,
					State: shardState,
				}, nil),
		}

		source.store.Apply(&createClassLog)

		// Verify class was added
		require.NotNil(t, source.store.SchemaReader().ReadOnlyClass(className),
			"error while reading class schema")

		sourceState, err := readShardingState(source.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.Equal(t, int64(1), sourceState.ReplicationFactor,
			"source replication factor should be 1 before snapshot")
		require.True(t, sourceState.PartitioningEnabled,
			"partitioning should be enabled")

		snapshotSink := &mocks.SnapshotSink{
			Buffer: bytes.NewBuffer(nil),
		}

		snapshot, err := source.store.Snapshot()
		require.NoError(t, err, "error while creating snapshot")

		err = snapshot.Persist(snapshotSink)
		require.NoError(t, err, "error while persisting snapshot")

		target := NewMockStore(t, "partitioning-target-node", utils.MustGetFreeTCPPort())
		err = target.store.init()
		require.NoError(t, err, "error while initializing target store")

		target.parser.On("ParseClass", mock.Anything).Return(nil)
		target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
		target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
		target.indexer.On("AddClass", mock.Anything).Return(nil)

		snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))
		err = target.store.Restore(snapshotReader)
		require.NoError(t, err, "error while restoring snapshot")

		targetClass := target.store.SchemaReader().ReadOnlyClass(className)
		require.NotNil(t, targetClass, "error while reading class")

		targetState, err := readShardingState(target.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.NotNil(t, targetState, "Sharding state should be restored")
		require.True(t, targetState.PartitioningEnabled,
			"partitioning should still be enabled after restoring the snapshot")
		require.Equal(t, int64(1), targetState.ReplicationFactor,
			"replication factor should be 1 as a result of migrating a sharding state which is missing the replication factor")
	})

	t.Run("copy sharding state with non-default replication factor and partitioning disabled", func(t *testing.T) {
		source := NewMockStore(t, "replication-source-node", utils.MustGetFreeTCPPort())

		source.parser.On("ParseClass", mock.Anything).Return(nil)
		source.indexer.On("AddClass", mock.Anything).Return(nil)
		source.indexer.On("TriggerSchemaUpdateCallbacks").Return()

		className := "TestClass"
		class := &models.Class{
			Class: className,
			MultiTenancyConfig: &models.MultiTenancyConfig{
				Enabled: true,
			},
		}

		shardState := &sharding.State{
			IndexID: className,
			Physical: map[string]sharding.Physical{
				"tenant1": {
					Name:           "tenant1",
					BelongsToNodes: []string{source.cfg.NodeID},
					Status:         models.TenantActivityStatusHOT,
				},
			},
			PartitioningEnabled: class.MultiTenancyConfig.Enabled,
			ReplicationFactor:   4,
		}

		createClassLog := raft.Log{
			Data: cmdAsBytes(
				className,
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: class,
					State: shardState,
				}, nil),
		}

		source.store.Apply(&createClassLog)

		require.NotNil(t, source.store.SchemaReader().ReadOnlyClass(className),
			"error while reading class schema")

		sourceState, err := readShardingState(source.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.Equal(t, int64(4), sourceState.ReplicationFactor,
			"error while copying sharding state")

		snapshotSink := &mocks.SnapshotSink{
			Buffer: bytes.NewBuffer(nil),
		}

		snapshot, err := source.store.Snapshot()
		require.NoError(t, err, "error while creating snapshot")

		err = snapshot.Persist(snapshotSink)
		require.NoError(t, err, "error while persisting snapshot")

		target := NewMockStore(t, "replication-target-node", utils.MustGetFreeTCPPort())
		target.store.init()

		target.parser.On("ParseClass", mock.Anything).Return(nil)
		target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
		target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
		target.indexer.On("AddClass", mock.Anything).Return(nil)

		snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))
		err = target.store.Restore(snapshotReader)
		require.NoError(t, err)

		targetClass := target.store.SchemaReader().ReadOnlyClass(className)
		require.NotNil(t, targetClass, "Class should be restored")

		targetState, err := readShardingState(target.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.NotNil(t, targetState, "Sharding state should be restored")
		require.Equal(t, int64(4), targetState.ReplicationFactor,
			"Replication factor should be migrated to match the number of nodes (1)")

		for tenantName, targetTenant := range targetState.Physical {
			require.Equal(t, 1, len(targetTenant.BelongsToNodes),
				"Tenant %s should still have 1 replicas", tenantName)
		}
	})

	t.Run("copy sharding state with non-default replication factor and partitioning enabled", func(t *testing.T) {
		source := NewMockStore(t, "partitioning-source-node", utils.MustGetFreeTCPPort())

		source.parser.On("ParseClass", mock.Anything).Return(nil)
		source.indexer.On("AddClass", mock.Anything).Return(nil)
		source.indexer.On("TriggerSchemaUpdateCallbacks").Return()

		className := "TestClass"
		class := &models.Class{
			Class: className,
			MultiTenancyConfig: &models.MultiTenancyConfig{
				Enabled: true,
			},
		}

		shardState := &sharding.State{
			IndexID:             className,
			Physical:            map[string]sharding.Physical{}, // Empty physical map for partitioning
			PartitioningEnabled: class.MultiTenancyConfig.Enabled,
			ReplicationFactor:   3,
		}

		createClassLog := raft.Log{
			Data: cmdAsBytes(
				className,
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: class,
					State: shardState,
				}, nil),
		}

		source.store.Apply(&createClassLog)

		// Verify class was added
		require.NotNil(t, source.store.SchemaReader().ReadOnlyClass(className),
			"error while reading class schema")

		sourceState, err := readShardingState(source.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.Equal(t, int64(3), sourceState.ReplicationFactor,
			"source replication factor should be 1 before snapshot")
		require.True(t, sourceState.PartitioningEnabled,
			"partitioning should be enabled")

		snapshotSink := &mocks.SnapshotSink{
			Buffer: bytes.NewBuffer(nil),
		}

		snapshot, err := source.store.Snapshot()
		require.NoError(t, err, "error while creating snapshot")

		err = snapshot.Persist(snapshotSink)
		require.NoError(t, err, "error while persisting snapshot")

		target := NewMockStore(t, "partitioning-target-node", utils.MustGetFreeTCPPort())
		err = target.store.init()
		require.NoError(t, err, "error while initializing target store")

		target.parser.On("ParseClass", mock.Anything).Return(nil)
		target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
		target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
		target.indexer.On("AddClass", mock.Anything).Return(nil)

		snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))
		err = target.store.Restore(snapshotReader)
		require.NoError(t, err, "error while restoring snapshot")

		targetClass := target.store.SchemaReader().ReadOnlyClass(className)
		require.NotNil(t, targetClass, "error while reading class")

		targetState, err := readShardingState(target.store.SchemaReader(), class.Class)
		require.Nil(t, err)
		require.NotNil(t, targetState, "Sharding state should be restored")
		require.True(t, targetState.PartitioningEnabled,
			"partitioning should still be enabled after restoring the snapshot")
		require.Equal(t, int64(3), targetState.ReplicationFactor,
			"replication factor should be 1 as a result of migrating a sharding state which is missing the replication factor")
	})

	t.Run("sharding state after snapshot restore with undefined replication factor", func(t *testing.T) {
		source := NewMockStore(t, "snapshot-source-node", utils.MustGetFreeTCPPort())

		source.parser.On("ParseClass", mock.Anything).Return(nil)
		source.indexer.On("AddClass", mock.Anything).Return(nil)
		source.indexer.On("TriggerSchemaUpdateCallbacks").Return()

		className := "TestClass"
		class := &models.Class{
			Class: className,
			MultiTenancyConfig: &models.MultiTenancyConfig{
				Enabled: true,
			},
		}

		shardState := &sharding.State{
			IndexID: className,
			Physical: map[string]sharding.Physical{
				"tenant1": {
					Name:           "tenant1",
					BelongsToNodes: []string{source.cfg.NodeID, "another-node"}, // 2 replicas
					Status:         models.TenantActivityStatusHOT,
				},
			},
			PartitioningEnabled: class.MultiTenancyConfig.Enabled,
		}

		createClassLog := raft.Log{
			Data: cmdAsBytes(
				className,
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: class,
					State: shardState,
				}, nil),
		}

		source.store.Apply(&createClassLog)
		require.NotNil(t, source.store.SchemaReader().ReadOnlyClass(className),
			"Class should be added")

		snapshotSink := &mocks.SnapshotSink{
			Buffer: bytes.NewBuffer(nil),
		}

		snapshot, err := source.store.Snapshot()
		require.NoError(t, err, "Error creating snapshot")

		err = snapshot.Persist(snapshotSink)
		require.NoError(t, err, "Error persisting snapshot")

		target := NewMockStore(t, "snapshot-target-node", utils.MustGetFreeTCPPort())
		err = target.store.init()
		require.NoError(t, err, "error while initializing target store")

		target.parser.On("ParseClass", mock.Anything).Return(nil)
		target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
		target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
		target.indexer.On("AddClass", mock.Anything).Return(nil)

		snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))
		err = target.store.Restore(snapshotReader)
		require.NoError(t, err, "Error restoring snapshot")

		req := cmd.QueryReadOnlyClassesRequest{Classes: []string{className}}
		subCommand, err := json.Marshal(&req)
		require.NoErrorf(t, err, "Error marshaling subcommand")
		command := &cmd.QueryRequest{
			Type:       cmd.QueryRequest_TYPE_GET_SHARDING_STATE,
			SubCommand: subCommand,
		}
		queryResp, err := target.store.Query(command)
		require.NoErrorf(t, err, "error while querying class from restored shanpshot")

		resp := cmd.QueryReadOnlyClassResponse{}
		err = json.Unmarshal(queryResp.Payload, &resp)
		require.NoErrorf(t, err, "error while unmarshalling query response")

		for _, restoredClass := range resp.Classes {
			require.Equal(t, int64(1), restoredClass.ReplicationConfig.Factor)
		}
	})

	t.Run("sharding state after snapshot restore with default replication factor", func(t *testing.T) {
		source := NewMockStore(t, "snapshot-source-node", utils.MustGetFreeTCPPort())

		source.parser.On("ParseClass", mock.Anything).Return(nil)
		source.indexer.On("AddClass", mock.Anything).Return(nil)
		source.indexer.On("TriggerSchemaUpdateCallbacks").Return()

		className := "TestClass"
		class := &models.Class{
			Class: className,
			MultiTenancyConfig: &models.MultiTenancyConfig{
				Enabled: true,
			},
		}

		shardState := &sharding.State{
			IndexID: className,
			Physical: map[string]sharding.Physical{
				"tenant1": {
					Name:           "tenant1",
					BelongsToNodes: []string{source.cfg.NodeID, "another-node"}, // 2 replicas
					Status:         models.TenantActivityStatusHOT,
				},
			},
			PartitioningEnabled: class.MultiTenancyConfig.Enabled,
			ReplicationFactor:   0,
		}

		createClassLog := raft.Log{
			Data: cmdAsBytes(
				className,
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: class,
					State: shardState,
				}, nil),
		}

		source.store.Apply(&createClassLog)
		require.NotNil(t, source.store.SchemaReader().ReadOnlyClass(className),
			"Class should be added")

		snapshotSink := &mocks.SnapshotSink{
			Buffer: bytes.NewBuffer(nil),
		}

		snapshot, err := source.store.Snapshot()
		require.NoError(t, err, "Error creating snapshot")

		err = snapshot.Persist(snapshotSink)
		require.NoError(t, err, "Error persisting snapshot")

		target := NewMockStore(t, "snapshot-target-node", utils.MustGetFreeTCPPort())
		err = target.store.init()
		require.NoError(t, err, "error while initializing target store")

		target.parser.On("ParseClass", mock.Anything).Return(nil)
		target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
		target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
		target.indexer.On("AddClass", mock.Anything).Return(nil)

		snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))
		err = target.store.Restore(snapshotReader)
		require.NoError(t, err, "Error restoring snapshot")

		req := cmd.QueryReadOnlyClassesRequest{Classes: []string{className}}
		subCommand, err := json.Marshal(&req)
		require.NoErrorf(t, err, "Error marshaling subcommand")
		command := &cmd.QueryRequest{
			Type:       cmd.QueryRequest_TYPE_GET_SHARDING_STATE,
			SubCommand: subCommand,
		}
		queryResp, err := target.store.Query(command)
		require.NoErrorf(t, err, "error while querying class from restored shanpshot")

		resp := cmd.QueryReadOnlyClassResponse{}
		err = json.Unmarshal(queryResp.Payload, &resp)
		require.NoErrorf(t, err, "error while unmarshalling query response")

		for _, restoredClass := range resp.Classes {
			require.Equal(t, int64(1), restoredClass.ReplicationConfig.Factor)
		}
	})

	t.Run("sharding state after snapshot restore with non-default replication factor", func(t *testing.T) {
		source := NewMockStore(t, "snapshot-source-node", utils.MustGetFreeTCPPort())

		source.parser.On("ParseClass", mock.Anything).Return(nil)
		source.indexer.On("AddClass", mock.Anything).Return(nil)
		source.indexer.On("TriggerSchemaUpdateCallbacks").Return()

		className := "TestClass"
		class := &models.Class{
			Class: className,
			MultiTenancyConfig: &models.MultiTenancyConfig{
				Enabled: true,
			},
		}

		shardState := &sharding.State{
			IndexID: className,
			Physical: map[string]sharding.Physical{
				"tenant1": {
					Name:           "tenant1",
					BelongsToNodes: []string{source.cfg.NodeID, "another-node"}, // 2 replicas
					Status:         models.TenantActivityStatusHOT,
				},
			},
			PartitioningEnabled: class.MultiTenancyConfig.Enabled,
			ReplicationFactor:   3,
		}

		createClassLog := raft.Log{
			Data: cmdAsBytes(
				className,
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: class,
					State: shardState,
				}, nil),
		}

		source.store.Apply(&createClassLog)
		require.NotNil(t, source.store.SchemaReader().ReadOnlyClass(className),
			"Class should be added")

		snapshotSink := &mocks.SnapshotSink{
			Buffer: bytes.NewBuffer(nil),
		}

		snapshot, err := source.store.Snapshot()
		require.NoError(t, err, "Error creating snapshot")

		err = snapshot.Persist(snapshotSink)
		require.NoError(t, err, "Error persisting snapshot")

		target := NewMockStore(t, "snapshot-target-node", utils.MustGetFreeTCPPort())
		err = target.store.init()
		require.NoError(t, err, "error while initializing target store")

		target.parser.On("ParseClass", mock.Anything).Return(nil)
		target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
		target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
		target.indexer.On("AddClass", mock.Anything).Return(nil)

		snapshotReader := io.NopCloser(bytes.NewReader(snapshotSink.Buffer.Bytes()))
		err = target.store.Restore(snapshotReader)
		require.NoError(t, err, "Error restoring snapshot")

		req := cmd.QueryReadOnlyClassesRequest{Classes: []string{className}}
		subCommand, err := json.Marshal(&req)
		require.NoErrorf(t, err, "Error marshaling subcommand")
		command := &cmd.QueryRequest{
			Type:       cmd.QueryRequest_TYPE_GET_SHARDING_STATE,
			SubCommand: subCommand,
		}
		queryResp, err := target.store.Query(command)
		require.NoErrorf(t, err, "error while querying class from restored shanpshot")

		resp := cmd.QueryReadOnlyClassResponse{}
		err = json.Unmarshal(queryResp.Payload, &resp)
		require.NoErrorf(t, err, "error while unmarshalling query response")

		for _, restoredClass := range resp.Classes {
			require.Equal(t, int64(3), restoredClass.ReplicationConfig.Factor)
		}
	})
}

// A node that restores a snapshot has applied everything up to its index, so a
// version wait for a restored class must not block until the next log entry.
func TestRestoreMarksTheSnapshotIndexApplied(t *testing.T) {
	const snapIndex = 42

	source := NewMockStore(t, "applied-source", utils.MustGetFreeTCPPort())
	setupTestSchema(t, source)
	sink := &mocks.SnapshotSink{Buffer: bytes.NewBuffer(nil)}
	snapshot, err := source.store.Snapshot()
	require.NoError(t, err)
	require.NoError(t, snapshot.Persist(sink))

	tests := []struct {
		name         string
		metadataOnly bool
		applied      uint64
		wantApplied  uint64
	}{
		{name: "data node behind the snapshot", applied: 5, wantApplied: snapIndex},
		{name: "metadata-only voter behind the snapshot", metadataOnly: true, applied: 5, wantApplied: snapIndex},
		{name: "node already past the snapshot", applied: 100, wantApplied: 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target := NewMockStore(t, "applied-target", utils.MustGetFreeTCPPort(), func(c *Config) {
				c.MetadataOnlyVoters = tt.metadataOnly
			})
			target.store.init()
			target.parser.On("ParseClass", mock.Anything).Return(nil)
			target.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			target.indexer.On("RestoreClassDir", mock.Anything, mock.Anything).Return(nil)
			target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
			target.indexer.On("AddClass", mock.Anything).Return(nil)

			// raft writes an installed snapshot to the store before it calls Restore.
			snapshotStore, err := raft.NewFileSnapshotStore(t.TempDir(), 3, nil)
			require.NoError(t, err)
			installed, err := snapshotStore.Create(raft.SnapshotVersionMax, snapIndex, 1, raft.Configuration{}, 1, nil)
			require.NoError(t, err)
			_, err = installed.Write(sink.Buffer.Bytes())
			require.NoError(t, err)
			require.NoError(t, installed.Close())
			target.store.snapshotStore = snapshotStore
			target.store.lastAppliedIndex.Store(tt.applied)

			require.NoError(t, target.store.Restore(io.NopCloser(bytes.NewReader(sink.Buffer.Bytes()))))

			require.Equal(t, tt.wantApplied, target.store.lastAppliedIndex.Load())
			require.NoError(t, target.store.WaitForAppliedIndex(t.Context(), time.Millisecond, snapIndex))
		})
	}
}

func TestSnapshotRestore_EndedRestoreAttempts(t *testing.T) {
	const otherAttemptID = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
	tests := []struct {
		name         string
		sourceEnded  []string
		targetEnded  []string
		metadataOnly bool
		wantReleased []string
		wantAdopt    bool
	}{
		{name: "an ended attempt survives the install and is released", sourceEnded: []string{restoreAttemptID}, wantReleased: []string{restoreAttemptID}},
		{name: "a metadata-only voter keeps it without releasing", sourceEnded: []string{restoreAttemptID}, metadataOnly: true},
		{name: "a snapshot without ended attempts clears the target's", targetEnded: []string{restoreAttemptID}, wantAdopt: true},
		{name: "a snapshot replaces the target's", sourceEnded: []string{otherAttemptID}, targetEnded: []string{restoreAttemptID}, wantReleased: []string{otherAttemptID}, wantAdopt: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			apply := func(ms MockStore, index uint64, data []byte) {
				t.Helper()
				resp, ok := ms.store.Apply(&raft.Log{Index: index, Data: data}).(Response)
				require.True(t, ok)
				require.NoError(t, resp.Error)
			}
			done := func(id string) []byte {
				return cmdAsBytes("", cmd.ApplyRequest_TYPE_RESTORE_ATTEMPT_DONE, cmd.RestoreAttemptDoneRequest{AttemptID: id}, nil)
			}
			source := NewMockStore(t, "attempts-source", utils.MustGetFreeTCPPort())
			source.indexer.On("ReleaseRestoreAttempt", mock.Anything).Return(nil)
			for i, id := range tt.sourceEnded {
				apply(source, uint64(i+1), done(id))
			}
			snapshot, err := source.store.Snapshot()
			require.NoError(t, err)
			sink := &mocks.SnapshotSink{Buffer: bytes.NewBuffer(nil)}
			require.NoError(t, snapshot.Persist(sink))

			target := NewMockStore(t, "attempts-target", utils.MustGetFreeTCPPort(), func(c *Config) {
				c.MetadataOnlyVoters = tt.metadataOnly
			})
			target.store.init()
			target.parser.On("ParseClass", mock.Anything).Return(nil)
			target.indexer.On("TriggerSchemaUpdateCallbacks").Return().Maybe()
			target.indexer.On("UpdateShardStatus", mock.Anything).Return(nil).Maybe()
			target.indexer.On("AddClass", mock.Anything).Return(nil).Maybe()
			target.indexer.On("RestoreClassDir", "C1", restoreAttemptID).Return(nil).Maybe()
			var released []string
			target.indexer.On("ReleaseRestoreAttempt", mock.Anything).Return(nil).
				Run(func(args mock.Arguments) { released = append(released, args.String(0)) })
			for i, id := range tt.targetEnded {
				apply(target, uint64(i+1), done(id))
			}
			released = nil

			require.NoError(t, target.store.Restore(io.NopCloser(bytes.NewReader(sink.Buffer.Bytes()))))

			assert.Equal(t, tt.wantReleased, released)
			got, err := target.store.schemaManager.EndedRestoreAttemptsSnapshot()
			require.NoError(t, err)
			var gotIDs []string
			if got != nil {
				require.NoError(t, json.Unmarshal(got, &gotIDs))
			}
			assert.Equal(t, tt.sourceEnded, gotIDs)

			ss := &sharding.State{Physical: map[string]sharding.Physical{"S1": {Name: "S1", BelongsToNodes: []string{"attempts-target"}}}}
			apply(target, 100, cmdAsBytes("C1", cmd.ApplyRequest_TYPE_RESTORE_CLASS,
				cmd.AddClassRequest{Class: &models.Class{Class: "C1"}, State: ss, RestoreAttemptID: restoreAttemptID}, nil))
			if tt.wantAdopt {
				target.indexer.AssertNumberOfCalls(t, "RestoreClassDir", 1)
			} else {
				target.indexer.AssertNotCalled(t, "RestoreClassDir", "C1", restoreAttemptID)
			}
		})
	}
}
