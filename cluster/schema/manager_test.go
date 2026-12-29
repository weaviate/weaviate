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

package schema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	gproto "google.golang.org/protobuf/proto"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
	entSchema "github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/fakes"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func TestResolveAlais(t *testing.T) {
	parser := fakes.NewMockParser()
	parser.On("ParseClass", mock.Anything).Return(nil)
	sm := NewSchemaManager("test-node", nil, parser, prometheus.NewPedanticRegistry(), logrus.New())
	areq := cmd.QueryResolveAliasRequest{
		Alias: "AliasNotExist",
	}

	subCommand, err := json.Marshal(&areq)
	require.NoError(t, err)

	req := &cmd.QueryRequest{
		Type:       cmd.QueryRequest_TYPE_RESOLVE_ALIAS,
		SubCommand: subCommand,
	}
	res, err := sm.ResolveAlias(req)
	// Make sure ResolveAlias api returns ErrAliasNotFound in the error chain
	// This is used to decide the final http status code on the http handlers
	require.ErrorIs(t, err, ErrAliasNotFound)
	require.Nil(t, res)
}

func TestVersionedSchemaReaderShardReplicas(t *testing.T) {
	var (
		ctx = context.Background()
		sc  = NewSchema(t.Name(), nil, prometheus.NewPedanticRegistry())
		vsc = VersionedSchemaReader{
			schema:        sc,
			WaitForUpdate: func(ctx context.Context, version uint64) error { return nil },
		}
	)
	// class not found
	_, _, err := sc.ShardReplicas("C", "S")
	assert.ErrorIs(t, err, ErrClassNotFound)

	// shard not found
	ss := &sharding.State{Physical: make(map[string]sharding.Physical)}

	sc.addClass(&models.Class{Class: "C"}, ss, 1)

	_, err = vsc.ShardReplicas(ctx, "C", "S", 1)
	assert.ErrorIs(t, err, ErrShardNotFound)

	// two replicas found
	nodes := []string{"A", "B"}
	ss.Physical["S"] = sharding.Physical{BelongsToNodes: nodes}
	res, err := vsc.ShardReplicas(ctx, "C", "S", 1)
	assert.Nil(t, err)
	assert.Equal(t, nodes, res)
}

func TestVersionedSchemaReaderClass(t *testing.T) {
	var (
		ctx    = context.Background()
		retErr error
		f      = func(ctx context.Context, version uint64) error { return retErr }
		nodes  = []string{"N1", "N2"}
		s      = NewSchema(t.Name(), &MockShardReader{}, prometheus.NewPedanticRegistry())
		sc     = VersionedSchemaReader{s, f}
	)

	// class not found
	cls, err := sc.ReadOnlyClass(ctx, "C", 1)
	assert.Nil(t, cls)
	assert.Nil(t, err)
	mt, err := sc.MultiTenancy(ctx, "C", 1)
	assert.Equal(t, mt, models.MultiTenancyConfig{})
	assert.Nil(t, err)

	info, err := sc.ClassInfo(ctx, "C", 1)
	assert.Equal(t, ClassInfo{}, info)
	assert.Nil(t, err)

	_, err = sc.ShardReplicas(ctx, "C", "S", 1)
	assert.ErrorIs(t, err, ErrClassNotFound)
	_, err = sc.ShardOwner(ctx, "C", "S", 1)
	assert.ErrorIs(t, err, ErrClassNotFound)
	err = sc.Read(ctx, "C", 1, func(c *models.Class, s *sharding.State) error { return nil })
	assert.ErrorIs(t, err, ErrClassNotFound)

	// Add Simple class
	cls1 := &models.Class{Class: "C"}
	ss1 := &sharding.State{Physical: map[string]sharding.Physical{
		"S1": {Status: "A"},
		"S2": {Status: "A", BelongsToNodes: nodes},
	}}

	assert.Nil(t, sc.schema.addClass(cls1, ss1, 1))
	info, err = sc.ClassInfo(ctx, "C", 1)
	assert.Equal(t, ClassInfo{
		ReplicationFactor: 1,
		ClassVersion:      1,
		ShardVersion:      1, Exists: true, Tenants: len(ss1.Physical),
	}, info)
	assert.Nil(t, err)

	cls, err = sc.ReadOnlyClass(ctx, "C", 1)
	assert.Equal(t, cls, cls1)
	assert.Nil(t, err)
	mt, err = sc.MultiTenancy(ctx, "D", 1)
	assert.Equal(t, models.MultiTenancyConfig{}, mt)
	assert.Nil(t, err)

	// Shards
	_, err = sc.ShardOwner(ctx, "C", "S1", 1)
	assert.ErrorContains(t, err, "node not found")
	_, err = sc.ShardOwner(ctx, "C", "Sx", 1)
	assert.ErrorIs(t, err, ErrShardNotFound)
	shards, _, err := sc.TenantsShards(ctx, 1, "C", "S2")
	assert.Empty(t, shards)
	assert.Nil(t, err)
	shard, err := sc.ShardFromUUID(ctx, "Cx", nil, 1)
	assert.Empty(t, shard)
	assert.Nil(t, err)

	// Add MT Class
	cls2 := &models.Class{Class: "D", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}
	ss2 := &sharding.State{
		PartitioningEnabled: true,
		Physical:            map[string]sharding.Physical{"S1": {Status: "A", BelongsToNodes: nodes}},
	}
	sc.schema.addClass(cls2, ss2, 1)
	cls, err = sc.ReadOnlyClass(ctx, "D", 1)
	assert.Equal(t, cls, cls2, 1)
	assert.Nil(t, err)

	mt, err = sc.MultiTenancy(ctx, "D", 1)
	assert.Equal(t, models.MultiTenancyConfig{Enabled: true}, mt)
	assert.Nil(t, err)

	// ShardOwner
	owner, err := sc.ShardOwner(ctx, "D", "S1", 1)
	assert.Nil(t, err)
	assert.Contains(t, nodes, owner)

	// TenantShard
	shards, _, err = sc.TenantsShards(ctx, 1, "D", "S1")
	assert.Equal(t, shards, map[string]string{"S1": "A"})
	assert.Equal(t, shards["S1"], "A")
	assert.Nil(t, err)

	shards, _, err = sc.TenantsShards(ctx, 1, "D", "Sx")
	assert.Empty(t, shards)
	assert.Nil(t, err)

	reader := func(c *models.Class, s *sharding.State) error { return nil }
	assert.Nil(t, sc.Read(ctx, "C", 1, reader))
	retErr = fmt.Errorf("waiting error")
	assert.ErrorIs(t, sc.Read(ctx, "C", 1, reader), retErr)
	retErr = nil
}

func TestSchemaReaderShardReplicas(t *testing.T) {
	sc := NewSchema(t.Name(), nil, prometheus.NewPedanticRegistry())
	rsc := SchemaReader{sc, VersionedSchemaReader{}}
	// class not found
	_, _, err := sc.ShardReplicas("C", "S")
	assert.ErrorIs(t, err, ErrClassNotFound)

	// shard not found
	ss := &sharding.State{Physical: make(map[string]sharding.Physical)}

	sc.addClass(&models.Class{Class: "C"}, ss, 1)

	_, err = rsc.ShardReplicas("C", "S")
	assert.ErrorIs(t, err, ErrShardNotFound)

	// two replicas found
	nodes := []string{"A", "B"}
	ss.Physical["S"] = sharding.Physical{BelongsToNodes: nodes}
	res, err := rsc.ShardReplicas("C", "S")
	assert.Nil(t, err)
	assert.Equal(t, nodes, res)
}

func TestSchemaReaderClass(t *testing.T) {
	var (
		nodes = []string{"N1", "N2"}
		s     = NewSchema(t.Name(), &MockShardReader{}, prometheus.NewPedanticRegistry())
		sc    = SchemaReader{s, VersionedSchemaReader{}}
	)

	// class not found
	assert.Nil(t, sc.ReadOnlyClass("C"))
	cl := sc.ReadOnlyVersionedClass("C")
	assert.Nil(t, cl.Class)
	assert.Equal(t, sc.ReadOnlySchema(), models.Schema{Classes: make([]*models.Class, 0)})
	assert.Equal(t, sc.MultiTenancy("C"), models.MultiTenancyConfig{})

	_, err := sc.ShardReplicas("C", "S")
	assert.ErrorIs(t, err, ErrClassNotFound)
	_, err = sc.ShardOwner("C", "S")
	assert.ErrorIs(t, err, ErrClassNotFound)
	err = sc.Read("C", true, func(c *models.Class, s *sharding.State) error { return nil })
	assert.ErrorIs(t, err, ErrClassNotFound)

	// Add Single Tenant Class (PartitioningEnabled: false (default))
	cls1 := &models.Class{Class: "C"}
	ss1 := &sharding.State{
		Physical: map[string]sharding.Physical{
			"S1": {Status: "A"},
			"S2": {Status: "A", BelongsToNodes: nodes},
		},
		Virtual: []sharding.Virtual{
			{
				Name:               "V1",
				Upper:              1000,
				OwnsPercentage:     1.0,
				AssignedToPhysical: "S1",
			},
			{
				Name:               "V2",
				Upper:              2000,
				OwnsPercentage:     1.0,
				AssignedToPhysical: "S2",
			},
		},
	}

	sc.schema.addClass(cls1, ss1, 1)
	assert.Equal(t, sc.ReadOnlyClass("C"), cls1)
	versionedClass := sc.ReadOnlyVersionedClass("C")
	assert.Equal(t, versionedClass.Class, cls1)
	assert.Equal(t, sc.MultiTenancy("D"), models.MultiTenancyConfig{})
	assert.Nil(t, sc.Read("C", true, func(c *models.Class, s *sharding.State) error { return nil }))

	// Shards
	_, err = sc.ShardOwner("C", "S1")
	assert.ErrorContains(t, err, "node not found")
	_, err = sc.ShardOwner("C", "Sx")
	assert.ErrorIs(t, err, ErrShardNotFound)
	shard, _ := sc.TenantsShards("C", "S2")
	assert.Empty(t, shard)
	assert.Empty(t, sc.ShardFromUUID("Cx", nil))

	_, err = sc.GetShardsStatus("C", "")
	assert.Nil(t, err)

	// Add Multi Tenant Class (PartitioningEnabled: true)
	cls2 := &models.Class{Class: "D", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}
	ss2 := &sharding.State{
		PartitioningEnabled: true,
		Physical:            map[string]sharding.Physical{"S1": {Status: "A", BelongsToNodes: nodes}},
	}
	sc.schema.addClass(cls2, ss2, 1)
	assert.Equal(t, sc.ReadOnlyClass("D"), cls2)
	versionedClass = sc.ReadOnlyVersionedClass("D")
	assert.Equal(t, versionedClass.Class, cls2)
	assert.Equal(t, sc.MultiTenancy("D"), models.MultiTenancyConfig{Enabled: true})

	assert.ElementsMatch(t, sc.ReadOnlySchema().Classes, []*models.Class{cls1, cls2})

	// ShardOwner
	owner, err := sc.ShardOwner("D", "S1")
	assert.Nil(t, err)
	assert.Contains(t, nodes, owner)

	// TenantShard
	shards, _ := sc.TenantsShards("D", "S1")
	assert.Equal(t, shards["S1"], "A")
	shards, _ = sc.TenantsShards("D", "Sx")
	assert.Empty(t, shards)
}

// TestPropertiesMigration pins that migratePropertiesIfNecessary defaults an unset
// IndexRangeFilters to false at every nesting depth and keeps a set one.
func TestPropertiesMigration(t *testing.T) {
	vTrue, vFalse := true, false
	tests := []struct {
		name string
		set  *bool
		want bool
	}{
		{name: "unset defaults to false", set: nil, want: false},
		{name: "enabled stays enabled", set: &vTrue, want: true},
		{name: "disabled stays disabled", set: &vFalse, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deepest := &models.NestedProperty{IndexRangeFilters: tt.set}
			nested := &models.NestedProperty{
				IndexRangeFilters: tt.set,
				NestedProperties:  []*models.NestedProperty{deepest},
			}
			prop := &models.Property{
				IndexRangeFilters: tt.set,
				NestedProperties:  []*models.NestedProperty{nested},
			}
			migratePropertiesIfNecessary(&models.Class{Class: "C", Properties: []*models.Property{prop}})

			for level, got := range map[string]*bool{
				"property": prop.IndexRangeFilters,
				"nested":   nested.IndexRangeFilters,
				"deepest":  deepest.IndexRangeFilters,
			} {
				require.NotNil(t, got, level)
				require.Equal(t, tt.want, *got, level)
			}
		})
	}
}

// TestReloadKeepsNestedRangeFiltersInSchema pins that a node restart leaves a
// nested property's enabled range index enabled in the schema it serves.
func TestReloadKeepsNestedRangeFiltersInSchema(t *testing.T) {
	parser := fakes.NewMockParser()
	parser.On("ParseClass", mock.Anything).Return(nil)
	sm := NewSchemaManager("node1", &recordingIndexer{}, parser, prometheus.NewPedanticRegistry(), logrus.New())

	vTrue := true
	sub, err := json.Marshal(cmd.AddClassRequest{
		Class: &models.Class{Class: "C", Properties: []*models.Property{{
			Name:     "obj",
			DataType: []string{"object"},
			NestedProperties: []*models.NestedProperty{{
				Name: "n", DataType: []string{"int"}, IndexRangeFilters: &vTrue,
			}},
		}}},
		State: &sharding.State{Physical: map[string]sharding.Physical{
			"shard1": {Name: "shard1", BelongsToNodes: []string{"node1"}},
		}},
	})
	require.NoError(t, err)
	require.NoError(t, sm.AddClass(&cmd.ApplyRequest{
		Type: cmd.ApplyRequest_TYPE_ADD_CLASS, Class: "C", SubCommand: sub,
	}, "node1", true, false))

	sm.ReloadDBFromSchema()

	class, _ := sm.schema.ReadOnlyClass("C")
	require.NotNil(t, class)
	got := class.Properties[0].NestedProperties[0].IndexRangeFilters
	require.NotNil(t, got)
	require.True(t, *got, "reload disabled the nested range index")
}

// TestApplyPartialSchemaErr verifies that apply() respects the partialSchemaErr flag:
// when set, updateStore is called even when updateSchema returns an error, allowing
// ops like UpdateTenants to commit DB changes for the tenants that were successfully
// applied in the schema before the error is returned to the caller.
func TestApplyPartialSchemaErr(t *testing.T) {
	hardErr := fmt.Errorf("hard schema failure")
	storeErr := fmt.Errorf("store failure")

	tests := []struct {
		name            string
		op              applyOp
		wantStoreCalled bool
		wantErr         error
		wantErrAlso     error // optional: combined error must also wrap this sentinel
	}{
		{
			name: "validation fails when op name is empty",
			op: applyOp{
				updateSchema: func() error { return nil },
				updateStore:  func() error { return nil },
			},
			wantStoreCalled: false,
			wantErr:         fmt.Errorf("could not validate raft apply op"),
		},
		{
			name: "schema error without flag skips updateStore",
			op: applyOp{
				op:           cmd.ApplyRequest_TYPE_UPDATE_TENANT.String(),
				updateSchema: func() error { return hardErr },
				updateStore:  func() error { return nil },
			},
			wantStoreCalled: false,
			wantErr:         ErrSchema,
		},
		{
			name: "PartialUpdateError with allowPartialSchemaErr calls updateStore",
			op: applyOp{
				op: cmd.ApplyRequest_TYPE_UPDATE_TENANT.String(),
				updateSchema: func() error {
					return &PartialUpdateError{Errs: []error{ErrShardNotFound}}
				},
				updateStore:           func() error { return nil },
				allowPartialSchemaErr: true,
			},
			wantStoreCalled: true,
			wantErr:         ErrSchema,
		},
		{
			name: "PartialUpdateError without allowPartialSchemaErr skips updateStore",
			op: applyOp{
				op: cmd.ApplyRequest_TYPE_UPDATE_TENANT.String(),
				updateSchema: func() error {
					return &PartialUpdateError{Errs: []error{ErrShardNotFound}}
				},
				updateStore: func() error { return nil },
			},
			wantStoreCalled: false,
			wantErr:         ErrSchema,
		},
		{
			name: "PartialUpdateError with allowPartialSchemaErr and schemaOnly skips updateStore",
			op: applyOp{
				op: cmd.ApplyRequest_TYPE_UPDATE_TENANT.String(),
				updateSchema: func() error {
					return &PartialUpdateError{Errs: []error{ErrShardNotFound}}
				},
				updateStore:           func() error { return nil },
				schemaOnly:            true,
				allowPartialSchemaErr: true,
			},
			wantStoreCalled: false,
			wantErr:         ErrSchema,
		},
		{
			name: "PartialUpdateError with allowPartialSchemaErr and store failure returns both errors",
			op: applyOp{
				op: cmd.ApplyRequest_TYPE_UPDATE_TENANT.String(),
				updateSchema: func() error {
					return &PartialUpdateError{Errs: []error{ErrShardNotFound}}
				},
				updateStore:           func() error { return storeErr },
				allowPartialSchemaErr: true,
			},
			wantStoreCalled: true,
			wantErr:         ErrSchema,
			wantErrAlso:     errDB,
		},
		{
			name: "both succeed returns no error",
			op: applyOp{
				op:           cmd.ApplyRequest_TYPE_UPDATE_TENANT.String(),
				updateSchema: func() error { return nil },
				updateStore:  func() error { return nil },
			},
			wantStoreCalled: true,
			wantErr:         nil,
		},
		{
			name: "store failure returns errDB",
			op: applyOp{
				op:           cmd.ApplyRequest_TYPE_UPDATE_TENANT.String(),
				updateSchema: func() error { return nil },
				updateStore:  func() error { return storeErr },
			},
			wantStoreCalled: true,
			wantErr:         errDB,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			storeCalled := false
			origStore := tc.op.updateStore
			tc.op.updateStore = func() error {
				storeCalled = true
				return origStore()
			}

			sm := &SchemaManager{}
			err := sm.apply(tc.op)

			assert.Equal(t, tc.wantStoreCalled, storeCalled, "updateStore called mismatch")
			if tc.wantErr == nil {
				assert.NoError(t, err)
			} else {
				if errors.Is(tc.wantErr, ErrSchema) || errors.Is(tc.wantErr, errDB) {
					assert.ErrorIs(t, err, tc.wantErr)
				} else {
					assert.ErrorContains(t, err, tc.wantErr.Error())
				}
				if tc.wantErrAlso != nil {
					assert.ErrorIs(t, err, tc.wantErrAlso)
				}
			}
		})
	}
}

type MockShardReader struct {
	lst models.ShardStatusList
	err error
}

func (m *MockShardReader) GetShardsStatus(class, tenant string) (models.ShardStatusList, error) {
	return m.lst, m.err
}

// fakeReplicationFSM stands in for the real FSM here because importing
// cluster/replication would cycle through cluster/schema. Unused interface
// methods panic so an unexpected call surfaces immediately.
type fakeReplicationFSM struct {
	setUnCancellableCalls    []uint64
	setUnCancellableReturnFn func(id uint64) error
}

func (f *fakeReplicationFSM) SetUnCancellable(id uint64) error {
	f.setUnCancellableCalls = append(f.setUnCancellableCalls, id)
	if f.setUnCancellableReturnFn != nil {
		return f.setUnCancellableReturnFn(id)
	}
	return nil
}

func (f *fakeReplicationFSM) HasActiveReplicationForShard(string, string) bool {
	panic("unexpected HasActiveReplicationForShard call")
}

func (f *fakeReplicationFSM) HasActiveReplicationForCollection(string) bool {
	panic("unexpected HasActiveReplicationForCollection call")
}

func (f *fakeReplicationFSM) DeleteReplicationsByCollection(string) error {
	panic("unexpected DeleteReplicationsByCollection call")
}

func (f *fakeReplicationFSM) DeleteReplicationsByTenants(string, []string) error {
	panic("unexpected DeleteReplicationsByTenants call")
}

// TestSchemaManager_ReplicationAddReplicaToShard_AtomicallySetsUnCancellable
// firewalls the success-path co-occurrence invariant that the deleted
// conflicts acceptance tests depended on: a successful apply both flips
// UnCancellable on the FSM AND adds the replica to the schema, with
// SetUnCancellable running first so its failure short-circuits the schema add.
func TestSchemaManager_ReplicationAddReplicaToShard_AtomicallySetsUnCancellable(t *testing.T) {
	const (
		className  = "TestClass"
		shardName  = "shard1"
		sourceNode = "node1"
		targetNode = "node-target"
		opID       = uint64(42)
		schemaVer  = uint64(1)
		applyVer   = uint64(2)
	)

	buildManager := func(t *testing.T, fsm *fakeReplicationFSM) *SchemaManager {
		t.Helper()
		parser := fakes.NewMockParser()
		parser.On("ParseClass", mock.Anything).Return(nil)
		indexer := fakes.NewMockSchemaExecutor()
		indexer.On("ReconcileAsyncReplicationForShard", mock.Anything, mock.Anything).Return(nil).Maybe()
		sm := NewSchemaManager("local-node", indexer, parser, prometheus.NewPedanticRegistry(), logrus.New())
		sm.SetReplicationFSM(fsm)

		ss := &sharding.State{Physical: map[string]sharding.Physical{
			shardName: {Name: shardName, BelongsToNodes: []string{sourceNode}},
		}}
		require.NoError(t, sm.schema.addClass(&models.Class{Class: className}, ss, schemaVer))
		return sm
	}

	buildCmd := func(t *testing.T) *cmd.ApplyRequest {
		t.Helper()
		sub, err := json.Marshal(&cmd.ReplicationAddReplicaToShard{
			OpId: opID, Class: className, Shard: shardName,
			TargetNode: targetNode, SchemaVersion: schemaVer,
		})
		require.NoError(t, err)
		return &cmd.ApplyRequest{
			Type:       cmd.ApplyRequest_TYPE_REPLICATION_REPLICATE_ADD_REPLICA_TO_SHARD,
			Class:      className,
			Version:    applyVer,
			SubCommand: sub,
		}
	}

	t.Run("success path co-occurs UnCancellable flip and replica add", func(t *testing.T) {
		fsm := &fakeReplicationFSM{}
		sm := buildManager(t, fsm)

		require.NoError(t, sm.ReplicationAddReplicaToShard(buildCmd(t), false))

		require.Equal(t, []uint64{opID}, fsm.setUnCancellableCalls,
			"SetUnCancellable must be called exactly once with the op id")

		// Replica in the sharding state confirms addReplicaToShard committed.
		require.NoError(t, sm.schema.Read(className, false, func(_ *models.Class, ss *sharding.State) error {
			require.Contains(t, ss.Physical[shardName].BelongsToNodes, targetNode,
				"target node must be present in the shard's BelongsToNodes")
			return nil
		}))
	})

	t.Run("SetUnCancellable failure short-circuits addReplicaToShard", func(t *testing.T) {
		// Failure injection proves SetUnCancellable runs first — otherwise
		// the schema would already have mutated by the time we observe error.
		injectedErr := errors.New("synthetic SetUnCancellable failure")
		fsm := &fakeReplicationFSM{
			setUnCancellableReturnFn: func(uint64) error { return injectedErr },
		}
		sm := buildManager(t, fsm)

		err := sm.ReplicationAddReplicaToShard(buildCmd(t), false)
		require.Error(t, err)
		require.ErrorIs(t, err, ErrSchema)
		require.ErrorContains(t, err, injectedErr.Error())

		// Schema untouched ⇒ addReplicaToShard never ran.
		require.NoError(t, sm.schema.Read(className, false, func(_ *models.Class, ss *sharding.State) error {
			require.NotContains(t, ss.Physical[shardName].BelongsToNodes, targetNode,
				"target node must NOT be added when SetUnCancellable fails first")
			return nil
		}))
	})
}

// The two replica-add command types reach different indexer entry points on the
// node gaining the replica: only a movement's target shard is exempt from the
// namespace checks that keep a suspended namespace's shards closed. The plain
// type carries no op id and registers no replication op, so it must not take
// that exemption.
func TestSchemaManagerReplicaAddRoutesByCommandType(t *testing.T) {
	const (
		className = "TestClass"
		shardName = "shard1"
		nodeID    = "local-node"
		schemaVer = uint64(1)
		applyVer  = uint64(2)
	)

	tests := []struct {
		name        string
		cmdType     cmd.ApplyRequest_Type
		subCommand  any
		apply       func(*SchemaManager, *cmd.ApplyRequest) error
		wantIndexer string
	}{
		{
			name:       "a plain replica add",
			cmdType:    cmd.ApplyRequest_TYPE_ADD_REPLICA_TO_SHARD,
			subCommand: &cmd.AddReplicaToShard{Class: className, Shard: shardName, TargetNode: nodeID},
			apply: func(sm *SchemaManager, req *cmd.ApplyRequest) error {
				return sm.AddReplicaToShard(req, false)
			},
			wantIndexer: "AddReplicaToShard",
		},
		{
			name:    "a replica movement",
			cmdType: cmd.ApplyRequest_TYPE_REPLICATION_REPLICATE_ADD_REPLICA_TO_SHARD,
			subCommand: &cmd.ReplicationAddReplicaToShard{
				OpId: 42, Class: className, Shard: shardName,
				TargetNode: nodeID, SchemaVersion: schemaVer,
			},
			apply: func(sm *SchemaManager, req *cmd.ApplyRequest) error {
				return sm.ReplicationAddReplicaToShard(req, false)
			},
			wantIndexer: "AddReplicaToShardForMovement",
		},
	}

	for _, tc := range tests {
		// The indexer panics on any call it has no expectation for, so reaching
		// the other entry point fails the row rather than passing it silently.
		t.Run(tc.name+" reaches "+tc.wantIndexer, func(t *testing.T) {
			parser := fakes.NewMockParser()
			parser.On("ParseClass", mock.Anything).Return(nil)
			indexer := fakes.NewMockSchemaExecutor()
			indexer.On(tc.wantIndexer, className, shardName, nodeID).Return(nil)
			indexer.On("ReconcileAsyncReplicationForShard", className, shardName).Return(nil)

			sm := NewSchemaManager(nodeID, indexer, parser, prometheus.NewPedanticRegistry(), logrus.New())
			sm.SetReplicationFSM(&fakeReplicationFSM{})

			ss := &sharding.State{Physical: map[string]sharding.Physical{
				shardName: {Name: shardName, BelongsToNodes: []string{"other-node"}},
			}}
			require.NoError(t, sm.schema.addClass(&models.Class{Class: className}, ss, schemaVer))

			sub, err := json.Marshal(tc.subCommand)
			require.NoError(t, err)

			require.NoError(t, tc.apply(sm, &cmd.ApplyRequest{
				Type: tc.cmdType, Class: className, Version: applyVer, SubCommand: sub,
			}))
			indexer.AssertExpectations(t)
		})
	}
}

// recordingMutationGuard captures every CheckPropertyUpdate call and
// optionally rejects with a configured error. Used to pin the
// SchemaManager.UpdateProperty guard call site (https://github.com/weaviate/0-weaviate-issues/issues/218).
type recordingMutationGuard struct {
	called      int
	lastClass   string
	lastProp    string
	lastRemoved []string
	lastShards  []string
	rejectWith  error

	proposeCalled     int
	rejectProposeWith error

	migrationCalls      int
	lastRun             cmd.MigrationRun
	rejectMigrationWith error
}

func (g *recordingMutationGuard) CheckMigrationPropertyUpdate(class, prop string, run cmd.MigrationRun) error {
	g.migrationCalls++
	g.lastRun = run
	return g.rejectMigrationWith
}

func (g *recordingMutationGuard) CheckPropertyUpdate(class, prop string) error {
	g.called++
	g.lastClass = class
	g.lastProp = prop
	return g.rejectWith
}

func (g *recordingMutationGuard) CheckClassMutation(class string) error {
	g.called++
	g.lastClass = class
	return g.rejectWith
}

func (g *recordingMutationGuard) CheckTenantMutation(class string, tenants []string) error {
	g.called++
	g.lastClass = class
	return g.rejectWith
}

func (g *recordingMutationGuard) CheckVectorConfigRemoval(class string, removedVectors, shards []string) error {
	g.called++
	g.lastClass = class
	g.lastRemoved = removedVectors
	g.lastShards = shards
	return g.rejectWith
}

func (g *recordingMutationGuard) CheckVectorConfigRemovalAtPropose(class string, removedVectors, shards []string) error {
	g.proposeCalled++
	g.lastClass = class
	g.lastRemoved = removedVectors
	g.lastShards = shards
	return g.rejectProposeWith
}

// TestSchemaManager_UpdateProperty_MutationGuard pins the cross-FSM
// MutationGuard wiring on the UpdateProperty apply path
// (https://github.com/weaviate/0-weaviate-issues/issues/218). The guard:
//
//   - MUST be consulted before the schema apply on any external
//     UpdateProperty.
//   - MUST be bypassed when FromInFlightMigration is true on the
//     request; CheckMigrationPropertyUpdate gates that write instead.
//   - MUST short-circuit before the guard on malformed requests, so a
//     bad payload doesn't waste a detector dispatch.
//
// We construct a SchemaManager only enough to exercise the guard
// branch; the downstream apply intentionally errors because no class
// is registered. The point of the test is to pin the guard
// pre-condition, not the apply itself.
func TestSchemaManager_UpdateProperty_MutationGuard(t *testing.T) {
	mkRequest := func(class, prop string, fromMigration bool, fields ...string) *cmd.ApplyRequest {
		req := cmd.UpdatePropertyRequest{
			Property:              &models.Property{Name: prop},
			FieldsToUpdate:        fields,
			FromInFlightMigration: fromMigration,
		}
		if fromMigration {
			req.MigrationRun = &cmd.MigrationRun{Namespace: "reindex", ID: "T", Version: 1}
		}
		sub, err := json.Marshal(&req)
		require.NoError(t, err)
		return &cmd.ApplyRequest{
			Type:       cmd.ApplyRequest_TYPE_UPDATE_PROPERTY,
			Class:      class,
			SubCommand: sub,
		}
	}

	newSM := func(guard MutationGuard) *SchemaManager {
		parser := fakes.NewMockParser()
		parser.On("ParseClass", mock.Anything).Return(nil)
		sm := NewSchemaManager("test-node", nil, parser, prometheus.NewPedanticRegistry(), logrus.New())
		if guard != nil {
			sm.SetMutationGuard(guard)
		}
		return sm
	}

	t.Run("guard rejects external UpdateProperty before apply", func(t *testing.T) {
		guard := &recordingMutationGuard{
			rejectWith: fmt.Errorf("reindex task X in flight on C.name"),
		}
		sm := newSM(guard)
		// schemaOnly=true skips the store (db) apply step, so the test
		// doesn't need a real Indexer. We still expect an error from
		// the guard.
		err := sm.UpdateProperty(mkRequest("C", "name", false), true, false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "reindex task X in flight",
			"guard rejection must propagate to the caller")
		require.Equal(t, 1, guard.called,
			"guard MUST be consulted exactly once for an external request")
		require.Equal(t, "C", guard.lastClass)
		require.Equal(t, "name", guard.lastProp)
	})

	t.Run("a migration write is gated only by its run completing", func(t *testing.T) {
		guard := &recordingMutationGuard{}
		_ = newSM(guard).UpdateProperty(mkRequest("C", "name", true), true, false)
		require.Equal(t, 0, guard.called, "the property guard MUST NOT be consulted for a migration write")
		require.Equal(t, 1, guard.migrationCalls)
		require.Equal(t, cmd.MigrationRun{Namespace: "reindex", ID: "T", Version: 1}, guard.lastRun)

		// A peer's flip arriving after its run was marked FAILED or CANCELLED.
		late := errors.New("no reindex run is completing")
		guard = &recordingMutationGuard{rejectMigrationWith: late}
		err := newSM(guard).UpdateProperty(mkRequest("C", "name", true), true, false)
		require.ErrorIs(t, err, late)
		require.ErrorIs(t, err, ErrBadRequest)
	})

	t.Run("a migration write naming no run consults no guard", func(t *testing.T) {
		guard := &recordingMutationGuard{}
		req := mkRequest("C", "name", false)
		req.SubCommand, _ = json.Marshal(&cmd.UpdatePropertyRequest{Property: &models.Property{Name: "name"}, FromInFlightMigration: true})
		_ = newSM(guard).UpdateProperty(req, true, false)
		require.Zero(t, guard.called+guard.migrationCalls)
	})

	t.Run("no guard registered → no extra rejection", func(t *testing.T) {
		sm := newSM(nil) // no mutationGuard set
		err := sm.UpdateProperty(mkRequest("C", "name", false), true, false)
		// Downstream apply still fails (no class), but the error must
		// not be a guard rejection. We assert that no MutationGuard
		// rejection text shape appears.
		require.Error(t, err)
		require.NotContains(t, err.Error(), "in flight on",
			"with no guard registered, the in-flight error template must not appear")
	})

	t.Run("bad request body short-circuits before the guard", func(t *testing.T) {
		guard := &recordingMutationGuard{rejectWith: fmt.Errorf("should not be reached")}
		sm := newSM(guard)
		bad := &cmd.ApplyRequest{
			Type:       cmd.ApplyRequest_TYPE_UPDATE_PROPERTY,
			Class:      "C",
			SubCommand: []byte("not-json"),
		}
		err := sm.UpdateProperty(bad, true, false)
		require.Error(t, err)
		require.ErrorIs(t, err, ErrBadRequest)
		require.Equal(t, 0, guard.called,
			"unparseable request must not reach the guard")
	})

	t.Run("empty Property short-circuits before the guard", func(t *testing.T) {
		guard := &recordingMutationGuard{rejectWith: fmt.Errorf("should not be reached")}
		sm := newSM(guard)
		req := cmd.UpdatePropertyRequest{Property: nil}
		sub, _ := json.Marshal(&req)
		bad := &cmd.ApplyRequest{
			Type:       cmd.ApplyRequest_TYPE_UPDATE_PROPERTY,
			Class:      "C",
			SubCommand: sub,
		}
		err := sm.UpdateProperty(bad, true, false)
		require.Error(t, err)
		require.ErrorIs(t, err, ErrBadRequest)
		require.Equal(t, 0, guard.called,
			"empty property must not reach the guard")
	})
}

// TestSchemaManager_DeleteClass_MutationGuard pins the class-wide
// guard wiring on the DeleteClass apply path
// (https://github.com/weaviate/0-weaviate-issues/issues/218 / https://github.com/weaviate/0-weaviate-issues/issues/219). DeleteClass mid-reindex destroys
// every property's bucket state at once; the guard rejection must
// fire BEFORE any class-deletion side effect.
func TestSchemaManager_DeleteClass_MutationGuard(t *testing.T) {
	mkRequest := func(class string) *cmd.ApplyRequest {
		return &cmd.ApplyRequest{
			Type:  cmd.ApplyRequest_TYPE_DELETE_CLASS,
			Class: class,
		}
	}

	newSM := func(guard MutationGuard) *SchemaManager {
		parser := fakes.NewMockParser()
		parser.On("ParseClass", mock.Anything).Return(nil)
		sm := NewSchemaManager("test-node", nil, parser, prometheus.NewPedanticRegistry(), logrus.New())
		if guard != nil {
			sm.SetMutationGuard(guard)
		}
		return sm
	}

	t.Run("guard rejects DeleteClass before apply", func(t *testing.T) {
		guard := &recordingMutationGuard{
			rejectWith: fmt.Errorf("reindex task on class C is in flight"),
		}
		sm := newSM(guard)
		err := sm.DeleteClass(mkRequest("C"), true, false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "reindex task on class C is in flight")
		require.Equal(t, 1, guard.called)
		require.Equal(t, "C", guard.lastClass)
	})

	t.Run("no guard registered → DeleteClass proceeds", func(t *testing.T) {
		sm := newSM(nil)
		// DeleteClass with schemaOnly=true short-circuits the db side; the
		// schema side will just delete a non-existent class, which is a no-op.
		err := sm.DeleteClass(mkRequest("C"), true, false)
		require.NoError(t, err,
			"with no guard registered and schemaOnly=true, DeleteClass on a non-existent class is a no-op")
	})
}

// fakeCascadeDeleter records the target-scoped purge calls the schema FSM
// issues on drop-vector marker introduction.
type fakeCascadeDeleter struct {
	collectionCalls []string
	forgotten       []string
	activeMatch     bool
	purgeErr        error // non-sentinel purge failure
	targetCalls     []struct {
		collection string
		targets    []string
	}
}

func (f *fakeCascadeDeleter) DeleteTasksForCollection(collection string) []distributedtask.TaskDescriptor {
	f.collectionCalls = append(f.collectionCalls, collection)
	return nil
}

func (f *fakeCascadeDeleter) ForgetGroupsForCollection(collection string, groups []string) {
	f.forgotten = append(f.forgotten, collection+":"+strings.Join(groups, ","))
}

func (f *fakeCascadeDeleter) PurgeTasksForCollectionTargetVectors(collection string, targets []string) ([]distributedtask.TaskDescriptor, error) {
	if f.activeMatch {
		return nil, distributedtask.ErrTaskStillActiveForTargetVectors
	}
	if f.purgeErr != nil {
		return nil, f.purgeErr
	}
	f.targetCalls = append(f.targetCalls, struct {
		collection string
		targets    []string
	}{collection, targets})
	return []distributedtask.TaskDescriptor{{ID: "purged", Version: 1}}, nil
}

// TestSchemaManager_UpdateClass_MarkerIntroductionPurgesRecords pins the stale
// record purge: introducing a drop marker deletes the previous drop's task
// records for that (collection, target) in the SAME apply — a re-created then
// re-dropped name must start with a clean slate, or coverage inheritance and
// removal vouching could adopt the closed drop's records.
func TestSchemaManager_UpdateClass_MarkerIntroductionPurgesRecords(t *testing.T) {
	const none = "none"
	hnsw := models.VectorConfig{VectorIndexType: "hnsw"}

	mkRequest := func(updated *models.Class) *cmd.ApplyRequest {
		sub, err := json.Marshal(&cmd.UpdateClassRequest{Class: updated, State: nil})
		require.NoError(t, err)
		return &cmd.ApplyRequest{
			Type:       cmd.ApplyRequest_TYPE_UPDATE_CLASS,
			Class:      "C",
			Version:    2,
			SubCommand: sub,
		}
	}
	newSM := func(deleter *fakeCascadeDeleter, initial, parsed *models.Class) *SchemaManager {
		parser := fakes.NewMockParser()
		parser.On("ParseClassUpdate", mock.Anything, mock.Anything).Return(parsed, nil)
		sm := NewSchemaManager("test-node", nil, parser, prometheus.NewPedanticRegistry(), logrus.New())
		sm.SetDistributedTaskManager(deleter)
		require.NoError(t, sm.schema.addClass(initial,
			&sharding.State{Physical: map[string]sharding.Physical{}}, 1))
		return sm
	}

	t.Run("live to none purges the target's records", func(t *testing.T) {
		deleter := &fakeCascadeDeleter{}
		initial := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"vec1": hnsw}}
		parsed := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"vec1": {VectorIndexType: none}}}
		sm := newSM(deleter, initial, parsed)

		require.NoError(t, sm.UpdateClass(mkRequest(parsed), "test-node", true, false))
		require.Len(t, deleter.targetCalls, 1)
		require.Equal(t, "C", deleter.targetCalls[0].collection)
		require.Equal(t, []string{"vec1"}, deleter.targetCalls[0].targets)
	})

	t.Run("introduction is rejected while a matching task is still active", func(t *testing.T) {
		// The SWAPPING race: the previous drop's task finalized (marker gone)
		// but has not flipped FINISHED yet. Purging skips active tasks and
		// never re-runs, so letting the marker in would leave a stale
		// inheritance seed — the birth must be refused. Normally a ms-scale
		// retry window; a node that died holding its post-completion ack
		// keeps the task SWAPPING (and the refusal standing) until
		// DeleteClass.
		deleter := &fakeCascadeDeleter{activeMatch: true}
		initial := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"vec1": hnsw}}
		parsed := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"vec1": {VectorIndexType: none}}}
		sm := newSM(deleter, initial, parsed)

		err := sm.UpdateClass(mkRequest(parsed), "test-node", true, false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "still completing")
		require.ErrorIs(t, err, ErrBadRequest, "the refusal is retryable and must reach clients as a 4xx")
		require.Empty(t, deleter.targetCalls, "no purge may run when the introduction is refused")
		// The update closure edits the live metaClass with no rollback, so
		// every reject path must fire before any mutation: the refusal must
		// leave the marker un-introduced.
		got, _ := sm.schema.ReadOnlyClass("C")
		require.NotNil(t, got)
		require.Equal(t, hnsw, got.VectorConfig["vec1"], "a refused introduction must not mutate the schema")
	})

	t.Run("a non-refusal purge failure is internal, not a retryable 400", func(t *testing.T) {
		deleter := &fakeCascadeDeleter{purgeErr: fmt.Errorf("extractor registry corrupted")}
		initial := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"vec1": hnsw}}
		parsed := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"vec1": {VectorIndexType: none}}}
		sm := newSM(deleter, initial, parsed)

		err := sm.UpdateClass(mkRequest(parsed), "test-node", true, false)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrBadRequest,
			"only ErrTaskStillActiveForTargetVectors is the client's fault; anything else must not be classified retryable-4xx")
	})

	t.Run("an already-dropped entry does not re-purge", func(t *testing.T) {
		deleter := &fakeCascadeDeleter{}
		cfg := map[string]models.VectorConfig{"vec1": {VectorIndexType: none}, "keep": hnsw}
		initial := &models.Class{Class: "C", VectorConfig: cfg}
		parsed := &models.Class{Class: "C", VectorConfig: cfg}
		sm := newSM(deleter, initial, parsed)

		require.NoError(t, sm.UpdateClass(mkRequest(parsed), "test-node", true, false))
		require.Empty(t, deleter.targetCalls,
			"retriggers and unrelated updates must not purge the ACTIVE drop's records")
	})

	t.Run("the vector-less flip stores nothing synthetic", func(t *testing.T) {
		// UpdateClassInternal clears the legacy fields the defaults filled
		// into the body before proposing, so the apply stores the genuinely
		// empty shape; Vectorizer/VectorIndexType are never copied from
		// updates in any case.
		deleter := &fakeCascadeDeleter{}
		initial := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"vec1": {VectorIndexType: none}}}
		parsed := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{}}
		sm := newSM(deleter, initial, parsed)

		require.NoError(t, sm.UpdateClass(mkRequest(parsed), "test-node", true, false))
		got, _ := sm.schema.ReadOnlyClass("C")
		require.NotNil(t, got)
		require.Empty(t, got.VectorConfig)
		require.Empty(t, got.Vectorizer)
		require.Empty(t, got.VectorIndexType)
		require.Nil(t, got.VectorIndexConfig)

		// Steady state: a later (cleared) update keeps the shape.
		require.NoError(t, sm.UpdateClass(mkRequest(parsed), "test-node", true, false))
		got, _ = sm.schema.ReadOnlyClass("C")
		require.Nil(t, got.VectorIndexConfig)
		require.Empty(t, got.Vectorizer)
	})

	t.Run("db-side apply failure cannot strand the purge: marker still stands", func(t *testing.T) {
		// The purge is irreversible and commits inside the same updateSchema
		// closure as the marker assignment; db.UpdateClass runs AFTER both
		// and its failure is node-local. The invariant that keeps the purge
		// sound is "purge committed ⇒ marker committed": the drop then
		// proceeds from the schema marker via reconciliation regardless of
		// the store-side error, so the purged records are never missed.
		deleter := &fakeCascadeDeleter{}
		initial := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"vec1": hnsw}}
		parsed := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"vec1": {VectorIndexType: none}}}
		sm := newSM(deleter, initial, parsed)
		indexer := fakes.NewMockSchemaExecutor()
		indexer.On("UpdateClass", mock.Anything).Return(fmt.Errorf("disk full"))
		sm.db = indexer

		err := sm.UpdateClass(mkRequest(parsed), "test-node", false, false)
		require.Error(t, err, "the store-side failure must surface to the proposer")
		require.Len(t, deleter.targetCalls, 1, "purge committed with the schema update")
		got, _ := sm.schema.ReadOnlyClass("C")
		require.NotNil(t, got)
		require.Equal(t, none, got.VectorConfig["vec1"].VectorIndexType,
			"the marker must stand whenever the purge ran — purge-without-marker is the unsound state")
	})

	t.Run("a rejected apply must not purge (gate runs first)", func(t *testing.T) {
		// One PUT that both introduces a marker on vecA and illegally removes
		// the dropped vecB: the removal gate rejects the apply, and vecA's
		// records must still exist — a purge before the reject would erase
		// them from an update that never applied, with nothing to roll back.
		deleter := &fakeCascadeDeleter{}
		initial := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{
			"vecA": hnsw, "vecB": {VectorIndexType: none},
		}}
		parsed := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{
			"vecA": {VectorIndexType: none},
		}}
		sm := newSM(deleter, initial, parsed)
		guard := &recordingMutationGuard{rejectWith: fmt.Errorf("vecB cleanup not complete")}
		sm.SetMutationGuard(guard)

		err := sm.UpdateClass(mkRequest(parsed), "test-node", true, false)
		require.Error(t, err)
		require.Equal(t, []string{"vecB"}, guard.lastRemoved)
		require.Empty(t, deleter.targetCalls, "no purge may run on a rejected apply")
	})
}

// TestSchemaManager_PreApplyFilter_VectorConfigRemovalGate pins the leader-side
// check: a class update that removes a dropped VectorConfig entry asks the
// propose-time gate before it is appended, and the apply never asks it.
func TestSchemaManager_PreApplyFilter_VectorConfigRemovalGate(t *testing.T) {
	none := models.VectorConfig{VectorIndexType: "none"}
	hnsw := models.VectorConfig{VectorIndexType: "hnsw"}
	withVectors := func(names ...string) *models.Class {
		class := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{}}
		for _, name := range names {
			class.VectorConfig[name] = hnsw
		}
		return class
	}

	tests := []struct {
		name        string
		class       string
		updated     *models.Class
		fields      []string
		subCommand  []byte
		reject      error
		wantCalled  int
		wantRemoved []string
		wantErr     bool
	}{
		{
			name:        "removing a dropped entry asks the gate",
			class:       "C",
			updated:     withVectors("keep"),
			wantCalled:  1,
			wantRemoved: []string{"vec1"},
		},
		{
			name:        "the gate's refusal stops the propose",
			class:       "C",
			updated:     withVectors("keep"),
			reject:      fmt.Errorf("not drained"),
			wantCalled:  1,
			wantRemoved: []string{"vec1"},
			wantErr:     true,
		},
		{
			name:  "keeping the dropped entry does not ask the gate",
			class: "C",
			updated: &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{
				"keep": hnsw, "vec1": none,
			}},
			reject: fmt.Errorf("should not be reached"),
		},
		{
			name:    "unknown class is left for the apply to reject",
			class:   "Other",
			updated: withVectors("keep"),
			reject:  fmt.Errorf("should not be reached"),
		},
		{
			name:       "unreadable update is left for the apply to reject",
			class:      "C",
			subCommand: []byte("not json"),
			reject:     fmt.Errorf("should not be reached"),
		},
		{
			name:  "a stale masked write does not own the dropped entry it lacks",
			class: "C",
			updated: &models.Class{
				Class: "C", VectorConfig: map[string]models.VectorConfig{"keep": hnsw},
				InvertedIndexConfig: &models.InvertedIndexConfig{UsingBlockMaxWAND: true},
			},
			fields: []string{cmd.ClassFieldUsingBlockMaxWAND},
			reject: fmt.Errorf("should not be reached"),
		},
		{
			name:    "a masked write naming an unknown field is left for the apply to reject",
			class:   "C",
			updated: withVectors("keep"),
			fields:  []string{"description"},
			reject:  fmt.Errorf("should not be reached"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parser := fakes.NewMockParser()
			parser.On("ParseClassUpdate", mock.Anything, mock.Anything).Return(tt.updated, nil)
			sm := NewSchemaManager("test-node", nil, parser, prometheus.NewPedanticRegistry(), logrus.New())
			guard := &recordingMutationGuard{rejectProposeWith: tt.reject}
			sm.SetMutationGuard(guard)
			initial := &models.Class{
				Class: "C", VectorConfig: map[string]models.VectorConfig{"keep": hnsw, "vec1": none},
				InvertedIndexConfig: &models.InvertedIndexConfig{},
			}
			require.NoError(t, sm.schema.addClass(initial, &sharding.State{Physical: map[string]sharding.Physical{
				"shardB": {Name: "shardB"}, "shardA": {Name: "shardA"},
			}}, 1))

			sub := tt.subCommand
			if sub == nil {
				var err error
				sub, err = json.Marshal(&cmd.UpdateClassRequest{Class: tt.updated, FieldsToUpdate: tt.fields})
				require.NoError(t, err)
			}
			req := &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_UPDATE_CLASS, Class: tt.class, Version: 2, SubCommand: sub}

			err := sm.PreApplyFilter(req)
			if tt.wantErr {
				require.ErrorIs(t, err, ErrBadRequest)
				require.ErrorIs(t, err, tt.reject)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.wantCalled, guard.proposeCalled)
			if tt.wantCalled > 0 {
				require.Equal(t, tt.wantRemoved, guard.lastRemoved)
				require.Equal(t, []string{"shardA", "shardB"}, guard.lastShards)
			}
			require.Zero(t, guard.called, "the propose must not ask the apply-time gate")

			if tt.class == "C" && tt.subCommand == nil && !tt.wantErr && tt.fields == nil {
				proposeCalls := guard.proposeCalled
				require.NoError(t, sm.UpdateClass(req, "test-node", true, false))
				require.Equal(t, proposeCalls, guard.proposeCalled, "the apply must not ask the propose-time gate")
			}
		})
	}
}

// TestSchemaManager_UpdateClass_VectorConfigRemovalGate pins the gate wiring
// on the UpdateClass apply path: when an update removes a dropped ("none")
// VectorConfig entry, the MutationGuard MUST be consulted with the removed names
// and its rejection MUST propagate; an update that removes no dropped entry must
// not consult the gate.
func TestSchemaManager_UpdateClass_VectorConfigRemovalGate(t *testing.T) {
	none := models.VectorConfig{VectorIndexType: "none"}
	hnsw := models.VectorConfig{VectorIndexType: "hnsw"}

	mkRequest := func(updated *models.Class) *cmd.ApplyRequest {
		sub, err := json.Marshal(&cmd.UpdateClassRequest{Class: updated, State: nil})
		require.NoError(t, err)
		return &cmd.ApplyRequest{
			Type:       cmd.ApplyRequest_TYPE_UPDATE_CLASS,
			Class:      "C",
			Version:    2,
			SubCommand: sub,
		}
	}

	// newSM registers class C with a live "keep" and a dropped "vec1", and mocks
	// ParseClassUpdate to return parsed (the post-update class the gate diffs against).
	newSM := func(guard MutationGuard, parsed *models.Class) *SchemaManager {
		parser := fakes.NewMockParser()
		parser.On("ParseClassUpdate", mock.Anything, mock.Anything).Return(parsed, nil)
		sm := NewSchemaManager("test-node", nil, parser, prometheus.NewPedanticRegistry(), logrus.New())
		if guard != nil {
			sm.SetMutationGuard(guard)
		}
		initial := &models.Class{
			Class:        "C",
			VectorConfig: map[string]models.VectorConfig{"keep": hnsw, "vec1": none},
		}
		ss := &sharding.State{Physical: map[string]sharding.Physical{
			"shardB": {Name: "shardB"}, "shardA": {Name: "shardA"}, "shardC": {Name: "shardC"},
		}}
		require.NoError(t, sm.schema.addClass(initial, ss, 1))
		return sm
	}

	t.Run("removing a dropped entry consults the gate and propagates rejection", func(t *testing.T) {
		parsed := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"keep": hnsw}}
		guard := &recordingMutationGuard{rejectWith: fmt.Errorf("cleanup task not FINISHED")}
		sm := newSM(guard, parsed)

		err := sm.UpdateClass(mkRequest(parsed), "test-node", true, false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "cleanup task not FINISHED")
		require.Equal(t, 1, guard.called, "gate must be consulted once")
		require.Equal(t, []string{"vec1"}, guard.lastRemoved)
		require.Equal(t, []string{"shardA", "shardB", "shardC"}, guard.lastShards,
			"gate must receive the FSM's shard set, sorted")
	})

	t.Run("removing a dropped entry succeeds when the gate allows", func(t *testing.T) {
		parsed := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"keep": hnsw}}
		guard := &recordingMutationGuard{} // allows
		sm := newSM(guard, parsed)

		err := sm.UpdateClass(mkRequest(parsed), "test-node", true, false)
		require.NoError(t, err)
		require.Equal(t, 1, guard.called)
		require.Equal(t, []string{"vec1"}, guard.lastRemoved)
		require.Equal(t, []string{"shardA", "shardB", "shardC"}, guard.lastShards)
	})

	t.Run("empty shard set is passed as an empty slice", func(t *testing.T) {
		parsed := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"keep": hnsw}}
		guard := &recordingMutationGuard{}
		parser := fakes.NewMockParser()
		parser.On("ParseClassUpdate", mock.Anything, mock.Anything).Return(parsed, nil)
		sm := NewSchemaManager("test-node", nil, parser, prometheus.NewPedanticRegistry(), logrus.New())
		sm.SetMutationGuard(guard)
		initial := &models.Class{
			Class:        "C",
			VectorConfig: map[string]models.VectorConfig{"keep": hnsw, "vec1": none},
		}
		require.NoError(t, sm.schema.addClass(initial,
			&sharding.State{Physical: map[string]sharding.Physical{}}, 1))

		require.NoError(t, sm.UpdateClass(mkRequest(parsed), "test-node", true, false))
		require.Equal(t, 1, guard.called)
		require.Empty(t, guard.lastShards)
	})

	t.Run("update that removes no dropped entry does not consult the gate", func(t *testing.T) {
		// vec1 stays "none" (not removed); keep stays live.
		parsed := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{"keep": hnsw, "vec1": none}}
		guard := &recordingMutationGuard{rejectWith: fmt.Errorf("should not be reached")}
		sm := newSM(guard, parsed)

		err := sm.UpdateClass(mkRequest(parsed), "test-node", true, false)
		require.NoError(t, err)
		require.Equal(t, 0, guard.called, "no dropped entry removed → gate not consulted")
	})
}

// TestSchemaManager_DeleteTenants_MutationGuard pins the tenant-level
// guard wiring on the DeleteTenants apply path.
func TestSchemaManager_DeleteTenants_MutationGuard(t *testing.T) {
	mkRequest := func(class string, tenants []string) *cmd.ApplyRequest {
		req := &cmd.DeleteTenantsRequest{Tenants: tenants}
		sub, err := gproto.Marshal(req)
		require.NoError(t, err)
		return &cmd.ApplyRequest{
			Type:       cmd.ApplyRequest_TYPE_DELETE_TENANT,
			Class:      class,
			SubCommand: sub,
		}
	}

	newSM := func(guard MutationGuard) *SchemaManager {
		parser := fakes.NewMockParser()
		parser.On("ParseClass", mock.Anything).Return(nil)
		sm := NewSchemaManager("test-node", nil, parser, prometheus.NewPedanticRegistry(), logrus.New())
		if guard != nil {
			sm.SetMutationGuard(guard)
		}
		return sm
	}

	t.Run("guard rejects DeleteTenants before apply", func(t *testing.T) {
		guard := &recordingMutationGuard{
			rejectWith: fmt.Errorf("reindex task on class C is in flight, tenants blocked"),
		}
		sm := newSM(guard)
		err := sm.DeleteTenants(mkRequest("C", []string{"t1", "t2"}), true)
		require.Error(t, err)
		require.Contains(t, err.Error(), "tenants blocked")
		require.Equal(t, 1, guard.called)
		require.Equal(t, "C", guard.lastClass)
	})

	t.Run("a deleted tenant is forgotten by the collection's finished runs", func(t *testing.T) {
		sm := newSM(nil)
		deleter := &fakeCascadeDeleter{}
		sm.SetDistributedTaskManager(deleter)
		require.NoError(t, sm.schema.addClass(&models.Class{Class: "C", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}},
			&sharding.State{PartitioningEnabled: true, Physical: map[string]sharding.Physical{"t1": {Name: "t1"}}}, 1))
		require.NoError(t, sm.DeleteTenants(mkRequest("C", []string{"t1"}), true))
		require.Equal(t, []string{"C:t1"}, deleter.forgotten)
	})

	t.Run("empty tenants list does not consult the guard", func(t *testing.T) {
		guard := &recordingMutationGuard{rejectWith: fmt.Errorf("should not be reached")}
		sm := newSM(guard)
		// schemaOnly=true so we don't need a real schema/db.
		err := sm.DeleteTenants(mkRequest("C", nil), true)
		// schema may error on the empty list itself, but the guard MUST NOT
		// have been called — there's nothing to mutate.
		_ = err
		require.Equal(t, 0, guard.called,
			"empty tenants list means no mutation; guard MUST NOT be invoked")
	})
}

// TestSchemaManager_DeleteTenants_StoreDropsOnlyNamedTenants pins that the
// store is asked to drop exactly the tenants the request names, so a request
// that names none (e.g. replayed from a RAFT log) drops nothing.
func TestSchemaManager_DeleteTenants_StoreDropsOnlyNamedTenants(t *testing.T) {
	tests := []struct {
		name          string
		tenants       []string
		wantDropped   []string
		wantRemaining []string
	}{
		{name: "nil list", tenants: nil, wantDropped: nil, wantRemaining: []string{"t1", "t2", "t3"}},
		{name: "empty list", tenants: []string{}, wantDropped: nil, wantRemaining: []string{"t1", "t2", "t3"}},
		{name: "one tenant", tenants: []string{"t1"}, wantDropped: []string{"t1"}, wantRemaining: []string{"t2", "t3"}},
		{name: "two tenants", tenants: []string{"t1", "t3"}, wantDropped: []string{"t1", "t3"}, wantRemaining: []string{"t2"}},
		{name: "unknown tenant", tenants: []string{"missing"}, wantDropped: nil, wantRemaining: []string{"t1", "t2", "t3"}},
		{name: "known and unknown", tenants: []string{"missing", "t2"}, wantDropped: []string{"t2"}, wantRemaining: []string{"t1", "t3"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parser := fakes.NewMockParser()
			parser.On("ParseClass", mock.Anything).Return(nil)
			var dropped []string
			storeCalls := 0
			indexer := fakes.NewMockSchemaExecutor()
			indexer.On("DeleteTenants", "C", mock.Anything).Run(func(args mock.Arguments) {
				storeCalls++
				for _, tn := range args.Get(1).([]*models.Tenant) {
					dropped = append(dropped, tn.Name)
				}
			}).Return(nil)
			sm := NewSchemaManager("node1", indexer, parser, prometheus.NewPedanticRegistry(), logrus.New())

			require.NoError(t, sm.schema.addClass(
				&models.Class{Class: "C", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}},
				&sharding.State{PartitioningEnabled: true, Physical: map[string]sharding.Physical{
					"t1": {Name: "t1", BelongsToNodes: []string{"node1"}, Status: models.TenantActivityStatusHOT},
					"t2": {Name: "t2", BelongsToNodes: []string{"node1"}, Status: models.TenantActivityStatusHOT},
					"t3": {Name: "t3", BelongsToNodes: []string{"node1"}, Status: models.TenantActivityStatusFROZEN},
				}}, 1))

			sub, err := gproto.Marshal(&cmd.DeleteTenantsRequest{Tenants: tt.tenants})
			require.NoError(t, err)
			require.NoError(t, sm.DeleteTenants(&cmd.ApplyRequest{
				Type: cmd.ApplyRequest_TYPE_DELETE_TENANT, Class: "C", SubCommand: sub, Version: 2,
			}, false))

			assert.ElementsMatch(t, tt.wantDropped, dropped)
			// The store treats an empty list as more than a no-op (it forgets the
			// whole index's startup rebuilds), so it must not be called at all.
			wantStoreCalls := 0
			if len(tt.wantDropped) > 0 {
				wantStoreCalls = 1
			}
			assert.Equal(t, wantStoreCalls, storeCalls)
			remaining, err := sm.schema.getTenants("C", nil)
			require.NoError(t, err)
			names := make([]string, 0, len(remaining))
			for _, tn := range remaining {
				names = append(names, tn.Name)
			}
			assert.ElementsMatch(t, tt.wantRemaining, names)
			assert.Equal(t, uint64(2), sm.schema.metaClass("C").ShardVersion, "the apply still advances the shard version")
		})
	}
}

// TestTenantsTransitioningAwayFromActive pins the helper that
// narrows UpdateTenants guard invocation to tenants whose target
// status would make their shards locally unavailable.
func TestTenantsTransitioningAwayFromActive(t *testing.T) {
	tests := []struct {
		name    string
		tenants []*cmd.Tenant
		want    []string
	}{
		{
			name:    "empty list → empty result",
			tenants: nil,
			want:    nil,
		},
		{
			name: "all transitioning toward ACTIVE → empty result",
			tenants: []*cmd.Tenant{
				{Name: "t1", Status: models.TenantActivityStatusACTIVE},
				{Name: "t2", Status: models.TenantActivityStatusHOT},
				{Name: "t3", Status: models.TenantActivityStatusONLOADING},
				{Name: "t4", Status: models.TenantActivityStatusUNFREEZING},
			},
			want: nil,
		},
		{
			name: "all transitioning AWAY from ACTIVE → all returned",
			tenants: []*cmd.Tenant{
				{Name: "t1", Status: models.TenantActivityStatusINACTIVE},
				{Name: "t2", Status: models.TenantActivityStatusCOLD},
				{Name: "t3", Status: models.TenantActivityStatusOFFLOADED},
				{Name: "t4", Status: models.TenantActivityStatusOFFLOADING},
				{Name: "t5", Status: models.TenantActivityStatusFROZEN},
				{Name: "t6", Status: models.TenantActivityStatusFREEZING},
			},
			want: []string{"t1", "t2", "t3", "t4", "t5", "t6"},
		},
		{
			name: "mixed → only away-from-ACTIVE returned",
			tenants: []*cmd.Tenant{
				{Name: "active", Status: models.TenantActivityStatusACTIVE},
				{Name: "frozen", Status: models.TenantActivityStatusFROZEN},
				{Name: "hot", Status: models.TenantActivityStatusHOT},
				{Name: "cold", Status: models.TenantActivityStatusCOLD},
			},
			want: []string{"frozen", "cold"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tenantsTransitioningAwayFromActive(tc.tenants)
			require.Equal(t, tc.want, got)
		})
	}
}

// TestSchemaManager_SetMutationGuard pins the setter contract — nil
// removes the guard, replacement overwrites, no panics.
func TestSchemaManager_SetMutationGuard(t *testing.T) {
	sm := &SchemaManager{}
	require.Nil(t, sm.mutationGuard)

	g1 := &recordingMutationGuard{}
	sm.SetMutationGuard(g1)
	require.Equal(t, MutationGuard(g1), sm.mutationGuard)

	g2 := &recordingMutationGuard{}
	sm.SetMutationGuard(g2)
	require.Equal(t, MutationGuard(g2), sm.mutationGuard, "subsequent calls overwrite")

	sm.SetMutationGuard(nil)
	require.Nil(t, sm.mutationGuard, "nil clears the guard")
}

// TestPreApplyFilterRestoreClassCollision pins the pre-commit gate for
// TYPE_RESTORE_CLASS. Class creation compares names case-insensitively
// (ClassEqual) and index directories are lowercased on disk, so the restore
// gate must reject fold-similar classes and aliases too — an exact-name
// check would let a case-variant restore land its data in the existing
// class's directory.
func TestSchemaManager_PreApplyFilterRestoreClassCollision(t *testing.T) {
	newManager := func(t *testing.T) *SchemaManager {
		t.Helper()
		sm := NewSchemaManager("testNode", nil, nil, prometheus.NewPedanticRegistry(), logrus.New())
		require.NoError(t, sm.schema.addClass(&models.Class{Class: "Movies"},
			&sharding.State{Physical: make(map[string]sharding.Physical)}, 0))
		require.NoError(t, sm.schema.createAlias("Movies", "Films"))
		return sm
	}

	tests := []struct {
		name    string
		class   string
		wantErr string // "" means the restore is allowed through
	}{
		// The exact-match message is asserted verbatim elsewhere (e.g.
		// cluster/raft_test.go) and must not change.
		{name: "ExactClassNameRejected", class: "Movies", wantErr: "class name Movies already exists"},
		{name: "CaseVariantClassRejected", class: "MOVIES", wantErr: `found similar class "Movies"`},
		{name: "ExactAliasNameRejected", class: "Films", wantErr: "alias name Films already exists"},
		{name: "CaseVariantAliasRejected", class: "FILMS", wantErr: `found similar alias "Films"`},
		{name: "DistinctNameAllowed", class: "Books", wantErr: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sm := newManager(t)
			err := sm.PreApplyFilter(&cmd.ApplyRequest{
				Type:  cmd.ApplyRequest_TYPE_RESTORE_CLASS,
				Class: tc.class,
			})
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// TestSchemaManager_PreApplyFilterDeleteTenants pins that the leader never
// commits a tenant delete naming no tenant: older nodes apply one as a delete
// of every tenant.
func TestSchemaManager_PreApplyFilterDeleteTenants(t *testing.T) {
	tests := []struct {
		name       string
		subCommand []byte
		wantErr    string // "" means the delete is allowed through
	}{
		{name: "nil names", subCommand: mustMarshalProto(t, &cmd.DeleteTenantsRequest{}), wantErr: "no tenant names given"},
		{name: "empty names", subCommand: mustMarshalProto(t, &cmd.DeleteTenantsRequest{Tenants: []string{}}), wantErr: "no tenant names given"},
		{name: "no subcommand", subCommand: nil, wantErr: "no tenant names given"},
		{name: "malformed subcommand", subCommand: []byte{0xff}, wantErr: "bad request"},
		{name: "one name", subCommand: mustMarshalProto(t, &cmd.DeleteTenantsRequest{Tenants: []string{"t1"}})},
		{name: "unknown name", subCommand: mustMarshalProto(t, &cmd.DeleteTenantsRequest{Tenants: []string{"missing"}})},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sm := NewSchemaManager("testNode", nil, nil, prometheus.NewPedanticRegistry(), logrus.New())
			err := sm.PreApplyFilter(&cmd.ApplyRequest{
				Type:       cmd.ApplyRequest_TYPE_DELETE_TENANT,
				Class:      "C",
				SubCommand: tc.subCommand,
			})
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrBadRequest)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestSchemaManager_PreApplyFilterTenantNameCase(t *testing.T) {
	tests := []struct {
		name        string
		existing    []string
		request     []string
		tenantCap   int // 0 installs no cap
		notMT       bool
		wantErr     error
		wantMsg     string
		wantRefused []string // nil skips the check
	}{
		{name: "variant of existing", existing: []string{"Alice"}, request: []string{"alice"}, wantErr: ErrBadRequest, wantMsg: `class "C": conflict for tenant "alice": already in use or provided multiple times (differs only in letter case from another tenant)`},
		{name: "variants in one request", request: []string{"Bob", "bob"}, wantErr: ErrBadRequest, wantMsg: `conflict for tenant "bob": already in use or provided multiple times (differs only in letter case from another tenant in the same request)`},
		{name: "existing re-sent", existing: []string{"Alice"}, request: []string{"Alice"}},
		{name: "existing pair re-sent", existing: []string{"Alice", "alice"}, request: []string{"alice", "Alice"}},
		{name: "third variant of existing pair", existing: []string{"Alice", "alice"}, request: []string{"ALICE"}, wantErr: ErrBadRequest, wantMsg: `conflict for tenant "ALICE"`},
		{name: "existing plus its variant", existing: []string{"alice"}, request: []string{"alice", "ALICE"}, wantErr: ErrBadRequest, wantMsg: `conflict for tenant "ALICE": already in use or provided multiple times (differs only in letter case from another tenant)`},
		{name: "existing plus variant of another", existing: []string{"Alice", "Bob"}, request: []string{"Bob", "alice"}, wantErr: ErrBadRequest, wantMsg: `conflict for tenant "alice"`},
		{name: "new name", existing: []string{"Alice"}, request: []string{"Alice", "Carol"}},
		{name: "variant with cap installed", existing: []string{"Alice"}, request: []string{"alice"}, tenantCap: 5, wantErr: ErrBadRequest, wantMsg: "differs only in letter case"},
		{name: "variant with Z and underscore", existing: []string{"Team_Z"}, request: []string{"team_z"}, wantErr: ErrBadRequest, wantMsg: `conflict for tenant "team_z"`},
		{
			name: "every conflict named in request order", existing: []string{"alice"}, request: []string{"Carol", "Alice", "Bob", "bob"},
			wantErr: ErrBadRequest,
			wantMsg: "(differs only in letter case from another tenant)\n" +
				`class "C": conflict for tenant "bob"`,
			wantRefused: []string{"Alice", "bob"},
		},
		{name: "class without multi-tenancy is left to the apply", request: []string{"a", "A"}, notMT: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sm := newMTSchemaManager(t, "C", tc.existing...)
			if tc.notMT {
				sm.schema.metaClass("C").Class.MultiTenancyConfig.Enabled = false
			}
			if tc.tenantCap > 0 {
				sm.SetTenantLimit(func() int { return tc.tenantCap }, nil)
			}
			err := sm.PreApplyFilterAddTenants("C", tc.request)
			if tc.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
			require.ErrorContains(t, err, tc.wantMsg)
			if tc.wantRefused != nil {
				var refused *entSchema.RefusedTenantsError
				require.ErrorAs(t, err, &refused)
				var names []string
				for _, r := range refused.Refused {
					names = append(names, r.Name)
				}
				require.Equal(t, tc.wantRefused, names)
			}
		})
	}
}

func TestTenantCaseConflicts(t *testing.T) {
	tests := []struct {
		name     string
		existing []string
		request  []string
		want     map[string]string // refused name -> detail
	}{
		{name: "no conflict", existing: []string{"Alice"}, request: []string{"Alice", "Bob"}},
		{name: "existing pair re-sent", existing: []string{"Alice", "alice"}, request: []string{"alice", "Alice"}},
		{
			name: "every conflict is reported", existing: []string{"Alice", "Bob"}, request: []string{"alice", "Carol", "BOB"},
			want: map[string]string{"alice": "from another tenant)", "BOB": "from another tenant)"},
		},
		{name: "a Kelvin sign is no case variant", existing: []string{"Kelvin"}, request: []string{"Kelvin"}},
		{
			name: "the earlier of two new variants wins", request: []string{"bob", "Bob", "BOB"},
			want: map[string]string{"Bob": "from another tenant in the same request", "BOB": "from another tenant in the same request"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			meta := &metaClass{Sharding: sharding.State{Physical: make(map[string]sharding.Physical, len(tc.existing))}}
			for _, name := range tc.existing {
				meta.Sharding.Physical[name] = sharding.Physical{Name: name}
			}
			meta.indexTenantCase()
			got := tenantCaseConflicts("C", meta.Sharding.Physical, meta.caseKeys, tc.request)
			require.Len(t, got, len(tc.want))
			for name, detail := range tc.want {
				require.ErrorContains(t, got[name], fmt.Sprintf(`conflict for tenant %q`, name))
				require.ErrorContains(t, got[name], detail)
			}
		})
	}
}

// A tenant change that skips caseKeys lets a case variant of a tenant in, or refuses a freed name.
func TestSchemaManager_TenantCaseKeysFollowTenants(t *testing.T) {
	mtClass := &models.Class{
		Class:              "C",
		MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
		ReplicationConfig:  &models.ReplicationConfig{Factor: 1},
	}
	state := func(names ...string) *sharding.State {
		physical := make(map[string]sharding.Physical, len(names))
		for _, name := range names {
			physical[name] = sharding.Physical{Name: name, BelongsToNodes: []string{"testNode"}, Status: models.TenantActivityStatusHOT}
		}
		return &sharding.State{PartitioningEnabled: true, Physical: physical}
	}
	deleteTenant := func(name string) func(*testing.T, *SchemaManager) {
		return func(t *testing.T, sm *SchemaManager) {
			require.NoError(t, sm.schema.deleteTenants("C", 1, &cmd.DeleteTenantsRequest{Tenants: []string{name}}))
		}
	}
	tests := []struct {
		name     string
		existing []string
		change   func(*testing.T, *SchemaManager)
		refused  []string
		accepted []string
	}{
		{name: "class added with tenants", existing: []string{"Alice", "bob"}, refused: []string{"alice", "BOB"}, accepted: []string{"Carol"}},
		{
			name: "tenant added by apply",
			change: func(t *testing.T, sm *SchemaManager) {
				require.NoError(t, sm.schema.addTenants("C", 1, &cmd.AddTenantsRequest{
					ClusterNodes: []string{"testNode"},
					Tenants:      []*cmd.Tenant{{Name: "Alice", Status: models.TenantActivityStatusHOT}},
				}))
			},
			refused: []string{"alice"},
		},
		{name: "deleting one spelling of a pair keeps the other", existing: []string{"Alice", "ALICE"}, change: deleteTenant("Alice"), refused: []string{"alice"}},
		{name: "deleting the last spelling frees the name", existing: []string{"Alice"}, change: deleteTenant("Alice"), accepted: []string{"alice"}},
		{
			name: "snapshot restore replaces the tenants", existing: []string{"Bob"},
			change: func(t *testing.T, sm *SchemaManager) {
				data, err := json.Marshal(newMTSchemaManager(t, "C", "Alice").schema.MetaClasses())
				require.NoError(t, err)
				_, err = sm.schema.Restore(data, &fixedParser{})
				require.NoError(t, err)
			},
			refused: []string{"alice"}, accepted: []string{"bob"},
		},
		{
			name: "class update with a new sharding state replaces the tenants", existing: []string{"Bob"},
			change: func(t *testing.T, sm *SchemaManager) {
				sm.parser = &fixedParser{updated: mtClass}
				sub, err := json.Marshal(&cmd.UpdateClassRequest{Class: mtClass, State: state("Alice")})
				require.NoError(t, err)
				require.NoError(t, sm.UpdateClass(&cmd.ApplyRequest{
					Type: cmd.ApplyRequest_TYPE_UPDATE_CLASS, Class: "C", Version: 1, SubCommand: sub,
				}, "testNode", true, false))
			},
			refused: []string{"alice"}, accepted: []string{"bob"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sm := newMTSchemaManager(t, "C", tc.existing...)
			if tc.change != nil {
				tc.change(t, sm)
			}
			meta := sm.schema.metaClass("C")
			rebuilt := &metaClass{Sharding: meta.Sharding}
			rebuilt.indexTenantCase()
			require.True(t, maps.Equal(rebuilt.caseKeys, meta.caseKeys), "caseKeys %v, rebuilt %v", meta.caseKeys, rebuilt.caseKeys)
			for _, name := range tc.refused {
				require.ErrorIs(t, sm.PreApplyFilterAddTenants("C", []string{name}), ErrBadRequest, name)
			}
			for _, name := range tc.accepted {
				require.NoError(t, sm.PreApplyFilterAddTenants("C", []string{name}), name)
			}
		})
	}
}

// BenchmarkPreApplyFilterAddTenants sweeps the collection's tenant count for a
// request naming only existing tenants and one adding a single new name.
func BenchmarkPreApplyFilterAddTenants(b *testing.B) {
	for _, count := range []int{1_000, 10_000, 100_000} {
		existing := make([]string, count)
		for i := range existing {
			existing[i] = fmt.Sprintf("Tenant%d", i)
		}
		sm := newMTSchemaManager(b, "C", existing...)
		allExisting := existing[:10]
		oneNew := append(existing[:10:10], "NewTenant")

		b.Run(fmt.Sprintf("tenants=%d/all-existing", count), func(b *testing.B) {
			for b.Loop() {
				if err := sm.PreApplyFilterAddTenants("C", allExisting); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("tenants=%d/one-new", count), func(b *testing.B) {
			for b.Loop() {
				if err := sm.PreApplyFilterAddTenants("C", oneNew); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func newMTSchemaManager(t testing.TB, class string, tenants ...string) *SchemaManager {
	t.Helper()
	physical := make(map[string]sharding.Physical, len(tenants))
	for _, name := range tenants {
		physical[name] = sharding.Physical{Name: name, BelongsToNodes: []string{"testNode"}, Status: models.TenantActivityStatusHOT}
	}
	sm := NewSchemaManager("testNode", nil, nil, prometheus.NewPedanticRegistry(), logrus.New())
	require.NoError(t, sm.schema.addClass(&models.Class{
		Class:              class,
		MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
		ReplicationConfig:  &models.ReplicationConfig{Factor: 1},
	}, &sharding.State{PartitioningEnabled: true, Physical: physical}, 0))
	return sm
}

func mustMarshalProto(t *testing.T, m gproto.Message) []byte {
	t.Helper()
	b, err := gproto.Marshal(m)
	require.NoError(t, err)
	return b
}

// propertyRecordingIndexer captures the property the store half applies.
type propertyRecordingIndexer struct {
	Indexer

	got *models.Property
}

func (r *propertyRecordingIndexer) UpdateProperty(_ string, req cmd.UpdatePropertyRequest) error {
	r.got = req.Property
	return nil
}

func (r *propertyRecordingIndexer) TriggerSchemaUpdateCallbacks() {}

// TestUpdatePropertyStoreSeesTheMergedProperty pins that the DB half applies
// the merged property: it drops buckets by the index flags it is handed, and a
// mask leaves the omitted ones to the schema.
func TestUpdatePropertyStoreSeesTheMergedProperty(t *testing.T) {
	vTrue, vFalse := true, false

	tests := []struct {
		name            string
		mask            []string
		payload         *models.Property
		wantFilterable  bool
		wantSearchable  bool
		wantRangeFilter bool
	}{
		{
			name:            "masked update keeps the fields it does not name",
			mask:            []string{cmd.PropertyFieldIndexSearchable},
			payload:         &models.Property{Name: "p", IndexFilterable: &vFalse, IndexSearchable: &vFalse, IndexRangeFilters: &vFalse},
			wantFilterable:  true,
			wantSearchable:  false,
			wantRangeFilter: true,
		},
		{
			name:            "masked update applies the field it names",
			mask:            []string{cmd.PropertyFieldIndexFilterable},
			payload:         &models.Property{Name: "p", IndexFilterable: &vFalse, IndexSearchable: &vFalse, IndexRangeFilters: &vFalse},
			wantFilterable:  false,
			wantSearchable:  true,
			wantRangeFilter: true,
		},
		{
			name:            "no mask merges everything",
			mask:            nil,
			payload:         &models.Property{Name: "p", IndexFilterable: &vFalse, IndexSearchable: &vFalse, IndexRangeFilters: &vFalse},
			wantFilterable:  false,
			wantSearchable:  false,
			wantRangeFilter: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			idx := &propertyRecordingIndexer{}
			parser := fakes.NewMockParser()
			parser.On("ParseClass", mock.Anything).Return(nil)
			sm := NewSchemaManager("node1", idx, parser, prometheus.NewPedanticRegistry(), logrus.New())

			require.NoError(t, sm.schema.addClass(&models.Class{
				Class: "C",
				Properties: []*models.Property{{
					Name: "p", DataType: []string{"text"},
					IndexFilterable: &vTrue, IndexSearchable: &vTrue, IndexRangeFilters: &vTrue,
				}},
			}, &sharding.State{Physical: map[string]sharding.Physical{}}, 1))

			sub, err := json.Marshal(cmd.UpdatePropertyRequest{
				Property: test.payload, FieldsToUpdate: test.mask,
			})
			require.NoError(t, err)
			require.NoError(t, sm.UpdateProperty(&cmd.ApplyRequest{
				Type: cmd.ApplyRequest_TYPE_UPDATE_PROPERTY, Class: "C", Version: 2, SubCommand: sub,
			}, false, false))

			require.NotNil(t, idx.got, "the store half must run")
			require.Equal(t, test.wantFilterable, *idx.got.IndexFilterable, "filterable")
			require.Equal(t, test.wantSearchable, *idx.got.IndexSearchable, "searchable")
			require.Equal(t, test.wantRangeFilter, *idx.got.IndexRangeFilters, "rangeable")

			cls, _ := sm.schema.ReadOnlyClass("C")
			require.NotNil(t, cls)
			schemaProp := findProp(cls, "p")
			require.NotNil(t, schemaProp)
			require.Equal(t, *schemaProp.IndexFilterable, *idx.got.IndexFilterable)
			require.Equal(t, *schemaProp.IndexSearchable, *idx.got.IndexSearchable)
			require.Equal(t, *schemaProp.IndexRangeFilters, *idx.got.IndexRangeFilters)
		})
	}
}
