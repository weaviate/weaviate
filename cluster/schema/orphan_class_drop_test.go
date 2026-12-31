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
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	gproto "google.golang.org/protobuf/proto"

	command "github.com/weaviate/weaviate/cluster/proto/api"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/fakes"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// recordingIndexer records the class deletions the reload asks for. The
// embedded interface is nil, so an unexpected call panics.
type recordingIndexer struct {
	Indexer

	deleted  []string
	tenants  []string // "Class/tenant"
	warned   [][]string
	events   []string
	frozen   map[string]bool
	dropErr  error
	onReload func([]command.UpdateClassRequest)
}

func (r *recordingIndexer) DropOrphanedClass(_ context.Context, class string, hasFrozen bool) error {
	r.deleted = append(r.deleted, class)
	r.events = append(r.events, "drop")
	if r.frozen == nil {
		r.frozen = map[string]bool{}
	}
	r.frozen[class] = hasFrozen
	return r.dropErr
}

func (r *recordingIndexer) DropOrphanedTenants(_ context.Context, class string, tenants []string) error {
	for _, name := range tenants {
		r.tenants = append(r.tenants, class+"/"+name)
	}
	return r.dropErr
}

func (r *recordingIndexer) DeleteTenants(string, []*models.Tenant) error { return nil }

func (r *recordingIndexer) DeleteClass(string, bool) error { return nil }

func (r *recordingIndexer) TriggerSchemaUpdateCallbacks() {}

func (r *recordingIndexer) ReloadLocalDB(_ context.Context, all []command.UpdateClassRequest) error {
	if r.onReload != nil {
		r.onReload(all)
	}
	return nil
}

func (r *recordingIndexer) WarnUnownedIndexDirs(_ context.Context, classes []string) {
	r.warned = append(r.warned, classes)
	r.events = append(r.events, "warn")
}

func addClass(t *testing.T, sm *SchemaManager, class string) {
	t.Helper()
	sub, err := json.Marshal(command.AddClassRequest{
		Class: &models.Class{Class: class},
		State: &sharding.State{Physical: map[string]sharding.Physical{
			"shard1": {Name: "shard1", BelongsToNodes: []string{"node1"}},
		}},
	})
	require.NoError(t, err)
	require.NoError(t, sm.AddClass(&command.ApplyRequest{
		Type: command.ApplyRequest_TYPE_ADD_CLASS, Class: class, SubCommand: sub,
	}, "node1", true, false))
}

// TestReloadDropsClassesTheSchemaNoLongerNames reproduces the two RAFT paths
// that leave a deleted collection's data on disk forever.
func TestReloadDropsClassesTheSchemaNoLongerNames(t *testing.T) {
	tests := []struct {
		name        string
		seed        func(t *testing.T, sm *SchemaManager)
		wantDeleted []string
	}{
		{
			name: "delete applied schema-only during catch-up",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Orphan")
				deleteClassSchemaOnly(t, sm, "Orphan")
			},
			wantDeleted: []string{"Orphan"},
		},
		{
			name: "snapshot restored without the class",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Kept")
				addClass(t, sm, "Orphan")
				require.NoError(t, sm.Restore(snapshotWithout(t, sm, "Orphan"), sm.parser))
			},
			wantDeleted: []string{"Orphan"},
		},
		{
			name: "delete then re-add keeps the re-added data",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Revived")
				deleteClassSchemaOnly(t, sm, "Revived")
				addClass(t, sm, "Revived")
			},
			wantDeleted: nil,
		},
		{
			name: "re-add then delete again still drops",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Churned")
				deleteClassSchemaOnly(t, sm, "Churned")
				addClass(t, sm, "Churned")
				deleteClassSchemaOnly(t, sm, "Churned")
			},
			wantDeleted: []string{"Churned"},
		},
		{
			name: "a restore that brings the class back keeps its data",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Kept")
				addClass(t, sm, "Revived")
				full := snapshotWithout(t, sm, "")
				require.NoError(t, sm.Restore(snapshotWithout(t, sm, "Revived"), sm.parser))
				require.NoError(t, sm.Restore(full, sm.parser))
			},
			wantDeleted: nil,
		},
		{
			name: "one class survives while another is dropped",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Kept")
				addClass(t, sm, "Orphan")
				deleteClassSchemaOnly(t, sm, "Orphan")
			},
			wantDeleted: []string{"Orphan"},
		},
		{
			name: "legacy-format snapshot that drops a class (#651)",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Kept")
				addClass(t, sm, "Orphan")
				require.NoError(t, sm.RestoreLegacy(legacySnapshotWithout(t, sm, "Orphan"), sm.parser))
			},
			wantDeleted: []string{"Orphan"},
		},
		{
			name: "deleting a class that never existed records nothing",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Kept")
				// Accepted and replayed even though neither is a collection.
				deleteClassSchemaOnly(t, sm, "Raft")
				deleteClassSchemaOnly(t, sm, "NeverExisted")
			},
			wantDeleted: nil,
		},
		{
			name: "a class the schema still names is never dropped",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Kept")
			},
			wantDeleted: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idx := &recordingIndexer{}
			parser := fakes.NewMockParser()
			parser.On("ParseClass", mock.Anything).Return(nil)
			sm := NewSchemaManager("node1", idx, parser, nil, prometheus.NewPedanticRegistry(), logrus.New())

			tt.seed(t, sm)
			sm.ReloadDBFromSchema(context.Background())

			require.ElementsMatch(t, tt.wantDeleted, idx.deleted)
		})
	}
}

// TestMetadataOnlyNodesRecordNoOrphans pins that a node holding no class data
// accumulates none: schemaOnly is true for its every command, and it never
// reloads, so a record would sit there for the process lifetime.
func TestMetadataOnlyNodesRecordNoOrphans(t *testing.T) {
	parser := fakes.NewMockParser()
	parser.On("ParseClass", mock.Anything).Return(nil)
	idx := &recordingIndexer{}
	sm := NewSchemaManager("node1", idx, parser, nil, prometheus.NewPedanticRegistry(), logrus.New())
	sm.SetMetadataOnly(true)

	addClass(t, sm, "Orphan")
	deleteClassSchemaOnly(t, sm, "Orphan")
	addTenantClass(t, sm, "MT", "a", "b")
	deleteTenantsSchemaOnly(t, sm, "MT", "a")
	require.NoError(t, sm.Restore(snapshotWithoutTenant(t, sm, "MT", "b"), sm.parser))

	sm.orphansMu.Lock()
	defer sm.orphansMu.Unlock()
	require.Empty(t, sm.orphanedClasses, "metadata-only node recorded orphans nothing drains")
	require.Empty(t, sm.orphanedTenants, "metadata-only node recorded orphans nothing drains")
}

// TestStoreDeletesRecordNoOrphans: the store already removed the data, and a
// frozen class recorded anyway would delete its cloud copies again on every
// restart.
func TestStoreDeletesRecordNoOrphans(t *testing.T) {
	parser := fakes.NewMockParser()
	parser.On("ParseClass", mock.Anything).Return(nil)
	sm := NewSchemaManager("node1", &recordingIndexer{}, parser, nil, prometheus.NewPedanticRegistry(), logrus.New())

	addFrozenTenantClass(t, sm, "Frozen")
	require.NoError(t, sm.DeleteClass(&command.ApplyRequest{Type: command.ApplyRequest_TYPE_DELETE_CLASS, Class: "Frozen"}, false, false))
	addTenantClass(t, sm, "MT", "a", "b")
	require.NoError(t, sm.DeleteTenants(deleteTenantsRequest(t, "MT", "a"), false))

	sm.orphansMu.Lock()
	defer sm.orphansMu.Unlock()
	require.Empty(t, sm.orphanedClasses)
	require.Empty(t, sm.orphanedTenants)
}

// TestFailedDropIsRetriedOnTheNextReload pins that a failed drop goes back on
// the pending set, since nothing else would name that data again.
func TestFailedDropIsRetriedOnTheNextReload(t *testing.T) {
	parser := fakes.NewMockParser()
	parser.On("ParseClass", mock.Anything).Return(nil)
	idx := &recordingIndexer{dropErr: errors.New("disk gone")}
	sm := NewSchemaManager("node1", idx, parser, nil, prometheus.NewPedanticRegistry(), logrus.New())

	addClass(t, sm, "Orphan")
	deleteClassSchemaOnly(t, sm, "Orphan")
	addTenantClass(t, sm, "MT", "a")
	deleteTenantsSchemaOnly(t, sm, "MT", "a")

	sm.ReloadDBFromSchema(context.Background())
	require.Equal(t, []string{"Orphan"}, idx.deleted)
	require.Equal(t, []string{"MT/a"}, idx.tenants)

	idx.dropErr = nil
	sm.ReloadDBFromSchema(context.Background())
	require.Equal(t, []string{"Orphan", "Orphan"}, idx.deleted)
	require.Equal(t, []string{"MT/a", "MT/a"}, idx.tenants)
}

// deleteClassSchemaOnly applies DELETE_CLASS the way catch-up does: the entry
// goes, the store is left untouched.
func deleteClassSchemaOnly(t *testing.T, sm *SchemaManager, class string) {
	t.Helper()
	require.NoError(t, sm.DeleteClass(&command.ApplyRequest{
		Type: command.ApplyRequest_TYPE_DELETE_CLASS, Class: class,
	}, true, false))
}

// legacySnapshotWithout is snapshotWithout in the pre-Snapshot wire format,
// which Store.Restore routes through RestoreLegacy.
func legacySnapshotWithout(t *testing.T, sm *SchemaManager, class string) []byte {
	t.Helper()
	classes := sm.schema.MetaClasses()
	delete(classes, class)
	data, err := json.Marshal(snapshot{NodeID: "node1", Classes: classes})
	require.NoError(t, err)
	return data
}

// snapshotWithout stands in for the leader's snapshot, taken after class was
// deleted there.
func snapshotWithout(t *testing.T, sm *SchemaManager, class string) []byte {
	t.Helper()
	classes := sm.schema.MetaClasses()
	delete(classes, class)
	data, err := json.Marshal(classes)
	require.NoError(t, err)
	return data
}

// TestRestoreCarriesTheFrozenFlag pins that a class restored away keeps its
// offloaded-tenant flag: without it the drop skips the cloud copy for good.
func TestRestoreCarriesTheFrozenFlag(t *testing.T) {
	for _, tt := range []struct {
		name    string
		lagging bool
	}{{name: "load"}, {name: "lagging load, then caught up", lagging: true}} {
		t.Run(tt.name, func(t *testing.T) {
			parser := fakes.NewMockParser()
			parser.On("ParseClass", mock.Anything).Return(nil)
			idx := &recordingIndexer{}
			sm := NewSchemaManager("node1", idx, parser, nil, prometheus.NewPedanticRegistry(), logrus.New())

			addFrozenTenantClass(t, sm, "Frozen")
			addClass(t, sm, "Hot")
			// A snapshot naming no class at all: both were deleted while away.
			empty, err := json.Marshal(map[string]*metaClass{})
			require.NoError(t, err)
			require.NoError(t, sm.Restore(empty, sm.parser))

			if tt.lagging {
				sm.ReloadDBFromSchema(WithLaggingSchema(context.Background()))
				require.Empty(t, idx.deleted)
				sm.DropDeferredOrphans()
			} else {
				sm.ReloadDBFromSchema(context.Background())
			}

			require.ElementsMatch(t, []string{"Frozen", "Hot"}, idx.deleted)
			require.True(t, idx.frozen["Frozen"], "the offloaded class lost its frozen flag")
			require.False(t, idx.frozen["Hot"])
		})
	}
}

func addFrozenTenantClass(t *testing.T, sm *SchemaManager, class string) {
	t.Helper()
	sub, err := json.Marshal(command.AddClassRequest{
		Class: &models.Class{
			Class:              class,
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
		},
		State: &sharding.State{
			PartitioningEnabled: true,
			Physical: map[string]sharding.Physical{
				"tenant1": {
					Name:           "tenant1",
					BelongsToNodes: []string{"node1"},
					Status:         models.TenantActivityStatusFROZEN,
				},
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, sm.AddClass(&command.ApplyRequest{
		Type: command.ApplyRequest_TYPE_ADD_CLASS, Class: class, SubCommand: sub,
	}, "node1", true, false))
}

func TestReloadNeverDropsAClassThatDiffersOnlyByCase(t *testing.T) {
	tests := []struct {
		name        string
		seed        func(t *testing.T, sm *SchemaManager)
		wantDeleted []string
	}{
		{
			name: "delete then re-add with different case during catch-up",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Maestro_Updated")
				deleteClassSchemaOnly(t, sm, "Maestro_Updated")
				addClass(t, sm, "Maestro_updated")
			},
			wantDeleted: nil,
		},
		{
			name: "snapshot drops one case variant and names the other",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Global_WebflowPages")
				snap := snapshotWithout(t, sm, "Global_WebflowPages")
				var classes map[string]*metaClass
				require.NoError(t, json.Unmarshal(snap, &classes))
				live := sm.schema.MetaClasses()["Global_WebflowPages"]
				live.Class.Class = "Global_webflowPages"
				classes["Global_webflowPages"] = live
				data, err := json.Marshal(classes)
				require.NoError(t, err)
				require.NoError(t, sm.Restore(data, sm.parser))
			},
			wantDeleted: nil,
		},
		{
			name: "a case-colliding orphan does not shield an unrelated orphan",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Call_Data")
				addClass(t, sm, "Orphan")
				deleteClassSchemaOnly(t, sm, "Call_Data")
				deleteClassSchemaOnly(t, sm, "Orphan")
				addClass(t, sm, "Call_data")
			},
			wantDeleted: []string{"Orphan"},
		},
		{
			name: "both case variants deleted still drops",
			seed: func(t *testing.T, sm *SchemaManager) {
				addClass(t, sm, "Churn_A")
				deleteClassSchemaOnly(t, sm, "Churn_A")
				addClass(t, sm, "Churn_a")
				deleteClassSchemaOnly(t, sm, "Churn_a")
			},
			wantDeleted: []string{"Churn_A", "Churn_a"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idx := &recordingIndexer{}
			parser := fakes.NewMockParser()
			parser.On("ParseClass", mock.Anything).Return(nil)
			sm := NewSchemaManager("node1", idx, parser, nil, prometheus.NewPedanticRegistry(), logrus.New())

			tt.seed(t, sm)
			sm.ReloadDBFromSchema(context.Background())

			require.ElementsMatch(t, tt.wantDeleted, idx.deleted)
		})
	}
}

// TestReloadWarnsAboutUnownedDirsAfterDropping pins that the unowned-directory
// scan sees the current schema's classes, and runs after orphans are dropped so
// their data is not reported.
func TestReloadWarnsAboutUnownedDirsAfterDropping(t *testing.T) {
	idx := &recordingIndexer{}
	parser := fakes.NewMockParser()
	parser.On("ParseClass", mock.Anything).Return(nil)
	sm := NewSchemaManager("node1", idx, parser, nil, prometheus.NewPedanticRegistry(), logrus.New())

	addClass(t, sm, "Kept")
	addClass(t, sm, "Orphan")
	deleteClassSchemaOnly(t, sm, "Orphan")
	sm.ReloadDBFromSchema(context.Background())

	require.Equal(t, []string{"drop", "warn"}, idx.events)
	require.Equal(t, [][]string{{"Kept"}}, idx.warned)
}

// TestReloadDropsTenantsTheSchemaNoLongerNames: a tenant deleted while the store
// went untouched kept its data, and re-adding it on this node brought it back.
func TestReloadDropsTenantsTheSchemaNoLongerNames(t *testing.T) {
	tests := []struct {
		name string
		seed func(t *testing.T, sm *SchemaManager)
		want []string
	}{
		{
			name: "delete applied schema-only",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a", "b")
				deleteTenantsSchemaOnly(t, sm, "MT", "a")
			},
			want: []string{"MT/a"},
		},
		{
			name: "delete applied to the store records nothing",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a")
				require.NoError(t, sm.DeleteTenants(deleteTenantsRequest(t, "MT", "a"), false))
			},
		},
		{
			name: "delete then re-add keeps the re-added tenant",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a")
				deleteTenantsSchemaOnly(t, sm, "MT", "a")
				addTenantsSchemaOnly(t, sm, "MT", "a")
			},
		},
		{
			name: "re-add then delete again still drops",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a")
				deleteTenantsSchemaOnly(t, sm, "MT", "a")
				addTenantsSchemaOnly(t, sm, "MT", "a")
				deleteTenantsSchemaOnly(t, sm, "MT", "a")
			},
			want: []string{"MT/a"},
		},
		{
			name: "snapshot restored without the tenant",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a", "b")
				require.NoError(t, sm.Restore(snapshotWithoutTenant(t, sm, "MT", "a"), sm.parser))
			},
			want: []string{"MT/a"},
		},
		{
			name: "legacy-format snapshot restored without the tenant",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a", "b")
				classes := sm.schema.MetaClasses()
				delete(classes["MT"].Sharding.Physical, "a")
				data, err := json.Marshal(snapshot{NodeID: "node1", Classes: classes})
				require.NoError(t, err)
				require.NoError(t, sm.RestoreLegacy(data, sm.parser))
			},
			want: []string{"MT/a"},
		},
		{
			name: "a restore that brings the tenant back keeps its data",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a", "b")
				full := snapshotWithout(t, sm, "")
				require.NoError(t, sm.Restore(snapshotWithoutTenant(t, sm, "MT", "a"), sm.parser))
				require.NoError(t, sm.Restore(full, sm.parser))
			},
		},
		{
			name: "class deleted too: the class drop takes its data",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a")
				deleteTenantsSchemaOnly(t, sm, "MT", "a")
				deleteClassSchemaOnly(t, sm, "MT")
			},
		},
		{
			name: "class re-added without the tenant",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a")
				deleteTenantsSchemaOnly(t, sm, "MT", "a")
				deleteClassSchemaOnly(t, sm, "MT")
				addTenantClass(t, sm, "MT", "b")
			},
			want: []string{"MT/a"},
		},
		{
			name: "class deleted and created again without the tenant",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a", "b")
				deleteClassSchemaOnly(t, sm, "MT")
				addTenantClass(t, sm, "MT", "b")
			},
			want: []string{"MT/a"},
		},
		{
			name: "class deleted and created again with the tenant",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a")
				deleteClassSchemaOnly(t, sm, "MT")
				addTenantClass(t, sm, "MT", "a")
			},
		},
		{
			name: "deleting a tenant that never existed records nothing",
			seed: func(t *testing.T, sm *SchemaManager) {
				addTenantClass(t, sm, "MT", "a")
				deleteTenantsSchemaOnly(t, sm, "MT", "never")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idx := &recordingIndexer{}
			parser := fakes.NewMockParser()
			parser.On("ParseClass", mock.Anything).Return(nil)
			sm := NewSchemaManager("node1", idx, parser, nil, prometheus.NewPedanticRegistry(), logrus.New())

			tt.seed(t, sm)
			idx.tenants = nil
			sm.ReloadDBFromSchema(context.Background())

			require.ElementsMatch(t, tt.want, idx.tenants)
		})
	}
}

// TestClassDropTakesNoFrozenStatusFromDeletedTenants: a frozen class drop
// deletes the class's whole cloud prefix, which a re-created class of the same
// name may already use on other nodes.
func TestClassDropTakesNoFrozenStatusFromDeletedTenants(t *testing.T) {
	tests := []struct {
		name string
		seed func(t *testing.T, sm *SchemaManager)
	}{
		{
			name: "frozen tenant, then the class",
			seed: func(t *testing.T, sm *SchemaManager) {
				addFrozenTenantClass(t, sm, "C")
				deleteTenantsSchemaOnly(t, sm, "C", "tenant1")
				deleteClassSchemaOnly(t, sm, "C")
			},
		},
		{
			name: "frozen tenant, then a snapshot without the class",
			seed: func(t *testing.T, sm *SchemaManager) {
				addFrozenTenantClass(t, sm, "C")
				deleteTenantsSchemaOnly(t, sm, "C", "tenant1")
				require.NoError(t, sm.Restore(snapshotWithout(t, sm, "C"), sm.parser))
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parser := fakes.NewMockParser()
			parser.On("ParseClass", mock.Anything).Return(nil)
			idx := &recordingIndexer{}
			sm := NewSchemaManager("node1", idx, parser, nil, prometheus.NewPedanticRegistry(), logrus.New())

			tt.seed(t, sm)
			sm.ReloadDBFromSchema(context.Background())

			require.Equal(t, []string{"C"}, idx.deleted)
			require.False(t, idx.frozen["C"])
		})
	}
}

func addTenantClass(t *testing.T, sm *SchemaManager, class string, tenants ...string) {
	t.Helper()
	physical := map[string]sharding.Physical{}
	for _, name := range tenants {
		physical[name] = sharding.Physical{Name: name, BelongsToNodes: []string{"node1"}, Status: models.TenantActivityStatusHOT}
	}
	sub, err := json.Marshal(command.AddClassRequest{
		Class: &models.Class{Class: class, MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}},
		State: &sharding.State{PartitioningEnabled: true, Physical: physical},
	})
	require.NoError(t, err)
	require.NoError(t, sm.AddClass(&command.ApplyRequest{
		Type: command.ApplyRequest_TYPE_ADD_CLASS, Class: class, SubCommand: sub,
	}, "node1", true, false))
}

func addTenantsSchemaOnly(t *testing.T, sm *SchemaManager, class string, tenants ...string) {
	t.Helper()
	req := &command.AddTenantsRequest{ClusterNodes: []string{"node1"}}
	for _, name := range tenants {
		req.Tenants = append(req.Tenants, &command.Tenant{Name: name, Status: models.TenantActivityStatusHOT})
	}
	sub, err := gproto.Marshal(req)
	require.NoError(t, err)
	require.NoError(t, sm.AddTenants(&command.ApplyRequest{
		Type: command.ApplyRequest_TYPE_ADD_TENANT, Class: class, SubCommand: sub,
	}, true))
}

func deleteTenantsRequest(t *testing.T, class string, tenants ...string) *command.ApplyRequest {
	t.Helper()
	sub, err := gproto.Marshal(&command.DeleteTenantsRequest{Tenants: tenants})
	require.NoError(t, err)
	return &command.ApplyRequest{Type: command.ApplyRequest_TYPE_DELETE_TENANT, Class: class, SubCommand: sub}
}

// deleteTenantsSchemaOnly applies DELETE_TENANT the way catch-up does: the
// entries go, the store is left untouched.
func deleteTenantsSchemaOnly(t *testing.T, sm *SchemaManager, class string, tenants ...string) {
	t.Helper()
	require.NoError(t, sm.DeleteTenants(deleteTenantsRequest(t, class, tenants...), true))
}

// snapshotWithoutTenant stands in for the leader's snapshot, taken after the
// tenant was deleted there.
func snapshotWithoutTenant(t *testing.T, sm *SchemaManager, class, tenant string) []byte {
	t.Helper()
	classes := sm.schema.MetaClasses()
	delete(classes[class].Sharding.Physical, tenant)
	data, err := json.Marshal(classes)
	require.NoError(t, err)
	return data
}

// TestLaggingReloadKeepsOrphans: a schema older than the data may lack a name
// re-added later in the log, whose data is live. A node that started without
// RAFT state but caught up to its join barrier still drops.
func TestLaggingReloadKeepsOrphans(t *testing.T) {
	tests := []struct {
		name     string
		ctx      context.Context
		wantDrop bool
	}{
		{name: "lagging schema", ctx: WithLaggingSchema(context.Background())},
		{name: "started without RAFT state, caught up", ctx: enterrors.WithStartedWithoutRaftState(context.Background()), wantDrop: true},
		{name: "restart", ctx: context.Background(), wantDrop: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parser := fakes.NewMockParser()
			parser.On("ParseClass", mock.Anything).Return(nil)
			idx := &recordingIndexer{}
			sm := NewSchemaManager("node1", idx, parser, nil, prometheus.NewPedanticRegistry(), logrus.New())

			addClass(t, sm, "Orphan")
			deleteClassSchemaOnly(t, sm, "Orphan")
			addTenantClass(t, sm, "MT", "a")
			deleteTenantsSchemaOnly(t, sm, "MT", "a")

			sm.ReloadDBFromSchema(tt.ctx)
			if tt.wantDrop {
				require.Equal(t, []string{"Orphan"}, idx.deleted)
				require.Equal(t, []string{"MT/a"}, idx.tenants)
				return
			}
			require.Empty(t, idx.deleted)
			require.Empty(t, idx.tenants)

			// A later load drops only what was recorded since.
			addClass(t, sm, "Later")
			deleteClassSchemaOnly(t, sm, "Later")
			sm.ReloadDBFromSchema(context.Background())
			require.Equal(t, []string{"Later"}, idx.deleted)
			require.Empty(t, idx.tenants)

			sm.DropDeferredOrphans()
			require.Equal(t, []string{"Later", "Orphan"}, idx.deleted)
			require.Equal(t, []string{"MT/a"}, idx.tenants)
		})
	}
}
