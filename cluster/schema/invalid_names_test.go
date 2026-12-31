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

package schema_test

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	gproto "google.golang.org/protobuf/proto"

	command "github.com/weaviate/weaviate/cluster/proto/api"
	clusterSchema "github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/fakes"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func TestSchemaManager_PreApplyFilter_InvalidNames(t *testing.T) {
	const (
		addClass    = command.ApplyRequest_TYPE_ADD_CLASS
		restore     = command.ApplyRequest_TYPE_RESTORE_CLASS
		updateClass = command.ApplyRequest_TYPE_UPDATE_CLASS
		addProperty = command.ApplyRequest_TYPE_ADD_PROPERTY
	)
	class := func(name string, props ...string) *models.Class {
		c := &models.Class{Class: name}
		for _, p := range props {
			c.Properties = append(c.Properties, &models.Property{Name: p, DataType: []string{"text"}})
		}
		return c
	}
	vectors := func(indexType string, names ...string) *models.Class {
		c := class("C")
		c.VectorConfig = map[string]models.VectorConfig{}
		for _, name := range names {
			c.VectorConfig[name] = models.VectorConfig{VectorIndexType: indexType}
		}
		return c
	}
	state := func(key, name string) *sharding.State {
		return &sharding.State{Physical: map[string]sharding.Physical{key: {Name: name}}}
	}
	newClass := func(c *models.Class, s *sharding.State) command.AddClassRequest {
		return command.AddClassRequest{Class: c, State: s}
	}
	tenants := func(names ...string) *command.ApplyRequest {
		req := &command.AddTenantsRequest{}
		for _, name := range names {
			req.Tenants = append(req.Tenants, &command.Tenant{Name: name})
		}
		b, err := gproto.Marshal(req)
		require.NoError(t, err)
		return &command.ApplyRequest{Type: command.ApplyRequest_TYPE_ADD_TENANT, Class: "C", SubCommand: b}
	}

	valid := state("s1", "s1")
	tests := []struct {
		name    string
		req     *command.ApplyRequest
		wantErr string
	}{
		{name: "update class keeps a stored property name", req: applyRequest(t, updateClass, "C", 1, command.UpdateClassRequest{Class: class("C", "../p")})},

		{name: "class outside the root", req: applyRequest(t, addClass, "../../x", 1, newClass(class("../../x"), valid)), wantErr: "not a valid class name"},
		{name: "nil class", req: applyRequest(t, addClass, "C", 1, newClass(nil, valid)), wantErr: "nil class"},
		{name: "class differs from the command's", req: applyRequest(t, addClass, "C", 1, newClass(class("../../x"), valid)), wantErr: "carries class"},
		{name: "class shard key", req: applyRequest(t, addClass, "C", 1, newClass(class("C"), state("../x", "s1"))), wantErr: "not a valid tenant name"},
		{name: "class property", req: applyRequest(t, addClass, "C", 1, newClass(class("C", "p", "x/../../y"), valid)), wantErr: "not a valid property name"},
		{name: "restore command names another directory", req: applyRequest(t, restore, "../../x", 1, newClass(class("C"), valid)), wantErr: "carries class"},
		{name: "update class shard", req: applyRequest(t, updateClass, "C", 1, command.UpdateClassRequest{Class: class("C"), State: state("..", "..")}), wantErr: "not a valid tenant name"},
		{name: "one bad property among valid", req: applyRequest(t, addProperty, "C", 1, command.AddPropertyRequest{Properties: class("C", "p", "../q").Properties}), wantErr: "not a valid property name"},
		{name: "nil property", req: applyRequest(t, addProperty, "C", 1, command.AddPropertyRequest{Properties: []*models.Property{nil}}), wantErr: "nil property"},
		{name: "update class differs from the command's", req: applyRequest(t, updateClass, "C", 1, command.UpdateClassRequest{Class: class("Other")}), wantErr: "carries class"},
		{name: "add replica to another class", req: applyRequest(t, command.ApplyRequest_TYPE_ADD_REPLICA_TO_SHARD, "C", 1, command.AddReplicaToShard{Class: "Other"}), wantErr: "carries class"},
		{name: "delete replica from another class", req: applyRequest(t, command.ApplyRequest_TYPE_DELETE_REPLICA_FROM_SHARD, "C", 1, command.DeleteReplicaFromShard{Class: "Other"}), wantErr: "carries class"},
		{name: "move replica to another class", req: applyRequest(t, command.ApplyRequest_TYPE_REPLICATION_REPLICATE_ADD_REPLICA_TO_SHARD, "C", 1, command.ReplicationAddReplicaToShard{Class: "Other"}), wantErr: "carries class"},
		{name: "shard status of another class", req: applyRequest(t, command.ApplyRequest_TYPE_UPDATE_SHARD_STATUS, "C", 1, command.UpdateShardStatusRequest{Class: "Other"}), wantErr: "carries class"},
		{name: "update without a class", req: applyRequest(t, updateClass, "C", 1, command.UpdateClassRequest{}), wantErr: "nil class"},
		{name: "update class nil property", req: applyRequest(t, updateClass, "C", 1, command.UpdateClassRequest{Class: &models.Class{Class: "C", Properties: []*models.Property{nil}}}), wantErr: "nil property"},
		{name: "nil nested property", req: applyRequest(t, addProperty, "C", 1, command.AddPropertyRequest{Properties: []*models.Property{{Name: "p", NestedProperties: []*models.NestedProperty{nil}}}}), wantErr: "nil nested property"},
		{name: "class reserved property", req: applyRequest(t, addClass, "C", 1, newClass(class("C", "title_searchable"), valid)), wantErr: "reserved for internal indices"},
		{name: "restore class keeps a reserved property", req: applyRequest(t, restore, "C", 1, newClass(class("C", "title_searchable"), valid))},
		{name: "one bad class vector among valid", req: applyRequest(t, addClass, "C", 1, newClass(vectors("flat", "v", ".."), valid)), wantErr: "target vector name"},
		{name: "restore class vector", req: applyRequest(t, restore, "C", 1, newClass(vectors("hnsw", "../../x"), valid)), wantErr: "target vector name"},
		{name: "one bad tenant among valid", req: tenants("t1", ".."), wantErr: "not a valid tenant name"},
		{name: "empty tenant", req: tenants(""), wantErr: "empty tenant name"},
		{name: "malformed command", req: &command.ApplyRequest{Type: addClass, Class: "C", SubCommand: []byte("{")}, wantErr: "unexpected end of JSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sm := clusterSchema.NewSchemaManager("node1", fakes.NewMockSchemaExecutor(), nil, prometheus.NewPedanticRegistry(), logrus.New())
			err := sm.PreApplyFilter(tt.req)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, clusterSchema.ErrBadRequest)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// A name stored before the leader checked it must stay removable.
func TestSchemaManager_PreApplyFilter_StoredInvalidNamesStayDeletable(t *testing.T) {
	marshal := func(m gproto.Message) []byte {
		b, err := gproto.Marshal(m)
		require.NoError(t, err)
		return b
	}
	for _, req := range []*command.ApplyRequest{
		{Type: command.ApplyRequest_TYPE_DELETE_CLASS, Class: "../../x"},
		{
			Type: command.ApplyRequest_TYPE_DELETE_TENANT, Class: "C",
			SubCommand: marshal(&command.DeleteTenantsRequest{Tenants: []string{"../raft"}}),
		},
		{
			Type: command.ApplyRequest_TYPE_UPDATE_TENANT, Class: "C",
			SubCommand: marshal(&command.UpdateTenantsRequest{Tenants: []*command.Tenant{{Name: "../raft", Status: models.TenantActivityStatusCOLD}}}),
		},
	} {
		t.Run(req.Type.String(), func(t *testing.T) {
			sm := newSchemaManagerWithModules(t, fakes.NewMockSchemaExecutor())
			require.NoError(t, sm.PreApplyFilter(req))
		})
	}
}

// The apply of either command adds a property the class lacks and merges one it holds.
func TestSchemaManager_PreApplyFilter_MergedPropertyNames(t *testing.T) {
	// v1.23.3 and older stored names of this length
	long := strings.Repeat("a", 240)
	db := fakes.NewMockSchemaExecutor()
	db.On("TriggerSchemaUpdateCallbacks").Return().Maybe()
	sm := newSchemaManagerWithModules(t, db)
	stored := &models.Class{Class: "C", Vectorizer: "none", VectorIndexType: "hnsw", Properties: []*models.Property{
		{Name: "p"}, {Name: "meta_searchable"}, {Name: long},
	}}
	require.NoError(t, sm.AddClass(addClassRequest(t, stored), "node1", true, false))

	for _, tt := range []struct{ name, wantErr string }{
		{name: "p"},
		{name: "new"},
		{name: "meta_searchable"},
		{name: long},
		{name: "x/../../y", wantErr: "not a valid property name"},
		{name: long + "b", wantErr: "not a valid property name"},
		{name: "p_searchable", wantErr: "reserved for internal indices"},
		{name: "_id", wantErr: "is a reserved property name"},
	} {
		prop := &models.Property{Name: tt.name, DataType: []string{"int"}}
		for _, req := range []*command.ApplyRequest{
			applyRequest(t, command.ApplyRequest_TYPE_ADD_PROPERTY, "C", 2, command.AddPropertyRequest{Properties: []*models.Property{prop}}),
			applyRequest(t, command.ApplyRequest_TYPE_UPDATE_PROPERTY, "C", 2, command.UpdatePropertyRequest{Property: prop}),
		} {
			t.Run(req.Type.String()+"/"+tt.name, func(t *testing.T) {
				err := sm.PreApplyFilter(req)
				if tt.wantErr == "" {
					require.NoError(t, err)
					return
				}
				require.ErrorIs(t, err, clusterSchema.ErrBadRequest)
				require.ErrorContains(t, err, tt.wantErr)
			})
		}
	}
}

// An update repeats every stored vector, so a stored invalid name must not block it.
func TestSchemaManager_PreApplyFilter_UpdatedVectorNames(t *testing.T) {
	const storedName = "../../x"
	class := func(names ...string) *models.Class {
		c := &models.Class{Class: "C", VectorConfig: map[string]models.VectorConfig{}}
		for _, name := range names {
			c.VectorConfig[name] = models.VectorConfig{VectorIndexType: "hnsw", Vectorizer: map[string]any{module: map[string]any{}}}
		}
		return c
	}
	db := fakes.NewMockSchemaExecutor()
	db.On("TriggerSchemaUpdateCallbacks").Return().Maybe()
	sm := newSchemaManagerWithModules(t, db)
	require.NoError(t, sm.AddClass(addClassRequest(t, class(storedName)), "node1", true, false))

	require.NoError(t, sm.PreApplyFilter(updateClassRequest(t, class(storedName, "my-vec"), 2)))

	err := sm.PreApplyFilter(updateClassRequest(t, class(storedName, "a/b"), 2))
	require.ErrorIs(t, err, clusterSchema.ErrBadRequest)
	require.ErrorContains(t, err, `target vector name "a/b"`)
}
