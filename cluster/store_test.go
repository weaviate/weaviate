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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	clusterTypes "github.com/weaviate/weaviate/cluster/types"
	gproto "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/weaviate/weaviate/adapters/repos/db"
	"github.com/weaviate/weaviate/cluster/distributedtask"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/utils"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
	"github.com/weaviate/weaviate/usecases/fakes"
	usecasesNamespaces "github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/sharding"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

var (
	errAny   = errors.New("any error")
	Anything = mock.Anything
)

func TestStoreApply(t *testing.T) {
	doFirst := func(m *MockStore) {
		m.parser.On("ParseClass", mock.Anything).Return(nil)
		m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	}

	cls := &models.Class{Class: "C1", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}
	ss := &sharding.State{
		Physical: map[string]sharding.Physical{"T1": {
			Name:           "T1",
			BelongsToNodes: []string{"THIS"},
		}, "T2": {
			Name:           "T2",
			BelongsToNodes: []string{"THIS"},
		}},
		PartitioningEnabled: true, // multi-tenant collection
	}

	// captured by UpdateTenant/FreezeHandsPreFreezeStatusToTheDB
	var preFreezeStatusesSeenByDB map[string]string

	tests := []struct {
		name     string
		req      raft.Log
		resp     Response
		doBefore func(*MockStore)
		doAfter  func(*MockStore) error
	}{
		{
			name: "AddClass/Unmarshal",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS,
				nil, &cmd.AddTenantsRequest{})},
			resp:     Response{Error: schema.ErrBadRequest},
			doBefore: doFirst,
		},
		{
			name: "AddClass/StateIsNil",
			req: raft.Log{Data: cmdAsBytes("C2",
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{Class: cls, State: nil},
				nil)},
			resp: Response{Error: schema.ErrBadRequest},
			doBefore: func(m *MockStore) {
				m.indexer.On("Open", mock.Anything).Return(nil)
			},
		},
		{
			name: "AddClass/ParseClass",
			req: raft.Log{Data: cmdAsBytes("C2",
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{Class: cls, State: ss},
				nil)},
			resp: Response{Error: schema.ErrBadRequest},
			doBefore: func(m *MockStore) {
				m.indexer.On("Open", mock.Anything).Return(nil)
				m.parser.On("ParseClass", mock.Anything).Return(errAny)
			},
		},
		{
			name: "AddClass/Success",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{Class: cls, State: ss},
				nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class == nil {
					return fmt.Errorf("class is missing")
				}
				return nil
			},
		},
		{
			name: "AddClass/Success/MetadataOnly",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{Class: cls, State: ss},
				nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.store.cfg.MetadataOnlyVoters = true
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class == nil {
					return fmt.Errorf("class is missing")
				}
				return nil
			},
		},
		{
			name: "AddClass/Success/CatchingUp",
			req: raft.Log{
				// Fake the index to higher than 0 as we are always applying the first log entry
				Index: 2,
				Data:  cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
			},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				// Set a high enough last applied index to fake applying a log entry when catching up
				m.store.lastAppliedIndexToDB.Store(3)
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class == nil {
					return fmt.Errorf("class is missing")
				}
				return nil
			},
		},
		{
			name: "AddClass/DBError",
			req: raft.Log{
				Index: 3,
				Data: cmdAsBytes("C1",
					cmd.ApplyRequest_TYPE_ADD_CLASS,
					cmd.AddClassRequest{Class: cls, State: ss},
					nil),
			},
			resp: Response{Error: errAny},
			doBefore: func(ms *MockStore) {
				doFirst(ms)
				ms.indexer.On("AddClass", mock.Anything).Return(errAny)
			},
		},
		{
			name: "AddClass/AlreadyExists",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{Class: cls, State: ss},
				nil)},
			resp: Response{Error: schema.ErrSchema},
			doBefore: func(m *MockStore) {
				m.indexer.On("Open", mock.Anything).Return(nil)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
		},
		{
			name: "RestoreClass/Success",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_RESTORE_CLASS,
				cmd.AddClassRequest{Class: cls, State: ss},
				nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("RestoreClassDir", cls.Class).Return(nil)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class == nil {
					return fmt.Errorf("class is missing")
				}
				return nil
			},
		},
		{
			name: "UpdateClass/Unmarshal",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_UPDATE_CLASS,
				nil, &cmd.AddTenantsRequest{})},
			resp:     Response{Error: schema.ErrBadRequest},
			doBefore: doFirst,
		},
		{
			name: "UpdateClass/ClassNotFound",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_UPDATE_CLASS,
				cmd.UpdateClassRequest{Class: cls, State: nil},
				nil)},
			resp: Response{Error: schema.ErrSchema},
			doBefore: func(m *MockStore) {
				m.indexer.On("Open", mock.Anything).Return(nil)
				m.parser.On("ParseClassUpdate", mock.Anything, mock.Anything).Return(mock.Anything, nil)
			},
		},
		{
			name: "UpdateClass/ParseUpdate",
			req: raft.Log{Data: cmdAsBytes("C2",
				cmd.ApplyRequest_TYPE_UPDATE_CLASS,
				cmd.UpdateClassRequest{Class: cls, State: nil},
				nil)},
			resp: Response{Error: schema.ErrBadRequest},
			doBefore: func(m *MockStore) {
				doFirst(m)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.indexer.On("Open", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
				m.parser.On("ParseClassUpdate", mock.Anything, mock.Anything).Return(nil, errAny)
			},
		},
		{
			name: "UpdateClass/Success",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_UPDATE_CLASS,
				cmd.UpdateClassRequest{Class: cls, State: nil},
				nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				doFirst(m)
				m.indexer.On("Open", mock.Anything).Return(nil)
				m.parser.On("ParseClassUpdate", mock.Anything, mock.Anything).Return(mock.Anything, nil)
				m.indexer.On("UpdateClass", mock.Anything).Return(nil)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false)
			},
		},
		{
			name: "DeleteClass/Success/NoErrorDeletingReplications",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_DELETE_CLASS, nil,
				nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.indexer.On("DeleteClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.replicationFSM.On("DeleteReplicationsByCollection", mock.Anything).Return(nil)
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class != nil {
					return fmt.Errorf("class still exists")
				}
				return nil
			},
		},
		{
			name: "DeleteClass/Success/ErrorDeletingReplications",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_DELETE_CLASS, nil,
				nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.indexer.On("DeleteClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.replicationFSM.On("DeleteReplicationsByCollection", mock.Anything).Return(fmt.Errorf("any error"))
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class != nil {
					return fmt.Errorf("class still exists")
				}
				return nil
			},
		},
		{
			name: "AddProperty/Unmarshal",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_PROPERTY,
				nil, &cmd.AddTenantsRequest{})},
			resp:     Response{Error: schema.ErrBadRequest},
			doBefore: doFirst,
		},
		{
			name: "AddProperty/ClassNotFound",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_PROPERTY,
				cmd.AddPropertyRequest{Properties: []*models.Property{{Name: "P1"}}}, nil)},
			resp:     Response{Error: schema.ErrSchema},
			doBefore: doFirst,
		},
		{
			name: "AddProperty/Nil",
			req: raft.Log{
				Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_PROPERTY,
					cmd.AddPropertyRequest{Properties: nil}, nil),
			},
			resp: Response{Error: schema.ErrBadRequest},
			doBefore: func(m *MockStore) {
				doFirst(m)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
		},
		{
			name: "AddProperty/Success",
			req: raft.Log{
				Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_PROPERTY,
					cmd.AddPropertyRequest{Properties: []*models.Property{{Name: "P1"}}}, nil),
			},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				doFirst(m)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
				m.indexer.On("AddProperty", mock.Anything, mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class == nil {
					return fmt.Errorf("class not found")
				}

				ok := false
				for _, p := range class.Properties {
					if p.Name == "P1" {
						ok = true
						break
					}
				}
				if !ok {
					return fmt.Errorf("property is missing")
				}
				return nil
			},
		},
		{
			name: "UpdateShard/Unmarshal",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_UPDATE_SHARD_STATUS,
				nil, &cmd.AddTenantsRequest{})},
			resp:     Response{Error: schema.ErrBadRequest},
			doBefore: doFirst,
		},
		{
			name: "UpdateShard/Success",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_UPDATE_SHARD_STATUS,
				cmd.UpdateShardStatusRequest{Class: "C1"}, nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("UpdateShardStatus", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			},
		},
		{
			name:     "AddTenant/Unmarshal",
			req:      raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_TENANT, cmd.AddClassRequest{}, nil)},
			resp:     Response{Error: schema.ErrBadRequest},
			doBefore: doFirst,
		},
		{
			name: "AddTenant/ClassNotFound",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_TENANT, nil, &cmd.AddTenantsRequest{
				Tenants: []*cmd.Tenant{nil, {Name: "T1"}, nil},
			})},
			resp:     Response{Error: schema.ErrSchema},
			doBefore: doFirst,
		},
		{
			name: "AddTenant/Success",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_TENANT, nil, &cmd.AddTenantsRequest{
				ClusterNodes: []string{"THIS"},
				Tenants:      []*cmd.Tenant{nil, {Name: "T1"}, nil},
			})},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				doFirst(m)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{
						Class: cls, State: &sharding.State{
							Physical: map[string]sharding.Physical{"T1": {}}, PartitioningEnabled: true,
						},
					}, nil),
				})
				m.indexer.On("AddTenants", mock.Anything, mock.Anything).Return(nil)
			},
			doAfter: func(ms *MockStore) error {
				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if shardingState == nil {
					return fmt.Errorf("sharding state not found")
				}
				if _, ok := shardingState.Physical["T1"]; !ok {
					return fmt.Errorf("tenant is missing")
				}
				return nil
			},
		},
		{
			name:     "UpdateTenant/Unmarshal",
			req:      raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_UPDATE_TENANT, cmd.AddClassRequest{}, nil)},
			resp:     Response{Error: schema.ErrBadRequest},
			doBefore: doFirst,
		},
		{
			name: "UpdateTenant/ClassNotFound",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_UPDATE_TENANT,
				nil, &cmd.UpdateTenantsRequest{Tenants: []*cmd.Tenant{nil, {Name: "T1"}, nil}})},
			resp:     Response{Error: schema.ErrSchema},
			doBefore: doFirst,
		},
		{
			name: "UpdateTenant/NoFound",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_UPDATE_TENANT,
				nil, &cmd.UpdateTenantsRequest{Tenants: []*cmd.Tenant{
					{Name: "T1", Status: models.TenantActivityStatusCOLD},
				}})},
			resp: Response{Error: schema.ErrSchema},
			doBefore: func(m *MockStore) {
				ss := &sharding.State{Physical: map[string]sharding.Physical{}}
				doFirst(m)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
				// ErrShardNotFound (partial success), so the DB layer is invoked with the
				// filtered (empty) tenant list before the schema error is propagated.
				m.indexer.On("UpdateTenants", mock.Anything, mock.Anything, mock.Anything).Return(nil)
			},
			doAfter: func(ms *MockStore) error { return nil },
		},
		{
			name: "UpdateTenant/HasActiveReplicationForShard/true",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_UPDATE_TENANT,
				nil, &cmd.UpdateTenantsRequest{Tenants: []*cmd.Tenant{
					{Name: "T1", Status: models.TenantActivityStatusCOLD},
				}})},
			resp: Response{Error: schema.ErrReplicaMovementInProgress},
			doBefore: func(m *MockStore) {
				doFirst(m)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				ss := &sharding.State{Physical: map[string]sharding.Physical{"T1": {
					Name:           "T1",
					BelongsToNodes: []string{"Node-1"},
					Status:         models.TenantActivityStatusHOT,
				}}, PartitioningEnabled: true}
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
				m.replicationFSM.EXPECT().HasActiveReplicationForShard("C1", "T1").Return(true)
				m.indexer.On("UpdateTenants", mock.Anything, mock.Anything, mock.Anything).Return(nil)
			},
			doAfter: func(ms *MockStore) error {
				want := map[string]sharding.Physical{"T1": {
					Name:           "T1",
					BelongsToNodes: []string{"Node-1"},
					Status:         models.TenantActivityStatusHOT,
				}}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if got := shardingState.Physical; !reflect.DeepEqual(got, want) {
					return fmt.Errorf("physical state want: %v got: %v", want, got)
				}
				return nil
			},
		},
		{
			name: "UpdateTenant/HasActiveReplicationForShard/false",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_UPDATE_TENANT,
				nil, &cmd.UpdateTenantsRequest{Tenants: []*cmd.Tenant{
					{Name: "T1", Status: models.TenantActivityStatusCOLD},
				}})},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				doFirst(m)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				ss := &sharding.State{Physical: map[string]sharding.Physical{"T1": {
					Name:           "T1",
					BelongsToNodes: []string{"Node-1"},
					Status:         models.TenantActivityStatusHOT,
				}}, PartitioningEnabled: true}
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
				m.replicationFSM.EXPECT().HasActiveReplicationForShard("C1", "T1").Return(false)
				m.indexer.On("UpdateTenants", mock.Anything, mock.Anything, mock.Anything).Return(nil)
			},
			doAfter: func(ms *MockStore) error {
				want := map[string]sharding.Physical{"T1": {
					Name:           "T1",
					BelongsToNodes: []string{"Node-1"},
					Status:         models.TenantActivityStatusCOLD,
				}}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if got := shardingState.Physical; !reflect.DeepEqual(got, want) {
					return fmt.Errorf("physical state want: %v got: %v", want, got)
				}
				return nil
			},
		},
		{
			name: "UpdateTenant/Success",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_UPDATE_TENANT,
				nil, &cmd.UpdateTenantsRequest{Tenants: []*cmd.Tenant{
					{Name: "T1", Status: models.TenantActivityStatusCOLD},
					{Name: "T2", Status: models.TenantActivityStatusCOLD},
					{Name: "T3", Status: models.TenantActivityStatusCOLD},
				}})},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				doFirst(m)
				ss := &sharding.State{Physical: map[string]sharding.Physical{"T1": {
					Name:           "T1",
					BelongsToNodes: []string{"THIS"},
					Status:         models.TenantActivityStatusHOT,
				}, "T2": {
					Name:           "T2",
					BelongsToNodes: []string{"THIS"},
					Status:         models.TenantActivityStatusCOLD,
				}, "T3": {
					Name:           "T3",
					BelongsToNodes: []string{"NODE-2"},
					Status:         models.TenantActivityStatusHOT,
				}}, PartitioningEnabled: true}
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
				m.indexer.On("UpdateTenants", mock.Anything, mock.Anything, mock.Anything).Return(nil)
				m.replicationFSM.EXPECT().HasActiveReplicationForShard(Anything, Anything).Return(false)
			},
			doAfter: func(ms *MockStore) error {
				want := map[string]sharding.Physical{"T1": {
					Name:           "T1",
					BelongsToNodes: []string{"THIS"},
					Status:         models.TenantActivityStatusCOLD,
				}, "T2": {
					Name:           "T2",
					BelongsToNodes: []string{"THIS"},
					Status:         models.TenantActivityStatusCOLD,
				}, "T3": {
					Name:           "T3",
					BelongsToNodes: []string{"NODE-2"},
					Status:         models.TenantActivityStatusCOLD,
				}}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if got := shardingState.Physical; !reflect.DeepEqual(got, want) {
					return fmt.Errorf("physical state want: %v got: %v", want, got)
				}
				return nil
			},
		},
		{
			// The DB reports the pre-freeze status back if the freeze aborts, so the
			// schema update must hand the DB update what it recorded.
			name: "UpdateTenant/FreezeHandsPreFreezeStatusToTheDB",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_UPDATE_TENANT,
				nil, &cmd.UpdateTenantsRequest{Tenants: []*cmd.Tenant{
					{Name: "T1", Status: models.TenantActivityStatusFROZEN},
					{Name: "T2", Status: models.TenantActivityStatusFROZEN},
				}})},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				doFirst(m)
				ss := &sharding.State{Physical: map[string]sharding.Physical{"T1": {
					Name:           "T1",
					BelongsToNodes: []string{"THIS"},
					Status:         models.TenantActivityStatusHOT,
				}, "T2": {
					Name:           "T2",
					BelongsToNodes: []string{"THIS"},
					Status:         models.TenantActivityStatusCOLD,
				}}, PartitioningEnabled: true}
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
				preFreezeStatusesSeenByDB = nil
				m.indexer.On("UpdateTenants", mock.Anything, mock.Anything, mock.Anything).
					Run(func(args mock.Arguments) {
						preFreezeStatusesSeenByDB = args.Get(2).(map[string]string)
					}).Return(nil)
				m.replicationFSM.EXPECT().HasActiveReplicationForShard(Anything, Anything).Return(false)
			},
			doAfter: func(ms *MockStore) error {
				want := map[string]string{
					"T1": models.TenantActivityStatusHOT,
					"T2": models.TenantActivityStatusCOLD,
				}
				if !reflect.DeepEqual(preFreezeStatusesSeenByDB, want) {
					return fmt.Errorf("pre-freeze statuses want: %v got: %v", want, preFreezeStatusesSeenByDB)
				}
				return nil
			},
		},
		{
			name:     "DeleteTenant/Unmarshal",
			req:      raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_TENANT, cmd.AddClassRequest{}, nil)},
			resp:     Response{Error: schema.ErrBadRequest},
			doBefore: doFirst,
		},
		{
			name: "DeleteTenant/ClassNotFound",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_TENANT,
				nil, &cmd.DeleteTenantsRequest{Tenants: []string{"T1", "T2"}})},
			resp: Response{Error: schema.ErrSchema},
			doBefore: func(m *MockStore) {
				doFirst(m)
				// No cascade on a failed mutation: the tenants still exist, and
				// flagging their ops would cancel in-flight movements. The strict
				// mock fails this case if DeleteReplicationsByTenants is called.
			},
		},
		{
			name: "DeleteTenant/Success/NoErrorDeletingReplications",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_TENANT,
				nil, &cmd.DeleteTenantsRequest{Tenants: []string{"T1", "T2"}})},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				doFirst(m)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{
						Class: cls, State: &sharding.State{
							Physical: map[string]sharding.Physical{"T1": {}}, PartitioningEnabled: true,
						},
					}, nil),
				})
				m.indexer.On("DeleteTenants", mock.Anything, mock.Anything).Return(nil)
				m.replicationFSM.On("DeleteReplicationsByTenants", mock.Anything, mock.Anything).Return(nil)
			},
			doAfter: func(ms *MockStore) error {
				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if len(shardingState.Physical) != 0 {
					return fmt.Errorf("sharding state mus be empty after deletion")
				}
				return nil
			},
		},
		{
			name: "DeleteTenant/Success/ErrorDeletingReplications",
			req: raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_TENANT,
				nil, &cmd.DeleteTenantsRequest{Tenants: []string{"T1", "T2"}})},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				doFirst(m)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{
						Class: cls, State: &sharding.State{
							Physical: map[string]sharding.Physical{"T1": {}}, PartitioningEnabled: true,
						},
					}, nil),
				})
				m.indexer.On("DeleteTenants", mock.Anything, mock.Anything).Return(nil)
				m.replicationFSM.On("DeleteReplicationsByTenants", mock.Anything, mock.Anything).Return(fmt.Errorf("any error"))
			},
			doAfter: func(ms *MockStore) error {
				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if len(shardingState.Physical) != 0 {
					return fmt.Errorf("sharding state mus be empty after deletion")
				}
				return nil
			},
		},
		{
			name: "DeleteReplicaFromShard/Success/UpdateDB",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_REPLICA_FROM_SHARD, cmd.DeleteReplicaFromShard{Class: "C1", Shard: "T1", TargetNode: "Node-1"}, nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				ss := &sharding.State{Physical: map[string]sharding.Physical{"T1": {
					Name:           "T1",
					BelongsToNodes: []string{"Node-1", "Node-2"},
				}}, ReplicationFactor: 1}
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.indexer.On("DeleteReplicaFromShard", mock.Anything, mock.Anything, mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
			doAfter: func(ms *MockStore) error {
				replicas, err := ms.store.SchemaReader().ShardReplicas("C1", "T1")
				if err != nil {
					return err
				}
				if len(replicas) != 1 {
					return fmt.Errorf("sharding state should have 1 shard for class C1 after deleting a shard")
				}

				return nil
			},
		},
		{
			name: "DeleteReplicaFromShard/Success/NotUpdateDB",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_REPLICA_FROM_SHARD, cmd.DeleteReplicaFromShard{Class: "C1", Shard: "T1", TargetNode: "Node-2"}, nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				ss := &sharding.State{Physical: map[string]sharding.Physical{"T1": {
					Name:           "T1",
					BelongsToNodes: []string{"Node-2", "Node-3"},
				}}, ReplicationFactor: 1}
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
			doAfter: func(ms *MockStore) error {
				replicas, err := ms.store.SchemaReader().ShardReplicas("C1", "T1")
				if err != nil {
					return err
				}
				if len(replicas) != 1 {
					return fmt.Errorf("sharding state should have 1 shard for class C1 after deleting a shard")
				}

				return nil
			},
		},
		{
			name: "DeleteReplicaFromShard/Fail/ClassNotFound",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_REPLICA_FROM_SHARD, cmd.DeleteReplicaFromShard{Class: "C1", Shard: "T1", TargetNode: "Node-2"}, nil)},
			resp: Response{Error: schema.ErrSchema},
		},
		{
			name: "DeleteReplicaFromShard/Fail/ShardNotFound",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_REPLICA_FROM_SHARD, cmd.DeleteReplicaFromShard{Class: "C1", Shard: "T1", TargetNode: "Node-2"}, nil)},
			resp: Response{Error: schema.ErrSchema},
			doBefore: func(m *MockStore) {
				ss := &sharding.State{Physical: map[string]sharding.Physical{"T2": {
					Name:           "T2",
					BelongsToNodes: []string{"Node-2"},
				}}}
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
			doAfter: func(ms *MockStore) error {
				replicas, err := ms.store.SchemaReader().ShardReplicas("C1", "T2")
				if err != nil {
					return err
				}
				if len(replicas) != 1 {
					return fmt.Errorf("sharding state should have 1 shard for class C1")
				}

				return nil
			},
		},
		{
			name: "DeleteReplicaFromShard/Fail/BelowMinimumReplicationFactor/SingleReplica",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_REPLICA_FROM_SHARD, cmd.DeleteReplicaFromShard{Class: "C1", Shard: "T2", TargetNode: "Node-1"}, nil)},
			resp: Response{Error: schema.ErrSchema}, // Expect an error
			doBefore: func(m *MockStore) {
				ss := &sharding.State{
					Physical: map[string]sharding.Physical{"T2": {
						Name:           "T2",
						BelongsToNodes: []string{"Node-1"},
					}},
					PartitioningEnabled: true,
					// ReplicationFactor will be migrated to 1 as the default minimum
				}
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
			doAfter: func(ms *MockStore) error {
				replicas, err := ms.store.SchemaReader().ShardReplicas("C1", "T2")
				if err != nil {
					return err
				}
				if len(replicas) != 1 {
					return fmt.Errorf("sharding state should still have 1 replica for class C1, shard T2")
				}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if shardingState.ReplicationFactor != 1 {
					return fmt.Errorf("replication factor should be 1, got %d", shardingState.ReplicationFactor)
				}

				return nil
			},
		},
		{
			name: "DeleteReplicaFromShard/Success/AboveMinimumReplicationFactor/DefaultReplicationFactor",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_REPLICA_FROM_SHARD, cmd.DeleteReplicaFromShard{Class: "C1", Shard: "T2", TargetNode: "Node-2"}, nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				ss := &sharding.State{
					Physical: map[string]sharding.Physical{"T2": {
						Name:           "T2",
						BelongsToNodes: []string{"Node-1", "Node-2", "Node-3"},
					}},
					PartitioningEnabled: true,
					// ReplicationFactor will be migrated to 1 as the default minimum
				}
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
			doAfter: func(ms *MockStore) error {
				replicas, err := ms.store.SchemaReader().ShardReplicas("C1", "T2")
				if err != nil {
					return err
				}
				if len(replicas) != 2 {
					return fmt.Errorf("sharding state should have 2 replicas after deletion, got %d", len(replicas))
				}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if shardingState.ReplicationFactor != 1 {
					return fmt.Errorf("replication factor should be 1, got %d", shardingState.ReplicationFactor)
				}

				return nil
			},
		},
		{
			name: "DeleteReplicaFromShard/Fail/BelowCustomReplicationFactor",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_REPLICA_FROM_SHARD, cmd.DeleteReplicaFromShard{Class: "C1", Shard: "T2", TargetNode: "Node-2"}, nil)},
			resp: Response{Error: schema.ErrSchema},
			doBefore: func(m *MockStore) {
				ss := &sharding.State{
					Physical: map[string]sharding.Physical{"T2": {
						Name:           "T2",
						BelongsToNodes: []string{"Node-1", "Node-2"},
					}},
					PartitioningEnabled: true,
					ReplicationFactor:   2,
				}
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
			doAfter: func(ms *MockStore) error {
				replicas, err := ms.store.SchemaReader().ShardReplicas("C1", "T2")
				if err != nil {
					return err
				}
				if len(replicas) != 2 {
					return fmt.Errorf("sharding state should still have 2 replicas for class C1, shard T2")
				}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if shardingState.ReplicationFactor != 2 {
					return fmt.Errorf("replication factor should be 2, got %d", shardingState.ReplicationFactor)
				}

				return nil
			},
		},
		{
			name: "DeleteReplicaFromShard/Success/AboveCustomReplicationFactor",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_DELETE_REPLICA_FROM_SHARD, cmd.DeleteReplicaFromShard{Class: "C1", Shard: "T2", TargetNode: "Node-3"}, nil)},
			resp: Response{Error: nil}, // Should succeed
			doBefore: func(m *MockStore) {
				ss := &sharding.State{
					Physical: map[string]sharding.Physical{"T2": {
						Name:           "T2",
						BelongsToNodes: []string{"Node-1", "Node-2", "Node-3", "Node-4"},
					}},
					PartitioningEnabled: true,
					ReplicationFactor:   3,
				}
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
			doAfter: func(ms *MockStore) error {
				replicas, err := ms.store.SchemaReader().ShardReplicas("C1", "T2")
				if err != nil {
					return err
				}
				if len(replicas) != 3 {
					return fmt.Errorf("sharding state should have 3 replicas after deletion, got %d", len(replicas))
				}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if shardingState.ReplicationFactor != 3 {
					return fmt.Errorf("replication factor should be 3, got %d", shardingState.ReplicationFactor)
				}

				return nil
			},
		},
		{
			name: "AddReplicaToShard/Success/UpdateDB",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_REPLICA_TO_SHARD, cmd.AddReplicaToShard{Class: "C1", Shard: "T1", TargetNode: "Node-1"}, nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.indexer.On("AddReplicaToShard", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
			doAfter: func(ms *MockStore) error {
				replicas, err := ms.store.SchemaReader().ShardReplicas("C1", "T1")
				if err != nil {
					return err
				}
				if len(replicas) != 2 {
					return fmt.Errorf("sharding state should have 2 shards for class C1")
				}
				if !slices.Contains(replicas, "THIS") || !slices.Contains(replicas, "Node-1") {
					return fmt.Errorf("replias for coll C1 shard T1 is missing the correct replicas got=%v want=[\"THIS\", \"Node-1\"]", replicas)
				}

				return nil
			},
		},
		{
			name: "AddReplicaToShard/Success/NotUpdateDB",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_REPLICA_TO_SHARD, cmd.AddReplicaToShard{Class: "C1", Shard: "T1", TargetNode: "Node-3"}, nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
			doAfter: func(ms *MockStore) error {
				replicas, err := ms.store.SchemaReader().ShardReplicas("C1", "T1")
				if err != nil {
					return err
				}
				if len(replicas) != 2 {
					return fmt.Errorf("sharding state should have 2 shards for class C1")
				}
				if !slices.Contains(replicas, "THIS") || !slices.Contains(replicas, "Node-3") {
					return fmt.Errorf("replias for coll C1 shard T1 is missing the correct replicas got=%v want=[\"THIS\", \"Node-3\"]", replicas)
				}

				return nil
			},
		},
		{
			name: "AddReplicaToShard/FailClassNotFound",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_REPLICA_TO_SHARD, cmd.AddReplicaToShard{Class: "C1", Shard: "T1", TargetNode: "Node-3"}, nil)},
			resp: Response{Error: schema.ErrSchema},
		},
		{
			name: "AddReplicaToShard/FailShardNotFound",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_REPLICA_TO_SHARD, cmd.AddReplicaToShard{Class: "C1", Shard: "T1000", TargetNode: "Node-3"}, nil)},
			resp: Response{Error: schema.ErrSchema},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
		},
		{
			name: "AddReplicaToShard/FailReplicaAlreadyExists",
			req:  raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_REPLICA_TO_SHARD, cmd.AddReplicaToShard{Class: "C1", Shard: "T1", TargetNode: "THIS"}, nil)},
			resp: Response{Error: schema.ErrSchema},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.store.Apply(&raft.Log{
					Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: cls, State: ss}, nil),
				})
			},
		},
		{
			name: "AddClass/MigrateReplicationFactor/Uninitialized",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: cls,
					State: &sharding.State{
						IndexID: "C1",
						Physical: map[string]sharding.Physical{
							"T1": {
								Name:           "T1",
								BelongsToNodes: []string{"THIS", "THAT"},
								Status:         models.TenantActivityStatusHOT,
							},
						},
						PartitioningEnabled: true,
						// ReplicationFactor intentionally not set (uninitialized)
					},
				},
				nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class == nil {
					return fmt.Errorf("class is missing")
				}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if shardingState == nil {
					return fmt.Errorf("sharding state is missing")
				}

				if shardingState.ReplicationFactor != 1 {
					return fmt.Errorf("replication factor not properly migrated, expected 1, got %d",
						shardingState.ReplicationFactor)
				}

				for tenantName, tenant := range shardingState.Physical {
					if len(tenant.BelongsToNodes) != 2 {
						return fmt.Errorf("tenant %s should have 2 replicas, got %d",
							tenantName, len(tenant.BelongsToNodes))
					}
				}

				return nil
			},
		},
		{
			name: "AddClass/MigrateReplicationFactor/ExplicitZero",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: cls,
					State: &sharding.State{
						IndexID: "C1",
						Physical: map[string]sharding.Physical{
							"T1": {
								Name:           "T1",
								BelongsToNodes: []string{"THIS", "THAT", "ANOTHER"},
								Status:         models.TenantActivityStatusHOT,
							},
						},
						PartitioningEnabled: true,
						ReplicationFactor:   0,
					},
				},
				nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class == nil {
					return fmt.Errorf("class is missing")
				}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if shardingState == nil {
					return fmt.Errorf("sharding state is missing")
				}

				if shardingState.ReplicationFactor != 1 {
					return fmt.Errorf("replication factor not properly migrated, expected 1, got %d",
						shardingState.ReplicationFactor)
				}

				for tenantName, tenant := range shardingState.Physical {
					if len(tenant.BelongsToNodes) != 3 {
						return fmt.Errorf("tenant %s should have 3 replicas, got %d",
							tenantName, len(tenant.BelongsToNodes))
					}
				}

				return nil
			},
		},
		{
			name: "AddClass/MigrateReplicationFactor/Partitioned",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: cls,
					State: &sharding.State{
						IndexID:             "C1",
						Physical:            map[string]sharding.Physical{},
						PartitioningEnabled: true,
						// ReplicationFactor intentionally not set (uninitialized)
					},
				},
				nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class == nil {
					return fmt.Errorf("class is missing")
				}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if shardingState == nil {
					return fmt.Errorf("sharding state is missing")
				}

				if shardingState.ReplicationFactor != 1 {
					return fmt.Errorf("replication factor for partitioned state not properly migrated, expected 1, got %d",
						shardingState.ReplicationFactor)
				}

				if !shardingState.PartitioningEnabled {
					return fmt.Errorf("partitioning should still be enabled")
				}

				return nil
			},
		},
		{
			name: "AddClass/PreserveReplicationFactor/NonDefault",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_ADD_CLASS,
				cmd.AddClassRequest{
					Class: cls,
					State: &sharding.State{
						IndexID: "C1",
						Physical: map[string]sharding.Physical{
							"T1": {
								Name:           "T1",
								BelongsToNodes: []string{"THIS", "THAT"},
								Status:         models.TenantActivityStatusHOT,
							},
						},
						PartitioningEnabled: true,
						ReplicationFactor:   5,
					},
				},
				nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class == nil {
					return fmt.Errorf("class is missing")
				}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if shardingState == nil {
					return fmt.Errorf("sharding state is missing")
				}

				if shardingState.ReplicationFactor != 5 {
					return fmt.Errorf("non-default replication factor not preserved, expected 5, got %d",
						shardingState.ReplicationFactor)
				}

				return nil
			},
		},
		{
			name: "RestoreClass/MigrateReplicationFactor/Uninitialized",
			req: raft.Log{Data: cmdAsBytes("C1",
				cmd.ApplyRequest_TYPE_RESTORE_CLASS,
				cmd.AddClassRequest{
					Class: cls,
					State: &sharding.State{
						IndexID: "C1",
						Physical: map[string]sharding.Physical{
							"T1": {
								Name:           "T1",
								BelongsToNodes: []string{"THIS", "THAT"},
								Status:         models.TenantActivityStatusHOT,
							},
						},
						PartitioningEnabled: true,
						// ReplicationFactor intentionally not set (uninitialized)
					},
				},
				nil)},
			resp: Response{Error: nil},
			doBefore: func(m *MockStore) {
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("RestoreClassDir", cls.Class).Return(nil)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
			},
			doAfter: func(ms *MockStore) error {
				class := ms.store.SchemaReader().ReadOnlyClass("C1")
				if class == nil {
					return fmt.Errorf("class is missing")
				}

				shardingState, err := readShardingState(ms.store.SchemaReader(), "C1")
				require.Nil(t, err)
				if shardingState == nil {
					return fmt.Errorf("sharding state is missing")
				}

				if shardingState.ReplicationFactor != 1 {
					return fmt.Errorf("replication factor not properly migrated during restore, expected 1, got %d",
						shardingState.ReplicationFactor)
				}

				return nil
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := NewMockStore(t, "Node-1", 9091)
			store := m.Store(tc.doBefore)
			ret := store.Apply(&tc.req)
			resp, ok := ret.(Response)
			if !ok {
				t.Errorf("%s: response has wrong type", tc.name)
			}
			if got, want := resp.Error, tc.resp.Error; want != nil {
				if !errors.Is(resp.Error, tc.resp.Error) {
					t.Errorf("%s: error want: %v got: %v", tc.name, want, got)
				}
			} else if got != nil {
				t.Errorf("%s: error want: nil got: %v", tc.name, got)
			}
			if tc.doAfter != nil {
				if err := tc.doAfter(&m); err != nil {
					t.Errorf("%s check updates: %v", tc.name, err)
				}
				m.indexer.AssertExpectations(t)
				m.parser.AssertExpectations(t)
				m.replicationFSM.AssertExpectations(t)
			}
		})
	}
}

func TestStoreMetrics(t *testing.T) {
	t.Run("store_apply_duration", func(t *testing.T) {
		doBefore := func(m *MockStore) {
			m.indexer.On("AddClass", mock.Anything).Return(nil)
			m.parser.On("ParseClass", mock.Anything).Return(nil)
			m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		}
		nodeID := t.Name()
		cls := &models.Class{Class: "C1", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}
		ss := &sharding.State{Physical: map[string]sharding.Physical{"T1": {
			Name:           "T1",
			BelongsToNodes: []string{"THIS"},
		}, "T2": {
			Name:           "T2",
			BelongsToNodes: []string{"THIS"},
		}}}
		ms := NewMockStore(t, nodeID, 9092)
		store := ms.Store(doBefore)
		m := dto.Metric{}
		applyDuration, err := store.metrics.applyDuration.GetMetricWithLabelValues(
			cmd.ApplyRequest_TYPE_ADD_CLASS.String())
		require.NoError(t, err)
		require.NoError(t, applyDuration.(prometheus.Histogram).Write(&m))
		// before
		assert.Equal(t, 0, int(*m.Histogram.SampleCount))
		store.Apply(
			&raft.Log{
				Data: cmdAsBytes("CI",
					cmd.ApplyRequest_TYPE_ADD_CLASS,
					cmd.AddClassRequest{Class: cls, State: ss}, nil),
			},
		)
		// after
		require.NoError(t, applyDuration.(prometheus.Histogram).Write(&m))
		assert.Equal(t, 1, int(*m.Histogram.SampleCount))
		assert.Equal(t, 0, int(testutil.ToFloat64(store.metrics.applyFailures)))
	})
	t.Run("fsm_last_applied_index", func(t *testing.T) {
		appliedIndex := 34 // after successful apply, this node should have 34 as last applied index metric

		doBefore := func(m *MockStore) {
			m.indexer.On("AddClass", mock.Anything).Return(nil)
			m.parser.On("ParseClass", mock.Anything).Return(nil)
			m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		}
		nodeID := t.Name()
		cls := &models.Class{Class: "C1", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}
		ss := &sharding.State{Physical: map[string]sharding.Physical{"T1": {
			Name:           "T1",
			BelongsToNodes: []string{"THIS"},
		}, "T2": {
			Name:           "T2",
			BelongsToNodes: []string{"THIS"},
		}}}
		ms := NewMockStore(t, nodeID, 9092)
		store := ms.Store(doBefore)

		// before
		require.Equal(t, 0, int(testutil.ToFloat64(store.metrics.fsmLastAppliedIndex)))
		require.Equal(t, 0, int(testutil.ToFloat64(store.metrics.raftLastAppliedIndex)))

		store.Apply(
			&raft.Log{
				Index: uint64(appliedIndex),
				Data: cmdAsBytes("CI",
					cmd.ApplyRequest_TYPE_ADD_CLASS,
					cmd.AddClassRequest{Class: cls, State: ss}, nil),
			},
		)
		// after
		require.Equal(t, appliedIndex, int(testutil.ToFloat64(store.metrics.fsmLastAppliedIndex)))
		require.Equal(t, appliedIndex, int(testutil.ToFloat64(store.metrics.raftLastAppliedIndex)))
	})

	t.Run("last_applied_index on Configuration LogType", func(t *testing.T) {
		appliedIndex := 34 // after successful apply, this node should have 34 as last applied index metric

		doBefore := func(m *MockStore) {
			m.indexer.On("AddClass", mock.Anything).Return(nil)
			m.parser.On("ParseClass", mock.Anything).Return(nil)
			m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		}
		nodeID := t.Name()

		ms := NewMockStore(t, nodeID, 9092)
		store := ms.Store(doBefore)

		// before
		require.Equal(t, 0, int(testutil.ToFloat64(store.metrics.fsmLastAppliedIndex)))
		require.Equal(t, 0, int(testutil.ToFloat64(store.metrics.raftLastAppliedIndex)))

		store.StoreConfiguration(uint64(appliedIndex), raft.Configuration{})

		// after
		require.Equal(t, 0, int(testutil.ToFloat64(store.metrics.fsmLastAppliedIndex))) // fsm index should staty the same because it counts non-config commands.
		require.Equal(t, appliedIndex, int(testutil.ToFloat64(store.metrics.raftLastAppliedIndex)))
	})

	t.Run("apply_failures", func(t *testing.T) {
		doBefore := func(m *MockStore) {
			m.indexer.On("AddClass", mock.Anything).Return(nil)
			m.parser.On("ParseClass", mock.Anything).Return(nil)
			m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		}

		nodeID := t.Name()
		ms := NewMockStore(t, nodeID, 9092)
		store := ms.Store(doBefore)

		// before
		require.Equal(t, 0, int(testutil.ToFloat64(store.metrics.applyFailures)))

		// this apply will trigger failure with BadRequest as we pass empty (nil) AddClassRequest.
		store.Apply(
			&raft.Log{Data: cmdAsBytes("C1", cmd.ApplyRequest_TYPE_ADD_CLASS,
				nil, &cmd.AddTenantsRequest{})},
		)
		// after
		require.Equal(t, 1, int(testutil.ToFloat64(store.metrics.applyFailures)))
	})
}

func TestStoreDBLoadProgressFields(t *testing.T) {
	tests := []struct {
		name     string
		progress func() *db.StartupProgressSnapshot
		want     logrus.Fields
	}{
		{
			name:     "no progress source returns nil",
			progress: nil,
			want:     nil,
		},
		{
			name:     "no shards to load returns nil",
			progress: func() *db.StartupProgressSnapshot { return &db.StartupProgressSnapshot{Loaded: 0, Total: 0} },
			want:     nil,
		},
		{
			name:     "negative total returns nil",
			progress: func() *db.StartupProgressSnapshot { return &db.StartupProgressSnapshot{Loaded: 0, Total: -1} },
			want:     nil,
		},
		{
			name:     "nothing loaded yet",
			progress: func() *db.StartupProgressSnapshot { return &db.StartupProgressSnapshot{Loaded: 0, Total: 10} },
			want:     logrus.Fields{"shards_loaded": int64(0), "shards_total": int64(10), "progress": "0%"},
		},
		{
			name:     "partial progress rounds to whole percent",
			progress: func() *db.StartupProgressSnapshot { return &db.StartupProgressSnapshot{Loaded: 1, Total: 3} },
			want:     logrus.Fields{"shards_loaded": int64(1), "shards_total": int64(3), "progress": "33%"},
		},
		{
			name:     "partial progress",
			progress: func() *db.StartupProgressSnapshot { return &db.StartupProgressSnapshot{Loaded: 3, Total: 10} },
			want:     logrus.Fields{"shards_loaded": int64(3), "shards_total": int64(10), "progress": "30%"},
		},
		{
			name:     "fully loaded",
			progress: func() *db.StartupProgressSnapshot { return &db.StartupProgressSnapshot{Loaded: 10, Total: 10} },
			want:     logrus.Fields{"shards_loaded": int64(10), "shards_total": int64(10), "progress": "100%"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := &Store{cfg: Config{DBLoadProgress: tt.progress}}
			assert.Equal(t, tt.want, st.dbLoadProgressFields())
		})
	}
}

// TestStoreDBLoadProgressFieldsRecomputesPerCall pins that each call re-reads
// the progress source. The schema arrives from RAFT while the shards are still
// loading, so a value read once would describe the pre-schema state for the
// whole load.
func TestStoreDBLoadProgressFieldsRecomputesPerCall(t *testing.T) {
	var calls int64
	st := &Store{cfg: Config{DBLoadProgress: func() *db.StartupProgressSnapshot {
		calls++
		return &db.StartupProgressSnapshot{Loaded: calls, Total: 10}
	}}}

	assert.Equal(t, "10%", st.dbLoadProgressFields()["progress"])
	assert.Equal(t, "20%", st.dbLoadProgressFields()["progress"])
	assert.Equal(t, int64(2), calls)
}

// TestStoreReloadDBFromSchemaReportsProgressDuringReload pins that the reload is
// bracketed by the progress tracker. The snapshot-path reload runs inside
// raft.NewRaft, before WaitToRestoreDB starts its heartbeat, so a tracker
// started any later reports nothing for that whole phase.
func TestStoreReloadDBFromSchemaReportsProgressDuringReload(t *testing.T) {
	t.Parallel()

	ms := NewMockStore(t, t.Name(), 9092)
	logHook := logrustest.NewLocal(ms.logger)
	logged := func(msg string) bool {
		for _, e := range logHook.AllEntries() {
			if e.Message == msg {
				return true
			}
		}
		return false
	}

	ms.store.cfg.DBLoadProgress = func() *db.StartupProgressSnapshot {
		return &db.StartupProgressSnapshot{Loaded: 3, Total: 10}
	}

	st := ms.Store(func(m *MockStore) {
		// TriggerSchemaUpdateCallbacks runs inside the reload. Holding it open
		// until the tracker has logged proves the sampling happens while the
		// reload is in flight, not after.
		m.indexer.On("TriggerSchemaUpdateCallbacks").Run(func(mock.Arguments) {
			if !tryNTimesWithWait(3000, 10*time.Millisecond, func() bool {
				return logged("loading local DB from schema")
			}) {
				t.Error("no progress logged while the reload was in flight")
			}
		}).Return()
	})

	st.reloadDBFromSchema()

	require.True(t, st.dbLoaded.Load())
	require.True(t, logged("local DB loaded from schema"))
	for _, e := range logHook.AllEntries() {
		if e.Message == "local DB loaded from schema" {
			assert.Equal(t, "30%", e.Data["progress"])
		}
	}
}

type MockStore struct {
	indexer        *fakes.MockSchemaExecutor
	parser         *fakes.MockParser
	logger         *logrus.Logger
	cfg            Config
	store          *Store
	replicationFSM *schema.MockreplicationFSM
}

// tweaks edit the config before NewFSM reads it, e.g. to set DistributedTaskConflictDetectors.
func NewMockStore(t *testing.T, nodeID string, raftPort int, tweaks ...func(*Config)) MockStore {
	indexer := fakes.NewMockSchemaExecutor()
	parser := fakes.NewMockParser()
	logger, _ := logrustest.NewNullLogger()
	ms := MockStore{
		indexer: indexer,
		parser:  parser,
		logger:  logger,
		cfg: Config{
			WorkDir:                t.TempDir(),
			NodeID:                 nodeID,
			Host:                   "localhost",
			RaftPort:               raftPort,
			Voter:                  true,
			BootstrapExpect:        1,
			HeartbeatTimeout:       1 * time.Second,
			ElectionTimeout:        1 * time.Second,
			SnapshotInterval:       2 * time.Second,
			SnapshotThreshold:      125,
			DB:                     indexer,
			Parser:                 parser,
			NodeSelector:           mocks.NewMockNodeSelector("localhost"),
			Logger:                 logger,
			ConsistencyWaitTimeout: time.Millisecond * 50,
			NamespacesController:   usecasesNamespaces.NewController(logger),
			TelemetryEnabled:       true,
		},
		replicationFSM: schema.NewMockreplicationFSM(t),
	}
	for _, tweak := range tweaks {
		tweak(&ms.cfg)
	}

	s := NewFSM(ms.cfg, nil, prometheus.NewPedanticRegistry())
	s.schemaManager.SetReplicationFSM(ms.replicationFSM)
	ms.store = &s
	return ms
}

func (m *MockStore) Store(doBefore func(*MockStore)) *Store {
	if doBefore != nil {
		doBefore(m)
	}
	return m.store
}

// Runs the provided function `predicate` up to `n` times, sleeping `sleepDuration` between each
// function call until `f` returns true or returns false if all `n` calls return false.
// Useful in tests which require an unknown but bounded delay where the component under test has
// a way to indicate when it's ready to proceed.
func tryNTimesWithWait(n int, sleepDuration time.Duration, predicate func() bool) bool {
	for i := 0; i < n; i++ {
		if predicate() {
			return true
		}
		time.Sleep(sleepDuration)
	}
	return false
}

func cmdAsBytes(class string,
	cmdType cmd.ApplyRequest_Type,
	jsonSubCmd interface{},
	rpcSubCmd protoreflect.ProtoMessage,
) []byte {
	var (
		subData []byte
		err     error
	)
	if rpcSubCmd != nil {
		subData, err = gproto.Marshal(rpcSubCmd)
		if err != nil {
			panic("proto.Marshal: " + err.Error())
		}
	} else if jsonSubCmd != nil {
		subData, err = json.Marshal(jsonSubCmd)
		if err != nil {
			panic("json.Marshal( " + err.Error())
		}
	}

	cmd := cmd.ApplyRequest{
		Type:       cmdType,
		Class:      class,
		SubCommand: subData,
	}
	data, err := gproto.Marshal(&cmd)
	if err != nil {
		panic(err)
	}

	return data
}

// TestStoreWaitToRestoreDBAnnouncesOnce pins that the wait is reported as a
// phase, not a heartbeat. Progress belongs to trackDBLoadProgress: on a restart
// into a live cluster the waiter is still waiting while the load runs, so a
// per-tick line here would report the same startup twice.
func TestStoreWaitToRestoreDBAnnouncesOnce(t *testing.T) {
	t.Parallel()

	ms := NewMockStore(t, t.Name(), utils.MustGetFreeTCPPort())
	logHook := logrustest.NewLocal(ms.logger)
	st := ms.store

	countMsg := func(msg string) int {
		n := 0
		for _, e := range logHook.AllEntries() {
			if e.Message == msg {
				n++
			}
		}
		return n
	}

	done := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(done)
		_ = st.WaitToRestoreDB(context.Background(), 10*time.Millisecond, make(chan struct{}))
	}, ms.logger)

	require.True(t, tryNTimesWithWait(200, 10*time.Millisecond, func() bool {
		return countMsg("waiting for database to be restored") > 0
	}), "the waiter must announce itself while the DB is not loaded")

	// Many further ticks pass at 10ms; none of them may add another line.
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, 1, countMsg("waiting for database to be restored"),
		"announced once, not once per tick")

	st.dbLoaded.Store(true)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WaitToRestoreDB did not return once dbLoaded flipped")
	}
}

const (
	exclusionCollection = "Movies"
	exclusionNamespace  = "reindex"
)

var exclusionMovement = &cmd.ReplicationReplicateShardRequest{
	Version: cmd.ReplicationCommandVersionV0, Uuid: "00000000-0000-0000-0000-000000000001",
	SourceCollection: exclusionCollection, SourceShard: "shard1",
	SourceNode: "node1", TargetNode: "node2", TransferType: cmd.COPY.String(),
}

func exclusionStore(t *testing.T) *Store {
	t.Helper()
	return NewMockStore(t, "node1", 0, func(c *Config) {
		c.DistributedTaskConflictDetectors = map[string]distributedtask.ConflictDetector{
			exclusionNamespace: decodeCollection(namesExclusionCollection),
		}
	}).store
}

func namesExclusionCollection([]byte) (string, bool) { return exclusionCollection, true }

type collectionHeader string

func (h collectionHeader) Collection() string                   { return string(h) }
func (h collectionHeader) VisiblePayload([]byte) map[string]any { return nil }

// decodeCollection is a detector that only supplies headers, refusing nothing.
type decodeCollection func([]byte) (string, bool)

func (d decodeCollection) CheckConflict(distributedtask.TaskHeader, []byte, []*distributedtask.Task) error {
	return nil
}

func (d decodeCollection) DecodeHeader(payload []byte) (distributedtask.TaskHeader, error) {
	if collection, ok := d(payload); ok {
		return collectionHeader(collection), nil
	}
	return nil, errors.New("unreadable payload")
}

func (d decodeCollection) DecodeCollection(payload []byte) (string, error) {
	if collection, ok := d(payload); ok {
		return collection, nil
	}
	return "", errors.New("unreadable payload")
}

func exclusionMovementCommand(t *testing.T) *cmd.ApplyRequest {
	t.Helper()
	sub, err := json.Marshal(exclusionMovement)
	require.NoError(t, err)
	return &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_REPLICATION_REPLICATE, SubCommand: sub}
}

func exclusionTaskCommand(t *testing.T, namespace string) *cmd.ApplyRequest {
	t.Helper()
	sub, err := json.Marshal(&cmd.AddDistributedTaskRequest{
		Namespace: namespace, Id: "task1", UnitIds: []string{"unit1"},
		SubmittedAtUnixMillis: time.Now().UnixMilli(),
	})
	require.NoError(t, err)
	return &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DISTRIBUTED_TASK_ADD, SubCommand: sub}
}

func seedExclusionTask(t *testing.T, s *Store) {
	t.Helper()
	require.NoError(t, s.distributedTasksManager.AddTask(exclusionTaskCommand(t, exclusionNamespace), 1))
}

func seedExclusionMovement(t *testing.T, s *Store) {
	t.Helper()
	require.NoError(t, s.replicationManager.GetReplicationFSM().Replicate(1, exclusionMovement))
}

// openExclusionStore opens a single-node raft, so the admitted submit really applies and the other one's check can see it.
func openExclusionStore(t *testing.T) *Store {
	t.Helper()
	srv, _ := newBarrierTestStore(t, func(c *Config) {
		c.DistributedTaskConflictDetectors = map[string]distributedtask.ConflictDetector{
			exclusionNamespace: decodeCollection(namesExclusionCollection),
		}
	})

	// Manager.Replicate validates against the schema, so the class must place shard1 on node1.
	addClass, err := json.Marshal(cmd.AddClassRequest{
		Class: &models.Class{Class: exclusionCollection, MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: false}},
		State: &sharding.State{Physical: map[string]sharding.Physical{
			exclusionMovement.SourceShard: {BelongsToNodes: []string{exclusionMovement.SourceNode}},
		}},
	})
	require.NoError(t, err)
	require.NoError(t, srv.store.schemaManager.AddClass(&cmd.ApplyRequest{
		Type: cmd.ApplyRequest_TYPE_ADD_CLASS, Class: exclusionCollection, SubCommand: addClass,
	}, srv.store.cfg.NodeID, true, false))
	return srv.store
}

// Without Store.Execute's per-collection lock both submits can pass admitTaskOrMovement before either applies.
func TestExecute_ConcurrentSubmitsAdmitOnlyOne(t *testing.T) {
	s := openExclusionStore(t)
	commands := []*cmd.ApplyRequest{
		exclusionMovementCommand(t),
		exclusionTaskCommand(t, exclusionNamespace),
	}

	errs := make([]error, len(commands))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, command := range commands {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			<-start
			_, errs[i] = s.Execute(command)
		}, s.log)
	}
	close(start)
	wg.Wait()

	admitted := 0
	for _, err := range errs {
		if err == nil {
			admitted++
			continue
		}
		require.True(t, errors.Is(err, replicationTypes.ErrMovementBlockedByTask) ||
			errors.Is(err, distributedtask.ErrTaskBlockedByReplicaMovement),
			"the loser must be refused by the exclusion, got: %v", err)
	}
	require.Equal(t, 1, admitted,
		"both submits were admitted, so the check ran against state the other one had not committed yet")
}

func TestAdmitPropose_ReindexAndMovementExcludeEachOther(t *testing.T) {
	movement := exclusionMovementCommand
	reindexTask := func(t *testing.T) *cmd.ApplyRequest { return exclusionTaskCommand(t, exclusionNamespace) }
	unregisteredTask := func(t *testing.T) *cmd.ApplyRequest { return exclusionTaskCommand(t, "other") }
	// ErrPermanentRejection lets a follower recover the sentinel after the gRPC hop, so it still answers 409.
	taskRefused := []error{distributedtask.ErrTaskBlockedByReplicaMovement, distributedtask.ErrPermanentRejection}

	for _, tc := range []struct {
		name     string
		seed     func(*testing.T, *Store)
		command  func(*testing.T) *cmd.ApplyRequest
		wantErrs []error
	}{
		{name: "a movement is admitted when no task runs", command: movement},
		{
			name: "a task is refused while a movement runs on the collection", command: reindexTask,
			seed: seedExclusionMovement, wantErrs: taskRefused,
		},
		{name: "a task is admitted when no movement runs", command: reindexTask},
		{
			name:    "a task in a namespace with no collection extractor is admitted",
			command: unregisteredTask, seed: seedExclusionMovement,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := exclusionStore(t)
			if tc.seed != nil {
				tc.seed(t, s)
			}

			command := tc.command(t)
			collection, task, err := s.taskOrMovementCollection(command)
			require.NoError(t, err)

			err = s.admitPropose(command, collection, task)
			if len(tc.wantErrs) == 0 {
				require.NoError(t, err)
				return
			}
			for _, want := range tc.wantErrs {
				require.ErrorIs(t, err, want)
			}
			require.Contains(t, err.Error(), exclusionCollection,
				"the refusal must name the collection the operator has to wait on")
		})
	}
}

// The deadline branch decides three things from one wakeup, and all three were wrong at some
// point: it must re-read the applied index rather than trust the last tick, must not report a
// gap it did not measure, and must not file a caller that went away under the outcome that
// means the FSM was slow.
func TestStoreWaitForAppliedIndexDeadlineBranch(t *testing.T) {
	newStore := func(t *testing.T, waitTimeout time.Duration) (*Store, prometheus.Histogram) {
		t.Helper()
		logger, _ := logrustest.NewNullLogger()
		m := newStoreMetrics(t.Name(), prometheus.NewPedanticRegistry())
		return &Store{
			log:     logger,
			metrics: m,
			cfg:     Config{ConsistencyWaitTimeout: waitTimeout},
		}, m.waitForIndexGap
	}

	gapCount := func(t *testing.T, h prometheus.Histogram) uint64 {
		t.Helper()
		var m dto.Metric
		require.NoError(t, h.(prometheus.Metric).Write(&m))
		return m.Histogram.GetSampleCount()
	}

	t.Run("a caller that goes away is canceled, not a deadline", func(t *testing.T) {
		st, gap := newStore(t, time.Minute)
		st.lastAppliedIndex.Store(5)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := st.WaitForAppliedIndex(ctx, 10*time.Millisecond, 10)
		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, clusterTypes.ErrDeadlineExceeded,
			"a disconnect must not land in the series that means the FSM was slow")
		require.Zero(t, gapCount(t, gap),
			"no gap was measured, so none may be reported")
	})

	t.Run("an exhausted budget is a deadline, and reports its gap", func(t *testing.T) {
		st, gap := newStore(t, 20*time.Millisecond)
		st.lastAppliedIndex.Store(5)

		err := st.WaitForAppliedIndex(context.Background(), time.Hour, 10)
		require.ErrorIs(t, err, clusterTypes.ErrDeadlineExceeded)
		require.EqualValues(t, 1, gapCount(t, gap))
	})

	t.Run("catching up between the last tick and the deadline still succeeds", func(t *testing.T) {
		st, gap := newStore(t, 40*time.Millisecond)
		st.lastAppliedIndex.Store(5)

		// The ticker never fires, so the only read of the index is the deadline branch's own.
		// Trusting the value sampled before the loop would fail a wait that has caught up.
		go func() {
			time.Sleep(10 * time.Millisecond)
			st.lastAppliedIndex.Store(10)
		}()

		require.NoError(t, st.WaitForAppliedIndex(context.Background(), time.Hour, 10))
		require.Zero(t, gapCount(t, gap), "a wait that caught up has no gap to report")
	})
}

func TestAdmitPropose_TaskBuiltAgainstOtherReplicas(t *testing.T) {
	// placement is the sharding state the leader reads when it admits the task. Each case's taskReplicas stands for units built from an earlier read.
	placement := map[string]sharding.Physical{
		"shard1": {BelongsToNodes: []string{"node1", "node2"}},
		"shard2": {BelongsToNodes: []string{"node1"}},
	}

	for _, tc := range []struct {
		name         string
		taskReplicas map[string][]string
		unplaced     bool
		collection   string
		wantRefused  bool
	}{
		{name: "units without a shard are not checked", taskReplicas: map[string][]string{"shard3": {"node1"}}, unplaced: true},
		{name: "matching replicas are admitted", taskReplicas: map[string][]string{"shard1": {"node2", "node1"}, "shard2": {"node1"}}},
		{name: "a subset of shards with matching replicas is admitted", taskReplicas: map[string][]string{"shard2": {"node1"}}},
		{name: "a replica added after the payload was built is refused", taskReplicas: map[string][]string{"shard1": {"node1"}}, wantRefused: true},
		{name: "a replica removed after the payload was built is refused", taskReplicas: map[string][]string{"shard2": {"node1", "node2"}}, wantRefused: true},
		{name: "a shard deleted after the payload was built is refused", taskReplicas: map[string][]string{"shard3": {"node1"}}, wantRefused: true},
		{name: "one stale shard among several is still refused", taskReplicas: map[string][]string{"shard1": {"node1"}, "shard2": {"node1"}}, wantRefused: true},
		{name: "a collection deleted after the payload was built is refused", taskReplicas: map[string][]string{"shard1": {"node1"}}, collection: "Deleted", wantRefused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := replicasAdmissionStore(t, placement)
			payload := replicasPayload{Collection: exclusionCollection}
			if tc.collection != "" {
				payload.Collection = tc.collection
			}
			payloadBytes, err := json.Marshal(payload)
			require.NoError(t, err)
			var specs []*cmd.UnitSpec
			for shard, nodes := range tc.taskReplicas {
				for _, node := range nodes {
					spec := &cmd.UnitSpec{Id: shard + "__" + node, Node: node}
					if !tc.unplaced {
						spec.Shard = shard
					}
					specs = append(specs, spec)
				}
			}
			sub, err := json.Marshal(&cmd.AddDistributedTaskRequest{Namespace: exclusionNamespace, Id: "task1", Payload: payloadBytes, UnitSpecs: specs})
			require.NoError(t, err)
			req := &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DISTRIBUTED_TASK_ADD, SubCommand: sub}

			// Execute's own sequence, so the check sees the task as decoded from the proposal.
			collection, task, err := s.taskOrMovementCollection(req)
			require.NoError(t, err)
			err = s.admitPropose(req, collection, task)
			if !tc.wantRefused {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, distributedtask.ErrTaskReplicasChanged)
			// ErrPermanentRejection lets a follower recover the sentinel after the gRPC hop, so it still answers 409.
			require.ErrorIs(t, err, distributedtask.ErrPermanentRejection)
		})
	}
}

type replicasPayload struct {
	Collection string
}

func replicasAdmissionStore(t *testing.T, placement map[string]sharding.Physical) *Store {
	t.Helper()
	m := NewMockStore(t, "node1", 0, func(c *Config) {
		c.DistributedTaskConflictDetectors = map[string]distributedtask.ConflictDetector{
			exclusionNamespace: decodeCollection(func(payload []byte) (string, bool) {
				var p replicasPayload
				err := json.Unmarshal(payload, &p)
				return p.Collection, err == nil
			}),
		}
	})
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	addClass, err := json.Marshal(cmd.AddClassRequest{
		Class: &models.Class{Class: exclusionCollection},
		State: &sharding.State{
			Physical: placement,
			Virtual:  []sharding.Virtual{{Name: "v1", AssignedToPhysical: "shard1"}},
		},
	})
	require.NoError(t, err)
	require.NoError(t, m.store.schemaManager.AddClass(&cmd.ApplyRequest{
		Type: cmd.ApplyRequest_TYPE_ADD_CLASS, Class: exclusionCollection, SubCommand: addClass,
	}, m.store.cfg.NodeID, true, false))
	return m.store
}

// Store.Execute refuses a task submitted while a tenant delete, tenant deactivation or class delete on its class is
// appended but not yet applied. Admitted, the task would carry a unit for a tenant it cannot reindex.
func TestExecute_TenantChangeDuringSubmitRefusesTheTask(t *testing.T) {
	deleteT2, err := gproto.Marshal(&cmd.DeleteTenantsRequest{Tenants: []string{"t2"}})
	require.NoError(t, err)
	deactivateT2, err := gproto.Marshal(&cmd.UpdateTenantsRequest{
		Tenants: []*cmd.Tenant{{Name: "t2", Status: models.TenantActivityStatusCOLD}},
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		name         string
		change       *cmd.ApplyRequest
		metadataOnly bool
		wantErr      error
	}{
		{name: "delete", change: &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_TENANT, Class: "Books", SubCommand: deleteT2}, wantErr: distributedtask.ErrTaskReplicasChanged},
		{name: "deactivate", change: &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_UPDATE_TENANT, Class: "Books", SubCommand: deactivateT2}, wantErr: distributedtask.ErrTaskTenantsNotHot},
		{name: "delete names the class in another case", change: &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: "BOOKS"}, metadataOnly: true, wantErr: distributedtask.ErrTaskReplicasChanged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const class = "Books"
			s, m := reindexTenantsStore(t, func(c *Config) { c.MetadataOnlyVoters = tc.metadataOnly })
			held, release := holdCall(t, m.replicationFSM.On("DeleteReplicationsByCollection", heldClass))

			var wg sync.WaitGroup
			var holdErr, changeErr, taskErr error
			execute := func(req *cmd.ApplyRequest, errp *error) {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, *errp = s.Execute(req)
				}()
			}

			execute(&cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: heldClass}, &holdErr)
			waitHeld(t, held)
			appended := settledLogIndex(t, s) + 1
			execute(tc.change, &changeErr)
			require.Eventually(t, func() bool { return s.raft.Load().LastIndex() >= appended },
				10*time.Second, time.Millisecond, "the change was never appended")

			execute(reindexTitleTaskCmd(t, class), &taskErr)
			// Release once the task is appended, or once it waits behind the change's read lock.
			require.Eventually(t, func() bool {
				return s.raft.Load().LastIndex() > appended || lockRefs(s.taskMovementLocks, classLockKey(class)) > 1
			}, 10*time.Second, time.Millisecond, "the task submit never reached the collection lock")
			release()
			wg.Wait()

			require.NoError(t, holdErr)
			require.NoError(t, changeErr)
			require.ErrorIs(t, taskErr, tc.wantErr,
				"the task was admitted with a unit for a tenant changed during its submit")
			require.False(t, s.distributedTasksManager.HasActiveTaskForCollection(class))
		})
	}
}

// A tenant add, property add, tenant delete, tenant update or class delete naming a class that does not exist leaves
// no entry in tenantAddLocks, propertyAddLocks or taskMovementLocks.
func TestExecute_ChangeOnUnknownClassLeavesNoLock(t *testing.T) {
	s, _ := reindexTenantsStore(t)
	s.schemaManager.SetTenantLimit(func() int { return 100 }, nil)
	addT3, err := gproto.Marshal(&cmd.AddTenantsRequest{
		ClusterNodes: []string{s.cfg.NodeID},
		Tenants:      []*cmd.Tenant{{Name: "t3", Status: models.TenantActivityStatusHOT}},
	})
	require.NoError(t, err)
	addProp, err := json.Marshal(&cmd.AddPropertyRequest{
		Properties: []*models.Property{{Name: "title", DataType: []string{"text"}}},
	})
	require.NoError(t, err)
	deleteT2, err := gproto.Marshal(&cmd.DeleteTenantsRequest{Tenants: []string{"t2"}})
	require.NoError(t, err)
	updateT2, err := gproto.Marshal(&cmd.UpdateTenantsRequest{
		Tenants: []*cmd.Tenant{{Name: "t2", Status: models.TenantActivityStatusCOLD}},
	})
	require.NoError(t, err)

	for i := range 50 {
		class := fmt.Sprintf("Missing%d", i)
		_, _ = s.Execute(&cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_ADD_TENANT, Class: class, SubCommand: addT3})
		_, _ = s.Execute(&cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_ADD_PROPERTY, Class: class, SubCommand: addProp})
		_, _ = s.Execute(&cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_TENANT, Class: class, SubCommand: deleteT2})
		_, _ = s.Execute(&cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_UPDATE_TENANT, Class: class, SubCommand: updateT2})
		_, _ = s.Execute(&cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: class})
	}
	require.Zero(t, lockEntries(s.tenantAddLocks), "tenantAddLocks")
	require.Zero(t, lockEntries(s.propertyAddLocks), "propertyAddLocks")
	require.Zero(t, lockEntries(s.taskMovementLocks), "taskMovementLocks")
}

// A tenant or property add naming a class nobody is creating appends no barrier before its own entry.
func TestExecute_AddOnMissingClassAppendsNoBarrier(t *testing.T) {
	addProp, err := json.Marshal(&cmd.AddPropertyRequest{
		Properties: []*models.Property{{Name: "title", DataType: []string{"text"}}},
	})
	require.NoError(t, err)

	for _, req := range []*cmd.ApplyRequest{
		addTenantsCmd(t, "Missing", "alice"),
		{Type: cmd.ApplyRequest_TYPE_ADD_PROPERTY, Class: "Missing", SubCommand: addProp},
	} {
		t.Run(req.Type.String(), func(t *testing.T) {
			s, _ := reindexTenantsStore(t)
			require.NoError(t, s.waitLeaderFSMCaughtUp())
			before := settledLogIndex(t, s)
			_, _ = s.Execute(req)

			for i := before + 1; i <= s.raft.Load().LastIndex(); i++ {
				var entry raft.Log
				require.NoError(t, s.logCache.GetLog(i, &entry))
				require.NotEqual(t, raft.LogBarrier, entry.Type, "a barrier was appended at index %d", i)
			}
		})
	}
}

// A case variant of a tenant whose create is appended but unapplied is refused before it is appended.
func TestExecute_TenantCaseVariantCreatesAdmitOnlyOne(t *testing.T) {
	s, m := tenantCaseStore(t)
	release := stallFSM(t, s, m)

	appended := settledLogIndex(t, s) + 1
	first := executeAsync(t, s, addTenantsCmd(t, tenantCaseClass, "Alice"))
	awaitAppended(t, s, first, appended, "the first create")

	second := executeAsync(t, s, addTenantsCmd(t, tenantCaseClass, "alice"))
	require.ErrorIs(t, awaitBeforeAppend(t, s, second, appended), schema.ErrBadRequest)
	release()

	require.NoError(t, awaitExecute(t, first))
	require.False(t, tenantInState(m, tenantCaseClass, "alice"), "both case variants were created")
	requireNoReservations(t, s)
}

// A variant of an applied tenant is refused before any of the request's names is reserved.
func TestExecute_TenantVariantOfAppliedTenantNeverReserves(t *testing.T) {
	s, _ := tenantCaseStore(t)
	_, err := s.Execute(addTenantsCmd(t, tenantCaseClass, "alice"))
	require.NoError(t, err)

	_, err = s.reserveTenants(addTenantsCmd(t, tenantCaseClass, "Bob", "ALICE"))
	require.ErrorIs(t, err, schema.ErrBadRequest)
	requireNoReservations(t, s)
}

// The tenant cap is checked on the decoded names Execute hands to the filter.
func TestExecute_TenantCapRefusesNewTenant(t *testing.T) {
	s, _ := tenantCaseStore(t)
	s.schemaManager.SetTenantLimit(func() int { return 2 }, nil)

	_, err := s.Execute(addTenantsCmd(t, tenantCaseClass, "t1", "t3"))
	var limitErr *usagelimits.LimitExceededError
	require.ErrorAs(t, err, &limitErr)
	requireNoReservations(t, s)
}

// A re-send of a tenant being deleted must not recreate it beside a case variant created meanwhile.
func TestExecute_TenantResendAndCaseVariantCreateNeverBothExist(t *testing.T) {
	s, m := tenantCaseStore(t)
	_, err := s.Execute(addTenantsCmd(t, tenantCaseClass, "alice"))
	require.NoError(t, err)

	heldFSM, releaseFSM := holdCall(t, m.replicationFSM.On("DeleteReplicationsByCollection", heldClass))
	heldDelete, releaseDelete := holdCall(t, m.indexer.On("DeleteTenants", tenantCaseClass, mock.Anything))
	stall := executeAsync(t, s, &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: heldClass})
	waitHeld(t, heldFSM)

	deleteAppended := settledLogIndex(t, s) + 1
	deleteAlice := executeAsync(t, s, &cmd.ApplyRequest{
		Type: cmd.ApplyRequest_TYPE_DELETE_TENANT, Class: tenantCaseClass,
		SubCommand: mustMarshal(t, &cmd.DeleteTenantsRequest{Tenants: []string{"alice"}}),
	})
	awaitAppended(t, s, deleteAlice, deleteAppended, "the delete")
	resend := executeAsync(t, s, addTenantsCmd(t, tenantCaseClass, "alice"))
	awaitAppended(t, s, resend, deleteAppended+1, "the re-send")

	// The delete's schema half applies and the re-send stays unapplied behind its store half.
	releaseFSM()
	waitHeld(t, heldDelete)
	create := executeAsync(t, s, addTenantsCmd(t, tenantCaseClass, "Alice"))
	require.ErrorIs(t, awaitBeforeAppend(t, s, create, deleteAppended+1), schema.ErrBadRequest)
	releaseDelete()

	require.NoError(t, awaitExecute(t, stall))
	require.NoError(t, awaitExecute(t, deleteAlice))
	require.NoError(t, awaitExecute(t, resend))
	require.True(t, tenantInState(m, tenantCaseClass, "alice"))
	require.False(t, tenantInState(m, tenantCaseClass, "Alice"), "both case variants exist")
	requireNoReservations(t, s)
}

// Re-sends of both tenants of an existing case-variant pair are admitted while both are in flight.
func TestExecute_TenantResendsOfExistingCasePairBothAdmitted(t *testing.T) {
	s, m := tenantCaseStore(t)
	const class = "Pairs"
	require.NoError(t, s.schemaManager.AddClass(mtClassCmd(t, class, "Alice", "alice"), s.cfg.NodeID, true, false))
	release := stallFSM(t, s, m)

	appended := settledLogIndex(t, s) + 1
	first := executeAsync(t, s, addTenantsCmd(t, class, "Alice"))
	awaitAppended(t, s, first, appended, "the first re-send")
	second := executeAsync(t, s, addTenantsCmd(t, class, "alice"))
	awaitAppended(t, s, second, appended+1, "the second re-send")
	release()

	require.NoError(t, awaitExecute(t, first))
	require.NoError(t, awaitExecute(t, second))
	requireNoReservations(t, s)
}

// Without a tenant cap, a create holds the tenant lock only shared while it waits to apply, so another create is appended meanwhile.
func TestExecute_TenantCreatesDoNotWaitForEachOther(t *testing.T) {
	s, m := tenantCaseStore(t)
	release := stallFSM(t, s, m)

	appended := settledLogIndex(t, s) + 1
	first := executeAsync(t, s, addTenantsCmd(t, tenantCaseClass, "Alice"))
	awaitAppended(t, s, first, appended, "the first create")
	second := executeAsync(t, s, addTenantsCmd(t, tenantCaseClass, "Bob"))
	awaitAppended(t, s, second, appended+1, "the second create")
	release()

	require.NoError(t, awaitExecute(t, first))
	require.NoError(t, awaitExecute(t, second))
	requireNoReservations(t, s)
}

// A class delete appended before a checked tenant add applies would let a same-name restore precede the add unchecked.
func TestExecute_ClassDeleteWaitsForCheckedTenantAdd(t *testing.T) {
	for _, deleted := range []string{tenantCaseClass, strings.ToUpper(tenantCaseClass)} {
		t.Run(deleted, func(t *testing.T) {
			s, m := tenantCaseStore(t)
			// A metadata-only voter applies schema-only, which resolves a delete's class ignoring case.
			s.cfg.MetadataOnlyVoters = deleted != tenantCaseClass
			m.indexer.On("DeleteClass", mock.Anything, mock.Anything).Return(nil).Maybe()
			release := stallFSM(t, s, m)

			appended := settledLogIndex(t, s) + 1
			add := executeAsync(t, s, addTenantsCmd(t, tenantCaseClass, "Alice"))
			awaitAppended(t, s, add, appended, "the tenant add")

			del := executeAsync(t, s, &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: deleted})
			deadline := time.After(10 * time.Second)
			for lockRefs(s.tenantAddLocks, classLockKey(tenantCaseClass)) < 2 {
				require.LessOrEqual(t, s.raft.Load().LastIndex(), appended, "the class delete was appended before the tenant add applied")
				select {
				case err := <-del:
					t.Fatalf("the class delete returned before the tenant add applied: %v", err)
				case <-deadline:
					t.Fatal("the class delete never waited on the tenant lock")
				case <-time.After(time.Millisecond):
				}
			}
			release()

			require.NoError(t, awaitExecute(t, add))
			require.NoError(t, awaitExecute(t, del))
			require.Nil(t, s.SchemaReader().ReadOnlyClass(tenantCaseClass))
		})
	}
}

// A tenant check that spans a term change is retried, whether it would have accepted or refused the add.
func TestExecute_TenantAddRetriedWhenTermChangesDuringCheck(t *testing.T) {
	for _, tc := range []struct {
		name    string
		held    []string // names another request has in flight, so the check refuses a variant
		atLimit bool     // the tenant cap refuses the add
	}{
		{name: "accepted add is not appended"},
		{name: "case refusal is not final", held: []string{"alice"}},
		{name: "cap refusal is not final", atLimit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := tenantCaseStore(t)
			if tc.atLimit {
				s.schemaManager.SetTenantLimit(func() int { return 0 }, nil)
			}
			rn := s.raft.Load()
			checked := rn.CurrentTerm()
			never := func(string) bool { return false }
			require.NoError(t, s.tenantReservations.reserve(tenantCaseClass, tc.held, never))
			t.Cleanup(func() { s.tenantReservations.release(tenantCaseClass, tc.held) })

			s.tenantReservations.mu.Lock()
			reserved := false
			t.Cleanup(func() {
				if !reserved {
					s.tenantReservations.mu.Unlock()
				}
			})
			add := executeAsync(t, s, addTenantsCmd(t, tenantCaseClass, "Alice"))
			require.Eventually(t, func() bool { return lockRefs(s.tenantAddLocks, classLockKey(tenantCaseClass)) > 0 }, 5*time.Second, time.Millisecond)
			time.Sleep(50 * time.Millisecond) // the add is now parked on the reservation lock, past reading the term

			stepDown(t, s, checked+1)
			require.Eventually(t, func() bool { return s.IsLeader() && rn.CurrentTerm() > checked+1 }, 10*time.Second, 10*time.Millisecond,
				"the node never regained leadership")
			reserved = true
			s.tenantReservations.mu.Unlock()

			require.ErrorIs(t, awaitExecute(t, add), clusterTypes.ErrFSMNotCaughtUp)
			require.NoError(t, s.SchemaReader().Read(tenantCaseClass, false, func(_ *models.Class, ss *sharding.State) error {
				require.NotContains(t, ss.Physical, "Alice", "the add checked before the term change was appended")
				return nil
			}))
		})
	}
}

// stepDown makes the store's raft follow a leader of term, which it never hears from again.
func stepDown(t *testing.T, s *Store, term uint64) {
	t.Helper()
	trans, err := raft.NewTCPTransport("127.0.0.1:0", nil, 1, time.Second, io.Discard)
	require.NoError(t, err)
	t.Cleanup(func() { trans.Close() })
	target := raft.ServerAddress(fmt.Sprintf("%s:%d", s.cfg.Host, s.cfg.RaftPort))
	var resp raft.AppendEntriesResponse
	require.NoError(t, trans.AppendEntries("Node-1", target, &raft.AppendEntriesRequest{
		RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("old-leader"), Addr: []byte(trans.LocalAddr())},
		Term:      term,
	}, &resp))
}

// A case variant of a tenant that a committed but unapplied class create holds is refused.
func TestExecute_TenantCaseVariantJudgedAgainstUnappliedClass(t *testing.T) {
	for _, typ := range []cmd.ApplyRequest_Type{cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.ApplyRequest_TYPE_RESTORE_CLASS} {
		t.Run(typ.String(), func(t *testing.T) {
			s, m := tenantCaseStore(t)
			m.indexer.On("RestoreClassDir", mock.Anything).Return(nil).Maybe()
			const class = "Shelf"
			release := stallFSM(t, s, m)

			appended := settledLogIndex(t, s) + 1
			createClass := mtClassCmd(t, class, "alice")
			createClass.Type = typ
			addClass := executeAsync(t, s, createClass)
			awaitAppended(t, s, addClass, appended, "the class create")
			require.Nil(t, s.SchemaReader().ReadOnlyClass(class), "the class create must not be applied yet")

			create := executeAsync(t, s, addTenantsCmd(t, class, "Alice"))
			// The create appends either a barrier or, without one, itself; release only then.
			awaitAppended(t, s, create, appended+1, "the barrier")
			release()

			require.NoError(t, awaitExecute(t, addClass))
			require.ErrorIs(t, awaitExecute(t, create), schema.ErrBadRequest)
			require.False(t, tenantInState(m, class, "Alice"), "both case variants were created")
			requireNoReservations(t, s)
		})
	}
}

const tenantCaseClass = "Books"

func tenantCaseStore(t *testing.T) (*Store, *MockStore) {
	t.Helper()
	srv, m := newBarrierTestStore(t)
	m.indexer.On("AddTenants", mock.Anything, mock.Anything).Return(nil).Maybe()
	m.replicationFSM.EXPECT().DeleteReplicationsByCollection(mock.MatchedBy(func(c string) bool { return c != heldClass })).Return(nil).Maybe()
	m.replicationFSM.EXPECT().DeleteReplicationsByTenants(mock.Anything, mock.Anything).Return(nil).Maybe()
	m.replicationFSM.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	require.NoError(t, srv.store.schemaManager.AddClass(addMTClassCmd(t, tenantCaseClass), srv.store.cfg.NodeID, true, false))
	require.NoError(t, srv.store.schemaManager.AddClass(addClassCmd(t, heldClass), srv.store.cfg.NodeID, true, false))
	return srv.store, m
}

func addTenantsCmd(t *testing.T, class string, names ...string) *cmd.ApplyRequest {
	t.Helper()
	tenants := make([]*cmd.Tenant, len(names))
	for i, name := range names {
		tenants[i] = &cmd.Tenant{Name: name, Status: models.TenantActivityStatusHOT}
	}
	return &cmd.ApplyRequest{
		Type: cmd.ApplyRequest_TYPE_ADD_TENANT, Class: class,
		SubCommand: mustMarshal(t, &cmd.AddTenantsRequest{ClusterNodes: []string{"Node-1"}, Tenants: tenants}),
	}
}

func mustMarshal(t *testing.T, m gproto.Message) []byte {
	t.Helper()
	b, err := gproto.Marshal(m)
	require.NoError(t, err)
	return b
}

func executeAsync(t *testing.T, s *Store, req *cmd.ApplyRequest) <-chan error {
	done := make(chan error, 1)
	enterrors.GoWrapper(func() {
		_, err := s.Execute(req)
		done <- err
	}, s.log)
	return done
}

func awaitExecute(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("Execute never returned")
		return nil
	}
}

// stallFSM holds the FSM on a class delete until the returned release, so later entries are appended but not applied.
func stallFSM(t *testing.T, s *Store, m *MockStore) (release func()) {
	t.Helper()
	held, releaseHeld := holdCall(t, m.replicationFSM.On("DeleteReplicationsByCollection", heldClass))
	stall := executeAsync(t, s, &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: heldClass})
	waitHeld(t, held)
	return func() {
		releaseHeld()
		require.NoError(t, awaitExecute(t, stall))
	}
}

// awaitAppended waits until the log reaches index. It fails at once if the request behind done returns first,
// or if a request takes a tenant lock exclusively, which no AddTenants does without a tenant cap.
func awaitAppended(t *testing.T, s *Store, done <-chan error, index uint64, what string) {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case err := <-done:
			t.Fatalf("%s returned before it was appended: %v", what, err)
		case <-tick.C:
			if s.raft.Load().LastIndex() >= index {
				return
			}
			if tenantLockExclusive(s) {
				t.Fatalf("a tenant lock was taken exclusively while waiting for %s", what)
			}
		case <-deadline:
			t.Fatalf("%s was never appended", what)
		}
	}
}

// awaitBeforeAppend returns the result of a request that must be refused, failing as soon as the log grows past
// appended or a request takes a tenant lock exclusively.
func awaitBeforeAppend(t *testing.T, s *Store, done <-chan error, appended uint64) error {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case err := <-done:
			return err
		case <-tick.C:
			if s.raft.Load().LastIndex() > appended {
				t.Fatal("the request was appended instead of refused")
			}
			if tenantLockExclusive(s) {
				t.Fatal("a tenant lock was taken exclusively while waiting for the refusal")
			}
		case <-deadline:
			t.Fatal("Execute never returned")
		}
	}
}

func requireNoReservations(t *testing.T, s *Store) {
	t.Helper()
	s.tenantReservations.mu.Lock()
	defer s.tenantReservations.mu.Unlock()
	require.Nil(t, s.tenantReservations.names)
}

func lockRefs(l *evictingKeyRWLocker, key string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.entries[key]; e != nil {
		return e.refs
	}
	return 0
}

// tenantLockExclusive reports whether a request holds or awaits a tenant lock exclusively, other than
// the delete of heldClass that stalls the FSM.
func tenantLockExclusive(s *Store) bool {
	l := s.tenantAddLocks
	l.mu.Lock()
	defer l.mu.Unlock()
	for key, e := range l.entries {
		if strings.EqualFold(key, heldClass) {
			continue
		}
		if !e.TryRLock() {
			return true
		}
		e.RUnlock()
	}
	return false
}

func lockEntries(l *evictingKeyRWLocker) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries)
}

func holdCall(t *testing.T, call *mock.Call) (held <-chan struct{}, release func()) {
	h, r := make(chan struct{}), make(chan struct{})
	var once sync.Once
	release = func() { once.Do(func() { close(r) }) }
	t.Cleanup(release)
	call.Run(func(mock.Arguments) {
		close(h)
		<-r
	}).Return(nil).Once()
	return h, release
}

func waitHeld(t *testing.T, held <-chan struct{}) {
	t.Helper()
	select {
	case <-held:
	case <-time.After(10 * time.Second):
		t.Fatal("the FSM never reached the held entry")
	}
}

// heldClass is deleted to stall the FSM, since its delete reaches the replication FSM on data nodes and metadata-only voters alike.
const heldClass = "Held"

func reindexTenantsStore(t *testing.T, tweaks ...func(*Config)) (*Store, *MockStore) {
	t.Helper()
	srv, m := newBarrierTestStore(t, append([]func(*Config){func(c *Config) {
		c.DistributedTaskSchemaMutationDetectors = map[string]distributedtask.SchemaMutationDetector{db.ReindexNamespace: db.ReindexDetector{}}
	}}, tweaks...)...)
	m.indexer.On("DeleteTenants", mock.Anything, mock.Anything).Return(nil).Maybe()
	m.indexer.On("UpdateTenants", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	m.indexer.On("DeleteClass", mock.Anything, mock.Anything).Return(nil).Maybe()
	m.replicationFSM.EXPECT().DeleteReplicationsByCollection(mock.MatchedBy(func(c string) bool { return c != heldClass })).Return(nil).Maybe()
	m.replicationFSM.EXPECT().DeleteReplicationsByTenants(mock.Anything, mock.Anything).Return(nil).Maybe()
	m.replicationFSM.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	require.NoError(t, srv.store.schemaManager.AddClass(addMTClassCmd(t, "Books"), srv.store.cfg.NodeID, true, false))
	require.NoError(t, srv.store.schemaManager.AddClass(addClassCmd(t, heldClass), srv.store.cfg.NodeID, true, false))
	return srv.store, m
}

func addMTClassCmd(t *testing.T, class string) *cmd.ApplyRequest {
	t.Helper()
	return mtClassCmd(t, class, "t1", "t2")
}

func mtClassCmd(t *testing.T, class string, tenants ...string) *cmd.ApplyRequest {
	t.Helper()
	physical := make(map[string]sharding.Physical, len(tenants))
	for _, name := range tenants {
		physical[name] = sharding.Physical{Name: name, BelongsToNodes: []string{"Node-1"}, Status: models.TenantActivityStatusHOT}
	}
	sub, err := json.Marshal(cmd.AddClassRequest{
		Class: &models.Class{Class: class, MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}},
		State: &sharding.State{PartitioningEnabled: true, Physical: physical},
	})
	require.NoError(t, err)
	return &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_ADD_CLASS, Class: class, SubCommand: sub}
}

func reindexTitleTaskCmd(t *testing.T, class string) *cmd.ApplyRequest {
	t.Helper()
	payload, err := json.Marshal(db.ReindexTaskPayload{
		MigrationType: db.ReindexTypeChangeTokenization, Collection: class, Properties: []string{"title"},
		TargetTokenization: "field",
	})
	require.NoError(t, err)
	sub, err := json.Marshal(&cmd.AddDistributedTaskRequest{
		Namespace: db.ReindexNamespace, Id: class + ":change-tokenization:title:abcd", Payload: payload,
		UnitSpecs: []*cmd.UnitSpec{
			{Id: "u1", Shard: "t1", Node: "Node-1"},
			{Id: "u2", Shard: "t2", Node: "Node-1"},
		},
		SubmittedAtUnixMillis: time.Now().UnixMilli(),
	})
	require.NoError(t, err)
	return &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DISTRIBUTED_TASK_ADD, SubCommand: sub}
}
