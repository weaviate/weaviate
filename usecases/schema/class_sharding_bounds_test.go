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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func TestAddClass_ShardingConfigBounds(t *testing.T) {
	tests := []struct {
		name           string
		shardingConfig map[string]interface{}
		multiTenancy   bool
		wantErr        string
		wantVirtual    int
	}{
		{name: "defaults", wantVirtual: 128},
		{name: "virtualPerPhysical at max", shardingConfig: map[string]interface{}{"virtualPerPhysical": float64(4096)}, wantVirtual: 4096},
		{name: "total at max", shardingConfig: map[string]interface{}{"desiredCount": float64(512)}, wantVirtual: 1 << 16},
		{name: "multi-tenant", multiTenancy: true},
		{name: "virtualPerPhysical from the report", shardingConfig: map[string]interface{}{"virtualPerPhysical": float64(400_000)}, wantErr: "virtualPerPhysical must be between 1 and 4096"},
		{name: "virtualPerPhysical over max", shardingConfig: map[string]interface{}{"virtualPerPhysical": float64(4097)}, wantErr: "virtualPerPhysical must be between 1 and 4096"},
		{name: "virtualPerPhysical 0", shardingConfig: map[string]interface{}{"virtualPerPhysical": float64(0)}, wantErr: "virtualPerPhysical must be between 1 and 4096"},
		{name: "virtualPerPhysical negative", shardingConfig: map[string]interface{}{"virtualPerPhysical": float64(-1)}, wantErr: "virtualPerPhysical must be between 1 and 4096"},
		{name: "desiredCount 0", shardingConfig: map[string]interface{}{"desiredCount": float64(0)}, wantErr: "desiredCount must be between 1 and 512"},
		{name: "desiredCount over max", shardingConfig: map[string]interface{}{"desiredCount": float64(513), "virtualPerPhysical": float64(1)}, wantErr: "desiredCount must be between 1 and 512"},
		{name: "huge desiredCount", shardingConfig: map[string]interface{}{"desiredCount": float64(1e12)}, wantErr: "desiredCount must be between 1 and 512"},
		{name: "total over max", shardingConfig: map[string]interface{}{"desiredCount": float64(512), "virtualPerPhysical": float64(129)}, wantErr: "must not exceed 65536"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, fakeMgr := newTestHandler(t, &fakeDB{})
			handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)

			var state *sharding.State
			fakeMgr.On("AddClass", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				state = args.Get(1).(*sharding.State)
			}).Return(nil).Maybe()

			class := &models.Class{
				Class:             "ShardingBounds",
				Vectorizer:        "none",
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			if tt.shardingConfig != nil {
				class.ShardingConfig = tt.shardingConfig
			}
			if tt.multiTenancy {
				class.MultiTenancyConfig = &models.MultiTenancyConfig{Enabled: true}
			}

			_, _, err := handler.AddClass(context.Background(), nil, class)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				fakeMgr.AssertNotCalled(t, "AddClass", mock.Anything, mock.Anything)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, state)
			assert.Len(t, state.Virtual, tt.wantVirtual)
		})
	}
}

// A namespaced class gets desiredCount 1 but keeps the requested
// virtualPerPhysical, so it must be bounded too.
func TestAddClass_NamespacedVirtualPerPhysicalBound(t *testing.T) {
	t.Parallel()

	handler, sm := newTestHandlerWithNamespaces(t, true)
	sm.storageCandidates = []string{"node-1", "node-2", "node-3"}
	handler.namespacesExister = fakeNamespacesExister{byName: map[string]cmd.Namespace{
		"customer1": {Name: "customer1", HomeNodes: []string{"node-2"}, State: cmd.NamespaceStateActive},
	}}

	class := &models.Class{
		Class:             "Movies",
		Vectorizer:        "model1",
		VectorIndexConfig: map[string]interface{}{},
		ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		ShardingConfig:    map[string]interface{}{"virtualPerPhysical": float64(400_000)},
	}
	_, _, err := handler.AddClass(context.Background(), namespacedPrincipal("customer1"), class)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "virtualPerPhysical must be between 1 and 4096")
	sm.AssertNotCalled(t, "AddClass", mock.Anything, mock.Anything)
}
