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
	"encoding/json"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/fakes"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func TestSchemaManager_RestoreClassAdoptsStagingOnlyOnOwners(t *testing.T) {
	const localNode = "local"
	tests := []struct {
		name         string
		physical     map[string][]string
		partitioning bool
		schemaOnly   bool
		wantAdopt    bool
	}{
		{name: "every shard on another node", physical: map[string][]string{"s1": {"other"}, "s2": {"other"}}},
		{name: "every tenant on another node", physical: map[string][]string{"t1": {"other"}}, partitioning: true},
		{name: "replay on non-owner", physical: map[string][]string{"s1": {"other"}}, schemaOnly: true},
		{name: "local node owns one shard", physical: map[string][]string{"s1": {"other"}, "s2": {localNode}}, wantAdopt: true},
		{name: "local node holds one replica", physical: map[string][]string{"s1": {"other", localNode}}, wantAdopt: true},
		{name: "local node owns one tenant", physical: map[string][]string{"t1": {"other"}, "t2": {localNode}}, partitioning: true, wantAdopt: true},
		{name: "log replay on owner", physical: map[string][]string{"s1": {localNode}}, schemaOnly: true, wantAdopt: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parser := fakes.NewMockParser()
			parser.On("ParseClass", mock.Anything).Return(nil)
			indexer := fakes.NewMockSchemaExecutor()
			indexer.On("RestoreClassDir", mock.Anything).Return(nil).Maybe()
			indexer.On("AddClass", mock.Anything).Return(nil).Maybe()
			indexer.On("TriggerSchemaUpdateCallbacks").Maybe()
			sm := NewSchemaManager(localNode, indexer, parser, prometheus.NewPedanticRegistry(), logrus.New())

			state := &sharding.State{Physical: map[string]sharding.Physical{}, PartitioningEnabled: tc.partitioning}
			for name, owners := range tc.physical {
				state.Physical[name] = sharding.Physical{Name: name, BelongsToNodes: owners}
			}
			sub, err := json.Marshal(cmd.AddClassRequest{Class: &models.Class{Class: "Movies"}, State: state})
			require.NoError(t, err)
			req := &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_RESTORE_CLASS, Class: "Movies", Version: 1, SubCommand: sub}

			require.NoError(t, sm.RestoreClass(req, localNode, tc.schemaOnly, !tc.schemaOnly))

			if tc.wantAdopt {
				indexer.AssertCalled(t, "RestoreClassDir", "Movies")
				return
			}
			indexer.AssertNotCalled(t, "RestoreClassDir", mock.Anything)
		})
	}
}
