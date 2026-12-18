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

//go:build integrationTest

package db

import (
	"context"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/entities/schema"
)

// TestDropVectorRound_LeavesTenantsItDoesNotArmUnloaded pins that a round
// which arms nothing does not load the HOT tenants that
// LazyLoadShardWarmupMinObjects keeps out of memory.
func TestDropVectorRound_LeavesTenantsItDoesNotArmUnloaded(t *testing.T) {
	tests := []struct {
		name          string
		status        distributedtask.UnitStatus
		verifyOnly    bool
		wantCompleted int
	}{
		{name: "resumed round with completed units", status: distributedtask.UnitStatusCompleted},
		{name: "verify-only round", status: distributedtask.UnitStatusPending, verifyOnly: true, wantCompleted: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			dirName := t.TempDir()
			tenants := seedWarmupTenants(t, dirName, map[string]warmupSeed{
				"tenant-a": {counted: 3},
				"tenant-b": {counted: 3},
			})
			index, _ := newWarmupIndex(t, dirName, -1, nil, tenants...)
			defer index.Shutdown(ctx)
			for _, tenant := range tenants {
				coldWarmupShard(t, index, tenant)
			}

			logger, _ := test.NewNullLogger()
			repo := &DB{
				logger:  logger,
				indices: map[string]*Index{indexID(schema.ClassName(warmupClassName)): index},
			}
			rec := newFakeRecorder()
			p := NewDropVectorIndexProvider(repo, &fakeFinalizer{},
				&fakeShardingReader{shards: tenants}, logger, warmupNodeName, ctx, nil)
			p.SetCompletionRecorder(rec)

			payload := &DropVectorIndexTaskPayload{
				Collection:  warmupClassName,
				Targets:     []string{"v1"},
				OpID:        "op1",
				DropEpochID: "op1",
				UnitToNode:  map[string]string{"u1": warmupNodeName, "u2": warmupNodeName},
				UnitToShard: map[string]string{"u1": tenants[0], "u2": tenants[1]},
				VerifyOnly:  tt.verifyOnly,
			}
			enc, err := payload.encode()
			require.NoError(t, err)
			h, err := p.StartTask(&distributedtask.Task{
				Namespace:      DropVectorIndexNamespace,
				TaskDescriptor: distributedtask.TaskDescriptor{ID: "t1", Version: 1},
				Payload:        enc,
				Status:         distributedtask.TaskStatusStarted,
				Units: map[string]*distributedtask.Unit{
					"u1": {ID: "u1", Status: tt.status},
					"u2": {ID: "u2", Status: tt.status},
				},
			})
			require.NoError(t, err)
			waitDone(t, h)

			require.Len(t, rec.completed, tt.wantCompleted)
			require.Empty(t, rec.failed)
			for _, tenant := range tenants {
				require.True(t, index.shardIsLazyUnloaded(tenant), "the round loaded tenant %q", tenant)
			}
		})
	}
}
