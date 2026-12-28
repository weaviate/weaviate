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

package db

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/versioned"
)

// TestReindexLookupsRunOnTheServerContext starts a reindex step for a class this
// node has not applied yet. The lookup waits on the provider's server context,
// so a shutdown stops the wait.
func TestReindexLookupsRunOnTheServerContext(t *testing.T) {
	raw, err := json.Marshal(ReindexTaskPayload{Collection: "Article", MigrationType: ReindexTypeEnableFilterable})
	require.NoError(t, err)
	desc := distributedtask.TaskDescriptor{ID: "T", Version: 1}

	steps := []struct {
		name string
		run  func(*testing.T, *ReindexProvider) error
	}{
		{name: "StartTask", run: func(t *testing.T, p *ReindexProvider) error {
			_, err := p.StartTask(loadTasks(t, ReindexNamespace,
				&distributedtask.Task{Namespace: ReindexNamespace, TaskDescriptor: desc, Payload: raw})[0])
			return err
		}},
		{name: "OnGroupCompleted", run: func(t *testing.T, p *ReindexProvider) error {
			return p.OnGroupCompleted(loadTasks(t, ReindexNamespace, &distributedtask.Task{
				Namespace: ReindexNamespace, TaskDescriptor: desc, Payload: raw,
				Status: distributedtask.TaskStatusStarted, NeedsPreparationBarrier: true,
			})[0], "g1", nil)
		}},
		{name: "OnSwapRequested", run: func(t *testing.T, p *ReindexProvider) error {
			return p.OnSwapRequested(loadTasks(t, ReindexNamespace, &distributedtask.Task{
				Namespace: ReindexNamespace, TaskDescriptor: desc, Payload: raw,
				Status: distributedtask.TaskStatusSwapping, NeedsPreparationBarrier: true,
				SwapDecidedGroups: map[string]time.Time{"g1": {}},
			})[0], "g1", nil)
		}},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			schemaReader := local.NewMockSchemaReader(t)
			schemaReader.EXPECT().ReadOnlyVersionedClass("Article").Return(versioned.Class{Version: 7}).Once()
			var waitErr error
			schemaReader.EXPECT().WaitForUpdate(mock.Anything, uint64(7)).
				RunAndReturn(func(ctx context.Context, _ uint64) error {
					waitErr = ctx.Err()
					return waitErr
				}).Once()
			db := &DB{logger: logger, indices: map[string]*Index{}, schemaReader: schemaReader}
			serverCtx, shutdown := context.WithCancel(context.Background())
			shutdown()
			p := NewReindexProvider(db, nil, nil, logger, "node1", nil, serverCtx)

			require.ErrorContains(t, step.run(t, p), "not found")
			require.ErrorIs(t, waitErr, context.Canceled)
		})
	}
}
