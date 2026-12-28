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

package rebalance

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/weaviate/weaviate/client/replication"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
)

func TestRebalanceOutcomes(t *testing.T) {
	ctx := context.Background()

	t.Run("a level cluster ends NOT_NEEDED", func(t *testing.T) {
		compose := start(ctx, t, newCompose().WithWeaviateEnv("REPLICA_REBALANCE_ENABLED", "true"))
		cl := newClient(compose.GetWeaviate().URI())

		id := eventuallyCreated(ctx, t, cl)
		var plan *models.ReplicationRebalancePlan
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			p, err := consistentPlan(ctx, cl)
			require.NoError(ct, err)
			require.NotEqual(ct, models.ReplicationRebalancePlanStatePLANNING, p.State)
			plan = p
		}, 2*time.Minute, 250*time.Millisecond, "the plan never left PLANNING")
		require.Equal(t, id, plan.ID)
		require.Equal(t, models.ReplicationRebalancePlanStateNOTNEEDED, plan.State, describe(plan))
	})

	t.Run("a plan stopped while PLANNING ends STOPPED", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "runtime-overrides.yaml")
		require.NoError(t, os.WriteFile(path, overrides(false), 0o644))
		compose := start(ctx, t, newCompose().
			WithWeaviateEnv("REPLICA_REBALANCE_ENABLED", "false").
			WithWeaviateEnv("RUNTIME_OVERRIDES_ENABLED", "true").
			WithWeaviateEnv("RUNTIME_OVERRIDES_PATH", overridesPath).
			WithWeaviateEnv("RUNTIME_OVERRIDES_LOAD_INTERVAL", "1s").
			WithWeaviateFiles(testcontainers.ContainerFile{HostFilePath: path, ContainerFilePath: overridesPath, FileMode: 0o644}))

		// Only the leader plans, and its flag stays off. So a plan created on a follower stays PLANNING.
		stats := newClient(compose.GetWeaviate().URI())
		leader := leaderName(ctx, t, stats)
		var follower *docker.DockerContainer
		var names []string
		for n := 1; n <= clusterSize; n++ {
			c := compose.GetWeaviateNode(n)
			names = append(names, c.Name())
			if follower == nil && c.Name() != leader {
				follower = c
			}
		}
		require.Contains(t, names, leader, "the leader is not a node of this cluster")
		cl := newClient(follower.URI())
		setOverrides := func(enabled bool) {
			require.NoError(t, follower.Container().CopyToContainer(ctx, overrides(enabled), overridesPath, 0o644))
		}

		setOverrides(true)
		id := eventuallyCreated(ctx, t, cl)
		setOverrides(false)
		// Create checks the flag before it looks for a plan, so 501 rather than 409 means the flag is off again.
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			code, _, err := createPlan(ctx, cl)
			require.NoError(ct, err)
			require.Equal(ct, http.StatusNotImplemented, code)
		}, time.Minute, 250*time.Millisecond, "create never answered 501 after the flag was turned off")
		require.NotEqual(t, follower.Name(), leaderName(ctx, t, stats), "the follower became leader while its flag was on")

		plan, err := consistentPlan(ctx, cl)
		require.NoError(t, err)
		require.Equal(t, id, plan.ID)
		require.Equal(t, models.ReplicationRebalancePlanStatePLANNING, plan.State, describe(plan))
		// No draft task exists for the plan, which is why it stays PLANNING.
		require.Empty(t, plan.Drafting, describe(plan))

		_, err = cl.Replication.StopRebalancePlan(replication.NewStopRebalancePlanParams().WithContext(ctx), nil)
		require.NoError(t, err)
		plan, err = consistentPlan(ctx, cl)
		require.NoError(t, err)
		require.Equal(t, id, plan.ID)
		require.Equal(t, models.ReplicationRebalancePlanStateSTOPPED, plan.State, describe(plan))
	})
}
