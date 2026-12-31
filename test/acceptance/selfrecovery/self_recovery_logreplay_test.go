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

package selfrecovery

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/replication"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

func hasSelfRecoveryOp(t *testing.T, targetNode string) (bool, error) {
	body, err := helper.Client(t).Replication.ListReplication(
		replication.NewListReplicationParams().WithTargetNode(&targetNode), nil)
	if err != nil {
		return false, err
	}
	for _, op := range body.Payload {
		if op.Type != nil && *op.Type == "SELF_RECOVERY" {
			return true, nil
		}
	}
	return false, nil
}

func selfRecoveryOpTerminal(op *models.ReplicationReplicateDetailsReplicaResponse) bool {
	if op.Status == nil {
		return false
	}
	switch op.Status.State {
	case models.ReplicationReplicateDetailsReplicaStatusStateREADY,
		models.ReplicationReplicateDetailsReplicaStatusStateCANCELLED:
		return true
	default:
		return false
	}
}

func hasActiveSelfRecoveryOp(t *testing.T, targetNode string) (bool, error) {
	body, err := helper.Client(t).Replication.ListReplication(
		replication.NewListReplicationParams().WithTargetNode(&targetNode), nil)
	if err != nil {
		return false, err
	}
	for _, op := range body.Payload {
		if op.Type != nil && *op.Type == "SELF_RECOVERY" && !selfRecoveryOpTerminal(op) {
			return true, nil
		}
	}
	return false, nil
}

func waitForSelfRecoveryToSettle(t *testing.T, nodeNames []string, timeout time.Duration) {
	t.Helper()
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		for _, n := range nodeNames {
			active, err := hasActiveSelfRecoveryOp(t, n)
			require.NoError(ct, err)
			require.False(ct, active, "node %s still has an in-progress SELF_RECOVERY op", n)
		}
	}, timeout, 1*time.Second, "self-recovery did not settle on the cluster")
}

func TestSelfRecoveryViaLogReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	compose := startSelfRecoveryCluster(ctx, t, srClusterCfg{asyncDisabled: true, debugPort: true})

	const (
		paraClass     = "ReplayPara"
		mtClass       = "ReplayTenanted"
		objCount      = 500
		objsPerTenant = 50
		wipedIdx      = 2
	)
	wipedNodeName := docker.Weaviate2
	allNodes := []string{docker.Weaviate0, docker.Weaviate1, docker.Weaviate2}
	tenants := []string{"tenantA", "tenantB", "tenantC"}
	var (
		paraShard string
		opsBefore map[string]string
	)

	mustRun(t, "wait for cluster to form quorum", func(t *testing.T) {
		waitClusterHealthy(t)
	})

	mustRun(t, "create RF=3 single-shard and multi-tenant collections", func(t *testing.T) {
		ensureClass(t, srParagraphClass(paraClass))
		ensureClass(t, srTenantedClass(mtClass))
		ts := make([]*models.Tenant, len(tenants))
		for i, name := range tenants {
			ts[i] = &models.Tenant{Name: name, ActivityStatus: models.TenantActivityStatusHOT}
		}
		ensureTenants(t, mtClass, ts)

		// Ingesting before every shard is loaded races the founders' join-barrier reload.
		waitForSelfRecoveryToSettle(t, allNodes, 3*time.Minute)
		waitShardsLoaded(t, paraClass, 1)
		waitShardsLoaded(t, mtClass, len(tenants))

		statuses, err := shardStatusesOnNode(t, paraClass, wipedNodeName)
		require.NoError(t, err)
		require.Len(t, statuses, 1)
		for shard := range statuses {
			paraShard = shard
		}
	})

	mustRun(t, "ingest", func(t *testing.T) {
		submitBatch(t, srParagraphObjects(paraClass, "00000000-0000-0000-0000", objCount, ""), "")
		for _, tenant := range tenants {
			submitBatch(t, srParagraphObjects(mtClass, "11111111-1111-1111-1111", objsPerTenant, tenant), "")
		}
	})

	t.Run("debug endpoints refuse an unknown class and a live shard", func(t *testing.T) {
		debugURI := compose.GetWeaviate().DebugURI()
		require.NotEmpty(t, debugURI)

		status, body := postDebug(ctx, t, debugURI, "/debug/self-recovery/accept-empty?collection=NoSuchClass&shard=NoSuchShard")
		require.Equal(t, http.StatusNotFound, status, "accept-empty on an unknown class: body %q", body)

		status, body = postDebug(ctx, t, debugURI, "/debug/self-recovery/restart?collection="+paraClass+"&shard="+paraShard)
		require.Equal(t, http.StatusConflict, status, "restart on a live shard: body %q", body)
		require.Contains(t, strings.ToLower(body), "recovering")
	})

	mustRun(t, "a new collection on a healthy cluster starts no recovery", func(t *testing.T) {
		ensureClass(t, srParagraphClass("ReplayFresh"))
		waitShardsLoaded(t, "ReplayFresh", 1)
		require.Empty(t, scheduledRecoveries(ctx, t, compose, "ReplayFresh"))
	})

	mustRun(t, "wipe node-3 data and restart (rejoins via log replay)", func(t *testing.T) {
		opsBefore = mustSelfRecoveryOpTargets(t, wipedNodeName)
		wipeAndRestart(ctx, t, compose, wipedIdx)
	})

	mustRun(t, "a SELF_RECOVERY op fires for each of the wiped node's shards with data", func(t *testing.T) {
		want := []string{paraClass + "/" + paraShard}
		for _, tenant := range tenants {
			want = append(want, mtClass+"/"+tenant)
		}
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			fired, err := newSelfRecoveryTargets(t, wipedNodeName, opsBefore)
			require.NoError(ct, err)
			require.Subset(ct, fired, want)
		}, 5*time.Minute, 1*time.Second, "not every shard of %s got a SELF_RECOVERY op", wipedNodeName)
	})

	mustRun(t, "recovery completes and the wiped node reports full object counts", func(t *testing.T) {
		assertNodeRecovered(t, paraClass, wipedNodeName, 1, objCount)
		assertNodeRecovered(t, mtClass, wipedNodeName, len(tenants), objsPerTenant)
		// If scheduledRecoveries no longer matched the log line, the check of ReplayFresh above would always pass.
		require.NotEmpty(t, scheduledRecoveries(ctx, t, compose, paraClass))
	})
}
