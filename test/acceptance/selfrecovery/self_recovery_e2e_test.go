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
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/replication"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/acceptance/replication/common"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/sample-schema/articles"
)

// forceRaftSnapshot needs WithWeaviateWithDebugPort: /debug/* lives on the profiling port.
func forceRaftSnapshot(ctx context.Context, t *testing.T, compose *docker.DockerCompose, idx int) {
	t.Helper()
	c, err := compose.ContainerAt(idx)
	require.NoError(t, err, "forceRaftSnapshot[%d]: container", idx)
	uri := c.DebugURI()
	require.NotEmpty(t, uri, "forceRaftSnapshot[%d]: empty DebugURI (did you call WithWeaviateWithDebugPort?)", idx)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"http://"+uri+"/debug/raft/snapshot", nil)
	require.NoError(t, err, "forceRaftSnapshot[%d]: build request", idx)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err, "forceRaftSnapshot[%d]: do request", idx)
	defer resp.Body.Close()
	require.Less(t, resp.StatusCode, 300, "forceRaftSnapshot[%d]: status %d", idx, resp.StatusCode)
}

// readUntilRecovered reads ids through uri at consistency=ONE until node's ops registered since opsBefore are all READY.
func readUntilRecovered(t *testing.T, uri, class string, ids []strfmt.UUID, node string, opsBefore map[string]string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Minute)
	probes := 0
	for ; time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		for _, id := range ids {
			exists, err := common.ObjectExistsCL(t, uri, class, id, types.ConsistencyLevelOne)
			require.NoError(t, err, "consistency=ONE probe failed during recovery (probe #%d, id=%s)", probes, id)
			require.True(t, exists, "consistency=ONE probe missing object during recovery (probe #%d, id=%s)", probes, id)
		}
		probes++

		body, err := helper.Client(t).Replication.ListReplication(
			replication.NewListReplicationParams().WithTargetNode(&node), nil)
		if err != nil {
			continue
		}
		fired, ready := 0, 0
		for _, op := range body.Payload {
			if op.Type == nil || *op.Type != "SELF_RECOVERY" || op.ID == nil {
				continue
			}
			if _, seen := opsBefore[op.ID.String()]; seen {
				continue
			}
			fired++
			if op.Status != nil && op.Status.State == models.ReplicationReplicateDetailsReplicaStatusStateREADY {
				ready++
			}
		}
		if fired > 0 && ready == fired {
			t.Logf("recovery finished after %d probes", probes)
			return
		}
	}
	dumpSelfRecoveryOps(t, node)
	t.Fatalf("the SELF_RECOVERY ops of %s did not all reach READY within the deadline; %d probes succeeded", node, probes)
}

func TestSelfRecoveryEndToEnd(t *testing.T) {
	mainCtx := context.Background()
	ctx, cancel := context.WithTimeout(mainCtx, 15*time.Minute)
	defer cancel()

	compose := startSelfRecoveryCluster(ctx, t, srClusterCfg{asyncDisabled: true, raftTrailingLogs: true, debugPort: true})

	const (
		objCount = 500
		wipedIdx = 2
	)
	wipedNodeName := docker.Weaviate2
	allNodes := []string{docker.Weaviate0, docker.Weaviate1, docker.Weaviate2}
	paragraphClass := articles.ParagraphsClass()
	objID := func(i int) strfmt.UUID {
		return strfmt.UUID(fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1))
	}
	var opsBefore map[string]string

	mustRun(t, "wait for cluster to form quorum", func(t *testing.T) {
		waitClusterHealthy(t)
	})

	mustRun(t, "create RF=3 single-shard collection", func(t *testing.T) {
		paragraphClass.ShardingConfig = map[string]interface{}{"desiredCount": 1}
		paragraphClass.ReplicationConfig = &models.ReplicationConfig{Factor: 3}
		paragraphClass.Vectorizer = "none"
		ensureClass(t, paragraphClass)
	})

	mustRun(t, "verify all 3 nodes report shard loaded", func(t *testing.T) {
		// Ingesting before every shard is loaded races the founders' join-barrier reload.
		waitForSelfRecoveryToSettle(t, allNodes, 3*time.Minute)
		waitShardsLoaded(t, paragraphClass.Class, 1)
	})

	mustRun(t, "ingest objects", func(t *testing.T) {
		batch := make([]*models.Object, objCount)
		for i := 0; i < objCount; i++ {
			batch[i] = articles.NewParagraph().
				WithID(objID(i)).
				WithContents(fmt.Sprintf("paragraph#%d", i)).
				Object()
		}
		submitBatch(t, batch, "")
	})

	mustRun(t, "force a RAFT snapshot before wipe", func(t *testing.T) {
		for i := 0; i < 3; i++ {
			forceRaftSnapshot(ctx, t, compose, i)
		}
	})

	mustRun(t, "wipe node-3 data and restart", func(t *testing.T) {
		opsBefore = mustSelfRecoveryOpTargets(t, wipedNodeName)
		wipeAndRestart(ctx, t, compose, wipedIdx)
	})

	mustRun(t, "reads at consistency=ONE keep working until node-3's SELF_RECOVERY op is READY", func(t *testing.T) {
		ids := []strfmt.UUID{objID(0), objID(objCount / 4), objID(objCount / 2), objID(3 * objCount / 4), objID(objCount - 1)}
		readUntilRecovered(t, compose.GetWeaviate().URI(), paragraphClass.Class, ids, wipedNodeName, opsBefore)
	})

	mustRun(t, "recovery completes and node-3 reports full object count", func(t *testing.T) {
		assertNodeRecovered(t, paragraphClass.Class, wipedNodeName, 1, int64(objCount))
	})

	mustRun(t, "direct query to node-3 returns full data at consistency=ONE", func(t *testing.T) {
		assert.EventuallyWithT(t, func(ct *assert.CollectT) {
			for i := 0; i < 10; i++ {
				id := objID(i)
				exists, err := common.ObjectExistsCL(t, compose.ContainerURI(wipedIdx), paragraphClass.Class, id, types.ConsistencyLevelOne)
				assert.NoError(ct, err)
				assert.True(ct, exists, "object %s missing on node-3", id)
			}
		}, 30*time.Second, 1*time.Second, "node-3 sampled data not available at consistency=ONE")
	})
}
