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
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	batchclient "github.com/weaviate/weaviate/client/batch"
	"github.com/weaviate/weaviate/client/nodes"
	"github.com/weaviate/weaviate/client/replication"
	clschema "github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/verbosity"
	"github.com/weaviate/weaviate/test/acceptance/replication/common"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

// mustRun stops the pipeline when a prerequisite stage fails, instead of burning later stages' long waits.
func mustRun(t *testing.T, name string, f func(t *testing.T)) {
	t.Helper()
	if !t.Run(name, f) {
		t.FailNow()
	}
}

// ensureClass retries across transient leader-forwarding drops right after formation.
func ensureClass(t *testing.T, c *models.Class) {
	t.Helper()
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		params := clschema.NewSchemaObjectsCreateParams().WithObjectClass(c)
		if _, err := helper.Client(t).Schema.SchemaObjectsCreate(params, nil); err != nil {
			getParams := clschema.NewSchemaObjectsGetParams().WithClassName(c.Class)
			if _, gerr := helper.Client(t).Schema.SchemaObjectsGet(getParams, nil); gerr != nil {
				require.NoError(ct, err)
			}
		}
	}, 30*time.Second, 1*time.Second, "class %s never created", c.Class)
}

func ensureTenants(t *testing.T, class string, tenants []*models.Tenant) {
	t.Helper()
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		params := clschema.NewTenantsCreateParams().WithClassName(class).WithBody(tenants)
		if _, err := helper.Client(t).Schema.TenantsCreate(params, nil); err != nil {
			existing, gerr := helper.Client(t).Schema.TenantsGet(clschema.NewTenantsGetParams().WithClassName(class), nil)
			if gerr == nil && existing.Payload != nil && len(existing.Payload) >= len(tenants) {
				return
			}
			require.NoError(ct, err)
		}
	}, 30*time.Second, 1*time.Second, "tenants on %s never created", class)
}

// srClusterCfg toggles per-test cluster knobs on the shared SELF_RECOVERY base env.
type srClusterCfg struct {
	debugPort        bool // /debug/* endpoints (forceRaftSnapshot, postDebug)
	raftTrailingLogs bool // RAFT_TRAILING_LOGS=1 to force snapshot-based rejoin
	asyncDisabled    bool // sync replication (tests that assert exact counts mid-recovery)
	lazyLoading      bool // force lazy shard loading with warmupMinObjects as the sweep threshold
	warmupMinObjects int
	persistentData   bool // keep /data across a stop/start (tmpfs is lost on stop)
	concurrency      int  // SELF_RECOVERY_CONCURRENCY; 0 keeps the suite default of 4
	unlicensed       bool // omit LICENSE_KEY: the flag is on but no new recovery may start
	flushAfter1s     bool // flush memtables after 1 s, not 60 s, because verbose object counts only see flushed segments
}

// startSelfRecoveryCluster boots a 3-node cluster, registers teardown, points the client at node-0.
func startSelfRecoveryCluster(ctx context.Context, t *testing.T, cfg srClusterCfg) *docker.DockerCompose {
	t.Helper()
	concurrency := cfg.concurrency
	if concurrency == 0 {
		concurrency = 4
	}
	b := docker.New().
		WithWeaviateCluster(3).
		WithWeaviateEnv("SELF_RECOVERY_ENABLED", "true").
		WithWeaviateEnv("SELF_RECOVERY_CONCURRENCY", strconv.Itoa(concurrency)).
		WithWeaviateEnv("REPLICA_MOVEMENT_ENABLED", "true")
	if !cfg.unlicensed {
		b = b.WithWeaviateLicense()
	}
	if !cfg.persistentData {
		b = b.WithWeaviateTmpfsData()
	}
	if cfg.lazyLoading {
		b = b.WithWeaviateEnv("LAZY_LOAD_SHARD_COUNT_THRESHOLD", "0").
			WithWeaviateEnv("LAZY_LOAD_SHARD_WARMUP_MIN_OBJECTS", strconv.Itoa(cfg.warmupMinObjects))
	}
	if cfg.asyncDisabled {
		b = b.WithWeaviateEnv("ASYNC_REPLICATION_DISABLED", "true")
	}
	if cfg.raftTrailingLogs {
		b = b.WithWeaviateEnv("RAFT_TRAILING_LOGS", "1")
	}
	if cfg.flushAfter1s {
		// At the default reuse size of 4096 bytes, a memtable with a smaller log is never flushed, so its objects are never counted.
		b = b.WithWeaviateEnv("PERSISTENCE_MEMTABLES_FLUSH_DIRTY_AFTER_SECONDS", "1").
			WithWeaviateEnv("PERSISTENCE_MAX_REUSE_WAL_SIZE", "0")
	}
	if cfg.debugPort {
		b = b.WithWeaviateWithDebugPort()
	}
	compose, err := b.Start(ctx)
	require.NoError(t, err)
	// Fresh ctx: t.Cleanup runs after the test's own defer cancel().
	t.Cleanup(func() {
		termCtx, termCancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer termCancel()
		if err := compose.Terminate(termCtx); err != nil {
			t.Errorf("terminate compose: %v", err)
		}
	})
	helper.SetupClient(compose.GetWeaviate().URI())
	return compose
}

// assertNodeLogContains blocks until node idx's full log contains needle.
func assertNodeLogContains(ctx context.Context, t *testing.T, compose *docker.DockerCompose, idx int, needle string) {
	t.Helper()
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		log, err := nodeLog(ctx, compose, idx)
		require.NoError(ct, err, "node %d: read log", idx)
		require.Contains(ct, log, needle, "node %d log", idx)
	}, time.Minute, 2*time.Second, "node %d log never contained %q", idx, needle)
}

func nodeLog(ctx context.Context, compose *docker.DockerCompose, idx int) (string, error) {
	node, err := compose.ContainerAt(idx)
	if err != nil {
		return "", err
	}
	logs, err := node.Container().Logs(ctx)
	if err != nil {
		return "", err
	}
	defer logs.Close()
	buf, err := io.ReadAll(logs)
	return string(buf), err
}

// scheduledRecoveries returns the log lines with which the nodes queued recoveries for class.
// It reads the logs because the recovery of a shard that is empty on every node ends without an op.
func scheduledRecoveries(ctx context.Context, t *testing.T, compose *docker.DockerCompose, class string) []string {
	t.Helper()
	var scheduled []string
	for idx := range 3 {
		log, err := nodeLog(ctx, compose, idx)
		require.NoError(t, err, "node %d: read log", idx)
		for line := range strings.Lines(log) {
			if strings.Contains(line, "recovery from peer scheduled") && strings.Contains(line, class) {
				scheduled = append(scheduled, line)
			}
		}
	}
	return scheduled
}

// waitClusterHealthy blocks until all 3 nodes report HEALTHY.
func waitClusterHealthy(t *testing.T) {
	t.Helper()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		body, err := helper.Client(t).Nodes.NodesGet(nodes.NewNodesGetParams(), nil)
		require.NoError(ct, err)
		require.NotNil(ct, body.Payload)
		require.Len(ct, body.Payload.Nodes, 3, "expected 3 cluster nodes")
		for _, n := range body.Payload.Nodes {
			require.Equal(ct, "HEALTHY", *n.Status, "node %s status", n.Name)
		}
	}, 3*time.Minute, 1*time.Second)
}

// waitShardsLoaded: write-readiness before a wipe.
func waitShardsLoaded(t *testing.T, class string, shardsPerNode int) {
	t.Helper()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		verbose := verbosity.OutputVerbose
		body, err := helper.Client(t).Nodes.NodesGetClass(
			nodes.NewNodesGetClassParams().WithOutput(&verbose).WithClassName(class), nil)
		require.NoError(ct, err)
		require.NotNil(ct, body.Payload)
		require.Len(ct, body.Payload.Nodes, 3)
		for _, n := range body.Payload.Nodes {
			require.Len(ct, n.Shards, shardsPerNode, "node %s shard count", n.Name)
			for _, s := range n.Shards {
				require.True(ct, s.Loaded, "node %s shard %s not write-ready", n.Name, s.Name)
			}
		}
	}, 3*time.Minute, 1*time.Second)
}

// waitShardsPresent: every node lists shardsPerNode shards of class, loaded or not.
func waitShardsPresent(t *testing.T, class string, shardsPerNode int) {
	t.Helper()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		verbose := verbosity.OutputVerbose
		body, err := helper.Client(t).Nodes.NodesGetClass(
			nodes.NewNodesGetClassParams().WithOutput(&verbose).WithClassName(class), nil)
		require.NoError(ct, err)
		require.NotNil(ct, body.Payload)
		require.Len(ct, body.Payload.Nodes, 3)
		for _, n := range body.Payload.Nodes {
			require.Len(ct, n.Shards, shardsPerNode, "node %s shard count", n.Name)
		}
	}, 3*time.Minute, 1*time.Second)
}

// submitBatch retries until the batch succeeds with no per-object errors; cl="" = default.
func submitBatch(t *testing.T, objs []*models.Object, cl types.ConsistencyLevel) {
	t.Helper()
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		params := batchclient.NewBatchObjectsCreateParams().
			WithBody(batchclient.BatchObjectsCreateBody{Objects: objs})
		if cl != "" {
			cls := string(cl)
			params = params.WithConsistencyLevel(&cls)
		}
		resp, err := helper.Client(t).Batch.BatchObjectsCreate(params, nil)
		require.NoError(ct, err)
		require.NotNil(ct, resp)
		for _, o := range resp.Payload {
			if o.Result != nil && o.Result.Errors != nil && len(o.Result.Errors.Error) > 0 {
				require.Failf(ct, "batch ingest had per-object errors", "%v", o.Result.Errors.Error[0].Message)
			}
		}
	}, 60*time.Second, 1*time.Second, "batch ingest never succeeded")
}

// wipeAndRestart erases node idx's data, restarts it, re-points the client at node-0.
func wipeAndRestart(ctx context.Context, t *testing.T, compose *docker.DockerCompose, idx int) {
	t.Helper()
	common.WipeNodeDataAt(ctx, t, compose, idx)
	common.StartNodeAt(ctx, t, compose, idx)
	helper.SetupClient(compose.GetWeaviate().URI())
}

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

// readUntilRecovered reads ids of class through uri at consistency=ONE until node's ops registered since opsBefore are all READY and cover every one of recovering, which are single-shard collections.
func readUntilRecovered(t *testing.T, uri, class string, ids []strfmt.UUID, node string, opsBefore map[string]string, recovering []string) {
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
		allReady := true
		ready := map[string]bool{}
		for _, op := range body.Payload {
			if op.Type == nil || *op.Type != "SELF_RECOVERY" || op.ID == nil || op.Collection == nil {
				continue
			}
			if _, seen := opsBefore[op.ID.String()]; seen {
				continue
			}
			if op.Status == nil || op.Status.State != models.ReplicationReplicateDetailsReplicaStatusStateREADY {
				allReady = false
				continue
			}
			ready[*op.Collection] = true
		}
		// Ops register one by one, so all READY is not enough while a collection has none yet.
		for _, c := range recovering {
			allReady = allReady && ready[c]
		}
		if allReady {
			t.Logf("recovery finished after %d probes", probes)
			return
		}
	}
	dumpSelfRecoveryOps(t, node)
	t.Fatalf("%s did not get a READY SELF_RECOVERY op for each of %v within the deadline; %d probes succeeded", node, recovering, probes)
}

// waitSelfRecoveryOpFired blocks until a SELF_RECOVERY op exists for node.
func waitSelfRecoveryOpFired(t *testing.T, node string) {
	t.Helper()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		found, err := hasSelfRecoveryOp(t, node)
		require.NoError(ct, err)
		assert.True(ct, found, "expected a SELF_RECOVERY op for %s", node)
	}, 5*time.Minute, 1*time.Second, "no SELF_RECOVERY op observed for the wiped node")
}

func selfRecoveryOpsByNode(t *testing.T, nodeNames []string) map[string]map[string]string {
	t.Helper()
	ops := map[string]map[string]string{}
	for _, node := range nodeNames {
		ops[node] = mustSelfRecoveryOpTargets(t, node)
	}
	return ops
}

// requireRecoveredOnly fails unless the ops registered since before, finished ones included, are exactly want on each node.
// It first waits until no shard of classes reads RECOVERING, as one does while its recovery is queued and has no op yet.
func requireRecoveredOnly(t *testing.T, before map[string]map[string]string, classes []string, want map[string][]string) {
	t.Helper()
	for node, ops := range before {
		for _, class := range classes {
			waitNoShardRecovering(t, class, node)
		}
		require.ElementsMatch(t, want[node], mustNewSelfRecoveryTargets(t, node, ops), "SELF_RECOVERY ops of %s", node)
	}
}

func shardStatusesOnNode(t *testing.T, class, node string) (map[string]*models.NodeShardStatus, error) {
	t.Helper()
	verbose := verbosity.OutputVerbose
	body, err := helper.Client(t).Nodes.NodesGetClass(
		nodes.NewNodesGetClassParams().WithOutput(&verbose).WithClassName(class), nil)
	if err != nil {
		return nil, err
	}
	statuses := map[string]*models.NodeShardStatus{}
	for _, n := range body.Payload.Nodes {
		if n.Name != node {
			continue
		}
		for _, s := range n.Shards {
			statuses[s.Name] = s
		}
	}
	return statuses, nil
}

// waitNoShardRecovering: queued submissions are invisible to the op list, so wait on shard status too.
func waitNoShardRecovering(t *testing.T, class, node string) {
	t.Helper()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		statuses, err := shardStatusesOnNode(t, class, node)
		require.NoError(ct, err)
		require.NotEmpty(ct, statuses)
		for shard, s := range statuses {
			require.NotEqual(ct, "RECOVERING", s.VectorIndexingStatus, "node %s shard %s still recovering", node, shard)
		}
	}, 5*time.Minute, 1*time.Second, "node %s still has a recovering shard of %s", node, class)
}

// assertShardLoadedState blocks until node reports each named shard with the wanted Loaded flag.
func assertShardLoadedState(t *testing.T, class, node string, want map[string]bool) {
	t.Helper()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		statuses, err := shardStatusesOnNode(t, class, node)
		require.NoError(ct, err)
		for shard, loaded := range want {
			require.Contains(ct, statuses, shard, "node %s shard %s", node, shard)
			assert.Equal(ct, loaded, statuses[shard].Loaded, "node %s shard %s loaded", node, shard)
		}
	}, 3*time.Minute, 1*time.Second, "node %s never reported the wanted loaded state", node)
}

// assertShardObjectCount blocks until node reports the shard loaded with wantCount objects.
func assertShardObjectCount(t *testing.T, class, node, shard string, wantCount int64) {
	t.Helper()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		statuses, err := shardStatusesOnNode(t, class, node)
		require.NoError(ct, err)
		require.Contains(ct, statuses, shard)
		require.True(ct, statuses[shard].Loaded, "node %s shard %s loaded", node, shard)
		assert.Equal(ct, wantCount, statuses[shard].ObjectCount, "node %s shard %s object count", node, shard)
	}, 3*time.Minute, 1*time.Second, "node %s shard %s never reported %d objects", node, shard, wantCount)
}

func srMultiShardClass(name string, shards int) *models.Class {
	c := srParagraphClass(name)
	c.ShardingConfig = map[string]interface{}{"desiredCount": shards}
	return c
}

func classDirInContainer(class string) string {
	return "/data/" + strings.ToLower(class)
}

func shardDirInContainer(class, shard string) string {
	return classDirInContainer(class) + "/" + shard
}

// removePathsAndKill refuses a missing path, removes the rest, then SIGKILLs: a graceful stop would flush into them.
func removePathsAndKill(ctx context.Context, t *testing.T, compose *docker.DockerCompose, idx int, paths ...string) {
	t.Helper()
	c, err := compose.ContainerAt(idx)
	require.NoError(t, err, "removePathsAndKill: container at index %d", idx)
	cmd := append([]string{"sh", "-c", `for p in "$@"; do test -d "$p" || exit 3; done; rm -rf "$@"`, "sh"}, paths...)
	code, _, err := c.Container().Exec(ctx, cmd)
	require.NoError(t, err, "removePathsAndKill: exec rm %v", paths)
	require.Equal(t, 0, code, "removePathsAndKill: rm %v on node %d exited %d", paths, idx, code)
	common.StopNodeAtWithTimeout(ctx, t, compose, idx, 0)
}

func removeShardDirsAndKill(ctx context.Context, t *testing.T, compose *docker.DockerCompose, idx int, class string, shards ...string) {
	t.Helper()
	paths := make([]string, len(shards))
	for i, shard := range shards {
		paths[i] = shardDirInContainer(class, shard)
	}
	removePathsAndKill(ctx, t, compose, idx, paths...)
}

func removeClassDirAndKill(ctx context.Context, t *testing.T, compose *docker.DockerCompose, idx int, class string) {
	t.Helper()
	removePathsAndKill(ctx, t, compose, idx, classDirInContainer(class))
}

// startNode starts node idx and re-points the client at node-0.
func startNode(ctx context.Context, t *testing.T, compose *docker.DockerCompose, idx int) {
	t.Helper()
	common.StartNodeAt(ctx, t, compose, idx)
	helper.SetupClient(compose.GetWeaviate().URI())
}

// selfRecoveryOpTargets maps op id to "collection/shard" for node's SELF_RECOVERY ops.
func selfRecoveryOpTargets(t *testing.T, targetNode string) (map[string]string, error) {
	t.Helper()
	body, err := helper.Client(t).Replication.ListReplication(
		replication.NewListReplicationParams().WithTargetNode(&targetNode), nil)
	if err != nil {
		return nil, err
	}
	targets := map[string]string{}
	for _, op := range body.Payload {
		if op.Type == nil || *op.Type != "SELF_RECOVERY" || op.ID == nil || op.Collection == nil || op.Shard == nil {
			continue
		}
		targets[op.ID.String()] = *op.Collection + "/" + *op.Shard
	}
	return targets, nil
}

func mustSelfRecoveryOpTargets(t *testing.T, targetNode string) map[string]string {
	t.Helper()
	targets, err := selfRecoveryOpTargets(t, targetNode)
	require.NoError(t, err)
	return targets
}

// newSelfRecoveryTargets: sorted "collection/shard" of the ops registered since before.
func newSelfRecoveryTargets(t *testing.T, targetNode string, before map[string]string) ([]string, error) {
	t.Helper()
	targets, err := selfRecoveryOpTargets(t, targetNode)
	if err != nil {
		return nil, err
	}
	var out []string
	for id, target := range targets {
		if _, seen := before[id]; !seen {
			out = append(out, target)
		}
	}
	sort.Strings(out)
	return out, nil
}

func mustNewSelfRecoveryTargets(t *testing.T, targetNode string, before map[string]string) []string {
	t.Helper()
	targets, err := newSelfRecoveryTargets(t, targetNode, before)
	require.NoError(t, err)
	return targets
}

func waitNewSelfRecoveryOp(t *testing.T, targetNode string, before map[string]string) {
	t.Helper()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		targets, err := newSelfRecoveryTargets(t, targetNode, before)
		require.NoError(ct, err)
		assert.NotEmpty(ct, targets, "expected a new SELF_RECOVERY op for %s", targetNode)
	}, 5*time.Minute, 1*time.Second, "no new SELF_RECOVERY op observed for %s", targetNode)
}

// waitShardObjectCounts blocks until node's loaded shards of class total wantTotal objects; the verbose count lags ingest.
func waitShardObjectCounts(t *testing.T, class, node string, wantTotal int64) map[string]int64 {
	t.Helper()
	counts := map[string]int64{}
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		statuses, err := shardStatusesOnNode(t, class, node)
		require.NoError(ct, err)
		require.NotEmpty(ct, statuses, "node %s lists no shards of %s", node, class)
		next := map[string]int64{}
		var total int64
		for name, s := range statuses {
			require.True(ct, s.Loaded, "node %s shard %s loaded", node, name)
			next[name] = s.ObjectCount
			total += s.ObjectCount
		}
		require.Equal(ct, wantTotal, total, "node %s object total for %s", node, class)
		counts = next
	}, 3*time.Minute, 1*time.Second, "node %s never reported %d objects for %s", node, wantTotal, class)
	return counts
}

// assertShardObjectCounts blocks until node reports every shard in want loaded with that count.
func assertShardObjectCounts(t *testing.T, class, node string, want map[string]int64) {
	t.Helper()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		statuses, err := shardStatusesOnNode(t, class, node)
		require.NoError(ct, err)
		for shard, count := range want {
			require.Contains(ct, statuses, shard, "node %s shard %s", node, shard)
			require.True(ct, statuses[shard].Loaded, "node %s shard %s loaded", node, shard)
			assert.Equal(ct, count, statuses[shard].ObjectCount, "node %s shard %s object count", node, shard)
		}
	}, 3*time.Minute, 1*time.Second, "node %s never reported the wanted object counts for %s", node, class)
}

func readObjectsFromNode(t *testing.T, compose *docker.DockerCompose, class, idPrefix string, n int, node string) {
	t.Helper()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		for i := 0; i < n; i++ {
			id := strfmt.UUID(fmt.Sprintf("%s-%012d", idPrefix, i+1))
			obj, err := common.GetObjectFromNode(t, compose.GetWeaviate().URI(), class, id, node)
			assert.NoError(ct, err)
			assert.NotNil(ct, obj, "object %s missing on %s", id, node)
		}
	}, 30*time.Second, 1*time.Second, "objects of %s not readable on %s", class, node)
}

// assertNodeRecovered blocks until node reports wantShards loaded shards with wantCount objects each.
func assertNodeRecovered(t *testing.T, class, node string, wantShards int, wantCount int64) {
	t.Helper()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		verbose := verbosity.OutputVerbose
		body, err := helper.Client(t).Nodes.NodesGetClass(
			nodes.NewNodesGetClassParams().WithOutput(&verbose).WithClassName(class), nil)
		require.NoError(ct, err)
		require.NotNil(ct, body.Payload)
		for _, n := range body.Payload.Nodes {
			if n.Name != node {
				continue
			}
			require.Len(ct, n.Shards, wantShards)
			for _, s := range n.Shards {
				assert.True(ct, s.Loaded, "shard %s loaded after recovery", s.Name)
				assert.Equal(ct, wantCount, s.ObjectCount, "shard %s object count after recovery", s.Name)
			}
		}
	}, 5*time.Minute, 2*time.Second, "wiped node did not report full object count after recovery")
}
