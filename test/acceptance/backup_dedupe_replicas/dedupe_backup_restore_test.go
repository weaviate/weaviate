//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

// Package backup_dedupe_replicas_test proves dedupeReplicas backup and fan-out restore on a real 3-node cluster with minio.
package backup_dedupe_replicas_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	minioCredentials "github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tcexec "github.com/testcontainers/testcontainers-go/exec"

	"github.com/weaviate/weaviate/client/backups"
	"github.com/weaviate/weaviate/client/batch"
	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/cluster/router/types"
	entbackup "github.com/weaviate/weaviate/entities/backup"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/acceptance/replication/common"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	ubak "github.com/weaviate/weaviate/usecases/backup"
)

const (
	bucketName = "backups"
	regionName = "us-east-1"
	backendS3  = "s3"
	// Chunk data must dominate descriptor metadata or the size comparison is meaningless.
	numObjects = 2000
	// requireReadOnEveryNode runs this many reads at once.
	parallelReads = 16
)

var nodeNames = []string{docker.Weaviate0, docker.Weaviate1, docker.Weaviate2}

// Planning (10s cutoff lead + budget) must stay under the helper client's 30s HTTP timeout.
func dedupeBackupConfig() *models.BackupConfig {
	cfg := helper.DefaultBackupConfig()
	cfg.DedupeReplicas = true
	cfg.DedupeConvergenceTimeoutSeconds = 15
	return cfg
}

// createBackupWithTimeout widens the per-request HTTP timeout for creates expected to exhaust the planning budget.
func createBackupWithTimeout(t *testing.T, cfg *models.BackupConfig, className, backupID string, timeout time.Duration) error {
	params := backups.NewBackupsCreateParams().
		WithTimeout(timeout).
		WithBackend(backendS3).
		WithBody(&models.BackupCreateRequest{ID: backupID, Include: []string{className}, Config: cfg})
	_, err := helper.Client(t).Backups.BackupsCreate(params, nil)
	return err
}

func clusterURIs(compose *docker.DockerCompose) []string {
	return []string{
		compose.GetWeaviate().ClusterURI(),
		compose.GetWeaviateNode(2).ClusterURI(),
		compose.GetWeaviateNode(3).ClusterURI(),
	}
}

func tryCreateCheckpoint(clusterURI, className string, shards []string, cutoffMs, createdAtMs int64) error {
	body, err := json.Marshal(map[string]any{
		"shards":        shards,
		"cutoff_ms":     cutoffMs,
		"created_at_ms": createdAtMs,
	})
	if err != nil {
		return err
	}
	uri := clusterURI
	if !strings.HasPrefix(uri, "http://") {
		uri = "http://" + uri
	}
	resp, err := http.Post(fmt.Sprintf("%s/replicas/indices/%s/async-checkpoint", uri, className),
		"application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	raw, err := io.ReadAll(resp.Body)
	if err = errors.Join(err, resp.Body.Close()); err != nil {
		return fmt.Errorf("create checkpoint on %s: read response: %w", clusterURI, err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("create checkpoint on %s: %d: %s", clusterURI, resp.StatusCode, raw)
	}
	return nil
}

// waitForCheckpointCapability probes until every node can host a checkpoint for every shard; the throttled hashtree init scan makes creates fail transiently after class creation.
func waitForCheckpointCapability(t *testing.T, compose *docker.DockerCompose, className string, shards []string) {
	t.Helper()
	clusters := clusterURIs(compose)
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		createdAt := time.Now().UTC()
		cutoffMs := createdAt.Add(time.Hour).UnixMilli()
		for _, cluster := range clusters {
			require.NoError(ct, tryCreateCheckpoint(cluster, className, shards, cutoffMs, createdAt.UnixMilli()))
		}
		defer func() {
			for _, cluster := range clusters {
				assert.NoError(ct, common.TryDeleteAsyncCheckpoint(cluster, className, shards))
			}
		}()
		for _, cluster := range clusters {
			statuses, err := common.TryAsyncCheckpointStatus(cluster, className, shards)
			require.NoError(ct, err)
			for _, shard := range shards {
				entry, ok := statuses[shard]
				require.True(ct, ok, "no checkpoint entry for shard %q on %s", shard, cluster)
				require.NotZero(ct, entry.CutoffMs, "inactive checkpoint for shard %q on %s", shard, cluster)
			}
		}
	}, 2*time.Minute, time.Second)
}

func minioClient(t *testing.T, minioURI string) *minio.Client {
	t.Helper()
	client, err := minio.New(minioURI, &minio.Options{
		Creds:  minioCredentials.NewStaticV4("aws_access_key", "aws_secret_key", ""),
		Secure: false,
	})
	require.NoError(t, err)
	return client
}

// readJSONObject is false only for a missing key; any other read failure fails the test so holder maps never build from partial data.
func readJSONObject(t *testing.T, client *minio.Client, key string, out any) bool {
	t.Helper()
	obj, err := client.GetObject(context.Background(), bucketName, key, minio.GetObjectOptions{})
	require.NoError(t, err)
	raw, err := io.ReadAll(obj)
	require.NoError(t, obj.Close())
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return false
	}
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, out))
	return true
}

// shardHolders maps each shard of className to the node prefixes that archived it.
func shardHolders(t *testing.T, client *minio.Client, backupID, className string) (map[string][]string, map[string]*entbackup.BackupDescriptor) {
	t.Helper()
	holders := map[string][]string{}
	metas := map[string]*entbackup.BackupDescriptor{}
	for _, node := range nodeNames {
		var meta entbackup.BackupDescriptor
		if !readJSONObject(t, client, fmt.Sprintf("%s/%s/%s", backupID, node, ubak.BackupFile), &meta) {
			continue
		}
		metas[node] = &meta
		for _, cls := range meta.Classes {
			if cls.Name != className {
				continue
			}
			for _, sd := range cls.Shards {
				require.Equal(t, node, sd.Node, "shard %q under prefix %q claims node %q", sd.Name, node, sd.Node)
				holders[sd.Name] = append(holders[sd.Name], node)
			}
		}
	}
	return holders, metas
}

// assertLogicalSizeInvariants pins global == Σ node entries and dedupeSkippedBytes == global − Σ per-node physical sizes; holds for deduped (skipped > 0) and plain (skipped == 0) artifacts alike.
func assertLogicalSizeInvariants(t *testing.T, client *minio.Client, backupID string) entbackup.DistributedBackupDescriptor {
	t.Helper()
	var global entbackup.DistributedBackupDescriptor
	require.True(t, readJSONObject(t, client, fmt.Sprintf("%s/%s", backupID, ubak.GlobalBackupFile), &global))
	var nodeSum int64
	for _, nd := range global.Nodes {
		nodeSum += nd.PreCompressionSizeBytes
	}
	require.Equal(t, global.PreCompressionSizeBytes, nodeSum)
	var physical int64
	for _, node := range nodeNames {
		var meta entbackup.BackupDescriptor
		if readJSONObject(t, client, fmt.Sprintf("%s/%s/%s", backupID, node, ubak.BackupFile), &meta) {
			physical += meta.PreCompressionSizeBytes
		}
	}
	require.Equal(t, global.PreCompressionSizeBytes-physical, global.DedupeSkippedBytes)
	return global
}

func backupTotalSize(t *testing.T, client *minio.Client, backupID string) int64 {
	t.Helper()
	total := int64(0)
	for object := range client.ListObjects(context.Background(), bucketName, minio.ListObjectsOptions{Recursive: true}) {
		require.NoError(t, object.Err)
		if strings.HasPrefix(object.Key, backupID+"/") {
			total += object.Size
		}
	}
	return total
}

func seedObjects(t *testing.T, host, className string, n int) []strfmt.UUID {
	t.Helper()
	batch := make([]*models.Object, n)
	ids := make([]strfmt.UUID, n)
	for i := range batch {
		ids[i] = strfmt.UUID(uuid.NewString())
		batch[i] = &models.Object{
			Class:      className,
			ID:         ids[i],
			Properties: map[string]any{"contents": fmt.Sprintf("object#%d %s%s%s", i, uuid.NewString(), uuid.NewString(), uuid.NewString())},
		}
	}
	// CL=ALL makes replicas identical at write time, so roots converge without async-rep lag.
	common.CreateObjectsCL(t, host, batch, types.ConsistencyLevelAll)
	return ids
}

// requireOnEveryNode reads node-locally on all replicas right after restore, proving fan-out rather than async-rep healing.
func requireOnEveryNode(t *testing.T, host, className string, ids []strfmt.UUID) {
	t.Helper()
	requireReadOnEveryNode(t, ids, func(node string, id strfmt.UUID) (*models.Object, error) {
		return common.GetObjectFromNode(t, host, className, id, node)
	})
}

// requireReadOnEveryNode retries transient read errors within a shared settle budget (restored shards load lazily), but a clean not-found fails immediately: retrying it would let async-rep healing mask a fan-out gap.
func requireReadOnEveryNode(t *testing.T, ids []strfmt.UUID, read func(node string, id strfmt.UUID) (*models.Object, error)) {
	t.Helper()
	settleBy := time.Now().Add(2 * time.Minute)
	eg, ctx := enterrors.NewErrorGroupWithContextWrapper(logrus.New(), context.Background())
	eg.SetLimit(parallelReads)
	for _, node := range nodeNames {
		for _, id := range ids {
			eg.Go(func() error {
				if ctx.Err() != nil {
					return ctx.Err() // another read already failed
				}
				obj, err := read(node, id)
				for err != nil && !isObjectNotFound(err) && ctx.Err() == nil && time.Now().Before(settleBy) {
					time.Sleep(time.Second)
					obj, err = read(node, id)
				}
				if err != nil {
					return fmt.Errorf("object %s missing on %s: %w", id, node, err)
				}
				if obj == nil {
					return fmt.Errorf("read of object %s on %s returned no object", id, node)
				}
				return nil
			})
		}
	}
	require.NoError(t, eg.Wait())
}

func isObjectNotFound(err error) bool {
	var notFound *objects.ObjectsClassGetNotFound
	return errors.As(err, &notFound)
}

func restoreErrorMessage(err error) string {
	return helper.BackupRestoreErrorMessage(err)
}

// dumpNodeLogs surfaces backup-relevant container log lines on failure.
func dumpNodeLogs(t *testing.T, compose *docker.DockerCompose) {
	if !t.Failed() {
		return
	}
	for i := 1; i <= 3; i++ {
		node := compose.GetWeaviateNode(i)
		if node == nil {
			continue
		}
		reader, err := node.Container().Logs(context.Background())
		if err != nil {
			t.Logf("[%s] open container logs: %v", node.Name(), err)
			continue
		}
		raw, err := io.ReadAll(reader)
		if err = errors.Join(err, reader.Close()); err != nil {
			t.Logf("[%s] read container logs: %v", node.Name(), err)
		}
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.Contains(line, "dedupe") || strings.Contains(line, "restore") ||
				strings.Contains(line, "backup") && strings.Contains(line, "error") {
				t.Logf("[%s] %s", node.Name(), line)
			}
		}
	}
}

func startDedupeCluster(ctx context.Context, t *testing.T) *docker.DockerCompose {
	t.Helper()
	compose, err := docker.New().
		WithWeaviateCluster(3).
		WithBackendS3(bucketName, regionName).
		WithWeaviateEnv("BACKUP_DEDUPE_ENABLED", "true").
		WithWeaviateLicense().
		Start(ctx)
	require.NoError(t, err)
	return compose
}

func restoreAndVerify(t *testing.T, host, className, backupID string, ids []strfmt.UUID) {
	t.Helper()
	_, err := helper.RestoreBackup(t, helper.DefaultRestoreConfig(), className, backendS3, backupID, nil, false)
	if err != nil {
		t.Fatalf("restore refused: %s", restoreErrorMessage(err))
	}
	helper.ExpectBackupEventuallyRestored(t, backupID, backendS3, nil, helper.WithDeadline(4*time.Minute))
	requireOnEveryNode(t, host, className, ids)
	require.EqualValues(t, len(ids), common.CountObjects(t, host, className))
}

func newReplicatedClass(name string) *models.Class {
	return &models.Class{
		Class:             name,
		Vectorizer:        "none",
		ReplicationConfig: &models.ReplicationConfig{Factor: 3},
		Properties: []*models.Property{
			{Name: "contents", DataType: []string{"text"}},
		},
	}
}

func TestBackupDedupeReplicas(t *testing.T) {
	ctx := context.Background()

	compose := startDedupeCluster(ctx, t)
	defer func() {
		require.NoError(t, compose.Terminate(ctx))
	}()

	host := compose.GetWeaviate().URI()
	helper.SetupClient(host)
	defer helper.ResetClient()
	defer dumpNodeLogs(t, compose)

	minioC := minioClient(t, compose.GetMinIO().URI())

	const (
		className       = "DedupeArticles"
		backupID        = "dedupe-backup-1"
		controlBackupID = "dedupe-control-1"
	)
	var ids []strfmt.UUID

	t.Run("seed replicated class", func(t *testing.T) {
		helper.CreateClass(t, newReplicatedClass(className))
		ids = seedObjects(t, host, className, numObjects)
	})

	shards := common.DiscoverShards(t, host, className)
	require.NotEmpty(t, shards)
	waitForCheckpointCapability(t, compose, className, shards)

	t.Run("deduped backup archives each shard under exactly one node", func(t *testing.T) {
		_, err := helper.CreateBackup(t, dedupeBackupConfig(), className, backendS3, backupID)
		require.NoError(t, err)
		helper.ExpectBackupEventuallyCreated(t, backupID, backendS3, nil, helper.WithDeadline(4*time.Minute))

		var global entbackup.DistributedBackupDescriptor
		require.True(t, readJSONObject(t, minioC, fmt.Sprintf("%s/%s", backupID, ubak.GlobalBackupFile), &global))
		assert.Equal(t, ubak.VersionDedupeReplicas, global.Version)
		assert.True(t, global.DedupeReplicas)

		holders, metas := shardHolders(t, minioC, backupID, className)
		seen := map[string]struct{}{}
		for shard, nodes := range holders {
			assert.Len(t, nodes, 1, "shard %q archived by %v, want exactly one node", shard, nodes)
			seen[shard] = struct{}{}
		}
		for _, shard := range shards {
			assert.Contains(t, seen, shard, "shard %q missing from the artifact", shard)
		}
		for node, meta := range metas {
			assert.Equal(t, ubak.VersionDedupeReplicas, meta.Version, "node %s meta version", node)
			assert.True(t, meta.DedupeReplicas, "node %s meta flag", node)
		}
	})

	t.Run("no checkpoints stay active after planning", func(t *testing.T) {
		for _, cluster := range clusterURIs(compose) {
			for shard, entry := range common.AsyncCheckpointStatus(t, cluster, className, shards) {
				assert.Zero(t, entry.CutoffMs, "shard %q on %s still has an active checkpoint", shard, cluster)
			}
		}
	})

	t.Run("deduped artifact is meaningfully smaller than all-replica", func(t *testing.T) {
		_, err := helper.CreateBackup(t, helper.DefaultBackupConfig(), className, backendS3, controlBackupID)
		require.NoError(t, err)
		helper.ExpectBackupEventuallyCreated(t, controlBackupID, backendS3, nil, helper.WithDeadline(4*time.Minute))

		var control entbackup.DistributedBackupDescriptor
		require.True(t, readJSONObject(t, minioC, fmt.Sprintf("%s/%s", controlBackupID, ubak.GlobalBackupFile), &control))
		assert.Equal(t, ubak.Version, control.Version)
		assert.False(t, control.DedupeReplicas)

		controlHolders, _ := shardHolders(t, minioC, controlBackupID, className)
		for shard, nodes := range controlHolders {
			assert.Len(t, nodes, 3, "control backup should archive shard %q on every replica", shard)
		}

		deduped, allReplica := backupTotalSize(t, minioC, backupID), backupTotalSize(t, minioC, controlBackupID)
		assert.Less(t, deduped, allReplica*60/100,
			"deduped backup (%d bytes) should be well under 60%% of the all-replica one (%d bytes)", deduped, allReplica)
	})

	t.Run("reported size is logical and matches the all-replica control", func(t *testing.T) {
		global := assertLogicalSizeInvariants(t, minioC, backupID)
		control := assertLogicalSizeInvariants(t, minioC, controlBackupID)

		require.Positive(t, control.PreCompressionSizeBytes)
		require.InEpsilon(t, control.PreCompressionSizeBytes, global.PreCompressionSizeBytes, 0.15,
			"deduped backup must report the logical size of the all-replica control")
		assert.Positive(t, global.DedupeSkippedBytes)
		assert.Zero(t, control.DedupeSkippedBytes)

		_, metas := shardHolders(t, minioC, backupID, className)
		skipperFound := false
		for node, meta := range metas {
			assert.Positive(t, global.Nodes[node].PreCompressionSizeBytes, "node %s entry", node)
			if global.Nodes[node].PreCompressionSizeBytes > meta.PreCompressionSizeBytes {
				skipperFound = true
			}
		}
		assert.True(t, skipperFound, "at least one skipping node must report more than it archived")

		statusResp, err := helper.Client(t).Backups.BackupsCreateStatus(
			backups.NewBackupsCreateStatusParams().WithBackend(backendS3).WithID(backupID), nil)
		require.NoError(t, err)
		assert.InDelta(t, float64(global.PreCompressionSizeBytes)/(1024*1024*1024), statusResp.Payload.Size, 1e-9)
	})

	t.Run("mixed eligibility keeps size invariants", func(t *testing.T) {
		const soloClass = "DedupeSolo"
		const mixedID = "dedupe-mixed-1"
		helper.CreateClass(t, &models.Class{
			Class:      soloClass,
			Vectorizer: "none",
			Properties: []*models.Property{{Name: "contents", DataType: []string{"text"}}},
		})
		defer helper.DeleteClass(t, soloClass)
		seedObjects(t, host, soloClass, 200)

		params := backups.NewBackupsCreateParams().WithBackend(backendS3).
			WithBody(&models.BackupCreateRequest{ID: mixedID, Include: []string{className, soloClass}, Config: dedupeBackupConfig()})
		_, err := helper.Client(t).Backups.BackupsCreate(params, nil)
		require.NoError(t, err)
		helper.ExpectBackupEventuallyCreated(t, mixedID, backendS3, nil, helper.WithDeadline(4*time.Minute))

		global := assertLogicalSizeInvariants(t, minioC, mixedID)
		require.True(t, global.DedupeReplicas)
		assert.Positive(t, global.DedupeSkippedBytes)
	})

	t.Run("restore with a non-injective node mapping is refused", func(t *testing.T) {
		_, err := helper.RestoreBackup(t, helper.DefaultRestoreConfig(), className, backendS3, backupID,
			map[string]string{docker.Weaviate1: docker.Weaviate0, docker.Weaviate2: docker.Weaviate0}, false)
		require.Error(t, err)
		assert.Contains(t, restoreErrorMessage(err), "injective node_mapping")
	})

	t.Run("restore with an unresolvable replica is refused with a hint", func(t *testing.T) {
		_, err := helper.RestoreBackup(t, helper.DefaultRestoreConfig(), className, backendS3, backupID,
			map[string]string{docker.Weaviate2: "ghost-node"}, false)
		require.Error(t, err)
		msg := restoreErrorMessage(err)
		assert.Contains(t, msg, "ghost-node")
		assert.Contains(t, msg, "node_mapping")
	})

	t.Run("restore fans the single copy out to every replica", func(t *testing.T) {
		helper.DeleteClass(t, className)
		restoreAndVerify(t, host, className, backupID, ids)
	})

	t.Run("backup under continuous writes completes without losing shards", func(t *testing.T) {
		const churnID = "dedupe-churn-1"
		stop := make(chan struct{})
		var writerErr error
		var ackedMu sync.Mutex
		var ackedIDs []strfmt.UUID
		client := helper.Client(t)
		writerDone := enterrors.GoWrapperWithErrorCh(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					id := strfmt.UUID(uuid.NewString())
					params := batch.NewBatchObjectsCreateParams().WithBody(batch.BatchObjectsCreateBody{
						Objects: []*models.Object{{
							Class:      className,
							ID:         id,
							Properties: map[string]any{"contents": fmt.Sprintf("churn#%d", i)},
						}},
					})
					resp, err := client.Batch.BatchObjectsCreate(params, nil)
					if err != nil {
						writerErr = err
						return
					}
					acked := true
					for _, item := range resp.Payload {
						if item.Result != nil && item.Result.Errors != nil && len(item.Result.Errors.Error) > 0 {
							acked = false
						}
					}
					if acked {
						ackedMu.Lock()
						ackedIDs = append(ackedIDs, id)
						ackedMu.Unlock()
					}
					time.Sleep(50 * time.Millisecond)
				}
			}
		}, logrus.New())

		time.Sleep(2 * time.Second)
		ackedMu.Lock()
		preBackupIDs := slices.Clone(ackedIDs)
		ackedMu.Unlock()

		require.NoError(t, createBackupWithTimeout(t, dedupeBackupConfig(), className, churnID, time.Minute))
		helper.ExpectBackupEventuallyCreated(t, churnID, backendS3, nil, helper.WithDeadline(4*time.Minute))
		close(stop)
		require.NoError(t, <-writerDone, "concurrent writer panicked during backup")
		require.NoError(t, writerErr, "concurrent writer failed during backup")
		require.NotEmpty(t, preBackupIDs)

		holders, _ := shardHolders(t, minioC, churnID, className)
		dedupedShards := 0
		for _, shard := range shards {
			nodes := holders[shard]
			assert.True(t, len(nodes) == 1 || len(nodes) == 3,
				"shard %q archived by %v, want one node (deduped) or all replicas (fallback)", shard, nodes)
			if len(nodes) == 1 {
				dedupedShards++
			}
		}

		var global entbackup.DistributedBackupDescriptor
		require.True(t, readJSONObject(t, minioC, fmt.Sprintf("%s/%s", churnID, ubak.GlobalBackupFile), &global))
		assert.Equal(t, dedupedShards > 0, global.DedupeReplicas, "flag must follow the dedupe outcome")
		assert.Equal(t, global.DedupeReplicas, global.Version == ubak.VersionDedupeReplicas, "version must agree with the flag")
		assert.Equal(t, dedupedShards, global.DedupeDesignatedShards)
		if dedupedShards > 0 {
			assert.Positive(t, global.DedupeCutoffsMs[className])
		}

		helper.DeleteClass(t, className)
		_, err := helper.RestoreBackup(t, helper.DefaultRestoreConfig(), className, backendS3, churnID, nil, false)
		if err != nil {
			t.Fatalf("restore refused: %s", restoreErrorMessage(err))
		}
		helper.ExpectBackupEventuallyRestored(t, churnID, backendS3, nil, helper.WithDeadline(4*time.Minute))
		requireOnEveryNode(t, host, className, ids)

		// Fallback shards restore per-replica copies; async replication heals the odd replica out.
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			for _, node := range nodeNames {
				for _, id := range preBackupIDs {
					obj, err := common.GetObjectFromNode(t, host, className, id, node)
					require.NoError(ct, err, "pre-backup object %s missing on %s", id, node)
					require.NotNil(ct, obj)
				}
			}
		}, 2*time.Minute, 3*time.Second)
	})

	t.Run("convergence timeout above the maximum is rejected", func(t *testing.T) {
		cfg := dedupeBackupConfig()
		cfg.DedupeConvergenceTimeoutSeconds = 601
		body, err := json.Marshal(map[string]any{"id": "dedupe-bad-timeout", "include": []string{className}, "config": cfg})
		require.NoError(t, err)
		resp, err := http.Post(fmt.Sprintf("http://%s/v1/backups/%s", host, backendS3), "application/json", bytes.NewReader(body))
		require.NoError(t, err)
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, resp.Body.Close())
		require.NoError(t, err)
		require.Equal(t, http.StatusUnprocessableEntity, resp.StatusCode, "body: %s", raw)
		require.Contains(t, string(raw), "dedupeConvergenceTimeoutSeconds")
	})

	t.Run("restored replicas survive a rolling cluster restart", func(t *testing.T) {
		// One node at a time keeps RAFT quorum, so restarted nodes can rejoin.
		for i := 1; i <= 3; i++ {
			common.StopNodeAt(ctx, t, compose, i)
			common.StartNodeAt(ctx, t, compose, i)
		}
		host = compose.GetWeaviate().URI()
		helper.SetupClient(host)
		// Ready nodes may still be loading shards; retry until reads settle.
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			for _, node := range nodeNames {
				_, err := common.GetObjectFromNode(t, host, className, ids[0], node)
				require.NoError(ct, err)
			}
		}, 2*time.Minute, 2*time.Second)
		requireOnEveryNode(t, host, className, ids)
	})

	t.Run("legacy non-deduped backup restores through the untouched path", func(t *testing.T) {
		helper.DeleteClass(t, className)
		restoreAndVerify(t, host, className, controlBackupID, ids)
	})
}

const (
	coldTenantClass = "DedupeTenants"
	hotTenant       = "tenant-hot"
	coldTenant      = "tenant-cold"
)

// persistedHashtrees lists tenant's .ht snapshots on node (1-based).
func persistedHashtrees(ctx context.Context, compose *docker.DockerCompose, node int, tenant string) ([]string, error) {
	code, reader, err := compose.GetWeaviateNode(node).Container().Exec(ctx, []string{
		"sh", "-c", fmt.Sprintf("find / -xdev -path '*/%s/hashtree_uuid/*.ht' 2>/dev/null", tenant),
	}, tcexec.Multiplexed())
	if err != nil {
		return nil, err
	}
	out, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	if code != 0 {
		return nil, fmt.Errorf("find exited %d: %s", code, out)
	}
	return strings.Fields(string(out)), nil
}

func requirePersistedHashtreesOnEveryNode(ctx context.Context, t *testing.T, compose *docker.DockerCompose, tenant string) {
	t.Helper()
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		for node := 1; node <= len(nodeNames); node++ {
			files, err := persistedHashtrees(ctx, compose, node, tenant)
			require.NoError(ct, err)
			require.NotEmpty(ct, files, "node %d has no persisted hashtree for %s", node, tenant)
		}
	}, time.Minute, time.Second)
}

// setupColdTenantClass seeds both tenants, deactivates one and waits until every replica persisted its hashtree.
func setupColdTenantClass(ctx context.Context, t *testing.T, compose *docker.DockerCompose, host string) map[string][]strfmt.UUID {
	t.Helper()
	class := newReplicatedClass(coldTenantClass)
	class.MultiTenancyConfig = &models.MultiTenancyConfig{Enabled: true}
	helper.CreateClass(t, class)
	helper.CreateTenants(t, coldTenantClass, []*models.Tenant{{Name: hotTenant}, {Name: coldTenant}})

	tenantIDs := map[string][]strfmt.UUID{}
	for _, tenant := range []string{hotTenant, coldTenant} {
		batch := make([]*models.Object, 10)
		ids := make([]strfmt.UUID, 10)
		for i := range batch {
			ids[i] = strfmt.UUID(uuid.NewString())
			batch[i] = &models.Object{
				Class:      coldTenantClass,
				ID:         ids[i],
				Tenant:     tenant,
				Properties: map[string]any{"contents": fmt.Sprintf("%s#%d", tenant, i)},
			}
		}
		common.CreateObjectsCL(t, host, batch, types.ConsistencyLevelAll)
		tenantIDs[tenant] = ids
	}

	waitForCheckpointCapability(t, compose, coldTenantClass, []string{hotTenant, coldTenant})
	helper.UpdateTenants(t, coldTenantClass, []*models.Tenant{{Name: coldTenant, ActivityStatus: models.TenantActivityStatusCOLD}})
	requirePersistedHashtreesOnEveryNode(ctx, t, compose, coldTenant)
	return tenantIDs
}

func requireColdTenantStillCold(t *testing.T) {
	t.Helper()
	tenant, err := helper.GetOneTenant(t, coldTenantClass, coldTenant)
	require.NoError(t, err)
	assert.Equal(t, models.TenantActivityStatusCOLD, tenant.Payload.ActivityStatus,
		"backup planning must never activate a cold tenant")
}

func TestBackupDedupeMultiTenantColdTenant(t *testing.T) {
	ctx := context.Background()

	compose := startDedupeCluster(ctx, t)
	defer func() {
		require.NoError(t, compose.Terminate(ctx))
	}()

	host := compose.GetWeaviate().URI()
	helper.SetupClient(host)
	defer helper.ResetClient()
	defer dumpNodeLogs(t, compose)

	minioC := minioClient(t, compose.GetMinIO().URI())
	const backupID = "dedupe-mt-cold"

	tenantIDs := setupColdTenantClass(ctx, t, compose, host)

	t.Run("cold tenant dedupes from its persisted hashtree without activation", func(t *testing.T) {
		require.NoError(t, createBackupWithTimeout(t, dedupeBackupConfig(), coldTenantClass, backupID, time.Minute))
		helper.ExpectBackupEventuallyCreated(t, backupID, backendS3, nil, helper.WithDeadline(4*time.Minute))

		holders, _ := shardHolders(t, minioC, backupID, coldTenantClass)
		assert.Len(t, holders[hotTenant], 1, "hot tenant archived by %v, want one node", holders[hotTenant])
		assert.Len(t, holders[coldTenant], 1, "cold tenant archived by %v, want one node", holders[coldTenant])

		requireColdTenantStillCold(t)
		for node := 1; node <= len(nodeNames); node++ {
			files, err := persistedHashtrees(ctx, compose, node, coldTenant)
			require.NoError(t, err)
			assert.NotEmpty(t, files, "node %d consumed the cold tenant's snapshot, so planning loaded the shard", node)
		}
	})

	t.Run("restore fans both tenants out", func(t *testing.T) {
		helper.DeleteClass(t, coldTenantClass)
		_, err := helper.RestoreBackup(t, helper.DefaultRestoreConfig(), coldTenantClass, backendS3, backupID, nil, false)
		require.NoError(t, err)
		helper.ExpectBackupEventuallyRestored(t, backupID, backendS3, nil, helper.WithDeadline(4*time.Minute))

		requireReadOnEveryNode(t, tenantIDs[hotTenant], func(node string, id strfmt.UUID) (*models.Object, error) {
			return common.GetTenantObjectFromNode(t, host, coldTenantClass, id, node, hotTenant)
		})
		requireColdTenantStillCold(t)

		helper.UpdateTenants(t, coldTenantClass, []*models.Tenant{{Name: coldTenant, ActivityStatus: models.TenantActivityStatusHOT}})
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			for _, node := range nodeNames {
				for _, id := range tenantIDs[coldTenant] {
					obj, err := common.GetTenantObjectFromNode(t, host, coldTenantClass, id, node, coldTenant)
					require.NoError(ct, err, "cold tenant object %s missing on %s", id, node)
					require.NotNil(ct, obj)
				}
			}
		}, time.Minute, time.Second)
	})
}

func TestBackupDedupeMultiTenantColdTenantMissingSnapshotFallback(t *testing.T) {
	ctx := context.Background()

	compose := startDedupeCluster(ctx, t)
	defer func() {
		require.NoError(t, compose.Terminate(ctx))
	}()

	host := compose.GetWeaviate().URI()
	helper.SetupClient(host)
	defer helper.ResetClient()
	defer dumpNodeLogs(t, compose)

	minioC := minioClient(t, compose.GetMinIO().URI())
	const backupID = "dedupe-mt-cold-nosnap"

	setupColdTenantClass(ctx, t, compose, host)

	t.Run("remove one replica's snapshot", func(t *testing.T) {
		code, _, err := compose.GetWeaviateNode(1).Container().Exec(ctx, []string{
			"sh", "-c", fmt.Sprintf("find / -xdev -path '*/%s/hashtree_uuid/*.ht' -delete 2>/dev/null", coldTenant),
		}, tcexec.Multiplexed())
		require.NoError(t, err)
		require.Equal(t, 0, code)
		files, err := persistedHashtrees(ctx, compose, 1, coldTenant)
		require.NoError(t, err)
		require.Empty(t, files)
	})

	t.Run("cold tenant falls back to every replica, hot tenant dedupes", func(t *testing.T) {
		require.NoError(t, createBackupWithTimeout(t, dedupeBackupConfig(), coldTenantClass, backupID, time.Minute))
		helper.ExpectBackupEventuallyCreated(t, backupID, backendS3, nil, helper.WithDeadline(4*time.Minute))

		holders, _ := shardHolders(t, minioC, backupID, coldTenantClass)
		assert.Len(t, holders[hotTenant], 1, "hot tenant archived by %v, want one node", holders[hotTenant])
		assert.Len(t, holders[coldTenant], 3, "cold tenant archived by %v, want every replica", holders[coldTenant])
		requireColdTenantStillCold(t)
	})
}
