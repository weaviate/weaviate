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

package backup_restore_staging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	entbackup "github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	moduleshelper "github.com/weaviate/weaviate/test/helper/modules"
)

const (
	sidecarRoot            = stagingRoot + "/.attempts"
	restoreDescriptorFile  = "restore_config.json"
	janitorKeptRuns        = 3
	janitorInterval        = 5 * time.Second
	janitorReclaimDeadline = 3 * time.Minute
)

func dockerCLI(ctx context.Context, t *testing.T, args ...string) {
	t.Helper()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	require.NoError(t, err, "docker %v: %s", args, out)
}

func containerIndex(t *testing.T, compose *docker.DockerCompose, name string) int {
	t.Helper()
	for i, c := range compose.Containers() {
		if c.Name() == name {
			return i
		}
	}
	require.FailNow(t, "container not found", name)
	return -1
}

func minioClient(t *testing.T, compose *docker.DockerCompose) *minio.Client {
	t.Helper()
	client, err := minio.New(compose.GetMinIO().URI(), &minio.Options{
		Creds: credentials.NewStaticV4(minioAccessKey, minioSecretKey, ""),
	})
	require.NoError(t, err)
	return client
}

// finishedRestoreAttempt waits for the global restore descriptor of backupID to record a finished successful attempt and returns its id.
func finishedRestoreAttempt(ctx context.Context, t *testing.T, compose *docker.DockerCompose, backupID string) string {
	t.Helper()
	client := minioClient(t, compose)
	var desc entbackup.DistributedBackupDescriptor
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var keys []string
		for obj := range client.ListObjects(ctx, s3Bucket, minio.ListObjectsOptions{Prefix: backupID + "/", Recursive: true}) {
			require.NoError(c, obj.Err)
			if path.Base(obj.Key) == restoreDescriptorFile {
				keys = append(keys, obj.Key)
			}
		}
		require.Len(c, keys, 1, "%s of %s", restoreDescriptorFile, backupID)
		obj, err := client.GetObject(ctx, s3Bucket, keys[0], minio.GetObjectOptions{})
		require.NoError(c, err)
		raw, err := io.ReadAll(obj)
		require.NoError(c, errors.Join(err, obj.Close()))
		desc = entbackup.DistributedBackupDescriptor{}
		require.NoError(c, json.Unmarshal(raw, &desc))
		require.Equal(c, entbackup.Success, desc.Status)
		require.NotEmpty(c, desc.FinishedAttemptID, "%s: %s", keys[0], raw)
	}, time.Minute, time.Second, "restore %s never recorded a finished attempt", backupID)
	t.Logf("restore %s: attempt %s finished attempt %s", backupID, desc.AttemptID, desc.FinishedAttemptID)
	return desc.FinishedAttemptID
}

// countLogLines counts the container log lines holding every one of substrs.
func countLogLines(ctx context.Context, t require.TestingT, c testcontainers.Container, substrs ...string) int {
	logs, err := c.Logs(ctx)
	require.NoError(t, err)
	raw, err := io.ReadAll(logs)
	require.NoError(t, errors.Join(err, logs.Close()))
	n := 0
	for _, line := range strings.Split(string(raw), "\n") {
		matched := true
		for _, s := range substrs {
			if !strings.Contains(line, s) {
				matched = false
				break
			}
		}
		if matched {
			n++
		}
	}
	return n
}

// TestRestoreStagingJanitorReclaimsProvenDeadStaging asserts the janitor removes staging only of an attempt its coordinator finished and keeps every other dir.
func TestRestoreStagingJanitorReclaimsProvenDeadStaging(t *testing.T) {
	ctx := context.Background()
	compose := startCompose(t, docker.New().
		WithWeaviateCluster(nodeCount).
		WithBackendS3(s3Bucket, s3Region).
		WithWeaviateEnv("BACKUP_RESTORE_STAGING_JANITOR_INTERVAL", janitorInterval.String()))
	const className, backupID = "Reclaimed", "restore-staging-janitor"
	target := compose.GetWeaviateNode(2)

	helper.CreateClass(t, newClass(className, nodeCount))
	want := insertObjectsN(t, className, "reclaimed", 300, 512)
	backupClass(t, s3Backend, className, backupID)
	helper.DeleteClass(t, className)
	startRestore(t, s3Backend, className, backupID)
	awaitRestoreStatus(t, s3Backend, backupID, "SUCCESS")
	awaitClassOnEveryNode(t, compose, className)
	requireClassContent(t, helper.Client(t), className, want)
	finished := finishedRestoreAttempt(ctx, t, compose, backupID)

	tests := []struct {
		name      string
		className string
		marker    string
		sidecar   bool
		reclaimed bool
	}{
		{name: "finished attempt", className: "GhostFinished", marker: finished, sidecar: true, reclaimed: true},
		{name: "unfinished attempt", className: "GhostUnfinished", marker: uuid.NewString(), sidecar: true},
		{name: "legacy staging", className: "GhostLegacy"},
		{name: "marker without sidecar", className: "GhostNoSidecar", marker: uuid.NewString()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireClassAbsent(t, tt.className)
			dir := path.Join(stagingRoot, tt.className)
			logDir := path.Join(path.Base(stagingRoot), tt.className)
			file := path.Join(dir, strings.ToLower(tt.className), "shard0", "file")
			sidecar := path.Join(sidecarRoot, tt.marker+".json")
			if tt.sidecar {
				raw, err := json.Marshal(map[string]any{
					"backupId": backupID, "backend": s3Backend, "bucket": "", "path": "", "createdAt": time.Now().UTC(),
				})
				require.NoError(t, err)
				execShell(ctx, t, target.Container(), fmt.Sprintf("mkdir -p %s && printf '%%s' '%s' > %s", sidecarRoot, raw, sidecar))
			}
			script := fmt.Sprintf("mkdir -p %s && echo staged > %s", path.Dir(file), file)
			if tt.marker != "" {
				script += fmt.Sprintf(" && printf %s > %s", tt.marker, path.Join(dir, markerFile))
			}
			execShell(ctx, t, target.Container(), script)
			logListing(ctx, t, map[string]testcontainers.Container{target.Name(): target.Container()}, stagingRoot)

			if tt.reclaimed {
				ok := assert.EventuallyWithT(t, func(c *assert.CollectT) {
					assert.False(c, pathExists(ctx, c, target.Container(), dir), "%s still holds %s", target.Name(), dir)
					assert.False(c, pathExists(ctx, c, target.Container(), sidecar), "%s still holds %s", target.Name(), sidecar)
				}, janitorReclaimDeadline, time.Second, "janitor never reclaimed %s of finished attempt %s", dir, tt.marker)
				if !ok {
					logListing(ctx, t, map[string]testcontainers.Container{target.Name(): target.Container()}, stagingRoot)
					t.FailNow()
				}
				return
			}

			require.EventuallyWithT(t, func(c *assert.CollectT) {
				assert.GreaterOrEqual(c, countLogLines(ctx, c, target.Container(), "keep restore staging dir ", logDir+": "),
					janitorKeptRuns)
			}, janitorKeptRuns*janitorInterval+time.Minute, time.Second, "janitor never kept %s %d times", dir, janitorKeptRuns)
			execShell(ctx, t, target.Container(), "test -f "+file)
			if tt.marker != "" {
				require.Equal(t, tt.marker, execShell(ctx, t, target.Container(), "cat "+path.Join(dir, markerFile)))
			}
			if tt.sidecar {
				execShell(ctx, t, target.Container(), "test -f "+sidecar)
			}
		})
	}
}

// restoreDescriptorAttempt reads the attempt id from the restore descriptor of backupID in MinIO.
func restoreDescriptorAttempt(ctx context.Context, t *testing.T, compose *docker.DockerCompose, backupID string) string {
	t.Helper()
	client := minioClient(t, compose)
	var desc entbackup.DistributedBackupDescriptor
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		obj, err := client.GetObject(ctx, s3Bucket, path.Join(backupID, restoreDescriptorFile), minio.GetObjectOptions{})
		require.NoError(c, err)
		raw, err := io.ReadAll(obj)
		require.NoError(c, errors.Join(err, obj.Close()))
		desc = entbackup.DistributedBackupDescriptor{}
		require.NoError(c, json.Unmarshal(raw, &desc))
		require.NotEmpty(c, desc.AttemptID, "%s: %s", restoreDescriptorFile, raw)
	}, time.Minute, time.Second, "restore %s never recorded an attempt id", backupID)
	return desc.AttemptID
}

// TestRestoreCoordinatorCrashLeavesNoStaging asserts a coordinator killed mid-restore records its attempt FAILED once restarted, every node reclaims the staging and a same-id retry succeeds.
func TestRestoreCoordinatorCrashLeavesNoStaging(t *testing.T) {
	ctx := context.Background()
	compose, gate := newGatedCluster(t, func(c *docker.Compose) *docker.Compose {
		return c.WithWeaviateEnv("BACKUP_RESTORE_STAGING_JANITOR_INTERVAL", janitorInterval.String())
	})
	containers := nodeContainers(compose)
	const className, backupID = "Crashed", "restore-coordinator-crash"
	coordinator := compose.GetWeaviateNode(1)
	coordinatorIdx := containerIndex(t, compose, coordinator.Name())
	helper.SetupClient(coordinator.URI())

	helper.CreateClass(t, newClass(className, nodeCount))
	want := insertObjectsN(t, className, "crashed", 300, 1024)
	owners := shardOwners(t, className)
	require.Len(t, owners, nodeCount, "every node must hold a shard of %s, got %v", className, owners)
	backupClass(t, s3Backend, className, backupID)
	helper.DeleteClass(t, className)

	gate.hold(coordinator.Name())
	startRestore(t, s3Backend, className, backupID)
	gate.awaitHeld(t)
	requireStagingEventually(ctx, t, containers, className)
	marker := strings.TrimSpace(execShell(ctx, t, containers[compose.GetWeaviateNode(2).Name()], "cat "+path.Join(stagingRoot, className, markerFile)))
	logListing(ctx, t, containers, stagingRoot)

	t.Logf("killing coordinator %s while every node holds staging of %s", coordinator.Name(), className)
	dockerCLI(ctx, t, "kill", "--signal", "KILL", coordinator.Container().GetContainerID())
	gate.open()
	attemptID := restoreDescriptorAttempt(ctx, t, compose, backupID)
	require.Equal(t, attemptID, marker, "the staging marker must name the restore descriptor's attempt")
	require.NoError(t, compose.StartAt(ctx, coordinatorIdx))
	coordinator = compose.GetWeaviateNode(1)
	helper.SetupClient(coordinator.URI())
	nodeBuilds(t, nodeCount)

	client := minioClient(t, compose)
	attemptKey := path.Join(backupID, "restore_attempts", attemptID+".json")
	ok := assert.EventuallyWithT(t, func(c *assert.CollectT) {
		obj, err := client.GetObject(ctx, s3Bucket, attemptKey, minio.GetObjectOptions{})
		require.NoError(c, err)
		raw, err := io.ReadAll(obj)
		require.NoError(c, errors.Join(err, obj.Close()))
		var rec struct {
			AttemptID string           `json:"attemptId"`
			Status    entbackup.Status `json:"status"`
		}
		require.NoError(c, json.Unmarshal(raw, &rec), "%s: %s", attemptKey, raw)
		require.Equal(c, attemptID, rec.AttemptID)
		require.Equal(c, entbackup.Failed, rec.Status)
	}, janitorReclaimDeadline, time.Second, "the crashed attempt %s was never recorded FAILED at %s", attemptID, attemptKey)
	if !ok {
		logListing(ctx, t, containers, stagingRoot)
		t.FailNow()
	}
	requireStagingGoneWithin(ctx, t, containers, className, janitorReclaimDeadline)
	requireClassAbsent(t, className)

	startRestore(t, s3Backend, className, backupID)
	awaitRestoreStatus(t, s3Backend, backupID, "SUCCESS")
	awaitClassOnEveryNode(t, compose, className)
	requireClassContent(t, helper.Client(t), className, want)
	require.EqualValues(t, len(want), moduleshelper.GetClassCount(t, className, ""))
	requireStagingGoneEventually(ctx, t, containers, className)
}
