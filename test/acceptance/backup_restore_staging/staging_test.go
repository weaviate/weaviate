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

// Package backup_restore_staging checks that every node reclaims restore attempt staging under /data/.backup.tmp.
package backup_restore_staging

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"

	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

const (
	s3Backend       = "s3"
	s3Bucket        = "backups"
	stagingRoot     = "/data/.backup.tmp"
	attemptsRoot    = stagingRoot + "/.attempts"
	nodeCount       = 3
	deadline        = 3 * time.Minute
	janitorDeadline = 2 * time.Minute
)

type node struct {
	name string
	c    testcontainers.Container
}

// TestRestoreStagingReclaimed runs every scenario on one cluster; each uses its own classes and backup ids.
func TestRestoreStagingReclaimed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	compose, err := docker.New().WithWeaviateCluster(nodeCount).WithBackendS3(s3Bucket, "us-east-1").Start(ctx)
	if compose != nil {
		t.Cleanup(func() {
			if err := compose.Terminate(context.Background()); err != nil {
				t.Errorf("terminate test containers: %v", err)
			}
		})
	}
	require.NoError(t, err)
	helper.SetupClient(compose.GetWeaviate().URI())
	t.Cleanup(helper.ResetClient)
	nodes := make([]node, nodeCount)
	for i := range nodes {
		n := compose.GetWeaviateNode(i + 1)
		nodes[i] = node{name: n.Name(), c: n.Container()}
	}

	t.Run("restore into an existing class is refused", func(t *testing.T) { testIntoExistingClass(t, nodes) })
	t.Run("one participant fails and a retry restores exact data", func(t *testing.T) { testParticipantFailure(t, compose, nodes) })
	t.Run("janitor reclaims orphaned attempts", func(t *testing.T) { testJanitor(t, nodes) })
}

func testIntoExistingClass(t *testing.T, nodes []node) {
	const className, backupID = "StagingExisting", "staging-existing"
	helper.CreateClass(t, newClass(className))
	want := insertObjects(t, className, 0, 100)
	awaitClassContent(t, className, want)
	backupClass(t, className, backupID)

	startRestore(t, className, backupID)
	awaitRestoreStatus(t, backupID, "FAILED")
	awaitNoStaging(t, nodes, deadline)
	awaitClassContent(t, className, want)
}

// testParticipantFailure fails a restore on one participant, then restores a later backup of the class whose data the failed attempt's staging would contradict.
func testParticipantFailure(t *testing.T, compose *docker.DockerCompose, nodes []node) {
	const className, badID, goodID = "StagingRetry", "staging-retry-bad", "staging-retry-good"
	helper.CreateClass(t, newClass(className))
	want := insertObjects(t, className, 0, 100)
	backupClass(t, className, badID)
	for id, title := range insertObjects(t, className, 100, 60) {
		want[id] = title
	}
	awaitClassContent(t, className, want)
	backupClass(t, className, goodID)
	helper.DeleteClass(t, className)
	deleteNodeChunks(t, compose, badID, nodes[1].name)

	startRestore(t, className, badID)
	awaitRestoreStatus(t, badID, "FAILED")
	awaitNoStaging(t, nodes, deadline)

	startRestore(t, className, goodID)
	awaitRestoreStatus(t, goodID, "SUCCESS")
	awaitClassContent(t, className, want)
	awaitNoStaging(t, nodes, deadline)
}

// testJanitor plants an attempt whose live coordinator does not run it on every node, and one whose coordinator is unknown on one node.
func testJanitor(t *testing.T, nodes []node) {
	over, unknown := uuid.NewString(), uuid.NewString()
	for _, n := range nodes {
		plantAttempt(t, n.c, over, nodes[1].name)
	}
	plantAttempt(t, nodes[0].c, unknown, "weaviate-unknown")
	kept := path.Join(attemptsRoot, unknown)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, n := range nodes {
			for _, p := range staging(c, n.c) {
				assert.NotContains(c, p, over, "node %s", n.name)
			}
		}
		assert.True(c, logged(c, nodes[0].c, unknown, "does not resolve"), "janitor never swept %s", kept)
	}, janitorDeadline, time.Second)

	require.ElementsMatch(t, []string{kept, kept + "/Orphan", kept + "/Orphan/dummy", kept + "/attempt.json"}, staging(t, nodes[0].c))
	require.Equal(t, fmt.Sprintf(`staged{"backupId":"orphan","coordinator":%q}`, "weaviate-unknown"),
		execShell(t, nodes[0].c, fmt.Sprintf("cat %[1]s/Orphan/dummy %[1]s/attempt.json", kept)))
	for _, n := range nodes[1:] {
		require.Empty(t, staging(t, n.c), "node %s", n.name)
	}
	execShell(t, nodes[0].c, "rm -rf "+kept)
	awaitNoStaging(t, nodes, deadline)
}

// plantAttempt renames a complete attempt dir into place, so the janitor never sees it without its record.
func plantAttempt(t *testing.T, c testcontainers.Container, id, coordinator string) {
	t.Helper()
	tmp := path.Join(stagingRoot, ".plant-"+id)
	execShell(t, c, fmt.Sprintf(
		`mkdir -p %[1]s/Orphan %[2]s && printf staged > %[1]s/Orphan/dummy && printf '{"backupId":"orphan","coordinator":"%[3]s"}' > %[1]s/attempt.json && mv %[1]s %[2]s/%[4]s`,
		tmp, attemptsRoot, coordinator, id))
}

func newClass(name string) *models.Class {
	return &models.Class{
		Class: name, Vectorizer: "none", Properties: []*models.Property{{Name: "title", DataType: []string{"text"}}},
		ShardingConfig: map[string]any{"desiredCount": nodeCount}, ReplicationConfig: &models.ReplicationConfig{Factor: 1},
	}
}

// insertObjects inserts n objects numbered from first and returns their titles by id.
func insertObjects(t *testing.T, className string, first, n int) map[strfmt.UUID]string {
	t.Helper()
	inserted := make(map[strfmt.UUID]string, n)
	objs := make([]*models.Object, n)
	for i := range objs {
		id := strfmt.UUID(uuid.NewString())
		inserted[id] = fmt.Sprintf("%s %d", className, first+i)
		objs[i] = &models.Object{Class: className, ID: id, Properties: map[string]any{"title": inserted[id]}, Vector: []float32{float32(first + i), 1, 2}}
	}
	helper.CreateObjectsBatch(t, objs)
	return inserted
}

func awaitClassContent(t *testing.T, className string, want map[strfmt.UUID]string) {
	t.Helper()
	limit := int64(len(want) + 1)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		resp, err := helper.Client(t).Objects.ObjectsList(objects.NewObjectsListParams().WithClass(&className).WithLimit(&limit), nil)
		require.NoError(c, err)
		got := make(map[strfmt.UUID]string, len(resp.Payload.Objects))
		for _, o := range resp.Payload.Objects {
			props, _ := o.Properties.(map[string]any)
			got[o.ID] = fmt.Sprint(props["title"])
		}
		require.Equal(c, want, got, "content of %s", className)
	}, deadline, time.Second)
}

func backupClass(t *testing.T, className, backupID string) {
	t.Helper()
	resp, err := helper.CreateBackup(t, helper.DefaultBackupConfig(), className, s3Backend, backupID)
	require.NoError(t, err)
	require.Empty(t, resp.Payload.Error)
	helper.ExpectBackupEventuallyCreated(t, backupID, s3Backend, nil, helper.WithDeadline(deadline))
}

func startRestore(t *testing.T, className, backupID string) {
	t.Helper()
	resp, err := helper.RestoreBackup(t, helper.DefaultRestoreConfig(), className, s3Backend, backupID, nil, false)
	if err != nil {
		t.Fatalf("restore %s refused: %s", backupID, helper.BackupRestoreErrorMessage(err))
	}
	require.Empty(t, resp.Payload.Error)
}

func awaitRestoreStatus(t *testing.T, backupID, want string) {
	t.Helper()
	var status, msg string
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		resp, err := helper.RestoreBackupStatus(t, s3Backend, backupID, "", "")
		require.NoError(c, err)
		require.NotNil(c, resp.Payload.Status)
		status, msg = *resp.Payload.Status, resp.Payload.Error
		require.Contains(c, []string{"SUCCESS", "FAILED", "CANCELED"}, status)
	}, deadline, 500*time.Millisecond, "restore %s never ended", backupID)
	require.Equal(t, want, status, "restore %s: %s", backupID, msg)
}

// deleteNodeChunks removes every chunk node uploaded for backupID, so that node alone fails to stage it.
func deleteNodeChunks(t *testing.T, compose *docker.DockerCompose, backupID, node string) {
	t.Helper()
	ctx := context.Background()
	client, err := minio.New(compose.GetMinIO().URI(), &minio.Options{Creds: credentials.NewStaticV4("aws_access_key", "aws_secret_key", "")})
	require.NoError(t, err)
	removed := 0
	for obj := range client.ListObjects(ctx, s3Bucket, minio.ListObjectsOptions{Prefix: backupID + "/" + node + "/", Recursive: true}) {
		require.NoError(t, obj.Err)
		if strings.HasPrefix(path.Base(obj.Key), "chunk-") {
			require.NoError(t, client.RemoveObject(ctx, s3Bucket, obj.Key, minio.RemoveObjectOptions{}))
			removed++
		}
	}
	require.NotZero(t, removed, "no chunk of node %s under %s", node, backupID)
}

func execShell(t require.TestingT, c testcontainers.Container, script string) string {
	code, out, err := c.Exec(context.Background(), []string{"sh", "-c", script}, tcexec.Multiplexed())
	require.NoError(t, err)
	b, err := io.ReadAll(out)
	require.NoError(t, err)
	require.Zero(t, code, "script %q failed: %s", script, b)
	return string(b)
}

// staging lists every path under the staging root except the empty attempts dir.
func staging(t require.TestingT, c testcontainers.Container) []string {
	paths := strings.Fields(execShell(t, c, "find "+stagingRoot+" -mindepth 1 2>/dev/null; true"))
	return slices.DeleteFunc(paths, func(p string) bool { return p == attemptsRoot })
}

func awaitNoStaging(t *testing.T, nodes []node, within time.Duration) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, n := range nodes {
			assert.Empty(c, staging(c, n.c), "node %s", n.name)
		}
	}, within, time.Second)
}

// logged reports whether a log line of c contains every substr.
func logged(t require.TestingT, c testcontainers.Container, substrs ...string) bool {
	r, err := c.Logs(context.Background())
	require.NoError(t, err)
	raw, err := io.ReadAll(r)
	require.NoError(t, errors.Join(err, r.Close()))
	return slices.ContainsFunc(strings.Split(string(raw), "\n"), func(line string) bool {
		return !slices.ContainsFunc(substrs, func(s string) bool { return !strings.Contains(line, s) })
	})
}
