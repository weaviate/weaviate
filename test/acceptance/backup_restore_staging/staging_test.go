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

// Package backup_restore_staging covers ownership of the per-node restore staging dir under /data/.backup.tmp.
package backup_restore_staging

import (
	"context"
	"fmt"
	"io"
	"path"
	"strings"
	"testing"
	"time"

	httptransport "github.com/go-openapi/runtime/client"
	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"

	apiclient "github.com/weaviate/weaviate/client"
	"github.com/weaviate/weaviate/client/nodes"
	"github.com/weaviate/weaviate/client/objects"
	clschema "github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

const (
	s3Backend   = "s3"
	s3Bucket    = "bucket"
	dataRoot    = "/data"
	stagingRoot = dataRoot + "/.backup.tmp"
	nodeCount   = 3
	numObjects  = 100
	staleMarker = "STALE_MARKER"
	deadline    = 3 * time.Minute
)

// TestRestoreStaging runs every scenario on one cluster; each uses its own classes and backup ids.
func TestRestoreStaging(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	compose, err := docker.New().WithWeaviateCluster(nodeCount).WithBackendS3(s3Bucket, "eu-west-1").
		WithWeaviateEnv("AUTOSCHEMA_ENABLED", "false").
		WithWeaviateEnv("BACKUP_RESTORE_STAGING_JANITOR_INTERVAL", janitorInterval.String()).Start(ctx)
	if compose != nil {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := compose.Terminate(ctx); err != nil {
				t.Errorf("failed to terminate test containers: %v", err)
			}
		})
	}
	require.NoError(t, err)
	helper.SetupClient(compose.GetWeaviate().URI())
	t.Cleanup(helper.ResetClient)

	t.Run("IntoExistingClass", func(t *testing.T) { testIntoExistingClass(t, compose) })
	t.Run("RefusedAttemptNotAdopted", func(t *testing.T) { testRefusedAttemptNotAdopted(t, compose) })
	t.Run("PartialParticipantFailure", func(t *testing.T) { testPartialParticipantFailure(t, compose) })
	t.Run("JanitorReclaimsProvenDeadStaging", func(t *testing.T) { testJanitorReclaimsProvenDeadStaging(t, compose) })
}

// testIntoExistingClass asserts a restore refused because the class exists leaves no staging behind.
func testIntoExistingClass(t *testing.T, compose *docker.DockerCompose) {
	const className, backupID = "Movies", "restore-into-existing-class"
	helper.CreateClass(t, newClass(className, nodeCount))
	want := insertObjects(t, className)
	shardOwners(t, className, nodeCount)

	backupClass(t, className, backupID)
	startRestore(t, className, backupID)
	awaitRestoreStatus(t, backupID, "FAILED")
	awaitStaging(t, nodeContainers(compose), className, stagingGone)
	requireClassContent(t, className, want)
}

// testRefusedAttemptNotAdopted asserts a node owning no shards never adopts stale staging on restore.
func testRefusedAttemptNotAdopted(t *testing.T, compose *docker.DockerCompose) {
	const className, backupID = "Books", "restore-ignores-stale-staging"
	indexDir := path.Join(dataRoot, strings.ToLower(className))
	staleDir := path.Join(stagingRoot, className, strings.ToLower(className))
	helper.CreateClass(t, newClass(className, 1))
	want := insertObjects(t, className)
	owners := shardOwners(t, className, 1)
	backupClass(t, className, backupID)

	containers := nodeContainers(compose)
	nonOwners := map[string]testcontainers.Container{}
	for name, c := range containers {
		if !owners[name] {
			nonOwners[name] = c
		}
	}
	require.Len(t, nonOwners, nodeCount-1)
	var planted string
	for _, c := range nonOwners {
		planted = execShell(t, c, fmt.Sprintf("mkdir -p %[1]s && echo stale > %[1]s/%[2]s && %[3]s", staleDir, staleMarker, listStaging(className)))
	}
	require.Contains(t, planted, staleMarker)

	helper.DeleteClass(t, className)
	startRestore(t, className, backupID)
	awaitRestoreStatus(t, backupID, "SUCCESS")
	awaitClassOnEveryNode(t, compose, className)
	for name, c := range nonOwners {
		assert.NotContains(t, execShell(t, c, "find "+indexDir+" 2>/dev/null; true"), staleMarker, "node %s adopted stale staging", name)
	}
	awaitStaging(t, containers, className, func(tree string) bool { return tree == "" || tree == planted })
	requireClassContent(t, className, want)
}

// testPartialParticipantFailure asserts a restore failing on one participant leaves no staging on any node.
func testPartialParticipantFailure(t *testing.T, compose *docker.DockerCompose) {
	for _, tt := range []struct{ className, failing string }{
		{className: "PartialPeer", failing: docker.Weaviate2},
		{className: "PartialCoordinator", failing: docker.Weaviate0},
	} {
		t.Run(tt.failing+" fails", func(t *testing.T) {
			backupID := "restore-partial-" + strings.ToLower(tt.className)
			helper.CreateClass(t, newClass(tt.className, nodeCount))
			insertObjects(t, tt.className)
			shardOwners(t, tt.className, nodeCount)
			backupClass(t, tt.className, backupID)
			helper.DeleteClass(t, tt.className)
			deleteNodeChunks(t, compose, backupID, tt.failing)

			startRestore(t, tt.className, backupID)
			awaitRestoreStatus(t, backupID, "FAILED")
			awaitStaging(t, nodeContainers(compose), tt.className, stagingGone)
		})
	}
}

func newClass(name string, shards int) *models.Class {
	return &models.Class{
		Class: name, Vectorizer: "none", Properties: []*models.Property{{Name: "title", DataType: []string{"text"}}},
		ShardingConfig: map[string]interface{}{"desiredCount": shards}, ReplicationConfig: &models.ReplicationConfig{Factor: 1},
	}
}

// insertObjects inserts numObjects objects and returns their titles by id.
func insertObjects(t *testing.T, className string) map[strfmt.UUID]string {
	t.Helper()
	want := make(map[strfmt.UUID]string, numObjects)
	objs := make([]*models.Object, numObjects)
	for i := range objs {
		id := strfmt.UUID(uuid.NewString())
		want[id] = fmt.Sprintf("%s %d", className, i)
		objs[i] = &models.Object{Class: className, ID: id, Properties: map[string]any{"title": want[id]}, Vector: []float32{float32(i), 1, 2}}
	}
	helper.CreateObjectsBatch(t, objs)
	requireClassContent(t, className, want)
	return want
}

func requireClassContent(t *testing.T, className string, want map[strfmt.UUID]string) {
	t.Helper()
	limit := int64(len(want) + 1)
	resp, err := helper.Client(t).Objects.ObjectsList(objects.NewObjectsListParams().WithClass(&className).WithLimit(&limit), nil)
	require.NoError(t, err)
	got := make(map[strfmt.UUID]string, len(resp.Payload.Objects))
	for _, o := range resp.Payload.Objects {
		props, _ := o.Properties.(map[string]any)
		got[o.ID] = fmt.Sprint(props["title"])
	}
	require.Equal(t, want, got, "content of %s", className)
}

func backupClass(t *testing.T, className, backupID string) {
	t.Helper()
	resp, err := helper.CreateBackup(t, helper.DefaultBackupConfig(), className, s3Backend, backupID)
	require.NoError(t, err)
	require.Empty(t, resp.Payload.Error)
	helper.ExpectBackupEventuallyCreated(t, backupID, s3Backend, nil)
}

func startRestore(t *testing.T, className, backupID string) {
	t.Helper()
	resp, err := helper.RestoreBackup(t, helper.DefaultRestoreConfig(), className, s3Backend, backupID, nil, false)
	require.NoError(t, err)
	require.Empty(t, resp.Payload.Error)
}

func awaitRestoreStatus(t *testing.T, backupID, want string) {
	t.Helper()
	var status, errMsg string
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		resp, err := helper.RestoreBackupStatus(t, s3Backend, backupID, "", "")
		require.NoError(c, err)
		require.NotNil(c, resp.Payload.Status)
		status, errMsg = *resp.Payload.Status, resp.Payload.Error
		require.Contains(c, []string{"SUCCESS", "FAILED", "CANCELED"}, status)
	}, deadline, 500*time.Millisecond, "restore %q never reached a terminal status", backupID)
	require.Equal(t, want, status, "restore %q error: %q", backupID, errMsg)
}

// shardOwners returns the nodes holding a shard of className and requires there to be want of them.
func shardOwners(t *testing.T, className string, want int) map[string]bool {
	t.Helper()
	verbose := "verbose"
	resp, err := helper.Client(t).Nodes.NodesGetClass(nodes.NewNodesGetClassParams().WithClassName(className).WithOutput(&verbose), nil)
	require.NoError(t, err)
	owners := map[string]bool{}
	for _, n := range resp.Payload.Nodes {
		for _, s := range n.Shards {
			if s.Class == className {
				owners[n.Name] = true
			}
		}
	}
	require.Len(t, owners, want, "nodes holding a shard of %s: %v", className, owners)
	return owners
}

func nodeContainers(compose *docker.DockerCompose) map[string]testcontainers.Container {
	out := make(map[string]testcontainers.Container, nodeCount)
	for n := 1; n <= nodeCount; n++ {
		out[compose.GetWeaviateNode(n).Name()] = compose.GetWeaviateNode(n).Container()
	}
	return out
}

func execShell(t require.TestingT, c testcontainers.Container, script string) string {
	code, out, err := c.Exec(context.Background(), []string{"sh", "-c", script}, tcexec.Multiplexed())
	require.NoError(t, err)
	b, err := io.ReadAll(out)
	require.NoError(t, err)
	require.Zero(t, code, "script %q failed: %s", script, b)
	return string(b)
}

// listStaging is a script printing the sorted tree of className's staging dir, empty when it does not exist.
func listStaging(className string) string {
	return "find " + path.Join(stagingRoot, className) + " 2>/dev/null | sort"
}

// awaitStaging waits until ok accepts every node's listStaging output.
func awaitStaging(t *testing.T, containers map[string]testcontainers.Container, className string, ok func(tree string) bool) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for name, ctr := range containers {
			tree := execShell(c, ctr, listStaging(className))
			assert.True(c, ok(tree), "node %s holds staging:\n%s", name, tree)
		}
	}, deadline, 200*time.Millisecond, "restore staging of %s", className)
}

func stagingGone(tree string) bool { return tree == "" }

// awaitClassOnEveryNode waits until every node has applied className to its local schema, which happens after its staging adoption.
func awaitClassOnEveryNode(t *testing.T, compose *docker.DockerCompose, className string) {
	t.Helper()
	local := false
	for i := 1; i <= nodeCount; i++ {
		client := apiclient.New(httptransport.New(compose.GetWeaviateNode(i).URI(), "/v1", []string{"http"}), strfmt.Default)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			_, err := client.Schema.SchemaObjectsGet(clschema.NewSchemaObjectsGetParams().WithClassName(className).WithConsistency(&local), nil)
			require.NoError(c, err)
		}, deadline, 100*time.Millisecond, "node %d never applied class %s", i, className)
	}
}

// deleteNodeChunks removes every chunk object node uploaded for backupID from MinIO.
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
	require.NotZero(t, removed, "no chunk of node %s found under %s", node, backupID)
}
