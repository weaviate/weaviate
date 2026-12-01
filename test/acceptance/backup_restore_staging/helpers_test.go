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
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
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
	"github.com/weaviate/weaviate/client/backups"
	"github.com/weaviate/weaviate/client/nodes"
	"github.com/weaviate/weaviate/client/objects"
	clschema "github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	moduleshelper "github.com/weaviate/weaviate/test/helper/modules"
)

const (
	s3Backend      = "s3"
	s3Bucket       = "bucket"
	s3Region       = "eu-west-1"
	minioAccessKey = "aws_access_key"
	minioSecretKey = "aws_secret_key"
	dataRoot       = "/data"
	stagingRoot    = dataRoot + "/.backup.tmp"
	markerFile     = ".attempt"
	nodeCount      = 3
	numObjects     = 30
	staleMarker    = "STALE_MARKER"
	insertBatch    = 200

	stagingReleaseDeadline = 90 * time.Second
	restoreDeadline        = 3 * time.Minute
)

// newCluster starts a three-node cluster with an S3 (MinIO) backup backend.
func newCluster(t *testing.T) *docker.DockerCompose {
	t.Helper()
	return startCompose(t, docker.New().WithWeaviateCluster(nodeCount).WithBackendS3(s3Bucket, s3Region))
}

func startCompose(t *testing.T, c *docker.Compose) *docker.DockerCompose {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	compose, err := c.WithWeaviateEnv("AUTOSCHEMA_ENABLED", "false").Start(ctx)
	if compose != nil {
		t.Cleanup(func() {
			termCtx, termCancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer termCancel()
			if err := compose.Terminate(termCtx); err != nil {
				t.Errorf("failed to terminate test containers: %v", err)
			}
		})
	}
	require.NoError(t, err)

	helper.SetupClient(compose.GetWeaviate().URI())
	t.Cleanup(helper.ResetClient)
	return compose
}

func newClass(name string, shards int) *models.Class {
	off := false
	return &models.Class{
		Class:      name,
		Vectorizer: "none",
		Properties: []*models.Property{
			{Name: "title", DataType: []string{"text"}},
			{Name: "payload", DataType: []string{"text"}, IndexFilterable: &off, IndexSearchable: &off},
		},
		ShardingConfig:    map[string]interface{}{"desiredCount": shards},
		ReplicationConfig: &models.ReplicationConfig{Factor: 1},
	}
}

func insertObjects(t *testing.T, className string) []strfmt.UUID {
	t.Helper()
	want := insertObjectsN(t, className, "", numObjects, 0)
	ids := make([]strfmt.UUID, 0, len(want))
	for id := range want {
		ids = append(ids, id)
	}
	return ids
}

// insertObjectsN inserts n objects with a random payload of payloadBytes and returns their titles by id.
func insertObjectsN(t *testing.T, className, prefix string, n, payloadBytes int) map[strfmt.UUID]string {
	t.Helper()
	want := make(map[strfmt.UUID]string, n)
	batch := make([]*models.Object, 0, insertBatch)
	flush := func() {
		if len(batch) > 0 {
			helper.CreateObjectsBatch(t, batch)
			batch = batch[:0]
		}
	}
	for i := 0; i < n; i++ {
		id := strfmt.UUID(uuid.NewString())
		title := strings.Join(strings.Fields(fmt.Sprintf("%s %s %d", className, prefix, i)), " ")
		props := map[string]any{"title": title}
		if payloadBytes > 0 {
			props["payload"] = randomText(t, payloadBytes)
		}
		batch = append(batch, &models.Object{
			Class:      className,
			ID:         id,
			Properties: props,
			Vector:     []float32{float32(i), 1, 2},
		})
		want[id] = title
		if len(batch) == insertBatch {
			flush()
		}
	}
	flush()
	require.EqualValues(t, n, moduleshelper.GetClassCount(t, className, ""))
	return want
}

func randomText(t *testing.T, n int) string {
	t.Helper()
	raw := make([]byte, n*3/4+3)
	_, err := rand.Read(raw)
	require.NoError(t, err)
	return base64.StdEncoding.EncodeToString(raw)[:n]
}

func nodeClient(uri string) *apiclient.Weaviate {
	return apiclient.New(httptransport.New(uri, "/v1", []string{"http"}), strfmt.Default)
}

// classContent lists every object of className through client and returns titles by id.
func classContent(t *testing.T, client *apiclient.Weaviate, className string) map[strfmt.UUID]string {
	t.Helper()
	const pageSize, maxPages = int64(500), 1000
	out := map[strfmt.UUID]string{}
	limit := pageSize
	after := ""
	for page := 0; page < maxPages; page++ {
		params := objects.NewObjectsListParams().WithClass(&className).WithLimit(&limit)
		if after != "" {
			params = params.WithAfter(&after)
		}
		resp, err := client.Objects.ObjectsList(params, nil)
		require.NoError(t, err)
		for _, o := range resp.Payload.Objects {
			props, ok := o.Properties.(map[string]any)
			require.True(t, ok, "object %s has no properties", o.ID)
			title, ok := props["title"].(string)
			require.True(t, ok, "object %s has no title", o.ID)
			out[o.ID] = title
		}
		if int64(len(resp.Payload.Objects)) < pageSize {
			return out
		}
		after = resp.Payload.Objects[len(resp.Payload.Objects)-1].ID.String()
	}
	require.FailNow(t, "listing objects did not terminate", "%s: more than %d pages", className, maxPages)
	return nil
}

// requireClassContent asserts that className holds exactly want, by id and title.
func requireClassContent(t *testing.T, client *apiclient.Weaviate, className string, want map[strfmt.UUID]string) {
	t.Helper()
	got := classContent(t, client, className)
	var missing, wrong, extra []string
	for id, title := range want {
		g, ok := got[id]
		switch {
		case !ok:
			missing = append(missing, id.String())
		case g != title:
			wrong = append(wrong, fmt.Sprintf("%s=%q want %q", id, g, title))
		}
	}
	for id, title := range got {
		if _, ok := want[id]; !ok {
			extra = append(extra, fmt.Sprintf("%s=%q", id, title))
		}
	}
	require.True(t, len(missing)+len(wrong)+len(extra) == 0,
		"%s holds %d objects, want %d: missing %d %v, wrong %d %v, extra %d %v", className, len(got), len(want),
		len(missing), firstN(missing), len(wrong), firstN(wrong), len(extra), firstN(extra))
}

func firstN(s []string) []string {
	sort.Strings(s)
	return s[:min(len(s), 5)]
}

func requireClassAbsent(t *testing.T, className string) {
	t.Helper()
	_, err := helper.Client(t).Schema.SchemaObjectsGet(clschema.NewSchemaObjectsGetParams().WithClassName(className), nil)
	var notFound *clschema.SchemaObjectsGetNotFound
	require.ErrorAs(t, err, &notFound, "class %s must not be in the schema", className)
}

func backupClass(t *testing.T, backend, className, backupID string) {
	t.Helper()
	resp, err := helper.CreateBackup(t, helper.DefaultBackupConfig(), className, backend, backupID)
	require.NoError(t, err)
	require.Empty(t, resp.Payload.Error)
	helper.ExpectBackupEventuallyCreated(t, backupID, backend, nil)
}

func startRestore(t *testing.T, backend, className, backupID string) {
	t.Helper()
	resp, err := helper.RestoreBackup(t, helper.DefaultRestoreConfig(), className, backend, backupID, nil, false)
	require.NoError(t, err)
	require.Empty(t, resp.Payload.Error)
}

func restoreStatusVia(client *apiclient.Weaviate, backend, backupID string) (string, string, error) {
	empty := ""
	resp, err := client.Backups.BackupsRestoreStatus(backups.NewBackupsRestoreStatusParams().
		WithBackend(backend).WithID(backupID).WithBucket(&empty).WithPath(&empty), nil)
	if err != nil {
		return "", "", err
	}
	if resp.Payload == nil || resp.Payload.Status == nil {
		return "", "", fmt.Errorf("restore %q: empty status", backupID)
	}
	return *resp.Payload.Status, resp.Payload.Error, nil
}

func awaitRestoreStatus(t *testing.T, backend, backupID, want string) {
	t.Helper()
	var status, errMsg string
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var err error
		status, errMsg, err = restoreStatusVia(helper.Client(t), backend, backupID)
		require.NoError(c, err)
		require.Contains(c, []string{"SUCCESS", "FAILED", "CANCELED"}, status)
	}, restoreDeadline, 500*time.Millisecond, "restore %q never reached a terminal status", backupID)
	t.Logf("restore %q: status=%s error=%q", backupID, status, errMsg)
	require.Equal(t, want, status, "restore %q error: %q", backupID, errMsg)
}

// shardOwners returns the cluster node names that hold at least one shard of className.
func shardOwners(t *testing.T, className string) map[string]bool {
	t.Helper()
	verbose := "verbose"
	resp, err := helper.Client(t).Nodes.NodesGetClass(nodes.NewNodesGetClassParams().WithClassName(className).WithOutput(&verbose), nil)
	require.NoError(t, err)
	require.Len(t, resp.Payload.Nodes, nodeCount)
	owners := map[string]bool{}
	for _, n := range resp.Payload.Nodes {
		for _, s := range n.Shards {
			if s.Class == className {
				owners[n.Name] = true
			}
		}
	}
	return owners
}

// nodeBuilds waits for want healthy nodes and returns each node's version@gitHash.
func nodeBuilds(t *testing.T, want int) map[string]string {
	t.Helper()
	builds := map[string]string{}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		resp, err := helper.Client(t).Nodes.NodesGet(nodes.NewNodesGetParams(), nil)
		require.NoError(c, err)
		require.Len(c, resp.Payload.Nodes, want)
		for _, n := range resp.Payload.Nodes {
			require.NotNil(c, n.Status)
			require.Equal(c, models.NodeStatusStatusHEALTHY, *n.Status, "node %s", n.Name)
			builds[n.Name] = n.Version + "@" + n.GitHash
		}
	}, 2*time.Minute, time.Second, "cluster never reported %d healthy nodes", want)
	t.Logf("node builds: %v", builds)
	return builds
}

func nodeContainers(compose *docker.DockerCompose) map[string]testcontainers.Container {
	out := make(map[string]testcontainers.Container, nodeCount)
	for n := 1; n <= nodeCount; n++ {
		node := compose.GetWeaviateNode(n)
		out[node.Name()] = node.Container()
	}
	return out
}

func pathExists(ctx context.Context, t require.TestingT, c testcontainers.Container, p string) bool {
	code, _, err := c.Exec(ctx, []string{"test", "-e", p})
	require.NoError(t, err)
	return code == 0
}

func execShell(ctx context.Context, t *testing.T, c testcontainers.Container, script string) string {
	t.Helper()
	code, out, err := c.Exec(ctx, []string{"sh", "-c", script}, tcexec.Multiplexed())
	require.NoError(t, err)
	b, err := io.ReadAll(out)
	require.NoError(t, err)
	require.Zero(t, code, "script %q failed: %s", script, b)
	return string(b)
}

func logListing(ctx context.Context, t *testing.T, containers map[string]testcontainers.Container, dirs ...string) {
	t.Helper()
	for name, c := range containers {
		for _, d := range dirs {
			t.Logf("node %s: ls -laR %s\n%s", name, d, execShell(ctx, t, c, fmt.Sprintf("ls -laR %s 2>&1 || true", d)))
		}
	}
}

// awaitClassOnEveryNode waits until every node has applied className to its local schema, which happens after its staging adoption.
func awaitClassOnEveryNode(t *testing.T, compose *docker.DockerCompose, className string) {
	t.Helper()
	local := false
	for i := 1; i <= nodeCount; i++ {
		client := nodeClient(compose.GetWeaviateNode(i).URI())
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			_, err := client.Schema.SchemaObjectsGet(clschema.NewSchemaObjectsGetParams().WithClassName(className).WithConsistency(&local), nil)
			require.NoError(c, err)
		}, restoreDeadline, 100*time.Millisecond, "node %d never applied class %s", i, className)
	}
}

// requireStagingGoneEventually waits for /data/.backup.tmp/<class> to vanish on every given node.
func requireStagingGoneEventually(ctx context.Context, t *testing.T, containers map[string]testcontainers.Container, className string) {
	t.Helper()
	requireStagingGoneWithin(ctx, t, containers, className, stagingReleaseDeadline)
}

func requireStagingGoneWithin(ctx context.Context, t *testing.T, containers map[string]testcontainers.Container, className string, deadline time.Duration) {
	t.Helper()
	classStaging := path.Join(stagingRoot, className)
	ok := assert.EventuallyWithT(t, func(c *assert.CollectT) {
		for name, ctr := range containers {
			assert.False(c, pathExists(ctx, c, ctr, classStaging), "node %s still holds %s", name, classStaging)
		}
	}, deadline, time.Second, "restore staging %s was left behind", classStaging)
	if !ok {
		logListing(ctx, t, containers, stagingRoot)
		t.FailNow()
	}
}

// requireStagingEventually waits for /data/.backup.tmp/<class> to appear on every given node.
func requireStagingEventually(ctx context.Context, t *testing.T, containers map[string]testcontainers.Container, className string) {
	t.Helper()
	classStaging := path.Join(stagingRoot, className)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for name, ctr := range containers {
			assert.True(c, pathExists(ctx, c, ctr, classStaging), "node %s holds no %s yet", name, classStaging)
		}
	}, time.Minute, 100*time.Millisecond, "restore staging %s never appeared", classStaging)
}

// deleteNodeChunks removes every chunk object node uploaded for backupID from MinIO.
func deleteNodeChunks(ctx context.Context, t *testing.T, compose *docker.DockerCompose, backupID, node string) {
	t.Helper()
	client, err := minio.New(compose.GetMinIO().URI(), &minio.Options{
		Creds: credentials.NewStaticV4(minioAccessKey, minioSecretKey, ""),
	})
	require.NoError(t, err)
	var removed []string
	for obj := range client.ListObjects(ctx, s3Bucket, minio.ListObjectsOptions{Prefix: backupID + "/" + node + "/", Recursive: true}) {
		require.NoError(t, obj.Err)
		if !strings.HasPrefix(path.Base(obj.Key), "chunk-") {
			continue
		}
		require.NoError(t, client.RemoveObject(ctx, s3Bucket, obj.Key, minio.RemoveObjectOptions{}))
		removed = append(removed, obj.Key)
	}
	require.NotEmpty(t, removed, "no chunk of node %s found under %s", node, backupID)
	t.Logf("removed chunks of %s: %v", node, removed)
}

func currentImage(t *testing.T) string {
	t.Helper()
	image := os.Getenv("TEST_WEAVIATE_IMAGE")
	require.NotEmpty(t, image, "TEST_WEAVIATE_IMAGE must name the image under test")
	return image
}
