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
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os/exec"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	entbackup "github.com/weaviate/weaviate/entities/backup"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

const (
	markerFile      = ".attempt"
	sidecarRoot     = stagingRoot + "/.attempts"
	janitorInterval = 5 * time.Second
	janitorKeptRuns = 3
)

// ghostStaging is a class staging dir planted without a restore.
type ghostStaging struct {
	className, marker  string
	sidecar, reclaimed bool
}

func (g ghostStaging) dir() string         { return path.Join(stagingRoot, g.className) }
func (g ghostStaging) file() string        { return path.Join(g.dir(), "shard0", "file") }
func (g ghostStaging) sidecarPath() string { return path.Join(sidecarRoot, g.marker+".json") }

// kept counts the logged janitor runs that kept the dir; the logged path is relative to the data path.
func (g ghostStaging) kept(t require.TestingT, c testcontainers.Container, substrs ...string) int {
	logs, err := c.Logs(context.Background())
	require.NoError(t, err)
	raw, err := io.ReadAll(logs)
	require.NoError(t, errors.Join(err, logs.Close()))
	substrs = append(substrs, "keep restore staging dir ", path.Join(path.Base(stagingRoot), g.className)+": ")
	return len(slices.DeleteFunc(strings.Split(string(raw), "\n"), func(line string) bool {
		return slices.ContainsFunc(substrs, func(s string) bool { return !strings.Contains(line, s) })
	}))
}

// testJanitorReclaimsProvenDeadStaging asserts the janitor reclaims staging and sidecar only of an attempt its coordinator finished and keeps every other dir.
func testJanitorReclaimsProvenDeadStaging(t *testing.T, compose *docker.DockerCompose) {
	const className, backupID = "Reclaimed", "restore-staging-janitor"
	target := compose.GetWeaviateNode(2).Container()
	helper.CreateClass(t, newClass(className, nodeCount))
	insertObjects(t, className)
	backupClass(t, className, backupID)
	helper.DeleteClass(t, className)
	startRestore(t, className, backupID)
	awaitRestoreStatus(t, backupID, "SUCCESS")
	finished := finishedAttempt(t, compose, backupID, entbackup.Success)
	sidecar, err := json.Marshal(map[string]any{"backupId": backupID, "backend": s3Backend, "createdAt": time.Now().UTC()})
	require.NoError(t, err)

	ghosts := []ghostStaging{
		{className: "GhostFinished", marker: finished, sidecar: true, reclaimed: true},
		{className: "GhostUnfinished", marker: uuid.NewString(), sidecar: true},
		{className: "GhostLegacy"},
		{className: "GhostNoSidecar", marker: uuid.NewString()},
	}
	var plant, sidecars []string
	for _, g := range ghosts {
		plant = append(plant, fmt.Sprintf("mkdir -p %s && echo staged > %s", path.Dir(g.file()), g.file()))
		if g.marker != "" {
			plant = append(plant, fmt.Sprintf("printf %s > %s", g.marker, path.Join(g.dir(), markerFile)))
		}
		if g.sidecar {
			sidecars = append(sidecars, g.sidecarPath())
		}
	}
	execShell(t, target, strings.Join(plant, " && "))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, g := range ghosts {
			gone := execShell(c, target, "ls -d "+g.dir()+" 2>/dev/null; true") == ""
			assert.True(c, gone || g.kept(c, target) > 0, "janitor never listed %s", g.dir())
		}
	}, deadline, time.Second)
	execShell(t, target, fmt.Sprintf("mkdir -p %[1]s && for f in %[2]s; do printf '%%s' '%[3]s' > $f; done && touch -d '2000-01-01 00:00:00' %[2]s",
		sidecarRoot, strings.Join(sidecars, " "), sidecar))

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, g := range ghosts {
			content := execShell(c, target, fmt.Sprintf("cat %s %s %s 2>/dev/null; true", g.file(), path.Join(g.dir(), markerFile), g.sidecarPath()))
			switch {
			case g.reclaimed:
				assert.Empty(c, execShell(c, target, fmt.Sprintf("ls -d %s %s 2>/dev/null; true", g.dir(), g.sidecarPath())), "janitor never reclaimed %s", g.dir())
			case g.sidecar:
				assert.Equal(c, "staged\n"+g.marker+string(sidecar), content)
				assert.GreaterOrEqual(c, g.kept(c, target, backupID), janitorKeptRuns, "janitor never kept %s with its sidecar", g.dir())
			default:
				assert.Equal(c, "staged\n"+g.marker, content)
				assert.GreaterOrEqual(c, g.kept(c, target), janitorKeptRuns, "janitor never kept %s", g.dir())
			}
		}
	}, janitorKeptRuns*janitorInterval+deadline, time.Second)
}

// TestRestoreCoordinatorCrashLeavesNoStaging asserts a coordinator killed mid-restore records its attempt FAILED once restarted, every node reclaims the staging and a same-id retry succeeds.
func TestRestoreCoordinatorCrashLeavesNoStaging(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	gate, endpoint := newS3Gate(t)
	compose, err := docker.New().WithWeaviateCluster(nodeCount).WithBackendS3(s3Bucket, "eu-west-1").
		WithWeaviateHostGateway().WithWeaviateEnv("BACKUP_S3_ENDPOINT", endpoint).
		WithWeaviateEnv("AUTOSCHEMA_ENABLED", "false").
		WithWeaviateEnv("BACKUP_RESTORE_STAGING_JANITOR_INTERVAL", janitorInterval.String()).Start(ctx)
	if compose != nil {
		t.Cleanup(func() { require.NoError(t, compose.Terminate(context.Background()), "terminate test containers") })
	}
	require.NoError(t, err)
	gate.forwardTo(t, compose.GetMinIO().URI())
	coordinator := compose.GetWeaviateNode(1)
	helper.SetupClient(coordinator.URI())
	t.Cleanup(helper.ResetClient)
	containers := nodeContainers(compose)

	const className, backupID = "Crashed", "restore-coordinator-crash"
	helper.CreateClass(t, newClass(className, nodeCount))
	want := insertObjects(t, className)
	shardOwners(t, className, nodeCount)
	backupClass(t, className, backupID)
	helper.DeleteClass(t, className)

	held := coordinator.Name()
	gate.node.Store(&held)
	startRestore(t, className, backupID)
	select {
	case <-gate.held:
	case <-time.After(deadline):
		require.FailNow(t, "the coordinator never downloaded a chunk")
	}
	awaitStaging(t, containers, className, func(tree string) bool { return strings.Contains(tree, markerFile) })
	markers := map[string]bool{}
	for _, c := range containers {
		markers[execShell(t, c, "cat "+path.Join(stagingRoot, className, markerFile))] = true
	}

	out, err := exec.CommandContext(ctx, "docker", "kill", "--signal", "KILL", coordinator.Container().GetContainerID()).CombinedOutput()
	require.NoError(t, err, "docker kill: %s", out)
	gate.open()
	require.NoError(t, compose.StartNode(ctx, 0))
	helper.SetupClient(compose.GetWeaviateNode(1).URI())

	require.Equal(t, map[string]bool{finishedAttempt(t, compose, backupID, entbackup.Failed): true}, markers, "staging markers")
	awaitStaging(t, containers, className, stagingGone)

	startRestore(t, className, backupID)
	awaitRestoreStatus(t, backupID, "SUCCESS")
	awaitClassOnEveryNode(t, compose, className)
	requireClassContent(t, className, want)
	awaitStaging(t, containers, className, stagingGone)
}

// finishedAttempt waits until the attempt in backupID's restore descriptor is recorded finished with want and returns its id.
func finishedAttempt(t *testing.T, compose *docker.DockerCompose, backupID string, want entbackup.Status) string {
	t.Helper()
	client, err := minio.New(compose.GetMinIO().URI(), &minio.Options{Creds: credentials.NewStaticV4("aws_access_key", "aws_secret_key", "")})
	require.NoError(t, err)
	read := func(c *assert.CollectT, key string, v any) {
		obj, err := client.GetObject(context.Background(), s3Bucket, key, minio.GetObjectOptions{})
		require.NoError(c, err)
		raw, err := io.ReadAll(obj)
		require.NoError(c, errors.Join(err, obj.Close()), key)
		require.NoError(c, json.Unmarshal(raw, v), "%s: %s", key, raw)
	}
	var desc entbackup.DistributedBackupDescriptor
	var rec struct {
		AttemptID string           `json:"attemptId"`
		Status    entbackup.Status `json:"status"`
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		read(c, path.Join(backupID, "restore_config.json"), &desc)
		require.NotEmpty(c, desc.AttemptID)
		read(c, path.Join(backupID, "restore_attempts", desc.AttemptID+".json"), &rec)
		require.Equal(c, desc.AttemptID, rec.AttemptID)
		require.Equal(c, want, rec.Status)
	}, deadline, time.Second, "restore attempt of %s never recorded %s", backupID, want)
	return desc.AttemptID
}

// s3Gate is a host-side proxy in front of MinIO holding the chunk downloads of node until it is opened; it holds once.
type s3Gate struct {
	ready, held, released chan struct{}
	upstream              *httputil.ReverseProxy
	node                  atomic.Pointer[string]
	heldOnce, openOnce    sync.Once
}

// newS3Gate serves a gate and returns it with the BACKUP_S3_ENDPOINT that makes a container reach it.
func newS3Gate(t *testing.T) (*s3Gate, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "0.0.0.0:0")
	require.NoError(t, err)
	g := &s3Gate{ready: make(chan struct{}), held: make(chan struct{}), released: make(chan struct{})}
	srv := &http.Server{Handler: g, ReadHeaderTimeout: time.Minute}
	enterrors.GoWrapper(func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("s3 gate: %v", err)
		}
	}, logrus.New())
	t.Cleanup(func() {
		g.open()
		require.NoError(t, srv.Close())
	})
	return g, fmt.Sprintf("host.docker.internal:%d", ln.Addr().(*net.TCPAddr).Port)
}

func (g *s3Gate) forwardTo(t *testing.T, minioURI string) {
	t.Helper()
	target, err := url.Parse("http://" + minioURI)
	require.NoError(t, err)
	g.upstream = httputil.NewSingleHostReverseProxy(target)
	close(g.ready)
}

// open lets every held and future download through.
func (g *s3Gate) open() {
	g.node.Store(nil)
	g.openOnce.Do(func() { close(g.released) })
}

func (g *s3Gate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	select {
	case <-g.ready:
	case <-r.Context().Done():
		return
	}
	if n := g.node.Load(); n != nil && r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/"+*n+"/") && strings.Contains(r.URL.Path, "/chunk-") {
		g.heldOnce.Do(func() { close(g.held) })
		select {
		case <-g.released:
		case <-r.Context().Done():
			return
		}
	}
	g.upstream.ServeHTTP(w, r)
}
