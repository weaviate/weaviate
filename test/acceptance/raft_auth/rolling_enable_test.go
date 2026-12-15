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

package test

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/hashicorp/raft"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"github.com/weaviate/weaviate/client/cluster"
	"github.com/weaviate/weaviate/client/meta"
	"github.com/weaviate/weaviate/client/nodes"
	clschema "github.com/weaviate/weaviate/client/schema"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/raftauth"
	"github.com/weaviate/weaviate/cluster/router/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/test/acceptance/replication/common"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

const (
	// releasedImage is a released image without raft auth. Both runs start
	// from it. releasedVersion is the version it reports.
	releasedImage   = "cr.weaviate.io/semitechnologies/weaviate:1.40.8"
	releasedVersion = "1.40.8"

	raftAuthSecret = "rolling-enable-raft-auth-secret-0123456789"
	wrongSecret    = "rolling-enable-raft-auth-wrong-secret-9876"

	className = "RollingEnableRaftAuth"

	// overridesPath is on the data volume, so a replacement container sees
	// the file its predecessor had.
	overridesPath = "/data/runtime-overrides.yaml"

	// holdWatch is how long holdBeforeEnforcement watches the level. The
	// leader tries to raise it every 10 seconds (raftAuthProposeInterval in
	// cluster/store_raft_auth.go), and probes each member for up to 5
	// seconds before it proposes.
	holdWatch = 20 * time.Second

	// maxLeaderRestarts bounds how often secretHolderLeads restarts a leader
	// that holds no secret.
	maxLeaderRestarts = 3
)

// raftAuthStatus is the body of GET /debug/raft/auth.
type raftAuthStatus struct {
	AgreedLevel         uint32 `json:"agreed_level"`
	WorkingLevel        uint32 `json:"working_level"`
	EnforcementDisabled bool   `json:"enforcement_disabled"`
	SecretConfigured    bool   `json:"secret_configured"`
}

var (
	beforeEnforcement   = raftAuthStatus{SecretConfigured: true}
	enforcing           = raftAuthStatus{AgreedLevel: 1, WorkingLevel: 1, SecretConfigured: true}
	enforcementDisabled = raftAuthStatus{AgreedLevel: 1, EnforcementDisabled: true, SecretConfigured: true}
)

// TestRaftAuthRollingEnable turns on raft auth in a running 3-node cluster
// that starts on a released image, one node at a time. The first run gives
// each node this build and the secret in one rolling restart. The second run
// gives each node this build first and the secret in a later restart. It then
// moves the cluster back to the released image, and then to this build
// without the secret. Both runs check that the cluster raises itself to level 1, that level 1
// refuses unauthenticated Raft traffic on both Raft ports, and that
// raft_auth_disable_enforcement in the runtime overrides file turns that off
// on a running node. After each step that changes a node, a round of schema
// changes and replicated writes goes through every node.
func TestRaftAuthRollingEnable(t *testing.T) {
	secretEnv := map[string]string{"RAFT_AUTH_SECRET": raftAuthSecret}

	t.Run("one rolling restart", func(t *testing.T) {
		c := startReleasedCluster(t)

		t.Run("baseline", c.baseline)
		t.Run("binary and secret", func(t *testing.T) { c.rollOutSecret(t, secretEnv) })
		t.Run("enforced", c.requireAllEnforced)
		t.Run("rolling restart after rollout", func(t *testing.T) {
			for n := range 3 {
				c.replaceWatchingRaftPorts(t, n, secretEnv)
				// The node reads the level from raft.db before either Raft
				// port accepts a connection, so its first read must already
				// show enforcement. Waiting here would hide a node that
				// started lower.
				c.requireLevels(t, n, enforcing)
				c.requireEnforced(t, n)
				c.settle(t, n)
				c.round(t)
			}
		})
		t.Run("disable enforcement", c.disableEnforcement)
		t.Run("restore enforcement", c.restoreEnforcement)
	})

	t.Run("two rolling restarts", func(t *testing.T) {
		c := startReleasedCluster(t)
		noSecretEnv := map[string]string{"RAFT_AUTH_SECRET": ""}

		t.Run("baseline", c.baseline)
		t.Run("binary", func(t *testing.T) {
			for n := range 3 {
				c.replace(t, n, nil)
				c.settle(t, n)
				c.round(t)
				c.requireThisBuild(t, n)
				c.requireNoAuthEndpoint(t, n)
			}
		})
		t.Run("secret", func(t *testing.T) { c.rollOutSecret(t, secretEnv) })
		t.Run("enforced", c.requireAllEnforced)
		t.Run("disable enforcement", c.disableEnforcement)
		t.Run("released image", func(t *testing.T) {
			// The secret stays in the environment and the setting stays true
			// in the overrides file. The released image reads neither.
			c.replaceWithReleased(t, secretEnv)
		})
		t.Run("released image without secret", func(t *testing.T) {
			c.replaceWithReleased(t, noSecretEnv)
		})
		t.Run("binary without secret", func(t *testing.T) {
			// The overrides file still holds the setting as true, which lets a
			// node without the secret start at agreed level 1.
			for n := range 3 {
				c.replace(t, n, noSecretEnv)
				c.settle(t, n)
				c.round(t)
				c.requireThisBuild(t, n)
				c.requireNoAuthEndpoint(t, n)
			}
		})
		t.Run("clear setting", func(t *testing.T) {
			for n := range 3 {
				before := len(c.logs(t, n))
				c.setSetting(t, n, false)
				require.EventuallyWithT(t, func(ct *assert.CollectT) {
					logs := c.logs(ct, n)
					require.GreaterOrEqual(ct, len(logs), before)
					require.Truef(ct, hasErrorLine(logs[before:], "set RAFT_AUTH_SECRET"),
						"no Error naming RAFT_AUTH_SECRET in the log of weaviate-%d since the setting was cleared", n)
				}, 30*time.Second, 500*time.Millisecond)

				// A node without the secret never enforces, so clearing the
				// setting cuts off no Raft traffic from its peers.
				for m := range 3 {
					require.NoErrorf(t, c.stockPreVote(t, m), "stock pre-vote to weaviate-%d", m)
					require.NoErrorf(t, c.insecureQuery(t, m), "insecure gRPC call to weaviate-%d", m)
				}
				c.round(t)
			}
		})
	})
}

// rollingCluster is a 3-node cluster with data volumes and the Raft ports
// exposed. It also holds the state the subtests of one run share.
type rollingCluster struct {
	ctx     context.Context
	compose *docker.DockerCompose

	// ids are the objects written so far. classes counts the classes round
	// has created.
	ids     []strfmt.UUID
	classes int

	// overrides records which nodes have an overrides file.
	overrides [3]bool
	// legacy holds, per node, the unauthenticated peers disableEnforcement
	// left connected.
	legacy [3]legacyPeer

	logger *logrus.Logger
	// guard holds the secret at agreed level 1, so its dials use TLS with no
	// plaintext fallback. wrongGuard holds another secret.
	guard, wrongGuard *raftauth.Guard
}

// legacyPeer is an unauthenticated peer with an open connection to one node.
// It has a stock raft transport, which keeps the connection of its last RPC
// open for reuse, and an insecure gRPC client.
type legacyPeer struct {
	trans *raft.NetworkTransport
	conn  *grpc.ClientConn
}

// startReleasedCluster starts the cluster on the released image and creates
// the replicated class every round writes to.
func startReleasedCluster(t *testing.T) *rollingCluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Minute)
	t.Cleanup(cancel)

	var compose *docker.DockerCompose
	withImage(t, releasedImage, func() {
		var err error
		compose, err = docker.New().With3NodeCluster().
			WithWeaviateExposeRaftPorts().
			WithWeaviateDataVolumes().
			Start(ctx)
		require.NoError(t, err)
	})

	logger, _ := logrustest.NewNullLogger()
	c := &rollingCluster{
		ctx:        ctx,
		compose:    compose,
		logger:     logger,
		guard:      raftauth.NewGuard(raftAuthSecret, nil, "raft-auth-test", nil, logger),
		wrongGuard: raftauth.NewGuard(wrongSecret, nil, "raft-auth-test", nil, logger),
	}
	c.guard.Seed(1)
	t.Cleanup(func() {
		for _, p := range c.legacy {
			if p.trans != nil {
				p.trans.Close()
			}
			if p.conn != nil {
				p.conn.Close()
			}
		}
		if err := compose.Terminate(context.Background()); err != nil {
			t.Errorf("failed to terminate test containers: %v", err)
		}
	})

	helper.SetupClient(c.node(0).URI())
	helper.CreateClass(t, &models.Class{
		Class:             className,
		Vectorizer:        "none",
		ReplicationConfig: &models.ReplicationConfig{Factor: 3},
		Properties:        []*models.Property{{Name: "name", DataType: schema.DataTypeText.PropString()}},
	})
	return c
}

// withImage runs fn with TEST_WEAVIATE_IMAGE set to image and restores it
// straight after. Start and ReplaceNodeWithEnv read it on every call.
func withImage(t *testing.T, image string, fn func()) {
	t.Helper()
	prev, had := os.LookupEnv("TEST_WEAVIATE_IMAGE")
	require.NoError(t, os.Setenv("TEST_WEAVIATE_IMAGE", image))
	defer func() {
		var err error
		if had {
			err = os.Setenv("TEST_WEAVIATE_IMAGE", prev)
		} else {
			err = os.Unsetenv("TEST_WEAVIATE_IMAGE")
		}
		if err != nil {
			t.Errorf("restore TEST_WEAVIATE_IMAGE: %v", err)
		}
	}()
	fn()
}

// node looks up the container on every call. A replacement changes the host
// ports, so an address read before it is stale.
func (c *rollingCluster) node(n int) *docker.DockerContainer {
	return c.compose.GetWeaviateNode(n + 1)
}

func (c *rollingCluster) baseline(t *testing.T) {
	for n := range 3 {
		c.requireReleased(t, n)
	}
	c.round(t)
}

// round creates a class through each of the three nodes. Each create commits
// through Raft. A create sent to a follower is forwarded to the leader as an
// Apply over port 8301, so every round does this from both followers. round
// also writes and reads objects at consistency ALL through every node, and
// checks that every node sees all three nodes healthy.
func (c *rollingCluster) round(t *testing.T) {
	t.Helper()
	for n := range 3 {
		uri := c.node(n).URI()
		c.classes++
		_, err := helper.NewClient(t, uri).Schema.SchemaObjectsCreate(
			clschema.NewSchemaObjectsCreateParams().WithObjectClass(&models.Class{
				Class: fmt.Sprintf("RaftAuthRound%d", c.classes), Vectorizer: "none",
			}), nil)
		require.NoErrorf(t, err, "create class via weaviate-%d", n)

		id := strfmt.UUID(uuid.NewString())
		require.NoError(t, common.CreateObjectCL(t, uri, &models.Object{
			ID: id, Class: className, Properties: map[string]any{"name": fmt.Sprintf("via weaviate-%d", n)},
		}, types.ConsistencyLevelAll))
		c.ids = append(c.ids, id)
		for _, id := range c.ids {
			_, err := common.GetObjectCL(t, uri, className, id, types.ConsistencyLevelAll)
			require.NoErrorf(t, err, "read %s at ALL via weaviate-%d", id, n)
		}

		statuses := common.GetNodes(t, uri).Nodes
		require.Len(t, statuses, 3)
		for _, ns := range statuses {
			require.NotNil(t, ns.Status)
			require.Equalf(t, models.NodeStatusStatusHEALTHY, *ns.Status, "%s seen via weaviate-%d", ns.Name, n)
		}
	}
}

// replace replaces node n with set applied on top of its environment, and
// returns once the new container is ready. It does not run settle. The image
// comes from TEST_WEAVIATE_IMAGE. Every replacement turns runtime overrides
// on. Before a node's first replacement, replace writes an empty overrides
// file. A node whose first load of the file fails never reads it again.
func (c *rollingCluster) replace(t *testing.T, n int, set map[string]string) {
	t.Helper()
	env := c.replacementEnv(t, n, set)
	require.NoError(t, c.compose.ReplaceNodeWithEnv(c.ctx, n, env))
	c.requireEnv(t, n, env)
}

// replacementEnv writes node n's overrides file if it has none. It returns
// the variables that turn runtime overrides on, with set applied on top.
func (c *rollingCluster) replacementEnv(t *testing.T, n int, set map[string]string) map[string]string {
	t.Helper()
	if !c.overrides[n] {
		c.writeOverrides(t, n, "")
		c.overrides[n] = true
	}
	env := map[string]string{
		"RUNTIME_OVERRIDES_ENABLED":       "true",
		"RUNTIME_OVERRIDES_PATH":          overridesPath,
		"RUNTIME_OVERRIDES_LOAD_INTERVAL": "1s",
	}
	maps.Copy(env, set)
	return env
}

func (c *rollingCluster) requireEnv(t *testing.T, n int, env map[string]string) {
	t.Helper()
	info, err := c.node(n).Container().Inspect(c.ctx)
	require.NoError(t, err)
	for k, v := range env {
		require.Contains(t, info.Config.Env, k+"="+v)
	}
}

// replaceWatchingRaftPorts replaces node n like replace, and watches both
// Raft ports while the new container starts. The watch runs from when the new
// container is running until ReplaceNodeWithEnv returns, which is after the
// node reports ready. Every 100ms the watch starts a round on its own
// goroutine, so a call that stalls holds up only its own round. Each round
// tries each port twice: once with the secret and once without it. The test
// fails if the node accepts any attempt without the secret (see stockAttempt
// and insecureAttempt). It also fails unless at least two rounds were paired
// before ready (see pairedBefore). Without such rounds, the watch never saw
// the ports open before the node was ready. When this check fails, the
// failure prints what every round saw.
func (c *rollingCluster) replaceWatchingRaftPorts(t *testing.T, n int, set map[string]string) {
	t.Helper()
	env := c.replacementEnv(t, n, set)

	// ReplaceNodeWithEnv learns the new container's ports only once the node
	// is ready, and it changes the compose while it runs. So the watch finds
	// the new container with the docker CLI, by the data volume it inherits.
	// It reads nothing from the compose until the replacement returns.
	old := c.node(n)
	name, oldID := old.Name(), old.Container().GetContainerID()
	info, err := old.Container().Inspect(c.ctx)
	require.NoError(t, err)
	var volume string
	for _, m := range info.Mounts {
		if m.Destination == "/data" {
			volume = m.Name
		}
	}
	require.NotEmptyf(t, volume, "data volume of weaviate-%d", n)
	host, _, err := net.SplitHostPort(old.RaftURI())
	require.NoError(t, err)

	replaceCtx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	done := make(chan error, 1)
	enterrors.GoWrapper(func() { done <- c.compose.ReplaceNodeWithEnv(replaceCtx, n, env) }, c.logger)
	waited := false
	// If this function exits before the replacement returns, the test's
	// cleanup must not run while the replacement is still going. So stop the
	// replacement and wait for it to return.
	defer func() {
		if waited {
			return
		}
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Minute):
			t.Errorf("the replacement of weaviate-%d did not return within 2m of being cancelled", n)
		}
	}()

	var (
		start      = time.Now()
		addrs      map[string]string // container port to host address
		dockerErr  error             // the last error of the docker CLI
		lookups    int               // docker lookups until the container was found
		found      time.Duration     // since start; when the container was found
		replaced   time.Duration     // since start; when the replacement returned
		mu         sync.Mutex
		rounds     []watchRound // guarded by mu
		inFlight   sync.WaitGroup
		replaceErr error
	)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for !waited {
		select {
		case replaceErr = <-done:
			replaced = time.Since(start)
			waited = true
			continue
		case <-tick.C:
		}
		if addrs == nil {
			lookups++
			var err error
			if addrs, err = startedPorts(c.ctx, host, volume, oldID); err != nil {
				dockerErr = err
			}
			if addrs != nil {
				found = time.Since(start)
			}
			continue
		}
		ports := addrs
		inFlight.Add(1)
		enterrors.GoWrapper(func() {
			defer inFlight.Done()
			r := c.watchOnce(name, ports, start)
			mu.Lock()
			rounds = append(rounds, r)
			mu.Unlock()
		}, c.logger)
	}
	// Every call in a round has a timeout, so this wait ends.
	inFlight.Wait()

	slices.SortFunc(rounds, func(a, b watchRound) int { return cmp.Compare(a.at, b.at) })
	var ready time.Duration // when a readiness check first returned 200; 0 if none did
	for _, r := range rounds {
		if r.panicked == nil && r.ready == nil && (ready == 0 || r.readyEnd < ready) {
			ready = r.readyEnd
		}
	}
	var (
		paired     int
		panicked   int
		opened     time.Duration // when the first paired round started
		acceptedAt []string      // each accepted attempt, with when it was made
	)
	ms := time.Millisecond
	for _, r := range rounds {
		if r.panicked != nil {
			panicked++
		}
		if r.stock.outcome == accepted {
			acceptedAt = append(acceptedAt, fmt.Sprintf("stock pre-vote at +%s (error %v)", r.at.Round(ms), r.stock.err))
		}
		if r.plain.outcome == accepted {
			acceptedAt = append(acceptedAt, fmt.Sprintf("insecure gRPC call at +%s (error %v)", r.at.Round(ms), r.plain.err))
		}
		if r.pairedBefore(ready) {
			if paired == 0 {
				opened = r.at
			}
			paired++
		}
	}

	first := "none"
	if len(acceptedAt) > 0 {
		first = acceptedAt[0]
	}
	t.Logf("weaviate-%d startup watch: container found at +%s; %d rounds; %d paired rounds before ready, the first at +%s; ready at +%s; replaced at +%s; first accepted attempt: %s",
		n, found.Round(ms), len(rounds), paired, opened.Round(ms), ready.Round(ms), replaced.Round(ms), first)
	record := watchRecord(found, lookups, rounds, ready)
	require.NoErrorf(t, replaceErr, "replace weaviate-%d\n%s", n, record)
	c.requireEnv(t, n, env)
	require.Emptyf(t, acceptedAt, "weaviate-%d accepted unauthenticated Raft traffic while it started", n)
	require.Zerof(t, panicked, "rounds of the start-up watch of weaviate-%d panicked\n%s", n, record)
	require.NotZerof(t, ready, "no readiness check of the start-up watch of weaviate-%d returned 200, so no round counts\n%s", n, record)
	require.GreaterOrEqualf(t, paired, 2,
		"the watch saw fewer than two rounds on the open Raft ports of weaviate-%d before it was ready (last docker CLI error: %v)\n%s",
		n, dockerErr, record)
}

// watchRound is one round of the start-up watch. Its times are since the
// watch started.
type watchRound struct {
	at       time.Duration // when the round started
	readyEnd time.Duration // when its readiness check returned

	stock, plain              attempt
	authPreVote, probe, ready error // nil when the call succeeded
	// How long each call took.
	stockTook, plainTook, authPreVoteTook, probeTook, readyTook time.Duration
	// panicked is the value the round panicked with, or nil.
	panicked any
}

// watchOnce runs one round of the start-up watch on the node called name.
// addrs maps each container port to its host address. The round tries each
// Raft port with the secret and then without it. Then it checks whether the
// node is ready. Until the node listens, Docker's port proxy takes each
// connection and closes it. An attempt without the secret reads that as a
// refusal. So the calls with the secret go first. In a paired round they
// succeeded, so the port was listening before the refusals.
func (c *rollingCluster) watchOnce(name string, addrs map[string]string, start time.Time) (r watchRound) {
	defer func() {
		if p := recover(); p != nil {
			r.panicked = p
		}
	}()
	raftAddr, rpcAddr := addrs["8300/tcp"], addrs["8301/tcp"]
	r.at = time.Since(start)
	r.authPreVote, r.authPreVoteTook = timed(func() error { return c.authPreVoteAt(name, raftAddr) })
	r.probe, r.probeTook = timed(func() error { return c.probeAt(rpcAddr, name) })
	r.stock, r.stockTook = timed(func() attempt { return stockAttempt(name, raftAddr) })
	r.plain, r.plainTook = timed(func() attempt { return c.insecureAttempt(rpcAddr) })
	r.ready, r.readyTook = timed(func() error { return readyErr(c.ctx, addrs["8080/tcp"]) })
	r.readyEnd = time.Since(start)
	return r
}

// pairedBefore reports whether r is a paired round made before the node was
// ready. ready is when a readiness check of the watch first returned 200. If
// none did, ready is 0 and no round counts.
//
// In a paired round, both calls with the secret succeeded. After them, the
// node refused both calls without it. So the ports were open and refusing.
//
// The round's own readiness check ran after those calls. It got a reply other
// than 200, or a connection error that is not a timeout. It returned before
// any readiness check succeeded. So the calls were made before the node was
// ready. A check that timed out says nothing: it may have started after the
// node was ready and returned before any other check succeeded.
func (r watchRound) pairedBefore(ready time.Duration) bool {
	return r.panicked == nil &&
		r.authPreVote == nil && r.probe == nil &&
		r.stock.outcome == refused && r.plain.outcome == refused &&
		notReady(r.ready) && ready != 0 && r.readyEnd < ready
}

// notReady reports whether err, from readyErr, says the node was not ready:
// a reply other than 200, or a connection error that is not a timeout.
func notReady(err error) bool {
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var netErr net.Error
	return !errors.As(err, &netErr) || !netErr.Timeout()
}

// timed runs f and returns its result and how long it took.
func timed[T any](f func() T) (T, time.Duration) {
	start := time.Now()
	v := f()
	return v, time.Since(start)
}

// watchRecord lays out what the start-up watch saw, one line per round.
func watchRecord(found time.Duration, lookups int, rounds []watchRound, ready time.Duration) string {
	ms := time.Millisecond
	call := func(result string, took time.Duration, err error) string {
		if err == nil {
			return fmt.Sprintf("%s in %s", result, took.Round(ms))
		}
		return fmt.Sprintf("%s in %s (%v)", result, took.Round(ms), err)
	}
	okOrFailed := func(err error) string {
		if err == nil {
			return "ok"
		}
		return "failed"
	}
	var b strings.Builder
	if found == 0 {
		fmt.Fprintf(&b, "watch record: the new container was never found (%d docker lookups)\n", lookups)
	} else {
		fmt.Fprintf(&b, "watch record: the new container was found at +%s, on docker lookup %d\n", found.Round(ms), lookups)
	}
	for i, r := range rounds {
		if r.panicked != nil {
			fmt.Fprintf(&b, "round %d at +%s: panicked: %v\n", i+1, r.at.Round(ms), r.panicked)
			continue
		}
		paired := ""
		if r.pairedBefore(ready) {
			paired = " [paired]"
		}
		fmt.Fprintf(&b, "round %d at +%s%s: authenticated pre-vote %s; probe %s; stock pre-vote %s; insecure gRPC call %s; ready %s, returned at +%s\n",
			i+1, r.at.Round(ms), paired,
			call(okOrFailed(r.authPreVote), r.authPreVoteTook, r.authPreVote),
			call(okOrFailed(r.probe), r.probeTook, r.probe),
			call(r.stock.outcome.String(), r.stockTook, r.stock.err),
			call(r.plain.outcome.String(), r.plainTook, r.plain.err),
			call(okOrFailed(r.ready), r.readyTook, r.ready), r.readyEnd.Round(ms))
	}
	return b.String()
}

// startedPorts finds the running container that mounts volume and is not
// oldID. It returns the host address of that container's ports 8080, 8300
// and 8301, keyed by container port. It returns nil until such a container
// exists and publishes all three. It returns an error if a docker command
// fails.
func startedPorts(ctx context.Context, host, volume, oldID string) (map[string]string, error) {
	out, err := exec.CommandContext(ctx, "docker", "ps", "-q", "--no-trunc", "--filter", "volume="+volume).Output()
	if err != nil {
		return nil, fmt.Errorf("docker ps: %w", err)
	}
	for _, id := range strings.Fields(string(out)) {
		if id == oldID {
			continue
		}
		addrs := map[string]string{}
		for _, port := range []string{"8080/tcp", "8300/tcp", "8301/tcp"} {
			out, err := exec.CommandContext(ctx, "docker", "port", id, port).Output()
			if err != nil {
				return nil, fmt.Errorf("docker port %s %s: %w", id, port, err)
			}
			// One line per host address, such as 0.0.0.0:55001.
			lines := strings.Fields(string(out))
			if len(lines) == 0 {
				return nil, nil
			}
			_, hostPort, err := net.SplitHostPort(lines[0])
			if err != nil {
				return nil, fmt.Errorf("docker port %s %s: %w", id, port, err)
			}
			addrs[port] = net.JoinHostPort(host, hostPort)
		}
		return addrs, nil
	}
	return nil, nil
}

// readyErr returns nil if the node at addr answers 200 on
// /v1/.well-known/ready, and otherwise says why not.
func readyErr(ctx context.Context, addr string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/v1/.well-known/ready", http.NoBody)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

// replaceWithReleased replaces each node in turn with the released image, with
// set applied on top of its environment. A round passes after each.
func (c *rollingCluster) replaceWithReleased(t *testing.T, set map[string]string) {
	t.Helper()
	withImage(t, releasedImage, func() {
		for n := range 3 {
			c.replace(t, n, set)
			c.settle(t, n)
			c.requireReleased(t, n)
			c.round(t)
		}
	})
}

// settle waits until replaced node n serves its shard and memberlist has
// reconnected every node.
func (c *rollingCluster) settle(t *testing.T, n int) {
	t.Helper()
	// /ready can be up while the shard is still loading. This read is served
	// by the node itself, so no peer's auth level affects it.
	name := c.node(n).Name()
	require.NotEmpty(t, c.ids, "no object to probe the replaced node with")
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		_, err := common.GetObjectFromNode(t, c.node(n).URI(), className, c.ids[0], name)
		require.NoError(ct, err)
	}, 60*time.Second, 500*time.Millisecond, "shard on replaced %s not serving", name)

	// /ready also does not wait for memberlist to reconnect the node.
	// Memberlist does not use the Raft ports, so retrying it cannot hide a
	// refused Raft connection.
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		for m := range 3 {
			resp, err := helper.NewClient(t, c.node(m).URI()).Nodes.NodesGet(nodes.NewNodesGetParams(), nil)
			require.NoError(ct, err)
			require.Lenf(ct, resp.Payload.Nodes, 3, "members seen by weaviate-%d", m)
			for _, ns := range resp.Payload.Nodes {
				if ns.Name == c.node(m).Name() {
					require.NotNil(ct, ns.Status)
					require.Equalf(ct, models.NodeStatusStatusHEALTHY, *ns.Status, "weaviate-%d about itself", m)
				}
			}
		}
	}, 60*time.Second, 500*time.Millisecond, "memberlist did not settle after replacing %s", name)
}

// rollOutSecret replaces each node in turn with this build and set, which
// holds the secret, and runs a round after each. A node without the secret
// fails the leader's probe. So until the last node is replaced, every node
// with the secret stays at beforeEnforcement. Then the leader raises the
// level.
func (c *rollingCluster) rollOutSecret(t *testing.T, set map[string]string) {
	for n := range 3 {
		c.replace(t, n, set)
		c.settle(t, n)
		c.round(t)
		switch n {
		case 0:
			// Nodes 1 and 2 lack the secret, and either may lead. A hold
			// under such a leader proves nothing, so this reads the level once.
			c.requireLevels(t, 0, beforeEnforcement)
		case 1:
			// Node 2 still lacks the secret, so it fails its probe. Only a
			// leader with the secret proposes a raise. If node 2 led, the hold
			// would pass even on a server that raises while a member fails
			// its probe. So the hold runs under a leader with the secret.
			leader := c.secretHolderLeads(t, 2)
			t.Logf("%s leads at the start of the hold", leader)
			c.holdBeforeEnforcement(t, n)
			end := c.leader(t)
			require.Equalf(t, leader, end,
				"the Raft leader changed during the hold, which voids it: %s led at its start and %s at its end", leader, end)
		}
	}

	// The leader tries to raise the level every 10 seconds.
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		for n := range 3 {
			c.requireLevels(ct, n, enforcing)
		}
	}, 90*time.Second, time.Second, "cluster did not reach raft auth level 1")
}

// holdBeforeEnforcement reads the level of nodes 0 to last every half second
// for holdWatch. These nodes hold the secret. It fails on the first read that
// is not beforeEnforcement. One read is not enough: it lands seconds after the
// node is ready, before the leader next tries to raise the level, so it would
// miss a raise that comes too early. The hold proves something only while a
// node with the secret leads. rollOutSecret makes sure one does before it
// calls this. A leader without the secret never proposes a raise.
func (c *rollingCluster) holdBeforeEnforcement(t *testing.T, last int) {
	t.Helper()
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for end := time.Now().Add(holdWatch); time.Now().Before(end); {
		for n := 0; n <= last; n++ {
			c.requireLevels(t, n, beforeEnforcement)
		}
		select {
		case <-c.ctx.Done():
			require.NoError(t, c.ctx.Err())
		case <-tick.C:
		}
	}
}

// secretHolderLeads returns the Raft leader once that leader is not node
// holdout, the one node without the secret. Node holdout often leads at this
// point. It is the one node the rollout has not restarted, so leadership
// moves to it as the others go down. While it leads, secretHolderLeads
// restarts it, which moves leadership to a node with the secret. It fails if
// node holdout still leads after maxLeaderRestarts restarts.
func (c *rollingCluster) secretHolderLeads(t *testing.T, holdout int) string {
	t.Helper()
	name := c.node(holdout).Name()
	for range maxLeaderRestarts {
		leader := c.leader(t)
		if leader != name {
			return leader
		}
		t.Logf("%s, which holds no secret, leads; restarting it", name)
		c.restartHoldout(t, holdout)
	}
	leader := c.leader(t)
	require.NotEqualf(t, name, leader, "%s, which holds no secret, still leads after %d restarts", name, maxLeaderRestarts)
	return leader
}

// restartHoldout replaces node n, the one node without the secret, keeping
// its environment and image, and then runs a round. While n is down, a node
// with the secret leads and n fails its probe. So the other nodes must still
// be at beforeEnforcement when the replacement returns. Their levels are
// read before the replacement's error is checked. A node that raised the
// level too early refuses n, so n never gets ready; the levels then show the
// cause.
func (c *rollingCluster) restartHoldout(t *testing.T, n int) {
	t.Helper()
	var err error
	replace := func() { err = c.compose.ReplaceNodeWithEnv(c.ctx, n, nil) }
	released := c.version(t, n) == releasedVersion
	if released {
		withImage(t, releasedImage, replace)
	} else {
		replace()
	}
	for m := range 3 {
		if m != n {
			c.requireLevels(t, m, beforeEnforcement)
		}
	}
	require.NoErrorf(t, err, "restart weaviate-%d", n)
	c.settle(t, n)
	if released {
		c.requireReleased(t, n)
	} else {
		c.requireThisBuild(t, n)
	}
	c.round(t)
}

// leader returns the Raft leader that every node reports on
// /v1/cluster/statistics. It waits up to 30 seconds for all three to report
// the same one.
func (c *rollingCluster) leader(t *testing.T) string {
	t.Helper()
	var leader string
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		seen := map[string]string{} // node to the leader it reports
		for n := range 3 {
			name := c.node(n).Name()
			resp, err := helper.NewClient(t, c.node(n).URI()).Cluster.ClusterGetStatistics(cluster.NewClusterGetStatisticsParams(), nil)
			require.NoErrorf(ct, err, "GET /v1/cluster/statistics on %s", name)
			for _, s := range resp.Payload.Statistics {
				if s.Name == name && s.LeaderID != nil {
					seen[name] = fmt.Sprint(s.LeaderID)
				}
			}
			require.NotEmptyf(ct, seen[name], "%s reports no leader", name)
		}
		leader = seen[c.node(0).Name()]
		for _, l := range seen {
			require.Equalf(ct, leader, l, "the nodes report different leaders: %v", seen)
		}
	}, 30*time.Second, 500*time.Millisecond, "the nodes did not agree on one Raft leader")
	return leader
}

// disableEnforcement sets raft_auth_disable_enforcement on each node in turn.
// It leaves a stock transport and an insecure gRPC client connected to each
// node, for restoreEnforcement.
func (c *rollingCluster) disableEnforcement(t *testing.T) {
	for n := range 3 {
		c.setSetting(t, n, true)
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			c.requireLevels(ct, n, enforcementDisabled)
		}, 30*time.Second, 500*time.Millisecond, "weaviate-%d did not stop enforcing", n)

		trans, err := raft.NewTCPTransport("127.0.0.1:0", nil, 1, 5*time.Second, io.Discard)
		require.NoError(t, err)
		c.legacy[n] = legacyPeer{trans: trans, conn: c.insecureConn(t, n)}
		require.NoErrorf(t, c.preVote(trans, n), "stock pre-vote to weaviate-%d", n)
		require.NoErrorf(t, c.query(c.legacy[n].conn), "insecure gRPC call to weaviate-%d", n)
		c.round(t)
	}
}

// restoreEnforcement clears raft_auth_disable_enforcement on each node in
// turn. A node refuses a new plaintext connection as soon as the setting
// changes, but closes the ones it holds only when the runtime hook runs. So
// restoreEnforcement checks both: a fresh attempt fails, and a further call
// on each connection disableEnforcement left open fails.
func (c *rollingCluster) restoreEnforcement(t *testing.T) {
	for n := range 3 {
		c.setSetting(t, n, false)
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			c.requireLevels(ct, n, enforcing)
		}, 30*time.Second, 500*time.Millisecond, "weaviate-%d did not enforce again", n)

		p := c.legacy[n]
		require.NotNilf(t, p.trans, "no stock transport left connected to weaviate-%d", n)
		require.NotNilf(t, p.conn, "no insecure gRPC client left connected to weaviate-%d", n)
		require.Errorf(t, c.preVote(p.trans, n), "stock pre-vote on the open connection to weaviate-%d", n)
		require.Errorf(t, c.query(p.conn), "insecure gRPC call on the open connection to weaviate-%d", n)
		c.requireEnforced(t, n)
		c.round(t)
	}
}

func (c *rollingCluster) writeOverrides(t *testing.T, n int, contents string) {
	t.Helper()
	exitCode, _, err := c.node(n).Container().Exec(c.ctx, []string{
		"sh", "-c", fmt.Sprintf("cat > %s <<'EOF'\n%sEOF", overridesPath, contents),
	})
	require.NoError(t, err)
	require.Equal(t, 0, exitCode)
}

// setSetting sets raft_auth_disable_enforcement on running node n through its
// overrides file, with no restart.
func (c *rollingCluster) setSetting(t *testing.T, n int, disable bool) {
	t.Helper()
	c.writeOverrides(t, n, fmt.Sprintf("raft_auth_disable_enforcement: %t\n", disable))
}

// readAuth returns the status code and body of GET /debug/raft/auth on node
// n. It retries only when a request gets no response at all. It never retries
// after a response, so it cannot wait for a level to change.
func (c *rollingCluster) readAuth(t require.TestingT, n int) (int, raftAuthStatus) {
	deadline := time.Now().Add(30 * time.Second)
	for {
		code, got, err := c.getAuth(t, n)
		if err == nil {
			return code, got
		}
		require.Falsef(t, time.Now().After(deadline), "GET /debug/raft/auth on weaviate-%d: %v", n, err)
		time.Sleep(250 * time.Millisecond)
	}
}

// getAuth sends one GET /debug/raft/auth to node n. It returns an error only
// when the request gets no response, which includes a timeout.
func (c *rollingCluster) getAuth(t require.TestingT, n int) (int, raftAuthStatus, error) {
	ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("http://%s/debug/raft/auth", c.node(n).DebugURI()), http.NoBody)
	require.NoError(t, err)
	var got raftAuthStatus
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, got, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&got))
	}
	return resp.StatusCode, got, nil
}

func (c *rollingCluster) requireLevels(t require.TestingT, n int, want raftAuthStatus) {
	code, got := c.readAuth(t, n)
	require.Equalf(t, http.StatusOK, code, "GET /debug/raft/auth on weaviate-%d", n)
	require.Equalf(t, want, got, "raft auth of weaviate-%d", n)
}

// requireNoAuthEndpoint checks that node n, which has no secret, answers 404
// on /debug/raft/auth.
func (c *rollingCluster) requireNoAuthEndpoint(t *testing.T, n int) {
	t.Helper()
	code, _ := c.readAuth(t, n)
	require.Equalf(t, http.StatusNotFound, code, "GET /debug/raft/auth on weaviate-%d without a secret", n)
}

func (c *rollingCluster) version(t *testing.T, n int) string {
	t.Helper()
	resp, err := helper.NewClient(t, c.node(n).URI()).Meta.MetaGet(meta.NewMetaGetParams(), nil)
	require.NoError(t, err)
	return resp.Payload.Version
}

func (c *rollingCluster) requireReleased(t *testing.T, n int) {
	t.Helper()
	require.Equalf(t, releasedVersion, c.version(t, n), "version of weaviate-%d", n)
}

// requireThisBuild checks that node n does not run the released image, so a
// 404 on /debug/raft/auth comes from this build.
func (c *rollingCluster) requireThisBuild(t *testing.T, n int) {
	t.Helper()
	require.NotEqualf(t, releasedVersion, c.version(t, n), "version of weaviate-%d", n)
}

// preVote sends a RequestPreVote through trans to node n's port 8300. The
// sender ID in the header is not a cluster member. So the node rejects the
// pre-vote and its state does not change, but it still answers.
func (c *rollingCluster) preVote(trans *raft.NetworkTransport, n int) error {
	return preVoteAt(trans, c.node(n).Name(), c.node(n).RaftURI())
}

// preVoteAt sends preVote's RequestPreVote to addr, addressed to the node
// called name.
func preVoteAt(trans *raft.NetworkTransport, name, addr string) error {
	var resp raft.RequestPreVoteResponse
	return trans.RequestPreVote(raft.ServerID(name), raft.ServerAddress(addr), &raft.RequestPreVoteRequest{
		RPCHeader: raft.RPCHeader{
			ProtocolVersion: raft.ProtocolVersionMax,
			ID:              []byte("raft-auth-test"),
			Addr:            []byte("127.0.0.1:1"),
		},
		Term: 1,
	}, &resp)
}

// stockPreVote sends a RequestPreVote to node n's port 8300 through a stock
// raft TCP transport, which does no handshake.
func (c *rollingCluster) stockPreVote(t *testing.T, n int) error {
	t.Helper()
	trans, err := raft.NewTCPTransport("127.0.0.1:0", nil, 1, 5*time.Second, io.Discard)
	require.NoError(t, err)
	defer trans.Close()
	return c.preVote(trans, n)
}

// authPreVote sends the same RequestPreVote through a raft auth transport
// that holds the secret. Its guard enforces, so it never falls back to
// plaintext.
func (c *rollingCluster) authPreVote(n int) error {
	return c.authPreVoteAt(c.node(n).Name(), c.node(n).RaftURI())
}

func (c *rollingCluster) authPreVoteAt(name, addr string) error {
	trans, err := raftauth.NewTransport(c.guard, "127.0.0.1:0", nil, nil, 1, 5*time.Second, c.logger)
	if err != nil {
		return err
	}
	defer trans.Close()
	return preVoteAt(trans, name, addr)
}

// probeAt probes the node named name at the Raft gRPC address addr with the
// secret.
func (c *rollingCluster) probeAt(addr, name string) error {
	ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
	defer cancel()
	_, err := c.guard.Probe(ctx, addr, name)
	return err
}

// insecureConn returns a gRPC client for node n's port 8301 with insecure
// credentials, which do no handshake.
func (c *rollingCluster) insecureConn(t *testing.T, n int) *grpc.ClientConn {
	t.Helper()
	return insecureConnAt(t, c.node(n).RaftRPCURI())
}

func insecureConnAt(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	return conn
}

func (c *rollingCluster) query(conn *grpc.ClientConn) error {
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	defer cancel()
	_, err := cmd.NewClusterServiceClient(conn).Query(ctx, &cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_GET_COLLECTIONS_COUNT})
	return err
}

func (c *rollingCluster) insecureQuery(t *testing.T, n int) error {
	t.Helper()
	return c.insecureQueryAt(t, c.node(n).RaftRPCURI())
}

func (c *rollingCluster) insecureQueryAt(t *testing.T, addr string) error {
	t.Helper()
	conn := insecureConnAt(t, addr)
	defer conn.Close()
	return c.query(conn)
}

// outcome is how a node answered one unauthenticated attempt.
type outcome int

const (
	// noConnection: the attempt could not connect, or its client could not
	// be set up, so it tells nothing about the node.
	noConnection outcome = iota
	// refused: the node closed the connection without answering. This is
	// the only way the guard refuses: it reads one byte, then closes.
	refused
	// accepted: the node took the plaintext connection.
	accepted
)

func (o outcome) String() string {
	return [...]string{"no connection", "refused", "accepted"}[o]
}

// attempt is the outcome of one unauthenticated attempt, with the error the
// call returned.
type attempt struct {
	outcome outcome
	err     error
}

// stockAttempt sends the stock pre-vote to the node called name at the Raft
// address addr. The attempt counts as refused only if the node closed the
// connection. A reply, a read timeout or any other error after connecting
// counts as accepted. A timeout counts because, before Raft runs, a node
// that took the connection leaves the request unanswered until the client
// times out.
func stockAttempt(name, addr string) attempt {
	trans, err := raft.NewTCPTransport("127.0.0.1:0", nil, 1, 5*time.Second, io.Discard)
	if err != nil {
		return attempt{noConnection, err}
	}
	defer trans.Close()
	err = preVoteAt(trans, name, addr)
	var opErr *net.OpError
	switch {
	case err == nil:
		return attempt{accepted, nil}
	case errors.As(err, &opErr) && opErr.Op == "dial":
		return attempt{noConnection, err}
	case peerClosed(err):
		return attempt{refused, err}
	default:
		return attempt{accepted, err}
	}
}

// peerClosed reports whether err says the peer closed the connection. Raft
// passes on the read errors of its msgpack decoder. The decoder wraps every
// read error except io.EOF in an error with a Cause method and no Unwrap, so
// errors.Is cannot see through it and peerClosed follows Cause itself.
func peerClosed(err error) bool {
	// Bounded, in case a Cause chain loops.
	for range 8 {
		if errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
			return true
		}
		var causer interface{ Cause() error }
		if !errors.As(err, &causer) {
			return false
		}
		err = causer.Cause()
	}
	return false
}

// insecureAttempt sends a Query with insecure credentials to the Raft gRPC
// address addr. The attempt counts as accepted if the server ever spoke
// HTTP/2 on the connection, whatever the call returned. An error alone is not
// a refusal: before its store is open, a node that took the connection
// answers with an error status. A call that ran to its deadline also counts
// as accepted, like a read timeout in stockAttempt. The server may have taken
// the connection and left it unanswered. The attempt counts as refused if the
// call failed before its deadline and the server never spoke.
func (c *rollingCluster) insecureAttempt(addr string) attempt {
	var spoke serverSpoke
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(&spoke))
	if err != nil {
		return attempt{noConnection, err}
	}
	defer conn.Close()
	err = c.query(conn)
	deadline := errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
	if err == nil || spoke.Load() || deadline {
		return attempt{accepted, err}
	}
	return attempt{refused, err}
}

// serverSpoke records whether the server spoke HTTP/2 on a client's
// connection. It watches three stats events, and grpc's client transport
// fires each only after it has read the server's SETTINGS frame. OutHeader
// fires when a call gets a stream on that transport. InHeader and InTrailer
// fire when the server sends headers on the stream. A server that reads one
// byte and closes sends no frame.
type serverSpoke struct{ atomic.Bool }

func (s *serverSpoke) HandleRPC(_ context.Context, rs stats.RPCStats) {
	switch rs.(type) {
	case *stats.OutHeader, *stats.InHeader, *stats.InTrailer:
		s.Store(true)
	}
}

func (s *serverSpoke) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (s *serverSpoke) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (s *serverSpoke) HandleConn(context.Context, stats.ConnStats) {}

// requireRefused fails unless a was refused.
func requireRefused(t *testing.T, a attempt, what string, n int) {
	t.Helper()
	require.Equalf(t, refused, a.outcome, "%s to weaviate-%d: %s, error %v", what, n, a.outcome, a.err)
}

// requireEnforced checks that node n refuses Raft traffic without the
// handshake on both Raft ports. The authenticated calls to the same addresses
// succeed, so the failures are refusals, not dead ports.
func (c *rollingCluster) requireEnforced(t *testing.T, n int) {
	t.Helper()
	require.NoErrorf(t, c.authPreVote(n), "authenticated pre-vote to weaviate-%d", n)
	requireRefused(t, stockAttempt(c.node(n).Name(), c.node(n).RaftURI()), "stock pre-vote", n)

	level, err := c.guard.Probe(c.ctx, c.node(n).RaftRPCURI(), c.node(n).Name())
	require.NoErrorf(t, err, "probe weaviate-%d with the secret", n)
	require.Equalf(t, uint32(1), level, "agreed level of weaviate-%d", n)
	requireRefused(t, c.insecureAttempt(c.node(n).RaftRPCURI()), "insecure gRPC call", n)
	_, err = c.wrongGuard.Probe(c.ctx, c.node(n).RaftRPCURI(), c.node(n).Name())
	require.ErrorAsf(t, err, &x509.UnknownAuthorityError{}, "probe weaviate-%d with a wrong secret", n)
}

func (c *rollingCluster) requireAllEnforced(t *testing.T) {
	for n := range 3 {
		c.requireEnforced(t, n)
	}
}

func (c *rollingCluster) logs(t require.TestingT, n int) []byte {
	r, err := c.node(n).Container().Logs(c.ctx)
	require.NoError(t, err)
	defer r.Close()
	b, err := io.ReadAll(r)
	require.NoError(t, err)
	return b
}

// hasErrorLine reports whether logs, in Weaviate's JSON log format, hold an
// Error line whose message contains substr.
func hasErrorLine(logs []byte, substr string) bool {
	sc := bufio.NewScanner(bytes.NewReader(logs))
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		var line struct {
			Level string `json:"level"`
			Msg   string `json:"msg"`
		}
		if json.Unmarshal(sc.Bytes(), &line) == nil && line.Level == "error" && strings.Contains(line.Msg, substr) {
			return true
		}
	}
	return false
}
