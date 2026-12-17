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
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"strings"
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

	"github.com/weaviate/weaviate/client/meta"
	"github.com/weaviate/weaviate/client/nodes"
	clschema "github.com/weaviate/weaviate/client/schema"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/raftauth"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/test/acceptance/replication/common"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

const (
	// releasedImage is a released image without raft auth. The cluster starts
	// on it. releasedVersion is the version it reports.
	releasedImage   = "cr.weaviate.io/semitechnologies/weaviate:1.40.8"
	releasedVersion = "1.40.8"

	raftAuthSecret = "rolling-enable-raft-auth-secret-0123456789"
	wrongSecret    = "rolling-enable-raft-auth-wrong-secret-9876"

	className = "RollingEnableRaftAuth"

	// overridesPath is on the data volume, so a replacement container sees
	// the file its predecessor had.
	overridesPath = "/data/runtime-overrides.yaml"
)

func TestRaftAuthRollingEnable(t *testing.T) {
	c := startReleasedCluster(t)
	secretEnv := map[string]string{"RAFT_AUTH_SECRET": raftAuthSecret}

	// Each step starts from the cluster the step before left, so the test
	// stops at the first step that fails.
	steps := []struct {
		name string
		fn   func(t *testing.T)
	}{
		{"released image serves the cluster", c.baseline},
		{"released nodes and secret holders serve the cluster", func(t *testing.T) {
			for n := range 3 {
				c.replace(t, n, secretEnv)
				c.settle(t, n)
				c.round(t)
			}
		}},
		{"the secret alone does not enforce", func(t *testing.T) {
			for n := range 3 {
				c.requireAccepts(t, n)
			}
		}},
		{"enforcing at runtime closes and refuses plaintext", func(t *testing.T) {
			for n := range 3 {
				c.enforce(t, n)
				// The nodes not yet switched must still accept plaintext. Then the
				// round runs on a mixed cluster: some nodes enforce, some do not.
				for m := n + 1; m < 3; m++ {
					c.requireAccepts(t, m)
				}
				c.round(t)
			}
		}},
		{"a restarted node enforces from its overrides file", func(t *testing.T) {
			for n := range 3 {
				c.replace(t, n, nil)
				// The setting is not in the environment, so only the overrides
				// file can make the node enforce.
				c.requireNoEnvKey(t, n, "RAFT_AUTH_ENFORCE")
				c.requireEnforced(t, n)
				c.settle(t, n)
				c.round(t)
			}
		}},
		{"clearing the setting at runtime accepts plaintext", func(t *testing.T) {
			for n := range 3 {
				c.setRaftAuthEnforce(t, n, false)
				c.requireAccepts(t, n)
				c.round(t)
			}
		}},
		{"a node restarted after its setting is cleared accepts plaintext", func(t *testing.T) {
			for n := range 3 {
				// The environment and the emptied overrides file both leave
				// the setting false. A node that enforces after this restart
				// is acting on a setting it stored.
				c.replace(t, n, nil)
				c.requireAccepts(t, n)
				c.settle(t, n)
				c.round(t)
			}
		}},
		{"released image serves the cluster again", c.replaceWithReleased},
	}
	for _, s := range steps {
		if !t.Run(s.name, s.fn) {
			return
		}
	}
}

// rollingCluster holds the cluster and the state the subtests share.
type rollingCluster struct {
	ctx     context.Context
	compose *docker.DockerCompose

	// ids are the objects round has written so far. classes counts the
	// classes round has created.
	ids     []strfmt.UUID
	classes int

	// overrides records which nodes have an overrides file.
	overrides [3]bool

	logger *logrus.Logger
	// guard holds the secret and enforces, so its dials use TLS and never
	// fall back to plaintext. wrongGuard holds a different secret.
	guard, wrongGuard *raftauth.Guard
}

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
	t.Cleanup(func() {
		if err := compose.Terminate(context.Background()); err != nil {
			t.Errorf("failed to terminate test containers: %v", err)
		}
	})

	logger, _ := logrustest.NewNullLogger()
	c := &rollingCluster{
		ctx:        ctx,
		compose:    compose,
		logger:     logger,
		guard:      raftauth.NewGuard(raftAuthSecret, configRuntime.NewDynamicValue(true), "raft-auth-test", nil, logger),
		wrongGuard: raftauth.NewGuard(wrongSecret, nil, "raft-auth-test", nil, logger),
	}

	helper.SetupClient(c.node(0).URI())
	helper.CreateClass(t, &models.Class{
		Class:             className,
		Vectorizer:        "none",
		ReplicationConfig: &models.ReplicationConfig{Factor: 3},
		Properties:        []*models.Property{{Name: "name", DataType: schema.DataTypeText.PropString()}},
	})
	return c
}

// withImage sets TEST_WEAVIATE_IMAGE only while fn runs. Start and
// ReplaceNodeWithEnv read it on every call, so the image applies to the
// calls inside fn and to no others.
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

// node looks the container up on every call. A replacement changes the host
// ports, so an address read before it goes stale.
func (c *rollingCluster) node(n int) *docker.DockerContainer {
	return c.compose.GetWeaviateNode(n + 1)
}

func (c *rollingCluster) baseline(t *testing.T) {
	for n := range 3 {
		c.requireReleased(t, n)
	}
	c.round(t)
}

// round creates a class through each node, and each create commits through
// Raft. A follower forwards its create to the leader as an Apply over port
// 8301. So every round sends that Apply from both followers.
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

// replace replaces node n with set applied on top of its environment. It
// returns once the new container is ready, without running settle. The image
// comes from TEST_WEAVIATE_IMAGE.
//
// Every replacement turns runtime overrides on. Before a node's first
// replacement, replace writes an empty overrides file, because a node whose
// first load of the file fails never reads it again.
func (c *rollingCluster) replace(t *testing.T, n int, set map[string]string) {
	t.Helper()
	env := c.replacementEnv(t, n, set)
	require.NoError(t, c.compose.ReplaceNodeWithEnv(c.ctx, n, env))
	c.requireEnv(t, n, env)
}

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

func (c *rollingCluster) requireNoEnvKey(t *testing.T, n int, key string) {
	t.Helper()
	info, err := c.node(n).Container().Inspect(c.ctx)
	require.NoError(t, err)
	for _, e := range info.Config.Env {
		require.Falsef(t, strings.HasPrefix(e, key+"="), "environment of weaviate-%d holds %s", n, e)
	}
}

// replaceWithReleased keeps each node's environment. That is safe for two
// reasons. The released image does not know RAFT_AUTH_SECRET or
// raft_auth_enforce. The step before left the overrides file empty.
func (c *rollingCluster) replaceWithReleased(t *testing.T) {
	withImage(t, releasedImage, func() {
		for n := range 3 {
			c.replace(t, n, nil)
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
	// /ready can pass while the shard is still loading. The node serves this
	// read itself, so no Raft connection affects it.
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

// enforce turns the setting on for running node n and checks what the flip
// does. The stock transport keeps the connection of its last RPC open for
// reuse, and the gRPC client keeps its connection open. The node checks the
// setting when it accepts a connection, not on each call. So a call on a kept
// connection fails after the flip only if the node closed that connection.
func (c *rollingCluster) enforce(t *testing.T, n int) {
	t.Helper()
	trans, err := raft.NewTCPTransport("127.0.0.1:0", nil, 1, 5*time.Second, io.Discard)
	require.NoError(t, err)
	defer trans.Close()
	conn := c.insecureConn(t, n)
	defer conn.Close()
	require.NoErrorf(t, c.preVote(trans, n), "stock pre-vote to weaviate-%d before the flip", n)
	require.NoErrorf(t, c.query(conn), "insecure gRPC call to weaviate-%d before the flip", n)

	c.setRaftAuthEnforce(t, n, true)

	require.Errorf(t, c.preVote(trans, n), "stock pre-vote on the kept connection to weaviate-%d", n)
	require.Errorf(t, c.query(conn), "insecure gRPC call on the kept connection to weaviate-%d", n)
	c.requireEnforced(t, n)
}

func (c *rollingCluster) writeOverrides(t *testing.T, n int, contents string) {
	t.Helper()
	exitCode, _, err := c.node(n).Container().Exec(c.ctx, []string{
		"sh", "-c", fmt.Sprintf("cat > %s <<'EOF'\n%sEOF", overridesPath, contents),
	})
	require.NoError(t, err)
	require.Equal(t, 0, exitCode)
}

// setRaftAuthEnforce sets raft_auth_enforce on running node n by rewriting its
// overrides file, with no restart. false empties the file, which returns the
// setting to its default. setRaftAuthEnforce then waits for the log line the
// node writes once it has applied the change.
func (c *rollingCluster) setRaftAuthEnforce(t *testing.T, n int, enforce bool) {
	t.Helper()
	before := settingLines(c.logs(t, n), enforce)
	contents := ""
	if enforce {
		contents = "raft_auth_enforce: true\n"
	}
	c.writeOverrides(t, n, contents)
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		require.Greater(ct, settingLines(c.logs(ct, n), enforce), before)
	}, 30*time.Second, 500*time.Millisecond, "weaviate-%d did not log that it applied raft_auth_enforce %t", n, enforce)
}

func (c *rollingCluster) logs(t require.TestingT, n int) []byte {
	r, err := c.node(n).Container().Logs(c.ctx)
	require.NoError(t, err)
	defer r.Close()
	b, err := io.ReadAll(r)
	require.NoError(t, err)
	return b
}

// settingLines counts the JSON log lines a node writes once it has applied a
// change of its raft auth setting to enforce.
func settingLines(logs []byte, enforce bool) int {
	count := 0
	sc := bufio.NewScanner(bytes.NewReader(logs))
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		var line struct {
			Action  string `json:"action"`
			Enforce bool   `json:"enforce"`
		}
		if json.Unmarshal(sc.Bytes(), &line) == nil && line.Action == "raft_auth_setting" && line.Enforce == enforce {
			count++
		}
	}
	return count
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

// preVote sends a RequestPreVote through trans to node n's port 8300. The
// sender ID is not a cluster member, so the node rejects the pre-vote without
// changing its state. It still answers.
func (c *rollingCluster) preVote(trans *raft.NetworkTransport, n int) error {
	return preVoteAt(trans, c.node(n).Name(), c.node(n).RaftURI())
}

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

// stockPreVote sends the pre-vote through a stock raft TCP transport, which
// does no handshake.
func (c *rollingCluster) stockPreVote(t *testing.T, n int) error {
	t.Helper()
	trans, err := raft.NewTCPTransport("127.0.0.1:0", nil, 1, 5*time.Second, io.Discard)
	require.NoError(t, err)
	defer trans.Close()
	return c.preVote(trans, n)
}

// authPreVote sends the pre-vote through a raft auth transport that holds
// the secret. Its guard enforces, so it never falls back to
// plaintext.
func (c *rollingCluster) authPreVote(n int) error {
	trans, err := raftauth.NewTransport(c.guard, "127.0.0.1:0", nil, nil, 1, 5*time.Second, c.logger)
	if err != nil {
		return err
	}
	defer trans.Close()
	return c.preVote(trans, n)
}

// insecureConn returns a gRPC client for node n's port 8301 with insecure
// credentials, which do no handshake.
func (c *rollingCluster) insecureConn(t *testing.T, n int) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(c.node(n).RaftRPCURI(), grpc.WithTransportCredentials(insecure.NewCredentials()))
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
	conn := c.insecureConn(t, n)
	defer conn.Close()
	return c.query(conn)
}

func (c *rollingCluster) requireAccepts(t *testing.T, n int) {
	t.Helper()
	require.NoErrorf(t, c.stockPreVote(t, n), "stock pre-vote to weaviate-%d", n)
	require.NoErrorf(t, c.insecureQuery(t, n), "insecure gRPC call to weaviate-%d", n)
}

// outcome is how a node answered one unauthenticated attempt.
type outcome int

const (
	// noConnection means the attempt could not connect, or its client could
	// not be set up. It says nothing about the node.
	noConnection outcome = iota
	// refused means the node closed the connection without answering. The
	// guard refuses in no other way: it reads one byte, then closes.
	refused
	accepted
)

func (o outcome) String() string {
	return [...]string{"no connection", "refused", "accepted"}[o]
}

type attempt struct {
	outcome outcome
	err     error
}

// stockAttempt counts as refused only if the node closed the connection,
// because the node's guard refuses by reading one byte and closing. A reply,
// a read timeout, or any other error after connecting is not that refusal.
// It counts as accepted, so it never makes a node look enforcing.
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
// read error except io.EOF in a type that has Cause but no Unwrap. errors.Is
// cannot see through that wrapper, so peerClosed follows Cause by hand.
func peerClosed(err error) bool {
	// The loop is bounded in case a Cause chain cycles.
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

// insecureAttempt counts as accepted if the server ever spoke HTTP/2 on the
// connection, whatever status the call returned. A server that spoke took the
// plaintext connection. A call that ran to its deadline also counts as
// accepted. The node's guard refuses at once, so a call that hung was not
// refused. The attempt counts as refused only if the call failed before its
// deadline and the server never spoke.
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
// connection. grpc's client transport fires each of the three events it
// watches only after it has read the server's SETTINGS frame:
//   - OutHeader fires when a call gets a stream on that transport.
//   - InHeader and InTrailer fire when the server sends headers on the stream.
//
// A server that reads one byte and closes sends no frame.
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

func requireRefused(t *testing.T, a attempt, what string, n int) {
	t.Helper()
	require.Equalf(t, refused, a.outcome, "%s to weaviate-%d: %s, error %v", what, n, a.outcome, a.err)
}

// requireEnforced checks that node n refuses Raft traffic without the
// handshake on both Raft ports. Calls with the secret to the same addresses
// succeed, which shows the failures are refusals, not dead ports.
func (c *rollingCluster) requireEnforced(t *testing.T, n int) {
	t.Helper()
	require.NoErrorf(t, c.authPreVote(n), "authenticated pre-vote to weaviate-%d", n)
	requireRefused(t, stockAttempt(c.node(n).Name(), c.node(n).RaftURI()), "stock pre-vote", n)

	err := c.guard.Probe(c.ctx, c.node(n).RaftRPCURI(), c.node(n).Name())
	require.NoErrorf(t, err, "probe weaviate-%d with the secret", n)
	requireRefused(t, c.insecureAttempt(c.node(n).RaftRPCURI()), "insecure gRPC call", n)
	err = c.wrongGuard.Probe(c.ctx, c.node(n).RaftRPCURI(), c.node(n).Name())
	require.ErrorAsf(t, err, &x509.UnknownAuthorityError{}, "probe weaviate-%d with a wrong secret", n)
}
