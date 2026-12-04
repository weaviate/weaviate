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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/hashicorp/raft"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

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
)

const (
	// releasedImage is a released image without raft auth. The second run
	// starts from it. releasedVersion is the version it reports.
	releasedImage   = "cr.weaviate.io/semitechnologies/weaviate:1.40.8"
	releasedVersion = "1.40.8"

	raftAuthSecret = "rolling-enable-raft-auth-secret-0123456789"
	wrongSecret    = "rolling-enable-raft-auth-wrong-secret-9876"
)

// raftAuthStatus is the body of GET /debug/raft/auth.
type raftAuthStatus struct {
	AgreedLevel      uint32 `json:"agreed_level"`
	WorkingLevel     uint32 `json:"working_level"`
	MaxLevel         uint32 `json:"max_level"`
	SecretConfigured bool   `json:"secret_configured"`
}

// TestRaftAuthRollingEnable turns on raft auth in a running 3-node cluster,
// one node at a time. It checks that the cluster raises itself to level 2.
// It checks that level 2 refuses unauthenticated Raft traffic on both Raft
// ports, and that a restart keeps level 2. Two capped passes then lower the
// working level to 0. After each node changes, a round of schema changes and
// replicated writes goes through every node. The body runs once from this
// build and once from a released image without raft auth.
func TestRaftAuthRollingEnable(t *testing.T) {
	t.Run("from this build", func(t *testing.T) { testRaftAuthRollingEnable(t, false) })
	t.Run("from released image", func(t *testing.T) { testRaftAuthRollingEnable(t, true) })
}

func testRaftAuthRollingEnable(t *testing.T, fromReleased bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	const className = "RollingEnableRaftAuth"

	builder := docker.New().With3NodeCluster().
		WithWeaviateExposeRaftPorts().
		WithWeaviateDataVolumes()
	var (
		compose *docker.DockerCompose
		err     error
	)
	if fromReleased {
		// Only Start uses the released image. Each ReplaceNodeWithEnv reads
		// TEST_WEAVIATE_IMAGE again, so every replaced node runs this build.
		prev, had := os.LookupEnv("TEST_WEAVIATE_IMAGE")
		require.NoError(t, os.Setenv("TEST_WEAVIATE_IMAGE", releasedImage))
		compose, err = builder.Start(ctx)
		if had {
			require.NoError(t, os.Setenv("TEST_WEAVIATE_IMAGE", prev))
		} else {
			require.NoError(t, os.Unsetenv("TEST_WEAVIATE_IMAGE"))
		}
	} else {
		compose, err = builder.Start(ctx)
	}
	require.NoError(t, err)
	defer func() {
		if err := compose.Terminate(ctx); err != nil {
			t.Fatalf("failed to terminate test containers: %v", err)
		}
	}()

	// node looks up the container on every call. A replacement changes the
	// host ports, so an address read before it is stale.
	node := func(n int) *docker.DockerContainer { return compose.GetWeaviateNode(n + 1) }
	secretEnv := map[string]string{"RAFT_AUTH_SECRET": raftAuthSecret}

	helper.SetupClient(node(0).URI())
	helper.CreateClass(t, &models.Class{
		Class:             className,
		Vectorizer:        "none",
		ReplicationConfig: &models.ReplicationConfig{Factor: 3},
		Properties:        []*models.Property{{Name: "name", DataType: schema.DataTypeText.PropString()}},
	})

	var (
		ids     []strfmt.UUID
		classes int
	)
	// round creates a class through each of the three nodes. Each create
	// commits through Raft. A create sent to a follower is forwarded to the
	// leader as an Apply over port 8301, so every round does this from both
	// followers. round also writes and reads objects at consistency ALL
	// through every node.
	round := func(t *testing.T) {
		t.Helper()
		for n := range 3 {
			uri := node(n).URI()
			classes++
			_, err := helper.NewClient(t, uri).Schema.SchemaObjectsCreate(
				clschema.NewSchemaObjectsCreateParams().WithObjectClass(&models.Class{
					Class: fmt.Sprintf("RaftAuthRound%d", classes), Vectorizer: "none",
				}), nil)
			require.NoErrorf(t, err, "create class via weaviate-%d", n)

			id := strfmt.UUID(uuid.NewString())
			require.NoError(t, common.CreateObjectCL(t, uri, &models.Object{
				ID: id, Class: className, Properties: map[string]any{"name": fmt.Sprintf("via weaviate-%d", n)},
			}, types.ConsistencyLevelAll))
			ids = append(ids, id)
			for _, id := range ids {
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

	// replace returns once the new container is ready. It does not run settle.
	replace := func(t *testing.T, n int, set map[string]string) {
		t.Helper()
		require.NoError(t, compose.ReplaceNodeWithEnv(ctx, n, set))

		info, err := node(n).Container().Inspect(ctx)
		require.NoError(t, err)
		for k, v := range set {
			require.Contains(t, info.Config.Env, k+"="+v)
		}
	}

	settle := func(t *testing.T, n int) {
		t.Helper()
		// /ready can be up while the shard is still loading. This read is
		// served by the node itself, so no peer's auth level affects it.
		name := node(n).Name()
		require.NotEmpty(t, ids, "no object to probe the replaced node with")
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			_, err := common.GetObjectFromNode(t, node(n).URI(), className, ids[0], name)
			require.NoError(ct, err)
		}, 60*time.Second, 500*time.Millisecond, "shard on replaced %s not serving", name)

		// /ready also does not wait for memberlist to reconnect the node.
		// Memberlist does not use the Raft ports, so retrying it cannot hide
		// a refused Raft connection.
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			for m := range 3 {
				resp, err := helper.NewClient(t, node(m).URI()).Nodes.NodesGet(nodes.NewNodesGetParams(), nil)
				require.NoError(ct, err)
				require.Lenf(ct, resp.Payload.Nodes, 3, "members seen by weaviate-%d", m)
				for _, ns := range resp.Payload.Nodes {
					if ns.Name == node(m).Name() {
						require.NotNil(ct, ns.Status)
						require.Equalf(ct, models.NodeStatusStatusHEALTHY, *ns.Status, "weaviate-%d about itself", m)
					}
				}
			}
		}, 60*time.Second, 500*time.Millisecond, "memberlist did not settle after replacing %s", name)
	}

	// readAuth returns the status code and body of GET /debug/raft/auth on
	// node n. It retries only when a request gets no response at all. It
	// never retries after a response, so it cannot wait for a level to change.
	readAuth := func(t require.TestingT, n int) (int, raftAuthStatus) {
		var (
			resp *http.Response
			err  error
		)
		deadline := time.Now().Add(30 * time.Second)
		for {
			var req *http.Request
			req, err = http.NewRequestWithContext(ctx, http.MethodGet,
				fmt.Sprintf("http://%s/debug/raft/auth", node(n).DebugURI()), http.NoBody)
			require.NoError(t, err)
			resp, err = http.DefaultClient.Do(req)
			if err == nil || time.Now().After(deadline) {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		require.NoErrorf(t, err, "GET /debug/raft/auth on weaviate-%d", n)
		defer resp.Body.Close()

		var got raftAuthStatus
		if resp.StatusCode == http.StatusOK {
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&got))
		}
		return resp.StatusCode, got
	}

	requireLevels := func(t require.TestingT, n int, want raftAuthStatus) {
		code, got := readAuth(t, n)
		require.Equalf(t, http.StatusOK, code, "GET /debug/raft/auth on weaviate-%d", n)
		require.Equalf(t, want, got, "raft auth of weaviate-%d", n)
	}

	logger, _ := logrustest.NewNullLogger()
	guard := raftauth.NewGuard(raftAuthSecret, 2, "raft-auth-test", nil, logger)
	guard.Seed(2)
	wrongGuard := raftauth.NewGuard(wrongSecret, 2, "raft-auth-test", nil, logger)

	preVote := func(t *testing.T, trans *raft.NetworkTransport, n int) error {
		t.Helper()
		defer trans.Close()
		var resp raft.RequestPreVoteResponse
		// The target id is node n's name. The transport has no address
		// provider, so that id does not resolve and the dial accepts only
		// node n. The sender ID in the header is not a cluster member. The
		// node rejects the pre-vote and its state does not change, but it
		// still answers.
		return trans.RequestPreVote(raft.ServerID(node(n).Name()), raft.ServerAddress(node(n).RaftURI()), &raft.RequestPreVoteRequest{
			RPCHeader: raft.RPCHeader{
				ProtocolVersion: raft.ProtocolVersionMax,
				ID:              []byte("raft-auth-test"),
				Addr:            []byte("127.0.0.1:1"),
			},
			Term: 1,
		}, &resp)
	}

	// stockPreVote sends a RequestPreVote to node n's port 8300 through a
	// stock raft TCP transport, which does no handshake.
	stockPreVote := func(t *testing.T, n int) error {
		t.Helper()
		trans, err := raft.NewTCPTransport("127.0.0.1:0", nil, 1, 5*time.Second, io.Discard)
		require.NoError(t, err)
		return preVote(t, trans, n)
	}

	// authPreVote sends the same RequestPreVote through a raft auth transport
	// that holds the secret at level 2.
	authPreVote := func(t *testing.T, n int) error {
		t.Helper()
		trans, err := raftauth.NewTransport(guard, "127.0.0.1:0", nil, nil, 1, 5*time.Second, logger)
		require.NoError(t, err)
		return preVote(t, trans, n)
	}

	// insecureQuery calls the cluster service on node n's port 8301 with
	// insecure gRPC credentials, which do no handshake.
	insecureQuery := func(t *testing.T, n int) error {
		t.Helper()
		conn, err := grpc.NewClient(node(n).RaftRPCURI(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer conn.Close()
		qctx, qcancel := context.WithTimeout(ctx, 10*time.Second)
		defer qcancel()
		_, err = cmd.NewClusterServiceClient(conn).Query(qctx, &cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_GET_COLLECTIONS_COUNT})
		return err
	}

	// requireEnforced checks that node n refuses Raft traffic without the
	// handshake on both Raft ports. The authenticated calls to the same
	// addresses succeed, so the failures are refusals, not dead ports.
	requireEnforced := func(t *testing.T, n int) {
		t.Helper()
		require.NoErrorf(t, authPreVote(t, n), "authenticated pre-vote to weaviate-%d", n)
		require.Errorf(t, stockPreVote(t, n), "stock pre-vote to weaviate-%d", n)

		level, err := guard.Probe(ctx, node(n).RaftRPCURI(), node(n).Name())
		require.NoErrorf(t, err, "probe weaviate-%d with the secret", n)
		require.Equalf(t, uint32(2), level, "working level of weaviate-%d", n)
		require.Errorf(t, insecureQuery(t, n), "insecure gRPC call to weaviate-%d", n)
		_, err = wrongGuard.Probe(ctx, node(n).RaftRPCURI(), node(n).Name())
		require.ErrorContainsf(t, err, "did not prove the secret", "probe weaviate-%d with a wrong secret", n)
	}

	enforcing := raftAuthStatus{AgreedLevel: 2, WorkingLevel: 2, MaxLevel: 2, SecretConfigured: true}

	t.Run("baseline", func(t *testing.T) {
		for n := range 3 {
			if fromReleased {
				// A node on this build reports a different version, so a
				// match proves the node runs the released image.
				resp, err := helper.NewClient(t, node(n).URI()).Meta.MetaGet(meta.NewMetaGetParams(), nil)
				require.NoError(t, err)
				require.Equalf(t, releasedVersion, resp.Payload.Version, "version of weaviate-%d", n)
				continue
			}
			code, _ := readAuth(t, n)
			require.Equalf(t, http.StatusNotFound, code, "GET /debug/raft/auth on weaviate-%d without a secret", n)
		}
		round(t)
	})

	t.Run("rollout", func(t *testing.T) {
		for n := range 3 {
			replace(t, n, secretEnv)
			settle(t, n)
			round(t)
			if n == 2 {
				break
			}
			// A node without the secret holds the level at 0.
			for m := range 3 {
				switch {
				case m <= n:
					requireLevels(t, m, raftAuthStatus{MaxLevel: 2, SecretConfigured: true})
				case !fromReleased:
					code, _ := readAuth(t, m)
					require.Equalf(t, http.StatusNotFound, code, "GET /debug/raft/auth on weaviate-%d without a secret", m)
				}
			}
		}

		// The leader raises the level by one every 10 seconds at most.
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			for n := range 3 {
				requireLevels(ct, n, enforcing)
			}
		}, 90*time.Second, time.Second, "cluster did not reach raft auth level 2")
	})

	t.Run("enforced", func(t *testing.T) {
		for n := range 3 {
			requireEnforced(t, n)
		}
	})

	t.Run("rolling restart after rollout", func(t *testing.T) {
		for n := range 3 {
			replace(t, n, secretEnv)
			// The node loads the level from disk at start-up, so its first
			// read must already show level 2. Waiting here would hide a node
			// that started lower.
			requireLevels(t, n, enforcing)
			requireEnforced(t, n)
			settle(t, n)
			for m := range 3 {
				requireLevels(t, m, enforcing)
			}
			round(t)
		}
	})

	t.Run("cap at 0", func(t *testing.T) {
		caps := [3]uint32{2, 2, 2}
		for _, maxLevel := range []uint32{1, 0} {
			for n := range 3 {
				replace(t, n, map[string]string{"RAFT_AUTH_MAX_LEVEL": fmt.Sprint(maxLevel)})
				settle(t, n)
				caps[n] = maxLevel
				round(t)
				for m := range 3 {
					requireLevels(t, m, raftAuthStatus{
						AgreedLevel: 2, WorkingLevel: caps[m], MaxLevel: caps[m], SecretConfigured: true,
					})
				}
			}
		}
		for n := range 3 {
			require.NoErrorf(t, stockPreVote(t, n), "stock pre-vote to weaviate-%d", n)
			require.NoErrorf(t, insecureQuery(t, n), "insecure gRPC call to weaviate-%d", n)
		}
	})
}
