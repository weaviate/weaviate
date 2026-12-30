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

package namespace

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/namespaces"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

// nsCounter backs uniqueNS. Tests must not hardcode namespace names: a shared
// literal would collide once tests run in parallel against the shared cluster.
var nsCounter atomic.Int64

// uniqueNS returns a process-unique namespace name ("ns1", "ns2", ...) that
// satisfies the name contract (lowercase alphanumeric, 3-36 chars). Each test
// allocates its own so namespaced state (classes, users, objects) stays
// isolated across concurrent tests.
func uniqueNS() string {
	return fmt.Sprintf("ns%d", nsCounter.Add(1))
}

// homeNodeCounter backs createNamespace.
var homeNodeCounter atomic.Int64

// createNamespace gives the namespace one home node, as production namespaces
// have, taking the cluster's nodes in turn. Left to the cluster it would get
// all three, and each of its single-tenant classes three shards.
func createNamespace(t *testing.T, name string) {
	t.Helper()
	nodes := []string{docker.Weaviate0, docker.Weaviate1, docker.Weaviate2}
	homeNode := nodes[homeNodeCounter.Add(1)%int64(len(nodes))]
	helper.CreateNamespaceWithHomeNode(t, name, homeNode, adminKey)
}

// newNamespace creates a uniquely named namespace and deletes it when the test
// ends, without waiting until it is gone. A serial test passes
// helper.WithWaitForCleanup(), so that the delete does not run into the next test.
func newNamespace(t *testing.T, opts ...helper.DeleteNamespaceOption) string {
	t.Helper()
	ns := uniqueNS()
	createNamespace(t, ns)
	opts = append([]helper.DeleteNamespaceOption{helper.WithoutWaitForCleanup()}, opts...)
	t.Cleanup(func() { helper.DeleteNamespace(t, ns, adminKey, opts...) })
	return ns
}

// waitForNoNamespaces returns an error if the cluster still has a namespace after
// timeout. One left active was never deleted by its test, and one left deleting
// is a delete the server did not finish.
func waitForNoNamespaces(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		resp, err := helper.Client(nil).Namespaces.ListNamespaces(
			namespaces.NewListNamespacesParams(), helper.CreateAuth(adminKey))
		if err == nil && len(resp.Payload) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return fmt.Errorf("list namespaces: %w", err)
			}
			left := make([]string, len(resp.Payload))
			for i, ns := range resp.Payload {
				left[i] = fmt.Sprintf("%s (%s)", ns.Name, ns.State)
			}
			return fmt.Errorf("still present after %s: %s", timeout, strings.Join(left, ", "))
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// roleCounter backs uniqueRole.
var roleCounter atomic.Int64

// uniqueRole returns a process-unique global role short name. Operator-created
// global roles share a cluster-wide short-name reservation, so a hardcoded name
// would collide once tests run in parallel against the shared cluster.
func uniqueRole() string {
	return fmt.Sprintf("role%d", roleCounter.Add(1))
}

// retryOnAliasLag retries op until it returns no error. Used after
// CreateAliasAuth on the multi-node cluster: the create returns when the
// leader has applied, but the follower the test client talks to may still
// be replicating the alias entry, so the immediate next operation (which
// resolves the alias via local schema state) can transiently fail with
// "class not found" / 404 / 422. Pattern mirrors helper.CreateNamespace's
// EventuallyWithT poll, just on the operation rather than the entity.
func retryOnAliasLag(t *testing.T, op func() error) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.NoError(c, op())
	}, 10*time.Second, 50*time.Millisecond, "operation kept failing while waiting for alias to be visible locally")
}

// adminUser is the env-var root. Namespaced DB users are created at runtime via
// createNamespacedUser and granted the built-in admin role by this root.
const adminUser, adminKey = "admin-user", "admin-key"

// suspendedMessage is the NAMESPACE_SUSPENDED_MESSAGE every node of the shared
// cluster runs with.
const suspendedMessage = "paused by the operator, contact support"

// Two extra static API-key users for TestGlobalCallerColonUserIDAuthz. Static
// keys are global operators (ns==""), the journey the matcher fix targets. The
// test grants gCaller a narrow role at runtime; gTarget just needs to exist.
const (
	gCaller, gCallerKey = "gcaller", "gcaller-key"
	gTarget, gTargetKey = "gtarget", "gtarget-key"
)

// gAdmin is a global static-key operator that is NOT a root (only adminUser is,
// via WithRbacRoots). TestNamespaceGlobalAdminDeniedGroupOps grants it the
// built-in admin role at runtime to prove the narrowed admin cannot manage
// groups; a dedicated identity keeps that grant from leaking into other tests.
const gAdmin, gAdminKey = "gadmin", "gadmin-key"

var sharedCompose *docker.DockerCompose

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	// offload-s3 needs AWS creds in the process env before Start so each
	// node can authenticate against the MinIO sidecar.
	os.Setenv("AWS_ACCESS_KEY_ID", "aws_access_key")
	os.Setenv("AWS_SECRET_KEY", "aws_secret_key")

	compose, err := docker.New().
		WithWeaviateEnv("RUNTIME_REINDEX_ENABLED", "true").
		WithApiKey().
		WithRBAC().
		WithUserApiKey(adminUser, adminKey).
		WithUserApiKey(gCaller, gCallerKey).
		WithUserApiKey(gTarget, gTargetKey).
		WithUserApiKey(gAdmin, gAdminKey).
		WithRbacRoots(adminUser).
		WithDbUsers().
		WithNamespaces().
		WithRef2VecCentroid().
		WithWeaviateEnv("NAMESPACE_SUSPENDED_MESSAGE", suspendedMessage).
		WithMCP().
		WithOffloadS3("offloading", "us-west-1").
		// Bounds the upload TestNamespaces_SuspendDuringOffloadAbort fails on
		// purpose. The 120s default would hold the apply loop for two minutes;
		// 20s stays well clear of a healthy one-object upload.
		WithWeaviateEnv("OFFLOAD_TIMEOUT", "20").
		// With this, the sweep releases a suspended namespace's shards within about
		// a second of the suspend, so the suspend tests can wait for the release.
		WithWeaviateEnv("SUSPEND_RECONCILE_INTERVAL", "1s").
		// A node that boots missing a shard's directory recovers the shard from a
		// peer, so TestNamespaces_SuspendKeepsSelfRecovery can suspend the shard's
		// namespace while that recovery runs.
		WithWeaviateEnv("SELF_RECOVERY_ENABLED", "true").
		// backup-s3 + export share the MinIO sidecar; the "backups" bucket backs
		// both. REPLICA_MOVEMENT_ENABLED ensures the Replicate handler reaches the
		// auth check (it 501s before authz when movement is off), so the RBAC deny
		// in rbac_surfaces_test.go is observable.
		WithBackendS3("backups", "us-west-1").
		WithWeaviateEnv("EXPORT_ENABLED", "true").
		WithWeaviateEnv("EXPORT_DEFAULT_BUCKET", "backups").
		WithWeaviateEnv("REPLICA_MOVEMENT_ENABLED", "true").
		WithWeaviateClusterWithGRPC().
		Start(ctx)
	if err != nil {
		panic(errors.Wrap(err, "failed to start shared compose"))
	}
	sharedCompose = compose

	helper.SetupClient(compose.GetWeaviate().URI())

	code := m.Run()

	if err := waitForNoNamespaces(30 * time.Second); err != nil {
		fmt.Fprintf(os.Stderr, "namespaces left behind by the tests: %v\n", err)
		code = 1
	}

	if err := sharedCompose.Terminate(ctx); err != nil {
		panic(errors.Wrap(err, "failed to terminate shared compose"))
	}
	os.Exit(code)
}
