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

package authz

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/client/users"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

// Static principals baked into the shared container. Tests in the
// default-config bucket authenticate with these; they are never created or
// deleted at runtime, so resetAuthzState can return the cluster to boot state
// without re-provisioning them.
const (
	sharedRootUser   = "admin-user"
	sharedRootKey    = "admin-key"
	sharedRoot2User  = "existing-user"
	sharedRoot2Key   = "existing-key"
	sharedViewerUser = "viewer-user"
	sharedViewerKey  = "viewer-key"
	// sharedImportUser is a static env user reserved for the destructive
	// import-static-user test, which consumes (imports then deletes) it.
	sharedImportUser = "import-user"
	sharedImportKey  = "import-key"
)

// sharedPlainPrincipals start with no role; resetAuthzState strips any
// assignment they accrue during a test.
var sharedPlainPrincipals = map[string]string{
	"custom-user":      "custom-key",
	"custom-user2":     "custom-key2",
	"test-user":        "test-key",
	"limited-user":     "limited-key",
	"read-user":        "read-key",
	"write-user":       "write-key",
	"tenant-read-user": "tenant-read-key",
	"mcp-only-user":    "mcp-only-key",
	// the name contains a built-in role's name, which must not grant that role
	"custom-admin-user": "custom-admin-key",
}

var (
	// sharedAuthz is the single-node RBAC container of every default-config test,
	// with a filesystem backend for backup and S3 for export.
	sharedAuthz = docker.NewSharedCompose(func() *docker.Compose {
		return withSharedPrincipals(docker.New().
			WithMCP().
			WithWeaviateEnv("AUTOSCHEMA_ENABLED", "false").
			WithWeaviateEnv("RUNTIME_REINDEX_ENABLED", "true").
			WithWeaviateEnv("RUNTIME_OVERRIDES_ENABLED", "true").
			WithWeaviateEnv("RUNTIME_OVERRIDES_PATH", runtimeOverridePath).
			WithWeaviateEnv("RUNTIME_OVERRIDES_LOAD_INTERVAL", "1s").
			WithWeaviateFiles(testcontainers.ContainerFile{
				Reader:            strings.NewReader(""),
				ContainerFilePath: runtimeOverridePath,
				FileMode:          0o644,
			}).
			WithWeaviateWithGRPC().
			WithBackendFilesystem().
			WithBackendS3(s3Bucket, s3BackupJourneyRegion).
			WithWeaviateEnv("EXPORT_ENABLED", "true").
			WithWeaviateEnv("EXPORT_DEFAULT_BUCKET", s3Bucket).
			WithWeaviateLicense()).
			WithUserApiKey(sharedViewerUser, sharedViewerKey).
			WithUserApiKey(sharedImportUser, sharedImportKey).
			WithRbacViewers(sharedViewerUser)
	})

	// sharedAutoschema serves the tests that need auto-schema or a vectorizer.
	sharedAutoschema = docker.NewSharedCompose(func() *docker.Compose {
		return withSharedPrincipals(docker.New().
			WithWeaviate().
			WithAutoschema().
			WithText2VecModel2Vec().
			WithWeaviateEnv("API_BASED_MODULES_DISABLED", "true"))
	})

	// sharedCluster is the 3-node RBAC cluster of every multi-node test, with S3
	// for backup and REPLICA_MOVEMENT_ENABLED for replication.
	sharedCluster = docker.NewSharedCompose(func() *docker.Compose {
		return withSharedPrincipals(docker.New().
			WithWeaviateEnv("AUTOSCHEMA_ENABLED", "false").
			WithWeaviateEnv("REPLICA_MOVEMENT_ENABLED", "true").
			WithWeaviateCluster(3).
			WithBackendS3(s3Bucket, s3BackupJourneyRegion).
			WithWeaviateLicense())
	})
)

func TestMain(m *testing.M) {
	os.Exit(docker.RunWithShared(m, sharedAuthz, sharedAutoschema, sharedCluster))
}

// withSharedPrincipals enables RBAC with the principals resetAuthzState expects.
func withSharedPrincipals(builder *docker.Compose) *docker.Compose {
	builder = builder.WithRBAC().WithApiKey().WithDbUsers().
		WithUserApiKey(sharedRootUser, sharedRootKey).
		WithUserApiKey(sharedRoot2User, sharedRoot2Key).
		WithRbacRoots(sharedRootUser, sharedRoot2User)
	for u, k := range sharedPlainPrincipals {
		builder = builder.WithUserApiKey(u, k)
	}
	return builder
}

// composeUpShared points the test client at the shared default-config
// container. Its principals are baked in at boot, so callers don't provision
// any. The teardown resets state instead of terminating, so the container
// survives for the next test.
func composeUpShared(t *testing.T) (*docker.DockerCompose, func()) {
	compose := sharedAuthz.Get(t)
	helper.SetupClient(compose.GetWeaviate().URI())
	helper.SetupGRPCClient(t, compose.GetWeaviate().GrpcURI())
	resetAuthzState(t) // clean any residue a prior test's teardown missed
	return compose, func() { resetAuthzState(t) }
}

// composeUpSharedAutoschema is composeUpShared for the container with
// auto-schema and a vectorizer.
func composeUpSharedAutoschema(t *testing.T) func() {
	helper.SetupClient(sharedAutoschema.Get(t).GetWeaviate().URI())
	resetAuthzState(t)
	return func() { resetAuthzState(t) }
}

// composeUpSharedCluster points the test client at node 1 of the shared cluster
// and returns a reset-based teardown so the cluster survives for the next test.
func composeUpSharedCluster(t *testing.T) (*docker.DockerCompose, func()) {
	compose := sharedCluster.Get(t)
	resetClusterState(t, compose)
	return compose, func() { resetClusterState(t, compose) }
}

// resetClusterState restarts any node the test left stopped, re-points the
// client at node 1, and clears RBAC/schema residue.
func resetClusterState(t *testing.T, compose *docker.DockerCompose) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	for n := range 3 {
		require.NoError(t, compose.EnsureRunning(ctx, n))
	}
	cancel()
	waitForSameUsersOnEveryNode(t, compose)
	helper.SetupClient(compose.GetWeaviate().URI())
	resetAuthzState(t)
}

// waitForSameUsersOnEveryNode waits until every node lists the same users. A node
// lists users from its own state, so without the wait resetAuthzState can miss a
// user node 1 has not applied yet and leak it into the next test.
func waitForSameUsersOnEveryNode(t *testing.T, compose *docker.DockerCompose) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var node1Users []string
		for n := 1; n <= 3; n++ {
			helper.SetupClient(compose.GetWeaviateNode(n).URI())
			resp, err := helper.Client(t).Users.ListAllUsers(users.NewListAllUsersParams(), helper.CreateAuth(sharedRootKey))
			if !assert.NoError(c, err, "node %d", n) {
				return
			}
			var listed []string
			for _, u := range resp.Payload {
				listed = append(listed, *u.UserID)
			}
			if n == 1 {
				node1Users = listed
				continue
			}
			assert.ElementsMatch(c, node1Users, listed, "node %d lists other users than node 1", n)
		}
	}, 30*time.Second, 100*time.Millisecond)
}

// waitForUserOnEveryNode waits, node by node, until check passes on the node's
// list entry for userID, which is nil when the node does not list it. A node
// lists users from its own state, so the entry shows what that node applied.
func waitForUserOnEveryNode(t *testing.T, compose *docker.DockerCompose, userID string, check func(c *assert.CollectT, node int, found *models.DBUserInfo)) {
	t.Helper()
	for n := 1; n <= 3; n++ {
		helper.SetupClient(compose.GetWeaviateNode(n).URI())
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			resp, err := helper.Client(t).Users.ListAllUsers(users.NewListAllUsersParams(), helper.CreateAuth(sharedRootKey))
			if !assert.NoError(c, err, "node %d", n) {
				return
			}
			var found *models.DBUserInfo
			if i := slices.IndexFunc(resp.Payload, func(u *models.DBUserInfo) bool { return *u.UserID == userID }); i != -1 {
				found = resp.Payload[i]
			}
			check(c, n, found)
		}, 30*time.Second, 100*time.Millisecond)
	}
	helper.SetupClient(compose.GetWeaviate().URI())
}

// countDynamicUsers returns how many of the listed users were created at
// runtime (db_user); static env users baked at boot are excluded.
func countDynamicUsers(users []*models.DBUserInfo) int {
	n := 0
	for _, u := range users {
		if u.DbUserType != nil && *u.DbUserType == models.DBUserInfoDbUserTypeDbUser {
			n++
		}
	}
	return n
}

// resetAuthzState returns the shared container to boot state: drops every
// user-created role and class and strips role assignments accrued by the
// permissionless principals. Built-in roles and the static principals' boot
// assignments are preserved.
func resetAuthzState(t *testing.T) {
	t.Helper()
	builtin := make(map[string]struct{}, len(authorization.BuiltInRoles))
	for _, r := range authorization.BuiltInRoles {
		builtin[r] = struct{}{}
	}

	// Dropping a custom role also removes its assignments.
	for _, role := range helper.GetRoles(t, sharedRootKey) {
		if role.Name == nil {
			continue
		}
		if _, ok := builtin[*role.Name]; ok {
			continue
		}
		helper.DeleteRole(t, sharedRootKey, *role.Name)
	}

	// Strip any built-in role a test pinned onto a permissionless principal.
	for user := range sharedPlainPrincipals {
		for _, role := range helper.GetRolesForUser(t, user, sharedRootKey, false) {
			if role.Name != nil {
				helper.RevokeRoleFromUser(t, sharedRootKey, *role.Name, user)
			}
		}
	}

	// Drop dynamically-created DB users; static env users survive to boot state.
	for _, u := range helper.ListAllUsers(t, sharedRootKey) {
		if u.UserID == nil || u.DbUserType == nil {
			continue
		}
		if *u.DbUserType == models.DBUserInfoDbUserTypeDbUser {
			helper.DeleteUser(t, *u.UserID, sharedRootKey)
		}
	}

	// Aliases reference classes, so drop them before the classes they point at.
	if aliases := helper.GetAliasesWithAuthz(t, nil, helper.CreateAuth(sharedRootKey)); aliases != nil {
		for _, a := range aliases.Aliases {
			helper.DeleteAliasWithAuthz(t, a.Alias, helper.CreateAuth(sharedRootKey))
		}
	}

	resp, err := helper.Client(t).Schema.SchemaDump(schema.NewSchemaDumpParams(), helper.CreateAuth(sharedRootKey))
	require.NoError(t, err)
	for _, c := range resp.Payload.Classes {
		helper.DeleteClassAuth(t, c.Class, sharedRootKey)
	}
}
