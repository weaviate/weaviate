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

package helper

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/namespaces"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

// CreateNamespace creates the namespace and blocks until a follow-up GET
// succeeds. On multi-node clusters RAFT replication can lag a few hundred
// milliseconds behind the CreateNamespace response; callers should be able
// to use the namespace immediately on return.
func CreateNamespace(t *testing.T, name, key string) *models.Namespace {
	t.Helper()
	return CreateNamespaceWithHomeNode(t, name, "", key)
}

// CreateNamespaceWithHomeNode creates a namespace pinned to homeNode. When
// homeNode is empty, the cluster picks the home nodes automatically.
func CreateNamespaceWithHomeNode(t *testing.T, name, homeNode, key string) *models.Namespace {
	t.Helper()
	var homeNodes []string
	if homeNode != "" {
		homeNodes = []string{homeNode}
	}
	return CreateNamespaceWithHomeNodes(t, name, homeNodes, key)
}

// CreateNamespaceWithHomeNodes creates a namespace with homeNodes as its
// home_nodes. When homeNodes is empty, the cluster picks them automatically.
func CreateNamespaceWithHomeNodes(t *testing.T, name string, homeNodes []string, key string) *models.Namespace {
	t.Helper()
	params := namespaces.NewCreateNamespaceParams().WithNamespaceID(name)
	if len(homeNodes) > 0 {
		params = params.WithBody(&models.NamespaceCreateRequest{HomeNodes: homeNodes})
	}
	resp, err := Client(t).Namespaces.CreateNamespace(params, CreateAuth(key))
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.NotNil(t, resp.Payload)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := Client(t).Namespaces.GetNamespace(
			namespaces.NewGetNamespaceParams().WithNamespaceID(name),
			CreateAuth(key),
		)
		assert.NoError(c, err)
	}, 10*time.Second, 50*time.Millisecond, "namespace %q not visible after create", name)

	return resp.Payload
}

// UpdateNamespace replaces the namespace's home_nodes with the supplied list.
// Returns the server's view of the namespace after the update.
func UpdateNamespace(t *testing.T, name string, homeNodes []string, key string) *models.Namespace {
	t.Helper()
	resp, err := Client(t).Namespaces.UpdateNamespace(
		namespaces.NewUpdateNamespaceParams().
			WithNamespaceID(name).
			WithBody(&models.NamespaceUpdateRequest{HomeNodes: homeNodes}),
		CreateAuth(key),
	)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.NotNil(t, resp.Payload)
	return resp.Payload
}

// SuspendNamespace suspends the namespace and blocks until a follow-up GET
// reports it, so callers can act on the new state immediately on return.
func SuspendNamespace(t *testing.T, name, key string) {
	t.Helper()
	_, err := Client(t).Namespaces.SuspendNamespace(
		namespaces.NewSuspendNamespaceParams().WithNamespaceID(name),
		CreateAuth(key),
	)
	require.NoError(t, err)
	waitForNamespaceState(t, name, key, string(models.NamespaceStateSuspended))
}

// ResumeNamespace returns the namespace to active and blocks until a
// follow-up GET reports it.
func ResumeNamespace(t *testing.T, name, key string) {
	t.Helper()
	_, err := Client(t).Namespaces.ResumeNamespace(
		namespaces.NewResumeNamespaceParams().WithNamespaceID(name),
		CreateAuth(key),
	)
	require.NoError(t, err)
	waitForNamespaceState(t, name, key, string(models.NamespaceStateActive))
}

// waitForNamespaceState polls until the namespace reports want. The flip
// endpoints return no body, and on multi-node clusters RAFT replication can
// lag the 202 by a few hundred milliseconds.
func waitForNamespaceState(t *testing.T, name, key, want string) {
	t.Helper()
	require.Eventually(t, func() bool {
		resp, err := Client(t).Namespaces.GetNamespace(
			namespaces.NewGetNamespaceParams().WithNamespaceID(name),
			CreateAuth(key),
		)
		return err == nil && resp != nil && resp.Payload != nil && resp.Payload.State == want
	}, 10*time.Second, 50*time.Millisecond, "namespace %q not %s after flip", name, want)
}

func GetNamespace(t *testing.T, name, key string) *models.Namespace {
	t.Helper()
	resp, err := Client(t).Namespaces.GetNamespace(
		namespaces.NewGetNamespaceParams().WithNamespaceID(name),
		CreateAuth(key),
	)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.NotNil(t, resp.Payload)
	return resp.Payload
}

func ListNamespaces(t *testing.T, key string) []*models.Namespace {
	t.Helper()
	resp, err := Client(t).Namespaces.ListNamespaces(namespaces.NewListNamespacesParams(), CreateAuth(key))
	require.NoError(t, err)
	require.NotNil(t, resp)
	return resp.Payload
}

// DeleteNamespaceOption configures DeleteNamespace.
type DeleteNamespaceOption func(*deleteNamespaceOptions)

type deleteNamespaceOptions struct {
	skipWait bool
}

// WithoutWaitForCleanup makes DeleteNamespace return on the 202 instead of
// polling Get until 404. Use it when the test observes the deleting state
// itself, or when nothing after the delete needs the namespace to be gone.
func WithoutWaitForCleanup() DeleteNamespaceOption {
	return func(o *deleteNamespaceOptions) { o.skipWait = true }
}

// WithWaitForCleanup makes DeleteNamespace poll Get until 404, as it does by
// default. Use it to override an earlier WithoutWaitForCleanup.
func WithWaitForCleanup() DeleteNamespaceOption {
	return func(o *deleteNamespaceOptions) { o.skipWait = false }
}

// DeleteNamespace marks a namespace for deletion. The delete returns
// HTTP 202; by default the helper then polls Get until 404 so callers
// can treat removal as complete. Pass WithoutWaitForCleanup to skip the
// polling.
func DeleteNamespace(t *testing.T, name, key string, opts ...DeleteNamespaceOption) {
	t.Helper()
	o := deleteNamespaceOptions{}
	for _, opt := range opts {
		opt(&o)
	}
	_, err := Client(t).Namespaces.DeleteNamespace(
		namespaces.NewDeleteNamespaceParams().WithNamespaceID(name),
		CreateAuth(key),
	)
	require.NoError(t, err)
	if !o.skipWait {
		WaitForNamespaceGone(t, name, key, 30*time.Second)
	}
}

// WaitForNamespaceGone polls Get on the named namespace until it returns
// 404 or the timeout elapses.
func WaitForNamespaceGone(t *testing.T, name, key string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		_, err := Client(t).Namespaces.GetNamespace(
			namespaces.NewGetNamespaceParams().WithNamespaceID(name),
			CreateAuth(key),
		)
		var notFound *namespaces.GetNamespaceNotFound
		if errors.As(err, &notFound) {
			return
		}
		if time.Now().After(deadline) {
			require.FailNowf(t, "namespace %q still present after %s", name, timeout)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// NamespacesPermission is a builder for namespace-scoped permissions. Mirrors
// the other builders in rbac.go (e.g. NewAliasesPermission).
type NamespacesPermission models.Permission

func NewNamespacesPermission() *NamespacesPermission {
	return &NamespacesPermission{}
}

func (p *NamespacesPermission) WithAction(action string) *NamespacesPermission {
	p.Action = authorization.String(action)
	return p
}

func (p *NamespacesPermission) WithNamespace(namespace string) *NamespacesPermission {
	if p.Namespaces == nil {
		p.Namespaces = &models.PermissionNamespaces{}
	}
	p.Namespaces.Namespace = authorization.String(namespace)
	return p
}

func (p *NamespacesPermission) Permission() *models.Permission {
	perm := models.Permission(*p)
	return &perm
}
