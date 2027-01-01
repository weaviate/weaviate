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

package namespace

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/namespaces"
	"github.com/weaviate/weaviate/client/users"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/helper"
)

func TestNamespaces_CRUD_HappyPath(t *testing.T) {
	t.Parallel()
	name := uniqueNS()

	createNamespace(t, name)

	t.Run("list contains created namespace", func(t *testing.T) {
		got := helper.ListNamespaces(t, adminKey)
		names := namespaceNames(got)
		assert.Contains(t, names, name)
	})

	t.Run("get returns the namespace", func(t *testing.T) {
		ns := helper.GetNamespace(t, name, adminKey)
		assert.Equal(t, name, ns.Name)
	})

	helper.DeleteNamespace(t, name, adminKey)

	t.Run("get after delete returns 404", func(t *testing.T) {
		_, err := helper.Client(t).Namespaces.GetNamespace(
			namespaces.NewGetNamespaceParams().WithNamespaceID(name),
			helper.CreateAuth(adminKey),
		)
		require.Error(t, err)
		var notFound *namespaces.GetNamespaceNotFound
		require.True(t, errors.As(err, &notFound), "expected GetNamespaceNotFound, got %T: %v", err, err)
	})

	t.Run("delete after delete returns 404", func(t *testing.T) {
		_, err := helper.Client(t).Namespaces.DeleteNamespace(
			namespaces.NewDeleteNamespaceParams().WithNamespaceID(name),
			helper.CreateAuth(adminKey),
		)
		require.Error(t, err)
		var notFound *namespaces.DeleteNamespaceNotFound
		require.True(t, errors.As(err, &notFound), "expected DeleteNamespaceNotFound, got %T: %v", err, err)
	})
}

func TestNamespaces_CreateDuplicate_Conflict(t *testing.T) {
	t.Parallel()
	name := uniqueNS()

	createNamespace(t, name)
	t.Cleanup(func() { helper.DeleteNamespace(t, name, adminKey) })

	_, err := helper.Client(t).Namespaces.CreateNamespace(
		namespaces.NewCreateNamespaceParams().WithNamespaceID(name),
		helper.CreateAuth(adminKey),
	)
	require.Error(t, err)
	var conflict *namespaces.CreateNamespaceConflict
	require.True(t, errors.As(err, &conflict), "expected CreateNamespaceConflict, got %T: %v", err, err)
}

func TestNamespaces_CreateInvalid_UnprocessableEntity(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		candidate string
	}{
		{"reserved admin", "admin"},
		{"reserved system", "system"},
		{"reserved weaviate", "weaviate"},
		{"uppercase letter", "Foo"},
		{"leading hyphen", "-foo"},
		{"trailing hyphen", "foo-"},
		{"underscore", "foo_bar"},
		{"too short", "fo"},
		{"too long 37 chars", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, // 37
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := helper.Client(t).Namespaces.CreateNamespace(
				namespaces.NewCreateNamespaceParams().WithNamespaceID(tt.candidate),
				helper.CreateAuth(adminKey),
			)
			require.Error(t, err)
			var unproc *namespaces.CreateNamespaceUnprocessableEntity
			require.True(t, errors.As(err, &unproc), "expected CreateNamespaceUnprocessableEntity for %q, got %T: %v", tt.candidate, err, err)
		})
	}
}

// TestNamespaces_UpdateHomeNode updates a namespace's home_node and asserts
// (a) Get returns the new value, (b) the existing collection's shard stays
// on the original node, and (c) a subsequently created collection lands on
// the new home_node.
func TestNamespaces_UpdateHomeNode(t *testing.T) {
	t.Parallel()
	ns := uniqueNS()
	const (
		nodeA = "weaviate-0"
		nodeB = "weaviate-2"
	)

	created := helper.CreateNamespaceWithHomeNode(t, ns, nodeA, adminKey)
	t.Cleanup(func() { helper.DeleteNamespace(t, ns, adminKey) })
	require.Equal(t, []string{nodeA}, created.HomeNodes)

	userKey := createNamespacedUser(t, "u1", ns, adminKey)
	t.Cleanup(func() { helper.DeleteUser(t, ns+":u1", adminKey) })

	helper.CreateClassAuth(t, &models.Class{Class: "ClassA"}, userKey)
	t.Cleanup(func() { helper.DeleteClassAuth(t, ns+":ClassA", adminKey) })

	updated := helper.UpdateNamespace(t, ns, []string{nodeB}, adminKey)
	assert.Equal(t, []string{nodeB}, updated.HomeNodes)
	assert.Equal(t, []string{nodeB}, helper.GetNamespace(t, ns, adminKey).HomeNodes)

	t.Run("new shard lands on updated home_node", func(t *testing.T) {
		// The node that receives the create places the shard from its own copy of the
		// namespace. Until that copy has the update, the leader refuses the create. Each
		// attempt has a new name, because one that returns an error can still be stored.
		var className string
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			className = fmt.Sprintf("ClassB_%d", time.Now().UnixNano())
			_, err := helper.CreateClassAuthWithReturn(t, &models.Class{Class: className}, userKey)
			assert.NoError(c, err)
		}, 30*time.Second, 500*time.Millisecond, "no class was accepted after the home_node update to %s", nodeB)
		t.Cleanup(func() { helper.DeleteClassAuth(t, ns+":"+className, adminKey) })

		requireOneShardOnlyOn(t, ns+":"+className, nodeB)
	})

	t.Run("existing shard stays on original home_node", func(t *testing.T) {
		// This runs after the subtest above, because a node that has the new class has
		// already applied the home_nodes update. Checked earlier, a node that lags would
		// still list ClassA's shard even if the update moved it.
		requireOneShardOnlyOn(t, ns+":ClassA", nodeA)
	})
}

// TestNamespaces_CreateUserInMissingNamespace pins that CreateUser rejects
// with 422 when the target namespace does not exist, and that the message
// does not name the namespace.
func TestNamespaces_CreateUserInMissingNamespace(t *testing.T) {
	t.Parallel()
	ghost := uniqueNS()

	_, err := helper.Client(t).Namespaces.GetNamespace(
		namespaces.NewGetNamespaceParams().WithNamespaceID(ghost),
		helper.CreateAuth(adminKey),
	)
	require.Error(t, err)
	var nf *namespaces.GetNamespaceNotFound
	require.True(t, errors.As(err, &nf), "expected GetNamespaceNotFound for %q, got %T: %v", ghost, err, err)

	_, err = helper.Client(t).Users.CreateUser(
		users.NewCreateUserParams().WithUserID(ghost+":orphan").WithBody(users.CreateUserBody{}),
		helper.CreateAuth(adminKey),
	)
	require.Error(t, err)
	var unproc *users.CreateUserUnprocessableEntity
	require.True(t, errors.As(err, &unproc), "expected CreateUserUnprocessableEntity, got %T: %v", err, err)
	require.NotNil(t, unproc.Payload)
	require.NotEmpty(t, unproc.Payload.Error)
	assert.NotContains(t, unproc.Payload.Error[0].Message, ghost)
	assert.NotContains(t, unproc.Payload.Error[0].Message, "namespace")
}

// TestNamespaces_UpdateHomeNode_Invalid rejects an unknown home_nodes entry with 422.
func TestNamespaces_UpdateHomeNode_Invalid(t *testing.T) {
	t.Parallel()
	name := uniqueNS()

	createNamespace(t, name)
	t.Cleanup(func() { helper.DeleteNamespace(t, name, adminKey) })

	_, err := helper.Client(t).Namespaces.UpdateNamespace(
		namespaces.NewUpdateNamespaceParams().
			WithNamespaceID(name).
			WithBody(&models.NamespaceUpdateRequest{HomeNodes: []string{"not-a-real-node"}}),
		helper.CreateAuth(adminKey),
	)
	require.Error(t, err)
	var unproc *namespaces.UpdateNamespaceUnprocessableEntity
	require.True(t, errors.As(err, &unproc), "expected UpdateNamespaceUnprocessableEntity, got %T: %v", err, err)
}

// namespaceNames extracts the Name field from a slice of *Namespace models,
// used to make assertions on list responses more concise.
func namespaceNames(list []*models.Namespace) []string {
	out := make([]string, len(list))
	for i, ns := range list {
		out[i] = ns.Name
	}
	return out
}
