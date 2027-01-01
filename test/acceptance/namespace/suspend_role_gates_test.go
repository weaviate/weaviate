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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/authz"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

// A global operator's role assignment into a suspended namespace answers 422, so
// their automation stops instead of retrying a 500.
func TestNamespaces_SuspendRefusesRoleAssignment(t *testing.T) {
	t.Parallel()
	ns1, _, _, _ := twoNamespaces(t)
	role := uniqueRole()
	helper.CreateRole(t, adminKey, &models.Role{Name: &role, Permissions: []*models.Permission{
		helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection("Movies").Permission(),
	}})
	t.Cleanup(func() { helper.DeleteRole(t, adminKey, role) })

	helper.SuspendNamespace(t, ns1, adminKey)
	t.Cleanup(func() { helper.ResumeNamespace(t, ns1, adminKey) })

	_, err := helper.Client(t).Authz.AssignRoleToUser(
		authz.NewAssignRoleToUserParams().WithID(ns1+":u1").WithBody(authz.AssignRoleToUserBody{
			Roles: []string{role}, UserType: models.UserTypeInputDb,
		}), helper.CreateAuth(adminKey))
	var refused *authz.AssignRoleToUserUnprocessableEntity
	require.ErrorAs(t, err, &refused, "got %T: %v", err, err)
	require.NotEmpty(t, refused.Payload.Error)
	assert.Contains(t, refused.Payload.Error[0].Message, "namespace is suspended")
}
