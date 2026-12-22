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

package conv

import (
	"fmt"
	"testing"

	casbinutil "github.com/casbin/casbin/v2/util"
	"github.com/weaviate/weaviate/usecases/auth/authentication"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

type innerTest struct {
	permissionAction string
	testDescription  string
	policyVerb       string
}

var (
	foo = authorization.String("Foo")
	bar = authorization.String("bar")
	baz = authorization.String("baz")

	createDesc = "create"
	readDesc   = "read"
	updateDesc = "update"
	deleteDesc = "delete"
	manageDesc = "manage"

	createVerb          = authorization.CREATE
	readVerb            = authorization.READ
	updateVerb          = authorization.UPDATE
	deleteVerb          = authorization.DELETE
	assignAndRevokeVerb = authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE
	manageVerb          = CRUD

	rolesTestsR = []innerTest{
		{permissionAction: authorization.ReadRoles, testDescription: readDesc, policyVerb: authorization.VerbWithScope(readVerb, authorization.ROLE_SCOPE_MATCH)},
	}
	rolesTestsCUD = []innerTest{
		{permissionAction: authorization.CreateRoles, testDescription: createVerb, policyVerb: authorization.VerbWithScope(createVerb, authorization.ROLE_SCOPE_ALL)},
		{permissionAction: authorization.UpdateRoles, testDescription: updateDesc, policyVerb: authorization.VerbWithScope(updateVerb, authorization.ROLE_SCOPE_ALL)},
		{permissionAction: authorization.DeleteRoles, testDescription: deleteDesc, policyVerb: authorization.VerbWithScope(deleteVerb, authorization.ROLE_SCOPE_ALL)},
	}
	clusterTests = []innerTest{
		{permissionAction: authorization.ReadCluster, testDescription: readDesc, policyVerb: readVerb},
	}
	nodesTests = []innerTest{
		{permissionAction: authorization.ReadNodes, testDescription: readDesc, policyVerb: readVerb},
	}
	backupsTests = []innerTest{
		{permissionAction: authorization.ManageBackups, testDescription: manageDesc, policyVerb: manageVerb},
		{permissionAction: authorization.ReadBackups, testDescription: readDesc, policyVerb: readVerb},
	}
	collectionsTests = []innerTest{
		{permissionAction: authorization.CreateCollections, testDescription: createDesc, policyVerb: createVerb},
		{permissionAction: authorization.ReadCollections, testDescription: readDesc, policyVerb: readVerb},
		{permissionAction: authorization.UpdateCollections, testDescription: updateDesc, policyVerb: updateVerb},
		{permissionAction: authorization.DeleteCollections, testDescription: deleteDesc, policyVerb: deleteVerb},
	}
	objectsDataTests = []innerTest{
		{permissionAction: authorization.CreateData, testDescription: createDesc, policyVerb: createVerb},
		{permissionAction: authorization.ReadData, testDescription: readDesc, policyVerb: readVerb},
		{permissionAction: authorization.UpdateData, testDescription: updateDesc, policyVerb: updateVerb},
		{permissionAction: authorization.DeleteData, testDescription: deleteDesc, policyVerb: deleteVerb},
	}
	tenantsActionTests = []innerTest{
		{permissionAction: authorization.CreateTenants, testDescription: createDesc, policyVerb: createVerb},
		{permissionAction: authorization.ReadTenants, testDescription: readDesc, policyVerb: readVerb},
		{permissionAction: authorization.UpdateTenants, testDescription: updateDesc, policyVerb: updateVerb},
		{permissionAction: authorization.DeleteTenants, testDescription: deleteDesc, policyVerb: deleteVerb},
	}
	userTests = []innerTest{
		{permissionAction: authorization.AssignAndRevokeUsers, testDescription: manageDesc, policyVerb: assignAndRevokeVerb},
		{permissionAction: authorization.CreateUsers, testDescription: createDesc, policyVerb: createVerb},
		{permissionAction: authorization.ReadUsers, testDescription: readDesc, policyVerb: readVerb},
		{permissionAction: authorization.UpdateUsers, testDescription: updateDesc, policyVerb: updateVerb},
		{permissionAction: authorization.DeleteUsers, testDescription: deleteDesc, policyVerb: deleteVerb},
	}
	groupTests = []innerTest{
		{permissionAction: authorization.ReadGroups, testDescription: readDesc, policyVerb: readVerb},
		{permissionAction: authorization.AssignAndRevokeGroups, testDescription: manageDesc, policyVerb: assignAndRevokeVerb},
	}
)

func Test_policy(t *testing.T) {
	tests := []struct {
		name       string
		permission *models.Permission
		policy     *authorization.Policy
		tests      []innerTest
	}{
		{
			name: "all roles",
			permission: &models.Permission{
				Roles: &models.PermissionRoles{Role: authorization.All, Scope: authorization.String(models.PermissionRolesScopeMatch)},
			},
			policy: &authorization.Policy{
				Resource: CasbinRoles("*"),
				Domain:   authorization.RolesDomain,
				Verb:     authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_MATCH),
			},
			tests: rolesTestsR,
		},
		{
			name: "a role",
			permission: &models.Permission{
				Roles: &models.PermissionRoles{Role: authorization.String("admin"), Scope: authorization.String(models.PermissionRolesScopeMatch)},
			},
			policy: &authorization.Policy{
				Resource: CasbinRoles("admin"),
				Domain:   authorization.RolesDomain,
				Verb:     authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_MATCH),
			},
			tests: rolesTestsR,
		},
		{
			name: "a role with scope all",
			permission: &models.Permission{
				Roles: &models.PermissionRoles{Role: authorization.String("admin"), Scope: authorization.String(models.PermissionRolesScopeAll)},
			},
			policy: &authorization.Policy{
				Resource: CasbinRoles("admin"),
				Domain:   authorization.RolesDomain,
				Verb:     authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_ALL),
			},
			tests: rolesTestsCUD,
		},
		{
			name:       "cluster",
			permission: &models.Permission{},
			policy: &authorization.Policy{
				Resource: CasbinClusters(),
				Domain:   authorization.ClusterDomain,
			},
			tests: clusterTests,
		},
		{
			name: "minimal nodes",
			permission: &models.Permission{
				Nodes: &models.PermissionNodes{
					Verbosity: authorization.String("minimal"),
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinNodes("minimal", "doesntmatter"),
				Domain:   authorization.NodesDomain,
			},
			tests: nodesTests,
		},
		{
			name: "verbose nodes for all collections",
			permission: &models.Permission{
				Nodes: &models.PermissionNodes{
					Verbosity:  authorization.String("verbose"),
					Collection: authorization.All,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinNodes("verbose", "*"),
				Domain:   authorization.NodesDomain,
			},
			tests: nodesTests,
		},
		{
			name: "verbose nodes for one collections",
			permission: &models.Permission{
				Nodes: &models.PermissionNodes{
					Verbosity:  authorization.String("verbose"),
					Collection: foo,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinNodes("verbose", "Foo"),
				Domain:   authorization.NodesDomain,
			},
			tests: nodesTests,
		},
		{
			name: "all backends",
			permission: &models.Permission{
				Backups: &models.PermissionBackups{},
			},
			policy: &authorization.Policy{
				Resource: CasbinBackups("*"),
				Domain:   authorization.BackupsDomain,
			},
			tests: backupsTests,
		},
		{
			name: "a backend",
			permission: &models.Permission{
				Backups: &models.PermissionBackups{
					Collection: authorization.String("ABC"),
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinBackups("ABC"),
				Domain:   authorization.BackupsDomain,
			},
			tests: backupsTests,
		},
		{
			name: "all collections",
			permission: &models.Permission{
				Collections: &models.PermissionCollections{},
			},
			policy: &authorization.Policy{
				Resource: CasbinSchema("*", "#"),
				Domain:   authorization.SchemaDomain,
			},
			tests: collectionsTests,
		},
		{
			name: "a collection",
			permission: &models.Permission{
				Collections: &models.PermissionCollections{
					Collection: foo,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinSchema("Foo", "#"),
				Domain:   authorization.SchemaDomain,
			},
			tests: collectionsTests,
		},
		{
			name: "all tenants in all collections",
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{},
			},
			policy: &authorization.Policy{
				Resource: CasbinSchema("*", "*"),
				Domain:   authorization.SchemaDomain,
			},
			tests: tenantsActionTests,
		},
		{
			name: "all tenants in a collection",
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{
					Collection: foo,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinSchema("Foo", "*"),
				Domain:   authorization.SchemaDomain,
			},
			tests: tenantsActionTests,
		},
		{
			name: "a tenant in all collections",
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{
					Tenant: bar,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinSchema("*", "bar"),
				Domain:   authorization.SchemaDomain,
			},
			tests: tenantsActionTests,
		},
		{
			name: "a tenant in a collection",
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{
					Collection: foo,
					Tenant:     bar,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinSchema("Foo", "bar"),
				Domain:   authorization.SchemaDomain,
			},
			tests: tenantsActionTests,
		},
		{
			name: "all objects in all collections ST",
			permission: &models.Permission{
				Data: &models.PermissionData{},
			},
			policy: &authorization.Policy{
				Resource: CasbinData("*", "*"),
				Domain:   authorization.DataDomain,
			},
			tests: objectsDataTests,
		},
		{
			name: "all objects in a collection ST",
			permission: &models.Permission{
				Data: &models.PermissionData{
					Collection: foo,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinData("Foo", "*"),
				Domain:   authorization.DataDomain,
			},
			tests: objectsDataTests,
		},
		{
			name: "all objects in all tenants in a collection MT",
			permission: &models.Permission{
				Data: &models.PermissionData{
					Collection: foo,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinData("Foo", "*"),
				Domain:   authorization.DataDomain,
			},
			tests: objectsDataTests,
		},
		{
			name: "all objects in a tenant in all collections MT",
			permission: &models.Permission{
				Data: &models.PermissionData{
					Tenant: bar,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinData("*", "bar"),
				Domain:   authorization.DataDomain,
			},
			tests: objectsDataTests,
		},
		{
			name: "all objects in a tenant in a collection MT",
			permission: &models.Permission{
				Data: &models.PermissionData{
					Collection: foo,
					Tenant:     bar,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinData("Foo", "bar"),
				Domain:   authorization.DataDomain,
			},
			tests: objectsDataTests,
		},
		{
			name: "a tenant",
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{
					Collection: foo,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinSchema("Foo", ""),
				Domain:   authorization.SchemaDomain,
			},
			tests: tenantsActionTests,
		},
		{
			name: "all tenants in all collections",
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{},
			},
			policy: &authorization.Policy{
				Resource: CasbinSchema("*", "*"),
				Domain:   authorization.SchemaDomain,
			},
			tests: tenantsActionTests,
		},
		{
			name: "all tenants in a collection",
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{
					Collection: foo,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinSchema("Foo", "*"),
				Domain:   authorization.SchemaDomain,
			},
			tests: tenantsActionTests,
		},
		{
			name: "a tenant in all collections",
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{
					Tenant: bar,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinSchema("*", "bar"),
				Domain:   authorization.SchemaDomain,
			},
			tests: tenantsActionTests,
		},
		{
			name: "a tenant in a collection",
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{
					Collection: foo,
					Tenant:     bar,
				},
			},
			policy: &authorization.Policy{
				Resource: CasbinSchema("Foo", "bar"),
				Domain:   authorization.SchemaDomain,
			},
			tests: tenantsActionTests,
		},
	}
	for _, tt := range tests {
		for _, ttt := range tt.tests {
			t.Run(fmt.Sprintf("%s %s", ttt.testDescription, tt.name), func(t *testing.T) {
				tt.permission.Action = authorization.String(ttt.permissionAction)
				tt.policy.Verb = ttt.policyVerb

				policy, err := policy(tt.permission)
				require.Nil(t, err)
				require.Equal(t, tt.policy, policy)
			})
		}
	}
}

// Test_policy_dataObjectIgnored verifies that the Object field of a data
// permission does not influence the resulting policy: object-level
// permissions were removed, so a permission carrying a concrete object
// resolves to the same policy as one without it.
func Test_policy_dataObjectIgnored(t *testing.T) {
	deref := func(s *string) string {
		if s == nil {
			return ""
		}
		return *s
	}
	combos := []struct{ collection, tenant *string }{
		{nil, nil},
		{foo, nil},
		{nil, bar},
		{foo, bar},
	}
	for _, c := range combos {
		for _, it := range objectsDataTests {
			t.Run(fmt.Sprintf("%s collection=%q tenant=%q", it.testDescription, deref(c.collection), deref(c.tenant)), func(t *testing.T) {
				action := authorization.String(it.permissionAction)
				withObject := &models.Permission{
					Action: action,
					Data:   &models.PermissionData{Collection: c.collection, Tenant: c.tenant, Object: baz}, //nolint:staticcheck // the deprecated field is exactly what this case pins
				}
				withoutObject := &models.Permission{
					Action: action,
					Data:   &models.PermissionData{Collection: c.collection, Tenant: c.tenant},
				}
				got, err := policy(withObject)
				require.Nil(t, err)
				want, err := policy(withoutObject)
				require.Nil(t, err)
				require.Equal(t, want, got)
			})
		}
	}
}

func Test_permission(t *testing.T) {
	tests := []struct {
		name       string
		policy     []string
		permission *models.Permission
		tests      []innerTest
	}{
		{
			name:   "all roles",
			policy: []string{"p", "/*", "", authorization.RolesDomain},
			permission: &models.Permission{
				Roles: &models.PermissionRoles{Role: authorization.String("*"), Scope: authorization.String(models.PermissionRolesScopeMatch)},
			},
			tests: rolesTestsR,
		},
		{
			name:   "all roles",
			policy: []string{"p", "/*", authorization.ROLE_SCOPE_MATCH, authorization.RolesDomain},
			permission: &models.Permission{
				Roles: authorization.AllRoles,
			},
			tests: rolesTestsCUD,
		},
		{
			name:   "a role",
			policy: []string{"p", "/custom", authorization.ROLE_SCOPE_MATCH, authorization.RolesDomain},
			permission: &models.Permission{
				Roles: &models.PermissionRoles{Role: authorization.String("custom"), Scope: authorization.String(models.PermissionRolesScopeMatch)},
			},
			tests: rolesTestsR,
		},
		{
			name:   "a role",
			policy: []string{"p", "/custom", authorization.ROLE_SCOPE_MATCH, authorization.RolesDomain},
			permission: &models.Permission{
				Roles: &models.PermissionRoles{Role: authorization.String("custom"), Scope: authorization.String(models.PermissionRolesScopeAll)},
			},
			tests: rolesTestsCUD,
		},
		{
			name:   "all users",
			policy: []string{"p", "/*", "", authorization.UsersDomain},
			permission: &models.Permission{
				Users: authorization.AllUsers,
			},
			tests: userTests,
		},
		{
			name:       "cluster",
			policy:     []string{"p", "/*", "", authorization.ClusterDomain},
			permission: &models.Permission{},
			tests:      clusterTests,
		},
		{
			name:   "minimal nodes",
			policy: []string{"p", "/verbosity/minimal", "", authorization.NodesDomain},
			permission: &models.Permission{
				Nodes: &models.PermissionNodes{
					Verbosity: authorization.String("minimal"),
				},
			},
			tests: nodesTests,
		},
		{
			name:   "verbose nodes over all collections",
			policy: []string{"p", "/verbosity/verbose/collections/*", "", authorization.NodesDomain},
			permission: &models.Permission{
				Nodes: &models.PermissionNodes{
					Collection: authorization.All,
					Verbosity:  authorization.String("verbose"),
				},
			},
			tests: nodesTests,
		},
		{
			name:   "verbose nodes over one collection",
			policy: []string{"p", "/verbosity/verbose/collections/Foo", "", authorization.NodesDomain},
			permission: &models.Permission{
				Nodes: &models.PermissionNodes{
					Collection: authorization.String("Foo"),
					Verbosity:  authorization.String("verbose"),
				},
			},
			tests: nodesTests,
		},
		{
			name:   "all tenants",
			policy: []string{"p", "/collections/*/shards/*", "", authorization.SchemaDomain},
			permission: &models.Permission{
				Tenants: authorization.AllTenants,
			},
			tests: tenantsActionTests,
		},
		{
			name:   "a tenant",
			policy: []string{"p", "/collections/Foo/shards/*", "", authorization.SchemaDomain},
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{
					Collection: foo,
					Tenant:     authorization.All,
				},
			},
			tests: tenantsActionTests,
		},
		{
			name:   "backup all collections",
			policy: []string{"p", "/collections/*", "", "backups"},
			permission: &models.Permission{
				Backups: authorization.AllBackups,
			},
			tests: backupsTests,
		},
		{
			name:   "a collection ABC",
			policy: []string{"p", "/collections/ABC", "", "backups"},
			permission: &models.Permission{
				Backups: &models.PermissionBackups{
					Collection: authorization.String("ABC"),
				},
			},
			tests: backupsTests,
		},
		{
			name:   "all collections",
			policy: []string{"p", "/collections/*/shards/#", "", authorization.SchemaDomain},
			permission: &models.Permission{
				Collections: authorization.AllCollections,
			},
			tests: collectionsTests,
		},
		{
			name:   "a collection",
			policy: []string{"p", "/collections/Foo/shards/#", "", authorization.SchemaDomain},
			permission: &models.Permission{
				Collections: &models.PermissionCollections{
					Collection: foo,
				},
			},
			tests: collectionsTests,
		},
		{
			name:   "all tenants in all collections",
			policy: []string{"p", "/collections/*/shards/*", "", authorization.SchemaDomain},
			permission: &models.Permission{
				Tenants: authorization.AllTenants,
			},
			tests: tenantsActionTests,
		},
		{
			name:   "all tenants in a collection",
			policy: []string{"p", "/collections/Foo/shards/*", "", authorization.SchemaDomain},
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{
					Collection: foo,
					Tenant:     authorization.All,
				},
			},
			tests: tenantsActionTests,
		},
		{
			name:   "a tenant in all collections",
			policy: []string{"p", "/collections/*/shards/bar", "", authorization.SchemaDomain},
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{
					Collection: authorization.All,
					Tenant:     bar,
				},
			},
			tests: tenantsActionTests,
		},
		{
			name:   "a tenant in a collection",
			policy: []string{"p", "/collections/Foo/shards/bar", "", authorization.SchemaDomain},
			permission: &models.Permission{
				Tenants: &models.PermissionTenants{
					Collection: foo,
					Tenant:     bar,
				},
			},
			tests: tenantsActionTests,
		},
		{
			name:   "all objects in all collections ST",
			policy: []string{"p", "/collections/*/shards/*/objects/*", "", authorization.DataDomain},
			permission: &models.Permission{
				Data: &models.PermissionData{
					Collection: authorization.All,
					Tenant:     authorization.All,
					Object:     authorization.All, //nolint:staticcheck // the deprecated field is exactly what this case pins
				},
			},
			tests: objectsDataTests,
		},
		{
			name:   "all objects in a collection ST",
			policy: []string{"p", "/collections/Foo/shards/*/objects/*", "", authorization.DataDomain},
			permission: &models.Permission{
				Data: &models.PermissionData{
					Collection: foo,
					Tenant:     authorization.All,
					Object:     authorization.All, //nolint:staticcheck // the deprecated field is exactly what this case pins
				},
			},
			tests: objectsDataTests,
		},
		{
			name:   "all objects in all tenants in all collections MT",
			policy: []string{"p", "/collections/*/shards/*/objects/*", "", authorization.DataDomain},
			permission: &models.Permission{
				Data: authorization.AllData,
			},
			tests: objectsDataTests,
		},
		{
			name:   "all objects in all tenants in a collection MT",
			policy: []string{"p", "/collections/Foo/shards/*/objects/*", "", authorization.DataDomain},
			permission: &models.Permission{
				Data: &models.PermissionData{
					Collection: foo,
					Tenant:     authorization.All,
					Object:     authorization.All, //nolint:staticcheck // the deprecated field is exactly what this case pins
				},
			},
			tests: objectsDataTests,
		},
		{
			name:   "all objects in a tenant in all collections MT",
			policy: []string{"p", "/collections/*/shards/bar/objects/*", "", authorization.DataDomain},
			permission: &models.Permission{
				Data: &models.PermissionData{
					Collection: authorization.All,
					Tenant:     bar,
					Object:     authorization.All, //nolint:staticcheck // the deprecated field is exactly what this case pins
				},
			},
			tests: objectsDataTests,
		},
		{
			name:   "all objects in a tenant in a collection MT",
			policy: []string{"p", "/collections/Foo/shards/bar/objects/*", "", authorization.DataDomain},
			permission: &models.Permission{
				Data: &models.PermissionData{
					Collection: foo,
					Tenant:     bar,
					Object:     authorization.All, //nolint:staticcheck // the deprecated field is exactly what this case pins
				},
			},
			tests: objectsDataTests,
		},
		{
			name:   "a user",
			policy: []string{"p", "/baz", "", authorization.UsersDomain},
			permission: &models.Permission{
				Users: &models.PermissionUsers{
					Users: baz,
				},
			},
			tests: userTests,
		},
		{
			name:   "all users",
			policy: []string{"p", "/*", "", authorization.UsersDomain},
			permission: &models.Permission{
				Users: &models.PermissionUsers{
					Users: authorization.All,
				},
			},
			tests: userTests,
		},
		{
			name:   "a group",
			policy: []string{"p", "/oidc/baz", "", authorization.GroupsDomain},
			permission: &models.Permission{
				Groups: &models.PermissionGroups{
					Group:     baz,
					GroupType: models.GroupTypeOidc,
				},
			},
			tests: groupTests,
		},
		{
			name:   "all groups",
			policy: []string{"p", "/oidc/*", "", authorization.GroupsDomain},
			permission: &models.Permission{
				Groups: &models.PermissionGroups{
					Group:     authorization.All,
					GroupType: models.GroupTypeOidc,
				},
			},
			tests: groupTests,
		},
	}
	for _, tt := range tests {
		tt.policy[1] = fmt.Sprintf("%s%s", tt.policy[3], tt.policy[1])
		for _, ttt := range tt.tests {
			t.Run(fmt.Sprintf("%s %s", ttt.testDescription, tt.name), func(t *testing.T) {
				policyForTest := make([]string, len(tt.policy))
				copy(policyForTest, tt.policy)
				tt.permission.Action = authorization.String(ttt.permissionAction)
				// TODO-RBAC : this test has to be rewritten and consider scopes
				if policyForTest[2] == authorization.ROLE_SCOPE_MATCH {
					policyForTest[2] = ttt.policyVerb + "_" + authorization.ROLE_SCOPE_MATCH
				} else {
					policyForTest[2] = ttt.policyVerb
				}
				permission, err := permission(policyForTest, true)
				require.Nil(t, err)
				require.Equal(t, tt.permission, permission)
			})
		}
	}
}

// Test_permission_dataObjectSegmentIgnored verifies that a stored data policy
// with a concrete object segment (as written by older versions that supported
// object-level permissions) converts to the same permission as one with a
// wildcard object segment: the object segment is ignored and the resulting
// permission always carries a wildcard object.
func Test_permission_dataObjectSegmentIgnored(t *testing.T) {
	paths := []struct{ concrete, wildcard string }{
		{"/collections/*/shards/*/objects/baz", "/collections/*/shards/*/objects/*"},
		{"/collections/Foo/shards/*/objects/baz", "/collections/Foo/shards/*/objects/*"},
		{"/collections/*/shards/bar/objects/baz", "/collections/*/shards/bar/objects/*"},
		{"/collections/Foo/shards/bar/objects/baz", "/collections/Foo/shards/bar/objects/*"},
	}
	for _, tt := range paths {
		for _, it := range objectsDataTests {
			t.Run(fmt.Sprintf("%s %s", it.testDescription, tt.concrete), func(t *testing.T) {
				fromConcrete, err := permission([]string{"p", authorization.DataDomain + tt.concrete, it.policyVerb, authorization.DataDomain}, true)
				require.Nil(t, err)
				fromWildcard, err := permission([]string{"p", authorization.DataDomain + tt.wildcard, it.policyVerb, authorization.DataDomain}, true)
				require.Nil(t, err)
				require.Equal(t, fromWildcard, fromConcrete)
				//nolint:staticcheck // asserting the deprecated field is exactly what this test is about
				require.Equal(t, authorization.All, fromConcrete.Data.Object)
			})
		}
	}
}

func Test_pUsers(t *testing.T) {
	tests := []struct {
		user     string
		expected string
	}{
		{user: "", expected: fmt.Sprintf("%s/.*", authorization.UsersDomain)},
		{user: "*", expected: fmt.Sprintf("%s/.*", authorization.UsersDomain)},
		{user: "foo", expected: fmt.Sprintf("%s/foo", authorization.UsersDomain)},
	}
	for _, tt := range tests {
		name := fmt.Sprintf("user: %s", tt.user)
		t.Run(name, func(t *testing.T) {
			p := CasbinUsers(tt.user)
			require.Equal(t, tt.expected, p)
		})
	}
}

func Test_pGroups(t *testing.T) {
	tests := []struct {
		group    string
		expected string
	}{
		{group: "", expected: fmt.Sprintf("%s/%s/.*", authorization.GroupsDomain, authentication.AuthTypeOIDC)},
		{group: "*", expected: fmt.Sprintf("%s/%s/.*", authorization.GroupsDomain, authentication.AuthTypeOIDC)},
		{group: "foo", expected: fmt.Sprintf("%s/%s/foo", authorization.GroupsDomain, authentication.AuthTypeOIDC)},
	}
	for _, tt := range tests {
		name := fmt.Sprintf("group: %s", tt.group)
		t.Run(name, func(t *testing.T) {
			p := CasbinGroups(tt.group, string(authentication.AuthTypeOIDC))
			require.Equal(t, tt.expected, p)
		})
	}
}

func Test_pRoles(t *testing.T) {
	tests := []struct {
		role     string
		expected string
	}{
		{role: "", expected: fmt.Sprintf("%s/.*", authorization.RolesDomain)},
		{role: "*", expected: fmt.Sprintf("%s/.*", authorization.RolesDomain)},
		{role: "foo", expected: fmt.Sprintf("%s/foo", authorization.RolesDomain)},
	}
	for _, tt := range tests {
		name := fmt.Sprintf("role: %s", tt.role)
		t.Run(name, func(t *testing.T) {
			p := CasbinRoles(tt.role)
			require.Equal(t, tt.expected, p)
		})
	}
}

func Test_casbinSegment(t *testing.T) {
	tests := []struct {
		name     string
		in       string
		expected string
	}{
		{"literal stays bare", "alice", "alice"},
		{"dotted literal stays bare (regex kept)", "alice.smith", "alice.smith"},
		{"trailing wildcard expands, stays bare", "alice*", "alice.*"},
		{"regex dot-star is kept as typed", "alice.*", "alice.*"},
		{"star after an escaped dot expands", `alice\.*`, `alice\..*`},
		{"star after an escaped backslash and a dot is kept", `alice\\.*`, `alice\\.*`},
		{"pure wildcard sentinel stays bare", "*", ".*"},
		{"collection-vs-tenant marker stays bare", "#", "#"},
		{"qualified literal keeps prefix, stays bare", "customer1:Movies", "customer1:Movies"},
		{"alternation is wrapped", "x|y", "(x|y)"},
		{"alternation with wildcard is wrapped", "x|*", "(x|.*)"},
		{"qualified alternation keeps prefix outside the group", "customer1:x|*", "customer1:(x|.*)"},
		{"colon-bearing id keeps its prefix outside the group", "okta:x|y", "okta:(x|y)"},
		{"line anchor is wrapped", "^x", "(^x)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.expected, casbinSegment(tt.in))
		})
	}
}

// Test_casbinSegmentConfinement drives KeyMatch5 to prove a wrapped alternation
// stays inside its domain and segment, for every builder. Unwrapped, an
// alternation's "...|.*" branch anchors to end-of-string and matches every
// resource — a target that ends its resource (users, roles, groups, namespaces)
// is the sharpest case, since its escape branch has no structural suffix and
// reaches other domains outright.
func Test_casbinSegmentConfinement(t *testing.T) {
	crossDomain := []struct {
		name    string
		pol     string
		inside  string
		outside string
	}{
		{"users", CasbinUsers("z|*"), "users/zztop", "roles/admin"},
		{"roles", CasbinRoles("z|*"), "roles/zztop", "users/admin"},
		{"groups", CasbinGroups("z|*", "oidc"), "groups/oidc/zztop", "roles/admin"},
		{"data tenant", CasbinData("Movies", "t|*"), "data/collections/Movies/shards/tX/objects/oX", "roles/admin"},
		{"collection", CasbinSchema("A|*", "#"), "schema/collections/AX/shards/#", "roles/admin"},
		{"aliases alias", CasbinAliases("Movies", "a|*"), "aliases/collections/Movies/aliases/aX", "roles/admin"},
		{"namespaces", CasbinNamespaces("z|*"), "namespaces/zztop", "roles/admin"},
	}
	for _, tt := range crossDomain {
		t.Run("alternation confined to its domain: "+tt.name, func(t *testing.T) {
			require.False(t, casbinutil.KeyMatch5(tt.outside, tt.pol), "must not reach another domain")
			require.True(t, casbinutil.KeyMatch5(tt.inside, tt.pol), "must still match its own domain")
		})
	}

	t.Run("wildcard still matches everything in-segment", func(t *testing.T) {
		require.True(t, casbinutil.KeyMatch5("users/anyone", CasbinUsers("*")))
	})
}

// Test_casbinSegmentRoundTrip pins that a target survives the policy()/permission()
// round-trip unchanged, so the confinement group added on write is stripped on
// read-back. Covers bare literals/wildcards and wrapped alternations.
func Test_casbinSegmentRoundTrip(t *testing.T) {
	ids := []string{"alice", "a.b@corp", "x|y", "alice*", "team+eng", "urn:keycloak:alice"}
	for _, id := range ids {
		t.Run(id, func(t *testing.T) {
			usersPolicy := []string{"", CasbinUsers(id), authorization.READ, authorization.UsersDomain}
			perm, err := permission(usersPolicy, true)
			require.NoError(t, err)
			require.Equal(t, id, *perm.Users.Users)

			rolesPolicy := []string{"", CasbinRoles(id), authorization.READ + "_" + authorization.ROLE_SCOPE_MATCH, authorization.RolesDomain}
			perm, err = permission(rolesPolicy, true)
			require.NoError(t, err)
			require.Equal(t, id, *perm.Roles.Role)
		})
	}

	// The data tenant segment is not class-name-normalized, so it round-trips
	// verbatim including a wrapped alternation. The object segment is no longer
	// taken from the permission, so it always reads back as the wildcard.
	t.Run("data tenant", func(t *testing.T) {
		dataPolicy := []string{"", CasbinData("Movies", "t|x"), authorization.READ, authorization.DataDomain}
		perm, err := permission(dataPolicy, true)
		require.NoError(t, err)
		require.Equal(t, "t|x", *perm.Data.Tenant)
		require.Equal(t, "*", *perm.Data.Object) //nolint:staticcheck // the deprecated field is exactly what this case pins
	})

	// The namespace target carries the confinement group on write and must be
	// stripped on read-back.
	t.Run("namespace", func(t *testing.T) {
		in := &models.Permission{
			Action:     authorization.String(authorization.ManageNamespaces),
			Namespaces: &models.PermissionNamespaces{Namespace: authorization.String("z|x")},
		}
		pol, err := policy(in)
		require.NoError(t, err)
		perm, err := permission([]string{"", pol.Resource, pol.Verb, pol.Domain}, true)
		require.NoError(t, err)
		require.Equal(t, "z|x", *perm.Namespaces.Namespace)
	})
}

// TestPermissionToLookupPolicies pins that each domain's targets get their ".*"
// written as "..*" in an extra row, and that a target without ".*" gets none.
func TestPermissionToLookupPolicies(t *testing.T) {
	s := authorization.String
	collections := func(c string) *models.Permission {
		return &models.Permission{Action: s(authorization.ReadCollections), Collections: &models.PermissionCollections{Collection: s(c)}}
	}
	tests := []struct {
		name        string
		permissions []*models.Permission
		want        []string
	}{
		{
			name:        "glob star has no extra row",
			permissions: []*models.Permission{collections("M*")},
			want:        []string{"schema/collections/M.*/shards/#"},
		},
		{
			name:        "several permissions keep their order",
			permissions: []*models.Permission{collections("M.*"), collections("Movies")},
			want:        []string{"schema/collections/M.*/shards/#", "schema/collections/M..*/shards/#", "schema/collections/Movies/shards/#"},
		},
		{
			name:        "tenants",
			permissions: []*models.Permission{{Action: s(authorization.ReadTenants), Tenants: &models.PermissionTenants{Collection: s("M.*"), Tenant: s("t.*")}}},
			want:        []string{"schema/collections/M.*/shards/t.*", "schema/collections/M..*/shards/t..*"},
		},
		{
			name:        "data",
			permissions: []*models.Permission{{Action: s(authorization.ReadData), Data: &models.PermissionData{Collection: s("M.*"), Tenant: s("t.*")}}},
			want:        []string{"data/collections/M.*/shards/t.*/objects/.*", "data/collections/M..*/shards/t..*/objects/.*"},
		},
		{
			name:        "backups",
			permissions: []*models.Permission{{Action: s(authorization.ManageBackups), Backups: &models.PermissionBackups{Collection: s("M.*")}}},
			want:        []string{"backups/collections/M.*", "backups/collections/M..*"},
		},
		{
			name:        "nodes",
			permissions: []*models.Permission{{Action: s(authorization.ReadNodes), Nodes: &models.PermissionNodes{Collection: s("M.*"), Verbosity: s("verbose")}}},
			want:        []string{"nodes/verbosity/verbose/collections/M.*", "nodes/verbosity/verbose/collections/M..*"},
		},
		{
			name:        "replicate",
			permissions: []*models.Permission{{Action: s(authorization.ReadReplicate), Replicate: &models.PermissionReplicate{Collection: s("M.*"), Shard: s("s.*")}}},
			want:        []string{"replicate/collections/M.*/shards/s.*", "replicate/collections/M..*/shards/s..*"},
		},
		{
			name:        "aliases",
			permissions: []*models.Permission{{Action: s(authorization.ReadAliases), Aliases: &models.PermissionAliases{Collection: s("M.*"), Alias: s("A.*")}}},
			want:        []string{"aliases/collections/M.*/aliases/A.*", "aliases/collections/M..*/aliases/A..*"},
		},
		{
			name:        "users",
			permissions: []*models.Permission{{Action: s(authorization.ReadUsers), Users: &models.PermissionUsers{Users: s("u.*")}}},
			want:        []string{"users/u.*", "users/u..*"},
		},
		{
			name:        "groups",
			permissions: []*models.Permission{{Action: s(authorization.ReadGroups), Groups: &models.PermissionGroups{Group: s("g.*"), GroupType: models.GroupTypeOidc}}},
			want:        []string{"groups/oidc/g.*", "groups/oidc/g..*"},
		},
		{
			name:        "roles",
			permissions: []*models.Permission{{Action: s(authorization.ReadRoles), Roles: &models.PermissionRoles{Role: s("r.*"), Scope: s(models.PermissionRolesScopeMatch)}}},
			want:        []string{"roles/r.*", "roles/r..*"},
		},
		{
			name:        "namespaces",
			permissions: []*models.Permission{{Action: s(authorization.ManageNamespaces), Namespaces: &models.PermissionNamespaces{Namespace: s("n.*")}}},
			want:        []string{"namespaces/n.*", "namespaces/n..*"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := PermissionToLookupPolicies(tt.permissions...)
			require.NoError(t, err)
			resources := make([]string, len(got))
			for i, p := range got {
				resources[i] = p.Resource
			}
			require.Equal(t, tt.want, resources)

			stored, err := policy(tt.permissions[0])
			require.NoError(t, err)
			for _, p := range got {
				require.Equal(t, stored.Verb, p.Verb, "every row keeps the verb")
				require.Equal(t, stored.Domain, p.Domain, "every row keeps the domain")
			}
		})
	}

	t.Run("invalid permission", func(t *testing.T) {
		_, err := PermissionToLookupPolicies(&models.Permission{Action: s("invalid")})
		require.Error(t, err)
	})
}

func Test_pCollections(t *testing.T) {
	tests := []struct {
		collection string
		expected   string
	}{
		{collection: "", expected: fmt.Sprintf("%s/collections/.*/shards/.*", authorization.SchemaDomain)},
		{collection: "*", expected: fmt.Sprintf("%s/collections/.*/shards/.*", authorization.SchemaDomain)},
		{collection: "foo", expected: fmt.Sprintf("%s/collections/Foo/shards/.*", authorization.SchemaDomain)},
	}
	for _, tt := range tests {
		name := fmt.Sprintf("collection: %s", tt.collection)
		t.Run(name, func(t *testing.T) {
			p := CasbinSchema(tt.collection, "")
			require.Equal(t, tt.expected, p)
		})
	}
}

func Test_CasbinShards(t *testing.T) {
	tests := []struct {
		collection string
		shard      string
		expected   string
	}{
		{collection: "", shard: "", expected: fmt.Sprintf("%s/collections/.*/shards/.*", authorization.SchemaDomain)},
		{collection: "*", shard: "*", expected: fmt.Sprintf("%s/collections/.*/shards/.*", authorization.SchemaDomain)},
		{collection: "foo", shard: "", expected: fmt.Sprintf("%s/collections/Foo/shards/.*", authorization.SchemaDomain)},
		{collection: "foo", shard: "*", expected: fmt.Sprintf("%s/collections/Foo/shards/.*", authorization.SchemaDomain)},
		{collection: "", shard: "bar", expected: fmt.Sprintf("%s/collections/.*/shards/bar", authorization.SchemaDomain)},
		{collection: "*", shard: "bar", expected: fmt.Sprintf("%s/collections/.*/shards/bar", authorization.SchemaDomain)},
		{collection: "foo", shard: "bar", expected: fmt.Sprintf("%s/collections/Foo/shards/bar", authorization.SchemaDomain)},
	}
	for _, tt := range tests {
		name := fmt.Sprintf("collection: %s; shard: %s", tt.collection, tt.shard)
		t.Run(name, func(t *testing.T) {
			p := CasbinSchema(tt.collection, tt.shard)
			require.Equal(t, tt.expected, p)
		})
	}
}

func Test_pObjects(t *testing.T) {
	tests := []struct {
		collection string
		shard      string
		expected   string
	}{
		{collection: "", shard: "", expected: fmt.Sprintf("%s/collections/.*/shards/.*/objects/.*", authorization.DataDomain)},
		{collection: "*", shard: "*", expected: fmt.Sprintf("%s/collections/.*/shards/.*/objects/.*", authorization.DataDomain)},
		{collection: "foo", shard: "", expected: fmt.Sprintf("%s/collections/Foo/shards/.*/objects/.*", authorization.DataDomain)},
		{collection: "foo", shard: "*", expected: fmt.Sprintf("%s/collections/Foo/shards/.*/objects/.*", authorization.DataDomain)},
		{collection: "", shard: "bar", expected: fmt.Sprintf("%s/collections/.*/shards/bar/objects/.*", authorization.DataDomain)},
		{collection: "*", shard: "bar", expected: fmt.Sprintf("%s/collections/.*/shards/bar/objects/.*", authorization.DataDomain)},
		{collection: "foo", shard: "bar", expected: fmt.Sprintf("%s/collections/Foo/shards/bar/objects/.*", authorization.DataDomain)},
	}
	for _, tt := range tests {
		name := fmt.Sprintf("collection: %s; shard: %s", tt.collection, tt.shard)
		t.Run(name, func(t *testing.T) {
			p := CasbinData(tt.collection, tt.shard)
			require.Equal(t, tt.expected, p)
		})
	}
}

func Test_CasbinBackups(t *testing.T) {
	tests := []struct {
		backend  string
		expected string
	}{
		{backend: "", expected: fmt.Sprintf("%s/collections/.*", authorization.BackupsDomain)},
		{backend: "*", expected: fmt.Sprintf("%s/collections/.*", authorization.BackupsDomain)},
		{backend: "foo", expected: fmt.Sprintf("%s/collections/Foo", authorization.BackupsDomain)},
		{backend: "foo", expected: fmt.Sprintf("%s/collections/Foo", authorization.BackupsDomain)},
		{backend: "", expected: fmt.Sprintf("%s/collections/.*", authorization.BackupsDomain)},
		{backend: "*", expected: fmt.Sprintf("%s/collections/.*", authorization.BackupsDomain)},
		{backend: "foo", expected: fmt.Sprintf("%s/collections/Foo", authorization.BackupsDomain)},
	}
	for _, tt := range tests {
		name := fmt.Sprintf("backend: %s", tt.backend)
		t.Run(name, func(t *testing.T) {
			p := CasbinBackups(tt.backend)
			require.Equal(t, tt.expected, p)
		})
	}
}

func Test_fromCasbinResource(t *testing.T) {
	tests := []struct {
		resource string
		expected string
	}{
		{resource: "collections/.*/shards/.*/objects/.*", expected: "collections/*/shards/*/objects/*"},
		{resource: "schema/collections/M.*/shards/#", expected: "schema/collections/M*/shards/#"},
		{resource: "schema/collections/M..*/shards/#", expected: "schema/collections/M..*/shards/#"},
	}
	for _, tt := range tests {
		name := fmt.Sprintf("Resource: %s", tt.resource)
		t.Run(name, func(t *testing.T) {
			p := fromCasbinResource(tt.resource)
			require.Equal(t, tt.expected, p)
		})
	}
}

func TestValidResource(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected bool
	}{
		{
			name:     "valid resource - users",
			input:    fmt.Sprintf("%s/testUser", authorization.UsersDomain),
			expected: true,
		},
		{
			name:     "valid resource - groups",
			input:    fmt.Sprintf("%s/testGroups", authorization.GroupsDomain),
			expected: true,
		},
		{
			name:     "valid resource - roles",
			input:    fmt.Sprintf("%s/testRole", authorization.RolesDomain),
			expected: true,
		},
		{
			name:     "valid resource - collections",
			input:    fmt.Sprintf("%s/collections/testCollection", authorization.SchemaDomain),
			expected: true,
		},
		{
			name:     "valid resource - objects",
			input:    fmt.Sprintf("%s/collections/testCollection/shards/testShard/objects/testObject", authorization.DataDomain),
			expected: true,
		},
		{
			name:     "valid resource - namespaces",
			input:    fmt.Sprintf("%s/testNamespace", authorization.NamespacesDomain),
			expected: true,
		},
		{
			name:     "valid resource - namespaces wildcard",
			input:    fmt.Sprintf("%s/.*", authorization.NamespacesDomain),
			expected: true,
		},
		{
			name:     "invalid resource - namespaces empty name",
			input:    fmt.Sprintf("%s/", authorization.NamespacesDomain),
			expected: false,
		},
		{
			name:     "invalid resource - namespaces with slash",
			input:    fmt.Sprintf("%s/foo/bar", authorization.NamespacesDomain),
			expected: false,
		},
		{
			name:     "invalid resource",
			input:    "invalid/resource",
			expected: false,
		},
		{
			name:     "invalid resource",
			input:    "some resource",
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := validResource(tt.input)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestValidVerb(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected bool
	}{
		{
			name:     "valid verb - create",
			input:    "C",
			expected: true,
		},
		{
			name:     "valid verb - read",
			input:    "R",
			expected: true,
		},
		{
			name:     "valid verb - update",
			input:    "U",
			expected: true,
		},
		{
			name:     "valid verb - delete",
			input:    "D",
			expected: true,
		},
		{
			name:     "All",
			input:    "CRUD",
			expected: true,
		},
		{
			name:     "invalid verb",
			input:    "X",
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := validVerb(tt.input)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestPrefixGroupName(t *testing.T) {
	require.Equal(t, "group:group:admins", PrefixGroupName("group:admins"))
}

// TestGetUserAndPrefix locks in that the auth-type prefix is taken from the
// first ":" and the remainder is returned as-is. Namespaced users
// (`<authtype>:<namespace>:<username>`) must not be rejected as malformed —
// that regression made GET /v1/authz/roles/{name}/users return 500 once any
// namespaced principal was assigned to a role.
func TestGetUserAndPrefix(t *testing.T) {
	tests := []struct {
		name       string
		input      string
		wantUser   string
		wantPrefix string
		wantErr    bool
	}{
		{
			name:       "bare oidc user",
			input:      "oidc:alice",
			wantUser:   "alice",
			wantPrefix: "oidc",
		},
		{
			name:       "bare db user",
			input:      "db:alice",
			wantUser:   "alice",
			wantPrefix: "db",
		},
		{
			name:       "namespaced oidc user",
			input:      "oidc:customer1:customer1user",
			wantUser:   "customer1:customer1user",
			wantPrefix: "oidc",
		},
		{
			name:       "namespaced db user",
			input:      "db:customer1:alice",
			wantUser:   "customer1:alice",
			wantPrefix: "db",
		},
		{
			name:       "group prefix",
			input:      "group:engineering",
			wantUser:   "engineering",
			wantPrefix: "group",
		},
		{name: "missing separator", input: "alice", wantErr: true},
		{name: "empty", input: "", wantErr: true},
		{name: "empty prefix", input: ":alice", wantErr: true},
		{name: "empty user", input: "oidc:", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			user, prefix, err := GetUserAndPrefix(tt.input)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantUser, user)
			require.Equal(t, tt.wantPrefix, prefix)
		})
	}
}

// TestUserKeyRoundTripColonBearingID: a global user id containing ':' survives
// the casbin-key encode/decode round trip verbatim — only the auth-type prefix
// is split off the first ':', no namespace re-attribution.
func TestUserKeyRoundTripColonBearingID(t *testing.T) {
	ids := []string{
		"alice",
		"urn:foo",
		"urn:keycloak:alice",
		"customer1:alice",
		":leading",
		"trailing:",
	}
	for _, authType := range []authentication.AuthType{authentication.AuthTypeOIDC, authentication.AuthTypeDb} {
		for _, id := range ids {
			t.Run(string(authType)+"/"+id, func(t *testing.T) {
				key := UserNameWithTypeFromId(id, authType)
				user, prefix, err := GetUserAndPrefix(key)
				require.NoError(t, err)
				require.Equal(t, string(authType), prefix)
				require.Equal(t, id, user, "id must round-trip verbatim, no namespace re-attribution")
			})
		}
	}
}

func TestIsOpaqueIDResource(t *testing.T) {
	tests := []struct {
		resource string
		want     bool
	}{
		{"users/alice", true},
		{"users/urn:foo", true},
		{"groups/oidc/team:eng", true},
		{"schema/collections/Movies/shards/#", false},
		{"data/collections/Movies/shards/T/objects/*", false},
		{"roles/editor", false},
		{"cluster/*", false},
		{"backups/users/urn:foo", true},
		{"backups/roles/ns1:editor", true},
		{"backups/collections/ns1:Movies", false},
	}
	for _, tt := range tests {
		t.Run(tt.resource, func(t *testing.T) {
			require.Equal(t, tt.want, IsOpaqueIDResource(tt.resource))
		})
	}
}

func TestSubjectNamespace(t *testing.T) {
	tests := []struct {
		name          string
		subject       string
		wantUser      string
		wantAuthType  authentication.AuthType
		wantNamespace string
		wantErr       bool
	}{
		{
			name:          "namespaced db principal",
			subject:       "db:customer1:bob",
			wantUser:      "customer1:bob",
			wantAuthType:  authentication.AuthTypeDb,
			wantNamespace: "customer1",
		},
		{
			name:          "namespaced oidc principal",
			subject:       "oidc:customer1:carol",
			wantUser:      "customer1:carol",
			wantAuthType:  authentication.AuthTypeOIDC,
			wantNamespace: "customer1",
		},
		{
			name:          "global db principal has no namespace",
			subject:       "db:bob",
			wantUser:      "bob",
			wantAuthType:  authentication.AuthTypeDb,
			wantNamespace: "",
		},
		{
			name:          "group subject is global",
			subject:       "group:customer1:eng",
			wantUser:      "customer1:eng",
			wantAuthType:  "",
			wantNamespace: "",
		},
		{
			name:    "unparseable subject errors",
			subject: "no-separator",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			user, authType, namespace, err := SubjectNamespace(tt.subject)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantUser, user)
			require.Equal(t, tt.wantAuthType, authType)
			require.Equal(t, tt.wantNamespace, namespace)
		})
	}
}
