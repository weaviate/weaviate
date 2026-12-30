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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

func TestBackupPrincipalPermissions(t *testing.T) {
	manage := authorization.ManageBackups
	tests := []struct {
		name       string
		backups    *models.PermissionBackups
		wantPolicy authorization.Policy
	}{
		{
			name:       "all users",
			backups:    &models.PermissionBackups{User: authorization.All},
			wantPolicy: authorization.Policy{Resource: "backups/users/.*", Verb: CRUD, Domain: "backups"},
		},
		{
			name:       "one user, case kept",
			backups:    &models.PermissionBackups{User: authorization.String("alice")},
			wantPolicy: authorization.Policy{Resource: "backups/users/alice", Verb: CRUD, Domain: "backups"},
		},
		{
			name:       "an OIDC user whose ID holds a colon",
			backups:    &models.PermissionBackups{User: authorization.String("urn:corp:alice")},
			wantPolicy: authorization.Policy{Resource: "backups/users/urn:corp:alice", Verb: CRUD, Domain: "backups"},
		},
		{
			name:       "a user pattern",
			backups:    &models.PermissionBackups{User: authorization.String("team-*")},
			wantPolicy: authorization.Policy{Resource: "backups/users/team-.*", Verb: CRUD, Domain: "backups"},
		},
		{
			name:       "a user alternation stays confined to its segment",
			backups:    &models.PermissionBackups{User: authorization.String("alice|bob")},
			wantPolicy: authorization.Policy{Resource: "backups/users/(alice|bob)", Verb: CRUD, Domain: "backups"},
		},
		{
			name:       "all roles",
			backups:    &models.PermissionBackups{Role: authorization.All},
			wantPolicy: authorization.Policy{Resource: "backups/roles/.*", Verb: CRUD, Domain: "backups"},
		},
		{
			name:       "one namespace-local role",
			backups:    &models.PermissionBackups{Role: authorization.String("ns1:editor")},
			wantPolicy: authorization.Policy{Resource: "backups/roles/ns1:editor", Verb: CRUD, Domain: "backups"},
		},
		{
			name:       "a role pattern",
			backups:    &models.PermissionBackups{Role: authorization.String("edit?r")},
			wantPolicy: authorization.Policy{Resource: "backups/roles/edit?r", Verb: CRUD, Domain: "backups"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name+" round-trips through a policy", func(t *testing.T) {
			perm := &models.Permission{Action: &manage, Backups: tt.backups}
			policies, err := PermissionToPolicies(perm)
			require.NoError(t, err)
			require.Len(t, policies, 1)
			assert.Equal(t, tt.wantPolicy, *policies[0])

			back, err := PoliciesToPermission(logrus.New(), true, *policies[0])
			require.NoError(t, err)
			require.Len(t, back, 1)
			assert.Equal(t, perm, back[0])
		})
	}

	t.Run("a checked resource reads back as the permission it needs", func(t *testing.T) {
		for resource, want := range map[string]*models.PermissionBackups{
			"backups/users/urn:corp:alice": {User: authorization.String("urn:corp:alice")},
			"backups/roles/*":              {Role: authorization.All},
			"backups/collections/Movies":   {Collection: authorization.String("Movies")},
		} {
			got, err := PathToPermission(authorization.CREATE, resource)
			require.NoError(t, err, resource)
			assert.Equal(t, want, got.Backups, resource)
			assert.Equal(t, "create_backups", *got.Action, resource)
		}
	})

	t.Run("more than one target is rejected", func(t *testing.T) {
		for name, backups := range map[string]*models.PermissionBackups{
			"collection and user": {Collection: authorization.All, User: authorization.All},
			"collection and role": {Collection: authorization.All, Role: authorization.All},
			"user and role":       {User: authorization.All, Role: authorization.All},
		} {
			_, err := PermissionToPolicies(&models.Permission{Action: &manage, Backups: backups})
			require.Error(t, err, name)
		}
	})
}

// TestBackupPrincipalLookupPolicies pins that a users or roles backups target
// treats a typed ".*" as a collections target of the same text does. The
// targets start uppercase, so the class-name uppercasing leaves them as typed.
func TestBackupPrincipalLookupPolicies(t *testing.T) {
	manage := authorization.ManageBackups
	principals := []struct {
		segment string
		backups func(target string) *models.PermissionBackups
	}{
		{segment: "users", backups: func(target string) *models.PermissionBackups { return &models.PermissionBackups{User: &target} }},
		{segment: "roles", backups: func(target string) *models.PermissionBackups { return &models.PermissionBackups{Role: &target} }},
	}
	targets := []struct {
		name   string
		target string
	}{
		{name: "a typed dot-star", target: "M.*"},
		{name: "a typed dot-star beside a glob star", target: "Team.*x*"},
	}
	resources := func(policies []*authorization.Policy) []string {
		out := make([]string, len(policies))
		for i, p := range policies {
			out[i] = p.Resource
		}
		return out
	}
	for _, p := range principals {
		for _, tt := range targets {
			t.Run(p.segment+" target, "+tt.name+", reads as a collections target", func(t *testing.T) {
				collection := &models.Permission{Action: &manage, Backups: &models.PermissionBackups{Collection: &tt.target}}
				principal := &models.Permission{Action: &manage, Backups: p.backups(tt.target)}
				asPrincipal := func(resources ...string) []string {
					out := make([]string, len(resources))
					for i, r := range resources {
						out[i] = strings.Replace(r, "backups/collections/", "backups/"+p.segment+"/", 1)
					}
					return out
				}

				wantStored, err := policy(collection)
				require.NoError(t, err)
				gotStored, err := policy(principal)
				require.NoError(t, err)
				assert.Equal(t, asPrincipal(wantStored.Resource), []string{gotStored.Resource})

				wantLookup, err := PermissionToLookupPolicies(collection)
				require.NoError(t, err)
				require.Len(t, wantLookup, 2, "the collections target looks up its stored and its every-star row")
				gotLookup, err := PermissionToLookupPolicies(principal)
				require.NoError(t, err)
				assert.Equal(t, asPrincipal(resources(wantLookup)...), resources(gotLookup))

				wantBack, err := PoliciesToPermission(logrus.New(), true, *wantStored)
				require.NoError(t, err)
				gotBack, err := PoliciesToPermission(logrus.New(), true, *gotStored)
				require.NoError(t, err)
				require.Len(t, gotBack, 1)
				assert.Equal(t, p.backups(*wantBack[0].Backups.Collection), gotBack[0].Backups)
			})
		}
	}
}

func TestBackupPrincipalGrants(t *testing.T) {
	manage := authorization.ManageBackups
	restGrants, err := PermissionToPolicies(
		&models.Permission{Action: &manage, Backups: authorization.AllBackupUsers},
		&models.Permission{Action: &manage, Backups: authorization.AllBackupRoles},
	)
	require.NoError(t, err)

	t.Run("a collections grant yields exactly what a REST grant of the users and roles wildcards stores", func(t *testing.T) {
		for _, source := range []authorization.Policy{
			{Resource: CasbinBackups("*"), Verb: CRUD, Domain: authorization.BackupsDomain},
			{Resource: CasbinBackups("Movies"), Verb: CRUD, Domain: authorization.BackupsDomain},
		} {
			got := BackupPrincipalGrants(source)
			require.Len(t, got, 2, source.Resource)
			assert.Equal(t, *restGrants[0], got[0], source.Resource)
			assert.Equal(t, *restGrants[1], got[1], source.Resource)
		}
	})

	t.Run("the grants carry the source row's verb", func(t *testing.T) {
		got := BackupPrincipalGrants(authorization.Policy{Resource: CasbinBackups("*"), Verb: authorization.READ, Domain: authorization.BackupsDomain})
		require.Len(t, got, 2)
		for _, g := range got {
			assert.Equal(t, authorization.READ, g.Verb)
		}
	})

	t.Run("any other row yields nothing", func(t *testing.T) {
		for _, source := range []authorization.Policy{
			*restGrants[0],
			*restGrants[1],
			{Resource: CasbinSchema("Movies", "#"), Verb: CRUD, Domain: authorization.SchemaDomain},
			{Resource: "*", Verb: VALID_VERBS, Domain: "*"},
			{Resource: InternalPlaceHolder, Verb: InternalPlaceHolder, Domain: "*"},
		} {
			assert.Nil(t, BackupPrincipalGrants(source), source.Resource)
		}
	})
}

func TestPoliciesToPermissionBackupPrincipals(t *testing.T) {
	manage, readCollections := authorization.ManageBackups, authorization.ReadCollections
	collectionsGrant := &models.Permission{Action: &manage, Backups: &models.PermissionBackups{Collection: authorization.String("Movies")}}
	usersGrant := &models.Permission{Action: &manage, Backups: authorization.AllBackupUsers}
	rolesGrant := &models.Permission{Action: &manage, Backups: &models.PermissionBackups{Role: authorization.String("editor")}}
	other := &models.Permission{Action: &readCollections, Collections: &models.PermissionCollections{Collection: authorization.String("Movies")}}

	ptrs, err := PermissionToPolicies(collectionsGrant, usersGrant, rolesGrant, other)
	require.NoError(t, err)
	policies := make([]authorization.Policy, len(ptrs))
	for i, p := range ptrs {
		policies[i] = *p
	}

	t.Run("the legacy view omits users and roles grants and keeps the rest", func(t *testing.T) {
		got, err := PoliciesToPermission(logrus.New(), false, policies...)
		require.NoError(t, err)
		assert.Equal(t, []*models.Permission{collectionsGrant, other}, got)
	})

	t.Run("the capable view returns every grant in union shape", func(t *testing.T) {
		got, err := PoliciesToPermission(logrus.New(), true, policies...)
		require.NoError(t, err)
		assert.Equal(t, []*models.Permission{collectionsGrant, usersGrant, rolesGrant, other}, got)
	})
}

func TestAcceptsBackupPrincipals(t *testing.T) {
	tests := []struct {
		name       string
		values     []string // each is added as one header value, in order
		nilRequest bool
		want       bool
	}{
		{name: "absent header is legacy"},
		{name: "true is capable", values: []string{"true"}, want: true},
		{name: "True is capable", values: []string{"True"}, want: true},
		{name: "TRUE is capable", values: []string{"TRUE"}, want: true},
		{name: "false is legacy", values: []string{"false"}},
		{name: "empty is legacy", values: []string{""}},
		{name: "yes is legacy", values: []string{"yes"}},
		{name: "1 is legacy", values: []string{"1"}},
		{name: "t is legacy", values: []string{"t"}},
		{name: "banana is legacy", values: []string{"banana"}},
		{name: "only the first value counts", values: []string{"false", "true"}},
		{name: "nil request is legacy", nilRequest: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var r *http.Request
			if !tt.nilRequest {
				r = httptest.NewRequest(http.MethodGet, "/v1/authz/roles", nil)
				for _, v := range tt.values {
					r.Header.Add(AcceptBackupPrincipalsHeader, v)
				}
			}
			assert.Equal(t, tt.want, AcceptsBackupPrincipals(r))
		})
	}
}
