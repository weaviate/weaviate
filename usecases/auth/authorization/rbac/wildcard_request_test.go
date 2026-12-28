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

package rbac

import (
	"context"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/filter"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
)

// TestWildcardRequestNeedsWildcardGrant: a "*" request asks for every name, so
// only a grant on every name may pass it, not one that matches the character '*'.
func TestWildcardRequestNeedsWildcardGrant(t *testing.T) {
	requests := []struct {
		name    string
		request string
		policy  func(target string) string
	}{
		{"every role", authorization.Roles()[0], conv.CasbinRoles},
		{"every user", authorization.Users()[0], conv.CasbinUsers},
		{"every group", authorization.Groups(authentication.AuthTypeOIDC)[0], func(p string) string { return conv.CasbinGroups(p, "oidc") }},
		{"every collection", authorization.CollectionsMetadata()[0], func(p string) string { return conv.CasbinSchema(p, "#") }},
		{"every collection's data", authorization.CollectionsData()[0], func(p string) string { return conv.CasbinData(p, "*") }},
		{"every tenant's data", authorization.CollectionsData("Movies")[0], func(p string) string { return conv.CasbinData("Movies", p) }},
		{"every tenant", authorization.ShardsMetadata("Movies")[0], func(p string) string { return conv.CasbinSchema("Movies", p) }},
		{"every alias", authorization.Aliases("Movies")[0], func(p string) string { return conv.CasbinAliases("Movies", p) }},
		{"every backup", authorization.Backups()[0], conv.CasbinBackups},
		{"every namespace", authorization.Namespaces()[0], conv.CasbinNamespaces},
		{"every collection's nodes", authorization.Nodes("verbose")[0], func(p string) string { return conv.CasbinNodes("verbose", p) }},
		{"every shard's replication", authorization.Replications("Movies", ""), func(p string) string { return conv.CasbinReplicate("Movies", p) }},
	}
	targets := []struct {
		target             string
		allowed, allowedID bool // allowedID is for users and groups, whose ids may hold '/' and spaces
	}{
		{"*", true, true},
		{".*", true, true},
		{".+", true, true},
		{"**", true, true},
		{"A|*", true, true},
		{"A|.*", true, true},
		{"{x}", true, false},
		{"A|{x}", true, false},
		{`A|\S+`, true, false},
		{"A|.", false, false},
		{".", false, false},
		{".?", false, false},
		{"[*]", false, false},
		{"[x|*|y]", false, false},
		{`A\|*`, false, false},
		// KeyMatch5 rewrites "{...}" to "[^/]+": these keep '*' but lose names.
		{`\x2a|(.{1})+`, false, false},
		{`\x2a|a{1}|*|b{1}`, false, false},
	}
	matcher := makeNamespaceAwareMatcherFunc(false)
	for _, r := range requests {
		for _, tt := range targets {
			t.Run(r.name+"/"+tt.target, func(t *testing.T) {
				want := tt.allowed
				if conv.IsOpaqueIDResource(r.request) {
					want = tt.allowedID
				}
				got, err := matcher(r.request, r.policy(tt.target), "")
				require.NoError(t, err)
				require.Equal(t, want, got)
			})
		}
	}
}

// TestWildcardRequestFilter: a list filter first tries the whole parent with a
// "*" request, which must not hand out every item to a narrow grant.
func TestWildcardRequestFilter(t *testing.T) {
	logger, _ := test.NewNullLogger()
	m, err := New(t.TempDir(), rbacconf.Config{Enabled: true}, config.Authentication{}, false, nil, logger)
	require.NoError(t, err)
	require.NoError(t, m.CreateRolesPermissions(map[string][]authorization.Policy{
		"r": {{Resource: conv.CasbinAliases("Movies", "A|."), Verb: authorization.READ, Domain: authorization.AliasesDomain}},
	}))
	require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId("u", authentication.AuthTypeDb), []string{"r"}))

	got := filter.New[string](m, rbacconf.Config{Enabled: true}).Filter(context.Background(),
		&models.Principal{Username: "u", UserType: models.UserTypeInputDb},
		[]string{"A", "B", "Other"}, authorization.READ,
		func(alias string) string { return authorization.Aliases("Movies", alias)[0] })
	require.Equal(t, []string{"A", "B"}, got)
}

func TestWildcardsCoveredMatcher(t *testing.T) {
	const anyOfC1 = "aliases/collections/c1:*/aliases/c1:X"
	quoted := conv.CasbinSchema(`X.shards.[*]|\Q`, `A|\Q\E*`)
	tests := []struct {
		name    string
		ns      string
		request string
		policy  string
		want    bool
	}{
		{"root", "", "roles/*", "*", true},
		{"a named role is no wildcard", "", "roles/A", "roles/(A|.)", true},
		{"a segment that does not line up", "", "roles/x/*", "roles/.*", false},
		{"a group id ending in :*", "", "groups/oidc/team:*", `groups/oidc/team:\x2a`, true},
		{"a user id ending in :*", "", "users/team:*", `users/team:\x2a`, true},
		{"group ids under a path, every group", "", "groups/oidc/team/*", "groups/oidc/.*", true},
		{"group ids under a path, one-letter rest", "", "groups/oidc/team/*", "groups/oidc/team..", false},
		{"user ids under a path, every user", "", "users/team/*", "users/.*", true},
		{"user ids under a path, one-letter rest", "", "users/team/*", "users/team..", false},
		{"a quote spilling into the next segment", "", "schema/collections/X/shards/*", quoted, false},
		{"global caller, every tenant", "", "schema/collections/c1:Movies/shards/*", "schema/collections/Movies/shards/.*", true},
		{"global caller, one-letter tenants", "", "schema/collections/c1:Movies/shards/*", "schema/collections/Movies/shards/(A|.)", false},
		{"confined caller, every tenant", "c1", "schema/collections/c1:Movies/shards/*", "schema/collections/Movies/shards/.*", true},
		{"confined caller, one-letter tenants", "c1", "schema/collections/c1:Movies/shards/*", "schema/collections/Movies/shards/(A|.)", false},
		{"confined caller, every collection of its namespace", "c1", anyOfC1, "aliases/collections/.*/aliases/.*", true},
		{"confined caller, one-letter collections of its namespace", "c1", anyOfC1, "aliases/collections/(A|.)/aliases/.*", false},
		{"global caller, one-letter collections of a namespace", "", anyOfC1, "aliases/collections/(A|.)/aliases/.*", false},
		{"qualified grant, every collection", "", anyOfC1, "aliases/collections/c1:.*/aliases/.*", true},
		{"qualified grant, one-letter collections", "", anyOfC1, "aliases/collections/c1:(A|.)/aliases/.*", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := makeNamespaceAwareMatcherFunc(true)(tt.request, tt.policy, tt.ns)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}
