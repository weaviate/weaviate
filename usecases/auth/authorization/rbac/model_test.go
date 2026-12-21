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
	"os"
	"strings"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

func testKeyMatch5(t *testing.T, key1, key2 string, expected bool) {
	t.Helper()
	if result := namespaceAwareMatcher(key1, key2, ""); result != expected {
		t.Errorf("namespaceAwareMatcher(%q, %q, %q) = %v; want %v", key1, key2, "", result, expected)
	}
}

func TestKeyMatch5AuthZ(t *testing.T) {
	tests := []struct {
		name     string
		key1     string
		key2     string
		expected bool
	}{
		// Allow all
		{"Allow all roles", authorization.Roles()[0], "*", true},
		{"Allow all collections", authorization.CollectionsMetadata()[0], "*", true},
		{"Allow all collections with ABC", authorization.CollectionsMetadata("ABC")[0], "*", true},
		{"Allow all shards", authorization.ShardsMetadata("")[0], "*", true},
		{"Allow all shards with ABC", authorization.ShardsMetadata("ABC", "ABC")[0], "*", true},
		{"Allow all objects", authorization.Objects("", ""), "*", true},
		{"Allow all objects with Tenant1", authorization.Objects("", "Tenant1"), "*", true},
		{"Allow all tenants", authorization.ShardsMetadata("")[0], "*", true},
		{"Allow all tenants with ABC", authorization.ShardsMetadata("ABC", "ABC")[0], "*", true},

		// Class level
		{"Class level collections ABC", authorization.CollectionsMetadata("ABC")[0], conv.CasbinSchema("*", "#"), true},
		{"Class level shards ABC", authorization.ShardsMetadata("ABC")[0], conv.CasbinSchema("*", "*"), true},
		{"Class level collections ABC exact", authorization.CollectionsMetadata("ABC")[0], conv.CasbinSchema("ABC", "#"), true},
		{"Class level collections Class1 exact", authorization.CollectionsMetadata("Class1")[0], conv.CasbinSchema("Class1", "#"), true},
		{"Class level collections Class2 mismatch", authorization.CollectionsMetadata("Class2")[0], conv.CasbinSchema("Class1", "#"), false},
		{"Class level shards ABC TenantX", authorization.ShardsMetadata("ABC", "TenantX")[0], conv.CasbinSchema("ABC", ""), true},
		{"Class level objects ABC TenantX", authorization.Objects("ABC", "TenantX"), conv.CasbinData("ABC", "*"), true},
		{"Class level tenant ABC TenantX", authorization.ShardsMetadata("ABC", "TenantX")[0], conv.CasbinSchema("ABC", ""), true},

		// Tenants level
		{"Tenants level shards", authorization.ShardsMetadata("")[0], conv.CasbinSchema("*", "*"), true},
		{"Tenants level shards ABC Tenant1", authorization.ShardsMetadata("ABC", "Tenant1")[0], conv.CasbinSchema("*", "*"), true},
		{"Tenants level shards Class1 Tenant1", authorization.ShardsMetadata("Class1", "Tenant1")[0], conv.CasbinSchema("*", "Tenant1"), true},
		{"Tenants level objects Class1 Tenant1", authorization.Objects("Class1", "Tenant1"), conv.CasbinData("*", "Tenant1"), true},
		{"Tenants level shards Class1 Tenant2 mismatch", authorization.ShardsMetadata("Class1", "Tenant2")[0], conv.CasbinSchema("*", "Tenant1"), false},
		{"Tenants level shards Class1 Tenant2 mismatch 2", authorization.ShardsMetadata("Class1", "Tenant2")[0], conv.CasbinSchema("Class2", "Tenant1"), false},
		{"Tenants level shards mismatch", authorization.ShardsMetadata("")[0], conv.CasbinSchema("Class1", ""), false},
		{"Tenants level collections Class1", authorization.CollectionsMetadata("Class1")[0], conv.CasbinSchema("Class1", "#"), true},
		{"Tenants level shards Class1 tenant1", authorization.ShardsMetadata("Class1", "tenant1")[0], conv.CasbinSchema("Class1", ""), true},

		// Objects level (object segment is always wildcarded)
		{"Objects level all", authorization.Objects("", ""), conv.CasbinData(".*", ".*"), true},
		{"Objects level ABC Tenant1 wildcard", authorization.Objects("ABC", "Tenant1"), conv.CasbinData("*", "*"), true},
		{"Objects level ABC Tenant1 exact", authorization.Objects("ABC", "Tenant1"), conv.CasbinData("*", "Tenant1"), true},
		{"Objects level ABC Tenant1 exact collection", authorization.Objects("ABC", "Tenant1"), conv.CasbinData("ABC", "Tenant1"), true},
		{"Objects level ABCD Tenant1 mismatch", authorization.Objects("ABCD", "Tenant1"), conv.CasbinData("ABC", "Tenant1"), false},
		{"Objects level ABC bar", authorization.Objects("ABC", "bar"), conv.CasbinData("*", "bar"), true},

		// Tenants
		{"Tenants level tenant", authorization.ShardsMetadata("")[0], conv.CasbinSchema("*", "*"), true},
		{"Tenants level tenant ABC Tenant1", authorization.ShardsMetadata("ABC", "Tenant1")[0], conv.CasbinSchema("*", "*"), true},
		{"Tenants level tenant Class1 Tenant1", authorization.ShardsMetadata("Class1", "Tenant1")[0], conv.CasbinSchema("*", "Tenant1"), true},
		{"Tenants level objects Class1 Tenant1", authorization.Objects("Class1", "Tenant1"), conv.CasbinData("*", "Tenant1"), true},
		{"Tenants level tenant Class1 Tenant2 mismatch", authorization.ShardsMetadata("Class1", "Tenant2")[0], conv.CasbinSchema("*", "Tenant1"), false},
		{"Tenants level tenant Class1 Tenant2 mismatch 2", authorization.ShardsMetadata("Class1", "Tenant2")[0], conv.CasbinSchema("Class2", "Tenant1"), false},
		{"Tenants level tenant mismatch", authorization.ShardsMetadata("")[0], conv.CasbinSchema("Class1", ""), false},
		{"Tenants level collections Class1", authorization.ShardsMetadata("Class1")[0], conv.CasbinSchema("Class1", ""), true},
		{"Tenants level tenant Class1 tenant1", authorization.ShardsMetadata("Class1", "tenant1")[0], conv.CasbinSchema("Class1", ""), true},

		// Regex
		{"Regex collections ABCD", authorization.CollectionsMetadata("ABCD")[0], conv.CasbinSchema("ABC", "#"), false},
		{"Regex shards ABC", authorization.ShardsMetadata("ABC", "")[0], conv.CasbinSchema("ABC", ""), true},
		{"Regex objects ABC", authorization.Objects("ABC", ""), conv.CasbinData("ABC", "*"), true},
		{"Regex objects ABCD mismatch", authorization.Objects("ABCD", ""), conv.CasbinData("ABC", "*"), false},
		{"Regex objects ABCD wildcard", authorization.Objects("ABCD", ""), conv.CasbinData("ABC.*", "*"), true},
		{"Regex objects BCD mismatch", authorization.Objects("BCD", ""), conv.CasbinData("ABC", "*"), false},
		{"Regex tenant ABC", authorization.ShardsMetadata("ABC", "")[0], conv.CasbinSchema("ABC", ""), true},

		{"Regex collections ABC wildcard", authorization.CollectionsMetadata("ABC")[0], conv.CasbinSchema("ABC*", "#"), true},
		{"Regex collections ABCD wildcard", authorization.CollectionsMetadata("ABCD")[0], conv.CasbinSchema("ABC*", "#"), true},

		// ShardsMetadata read on collections level permissions
		{"ShardsMetadata read on collections level ABC", authorization.ShardsMetadata("ABC")[0], conv.CasbinSchema("ABC", ""), true},

		// some other cases
		{"Mismatched collection", authorization.CollectionsMetadata("Class1")[0], conv.CasbinSchema("Class2", "#"), false},
		{"Mismatched shard", authorization.ShardsMetadata("Class1", "Shard1")[0], conv.CasbinSchema("Class1", "Shard2"), false},
		{"Partial match role", authorization.Roles("anotherRole")[0], conv.CasbinRoles("ro*"), false},
		{"Partial match role", authorization.Roles("role")[0], conv.CasbinRoles("ro*"), true},
		{"Partial match collection", authorization.CollectionsMetadata("Class1")[0], conv.CasbinSchema("Cla*", "#"), true},
		{"Partial match shard", authorization.ShardsMetadata("Class1", "Shard1")[0], conv.CasbinSchema("Class1", "Sha*"), true},
		{"Objects match collection and shard", authorization.Objects("Class1", "Shard1"), conv.CasbinData("Class1", "Shard1"), true},
		{"Objects wildcard does not match extended object identifier", authorization.Objects("Class1", "Shard1"), "data/collections/Class1/shards/Shard1/objects/Object1!", false},
		{"Mismatched tenant", authorization.ShardsMetadata("Class1", "Tenant1")[0], conv.CasbinSchema("Class1", "Tenant2"), false},

		{"Collection check vs all shards", authorization.CollectionsMetadata("Class1")[0], conv.CasbinSchema("Class1", "*"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testKeyMatch5(t, tt.key1, tt.key2, tt.expected)
		})
	}
}

func TestKeyMatchTenant(t *testing.T) {
	tests := []struct {
		name     string
		key1     string
		key2     string
		expected bool
	}{
		// Tenant specific patterns
		{
			"Tenant specific path should not match wildcard",
			"schema/collections/Class1/shards/#",
			"schema/collections/Class1/shards/.*",
			false,
		},
		{
			"Tenant specific path should match exact #",
			"schema/collections/Class1/shards/#",
			"schema/collections/Class1/shards/#",
			true,
		},
		{
			"Regular shard should match wildcard",
			"schema/collections/Class1/shards/shard-1",
			"schema/collections/Class1/shards/.*",
			true,
		},
		{
			"Regular shard should not match tenant specific",
			"schema/collections/Class1/shards/shard-1",
			"schema/collections/Class1/shards/#",
			false,
		},
		// Every tenant pattern below also matches the text "#"; none is a
		// collection-level grant.
		{"Tenant specific path should not match any tenant pattern", "schema/collections/Class1/shards/#", "schema/collections/Class1/shards/.+", false},
		{"Tenant specific path should not match a single-character tenant", "schema/collections/Class1/shards/#", "schema/collections/Class1/shards/.", false},
		{"Tenant specific path should not match an escaped #", "schema/collections/Class1/shards/#", `schema/collections/Class1/shards/\x23`, false},
		{"Tenant specific path should not match a grouped wildcard", "schema/collections/Class1/shards/#", "schema/collections/Class1/shards/(.*)", false},
		{"Tenant specific path should not match an alternation", "schema/collections/Class1/shards/#", "schema/collections/Class1/shards/(a|.)", false},
		{"Tenant specific path should match root's wildcard", "schema/collections/Class1/shards/#", "*", true},
		{"Tenant specific path should match a policy without a shards segment", "schema/collections/Class1/shards/#", "schema/collections/.*", true},
		{"Regular shard should match a tenant pattern", "schema/collections/Class1/shards/shard-1", "schema/collections/Class1/shards/.+", true},
		{"A user id with a shards segment is not a tenant", "users/team/shards/#", "users/team/shards/.+", true},
		{"A group id with a shards segment is not a tenant", "groups/oidc/team/shards/#", "groups/oidc/team/shards/.*", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := namespaceAwareMatcher(tt.key1, tt.key2, "")
			if result != tt.expected {
				t.Errorf("namespaceAwareMatcher(%s, %s, %q) = %v; want %v", tt.key1, tt.key2, "", result, tt.expected)
			}
		})
	}
}

func testNamespaceAwareMatcher(t *testing.T, reqObj, polObj, ns string, expected bool) {
	t.Helper()
	if got := namespaceAwareMatcher(reqObj, polObj, ns); got != expected {
		t.Errorf("namespaceAwareMatcher(%q, %q, %q) = %v; want %v", reqObj, polObj, ns, got, expected)
	}
}

func TestNamespaceAwareMatcher(t *testing.T) {
	tests := []struct {
		name     string
		reqObj   string
		polObj   string
		ns       string
		expected bool
	}{
		{
			"empty ns, qualified request, unqualified Movies* policy → match (any-ns widen)",
			"schema/collections/customer2:MoviesArchive/shards/#",
			conv.CasbinSchema("Movies*", "#"),
			"",
			true,
		},
		{
			"ns=customer1, in-ns request, unqualified Movies* policy → match (fixed-ns specialize)",
			"schema/collections/customer1:MoviesArchive/shards/#",
			conv.CasbinSchema("Movies*", "#"),
			"customer1",
			true,
		},
		{
			"ns=customer1, cross-ns request, unqualified Movies* policy → mismatch (cross-ns deny)",
			"schema/collections/customer2:MoviesArchive/shards/#",
			conv.CasbinSchema("Movies*", "#"),
			"customer1",
			false,
		},
		{
			"empty ns, qualified request, wildcard policy → match (any-ns widen)",
			"schema/collections/customer1:Movies/shards/#",
			conv.CasbinSchema("*", "#"),
			"",
			true,
		},
		{
			"ns=customer1, in-ns request, wildcard policy → match (fixed-ns specialize)",
			"schema/collections/customer1:Movies/shards/#",
			conv.CasbinSchema("*", "#"),
			"customer1",
			true,
		},
		{
			"ns=customer1, cross-ns request, wildcard policy → mismatch",
			"schema/collections/customer2:Movies/shards/#",
			conv.CasbinSchema("*", "#"),
			"customer1",
			false,
		},
		{
			"ns=customer1, in-ns request, exact-name unqualified policy → match",
			"schema/collections/customer1:Movies/shards/#",
			conv.CasbinSchema("Movies", "#"),
			"customer1",
			true,
		},
		{
			"ns=customer1, in-ns Films request, exact-name Movies policy → mismatch",
			"schema/collections/customer1:Films/shards/#",
			conv.CasbinSchema("Movies", "#"),
			"customer1",
			false,
		},
		{
			"ns=customer1, qualified policy customer1:Movies → match",
			"schema/collections/customer1:Movies/shards/#",
			conv.CasbinSchema("customer1:Movies", "#"),
			"customer1",
			true,
		},
		{
			"ns=customer1, qualified policy customer2:Movies → mismatch (cross-ns guard)",
			"schema/collections/customer1:Movies/shards/#",
			conv.CasbinSchema("customer2:Movies", "#"),
			"customer1",
			false,
		},
		{
			"ns=customer1, data path, unqualified Movies* policy → match",
			"data/collections/customer1:Movies/shards/Tenant1/objects/obj-1",
			conv.CasbinData("Movies*", "*"),
			"customer1",
			true,
		},
		{
			"ns=customer1, alias path with qualified col+alias, unqualified Movies/Films policy → match (both segments specialize)",
			"aliases/collections/customer1:Movies/aliases/customer1:Films",
			conv.CasbinAliases("Movies", "Films"),
			"customer1",
			true,
		},
		{
			"empty ns, any-collection alias request, any-collection policy → match",
			"aliases/collections/*/aliases/Films",
			conv.CasbinAliases("*", "Fil*"),
			"",
			true,
		},
		{
			"empty ns, any-collection alias request, single-collection policy → mismatch",
			"aliases/collections/*/aliases/Films",
			conv.CasbinAliases("Movies", "*"),
			"",
			false,
		},
		{
			"ns=customer1, in-ns any-collection alias request, any-collection policy → match",
			"aliases/collections/customer1:*/aliases/customer1:Films",
			conv.CasbinAliases("*", "Fil*"),
			"customer1",
			true,
		},
		{
			"ns=customer1, in-ns any-collection alias request, single-collection policy → mismatch",
			"aliases/collections/customer1:*/aliases/customer1:Films",
			conv.CasbinAliases("Movies", "*"),
			"customer1",
			false,
		},
		{
			"ns=customer1, cross-ns any-collection alias request, any-collection policy → mismatch",
			"aliases/collections/customer2:*/aliases/customer2:Films",
			conv.CasbinAliases("*", "*"),
			"customer1",
			false,
		},
		{
			"empty ns, qualified any-collection alias request, any-collection policy → match (any-ns widen)",
			"aliases/collections/customer1:*/aliases/customer1:Films",
			conv.CasbinAliases("*", "*"),
			"",
			true,
		},
		{
			"ns=customer1, /shards/# request, /shards/.* policy → mismatch (carve-out)",
			"schema/collections/customer1:Movies/shards/#",
			conv.CasbinSchema("Movies", ""),
			"customer1",
			false,
		},
		{
			"empty ns, unqualified request, unqualified policy → passthrough match",
			"schema/collections/Movies/shards/#",
			conv.CasbinSchema("Movies", "#"),
			"",
			true,
		},
		{
			"empty ns, qualified request, exact unqualified policy → match (any-ns widen exact)",
			"schema/collections/customer1:Movies/shards/#",
			conv.CasbinSchema("Movies", "#"),
			"",
			true,
		},
		{
			"empty ns, qualified customer2 request, qualified customer1 policy → mismatch (qualified policy stays fixed)",
			"schema/collections/customer2:Movies/shards/#",
			conv.CasbinSchema("customer1:Movies", "#"),
			"",
			false,
		},
		// users/<id> — terminal namespace-bearing shape.
		{
			"ns=customer1, in-ns user, users/.* policy → match (specialize)",
			"users/customer1:bob",
			"users/.*",
			"customer1",
			true,
		},
		{
			"ns=customer1, cross-ns user, users/.* policy → mismatch (cross-ns deny)",
			"users/customer2:bob",
			"users/.*",
			"customer1",
			false,
		},
		{
			"ns=customer1, exact qualified user policy → match",
			"users/customer1:bob",
			"users/customer1:bob",
			"customer1",
			true,
		},
		{
			"empty ns, qualified user, wildcard policy → match (any-ns widen)",
			"users/customer1:bob",
			"*",
			"",
			true,
		},
		{
			"empty ns, qualified user, users/.* policy → match (any-ns widen)",
			"users/customer1:bob",
			"users/.*",
			"",
			true,
		},
		{
			"empty ns, qualified user, literal users/* policy → match (/* normalized)",
			"users/customer1:bob",
			"users/*",
			"",
			true,
		},
		{
			"empty ns, unqualified user, users/.* policy → passthrough match",
			"users/bob",
			"users/.*",
			"",
			true,
		},
		// roles/<id> — terminal namespace-bearing shape (mirrors users/<id>).
		{
			"ns=customer1, in-ns role, roles/.* policy → match (specialize)",
			"roles/customer1:editor",
			"roles/.*",
			"customer1",
			true,
		},
		{
			"ns=customer1, unqualified role request, roles/.* policy → mismatch (specialized away)",
			"roles/editor",
			"roles/.*",
			"customer1",
			false,
		},
		{
			"ns=customer1, cross-ns role, roles/.* policy → mismatch (cross-ns deny)",
			"roles/customer2:editor",
			"roles/.*",
			"customer1",
			false,
		},
		{
			"ns=customer1, exact qualified role policy → match",
			"roles/customer1:editor",
			"roles/customer1:editor",
			"customer1",
			true,
		},
		{
			"empty ns, qualified role, roles/.* policy → match (any-ns widen)",
			"roles/customer1:editor",
			"roles/.*",
			"",
			true,
		},
		{
			"empty ns, qualified role, literal roles/* policy → match (/* normalized)",
			"roles/customer1:editor",
			"roles/*",
			"",
			true,
		},
		{
			"empty ns, unqualified role, roles/.* policy → passthrough match (operator unchanged)",
			"roles/editor",
			"roles/.*",
			"",
			true,
		},
		{
			"ns=customer1, cross-ns data request, bare * policy → mismatch (no rewrite, denied)",
			authorization.Objects("customer2:Movies", "t1"),
			"*",
			"customer1",
			false,
		},
		{
			"ns=customer1, mcp request, bare * policy → match (namespaceFreeResource)",
			authorization.Mcp(),
			"*",
			"customer1",
			true,
		},
		{
			"ns=customer1, mcp cover request, mcp policy → match",
			authorization.Mcp() + coverSuffix,
			"mcp",
			"customer1",
			true,
		},
		{
			"ns=customer1, mcp cover request, bare * policy → match",
			authorization.Mcp() + coverSuffix,
			"*",
			"customer1",
			true,
		},
		{
			"ns=customer1, operator-only cover request, bare * policy → mismatch",
			authorization.Backups("Movies")[0] + coverSuffix,
			"*",
			"customer1",
			false,
		},
		{
			"ns=customer1, own data cover request, unqualified policy → match",
			authorization.Objects("customer1:.*", ".*") + coverSuffix,
			"data/collections/.*/shards/.*/objects/.*",
			"customer1",
			true,
		},
		{
			"ns=customer1, cross-ns data cover request, unqualified policy → mismatch",
			authorization.Objects("customer2:.*", ".*") + coverSuffix,
			"data/collections/.*/shards/.*/objects/.*",
			"customer1",
			false,
		},
		{
			"empty ns, qualified role cover request, roles/.* policy → match",
			"roles/customer1:.*" + coverSuffix,
			"roles/.*",
			"",
			true,
		},
		{
			"empty ns, qualified backups/users cover request, same-prefix policy → match",
			"backups/users/ns1:a.*" + coverSuffix,
			"backups/users/ns1:.*",
			"",
			true,
		},
		{
			"empty ns, qualified backups/users cover request, .+ policy → mismatch",
			"backups/users/ns1:a.*" + coverSuffix,
			"backups/users/ns1:.+",
			"",
			false,
		},
		{
			"empty ns, qualified backups/roles cover request, same-prefix policy → match",
			"backups/roles/ns1:a.*" + coverSuffix,
			"backups/roles/ns1:.*",
			"",
			true,
		},
		{
			"empty ns, qualified backups/roles cover request, .+ policy → mismatch",
			"backups/roles/ns1:a.*" + coverSuffix,
			"backups/roles/ns1:.+",
			"",
			false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testNamespaceAwareMatcher(t, tt.reqObj, tt.polObj, tt.ns, tt.expected)
		})
	}
}

// TestNamespaceAwareMatcher_ColonBearingGlobalUser: a global caller (ns == "")
// may carry a user id containing ':'. The matcher must match users/<id>
// literally — else such ids are falsely denied a wildcard grant, or falsely
// matched against a grant to a different user.
func TestNamespaceAwareMatcher_ColonBearingGlobalUser(t *testing.T) {
	tests := []struct {
		name     string
		reqObj   string
		polObj   string
		ns       string
		expected bool
	}{
		{
			"baseline: no colon, wildcard grant → allow",
			"users/alice", "users/.*", "", true,
		},
		{
			"colon in id must not break a wildcard grant → allow",
			"users/urn:foo", "users/.*", "", true,
		},
		{
			"leading colon must not break a wildcard grant → allow",
			"users/:foo", "users/.*", "", true,
		},
		{
			"trailing colon must not break a wildcard grant → allow",
			"users/foo:", "users/.*", "", true,
		},
		{
			"multi-colon id must not break a wildcard grant → allow",
			"users/a:b:c", "users/.*", "", true,
		},
		{
			"literal /* wildcard normalizes and still matches colon id → allow",
			"users/customer1:alice", "users/*", "", true,
		},
		{
			"root's bare * grant still matches colon id → allow",
			"users/customer1:alice", "*", "", true,
		},
		{
			"narrower grant to user 'a' must NOT widen to id 'x:a' → deny",
			"users/x:a", "users/a", "", false,
		},
		{
			"narrower grant to user 'alice' must NOT widen to id 'customer1:alice' → deny",
			"users/customer1:alice", "users/alice", "", false,
		},
		{
			"exact-match grant to a colon id → allow",
			"users/customer1:alice", "users/customer1:alice", "", true,
		},
		{
			"namespaced caller still specializes a relative user grant → allow",
			"users/customer1:alice", "users/alice", "customer1", true,
		},
		{
			"namespaced caller is denied a cross-namespace user → deny",
			"users/customer2:alice", "users/alice", "customer1", false,
		},
		{
			"colon in a group name is opaque too: exact grant → allow",
			"groups/oidc/team:eng", "groups/oidc/team:eng", "", true,
		},
		{
			"colon in a group name must not widen to a different group → deny",
			"groups/oidc/team:eng", "groups/oidc/team:other", "", false,
		},
		{
			"regression guard: collection widening for a global caller still works → allow",
			"schema/collections/customer1:Movies/shards/#", conv.CasbinSchema("Movies*", "#"), "", true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testNamespaceAwareMatcher(t, tt.reqObj, tt.polObj, tt.ns, tt.expected)
		})
	}
}

// TestNamespaceAwareMatcherGate locks the namespacesEnabled gate: on
// namespace-disabled clusters the matcher must not parse ':' as a namespace
// prefix, because an OIDC username may legitimately contain ':' there
// (oidc/middleware.go rejects ':' only when namespaces are enabled).
func TestNamespaceAwareMatcherGate(t *testing.T) {
	call := func(namespacesEnabled bool, reqObj, polObj, ns string) bool {
		t.Helper()
		got, err := makeNamespaceAwareMatcherFunc(namespacesEnabled)(reqObj, polObj, ns)
		require.NoError(t, err)
		return got.(bool)
	}

	// NS-disabled: a grant to user "a" must NOT broaden to OIDC user "x:a".
	assert.False(t, call(false, "users/x:a", "users/a", ""),
		"NS-disabled: grant to user 'a' must not match OIDC user 'x:a'")
	assert.True(t, call(false, "users/bob", "users/.*", ""),
		"NS-disabled: plain wildcard match still works")
	assert.True(t, call(false, "schema/collections/Movies/shards/#", conv.CasbinSchema("Movies", "#"), ""),
		"NS-disabled: collection matching unchanged")

	// NS-enabled global caller (ns == "") matches user ids literally: a grant to
	// "a" must not widen to OIDC user "x:a".
	assert.False(t, namespaceAwareMatcher("users/x:a", "users/a", ""),
		"NS-enabled global caller: grant to user 'a' must not match OIDC user 'x:a'")

	// NS-disabled: roles/ mirrors users/ — grant to 'foo' must not match 'x:foo'.
	assert.False(t, call(false, "roles/x:foo", "roles/foo", ""),
		"NS-disabled: grant to role 'foo' must not match 'x:foo'")
	assert.True(t, call(false, "roles/editor", "roles/.*", ""),
		"NS-disabled: plain wildcard role match still works")

	// NS-enabled: the gate delegates to the namespace-aware core.
	assert.True(t, call(true, "users/customer1:bob", "users/.*", "customer1"),
		"NS-enabled: users/.* specializes to the caller's namespace")
	assert.False(t, call(true, "users/customer2:bob", "users/.*", "customer1"),
		"NS-enabled: cross-namespace user access denied")
	// Operator-only domains are denied to namespaced callers (ns != "") even
	// when a delegated role's wildcard policy would otherwise match, but stay
	// reachable for the global caller (ns == "").
	for _, dom := range []string{"backups", "nodes", "replicate", "cluster", "namespaces", "groups"} {
		req := dom + "/anything"
		assert.False(t, namespaceAwareMatcher(req, dom+"/.*", "customer1"),
			"namespaced caller must be denied operator-only domain %q", dom)
		assert.True(t, namespaceAwareMatcher(req, dom+"/.*", ""),
			"global caller must reach operator-only domain %q", dom)
	}
	// Groups are global, not namespace-bearing: a namespaced caller must not
	// match a groups/ policy even when the group id itself carries a ':'.
	assert.False(t, namespaceAwareMatcher("groups/oidc/customer1:admins", "groups/.*", "customer1"),
		"namespaced caller must be denied groups/ even for a colon-bearing group id")

	// roles is namespace-bearing via qualified names, so the gate must not
	// blanket-deny it for namespaced callers.
	assert.True(t, call(true, "roles/customer1:editor", "roles/.*", "customer1"),
		"NS-enabled: roles/.* specializes to the caller's namespace")
	assert.False(t, call(true, "roles/customer2:editor", "roles/.*", "customer1"),
		"NS-enabled: cross-namespace role access denied")
}

// TestRewritePolicy asserts the exact rewritten string for representative
// schema/data/aliases shapes and the cross-namespace deny path on both the
// collection and alias segment.
func TestRewritePolicy(t *testing.T) {
	tests := []struct {
		name     string
		policy   string
		prefix   string
		fixedNs  bool
		wantOK   bool
		wantText string
	}{
		{
			name:     "schema path, fixed-ns specialize, unqualified col",
			policy:   "schema/collections/Movies.*/shards/#",
			prefix:   "customer1:",
			fixedNs:  true,
			wantOK:   true,
			wantText: "schema/collections/customer1:Movies.*/shards/#",
		},
		{
			name:     "data path, fixed-ns specialize, unqualified col",
			policy:   "data/collections/Movies.*/shards/.*/objects/.*",
			prefix:   "customer1:",
			fixedNs:  true,
			wantOK:   true,
			wantText: "data/collections/customer1:Movies.*/shards/.*/objects/.*",
		},
		{
			name:     "data path, any-ns widen, unqualified col",
			policy:   "data/collections/Movies.*/shards/.*/objects/.*",
			prefix:   anyNamespacePattern,
			fixedNs:  false,
			wantOK:   true,
			wantText: "data/collections/[^/:]+:Movies.*/shards/.*/objects/.*",
		},
		{
			name:     "schema path, any-ns widen, unqualified col",
			policy:   "schema/collections/Movies.*/shards/#",
			prefix:   anyNamespacePattern,
			fixedNs:  false,
			wantOK:   true,
			wantText: "schema/collections/[^/:]+:Movies.*/shards/#",
		},
		{
			name:     "schema path, fixed-ns, already-qualified matching col → policy unchanged",
			policy:   "schema/collections/customer1:Movies/shards/#",
			prefix:   "customer1:",
			fixedNs:  true,
			wantOK:   true,
			wantText: "schema/collections/customer1:Movies/shards/#",
		},
		{
			name:    "schema path, fixed-ns, already-qualified mismatching col → cross-NS deny",
			policy:  "schema/collections/customer2:Movies/shards/#",
			prefix:  "customer1:",
			fixedNs: true,
			wantOK:  false,
		},
		{
			name:     "aliases path, fixed-ns specialize, both segs unqualified",
			policy:   "aliases/collections/Movies/aliases/Films",
			prefix:   "customer1:",
			fixedNs:  true,
			wantOK:   true,
			wantText: "aliases/collections/customer1:Movies/aliases/customer1:Films",
		},
		{
			name:     "aliases path, any-ns widen, both segs unqualified",
			policy:   "aliases/collections/Movies/aliases/Films",
			prefix:   anyNamespacePattern,
			fixedNs:  false,
			wantOK:   true,
			wantText: "aliases/collections/[^/:]+:Movies/aliases/[^/:]+:Films",
		},
		{
			name:    "aliases path, fixed-ns, qualified alias names different NS → cross-NS deny on second segment",
			policy:  "aliases/collections/customer1:Movies/aliases/customer2:Films",
			prefix:  "customer1:",
			fixedNs: true,
			wantOK:  false,
		},
		{
			name:     "roles path, fixed-ns specialize, unqualified role",
			policy:   "roles/.*",
			prefix:   "customer1:",
			fixedNs:  true,
			wantOK:   true,
			wantText: "roles/customer1:.*",
		},
		{
			name:     "roles path, fixed-ns, already-qualified matching role → policy unchanged",
			policy:   "roles/customer1:editor",
			prefix:   "customer1:",
			fixedNs:  true,
			wantOK:   true,
			wantText: "roles/customer1:editor",
		},
		{
			name:    "roles path, fixed-ns, already-qualified mismatching role → cross-NS deny",
			policy:  "roles/customer2:editor",
			prefix:  "customer1:",
			fixedNs: true,
			wantOK:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, colEnd, _ := namespacing.FindNamespaceSegments(tt.policy); colEnd == 0 {
				t.Fatalf("test setup: %q is not namespaceable", tt.policy)
			}
			got, ok := rewritePolicy(tt.policy, tt.prefix, tt.fixedNs)
			if ok != tt.wantOK {
				t.Fatalf("rewritePolicy ok = %v; want %v (got=%q)", ok, tt.wantOK, got)
			}
			if ok && got != tt.wantText {
				t.Errorf("rewritePolicy = %q; want %q", got, tt.wantText)
			}
		})
	}
}

// freshPolicyDir creates a per-test rbac storage directory.
func freshPolicyDir(t *testing.T) string {
	t.Helper()
	tmp, err := os.MkdirTemp("", "rbac-init-*")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(tmp) })
	return tmp
}

func mustNew(t *testing.T, conf rbacconf.Config, authNconf config.Authentication, namespacesEnabled bool) *Manager {
	t.Helper()
	logger, _ := test.NewNullLogger()
	m, err := New(freshPolicyDir(t), conf, authNconf, namespacesEnabled, nil, logger, logger)
	require.NoError(t, err)
	return m
}

// restartFrom stands in for a node restart. Init restores nothing a running
// node wrote, so the state comes back the way RAFT brings it: restarted, built
// on a fresh dir, restores a snapshot of m.
func restartFrom(t *testing.T, m, restarted *Manager) *Manager {
	t.Helper()
	blob, err := m.Snapshot()
	require.NoError(t, err)
	require.NoError(t, restarted.RestoreRaftSnapshot(blob))
	return restarted
}

// rolePolicies returns the resource/verb/domain rows currently registered for
// roleName.
func rolePolicies(t *testing.T, m *Manager, roleName string) [][]string {
	t.Helper()
	rows, err := m.casbin.GetFilteredNamedPolicy("p", 0, conv.PrefixRoleName(roleName))
	require.NoError(t, err)
	return rows
}

// roleHasResourceVerb reports whether roleName has any policy with a
// matching resource pattern and verb.
func roleHasResourceVerb(rows [][]string, resourceContains, verb string) bool {
	for _, r := range rows {
		if strings.Contains(r[1], resourceContains) && r[2] == verb {
			return true
		}
	}
	return false
}

// TestApplyPredefinedRoles_NamespacesEnabled_AdminViewerNarrowed asserts
// admin/viewer on NS-enabled clusters cover only collections/data/tenants/
// aliases plus MCP, user CRUD + assign/revoke, and MATCH-scoped roles
// management (admin CRUD, viewer READ).
func TestApplyPredefinedRoles_NamespacesEnabled_AdminViewerNarrowed(t *testing.T) {
	dir := freshPolicyDir(t)
	conf := rbacconf.Config{Enabled: true}
	enforcer, err := Init(conf, dir, config.Authentication{}, true, discardLogger())
	require.NoError(t, err)
	require.NotNil(t, enforcer)

	m := &Manager{casbin: enforcer, namespacesEnabled: true}

	adminRows := rolePolicies(t, m, authorization.Admin)
	viewerRows := rolePolicies(t, m, authorization.Viewer)
	rootRows := rolePolicies(t, m, authorization.Root)
	readOnlyRows := rolePolicies(t, m, authorization.ReadOnly)

	// admin: must contain CRUD over schema/data/aliases plus MCP, user CRUD +
	// assign/revoke, and roles CRUD at MATCH scope; tenant rows share the schema
	// domain. No backups/replicate/cluster/nodes/groups/namespaces.
	assert.True(t, roleHasResourceVerb(adminRows, "schema/collections/", authorization.CREATE))
	assert.True(t, roleHasResourceVerb(adminRows, "schema/collections/", authorization.READ))
	assert.True(t, roleHasResourceVerb(adminRows, "schema/collections/", authorization.UPDATE))
	assert.True(t, roleHasResourceVerb(adminRows, "schema/collections/", authorization.DELETE))
	assert.True(t, roleHasResourceVerb(adminRows, "data/collections/", authorization.READ))
	assert.True(t, roleHasResourceVerb(adminRows, "aliases/collections/", authorization.READ))
	assert.True(t, roleHasResourceVerb(adminRows, conv.CasbinMcp(), authorization.CREATE))
	assert.True(t, roleHasResourceVerb(adminRows, conv.CasbinMcp(), authorization.READ))
	assert.True(t, roleHasResourceVerb(adminRows, conv.CasbinMcp(), authorization.UPDATE))
	assert.True(t, roleHasResourceVerb(adminRows, "users/", authorization.CREATE))
	assert.True(t, roleHasResourceVerb(adminRows, "users/", authorization.READ))
	assert.True(t, roleHasResourceVerb(adminRows, "users/", authorization.UPDATE))
	assert.True(t, roleHasResourceVerb(adminRows, "users/", authorization.DELETE))
	for _, prohibited := range []string{
		"backups/", "cluster/", "nodes/", "groups/", "namespaces/", "replicate/",
	} {
		for _, row := range adminRows {
			assert.NotContains(t, row[1], prohibited, "admin (NS-enabled) must not have policy on %s domain", prohibited)
		}
	}
	// AssignAndRevokeUsers (verb "A" on users/) is included.
	assert.True(t, roleHasResourceVerb(adminRows, "users/", authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE),
		"admin (NS-enabled) must have assign_and_revoke_users")
	// roles management is included, but only at MATCH scope — never ALL.
	for _, verb := range []string{authorization.CREATE, authorization.READ, authorization.UPDATE, authorization.DELETE} {
		assert.True(t, roleHasResourceVerb(adminRows, "roles/", authorization.VerbWithScope(verb, authorization.ROLE_SCOPE_MATCH)),
			"admin (NS-enabled) must have roles %s at MATCH scope", verb)
		assert.False(t, roleHasResourceVerb(adminRows, "roles/", authorization.VerbWithScope(verb, authorization.ROLE_SCOPE_ALL)),
			"admin (NS-enabled) must not have ALL-scoped roles %s", verb)
	}

	// viewer: read-only over the same domains, no write verbs. MCP, users and
	// roles are included as READ only (roles READ is MATCH-scoped).
	for _, row := range viewerRows {
		base, _, _ := strings.Cut(row[2], "_")
		assert.Equal(t, authorization.READ, base, "viewer (NS-enabled) must only have READ verb (any scope)")
	}
	assert.True(t, roleHasResourceVerb(viewerRows, "schema/collections/", authorization.READ))
	assert.True(t, roleHasResourceVerb(viewerRows, "data/collections/", authorization.READ))
	assert.True(t, roleHasResourceVerb(viewerRows, conv.CasbinMcp(), authorization.READ))
	assert.True(t, roleHasResourceVerb(viewerRows, "users/", authorization.READ))
	assert.True(t, roleHasResourceVerb(viewerRows, "roles/", authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_MATCH)),
		"viewer (NS-enabled) must have roles READ at MATCH scope")

	// root and read-only keep wildcard cluster-wide policies.
	require.Len(t, rootRows, 1)
	assert.Equal(t, []string{conv.PrefixRoleName(authorization.Root), "*", conv.VALID_VERBS, "*"}, rootRows[0])
	require.Len(t, readOnlyRows, 1)
	assert.Equal(t, []string{conv.PrefixRoleName(authorization.ReadOnly), "*", authorization.READ, "*"}, readOnlyRows[0])
}

// TestApplyPredefinedRoles_RestartSurvivesAPIAssignment_NSDisabled is the
// NS-disabled control: the policy wipe-and-rebuild on every Init must not
// touch user→role groupings created via the API.
func TestApplyPredefinedRoles_RestartSurvivesAPIAssignment_NSDisabled(t *testing.T) {
	dir := freshPolicyDir(t)
	conf := rbacconf.Config{Enabled: true}

	enforcer, err := Init(conf, dir, config.Authentication{}, false, discardLogger())
	require.NoError(t, err)

	// API-assign admin to a DB user.
	user := conv.UserNameWithTypeFromId("alice", authentication.AuthTypeDb)
	_, err = enforcer.AddRoleForUser(user, conv.PrefixRoleName(authorization.Admin))
	require.NoError(t, err)

	restarted := restartFrom(t, &Manager{casbin: enforcer}, mustNew(t, conf, config.Authentication{}, false))

	roles, err := restarted.casbin.GetRolesForUser(user)
	require.NoError(t, err)
	assert.Contains(t, roles, conv.PrefixRoleName(authorization.Admin),
		"API-assigned admin grouping must survive restart on NS-disabled")
}

// TestApplyPredefinedRoles_RestartSurvivesAPIAssignment_NSEnabledAdmin
// asserts an API-assigned admin survives restart on NS-enabled clusters,
// and the policy table re-converges to the narrowed shape on every Init.
func TestApplyPredefinedRoles_RestartSurvivesAPIAssignment_NSEnabledAdmin(t *testing.T) {
	dir := freshPolicyDir(t)
	conf := rbacconf.Config{Enabled: true}

	enforcer, err := Init(conf, dir, config.Authentication{}, true, discardLogger())
	require.NoError(t, err)

	beforeRows, err := enforcer.GetFilteredNamedPolicy("p", 0, conv.PrefixRoleName(authorization.Admin))
	require.NoError(t, err)
	require.NotEmpty(t, beforeRows)

	user := conv.UserNameWithTypeFromId("customer1:alice", authentication.AuthTypeDb)
	_, err = enforcer.AddRoleForUser(user, conv.PrefixRoleName(authorization.Admin))
	require.NoError(t, err)

	restarted := restartFrom(t, &Manager{casbin: enforcer}, mustNew(t, conf, config.Authentication{}, true))

	roles, err := restarted.casbin.GetRolesForUser(user)
	require.NoError(t, err)
	assert.Contains(t, roles, conv.PrefixRoleName(authorization.Admin),
		"API-assigned admin grouping must survive restart on NS-enabled")

	afterRows, err := restarted.casbin.GetFilteredNamedPolicy("p", 0, conv.PrefixRoleName(authorization.Admin))
	require.NoError(t, err)
	assert.ElementsMatch(t, beforeRows, afterRows,
		"admin policy rows must re-converge to the canonical narrowed shape after restart")
}

// TestApplyPredefinedRoles_RestartSurvivesAPIAssignment_NSEnabledViewer
// mirrors the admin survival test for viewer.
func TestApplyPredefinedRoles_RestartSurvivesAPIAssignment_NSEnabledViewer(t *testing.T) {
	dir := freshPolicyDir(t)
	conf := rbacconf.Config{Enabled: true}

	enforcer, err := Init(conf, dir, config.Authentication{}, true, discardLogger())
	require.NoError(t, err)

	beforeRows, err := enforcer.GetFilteredNamedPolicy("p", 0, conv.PrefixRoleName(authorization.Viewer))
	require.NoError(t, err)
	require.NotEmpty(t, beforeRows)

	user := conv.UserNameWithTypeFromId("customer1:bob", authentication.AuthTypeDb)
	_, err = enforcer.AddRoleForUser(user, conv.PrefixRoleName(authorization.Viewer))
	require.NoError(t, err)

	restarted := restartFrom(t, &Manager{casbin: enforcer}, mustNew(t, conf, config.Authentication{}, true))

	roles, err := restarted.casbin.GetRolesForUser(user)
	require.NoError(t, err)
	assert.Contains(t, roles, conv.PrefixRoleName(authorization.Viewer),
		"API-assigned viewer grouping must survive restart on NS-enabled")

	afterRows, err := restarted.casbin.GetFilteredNamedPolicy("p", 0, conv.PrefixRoleName(authorization.Viewer))
	require.NoError(t, err)
	assert.ElementsMatch(t, beforeRows, afterRows,
		"viewer policy rows must re-converge to the canonical narrowed shape after restart")
}

// TestApplyPredefinedRoles_RootReadOnlyGroupingsWipedOnRestart asserts
// env-var-only role groupings (root, read-only) are wiped on every boot —
// a stray grouping not backed by config does not persist.
func TestApplyPredefinedRoles_RootReadOnlyGroupingsWipedOnRestart(t *testing.T) {
	for _, tc := range []struct {
		name string
		role string
	}{
		{"root", authorization.Root},
		{"read-only", authorization.ReadOnly},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := freshPolicyDir(t)
			conf := rbacconf.Config{Enabled: true}

			enforcer, err := Init(conf, dir, config.Authentication{}, false, discardLogger())
			require.NoError(t, err)

			user := conv.UserNameWithTypeFromId("alice", authentication.AuthTypeDb)
			_, err = enforcer.AddRoleForUser(user, conv.PrefixRoleName(tc.role))
			require.NoError(t, err)

			// Restart with the same (empty) config — the user is not in
			// RootUsers / ReadOnlyGroups, so the grouping should not be
			// re-applied.
			restarted := restartFrom(t, &Manager{casbin: enforcer}, mustNew(t, conf, config.Authentication{}, false))

			roles, err := restarted.casbin.GetRolesForUser(user)
			require.NoError(t, err)
			assert.NotContains(t, roles, conv.PrefixRoleName(tc.role),
				"grouping for env-var-only role %q must be wiped on restart when not present in config", tc.role)
		})
	}
}

// TestApplyPredefinedRoles_RootReadOnlyRemovedFromConfigDropAfterRestart
// asserts that dropping an env-var assignment between boots removes it
// from the next boot's grouping table.
func TestApplyPredefinedRoles_RootReadOnlyRemovedFromConfigDropAfterRestart(t *testing.T) {
	dir := freshPolicyDir(t)

	rootUser := "alice"
	confBefore := rbacconf.Config{
		Enabled:        true,
		RootUsers:      []string{rootUser},
		ReadOnlyGroups: []string{"auditors"},
	}
	authNconf := config.Authentication{
		APIKey: config.StaticAPIKey{Enabled: true, Users: []string{rootUser}},
	}

	enforcer, err := Init(confBefore, dir, authNconf, false, discardLogger())
	require.NoError(t, err)

	rootSubject := conv.UserNameWithTypeFromId(rootUser, authentication.AuthTypeDb)
	groupSubject := conv.PrefixGroupName("auditors")

	roles, err := enforcer.GetRolesForUser(rootSubject)
	require.NoError(t, err)
	require.Contains(t, roles, conv.PrefixRoleName(authorization.Root))

	roles, err = enforcer.GetRolesForUser(groupSubject)
	require.NoError(t, err)
	require.Contains(t, roles, conv.PrefixRoleName(authorization.ReadOnly))

	// Operator removes both env vars, restarts.
	confAfter := rbacconf.Config{Enabled: true}
	restarted := restartFrom(t, &Manager{casbin: enforcer}, mustNew(t, confAfter, authNconf, false))

	roles, err = restarted.casbin.GetRolesForUser(rootSubject)
	require.NoError(t, err)
	assert.NotContains(t, roles, conv.PrefixRoleName(authorization.Root),
		"root assignment removed from config must be gone after restart")

	roles, err = restarted.casbin.GetRolesForUser(groupSubject)
	require.NoError(t, err)
	assert.NotContains(t, roles, conv.PrefixRoleName(authorization.ReadOnly),
		"read-only group assignment removed from config must be gone after restart")
}

// TestApplyPredefinedRoles_AdminViewerEnvVarRemovalDoesNotPropagate asserts
// env-var add-only behaviour for admin/viewer: removing the env var between
// boots does not revoke the grouping (Casbin rows aren't tagged by source,
// so the wipe is limited to root/read-only). Operators must revoke via API.
func TestApplyPredefinedRoles_AdminViewerEnvVarRemovalDoesNotPropagate(t *testing.T) {
	for _, tc := range []struct {
		name              string
		namespacesEnabled bool
	}{
		{"NS-disabled", false},
		{"NS-enabled", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := freshPolicyDir(t)

			user := "alice"
			confBefore := rbacconf.Config{
				Enabled:     true,
				AdminUsers:  []string{user},
				ViewerUsers: []string{user},
			}
			authNconf := config.Authentication{
				APIKey: config.StaticAPIKey{Enabled: true, Users: []string{user}},
			}

			enforcer, err := Init(confBefore, dir, authNconf, tc.namespacesEnabled, discardLogger())
			require.NoError(t, err)

			subject := conv.UserNameWithTypeFromId(user, authentication.AuthTypeDb)
			roles, err := enforcer.GetRolesForUser(subject)
			require.NoError(t, err)
			require.Contains(t, roles, conv.PrefixRoleName(authorization.Admin))
			require.Contains(t, roles, conv.PrefixRoleName(authorization.Viewer))

			// Operator drops the env vars and restarts.
			confAfter := rbacconf.Config{Enabled: true}
			restarted := restartFrom(t, &Manager{casbin: enforcer}, mustNew(t, confAfter, authNconf, tc.namespacesEnabled))

			roles, err = restarted.casbin.GetRolesForUser(subject)
			require.NoError(t, err)
			assert.Contains(t, roles, conv.PrefixRoleName(authorization.Admin),
				"admin env-var assignment must persist after restart even when removed from config (locked asymmetry)")
			assert.Contains(t, roles, conv.PrefixRoleName(authorization.Viewer),
				"viewer env-var assignment must persist after restart even when removed from config (locked asymmetry)")
		})
	}
}

// TestApplyPredefinedRoles_RootReadOnlyGroupingsReappliedFromConfig asserts
// env-var assignments for root/read-only are re-applied from config on
// every boot, even after the wipe.
func TestApplyPredefinedRoles_RootReadOnlyGroupingsReappliedFromConfig(t *testing.T) {
	dir := freshPolicyDir(t)

	rootUser := "alice"
	readOnlyGroup := "auditors"
	conf := rbacconf.Config{
		Enabled:        true,
		RootUsers:      []string{rootUser},
		ReadOnlyGroups: []string{readOnlyGroup},
	}
	authNconf := config.Authentication{
		APIKey: config.StaticAPIKey{Enabled: true, Users: []string{rootUser}},
	}

	enforcer, err := Init(conf, dir, authNconf, false, discardLogger())
	require.NoError(t, err)

	rootSubject := conv.UserNameWithTypeFromId(rootUser, authentication.AuthTypeDb)
	roles, err := enforcer.GetRolesForUser(rootSubject)
	require.NoError(t, err)
	assert.Contains(t, roles, conv.PrefixRoleName(authorization.Root),
		"env-var root user must have root role on first boot")

	groupSubject := conv.PrefixGroupName(readOnlyGroup)
	roles, err = enforcer.GetRolesForUser(groupSubject)
	require.NoError(t, err)
	assert.Contains(t, roles, conv.PrefixRoleName(authorization.ReadOnly),
		"env-var read-only group must have read-only role on first boot")

	// Restart — the wipe runs, then the loops below re-add from config.
	restarted := restartFrom(t, &Manager{casbin: enforcer}, mustNew(t, conf, authNconf, false))

	roles, err = restarted.casbin.GetRolesForUser(rootSubject)
	require.NoError(t, err)
	assert.Contains(t, roles, conv.PrefixRoleName(authorization.Root),
		"env-var root user must still have root role after restart")

	roles, err = restarted.casbin.GetRolesForUser(groupSubject)
	require.NoError(t, err)
	assert.Contains(t, roles, conv.PrefixRoleName(authorization.ReadOnly),
		"env-var read-only group must still have read-only role after restart")
}

// TestApplyPredefinedRoles_RejectsNamespacedRootUser pins the static-bootstrap
// reject: a namespace-qualified root user fails startup on NS clusters so a
// namespaced principal can't inherit root. NS-disabled is unaffected.
func TestApplyPredefinedRoles_RejectsNamespacedRootUser(t *testing.T) {
	tests := []struct {
		name              string
		rootUsers         []string
		namespacesEnabled bool
		wantErr           bool
	}{
		{"namespaced root user on NS cluster rejected", []string{"customer1:alice"}, true, true},
		{"bare root user on NS cluster allowed", []string{"alice"}, true, false},
		{"mixed list with one namespaced on NS cluster rejected", []string{"alice", "customer1:bob"}, true, true},
		{"namespaced root user on NS-disabled allowed", []string{"customer1:alice"}, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := freshPolicyDir(t)
			conf := rbacconf.Config{Enabled: true, RootUsers: tt.rootUsers}
			_, err := Init(conf, dir, config.Authentication{}, tt.namespacesEnabled, discardLogger())
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestEnforce_GlobalRoleAssignedToNamespacedSubject drives the full Enforce
// path to pin that a global built-in role assigned to a `<ns>:` subject is
// enforced namespace-scoped: the caller reaches only its own namespace.
func TestEnforce_GlobalRoleAssignedToNamespacedSubject(t *testing.T) {
	dir := freshPolicyDir(t)
	conf := rbacconf.Config{Enabled: true}
	enforcer, err := Init(conf, dir, config.Authentication{}, true, discardLogger())
	require.NoError(t, err)
	require.NotNil(t, enforcer)

	// Assign the built-in admin (a global role) to one DB user per namespace.
	c1Alice := conv.UserNameWithTypeFromId("customer1:alice", authentication.AuthTypeDb)
	c2Bob := conv.UserNameWithTypeFromId("customer2:bob", authentication.AuthTypeDb)
	for _, sub := range []string{c1Alice, c2Bob} {
		_, err := enforcer.AddRoleForUser(sub, conv.PrefixRoleName(authorization.Admin))
		require.NoError(t, err)
	}
	// Unassigned: enforcement is gated by the grouping, not blanket allow.
	c1Eve := conv.UserNameWithTypeFromId("customer1:eve", authentication.AuthTypeDb)

	tests := []struct {
		name     string
		subject  string
		resource string
		verb     string
		ns       string
		want     bool
	}{
		{
			"customer1 admin reads own-namespace collection → allow",
			c1Alice, authorization.CollectionsMetadata("customer1:Movies")[0], authorization.READ, "customer1", true,
		},
		{
			"customer1 admin reads other-namespace collection → deny",
			c1Alice, authorization.CollectionsMetadata("customer2:Movies")[0], authorization.READ, "customer1", false,
		},
		{
			"customer2 admin reads own-namespace collection → allow",
			c2Bob, authorization.CollectionsMetadata("customer2:Movies")[0], authorization.READ, "customer2", true,
		},
		{
			"customer2 admin reads other-namespace collection → deny",
			c2Bob, authorization.CollectionsMetadata("customer1:Movies")[0], authorization.READ, "customer2", false,
		},
		{
			"customer1 admin reads own-namespace data → allow",
			c1Alice, authorization.Objects("customer1:Movies", ""), authorization.READ, "customer1", true,
		},
		{
			"customer1 admin reads other-namespace data → deny",
			c1Alice, authorization.Objects("customer2:Movies", ""), authorization.READ, "customer1", false,
		},
		{
			"customer1 admin reads bare unqualified collection → deny (must address own namespace)",
			c1Alice, authorization.CollectionsMetadata("Movies")[0], authorization.READ, "customer1", false,
		},
		{
			"unassigned namespaced subject → deny",
			c1Eve, authorization.CollectionsMetadata("customer1:Movies")[0], authorization.READ, "customer1", false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := enforcer.Enforce(tt.subject, tt.resource, tt.verb, tt.ns)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestAdminViewerGrants(t *testing.T) {
	conf := rbacconf.Config{Enabled: true, AdminUsers: []string{"alice", " "}, ViewerUsers: []string{"bob"}}
	apiKey := config.StaticAPIKey{Enabled: true, Users: []string{"alice", "bob"}}
	oidc := config.OIDC{Enabled: true}

	tests := []struct {
		name      string
		conf      rbacconf.Config
		authNconf config.Authentication
		want      []RoleGrant
	}{
		{
			name:      "APIKey only",
			conf:      conf,
			authNconf: config.Authentication{APIKey: apiKey},
			want: []RoleGrant{
				{Subject: "db:alice", Role: authorization.Admin},
				{Subject: "db:bob", Role: authorization.Viewer},
			},
		},
		{
			name:      "OIDC only",
			conf:      conf,
			authNconf: config.Authentication{OIDC: oidc},
			want: []RoleGrant{
				{Subject: "oidc:alice", Role: authorization.Admin},
				{Subject: "oidc:bob", Role: authorization.Viewer},
			},
		},
		{
			name:      "APIKey and OIDC",
			conf:      conf,
			authNconf: config.Authentication{APIKey: apiKey, OIDC: oidc},
			want: []RoleGrant{
				{Subject: "db:alice", Role: authorization.Admin},
				{Subject: "oidc:alice", Role: authorization.Admin},
				{Subject: "db:bob", Role: authorization.Viewer},
				{Subject: "oidc:bob", Role: authorization.Viewer},
			},
		},
		{
			name:      "no admin or viewer users",
			conf:      rbacconf.Config{Enabled: true, RootUsers: []string{"alice"}},
			authNconf: config.Authentication{APIKey: apiKey, OIDC: oidc},
		},
		{
			name:      "a user missing from APIKey.Users gets no db: grant",
			conf:      conf,
			authNconf: config.Authentication{APIKey: config.StaticAPIKey{Enabled: true, Users: []string{"bob"}}},
			want:      []RoleGrant{{Subject: "db:bob", Role: authorization.Viewer}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, AdminViewerGrants(tt.conf, tt.authNconf))
		})
	}
}

// TestEnforce_UncompilablePolicyMatchesNothing stores a policy whose pattern does
// not compile ahead of a valid grant, as a row already on disk can be. Enforce
// must skip it rather than fail every check that reaches it.
func TestEnforce_UncompilablePolicyMatchesNothing(t *testing.T) {
	enforcer, err := Init(rbacconf.Config{Enabled: true}, freshPolicyDir(t), config.Authentication{}, false, discardLogger())
	require.NoError(t, err)

	role := conv.PrefixRoleName("poisoned")
	for _, collection := range []string{`X|\Q`, "Movies"} {
		_, err := enforcer.AddNamedPolicy("p", role, conv.CasbinData(collection, "*"), authorization.READ, authorization.DataDomain)
		require.NoError(t, err)
	}
	alice := conv.UserNameWithTypeFromId("alice", authentication.AuthTypeDb)
	_, err = enforcer.AddRoleForUser(alice, role)
	require.NoError(t, err)

	tests := []struct {
		name     string
		resource string
		want     bool
	}{
		{"grant stored after the uncompilable policy → allow", authorization.Objects("Movies", ""), true},
		{"no grant → deny", authorization.Objects("Books", ""), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := enforcer.Enforce(alice, tt.resource, authorization.READ, "")
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCovers(t *testing.T) {
	tests := []struct {
		name    string
		policy  string
		pattern string
		want    bool
	}{
		{name: "wildcard covers a prefix", policy: "users/.*", pattern: "users/a.*", want: true},
		{name: "prefix covers a longer prefix", policy: "users/a.*", pattern: "users/ab.*", want: true},
		{name: "prefix covers a dotted name", policy: "users/.*@x.com", pattern: "users/john.doe@x.com", want: true},
		{name: "bare star covers anything", policy: "*", pattern: "users/.*", want: true},
		{name: "slash star is a wildcard", policy: "users/*", pattern: "users/a.*", want: true},
		{name: "one-or-more does not cover a wildcard, which reaches an empty name", policy: "users/..*", pattern: "users/.*", want: false},
		{name: "one-or-more does not cover a wildcard after a namespace", policy: "users/customer1:..*", pattern: "users/customer1:.*", want: false},
		{name: "one-or-more does not cover a wildcard after a prefix", policy: "users/a..*", pattern: "users/a.*", want: false},
		{name: "a held dot does not line up with the grant's wildcard", policy: "users/..*", pattern: "users/.*@x.com", want: false},
		{name: "a plus covers no pattern", policy: "users/.+", pattern: "users/.*@x.com", want: false},
		{name: "a two-character minimum does not cover a one-character name", policy: "users/.*..", pattern: "users/a.*", want: false},
		{name: "fixed length does not cover a wildcard", policy: "users/a..", pattern: "users/a.*", want: false},
		{name: "a bounded pattern does not cover a wildcard", policy: "users/a.?.?", pattern: "users/a.*", want: false},
		{name: "a dot does not cover a wildcard", policy: "users/.*.com", pattern: "users/.*com", want: false},
		{name: "a literal does not cover a dot", policy: "users/john_doe", pattern: "users/john.doe", want: false},
		{name: "an escaped dot does not cover a dot", policy: `users/john\.doe`, pattern: "users/john.doe", want: false},
		{name: "a negated class does not cover a wildcard", policy: "users/([^a].*)", pattern: "users/.*", want: false},
		{name: "a negated class covers no dotted name, which is a pattern", policy: "users/([^a].*)", pattern: "users/bob.smith", want: false},
		{name: "a class covers no pattern", policy: "users/[a-z].*", pattern: "users/ab.*", want: false},
		{name: "an alternation covers what one branch covers", policy: "users/(.*@x.com|.*@y.com)", pattern: "users/john.doe@x.com", want: true},
		{name: "a collection alternation covers a data grant on one branch", policy: "data/collections/(Movies|Books)/shards/.*/objects/.*", pattern: "data/collections/Movies/shards/t1/objects/.*", want: true},
		{name: "two alternations cover a grant on one branch of each", policy: "data/collections/(Movies|Books)/shards/(t1|t2)/objects/.*", pattern: "data/collections/Books/shards/t2/objects/.*", want: true},
		{name: "an alternation does not cover a branch it lacks", policy: "data/collections/(Movies|Books)/shards/.*/objects/.*", pattern: "data/collections/Songs/shards/t1/objects/.*", want: false},
		{name: "a quantified group covers nothing", policy: "users/(a|b)*", pattern: "users/a.*", want: false},
		{name: "a quantified group does not become its branch", policy: "users/(x.|y)*", pattern: "users/x.*", want: false},
		{name: "an escaped pipe is no alternation", policy: `users/(a\|.*)`, pattern: "users/.*", want: false},
		{name: "a pipe in a class is no alternation", policy: "users/([x|.*|y])", pattern: "users/.*", want: false},
		{name: "a pipe in a quote is no alternation", policy: `users/(\Qa|.*|b\E)`, pattern: "users/.*", want: false},
		{name: "a pipe in a placeholder is no alternation", policy: "users/(x{|.*|}y)", pattern: "users/.*", want: false},
		{name: "a group in a class is no group", policy: "users/[^/:(a|)]+.*", pattern: "users/a.*", want: false},
		{name: "large alternations cover a grant on one branch of each", policy: "data/collections/(A|B|C|D|E|F|G|H|I)/shards/(t1|t2|t3|t4|t5|t6|t7|t8)/objects/.*", pattern: "data/collections/A/shards/t1/objects/.*", want: true},
		{name: "a group's unplain branch refuses the whole group", policy: "users/(Movies|[^x].*)", pattern: "users/Movies.*", want: false},
		{name: "an unclosed group covers nothing", policy: "users/(a|.*", pattern: "users/a.*", want: false},
		{name: "a policy that does not compile covers nothing", policy: "users/(.*|+)", pattern: "users/a.*", want: false},
		{name: "a quantifier opening a branch covers nothing", policy: "users/.(*|a)", pattern: "users/a.*", want: false},
		{name: "a flag group covers nothing", policy: "users/(?i)a.*", pattern: "users/a.*", want: false},
		{name: "a nested group covers nothing", policy: "users/((a|b)|c).*", pattern: "users/a.*", want: false},
		{name: "an alternation does not cover a grant its branches cover only together", policy: "users/(a..|a)", pattern: "users/a.*", want: false},
		{name: "a placeholder does not cover a dot, which can stand for '/'", policy: "users/{id}", pattern: "users/a.c", want: false},
		{name: "a word boundary covers nothing", policy: `users/a\b.*`, pattern: "users/a.*", want: false},
		{name: "a namespace class covers a namespace", policy: "schema/collections/[^/:]+:Mov.*/shards/#", pattern: "schema/collections/customer1:Movies.*/shards/#", want: true},
		{name: "a namespace class does not cover a wildcard", policy: "schema/collections/[^/:]+:.*/shards/#", pattern: "schema/collections/.*/shards/#", want: false},
		{name: "a namespace class does not cover a dot", policy: "schema/collections/[^/:]+:Movies/shards/#", pattern: "schema/collections/a.:Movies/shards/#", want: false},
		{name: "a tenant policy does not cover the collection", policy: "schema/collections/Movies/shards/.*", pattern: "schema/collections/Movies/shards/#", want: false},
		{name: "a dot counts a multi-byte character once", policy: "users/...", pattern: "users/é.", want: false},
		{name: "a dot covers a multi-byte character", policy: "users/..", pattern: "users/é.", want: true},
		{name: "invalid UTF-8 covers nothing", policy: "users/\xff.", pattern: "users/\xfe.", want: false},
		{name: "a dot does not cover a newline", policy: "users/a.", pattern: "users/a\n", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, weaviateKeyMatch(tt.pattern+coverSuffix, tt.policy))
		})
	}
	// An unmarked request is a name, matched as before.
	require.True(t, weaviateKeyMatch("data/collections/Movies/shards/eu/objects/*", "data/collections/Movies/shards/(eu|secret)/objects/.*"))
}

func TestApplyPredefinedRolesSkipsBlankEntries(t *testing.T) {
	conf := rbacconf.Config{
		Enabled:        true,
		RootUsers:      []string{"alice", "", " "},
		RootGroups:     []string{"admins", "", " "},
		ReadOnlyGroups: []string{"readers", "", " "},
		MetadataGroups: []string{"meta", "", " "},
	}
	enforcer, err := Init(conf, freshPolicyDir(t), config.Authentication{OIDC: config.OIDC{Enabled: true}}, false, discardLogger())
	require.NoError(t, err)

	for role, want := range map[string][]string{
		authorization.Root:           {"oidc:alice", "group:admins"},
		authorization.ReadOnly:       {"group:readers"},
		authorization.MetadataReader: {"group:meta"},
	} {
		got, err := enforcer.GetUsersForRole(conv.PrefixRoleName(role))
		require.NoError(t, err)
		assert.ElementsMatch(t, want, got, role)
	}
}
