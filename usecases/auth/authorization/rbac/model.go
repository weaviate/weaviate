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
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"regexp/syntax"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/auth/authentication"

	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"

	"github.com/casbin/casbin/v2"
	"github.com/casbin/casbin/v2/model"
	fileadapter "github.com/casbin/casbin/v2/persist/file-adapter"
	casbinutil "github.com/casbin/casbin/v2/util"
	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/build"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

const DEFAULT_POLICY_VERSION = "1.29.0"

const (
	// MODEL is the used model for casbin to store roles, permissions, users and comparisons patterns.
	// docs: https://casbin.org/docs/syntax-for-models
	MODEL = `
	[request_definition]
	r = sub, obj, act, ns

	[policy_definition]
	p = sub, obj, act, dom

	[role_definition]
	g = _, _

	[policy_effect]
	e = some(where (p.eft == allow))

	[matchers]
	m = g(r.sub, p.sub) && namespaceAwareMatcher(r.obj, p.obj, r.ns) && regexMatch(r.act, p.act)
`
)

func createStorage(filePath string) error {
	if err := os.MkdirAll(filepath.Dir(filePath), os.ModePerm); err != nil {
		return fmt.Errorf("failed to create directories: %w", err)
	}

	_, err := os.Stat(filePath)
	if err == nil { // file exists
		return nil
	}

	if os.IsNotExist(err) {
		file, err := os.Create(filePath)
		if err != nil {
			return fmt.Errorf("failed to create file: %w", err)
		}
		defer file.Close()
		return nil
	}

	return err
}

func Init(conf rbacconf.Config, policyPath string, authNconf config.Authentication, namespacesEnabled bool) (*casbin.SyncedCachedEnforcer, error) {
	if !conf.Enabled {
		return nil, nil
	}

	m, err := model.NewModelFromString(MODEL)
	if err != nil {
		return nil, fmt.Errorf("load rbac model: %w", err)
	}

	enforcer, err := casbin.NewSyncedCachedEnforcer(m)
	if err != nil {
		return nil, fmt.Errorf("failed to create enforcer: %w", err)
	}
	enforcer.EnableCache(true)
	// Set a TTL to prevent unbounded cache growth. Runtime policy updates via
	// the Manager call InvalidateCache(); this TTL is an additional safeguard,
	// including for init/upgrade paths that may modify policy without
	// explicitly invalidating the cache.
	enforcer.SetExpireTime(1 * time.Hour)

	rbacStoragePath := fmt.Sprintf("%s/rbac", policyPath)
	rbacStorageFilePath := fmt.Sprintf("%s/rbac/policy.csv", policyPath)

	if err := createStorage(rbacStorageFilePath); err != nil {
		return nil, errors.Wrapf(err, "create storage path: %v", rbacStorageFilePath)
	}

	enforcer.SetAdapter(fileadapter.NewAdapter(rbacStorageFilePath))

	if err := enforcer.LoadPolicy(); err != nil {
		return nil, err
	}
	// parse version string to check if upgrade is needed
	policyVersion, err := getVersion(rbacStoragePath)
	if err != nil {
		return nil, err
	}
	versionParts := strings.Split(policyVersion, ".")
	minorVersion, err := strconv.Atoi(versionParts[1])
	if err != nil {
		return nil, err
	}

	if versionParts[0] == "1" && minorVersion < 30 {
		if err := upgradePoliciesFrom129(enforcer, false); err != nil {
			return nil, err
		}

		if err := upgradeGroupingsFrom129(enforcer, authNconf); err != nil {
			return nil, err
		}
	}
	// docs: https://casbin.org/docs/function/
	enforcer.AddFunction("namespaceAwareMatcher", makeNamespaceAwareMatcherFunc(namespacesEnabled))

	if err := applyPredefinedRoles(enforcer, conf, authNconf, namespacesEnabled); err != nil {
		return nil, errors.Wrapf(err, "apply env config")
	}

	// update version after casbin policy has been written
	if err := writeVersion(rbacStoragePath, build.Version); err != nil {
		return nil, err
	}

	return enforcer, nil
}

// applyPredefinedRoles adds pre-defined roles (admin/viewer/root) and assigns them to the users provided in the
// local config
func applyPredefinedRoles(enforcer *casbin.SyncedCachedEnforcer, conf rbacconf.Config, authNconf config.Authentication, namespacesEnabled bool) error {
	if namespacesEnabled {
		if err := rejectNamespacedRootSubjects(conf); err != nil {
			return err
		}
	}

	// Wipe all built-in role policies before re-registering. The
	// canonical shape lives in code; rebuilding from scratch on every boot
	// keeps the on-disk policy CSV honest.
	for _, role := range authorization.BuiltInRoles {
		if _, err := enforcer.RemoveFilteredNamedPolicy("p", 0, conv.PrefixRoleName(role)); err != nil {
			return err
		}
	}
	// Only wipe groupings for env-var-only roles: those are reset from
	// config on every boot. Admin/viewer groupings are API-managed and
	// must survive restarts.
	for _, role := range authorization.EnvVarRoles {
		if _, err := enforcer.RemoveFilteredGroupingPolicy(1, conv.PrefixRoleName(role)); err != nil {
			return err
		}
	}

	// Register wildcard policies. On NS-disabled all four built-ins get
	// wildcards; on NS-enabled only root/read-only do — Casbin lacks deny
	// semantics, so admin/viewer must be registered per-permission to be
	// narrowable.
	wildcardRoles := authorization.WildcardRoles
	if namespacesEnabled {
		wildcardRoles = []string{authorization.Root, authorization.ReadOnly}
	}
	if err := addWildcardPolicies(enforcer, wildcardRoles, conv.BuiltInWildcardVerb); err != nil {
		return err
	}

	// The metadata reader is always registered per permission: a wildcard READ
	// would include read_data.
	metadataPolicies, err := conv.PermissionToPolicies(authorization.BuiltInPermissionsFor(namespacesEnabled)[authorization.MetadataReader]...)
	if err != nil {
		return fmt.Errorf("metadata reader policies: %w", err)
	}
	for _, p := range metadataPolicies {
		if _, err := enforcer.AddNamedPolicy("p", conv.PrefixRoleName(authorization.MetadataReader), p.Resource, p.Verb, p.Domain); err != nil {
			return fmt.Errorf("add metadata reader policy: %w", err)
		}
	}

	if namespacesEnabled {
		narrowed := authorization.BuiltInPermissionsFor(true)
		for _, role := range authorization.ApiManagedBuiltInRoles {
			policies, err := conv.PermissionToPolicies(narrowed[role]...)
			if err != nil {
				return fmt.Errorf("tenant-safe %s policies: %w", role, err)
			}
			for _, p := range policies {
				if _, err := enforcer.AddNamedPolicy("p", conv.PrefixRoleName(role), p.Resource, p.Verb, p.Domain); err != nil {
					return fmt.Errorf("add tenant-safe policy: %w", err)
				}
			}
		}
	}

	for i := range conf.RootUsers {
		if strings.TrimSpace(conf.RootUsers[i]) == "" {
			continue
		}

		if authNconf.APIKey.Enabled && slices.Contains(authNconf.APIKey.Users, conf.RootUsers[i]) {
			if _, err := enforcer.AddRoleForUser(conv.UserNameWithTypeFromId(conf.RootUsers[i], authentication.AuthTypeDb), conv.PrefixRoleName(authorization.Root)); err != nil {
				return fmt.Errorf("add role for user: %w", err)
			}
		}

		if authNconf.OIDC.Enabled {
			if _, err := enforcer.AddRoleForUser(conv.UserNameWithTypeFromId(conf.RootUsers[i], authentication.AuthTypeOIDC), conv.PrefixRoleName(authorization.Root)); err != nil {
				return fmt.Errorf("add role for user: %w", err)
			}
		}
	}

	// temporary to enable import of existing keys to WCD (Admin + readonly)
	for i := range conf.AdminUsers {
		if strings.TrimSpace(conf.AdminUsers[i]) == "" {
			continue
		}

		if authNconf.APIKey.Enabled && slices.Contains(authNconf.APIKey.Users, conf.AdminUsers[i]) {
			if _, err := enforcer.AddRoleForUser(conv.UserNameWithTypeFromId(conf.AdminUsers[i], authentication.AuthTypeDb), conv.PrefixRoleName(authorization.Admin)); err != nil {
				return fmt.Errorf("add role for user: %w", err)
			}
		}

		if authNconf.OIDC.Enabled {
			if _, err := enforcer.AddRoleForUser(conv.UserNameWithTypeFromId(conf.AdminUsers[i], authentication.AuthTypeOIDC), conv.PrefixRoleName(authorization.Admin)); err != nil {
				return fmt.Errorf("add role for user: %w", err)
			}
		}
	}

	for i := range conf.ViewerUsers {
		if strings.TrimSpace(conf.ViewerUsers[i]) == "" {
			continue
		}

		if authNconf.APIKey.Enabled && slices.Contains(authNconf.APIKey.Users, conf.ViewerUsers[i]) {
			if _, err := enforcer.AddRoleForUser(conv.UserNameWithTypeFromId(conf.ViewerUsers[i], authentication.AuthTypeDb), conv.PrefixRoleName(authorization.Viewer)); err != nil {
				return fmt.Errorf("add role for user: %w", err)
			}
		}

		if authNconf.OIDC.Enabled {
			if _, err := enforcer.AddRoleForUser(conv.UserNameWithTypeFromId(conf.ViewerUsers[i], authentication.AuthTypeOIDC), conv.PrefixRoleName(authorization.Viewer)); err != nil {
				return fmt.Errorf("add role for user: %w", err)
			}
		}
	}

	for _, group := range conf.RootGroups {
		if strings.TrimSpace(group) == "" {
			continue
		}
		if _, err := enforcer.AddRoleForUser(conv.PrefixGroupName(group), conv.PrefixRoleName(authorization.Root)); err != nil {
			return fmt.Errorf("add role for group %s: %w", group, err)
		}
	}

	for _, viewerGroup := range conf.ReadOnlyGroups {
		if strings.TrimSpace(viewerGroup) == "" {
			continue
		}
		if _, err := enforcer.AddRoleForUser(conv.PrefixGroupName(viewerGroup), conv.PrefixRoleName(authorization.ReadOnly)); err != nil {
			return fmt.Errorf("add viewer role for group %s: %w", viewerGroup, err)
		}
	}

	for _, metadataGroup := range conf.MetadataGroups {
		if strings.TrimSpace(metadataGroup) == "" {
			continue
		}
		if _, err := enforcer.AddRoleForUser(conv.PrefixGroupName(metadataGroup), conv.PrefixRoleName(authorization.MetadataReader)); err != nil {
			return fmt.Errorf("add metadata reader role for group %s: %w", metadataGroup, err)
		}
	}

	if err := enforcer.SavePolicy(); err != nil {
		return errors.Wrapf(err, "save policy")
	}

	return nil
}

var (
	// Operator-only domain prefixes; see operatorOnlyResource.
	backupsPrefix    = authorization.BackupsDomain + "/"
	nodesPrefix      = authorization.NodesDomain + "/"
	replicatePrefix  = authorization.ReplicateDomain + "/"
	clusterPrefix    = authorization.ClusterDomain + "/"
	namespacesPrefix = authorization.NamespacesDomain + "/"
	groupsPrefix     = authorization.GroupsDomain + "/"
)

// Nodes resource path and prefix; see weaviateKeyMatch.
var (
	nodesMinimalResource = authorization.NodesDomain + "/verbosity/minimal"
	nodesVerbosePrefix   = authorization.NodesDomain + "/verbosity/verbose/"
)

// addWildcardPolicies registers a single "*" policy per role with the role's
// wildcard verb. It fails closed: an empty verb regex-matches every action in
// casbin, so a role without a wildcard verb would silently gain full access.
func addWildcardPolicies(enforcer *casbin.SyncedCachedEnforcer, roles []string, verbs map[string]string) error {
	for _, role := range roles {
		verb := verbs[role]
		if verb == "" {
			return fmt.Errorf("built-in role %q has no wildcard verb", role)
		}
		if _, err := enforcer.AddNamedPolicy("p", conv.PrefixRoleName(role), "*", verb, "*"); err != nil {
			return fmt.Errorf("add policy: %w", err)
		}
	}
	return nil
}

// rejectNamespacedRootSubjects fails startup when a namespace-qualified subject
// is configured for the root role: a namespaced principal must never inherit
// cluster-wide root. read-only has no static user list (groups only, deferred
// to namespaced groups), so root users are the only static subject to guard.
func rejectNamespacedRootSubjects(conf rbacconf.Config) error {
	for _, u := range conf.RootUsers {
		if strings.Contains(u, schema.NamespaceSeparator) {
			return fmt.Errorf("RBAC root user %q is namespace-qualified; a namespaced principal cannot inherit the root role", u)
		}
	}
	return nil
}

// anyNamespacePattern matches exactly one `<ns>:` prefix.
var anyNamespacePattern = "[^/" + schema.NamespaceSeparator + "]+" + schema.NamespaceSeparator

// errForeignSegment aborts a fixed-ns rewrite when an already-qualified policy
// segment names a different namespace; it maps to a cross-namespace deny.
var errForeignSegment = errors.New("policy segment names a different namespace")

// rewritePolicy specializes (fixedNs=true, prefix=`<ns>:`) or widens
// (fixedNs=false, prefix=anyNamespacePattern) the namespace-bearing segments
// of policy. Returns ok=false in fixedNs mode if any already-qualified
// segment names a different namespace.
func rewritePolicy(policy, prefix string, fixedNs bool) (string, bool) {
	rewritten, err := namespacing.RewriteNamespaceSegments(policy, func(segment string) (string, error) {
		if strings.Contains(segment, schema.NamespaceSeparator) {
			if fixedNs && !strings.HasPrefix(segment, prefix) {
				return "", errForeignSegment
			}
			return segment, nil
		}
		return prefix + segment, nil
	})
	if err != nil {
		return "", false
	}
	return rewritten, true
}

// operatorOnlyResource reports whether path addresses an operator-only domain
// (backups, nodes, replicate, cluster, namespaces, groups). A namespaced caller
// is denied these regardless of any role granting them. Groups are global:
// their ids are not namespace-bearing, so a namespaced caller must never reach
// them. roles is excluded: role resources are namespace-bearing via qualified
// names, so a blanket prefix-deny would be wrong for them.
func operatorOnlyResource(path string) bool {
	return strings.HasPrefix(path, backupsPrefix) ||
		strings.HasPrefix(path, nodesPrefix) ||
		strings.HasPrefix(path, replicatePrefix) ||
		strings.HasPrefix(path, clusterPrefix) ||
		strings.HasPrefix(path, namespacesPrefix) ||
		strings.HasPrefix(path, groupsPrefix)
}

// weaviateKeyMatch runs the `/shards/#` carve-out then KeyMatch5: a
// collection-level request must not match a per-tenant policy, whatever its
// tenant pattern, since ".", ".+" or "(.*)" also match the text "#".
//
// A verbose nodes policy on any collection also satisfies the minimal nodes request.
//
// Past those carve-outs, a policy whose pattern does not compile matches
// nothing. KeyMatch5 panics on it, which casbin turns into an error failing
// the whole Enforce call.
func weaviateKeyMatch(reqObj, polObj string) (matched bool) {
	reqObj, cover := strings.CutSuffix(reqObj, coverSuffix)
	if strings.HasSuffix(reqObj, collectionShardSuffix) && tenantLevelPolicy(polObj) {
		return false
	}
	if reqObj == nodesMinimalResource && strings.HasPrefix(polObj, nodesVerbosePrefix) {
		return true
	}
	defer func() {
		if r := recover(); r != nil {
			if err, ok := r.(error); !ok || !errors.As(err, new(*syntax.Error)) {
				panic(r)
			}
			matched = false
		}
	}()
	// A granted pattern without '.' or '*' is a single name, matched as one.
	if cover && strings.ContainsAny(reqObj, ".*") {
		return covers(polObj, reqObj)
	}
	return casbinutil.KeyMatch5(reqObj, polObj)
}

// collectionShardSuffix ends a collection-level request; "#" names no tenant.
const collectionShardSuffix = namespacing.ShardsMidSeg + "#"

// tenantLevelPolicy reports whether polObj is a collection policy whose shards
// segment is not the collection-level "#". Names cannot carry '/', so the last
// "/shards/" starts it. A user or group id may contain "/shards/".
func tenantLevelPolicy(polObj string) bool {
	if !strings.HasPrefix(polObj, namespacing.SchemaCollectionsPrefix) {
		return false
	}
	i := strings.LastIndex(polObj, namespacing.ShardsMidSeg)
	return i >= 0 && polObj[i+len(namespacing.ShardsMidSeg):] != "#"
}

// coverSuffix marks a request for a granted pattern (authorization.WithCover).
// authorize and FilterAuthorizedResources refuse any resource already holding a NUL.
const coverSuffix = "\x00cover"

// covers reports whether policy matches every resource that pattern matches.
// The pattern holds only literals, '.' and ".*", written as text with its '.'
// and ".*" as two reserved runes. The policy becomes a regexp over that text in
// which a literal matches itself, '.' any element but a ".*", ".*" anything,
// the namespace class anyNamespacePattern adds only literals, and a group of
// such branches what one branch matches. A policy with other regex syntax
// covers no pattern, and a bare "*" matches anything.
func covers(policy, pattern string) bool {
	if policy == "*" {
		return true
	}
	// KeyMatch5 reads "/*" in a policy as "/.*", and the pattern is one.
	text, ok := coverText(strings.ReplaceAll(pattern, "/*", "/.*"))
	if !ok {
		return false
	}
	expr, ok := coverExpr(strings.ReplaceAll(policy, "/*", "/.*"))
	if !ok {
		return false
	}
	re, err := regexp.Compile(expr)
	return err == nil && re.MatchString(text)
}

const (
	coverAnyChar   = "\uE000" // a '.' in the pattern
	coverAnyString = "\uE001" // a ".*" in the pattern
)

func coverText(pattern string) (string, bool) {
	if !utf8.ValidString(pattern) || strings.ContainsAny(pattern, coverAnyChar+coverAnyString) {
		return "", false
	}
	text := strings.ReplaceAll(pattern, ".*", coverAnyString)
	text = strings.ReplaceAll(text, ".", coverAnyChar)
	return text, regexp.QuoteMeta(text) == text
}

func coverExpr(policy string) (string, bool) {
	if !utf8.ValidString(policy) || strings.ContainsAny(policy, coverAnyChar+coverAnyString) {
		return "", false
	}
	var b strings.Builder
	b.WriteString(`\A(?:`)
	for {
		open := strings.IndexByte(policy, '(')
		if open < 0 {
			if !writeCoverAtoms(&b, policy) {
				return "", false
			}
			break
		}
		end := strings.IndexByte(policy[open:], ')') + open
		if end < open || !writeCoverAtoms(&b, policy[:open]) {
			return "", false
		}
		body := policy[open+1 : end]
		if strings.HasPrefix(body, "?") || strings.Contains(body, "(") {
			return "", false
		}
		// A group matches what one of its branches matches. Every branch must
		// be plain, so no '|' in it was escaped or inside a class or quote.
		b.WriteString("(?:")
		for i, branch := range strings.Split(body, "|") {
			if i > 0 {
				b.WriteByte('|')
			}
			if !writeCoverAtoms(&b, branch) {
				return "", false
			}
		}
		b.WriteString(")")
		policy = policy[end+1:]
	}
	b.WriteString(`)\z`)
	return b.String(), true
}

// writeCoverAtoms writes s, which may hold only literals, '.', ".*" and the
// namespace class, as a regexp over coverText's output.
func writeCoverAtoms(b *strings.Builder, s string) bool {
	for i := 0; i < len(s); i++ {
		switch {
		case strings.HasPrefix(s[i:], namespaceClass):
			b.WriteString(`[^/:` + coverAnyChar + coverAnyString + `]+`)
			i += len(namespaceClass) - 1
		case strings.HasPrefix(s[i:], ".*"):
			b.WriteString(`[^\n]*`)
			i++
		case s[i] == '.':
			b.WriteString(`[^\n` + coverAnyString + `]`)
		case regexp.QuoteMeta(s[i:i+1]) != s[i:i+1]:
			return false
		default:
			b.WriteByte(s[i])
		}
	}
	return true
}

// namespaceClass is anyNamespacePattern without its ':'.
var namespaceClass = strings.TrimSuffix(anyNamespacePattern, schema.NamespaceSeparator)

// namespaceAwareMatcher reports whether policy resource pattern polObj
// authorizes a request for reqObj issued in namespace ns ("" for
// global/operator callers).
//
//   - ns != "": unqualified policy segments specialize to `<ns>:<segment>`;
//     already-qualified segments must start with `<ns>:` exactly.
//   - ns == "" with a qualified request segment: unqualified policy segments
//     widen with anyNamespacePattern; qualified segments stay fixed.
//   - ns == "" with an unqualified request, a users/<id> resource, or a
//     non-namespaceable shape: no rewrite.
//
// Namespaced callers are denied the operator-only domains (backups, nodes,
// replicate, cluster, namespaces, groups) outright.
func namespaceAwareMatcher(reqObj, polObj, ns string) bool {
	// Namespaced callers have no access to operator-only domains, whatever the policy.
	if ns != "" && operatorOnlyResource(reqObj) {
		return false
	}

	// Trivial passthrough: a global caller that needs no widening matches the
	// policy literally. Only collection/data/aliases/roles segments treat ':'
	// as a namespace boundary.
	if ns == "" && !namespacing.GlobalCallerWidens(reqObj) {
		return weaviateKeyMatch(reqObj, polObj)
	}

	// Normalize `/*` to `/.*` before rewriting. KeyMatch5 applies this
	// transform itself, but only at slash boundaries; once the rewrite
	// prepends `<ns>:` to a bare `*` segment the `*` is no longer
	// slash-bounded and KeyMatch5's transform stops firing. Producers like
	// CollectionsMetadata, ShardsMetadata, and Objects emit literal `*`
	// segments — without this normalization they would never match a
	// qualified request after the rewrite.
	polObj = strings.ReplaceAll(polObj, "/*", "/.*")

	// Reaching this point means a rewrite is needed: either ns != "" (the
	// caller is namespaced) or ns == "" with a qualified request (a global
	// caller addressing a namespace-qualified resource).
	//
	// Casbin's KeyMatch5 has no notion of namespaces — it runs a plain regex
	// match. The strategy is to rewrite the *policy* so its namespace-bearing
	// segments speak in the same shape as the request, then hand the
	// rewritten string to KeyMatch5. The request itself is never rewritten.
	//
	// Worked example, policy "schema/collections/Movies.*/shards/#" (operator
	// template) vs request "schema/collections/customer1:Movies/shards/#":
	//   - ns="customer1" → policy becomes "schema/collections/customer1:Movies.*/shards/#"
	//     (specialize); KeyMatch5 matches.
	//   - ns=""          → policy becomes "schema/collections/[^/:]+:Movies.*/shards/#"
	//     (widen);       KeyMatch5 matches any namespace prefix.

	// 1. Locate the collection segment in each path. FindNamespaceSegments
	//    returns its [start, end) bounds and a flag set on aliases paths,
	//    which carry a *second* namespace-bearing segment after "/aliases/".
	//    The request side only needs end+hasAlias (for the shape check
	//    below); we don't rewrite the request, so its start is discarded.
	_, polColEnd, polHasAlias := namespacing.FindNamespaceSegments(polObj)
	_, reqColEnd, reqHasAlias := namespacing.FindNamespaceSegments(reqObj)

	// 2. Shape check. If either path isn't a namespaceable shape (end==0),
	//    or the two disagree on alias-ness (one is schema/data, the other
	//    aliases), there's nothing meaningful to rewrite — defer to plain
	//    KeyMatch5 (which returns false on a shape mismatch anyway).
	if reqColEnd == 0 || polColEnd == 0 || reqHasAlias != polHasAlias {
		return weaviateKeyMatch(reqObj, polObj)
	}

	// 3a. Fixed-ns specialization. Unqualified policy segments become
	//     "<ns>:<seg>". An already-qualified policy segment must start with
	//     "<ns>:" exactly; otherwise the policy names a *different*
	//     namespace and rewritePolicy returns ok=false → cross-namespace
	//     deny.
	if ns != "" {
		rewritten, ok := rewritePolicy(polObj, ns+schema.NamespaceSeparator, true)
		if !ok {
			return false
		}
		return weaviateKeyMatch(reqObj, rewritten)
	}

	// 3b. Any-ns widening. Unqualified policy segments become
	//     "anyNamespacePattern + <seg>" so they regex-match any single
	//     namespace prefix; already-qualified segments stay fixed.
	//
	// 4.  Final KeyMatch5, with the /shards/# carve-out so a
	//     collection-level request doesn't satisfy a per-tenant policy.
	rewritten, _ := rewritePolicy(polObj, anyNamespacePattern, false)
	return weaviateKeyMatch(reqObj, rewritten)
}

func makeNamespaceAwareMatcherFunc(namespacesEnabled bool) func(args ...any) (any, error) {
	return func(args ...any) (any, error) {
		reqObj := args[0].(string)
		polObj := args[1].(string)
		ns := args[2].(string)
		var matched bool
		// NS-disabled empty-ns path: a ':' here is an OIDC username char, not a namespace prefix, so match plainly.
		if !namespacesEnabled && ns == "" {
			matched = weaviateKeyMatch(reqObj, polObj)
		} else {
			matched = namespaceAwareMatcher(reqObj, polObj, ns)
		}
		return matched && wildcardsCovered(reqObj, polObj), nil
	}
}

// wildcardsCovered reports whether polObj, a stored policy, names every value
// of each "*" segment in reqObj. Request builders write a literal "*" for
// "every name", which KeyMatch5 matches as text, so a pattern such as "(A|.)"
// that merely matches the character '*' would pass. Stored targets carry no
// '/', so a policy's segments line up with the request's, unless a "\Q" quotes
// past its own target.
func wildcardsCovered(reqObj, polObj string) bool {
	if polObj == "*" {
		return true
	}
	aligned := strings.Count(reqObj, "/") == strings.Count(polObj, "/") && !strings.Contains(polObj, `\Q`)
	for req, pol := reqObj, polObj; ; {
		reqSeg, reqRest, more := strings.Cut(req, "/")
		polSeg, polRest, _ := strings.Cut(pol, "/")
		if reqSeg == "*" && (!aligned || !universalSegment(polSeg)) {
			return false
		}
		if !more {
			return true
		}
		req, pol = reqRest, polRest
	}
}

// keyMatch5Brace is the "{...}" token KeyMatch5 rewrites to "[^/]+".
var keyMatch5Brace = regexp.MustCompile(`\{[^/]+\}`)

// universalSegment reports whether a policy segment, as KeyMatch5 compiles it,
// matches every name.
func universalSegment(seg string) bool {
	if strings.HasPrefix(seg, "*") {
		seg = "." + seg // KeyMatch5 rewrites "/*" to "/.*"
	}
	if seg == ".*" {
		return true
	}
	re, err := syntax.Parse(keyMatch5Brace.ReplaceAllString(seg, "[^/]+"), syntax.Perl)
	return err == nil && everyString{}.matches(re.Simplify(), true)
}

// everyString memoizes matches per node, so nested optionals such as
// "((AB)?B)?B" are walked once per node instead of twice per level.
type everyString map[everyStringKey]bool

type everyStringKey struct {
	re       *syntax.Regexp
	nonEmpty bool
}

// matches reports whether re matches every string of non-newline characters,
// or every non-empty one when nonEmpty. It recognises ".*"-like shapes only, so
// it may say false for a pattern that does match everything.
func (memo everyString) matches(re *syntax.Regexp, nonEmpty bool) bool {
	key := everyStringKey{re, nonEmpty}
	if v, ok := memo[key]; ok {
		return v
	}
	var v bool
	switch re.Op {
	case syntax.OpCapture:
		v = memo.matches(re.Sub[0], nonEmpty)
	case syntax.OpAlternate:
		v = slices.ContainsFunc(re.Sub, func(sub *syntax.Regexp) bool { return memo.matches(sub, nonEmpty) })
	case syntax.OpStar:
		v = matchesEveryChar(re.Sub[0]) || memo.matches(re.Sub[0], true)
	case syntax.OpPlus:
		v = (nonEmpty && matchesEveryChar(re.Sub[0])) || memo.matches(re.Sub[0], nonEmpty)
	case syntax.OpQuest:
		v = memo.matches(re.Sub[0], true)
	case syntax.OpConcat:
		// Every part must match any string, except that one part may match
		// any single character or any non-empty string when nonEmpty.
		v = len(re.Sub) > 0
		spare := nonEmpty
		for _, sub := range re.Sub {
			if memo.matches(sub, false) {
				continue
			}
			if spare && (matchesEveryChar(sub) || memo.matches(sub, true)) {
				spare = false
				continue
			}
			v = false
			break
		}
	default:
		v = false
	}
	memo[key] = v
	return v
}

// matchesEveryChar reports whether re matches every single non-newline character.
func matchesEveryChar(re *syntax.Regexp) bool {
	for re.Op == syntax.OpCapture {
		re = re.Sub[0]
	}
	return re.Op == syntax.OpAnyChar || re.Op == syntax.OpAnyCharNotNL
}

func getVersion(path string) (string, error) {
	filePath := path + "/version"
	_, err := os.Stat(filePath)
	if err != nil { // file exists
		return DEFAULT_POLICY_VERSION, nil
	}
	b, err := os.ReadFile(filePath)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func writeVersion(path, version string) error {
	tmpFile, err := os.CreateTemp(path, "policy-temp-*.tmp")
	if err != nil {
		return err
	}
	tempFilename := tmpFile.Name()

	defer func() {
		tmpFile.Close()
		os.Remove(tempFilename) // Remove temp file if it still exists
	}()

	writer := bufio.NewWriter(tmpFile)
	if _, err := fmt.Fprint(writer, version); err != nil {
		return err
	}

	// Flush the writer to ensure all data is written, then sync and flush tmpfile and atomically rename afterwards
	if err := writer.Flush(); err != nil {
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		return err
	}
	if err := tmpFile.Close(); err != nil {
		return err
	}

	return os.Rename(tempFilename, path+"/version")
}
