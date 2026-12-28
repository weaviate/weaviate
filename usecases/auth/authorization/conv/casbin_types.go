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
	"regexp"
	"strings"

	"github.com/weaviate/weaviate/usecases/auth/authentication"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

const (
	// https://casbin.org/docs/rbac/#how-to-distinguish-role-from-user
	// ROLE_NAME_PREFIX to prefix role to help casbin to distinguish on Enforcing
	ROLE_NAME_PREFIX = "role" + PREFIX_SEPARATOR
	// OIDC_GROUP_NAME_PREFIX to prefix role to help casbin to distinguish on Enforcing
	OIDC_GROUP_NAME_PREFIX = "group" + PREFIX_SEPARATOR
	PREFIX_SEPARATOR       = ":"

	// CRUD allow all actions on a resource
	// this is internal for casbin to handle admin actions
	CRUD = "(C)|(R)|(U)|(D)"
	// CRU allow all actions on a resource except DELETE
	// this is internal for casbin to handle editor actions
	CRU         = "(C)|(R)|(U)"
	VALID_VERBS = "(C)|(R)|(U)|(D)|(A)"
	// InternalPlaceHolder is a place holder to mark empty roles
	InternalPlaceHolder = "wv_internal_empty"
	// BackupPrincipalsMigratedRole is an empty marker role. Its placeholder
	// row records that the leader has given custom roles the rows
	// BackupPrincipalGrants derives. The role-name regex rejects the leading
	// '_', so no create-role request can use the name.
	BackupPrincipalsMigratedRole = "_backup_principals_migrated"
	// InternalPlaceHolderUser is the subject every custom role is assigned to, so that
	// a role without permissions still exists. It grants nothing to a user of that name.
	InternalPlaceHolderUser = string(authentication.AuthTypeDb) + PREFIX_SEPARATOR + InternalPlaceHolder
)

// BuiltInWildcardVerb is the wildcard verb pattern Casbin registers for each
// built-in role: Admin/Root get full CRUD, Viewer/ReadOnly get READ. The
// matcher specializes namespace-bearing resources at enforce time.
var BuiltInWildcardVerb = map[string]string{
	authorization.Admin:    VALID_VERBS,
	authorization.Root:     VALID_VERBS,
	authorization.Viewer:   authorization.READ,
	authorization.ReadOnly: authorization.READ,
}

var weaviate_actions_prefixes = map[string]string{
	CRUD:                           "manage",
	CRU:                            "manage",
	authorization.ROLE_SCOPE_MATCH: "manage",
	authorization.CREATE:           "create",
	authorization.READ:             "read",
	authorization.UPDATE:           "update",
	authorization.DELETE:           "delete",
	authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE: "assign_and_revoke",
}

var resourcePatterns = []string{
	fmt.Sprintf(`^%s/.*$`, authorization.GroupsDomain),
	fmt.Sprintf(`^%s/[^/]+$`, authorization.GroupsDomain),
	fmt.Sprintf(`^%s/.*$`, authorization.UsersDomain),
	fmt.Sprintf(`^%s/[^/]+$`, authorization.UsersDomain),
	fmt.Sprintf(`^%s/.*$`, authorization.RolesDomain),
	fmt.Sprintf(`^%s/[^/]+$`, authorization.RolesDomain),
	fmt.Sprintf(`^%s/.*$`, authorization.ClusterDomain),
	fmt.Sprintf(`^%s$`, authorization.McpDomain),
	fmt.Sprintf(`^%s/verbosity/minimal$`, authorization.NodesDomain),
	fmt.Sprintf(`^%s/verbosity/verbose/collections/[^/]+$`, authorization.NodesDomain),
	fmt.Sprintf(`^%s/verbosity/verbose/collections/[^/]+$`, authorization.NodesDomain),
	fmt.Sprintf(`^%s/collections/.*$`, authorization.BackupsDomain),
	fmt.Sprintf(`^%s/collections/[^/]+$`, authorization.BackupsDomain),
	fmt.Sprintf(`^%s/%s/.*$`, authorization.BackupsDomain, backupsUsersSegment),
	fmt.Sprintf(`^%s/%s/.*$`, authorization.BackupsDomain, backupsRolesSegment),
	fmt.Sprintf(`^%s/collections/.*$`, authorization.SchemaDomain),
	fmt.Sprintf(`^%s/collections/[^/]+$`, authorization.SchemaDomain),
	fmt.Sprintf(`^%s/collections/[^/]+/shards/.*$`, authorization.SchemaDomain),
	fmt.Sprintf(`^%s/collections/[^/]+/shards/[^/]+/objects/.*$`, authorization.DataDomain),
	fmt.Sprintf(`^%s/collections/[^/]+/shards/[^/]+/objects/[^/]+$`, authorization.DataDomain),
	fmt.Sprintf(`^%s/collections/[^/]+/shards/[^/]+$`, authorization.ReplicateDomain),
	fmt.Sprintf(`^%s/collections/[^/]+/aliases/[^/]+$`, authorization.AliasesDomain),
	fmt.Sprintf(`^%s/[^/]+$`, authorization.NamespacesDomain),
}

// resourcePatterns and VALID_VERBS are fixed at init, so compile them once.
// validResource runs per policy on every role read and permission conversion;
// recompiling there dominated those paths.
var (
	compiledResourcePatterns = func() []*regexp.Regexp {
		out := make([]*regexp.Regexp, len(resourcePatterns))
		for i, pattern := range resourcePatterns {
			out[i] = regexp.MustCompile(pattern)
		}
		return out
	}()
	compiledValidVerbs = regexp.MustCompile(VALID_VERBS)
)

func newPolicy(policy []string) *authorization.Policy {
	return &authorization.Policy{
		Resource: fromCasbinResource(policy[1]),
		Verb:     policy[2],
		Domain:   policy[3],
	}
}

// fromCasbinResource reverses ExpandStars, so a stored row reads back as text
// that stores the same row again. "M.*" reads back as "M*", and "M..*" as "M..*".
func fromCasbinResource(resource string) string {
	return doubleDotStar(strings.ReplaceAll(resource, ".*", "*"))
}

func CasbinClusters() string {
	return fmt.Sprintf("%s/.*", authorization.ClusterDomain)
}

func CasbinNodes(verbosity, class string) string {
	class = schema.UppercaseClassesNames(class)[0]
	if verbosity == "minimal" {
		return fmt.Sprintf("%s/verbosity/minimal", authorization.NodesDomain)
	}
	if class == "" {
		class = "*"
	}
	class = casbinSegment(class)
	return fmt.Sprintf("%s/verbosity/verbose/collections/%s", authorization.NodesDomain, class)
}

func CasbinBackups(class string) string {
	class = schema.UppercaseClassesNames(class)[0]
	if class == "" {
		class = "*"
	}
	class = casbinSegment(class)
	return fmt.Sprintf("%s/collections/%s", authorization.BackupsDomain, class)
}

// The backups-domain path segments naming each backup target.
const (
	backupsCollectionsSegment = "collections"
	backupsUsersSegment       = "users"
	backupsRolesSegment       = "roles"
)

// CasbinBackupUsers returns the casbin resource for backing up and restoring
// dynamic users. IDs are case-sensitive, so it does not uppercase.
func CasbinBackupUsers(user string) string {
	return casbinBackupPrincipal(backupsUsersSegment, user)
}

// CasbinBackupRoles is CasbinBackupUsers for custom roles.
func CasbinBackupRoles(role string) string {
	return casbinBackupPrincipal(backupsRolesSegment, role)
}

func casbinBackupPrincipal(segment, id string) string {
	if id == "" {
		id = "*"
	}
	return fmt.Sprintf("%s/%s/%s", authorization.BackupsDomain, segment, casbinSegment(id))
}

// BackupPrincipalGrants returns the rows a role gains for holding p, a policy
// row written before backups/users and backups/roles existed. Only a backups
// collections grant, wildcard or class-scoped, yields rows: the users and roles
// wildcards with p's verb, exactly as policy() builds them for a backups
// permission with user "*" and one with role "*". Any other p yields nil.
func BackupPrincipalGrants(p authorization.Policy) []authorization.Policy {
	if p.Domain != authorization.BackupsDomain ||
		!strings.HasPrefix(p.Resource, authorization.BackupsDomain+"/"+backupsCollectionsSegment+"/") {
		return nil
	}
	return []authorization.Policy{
		{Resource: CasbinBackupUsers("*"), Verb: p.Verb, Domain: authorization.BackupsDomain},
		{Resource: CasbinBackupRoles("*"), Verb: p.Verb, Domain: authorization.BackupsDomain},
	}
}

// casbinSegment expands '*' with ExpandStars and wraps the value in a group when it could
// break out of its casbin path segment. Casbin anchors the stored pattern, so an
// unwrapped "users/z|.*" becomes "(^users/z)|(.*$)" — the second branch drops the
// "users/" anchor and matches every resource, letting a read_users grant reach
// "roles/admin". Wrapping to "users/(z|.*)" confines it. Only '|' and the line
// anchors can break out, so literals and in-segment wildcards pass through bare; a
// leading '<ns>:' qualifier stays outside the group, where the matcher reads it.
func casbinSegment(name string) string {
	prefix, body := namespaceQualifier(name)
	body = ExpandStars(body)
	if !strings.ContainsAny(body, "|^$") {
		return prefix + body
	}
	return prefix + "(" + body + ")"
}

// ExpandStars rewrites each '*' in a permission target to ".*". A '*' after an
// unescaped '.' is already the regex "anything" and stays, so "M.*" matches "M".
func ExpandStars(target string) string {
	return rewriteStars(target, "*", ".*")
}

// doubleDotStar writes each ".*" in target as "..*", which ExpandStars keeps, so
// ExpandStars of the result is what expanding every '*' in target gives.
func doubleDotStar(target string) string {
	return rewriteStars(target, ".*", "*")
}

// rewriteStars writes each '*' in target as afterDot where an unescaped '.'
// precedes it, and as other everywhere else.
func rewriteStars(target, afterDot, other string) string {
	var b strings.Builder
	dot, escaped := false, false
	for i := 0; i < len(target); i++ {
		c := target[i]
		switch {
		case c != '*':
			b.WriteByte(c)
		case dot:
			b.WriteString(afterDot)
		default:
			b.WriteString(other)
		}
		dot = c == '.' && !escaped
		escaped = c == '\\' && !escaped
	}
	return b.String()
}

// unwrapCasbinSegment reverses casbinSegment for read-back: it strips the
// confinement group so a GET returns the submitted pattern. A bare segment, or
// a "(...)" a user typed literally (its body carries no '|'/'^'/'$', so
// casbinSegment never wrapped it), is returned unchanged.
func unwrapCasbinSegment(name string) string {
	prefix, body := namespaceQualifier(name)
	if len(body) >= 2 && body[0] == '(' && body[len(body)-1] == ')' && strings.ContainsAny(body, "|^$") {
		return prefix + body[1:len(body)-1]
	}
	return name
}

// namespaceQualifier splits a leading "<ns>:" qualifier (a clean identifier
// before the first ':') so it can stay outside the confinement group. An
// alternation repeating the prefix ("a:x|a:y") keeps only the first "a:", so the
// other branch matches under a doubled prefix — still confined, but off-target.
func namespaceQualifier(name string) (prefix, rest string) {
	i := strings.IndexByte(name, ':')
	if i < 0 {
		return "", name
	}
	for _, r := range name[:i] {
		switch {
		case r == '-' || r == '_',
			r >= '0' && r <= '9',
			r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z':
			// valid qualifier character
		default:
			return "", name
		}
	}
	return name[:i+1], name[i+1:]
}

func CasbinUsers(user string) string {
	if user == "" {
		user = "*"
	}
	user = casbinSegment(user)
	return fmt.Sprintf("%s/%s", authorization.UsersDomain, user)
}

func CasbinGroups(group string, groupType string) string {
	if group == "" {
		group = "*"
	}
	group = casbinSegment(group)
	return fmt.Sprintf("%s/%s/%s", authorization.GroupsDomain, groupType, group)
}

func CasbinRoles(role string) string {
	if role == "" {
		role = "*"
	}
	role = casbinSegment(role)
	return fmt.Sprintf("%s/%s", authorization.RolesDomain, role)
}

func CasbinSchema(collection, shard string) string {
	collection = schema.UppercaseClassesNames(collection)[0]
	if collection == "" {
		collection = "*"
	}
	if shard == "" {
		shard = "*"
	}
	collection = casbinSegment(collection)
	shard = casbinSegment(shard)
	return fmt.Sprintf("%s/collections/%s/shards/%s", authorization.SchemaDomain, collection, shard)
}

func CasbinReplicate(collection, shard string) string {
	collection = schema.UppercaseClassesNames(collection)[0]
	if collection == "" {
		collection = "*"
	}
	if shard == "" {
		shard = "*"
	}
	collection = casbinSegment(collection)
	shard = casbinSegment(shard)
	return fmt.Sprintf("%s/collections/%s/shards/%s", authorization.ReplicateDomain, collection, shard)
}

func CasbinAliases(collection, alias string) string {
	if collection == "" {
		collection = "*"
	}
	if alias == "" {
		alias = "*"
	}
	collection = casbinSegment(collection)
	alias = casbinSegment(alias)
	return fmt.Sprintf("%s/collections/%s/aliases/%s", authorization.AliasesDomain, collection, alias)
}

func CasbinData(collection, shard string) string {
	collection = schema.UppercaseClassesNames(collection)[0]
	if collection == "" {
		collection = "*"
	}
	if shard == "" {
		shard = "*"
	}
	collection = casbinSegment(collection)
	shard = casbinSegment(shard)
	return fmt.Sprintf("%s/collections/%s/shards/%s/objects/.*", authorization.DataDomain, collection, shard)
}

func CasbinMcp() string {
	return authorization.McpDomain
}

// CasbinNamespaces returns the casbin resource string for a namespace name.
// An empty name expands to the wildcard pattern.
func CasbinNamespaces(name string) string {
	if name == "" {
		name = "*"
	}
	name = casbinSegment(name)
	return fmt.Sprintf("%s/%s", authorization.NamespacesDomain, name)
}

// ContainsNamespaceSeparator reports whether a casbin resource path contains
// the namespace separator. A hit means qualification only for the collection
// shapes (schema/data/aliases); for users/<id> and groups/<...>, whose ids may
// contain ':' (e.g. OIDC usernames), callers must shape-check first.
func ContainsNamespaceSeparator(resource string) bool {
	return strings.IndexByte(resource, schema.NamespaceSeparator[0]) >= 0
}

// IsOpaqueIDResource reports whether resource addresses a users/<id>,
// groups/<type>/<name>, backups/users/<id> or backups/roles/<name> shape, whose
// id may legitimately contain ':' (e.g. an OIDC username or a namespace-local
// role name) as part of the id rather than a namespace qualifier.
func IsOpaqueIDResource(resource string) bool {
	return strings.HasPrefix(resource, authorization.UsersDomain+"/") ||
		strings.HasPrefix(resource, authorization.GroupsDomain+"/") ||
		strings.HasPrefix(resource, authorization.BackupsDomain+"/"+backupsUsersSegment+"/") ||
		strings.HasPrefix(resource, authorization.BackupsDomain+"/"+backupsRolesSegment+"/")
}

func extractFromExtAction(inputAction string) (string, string, error) {
	splits := strings.Split(inputAction, "_")
	if len(splits) < 2 {
		return "", "", fmt.Errorf("invalid action: %s", inputAction)
	}
	domain := splits[len(splits)-1]
	verb := strings.ToUpper(splits[0][:1])
	if verb == "M" {
		verb = CRUD
	}

	if !validVerb(verb) {
		return "", "", fmt.Errorf("invalid verb: %s", verb)
	}

	return verb, domain, nil
}

// casbinPolicyDomains decouples the endpoints domains
// from the casbin internal domains.
// e.g.
// [create_collections, create_tenants] -> schema domain
func casbinPolicyDomains(domain string) string {
	switch domain {
	case authorization.CollectionsDomain, authorization.TenantsDomain:
		return authorization.SchemaDomain
	default:
		return domain
	}
}

func policy(permission *models.Permission) (*authorization.Policy, error) {
	return rewrittenPolicy(permission, func(target string) string { return target })
}

// rewrittenPolicy builds permission's policy from its targets, each passed
// through rewrite first.
func rewrittenPolicy(permission *models.Permission, rewrite func(string) string) (*authorization.Policy, error) {
	if permission.Action == nil {
		return &authorization.Policy{Resource: InternalPlaceHolder}, nil
	}

	verb, domain, err := extractFromExtAction(*permission.Action)
	if err != nil {
		return nil, err
	}

	var resource string
	switch domain {
	case authorization.GroupsDomain:
		group := "*"
		if permission.Groups != nil {
			if permission.Groups.Group != nil {
				group = rewrite(*permission.Groups.Group)
			}
			if permission.Groups.GroupType != models.GroupTypeOidc {
				return nil, fmt.Errorf("invalid groups type: %v", permission.Groups.GroupType)
			}
		} else {
			return nil, fmt.Errorf("invalid permission: %v", permission)
		}
		resource = CasbinGroups(group, string(models.GroupTypeOidc))
	case authorization.UsersDomain:
		user := "*"
		if permission.Users != nil && permission.Users.Users != nil {
			user = rewrite(*permission.Users.Users)
		}
		resource = CasbinUsers(user)
	case authorization.RolesDomain:
		role := "*"
		// default verb for role to handle cases where role is nil
		origVerb := verb
		verb = authorization.VerbWithScope(verb, authorization.ROLE_SCOPE_MATCH)
		if permission.Roles != nil && permission.Roles.Role != nil {
			role = rewrite(*permission.Roles.Role)
			if permission.Roles.Scope != nil {
				verb = authorization.VerbWithScope(origVerb, strings.ToUpper(*permission.Roles.Scope))
			}
		}
		resource = CasbinRoles(role)
	case authorization.ClusterDomain:
		resource = CasbinClusters()
	case authorization.CollectionsDomain:
		collection := "*"
		tenant := "#"
		if permission.Collections != nil && permission.Collections.Collection != nil {
			collection = rewrite(schema.UppercaseClassName(*permission.Collections.Collection))
		}
		resource = CasbinSchema(collection, tenant)

	case authorization.TenantsDomain:
		collection := "*"
		tenant := "*"
		if permission.Tenants != nil {
			if permission.Tenants.Collection != nil {
				collection = rewrite(schema.UppercaseClassName(*permission.Tenants.Collection))
			}

			if permission.Tenants.Tenant != nil {
				tenant = rewrite(*permission.Tenants.Tenant)
			}
		}
		resource = CasbinSchema(collection, tenant)
	case authorization.DataDomain:
		collection := "*"
		tenant := "*"
		if permission.Data != nil && permission.Data.Collection != nil {
			collection = rewrite(schema.UppercaseClassName(*permission.Data.Collection))
		}
		if permission.Data != nil && permission.Data.Tenant != nil {
			tenant = rewrite(*permission.Data.Tenant)
		}
		resource = CasbinData(collection, tenant)
	case authorization.BackupsDomain:
		collection := "*"
		b := permission.Backups
		if b == nil {
			b = &models.PermissionBackups{}
		}
		switch {
		case (b.Collection != nil && (b.User != nil || b.Role != nil)) || (b.User != nil && b.Role != nil):
			return nil, fmt.Errorf("invalid backups permission: at most one of collection, user and role may be set")
		case b.User != nil:
			resource = CasbinBackupUsers(rewrite(*b.User))
		case b.Role != nil:
			resource = CasbinBackupRoles(rewrite(*b.Role))
		default:
			if b.Collection != nil {
				collection = rewrite(schema.UppercaseClassName(*b.Collection))
			}
			resource = CasbinBackups(collection)
		}
	case authorization.NodesDomain:
		collection := "*"
		verbosity := "minimal"
		if permission.Nodes != nil {
			if permission.Nodes.Collection != nil {
				collection = rewrite(schema.UppercaseClassName(*permission.Nodes.Collection))
			}
			if permission.Nodes.Verbosity != nil {
				verbosity = *permission.Nodes.Verbosity
			}
		}
		resource = CasbinNodes(verbosity, collection)
	case authorization.ReplicateDomain:
		collection := "*"
		shard := "*"
		if permission.Replicate != nil {
			if permission.Replicate.Collection != nil {
				collection = rewrite(schema.UppercaseClassName(*permission.Replicate.Collection))
			}
			if permission.Replicate.Shard != nil {
				shard = rewrite(*permission.Replicate.Shard)
			}
		}
		resource = CasbinReplicate(collection, shard)
	case authorization.AliasesDomain:
		collection := "*"
		alias := "*"
		if permission.Aliases != nil {
			if permission.Aliases.Collection != nil {
				collection = rewrite(schema.UppercaseClassName(*permission.Aliases.Collection))
			}
			if permission.Aliases.Alias != nil {
				alias = rewrite(schema.UppercaseClassName(*permission.Aliases.Alias))
			}
		}
		resource = CasbinAliases(collection, alias)
	case authorization.McpDomain:
		resource = CasbinMcp()
	case authorization.NamespacesDomain:
		name := "*"
		if permission.Namespaces != nil && permission.Namespaces.Namespace != nil {
			name = rewrite(*permission.Namespaces.Namespace)
		}
		resource = CasbinNamespaces(name)
	default:
		return nil, fmt.Errorf("invalid domain: %s", domain)

	}
	if !validResource(resource) {
		return nil, fmt.Errorf("invalid resource: %s", resource)
	}

	return &authorization.Policy{
		Resource: resource,
		Verb:     verb,
		Domain:   casbinPolicyDomains(domain),
	}, nil
}

func weaviatePermissionAction(pathLastPart, verb, domain string) string {
	action := fmt.Sprintf("%s_%s", weaviate_actions_prefixes[verb], domain)
	action = strings.ReplaceAll(action, "_*", "")
	switch domain {
	case authorization.SchemaDomain:
		if pathLastPart == "#" {
			// e.g
			// schema/collections/ABC/shards/#    collection permission
			// schema/collections/ABC/shards/*    tenant permission
			action = fmt.Sprintf("%s_%s", weaviate_actions_prefixes[verb], authorization.CollectionsDomain)
		} else {
			action = fmt.Sprintf("%s_%s", weaviate_actions_prefixes[verb], authorization.TenantsDomain)
		}
		return action
	default:
		return action
	}
}

func permission(policy []string, validatePath bool) (*models.Permission, error) {
	mapped := newPolicy(policy)

	if mapped.Resource == InternalPlaceHolder {
		return &models.Permission{}, nil
	}

	if !validVerb(mapped.Verb) {
		return nil, fmt.Errorf("invalid verb: %s", mapped.Verb)
	}

	permission := &models.Permission{}

	splits := strings.Split(mapped.Resource, "/")

	// validating the resource can be expensive (regexp!)
	if validatePath && !validResource(mapped.Resource) {
		return nil, fmt.Errorf("invalid resource: %s", mapped.Resource)
	}

	switch mapped.Domain {
	case authorization.SchemaDomain:
		collection := unwrapCasbinSegment(splits[2])
		if splits[4] == "#" {
			permission.Collections = &models.PermissionCollections{
				Collection: &collection,
			}
		} else {
			tenant := unwrapCasbinSegment(splits[4])
			permission.Tenants = &models.PermissionTenants{
				Collection: &collection,
				Tenant:     &tenant,
			}
		}
	case authorization.DataDomain:
		collection := unwrapCasbinSegment(splits[2])
		tenant := unwrapCasbinSegment(splits[4])
		permission.Data = &models.PermissionData{
			Collection: &collection,
			Tenant:     &tenant,
			//nolint:staticcheck // deprecated on the wire but still emitted, as the wildcard, so old clients keep reading a value
			Object: authorization.All,
		}
	case authorization.RolesDomain:
		role := unwrapCasbinSegment(splits[1])
		permission.Roles = &models.PermissionRoles{
			Role: &role,
		}

		verbSplits := strings.Split(mapped.Verb, "_")
		mapped.Verb = verbSplits[0]
		scope := strings.ToLower(verbSplits[1])
		permission.Roles.Scope = &scope

	case authorization.NodesDomain:
		verbosity := splits[2]
		var collection *string
		if verbosity != "minimal" {
			c := unwrapCasbinSegment(splits[4])
			collection = &c
		}
		permission.Nodes = &models.PermissionNodes{
			Collection: collection,
			Verbosity:  &verbosity,
		}
	case authorization.BackupsDomain:
		target := unwrapCasbinSegment(splits[2])
		switch splits[1] {
		case backupsUsersSegment:
			permission.Backups = &models.PermissionBackups{User: &target}
		case backupsRolesSegment:
			permission.Backups = &models.PermissionBackups{Role: &target}
		default:
			permission.Backups = &models.PermissionBackups{Collection: &target}
		}
	case authorization.UsersDomain:
		user := unwrapCasbinSegment(splits[1])
		permission.Users = &models.PermissionUsers{
			Users: &user,
		}
	case authorization.ReplicateDomain:
		collection := unwrapCasbinSegment(splits[2])
		shard := unwrapCasbinSegment(splits[4])
		permission.Replicate = &models.PermissionReplicate{
			Collection: &collection,
			Shard:      &shard,
		}
	case authorization.AliasesDomain:
		collection := unwrapCasbinSegment(splits[2])
		alias := unwrapCasbinSegment(splits[4])
		permission.Aliases = &models.PermissionAliases{
			Collection: &collection,
			Alias:      &alias,
		}
	case authorization.GroupsDomain:
		group := unwrapCasbinSegment(splits[2])
		permission.Groups = &models.PermissionGroups{
			Group:     &group,
			GroupType: models.GroupType(splits[1]),
		}
	case authorization.McpDomain:
		// do nothing
	case authorization.NamespacesDomain:
		namespace := unwrapCasbinSegment(splits[1])
		permission.Namespaces = &models.PermissionNamespaces{
			Namespace: &namespace,
		}
	case *authorization.All:
		permission.Backups = authorization.AllBackups
		permission.Data = authorization.AllData
		permission.Nodes = authorization.AllNodes
		permission.Roles = authorization.AllRoles
		permission.Collections = authorization.AllCollections
		permission.Tenants = authorization.AllTenants
		permission.Users = authorization.AllUsers
		permission.Replicate = authorization.AllReplicate
		permission.Aliases = authorization.AllAliases
		permission.Groups = authorization.AllOIDCGroups
		permission.Namespaces = authorization.AllNamespaces
	case authorization.ClusterDomain:
		// do nothing
	default:
		return nil, fmt.Errorf("invalid domain: %s", mapped.Domain)
	}

	permission.Action = authorization.String(weaviatePermissionAction(splits[len(splits)-1], mapped.Verb, mapped.Domain))
	return permission, nil
}

func validResource(input string) bool {
	for _, re := range compiledResourcePatterns {
		if re.MatchString(input) {
			return true
		}
	}
	return false
}

func validVerb(input string) bool {
	return compiledValidVerbs.MatchString(input)
}

func PrefixRoleName(name string) string {
	if strings.HasPrefix(name, ROLE_NAME_PREFIX) {
		return name
	}
	return fmt.Sprintf("%s%s", ROLE_NAME_PREFIX, name)
}

// PrefixGroupName returns the casbin subject of an OIDC group. It prefixes a name
// that already starts with "group:" too, since a token can carry such a group and
// must not receive the roles of the group without the prefix.
func PrefixGroupName(name string) string {
	return OIDC_GROUP_NAME_PREFIX + name
}

func NameHasPrefix(name string) bool {
	return strings.Contains(name, PREFIX_SEPARATOR)
}

func UserNameWithTypeFromPrincipal(principal *models.Principal) string {
	return fmt.Sprintf("%s:%s", principal.UserType, principal.Username)
}

func UserNameWithTypeFromId(username string, authType authentication.AuthType) string {
	return fmt.Sprintf("%s:%s", authType, username)
}

func TrimRoleNamePrefix(name string) string {
	return strings.TrimPrefix(name, ROLE_NAME_PREFIX)
}

// GetUserAndPrefix splits an internal casbin user key into the user
// identifier and its prefix and returns them as (user, prefix). The key is
// `<prefix>:<user>` where prefix is "db", "oidc", or "group" and `<user>`
// is itself either a bare name or a namespace-qualified `<namespace>:<name>`.
// Splitting on the first ":" only is what keeps namespaced principals (e.g.
// `oidc:customer1:alice`) from being mistaken for malformed input.
func GetUserAndPrefix(name string) (string, string, error) {
	prefix, user, ok := strings.Cut(name, PREFIX_SEPARATOR)
	if !ok || prefix == "" || user == "" {
		return "", "", fmt.Errorf("invalid name: %s", name)
	}
	return user, prefix, nil
}

// SubjectNamespace returns a grouping subject's user identifier, auth type, and
// namespace (e.g. "db:customer1:bob" -> "customer1"). A global principal
// ("db:bob") and a group subject both yield no namespace; a group additionally
// yields a zero auth type. An unparseable key returns an error so callers can
// fail closed rather than treat it as global.
func SubjectNamespace(subject string) (user string, authType authentication.AuthType, namespace string, err error) {
	user, prefix, err := GetUserAndPrefix(subject)
	if err != nil {
		return "", "", "", err
	}
	switch prefix {
	case string(authentication.AuthTypeDb):
		authType = authentication.AuthTypeDb
	case string(authentication.AuthTypeOIDC):
		authType = authentication.AuthTypeOIDC
	default:
		// Group subjects are global; no namespace.
		return user, "", "", nil
	}
	return user, authType, namespacing.NamespaceFromQualified(user), nil
}
