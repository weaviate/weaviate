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

package rbacconf

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
)

// Config makes every subject on the list an admin, whereas everyone else
// has no rights whatsoever
type Config struct {
	Enabled        bool     `json:"enabled" yaml:"enabled"`
	RootUsers      []string `json:"root_users" yaml:"root_users"`
	RootGroups     []string `json:"root_groups" yaml:"root_groups"`
	ReadOnlyGroups []string `json:"readonly_groups" yaml:"readonly_groups"`
	// MetadataGroups are bound to the built-in operator_metadata_reader role.
	// Like root and read-only groups, the binding is reset from config on every
	// boot and cannot be changed through the API.
	MetadataGroups    []string `json:"metadata_groups" yaml:"metadata_groups"`
	ViewerUsers       []string `json:"viewer_users" yaml:"viewer_users"`
	AdminUsers        []string `json:"admin_users" yaml:"admin_users"`
	IpInAuditDisabled bool     `json:"ip_in_audit" yaml:"ip_in_audit"`
}

// Validate admin list config for viability, can be called from the central
// config package
func (c Config) Validate() error {
	// Checking a user's "oidc:<name>" row also covers the "db:<name>" row
	// applyPredefinedRoles adds for a user with an API key. The rows differ
	// only in that prefix, and "db:" is the shorter one.
	user := func(name string) string { return conv.UserNameWithTypeFromId(name, authentication.AuthTypeOIDC) }
	group := conv.PrefixGroupName
	return errors.Join(
		validateGrants("root_users", c.RootUsers, user, authorization.Root),
		validateGrants("admin_users", c.AdminUsers, user, authorization.Admin),
		validateGrants("viewer_users", c.ViewerUsers, user, authorization.Viewer),
		validateGrants("root_groups", c.RootGroups, group, authorization.Root),
		validateGrants("readonly_groups", c.ReadOnlyGroups, group, authorization.ReadOnly),
		validateGrants("metadata_groups", c.MetadataGroups, group, authorization.MetadataReader),
	)
}

// validateGrants rejects an entry whose row casbin's CSV file cannot store, or
// that gives a subject a role the config does not. RAFT snapshots carry every
// config row, and after a rollback the previous release saves them to
// policy.csv. AddRolesForUser also refuses such an admin or viewer row.
func validateGrants(setting string, entries []string, subject func(string) string, role string) error {
	for _, entry := range entries {
		// applyPredefinedRoles skips blank entries, so they never become rows.
		if strings.TrimSpace(entry) == "" {
			continue
		}
		if err := conv.ValidateStorableRow("g", subject(entry), conv.PrefixRoleName(role)); err != nil {
			return fmt.Errorf("%s: %w", setting, err)
		}
	}
	return nil
}

// NormalizeGroups drops blank configured groups, which casbin never binds, and
// removes the "group:" prefix where the remainder binds the same casbin subject,
// so validateRootGroup matches the bare name. It returns the entries it trimmed.
func (c *Config) NormalizeGroups() []string {
	var trimmed []string
	for _, groups := range []*[]string{&c.RootGroups, &c.ReadOnlyGroups, &c.MetadataGroups} {
		*groups = slices.DeleteFunc(*groups, func(group string) bool { return strings.TrimSpace(group) == "" })
		for i, group := range *groups {
			bare, ok := strings.CutPrefix(group, conv.OIDC_GROUP_NAME_PREFIX)
			if ok && strings.TrimSpace(bare) != "" && !strings.HasPrefix(bare, conv.OIDC_GROUP_NAME_PREFIX) {
				trimmed = append(trimmed, group)
				(*groups)[i] = bare
			}
		}
	}
	return trimmed
}

// DropBlankUsers drops blank configured users, e.g. from a trailing comma, which
// casbin never binds.
func (c *Config) DropBlankUsers() {
	for _, users := range []*[]string{&c.RootUsers, &c.AdminUsers, &c.ViewerUsers} {
		*users = slices.DeleteFunc(*users, func(user string) bool { return strings.TrimSpace(user) == "" })
	}
}

// IsRootUser reports whether a principal with the given username and groups
// would be granted the root role via the static RootUsers/RootGroups
// bindings. username must be the same form casbin sees — i.e. the
// namespace-qualified name on namespace-enabled clusters. Blank configured
// entries, e.g. from a trailing comma, match nobody, as applyPredefinedRoles
// never binds them.
func (c Config) IsRootUser(username string, groups []string) bool {
	for _, group := range groups {
		// Casbin compares conv.PrefixGroupName forms, which are equal exactly when the names are equal after one trim.
		claim := conv.TrimGroupNamePrefix(group)
		for _, root := range c.RootGroups {
			if strings.TrimSpace(root) == "" {
				continue
			}
			if claim == conv.TrimGroupNamePrefix(root) {
				return true
			}
		}
	}
	return strings.TrimSpace(username) != "" && slices.Contains(c.RootUsers, username)
}
