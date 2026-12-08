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
	"net/http"
	"slices"
	"strings"

	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

func RolesToPolicies(roles ...*models.Role) (map[string][]authorization.Policy, error) {
	rolesmap := make(map[string][]authorization.Policy)
	for idx := range roles {
		rolesmap[*roles[idx].Name] = []authorization.Policy{}
		for _, permission := range roles[idx].Permissions {
			policy, err := policy(permission)
			if err != nil {
				return rolesmap, fmt.Errorf("policy: %w", err)
			}
			rolesmap[*roles[idx].Name] = append(rolesmap[*roles[idx].Name], *policy)
		}
	}

	return rolesmap, nil
}

func PermissionToPolicies(permissions ...*models.Permission) ([]*authorization.Policy, error) {
	policies := []*authorization.Policy{}
	for idx := range permissions {
		policy, err := policy(permissions[idx])
		if err != nil {
			return nil, fmt.Errorf("policy: %w", err)
		}
		policies = append(policies, policy)
	}

	return policies, nil
}

// PermissionToLookupPolicies returns the rows remove and has-permission look up.
// Each permission's policy is followed, where it differs, by the row that
// expanding every '*' gives ("M..*" for "M.*"), a form roles can hold.
func PermissionToLookupPolicies(permissions ...*models.Permission) ([]*authorization.Policy, error) {
	policies := []*authorization.Policy{}
	for _, permission := range permissions {
		stored, err := policy(permission)
		if err != nil {
			return nil, fmt.Errorf("policy: %w", err)
		}
		policies = append(policies, stored)

		everyStar, err := rewrittenPolicy(permission, doubleDotStar)
		if err != nil {
			return nil, fmt.Errorf("policy: %w", err)
		}
		if everyStar.Resource != stored.Resource {
			policies = append(policies, everyStar)
		}
	}
	return policies, nil
}

func PathToPermission(verb, path string) (*models.Permission, error) {
	parts := strings.Split(path, "/")
	if len(parts) < 1 {
		return nil, fmt.Errorf("invalid path")
	}

	return permission([]string{"", path, verb, parts[0]}, false)
}

// AcceptBackupPrincipalsHeader is the request header that picks the view of
// backups permissions. A request without it, or with any value but true, gets
// the legacy view, which is to include only collections.
//
// That view hides users and roles backups grants on read. On
// write, it derives them from collections grants. A request with the header
// set to true reads and writes collections, users and roles backups grants
// exactly as sent.
//
// TODO: remove the legacy view three releases after the
// X-Weaviate-Accept-Backup-Principals header was introduced.
const AcceptBackupPrincipalsHeader = "X-Weaviate-Accept-Backup-Principals"

// AcceptsBackupPrincipals reports whether the first value of the
// AcceptBackupPrincipalsHeader on r equals "true", ignoring case. Any other
// value, a missing header, or a nil request selects the legacy view.
func AcceptsBackupPrincipals(r *http.Request) bool {
	return r != nil && strings.EqualFold(r.Header.Get(AcceptBackupPrincipalsHeader), "true")
}

// PoliciesToPermission converts policies to API permissions. When
// includeBackupPrincipals is false, it omits backups permissions on users or
// roles, because released clients cannot parse them. Every other backups
// permission has Collection set.
func PoliciesToPermission(logger logrus.FieldLogger, includeBackupPrincipals bool, policies ...authorization.Policy) ([]*models.Permission, error) {
	permissions := []*models.Permission{}
	for idx := range policies {
		// 1st empty string to replace casbin pattern of having policy name as 1st place
		// e.g.  tester, roles/.*, (C)|(R)|(U)|(D), roles
		// see newPolicy()
		perm, err := permission([]string{"", policies[idx].Resource, policies[idx].Verb, policies[idx].Domain}, true)
		if err != nil {
			logger.Errorf("failed to convert policy %v to permission: %v", policies[idx], err)
			continue
		}
		if perm.Action == nil {
			continue
		}
		// this check skips backups permissions on users and roles when includeBackupPrincipals is false
		// TODO: remove the legacy view three releases after the X-Weaviate-Accept-Backup-Principals header was introduced.
		if !includeBackupPrincipals && perm.Backups != nil && (perm.Backups.User != nil || perm.Backups.Role != nil) {
			continue
		}
		permissions = append(permissions, perm)
	}
	return permissions, nil
}

func CasbinPolicies(logger logrus.FieldLogger, namespacesEnabled bool, casbinPolicies ...[][]string) (map[string][]authorization.Policy, error) {
	builtIn := authorization.BuiltInPermissionsFor(namespacesEnabled)
	rolesPermissions := make(map[string][]authorization.Policy)
	for _, p := range casbinPolicies {
		for _, policyParts := range p {
			name := TrimRoleNamePrefix(policyParts[0])
			if slices.Contains(authorization.BuiltInRoles, name) {
				perms := builtIn[name]
				for _, p := range perms {
					perm, err := policy(p)
					if err != nil {
						return nil, fmt.Errorf("policy: %w", err)
					}
					rolesPermissions[name] = append(rolesPermissions[name], *perm)
				}
			} else {
				perm, err := permission(policyParts, true)
				if err != nil {
					logger.Errorf("failed to convert policy parts %v to permission: %v", policyParts, err)
					continue
				}
				weaviatePerm, err := policy(perm)
				if err != nil {
					logger.Errorf("failed to convert permission %v to policy: %v", *perm, err)
					continue
				}
				rolesPermissions[name] = append(rolesPermissions[name], *weaviatePerm)
			}
		}
	}
	return rolesPermissions, nil
}
