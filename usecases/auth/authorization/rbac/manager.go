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
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/weaviate/weaviate/usecases/auth/authentication"

	"github.com/casbin/casbin/v2"
	"github.com/sirupsen/logrus"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
	usecasesNamespaces "github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

const (
	SnapshotVersionV0 = iota
	SnapshotVersionLatest
)

// ErrRestoreRefused marks a [Manager.Restore] error returned before Restore
// cleared the policy store, so the node still holds the roles it had.
var ErrRestoreRefused = errors.New("restore snapshot refused")

// NamespaceLister reports the namespaces this cluster currently has. Snapshot calls
// List when it runs, so it sees namespaces created since boot.
// AuthorizeAndRequireActiveNamespace reads a namespace's state through Exister.
type NamespaceLister interface {
	usecasesNamespaces.Exister
	List() []cmd.Namespace
}

type Manager struct {
	casbin            *casbin.SyncedCachedEnforcer
	logger            logrus.FieldLogger
	auditLogger       logrus.FieldLogger
	authNconf         config.Authentication
	rbacConf          rbacconf.Config
	namespacesEnabled bool
	namespaces        NamespaceLister
	// restoreLock is held for writing by every policy change, including Restore, and
	// for reading by every check and policy read. casbin caches a decision after it
	// releases its own lock. Without restoreLock, a change could empty the cache just
	// before a check stores the decision it reached under the old policies.
	restoreLock sync.RWMutex
}

// New builds the RBAC manager. namespaces must be non-nil when namespacesEnabled is
// true, because the first namespace-qualified class reads its state.
// configureAuthorizer refuses to boot without it. auditLogger receives the
// denials Authorize logs, enforce failures, namespace refusals, and the allows
// allowLogger picks it for.
func New(raftDir string, rbacConf rbacconf.Config, authNconf config.Authentication, namespacesEnabled bool, namespaces NamespaceLister, logger, auditLogger logrus.FieldLogger) (*Manager, error) {
	if !rbacConf.Enabled {
		rbacConf = rbacconf.Config{}
	}
	csbin, err := Init(rbacConf, raftDir, authNconf, namespacesEnabled, logger)
	if err != nil {
		return nil, err
	}

	return &Manager{
		casbin:            csbin,
		logger:            logger,
		auditLogger:       auditLogger,
		authNconf:         authNconf,
		rbacConf:          rbacConf,
		namespacesEnabled: namespacesEnabled,
		namespaces:        namespaces,
	}, nil
}

// there is no different between UpdateRolesPermissions and CreateRolesPermissions, purely to satisfy an interface
func (m *Manager) UpdateRolesPermissions(roles map[string][]authorization.Policy) error {
	m.restoreLock.Lock()
	defer m.restoreLock.Unlock()

	return m.upsertRolesPermissions(roles)
}

func (m *Manager) CreateRolesPermissions(roles map[string][]authorization.Policy) error {
	m.restoreLock.Lock()
	defer m.restoreLock.Unlock()

	return m.upsertRolesPermissions(roles)
}

func (m *Manager) GetUsersOrGroupsWithRoles(isGroup bool, authType authentication.AuthType) ([]string, error) {
	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	roles, err := m.casbin.GetAllSubjects()
	if err != nil {
		return nil, err
	}
	usersOrGroups := map[string]struct{}{}
	for _, role := range roles {
		users, err := m.casbin.GetUsersForRole(role)
		if err != nil {
			return nil, err
		}
		for _, userOrGroup := range users {
			name, _, err := conv.GetUserAndPrefix(userOrGroup)
			if err != nil {
				return nil, fmt.Errorf("GetUserAndPrefix: %w", err)
			}
			if isGroup {
				// groups are only supported for OIDC
				if authType == authentication.AuthTypeOIDC && strings.HasPrefix(userOrGroup, conv.OIDC_GROUP_NAME_PREFIX) {
					usersOrGroups[name] = struct{}{}
				}
			} else {
				// groups are only supported for OIDC
				if authType == authentication.AuthTypeOIDC && strings.HasPrefix(userOrGroup, string(authentication.AuthTypeOIDC)) {
					usersOrGroups[name] = struct{}{}
				}

				if authType == authentication.AuthTypeDb && strings.HasPrefix(userOrGroup, string(authentication.AuthTypeDb)) {
					usersOrGroups[name] = struct{}{}
				}

			}
		}
	}

	usersOrGroupsList := make([]string, 0, len(usersOrGroups))
	for user := range usersOrGroups {
		usersOrGroupsList = append(usersOrGroupsList, user)
	}

	return usersOrGroupsList, nil
}

func (m *Manager) upsertRolesPermissions(roles map[string][]authorization.Policy) error {
	// Check every row before writing any, so a refused upsert stores nothing. The
	// authz handlers check first, but an older leader may have committed such a row.
	for roleName, policies := range roles {
		if err := conv.ValidateStorableRow("g", conv.InternalPlaceHolderUser, conv.PrefixRoleName(roleName)); err != nil {
			return err
		}
		for _, policy := range policies {
			if err := conv.ValidateStorableRow("p", conv.PrefixRoleName(roleName), policy.Resource, policy.Verb, policy.Domain); err != nil {
				return err
			}
		}
	}

	for roleName, policies := range roles {
		if _, err := m.casbin.AddRoleForUser(conv.InternalPlaceHolderUser, conv.PrefixRoleName(roleName)); err != nil {
			return fmt.Errorf("AddRoleForUser: %w", err)
		}
		for _, policy := range policies {
			if _, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName(roleName), policy.Resource, policy.Verb, policy.Domain); err != nil {
				return fmt.Errorf("AddNamedPolicy: %w", err)
			}
		}
	}
	if err := m.casbin.InvalidateCache(); err != nil {
		return fmt.Errorf("InvalidateCache: %w", err)
	}
	return nil
}

func (m *Manager) GetRoles(names ...string) (map[string][]authorization.Policy, error) {
	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	return m.getRoles(names...)
}

// getRoles is GetRoles for a caller that already holds restoreLock for reading.
// Taking that read lock twice on one goroutine parks it forever once a role write
// or Restore is queued for the write lock.
func (m *Manager) getRoles(names ...string) (map[string][]authorization.Policy, error) {
	var (
		casbinStoragePolicies    [][][]string
		casbinStoragePoliciesMap = make(map[string]struct{})
	)

	if len(names) == 0 {
		// get all roles
		polices, err := m.copyPolicies()
		if err != nil {
			return nil, fmt.Errorf("GetFilteredNamedPolicy: %w", err)
		}
		casbinStoragePolicies = append(casbinStoragePolicies, polices)

		for _, p := range polices {
			// e.g. policy line in casbin -> role:roleName resource verb domain, that's why p[0]
			casbinStoragePoliciesMap[p[0]] = struct{}{}
		}

		polices, err = m.copyGroupingPolicies()
		if err != nil {
			return nil, fmt.Errorf("GetFilteredNamedGroupingPolicy: %w", err)
		}
		casbinStoragePolicies = collectStaleRoles(polices, casbinStoragePoliciesMap, casbinStoragePolicies)
	} else {
		for _, name := range names {
			polices, err := m.casbin.GetFilteredNamedPolicy("p", 0, conv.PrefixRoleName(name))
			if err != nil {
				return nil, fmt.Errorf("GetFilteredNamedPolicy: %w", err)
			}
			casbinStoragePolicies = append(casbinStoragePolicies, polices)

			for _, p := range polices {
				// e.g. policy line in casbin -> role:roleName resource verb domain, that's why p[0]
				casbinStoragePoliciesMap[p[0]] = struct{}{}
			}

			polices, err = m.casbin.GetFilteredNamedGroupingPolicy("g", 1, conv.PrefixRoleName(name))
			if err != nil {
				return nil, fmt.Errorf("GetFilteredNamedGroupingPolicy: %w", err)
			}
			casbinStoragePolicies = collectStaleRoles(polices, casbinStoragePoliciesMap, casbinStoragePolicies)
		}
	}
	policies, err := conv.CasbinPolicies(m.logger, m.namespacesEnabled, casbinStoragePolicies...)
	if err != nil {
		return nil, fmt.Errorf("CasbinPolicies: %w", err)
	}
	// The marker is bookkeeping, not a role. Dropping it here hides it from
	// listings and from lookups by name alike.
	delete(policies, conv.BackupPrincipalsMigratedRole)
	for _, rolePolicies := range policies {
		sortPolicies(rolePolicies)
	}
	return policies, nil
}

// sortPolicies orders the policies of one role by resource, domain and verb.
//
// The stored order is not stable. casbin keeps the policies of all roles in one
// list, and removing a policy moves the last entry of that list into the freed
// slot. Removing a permission from one role can therefore change the stored
// order of another role's policies. Sorting on read makes a role return its
// permissions in the same order for as long as the permissions are the same.
func sortPolicies(policies []authorization.Policy) {
	slices.SortStableFunc(policies, func(a, b authorization.Policy) int {
		return cmp.Or(
			strings.Compare(a.Resource, b.Resource),
			strings.Compare(a.Domain, b.Domain),
			strings.Compare(a.Verb, b.Verb),
		)
	})
}

// copyPolicies returns every p row in a slice casbin does not hold. GetNamedPolicy
// returns casbin's own slice, which RemovePermissions rewrites in place. The
// filtered read copies it under casbin's lock.
func (m *Manager) copyPolicies() ([][]string, error) {
	return m.casbin.GetFilteredNamedPolicy("p", 0)
}

// copyGroupingPolicies is copyPolicies for the g rows, which RevokeRolesForUser
// rewrites in place.
func (m *Manager) copyGroupingPolicies() ([][]string, error) {
	return m.casbin.GetFilteredNamedGroupingPolicy("g", 0)
}

// ListGroupingSubjects returns the subject key of every role-assignment row
// (each a `<prefix>:<user>` or `<prefix>:<group>` string).
func (m *Manager) ListGroupingSubjects() ([]string, error) {
	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	rows, err := m.copyGroupingPolicies()
	if err != nil {
		return nil, fmt.Errorf("GetFilteredNamedGroupingPolicy: %w", err)
	}
	subjects := make([]string, 0, len(rows))
	for _, r := range rows {
		if len(r) > 0 {
			subjects = append(subjects, r[0])
		}
	}
	return subjects, nil
}

// NamespaceSubject is a direct (db/oidc) principal holding at least one role
// assignment bound to a namespace. ID is the user id without the auth-type
// prefix, e.g. "customer1:bob".
type NamespaceSubject struct {
	ID       string
	AuthType authentication.AuthType
}

// NamespaceLocalRBAC returns the namespace-local role names and the distinct
// direct (db/oidc) principals whose role assignments belong to namespace. It is
// the single source of "what RBAC belongs to a namespace": the removal-block
// gate counts this set and the delete cascade revokes/deletes exactly it, so
// the two stay consistent by construction. Group assignments are global and so
// are excluded — a namespace-named group can't block its namespace's removal.
func (m *Manager) NamespaceLocalRBAC(namespace string) (roles []string, subjects []NamespaceSubject, err error) {
	all, err := m.GetRoles()
	if err != nil {
		return nil, nil, fmt.Errorf("GetRoles: %w", err)
	}
	for name := range all {
		if namespacing.NamespaceFromQualified(name) == namespace {
			roles = append(roles, name)
		}
	}
	rows, err := m.ListGroupingSubjects()
	if err != nil {
		return nil, nil, fmt.Errorf("ListGroupingSubjects: %w", err)
	}
	seen := map[NamespaceSubject]struct{}{}
	for _, s := range rows {
		user, authType, ns, err := conv.SubjectNamespace(s)
		if err != nil {
			// A row we can't parse must not be silently dropped: an undercount
			// here lets the removal-block gate read zero and remove a namespace
			// while an assignment survives.
			return nil, nil, fmt.Errorf("SubjectNamespace %q: %w", s, err)
		}
		// A zero auth type marks a global group subject.
		if authType == "" || ns != namespace {
			continue
		}
		subject := NamespaceSubject{ID: user, AuthType: authType}
		if _, ok := seen[subject]; ok {
			continue
		}
		seen[subject] = struct{}{}
		subjects = append(subjects, subject)
	}
	return roles, subjects, nil
}

// CountNamespaceLocalRBAC returns the number of namespace-local roles plus
// direct-principal assignments in the namespace. Removal of a namespace entity
// is blocked while this is non-zero.
func (m *Manager) CountNamespaceLocalRBAC(namespace string) (int, error) {
	roles, subjects, err := m.NamespaceLocalRBAC(namespace)
	if err != nil {
		return 0, err
	}
	return len(roles) + len(subjects), nil
}

func (m *Manager) RemovePermissions(roleName string, permissions []*authorization.Policy) error {
	m.restoreLock.Lock()
	defer m.restoreLock.Unlock()

	changed := false
	for _, permission := range permissions {
		ok, err := m.casbin.RemoveNamedPolicy("p", conv.PrefixRoleName(roleName), permission.Resource, permission.Verb, permission.Domain)
		if err != nil {
			return fmt.Errorf("RemoveNamedPolicy: %w", err)
		}
		// Removing an already-absent permission is a no-op; keep going so the
		// rest of the batch is still removed.
		if ok {
			changed = true
		}
	}
	if !changed {
		return nil
	}
	if err := m.casbin.InvalidateCache(); err != nil {
		return fmt.Errorf("InvalidateCache: %w", err)
	}
	return nil
}

func (m *Manager) HasPermission(roleName string, permission *authorization.Policy) (bool, error) {
	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	policy, err := m.casbin.HasNamedPolicy("p", conv.PrefixRoleName(roleName), permission.Resource, permission.Verb, permission.Domain)
	if err != nil {
		return false, fmt.Errorf("HasNamedPolicy: %w", err)
	}
	return policy, nil
}

func (m *Manager) DeleteRoles(roles ...string) error {
	m.restoreLock.Lock()
	defer m.restoreLock.Unlock()

	changed := false
	for _, roleName := range roles {
		// Assignments go before permissions. In the other order, a failed second removal
		// leaves g rows with no p rows, which getRoles returns as a role with no
		// permissions. Callers who lack the deleted role's permissions may see such a role.
		roleAssignmentsRemoved, err := m.casbin.RemoveFilteredGroupingPolicy(1, conv.PrefixRoleName(roleName))
		if err != nil {
			return fmt.Errorf("RemoveFilteredGroupingPolicy: %w", err)
		}
		roleRemoved, err := m.casbin.RemoveFilteredNamedPolicy("p", 0, conv.PrefixRoleName(roleName))
		if err != nil {
			return fmt.Errorf("RemoveFilteredNamedPolicy: %w", err)
		}

		// deletes are idempotent: an already-absent role is a no-op, but other
		// roles in the batch may still have been removed, so keep going.
		if roleRemoved || roleAssignmentsRemoved {
			changed = true
		}
	}
	if !changed {
		return nil
	}
	if err := m.casbin.InvalidateCache(); err != nil {
		return fmt.Errorf("InvalidateCache: %w", err)
	}
	return nil
}

// AddRolesFroUser NOTE: user has to be prefixed by user:, group:, key: etc.
// see func PrefixUserName(user) it will prefix username and nop-op if already prefixed
func (m *Manager) AddRolesForUser(user string, roles []string) error {
	m.restoreLock.Lock()
	defer m.restoreLock.Unlock()

	if !conv.NameHasPrefix(user) {
		return errors.New("user does not contain a prefix")
	}

	// Check every row before writing any, so a refused call stores nothing.
	for _, role := range roles {
		if err := conv.ValidateStorableRow("g", user, conv.PrefixRoleName(role)); err != nil {
			return err
		}
	}

	for _, role := range roles {
		if _, err := m.casbin.AddRoleForUser(user, conv.PrefixRoleName(role)); err != nil {
			return fmt.Errorf("AddRoleForUser: %w", err)
		}
	}
	if err := m.casbin.InvalidateCache(); err != nil {
		return fmt.Errorf("InvalidateCache: %w", err)
	}
	return nil
}

func (m *Manager) GetRolesForUserOrGroup(userName string, authType authentication.AuthType, isGroup bool) (map[string][]authorization.Policy, error) {
	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	var rolesNames []string
	var err error
	if isGroup {
		rolesNames, err = m.casbin.GetRolesForUser(conv.PrefixGroupName(userName))
		if err != nil {
			return nil, fmt.Errorf("GetRolesForUserOrGroup: %w", err)
		}
	} else {
		rolesNames, err = m.casbin.GetRolesForUser(conv.UserNameWithTypeFromId(userName, authType))
		if err != nil {
			return nil, fmt.Errorf("GetRolesForUserOrGroup: %w", err)
		}
	}
	if len(rolesNames) == 0 {
		return map[string][]authorization.Policy{}, err
	}
	roles, err := m.getRoles(rolesNames...)
	if err != nil {
		return nil, fmt.Errorf("GetRoles: %w", err)
	}
	return roles, err
}

func (m *Manager) GetUsersOrGroupForRole(roleName string, authType authentication.AuthType, isGroup bool) ([]string, error) {
	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	pusers, err := m.casbin.GetUsersForRole(conv.PrefixRoleName(roleName))
	if err != nil {
		return nil, fmt.Errorf("GetUsersOrGroupForRole: %w", err)
	}
	users := make([]string, 0, len(pusers))
	for idx := range pusers {
		userOrGroup, prefix, err := conv.GetUserAndPrefix(pusers[idx])
		if err != nil {
			return nil, fmt.Errorf("GetUserAndPrefix: %w", err)
		}
		if userOrGroup == conv.InternalPlaceHolder {
			continue
		}
		if isGroup {
			if authType == authentication.AuthTypeOIDC && strings.HasPrefix(conv.OIDC_GROUP_NAME_PREFIX, prefix) {
				users = append(users, userOrGroup)
			}
		} else {
			if prefix == string(authType) {
				users = append(users, userOrGroup)
			}
		}
	}
	return users, nil
}

func (m *Manager) RevokeRolesForUser(userName string, roles ...string) error {
	m.restoreLock.Lock()
	defer m.restoreLock.Unlock()

	if !conv.NameHasPrefix(userName) {
		return errors.New("user does not contain a prefix")
	}

	for _, roleName := range roles {
		if _, err := m.casbin.DeleteRoleForUser(userName, conv.PrefixRoleName(roleName)); err != nil {
			return fmt.Errorf("DeleteRoleForUser: %w", err)
		}
	}
	if err := m.casbin.InvalidateCache(); err != nil {
		return fmt.Errorf("InvalidateCache: %w", err)
	}
	return nil
}

// apiManagedBuiltInGroupings returns the admin and viewer assignments whose subject
// keep accepts. keep receives the full subject string, such as "db:ns1:alice".
func (m *Manager) apiManagedBuiltInGroupings(keep func(subject string) bool) ([][]string, error) {
	var out [][]string
	for _, role := range authorization.ApiManagedBuiltInRoles {
		gs, err := m.casbin.GetFilteredNamedGroupingPolicy("g", 1, conv.PrefixRoleName(role))
		if err != nil {
			return nil, fmt.Errorf("GetFilteredNamedGroupingPolicy: %w", err)
		}
		for _, g := range gs {
			if len(g) == 0 {
				continue
			}
			if keep(g[0]) {
				out = append(out, g)
			}
		}
	}
	return out, nil
}

// BuiltInAssignments returns a snapshot of the given db users' admin and viewer
// assignments, nil when they hold none. Each id matches the subject "db:<id>"
// exactly, so a namespaced user is passed qualified ("ns1:alice").
func (m *Manager) BuiltInAssignments(userIDs ...string) ([]byte, error) {
	if m == nil || m.casbin == nil {
		return nil, nil
	}

	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	subjects := make(map[string]struct{}, len(userIDs))
	for _, id := range userIDs {
		subjects[conv.UserNameWithTypeFromId(id, authentication.AuthTypeDb)] = struct{}{}
	}
	groupingPolicy, err := m.apiManagedBuiltInGroupings(func(subject string) bool {
		_, ok := subjects[subject]
		return ok
	})
	if err != nil {
		return nil, err
	}
	if len(groupingPolicy) == 0 {
		return nil, nil
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(snapshot{
		GroupingPolicy: groupingPolicy,
		Version:        SnapshotVersionLatest,
	}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// OIDCBuiltInAssignments returns a snapshot of the admin and viewer assignments
// held by OIDC users of the given namespaces, nil when none match. A requested
// name counts only when this cluster lists it as a namespace, so "urn" never
// selects "oidc:urn:x". The blob names its namespaces so a restore can strip its rows.
func (m *Manager) OIDCBuiltInAssignments(namespaces ...string) ([]byte, error) {
	if m == nil || m.casbin == nil || m.namespaces == nil {
		return nil, nil
	}

	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	requested := make(map[string]struct{}, len(namespaces))
	for _, ns := range namespaces {
		requested[ns] = struct{}{}
	}
	confirmed := map[string]struct{}{}
	for _, ns := range m.namespaces.List() {
		if _, ok := requested[ns.Name]; ok {
			confirmed[ns.Name] = struct{}{}
		}
	}
	if len(confirmed) == 0 {
		return nil, nil
	}

	groupingPolicy, err := m.apiManagedBuiltInGroupings(func(subject string) bool {
		_, authType, ns, err := conv.SubjectNamespace(subject)
		if err != nil || authType != authentication.AuthTypeOIDC {
			return false
		}
		_, ok := confirmed[ns]
		return ok
	})
	if err != nil {
		return nil, err
	}
	if len(groupingPolicy) == 0 {
		return nil, nil
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(snapshot{
		GroupingPolicy: groupingPolicy,
		Version:        SnapshotVersionLatest,
		Namespaces:     m.referencedNamespaces(nil, groupingPolicy),
	}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// MergeSnapshots concatenates two snapshots' rows into one blob that strips and
// restores as each side would alone. An empty side returns the other unchanged;
// duplicate rows are kept; the result carries a's Version. Callers pass the
// carried built-in assignments as b.
func MergeSnapshots(a, b []byte) ([]byte, error) {
	if len(b) == 0 {
		return a, nil
	}
	if len(a) == 0 {
		return b, nil
	}

	var sa, sb snapshot
	if err := json.Unmarshal(a, &sa); err != nil {
		return nil, fmt.Errorf("merge snapshots: decode first: %w", err)
	}
	if err := json.Unmarshal(b, &sb); err != nil {
		return nil, fmt.Errorf("merge snapshots: decode second: %w", err)
	}

	// A non-empty merged list turns off the strip's role-name fallback for every
	// row, so a side without its own list contributes its role-name namespaces
	// whenever the other side would make the merged list non-empty. Each side's
	// rows then strip under at least the set they would strip under alone.
	effective := func(s, other snapshot) []string {
		if len(s.Namespaces) > 0 {
			return s.Namespaces
		}
		if len(other.Namespaces) > 0 {
			return roleNameNamespaces(s)
		}
		return nil
	}
	namespaces := slices.Concat(effective(sa, sb), effective(sb, sa))
	slices.Sort(namespaces)

	// Overlaps duplicate rows (an older participant uploads a namespace's whole
	// built-in set, repeating carried ones); casbin's batch add skips repeats and
	// the strip's collision check counts source names, not rows. Keeping a's
	// Version lets Restore run the V0 upgrade, which leaves b's carried db and
	// oidc subject rows unchanged.
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(snapshot{
		Policy:         slices.Concat(sa.Policy, sb.Policy),
		GroupingPolicy: slices.Concat(sa.GroupingPolicy, sb.GroupingPolicy),
		Version:        sa.Version,
		Namespaces:     slices.Compact(namespaces),
	}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// ReplaceDynamicUserAssignments returns backup with its dynamic-user role
// assignments swapped for target's.
//
// A dynamic-user row is a g-row (role assignment) whose subject is "db:<id>".
// The id is not the role placeholder and is not in staticAPIKeyUsers.
//
// The result keeps every backup p-row (permission) and every backup g-row that
// is not a dynamic-user row. It then adds each target dynamic-user row whose
// role is live. A role is live if it is built in, or if a kept row defines or
// assigns it. Target rows for other roles are dropped: they would bring the
// role back as an empty role.
//
// An empty backup is returned unchanged. The result keeps backup's Version and
// Namespaces.
func ReplaceDynamicUserAssignments(backup, target []byte, staticAPIKeyUsers []string) ([]byte, error) {
	if len(backup) == 0 {
		return backup, nil
	}

	var sb, st snapshot
	if err := json.Unmarshal(backup, &sb); err != nil {
		return nil, fmt.Errorf("replace dynamic user assignments: decode backup: %w", err)
	}
	// Manager.Snapshot returns an empty blob when RBAC holds no store.
	if len(target) > 0 {
		if err := json.Unmarshal(target, &st); err != nil {
			return nil, fmt.Errorf("replace dynamic user assignments: decode target: %w", err)
		}
	}

	isDynamicUserRow := dynamicUserRowClassifier(staticAPIKeyUsers)

	live := make(map[string]struct{}, len(authorization.BuiltInRoles))
	for _, r := range authorization.BuiltInRoles {
		live[conv.PrefixRoleName(r)] = struct{}{}
	}
	for _, p := range sb.Policy {
		if len(p) > 0 {
			live[p[0]] = struct{}{}
		}
	}
	var groupingPolicy [][]string
	for _, g := range sb.GroupingPolicy {
		if _, ok := isDynamicUserRow(g); ok {
			continue
		}
		groupingPolicy = append(groupingPolicy, g)
		if len(g) > 1 {
			live[g[1]] = struct{}{}
		}
	}
	for _, g := range st.GroupingPolicy {
		if _, ok := isDynamicUserRow(g); len(g) < 2 || !ok {
			continue
		}
		if _, ok := live[g[1]]; ok {
			groupingPolicy = append(groupingPolicy, g)
		}
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(snapshot{
		Policy:         sb.Policy,
		GroupingPolicy: groupingPolicy,
		Version:        sb.Version,
		Namespaces:     sb.Namespaces,
	}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DropMissingDynamicUserAssignments returns blob minus each dynamic-user row
// that current does not hold. A row matches only when every field is equal.
// All other rows are kept, so the result is a subset of blob.
//
// An empty blob is returned unchanged. An empty current drops every dynamic-user
// row. The result keeps blob's Version and Namespaces.
func DropMissingDynamicUserAssignments(blob, current []byte, staticAPIKeyUsers []string) ([]byte, error) {
	if len(blob) == 0 {
		return blob, nil
	}

	var sb, sc snapshot
	if err := json.Unmarshal(blob, &sb); err != nil {
		return nil, fmt.Errorf("drop missing dynamic user assignments: decode blob: %w", err)
	}
	// Manager.Snapshot returns an empty blob when RBAC holds no store.
	if len(current) > 0 {
		if err := json.Unmarshal(current, &sc); err != nil {
			return nil, fmt.Errorf("drop missing dynamic user assignments: decode current: %w", err)
		}
	}

	present := make(map[string]struct{}, len(sc.GroupingPolicy))
	for _, g := range sc.GroupingPolicy {
		present[fmt.Sprintf("%q", g)] = struct{}{}
	}
	isDynamicUserRow := dynamicUserRowClassifier(staticAPIKeyUsers)
	var groupingPolicy [][]string
	for _, g := range sb.GroupingPolicy {
		if _, ok := isDynamicUserRow(g); ok {
			if _, ok := present[fmt.Sprintf("%q", g)]; !ok {
				continue
			}
		}
		groupingPolicy = append(groupingPolicy, g)
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(snapshot{
		Policy:         sb.Policy,
		GroupingPolicy: groupingPolicy,
		Version:        sb.Version,
		Namespaces:     sb.Namespaces,
	}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// dynamicUserRowClassifier returns a function that takes a g-row. When the row
// assigns a role to a dynamic user, it returns that user's id and true.
// A subject that does not parse is never a dynamic user.
func dynamicUserRowClassifier(staticAPIKeyUsers []string) func(g []string) (string, bool) {
	static := make(map[string]struct{}, len(staticAPIKeyUsers))
	for _, u := range staticAPIKeyUsers {
		static[u] = struct{}{}
	}
	return func(g []string) (string, bool) {
		if len(g) == 0 {
			return "", false
		}
		user, prefix, err := conv.GetUserAndPrefix(g[0])
		if err != nil || prefix != string(authentication.AuthTypeDb) || user == conv.InternalPlaceHolder {
			return "", false
		}
		if _, ok := static[user]; ok {
			return "", false
		}
		return user, true
	}
}

// referencedNamespaces returns the namespaces the given rows refer to, in sorted order.
//
// Only the prefixes the strip has to resolve are candidates: role names, resource paths,
// and oidc subjects. A db subject is skipped because it strips unconditionally and never
// reads this set, so including it would record a namespace the blob does not otherwise
// mention. A candidate is kept only when the cluster confirms it is a real namespace,
// which is what separates a namespace prefix from a colon inside a global id such as
// "urn:foo".
//
// The result names only what these rows refer to, never every namespace on the cluster.
// A backup of one namespace must not disclose the others.
func (m *Manager) referencedNamespaces(policy, groupingPolicy [][]string) []string {
	if m.namespaces == nil {
		return nil
	}

	candidates := map[string]struct{}{}
	add := func(name string) {
		if ns := namespacing.NamespaceFromQualified(name); ns != "" {
			candidates[ns] = struct{}{}
		}
	}
	for _, p := range policy {
		if len(p) > 0 {
			add(conv.TrimRoleNamePrefix(p[0]))
		}
		if len(p) > 1 {
			// Rewrite is the only segment walker the package exposes. Returning each
			// segment unchanged makes it a read.
			_, _ = namespacing.RewriteNamespaceSegments(p[1], func(seg string) (string, error) {
				add(seg)
				return seg, nil
			})
		}
	}
	for _, g := range groupingPolicy {
		if len(g) > 1 {
			add(conv.TrimRoleNamePrefix(g[1]))
		}
		if len(g) > 0 {
			if user, prefix, err := conv.GetUserAndPrefix(g[0]); err == nil &&
				prefix == string(authentication.AuthTypeOIDC) {
				add(user)
			}
		}
	}
	if len(candidates) == 0 {
		return nil
	}

	known := map[string]struct{}{}
	for _, ns := range m.namespaces.List() {
		known[ns.Name] = struct{}{}
	}
	var out []string
	for ns := range candidates {
		if _, ok := known[ns]; ok {
			out = append(out, ns)
		}
	}
	slices.Sort(out)
	return out
}

// Snapshot is the RBAC state to be used for RAFT snapshots
type snapshot struct {
	Policy         [][]string `json:"roles_policies"`
	GroupingPolicy [][]string `json:"grouping_policies"`
	Version        int        `json:"version"`
	Namespaces     []string   `json:"namespaces,omitempty"`
}

// Snapshot serialises the RBAC state for RAFT snapshots and backups. Called with
// no roles it captures the whole store. Called with roles it keeps only those
// roles' rows: `p` rows are matched on p[0] and `g` rows on g[1], both of which
// hold the role name, so the assignments and the db:wv_internal_empty placeholder
// come along too. A selection of custom roles carries no admin or viewer assignments
// ([Manager.BuiltInAssignments] and [Manager.OIDCBuiltInAssignments] carry those).
func (m *Manager) Snapshot(roles ...string) ([]byte, error) {
	return m.buildSnapshot(roles, nil)
}

// ScopedSnapshot is [Manager.Snapshot] minus the dynamic-user role assignments
// of users not in forUsers. A backup that carries only some dynamic users calls
// it, so every carried assignment belongs to a carried user.
//
// forUsers holds user ids in the dynamic-user store's form: "ns1:alice" matches
// the subject "db:ns1:alice". An empty forUsers drops every dynamic-user
// assignment. All p-rows and all other g-rows are kept.
func (m *Manager) ScopedSnapshot(forUsers []string, roles ...string) ([]byte, error) {
	if m == nil {
		return []byte{}, nil
	}
	isDynamicUserRow := dynamicUserRowClassifier(StaticAPIKeyUsers(m.authNconf))
	carried := make(map[string]struct{}, len(forUsers))
	for _, u := range forUsers {
		carried[u] = struct{}{}
	}
	return m.buildSnapshot(roles, func(g []string) bool {
		user, ok := isDynamicUserRow(g)
		if !ok {
			return true
		}
		_, ok = carried[user]
		return ok
	})
}

// buildSnapshot encodes the rows that [Manager.Snapshot] selects for roles.
// If keepGrouping is non-nil, each g-row it returns false for is dropped.
// The drop happens before the namespace list is computed.
func (m *Manager) buildSnapshot(roles []string, keepGrouping func(g []string) bool) ([]byte, error) {
	if m == nil {
		return []byte{}, nil
	}
	if m.casbin == nil {
		return nil, nil
	}

	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	var policy, groupingPolicy [][]string
	if len(roles) == 0 {
		var err error
		policy, err = m.copyPolicies()
		if err != nil {
			return nil, err
		}
		groupingPolicy, err = m.copyGroupingPolicies()
		if err != nil {
			return nil, err
		}
	} else {
		for _, name := range roles {
			prefixed := conv.PrefixRoleName(name)
			ps, err := m.casbin.GetFilteredNamedPolicy("p", 0, prefixed)
			if err != nil {
				return nil, fmt.Errorf("GetFilteredNamedPolicy: %w", err)
			}
			gs, err := m.casbin.GetFilteredNamedGroupingPolicy("g", 1, prefixed)
			if err != nil {
				return nil, fmt.Errorf("GetFilteredNamedGroupingPolicy: %w", err)
			}
			// Every live role has at least the db:wv_internal_empty placeholder g-row,
			// so no rows at all means the role is not here. Fail rather than ship a
			// backup that is quietly missing a role.
			if len(ps) == 0 && len(gs) == 0 {
				return nil, fmt.Errorf("role %q not found in snapshot source", name)
			}
			policy = append(policy, ps...)
			groupingPolicy = append(groupingPolicy, gs...)
		}
		// A restore replaces the whole store. Without the marker row the
		// leader would rerun the migration and re-add grants that were removed
		// after it first ran.
		marker, err := m.casbin.GetFilteredNamedGroupingPolicy("g", 1, conv.PrefixRoleName(conv.BackupPrincipalsMigratedRole))
		if err != nil {
			return nil, fmt.Errorf("GetFilteredNamedGroupingPolicy: %w", err)
		}
		groupingPolicy = append(groupingPolicy, marker...)
	}
	if keepGrouping != nil {
		var kept [][]string
		for _, g := range groupingPolicy {
			if keepGrouping(g) {
				kept = append(kept, g)
			}
		}
		groupingPolicy = kept
	}

	// Use a buffer to stream the JSON encoding
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(snapshot{
		Policy:         policy,
		GroupingPolicy: groupingPolicy,
		Version:        SnapshotVersionLatest,
		Namespaces:     m.referencedNamespaces(policy, groupingPolicy),
	}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// ListAllRoles returns every role name known to the store, custom and built-in.
// includeRoles selectors are matched against this list.
func (m *Manager) ListAllRoles() ([]string, error) {
	roles, err := m.GetRoles()
	if err != nil {
		return nil, fmt.Errorf("GetRoles: %w", err)
	}
	return slices.Collect(maps.Keys(roles)), nil
}

// Restore replaces the policy store with a backup's snapshot.
func (m *Manager) Restore(b []byte, stripNamespaces bool) error {
	if m == nil || len(b) == 0 || m.casbin == nil {
		return nil
	}

	snapshot := snapshot{}
	if err := json.Unmarshal(b, &snapshot); err != nil {
		return fmt.Errorf("%w: decode json: %w", ErrRestoreRefused, err)
	}

	// Keep this above the write lock and ClearPolicy below. A colliding snapshot
	// has to be refused while the target's state is still untouched, otherwise a
	// rejected restore wipes the target's roles and then returns an error.
	if stripNamespaces {
		stripped, err := stripRBACSnapshot(snapshot, StaticAPIKeyUsers(m.authNconf))
		if err != nil {
			return fmt.Errorf("%w: %w", ErrRestoreRefused, err)
		}
		snapshot = stripped
	}

	// Like the strip above, refuse before ClearPolicy. A node rolled back to a
	// release that still writes policy.csv saves these rows there. A row the CSV
	// can't hold fails that release's next load, or loads as rows the snapshot
	// never had.
	if err := validateStorableRows("p", snapshot.Policy); err != nil {
		return fmt.Errorf("%w: %w", ErrRestoreRefused, err)
	}
	if err := validateStorableRows("g", snapshot.GroupingPolicy); err != nil {
		return fmt.Errorf("%w: %w", ErrRestoreRefused, err)
	}

	return m.replacePolicies(snapshot)
}

// RestoreRaftSnapshot replaces the policy store with a RAFT snapshot. It drops
// and logs each row a rolled-back release could not store in policy.csv.
// Refusing the snapshot would keep the node from starting or catching up, and
// dropping a row only removes a grant.
func (m *Manager) RestoreRaftSnapshot(b []byte) error {
	// Snapshots from releases before RAFT carried RBAC, and from earlier
	// releases running with RBAC disabled, have no RBAC field, and Store.Restore
	// skips them. This return treats an empty b the same way, so roles seeded
	// from policy.csv stay.
	if m == nil || len(b) == 0 || m.casbin == nil {
		return nil
	}

	snapshot := snapshot{}
	if err := json.Unmarshal(b, &snapshot); err != nil {
		return fmt.Errorf("restore snapshot: decode json: %w", err)
	}
	snapshot.Policy = m.dropUnstorableRows("p", snapshot.Policy)
	snapshot.GroupingPolicy = m.dropUnstorableRows("g", snapshot.GroupingPolicy)

	return m.replacePolicies(snapshot)
}

// replacePolicies clears the policy store and loads snapshot into it.
func (m *Manager) replacePolicies(snapshot snapshot) error {
	// Hold the write lock only for the casbin mutation and cache invalidation
	// so that concurrent Enforce() calls (which hold RLock) are blocked.
	// Unmarshalling is done above without the lock since it doesn't touch
	// shared state and can be expensive for large snapshots.
	m.restoreLock.Lock()
	defer m.restoreLock.Unlock()

	// we need to clear the policies before adding the new ones
	m.casbin.ClearPolicy()

	if _, err := m.casbin.AddPolicies(snapshot.Policy); err != nil {
		return fmt.Errorf("add policies: %w", err)
	}

	if _, err := m.casbin.AddGroupingPolicies(snapshot.GroupingPolicy); err != nil {
		return fmt.Errorf("add grouping policies: %w", err)
	}

	// ClearPolicy clears the model but not the role manager, so links for
	// assignments the snapshot lacks still grant access until this rebuild. It
	// runs before the V0 upgrade, which reads the links.
	if err := m.casbin.BuildRoleLinks(); err != nil {
		return fmt.Errorf("build role links: %w", err)
	}

	if snapshot.Version == SnapshotVersionV0 {
		if err := upgradePoliciesFrom129(m.casbin, true); err != nil {
			return fmt.Errorf("upgrade policies: %w", err)
		}

		if err := upgradeGroupingsFrom129(m.casbin, m.authNconf); err != nil {
			return fmt.Errorf("upgrade groupings: %w", err)
		}
	}

	// environment config needs to be applied again in case there were changes since the last snapshot
	if err := applyPredefinedRoles(m.casbin, m.rbacConf, m.authNconf, m.namespacesEnabled); err != nil {
		return fmt.Errorf("apply env config: %w", err)
	}

	// Invalidate the cache so the first Enforce() after the lock is released
	// evaluates against the restored policies. ClearPolicy() is not
	// overridden by SyncedCachedEnforcer and does not invalidate on its own.
	if err := m.casbin.InvalidateCache(); err != nil {
		return fmt.Errorf("restore snapshot: InvalidateCache: %w", err)
	}

	return nil
}

// BackupPrincipalMigration returns the rows each custom role still lacks.
// These are the rows conv.BackupPrincipalGrants derives from the role's
// backups collections rows. Roles that need no rows are absent.
// conv.BackupPrincipalsMigratedRole is always present with no rows, so
// upserting the result also writes the marker. Built-in roles are left out,
// because applyPredefinedRoles rewrites their rows on every load. It does not
// change the store.
func (m *Manager) BackupPrincipalMigration() (map[string][]authorization.Policy, error) {
	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	rows, err := m.copyPolicies()
	if err != nil {
		return nil, fmt.Errorf("copyPolicies: %w", err)
	}
	held := map[string]map[authorization.Policy]struct{}{}
	for _, row := range rows {
		if len(row) < 4 {
			continue
		}
		if held[row[0]] == nil {
			held[row[0]] = map[authorization.Policy]struct{}{}
		}
		held[row[0]][authorization.Policy{Resource: row[1], Verb: row[2], Domain: row[3]}] = struct{}{}
	}

	out := map[string][]authorization.Policy{conv.BackupPrincipalsMigratedRole: {}}
	for _, row := range rows {
		if len(row) < 4 {
			continue
		}
		name := conv.TrimRoleNamePrefix(row[0])
		if slices.Contains(authorization.BuiltInRoles, name) || name == conv.BackupPrincipalsMigratedRole {
			continue
		}
		for _, g := range conv.BackupPrincipalGrants(authorization.Policy{Resource: row[1], Verb: row[2], Domain: row[3]}) {
			if _, ok := held[row[0]][g]; ok {
				continue
			}
			held[row[0]][g] = struct{}{}
			out[name] = append(out[name], g)
		}
	}
	return out, nil
}

// BackupPrincipalsMigrated reports whether the store holds the placeholder
// row of conv.BackupPrincipalsMigratedRole. Upserting the result of
// BackupPrincipalMigration writes that row.
func (m *Manager) BackupPrincipalsMigrated() (bool, error) {
	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	ok, err := m.casbin.HasNamedGroupingPolicy("g",
		conv.UserNameWithTypeFromId(conv.InternalPlaceHolder, authentication.AuthTypeDb),
		conv.PrefixRoleName(conv.BackupPrincipalsMigratedRole))
	if err != nil {
		return false, fmt.Errorf("HasNamedGroupingPolicy: %w", err)
	}
	return ok, nil
}

func validateStorableRows(ptype string, rows [][]string) error {
	for _, row := range rows {
		if err := validateStorableRow(ptype, row); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) dropUnstorableRows(ptype string, rows [][]string) [][]string {
	return slices.DeleteFunc(rows, func(row []string) bool {
		err := validateStorableRow(ptype, row)
		if err != nil {
			m.logger.WithField("action", "restore_rbac_snapshot").
				Errorf("rbac_restore_dropped_row: restored the snapshot without this row: %v", err)
		}
		return err != nil
	})
}

func validateStorableRow(ptype string, row []string) error {
	return conv.ValidateStorableRow(append([]string{ptype}, row...)...)
}

// BatchEnforcers is not needed after some digging they just loop over requests,
// w.r.t.
// source code https://github.com/casbin/casbin/blob/master/enforcer.go#L872
// issue https://github.com/casbin/casbin/issues/710
func (m *Manager) checkPermissions(principal *models.Principal, resource, verb string) (bool, error) {
	m.restoreLock.RLock()
	defer m.restoreLock.RUnlock()

	// ConfinedNamespace returns "" for a principal failing namespacing.IsClassified.
	// With that "", namespaceAwareMatcher would skip its operator-only deny and
	// widen unqualified policy segments to every namespace.
	if m.namespacesEnabled && !namespacing.IsClassified(principal) {
		return false, nil
	}

	ns := namespacing.ConfinedNamespace(principal)

	// first check group permissions
	for _, group := range principal.Groups {
		allowed, err := m.casbin.Enforce(conv.PrefixGroupName(group), resource, verb, ns)
		if err != nil {
			return false, err
		}
		if allowed {
			return true, nil
		}
	}

	// If no group permissions, check user permissions
	user := conv.UserNameWithTypeFromPrincipal(principal)
	// The placeholder is assigned to every custom role, so a login under its name
	// would hold the permissions of all of them.
	if user == conv.InternalPlaceHolderUser {
		return false, nil
	}
	return m.casbin.Enforce(user, resource, verb, ns)
}

func prettyPermissionsActions(perm *models.Permission) string {
	if perm == nil || perm.Action == nil {
		return ""
	}
	return *perm.Action
}

func prettyPermissionsResources(principal *models.Principal, perm *models.Permission) string {
	res := ""
	if perm == nil {
		return ""
	}

	strip := func(s string) string { return namespacing.StripOwnNamespace(principal, s) }

	if perm.Backups != nil {
		s := fmt.Sprintf("Domain: %s,", authorization.BackupsDomain)
		if perm.Backups.Collection != nil && *perm.Backups.Collection != "" {
			s += fmt.Sprintf("Collection: %s", strip(*perm.Backups.Collection))
		}
		if perm.Backups.User != nil && *perm.Backups.User != "" {
			s += fmt.Sprintf(" User: %s", strip(*perm.Backups.User))
		}
		if perm.Backups.Role != nil && *perm.Backups.Role != "" {
			s += fmt.Sprintf(" Role: %s", strip(*perm.Backups.Role))
		}
		s = strings.TrimSuffix(s, ",")
		res += fmt.Sprintf("[%s]", s)
	}

	if perm.Data != nil {
		s := fmt.Sprintf("Domain: %s,", authorization.DataDomain)
		if perm.Data.Collection != nil && *perm.Data.Collection != "" {
			s += fmt.Sprintf(" Collection: %s,", strip(*perm.Data.Collection))
		}
		if perm.Data.Tenant != nil && *perm.Data.Tenant != "" {
			s += fmt.Sprintf(" Tenant: %s,", *perm.Data.Tenant)
		}
		s = strings.TrimSuffix(s, ",")
		res += fmt.Sprintf("[%s]", s)
	}

	if perm.Nodes != nil {
		s := fmt.Sprintf("Domain: %s,", authorization.NodesDomain)

		if perm.Nodes.Verbosity != nil && *perm.Nodes.Verbosity != "" {
			s += fmt.Sprintf(" Verbosity: %s,", *perm.Nodes.Verbosity)
		}
		if perm.Nodes.Collection != nil && *perm.Nodes.Collection != "" {
			s += fmt.Sprintf(" Collection: %s", strip(*perm.Nodes.Collection))
		}
		s = strings.TrimSuffix(s, ",")
		res += fmt.Sprintf("[%s]", s)
	}

	if perm.Roles != nil {
		s := fmt.Sprintf("Domain: %s,", authorization.RolesDomain)
		if perm.Roles.Role != nil && *perm.Roles.Role != "" {
			s += fmt.Sprintf(" Role: %s,", strip(*perm.Roles.Role))
		}
		s = strings.TrimSuffix(s, ",")
		res += fmt.Sprintf("[%s]", s)
	}

	if perm.Collections != nil {
		s := fmt.Sprintf("Domain: %s,", authorization.CollectionsDomain)

		if perm.Collections.Collection != nil && *perm.Collections.Collection != "" {
			s += fmt.Sprintf(" Collection: %s,", strip(*perm.Collections.Collection))
		}
		s = strings.TrimSuffix(s, ",")
		res += fmt.Sprintf("[%s]", s)
	}

	if perm.Tenants != nil {
		s := fmt.Sprintf("Domain: %s,", authorization.TenantsDomain)

		if perm.Tenants.Collection != nil && *perm.Tenants.Collection != "" {
			s += fmt.Sprintf(" Collection: %s,", strip(*perm.Tenants.Collection))
		}
		if perm.Tenants.Tenant != nil && *perm.Tenants.Tenant != "" {
			s += fmt.Sprintf(" Tenant: %s,", *perm.Tenants.Tenant)
		}
		s = strings.TrimSuffix(s, ",")
		res += fmt.Sprintf("[%s]", s)
	}

	if perm.Users != nil {
		s := fmt.Sprintf("Domain: %s,", authorization.UsersDomain)

		if perm.Users.Users != nil {
			s += fmt.Sprintf(" User: %s,", strip(*perm.Users.Users))
		}
		s = strings.TrimSuffix(s, ",")
		res += fmt.Sprintf("[%s]", s)
	}

	if perm.Replicate != nil {
		s := fmt.Sprintf("Domain: %s,", authorization.ReplicateDomain)

		if perm.Replicate.Collection != nil && *perm.Replicate.Collection != "" {
			s += fmt.Sprintf(" Collection: %s,", strip(*perm.Replicate.Collection))
		}
		if perm.Replicate.Shard != nil && *perm.Replicate.Shard != "" {
			s += fmt.Sprintf(" Shard: %s,", strip(*perm.Replicate.Shard))
		}
		s = strings.TrimSuffix(s, ",")
		res += fmt.Sprintf("[%s]", s)
	}

	if perm.Aliases != nil {
		s := fmt.Sprintf("Domain: %s,", authorization.AliasesDomain)

		if perm.Aliases.Collection != nil && *perm.Aliases.Collection != "" {
			s += fmt.Sprintf(" Collection: %s,", strip(*perm.Aliases.Collection))
		}
		if perm.Aliases.Alias != nil && *perm.Aliases.Alias != "" {
			s += fmt.Sprintf(" Alias: %s,", strip(*perm.Aliases.Alias))
		}
		s = strings.TrimSuffix(s, ",")
		res += fmt.Sprintf("[%s]", s)
	}

	return res
}

func prettyStatus(value bool) string {
	if value {
		return "success"
	}
	return "failed"
}

func collectStaleRoles(polices [][]string, casbinStoragePoliciesMap map[string]struct{}, casbinStoragePolicies [][][]string) [][][]string {
	for _, p := range polices {
		// ignore builtin roles
		if slices.Contains(authorization.BuiltInRoles, conv.TrimRoleNamePrefix(p[1])) {
			continue
		}
		// collect stale or empty roles
		if _, ok := casbinStoragePoliciesMap[p[1]]; !ok {
			// e.g. policy line in casbin -> g, user:wv_internal_empty, role:roleName, that's why p[1]
			casbinStoragePolicies = append(casbinStoragePolicies, [][]string{{
				p[1], conv.InternalPlaceHolder, conv.InternalPlaceHolder, "*",
			}})
		}
	}
	return casbinStoragePolicies
}
