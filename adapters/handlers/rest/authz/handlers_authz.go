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

package authz

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"github.com/go-openapi/runtime/middleware"
	"github.com/sirupsen/logrus"

	cerrors "github.com/weaviate/weaviate/adapters/handlers/rest/errors"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/authz"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/filter"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rolevisibility"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

const (
	roleNameMaxLength = 64
	roleNameRegexCore = `[A-Za-z][-_0-9A-Za-z]{0,254}`
)

var validateRoleNameRegex = regexp.MustCompile(`^` + roleNameRegexCore + `$`)

type authZHandlers struct {
	authorizer        authorization.Authorizer
	controller        ControllerAndGetUsers
	logger            logrus.FieldLogger
	metrics           *monitoring.PrometheusMetrics
	apiKeysConfigs    config.StaticAPIKey
	oidcConfigs       config.OIDC
	rbacconfig        rbacconf.Config
	namespacesEnabled bool
}

type ControllerAndGetUsers interface {
	authorization.Controller
	GetUsers(userIds ...string) (map[string]apikey.UserView, error)
}

// UserGetter looks up dynamic DB users.
type UserGetter interface {
	GetUsers(userIds ...string) (map[string]apikey.UserView, error)
}

// InertController protects stored RBAC state if a handler bypasses requireRBAC
// while RBAC is disabled. RBAC reads return zero values and mutations return
// nil without changing state. GetUsers delegates to Users because user existence
// is independent of RBAC.
type InertController struct {
	Users UserGetter
}

var _ ControllerAndGetUsers = InertController{}

func (InertController) UpdateRolesPermissions(map[string][]authorization.Policy) error {
	return nil
}

func (InertController) CreateRolesPermissions(map[string][]authorization.Policy) error {
	return nil
}

func (InertController) DeleteRoles(...string) error {
	return nil
}

func (InertController) AddRolesForUser(string, []string) error {
	return nil
}

func (InertController) RevokeRolesForUser(string, ...string) error {
	return nil
}

func (InertController) RemovePermissions(string, []*authorization.Policy) error {
	return nil
}

func (InertController) GetRoles(...string) (map[string][]authorization.Policy, error) {
	return nil, nil
}

func (InertController) GetRolesForUserOrGroup(string, authentication.AuthType, bool) (map[string][]authorization.Policy, error) {
	return nil, nil
}

func (InertController) GetUsersOrGroupForRole(string, authentication.AuthType, bool) ([]string, error) {
	return nil, nil
}

func (InertController) HasPermission(string, *authorization.Policy) (bool, error) {
	return false, nil
}

func (InertController) GetUsersOrGroupsWithRoles(bool, authentication.AuthType) ([]string, error) {
	return nil, nil
}

func (c InertController) GetUsers(userIds ...string) (map[string]apikey.UserView, error) {
	return c.Users.GetUsers(userIds...)
}

func requireRBAC[P any, H ~func(P, *models.Principal) middleware.Responder](enabled bool, handler H) H {
	if enabled {
		return handler
	}
	response := middleware.Error(http.StatusUnprocessableEntity, cerrors.ErrPayloadFromSingleErr(nil,
		errors.New("role management is not enabled because RBAC is disabled on this cluster")))
	return func(P, *models.Principal) middleware.Responder { return response }
}

func SetupHandlers(api *operations.WeaviateAPI, controller ControllerAndGetUsers,
	apiKeysConfigs config.StaticAPIKey, oidcConfigs config.OIDC, rconfig rbacconf.Config, namespacesEnabled bool, metrics *monitoring.PrometheusMetrics, authorizer authorization.Authorizer, logger logrus.FieldLogger,
) {
	h := &authZHandlers{
		controller:        controller,
		authorizer:        authorizer,
		rbacconfig:        rconfig,
		oidcConfigs:       oidcConfigs,
		apiKeysConfigs:    apiKeysConfigs,
		namespacesEnabled: namespacesEnabled,
		logger:            logger,
		metrics:           metrics,
	}

	// rbac role handlers
	api.AuthzCreateRoleHandler = requireRBAC(rconfig.Enabled, authz.CreateRoleHandlerFunc(h.createRole))
	api.AuthzGetRolesHandler = requireRBAC(rconfig.Enabled, authz.GetRolesHandlerFunc(h.getRoles))
	api.AuthzGetRoleHandler = requireRBAC(rconfig.Enabled, authz.GetRoleHandlerFunc(h.getRole))
	api.AuthzDeleteRoleHandler = requireRBAC(rconfig.Enabled, authz.DeleteRoleHandlerFunc(h.deleteRole))
	api.AuthzAddPermissionsHandler = requireRBAC(rconfig.Enabled, authz.AddPermissionsHandlerFunc(h.addPermissions))
	api.AuthzRemovePermissionsHandler = requireRBAC(rconfig.Enabled, authz.RemovePermissionsHandlerFunc(h.removePermissions))
	api.AuthzHasPermissionHandler = requireRBAC(rconfig.Enabled, authz.HasPermissionHandlerFunc(h.hasPermission))

	// rbac users handlers
	api.AuthzGetRolesForUserHandler = requireRBAC(rconfig.Enabled, authz.GetRolesForUserHandlerFunc(h.getRolesForUser))
	api.AuthzGetUsersForRoleHandler = requireRBAC(rconfig.Enabled, authz.GetUsersForRoleHandlerFunc(h.getUsersForRole))
	api.AuthzGetUsersForRoleDeprecatedHandler = requireRBAC(rconfig.Enabled, authz.GetUsersForRoleDeprecatedHandlerFunc(h.getUsersForRoleDeprecated))
	api.AuthzAssignRoleToUserHandler = requireRBAC(rconfig.Enabled, authz.AssignRoleToUserHandlerFunc(h.assignRoleToUser))
	api.AuthzRevokeRoleFromUserHandler = requireRBAC(rconfig.Enabled, authz.RevokeRoleFromUserHandlerFunc(h.revokeRoleFromUser))
	api.AuthzGetRolesForUserDeprecatedHandler = requireRBAC(rconfig.Enabled, authz.GetRolesForUserDeprecatedHandlerFunc(h.getRolesForUserDeprecated))

	// rbac group handlers
	api.AuthzAssignRoleToGroupHandler = requireRBAC(rconfig.Enabled, authz.AssignRoleToGroupHandlerFunc(h.assignRoleToGroup))
	api.AuthzRevokeRoleFromGroupHandler = requireRBAC(rconfig.Enabled, authz.RevokeRoleFromGroupHandlerFunc(h.revokeRoleFromGroup))
	api.AuthzGetRolesForGroupHandler = requireRBAC(rconfig.Enabled, authz.GetRolesForGroupHandlerFunc(h.getRolesForGroup))
	api.AuthzGetGroupsHandler = requireRBAC(rconfig.Enabled, authz.GetGroupsHandlerFunc(h.getGroups))
	api.AuthzGetGroupsForRoleHandler = requireRBAC(rconfig.Enabled, authz.GetGroupsForRoleHandlerFunc(h.getGroupsForRole))
}

// authorizeRoleScopes checks that the caller may manage roleName and, with MATCH
// scope, that it holds every policy for a subject in targetNamespace. Callers
// pass "" where nobody who already holds the role gains a permission.
func (h *authZHandlers) authorizeRoleScopes(ctx context.Context, principal *models.Principal, targetNamespace, originalVerb string, policies []authorization.Policy, roleName string) error {
	// The error will be accumulated with each check. We first verify if the user has the necessary permissions.
	// If not, we check for matching permissions and authorize each permission being added or removed from the role.
	// NOTE: logic is inverted for error checks if err == nil
	var err error

	// ALL scope is for unconfined (global) principals only; a principal confined
	// to a namespace is always forced through the MATCH path, where it must
	// already hold each permission, so an ALL-scoped grant it somehow holds can't
	// escalate to cluster-wide role management.
	confinedToNamespace := rolevisibility.CallerConfined(h.namespacesEnabled, principal)
	if !confinedToNamespace {
		if err = h.authorizer.Authorize(ctx, principal, authorization.VerbWithScope(originalVerb, authorization.ROLE_SCOPE_ALL), authorization.Roles(roleName)...); err == nil {
			return nil
		}
	}

	// Check if user can manage roles with matching permissions
	if err = h.authorizer.Authorize(ctx, principal, authorization.VerbWithScope(originalVerb, authorization.ROLE_SCOPE_MATCH), authorization.Roles(roleName)...); err == nil {
		// Verify user has all permissions they're trying to grant.
		return rolevisibility.AuthorizeRolePermissions(ctx, h.authorizer, h.namespacesEnabled, principal, targetNamespace, map[string][]authorization.Policy{roleName: policies})
	}

	return fmt.Errorf("can only create roles with less or equal permissions as the current user: %w", err)
}

// validateLocalRoleAssignment blocks assigning a namespace-local role unless the
// caller is confined to that role's namespace. A local role is managed entirely
// within its namespace, so a global operator (and any cross-namespace caller)
// cannot assign it; global roles carry no namespace and assign anywhere. This is
// what keeps a namespace1 role from ever reaching a namespace2 (or global)
// subject. No-op on NS-disabled clusters, where ':' is a valid name character.
func (h *authZHandlers) validateLocalRoleAssignment(principal *models.Principal, roleNames []string) error {
	if !h.namespacesEnabled {
		return nil
	}
	callerNS := namespacing.ConfinedNamespace(principal)
	for _, roleName := range roleNames {
		if ns := namespacing.NamespaceFromQualified(roleName); ns != "" && ns != callerNS {
			return fmt.Errorf("a namespace-local role can only be assigned by an administrator of its own namespace")
		}
	}
	return nil
}

// validateLocalRoleModification blocks editing a namespace-local role's
// permissions unless the caller is confined to that role's namespace. A global
// operator's bare resources would be stored unqualified inside the role, and it
// cannot express the qualified form; global roles carry no namespace and stay
// editable. No-op on NS-disabled clusters.
func (h *authZHandlers) validateLocalRoleModification(principal *models.Principal, roleName string) error {
	if !h.namespacesEnabled {
		return nil
	}
	if ns := namespacing.NamespaceFromQualified(roleName); ns != "" && ns != namespacing.ConfinedNamespace(principal) {
		return fmt.Errorf("a namespace-local role can only be modified by an administrator of its own namespace")
	}
	return nil
}

// validateOperatorRoleAssignmentToUser blocks assigning an operator-reserved
// global role to a namespaced user. Keyed on the target's namespace, not the
// caller's, so even an operator cannot pull a reserved global role into a
// namespace. No-op on NS-disabled clusters and for global targets.
func (h *authZHandlers) validateOperatorRoleAssignmentToUser(targetNamespace string, roleNames []string) error {
	if !h.namespacesEnabled || targetNamespace == "" {
		return nil
	}
	for _, roleName := range roleNames {
		if namespacing.NamespaceFromQualified(roleName) == "" && authorization.IsOperatorReservedRoleName(namespacing.StripQualification(roleName)) {
			return fmt.Errorf("this role cannot be assigned to a namespaced user")
		}
	}
	return nil
}

// roleExists backs ResolveRoleName's local-then-global lookup.
func (h *authZHandlers) roleExists(name string) (bool, error) {
	roles, err := h.controller.GetRoles(name)
	if err != nil {
		return false, fmt.Errorf("GetRoles: %w", err)
	}
	return len(roles) > 0, nil
}

// authorizeRoleRead reports whether the caller may read a role's full body.
// NS-disabled gates on the role-name matcher; NS-enabled gates on content scope.
func (h *authZHandlers) authorizeRoleRead(ctx context.Context, principal *models.Principal, roleName string, policies []authorization.Policy) error {
	if !h.namespacesEnabled {
		return h.authorizeRoleScopes(ctx, principal, "", authorization.READ, nil, roleName)
	}
	if !rolevisibility.RolePoliciesVisibleToPrincipal(ctx, h.authorizer, h.namespacesEnabled, principal, policies) {
		return fmt.Errorf("insufficient permissions to view role %q", namespacing.StripOwnNamespace(principal, roleName))
	}
	return nil
}

type roleReadOutcome int

const (
	roleReadOK roleReadOutcome = iota
	roleReadNotFound
	roleReadBadRequest
	roleReadForbidden
	roleReadInternalErr
)

// resolveRoleNameForCaller resolves a caller-supplied role name to its stored
// form, reporting an operator-reserved global role as not found for any caller
// that is not a global operator. Keeps a reserved role's existence from leaking
// through the assign/revoke/update/delete responses, mirroring the read paths.
func (h *authZHandlers) resolveRoleNameForCaller(principal *models.Principal, rawID string) (string, error) {
	if err := validateRoleID(rawID); err != nil {
		return "", err
	}
	stored, err := namespacing.ResolveRoleName(principal, h.namespacesEnabled, rawID, h.roleExists)
	if err != nil {
		return "", err
	}
	// A namespace named "role" qualifies a bare name into a global role's casbin key.
	if err := validateRoleID(stored); err != nil {
		return "", err
	}
	if rolevisibility.RoleOperatorReservedFromCaller(h.namespacesEnabled, principal, stored) {
		return "", namespacing.ErrRoleNotFound
	}
	return stored, nil
}

// resolveRoleForRead resolves a caller-supplied role name to its stored form
// and gates a role-target read: NS-disabled on the role-name matcher,
// NS-enabled on content scope (resolve local-then-global, then verify the
// caller holds every permission the role grants). The outcome maps to the
// caller's own responder; err carries the message for the non-OK outcomes.
// policies is the resolved role's stored policies, populated only on the
// NS-enabled OK path (where they are fetched for the content-scope gate) so
// callers needing them avoid a second GetRoles; it is nil otherwise.
func (h *authZHandlers) resolveRoleForRead(ctx context.Context, principal *models.Principal, rawID string) (roleID string, policies []authorization.Policy, outcome roleReadOutcome, err error) {
	if !h.namespacesEnabled {
		if err := validateRoleID(rawID); err != nil {
			return "", nil, roleReadBadRequest, err
		}
		if err := h.authorizeRoleScopes(ctx, principal, "", authorization.READ, nil, rawID); err != nil {
			return "", nil, roleReadForbidden, err
		}
		return rawID, nil, roleReadOK, nil
	}
	stored, err := h.resolveRoleNameForCaller(principal, rawID)
	if errors.Is(err, namespacing.ErrRoleNotFound) {
		return "", nil, roleReadNotFound, nil
	}
	if errors.Is(err, namespacing.ErrInvalidRoleName) {
		return "", nil, roleReadBadRequest, err
	}
	if err != nil {
		return "", nil, roleReadInternalErr, err
	}
	roles, err := h.controller.GetRoles(stored)
	if err != nil {
		return "", nil, roleReadInternalErr, fmt.Errorf("GetRoles: %w", err)
	}
	storedPolicies, ok := roles[stored]
	if !ok {
		// Role removed between the resolve and the fetch.
		return "", nil, roleReadNotFound, nil
	}
	if !rolevisibility.RoleVisibleToCaller(ctx, h.authorizer, h.namespacesEnabled, principal, stored, storedPolicies) {
		return "", nil, roleReadForbidden, errors.New("insufficient permissions to view role")
	}
	return stored, storedPolicies, roleReadOK, nil
}

// authorizeAssignRolePermissions blocks privilege escalation via role
// assignment: the caller must already hold every permission the assigned roles
// grant, else assign_and_revoke_users alone could be used to grant admin.
func (h *authZHandlers) authorizeAssignRolePermissions(ctx context.Context, principal *models.Principal, targetNamespace string, roles map[string][]authorization.Policy) error {
	if err := rolevisibility.AuthorizeRolePermissions(ctx, h.authorizer, h.namespacesEnabled, principal, targetNamespace, roles); err != nil {
		return fmt.Errorf("can only assign roles with less or equal permissions as the current user: %w", err)
	}
	return nil
}

// withBackupPrincipalGrants maintains legacy behaviour with clients on create. In short,
// it adds the users and roles backup wildcards for each backups collections policy
// in the input on role insert, ensuring that the role is given the derived backup grants
// when they don't request them due to their outdated client.
//
// TODO: remove the legacy view three releases after the
// X-Weaviate-Accept-Backup-Principals header was introduced.
func withBackupPrincipalGrants(policies []authorization.Policy) []authorization.Policy {
	out := slices.Clone(policies)
	for _, p := range policies {
		for _, grant := range conv.BackupPrincipalGrants(p) {
			if !slices.Contains(out, grant) {
				out = append(out, grant)
			}
		}
	}
	return out
}

// backupPrincipalRemovals maintains legacy behaviour with clients on remove. In short,
// it returns the users and roles backup wildcards that should also be removed when
// a backups collections policy is removed, ensuring that the role loses the derived
// backup grants even if the client does not explicitly request them. The result
// includes wildcards the role does not store, because Store.Execute can run the
// migration that adds them just before it applies the removal. Removing an
// absent row is a no-op.
//
// TODO: remove the legacy view three releases after the
// X-Weaviate-Accept-Backup-Principals header was introduced.
func backupPrincipalRemovals(removed, stored []authorization.Policy) []authorization.Policy {
	var extras []authorization.Policy
	for _, p := range removed {
		grants := conv.BackupPrincipalGrants(p)
		if grants == nil || !slices.Contains(stored, p) {
			continue
		}
		if slices.ContainsFunc(stored, func(s authorization.Policy) bool {
			return s.Verb == p.Verb && conv.BackupPrincipalGrants(s) != nil && !slices.Contains(removed, s)
		}) {
			continue
		}
		for _, grant := range grants {
			if !slices.Contains(removed, grant) && !slices.Contains(extras, grant) {
				extras = append(extras, grant)
			}
		}
	}
	return extras
}

// loggedPermissions appends extras to requested, so a role-change log line
// names every row the write was asked to store or remove. A removal can name
// rows the role does not hold.
func (h *authZHandlers) loggedPermissions(requested []*models.Permission, extras []authorization.Policy) []*models.Permission {
	if len(extras) == 0 {
		return requested
	}
	// PoliciesToPermission always returns a nil error. It skips any policy it
	// cannot convert.
	perms, _ := conv.PoliciesToPermission(h.logger, true, extras...)
	return slices.Concat(requested, perms)
}

// logUnstorableInput names who sent a value the policy file cannot store, since
// the handlers refuse it before Authorize writes an audit line. It cuts the value
// to conv.MaxTargetLength bytes, so a long request cannot make a long log line.
func (h *authZHandlers) logUnstorableInput(principal *models.Principal, action, what, value string, err error) {
	fields := logrus.Fields{
		"action":    action,
		"component": authorization.ComponentName,
	}
	if principal != nil {
		fields["user"] = principal.Username
	}
	if len(value) > conv.MaxTargetLength {
		fields["length"] = len(value)
		value = value[:conv.MaxTargetLength] + "..."
	}
	h.logger.WithFields(fields).Warnf("refused %s %q: %v", what, value, err)
}

func (h *authZHandlers) createRole(params authz.CreateRoleParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	if *params.Body.Name == "" {
		return authz.NewCreateRoleBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("role name is required")))
	}

	if err := validateRoleName(*params.Body.Name); err != nil {
		return authz.NewCreateRoleBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("role name is invalid")))
	}

	if err := conv.ValidatePermissions(h.namespacesEnabled, conv.CheckCreate, params.Body.Permissions...); err != nil {
		return authz.NewCreateRoleUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("role permissions are invalid: %w", err)))
	}

	policies, err := conv.RolesToPolicies(params.Body)
	if err != nil {
		return authz.NewCreateRoleBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("invalid role: %w", err)))
	}

	if err := conv.ValidateStorablePolicies(policies[*params.Body.Name]); err != nil {
		h.logUnstorableInput(principal, "create_role", "permissions of role", *params.Body.Name, err)
		return authz.NewCreateRoleUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("role permissions are invalid: %w", err)))
	}

	if slices.Contains(authorization.BuiltInRoles, *params.Body.Name) {
		return authz.NewCreateRoleBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("you cannot create role with the same name as built-in role %s", *params.Body.Name)))
	}

	// The operator-reserved prefix is for operator-only global roles; a confined
	// caller submits a bare short name, so check it before it is namespace-qualified.
	if rolevisibility.CallerConfined(h.namespacesEnabled, principal) && authorization.IsOperatorReservedRoleName(*params.Body.Name) {
		return authz.NewCreateRoleUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("role name uses a reserved operator prefix")))
	}

	// A namespaced caller's role name is auto-prefixed with its namespace.
	roleName, err := namespacing.QualifyRoleNameForCreate(principal, h.namespacesEnabled, *params.Body.Name)
	if err != nil {
		return authz.NewCreateRoleUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	if err := validateRoleID(roleName); err != nil {
		return authz.NewCreateRoleUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	// Reject namespace-qualified resource paths up front (callers submit bare
	// names; a namespaced caller's are auto-prefixed below).
	rolePolicies := policies[*params.Body.Name]
	if err := conv.ValidateNoQualifiedNamespaceInPolicies(h.namespacesEnabled, principal, rolePolicies, false); err != nil {
		return authz.NewCreateRoleUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	// A namespaced caller's permission segments are auto-prefixed in place.
	if err := namespacing.QualifyRolePoliciesForCreate(principal, h.namespacesEnabled, rolePolicies); err != nil {
		return authz.NewCreateRoleUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	// Derived rows are authorized below like requested rows. They are appended
	// after the requested rows.
	requestedRows := len(rolePolicies)
	if !conv.AcceptsBackupPrincipals(params.HTTPRequest) {
		rolePolicies = withBackupPrincipalGrants(rolePolicies)
	}

	// On NS clusters no role may carry ALL-scoped role management; cluster-wide
	// role management exists only as root's wildcard.
	if h.namespacesEnabled && conv.HasAllScopedRolePermission(rolePolicies) {
		return authz.NewCreateRoleForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("cannot create a role granting cluster-wide role management")))
	}

	if err := h.authorizeRoleScopes(ctx, principal, "", authorization.CREATE, rolePolicies, roleName); err != nil {
		return authz.NewCreateRoleForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	// A global name reserves its short name across every namespace, so the
	// conflict scan spans all roles, not just the candidate name.
	allRoles, err := h.controller.GetRoles()
	if err != nil {
		return authz.NewCreateRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRoles: %w", err)))
	}
	if namespacing.FindShortNameConflict(maps.Keys(allRoles), roleName) != namespacing.NoRoleConflict {
		short := namespacing.StripOwnNamespace(principal, roleName)
		return authz.NewCreateRoleConflict().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("role with name %s already exists", short)))
	}

	if err = h.controller.CreateRolesPermissions(map[string][]authorization.Policy{roleName: rolePolicies}); err != nil {
		if cerrors.NamespaceErrRendersUnprocessable(err) {
			return authz.NewCreateRoleUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
		return authz.NewCreateRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	h.logger.WithFields(logrus.Fields{
		"action":      "create_role",
		"component":   authorization.ComponentName,
		"user":        principal.Username,
		"roleName":    roleName,
		"permissions": h.loggedPermissions(params.Body.Permissions, rolePolicies[requestedRows:]),
	}).Info("role created")

	return authz.NewCreateRoleCreated()
}

func (h *authZHandlers) addPermissions(params authz.AddPermissionsParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	if slices.Contains(authorization.BuiltInRoles, conv.TrimRoleNamePrefix(params.ID)) {
		return authz.NewAddPermissionsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("you can not update built-in role %s", params.ID)))
	}

	if err := conv.ValidatePermissions(h.namespacesEnabled, conv.CheckAdd, params.Body.Permissions...); err != nil {
		return authz.NewAddPermissionsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("invalid permissions %w", err)))
	}

	policies, err := conv.RolesToPolicies(&models.Role{
		Name:        &params.ID,
		Permissions: params.Body.Permissions,
	})
	if err != nil {
		return authz.NewAddPermissionsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("invalid permissions %w", err)))
	}

	rolePolicies := policies[params.ID]
	if err := conv.ValidateStorablePolicies(rolePolicies); err != nil {
		h.logUnstorableInput(principal, "add_permissions", "permissions of role", params.ID, err)
		return authz.NewAddPermissionsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("invalid permissions: %w", err)))
	}
	if err := conv.ValidateNoQualifiedNamespaceInPolicies(h.namespacesEnabled, principal, rolePolicies, false); err != nil {
		return authz.NewAddPermissionsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	// A namespaced caller's permission segments are auto-prefixed in place.
	if err := namespacing.QualifyRolePoliciesForCreate(principal, h.namespacesEnabled, rolePolicies); err != nil {
		return authz.NewAddPermissionsUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	// Derived rows are authorized below like requested rows. They are appended
	// after the requested rows.
	requestedRows := len(rolePolicies)
	if !conv.AcceptsBackupPrincipals(params.HTTPRequest) {
		rolePolicies = withBackupPrincipalGrants(rolePolicies)
	}

	// On NS clusters no role may carry ALL-scoped role management; cluster-wide
	// role management exists only as root's wildcard.
	if h.namespacesEnabled && conv.HasAllScopedRolePermission(rolePolicies) {
		return authz.NewAddPermissionsForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("cannot add a permission granting cluster-wide role management")))
	}

	roleName, err := h.resolveRoleNameForCaller(principal, params.ID)
	if errors.Is(err, namespacing.ErrRoleNotFound) {
		return authz.NewAddPermissionsNotFound()
	}
	if errors.Is(err, namespacing.ErrInvalidRoleName) {
		return authz.NewAddPermissionsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	if err != nil {
		return authz.NewAddPermissionsInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.validateLocalRoleModification(principal, roleName); err != nil {
		return authz.NewAddPermissionsForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	// A global role's holders can be in any namespace.
	if err := h.authorizeRoleScopes(ctx, principal, rolevisibility.AnyNamespace, authorization.UPDATE, rolePolicies, roleName); err != nil {
		return authz.NewAddPermissionsForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	roles, err := h.controller.GetRoles(roleName)
	if err != nil {
		return authz.NewAddPermissionsInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRoles: %w", err)))
	}

	if len(roles) == 0 { // i.e. new role
		return authz.NewAddPermissionsNotFound()
	}

	if err := h.controller.UpdateRolesPermissions(map[string][]authorization.Policy{roleName: rolePolicies}); err != nil {
		if cerrors.NamespaceErrRendersUnprocessable(err) {
			return authz.NewAddPermissionsUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
		return authz.NewAddPermissionsInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	h.logger.WithFields(logrus.Fields{
		"action":      "add_permissions",
		"component":   authorization.ComponentName,
		"user":        principal.Username,
		"roleName":    roleName,
		"permissions": h.loggedPermissions(params.Body.Permissions, rolePolicies[requestedRows:]),
	}).Info("permissions added")

	return authz.NewAddPermissionsOK()
}

func (h *authZHandlers) removePermissions(params authz.RemovePermissionsParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	// we don't validate permissions entity existence
	// in case of the permissions gets removed after the entity got removed
	// delete class ABC, then remove permissions on class ABC
	if err := conv.ValidatePermissions(h.namespacesEnabled, conv.CheckLookup, params.Body.Permissions...); err != nil {
		return authz.NewRemovePermissionsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("invalid permissions %w", err)))
	}

	permissions, err := conv.PermissionToLookupPolicies(params.Body.Permissions...)
	if err != nil {
		return authz.NewRemovePermissionsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("invalid permissions %w", err)))
	}
	// TODO-RBAC PermissionToPolicies has to be []Policy{} not slice of pointers
	policies := make([]authorization.Policy, len(permissions))
	for i, p := range permissions {
		policies[i] = *p
	}

	if err := conv.ValidateNoQualifiedNamespaceInPolicies(h.namespacesEnabled, principal, policies, false); err != nil {
		return authz.NewRemovePermissionsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	// A namespaced caller's permission segments are auto-prefixed in place so the
	// stored qualified rows are the ones removed.
	if err := namespacing.QualifyRolePoliciesForCreate(principal, h.namespacesEnabled, policies); err != nil {
		return authz.NewRemovePermissionsUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	for i := range permissions {
		permissions[i] = &policies[i]
	}

	if slices.Contains(authorization.BuiltInRoles, conv.TrimRoleNamePrefix(params.ID)) {
		return authz.NewRemovePermissionsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("you cannot update built-in role %s", params.ID)))
	}

	roleName, err := h.resolveRoleNameForCaller(principal, params.ID)
	if errors.Is(err, namespacing.ErrRoleNotFound) {
		return authz.NewRemovePermissionsNotFound()
	}
	if errors.Is(err, namespacing.ErrInvalidRoleName) {
		return authz.NewRemovePermissionsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	if err != nil {
		return authz.NewRemovePermissionsInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.validateLocalRoleModification(principal, roleName); err != nil {
		return authz.NewRemovePermissionsForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.authorizeRoleScopes(ctx, principal, "", authorization.UPDATE, policies, roleName); err != nil {
		return authz.NewRemovePermissionsForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	role, err := h.controller.GetRoles(roleName)
	if err != nil {
		return authz.NewRemovePermissionsInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRoles: %w", err)))
	}

	if len(role) == 0 {
		return authz.NewRemovePermissionsNotFound()
	}

	var extras []authorization.Policy
	if !conv.AcceptsBackupPrincipals(params.HTTPRequest) {
		// The extras come from the role as read here. A write that lands between
		// this read and the remove is not re-checked.
		extras = backupPrincipalRemovals(policies, role[roleName])
		// Only the stored extras are authorized. Otherwise a caller who lacks the
		// wildcards could not remove a collections grant from a role without them.
		storedExtras := slices.DeleteFunc(slices.Clone(extras), func(p authorization.Policy) bool {
			return !slices.Contains(role[roleName], p)
		})
		if len(storedExtras) > 0 {
			if err := h.authorizeRoleScopes(ctx, principal, "", authorization.UPDATE, storedExtras, roleName); err != nil {
				return authz.NewRemovePermissionsForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
			}
		}
		for i := range extras {
			permissions = append(permissions, &extras[i])
		}
	}

	if err := h.controller.RemovePermissions(roleName, permissions); err != nil {
		return authz.NewRemovePermissionsInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("RemovePermissions: %w", err)))
	}

	h.logger.WithFields(logrus.Fields{
		"action":      "remove_permissions",
		"component":   authorization.ComponentName,
		"user":        principal.Username,
		"roleName":    roleName,
		"permissions": h.loggedPermissions(params.Body.Permissions, extras),
	}).Info("permissions removed")

	return authz.NewRemovePermissionsOK()
}

func (h *authZHandlers) hasPermission(params authz.HasPermissionParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	if params.Body == nil {
		return authz.NewHasPermissionBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("permission is required")))
	}

	if err := conv.ValidatePermissions(h.namespacesEnabled, conv.CheckLookup, params.Body); err != nil {
		return authz.NewHasPermissionBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("invalid permissions %w", err)))
	}

	policies, err := conv.PermissionToLookupPolicies(params.Body)
	if err != nil {
		return authz.NewHasPermissionBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("invalid permissions %w", err)))
	}
	if len(policies) == 0 {
		return authz.NewHasPermissionInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("unknown error occurred passing permission to policy")))
	}
	lookups := make([]authorization.Policy, len(policies))
	for i, p := range policies {
		lookups[i] = *p
	}

	// A confined caller submits a bare resource, qualified into its namespace
	// below; a global operator must name the role's namespace explicitly to check
	// a namespace-local role's qualified rows.
	if err := conv.ValidateNoQualifiedNamespaceInPolicies(h.namespacesEnabled, principal, lookups, true); err != nil {
		return authz.NewHasPermissionBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	roleID, _, outcome, err := h.resolveRoleForRead(ctx, principal, params.ID)
	switch outcome {
	case roleReadOK:
		// proceed
	case roleReadNotFound:
		return authz.NewHasPermissionNotFound()
	case roleReadBadRequest:
		return authz.NewHasPermissionBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	case roleReadForbidden:
		return authz.NewHasPermissionForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	case roleReadInternalErr:
		return authz.NewHasPermissionInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	// For a namespace-local role, a confined caller's bare resource is qualified
	// into its namespace; a global caller's resource is checked as submitted (it
	// already names the namespace). A global role stores unqualified rows, so its
	// check is raw.
	if h.namespacesEnabled && namespacing.NamespaceFromQualified(roleID) != "" {
		if err := namespacing.QualifyRolePoliciesForCreate(principal, h.namespacesEnabled, lookups); err != nil {
			return authz.NewHasPermissionUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
	}

	for i := range lookups {
		hasPermission, err := h.controller.HasPermission(roleID, &lookups[i])
		if err != nil {
			return authz.NewHasPermissionInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("HasPermission: %w", err)))
		}
		if hasPermission {
			return authz.NewHasPermissionOK().WithPayload(true)
		}
	}
	return authz.NewHasPermissionOK().WithPayload(false)
}

func (h *authZHandlers) getRoles(params authz.GetRolesParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()
	capable := conv.AcceptsBackupPrincipals(params.HTTPRequest)

	roles, err := h.controller.GetRoles()
	if err != nil {
		return authz.NewGetRolesInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRoles: %w", err)))
	}

	var response []*models.Role
	for roleName, policies := range roles {
		if roleName == authorization.Root && (principal == nil || !h.rbacconfig.IsRootUser(principal.Username, nil)) {
			continue
		}

		name := roleName
		if h.namespacesEnabled {
			// Hide other namespaces' roles, reserved global roles, and any whose
			// permissions the caller does not already hold; strip the caller's own
			// namespace prefix.
			if !rolevisibility.RoleVisibleToCaller(ctx, h.authorizer, h.namespacesEnabled, principal, roleName, policies) {
				continue
			}
			name = namespacing.StripOwnNamespace(principal, roleName)
		}

		perms, err := conv.PoliciesToPermission(h.logger, capable, policies...)
		if err != nil {
			return authz.NewGetRolesInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("PoliciesToPermission: %w", err)))
		}
		response = append(response, &models.Role{Name: &name, Permissions: perms})
	}

	// On NS-disabled clusters visibility stays on the role-name matcher
	// (READ_ALL, then READ_MATCH on the same set); NS-enabled was already
	// content-filtered in the loop above.
	if !h.namespacesEnabled {
		resourceFilter := filter.New[*models.Role](h.authorizer, h.rbacconfig)
		roleResource := func(role *models.Role) string {
			return authorization.Roles(*role.Name)[0]
		}
		filtered := resourceFilter.Filter(ctx, principal, response,
			authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_ALL), roleResource)
		if len(filtered) == 0 {
			// try match if all was none
			filtered = resourceFilter.Filter(ctx, principal, response,
				authorization.VerbWithScope(authorization.READ, authorization.ROLE_SCOPE_MATCH), roleResource)
		}
		response = filtered
	}

	// Strip the caller's own namespace prefix from each permission's resource
	// names; role names were already stripped in the loop above.
	response = namespacing.StripRolesForCaller(principal, response)

	sortByName(response)

	logFields := logrus.Fields{
		"action":    "read_all_roles",
		"component": authorization.ComponentName,
	}
	if principal != nil {
		logFields["user"] = principal.Username
	}
	h.logger.WithFields(logFields).Info("roles requested")

	return authz.NewGetRolesOK().WithPayload(response)
}

func (h *authZHandlers) getRole(params authz.GetRoleParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	// Resolve and authorize the read. NS-enabled gates on content scope and
	// returns the role's policies; a name that resolves to no role is 404 and a
	// role whose permissions the caller does not hold is 403, so a foreign
	// namespace's role never leaks.
	roleID, policies, outcome, err := h.resolveRoleForRead(ctx, principal, params.ID)
	switch outcome {
	case roleReadOK:
		// proceed
	case roleReadNotFound:
		return authz.NewGetRoleNotFound()
	case roleReadBadRequest:
		return authz.NewGetRoleBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	case roleReadForbidden:
		return authz.NewGetRoleForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	case roleReadInternalErr:
		return authz.NewGetRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	// NS-disabled authorizes on the role-name matcher without fetching the role;
	// load it here and 404 if the matcher-authorized name has no stored role.
	if !h.namespacesEnabled {
		roles, err := h.controller.GetRoles(roleID)
		if err != nil {
			return authz.NewGetRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRoles: %w", err)))
		}
		if len(roles) == 0 {
			return authz.NewGetRoleNotFound()
		}
		if len(roles) != 1 {
			return authz.NewGetRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRoles: expected one role but got %d", len(roles))))
		}
		policies = roles[roleID]
	}

	perms, err := conv.PoliciesToPermission(h.logger, conv.AcceptsBackupPrincipals(params.HTTPRequest), policies...)
	if err != nil {
		return authz.NewGetRoleBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("PoliciesToPermission: %w", err)))
	}

	h.logger.WithFields(logrus.Fields{
		"action":    "read_role",
		"component": authorization.ComponentName,
		"user":      principal.Username,
		"role_id":   roleID,
	}).Info("role requested")

	name := namespacing.StripOwnNamespace(principal, roleID)
	// Strip the caller's own namespace prefix from each permission's resource names.
	role := namespacing.StripRolesForCaller(principal, []*models.Role{{Name: &name, Permissions: perms}})[0]
	return authz.NewGetRoleOK().WithPayload(role)
}

func (h *authZHandlers) deleteRole(params authz.DeleteRoleParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	if slices.Contains(authorization.BuiltInRoles, conv.TrimRoleNamePrefix(params.ID)) {
		return authz.NewDeleteRoleBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("you can not delete built-in role %s", params.ID)))
	}
	// Every read hides the migration marker, so a delete of it answers 204,
	// as for an absent role. Deleting it would rerun the migration.
	if params.ID == conv.BackupPrincipalsMigratedRole {
		return authz.NewDeleteRoleNoContent()
	}

	roleName, err := h.resolveRoleNameForCaller(principal, params.ID)
	if errors.Is(err, namespacing.ErrRoleNotFound) {
		// Idempotent delete: a role the caller cannot resolve is already gone.
		return authz.NewDeleteRoleNoContent()
	}
	if errors.Is(err, namespacing.ErrInvalidRoleName) {
		return authz.NewDeleteRoleBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	if err != nil {
		return authz.NewDeleteRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	roles, err := h.controller.GetRoles(roleName)
	if err != nil {
		return authz.NewDeleteRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRoles: %w", err)))
	}

	if err := h.authorizeRoleScopes(ctx, principal, "", authorization.DELETE, roles[roleName], roleName); err != nil {
		return authz.NewDeleteRoleForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.controller.DeleteRoles(roleName); err != nil {
		return authz.NewDeleteRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("DeleteRoles: %w", err)))
	}

	h.logger.WithFields(logrus.Fields{
		"action":    "delete_role",
		"component": authorization.ComponentName,
		"user":      principal.Username,
		"roleName":  roleName,
	}).Info("role deleted")

	return authz.NewDeleteRoleNoContent()
}

func (h *authZHandlers) assignRoleToUser(params authz.AssignRoleToUserParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()
	internalID, err := namespacing.QualifyUserIDForLookup(principal, h.namespacesEnabled, params.ID)
	if err != nil {
		return authz.NewAssignRoleToUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	for _, role := range params.Body.Roles {
		if strings.TrimSpace(role) == "" {
			return authz.NewAssignRoleToUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("one or more of the roles you want to assign is empty")))
		}

		if err := validateEnvVarRoles(role); err != nil {
			return authz.NewAssignRoleToUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("assigning: %w", err)))
		}
	}

	if err := conv.ValidateStorableValue(internalID); err != nil {
		h.logUnstorableInput(principal, "assign_roles", "user id", internalID, err)
		return authz.NewAssignRoleToUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user id %w", err)))
	}

	if err := h.validateUserIDForNamespaces(internalID); err != nil {
		return authz.NewAssignRoleToUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.validateUserTypeForNamespaces(params.Body.UserType); err != nil {
		return authz.NewAssignRoleToUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := validateNotPlaceholderUser(internalID, params.Body.UserType); err != nil {
		return authz.NewAssignRoleToUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if len(params.Body.Roles) == 0 {
		return authz.NewAssignRoleToUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("roles can not be empty")))
	}

	if err := h.authorizer.Authorize(ctx, principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Users(internalID)...); err != nil {
		return authz.NewAssignRoleToUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	roleNames, notFound, err := h.resolveAssignableRoles(principal, params.Body.Roles)
	if notFound {
		return authz.NewAssignRoleToUserNotFound().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("one or more of the roles requested doesn't exist")))
	}
	if errors.Is(err, namespacing.ErrInvalidRoleName) {
		return authz.NewAssignRoleToUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	if err != nil {
		return authz.NewAssignRoleToUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.validateLocalRoleAssignment(principal, roleNames); err != nil {
		return authz.NewAssignRoleToUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.validateOperatorRoleAssignmentToUser(namespacing.NamespaceFromQualified(internalID), roleNames); err != nil {
		return authz.NewAssignRoleToUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	existedRoles, err := h.controller.GetRoles(roleNames...)
	if err != nil {
		return authz.NewAssignRoleToUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRoles: %w", err)))
	}

	if len(existedRoles) != len(roleNames) {
		return authz.NewAssignRoleToUserNotFound().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("one or more of the roles requested doesn't exist")))
	}

	targetNamespace := namespacing.NamespaceFromQualified(internalID)
	if params.Body.UserType == models.UserTypeInputDb && h.isStaticAPIKeyUser(internalID) {
		targetNamespace = ""
	}
	if err := h.authorizeAssignRolePermissions(ctx, principal, targetNamespace, existedRoles); err != nil {
		return authz.NewAssignRoleToUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	userTypes, err := h.getUserTypesAndValidateExistence(internalID, authentication.AuthType(params.Body.UserType))
	if err != nil {
		return authz.NewAssignRoleToUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user exists: %w", err)))
	}
	if userTypes == nil {
		return authz.NewAssignRoleToUserNotFound().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("username to assign role to doesn't exist")))
	}

	for _, userType := range userTypes {
		if err := h.controller.AddRolesForUser(conv.UserNameWithTypeFromId(internalID, userType), roleNames); err != nil {
			payload := cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("AddRolesForUser: %w", err))
			if cerrors.NamespaceErrRendersUnprocessable(err) {
				return authz.NewAssignRoleToUserUnprocessableEntity().WithPayload(payload)
			}
			return authz.NewAssignRoleToUserInternalServerError().WithPayload(payload)
		}
	}

	h.logger.WithFields(logrus.Fields{
		"action":                  "assign_roles",
		"component":               authorization.ComponentName,
		"user":                    principal.Username,
		"user_to_assign_roles_to": internalID,
		"roles":                   roleNames,
	}).Info("roles assigned to user")

	return authz.NewAssignRoleToUserOK()
}

func (h *authZHandlers) assignRoleToGroup(params authz.AssignRoleToGroupParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	if rolevisibility.CallerConfined(h.namespacesEnabled, principal) {
		return authz.NewAssignRoleToGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("assigning roles to groups is not allowed")))
	}

	if err := conv.ValidateStorableValue(params.ID); err != nil {
		h.logUnstorableInput(principal, "assign_roles", "group id", params.ID, err)
		return authz.NewAssignRoleToGroupBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("group id %w", err)))
	}

	for _, role := range params.Body.Roles {
		if strings.TrimSpace(role) == "" {
			return authz.NewAssignRoleToGroupBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("one or more of the roles you want to assign is empty")))
		}

		if err := validateEnvVarRoles(role); err != nil {
			return authz.NewAssignRoleToGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("assigning: %w", err)))
		}

		if err := validateRoleID(role); err != nil {
			return authz.NewAssignRoleToGroupBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
	}

	if len(params.Body.Roles) == 0 {
		return authz.NewAssignRoleToGroupBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("roles can not be empty")))
	}

	groupType, err := validateUserTypeInput(string(params.Body.GroupType))
	if err != nil || groupType != authentication.AuthTypeOIDC {
		return authz.NewAssignRoleToGroupBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("unknown groupType: %v", params.Body.GroupType)))
	}

	// Groups are global; a namespace-local role can never be assigned to one.
	if err := h.validateLocalRoleAssignment(principal, params.Body.Roles); err != nil {
		return authz.NewAssignRoleToGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.authorizer.Authorize(ctx, principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Groups(groupType, params.ID)...); err != nil {
		return authz.NewAssignRoleToGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.validateRootGroup(params.ID); err != nil {
		return authz.NewAssignRoleToGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("assigning: %w", err)))
	}

	existedRoles, err := h.controller.GetRoles(params.Body.Roles...)
	if err != nil {
		return authz.NewAssignRoleToGroupInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRoles: %w", err)))
	}

	if len(existedRoles) != len(params.Body.Roles) && len(params.Body.Roles) > 0 {
		return authz.NewAssignRoleToGroupNotFound()
	}

	// A group's members can be in any namespace.
	if err := h.authorizeAssignRolePermissions(ctx, principal, rolevisibility.AnyNamespace, existedRoles); err != nil {
		return authz.NewAssignRoleToGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.controller.AddRolesForUser(conv.PrefixGroupName(params.ID), params.Body.Roles); err != nil {
		return authz.NewAssignRoleToGroupInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("AddRolesForUser: %w", err)))
	}

	h.logger.WithFields(logrus.Fields{
		"action":                   "assign_roles",
		"component":                authorization.ComponentName,
		"user":                     principal.Username,
		"group_to_assign_roles_to": params.ID,
		"roles":                    params.Body.Roles,
	}).Info("roles assigned to group")

	return authz.NewAssignRoleToGroupOK()
}

// Delete this when 1.29 is not supported anymore
func (h *authZHandlers) getRolesForUserDeprecated(params authz.GetRolesForUserDeprecatedParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	if h.namespacesEnabled {
		return authz.NewGetRolesForUserDeprecatedGone().WithPayload(cerrors.ErrPayloadFromSingleErr(principal,
			errors.New("endpoint is not supported in the current cluster configuration")))
	}

	ownUser := params.ID == principal.Username

	if !ownUser {
		if err := h.authorizer.Authorize(ctx, principal, authorization.READ, authorization.Users(params.ID)...); err != nil {
			return authz.NewGetRolesForUserDeprecatedForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
	}

	exists, err := h.userExistsDeprecated(params.ID)
	if err != nil {
		return authz.NewGetRolesForUserDeprecatedInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user existence: %w", err)))
	}
	if !exists {
		return authz.NewGetRolesForUserDeprecatedNotFound()
	}

	existingRolesDB, err := rolevisibility.RolesToShow(h.controller, params.ID, authentication.AuthTypeDb)
	if err != nil {
		return authz.NewGetRolesForUserDeprecatedInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetUsersOrGroupsWithRoles: %w", err)))
	}
	existingRolesOIDC, err := h.controller.GetRolesForUserOrGroup(params.ID, authentication.AuthTypeOIDC, false)
	if err != nil {
		return authz.NewGetRolesForUserDeprecatedInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetUsersOrGroupsWithRoles: %w", err)))
	}

	var response []*models.Role
	foundRoles := map[string]struct{}{}
	var authErr error
	for _, existing := range []map[string][]authorization.Policy{existingRolesDB, existingRolesOIDC} {
		for roleName, policies := range existing {
			perms, err := conv.PoliciesToPermission(h.logger, conv.AcceptsBackupPrincipals(params.HTTPRequest), policies...)
			if err != nil {
				return authz.NewGetRolesForUserDeprecatedInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("PoliciesToPermission: %w", err)))
			}

			if !ownUser {
				if err := h.authorizeRoleScopes(ctx, principal, "", authorization.READ, nil, roleName); err != nil {
					authErr = err
					continue
				}
			}

			// no duplicates
			if _, ok := foundRoles[roleName]; ok {
				continue
			}

			foundRoles[roleName] = struct{}{}

			response = append(response, &models.Role{
				Name:        &roleName,
				Permissions: perms,
			})
		}
	}

	if (len(existingRolesDB) != 0 || len(existingRolesOIDC) != 0) && len(response) == 0 {
		return authz.NewGetRolesForUserDeprecatedForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, authErr))
	}

	sortByName(response)

	h.logger.WithFields(logrus.Fields{
		"action":                "get_roles_for_user",
		"component":             authorization.ComponentName,
		"user":                  principal.Username,
		"user_to_get_roles_for": params.ID,
	}).Info("roles requested")

	return authz.NewGetRolesForUserDeprecatedOK().WithPayload(response)
}

// visibleRolesForSubject filters a subject's assigned roles down to those the
// caller may see and converts them to API roles. Full reads hide foreign-namespace
// and reserved roles here but return 403 on content (via authorizeRoleRead);
// name-only reads hide all three silently. own relaxes reserved-role hiding so a
// self-read keeps a reserved role inherited via a group. Roles the caller may not
// read under a full read are collected into authErrs; a conversion failure returns
// an error for the caller to map to its own response.
func (h *authZHandlers) visibleRolesForSubject(ctx context.Context, principal *models.Principal, existingRoles map[string][]authorization.Policy, includeFullRoles, own, capable bool) (roles []*models.Role, authErrs []error, err error) {
	for roleName, policies := range existingRoles {
		if includeFullRoles {
			if rolevisibility.RoleHiddenFromCaller(h.namespacesEnabled, principal, roleName) {
				continue
			}
			if !own && rolevisibility.RoleOperatorReservedFromCaller(h.namespacesEnabled, principal, roleName) {
				continue
			}
		} else if !own && !rolevisibility.RoleVisibleToCaller(ctx, h.authorizer, h.namespacesEnabled, principal, roleName, policies) {
			continue
		}

		perms, err := conv.PoliciesToPermission(h.logger, capable, policies...)
		if err != nil {
			return nil, nil, fmt.Errorf("PoliciesToPermission: %w", err)
		}

		name := namespacing.StripOwnNamespace(principal, roleName)
		role := &models.Role{Name: &name}
		if includeFullRoles {
			if !own {
				if err := h.authorizeRoleRead(ctx, principal, roleName, policies); err != nil {
					authErrs = append(authErrs, err)
					continue
				}
			}
			role.Permissions = perms
		}
		roles = append(roles, role)
	}
	return roles, authErrs, nil
}

func (h *authZHandlers) getRolesForUser(params authz.GetRolesForUserParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()
	internalID, err := namespacing.QualifyUserIDForLookup(principal, h.namespacesEnabled, params.ID)
	if err != nil {
		return authz.NewGetRolesForUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.validateUserIDForNamespaces(internalID); err != nil {
		return authz.NewGetRolesForUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	ownUser := internalID == principal.Username && params.UserType == string(principal.UserType)

	if !ownUser {
		if err := h.authorizer.Authorize(ctx, principal, authorization.READ, authorization.Users(internalID)...); err != nil {
			return authz.NewGetRolesForUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
	}

	includeFullRoles := params.IncludeFullRoles != nil && *params.IncludeFullRoles

	userType, err := validateUserTypeInput(params.UserType)
	if err != nil {
		return authz.NewGetRolesForUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("unknown userType: %v", params.UserType)))
	}

	exists, err := h.userExists(internalID, userType)
	if err != nil {
		return authz.NewGetRolesForUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user existence: %w", err)))
	}
	if !exists {
		return authz.NewGetRolesForUserNotFound()
	}

	existingRoles, err := rolevisibility.RolesToShow(h.controller, internalID, userType)
	if err != nil {
		return authz.NewGetRolesForUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetUsersOrGroupsWithRoles: %w", err)))
	}

	roles, authErrs, err := h.visibleRolesForSubject(ctx, principal, existingRoles, includeFullRoles, ownUser, conv.AcceptsBackupPrincipals(params.HTTPRequest))
	if err != nil {
		return authz.NewGetRolesForUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	if len(authErrs) > 0 {
		return authz.NewGetRolesForUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.Join(authErrs...)))
	}

	// Strip the caller's own namespace prefix from each included permission body.
	roles = namespacing.StripRolesForCaller(principal, roles)
	sortByName(roles)

	h.logger.WithFields(logrus.Fields{
		"action":                "get_roles_for_user",
		"component":             authorization.ComponentName,
		"user":                  principal.Username,
		"user_to_get_roles_for": params.ID,
	}).Info("roles requested")

	return authz.NewGetRolesForUserOK().WithPayload(roles)
}

func (h *authZHandlers) getUsersForRole(params authz.GetUsersForRoleParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	if err := validateEnvVarRoles(params.ID); err != nil && !h.rbacconfig.IsRootUser(principal.Username, nil) {
		return authz.NewGetUsersForRoleForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	roleID, _, outcome, err := h.resolveRoleForRead(ctx, principal, params.ID)
	switch outcome {
	case roleReadOK:
		// proceed
	case roleReadNotFound:
		return authz.NewGetUsersForRoleNotFound()
	case roleReadBadRequest:
		return authz.NewGetUsersForRoleBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	case roleReadForbidden:
		return authz.NewGetUsersForRoleForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	case roleReadInternalErr:
		return authz.NewGetUsersForRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	var response []*authz.GetUsersForRoleOKBodyItems0
	for _, userType := range []authentication.AuthType{authentication.AuthTypeOIDC, authentication.AuthTypeDb} {
		users, err := h.controller.GetUsersOrGroupForRole(roleID, userType, false)
		if err != nil {
			return authz.NewGetUsersForRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetUsersOrGroupForRole: %w", err)))
		}

		filteredUsers := make([]string, 0, len(users))
		for _, userName := range users {
			if userName == principal.Username {
				// own username
				filteredUsers = append(filteredUsers, userName)
				continue
			}
			if err := h.authorizer.AuthorizeSilent(ctx, principal, authorization.READ, authorization.Users(userName)...); err == nil {
				filteredUsers = append(filteredUsers, userName)
			}
		}
		slices.Sort(filteredUsers)
		// The stored id is used for lookups; the response carries the caller's
		// own namespace stripped from the returned user id.
		if userType == authentication.AuthTypeOIDC {
			for _, userId := range filteredUsers {
				response = append(response, &authz.GetUsersForRoleOKBodyItems0{UserID: namespacing.StripOwnNamespace(principal, userId), UserType: models.NewUserTypeOutput(models.UserTypeOutputOidc)})
			}
		} else {
			dynamicUsers, err := h.controller.GetUsers(filteredUsers...)
			if err != nil {
				return authz.NewGetUsersForRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetUsers: %w", err)))
			}
			for _, userId := range filteredUsers {
				if _, ok := dynamicUsers[userId]; ok {
					response = append(response, &authz.GetUsersForRoleOKBodyItems0{UserID: namespacing.StripOwnNamespace(principal, userId), UserType: models.NewUserTypeOutput(models.UserTypeOutputDbUser)})
				} else {
					response = append(response, &authz.GetUsersForRoleOKBodyItems0{UserID: namespacing.StripOwnNamespace(principal, userId), UserType: models.NewUserTypeOutput(models.UserTypeOutputDbEnvUser)})
				}
			}

		}

	}

	h.logger.WithFields(logrus.Fields{
		"action":                "get_users_for_role",
		"component":             authorization.ComponentName,
		"user":                  principal.Username,
		"role_to_get_users_for": params.ID,
	}).Info("users requested")

	return authz.NewGetUsersForRoleOK().WithPayload(response)
}

func (h *authZHandlers) getGroupsForRole(params authz.GetGroupsForRoleParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	if err := validateEnvVarRoles(params.ID); err != nil && !h.rbacconfig.IsRootUser(principal.Username, nil) {
		return authz.NewGetGroupsForRoleForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	roleID, _, outcome, err := h.resolveRoleForRead(ctx, principal, params.ID)
	switch outcome {
	case roleReadOK:
		// proceed
	case roleReadNotFound:
		return authz.NewGetGroupsForRoleNotFound()
	case roleReadBadRequest:
		return authz.NewGetGroupsForRoleBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	case roleReadForbidden:
		return authz.NewGetGroupsForRoleForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	case roleReadInternalErr:
		return authz.NewGetGroupsForRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	groups, err := h.controller.GetUsersOrGroupForRole(roleID, authentication.AuthTypeOIDC, true)
	if err != nil {
		return authz.NewGetGroupsForRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetUsersOrGroupForRole: %w", err)))
	}

	filteredGroups := make([]string, 0, len(groups))
	for _, groupName := range groups {
		if slices.Contains(principal.Groups, groupName) {
			// own group
			filteredGroups = append(filteredGroups, groupName)
			continue
		}
		if err := h.authorizer.AuthorizeSilent(ctx, principal, authorization.READ, authorization.Groups(authentication.AuthTypeOIDC, groupName)...); err == nil {
			filteredGroups = append(filteredGroups, groupName)
		}
	}
	slices.Sort(filteredGroups)

	// only OIDC groups so far
	oidc := models.GroupTypeOidc
	var response []*authz.GetGroupsForRoleOKBodyItems0
	for _, groupID := range filteredGroups {
		response = append(response, &authz.GetGroupsForRoleOKBodyItems0{GroupID: groupID, GroupType: &oidc})
	}

	h.logger.WithFields(logrus.Fields{
		"action":                "get_groups_for_role",
		"component":             authorization.ComponentName,
		"user":                  principal.Username,
		"role_to_get_users_for": params.ID,
	}).Info("groups requested")

	return authz.NewGetGroupsForRoleOK().WithPayload(response)
}

// Delete this when 1.29 is not supported anymore
func (h *authZHandlers) getUsersForRoleDeprecated(params authz.GetUsersForRoleDeprecatedParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	if h.namespacesEnabled {
		return authz.NewGetUsersForRoleDeprecatedGone().WithPayload(cerrors.ErrPayloadFromSingleErr(principal,
			errors.New("endpoint is not supported in the current cluster configuration")))
	}

	if err := validateRoleID(params.ID); err != nil {
		return authz.NewGetUsersForRoleDeprecatedBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := validateEnvVarRoles(params.ID); err != nil && !h.rbacconfig.IsRootUser(principal.Username, nil) {
		return authz.NewGetUsersForRoleForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.authorizeRoleScopes(ctx, principal, "", authorization.READ, nil, params.ID); err != nil {
		return authz.NewGetUsersForRoleForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	foundUsers := map[string]struct{}{} // no duplicates
	filteredUsers := make([]string, 0)

	for _, userType := range []authentication.AuthType{authentication.AuthTypeDb, authentication.AuthTypeOIDC} {
		users, err := h.controller.GetUsersOrGroupForRole(params.ID, userType, false)
		if err != nil {
			return authz.NewGetUsersForRoleInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetUsersOrGroupForRole: %w", err)))
		}

		for _, userName := range users {
			if _, ok := foundUsers[userName]; ok {
				continue
			}
			foundUsers[userName] = struct{}{}

			if userName == principal.Username {
				// own username
				filteredUsers = append(filteredUsers, userName)
				continue
			}
			if err := h.authorizer.AuthorizeSilent(ctx, principal, authorization.READ, authorization.Users(userName)...); err == nil {
				filteredUsers = append(filteredUsers, userName)
			}
		}

	}

	slices.Sort(filteredUsers)

	h.logger.WithFields(logrus.Fields{
		"action":                "get_users_for_role",
		"component":             authorization.ComponentName,
		"user":                  principal.Username,
		"role_to_get_users_for": params.ID,
	}).Info("users requested")

	return authz.NewGetUsersForRoleDeprecatedOK().WithPayload(filteredUsers)
}

func (h *authZHandlers) revokeRoleFromUser(params authz.RevokeRoleFromUserParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()
	internalID, err := namespacing.QualifyUserIDForLookup(principal, h.namespacesEnabled, params.ID)
	if err != nil {
		return authz.NewRevokeRoleFromUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	for _, role := range params.Body.Roles {
		if strings.TrimSpace(role) == "" {
			return authz.NewRevokeRoleFromUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("one or more of the roles you want to revoke is empty")))
		}

		if err := validateEnvVarRoles(role); err != nil {
			return authz.NewRevokeRoleFromUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("revoking: %w", err)))
		}
	}

	if err := h.validateUserIDForNamespaces(internalID); err != nil {
		return authz.NewRevokeRoleFromUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.validateUserTypeForNamespaces(params.Body.UserType); err != nil {
		return authz.NewRevokeRoleFromUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := validateNotPlaceholderUser(internalID, params.Body.UserType); err != nil {
		return authz.NewRevokeRoleFromUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if len(params.Body.Roles) == 0 {
		return authz.NewRevokeRoleFromUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("roles can not be empty")))
	}

	if err := h.authorizer.Authorize(ctx, principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Users(internalID)...); err != nil {
		return authz.NewRevokeRoleFromUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	roleNames, notFound, err := h.resolveAssignableRoles(principal, params.Body.Roles)
	if notFound {
		return authz.NewRevokeRoleFromUserNotFound().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("one or more of the request roles doesn't exist")))
	}
	if errors.Is(err, namespacing.ErrInvalidRoleName) {
		return authz.NewRevokeRoleFromUserBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	if err != nil {
		return authz.NewRevokeRoleFromUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.validateLocalRoleAssignment(principal, roleNames); err != nil {
		return authz.NewRevokeRoleFromUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.validateNotConfiguredGrant(internalID, authentication.AuthType(params.Body.UserType), roleNames); err != nil {
		return authz.NewRevokeRoleFromUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	existedRoles, err := h.controller.GetRoles(roleNames...)
	if err != nil {
		return authz.NewRevokeRoleFromUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRoles: %w", err)))
	}

	if len(existedRoles) != len(roleNames) {
		return authz.NewRevokeRoleFromUserNotFound().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("one or more of the request roles doesn't exist")))
	}

	userTypes, err := h.getUserTypesAndValidateExistence(internalID, authentication.AuthType(params.Body.UserType))
	if err != nil {
		return authz.NewRevokeRoleFromUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user exists: %w", err)))
	}
	if userTypes == nil {
		return authz.NewRevokeRoleFromUserNotFound().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("username to revoke role from doesn't exist")))
	}
	for _, userType := range userTypes {
		if err := h.controller.RevokeRolesForUser(conv.UserNameWithTypeFromId(internalID, userType), roleNames...); err != nil {
			return authz.NewRevokeRoleFromUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("RevokeRolesForUser: %w", err)))
		}
	}

	h.logger.WithFields(logrus.Fields{
		"action":                  "revoke_roles",
		"component":               authorization.ComponentName,
		"user":                    principal.Username,
		"user_to_assign_roles_to": internalID,
		"roles":                   roleNames,
	}).Info("roles revoked from user")

	return authz.NewRevokeRoleFromUserOK()
}

func (h *authZHandlers) revokeRoleFromGroup(params authz.RevokeRoleFromGroupParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	if rolevisibility.CallerConfined(h.namespacesEnabled, principal) {
		return authz.NewRevokeRoleFromGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("revoking roles from groups is not allowed")))
	}

	for _, role := range params.Body.Roles {
		if strings.TrimSpace(role) == "" {
			return authz.NewRevokeRoleFromGroupBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("one or more of the roles you want to revoke is empty")))
		}

		if err := validateEnvVarRoles(role); err != nil {
			return authz.NewRevokeRoleFromGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("revoking: %w", err)))
		}

		if err := validateRoleID(role); err != nil {
			return authz.NewRevokeRoleFromGroupBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
	}

	if len(params.Body.Roles) == 0 {
		return authz.NewRevokeRoleFromGroupBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("roles can not be empty")))
	}

	groupType, err := validateUserTypeInput(string(params.Body.GroupType))
	if err != nil || groupType != authentication.AuthTypeOIDC {
		return authz.NewRevokeRoleFromGroupBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("unknown groupType: %v", params.Body.GroupType)))
	}

	// Groups are global; a namespace-local role can never be on one.
	if err := h.validateLocalRoleAssignment(principal, params.Body.Roles); err != nil {
		return authz.NewRevokeRoleFromGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.authorizer.Authorize(ctx, principal, authorization.USER_AND_GROUP_ASSIGN_AND_REVOKE, authorization.Groups(groupType, params.ID)...); err != nil {
		return authz.NewRevokeRoleFromGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.validateRootGroup(params.ID); err != nil {
		return authz.NewRevokeRoleFromGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("revoking: %w", err)))
	}

	existedRoles, err := h.controller.GetRoles(params.Body.Roles...)
	if err != nil {
		return authz.NewRevokeRoleFromGroupInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRoles: %w", err)))
	}

	if len(existedRoles) != len(params.Body.Roles) {
		return authz.NewRevokeRoleFromGroupNotFound()
	}

	if err := h.controller.RevokeRolesForUser(conv.PrefixGroupName(params.ID), params.Body.Roles...); err != nil {
		return authz.NewRevokeRoleFromGroupInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("RevokeRolesForGroup: %w", err)))
	}

	h.logger.WithFields(logrus.Fields{
		"action":                   "revoke_roles",
		"component":                authorization.ComponentName,
		"user":                     principal.Username,
		"group_to_assign_roles_to": params.ID,
		"roles":                    params.Body.Roles,
	}).Info("roles revoked from group")

	return authz.NewRevokeRoleFromGroupOK()
}

func (h *authZHandlers) getGroups(params authz.GetGroupsParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()
	groupType, err := validateUserTypeInput(params.GroupType)
	if err != nil || groupType != authentication.AuthTypeOIDC {
		return authz.NewGetGroupsBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("unknown groupType: %v", params.GroupType)))
	}

	groups, err := h.controller.GetUsersOrGroupsWithRoles(true, groupType)
	if err != nil {
		return authz.NewGetGroupsInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetUsersOrGroupsWithRoles: %w", err)))
	}

	// Filter roles based on authorization
	resourceFilter := filter.New[string](h.authorizer, h.rbacconfig)
	filteredGroups := resourceFilter.Filter(
		ctx,
		principal,
		groups,
		authorization.READ,
		func(group string) string {
			return authorization.Groups(authentication.AuthTypeOIDC, group)[0]
		},
	)

	h.logger.WithFields(logrus.Fields{
		"action":    "get_groups",
		"component": authorization.ComponentName,
		"user":      principal.Username,
	}).Info("groups requested")

	return authz.NewGetGroupsOK().WithPayload(filteredGroups)
}

func (h *authZHandlers) getRolesForGroup(params authz.GetRolesForGroupParams, principal *models.Principal) middleware.Responder {
	ownGroup := slices.Contains(principal.Groups, params.ID) && params.GroupType == string(principal.UserType)
	ctx := params.HTTPRequest.Context()

	groupType, err := validateUserTypeInput(params.GroupType)
	if err != nil || groupType != authentication.AuthTypeOIDC {
		return authz.NewGetRolesForGroupBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("unknown groupType: %v", params.GroupType)))
	}

	if !ownGroup {
		if err := h.authorizer.Authorize(ctx, principal, authorization.READ, authorization.Groups(groupType, params.ID)...); err != nil {
			return authz.NewGetRolesForGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
	}

	includeFullRoles := params.IncludeFullRoles != nil && *params.IncludeFullRoles

	existingRoles, err := h.controller.GetRolesForUserOrGroup(params.ID, groupType, true)
	if err != nil {
		return authz.NewGetRolesForGroupInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("GetRolesForUserOrGroup: %w", err)))
	}

	roles, authErrs, err := h.visibleRolesForSubject(ctx, principal, existingRoles, includeFullRoles, ownGroup, conv.AcceptsBackupPrincipals(params.HTTPRequest))
	if err != nil {
		return authz.NewGetRolesForGroupInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	if len(authErrs) > 0 {
		return authz.NewGetRolesForGroupForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.Join(authErrs...)))
	}

	// Strip the caller's own namespace prefix from each included permission body.
	roles = namespacing.StripRolesForCaller(principal, roles)
	sortByName(roles)

	h.logger.WithFields(logrus.Fields{
		"action":                 "get_roles_for_group",
		"component":              authorization.ComponentName,
		"user":                   principal.Username,
		"group_to_get_roles_for": params.ID,
	}).Info("roles for group requested")

	return authz.NewGetRolesForGroupOK().WithPayload(roles)
}

func (h *authZHandlers) userExists(user string, userType authentication.AuthType) (bool, error) {
	switch userType {
	case authentication.AuthTypeOIDC:
		if !h.oidcConfigs.Enabled {
			return false, fmt.Errorf("oidc is not enabled")
		}
		return true, nil
	case authentication.AuthTypeDb:
		return h.dbUserExists(user)
	default:
		return false, fmt.Errorf("unknown user type")
	}
}

func (h *authZHandlers) userExistsDeprecated(user string) (bool, error) {
	// We are only able to check if a user is present on the system if APIKeys are the only auth method. For OIDC
	// users are managed in an external service and there is no general way to check if a user we have not seen yet is
	// valid.
	if h.oidcConfigs.Enabled {
		return true, nil
	}
	return h.dbUserExists(user)
}

// dbUserExists reports whether a db user exists: a static API-key user or a
// dynamic user known to the controller.
func (h *authZHandlers) dbUserExists(user string) (bool, error) {
	if h.isStaticAPIKeyUser(user) {
		return true, nil
	}

	users, err := h.controller.GetUsers(user)
	if err != nil {
		return false, err
	}
	return len(users) == 1, nil
}

// isStaticAPIKeyUser reports whether userID is a static API-key user. Such a
// user logs in as a global operator, so a ':' in its id names no namespace.
func (h *authZHandlers) isStaticAPIKeyUser(userID string) bool {
	return h.apiKeysConfigs.Enabled && slices.Contains(h.apiKeysConfigs.Users, userID)
}

// validateRootGroup validates that enduser do not touch the internal root group
func (h *authZHandlers) validateRootGroup(name string) error {
	if slices.Contains(h.rbacconfig.RootGroups, name) || slices.Contains(h.rbacconfig.ReadOnlyGroups, name) || slices.Contains(h.rbacconfig.MetadataGroups, name) {
		return fmt.Errorf("cannot assign or revoke from root group %s", name)
	}
	return nil
}

func (h *authZHandlers) getUserTypesAndValidateExistence(id string, userTypeParam authentication.AuthType) ([]authentication.AuthType, error) {
	if userTypeParam == "" {
		exists, err := h.userExistsDeprecated(id)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, nil
		}

		return []authentication.AuthType{authentication.AuthTypeOIDC, authentication.AuthTypeDb}, nil
	} else {
		exists, err := h.userExists(id, userTypeParam)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, nil
		}

		return []authentication.AuthType{userTypeParam}, nil
	}
}

// validateEnvVarRoles validates that enduser do not touch the internal root role
func validateEnvVarRoles(name string) error {
	if slices.Contains(authorization.EnvVarRoles, conv.TrimRoleNamePrefix(name)) {
		return fmt.Errorf("modifying '%s' role or changing its assignments is not allowed", name)
	}
	return nil
}

// configuredGrantSettings maps each role rbac.AdminViewerGrants can return to
// the environment variable and the config-file key that grant it.
var configuredGrantSettings = map[string]string{
	authorization.Admin:  "the EXPERIMENTAL_AUTHORIZATION_RBAC_ADMIN_USERS env var or the admin_users config key",
	authorization.Viewer: "the EXPERIMENTAL_AUTHORIZATION_RBAC_READONLY_USERS env var or the viewer_users config key",
}

// validateNotConfiguredGrant refuses to revoke a role that this node's config
// grants to internalID (see rbac.AdminViewerGrants). Every boot adds such a
// grant back. With RBAC disabled, config grants take no effect, so this
// refuses nothing. An empty userType checks both user types, as
// getUserTypesAndValidateExistence does. A user with such a grant always passes
// that existence check, so this check does not need to call the controller.
func (h *authZHandlers) validateNotConfiguredGrant(internalID string, userType authentication.AuthType, roleNames []string) error {
	if !h.rbacconfig.Enabled {
		return nil
	}
	userTypes := []authentication.AuthType{userType}
	if userType == "" {
		userTypes = []authentication.AuthType{authentication.AuthTypeOIDC, authentication.AuthTypeDb}
	}
	grants := rbac.AdminViewerGrants(h.rbacconfig, config.Authentication{APIKey: h.apiKeysConfigs, OIDC: h.oidcConfigs})
	for _, g := range grants {
		if !slices.Contains(roleNames, g.Role) {
			continue
		}
		for _, t := range userTypes {
			if g.Subject == conv.UserNameWithTypeFromId(internalID, t) {
				return fmt.Errorf("revoking: role '%s' of user '%s' is set by %s; remove the user from that setting instead", g.Role, internalID, configuredGrantSettings[g.Role])
			}
		}
	}
	return nil
}

// validateRoleID rejects a role ID carrying the casbin "role:" prefix, which would alias the unprefixed role.
func validateRoleID(id string) error {
	if strings.HasPrefix(id, conv.ROLE_NAME_PREFIX) {
		return fmt.Errorf("'%s' is %w", id, namespacing.ErrInvalidRoleName)
	}
	return nil
}

// validateNotPlaceholderUser rejects the DB user id every custom role is assigned to.
// Revoking a role without permissions from it would delete the role. An empty
// userType is rejected too, because it also selects the DB user.
func validateNotPlaceholderUser(id string, userType models.UserTypeInput) error {
	if id == conv.InternalPlaceHolder && userType != models.UserTypeInputOidc {
		return fmt.Errorf("user id '%s' is reserved", id)
	}
	return nil
}

// validateUserIDForNamespaces rejects bare-form user IDs on
// namespace-enabled clusters. Static API-key users are intentionally bare
// and global; they pass through unchanged.
func (h *authZHandlers) validateUserIDForNamespaces(userID string) error {
	if !h.namespacesEnabled {
		return nil
	}
	if h.isStaticAPIKeyUser(userID) {
		return nil
	}
	if !conv.ContainsNamespaceSeparator(userID) {
		return fmt.Errorf("user IDs on namespace-enabled clusters must be namespace-prefixed (e.g. \"customer1:alice\"); bare-form IDs are only accepted for static API-key users")
	}
	return nil
}

// validateUserTypeForNamespaces requires an explicit userType on
// namespace-enabled clusters: the empty-userType fan-out over {db,oidc} could
// resolve an ambiguous short id to the wrong subject or merge identities.
// No-op when namespaces are disabled.
func (h *authZHandlers) validateUserTypeForNamespaces(userType models.UserTypeInput) error {
	if !h.namespacesEnabled {
		return nil
	}
	if userType == "" {
		return fmt.Errorf("userType is required")
	}
	return nil
}

// resolveAssignableRoles maps caller-supplied role names to their stored form
// for assign/revoke. notFound reports that a namespaced caller named a role
// resolving to neither a local nor a global role. err wraps
// namespacing.ErrInvalidRoleName for a malformed name, else a failed lookup.
func (h *authZHandlers) resolveAssignableRoles(principal *models.Principal, roles []string) (names []string, notFound bool, err error) {
	names = make([]string, 0, len(roles))
	for _, role := range roles {
		stored, err := h.resolveRoleNameForCaller(principal, role)
		if errors.Is(err, namespacing.ErrRoleNotFound) {
			return nil, true, nil
		}
		if err != nil {
			return nil, false, err
		}
		names = append(names, stored)
	}
	return names, false, nil
}

// validateRoleName validates that this string is a valid role name (format wise)
func validateRoleName(name string) error {
	if len(name) > roleNameMaxLength {
		return fmt.Errorf("'%s' is not a valid role name. Name should not be longer than %d characters", name, roleNameMaxLength)
	}
	if !validateRoleNameRegex.MatchString(name) {
		return fmt.Errorf("'%s' is not a valid role name", name)
	}
	return nil
}

func sortByName(roles []*models.Role) {
	slices.SortFunc(roles, func(a, b *models.Role) int {
		return strings.Compare(*a.Name, *b.Name)
	})
}

func validateUserTypeInput(userTypeInput string) (authentication.AuthType, error) {
	var userType authentication.AuthType
	if userTypeInput == string(authentication.AuthTypeOIDC) {
		userType = authentication.AuthTypeOIDC
	} else if userTypeInput == string(authentication.AuthTypeDb) {
		userType = authentication.AuthTypeDb
	} else {
		return userType, fmt.Errorf("unknown userType: %v", userTypeInput)
	}
	return userType, nil
}

// TODO-RBAC: we could expose endpoint to validate permissions as dry-run
// func (h *authZHandlers) validatePermissions(permissions []*models.Permission) error {
// 	for _, perm := range permissions {
// 		if perm == nil {
// 			continue
// 		}

// 		// collection filtration
// 		if perm.Collection != nil && *perm.Collection != "" && *perm.Collection != "*" {
// 			if class := h.schemaReader.ReadOnlyClass(*perm.Collection); class == nil {
// 				return fmt.Errorf("collection %s doesn't exists", *perm.Collection)
// 			}
// 		}

// 		// tenants filtration specific collection, specific tenant
// 		if perm.Collection != nil && *perm.Collection != "" && *perm.Collection != "*" && perm.Tenant != nil && *perm.Tenant != "" && *perm.Tenant != "*" {
// 			shardsStatus, err := h.schemaReader.TenantsShardsStatus(context.Background(), *perm.Collection, *perm.Tenant)
// 			if err != nil {
// 				return fmt.Errorf("err while fetching collection '%s', tenant '%s', %s", *perm.Collection, *perm.Tenant, err)
// 			}

// 			if _, ok := shardsStatus[*perm.Tenant]; !ok {
// 				return fmt.Errorf("tenant %s doesn't exists", *perm.Tenant)
// 			}
// 		}

// 		// tenants filtration all collections, specific tenant
// 		if (perm.Collection == nil || *perm.Collection == "" || *perm.Collection == "*") && perm.Tenant != nil && *perm.Tenant != "" && *perm.Tenant != "*" {
// 			schema := h.schemaReader.GetSchemaSkipAuth()
// 			for _, class := range schema.Objects.Classes {
// 				//NOTE: CopyShardingState not available anymore
// 				state := h.schemaReader.CopyShardingState(class.Class)
// 				if state == nil {
// 					continue
// 				}
// 				if _, ok := state.Physical[*perm.Tenant]; ok {
// 					// exists
// 					return nil
// 				}
// 			}
// 			return fmt.Errorf("tenant %s doesn't exists", *perm.Tenant)
// 		}

// 		// TODO validate mapping filter to weaviate permissions
// 		// TODO users checking
// 		// TODO roles checking
// 		// TODO object checking
// 	}

// 	return nil
// }
