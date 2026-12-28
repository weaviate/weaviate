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

package db_users

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/alexedwards/argon2id"

	"github.com/weaviate/weaviate/usecases/auth/authentication"

	enterrors "github.com/weaviate/weaviate/entities/errors"

	"github.com/weaviate/weaviate/adapters/clients"

	"github.com/go-openapi/strfmt"

	"github.com/weaviate/weaviate/usecases/auth/authorization/adminlist"

	"github.com/go-openapi/runtime/middleware"
	"github.com/sirupsen/logrus"
	cerrors "github.com/weaviate/weaviate/adapters/handlers/rest/errors"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/experimental"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/users"
	"github.com/weaviate/weaviate/entities/dbuser"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey/keys"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/filter"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rolevisibility"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/license"
	"github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

type dynUserHandler struct {
	authorizer                authorization.Authorizer
	dbUsers                   DbUserAndRolesGetter
	localUsers                LocalUsersGetter
	localRoles                authorization.Controller // non-nil; read only when RBAC is enabled
	staticApiKeysConfigs      config.StaticAPIKey
	rbacConfig                rbacconf.Config
	adminListConfig           adminlist.Config
	logger                    logrus.FieldLogger
	dbUserEnabled             bool
	remoteUser                *clients.RemoteUser
	nodesGetter               cluster.NodeLister
	namespacesEnabled         bool
	namespaceSuspendedMessage string
	namespaces                namespaces.Exister
	expiry                    apikey.ExpiryResolver
}

type DbUserAndRolesGetter interface {
	apikey.DBUsers
	GetRolesForUserOrGroup(user string, authTyoes authentication.AuthType, isGroup bool) (map[string][]authorization.Policy, error)
	RevokeRolesForUser(userName string, roles ...string) error
}

// LocalUsersGetter reads db users from this node's store without asking the RAFT
// leader.
type LocalUsersGetter interface {
	GetUsers(userIds ...string) (map[string]apikey.UserView, error)
}

var validateUserNameRegex = regexp.MustCompile(`^` + apikey.UserNameRegexCore + `$`)

func SetupHandlers(
	api *operations.WeaviateAPI, dbUsers DbUserAndRolesGetter, localUsers LocalUsersGetter, localRoles authorization.Controller, authorizer authorization.Authorizer,
	authNConfig config.Authentication, authZConfig config.Authorization, remoteUser *clients.RemoteUser, nodesGetter cluster.NodeLister,
	nsConfig config.Namespaces, ns namespaces.Exister, expiry apikey.ExpiryResolver, logger logrus.FieldLogger,
) {
	h := &dynUserHandler{
		authorizer:                authorizer,
		dbUsers:                   dbUsers,
		localUsers:                localUsers,
		localRoles:                localRoles,
		staticApiKeysConfigs:      authNConfig.APIKey,
		dbUserEnabled:             authNConfig.DBUsers.Enabled,
		rbacConfig:                authZConfig.Rbac,
		remoteUser:                remoteUser,
		nodesGetter:               nodesGetter,
		namespacesEnabled:         nsConfig.Enabled,
		namespaceSuspendedMessage: nsConfig.SuspendedMessage,
		namespaces:                ns,
		expiry:                    expiry,
		logger:                    logger,
	}

	api.UsersCreateUserHandler = users.CreateUserHandlerFunc(h.createUser)
	api.UsersDeleteUserHandler = users.DeleteUserHandlerFunc(h.deleteUser)
	api.UsersGetUserInfoHandler = users.GetUserInfoHandlerFunc(h.getUser)
	api.UsersRotateUserAPIKeyHandler = users.RotateUserAPIKeyHandlerFunc(h.rotateKey)
	api.UsersDeactivateUserHandler = users.DeactivateUserHandlerFunc(h.deactivateUser)
	api.UsersActivateUserHandler = users.ActivateUserHandlerFunc(h.activateUser)
	api.UsersListAllUsersHandler = users.ListAllUsersHandlerFunc(h.listUsers)
	api.ExperimentalExportUsersHandler = experimental.ExportUsersHandlerFunc(h.exportUsers)
	api.ExperimentalImportUsersHandler = experimental.ImportUsersHandlerFunc(h.importUsers)
}

func (h *dynUserHandler) listUsers(params users.ListAllUsersParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	isRootUser := h.isRequestFromRootUser(principal)

	if !h.dbUserEnabled {
		return users.NewListAllUsersOK().WithPayload([]*models.DBUserInfo{})
	}

	allDbUsers, err := h.localUsers.GetUsers()
	if err != nil {
		return users.NewListAllUsersInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	allUsers := namespacing.KeepOwnNamespace(principal, slices.Collect(maps.Values(allDbUsers)), func(user apikey.UserView) string {
		return user.Namespace
	})

	resourceFilter := filter.New[apikey.UserView](h.authorizer, h.rbacConfig)
	filteredUsers := resourceFilter.Filter(
		ctx,
		principal,
		allUsers,
		authorization.READ,
		func(user apikey.UserView) string {
			return authorization.Users(user.Id)[0]
		},
	)

	var usersWithTime map[string]time.Time
	if params.IncludeLastUsedTime != nil && *params.IncludeLastUsedTime {
		usersWithTime = h.getLastUsed(filteredUsers)
	}

	exposeNamespace := principal != nil && principal.IsGlobalOperator
	showAPIKeyFirstLetters := isRootUser || h.callerHasAdminRole(principal)

	allDynamicUsers := map[string]struct{}{}
	response := make([]*models.DBUserInfo, 0, len(filteredUsers))
	for _, dbUser := range filteredUsers {
		apiKeyFirstLetter := ""
		if showAPIKeyFirstLetters {
			apiKeyFirstLetter = dbUser.ApiKeyFirstLetters
		}
		var lastUsedTime time.Time
		if val, ok := usersWithTime[dbUser.Id]; ok {
			lastUsedTime = val
		}
		namespace := ""
		if exposeNamespace {
			namespace = dbUser.Namespace
		}
		// dbUser.Id is the qualified storage key; show the short form to namespaced callers.
		displayID := namespacing.StripOwnNamespace(principal, dbUser.Id)
		response, err = h.addToListAllResponse(ctx, principal, response, dbUser.Id, displayID, string(models.UserTypeOutputDbUser), dbUser.Active, apiKeyFirstLetter, namespace, &dbUser.CreatedAt, &lastUsedTime, dbUser.ExpiresAt)
		if err != nil {
			return users.NewListAllUsersInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
		if isRootUser {
			allDynamicUsers[dbUser.Id] = struct{}{}
		}
	}

	if isRootUser {
		for _, staticUser := range h.staticApiKeysConfigs.Users {
			if _, ok := allDynamicUsers[staticUser]; ok {
				// don't overwrite dynamic users with the same name. Can happen after import
				continue
			}
			response, err = h.addToListAllResponse(ctx, principal, response, staticUser, staticUser, string(models.UserTypeOutputDbEnvUser), true, "", "", nil, nil, time.Time{})
			if err != nil {
				return users.NewListAllUsersInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
			}
		}
	}

	return users.NewListAllUsersOK().WithPayload(response)
}

func (h *dynUserHandler) addToListAllResponse(ctx context.Context, principal *models.Principal, response []*models.DBUserInfo, internalID, displayID, userType string, active bool, apiKeyFirstLetter, namespace string, createdAt *time.Time, lastusedAt *time.Time, expiresAt time.Time) ([]*models.DBUserInfo, error) {
	// The list reads roles once per user, so it reads this node's controller
	// rather than querying the leader.
	var roles map[string][]authorization.Policy
	if h.rbacConfig.Enabled {
		var err error
		roles, err = h.localRoles.GetRolesForUserOrGroup(internalID, authentication.AuthTypeDb, false)
		if err != nil {
			return response, err
		}
	}

	own := apikey.IsOwnUser(principal, internalID)
	resp := &models.DBUserInfo{
		Active:             &active,
		UserID:             &displayID,
		DbUserType:         &userType,
		Roles:              h.visibleRoleNames(ctx, principal, roles, own),
		APIKeyFirstLetters: apiKeyFirstLetter,
		Namespace:          namespace,
		ExpiresAt:          RenderExpiresAt(expiresAt),
	}
	if createdAt != nil {
		resp.CreatedAt = strfmt.DateTime(*createdAt)
	}
	if lastusedAt != nil {
		resp.LastUsedAt = strfmt.DateTime(*lastusedAt)
	}

	response = append(response, resp)
	return response, nil
}

// setExpirationRoute is the REST route that sets an existing DB user's expiry.
const setExpirationRoute = "PUT /v1/users/db/{user_id}/expiration"

// RenderExpiresAt returns a DB user's expiry as a REST field, or nil when the
// user has none.
func RenderExpiresAt(t time.Time) *strfmt.DateTime {
	if t.IsZero() {
		return nil
	}
	dt := strfmt.DateTime(t)
	return &dt
}

// visibleRoleNames returns the role names to expose for a db user, matching the
// authz role-read paths: a role naming a foreign namespace, an operator-reserved
// global role, and a role whose permissions the caller does not hold are dropped,
// and the caller's own namespace prefix is stripped from the rest. A subject
// reading its own roles keeps them all.
func (h *dynUserHandler) visibleRoleNames(ctx context.Context, principal *models.Principal, roles map[string][]authorization.Policy, own bool) []string {
	names := make([]string, 0, len(roles))
	for roleName, policies := range roles {
		if !own && !rolevisibility.RoleVisibleToCaller(ctx, h.authorizer, h.namespacesEnabled, principal, roleName, policies) {
			continue
		}
		names = append(names, namespacing.StripOwnNamespace(principal, roleName))
	}
	return names
}

func (h *dynUserHandler) getUser(params users.GetUserInfoParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	internalKey, err := namespacing.QualifyUserIDForLookup(principal, h.namespacesEnabled, params.UserID)
	if err != nil {
		return users.NewGetUserInfoUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.authorizer.Authorize(ctx, principal, authorization.READ, authorization.Users(internalKey)...); err != nil {
		return users.NewGetUserInfoForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if !h.dbUserEnabled {
		return users.NewGetUserInfoUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("db user management is not enabled")))
	}

	// also check for existing static users if request comes from root
	isRootUser := h.isRequestFromRootUser(principal)

	active := true
	displayID := namespacing.StripOwnNamespace(principal, internalKey)
	response := &models.DBUserInfo{UserID: &displayID, Active: &active}

	existingDbUsers, err := h.dbUsers.GetUsers(internalKey)
	if err != nil {
		return users.NewGetUserInfoInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("checking user existence: %w", err)))
	}
	var userType string
	if len(existingDbUsers) > 0 {
		user := existingDbUsers[internalKey]
		response.Active = &user.Active
		response.CreatedAt = strfmt.DateTime(user.CreatedAt)
		response.ExpiresAt = RenderExpiresAt(user.ExpiresAt)
		if isRootUser || h.callerHasAdminRole(principal) {
			response.APIKeyFirstLetters = user.ApiKeyFirstLetters
		}
		if principal != nil && principal.IsGlobalOperator {
			response.Namespace = user.Namespace
		}

		if params.IncludeLastUsedTime != nil && *params.IncludeLastUsedTime {
			usersWithTime := h.getLastUsed([]apikey.UserView{user})
			response.LastUsedAt = strfmt.DateTime(usersWithTime[internalKey])
		}
		userType = string(models.UserTypeOutputDbUser)
	} else if isRootUser && h.staticUserExists(internalKey) {
		userType = string(models.UserTypeOutputDbEnvUser)
	} else {
		return users.NewGetUserInfoNotFound()
	}
	response.DbUserType = &userType

	var existingRoles map[string][]authorization.Policy
	if h.rbacConfig.Enabled {
		existingRoles, err = h.dbUsers.GetRolesForUserOrGroup(internalKey, authentication.AuthTypeDb, false)
		if err != nil {
			return users.NewGetUserInfoInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("get roles: %w", err)))
		}
	}

	own := apikey.IsOwnUser(principal, internalKey)
	response.Roles = h.visibleRoleNames(ctx, principal, existingRoles, own)

	return users.NewGetUserInfoOK().WithPayload(response)
}

func (h *dynUserHandler) getLastUsed(users []apikey.UserView) map[string]time.Time {
	usersWithTime := make(map[string]time.Time, len(users))
	for _, user := range users {
		usersWithTime[user.Id] = user.LastUsedAt
	}

	nodes := h.nodesGetter.AllNames()
	if len(nodes) == 1 {
		return usersWithTime
	}

	// we tolerate errors in requests to other nodes and don't want to wait too long. Last used time is a best-effort
	// operation
	ctx, cancelFunc := context.WithTimeout(context.Background(), time.Second)
	defer cancelFunc()
	userStatuses := make([]*apikey.UserStatusResponse, len(nodes))
	wg := &sync.WaitGroup{}
	wg.Add(len(nodes))
	for i, nodeName := range nodes {
		i, nodeName := i, nodeName
		enterrors.GoWrapper(func() {
			defer wg.Done()
			status, err := h.remoteUser.GetAndUpdateLastUsedTime(ctx, nodeName, usersWithTime, true)
			if err == nil {
				userStatuses[i] = status
			}
		}, h.logger)
	}
	wg.Wait()

	for _, status := range userStatuses {
		if status == nil {
			continue
		}
		for userId, lastUsedTime := range status.Users {
			if lastUsedTime.After(usersWithTime[userId]) {
				usersWithTime[userId] = lastUsedTime
			}
		}
	}

	// update all other nodes with maximum time so usage does not "jump back" when the node that has the latest time
	// recorded is down.
	// This is opportunistic (we dont care about errors) and there is no need to keep the request waiting for this
	enterrors.GoWrapper(func() {
		ctx2, cancelFunc2 := context.WithTimeout(context.Background(), time.Second)
		defer cancelFunc2()
		wg := &sync.WaitGroup{}
		wg.Add(len(nodes))
		for _, nodeName := range nodes {
			nodeName := nodeName
			enterrors.GoWrapper(func() {
				defer wg.Done()
				// dont care about returns or errors
				_, _ = h.remoteUser.GetAndUpdateLastUsedTime(ctx2, nodeName, usersWithTime, false)
			}, h.logger)
		}
		wg.Wait() // wait so cancelFunc2 is not executed too early
	}, h.logger)

	return usersWithTime
}

// resolveUserKeyForCreate validates the user id and returns the storage key
// plus the derived namespace ("" when namespaces are disabled).
func (h *dynUserHandler) resolveUserKeyForCreate(principal *models.Principal, raw string) (key, ns string, err error) {
	if !h.namespacesEnabled {
		if err := validateUserName(raw); err != nil {
			return "", "", err
		}
		return raw, "", nil
	}

	if err := namespacing.ValidateNamespacePrefix(principal, h.namespacesEnabled, raw, "user"); err != nil {
		return "", "", err
	}

	confined := namespacing.ConfinedNamespace(principal)
	// "" is a global operator: it has no namespace of its own, so the id names
	// the target one (an unclassified principal lands here too and RBAC denies it).
	if confined == "" {
		ns = namespacing.NamespaceFromQualified(raw)
		if ns == "" {
			return "", "", errors.New(`a namespace-qualified user name "<namespace>:<user>" is required`)
		}
		// Validate the portion after the "<ns>:" prefix.
		if err := validateUserName(raw[len(ns)+1:]); err != nil {
			return "", "", err
		}
		return raw, ns, nil
	}

	// Namespaced principal: short name only (a ':' was rejected above).
	if err := validateUserName(raw); err != nil {
		return "", "", err
	}
	return apikey.MakeUserKey(raw, confined), confined, nil
}

func (h *dynUserHandler) createUser(params users.CreateUserParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	internalKey, ns, err := h.resolveUserKeyForCreate(principal, params.UserID)
	if err != nil {
		return users.NewCreateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.authorizer.Authorize(ctx, principal, authorization.CREATE, authorization.Users(internalKey)...); err != nil {
		return users.NewCreateUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if !h.dbUserEnabled {
		return users.NewCreateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("db user management is not enabled")))
	}

	expiresAt, err := h.expiry.Resolve((*time.Time)(params.Body.ExpiresAt))
	if errors.Is(err, license.ErrRequired) {
		return users.NewCreateUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	if err != nil {
		return users.NewCreateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if params.Body.Import != nil && *params.Body.Import && h.namespacesEnabled {
		return users.NewCreateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("import is not supported on namespace-enabled clusters")))
	}

	if params.Body.Import != nil && *params.Body.Import {
		if !expiresAt.IsZero() {
			return users.NewCreateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("expiresAt cannot be set on import; set it with %s after the import", setExpirationRoute)))
		}

		if !h.principalIsRootUser(principal) {
			return users.NewCreateUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("only root users can import static api keys")))
		}

		if !h.staticUserExists(params.UserID) {
			return users.NewCreateUserNotFound().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("static user %v does not exist", params.UserID)))
		}

		var apiKey string
		for i, user := range h.staticApiKeysConfigs.Users {
			if user == params.UserID {
				apiKey = h.staticApiKeysConfigs.AllowedKeys[i]
			}
		}

		createdAt := time.Now()
		if !time.Time(params.Body.CreateTime).IsZero() {
			createdAt = time.Time(params.Body.CreateTime).UTC()
		}

		if err := h.dbUsers.CreateUserWithKey(ctx, params.UserID, apiKey[:3], sha256.Sum256([]byte(apiKey)), createdAt); err != nil {
			return users.NewCreateUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("creating user: %w", err)))
		}

		return users.NewCreateUserCreated().WithPayload(&models.UserAPIKey{Apikey: &apiKey})
	}

	// Skip the RAFT round-trip when the namespace is locally known not to be
	// active; the apply path re-validates authoritatively.
	if err := namespaces.RequireActive(h.namespaces, ns); err != nil {
		return h.renderCreateUserNamespaceErr(principal, err)
	}

	if h.staticUserExists(internalKey) {
		return users.NewCreateUserConflict().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user '%v' already exists", params.UserID)))
	}
	if h.isRootUser(internalKey) {
		return users.NewCreateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("cannot create db user with root user name")))
	}
	if h.isAdminlistUser(internalKey) {
		return users.NewCreateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("cannot create db user with admin list name")))
	}

	existingUser, err := h.dbUsers.GetUsers(internalKey)
	if err != nil {
		return users.NewCreateUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("checking user existence: %w", err)))
	}

	if len(existingUser) > 0 {
		return users.NewCreateUserConflict().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user '%v' already exists", params.UserID)))
	}

	apiKey, hash, userIdentifier, err := h.getApiKey()
	if err != nil {
		return users.NewCreateUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.dbUsers.CreateUser(ctx, internalKey, hash, userIdentifier, apiKey[:3], ns, time.Now(), expiresAt); err != nil {
		// The namespace changed state between the pre-check above and the
		// apply. Deleting renders 422 like the pre-check does — the namespace
		// never returns to active, so the create is not retryable.
		return h.renderCreateUserNamespaceErr(principal, fmt.Errorf("creating user: %w", err))
	}

	return users.NewCreateUserCreated().WithPayload(&models.UserAPIKey{Apikey: &apiKey})
}

func (h *dynUserHandler) rotateKey(params users.RotateUserAPIKeyParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()
	internalKey, err := namespacing.QualifyUserIDForLookup(principal, h.namespacesEnabled, params.UserID)
	if err != nil {
		return users.NewRotateUserAPIKeyUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.authorizer.Authorize(ctx, principal, authorization.UPDATE, authorization.Users(internalKey)...); err != nil {
		return users.NewRotateUserAPIKeyForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if !h.dbUserEnabled {
		return users.NewRotateUserAPIKeyUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("db user management is not enabled")))
	}

	existingUser, err := h.dbUsers.GetUsers(internalKey)
	if err != nil {
		return users.NewRotateUserAPIKeyInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("checking user existence: %w", err)))
	}

	if len(existingUser) == 0 {
		if h.staticUserExists(internalKey) {
			return users.NewRotateUserAPIKeyUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user '%v' is static user", params.UserID)))
		}
		return users.NewRotateUserAPIKeyNotFound()
	}

	// Without this guard an admin could log in as an imported root user. An
	// admin passes the check below, since its role holds every permission root
	// does. Root-only endpoints check the caller's name, not its permissions.
	if h.isRootUser(internalKey) && !h.isRequestFromRootUser(principal) {
		return users.NewRotateUserAPIKeyForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("only root users can rotate the key of a root user")))
	}

	// The caller receives the new key and can log in as the target with it, so
	// it must already hold every permission the target's roles grant.
	if h.rbacConfig.Enabled && !apikey.IsOwnUser(principal, internalKey) {
		roles, err := h.dbUsers.GetRolesForUserOrGroup(internalKey, authentication.AuthTypeDb, false)
		if err != nil {
			return users.NewRotateUserAPIKeyInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("get roles: %w", err)))
		}
		targetNamespace := namespacing.NamespaceFromQualified(internalKey)
		if err := rolevisibility.AuthorizeRolePermissions(ctx, h.authorizer, h.namespacesEnabled, principal, targetNamespace, roles); err != nil {
			// The joined error names the target's permissions, which the caller must not learn.
			return users.NewRotateUserAPIKeyForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("can only rotate the key of users with less or equal permissions as the current user")))
		}
	}

	oldUserIdentifier := existingUser[internalKey].InternalIdentifier

	apiKey, hash, newUserIdentifier, err := h.getApiKey()
	if err != nil {
		return users.NewRotateUserAPIKeyInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.dbUsers.RotateKey(ctx, internalKey, apiKey[:3], hash, oldUserIdentifier, newUserIdentifier); err != nil {
		return users.NewRotateUserAPIKeyInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("rotate key: %w", err)))
	}

	return users.NewRotateUserAPIKeyOK().WithPayload(&models.UserAPIKey{Apikey: &apiKey})
}

func (h *dynUserHandler) getApiKey() (string, string, string, error) {
	// the user identifier is random, and we need to be sure that there is no reuse. Otherwise, an existing apikey would
	// become invalid. The chances are minimal, but with a lot of users it can happen (birthday paradox!).
	// If we happen to have a collision by chance, simply generate a new key
	count := 0
	for {
		apiKey, hash, userIdentifier, err := keys.CreateApiKeyAndHash()
		if err != nil {
			return "", "", "", err
		}

		exists, err := h.dbUsers.CheckUserIdentifierExists(userIdentifier)
		if err != nil {
			return "", "", "", err
		}
		if !exists {
			return apiKey, hash, userIdentifier, nil
		}

		// make sure we don't deadlock. The chance for one collision is very small, so this should never happen. But better be safe than sorry.
		if count >= 10 {
			return "", "", "", errors.New("could not create a new user identifier")
		}
		count++
	}
}

func (h *dynUserHandler) deleteUser(params users.DeleteUserParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()
	internalKey, err := namespacing.QualifyUserIDForLookup(principal, h.namespacesEnabled, params.UserID)
	if err != nil {
		return users.NewDeleteUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.authorizer.Authorize(ctx, principal, authorization.DELETE, authorization.Users(internalKey)...); err != nil {
		return users.NewDeleteUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if !h.dbUserEnabled {
		return users.NewDeleteUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("db user management is not enabled")))
	}

	if apikey.IsOwnUser(principal, internalKey) {
		return users.NewDeleteUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("cannot delete its own user %q", params.UserID)))
	}

	if h.isRootUser(internalKey) {
		return users.NewDeleteUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("cannot delete root user")))
	}
	existingUsers, err := h.dbUsers.GetUsers(internalKey)
	if err != nil {
		return users.NewDeleteUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	if len(existingUsers) == 0 {
		if h.staticUserExists(internalKey) {
			return users.NewDeleteUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user '%v' is static user", params.UserID)))
		}
		return users.NewDeleteUserNotFound()
	}
	roles, err := h.dbUsers.GetRolesForUserOrGroup(internalKey, authentication.AuthTypeDb, false)
	if err != nil {
		return users.NewDeleteUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	// Revoking the placeholder's roles would delete every role without permissions.
	if len(roles) > 0 && internalKey != conv.InternalPlaceHolder {
		roleNames := make([]string, 0, len(roles))
		for name := range roles {
			roleNames = append(roleNames, name)
		}
		if err := h.dbUsers.RevokeRolesForUser(conv.UserNameWithTypeFromId(internalKey, authentication.AuthTypeDb), roleNames...); err != nil {
			return users.NewDeleteUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
	}

	if err := h.dbUsers.DeleteUser(ctx, internalKey); err != nil {
		return users.NewDeleteUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	return users.NewDeleteUserNoContent()
}

func (h *dynUserHandler) deactivateUser(params users.DeactivateUserParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()
	internalKey, err := namespacing.QualifyUserIDForLookup(principal, h.namespacesEnabled, params.UserID)
	if err != nil {
		return users.NewDeactivateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.authorizer.Authorize(ctx, principal, authorization.UPDATE, authorization.Users(internalKey)...); err != nil {
		return users.NewDeactivateUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if !h.dbUserEnabled {
		return users.NewDeactivateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("db user management is not enabled")))
	}

	if apikey.IsOwnUser(principal, internalKey) {
		return users.NewDeactivateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("cannot deactivate its own user %q", params.UserID)))
	}

	if h.isRootUser(internalKey) {
		return users.NewDeactivateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("cannot deactivate root user")))
	}

	existingUser, err := h.dbUsers.GetUsers(internalKey)
	if err != nil {
		return users.NewDeactivateUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("checking user existence: %w", err)))
	}

	if len(existingUser) == 0 {
		if h.staticUserExists(internalKey) {
			return users.NewDeactivateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user '%v' is static user", params.UserID)))
		}
		return users.NewDeactivateUserNotFound()
	}

	if !existingUser[internalKey].Active {
		return users.NewDeactivateUserConflict()
	}

	revokeKey := false
	if params.Body.RevokeKey != nil {
		revokeKey = *params.Body.RevokeKey
	}

	if err := h.dbUsers.DeactivateUser(ctx, internalKey, revokeKey); err != nil {
		return users.NewDeactivateUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("deactivate user: %w", err)))
	}

	return users.NewDeactivateUserOK()
}

func (h *dynUserHandler) activateUser(params users.ActivateUserParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()
	internalKey, err := namespacing.QualifyUserIDForLookup(principal, h.namespacesEnabled, params.UserID)
	if err != nil {
		return users.NewActivateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if err := h.authorizer.Authorize(ctx, principal, authorization.UPDATE, authorization.Users(internalKey)...); err != nil {
		return users.NewActivateUserForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if !h.dbUserEnabled {
		return users.NewActivateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("db user management is not enabled")))
	}

	if h.isRootUser(internalKey) {
		return users.NewActivateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("cannot activate root user")))
	}

	existingUser, err := h.dbUsers.GetUsers(internalKey)
	if err != nil {
		return users.NewActivateUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("checking user existence: %w", err)))
	}

	if len(existingUser) == 0 {
		if h.staticUserExists(internalKey) {
			return users.NewActivateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user '%v' is static user", params.UserID)))
		}
		return users.NewActivateUserNotFound()
	}

	if existingUser[internalKey].Active {
		return users.NewActivateUserConflict()
	}

	if err := h.dbUsers.ActivateUser(ctx, internalKey); err != nil {
		return users.NewActivateUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("activate user: %w", err)))
	}

	return users.NewActivateUserOK()
}

// exportUsers returns every db user's credential record for migration to another
// cluster. A user whose key cannot be carried gets a nil-hash record naming the
// reason. Root only.
func (h *dynUserHandler) exportUsers(params experimental.ExportUsersParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	// Hash material leaves the cluster here. READ on users/* is not enough: the
	// built-in viewer and read-only roles hold it.
	if !h.isRequestFromRootUser(principal) {
		return experimental.NewExportUsersForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("only root users can export db user credentials")))
	}
	if err := h.authorizer.Authorize(ctx, principal, authorization.READ, authorization.Users("*")...); err != nil {
		return experimental.NewExportUsersForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	if !h.dbUserEnabled {
		return experimental.NewExportUsersUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("db user management is not enabled")))
	}

	records, err := h.dbUsers.ExportUsers()
	if err != nil {
		return experimental.NewExportUsersInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	response := &models.UserExportResponse{Users: make([]*models.DBUserCredential, 0, len(records))}
	for _, rec := range records {
		// Storage keys carry a namespace prefix; the record carries the namespace
		// separately, so the id is emitted bare and import re-adds the prefix.
		bareID := namespacing.StripQualification(rec.Id)
		if !rec.Status.Valid() {
			return experimental.NewExportUsersInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user %q has invalid export status %d", bareID, int(rec.Status))))
		}
		cred := &models.DBUserCredential{
			UserID:             &bareID,
			UserIdentifier:     rec.UserIdentifier,
			APIKeyFirstLetters: rec.ApiKeyFirstLetters,
			Active:             rec.Active,
			CreatedAt:          strfmt.DateTime(rec.CreatedAt),
			ExpiresAt:          RenderExpiresAt(rec.ExpiresAt),
			Namespace:          rec.Namespace,
			Status:             rec.Status.String(),
		}
		if rec.SecureHash != nil {
			cred.SecureHash = *rec.SecureHash
		}
		response.Users = append(response.Users, cred)
	}

	return experimental.NewExportUsersOK().WithPayload(response)
}

// importUsers recreates exported credentials under the request's target
// namespace, or unscoped on a flat cluster, and returns a result per record.
// Root only, then CREATE and UPDATE over the batch's user keys before the
// namespace is validated, so an unauthorized caller learns nothing.
func (h *dynUserHandler) importUsers(params experimental.ImportUsersParams, principal *models.Principal) middleware.Responder {
	ctx := params.HTTPRequest.Context()

	// Import writes credentials. Root only, matching export.
	if !h.isRequestFromRootUser(principal) {
		return experimental.NewImportUsersForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("only root users can import db user credentials")))
	}

	if !h.dbUserEnabled {
		return experimental.NewImportUsersUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("db user management is not enabled")))
	}

	if params.Body == nil {
		return experimental.NewImportUsersBadRequest().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("request body is required")))
	}

	targetNamespace := params.Body.Namespace

	// Authorization runs before the namespace is validated, so a caller without
	// rights learns nothing about the cluster's namespace settings.
	if len(params.Body.Users) == 0 {
		wildcardKey := apikey.MakeUserKey("*", targetNamespace)
		if err := h.authorizer.Authorize(ctx, principal, authorization.CREATE, authorization.Users(wildcardKey)...); err != nil {
			return experimental.NewImportUsersForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
	} else {
		keys := make([]string, 0, len(params.Body.Users))
		for _, rec := range params.Body.Users {
			keys = append(keys, apikey.MakeUserKey(bareUserID(rec), targetNamespace))
		}
		if err := h.authorizer.Authorize(ctx, principal, authorization.CREATE, authorization.Users(keys...)...); err != nil {
			return experimental.NewImportUsersForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
		if err := h.authorizer.Authorize(ctx, principal, authorization.UPDATE, authorization.Users(keys...)...); err != nil {
			return experimental.NewImportUsersForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
	}

	// Every record's expiry resolves before importOneUser writes any record, so a
	// refused expiry writes nothing.
	expiresAt := make([]time.Time, len(params.Body.Users))
	for i, rec := range params.Body.Users {
		if rec == nil {
			continue
		}
		t, err := h.expiry.ResolveImported((*time.Time)(rec.ExpiresAt))
		if errors.Is(err, license.ErrRequired) {
			return experimental.NewImportUsersForbidden().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
		}
		if err != nil {
			return experimental.NewImportUsersUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, fmt.Errorf("user %q: %w", bareUserID(rec), err)))
		}
		expiresAt[i] = t
	}

	if h.namespacesEnabled {
		if targetNamespace == "" {
			return experimental.NewImportUsersUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("a target namespace is required on namespace-enabled clusters")))
		}
	} else if targetNamespace != "" {
		return experimental.NewImportUsersUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, errors.New("namespaces are not enabled on this cluster; cannot import into a namespace")))
	}

	if len(params.Body.Users) == 0 {
		return experimental.NewImportUsersOK().WithPayload(&models.UserImportResponse{Results: []*models.UserImportResult{}})
	}

	// The apply re-checks the namespace; this only saves a round-trip per user
	// when this node already knows it is inactive.
	if err := namespaces.RequireActive(h.namespaces, targetNamespace); err != nil {
		return h.renderImportUsersNamespaceErr(principal, err)
	}

	response := &models.UserImportResponse{Results: make([]*models.UserImportResult, 0, len(params.Body.Users))}
	for i, rec := range params.Body.Users {
		response.Results = append(response.Results, h.importOneUser(ctx, targetNamespace, rec, expiresAt[i]))
	}

	return experimental.NewImportUsersOK().WithPayload(response)
}

// bareUserID returns the record's user id without a namespace prefix, or "" when
// absent. Import re-adds the prefix under the request's target namespace.
func bareUserID(rec *models.DBUserCredential) string {
	if rec == nil || rec.UserID == nil {
		return ""
	}
	return *rec.UserID
}

// importOneUser applies one record under targetNamespace and returns its result.
// It refuses a user id held by a different identifier and an identifier bound to
// a different user. Both checks can race a concurrent create; CreateUser repeats
// them at apply time.
func (h *dynUserHandler) importOneUser(ctx context.Context, targetNamespace string, rec *models.DBUserCredential, expiresAt time.Time) *models.UserImportResult {
	bareID := bareUserID(rec)
	result := &models.UserImportResult{UserID: &bareID}
	errResult := func(reason string) *models.UserImportResult {
		status := models.UserImportResultStatusError
		result.Status = &status
		result.Error = reason
		return result
	}
	okResult := func(status string) *models.UserImportResult {
		result.Status = &status
		return result
	}

	// Swagger validation skips a null array element, so rec can be nil here.
	if rec == nil {
		return errResult("record must not be null")
	}

	// Only argon2id hashes are importable. The hash is fully decoded because
	// argon2 panics at login on zero iterations or parallelism.
	params, _, _, err := argon2id.DecodeHash(rec.SecureHash)
	if err != nil || params.Memory == 0 || params.Iterations == 0 || params.Parallelism == 0 {
		return errResult("secureHash must be a valid argon2id hash")
	}
	if len(rec.UserIdentifier) != keys.UserIdentifierBytesBase64Length {
		return errResult(fmt.Sprintf("userIdentifier must be exactly %d characters", keys.UserIdentifierBytesBase64Length))
	}
	if err := validateUserName(bareID); err != nil {
		return errResult(err.Error())
	}

	key := apikey.MakeUserKey(bareID, targetNamespace)
	if h.isRootUser(key) {
		return errResult("cannot import a user with a root user name")
	}
	if h.isAdminlistUser(key) {
		return errResult("cannot import a user with an admin list name")
	}
	if h.staticUserExists(key) {
		return errResult("cannot import a user with a static api key name")
	}

	// Read an export record, not a view: only the record carries revocation, and
	// a revoked user must not be reported as reconciled.
	existing, err := h.dbUsers.ExportUsers(key)
	if err != nil {
		return errResult(fmt.Sprintf("checking user existence: %v", err))
	}

	if u, ok := existing[key]; ok {
		if u.Status == dbuser.ExportStatusRevoked {
			return errResult("existing user's key is revoked; rotate or delete it before importing")
		}
		if u.Status == dbuser.ExportStatusImportedKey {
			return errResult("existing user holds an imported static key and cannot be reconciled")
		}
		if u.UserIdentifier != rec.UserIdentifier {
			return errResult("a different credential already exists for this user id")
		}
		// Import never changes an existing user's expiry.
		if !expiresAt.IsZero() && !expiresAt.Equal(u.ExpiresAt) {
			if expiresAt.After(time.Now()) {
				return errResult(fmt.Sprintf("expiresAt differs from the existing user's; change it with %s", setExpirationRoute))
			}
			// PUT /v1/users/db/{user_id}/expiration refuses a past time, so an operator
			// retires the key by deactivating the user, which import never re-activates.
			if !u.Active {
				return okResult(models.UserImportResultStatusSkippedExists)
			}
			return errResult(fmt.Sprintf("expiresAt differs from the existing user's and has passed, so %s cannot set it; deactivate the user, or delete it and re-import", setExpirationRoute))
		}
		// Same identifier means the stored hash is already the right one. A repeat
		// import only brings the active state in line with the record.
		if u.Active == rec.Active {
			return okResult(models.UserImportResultStatusSkippedExists)
		}
		if rec.Active {
			if err := h.dbUsers.ActivateUser(ctx, key); err != nil {
				return errResult(fmt.Sprintf("activating user: %v", err))
			}
		} else {
			if err := h.dbUsers.DeactivateUser(ctx, key, false); err != nil {
				return errResult(fmt.Sprintf("deactivating user: %v", err))
			}
		}
		return okResult(models.UserImportResultStatusReconciled)
	}

	identifierExists, err := h.dbUsers.CheckUserIdentifierExists(rec.UserIdentifier)
	if err != nil {
		return errResult(fmt.Sprintf("checking user identifier: %v", err))
	}
	if identifierExists {
		return errResult("source key already maps to a different target user")
	}

	createdAt := time.Time(rec.CreatedAt)
	if createdAt.IsZero() {
		createdAt = time.Now()
	}

	if err := h.dbUsers.CreateUser(ctx, key, rec.SecureHash, rec.UserIdentifier, rec.APIKeyFirstLetters, targetNamespace, createdAt, expiresAt); err != nil {
		if errors.Is(err, apikey.ErrUserIdentifierExists) {
			return errResult("source key already maps to a different target user")
		}
		if errors.Is(err, apikey.ErrUserExists) {
			return errResult("a different credential already exists for this user id")
		}
		// CreateUser refuses a namespace that stopped being active after importUsers' pre-check.
		if msg, ok := namespaces.PublicMessage(err, h.namespaceSuspendedMessage); ok {
			return errResult(msg)
		}
		return errResult(fmt.Sprintf("creating user: %v", err))
	}

	if !rec.Active {
		if err := h.dbUsers.DeactivateUser(ctx, key, false); err != nil {
			return errResult(fmt.Sprintf("created active but deactivation failed, re-run to reconcile: %v", err))
		}
	}

	return okResult(models.UserImportResultStatusCreated)
}

func (h *dynUserHandler) staticUserExists(newUser string) bool {
	if h.staticApiKeysConfigs.Enabled {
		for _, staticUser := range h.staticApiKeysConfigs.Users {
			if staticUser == newUser {
				return true
			}
		}
	}
	return false
}

func (h *dynUserHandler) principalIsRootUser(principal *models.Principal) bool {
	if !h.rbacConfig.Enabled && !h.adminListConfig.Enabled {
		return true
	}
	return principal != nil && h.isRootUser(principal.Username)
}

func (h *dynUserHandler) isRootUser(name string) bool {
	return h.rbacConfig.IsRootUser(name, nil)
}

func (h *dynUserHandler) isAdminlistUser(name string) bool {
	for i := range h.adminListConfig.Users {
		if h.adminListConfig.Users[i] == name {
			return true
		}
	}
	for i := range h.adminListConfig.ReadOnlyUsers {
		if h.adminListConfig.ReadOnlyUsers[i] == name {
			return true
		}
	}
	return false
}

func (h *dynUserHandler) isRequestFromRootUser(principal *models.Principal) bool {
	if principal == nil {
		return false
	}
	return h.rbacConfig.IsRootUser(principal.Username, principal.Groups)
}

// callerHasAdminRole reports whether the principal holds the built-in admin
// role, directly or through one of its groups. Only consulted on
// namespace-enabled clusters. A role lookup that errors is treated as non-admin
// so the api-key hint stays hidden.
func (h *dynUserHandler) callerHasAdminRole(principal *models.Principal) bool {
	if principal == nil || !h.namespacesEnabled || !h.rbacConfig.Enabled {
		return false
	}
	authType := authentication.AuthType(principal.UserType)
	if h.subjectHasAdminRole(principal.Username, authType, false) {
		return true
	}
	for _, group := range principal.Groups {
		if h.subjectHasAdminRole(group, authType, true) {
			return true
		}
	}
	return false
}

func (h *dynUserHandler) subjectHasAdminRole(subject string, authType authentication.AuthType, isGroup bool) bool {
	roles, err := h.dbUsers.GetRolesForUserOrGroup(subject, authType, isGroup)
	if err != nil {
		return false
	}
	_, ok := roles[authorization.Admin]
	return ok
}

// validateRoleName validates that this string is a valid role name (format wise)
func validateUserName(name string) error {
	if len(name) > apikey.UserNameMaxLength {
		return fmt.Errorf("'%s' is not a valid user name. Name should not be longer than %d characters", name, apikey.UserNameMaxLength)
	}
	if !validateUserNameRegex.MatchString(name) {
		return fmt.Errorf("'%s' is not a valid user name", name)
	}
	// checkPermissions denies a DB user of this name everything, because the
	// placeholder assigned to every custom role has the same subject.
	if name == conv.InternalPlaceHolder {
		return fmt.Errorf("'%s' is reserved and cannot be used as a user name", name)
	}
	return nil
}

// renderCreateUserNamespaceErr renders err for a caller that must not learn
// about namespaces. A lifecycle sentinel becomes namespaces.PublicMessage's
// copy. Anything else is a genuine internal failure and keeps its detail.
func (h *dynUserHandler) renderCreateUserNamespaceErr(principal *models.Principal, err error) middleware.Responder {
	msg, lifecycle := namespaces.PublicMessage(err, h.namespaceSuspendedMessage)
	if !lifecycle {
		return users.NewCreateUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	public := errors.New(msg)
	if cerrors.NamespaceErrRendersUnprocessable(err) {
		return users.NewCreateUserUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, public))
	}
	return users.NewCreateUserInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, public))
}

// renderImportUsersNamespaceErr renders importUsers' target-namespace err. A
// lifecycle sentinel becomes namespaces.PublicMessage's copy (422 or 500).
// Anything else is a real internal failure and keeps its detail.
func (h *dynUserHandler) renderImportUsersNamespaceErr(principal *models.Principal, err error) middleware.Responder {
	msg, lifecycle := namespaces.PublicMessage(err, h.namespaceSuspendedMessage)
	if !lifecycle {
		return experimental.NewImportUsersInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}
	public := errors.New(msg)
	if cerrors.NamespaceErrRendersUnprocessable(err) {
		return experimental.NewImportUsersUnprocessableEntity().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, public))
	}
	return experimental.NewImportUsersInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, public))
}
