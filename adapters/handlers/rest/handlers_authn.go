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

package rest

import (
	"github.com/go-openapi/runtime/middleware"
	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/usecases/auth/authentication"

	"github.com/weaviate/weaviate/adapters/handlers/rest/db_users"
	cerrors "github.com/weaviate/weaviate/adapters/handlers/rest/errors"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/users"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzConv "github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rolevisibility"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

type authNHandlers struct {
	authzController authorization.Controller
	rbacConfig      rbacconf.Config
	localUsers      db_users.LocalUsersGetter
	dbUsersEnabled  bool
	logger          logrus.FieldLogger
}

func setupAuthnHandlers(api *operations.WeaviateAPI, controller authorization.Controller, rbacConfig rbacconf.Config,
	localUsers db_users.LocalUsersGetter, dbUsersEnabled bool, logger logrus.FieldLogger,
) {
	h := &authNHandlers{authzController: controller, logger: logger, rbacConfig: rbacConfig, localUsers: localUsers, dbUsersEnabled: dbUsersEnabled}
	// user handlers
	api.UsersGetOwnInfoHandler = users.GetOwnInfoHandlerFunc(h.getOwnInfo)
}

func (h *authNHandlers) getOwnInfo(params users.GetOwnInfoParams, principal *models.Principal) middleware.Responder {
	if principal == nil {
		return users.NewGetOwnInfoUnauthorized()
	}

	var roles []*models.Role
	rolenames := map[string]struct{}{}
	if h.rbacConfig.Enabled {
		existingRoles, err := rolevisibility.RolesToShow(h.authzController, principal.Username, authentication.AuthType(principal.UserType))
		if err != nil {
			return users.NewGetOwnInfoInternalServerError()
		}
		for _, group := range principal.Groups {
			groupRoles, err := h.authzController.GetRolesForUserOrGroup(group, authentication.AuthType(principal.UserType), true)
			if err != nil {
				return users.NewGetOwnInfoInternalServerError()
			}
			for roleName, policies := range groupRoles {
				existingRoles[roleName] = policies
			}
		}
		capable := authzConv.AcceptsBackupPrincipals(params.HTTPRequest)
		for roleName, policies := range existingRoles {
			perms, err := authzConv.PoliciesToPermission(h.logger, capable, policies...)
			if err != nil {
				return users.NewGetOwnInfoInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
			}
			roles = append(roles, &models.Role{
				Name:        &roleName,
				Permissions: perms,
			})
			rolenames[roleName] = struct{}{}
		}
	}

	expiresAt, err := h.ownExpiresAt(principal)
	if err != nil {
		return users.NewGetOwnInfoInternalServerError().WithPayload(cerrors.ErrPayloadFromSingleErr(principal, err))
	}

	h.logger.WithFields(logrus.Fields{
		"action":    "get_own_info",
		"component": "authN",
		"user":      principal.Username,
	}).Info("own info requested")

	username := namespacing.StripOwnNamespace(principal, principal.Username)
	return users.NewGetOwnInfoOK().WithPayload(&models.UserOwnInfo{
		ExpiresAt: expiresAt,
		Groups:    principal.Groups,
		Roles:     namespacing.StripRolesForCaller(principal, roles),
		Username:  &username,
	})
}

// ownExpiresAt reads the caller's expiry from this node's DB user store, and
// only for a principal with IsDynamicDbUser set. A static key or OIDC login can
// share a DB user's name, and that user's expiry is not its own.
func (h *authNHandlers) ownExpiresAt(principal *models.Principal) (*strfmt.DateTime, error) {
	if !h.dbUsersEnabled || !principal.IsDynamicDbUser {
		return nil, nil
	}
	records, err := h.localUsers.GetUsers(principal.Username)
	if err != nil {
		return nil, err
	}
	return db_users.RenderExpiresAt(records[principal.Username].ExpiresAt), nil
}
