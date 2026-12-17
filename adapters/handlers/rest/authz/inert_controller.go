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

package authz

import (
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

// UserGetter looks up dynamic DB users.
type UserGetter interface {
	GetUsers(userIds ...string) (map[string]apikey.UserView, error)
}

// InertController backs the role API on a cluster with RBAC disabled: every
// mutation returns nil without effect and every RBAC getter returns the empty
// value. GetUsers delegates to Users, because user existence is not RBAC state.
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
