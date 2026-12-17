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

package authentication

import "github.com/weaviate/weaviate/entities/models"

type AuthType string

const (
	AuthTypeDb   AuthType = "db"
	AuthTypeOIDC AuthType = "oidc"
)

// IsOwnUser reports whether principal is the user with this name and type. An
// OIDC user and a DB user with the same name are different users.
func IsOwnUser(principal *models.Principal, userName string, userType AuthType) bool {
	return principal != nil && AuthType(principal.UserType) == userType && principal.Username == userName
}
