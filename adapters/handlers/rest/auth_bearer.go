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

package rest

import (
	"context"

	"github.com/go-openapi/runtime"
	"github.com/go-openapi/runtime/security"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authentication/composer"
)

func configureAuthentication(api *operations.WeaviateAPI, appState *state.State) {
	validate := composer.New(
		appState.ServerConfig.Config.Authentication,
		appState.ServerConfig.Config.Namespaces.Enabled, appState.Logger,
		appState.APIKey, appState.OIDC,
	)
	api.OidcAuth = func(token string, scopes []string) (*models.Principal, error) {
		return validate(context.Background(), token, scopes)
	}
	api.BearerAuthenticator = bearerAuthenticator
}

// bearerAuthenticator replaces go-openapi's BearerAuth, which reads a token
// from a form body and so parses the body of unauthenticated requests.
func bearerAuthenticator(_ string, authenticate security.ScopedTokenAuthentication) runtime.Authenticator {
	return security.ScopedAuthenticator(func(r *security.ScopedAuthRequest) (bool, any, error) {
		token := authentication.BearerToken(r.Request)
		if token == "" {
			return false, nil, nil
		}
		principal, err := authenticate(token, r.RequiredScopes)
		return true, principal, err
	})
}
