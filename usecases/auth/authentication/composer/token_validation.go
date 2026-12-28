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

package composer

import (
	"context"
	"errors"

	openapi "github.com/go-openapi/errors"
	"github.com/golang-jwt/jwt/v4"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// TokenFunc validates a token. ctx bounds how long validation may wait on a
// remote party such as the OIDC provider's key endpoint.
type TokenFunc func(ctx context.Context, token string, scopes []string) (*models.Principal, error)

// New provides an OpenAPI compatible token validation
// function that validates the token either as OIDC or as an StaticAPIKey token
// depending on which is configured. If both are configured, the scheme is
// figured out at runtime.
//
// On namespace-enabled clusters the returned function rejects any authenticated
// principal that is not exactly one of namespace-confined and global operator
// (see assertClassified).
func New(config config.Authentication, namespacesEnabled bool, logger logrus.FieldLogger,
	apikey apiKeyValidator, oidc oidcValidator,
) TokenFunc {
	inner := selectScheme(config, apikey, oidc)
	return func(ctx context.Context, token string, scopes []string) (*models.Principal, error) {
		principal, err := inner(ctx, token, scopes)
		if err != nil {
			return nil, err
		}
		if err := assertClassified(principal, namespacesEnabled, logger); err != nil {
			return nil, err
		}
		return principal, nil
	}
}

func selectScheme(config config.Authentication,
	apikey apiKeyValidator, oidc oidcValidator,
) TokenFunc {
	if config.AnyApiKeyAvailable() && config.OIDC.Enabled {
		return pickAuthSchemeDynamically(apikey, oidc)
	}

	if config.AnyApiKeyAvailable() {
		return func(_ context.Context, token string, scopes []string) (*models.Principal, error) {
			return apikey.ValidateAndExtract(token, scopes)
		}
	}

	if config.OIDC.Enabled {
		return oidc.ValidateAndExtract
	}

	// FIXME(dyma): this is misleading, because the error is returned even if
	// no Authorization header is provided.
	return func(_ context.Context, token string, scopes []string) (*models.Principal, error) {
		return nil, openapi.New(401, "no authentication scheme is configured (API Key or OIDC), "+
			"but an 'Authorization' header was provided. Please configure an auth scheme "+
			"or remove the header for anonymous access")
	}
}

// assertClassified rejects an authenticated principal that fails
// namespacing.IsClassified on a namespace-enabled cluster, because
// ConfinedNamespace reads such a principal as unconfined.
func assertClassified(principal *models.Principal, namespacesEnabled bool, logger logrus.FieldLogger) error {
	if !namespacesEnabled || principal == nil {
		return nil
	}
	if !namespacing.IsClassified(principal) {
		logger.WithFields(logrus.Fields{
			"user":            principal.Username,
			"namespace":       principal.Namespace,
			"global_operator": principal.IsGlobalOperator,
		}).Warn("rejecting authenticated principal on namespace-enabled cluster: it must carry exactly one of a namespace and the global-operator flag")
		return openapi.New(401, "unauthorized: principal must be exactly one of namespace-confined and global operator")
	}
	return nil
}

func pickAuthSchemeDynamically(
	apiKey apiKeyValidator, oidc oidcValidator,
) TokenFunc {
	return func(ctx context.Context, token string, scopes []string) (*models.Principal, error) {
		_, err := jwt.Parse(token, func(t *jwt.Token) (interface{}, error) {
			return nil, nil
		})

		if err != nil && errors.Is(err, jwt.ErrTokenMalformed) {
			return apiKey.ValidateAndExtract(token, scopes)
		}

		return oidc.ValidateAndExtract(ctx, token, scopes)
	}
}

type apiKeyValidator interface {
	ValidateAndExtract(token string, scopes []string) (*models.Principal, error)
}

type oidcValidator interface {
	ValidateAndExtract(ctx context.Context, token string, scopes []string) (*models.Principal, error)
}
