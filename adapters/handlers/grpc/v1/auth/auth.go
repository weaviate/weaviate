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

package auth

import (
	"context"
	"strings"

	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication/composer"
	"google.golang.org/grpc/metadata"
)

type Handler struct {
	allowAnonymousAccess bool
	authComposer         composer.TokenFunc
}

func NewHandler(allowAnonymousAccess bool, authComposer composer.TokenFunc) *Handler {
	return &Handler{
		allowAnonymousAccess: allowAnonymousAccess,
		authComposer:         authComposer,
	}
}

type principalKey struct{}

// authenticated wraps the principal so an anonymous (nil) principal is still
// distinguishable from "not authenticated yet".
type authenticated struct{ principal *models.Principal }

// ComposerFromState builds the token validator for the configured auth schemes.
func ComposerFromState(s *state.State) composer.TokenFunc {
	cfg := s.ServerConfig.Config
	return composer.New(cfg.Authentication, cfg.Namespaces.Enabled, s.Logger, s.APIKey, s.OIDC)
}

// NewHandlerFromState builds a Handler for the configured auth schemes.
func NewHandlerFromState(s *state.State) *Handler {
	return NewHandler(s.ServerConfig.Config.Authentication.AnonymousAccess.Enabled, ComposerFromState(s))
}

// Authenticate validates the Authorization header values and returns a context
// that carries the principal, so PrincipalFromContext does not validate again.
func (h *Handler) Authenticate(ctx context.Context, authorization []string) (context.Context, error) {
	principal, err := h.principal(authorization)
	if err != nil {
		return ctx, err
	}
	return context.WithValue(ctx, principalKey{}, authenticated{principal: principal}), nil
}

// PrincipalFromContext returns the principal stored by Authenticate, or else
// validates the Authorization metadata of the incoming context.
func (h *Handler) PrincipalFromContext(ctx context.Context) (*models.Principal, error) {
	if a, ok := ctx.Value(principalKey{}).(authenticated); ok {
		return a.principal, nil
	}

	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return h.tryAnonymous()
	}

	// the grpc library will lowercase all md keys, so we need to make sure to
	// check a lowercase key
	return h.principal(md["authorization"])
}

func (h *Handler) principal(authorization []string) (*models.Principal, error) {
	if len(authorization) == 0 || !strings.HasPrefix(authorization[0], "Bearer ") {
		return h.tryAnonymous()
	}

	token := strings.TrimPrefix(authorization[0], "Bearer ")
	return h.authComposer(token, nil)
}

func (h *Handler) tryAnonymous() (*models.Principal, error) {
	if h.allowAnonymousAccess {
		return nil, nil
	}

	return h.authComposer("", nil)
}
