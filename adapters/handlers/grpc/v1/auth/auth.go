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
	"errors"
	"net/http"
	"strings"
	"time"

	openapierrors "github.com/go-openapi/errors"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication/composer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// validationTimeout bounds one credential check. The tap handle runs the check
// on the connection's reader goroutine while holding the transport lock, so no
// other call on that connection makes progress until it returns.
const validationTimeout = 2 * time.Second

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
	principal, err := h.principal(ctx, authorization)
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
		return h.tryAnonymous(ctx)
	}

	// the grpc library will lowercase all md keys, so we need to make sure to
	// check a lowercase key
	return h.principal(ctx, md["authorization"])
}

func (h *Handler) principal(ctx context.Context, authorization []string) (*models.Principal, error) {
	if len(authorization) == 0 || !strings.HasPrefix(authorization[0], "Bearer ") {
		return h.tryAnonymous(ctx)
	}

	return h.validate(ctx, strings.TrimPrefix(authorization[0], "Bearer "))
}

func (h *Handler) tryAnonymous(ctx context.Context) (*models.Principal, error) {
	if h.allowAnonymousAccess {
		return nil, nil
	}

	return h.validate(ctx, "")
}

func (h *Handler) validate(ctx context.Context, token string) (*models.Principal, error) {
	ctx, cancel := context.WithTimeout(ctx, validationTimeout)
	defer cancel()
	return h.authComposer(ctx, token, nil)
}

// Code returns the gRPC status code for a credential check that failed with
// err. When a 503 comes after ctx, the request's context, has ended, Code
// reports how ctx ended instead of Unavailable, which clients retry.
func Code(ctx context.Context, err error) codes.Code {
	var apiErr openapierrors.Error
	if !errors.As(err, &apiErr) || apiErr.Code() != http.StatusServiceUnavailable {
		return codes.Unauthenticated
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Code()
	}
	return codes.Unavailable
}
