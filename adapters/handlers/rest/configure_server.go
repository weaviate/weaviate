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
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/handlers/graphql"
	"github.com/weaviate/weaviate/adapters/handlers/graphql/utils"
	"github.com/weaviate/weaviate/adapters/handlers/rest/authz"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/shutdownreport"
	"github.com/weaviate/weaviate/usecases/auth/authentication/anonymous"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/auth/authentication/oidc"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/adminlist"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/cron"
	"github.com/weaviate/weaviate/usecases/modules"
	"github.com/weaviate/weaviate/usecases/traverser"
)

// As soon as server is initialized but not run yet, this function will be called.
// If you need to modify a config, store server instance to stop it individually later, this is the place.
// This function can be called multiple times, depending on the number of serving schemes.
// scheme value will be set accordingly: "http", "https" or "unix"
//
// we will set it through configureAPI() as it needs access to resources that
// are only available within there
var configureServer func(*http.Server, string, string)

// shutdownReport is set by configureAPI.
var shutdownReport *shutdownreport.Report

func makeUpdateSchemaCall(appState *state.State) func(aliases schema.SchemaWithAliases) {
	return func(updatedSchema schema.SchemaWithAliases) {
		cfg := appState.ServerConfig.Config

		// Namespaces can't be modeled in the GraphQL schema, and a disabled GraphQL
		// isn't served, so in both cases skip the build. When DISABLE_GRAPHQL is
		// toggled back on at runtime the graph is rebuilt lazily by the
		// DisableGraphQL hook (postInitRuntimeOverrides -> rebuildGraphQLOnEnable).
		if cfg.Namespaces.Enabled || cfg.DisableGraphQL.Get() {
			return
		}

		// Only producer on the RAFT apply goroutine, which raft drives serially, so
		// the authoritative SetGraphQL always lands the newest committed schema.
		gql, err := rebuildGraphQL(
			updatedSchema,
			appState.Logger,
			cfg,
			appState.Traverser,
			appState.Modules,
			appState.Authorizer,
		)
		if err != nil && !errors.Is(err, utils.ErrEmptySchema) {
			appState.Logger.WithField("action", "graphql_rebuild").
				WithField("event", "rebuild_failed").Error(err)
		}
		appState.SetGraphQL(gql)
	}
}

// rebuildGraphQLOnEnable rebuilds the graph from the current schema when
// DISABLE_GRAPHQL is toggled off at runtime (makeUpdateSchemaCall skips the build
// while disabled). It runs on the runtime-config reload goroutine, off the RAFT
// apply path, so it stores through SetGraphQLIfCurrent: if a concurrent schema
// apply produced a newer graph during the lock-free build, this result is dropped.
func rebuildGraphQLOnEnable(appState *state.State) {
	cfg := appState.ServerConfig.Config
	// ClusterService may be unset if the reload loop ticks before startup finishes;
	// the boot-time schema load then builds the graph once the flag is enabled.
	if cfg.Namespaces.Enabled || appState.ClusterService == nil {
		return
	}

	gen := appState.GraphQLGeneration()
	sr := appState.ClusterService.SchemaReader()
	s := sr.ReadOnlySchema()
	updated := schema.SchemaWithAliases{
		Schema:  schema.Schema{Objects: &s},
		Aliases: sr.Aliases(),
	}
	gql, err := rebuildGraphQL(updated, appState.Logger, cfg,
		appState.Traverser, appState.Modules, appState.Authorizer)
	if err != nil && !errors.Is(err, utils.ErrEmptySchema) {
		appState.Logger.WithField("action", "graphql_rebuild").
			WithField("event", "enable_rebuild_failed").Error(err)
	}
	appState.SetGraphQLIfCurrent(gql, gen)
}

func rebuildGraphQL(updatedSchema schema.SchemaWithAliases, logger logrus.FieldLogger,
	config config.Config, traverser *traverser.Traverser, modulesProvider *modules.Provider, authorizer authorization.Authorizer,
) (graphql.GraphQL, error) {
	updatedGraphQL, err := graphql.Build(&updatedSchema, traverser, logger, config, modulesProvider, authorizer)
	if err != nil {
		return nil, err
	}

	logger.WithField("action", "graphql_rebuild").Debug("successfully rebuild graphql schema")
	return updatedGraphQL, nil
}

// configureOIDC will always be called, even if OIDC is disabled, this way the
// middleware will still be able to provide the user with a valuable error
// message, even when OIDC is globally disabled.
func configureOIDC(appState *state.State) *oidc.Client {
	c, err := oidc.New(
		appState.ServerConfig.Config,
		appState.NamespacesController,
		appState.ServerConfig.Config.Namespaces.Enabled,
		appState.Logger,
	)
	if err != nil {
		appState.Logger.WithField("action", "oidc_init").Fatalf("oidc client could not start up: %v", err)
		os.Exit(1)
	}

	return c
}

func configureCrons(appState *state.State, serverShutdownCtx context.Context) *cron.Crons {
	c, err := cron.NewCrons(serverShutdownCtx, appState.Logger, func() config.Config { return appState.ServerConfig.Config })
	if err != nil {
		appState.Logger.WithField("action", "crons_init").Fatalf("crons could not start up: %v", err)
	}

	return c
}

func configureAPIKey(appState *state.State) *apikey.ApiKey {
	c, err := apikey.New(appState.ServerConfig.Config, appState.Logger, appState.NamespacesController)
	if err != nil {
		appState.Logger.WithField("action", "api_keys_init").Fatalf("apikey client could not start up: %v", err)
		os.Exit(1)
	}

	return c
}

// configureAnonymousAccess will always be called, even if anonymous access is
// disabled. In this case the middleware provided by this client will block
// anonymous requests
func configureAnonymousAccess(appState *state.State) *anonymous.Client {
	return anonymous.New(appState.ServerConfig.Config)
}

func configureAuthorizer(appState *state.State) error {
	// configureOIDC and configureAPIKey take appState.NamespacesController
	// earlier in boot and neither rejects a typed nil, so this is the first
	// place it is checked.
	if appState.ServerConfig.Config.Namespaces.Enabled && appState.NamespacesController == nil {
		return fmt.Errorf("NAMESPACES_ENABLED=true requires a namespace controller, but it wasn't initialized")
	}

	// The store is built whether or not RBAC is enabled: the RAFT FSM applies,
	// snapshots and restores RBAC state on every node.
	rbacController, err := rbac.New(
		filepath.Join(appState.ServerConfig.Config.Persistence.DataPath, config.DefaultRaftDir),
		appState.ServerConfig.Config.Authorization.Rbac, appState.ServerConfig.Config.Authentication,
		appState.ServerConfig.Config.Namespaces.Enabled,
		appState.NamespacesController,
		appState.Logger,
		auditLogger(appState.Logger))
	if err != nil {
		return fmt.Errorf("can't init casbin %w", err)
	}
	appState.RBAC = rbacController

	if appState.ServerConfig.Config.Authorization.Rbac.Enabled {
		// if rbac enforcer enabled, start forcing all requests using the casbin enforcer
		appState.Authorizer = rbacController
	} else if appState.ServerConfig.Config.Authorization.AdminList.Enabled {
		appState.Authorizer = adminlist.New(appState.ServerConfig.Config.Authorization.AdminList)
	} else {
		if appState.ServerConfig.Config.Authentication.AnonymousAccess.Enabled {
			appState.Logger.Warn("Anonymous access is enabled and no authorization is configured. Server will grant full admin permissions for unauthenticated requests.")
		}
		appState.Authorizer = &authorization.DummyAuthorizer{}
	}

	return nil
}

// roleAPIController selects authz.InertController when RBAC is disabled, even
// though requireRBAC rejects requests with 422. RAFT still persists RBAC state,
// so writes from an unguarded handler could otherwise take effect when RBAC
// is re-enabled.
func roleAPIController(rbacEnabled bool, raft authz.ControllerAndGetUsers) authz.ControllerAndGetUsers {
	if rbacEnabled {
		return raft
	}
	return authz.InertController{Users: raft}
}

func timeTillDeadline(ctx context.Context) string {
	dl, _ := ctx.Deadline()
	return time.Until(dl).String()
}
