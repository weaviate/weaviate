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
	"errors"

	"github.com/go-openapi/runtime/middleware"

	cerrors "github.com/weaviate/weaviate/adapters/handlers/rest/errors"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/schema"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/adapters/repos/db"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// objectCounter counts a collection's distinct objects from counts the nodes
// prepared, never at request time.
type objectCounter interface {
	TotalDistinctObjectCount(ctx context.Context, collection string) (db.TotalObjectCount, error)
}

type collectionStatisticsHandlers struct {
	authorizer authorization.Authorizer
	aliases    local.AliasReader
	qualifier  namespacing.Qualifier
	counter    objectCounter
}

func setupCollectionStatisticsHandlers(api *operations.WeaviateAPI, appState *state.State) {
	h := &collectionStatisticsHandlers{
		authorizer: appState.Authorizer,
		aliases:    appState.SchemaManager,
		qualifier:  appState.NamespaceQualifier,
		counter:    appState.DB,
	}
	api.SchemaSchemaObjectsStatisticsGetHandler = schema.SchemaObjectsStatisticsGetHandlerFunc(h.getStatistics)
}

func (h *collectionStatisticsHandlers) getStatistics(params schema.SchemaObjectsStatisticsGetParams, principal *models.Principal) middleware.Responder {
	collection, _, err := namespacing.Resolve(principal, h.aliases, h.qualifier, params.ClassName)
	if err != nil {
		if errors.As(err, &authzerrors.Forbidden{}) {
			return schema.NewSchemaObjectsStatisticsGetForbidden().WithPayload(errPayloadFromSingleErr(principal, err))
		}
		return schema.NewSchemaObjectsStatisticsGetUnprocessableEntity().WithPayload(errPayloadFromSingleErr(principal, err))
	}
	ctx := params.HTTPRequest.Context()
	// the count spans every tenant: only a grant covering every tenant may read it
	err = h.authorizer.AuthorizeAndRequireActiveNamespace(authorization.WithCover(ctx), principal, authorization.READ, collection,
		authorization.CollectionsData(collection)...)
	switch {
	case err == nil:
	case errors.As(err, &authzerrors.Forbidden{}):
		return schema.NewSchemaObjectsStatisticsGetForbidden().WithPayload(errPayloadFromSingleErr(principal, err))
	case cerrors.NamespaceErrRendersUnprocessable(err):
		return schema.NewSchemaObjectsStatisticsGetUnprocessableEntity().WithPayload(errPayloadFromSingleErr(principal, err))
	default:
		return schema.NewSchemaObjectsStatisticsGetInternalServerError().WithPayload(errPayloadFromSingleErr(principal, err))
	}
	total, err := h.counter.TotalDistinctObjectCount(ctx, collection)
	if errors.Is(err, db.ErrCollectionNotFound) {
		return schema.NewSchemaObjectsStatisticsGetNotFound().WithPayload(errPayloadFromSingleErr(principal, err))
	}
	if err != nil {
		return schema.NewSchemaObjectsStatisticsGetInternalServerError().WithPayload(errPayloadFromSingleErr(principal, err))
	}
	return schema.NewSchemaObjectsStatisticsGetOK().WithPayload(&models.CollectionStatistics{
		TotalDistinctObjectCount: total.Count,
		UncountedShards:          int64(total.UncountedShards),
		MissingShards:            int64(total.MissingShards),
	})
}
