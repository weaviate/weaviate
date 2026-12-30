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

package traverser

import (
	"context"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
)

// aliasSchemaGetter lets tests exercise beacons that name a collection alias.
type aliasSchemaGetter struct {
	*fakeSchemaGetter
	aliases     map[string]string
	schemaReads int
}

func (a *aliasSchemaGetter) ResolveAlias(alias string) string {
	return a.aliases[alias]
}

func (a *aliasSchemaGetter) GetSchemaSkipAuth() schema.Schema {
	a.schemaReads++
	return a.fakeSchemaGetter.GetSchemaSkipAuth()
}

func newAliasSchemaGetter(classNames []string, aliases map[string]string) *aliasSchemaGetter {
	classes := make([]*models.Class, 0, len(classNames))
	for _, name := range classNames {
		classes = append(classes, &models.Class{Class: name})
	}
	return &aliasSchemaGetter{
		fakeSchemaGetter: &fakeSchemaGetter{
			schema: schema.Schema{Objects: &models.Schema{Classes: classes}},
		},
		aliases: aliases,
	}
}

const anchorID = strfmt.UUID("45000000-0000-0000-0000-000000000001")

func TestAuthorizeNearObjectBeacon(t *testing.T) {
	principal := &models.Principal{Username: "some-user"}

	tests := []struct {
		name       string
		nearObject *searchparams.NearObject
		className  string
		tenant     string
		aliases    map[string]string
		// classes are the collections the schema holds
		classes []string
		// multiTenant are the classes that have multi-tenancy enabled
		multiTenant []string
		// expectResources is what the authorizer must be asked for;
		// empty means the check must not call the authorizer at all
		expectResources []string
		expectParseErr  bool
		// skipsSchemaRead means the check must not copy the schema
		skipsSchemaRead bool
	}{
		{
			name:      "nil nearObject",
			className: "Books",
		},
		{
			name:       "id only stays in the searched collection",
			nearObject: &searchparams.NearObject{ID: anchorID.String()},
			className:  "Books",
		},
		{
			name:       "class-less beacon stays in the searched collection",
			nearObject: &searchparams.NearObject{Beacon: "weaviate://localhost/" + anchorID.String()},
			className:  "Books",
		},
		{
			name:            "same-collection beacon is covered by the query authorization",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/Books/" + anchorID.String()},
			className:       "Books",
			skipsSchemaRead: true,
		},
		{
			name:            "same-collection beacon in different casing resolves to the same index",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/bOoKs/" + anchorID.String()},
			className:       "Books",
			classes:         []string{"Books"},
			skipsSchemaRead: true,
		},
		{
			name:            "cross-collection beacon requires read on the target object",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/Papers/" + anchorID.String()},
			className:       "Books",
			expectResources: []string{authorization.Objects("Papers", "")},
		},
		{
			name:            "cross-collection beacon in lowercase is authorized against the class name",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/papers/" + anchorID.String()},
			className:       "Books",
			expectResources: []string{authorization.Objects("Papers", "")},
		},
		{
			name:            "cross-collection beacon carries the request tenant",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/Papers/" + anchorID.String()},
			className:       "Books",
			tenant:          "tenantA",
			expectResources: []string{authorization.Objects("Papers", "tenantA")},
		},
		{
			name:            "beacon to a single-tenant collection is authorized without the request tenant",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/Papers/" + anchorID.String()},
			className:       "Books",
			tenant:          "tenantA",
			classes:         []string{"Books", "Papers"},
			multiTenant:     []string{"Books"},
			expectResources: []string{authorization.Objects("Papers", "")},
		},
		{
			name:            "beacon to a multi-tenant collection carries the request tenant",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/Papers/" + anchorID.String()},
			className:       "Books",
			tenant:          "tenantA",
			classes:         []string{"Books", "Papers"},
			multiTenant:     []string{"Books", "Papers"},
			expectResources: []string{authorization.Objects("Papers", "tenantA")},
		},
		{
			name:            "beacon in other casing to a single-tenant collection is authorized without the request tenant",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/PAPERS/" + anchorID.String()},
			className:       "Books",
			tenant:          "tenantA",
			classes:         []string{"Books", "Papers"},
			multiTenant:     []string{"Books"},
			expectResources: []string{authorization.Objects("Papers", "")},
		},
		{
			name:            "beacon naming an alias of a single-tenant collection is authorized without the request tenant",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/PapersAlias/" + anchorID.String()},
			className:       "Books",
			tenant:          "tenantA",
			classes:         []string{"Books", "Papers"},
			multiTenant:     []string{"Books"},
			aliases:         map[string]string{"PapersAlias": "Papers"},
			expectResources: []string{authorization.Objects("Papers", "")},
		},
		{
			name:            "cross-class beacon from Explore (no searched collection)",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/Papers/" + anchorID.String()},
			className:       "",
			expectResources: []string{authorization.Objects("Papers", "")},
		},
		{
			name:       "beacon naming an alias of the searched collection",
			nearObject: &searchparams.NearObject{Beacon: "weaviate://localhost/BooksAlias/" + anchorID.String()},
			className:  "Books",
			aliases:    map[string]string{"BooksAlias": "Books"},
		},
		{
			name:       "search by alias with a beacon naming the class behind it",
			nearObject: &searchparams.NearObject{Beacon: "weaviate://localhost/Books/" + anchorID.String()},
			className:  "BooksAlias",
			aliases:    map[string]string{"BooksAlias": "Books"},
		},
		{
			name:            "beacon naming an alias of another collection",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/PapersAlias/" + anchorID.String()},
			className:       "Books",
			aliases:         map[string]string{"PapersAlias": "Papers"},
			expectResources: []string{authorization.Objects("Papers", "")},
		},
		{
			name:            "cross-collection beacon with a lowercase first letter finds the class without copying the schema",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/papers/" + anchorID.String()},
			className:       "Books",
			classes:         []string{"Books", "Papers"},
			expectResources: []string{authorization.Objects("Papers", "")},
			skipsSchemaRead: true,
		},
		{
			name:            "cross-collection beacon in other casing resolves through the schema scan",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/PAPERS/" + anchorID.String()},
			className:       "Books",
			classes:         []string{"Books", "Papers"},
			expectResources: []string{authorization.Objects("Papers", "")},
		},
		{
			name:            "beacon class lowercasing to a class name via U+0130 is authorized against that class",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/Invoİce/" + anchorID.String()},
			className:       "Books",
			classes:         []string{"Books", "Invoice"},
			expectResources: []string{authorization.Objects("Invoice", "")},
		},
		{
			name:            "alias shadowing another class by case, from Explore",
			nearObject:      &searchparams.NearObject{Beacon: "weaviate://localhost/CUSTOMER/" + anchorID.String()},
			className:       "",
			classes:         []string{"Order", "Customer"},
			aliases:         map[string]string{"CUSTOMER": "Order"},
			expectResources: []string{authorization.Objects("Customer", "")},
		},
		{
			name:       "beacon naming the searched class while an alias shadows it by case",
			nearObject: &searchparams.NearObject{Beacon: "weaviate://localhost/ORDER/" + anchorID.String()},
			className:  "Order",
			classes:    []string{"Order", "Customer"},
			aliases:    map[string]string{"ORDER": "Customer"},
		},
		{
			name:           "malformed beacon errors",
			nearObject:     &searchparams.NearObject{Beacon: "not-a-beacon"},
			className:      "Books",
			expectParseErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			authorizer := mocks.NewMockAuthorizer()
			logger, _ := test.NewNullLogger()
			schemaGetter := newAliasSchemaGetter(tc.classes, tc.aliases)
			for _, name := range tc.multiTenant {
				schemaGetter.schema.GetClass(name).MultiTenancyConfig = &models.MultiTenancyConfig{Enabled: true}
			}
			traverser := NewTraverser(&config.WeaviateConfig{}, logger, authorizer,
				&fakeVectorRepo{}, &fakeExplorer{}, schemaGetter, nil, nil, -1)

			err := traverser.authorizeNearObjectBeacon(context.Background(),
				principal, tc.nearObject, tc.className, tc.tenant)

			if tc.expectParseErr {
				require.Error(t, err)
				assert.Empty(t, authorizer.Calls())
				return
			}

			require.NoError(t, err)
			if tc.skipsSchemaRead {
				assert.Zero(t, schemaGetter.schemaReads)
			}
			if len(tc.expectResources) == 0 {
				assert.Empty(t, authorizer.Calls())
				return
			}
			require.Len(t, authorizer.Calls(), 1)
			call := authorizer.Calls()[0]
			assert.Equal(t, principal, call.Principal)
			assert.Equal(t, authorization.READ, call.Verb)
			assert.Equal(t, tc.expectResources, call.Resources)
		})
	}

	t.Run("authorizer denial propagates", func(t *testing.T) {
		authorizer := mocks.NewMockAuthorizer()
		authorizer.SetErr(errors.New("forbidden"))
		logger, _ := test.NewNullLogger()
		traverser := NewTraverser(&config.WeaviateConfig{}, logger, authorizer,
			&fakeVectorRepo{}, &fakeExplorer{}, &fakeSchemaGetter{}, nil, nil, -1)

		err := traverser.authorizeNearObjectBeacon(context.Background(), principal,
			&searchparams.NearObject{Beacon: "weaviate://localhost/Papers/" + anchorID.String()},
			"Books", "")
		require.EqualError(t, err, "forbidden")
	})
}

func TestNearObjectBeaconAuthzWiring(t *testing.T) {
	principal := &models.Principal{Username: "some-user"}
	crossBeacon := "weaviate://localhost/Papers/" + anchorID.String()

	newDeniedTraverser := func() *Traverser {
		authorizer := mocks.NewMockAuthorizer()
		authorizer.SetErr(errors.New("forbidden"))
		logger, _ := test.NewNullLogger()
		return NewTraverser(&config.WeaviateConfig{}, logger, authorizer,
			&fakeVectorRepo{}, &fakeExplorer{}, &fakeSchemaGetter{}, nil, nil, -1)
	}

	t.Run("GetClass", func(t *testing.T) {
		_, err := newDeniedTraverser().GetClass(context.Background(), principal, dto.GetParams{
			ClassName:  "Books",
			NearObject: &searchparams.NearObject{Beacon: crossBeacon},
		})
		require.EqualError(t, err, "forbidden")
	})

	t.Run("Aggregate", func(t *testing.T) {
		_, err := newDeniedTraverser().Aggregate(context.Background(), principal, &aggregation.Params{
			ClassName:  "Books",
			NearObject: &searchparams.NearObject{Beacon: crossBeacon},
		})
		require.EqualError(t, err, "forbidden")
	})

	t.Run("Explore", func(t *testing.T) {
		_, err := newDeniedTraverser().Explore(context.Background(), principal, ExploreParams{
			NearObject: &searchparams.NearObject{Beacon: crossBeacon},
		})
		require.EqualError(t, err, "forbidden")
	})

	t.Run("GetClass with a same-collection beacon does not consult the authorizer", func(t *testing.T) {
		authorizer := mocks.NewMockAuthorizer()
		authorizer.SetErr(errors.New("forbidden"))
		logger, _ := test.NewNullLogger()
		traverser := NewTraverser(&config.WeaviateConfig{}, logger, authorizer,
			&fakeVectorRepo{}, &fakeExplorer{}, &fakeSchemaGetter{}, nil, nil, -1)

		_, err := traverser.GetClass(context.Background(), principal, dto.GetParams{
			ClassName:  "Books",
			NearObject: &searchparams.NearObject{Beacon: "weaviate://localhost/Books/" + anchorID.String()},
		})
		require.NoError(t, err)
		assert.Empty(t, authorizer.Calls())
	})
}
