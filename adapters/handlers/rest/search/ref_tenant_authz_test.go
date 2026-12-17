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

package search

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

// A request with a tenant reaches collections without multi-tenancy through
// reference filters and reference selections. Storage ignores the tenant for
// those and reads the whole collection, so each needs read_data on all of it.
//
// Article (multi-tenant) -hasAuthor-> Author -worksFor-> Studio, and
// Article -inIssue-> Issue (multi-tenant). The role reads every collection on
// tenant t1; deny takes away read_data on a whole collection.
func TestRequestWithTenantNeedsWholeReadOfCollectionWithoutTenants(t *testing.T) {
	multiTenant := &models.MultiTenancyConfig{Enabled: true}
	classes := []*models.Class{
		{
			Class:              "Article",
			Vectorizer:         "none",
			MultiTenancyConfig: multiTenant,
			Properties: []*models.Property{
				{Name: "title", DataType: schema.DataTypeText.PropString()},
				{Name: "hasAuthor", DataType: []string{"Author"}},
				{Name: "inIssue", DataType: []string{"Issue"}},
			},
		},
		{
			Class:              "Issue",
			MultiTenancyConfig: multiTenant,
			Properties:         []*models.Property{{Name: "name", DataType: schema.DataTypeText.PropString()}},
		},
	}

	where := func(path string) string {
		return fmt.Sprintf(`"where":{"path":[%s],"operator":"Equal","valueText":"x"}`, path)
	}
	var (
		oneHop      = where(`"hasAuthor","Author","name"`)
		twoHops     = where(`"hasAuthor","Author","worksFor","Studio","name"`)
		refID       = where(`"hasAuthor","Author","_id"`)
		toMultiTen  = where(`"inIssue","Issue","name"`)
		nested      = `"where":{"operator":"And","operands":[{"path":["title"],"operator":"Equal","valueText":"x"},{"path":["hasAuthor","Author","name"],"operator":"Equal","valueText":"x"}]}`
		refProperty = `"returnReferences":[{"linkOn":"hasAuthor","returnProperties":["name"]}]`
	)

	search := func(t *testing.T, deps *testDeps, fields string) *APIError {
		_, apiErr := doBm25(t, deps, nil, "Article", fmt.Sprintf(`{"query":"x","tenant":"t1",%s}`, fields))
		return apiErr
	}
	aggregate := func(t *testing.T, deps *testDeps, fields string) *APIError {
		_, apiErr := doAggregate(t, deps, nil, "Article", fmt.Sprintf(`{"tenant":"t1",%s}`, fields))
		return apiErr
	}
	type route struct {
		name string
		run  func(t *testing.T, deps *testDeps, fields string) *APIError
	}
	both := []route{{"search", search}, {"aggregate", aggregate}}

	tests := []struct {
		name    string
		routes  []route
		fields  string
		deny    string
		wantErr bool
	}{
		{name: "filter, one hop, Author denied", routes: both, fields: oneHop, deny: "Author", wantErr: true},
		{name: "filter, one hop to _id, Author denied", routes: both, fields: refID, deny: "Author", wantErr: true},
		{name: "filter, nested operand, Author denied", routes: both, fields: nested, deny: "Author", wantErr: true},
		{name: "filter, two hops, middle Author denied", routes: both, fields: twoHops, deny: "Author", wantErr: true},
		{name: "filter, two hops, leaf Studio denied", routes: both, fields: twoHops, deny: "Studio", wantErr: true},
		{name: "reference selection, Author denied", routes: both[:1], fields: refProperty, deny: "Author", wantErr: true},
		{name: "filter, two hops, all readable", routes: both, fields: twoHops},
		{name: "reference selection, all readable", routes: both[:1], fields: refProperty},
		{name: "multi-tenant target needs only the tenant", routes: both, fields: toMultiTen, deny: "Issue"},
		{name: "multi-tenant source needs only the tenant", routes: both, fields: oneHop, deny: "Article"},
	}

	for _, tt := range tests {
		for _, r := range tt.routes {
			t.Run(r.name+"/"+tt.name, func(t *testing.T) {
				deps := newTestHandler(t)
				for _, class := range classes {
					deps.schemaReader.classes[class.Class] = class
				}
				deps.searcher.aggregateRes = ungroupedCount(1)
				if tt.deny != "" {
					deps.authorizer.Deny(authorization.CollectionsData(tt.deny)...)
				}

				apiErr := r.run(t, deps, tt.fields)
				if !tt.wantErr {
					require.Nil(t, apiErr)
					return
				}
				require.NotNil(t, apiErr)
				require.Equal(t, http.StatusForbidden, apiErr.Status, apiErr.Error())
				require.ErrorContains(t, apiErr, tt.deny)
				require.Empty(t, deps.searcher.lastParams.ClassName, "search must not run")
				require.Nil(t, deps.searcher.lastAggregateParams, "aggregate must not run")
			})
		}
	}
}

// A role without read_data on the tenant gets the same denial whether or not
// the collection exists, also when the collection has no multi-tenancy.
func TestTenantDenialDoesNotRevealCollectionWithoutTenants(t *testing.T) {
	for _, collection := range []string{"Author", "Unknown"} {
		t.Run(collection, func(t *testing.T) {
			deps := newTestHandler(t)
			deps.authorizer.Deny(authorization.ShardsData(collection, "t1")...)

			_, apiErr := doBm25(t, deps, nil, collection, `{"query":"x","tenant":"t1"}`)
			require.NotNil(t, apiErr)
			require.Equal(t, http.StatusForbidden, apiErr.Status)
			require.Len(t, deps.authorizer.Calls(), 1, "the tenant check must come first and alone")
		})
	}
}

// Querying a collection without multi-tenancy through an alias and with a
// tenant is denied like any other collection, without naming the alias target.
func TestTenantOnCollectionWithoutTenantsHidesAliasTarget(t *testing.T) {
	tests := []struct {
		name string
		deny [][]string
	}{
		{"tenant readable, whole target denied", [][]string{authorization.CollectionsData("Movie")}},
		{"tenant denied on the alias name too", [][]string{authorization.CollectionsData("Movie"), authorization.ShardsData("Films", "t1")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deps := newTestHandler(t)
			deps.schemaReader.aliases = map[string]string{"Films": "Movie"}
			for _, resources := range tt.deny {
				deps.authorizer.Deny(resources...)
			}

			_, apiErr := doBm25(t, deps, &models.Principal{Username: "someone"}, "Films", `{"query":"x","tenant":"t1"}`)
			require.NotNil(t, apiErr)
			require.Equal(t, http.StatusForbidden, apiErr.Status)
			require.ErrorContains(t, apiErr, "Films")
			require.NotContains(t, apiErr.Error(), "Movie")
		})
	}
}

// A memo hit skips authorization, so a class denied by the whole-collection
// check must be denied again on the next lookup.
func TestClassGetterDoesNotMemoizeWholeCollectionDenial(t *testing.T) {
	deps := newTestHandler(t)
	deps.authorizer.Deny(authorization.CollectionsData("Author")...)
	getClass := deps.handler.classGetterWithAuthz(context.Background(), nil, "t1")
	for range 2 {
		_, err := getClass("Author")
		require.Error(t, err)
	}
	require.Len(t, deps.authorizer.Calls(), 4, "tenant and whole-collection check, twice")
}
