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
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-openapi/runtime"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/schema"
	"github.com/weaviate/weaviate/adapters/repos/db"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	wlnamespaces "github.com/weaviate/weaviate/wl/namespaces"
)

type aliasesTo map[string]string

func (a aliasesTo) ResolveAlias(alias string) string        { return a[alias] }
func (aliasesTo) GetAliasesForClass(string) []*models.Alias { return nil }
func (a aliasesTo) Aliases() map[string]string              { return a }

type fakeObjectCounter struct {
	totals map[string]db.TotalObjectCount
	err    error
	asked  []string
}

func (f *fakeObjectCounter) TotalDistinctObjectCount(_ context.Context, collection string) (db.TotalObjectCount, error) {
	f.asked = append(f.asked, collection)
	if f.err != nil {
		return db.TotalObjectCount{}, f.err
	}
	total, ok := f.totals[collection]
	if !ok {
		return db.TotalObjectCount{}, fmt.Errorf("%w: %q", db.ErrCollectionNotFound, collection)
	}
	return total, nil
}

func TestCollectionStatistics(t *testing.T) {
	movies := db.TotalObjectCount{Count: 12, UncountedShards: 1, MissingShards: 2}
	namespaced := &models.Principal{Username: "customer1:u1", Namespace: "customer1"}
	for _, tc := range []struct {
		name      string
		className string
		principal *models.Principal
		qualifier namespacing.Qualifier
		aliases   aliasesTo
		denied    []string
		authzErr  error
		err       error
		status    int
		body      string
		asked     []string
	}{
		{
			name: "the collection's statistics", className: "Movies", status: http.StatusOK,
			body:  `{"totalDistinctObjectCount":12,"uncountedShards":1,"missingShards":2}`,
			asked: []string{"Movies"},
		},
		{
			name: "zeros are in the answer", className: "Empty", status: http.StatusOK,
			body:  `{"totalDistinctObjectCount":0,"uncountedShards":0,"missingShards":0}`,
			asked: []string{"Empty"},
		},
		{name: "a lowercase name", className: "movies", status: http.StatusOK, asked: []string{"Movies"}},
		{name: "a name in another case", className: "MOVIES", status: http.StatusNotFound, asked: []string{"MOVIES"}},
		{name: "through an alias", className: "Films", aliases: aliasesTo{"Films": "Movies"}, status: http.StatusOK, asked: []string{"Movies"}},
		{name: "a collection that does not exist", className: "Books", status: http.StatusNotFound, asked: []string{"Books"}},
		{name: "a count that fails", className: "Movies", err: errors.New("boom"), status: http.StatusInternalServerError, asked: []string{"Movies"}},
		{
			name: "without reading all the collection's data", className: "Movies",
			denied: authorization.CollectionsData("Movies"), status: http.StatusForbidden,
		},
		{
			name: "a collection in a suspended namespace", className: "Movies",
			authzErr: namespaces.ErrNamespaceSuspended, status: http.StatusUnprocessableEntity,
		},
		{
			name: "a namespaced caller's own collection", className: "Movies", principal: namespaced,
			qualifier: wlnamespaces.NewPrefixing(), status: http.StatusOK, asked: []string{"customer1:Movies"},
		},
		{
			name: "another namespace's collection", className: "customer2:Movies", principal: namespaced,
			qualifier: wlnamespaces.NewPrefixing(), status: http.StatusUnprocessableEntity,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			authorizer := mocks.NewMockAuthorizer()
			authorizer.Deny(tc.denied...)
			if tc.authzErr != nil {
				authorizer.SetErr(tc.authzErr)
			}
			counter := &fakeObjectCounter{
				totals: map[string]db.TotalObjectCount{"Movies": movies, "Empty": {}, "customer1:Movies": movies},
				err:    tc.err,
			}
			qualifier := tc.qualifier
			if qualifier == nil {
				qualifier = namespacing.Disabled
			}
			h := &collectionStatisticsHandlers{authorizer: authorizer, aliases: tc.aliases, qualifier: qualifier, counter: counter}
			principal := tc.principal
			if principal == nil {
				principal = &models.Principal{Username: "u1"}
			}

			rec := httptest.NewRecorder()
			h.getStatistics(schema.SchemaObjectsStatisticsGetParams{
				HTTPRequest: httptest.NewRequest(http.MethodGet, "/", nil),
				ClassName:   tc.className,
			}, principal).WriteResponse(rec, runtime.JSONProducer())

			require.Equal(t, tc.status, rec.Code, rec.Body.String())
			if tc.body != "" {
				require.JSONEq(t, tc.body, rec.Body.String())
			}
			require.Equal(t, tc.asked, counter.asked)
			if len(tc.asked) > 0 {
				calls := authorizer.Calls()
				require.Len(t, calls, 1)
				require.Equal(t, mocks.MethodAuthorizeAndRequireActiveNamespace, calls[0].Method)
				require.Equal(t, tc.asked[0], calls[0].Class)
				require.Equal(t, authorization.READ, calls[0].Verb)
				require.Equal(t, authorization.CollectionsData(tc.asked[0]), calls[0].Resources)
				require.True(t, calls[0].Cover, "a grant must cover every tenant, not match the name *")
			}
		})
	}
}
