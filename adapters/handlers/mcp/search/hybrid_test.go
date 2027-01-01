//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package search

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/graphql/local/common_filters"
	"github.com/weaviate/weaviate/adapters/handlers/mcp/auth"
	"github.com/weaviate/weaviate/cluster/proto/api"
	clusterSchema "github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/fakes"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
	wlnamespaces "github.com/weaviate/weaviate/wl/namespaces"
)

// stubSchemaManager satisfies namespacing.SchemaManager. ResolveAlias returns
// whatever was placed in aliases, "" otherwise.
type stubSchemaManager struct {
	// Left unset: only the methods defined below are expected.
	local.AliasReader
	aliases map[string]string
}

func (s stubSchemaManager) ResolveAlias(alias string) string {
	return s.aliases[alias]
}

// schemaReaderWith builds a real SchemaReader over classes. The searcher takes
// the concrete reader, so a test that wants the schema to hold something has to
// seed one. Classes are added in the order given: a reference property whose
// target is not in the schema yet is rejected.
func schemaReaderWith(t *testing.T, classes ...*models.Class) clusterSchema.SchemaReader {
	t.Helper()
	parser := fakes.NewMockParser()
	parser.On("ParseClass", mock.Anything).Return(nil)
	logger, _ := test.NewNullLogger()
	sm := clusterSchema.NewSchemaManager("node1", nil, parser, nil, prometheus.NewPedanticRegistry(), logger)

	for _, cls := range classes {
		sub, err := json.Marshal(api.AddClassRequest{
			Class: cls,
			State: &sharding.State{PartitioningEnabled: true},
		})
		require.NoError(t, err)
		require.NoError(t, sm.AddClass(&api.ApplyRequest{
			Type: api.ApplyRequest_TYPE_ADD_CLASS, Class: cls.Class, SubCommand: sub,
		}, "node1", true, false))
	}
	return sm.NewSchemaReader()
}

// recordingTraverser captures the GetParams it last received so tests can
// assert that the resolved class name flowed all the way through.
type recordingTraverser struct {
	gotParams dto.GetParams
}

func (r *recordingTraverser) GetClass(ctx context.Context, principal *models.Principal, params dto.GetParams) ([]any, error) {
	r.gotParams = params
	return []any{}, nil
}

func newSearcher(t *testing.T, principal *models.Principal, qualifier namespacing.Qualifier, aliases map[string]string) (*WeaviateSearcher, *recordingTraverser) {
	t.Helper()
	composer := func(_ context.Context, token string, _ []string) (*models.Principal, error) {
		return principal, nil
	}
	authHandler := auth.NewAuth(false, composer, &authorization.DummyAuthorizer{}, nil)
	trav := &recordingTraverser{}
	logger, _ := test.NewNullLogger()
	return NewWeaviateSearcher(
		authHandler,
		trav,
		schemaReaderWith(t),
		stubSchemaManager{aliases: aliases},
		qualifier,
		logger,
	), trav
}

func bearerReq() mcp.CallToolRequest {
	return mcp.CallToolRequest{Header: http.Header{"Authorization": []string{"Bearer dummy"}}}
}

// TestHybrid_NamespaceResolution covers the MCP search handler under
// namespacing: the resolved (qualified, alias-resolved) class flows into the
// traverser params, invalid prefixes from a namespaced principal are rejected,
// and filterext.Parse qualifies reference-path inner classes on NS clusters.
func TestHybrid_NamespaceResolution(t *testing.T) {
	aliases := map[string]string{
		"customer1:Films": "customer1:Movies",
	}

	refPathFilter := map[string]any{
		"path":      []any{"hasAuthor", "Author", "name"},
		"operator":  "Equal",
		"valueText": "Anyone",
	}
	directFilter := map[string]any{
		"path":      []any{"title"},
		"operator":  "Equal",
		"valueText": "Inception",
	}

	cases := []struct {
		name          string
		principal     *models.Principal
		qualifier     namespacing.Qualifier
		args          QueryHybridArgs
		wantErrSubstr string
		wantClassName string
	}{
		{
			name:          "namespaced principal, short name resolves into traverser params",
			principal:     &models.Principal{Namespace: "customer1"},
			qualifier:     wlnamespaces.NewPrefixing(),
			args:          QueryHybridArgs{CollectionName: "Movies", Query: "x"},
			wantClassName: "customer1:Movies",
		},
		{
			name:          "namespaced principal, alias resolves to qualified target",
			principal:     &models.Principal{Namespace: "customer1"},
			qualifier:     wlnamespaces.NewPrefixing(),
			args:          QueryHybridArgs{CollectionName: "Films", Query: "x"},
			wantClassName: "customer1:Movies",
		},
		{
			name:          "namespaced principal, own-namespace qualified is rejected",
			principal:     &models.Principal{Namespace: "customer1"},
			qualifier:     wlnamespaces.NewPrefixing(),
			args:          QueryHybridArgs{CollectionName: "customer1:Movies", Query: "x"},
			wantErrSubstr: "is not a valid class name",
		},
		{
			name:          "global principal, qualified name passes through",
			principal:     &models.Principal{},
			qualifier:     wlnamespaces.NewPrefixing(),
			args:          QueryHybridArgs{CollectionName: "customer1:Movies", Query: "x"},
			wantClassName: "customer1:Movies",
		},
		{
			name:          "namespaces disabled, name flows through untouched",
			principal:     nil,
			qualifier:     namespacing.Disabled,
			args:          QueryHybridArgs{CollectionName: "Global", Query: "x"},
			wantClassName: "Global",
		},
		{
			name:          "namespacesEnabled accepts reference-path filter (inner class qualified)",
			principal:     &models.Principal{Namespace: "customer1"},
			qualifier:     wlnamespaces.NewPrefixing(),
			args:          QueryHybridArgs{CollectionName: "Movies", Query: "x", Filters: refPathFilter},
			wantClassName: "customer1:Movies",
		},
		{
			name:          "namespacesEnabled accepts direct-property filter",
			principal:     &models.Principal{Namespace: "customer1"},
			qualifier:     wlnamespaces.NewPrefixing(),
			args:          QueryHybridArgs{CollectionName: "Movies", Query: "x", Filters: directFilter},
			wantClassName: "customer1:Movies",
		},
		{
			name:          "namespacesEnabled=false still accepts reference-path filter",
			principal:     nil,
			qualifier:     namespacing.Disabled,
			args:          QueryHybridArgs{CollectionName: "Movies", Query: "x", Filters: refPathFilter},
			wantClassName: "Movies",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, trav := newSearcher(t, tc.principal, tc.qualifier, aliases)
			_, err := s.Hybrid(context.Background(), bearerReq(), tc.args)

			if tc.wantErrSubstr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErrSubstr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantClassName, trav.gotParams.ClassName)
		})
	}
}

// stubTraverser returns a fixed result set, used to drive the response-strip
// path that recordingTraverser (empty results) doesn't exercise.
type stubTraverser struct{ results []any }

func (s *stubTraverser) GetClass(ctx context.Context, principal *models.Principal, params dto.GetParams) ([]any, error) {
	return s.results, nil
}

func newSearcherWithResults(t *testing.T, principal *models.Principal, results []any) *WeaviateSearcher {
	t.Helper()
	composer := func(_ context.Context, token string, _ []string) (*models.Principal, error) { return principal, nil }
	authHandler := auth.NewAuth(false, composer, &authorization.DummyAuthorizer{}, nil)
	logger, _ := test.NewNullLogger()
	return NewWeaviateSearcher(authHandler, &stubTraverser{results: results},
		schemaReaderWith(t), stubSchemaManager{}, wlnamespaces.NewPrefixing(), logger)
}

// TestHybrid_NestedRefClassStripped pins the NS strip on nested
// LocalRef.Class values in MCP hybrid responses.
func TestHybrid_NestedRefClassStripped(t *testing.T) {
	mkResults := func() []any {
		return []any{
			map[string]any{
				"title": "Z",
				"hasAnimals": []any{
					search.LocalRef{Class: "customer1:Animal", Fields: map[string]any{"name": "tigger"}},
					search.LocalRef{Class: "customer2:Animal", Fields: map[string]any{"name": "foreign"}},
					// Deeply nested: a ref inside the Fields of another ref.
					search.LocalRef{
						Class: "customer1:Animal",
						Fields: map[string]any{
							"hasHabitat": []any{
								search.LocalRef{Class: "customer1:Habitat", Fields: map[string]any{"name": "savanna"}},
							},
						},
					},
				},
			},
		}
	}

	type wantClass struct {
		top  string
		mid  string
		deep string
	}
	cases := []struct {
		name      string
		principal *models.Principal
		want      wantClass
	}{
		{
			name:      "namespaced caller: own NS stripped, foreign preserved, recursive",
			principal: &models.Principal{Namespace: "customer1"},
			want:      wantClass{top: "Animal", mid: "customer2:Animal", deep: "Habitat"},
		},
		{
			name:      "global principal: qualified class preserved",
			principal: &models.Principal{},
			want:      wantClass{top: "customer1:Animal", mid: "customer2:Animal", deep: "customer1:Habitat"},
		},
		{
			name:      "IsGlobalOperator with own-NS set still skips strip",
			principal: &models.Principal{IsGlobalOperator: true, Namespace: "customer1"},
			want:      wantClass{top: "customer1:Animal", mid: "customer2:Animal", deep: "customer1:Habitat"},
		},
		{
			name:      "nil principal: passthrough (NS-disabled)",
			principal: nil,
			want:      wantClass{top: "customer1:Animal", mid: "customer2:Animal", deep: "customer1:Habitat"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSearcherWithResults(t, tc.principal, mkResults())
			args := QueryHybridArgs{CollectionName: "customer1:Zoo", Query: "x"}
			if tc.principal != nil && tc.principal.Namespace != "" {
				args.CollectionName = "Zoo"
			}
			resp, err := s.Hybrid(context.Background(), bearerReq(), args)
			require.NoError(t, err)
			require.Len(t, resp.Results, 1)

			top, ok := resp.Results[0].(map[string]any)
			require.True(t, ok)
			refs, ok := top["hasAnimals"].([]any)
			require.True(t, ok)
			require.Len(t, refs, 3)

			assert.Equal(t, tc.want.top, refs[0].(search.LocalRef).Class)
			assert.Equal(t, tc.want.mid, refs[1].(search.LocalRef).Class)

			deepRef := refs[2].(search.LocalRef)
			deepInner, ok := deepRef.Fields["hasHabitat"].([]any)
			require.True(t, ok)
			require.Len(t, deepInner, 1)
			assert.Equal(t, tc.want.deep, deepInner[0].(search.LocalRef).Class)
		})
	}
}

// TestHybrid_DefaultSelectProperties pins the default property selection: with
// no return_properties, the handler resolves all non-ref, non-blob properties
// (mirroring gRPC). An empty selection made the vector leg return bare IDs.
func TestHybrid_DefaultSelectProperties(t *testing.T) {
	class := &models.Class{
		Class: "Things",
		Properties: []*models.Property{
			{Name: "title", DataType: []string{"text"}},
			{Name: "image", DataType: []string{"blob"}},
			{Name: "hasOwner", DataType: []string{"Owner"}},
			{Name: "body", DataType: []string{"text"}},
		},
	}
	// Owner is seeded too: the real schema rejects a reference property whose
	// target class it does not hold.
	owner := &models.Class{Class: "Owner"}

	newSearcherWithSchema := func(t *testing.T) (*WeaviateSearcher, *recordingTraverser) {
		t.Helper()
		reader := schemaReaderWith(t, owner, class)
		composer := func(_ context.Context, token string, _ []string) (*models.Principal, error) {
			return &models.Principal{}, nil
		}
		authHandler := auth.NewAuth(false, composer, &authorization.DummyAuthorizer{}, nil)
		trav := &recordingTraverser{}
		logger, _ := test.NewNullLogger()
		return NewWeaviateSearcher(authHandler, trav, reader,
			stubSchemaManager{}, namespacing.Disabled, logger), trav
	}

	t.Run("no return_properties resolves all non-ref non-blob properties", func(t *testing.T) {
		s, trav := newSearcherWithSchema(t)
		_, err := s.Hybrid(context.Background(), bearerReq(), QueryHybridArgs{
			CollectionName: "Things", Query: "x",
		})
		require.NoError(t, err)
		require.Equal(t, search.SelectProperties{
			{Name: "title", IsPrimitive: true},
			{Name: "body", IsPrimitive: true},
		}, trav.gotParams.Properties)
	})

	t.Run("explicit return_properties pass through unchanged", func(t *testing.T) {
		s, trav := newSearcherWithSchema(t)
		_, err := s.Hybrid(context.Background(), bearerReq(), QueryHybridArgs{
			CollectionName: "Things", Query: "x", ReturnProperties: []string{"title"},
		})
		require.NoError(t, err)
		require.Equal(t, search.SelectProperties{
			{Name: "title", IsPrimitive: true},
		}, trav.gotParams.Properties)
	})

	t.Run("unknown class falls back to nil selection", func(t *testing.T) {
		s, trav := newSearcherWithSchema(t)
		_, err := s.Hybrid(context.Background(), bearerReq(), QueryHybridArgs{
			CollectionName: "Missing", Query: "x",
		})
		require.NoError(t, err)
		require.Nil(t, trav.gotParams.Properties)
	})
}

// Defensive canary: the JSON response a customer1 caller sees must not
// contain "customer1:" anywhere — catches any future carrier beyond LocalRef.
func TestHybrid_ResponseHasNoOwnNamespaceLeak(t *testing.T) {
	const uuid = "11111111-2222-3333-4444-555555555555"
	results := []any{
		map[string]any{
			"title": "Zoo",
			"hasAnimals": []any{
				search.LocalRef{
					Class:  "customer1:Animal",
					Fields: map[string]any{"name": "tigger", "id": uuid},
				},
				search.LocalRef{
					Class: "customer1:Animal",
					Fields: map[string]any{
						"hasHabitat": []any{
							search.LocalRef{Class: "customer1:Habitat", Fields: map[string]any{"name": "savanna"}},
						},
					},
				},
			},
			"_additional": map[string]any{"id": uuid, "distance": 0.42},
		},
	}

	principal := &models.Principal{Namespace: "customer1"}
	s := newSearcherWithResults(t, principal, results)
	resp, err := s.Hybrid(context.Background(), bearerReq(), QueryHybridArgs{
		CollectionName: "Zoo", Query: "x",
	})
	require.NoError(t, err)

	blob, err := json.Marshal(resp)
	require.NoError(t, err)
	assert.NotContains(t, string(blob), "customer1:",
		"namespaced response must not echo the caller's own \"<ns>:\" anywhere: %s", string(blob))
}

// hybridToolInputSchema builds the real tool and returns its decoded input
// schema. Building it also guards the recursion regression: a self-referential
// filter schema would overflow the stack here instead of returning.
func hybridToolInputSchema(t *testing.T) map[string]any {
	t.Helper()
	s, _ := newSearcher(t, &models.Principal{}, namespacing.Disabled, nil)
	tools := Tools(s, nil, nil)
	require.Len(t, tools, 1)
	raw := tools[0].Tool.RawInputSchema
	require.NotEmpty(t, raw, "hybrid tool must advertise a raw input schema")
	var schema map[string]any
	require.NoError(t, json.Unmarshal(raw, &schema))
	return schema
}

// TestHybrid_FilterSchemaExposed: `filters` is advertised with the structured
// WhereFilter shape (it used to be hidden).
func TestHybrid_FilterSchemaExposed(t *testing.T) {
	schema := hybridToolInputSchema(t)
	props, ok := schema["properties"].(map[string]any)
	require.True(t, ok)

	filterSchema, ok := props["filters"].(map[string]any)
	require.True(t, ok, "filters must be advertised in the tool input schema")
	assert.Equal(t, []any{"object", "null"}, filterSchema["type"])

	fprops, ok := filterSchema["properties"].(map[string]any)
	require.True(t, ok, "filters must expose structured sub-properties")
	// value-field completeness is covered by TestHybrid_FilterSchemaValueFields
	for _, key := range []string{"operator", "path", "valueText", "operands"} {
		assert.Contains(t, fprops, key, "filters schema should expose %q", key)
	}

	operands, ok := fprops["operands"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, []any{"array", "null"}, operands["type"], "operands carries nested filters")
}

// TestHybrid_FilterSchemaValueFields: every non-deprecated value* field on
// models.WhereFilter must be advertised (the deprecated valueString /
// valueStringArray aliases are intentionally omitted).
func TestHybrid_FilterSchemaValueFields(t *testing.T) {
	deprecated := map[string]bool{"valueString": true, "valueStringArray": true}
	var want []string
	tp := reflect.TypeOf(models.WhereFilter{})
	for i := 0; i < tp.NumField(); i++ {
		name := strings.Split(tp.Field(i).Tag.Get("json"), ",")[0]
		if strings.HasPrefix(name, "value") && !deprecated[name] {
			want = append(want, name)
		}
	}
	require.NotEmpty(t, want, "model must expose value* fields")

	schema := hybridToolInputSchema(t)
	fprops := schema["properties"].(map[string]any)["filters"].(map[string]any)["properties"].(map[string]any)
	for _, name := range want {
		assert.Contains(t, fprops, name,
			"filters schema must advertise the model's %q value field", name)
	}
}

// TestHybrid_FilterSchemaAlwaysInjected: `filters` is injected whatever the
// reflected schema's shape, and existing properties are preserved.
func TestHybrid_FilterSchemaAlwaysInjected(t *testing.T) {
	cases := map[string]json.RawMessage{
		"nil raw schema":   nil,
		"empty object":     json.RawMessage(`{}`),
		"no properties":    json.RawMessage(`{"type":"object"}`),
		"unparseable":      json.RawMessage(`not json`),
		"with other props": json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"}}}`),
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			tool := &mcp.Tool{RawInputSchema: raw}
			withHybridFilterSchema()(tool)

			var schema map[string]any
			require.NoError(t, json.Unmarshal(tool.RawInputSchema, &schema))
			props, ok := schema["properties"].(map[string]any)
			require.True(t, ok, "properties must exist after injection")
			assert.Contains(t, props, "filters", "filters must always be injected")
			if name == "with other props" {
				assert.Contains(t, props, "query", "existing reflected properties must be preserved")
			}
		})
	}
}

// TestHybrid_FilterSchemaOperatorEnum: the advertised operator enum matches the
// WhereFilter model's own enum (read from the model, not hand-copied).
func TestHybrid_FilterSchemaOperatorEnum(t *testing.T) {
	canonical := modelOperatorEnum(t)

	assert.ElementsMatch(t, canonical, whereFilterOperators,
		"whereFilterOperators must cover exactly the WhereFilter model's operator enum")

	schema := hybridToolInputSchema(t)
	fprops := schema["properties"].(map[string]any)["filters"].(map[string]any)["properties"].(map[string]any)
	enumAny, ok := fprops["operator"].(map[string]any)["enum"].([]any)
	require.True(t, ok, "operator must declare an enum")
	got := make([]string, 0, len(enumAny))
	for _, v := range enumAny {
		if v != nil { // null: the operator is optional
			got = append(got, v.(string))
		}
	}
	assert.ElementsMatch(t, canonical, got, "advertised operator enum must match the model's enum")
}

// modelOperatorEnum reads the operators the model accepts out of its own
// enum-validation error — an independent source of truth, since the operator
// constants aren't reflectable.
func modelOperatorEnum(t *testing.T) []string {
	t.Helper()
	err := (&models.WhereFilter{Operator: "__not_a_real_operator__"}).Validate(strfmt.Default)
	require.Error(t, err, "the model must reject an unknown operator")
	msg := err.Error()
	i, j := strings.Index(msg, "["), strings.LastIndex(msg, "]")
	require.True(t, i >= 0 && j > i, "enum error should list the allowed operators: %s", msg)
	ops := strings.Fields(msg[i+1 : j])
	require.NotEmpty(t, ops)
	return ops
}

func newAuthzSearcher(t *testing.T, authorizer authorization.Authorizer, classes map[string]*models.Class) (*WeaviateSearcher, *recordingTraverser) {
	t.Helper()
	composer := func(_ context.Context, token string, _ []string) (*models.Principal, error) {
		return &models.Principal{}, nil
	}
	trav := &recordingTraverser{}
	logger, _ := test.NewNullLogger()
	seeded := make([]*models.Class, 0, len(classes))
	for _, cls := range classes {
		seeded = append(seeded, cls)
	}
	return NewWeaviateSearcher(auth.NewAuth(false, composer, authorizer, nil), trav,
		schemaReaderWith(t, seeded...), stubSchemaManager{}, namespacing.Disabled, logger), trav
}

// orOf returns an Or filter with n copies of operand.
func orOf(n int, operand map[string]any) map[string]any {
	operands := make([]any, n)
	for i := range operands {
		operands[i] = operand
	}
	return map[string]any{"operator": "Or", "operands": operands}
}

// TestHybrid_FilterAuthorizationCallCount pins that each filter class is
// authorized once per call, however many conditions read it.
func TestHybrid_FilterAuthorizationCallCount(t *testing.T) {
	title := map[string]any{"path": []any{"title"}, "operator": "Equal", "valueText": "x"}
	authorName := map[string]any{"path": []any{"author", "Author", "name"}, "operator": "Equal", "valueText": "x"}
	cases := []struct {
		name      string
		filters   map[string]any
		tenant    string
		wantCalls int // read_mcp + root + filter checks
	}{
		{name: "root only, no tenant", filters: orOf(50, title), wantCalls: 2},
		{name: "root only, non-multi-tenant root with tenant", filters: orOf(50, title), tenant: "t1", wantCalls: 4},
		{name: "reference path, no tenant", filters: orOf(50, authorName), wantCalls: 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			authorizer := mocks.NewMockAuthorizer()
			s, _ := newAuthzSearcher(t, authorizer, nil)
			_, err := s.Hybrid(context.Background(), bearerReq(), QueryHybridArgs{
				CollectionName: "Movies", Query: "x", Filters: tc.filters, TenantName: tc.tenant,
			})
			require.NoError(t, err)
			require.Equal(t, tc.wantCalls, len(authorizer.Calls()))
		})
	}
}

func TestHybrid_FilterReferencePathRequiresReadData(t *testing.T) {
	authorName := map[string]any{"path": []any{"author", "Author", "name"}, "operator": "Equal", "valueText": "x"}
	mt := &models.MultiTenancyConfig{Enabled: true}
	cases := []struct {
		name    string
		filters map[string]any
		deny    []string
		tenant  string
		classes map[string]*models.Class
		allowed bool // the deny list does not cover what the call needs
	}{
		{name: "single hop, Author denied", filters: authorName, deny: authorization.CollectionsData("Author")},
		{name: "single hop, nothing denied", filters: authorName},
		{
			name:    "two hops, Company denied",
			filters: map[string]any{"path": []any{"author", "Author", "employer", "Company", "name"}, "operator": "Equal", "valueText": "x"},
			deny:    authorization.CollectionsData("Company"),
		},
		{
			name: "nested operand, Author denied",
			filters: map[string]any{"operator": "Or", "operands": []any{
				map[string]any{"path": []any{"title"}, "operator": "Equal", "valueText": "x"},
				map[string]any{"operator": "And", "operands": []any{authorName}},
			}},
			deny: authorization.CollectionsData("Author"),
		},
		{
			name: "tenant, non-multi-tenant Author readable for the tenant only", filters: authorName,
			deny: authorization.CollectionsData("Author"), tenant: "t1",
			classes: map[string]*models.Class{"Movies": {Class: "Movies", MultiTenancyConfig: mt}},
		},
		{
			name: "tenant, multi-tenant Author readable for the tenant only", filters: authorName,
			deny: authorization.CollectionsData("Author"), tenant: "t1", allowed: true,
			classes: map[string]*models.Class{
				"Movies": {Class: "Movies", MultiTenancyConfig: mt},
				"Author": {Class: "Author", MultiTenancyConfig: mt},
			},
		},
		{
			name: "tenant, multi-tenant Author denied for the tenant", filters: authorName,
			deny: authorization.ShardsData("Author", "t1"), tenant: "t1",
			classes: map[string]*models.Class{
				"Movies": {Class: "Movies", MultiTenancyConfig: mt},
				"Author": {Class: "Author", MultiTenancyConfig: mt},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			authorizer := mocks.NewMockAuthorizer()
			authorizer.Deny(tc.deny...)
			s, trav := newAuthzSearcher(t, authorizer, tc.classes)

			_, err := s.Hybrid(context.Background(), bearerReq(), QueryHybridArgs{
				CollectionName: "Movies", Query: "x", Filters: tc.filters, TenantName: tc.tenant,
			})
			if len(tc.deny) > 0 && !tc.allowed {
				var forbidden authzerrors.Forbidden
				require.ErrorAs(t, err, &forbidden)
				require.Empty(t, trav.gotParams.ClassName)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, trav.gotParams.Filters)
		})
	}
}

// TestHybrid_StructuredFilterFlowsThrough verifies a REST-shaped filter is
// parsed by filterext.Parse and reaches the traverser as a LocalFilter, for
// both a leaf and a nested And.
func TestHybrid_StructuredFilterFlowsThrough(t *testing.T) {
	t.Run("leaf filter reaches the traverser", func(t *testing.T) {
		s, trav := newSearcher(t, &models.Principal{}, namespacing.Disabled, nil)
		_, err := s.Hybrid(context.Background(), bearerReq(), QueryHybridArgs{
			CollectionName: "Movies", Query: "x",
			Filters: map[string]any{
				"path": []any{"title"}, "operator": "Equal", "valueText": "Inception",
			},
		})
		require.NoError(t, err)
		require.NotNil(t, trav.gotParams.Filters)
		require.NotNil(t, trav.gotParams.Filters.Root)
		assert.Equal(t, filters.OperatorEqual, trav.gotParams.Filters.Root.Operator)
		assert.NotNil(t, trav.gotParams.Filters.Root.On)
	})

	t.Run("nested And filter parses into operands", func(t *testing.T) {
		s, trav := newSearcher(t, &models.Principal{}, namespacing.Disabled, nil)
		_, err := s.Hybrid(context.Background(), bearerReq(), QueryHybridArgs{
			CollectionName: "Movies", Query: "x",
			Filters: map[string]any{
				"operator": "And",
				"operands": []any{
					map[string]any{"path": []any{"title"}, "operator": "Equal", "valueText": "Dune"},
					map[string]any{"path": []any{"genre"}, "operator": "Equal", "valueText": "scifi"},
				},
			},
		})
		require.NoError(t, err)
		require.NotNil(t, trav.gotParams.Filters)
		require.NotNil(t, trav.gotParams.Filters.Root)
		assert.Equal(t, filters.OperatorAnd, trav.gotParams.Filters.Root.Operator)
		assert.Len(t, trav.gotParams.Filters.Root.Operands, 2)
	})
}

// TestHybrid_ArgumentValidation pins the alpha and limit checks and the
// defaults the traverser receives.
func TestHybrid_ArgumentValidation(t *testing.T) {
	alpha := func(v float64) *float64 { return &v }
	limit := func(v int) *int { return &v }

	cases := []struct {
		name            string
		alpha           *float64
		limit           *int
		targetVectors   []string
		wantErr         string
		wantAlpha       float64
		wantLimit       int // 0: no pagination, so the default limit applies
		wantCombination *dto.TargetCombination
	}{
		{name: "alpha below 0", alpha: alpha(-0.1), wantErr: "alpha must be between 0 and 1"},
		{name: "alpha above 1", alpha: alpha(1.5), wantErr: "alpha must be between 0 and 1"},
		{name: "alpha 0", alpha: alpha(0), wantAlpha: 0},
		{name: "alpha 1", alpha: alpha(1), wantAlpha: 1},
		{name: "alpha omitted uses the default", wantAlpha: common_filters.DefaultAlpha},
		{name: "limit below 0", limit: limit(-1), wantErr: "limit must be 0 or greater"},
		{name: "limit 0 uses the default", limit: limit(0), wantAlpha: common_filters.DefaultAlpha},
		{name: "limit 5", limit: limit(5), wantAlpha: common_filters.DefaultAlpha, wantLimit: 5},
		{name: "one target vector has no combination", targetVectors: []string{"a"}, wantAlpha: common_filters.DefaultAlpha},
		{
			name:            "two target vectors use the default combination",
			alpha:           alpha(0.5),
			targetVectors:   []string{"a", "b"},
			wantAlpha:       0.5,
			wantCombination: &dto.TargetCombination{Type: dto.DefaultTargetCombinationType},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, trav := newSearcher(t, &models.Principal{}, namespacing.Disabled, nil)
			_, err := s.Hybrid(context.Background(), bearerReq(), QueryHybridArgs{
				CollectionName: "Things", Query: "x", Alpha: tc.alpha, Limit: tc.limit, TargetVectors: tc.targetVectors,
			})
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, trav.gotParams.HybridSearch, "rejected arguments must not reach the traverser")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantAlpha, trav.gotParams.HybridSearch.Alpha)
			require.Equal(t, common_filters.HybridFusionDefault, trav.gotParams.HybridSearch.FusionAlgorithm)
			require.Equal(t, tc.wantCombination, trav.gotParams.TargetVectorCombination)
			if tc.wantLimit == 0 {
				require.Nil(t, trav.gotParams.Pagination)
			} else {
				require.Equal(t, tc.wantLimit, trav.gotParams.Pagination.Limit)
			}
		})
	}
}
