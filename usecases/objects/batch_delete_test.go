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

package objects

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/verbosity"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrs "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	wlnamespaces "github.com/weaviate/weaviate/wl/namespaces"
)

func Test_BatchDelete_RequestValidation(t *testing.T) {
	var (
		vectorRepo *fakeObjectFinder
		manager    *BatchManager
	)

	schema := schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{
				{
					Class: "Foo",
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
					},
					VectorIndexConfig: hnsw.UserConfig{},
					Vectorizer:        config.VectorizerModuleNone,
				},
			},
		},
	}

	resetAutoSchema := func(autoSchema bool) {
		vectorRepo = &fakeObjectFinder{}
		config := &config.WeaviateConfig{
			Config: config.Config{
				AutoSchema: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(autoSchema),
				},
			},
		}
		schemaManager := &fakeSchemaManager{
			GetSchemaResponse: schema,
		}
		logger, _ := test.NewNullLogger()
		authorizer := mocks.NewMockAuthorizer()
		modulesProvider := getFakeModulesProvider()
		manager = NewBatchManager(vectorRepo, modulesProvider, schemaManager, config, logger, authorizer, nil,
			NewAutoSchemaManager(schemaManager, vectorRepo, config, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)
	}

	reset := func() {
		resetAutoSchema(false)
	}
	ctx := context.Background()

	reset()

	t.Run("with invalid input", func(t *testing.T) {
		tests := []struct {
			input         *models.BatchDelete
			expectedError string
		}{
			{
				input: &models.BatchDelete{
					DryRun: ptBool(false),
					Output: ptString(verbosity.OutputVerbose),
					Match: &models.BatchDeleteMatch{
						Class: "SomeClass",
						Where: &models.WhereFilter{
							Path:      []string{"some", "path"},
							Operator:  "Equal",
							ValueText: ptString("value"),
						},
					},
				},
				expectedError: "validate: failed to get class: SomeClass",
			},
			{
				input: &models.BatchDelete{
					DryRun: ptBool(false),
					Output: ptString(verbosity.OutputVerbose),
					Match: &models.BatchDeleteMatch{
						Class: "Foo",
						Where: &models.WhereFilter{
							Path:      []string{"some"},
							Operator:  "Equal",
							ValueText: ptString("value"),
						},
					},
				},
				expectedError: "validate: invalid where filter: no such prop with name 'some' found in class 'Foo' " +
					"in the schema. Check your schema files for which properties in this class are available",
			},
			{
				input: &models.BatchDelete{
					DryRun: ptBool(false),
					Output: ptString(verbosity.OutputVerbose),
				},
				expectedError: "validate: empty match clause",
			},
			{
				input: &models.BatchDelete{
					DryRun: ptBool(false),
					Output: ptString(verbosity.OutputVerbose),
					Match: &models.BatchDeleteMatch{
						Class: "Foo",
					},
				},
				expectedError: "validate: empty match.where clause",
			},
			{
				input: &models.BatchDelete{
					DryRun: ptBool(false),
					Output: ptString(verbosity.OutputVerbose),
					Match: &models.BatchDeleteMatch{
						Class: "Foo",
						Where: &models.WhereFilter{
							Path:      []string{},
							Operator:  "Equal",
							ValueText: ptString("name"),
						},
					},
				},
				expectedError: "validate: failed to parse where filter: invalid where filter: field 'path': must have at least one element",
			},
			{
				input: &models.BatchDelete{
					DryRun: ptBool(false),
					Output: ptString("Simplified Chinese"),
					Match: &models.BatchDeleteMatch{
						Class: "Foo",
						Where: &models.WhereFilter{
							Path:      []string{"name"},
							Operator:  "Equal",
							ValueText: ptString("value"),
						},
					},
				},
				expectedError: "validate: invalid output: \"Simplified Chinese\", possible values are: \"minimal\", \"verbose\"",
			},
		}

		for _, test := range tests {
			_, err := manager.DeleteObjects(ctx, nil, test.input.Match, test.input.DeletionTimeUnixMilli, test.input.DryRun, test.input.Output, nil, "")
			assert.Equal(t, test.expectedError, err.Error())
		}
	})

	t.Run("class-not-found classifies as ErrInvalidUserInput", func(t *testing.T) {
		match := &models.BatchDeleteMatch{
			Class: "SomeMissingClass",
			Where: &models.WhereFilter{Path: []string{"name"}, Operator: "Equal", ValueText: ptString("value")},
		}
		_, err := manager.DeleteObjects(ctx, nil, match, nil, nil, nil, nil, "")
		require.Error(t, err)
		var invalid ErrInvalidUserInput
		require.True(t, errors.As(err, &invalid), "expected ErrInvalidUserInput, got %T: %v", err, err)
	})

	t.Run("missing required match fields classify as ErrInvalidUserInput", func(t *testing.T) {
		tests := []struct {
			name  string
			match *models.BatchDeleteMatch
		}{
			{name: "no match", match: nil},
			{name: "empty match.class", match: &models.BatchDeleteMatch{Class: ""}},
			{name: "missing match.where", match: &models.BatchDeleteMatch{Class: "Foo"}},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				_, err := manager.DeleteObjects(ctx, nil, test.match, nil, nil, ptString(verbosity.OutputVerbose), nil, "")
				require.Error(t, err)
				var invalid ErrInvalidUserInput
				require.True(t, errors.As(err, &invalid), "expected ErrInvalidUserInput, got %T: %v", err, err)
			})
		}
	})

	t.Run("empty match.class is refused before authorization", func(t *testing.T) {
		tests := []struct {
			name      string
			principal *models.Principal
			nsEnabled bool
		}{
			{name: "namespaces off"},
			{name: "operator on a namespaced node", principal: &models.Principal{Username: "admin", IsGlobalOperator: true}, nsEnabled: true},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				_, b, _, _, authz := newNSManagers(t, nil, tt.nsEnabled)
				// Deny the every-collection resource, as RBAC does for a caller scoped to named collections.
				authz.Deny(authorization.ShardsData("", "")...)
				match := &models.BatchDeleteMatch{
					Class: "",
					Where: &models.WhereFilter{Path: []string{"name"}, Operator: "Equal", ValueText: ptString("v")},
				}

				_, err := b.DeleteObjects(ctx, tt.principal, match, nil, nil, nil, nil, "")
				var invalid ErrInvalidUserInput
				require.ErrorAs(t, err, &invalid)
				require.EqualError(t, err, "empty match.class clause")
			})
		}
	})
}

// Test_BatchDelete_NamespaceResolution proves DeleteObjects routes the
// caller's short class name through namespacing.Resolve before authz and
// schema lookup. The namespaced principal submits "Foo"; the manager must
// authorize and look up "customer1:Foo" and the qualified name must reach
// the vector repo on BatchDeleteParams.ClassName. The global-principal
// case is the regression guard that resolveNS is a no-op without a
// namespace.
func Test_BatchDelete_NamespaceResolution(t *testing.T) {
	makeManager := func(t *testing.T, classes []*models.Class) (*BatchManager, *fakeObjectFinder, *mocks.FakeAuthorizer) {
		t.Helper()
		sch := schema.Schema{Objects: &models.Schema{Classes: classes}}
		vectorRepo := &fakeObjectFinder{}
		cfg := &config.WeaviateConfig{
			Config: config.Config{
				AutoSchema: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(false),
				},
				Namespaces: config.Namespaces{
					Enabled: true,
				},
			},
		}
		schemaManager := &fakeSchemaManager{GetSchemaResponse: sch}
		logger, _ := test.NewNullLogger()
		authorizer := mocks.NewMockAuthorizer()
		manager := NewBatchManager(vectorRepo, getFakeModulesProvider(), schemaManager, cfg, logger, authorizer, nil,
			NewAutoSchemaManager(schemaManager, vectorRepo, cfg, logger, prometheus.NewPedanticRegistry()), wlnamespaces.NewPrefixing())
		return manager, vectorRepo, authorizer
	}

	fooClass := func(name string) *models.Class {
		return &models.Class{
			Class: name,
			Properties: []*models.Property{
				{
					Name:         "name",
					DataType:     schema.DataTypeText.PropString(),
					Tokenization: models.PropertyTokenizationWhitespace,
				},
			},
			VectorIndexConfig: hnsw.UserConfig{},
			Vectorizer:        config.VectorizerModuleNone,
		}
	}

	// DeleteObjects mutates match.Class in place via resolveNS, so each
	// subtest builds its own match.
	newMatch := func() *models.BatchDeleteMatch {
		return &models.BatchDeleteMatch{
			Class: "Foo",
			Where: &models.WhereFilter{
				Path:      []string{"name"},
				Operator:  "Equal",
				ValueText: ptString("v"),
			},
		}
	}

	t.Run("namespaced principal qualifies the class end to end", func(t *testing.T) {
		manager, vectorRepo, authorizer := makeManager(t, []*models.Class{fooClass("customer1:Foo")})
		vectorRepo.On("BatchDeleteObjects", mock.MatchedBy(func(p BatchDeleteParams) bool {
			return string(p.ClassName) == "customer1:Foo" && p.Filters != nil && string(p.Filters.Root.On.Class) == "customer1:Foo"
		})).Return(BatchDeleteResult{DeletionTime: time.Time{}}, nil)

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		_, err := manager.DeleteObjects(context.Background(), principal, newMatch(), nil, ptBool(false), ptString(verbosity.OutputMinimal), nil, "")
		require.NoError(t, err)

		// Authz was invoked against the qualified resource.
		require.NotEmpty(t, authorizer.Calls())
		require.Contains(t, authorizer.Calls()[0].Resources[0], "customer1:Foo")

		vectorRepo.AssertExpectations(t)
	})

	t.Run("namespaced principal cannot reach a foreign-namespace class", func(t *testing.T) {
		// Schema only has customer2:Foo. customer1's "Foo" resolves to
		// "customer1:Foo" which is not present, so GetCachedClass fails
		// and the delete is rejected before reaching the repo.
		manager, _, _ := makeManager(t, []*models.Class{fooClass("customer2:Foo")})

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		_, err := manager.DeleteObjects(context.Background(), principal, newMatch(), nil, ptBool(false), ptString(verbosity.OutputMinimal), nil, "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "customer1:Foo")
	})

	t.Run("global principal leaves the class unchanged", func(t *testing.T) {
		// Global principal (no namespace) must leave short class names
		// untouched: no qualification, no rewriting.
		manager, vectorRepo, authorizer := makeManager(t, []*models.Class{fooClass("Foo")})
		vectorRepo.On("BatchDeleteObjects", mock.MatchedBy(func(p BatchDeleteParams) bool {
			return string(p.ClassName) == "Foo" && string(p.Filters.Root.On.Class) == "Foo"
		})).Return(BatchDeleteResult{DeletionTime: time.Time{}}, nil)

		principal := &models.Principal{Username: "admin"}
		_, err := manager.DeleteObjects(context.Background(), principal, newMatch(), nil, ptBool(false), ptString(verbosity.OutputMinimal), nil, "")
		require.NoError(t, err)
		require.NotEmpty(t, authorizer.Calls())
		require.Contains(t, authorizer.Calls()[0].Resources[0], "Foo")
		require.NotContains(t, authorizer.Calls()[0].Resources[0], ":Foo")

		vectorRepo.AssertExpectations(t)
	})
}

// Test_BatchDelete_ValidationErrorsAreUserInput pins that a malformed where
// filter is classified as ErrInvalidUserInput so the REST handler returns a
// 422 — not a bare error, which the handler maps to a 500. Covers both filter
// stages: parse (foreign-namespace inner class) and schema validation (unknown
// property).
func Test_BatchDelete_ValidationErrorsAreUserInput(t *testing.T) {
	nameProp := &models.Property{
		Name:         "name",
		DataType:     schema.DataTypeText.PropString(),
		Tokenization: models.PropertyTokenizationWhitespace,
	}
	mkClass := func(name string) *models.Class {
		return &models.Class{
			Class:             name,
			Properties:        []*models.Property{nameProp},
			VectorIndexConfig: hnsw.UserConfig{},
			Vectorizer:        config.VectorizerModuleNone,
		}
	}
	makeManager := func(t *testing.T, nsEnabled bool, classes []*models.Class) *BatchManager {
		t.Helper()
		sch := schema.Schema{Objects: &models.Schema{Classes: classes}}
		cfg := &config.WeaviateConfig{Config: config.Config{
			AutoSchema: config.AutoSchema{Enabled: runtime.NewDynamicValue(false)},
			Namespaces: config.Namespaces{Enabled: nsEnabled},
		}}
		schemaManager := &fakeSchemaManager{GetSchemaResponse: sch}
		logger, _ := test.NewNullLogger()
		vectorRepo := &fakeObjectFinder{}
		return NewBatchManager(vectorRepo, getFakeModulesProvider(), schemaManager, cfg, logger, mocks.NewMockAuthorizer(), nil,
			NewAutoSchemaManager(schemaManager, vectorRepo, cfg, logger, prometheus.NewPedanticRegistry()), qualifierFor(nsEnabled))
	}

	t.Run("unknown property fails validation as user input", func(t *testing.T) {
		mgr := makeManager(t, false, []*models.Class{mkClass("Foo")})
		match := &models.BatchDeleteMatch{
			Class: "Foo",
			Where: &models.WhereFilter{Path: []string{"doesNotExist"}, Operator: "Equal", ValueText: ptString("v")},
		}
		_, err := mgr.DeleteObjects(context.Background(), &models.Principal{Username: "admin"},
			match, nil, ptBool(true), ptString(verbosity.OutputMinimal), nil, "")
		require.Error(t, err)
		assert.True(t, errors.As(err, &ErrInvalidUserInput{}),
			"unknown-property filter must be ErrInvalidUserInput, got %T: %v", err, err)
	})

	t.Run("foreign-namespace inner class in ref-path fails parse as user input", func(t *testing.T) {
		mgr := makeManager(t, true, []*models.Class{mkClass("customer1:Foo")})
		match := &models.BatchDeleteMatch{
			Class: "Foo",
			Where: &models.WhereFilter{Path: []string{"ref", "customer2:Other", "name"}, Operator: "Equal", ValueText: ptString("v")},
		}
		_, err := mgr.DeleteObjects(context.Background(), &models.Principal{Username: "u", Namespace: "customer1"},
			match, nil, ptBool(true), ptString(verbosity.OutputMinimal), nil, "")
		require.Error(t, err)
		assert.True(t, errors.As(err, &ErrInvalidUserInput{}),
			"foreign-NS inner class must be ErrInvalidUserInput, got %T: %v", err, err)
		assert.Contains(t, err.Error(), "is not a valid class name")
	})
}

// Test_BatchDelete_ValidationKeepsDenials pins that validateBatchDelete returns
// a denied class read or filter class read as a Forbidden, so REST answers 403.
// A failed class lookup is ErrInvalidUserInput.
func Test_BatchDelete_ValidationKeepsDenials(t *testing.T) {
	principal := &models.Principal{Username: "u"}
	denied := authzerrs.NewForbidden(principal, authorization.READ, "Foo")

	cases := []struct {
		name      string
		schemaErr error
		// denyAfter lets that many authorizer calls pass and denies the rest: the
		// DELETE check, then the namespace gate's class READ, then the filter's
		// class READ. Zero denies nothing.
		denyAfter     int
		wantForbidden bool
		wantMsg       string
	}{
		{
			name: "class read denied at the gate", denyAfter: 1, wantForbidden: true,
			wantMsg: "validate: " + denied.Error(),
		},
		{
			name: "class lookup failed", schemaErr: errors.New("schema unavailable"),
			wantMsg: "validate: failed to get class: Foo: schema unavailable",
		},
		{
			name: "filter class read denied", denyAfter: 2, wantForbidden: true,
			wantMsg: "validate: invalid where filter: ",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sch := schema.Schema{Objects: &models.Schema{Classes: []*models.Class{{
				Class: "Foo",
				Properties: []*models.Property{{
					Name:         "name",
					DataType:     schema.DataTypeText.PropString(),
					Tokenization: models.PropertyTokenizationWhitespace,
				}},
				VectorIndexConfig: hnsw.UserConfig{},
				Vectorizer:        config.VectorizerModuleNone,
			}}}}
			cfg := &config.WeaviateConfig{Config: config.Config{
				AutoSchema: config.AutoSchema{Enabled: runtime.NewDynamicValue(false)},
			}}
			schemaManager := &fakeSchemaManager{GetSchemaResponse: sch, GetschemaErr: tc.schemaErr}
			authorizer := mocks.NewMockAuthorizer()
			if tc.denyAfter > 0 {
				authorizer.SetErrAfter(tc.denyAfter, denied)
			}
			logger, _ := test.NewNullLogger()
			vectorRepo := &fakeObjectFinder{}
			manager := NewBatchManager(vectorRepo, getFakeModulesProvider(), schemaManager, cfg, logger, authorizer, nil,
				NewAutoSchemaManager(schemaManager, vectorRepo, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)

			match := &models.BatchDeleteMatch{
				Class: "Foo",
				Where: &models.WhereFilter{Path: []string{"name"}, Operator: "Equal", ValueText: ptString("v")},
			}
			_, err := manager.DeleteObjects(context.Background(), principal, match, nil, ptBool(true),
				ptString(verbosity.OutputMinimal), nil, "")
			require.ErrorContains(t, err, tc.wantMsg)
			require.Equal(t, tc.wantForbidden, errors.As(err, &authzerrs.Forbidden{}))
			require.Equal(t, !tc.wantForbidden, errors.As(err, &ErrInvalidUserInput{}))
		})
	}
}

func Test_BatchDelete_FilterAuthorization(t *testing.T) {
	mkClass := func(name string, props ...*models.Property) *models.Class {
		return &models.Class{
			Class:             name,
			Properties:        props,
			VectorIndexConfig: hnsw.UserConfig{},
			Vectorizer:        config.VectorizerModuleNone,
		}
	}
	mkClasses := func() []*models.Class {
		return []*models.Class{
			mkClass("Article",
				&models.Property{Name: "title", DataType: schema.DataTypeText.PropString()},
				&models.Property{Name: "author", DataType: []string{"Author"}}),
			mkClass("Author", &models.Property{Name: "employer", DataType: []string{"Company"}}),
			mkClass("Company", &models.Property{Name: "name", DataType: schema.DataTypeText.PropString()}),
		}
	}

	equal := func(path ...string) *models.WhereFilter {
		return &models.WhereFilter{Path: path, Operator: "Equal", ValueText: ptString("x")}
	}
	compound := func(op string, operands ...*models.WhereFilter) *models.WhereFilter {
		return &models.WhereFilter{Operator: op, Operands: operands}
	}
	data := func(class string) string { return authorization.Objects(class, "") }
	twoHops := equal("author", "Author", "employer", "Company", "name")
	authorID := equal("author", "Author", "_id")

	tests := []struct {
		name   string
		where  *models.WhereFilter
		tenant string
		// multiTenant names the classes with multi-tenancy
		multiTenant []string
		deny        string
		// expectData lists the only resource of each READ check
		expectData      []string
		expectForbidden bool
	}{
		{name: "property", where: equal("title"), expectData: []string{data("Article")}},
		{name: "two hops", where: twoHops, expectData: []string{data("Article"), data("Author"), data("Company")}},
		{name: "_id", where: equal("_id"), expectData: []string{data("Article")}},
		{name: "timestamp", where: equal("_creationTimeUnix"), expectData: []string{data("Article")}},
		{name: "timestamp behind a hop", where: equal("author", "Author", "_lastUpdateTimeUnix"), expectData: []string{data("Article"), data("Author")}},
		{
			name:       "classes repeated across operands",
			where:      compound("And", twoHops, compound("Not", twoHops), equal("title"), equal("_id")),
			expectData: []string{data("Article"), data("Author"), data("Company")},
		},
		{
			name: "tenant", where: equal("_id"), tenant: "tenant1", multiTenant: []string{"Article"},
			// a collection-wide check would be denied
			deny:       data("Article"),
			expectData: []string{authorization.Objects("Article", "tenant1")},
		},
		{
			name: "tenant on two hops", where: twoHops, tenant: "tenant1",
			multiTenant: []string{"Article", "Author", "Company"},
			expectData: []string{
				authorization.Objects("Article", "tenant1"),
				authorization.Objects("Author", "tenant1"),
				authorization.Objects("Company", "tenant1"),
			},
		},
		{
			name: "class without multi-tenancy behind a tenant", where: authorID, tenant: "tenant1", multiTenant: []string{"Article"},
			expectData: []string{authorization.Objects("Article", "tenant1"), authorization.Objects("Author", "tenant1"), data("Author")},
		},
		{
			name: "class without multi-tenancy behind a tenant, data on the tenant only", where: authorID, tenant: "tenant1", multiTenant: []string{"Article"},
			deny:            data("Author"),
			expectData:      []string{authorization.Objects("Article", "tenant1"), authorization.Objects("Author", "tenant1"), data("Author")},
			expectForbidden: true,
		},
		{
			name: "tenant on a source without multi-tenancy, data on the tenant only", where: equal("_id"), tenant: "tenant1",
			deny:            data("Article"),
			expectData:      []string{authorization.Objects("Article", "tenant1"), data("Article")},
			expectForbidden: true,
		},
		{
			name: "_id without data on the tenant", where: equal("_id"), tenant: "tenant1", multiTenant: []string{"Article"},
			deny:            authorization.Objects("Article", "tenant1"),
			expectData:      []string{authorization.Objects("Article", "tenant1")},
			expectForbidden: true,
		},
		{name: "_id without data on the source", where: equal("_id"), deny: data("Article"), expectData: []string{data("Article")}, expectForbidden: true},
		{name: "timestamp without data on the source", where: equal("_creationTimeUnix"), deny: data("Article"), expectData: []string{data("Article")}, expectForbidden: true},
		{name: "reference without data on the source", where: twoHops, deny: data("Article"), expectData: []string{data("Article")}, expectForbidden: true},
		{name: "reference without data on the middle", where: twoHops, deny: data("Author"), expectData: []string{data("Article"), data("Author")}, expectForbidden: true},
		{name: "reference without data on the leaf", where: twoHops, deny: data("Company"), expectData: []string{data("Article"), data("Author"), data("Company")}, expectForbidden: true},
		{
			name:  "denied in an operand",
			where: compound("Or", equal("title"), twoHops), deny: data("Author"),
			expectData: []string{data("Article"), data("Author")}, expectForbidden: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.WeaviateConfig{Config: config.Config{
				AutoSchema: config.AutoSchema{Enabled: runtime.NewDynamicValue(false)},
			}}
			classes := mkClasses()
			for _, class := range classes {
				class.MultiTenancyConfig = &models.MultiTenancyConfig{Enabled: slices.Contains(tt.multiTenant, class.Class)}
			}
			schemaManager := &fakeSchemaManager{
				GetSchemaResponse: schema.Schema{Objects: &models.Schema{Classes: classes}},
			}
			logger, _ := test.NewNullLogger()
			vectorRepo := &fakeObjectFinder{}
			vectorRepo.On("BatchDeleteObjects", mock.Anything).Return(BatchDeleteResult{}, nil).Maybe()
			authorizer := mocks.NewMockAuthorizer()
			if tt.deny != "" {
				authorizer.Deny(tt.deny)
			}
			manager := NewBatchManager(vectorRepo, getFakeModulesProvider(), schemaManager, cfg, logger, authorizer, nil,
				NewAutoSchemaManager(schemaManager, vectorRepo, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)

			// deleteObjects starts past the DELETE check, whose data resource
			// Deny would refuse as well
			_, err := manager.deleteObjects(context.Background(), &models.Principal{Username: "u"},
				&models.BatchDeleteMatch{Class: "Article", Where: tt.where}, nil, ptBool(true), ptString(verbosity.OutputMinimal), nil, tt.tenant)

			if tt.expectForbidden {
				var forbidden authzerrs.Forbidden
				require.ErrorAs(t, err, &forbidden)
				vectorRepo.AssertNotCalled(t, "BatchDeleteObjects", mock.Anything)
			} else {
				require.NoError(t, err)
			}

			var checked []string
			for _, call := range authorizer.Calls() {
				require.Equal(t, authorization.READ, call.Verb)
				require.Len(t, call.Resources, 1)
				checked = append(checked, call.Resources[0])
			}
			// the namespace gate reads the source collection's metadata first
			expect := append(authorization.CollectionsMetadata("Article"), tt.expectData...)
			assert.Equal(t, expect, checked)
		})
	}
}

// notAppliedSchemaManager finds no class locally until WaitForUpdate is called.
type notAppliedSchemaManager struct {
	fakeSchemaManager
	readOnlyClassCalls []string
}

func (s *notAppliedSchemaManager) ReadOnlyClass(name string) *models.Class {
	s.readOnlyClassCalls = append(s.readOnlyClassCalls, name)
	if s.MaxWaitedSchemaVersion < s.ClassVersion {
		return nil
	}
	return s.fakeSchemaManager.ReadOnlyClass(name)
}

func Test_BatchDelete_FilterClassLookup(t *testing.T) {
	authorTo := func(class string) *models.WhereFilter {
		return &models.WhereFilter{Path: []string{"author", class, "_id"}, Operator: "Equal", ValueText: ptString("x")}
	}
	tests := []struct {
		name    string
		where   *models.WhereFilter
		wantErr string
		// wantMissing counts the lookups of the class absent from the schema
		wantMissing int
	}{
		{
			name:  "local schema lags the leader",
			where: &models.WhereFilter{Path: []string{"_id"}, Operator: "Equal", ValueText: ptString("x")},
		},
		{
			name:        "missing class repeated across operands",
			where:       &models.WhereFilter{Operator: "Or", Operands: []*models.WhereFilter{authorTo("Missing"), authorTo("Missing")}},
			wantErr:     "could not find class Missing in schema",
			wantMissing: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schemaManager := &notAppliedSchemaManager{fakeSchemaManager: fakeSchemaManager{
				GetSchemaResponse: schema.Schema{Objects: &models.Schema{Classes: []*models.Class{{
					Class: "Article", Vectorizer: config.VectorizerModuleNone, VectorIndexConfig: hnsw.UserConfig{},
				}}}},
				ClassVersion: 9,
			}}
			vectorRepo := &fakeObjectFinder{}
			vectorRepo.On("BatchDeleteObjects", mock.Anything).Return(BatchDeleteResult{}, nil).Maybe()
			cfg := &config.WeaviateConfig{}
			logger, _ := test.NewNullLogger()
			manager := NewBatchManager(vectorRepo, getFakeModulesProvider(), schemaManager, cfg, logger,
				mocks.NewMockAuthorizer(), nil,
				NewAutoSchemaManager(schemaManager, vectorRepo, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)

			_, err := manager.DeleteObjects(context.Background(), &models.Principal{},
				&models.BatchDeleteMatch{Class: "Article", Where: tt.where}, nil, ptBool(true), ptString(verbosity.OutputMinimal), nil, "")

			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
			missing := 0
			for _, name := range schemaManager.readOnlyClassCalls {
				if name == "Missing" {
					missing++
				}
			}
			assert.Equal(t, tt.wantMissing, missing)
		})
	}
}

// The gRPC entry point is called with pre-validated params, so it resolves the
// collection's schema version itself instead of through validateBatchDelete.
func Test_BatchDelete_FromGRPC_Uses_SchemaVersion(t *testing.T) {
	const classVersion uint64 = 9

	tests := []struct {
		name      string
		lookupErr error
		wantErr   string
	}{
		{
			name: "deleted",
		},
		{
			name:      "collection lookup fails",
			lookupErr: errors.New("leader unreachable"),
			wantErr:   "could not get class Foo",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sch := schema.Schema{Objects: &models.Schema{Classes: []*models.Class{{
				Class: "Foo", Vectorizer: config.VectorizerModuleNone, VectorIndexConfig: hnsw.UserConfig{},
			}}}}
			vectorRepo := &fakeObjectFinder{}
			vectorRepo.On("BatchDeleteObjects", mock.Anything).Return(BatchDeleteResult{}, nil).Once()
			schemaManager := &fakeSchemaManager{
				GetSchemaResponse: sch,
				ClassVersion:      classVersion,
				GetschemaErr:      tt.lookupErr,
			}
			cfg := &config.WeaviateConfig{}
			logger, _ := test.NewNullLogger()
			manager := NewBatchManager(vectorRepo, getFakeModulesProvider(), schemaManager, cfg, logger,
				mocks.NewMockAuthorizer(), nil,
				NewAutoSchemaManager(schemaManager, vectorRepo, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)

			_, err := manager.DeleteObjectsFromGRPCAfterAuth(context.Background(), &models.Principal{},
				BatchDeleteParams{ClassName: "Foo"}, nil, "")

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				vectorRepo.AssertNotCalled(t, "BatchDeleteObjects", mock.Anything)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, classVersion, vectorRepo.CapturedSchemaVersion,
				"the delete must be made with the collection's schema version")
		})
	}
}

func ptBool(b bool) *bool {
	return &b
}

func ptString(s string) *string {
	return &s
}
