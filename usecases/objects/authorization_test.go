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
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// A component-test like test suite that makes sure that every available UC is
// potentially protected with the Authorization plugin

var errAuthzFake = errors.New("just a test fake")

func Test_Kinds_Authorization(t *testing.T) {
	type testCase struct {
		name              string
		methodName        string
		additionalArgs    []interface{}
		expectedVerb      string
		expectedResources []string
		// authorizedBySchemaManager marks a method that authorizes through
		// schema.Handler.GetClass instead of calling the authorizer itself.
		authorizedBySchemaManager bool
		// precedingCalls are the checks the authorizer allows before it denies
		// the one this row pins.
		precedingCalls []mocks.AuthZReq
		// expectedMethod is the authorizer method the denied check must arrive
		// through, and expectedClass the class the namespace gate receives.
		expectedMethod mocks.AuthZMethod
		expectedClass  string
		prepare        func(*fakeSchemaManager, *fakeObjectFinder)
	}

	queryTenant := "tenant"
	principal := &models.Principal{}
	targetID := strfmt.UUID("11111111-1111-1111-1111-111111111111")
	targetURI := strfmt.URI("weaviate://localhost/Target/" + string(targetID))
	referenceClass := &models.Class{Class: "Class", Properties: []*models.Property{{
		Name: "someProp", DataType: []string{"Target"},
	}}}
	prepareReference := func(schemaManager *fakeSchemaManager, vectorRepo *fakeObjectFinder) {
		schemaManager.GetSchemaResponse.Objects = &models.Schema{Classes: []*models.Class{referenceClass}}
		vectorRepo.On("Exists", "Target", targetID).Return(false, nil).Maybe()
	}

	tests := []testCase{
		// single kind
		{
			methodName: "AddObject",
			additionalArgs: []interface{}{
				&models.Object{Class: "class", ID: "foo", Tenant: "tenant"},
				(*additional.ReplicationProperties)(nil),
			},
			expectedVerb:      authorization.CREATE,
			expectedResources: authorization.ShardsData("class", "tenant"),
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{
			methodName: "ValidateObject",
			additionalArgs: []interface{}{
				&models.Object{Class: "class", ID: "foo", Tenant: "tenant"},
				(*additional.ReplicationProperties)(nil),
			},
			expectedVerb:      authorization.READ,
			expectedResources: []string{authorization.Objects("class", "tenant")},
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{
			methodName: "GetObject",
			additionalArgs: []interface{}{
				"class", strfmt.UUID("foo"),
				additional.Properties{},
				(*additional.ReplicationProperties)(nil), "tenant",
			},
			expectedVerb:      authorization.READ,
			expectedResources: []string{authorization.Objects("class", "tenant")},
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{
			methodName: "DeleteObject",
			additionalArgs: []interface{}{
				"class", strfmt.UUID("foo"),
				(*additional.ReplicationProperties)(nil), "tenant",
			},
			expectedVerb:      authorization.DELETE,
			expectedResources: []string{authorization.Objects("class", "tenant")},
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{
			// the path class and id differ from the body, so the row pins which
			// source update.go builds the authz resource from
			methodName: "UpdateObject",
			additionalArgs: []interface{}{
				"pathClass", strfmt.UUID("11111111-1111-1111-1111-111111111111"),
				&models.Object{Class: "class", ID: "foo", Tenant: "tenant"},
				(*additional.ReplicationProperties)(nil),
			},
			expectedVerb:      authorization.UPDATE,
			expectedResources: []string{authorization.Objects("class", "tenant")},
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{
			methodName: "MergeObject",
			additionalArgs: []interface{}{
				&models.Object{Class: "class", ID: "foo", Tenant: "tenant"},
				(*additional.ReplicationProperties)(nil),
			},
			expectedVerb:      authorization.UPDATE,
			expectedResources: []string{authorization.Objects("class", "tenant")},
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{
			methodName:        "HeadObject",
			additionalArgs:    []interface{}{"class", strfmt.UUID("foo"), (*additional.ReplicationProperties)(nil), "tenant"},
			expectedVerb:      authorization.READ,
			expectedResources: []string{authorization.Objects("class", "tenant")},
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{ // the deprecated route carries no class, which widens the resource to every collection
			methodName:        "HeadObject",
			additionalArgs:    []interface{}{"", strfmt.UUID("foo"), (*additional.ReplicationProperties)(nil), ""},
			expectedVerb:      authorization.READ,
			expectedResources: []string{authorization.Objects("", "")},
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
		},

		// class lookups
		{
			methodName:        "GetObjectsClass",
			additionalArgs:    []interface{}{strfmt.UUID("foo")},
			expectedVerb:      authorization.READ,
			expectedResources: []string{authorization.Objects("", "")},
			expectedMethod:    mocks.MethodAuthorize,
		},
		{
			methodName:                "GetObjectClassFromName",
			additionalArgs:            []interface{}{"class"},
			authorizedBySchemaManager: true,
		},

		// query objects
		{
			// Query authorizes the whole collection, so the tenant never reaches the resource
			methodName:        "Query",
			additionalArgs:    []interface{}{&QueryParams{Class: "class", Tenant: &queryTenant}},
			expectedVerb:      authorization.READ,
			expectedResources: authorization.CollectionsData("class"),
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{ // list objects is deprecated by query
			methodName: "GetObjects",
			additionalArgs: []interface{}{
				(*int64)(nil), (*int64)(nil), (*string)(nil), (*string)(nil), (*string)(nil),
				additional.Properties{},
				"tenant",
			},
			expectedVerb:      authorization.READ,
			expectedResources: []string{authorization.Objects("", "tenant")},
			expectedMethod:    mocks.MethodAuthorize,
		},

		// reference on objects
		{
			name:       "source update",
			methodName: "AddObjectReference",
			additionalArgs: []interface{}{
				&AddReferenceInput{Class: "class", ID: strfmt.UUID("foo"), Property: "someProp"},
				(*additional.ReplicationProperties)(nil), "tenant",
			},
			expectedVerb:      authorization.UPDATE,
			expectedResources: authorization.ShardsData("class", "tenant"),
			expectedMethod:    mocks.MethodAuthorize,
		},
		{ // getAuthorizedFromClass gates the class read, after the write check
			name:       "class read after source update",
			methodName: "AddObjectReference",
			additionalArgs: []interface{}{
				&AddReferenceInput{Class: "class", ID: strfmt.UUID("foo"), Property: "someProp"},
				(*additional.ReplicationProperties)(nil), "tenant",
			},
			precedingCalls: []mocks.AuthZReq{{
				Principal: principal, Verb: authorization.UPDATE,
				Resources: authorization.ShardsData("class", "tenant"), Method: mocks.MethodAuthorize,
			}},
			expectedVerb:      authorization.READ,
			expectedResources: authorization.CollectionsMetadata("class"),
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{
			name:       "target read after source update",
			methodName: "AddObjectReference",
			additionalArgs: []interface{}{
				&AddReferenceInput{
					Class: "class", ID: strfmt.UUID("foo"), Property: "someProp",
					Ref: models.SingleRef{Beacon: targetURI},
				},
				(*additional.ReplicationProperties)(nil), "tenant",
			},
			precedingCalls: []mocks.AuthZReq{{
				Principal: principal, Verb: authorization.UPDATE,
				Resources: authorization.ShardsData("class", "tenant"), Method: mocks.MethodAuthorize,
			}, {
				Principal: principal, Verb: authorization.READ,
				Resources: authorization.CollectionsMetadata("class"),
				Method:    mocks.MethodAuthorizeAndRequireActiveNamespace, Class: "Class",
			}},
			expectedVerb:      authorization.READ,
			expectedResources: authorization.ShardsData("Target", "tenant"),
			expectedMethod:    mocks.MethodAuthorize,
			prepare:           prepareReference,
		},
		{
			name:       "source read",
			methodName: "DeleteObjectReference",
			additionalArgs: []interface{}{
				&DeleteReferenceInput{Class: "class", ID: strfmt.UUID("foo"), Property: "someProp"},
				(*additional.ReplicationProperties)(nil), "tenant",
			},
			expectedVerb:      authorization.READ,
			expectedResources: authorization.ShardsData("class", "tenant"),
			expectedMethod:    mocks.MethodAuthorize,
		},
		{
			name:       "source update after read",
			methodName: "DeleteObjectReference",
			additionalArgs: []interface{}{
				&DeleteReferenceInput{Class: "class", ID: strfmt.UUID("foo"), Property: "someProp"},
				(*additional.ReplicationProperties)(nil), "tenant",
			},
			precedingCalls: []mocks.AuthZReq{{
				Principal: principal, Verb: authorization.READ,
				Resources: authorization.ShardsData("class", "tenant"), Method: mocks.MethodAuthorize,
			}},
			expectedVerb:      authorization.UPDATE,
			expectedResources: authorization.ShardsData("class", "tenant"),
			expectedMethod:    mocks.MethodAuthorize,
		},
		{
			name:       "source update",
			methodName: "UpdateObjectReferences",
			additionalArgs: []interface{}{
				&PutReferenceInput{Class: "class", ID: strfmt.UUID("foo"), Property: "someProp"},
				(*additional.ReplicationProperties)(nil), "tenant",
			},
			expectedVerb:      authorization.UPDATE,
			expectedResources: authorization.ShardsData("class", "tenant"),
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{
			name:       "target read after source update",
			methodName: "UpdateObjectReferences",
			additionalArgs: []interface{}{
				&PutReferenceInput{
					Class: "class", ID: strfmt.UUID("foo"), Property: "someProp",
					Refs: models.MultipleRef{{Beacon: targetURI}},
				},
				(*additional.ReplicationProperties)(nil), "tenant",
			},
			precedingCalls: []mocks.AuthZReq{{
				Principal: principal, Verb: authorization.UPDATE,
				Resources: authorization.ShardsData("class", "tenant"),
				Method:    mocks.MethodAuthorizeAndRequireActiveNamespace, Class: "Class",
			}, {
				Principal: principal, Verb: authorization.READ,
				Resources: authorization.CollectionsMetadata("class"),
				Method:    mocks.MethodAuthorizeAndRequireActiveNamespace, Class: "Class",
			}},
			expectedVerb:      authorization.READ,
			expectedResources: authorization.ShardsData("Target", "tenant"),
			expectedMethod:    mocks.MethodAuthorize,
			prepare: func(schemaManager *fakeSchemaManager, vectorRepo *fakeObjectFinder) {
				prepareReference(schemaManager, vectorRepo)
				vectorRepo.On("Object", "Class", strfmt.UUID("foo"), mock.Anything, mock.Anything, "tenant").
					Return(&search.Result{ClassName: "Class"}, nil).Once()
			},
		},
	}

	t.Run("verify that a test for every public method exists", func(t *testing.T) {
		testedMethods := make([]string, len(tests))
		for i, test := range tests {
			testedMethods[i] = test.methodName
		}

		for _, method := range allExportedMethods(&Manager{}, "") {
			assert.Contains(t, testedMethods, method)
		}
	})

	t.Run("verify the tested methods require correct permissions from the authorizer", func(t *testing.T) {
		logger, _ := test.NewNullLogger()
		for _, test := range tests {
			testName := test.methodName
			if test.name != "" {
				testName += "/" + test.name
			}
			t.Run(testName, func(t *testing.T) {
				schemaManager := &fakeSchemaManager{}
				if test.authorizedBySchemaManager {
					schemaManager.GetschemaErr = errAuthzFake
				}
				cfg := &config.WeaviateConfig{}
				authorizer := mocks.NewMockAuthorizer()
				authorizer.SetErrAfter(len(test.precedingCalls), errAuthzFake)
				vectorRepo := &fakeObjectFinder{}
				if test.prepare != nil {
					test.prepare(schemaManager, vectorRepo)
				}
				manager := NewManager(schemaManager,
					cfg, logger, authorizer,
					vectorRepo, getFakeModulesProvider(), &fakeMetrics{}, nil,
					NewAutoSchemaManager(schemaManager, vectorRepo, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)

				args := append([]interface{}{context.Background(), principal}, test.additionalArgs...)
				out, err := callFuncByName(manager, test.methodName, args...)
				require.NoError(t, err)

				if test.authorizedBySchemaManager {
					require.Empty(t, authorizer.Calls(), "authorizer must not be called directly")
					require.Equal(t, []string{"Class"}, schemaManager.GetClassCalls,
						"the schema manager must run the check")
				} else {
					require.Equal(t, expectedAuthZReqs(test.precedingCalls, mocks.AuthZReq{
						Principal: principal, Verb: test.expectedVerb, Resources: test.expectedResources,
						Method: test.expectedMethod, Class: test.expectedClass,
					}), authorizer.Calls(), "correct parameters must have been used on authorizer")
				}

				returned := out[len(out)-1]
				require.False(t, returned.IsNil(), "execution must abort with an error")
				require.ErrorIs(t, returned.Interface().(error), errAuthzFake,
					"execution must abort with the denial")
			})
		}
	})
}

// expectedAuthZReqs returns the full call sequence a denied row must produce,
// with the checks that pass first and the denied one last.
func expectedAuthZReqs(preceding []mocks.AuthZReq, denied mocks.AuthZReq) []mocks.AuthZReq {
	reqs := make([]mocks.AuthZReq, 0, len(preceding)+1)
	reqs = append(reqs, preceding...)
	return append(reqs, denied)
}

func Test_BatchKinds_Authorization(t *testing.T) {
	type testCase struct {
		name              string
		methodName        string
		additionalArgs    []interface{}
		expectedVerb      string
		expectedResources []string
		deniedError       error
		wantForbidden     bool
		// precedingCalls are the checks the authorizer allows before it denies
		// the one this row pins.
		precedingCalls []mocks.AuthZReq
		// expectedMethod is the authorizer method the denied check must arrive
		// through, and expectedClass the class the namespace gate receives.
		expectedMethod mocks.AuthZMethod
		expectedClass  string
		prepare        func(*fakeSchemaManager, *fakeObjectFinder)
	}

	uri := strfmt.URI("weaviate://localhost/Class/" + uuid.New().String())
	principal := &models.Principal{}

	tests := []testCase{
		{
			name:       "source update",
			methodName: "AddObjects",
			additionalArgs: []interface{}{
				[]*models.Object{{Class: "class", Tenant: "tenant"}},
				[]*string{},
				&additional.ReplicationProperties{},
			},
			expectedVerb:      authorization.UPDATE,
			expectedResources: authorization.ShardsData("class", "tenant"),
			expectedMethod:    mocks.MethodAuthorize,
		},
		{
			name:       "source create after update",
			methodName: "AddObjects",
			additionalArgs: []interface{}{
				[]*models.Object{{Class: "class", Tenant: "tenant"}},
				[]*string{},
				&additional.ReplicationProperties{},
			},
			precedingCalls: []mocks.AuthZReq{{
				Principal: principal, Verb: authorization.UPDATE,
				Resources: authorization.ShardsData("class", "tenant"), Method: mocks.MethodAuthorize,
			}},
			expectedVerb:      authorization.CREATE,
			expectedResources: authorization.ShardsData("class", "tenant"),
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{
			name:       "source update",
			methodName: "AddReferences",
			additionalArgs: []interface{}{
				[]*models.BatchReference{{From: uri + "/ref", To: uri, Tenant: "tenant"}},
				&additional.ReplicationProperties{},
			},
			expectedVerb:      authorization.UPDATE,
			expectedResources: authorization.ShardsData("Class", "tenant"),
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
		},
		{
			name:       "target read after source update",
			methodName: "AddReferences",
			additionalArgs: []interface{}{
				[]*models.BatchReference{{From: uri + "/ref", To: uri, Tenant: "tenant"}},
				&additional.ReplicationProperties{},
			},
			precedingCalls: []mocks.AuthZReq{{
				Principal: principal, Verb: authorization.UPDATE,
				Resources: authorization.ShardsData("Class", "tenant"),
				Method:    mocks.MethodAuthorizeAndRequireActiveNamespace, Class: "Class",
			}},
			expectedVerb:      authorization.READ,
			expectedResources: authorization.ShardsData("Class", ""),
			expectedMethod:    mocks.MethodAuthorize,
			prepare: func(schemaManager *fakeSchemaManager, vectorRepo *fakeObjectFinder) {
				schemaManager.GetSchemaResponse.Objects = &models.Schema{Classes: []*models.Class{{
					Class: "Class", Properties: []*models.Property{{Name: "ref", DataType: []string{"Class"}}},
				}}}
				vectorRepo.On("AddBatchReferences", mock.Anything).Return(nil).Maybe()
			},
		},
		{
			name:       "source delete",
			methodName: "DeleteObjects",
			additionalArgs: []interface{}{
				&models.BatchDeleteMatch{Class: "class"},
				(*int64)(nil),
				(*bool)(nil),
				(*string)(nil),
				&additional.ReplicationProperties{},
				"tenant",
			},
			expectedVerb:      authorization.DELETE,
			expectedResources: authorization.ShardsData("class", "tenant"),
			expectedMethod:    mocks.MethodAuthorize,
		},
		{ // the gate runs on the class lookup's READ, so DELETE is checked once
			name:       "class read after source delete",
			methodName: "DeleteObjects",
			additionalArgs: []interface{}{
				&models.BatchDeleteMatch{Class: "class", Where: &models.WhereFilter{
					Path: []string{"name"}, Operator: "Equal", ValueText: ptString("x"),
				}},
				(*int64)(nil),
				(*bool)(nil),
				(*string)(nil),
				&additional.ReplicationProperties{},
				"tenant",
			},
			precedingCalls: []mocks.AuthZReq{
				{
					Principal: principal, Verb: authorization.DELETE,
					Resources: authorization.ShardsData("class", "tenant"), Method: mocks.MethodAuthorize,
				},
			},
			// resolveNS hands the gate the schema's own spelling, not the match's.
			expectedVerb:      authorization.READ,
			expectedResources: authorization.CollectionsMetadata("Class"),
			expectedMethod:    mocks.MethodAuthorizeAndRequireActiveNamespace,
			expectedClass:     "Class",
			deniedError:       authzerrors.NewForbidden(principal, authorization.READ, "schema/collections/Class/shards/#"),
			wantForbidden:     true,
		},
		{
			name:       "filter read after class read",
			methodName: "DeleteObjects",
			additionalArgs: []interface{}{
				&models.BatchDeleteMatch{Class: "class", Where: &models.WhereFilter{
					Path: []string{"name"}, Operator: "Equal", ValueText: ptString("x"),
				}},
				(*int64)(nil),
				(*bool)(nil),
				(*string)(nil),
				&additional.ReplicationProperties{},
				"tenant",
			},
			precedingCalls: []mocks.AuthZReq{
				{
					Principal: principal, Verb: authorization.DELETE,
					Resources: authorization.ShardsData("class", "tenant"), Method: mocks.MethodAuthorize,
				},
				{
					Principal: principal, Verb: authorization.READ,
					Resources: authorization.CollectionsMetadata("Class"),
					Method:    mocks.MethodAuthorizeAndRequireActiveNamespace, Class: "Class",
				},
			},
			expectedVerb:      authorization.READ,
			expectedResources: authorization.ShardsData("Class", "tenant"),
			expectedMethod:    mocks.MethodAuthorize,
			deniedError:       authzerrors.NewForbidden(principal, authorization.READ, "data/collections/Class/shards/tenant/objects/*"),
			wantForbidden:     true,
		},
	}

	t.Run("verify that a test for every public method exists", func(t *testing.T) {
		testedMethods := make([]string, len(tests))
		for i, test := range tests {
			testedMethods[i] = test.methodName
		}

		// exception is public method for GRPC which has its own authorization check
		for _, method := range allExportedMethods(&BatchManager{}, "DeleteObjectsFromGRPCAfterAuth", "AddObjectsGRPCAfterAuth") {
			assert.Contains(t, testedMethods, method)
		}
	})

	t.Run("verify the tested methods require correct permissions from the authorizer", func(t *testing.T) {
		logger, _ := test.NewNullLogger()
		for _, test := range tests {
			testName := test.methodName
			if test.name != "" {
				testName += "/" + test.name
			}
			t.Run(testName, func(t *testing.T) {
				// DeleteObjects reaches its gate only with a class and a where clause
				// whose property resolves.
				schemaManager := &fakeSchemaManager{GetSchemaResponse: schema.Schema{Objects: &models.Schema{
					Classes: []*models.Class{{
						Class:      "Class",
						Properties: []*models.Property{{Name: "name", DataType: schema.DataTypeText.PropString()}},
					}},
				}}}
				cfg := &config.WeaviateConfig{}
				authorizer := mocks.NewMockAuthorizer()
				deniedError := test.deniedError
				if deniedError == nil {
					deniedError = errAuthzFake
				}
				authorizer.SetErrAfter(len(test.precedingCalls), deniedError)
				vectorRepo := &fakeObjectFinder{}
				if test.prepare != nil {
					test.prepare(schemaManager, vectorRepo)
				}
				modulesProvider := getFakeModulesProvider()
				manager := NewBatchManager(vectorRepo, modulesProvider, schemaManager, cfg, logger, authorizer, nil,
					NewAutoSchemaManager(schemaManager, vectorRepo, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)

				args := append([]interface{}{context.Background(), principal}, test.additionalArgs...)
				out, err := callFuncByName(manager, test.methodName, args...)
				require.NoError(t, err)

				require.Equal(t, expectedAuthZReqs(test.precedingCalls, mocks.AuthZReq{
					Principal: principal, Verb: test.expectedVerb, Resources: test.expectedResources,
					Method: test.expectedMethod, Class: test.expectedClass,
				}), authorizer.Calls(), "correct parameters must have been used on authorizer")

				returned := out[len(out)-1]
				require.False(t, returned.IsNil(), "execution must abort with an error")
				returnedError := returned.Interface().(error)
				if test.wantForbidden {
					var forbidden authzerrors.Forbidden
					require.ErrorAs(t, returnedError, &forbidden,
						"execution must abort with the denial")
				} else {
					require.ErrorIs(t, returnedError, deniedError,
						"execution must abort with the denial")
				}
			})
		}
	})
}

// inspired by https://stackoverflow.com/a/33008200
func callFuncByName(manager interface{}, funcName string, params ...interface{}) (out []reflect.Value, err error) {
	managerValue := reflect.ValueOf(manager)
	m := managerValue.MethodByName(funcName)
	if !m.IsValid() {
		return make([]reflect.Value, 0), fmt.Errorf("Method not found \"%s\"", funcName)
	}
	in := make([]reflect.Value, len(params))
	for i, param := range params {
		in[i] = reflect.ValueOf(param)
	}
	out = m.Call(in)
	return out, err
}

func allExportedMethods(subject interface{}, exceptions ...string) []string {
	var methods []string
	subjectType := reflect.TypeOf(subject)
methodLoop:
	for i := 0; i < subjectType.NumMethod(); i++ {
		name := subjectType.Method(i).Name
		for j := range exceptions {
			if name == exceptions[j] {
				continue methodLoop
			}
		}
		if name[0] >= 'A' && name[0] <= 'Z' {
			methods = append(methods, name)
		}
	}

	return methods
}

func Test_Kinds_CaseVariantCollection(t *testing.T) {
	ctx := context.Background()
	ref := &models.SingleRef{Beacon: strfmt.URI(crossref.NewLocalhost(caseVariantTarget, caseVariantRefID).String())}
	wantCode := func(code int) func(*testing.T, error) {
		return func(t *testing.T, err error) {
			var objErr *Error
			require.ErrorAs(t, err, &objErr)
			assert.Equal(t, code, objErr.Code, objErr.Error())
		}
	}

	tests := []struct {
		method string
		call   func(m *Manager) error
		// wantMissing asserts what the method returns for a collection that does not exist.
		wantMissing func(t *testing.T, err error)
	}{
		{
			method: "GetObject",
			call: func(m *Manager) error {
				_, err := m.GetObject(ctx, nil, caseVariant, caseVariantID, additional.Properties{}, nil, "")
				return err
			},
			wantMissing: func(t *testing.T, err error) { require.ErrorAs(t, err, &ErrNotFound{}) },
		},
		{
			method: "HeadObject",
			call: func(m *Manager) error {
				ok, err := m.HeadObject(ctx, nil, caseVariant, caseVariantID, nil, "")
				if err != nil {
					return err
				}
				if !ok {
					return errObjectAbsent
				}
				return nil
			},
			wantMissing: func(t *testing.T, err error) { require.ErrorIs(t, err, errObjectAbsent) },
		},
		{
			method: "Query",
			call: func(m *Manager) error {
				_, err := m.Query(ctx, nil, &QueryParams{Class: caseVariant})
				return errOf(err)
			},
			wantMissing: wantCode(StatusNotFound),
		},
		{
			method: "DeleteObject",
			call: func(m *Manager) error {
				return m.DeleteObject(ctx, nil, caseVariant, caseVariantID, nil, "")
			},
			wantMissing: func(t *testing.T, err error) { require.ErrorAs(t, err, &ErrInternal{}) },
		},
		{
			method: "UpdateObjectReferences",
			call: func(m *Manager) error {
				input := &PutReferenceInput{Class: caseVariant, ID: caseVariantID, Property: "friend", Refs: models.MultipleRef{ref}}
				return errOf(m.UpdateObjectReferences(ctx, nil, input, nil, ""))
			},
			wantMissing: wantCode(StatusNotFound),
		},
	}
	for _, tt := range tests {
		t.Run(tt.method, func(t *testing.T) {
			m, _ := newCaseVariantManager(t)
			tt.wantMissing(t, tt.call(m))
		})
	}
}

// A write naming a case variant must not reveal whether its id is stored under another spelling.
func Test_Kinds_CaseVariantWriteProbe(t *testing.T) {
	ctx := context.Background()
	newObject := func() *models.Object {
		return &models.Object{Class: caseVariant, ID: caseVariantID, Properties: map[string]interface{}{}}
	}
	tests := []struct {
		method string
		call   func(m *Manager) error
		// wantMissing asserts what the method returns for a collection that does not exist.
		wantMissing func(t *testing.T, err error)
	}{
		{"AddObject", func(m *Manager) error {
			_, err := m.AddObject(ctx, nil, newObject(), nil)
			return err
		}, func(t *testing.T, err error) { require.ErrorAs(t, err, &ErrInvalidUserInput{}) }},
		{"UpdateObject", func(m *Manager) error {
			_, err := m.UpdateObject(ctx, nil, caseVariant, caseVariantID, newObject(), nil)
			return err
		}, func(t *testing.T, err error) { require.ErrorAs(t, err, &ErrNotFound{}) }},
		{"MergeObject", func(m *Manager) error {
			return errOf(m.MergeObject(ctx, nil, newObject(), nil))
		}, func(t *testing.T, err error) {
			var objErr *Error
			require.ErrorAs(t, err, &objErr)
			assert.Equal(t, StatusNotFound, objErr.Code, objErr.Error())
		}},
	}
	for _, tt := range tests {
		t.Run(tt.method, func(t *testing.T) {
			respond := func(stored bool) error {
				m, repo := newCaseVariantManager(t)
				// Storage folds the case of the collection name.
				folded := mock.MatchedBy(func(class string) bool { return strings.EqualFold(class, storedClass) })
				var obj *search.Result
				if stored {
					obj = &search.Result{ClassName: storedClass, ID: caseVariantID}
				}
				repo.On("Exists", folded, caseVariantID).Return(stored, nil).Maybe()
				repo.On("Object", folded, caseVariantID, mock.Anything, mock.Anything, "").Return(obj, nil).Maybe()
				return tt.call(m)
			}
			got := respond(true)
			tt.wantMissing(t, got)
			assert.Equal(t, fmt.Sprint(respond(false)), fmt.Sprint(got))
		})
	}
}

// A reference to a case variant must not reveal whether its id is stored under another spelling.
func Test_Kinds_CaseVariantReferenceTarget(t *testing.T) {
	ctx := context.Background()
	const srcID = strfmt.UUID("c2f1e0a4-6d0b-4a53-9a35-0d6a1c1f7b11")
	refTo := func(class string) models.MultipleRef {
		return models.MultipleRef{{Beacon: strfmt.URI(crossref.NewLocalhost(class, caseVariantRefID).String())}}
	}
	object := func(class string) *models.Object {
		return &models.Object{Class: storedClass, ID: srcID, Properties: map[string]interface{}{
			"friend": []interface{}{map[string]interface{}{"beacon": refTo(class)[0].Beacon.String()}},
		}}
	}
	tests := []struct {
		method string
		call   func(m *Manager, b *BatchManager, target string) error
		exists bool // whether the source object is stored
	}{
		{method: "AddObject", call: func(m *Manager, _ *BatchManager, target string) error {
			_, err := m.AddObject(ctx, nil, object(target), nil)
			return err
		}},
		{method: "UpdateObject", exists: true, call: func(m *Manager, _ *BatchManager, target string) error {
			_, err := m.UpdateObject(ctx, nil, storedClass, srcID, object(target), nil)
			return err
		}},
		{method: "MergeObject", exists: true, call: func(m *Manager, _ *BatchManager, target string) error {
			return errOf(m.MergeObject(ctx, nil, object(target), nil))
		}},
		{method: "AddObjectReference", exists: true, call: func(m *Manager, _ *BatchManager, target string) error {
			input := &AddReferenceInput{Class: storedClass, ID: srcID, Property: "friend", Ref: *refTo(target)[0]}
			return errOf(m.AddObjectReference(ctx, nil, input, nil, ""))
		}},
		{method: "UpdateObjectReferences", exists: true, call: func(m *Manager, _ *BatchManager, target string) error {
			input := &PutReferenceInput{Class: storedClass, ID: srcID, Property: "friend", Refs: refTo(target)}
			return errOf(m.UpdateObjectReferences(ctx, nil, input, nil, ""))
		}},
		{method: "BatchManager.AddObjects", call: func(_ *Manager, b *BatchManager, target string) error {
			res, err := b.AddObjects(ctx, nil, []*models.Object{object(target)}, nil, nil)
			if err != nil {
				return err
			}
			return res[0].Err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.method, func(t *testing.T) {
			respond := func(target string, stored bool) error {
				m, repo := newCaseVariantManager(t)
				b := NewBatchManager(repo, m.modulesProvider, m.schemaManager, m.config, m.logger, m.authorizer,
					nil, m.autoSchemaManager, namespacing.Disabled)
				modules := m.modulesProvider.(*fakeModulesProvider)
				modules.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).Return(nil, nil).Maybe()
				modules.On("BatchUpdateVector").Return(nil, nil).Maybe()
				modules.On("UsingRef2Vec", mock.Anything).Return(false).Maybe()
				// Storage folds the case of the collection name.
				folded := mock.MatchedBy(func(class string) bool { return strings.EqualFold(class, caseVariantTarget) })
				repo.On("Exists", folded, caseVariantRefID).Return(stored, nil).Maybe()
				repo.On("Exists", storedClass, srcID).Return(tt.exists, nil).Maybe()
				repo.On("Object", storedClass, srcID, mock.Anything, mock.Anything, "").
					Return(&search.Result{ClassName: storedClass, ID: srcID, Schema: map[string]interface{}{}}, nil).Maybe()
				repo.On("PutObject", mock.Anything, mock.Anything).Return(nil).Maybe()
				repo.On("Merge", mock.Anything).Return(nil).Maybe()
				repo.On("AddReference", mock.Anything, mock.Anything).Return(nil).Maybe()
				repo.On("BatchPutObjects", mock.Anything).Return(nil).Maybe()
				err := tt.call(m, b, target)
				assert.NotContains(t, m.schemaManager.(*fakeSchemaManager).ReadOnlyClassCalls, target,
					"ReadOnlyClass retries a missing name, which adds up in a batch")
				return err
			}
			variant := strings.ToUpper(caseVariantTarget)
			require.ErrorContains(t, respond(caseVariantTarget, false), "no object with id")
			require.NoError(t, respond(caseVariantTarget, true))
			if tt.method != "AddObjectReference" { // its multi-tenancy check needs the stored name
				require.NoError(t, respond(schema.LowercaseFirstLetter(caseVariantTarget), true))
			}
			got := respond(variant, true)
			require.ErrorContains(t, got, "no object with id")
			assert.Equal(t, respond(variant, false).Error(), got.Error())
		})
	}
}

const (
	storedClass = "Secret"
	caseVariant = "SECRET"
	// caseVariantTarget is the collection the "friend" reference points to.
	caseVariantTarget = "Target"
	caseVariantID     = strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	caseVariantRefID  = strfmt.UUID("8b1fc0c1-1a1c-4bd4-9a0b-9f4b7b1f0c2d")
)

var errObjectAbsent = errors.New("object absent")

// newCaseVariantManager builds a Manager that stores storedClass, allows every request,
// and whose storage fails the test on any call left unmocked.
func newCaseVariantManager(t *testing.T) (*Manager, *fakeObjectFinder) {
	schemaManager := &fakeSchemaManager{GetSchemaResponse: schema.Schema{Objects: &models.Schema{Classes: []*models.Class{
		{Class: storedClass, Properties: []*models.Property{{Name: "friend", DataType: []string{caseVariantTarget}}}},
		{Class: caseVariantTarget},
	}}}}
	repo := &fakeObjectFinder{}
	repo.Test(t)
	cfg := &config.WeaviateConfig{}
	cfg.Config.QueryDefaults.Limit = 20
	cfg.Config.QueryMaximumResults = 200
	logger, _ := test.NewNullLogger()
	m := NewManager(schemaManager, cfg, logger, mocks.NewMockAuthorizer(), repo, getFakeModulesProvider(), &fakeMetrics{}, nil,
		NewAutoSchemaManager(schemaManager, repo, cfg, logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)
	return m, repo
}
