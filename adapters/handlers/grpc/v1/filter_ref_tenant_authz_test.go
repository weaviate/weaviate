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

package v1

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/models"
	schemaEnt "github.com/weaviate/weaviate/entities/schema"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrs "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	authMocks "github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// A request with a tenant reaches collections without multi-tenancy through
// reference filters and reference properties. Storage ignores the tenant for
// those and reads the whole collection, so each needs read_data on all of it.
//
// Soup (multi-tenant) -relatedTo-> Pizza -toppings-> Topping, and
// Soup -inBowl-> Bowl (multi-tenant). The role reads every collection on
// tenant t1; deny takes away read_data on a whole collection.
func TestRequestWithTenantNeedsWholeReadOfCollectionWithoutTenants(t *testing.T) {
	classes := map[string]*models.Class{
		"Soup": {
			Class:              "Soup",
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
			Properties: []*models.Property{
				{Name: "relatedTo", DataType: []string{"Pizza"}},
				{Name: "inBowl", DataType: []string{"Bowl"}},
			},
		},
		"Pizza": {Class: "Pizza", Properties: []*models.Property{
			{Name: "secret", DataType: schemaEnt.DataTypeText.PropString()},
			{Name: "toppings", DataType: []string{"Topping"}},
		}},
		"Topping": {Class: "Topping", Properties: []*models.Property{
			{Name: "name", DataType: schemaEnt.DataTypeText.PropString()},
		}},
		"Bowl": {
			Class:              "Bowl",
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
			Properties:         []*models.Property{{Name: "color", DataType: schemaEnt.DataTypeText.PropString()}},
		},
	}

	prop := func(p string) *pb.FilterTarget {
		return &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: p}}
	}
	ref := func(on string, next *pb.FilterTarget) *pb.FilterTarget {
		return &pb.FilterTarget{Target: &pb.FilterTarget_SingleTarget{SingleTarget: &pb.FilterReferenceSingleTarget{On: on, Target: next}}}
	}
	textFilter := func(f *pb.Filters) *pb.Filters {
		f.Operator = pb.Filters_OPERATOR_EQUAL
		f.TestValue = &pb.Filters_ValueText{ValueText: "anchovy"}
		return f
	}
	targetOneHop := textFilter(&pb.Filters{Target: ref("relatedTo", prop("secret"))})
	targetTwoHops := textFilter(&pb.Filters{Target: ref("relatedTo", ref("toppings", prop("name")))})
	targetMultiTenant := textFilter(&pb.Filters{Target: ref("inBowl", prop("color"))})
	onOneHop := textFilter(&pb.Filters{On: []string{"relatedTo", "Pizza", "secret"}})
	onTwoHops := textFilter(&pb.Filters{On: []string{"relatedTo", "Pizza", "toppings", "Topping", "name"}})
	onID := textFilter(&pb.Filters{On: []string{"relatedTo", "Pizza", "_id"}})

	tenant := "t1"
	routes := []struct {
		name string
		run  func(getter classGetterWithAuthzFunc, f *pb.Filters) error
	}{
		{"search", func(getter classGetterWithAuthzFunc, f *pb.Filters) error {
			_, err := NewParser(false, getter, nil, namespacing.Disabled).Search(
				&pb.SearchRequest{Collection: "Soup", Tenant: tenant, Filters: f},
				&config.Config{QueryDefaults: config.QueryDefaults{Limit: 10}})
			return err
		}},
		{"aggregate", func(getter classGetterWithAuthzFunc, f *pb.Filters) error {
			_, err := NewAggregateParser(getter, namespacing.Disabled, nil).Aggregate(
				&pb.AggregateRequest{Collection: "Soup", Tenant: tenant, Filters: f, ObjectsCount: true})
			return err
		}},
		{"batch delete", func(getter classGetterWithAuthzFunc, f *pb.Filters) error {
			_, err := batchDeleteParamsFromProto(
				&pb.BatchDeleteRequest{Collection: "Soup", Tenant: &tenant, DryRun: true, Filters: f},
				getter, namespacing.Disabled, nil)
			return err
		}},
	}

	tests := []struct {
		name    string
		filters *pb.Filters
		deny    string
		wantErr bool
	}{
		{name: "target, one hop, Pizza denied", filters: targetOneHop, deny: "Pizza", wantErr: true},
		{name: "on, one hop, Pizza denied", filters: onOneHop, deny: "Pizza", wantErr: true},
		{name: "on, one hop to _id, Pizza denied", filters: onID, deny: "Pizza", wantErr: true},
		{name: "target, two hops, middle Pizza denied", filters: targetTwoHops, deny: "Pizza", wantErr: true},
		{name: "on, two hops, middle Pizza denied", filters: onTwoHops, deny: "Pizza", wantErr: true},
		{name: "target, two hops, leaf Topping denied", filters: targetTwoHops, deny: "Topping", wantErr: true},
		{name: "on, two hops, leaf Topping denied", filters: onTwoHops, deny: "Topping", wantErr: true},
		{name: "target, one hop, all readable", filters: targetOneHop},
		{name: "on, two hops, all readable", filters: onTwoHops},
		{name: "multi-tenant target needs only the tenant", filters: targetMultiTenant, deny: "Bowl"},
	}

	for _, route := range routes {
		for _, tt := range tests {
			t.Run(route.name+"/"+tt.name, func(t *testing.T) {
				authorizer := newTenantOnlyAuthorizer(tt.deny)
				err := route.run(newClassGetterForTest(t, classes, authorizer, tenant), tt.filters)
				if !tt.wantErr {
					require.NoError(t, err)
					return
				}
				var forbidden authzerrs.Forbidden
				require.True(t, errors.As(err, &forbidden), "want Forbidden, got %v", err)
				require.ErrorContains(t, err, tt.deny)
			})
		}
	}

	t.Run("search/reference property, Pizza denied", func(t *testing.T) {
		_, err := NewParser(false, newClassGetterForTest(t, classes, newTenantOnlyAuthorizer("Pizza"), tenant), nil, namespacing.Disabled).Search(
			&pb.SearchRequest{
				Collection: "Soup", Tenant: tenant,
				Properties: &pb.PropertiesRequest{RefProperties: []*pb.RefPropertiesRequest{{
					ReferenceProperty: "relatedTo",
					Properties:        &pb.PropertiesRequest{NonRefProperties: []string{"secret"}},
				}}},
			},
			&config.Config{QueryDefaults: config.QueryDefaults{Limit: 10}})
		var forbidden authzerrs.Forbidden
		require.True(t, errors.As(err, &forbidden), "want Forbidden, got %v", err)
	})
}

// newTenantOnlyAuthorizer allows every request but read_data on the whole of
// the collection deny, as a role limited to one tenant would.
func newTenantOnlyAuthorizer(deny string) *authMocks.FakeAuthorizer {
	authorizer := authMocks.NewMockAuthorizer()
	if deny != "" {
		authorizer.Deny(authorization.CollectionsData(deny)...)
	}
	return authorizer
}

func newClassGetterForTest(t *testing.T, classes map[string]*models.Class, authorizer *authMocks.FakeAuthorizer, tenant string) classGetterWithAuthzFunc {
	reader := local.NewMockSchemaReader(t)
	reader.On("ReadOnlyClass", mock.Anything).Return(func(name string) *models.Class { return classes[name] }).Maybe()
	s := &Service{schemaManager: &schema.Manager{SchemaReader: reader}, authorizer: authorizer}
	return s.classGetterWithAuthzFunc(context.Background(), nil, tenant)
}
