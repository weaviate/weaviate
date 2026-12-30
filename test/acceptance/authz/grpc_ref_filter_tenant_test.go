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

package authz

import (
	"context"
	"fmt"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

// A role limited to one tenant of a multi-tenant collection must not read a
// collection without multi-tenancy through a reference filter: storage ignores
// the tenant there and searches the whole referenced collection.
func TestAuthzGRPCRefFilterIntoCollectionWithoutTenants(t *testing.T) {
	const (
		user    = "tenant-read-user"
		key     = "tenant-read-key"
		tenant  = "t1"
		pizza   = "Pizza"
		soup    = "Soup"
		roleT1  = "t1-reader"
		rolePiz = "pizza-reader"
	)

	_, down := composeUpShared(t)
	defer down()

	defer helper.DeleteClassAuth(t, soup, sharedRootKey)
	defer helper.DeleteClassAuth(t, pizza, sharedRootKey)
	helper.CreateClassAuth(t, &models.Class{
		Class:      pizza,
		Vectorizer: "none",
		Properties: []*models.Property{{Name: "secret", DataType: schema.DataTypeText.PropString()}},
	}, sharedRootKey)
	helper.CreateClassAuth(t, &models.Class{
		Class:              soup,
		Vectorizer:         "none",
		MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
		Properties:         []*models.Property{{Name: "relatedTo", DataType: []string{pizza}}},
	}, sharedRootKey)
	helper.CreateTenantsAuth(t, soup, []*models.Tenant{{Name: tenant}}, sharedRootKey)

	pizzaID := strfmt.UUID(uuid.NewString())
	helper.CreateObjectsBatchAuth(t, []*models.Object{{
		Class: pizza, ID: pizzaID, Properties: map[string]any{"secret": "anchovy"},
	}}, sharedRootKey)
	helper.CreateObjectsBatchAuth(t, []*models.Object{{
		Class: soup, Tenant: tenant,
		Properties: map[string]any{"relatedTo": []any{map[string]any{"beacon": "weaviate://localhost/" + pizza + "/" + pizzaID.String()}}},
	}}, sharedRootKey)

	helper.CreateRole(t, sharedRootKey, &models.Role{Name: String(roleT1), Permissions: []*models.Permission{
		helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection("*").WithTenant(tenant).Permission(),
		helper.NewDataPermission().WithAction(authorization.DeleteData).WithCollection("*").WithTenant(tenant).Permission(),
		helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection("*").Permission(),
	}})
	helper.AssignRoleToUser(t, sharedRootKey, roleT1, user)

	filter := &pb.Filters{
		Operator: pb.Filters_OPERATOR_EQUAL,
		Target: &pb.FilterTarget{Target: &pb.FilterTarget_SingleTarget{SingleTarget: &pb.FilterReferenceSingleTarget{
			On:     "relatedTo",
			Target: &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: "secret"}},
		}}},
		TestValue: &pb.Filters_ValueText{ValueText: "anchovy"},
	}
	legacyFilter := &pb.Filters{
		Operator:  pb.Filters_OPERATOR_EQUAL,
		On:        []string{"relatedTo", pizza, "secret"},
		TestValue: &pb.Filters_ValueText{ValueText: "anchovy"},
	}

	grpcClient := helper.ClientGRPC(t)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", fmt.Sprintf("Bearer %s", key))
	tenantRef := tenant
	calls := []struct {
		name string
		run  func(f *pb.Filters) (int, error)
	}{
		{"search", func(f *pb.Filters) (int, error) {
			resp, err := grpcClient.Search(ctx, &pb.SearchRequest{Collection: soup, Tenant: tenant, Filters: f, Uses_127Api: true})
			if err != nil {
				return 0, err
			}
			return len(resp.Results), nil
		}},
		{"aggregate", func(f *pb.Filters) (int, error) {
			resp, err := grpcClient.Aggregate(ctx, &pb.AggregateRequest{Collection: soup, Tenant: tenant, Filters: f, ObjectsCount: true})
			if err != nil {
				return 0, err
			}
			return int(resp.GetSingleResult().GetObjectsCount()), nil
		}},
		{"batch delete dry run", func(f *pb.Filters) (int, error) {
			resp, err := grpcClient.BatchDelete(ctx, &pb.BatchDeleteRequest{Collection: soup, Tenant: &tenantRef, DryRun: true, Filters: f})
			if err != nil {
				return 0, err
			}
			return int(resp.Matches), nil
		}},
	}
	filters := map[string]*pb.Filters{"target": filter, "on": legacyFilter}

	for _, c := range calls {
		for name, f := range filters {
			t.Run(c.name+"/"+name+"/denied without read_data on all of Pizza", func(t *testing.T) {
				_, err := c.run(f)
				require.Equal(t, codes.PermissionDenied, status.Code(err), "got %v", err)
				require.ErrorContains(t, err, pizza)
			})
		}
	}

	helper.CreateRole(t, sharedRootKey, &models.Role{Name: String(rolePiz), Permissions: []*models.Permission{
		helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection(pizza).Permission(),
	}})
	helper.AssignRoleToUser(t, sharedRootKey, rolePiz, user)

	for _, c := range calls {
		for name, f := range filters {
			t.Run(c.name+"/"+name+"/allowed with read_data on all of Pizza", func(t *testing.T) {
				matches, err := c.run(f)
				require.NoError(t, err)
				require.Equal(t, 1, matches)
			})
		}
	}
}
