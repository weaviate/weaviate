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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/entities/models"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

// A multi-tenant collection may reference objects in a single-tenant one. The
// single-tenant target is read without the request tenant, so reading it
// through the reference needs read access to all of its data.
func TestAuthZMTSourceSTTargetReferences(t *testing.T) {
	adminKey := sharedRootKey
	customUser := "custom-user"
	customKey := "custom-key"

	_, teardown := composeUpShared(t)
	defer teardown()

	const (
		sourceClass = "AuthzMtRefSource"
		targetClass = "AuthzStRefTarget"
		tenant      = "t1"
		refProp     = "hasTarget"
		targetName  = "st-target"
		sourceName  = "mt-source"
	)
	sourceID := strfmt.UUID("47000000-0000-0000-0000-000000000001")
	targetID := strfmt.UUID("47000000-0000-0000-0000-000000000002")
	targetBeacon := strfmt.URI(fmt.Sprintf("weaviate://localhost/%s/%s", targetClass, targetID))

	t.Run("create a multi-tenant source referencing a single-tenant target", func(t *testing.T) {
		helper.CreateClassAuth(t, &models.Class{
			Class:      targetClass,
			Vectorizer: "none",
			Properties: []*models.Property{{Name: "name", DataType: []string{"text"}}},
		}, adminKey)
		helper.CreateClassAuth(t, &models.Class{
			Class:              sourceClass,
			Vectorizer:         "none",
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
			Properties: []*models.Property{
				{Name: "name", DataType: []string{"text"}},
				{Name: refProp, DataType: []string{targetClass}},
			},
		}, adminKey)
		helper.CreateTenantsAuth(t, sourceClass, []*models.Tenant{{Name: tenant}}, adminKey)

		require.NoError(t, helper.CreateObjectAuth(t, &models.Object{
			Class:      targetClass,
			ID:         targetID,
			Properties: map[string]interface{}{"name": targetName},
			Vector:     models.C11yVector{1, 0, 0, 0},
		}, adminKey))
		require.NoError(t, helper.CreateObjectAuth(t, &models.Object{
			Class:  sourceClass,
			ID:     sourceID,
			Tenant: tenant,
			Properties: map[string]interface{}{
				"name":  sourceName,
				refProp: []interface{}{map[string]interface{}{"beacon": targetBeacon}},
			},
			Vector: models.C11yVector{0.9, 0.1, 0, 0},
		}, adminKey))
	})

	grpcClient := helper.ClientGRPC(t)
	grpcCtx := func(key string) context.Context {
		return metadata.AppendToOutgoingContext(context.Background(), "authorization", fmt.Sprintf("Bearer %s", key))
	}
	searchSource := func() *pb.SearchRequest {
		return &pb.SearchRequest{
			Collection:  sourceClass,
			Tenant:      tenant,
			Uses_123Api: true,
			Uses_125Api: true,
			Uses_127Api: true,
			Properties:  &pb.PropertiesRequest{NonRefProperties: []string{"name"}},
		}
	}

	resolveRefGRPC := func(key string) (*pb.SearchReply, error) {
		req := searchSource()
		req.Properties.RefProperties = []*pb.RefPropertiesRequest{{
			ReferenceProperty: refProp,
			Properties:        &pb.PropertiesRequest{NonRefProperties: []string{"name"}},
		}}
		return grpcClient.Search(grpcCtx(key), req)
	}
	filterByRefGRPC := func(key string) (*pb.SearchReply, error) {
		req := searchSource()
		req.Filters = &pb.Filters{
			Operator: pb.Filters_OPERATOR_EQUAL,
			Target: &pb.FilterTarget{Target: &pb.FilterTarget_SingleTarget{
				SingleTarget: &pb.FilterReferenceSingleTarget{
					On:     refProp,
					Target: &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: "name"}},
				},
			}},
			TestValue: &pb.Filters_ValueText{ValueText: targetName},
		}
		return grpcClient.Search(grpcCtx(key), req)
	}
	nearObjectQuery := fmt.Sprintf(`{ Get { %s(tenant: %q, nearObject: {beacon: %q}) { name } } }`,
		sourceClass, tenant, targetBeacon)

	t.Run("admin resolves the reference with GraphQL", func(t *testing.T) {
		query := fmt.Sprintf(`{ Get { %s(tenant: %q) { name %s { ... on %s { name } } } } }`,
			sourceClass, tenant, refProp, targetClass)
		resp := assertGQL(t, query, adminKey)
		results := resp.Data["Get"].(map[string]interface{})[sourceClass].([]interface{})
		require.Len(t, results, 1)
		refs := results[0].(map[string]interface{})[refProp].([]interface{})
		require.Len(t, refs, 1)
		assert.Equal(t, targetName, refs[0].(map[string]interface{})["name"])
	})

	readCollections := helper.NewCollectionsPermission().
		WithAction(authorization.ReadCollections).WithCollection("*").Permission()
	readSource := helper.NewDataPermission().
		WithAction(authorization.ReadData).WithCollection(sourceClass).WithTenant(tenant).Permission()
	updateSource := helper.NewDataPermission().
		WithAction(authorization.UpdateData).WithCollection(sourceClass).WithTenant(tenant).Permission()

	roles := []struct {
		name        string
		permissions []*models.Permission
		allowed     bool
	}{
		{
			name: "target-all",
			permissions: []*models.Permission{
				readCollections, readSource, updateSource,
				helper.NewDataPermission().WithAction(authorization.ReadData).
					WithCollection(targetClass).WithTenant("*").Permission(),
			},
			allowed: true,
		},
		{
			name: "target-tenant-only",
			permissions: []*models.Permission{
				readCollections, readSource, updateSource,
				helper.NewDataPermission().WithAction(authorization.ReadData).
					WithCollection(targetClass).WithTenant(tenant).Permission(),
			},
		},
		{
			name:        "source-only",
			permissions: []*models.Permission{readCollections, readSource, updateSource},
		},
	}
	for _, role := range roles {
		t.Run(role.name, func(t *testing.T) {
			roleName := "mt-source-st-target-" + role.name
			helper.CreateRole(t, adminKey, &models.Role{Name: String(roleName), Permissions: role.permissions})
			helper.AssignRoleToUser(t, adminKey, roleName, customUser)
			defer func() {
				helper.RevokeRoleFromUser(t, adminKey, roleName, customUser)
				helper.DeleteRole(t, adminKey, roleName)
			}()

			t.Run("gRPC search resolving the reference", func(t *testing.T) {
				resp, err := resolveRefGRPC(customKey)
				if !role.allowed {
					require.Error(t, err)
					require.Equal(t, codes.PermissionDenied, status.Code(err), err.Error())
					return
				}
				require.NoError(t, err)
				require.Len(t, resp.Results, 1)
				var resolved []string
				for _, ref := range resp.Results[0].Properties.RefProps {
					if ref.PropName != refProp {
						continue
					}
					for _, target := range ref.Properties {
						resolved = append(resolved, target.NonRefProps.Fields["name"].GetTextValue())
					}
				}
				assert.Equal(t, []string{targetName}, resolved)
			})

			t.Run("gRPC search filtering by the reference", func(t *testing.T) {
				resp, err := filterByRefGRPC(customKey)
				if !role.allowed {
					require.Error(t, err)
					require.Equal(t, codes.PermissionDenied, status.Code(err), err.Error())
					return
				}
				require.NoError(t, err)
				require.Len(t, resp.Results, 1)
				assert.Equal(t, sourceName, resp.Results[0].Properties.NonRefProps.Fields["name"].GetTextValue())
			})

			t.Run("GraphQL Get with a nearObject beacon to the target", func(t *testing.T) {
				resp, err := queryGQL(t, nearObjectQuery, customKey)
				require.NoError(t, err)
				if !role.allowed {
					require.NotEmpty(t, resp.Payload.Errors)
					assert.Contains(t, resp.Payload.Errors[0].Message, "forbidden")
					assert.NotContains(t, resp.Payload.Errors[0].Message, "multi-tenancy")
					return
				}
				for _, e := range resp.Payload.Errors {
					t.Logf("Error: %s", e.Message)
				}
				require.Empty(t, resp.Payload.Errors)
				results := resp.Payload.Data["Get"].(map[string]interface{})[sourceClass].([]interface{})
				require.Len(t, results, 1)
				assert.Equal(t, sourceName, results[0].(map[string]interface{})["name"])
			})

			t.Run("reference replace (PUT) with the target", func(t *testing.T) {
				_, err := helper.ReplaceReferencesReturn(t, []*models.SingleRef{{Beacon: targetBeacon}},
					sourceID, sourceClass, refProp, tenant, helper.CreateAuth(customKey))
				if !role.allowed {
					var forbidden *objects.ObjectsClassReferencesPutForbidden
					require.ErrorAs(t, err, &forbidden)
					return
				}
				require.NoError(t, err)
			})
		})
	}
}
