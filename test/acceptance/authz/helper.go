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
	"bufio"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"google.golang.org/grpc/metadata"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/client/authz"
	gql "github.com/weaviate/weaviate/client/graphql"
	"github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"

	"github.com/go-openapi/strfmt"
	"github.com/weaviate/weaviate/client/objects"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"

	"github.com/go-openapi/runtime"
	clschema "github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/test/helper"
)

const (
	UUID1 = strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168241")
	UUID2 = strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168242")
	UUID3 = strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168243")
	UUID4 = strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168244")
	UUID5 = strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168245")
	UUID6 = strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168246")
)

const NumBuildInRoles = 5

const beaconStart = "weaviate://localhost/"

// withBackupPrincipalsHeader sets conv.AcceptBackupPrincipalsHeader to value on
// the outgoing request.
func withBackupPrincipalsHeader(value string) authz.ClientOption {
	return func(op *runtime.ClientOperation) {
		params := op.Params
		op.Params = runtime.ClientRequestWriterFunc(func(r runtime.ClientRequest, reg strfmt.Registry) error {
			if err := params.WriteToRequest(r, reg); err != nil {
				return err
			}
			return r.SetHeaderParam(conv.AcceptBackupPrincipalsHeader, value)
		})
	}
}

// createRoleCapable is helper.CreateRole for a client that reads and writes
// users and roles backup grants.
func createRoleCapable(t *testing.T, key string, role *models.Role) {
	t.Helper()
	resp, err := helper.Client(t).Authz.CreateRole(
		authz.NewCreateRoleParams().WithBody(role),
		helper.CreateAuth(key), withBackupPrincipalsHeader("true"))
	helper.AssertRequestOk(t, resp, err, nil)
	require.Nil(t, err)
}

// addPermissionsCapable is helper.AddPermissions for a capable client.
func addPermissionsCapable(t *testing.T, key, role string, permissions ...*models.Permission) {
	t.Helper()
	resp, err := helper.Client(t).Authz.AddPermissions(
		authz.NewAddPermissionsParams().WithID(role).WithBody(authz.AddPermissionsBody{Permissions: permissions}),
		helper.CreateAuth(key), withBackupPrincipalsHeader("true"))
	helper.AssertRequestOk(t, resp, err, nil)
	require.Nil(t, err)
}

// getRoleCapable is helper.GetRoleByName for a capable client.
func getRoleCapable(t *testing.T, key, role string) *models.Role {
	t.Helper()
	resp, err := helper.Client(t).Authz.GetRole(
		authz.NewGetRoleParams().WithID(role),
		helper.CreateAuth(key), withBackupPrincipalsHeader("true"))
	helper.AssertRequestOk(t, resp, err, nil)
	require.Nil(t, err)
	require.NotNil(t, resp.Payload)
	return resp.Payload
}

func deleteObjectClass(t *testing.T, class string, auth runtime.ClientAuthInfoWriter) {
	delParams := clschema.NewSchemaObjectsDeleteParams().WithClassName(class)
	delRes, err := helper.Client(t).Schema.SchemaObjectsDelete(delParams, auth)
	helper.AssertRequestOk(t, delRes, err, nil)
}

func createClass(t *testing.T, class *models.Class, auth runtime.ClientAuthInfoWriter) error {
	params := clschema.NewSchemaObjectsCreateParams().WithObjectClass(class)
	_, err := helper.Client(t).Schema.SchemaObjectsCreate(params, auth)
	return err
}

// createEmployerClasses adds one Article, by an Author employed at the Company
// "Acme". The collections are dropped by the next resetAuthzState.
func createEmployerClasses(t *testing.T, key string) {
	t.Helper()
	const (
		companyID = strfmt.UUID("00000000-0000-0000-0000-00000000000c")
		authorID  = strfmt.UUID("00000000-0000-0000-0000-00000000000a")
	)
	indexTimestamps := &models.InvertedIndexConfig{IndexTimestamps: true}
	text := schema.DataTypeText.PropString()
	for _, class := range []*models.Class{
		{Class: "Company", Properties: []*models.Property{{Name: "name", DataType: text}}},
		{Class: "Author", InvertedIndexConfig: indexTimestamps, Properties: []*models.Property{{Name: "employer", DataType: []string{"Company"}}}},
		{Class: "Article", Properties: []*models.Property{{Name: "author", DataType: []string{"Author"}}}},
	} {
		helper.CreateClassAuth(t, class, key)
	}
	refTo := func(class string, id strfmt.UUID) models.MultipleRef {
		return models.MultipleRef{{Beacon: strfmt.URI(beaconStart + class + "/" + id.String())}}
	}
	for _, object := range []*models.Object{
		{Class: "Company", ID: companyID, Properties: map[string]any{"name": "Acme"}},
		{Class: "Author", ID: authorID, Properties: map[string]any{"employer": refTo("Company", companyID)}},
		{Class: "Article", Properties: map[string]any{"author": refTo("Author", authorID)}},
	} {
		require.NoError(t, helper.CreateObjectAuth(t, object, key))
	}
}

// requireDeniedOnce asserts that a 403 message reports action as the only
// permission the caller lacks.
func requireDeniedOnce(t *testing.T, message, action string) {
	t.Helper()
	require.Equal(t, 1, strings.Count(message, "insufficient permissions"), message)
	require.Contains(t, message, "insufficient permissions to "+action+" ")
}

func generateMissingLists(permissions []*models.Permission) [][]*models.Permission {
	var result [][]*models.Permission

	for i := range permissions {
		missingList := make([]*models.Permission, 0, len(permissions)-1)
		missingList = append(missingList, permissions[:i]...)
		missingList = append(missingList, permissions[i+1:]...)
		result = append(result, missingList)
	}

	return result
}

func createObject(t *testing.T, object *models.Object, key string) (*objects.ObjectsCreateOK, error) {
	params := objects.NewObjectsCreateParams().WithBody(object)
	return helper.Client(t).Objects.ObjectsCreate(params, helper.CreateAuth(key))
}

func getObject(t *testing.T, class string, id strfmt.UUID, tenant *string, key string) (*objects.ObjectsClassGetOK, error) {
	params := objects.NewObjectsClassGetParams().WithClassName(class).WithID(id).WithTenant(tenant)
	return helper.Client(t).Objects.ObjectsClassGet(params, helper.CreateAuth(key))
}

func getObjectDeprecated(t *testing.T, id strfmt.UUID, key string) (*objects.ObjectsGetOK, error) {
	params := objects.NewObjectsGetParams().WithID(id)
	return helper.Client(t).Objects.ObjectsGet(params, helper.CreateAuth(key))
}

func deleteObject(t *testing.T, class string, id strfmt.UUID, tenant *string, key string) (*objects.ObjectsClassDeleteNoContent, error) {
	params := objects.NewObjectsClassDeleteParams().WithClassName(class).WithID(id).WithTenant(tenant)
	return helper.Client(t).Objects.ObjectsClassDelete(params, helper.CreateAuth(key))
}

func deleteObjectDeprecated(t *testing.T, id strfmt.UUID, key string) (*objects.ObjectsDeleteNoContent, error) {
	params := objects.NewObjectsDeleteParams().WithID(id)
	return helper.Client(t).Objects.ObjectsDelete(params, helper.CreateAuth(key))
}

func updateObject(t *testing.T, object *models.Object, key string) (*objects.ObjectsClassPatchNoContent, error) {
	params := objects.NewObjectsClassPatchParams().WithBody(object).WithID(object.ID).WithClassName(object.Class)
	return helper.Client(t).Objects.ObjectsClassPatch(params, helper.CreateAuth(key))
}

func replaceObject(t *testing.T, object *models.Object, key string) (*objects.ObjectsClassPutOK, error) {
	params := objects.NewObjectsClassPutParams().WithBody(object).WithID(object.ID).WithClassName(object.Class)
	return helper.Client(t).Objects.ObjectsClassPut(params, helper.CreateAuth(key))
}

func addRef(t *testing.T, fromId strfmt.UUID, fromProp string, ref *models.SingleRef, key string) (*objects.ObjectsReferencesCreateOK, error) {
	params := objects.NewObjectsReferencesCreateParams().WithBody(ref).WithID(fromId).WithPropertyName(fromProp)
	return helper.Client(t).Objects.ObjectsReferencesCreate(params, helper.CreateAuth(key))
}

func updateRef(t *testing.T, fromId strfmt.UUID, fromProp string, ref *models.SingleRef, key string) (*objects.ObjectsReferencesUpdateOK, error) {
	params := objects.NewObjectsReferencesUpdateParams().WithBody(models.MultipleRef{ref}).WithID(fromId).WithPropertyName(fromProp)
	return helper.Client(t).Objects.ObjectsReferencesUpdate(params, helper.CreateAuth(key))
}

func deleteRef(t *testing.T, fromId strfmt.UUID, fromProp string, ref *models.SingleRef, key string) (*objects.ObjectsReferencesDeleteNoContent, error) {
	params := objects.NewObjectsReferencesDeleteParams().WithBody(ref).WithID(fromId).WithPropertyName(fromProp)
	return helper.Client(t).Objects.ObjectsReferencesDelete(params, helper.CreateAuth(key))
}

func String(s string) *string {
	return &s
}

func queryGQL(t *testing.T, query, key string) (*gql.GraphqlPostOK, error) {
	params := gql.NewGraphqlPostParams().WithBody(&models.GraphQLQuery{OperationName: "", Query: query, Variables: nil})
	return helper.Client(t).Graphql.GraphqlPost(params, helper.CreateAuth(key))
}

func assertGQL(t *testing.T, query, key string) *models.GraphQLResponse {
	params := gql.NewGraphqlPostParams().WithBody(&models.GraphQLQuery{OperationName: "", Query: query, Variables: nil})
	resp, err := helper.Client(t).Graphql.GraphqlPost(params, helper.CreateAuth(key))
	require.Nil(t, err)
	if len(resp.Payload.Errors) > 0 {
		t.Logf("Error: %s", resp.Payload.Errors[0].Message)
	}
	require.Equal(t, len(resp.Payload.Errors), 0)
	return resp.Payload
}

func readTenant(t *testing.T, class string, tenant string, key string) error {
	params := clschema.NewTenantsGetOneParams().WithClassName(class).WithTenantName(tenant)
	_, err := helper.Client(t).Schema.TenantsGetOne(params, helper.CreateAuth(key))
	return err
}

func readTenantGRPC(t *testing.T, ctx context.Context, class, tenant, key string) (*protocol.TenantsGetReply, error) {
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", fmt.Sprintf("Bearer %s", key))
	return helper.ClientGRPC(t).TenantsGet(ctx, &protocol.TenantsGetRequest{
		Collection: class,
		Params: &protocol.TenantsGetRequest_Names{
			Names: &protocol.TenantNames{Values: []string{tenant}},
		},
	})
}

func readTenants(t *testing.T, class string, key string) (*clschema.TenantsGetOK, error) {
	params := clschema.NewTenantsGetParams().WithClassName(class)
	return helper.Client(t).Schema.TenantsGet(params, helper.CreateAuth(key))
}

func readTenantsGRPC(t *testing.T, ctx context.Context, class string, key string) (*protocol.TenantsGetReply, error) {
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", fmt.Sprintf("Bearer %s", key))
	return helper.ClientGRPC(t).TenantsGet(ctx, &protocol.TenantsGetRequest{
		Collection: class,
	})
}

func existsTenant(t *testing.T, class string, tenant string, key string) error {
	params := clschema.NewTenantExistsParams().WithClassName(class).WithTenantName(tenant)
	_, err := helper.Client(t).Schema.TenantExists(params, helper.CreateAuth(key))
	return err
}

func createTenant(t *testing.T, class string, tenants []*models.Tenant, key string) error {
	params := clschema.NewTenantsCreateParams().WithClassName(class).WithBody(tenants)
	_, err := helper.Client(t).Schema.TenantsCreate(params, helper.CreateAuth(key))
	return err
}

func deleteTenant(t *testing.T, class string, tenants []string, key string) error {
	params := clschema.NewTenantsDeleteParams().WithClassName(class).WithTenants(tenants)
	_, err := helper.Client(t).Schema.TenantsDelete(params, helper.CreateAuth(key))
	return err
}

func updateTenantStatus(t *testing.T, class string, tenants []*models.Tenant, key string) error {
	params := clschema.NewTenantsUpdateParams().WithClassName(class).WithBody(tenants)
	_, err := helper.Client(t).Schema.TenantsUpdate(params, helper.CreateAuth(key))
	return err
}

func batchReferencesPermissions(from, to, tenant string) []*models.Permission {
	return []*models.Permission{
		helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection(from).Permission(),
		helper.NewDataPermission().WithAction(authorization.UpdateData).WithCollection(from).WithTenant(tenant).Permission(),
		helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection(to).WithTenant(tenant).Permission(),
	}
}

func addReferencePermissions(from, to, tenant string) []*models.Permission {
	return []*models.Permission{
		helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection(from).Permission(),
		helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection(to).Permission(),
		helper.NewDataPermission().WithAction(authorization.UpdateData).WithCollection(from).WithTenant(tenant).Permission(),
		helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection(to).WithTenant(tenant).Permission(),
	}
}

func deleteReferencePermissions(from, to, tenant string) []*models.Permission {
	return []*models.Permission{
		helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection(from).Permission(),
		helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection(to).Permission(),
		helper.NewDataPermission().WithAction(authorization.UpdateData).WithCollection(from).WithTenant(tenant).Permission(),
		helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection(from).WithTenant(tenant).Permission(),
		helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection(to).WithTenant(tenant).Permission(),
	}
}

type logScanner struct {
	container testcontainers.Container
	pos       int
}

func newLogScanner(c testcontainers.Container) *logScanner {
	return &logScanner{container: c}
}

func (s *logScanner) GetAuthzLogs(t *testing.T) []string {
	t.Helper() // produces more accurate error tracebacks

	logs, err := s.container.Logs(context.Background())
	require.Nil(t, err)
	defer logs.Close()

	scanner := bufio.NewScanner(logs)
	currentPosition := 0

	var newLines []string
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			continue
		}
		if currentPosition >= s.pos && strings.Contains(line, `"action":"authorize"`) {
			newLines = append(newLines, line)
		}
		currentPosition++
	}

	s.pos = currentPosition

	return newLines
}

// SkipAuthzLogs consumes authz lines until a read finds none. Docker delivers
// container logs asynchronously, so a single read can miss lines of requests
// that already returned, and the next read would count them for the wrong
// request.
func (s *logScanner) SkipAuthzLogs(t *testing.T) {
	t.Helper()

	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		time.Sleep(200 * time.Millisecond)
		if len(s.GetAuthzLogs(t)) == 0 {
			return
		}
	}
	t.Fatal("authz logs still arriving after 10s")
}
