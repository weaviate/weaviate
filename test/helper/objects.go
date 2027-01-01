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

package helper

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/runtime"
	httptransport "github.com/go-openapi/runtime/client"
	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/client"
	"github.com/weaviate/weaviate/entities/modelsext"

	"github.com/weaviate/weaviate/client/batch"
	"github.com/weaviate/weaviate/client/meta"
	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
)

func SetupClient(uri string) {
	host, port := "", ""
	res := strings.Split(uri, ":")
	if len(res) == 2 {
		host, port = res[0], res[1]
	}
	serverMu.Lock()
	defer serverMu.Unlock()
	ServerHost = host
	ServerPort = port
}

// parseScheme extracts the scheme from a URI if present, defaulting to "http".
//
// If the URI contains "://", the part before it is extracted as the scheme.
// If no scheme is found, "http" is used as the default.
//
// Returns the scheme and the remaining URI with the scheme prefix removed.
//
// Examples:
//   - "http://localhost:8080" -> ("http", "localhost:8080")
//   - "https://localhost:8443" -> ("https", "localhost:8443")
//   - "localhost:8080" -> ("http", "localhost:8080")
func parseScheme(uri string) (scheme, remaining string) {
	scheme = "http"
	remaining = uri

	if strings.Contains(uri, "://") {
		parts := strings.Split(uri, "://")
		if len(parts) == 2 {
			scheme = parts[0]
			remaining = parts[1]
		}
	}

	return scheme, remaining
}

// parseHostPort extracts the host and port from a URI by splitting on ":".
//
// The URI should include "host:port". If the format doesn't match
// (no colon or more than one colon), empty strings are returned for both values.
//
// Returns the host and port as separate strings.
//
// Examples:
//   - "localhost:8080" -> ("localhost", "8080")
//   - "127.0.0.1:9090" -> ("127.0.0.1", "9090")
//   - "example.com:443" -> ("example.com", "443")
func parseHostPort(uri string) (host, port string) {
	res := strings.Split(uri, ":")
	if len(res) == 2 {
		host, port = res[0], res[1]
	}
	return host, port
}

// NewClient creates a new immutable client configured for the given URI.
// This function does not modify global state and is safe to use in concurrent tests.
// The URI can optionally include a scheme (e.g., "http://localhost:8080" or "localhost:8080").
// Use this instead of SetupClient() + Client() to avoid data races when tests use goroutines
// that concurrently access the client.
func NewClient(t *testing.T, uri string) *client.Weaviate {
	scheme, remaining := parseScheme(uri)
	host, port := parseHostPort(remaining)

	transport := httptransport.New(fmt.Sprintf("%s:%s", host, port), "/v1", []string{scheme})

	if t != nil && DebugHTTP {
		transport.SetDebug(true)
		transport.SetLogger(&testLogger{t: t})
	}

	return client.New(transport, strfmt.Default)
}

func SetupGRPCClient(t *testing.T, uri string) {
	host, port := "", ""
	res := strings.Split(uri, ":")
	if len(res) == 2 {
		host, port = res[0], res[1]
	}
	serverMu.Lock()
	defer serverMu.Unlock()
	ServerGRPCHost = host
	ServerGRPCPort = port
}

func CreateClass(t *testing.T, class *models.Class) {
	t.Helper()

	// if the schema has mixed vectors, we have to create it in two steps as single step creation is forbidden
	var capturedVectorConfig map[string]models.VectorConfig
	if modelsext.ClassHasLegacyVectorIndex(class) && class.VectorConfig != nil {
		capturedVectorConfig = class.VectorConfig
		class.VectorConfig = nil
	}

	params := schema.NewSchemaObjectsCreateParams().WithObjectClass(class)
	resp, err := Client(t).Schema.SchemaObjectsCreate(params, nil)
	AssertRequestOk(t, resp, err, nil)

	if capturedVectorConfig != nil {
		class.VectorConfig = capturedVectorConfig
		updateParams := schema.NewSchemaObjectsUpdateParams().WithClassName(class.Class).WithObjectClass(class)
		updateResp, err := Client(t).Schema.SchemaObjectsUpdate(updateParams, nil)
		AssertRequestOk(t, updateResp, err, nil)
	}
}

func CreateClassAuth(t *testing.T, class *models.Class, key string) {
	t.Helper()
	params := schema.NewSchemaObjectsCreateParams().WithObjectClass(class)
	resp, err := Client(t).Schema.SchemaObjectsCreate(params, CreateAuth(key))
	AssertRequestOk(t, resp, err, nil)
	WaitForClassLocal(t, class.Class, key)
}

// WaitForClassLocal blocks until className is visible in the local schema of the
// contacted node. The create returns on leader apply, but a lagging follower
// would 404/422 the next op that resolves the class locally. A 403 means the key
// can't read the class, so there's nothing to probe and the wait returns.
func WaitForClassLocal(t *testing.T, className, key string) {
	t.Helper()
	waitForClassInLocalSchema(t, Client(t), className, key, false)
}

// waitForClassInLocalSchema polls the node c talks to, with consistency off,
// until its local schema returns className to key. A 403 ends the wait unless
// retryForbidden is set.
func waitForClassInLocalSchema(t *testing.T, c *client.Weaviate, className, key string, retryForbidden bool) {
	t.Helper()
	local := false
	params := schema.NewSchemaObjectsGetParams().WithClassName(className).WithConsistency(&local)
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		_, err := c.Schema.SchemaObjectsGet(params, CreateAuth(key))
		var forbidden *schema.SchemaObjectsGetForbidden
		if !retryForbidden && errors.As(err, &forbidden) {
			return
		}
		assert.NoError(ct, err)
	}, 30*time.Second, 50*time.Millisecond, "class %q not visible to the key in the local schema", className)
}

// CreateClassAuthWithReturn issues an authenticated class-create and returns
// the raw response/error so the caller can assert on rejection paths.
func CreateClassAuthWithReturn(t *testing.T, class *models.Class, key string) (*schema.SchemaObjectsCreateOK, error) {
	t.Helper()
	params := schema.NewSchemaObjectsCreateParams().WithObjectClass(class)
	return Client(t).Schema.SchemaObjectsCreate(params, CreateAuth(key))
}

func GetClass(t *testing.T, class string) *models.Class {
	t.Helper()
	params := schema.NewSchemaObjectsGetParams().WithClassName(class)
	resp, err := Client(t).Schema.SchemaObjectsGet(params, nil)
	AssertRequestOk(t, resp, err, nil)
	return resp.Payload
}

func GetClassAuth(t *testing.T, class string, key string) *models.Class {
	t.Helper()
	params := schema.NewSchemaObjectsGetParams().WithClassName(class)
	resp, err := Client(t).Schema.SchemaObjectsGet(params, CreateAuth(key))
	AssertRequestOk(t, resp, err, nil)
	return resp.Payload
}

// GetClassAuthWithReturn issues an authenticated class-get and returns the
// raw response/error. Useful for asserting that a deleted/never-existed
// class is reported missing.
func GetClassAuthWithReturn(t *testing.T, class string, key string) (*schema.SchemaObjectsGetOK, error) {
	t.Helper()
	params := schema.NewSchemaObjectsGetParams().WithClassName(class)
	return Client(t).Schema.SchemaObjectsGet(params, CreateAuth(key))
}

// GetClassWithoutAssert fetches a class without asserting on the result.
// An empty key skips authentication; otherwise the call is made with the
// given API key.
func GetClassWithoutAssert(t *testing.T, class, key string) (*models.Class, error) {
	t.Helper()
	params := schema.NewSchemaObjectsGetParams().WithClassName(class)
	var auth runtime.ClientAuthInfoWriter
	if key != "" {
		auth = CreateAuth(key)
	}
	resp, err := Client(t).Schema.SchemaObjectsGet(params, auth)
	if err != nil {
		return nil, err
	}
	return resp.Payload, nil
}

func UpdateClass(t *testing.T, class *models.Class) {
	t.Helper()
	params := schema.NewSchemaObjectsUpdateParams().
		WithObjectClass(class).WithClassName(class.Class)
	resp, err := Client(t).Schema.SchemaObjectsUpdate(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

// UpdateClassAuth issues an authenticated class-update and asserts ok.
// className is the path argument and may differ from class.Class — the
// caller controls what goes in the URL vs. the body.
func UpdateClassAuth(t *testing.T, className string, class *models.Class, key string) {
	t.Helper()
	params := schema.NewSchemaObjectsUpdateParams().
		WithClassName(className).WithObjectClass(class)
	resp, err := Client(t).Schema.SchemaObjectsUpdate(params, CreateAuth(key))
	AssertRequestOk(t, resp, err, nil)
}

// UpdateClassAuthWithReturn issues an authenticated class-update and
// returns the raw response/error. See UpdateClassAuth for the className
// vs. class.Class distinction.
func UpdateClassAuthWithReturn(t *testing.T, className string, class *models.Class, key string) (*schema.SchemaObjectsUpdateOK, error) {
	t.Helper()
	params := schema.NewSchemaObjectsUpdateParams().
		WithClassName(className).WithObjectClass(class)
	return Client(t).Schema.SchemaObjectsUpdate(params, CreateAuth(key))
}

func CreateObject(t *testing.T, object *models.Object) error {
	t.Helper()
	params := objects.NewObjectsCreateParams().WithBody(object)
	resp, err := Client(t).Objects.ObjectsCreate(params, nil)
	AssertRequestOk(t, resp, err, nil)
	return err
}

func CreateObjectWithTimeout(t *testing.T, object *models.Object, timeout time.Duration) error {
	t.Helper()
	params := objects.NewObjectsCreateParamsWithTimeout(timeout).WithBody(object)
	resp, err := Client(t).Objects.ObjectsCreate(params, nil)
	AssertRequestOk(t, resp, err, nil)
	return err
}

func CreateObjectAuth(t *testing.T, object *models.Object, key string) error {
	t.Helper()
	return CreateObjectVia(t, Client(t), object, "", key)
}

// CreateObjectVia creates object through c, so a client from NewClient picks
// the node that receives the write. An empty cl sends no consistency level.
func CreateObjectVia(t *testing.T, c *client.Weaviate, object *models.Object, cl types.ConsistencyLevel, key string) error {
	t.Helper()
	params := objects.NewObjectsCreateParams().WithBody(object)
	if cl != "" {
		cls := string(cl)
		params.WithConsistencyLevel(&cls)
	}
	_, err := c.Objects.ObjectsCreate(params, CreateAuth(key))
	return err
}

// GetObjectVia reads an object of tenant through c at consistency level cl,
// where tenant is empty for a class without tenants. At ONE, the node c talks
// to answers from its own replica when it holds one.
func GetObjectVia(t *testing.T, c *client.Weaviate, class, tenant string, id strfmt.UUID, cl types.ConsistencyLevel, key string) (*models.Object, error) {
	t.Helper()
	cls := string(cl)
	params := objects.NewObjectsClassGetParams().WithClassName(class).WithID(id).WithConsistencyLevel(&cls)
	if tenant != "" {
		params.WithTenant(&tenant)
	}
	resp, err := c.Objects.ObjectsClassGet(params, CreateAuth(key))
	if err != nil {
		return nil, err
	}
	return resp.Payload, nil
}

// WaitForClassVia polls until the local schema of the node c talks to returns
// class to a request authenticated with key. A new user, its role and a new
// class each reach a follower on their own schedule, so a 403 is retried too.
func WaitForClassVia(t *testing.T, c *client.Weaviate, class, key string) {
	t.Helper()
	waitForClassInLocalSchema(t, c, class, key, true)
}

func CreateObjectWithResponse(t *testing.T, object *models.Object) (*models.Object, error) {
	t.Helper()
	params := objects.NewObjectsCreateParams().WithBody(object)
	resp, err := Client(t).Objects.ObjectsCreate(params, nil)
	if err != nil {
		return nil, err
	}
	return resp.Payload, nil
}

func CreateObjectWithResponseAuth(t *testing.T, object *models.Object, key string) (*models.Object, error) {
	t.Helper()
	params := objects.NewObjectsCreateParams().WithBody(object)
	resp, err := Client(t).Objects.ObjectsCreate(params, CreateAuth(key))
	if err != nil {
		return nil, err
	}
	return resp.Payload, nil
}

func CreateObjectCL(t *testing.T, object *models.Object, cl types.ConsistencyLevel) error {
	t.Helper()
	cls := string(cl)
	params := objects.NewObjectsCreateParams().WithBody(object).WithConsistencyLevel(&cls)
	resp, err := Client(t).Objects.ObjectsCreate(params, nil)
	AssertRequestOk(t, resp, err, nil)
	return nil
}

func CreateObjectsBatchWithResponse(t *testing.T, objects []*models.Object) []*models.ObjectsGetResponse {
	t.Helper()
	params := batch.NewBatchObjectsCreateParams().
		WithBody(batch.BatchObjectsCreateBody{
			Objects: objects,
		})
	resp, err := Client(t).Batch.BatchObjectsCreate(params, nil)
	AssertRequestOk(t, resp, err, nil)
	CheckObjectsBatchResponse(t, resp.Payload, err)
	return resp.Payload
}

// CreateObjectsBatch creates any number of objects. It sends 1000 per request,
// so that a large import does not run into the client's timeout.
func CreateObjectsBatch(t *testing.T, objects []*models.Object) {
	t.Helper()
	require.NotEmpty(t, objects, "no objects to create")
	for chunk := range slices.Chunk(objects, 1000) {
		for _, res := range CreateObjectsBatchWithResponse(t, chunk) {
			if res.Result.Errors != nil {
				t.FailNow()
			}
		}
	}
}

func CreateObjectsBatchAuth(t *testing.T, objects []*models.Object, key string) {
	t.Helper()
	params := batch.NewBatchObjectsCreateParams().
		WithBody(batch.BatchObjectsCreateBody{
			Objects: objects,
		})
	resp, err := Client(t).Batch.BatchObjectsCreate(params, CreateAuth(key))
	AssertRequestOk(t, resp, err, nil)
	CheckObjectsBatchResponse(t, resp.Payload, err)
}

func CreateObjectsBatchCL(t *testing.T, objects []*models.Object, cl types.ConsistencyLevel) {
	cls := string(cl)
	params := batch.NewBatchObjectsCreateParams().
		WithBody(batch.BatchObjectsCreateBody{
			Objects: objects,
		}).WithConsistencyLevel(&cls)
	resp, err := Client(t).Batch.BatchObjectsCreate(params, nil)
	AssertRequestOk(t, resp, err, nil)
	CheckObjectsBatchResponse(t, resp.Payload, err)
}

func CheckObjectsBatchResponse(t *testing.T, resp []*models.ObjectsGetResponse, err error) {
	t.Helper()
	AssertRequestOk(t, resp, err, nil)
	for _, elem := range resp {
		if !assert.Nil(t, elem.Result.Errors) {
			t.Logf("expected nil, got: %v",
				elem.Result.Errors.Error[0].Message)
		}
	}
}

func UpdateObjectWithResponse(t *testing.T, object *models.Object) (*models.Object, error) {
	t.Helper()
	params := objects.NewObjectsUpdateParams().WithID(object.ID).WithBody(object)
	resp, err := Client(t).Objects.ObjectsUpdate(params, nil)
	AssertRequestOk(t, resp, err, nil)
	if err != nil {
		return nil, err
	}
	return resp.Payload, err
}

func UpdateObject(t *testing.T, object *models.Object) error {
	t.Helper()
	_, err := UpdateObjectWithResponse(t, object)
	return err
}

func UpdateObjectCL(t *testing.T, object *models.Object, cl types.ConsistencyLevel) error {
	t.Helper()
	cls := string(cl)
	params := objects.NewObjectsClassPutParams().WithClassName(object.Class).
		WithID(object.ID).WithBody(object).WithConsistencyLevel(&cls)
	resp, err := Client(t).Objects.ObjectsClassPut(params, nil)
	AssertRequestOk(t, resp, err, nil)
	return err
}

func PatchObject(t *testing.T, object *models.Object) error {
	t.Helper()
	params := objects.NewObjectsPatchParams().WithID(object.ID).WithBody(object)
	resp, err := Client(t).Objects.ObjectsPatch(params, nil)
	AssertRequestOk(t, resp, err, nil)
	return err
}

func PatchObjectCL(t *testing.T, object *models.Object, cl types.ConsistencyLevel) error {
	t.Helper()
	cls := string(cl)
	params := objects.NewObjectsClassPatchParams().
		WithClassName(object.Class).
		WithID(object.ID).
		WithBody(object).
		WithConsistencyLevel(&cls)
	resp, err := Client(t).Objects.ObjectsClassPatch(params, nil)
	AssertRequestOk(t, resp, err, nil)
	return err
}

func HeadObject(t *testing.T, id strfmt.UUID) error {
	t.Helper()
	params := objects.NewObjectsHeadParams().WithID(id)
	resp, err := Client(t).Objects.ObjectsHead(params, nil)
	AssertRequestOk(t, resp, err, nil)
	return err
}

func ValidateObject(t *testing.T, object *models.Object) error {
	t.Helper()
	params := objects.NewObjectsValidateParams().WithBody(object)
	resp, err := Client(t).Objects.ObjectsValidate(params, nil)
	AssertRequestOk(t, resp, err, nil)
	return err
}

func DeleteClass(t *testing.T, class string) {
	t.Helper()
	delParams := schema.NewSchemaObjectsDeleteParams().WithClassName(class)
	delRes, err := Client(t).Schema.SchemaObjectsDelete(delParams, nil)
	AssertRequestOk(t, delRes, err, nil)
}

func DeleteClassWithAuthz(t *testing.T, class string, authInfo runtime.ClientAuthInfoWriter) {
	t.Helper()
	delParams := schema.NewSchemaObjectsDeleteParams().WithClassName(class)
	delRes, err := Client(t).Schema.SchemaObjectsDelete(delParams, authInfo)
	AssertRequestOk(t, delRes, err, nil)
}

func DeleteClassAuth(t *testing.T, class string, key string) {
	t.Helper()
	delParams := schema.NewSchemaObjectsDeleteParams().WithClassName(class)
	delRes, err := Client(t).Schema.SchemaObjectsDelete(delParams, CreateAuth(key))
	AssertRequestOk(t, delRes, err, nil)
}

// DeleteClassWithoutAssert deletes a class without asserting on the
// result. Use it for best-effort cleanup where the class may already
// have been removed by another path (e.g. a cascading namespace delete).
func DeleteClassWithoutAssert(t *testing.T, class, key string) {
	t.Helper()
	params := schema.NewSchemaObjectsDeleteParams().WithClassName(class)
	var auth runtime.ClientAuthInfoWriter
	if key != "" {
		auth = CreateAuth(key)
	}
	_, _ = Client(t).Schema.SchemaObjectsDelete(params, auth)
}

// DeleteAllClasses empties the schema, for tests that share a cluster.
func DeleteAllClasses(t *testing.T) {
	t.Helper()
	resp, err := Client(t).Schema.SchemaDump(schema.NewSchemaDumpParams(), nil)
	require.NoError(t, err)
	for _, class := range resp.Payload.Classes {
		DeleteClass(t, class.Class)
	}

	// A delete returns on leader apply, and the collection limit counts the
	// contacted node's own schema.
	local := false
	params := schema.NewSchemaDumpParams().WithConsistency(&local)
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		resp, err := Client(t).Schema.SchemaDump(params, nil)
		require.NoError(ct, err)
		assert.Empty(ct, resp.Payload.Classes)
	}, 30*time.Second, 50*time.Millisecond, "deleted classes still in the local schema")
}

// DeleteClassEventually retries the class delete until the schema no longer reports it, for teardowns that may race a node restart.
func DeleteClassEventually(t *testing.T, class, uri string) {
	t.Helper()
	c := NewClient(t, uri)
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		delParams := schema.NewSchemaObjectsDeleteParams().WithClassName(class)
		_, delErr := c.Schema.SchemaObjectsDelete(delParams, nil)
		getParams := schema.NewSchemaObjectsGetParams().WithClassName(class)
		_, getErr := c.Schema.SchemaObjectsGet(getParams, nil)
		var notFound *schema.SchemaObjectsGetNotFound
		assert.True(ct, errors.As(getErr, &notFound),
			"class %s still present (delete err: %v, get err: %v)", class, delErr, getErr)
	}, 60*time.Second, time.Second)
}

// DeleteClassAuthWithReturn issues an authenticated class-delete and
// returns the raw error so callers can assert on rejection (e.g. malformed
// namespace prefix in the URL).
func DeleteClassAuthWithReturn(t *testing.T, class string, key string) error {
	t.Helper()
	delParams := schema.NewSchemaObjectsDeleteParams().WithClassName(class)
	_, err := Client(t).Schema.SchemaObjectsDelete(delParams, CreateAuth(key))
	return err
}

func DeleteObject(t *testing.T, object *models.Object) {
	t.Helper()
	params := objects.NewObjectsClassDeleteParams().
		WithClassName(object.Class).WithID(object.ID)
	resp, err := Client(t).Objects.ObjectsClassDelete(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

func DeleteObjectCL(t *testing.T, class string, id strfmt.UUID, cl types.ConsistencyLevel) {
	cls := string(cl)
	params := objects.NewObjectsClassDeleteParams().
		WithClassName(class).WithID(id).WithConsistencyLevel(&cls)
	resp, err := Client(t).Objects.ObjectsClassDelete(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

func DeleteObjectsBatchWithResponse(t *testing.T, body *models.BatchDelete, cl types.ConsistencyLevel) *models.BatchDeleteResponse {
	t.Helper()
	cls := string(cl)
	params := batch.NewBatchObjectsDeleteParams().WithBody(body).WithConsistencyLevel(&cls)
	resp, err := Client(t).Batch.BatchObjectsDelete(params, nil)
	AssertRequestOk(t, resp, err, nil)
	return resp.GetPayload()
}

func DeleteObjectsBatch(t *testing.T, body *models.BatchDelete, cl types.ConsistencyLevel) {
	t.Helper()
	DeleteObjectsBatchWithResponse(t, body, cl)
}

func DeleteTenantObjectsBatch(t *testing.T, body *models.BatchDelete,
	tenant string,
) (*models.BatchDeleteResponse, error) {
	t.Helper()
	params := batch.NewBatchObjectsDeleteParams().
		WithBody(body).WithTenant(&tenant)
	resp, err := Client(t).Batch.BatchObjectsDelete(params, nil)
	if err != nil {
		return nil, err
	}
	return resp.Payload, nil
}

func DeleteTenantObjectsBatchCL(t *testing.T, body *models.BatchDelete,
	tenant string, cl types.ConsistencyLevel,
) (*models.BatchDeleteResponse, error) {
	cls := string(cl)
	params := batch.NewBatchObjectsDeleteParams().
		WithBody(body).WithTenant(&tenant).WithConsistencyLevel(&cls)
	resp, err := Client(t).Batch.BatchObjectsDelete(params, nil)
	if err != nil {
		return nil, err
	}
	return resp.Payload, nil
}

func AddReferences(t *testing.T, refs []*models.BatchReference) ([]*models.BatchReferenceResponse, error) {
	t.Helper()
	params := batch.NewBatchReferencesCreateParams().WithBody(refs)
	resp, err := Client(t).Batch.BatchReferencesCreate(params, nil)
	if err != nil {
		return nil, err
	}
	return resp.Payload, nil
}

func AddReferencesCL(t *testing.T, refs []*models.BatchReference, cl types.ConsistencyLevel) ([]*models.BatchReferenceResponse, error) {
	t.Helper()
	cls := string(cl)
	params := batch.NewBatchReferencesCreateParams().WithBody(refs).WithConsistencyLevel(&cls)
	resp, err := Client(t).Batch.BatchReferencesCreate(params, nil)
	if err != nil {
		return nil, err
	}
	return resp.Payload, nil
}

func CheckReferencesBatchResponse(t *testing.T, resp []*models.BatchReferenceResponse, err error) {
	t.Helper()
	AssertRequestOk(t, resp, err, nil)
	for _, elem := range resp {
		if !assert.Nil(t, elem.Result.Errors) {
			t.Logf("expected nil, got: %v", elem.Result.Errors.Error[0].Message)
		}
	}
}

func AddReference(t *testing.T, object *models.Object, ref *models.SingleRef, prop string) {
	t.Helper()
	params := objects.NewObjectsClassReferencesCreateParams().
		WithClassName(object.Class).WithID(object.ID).WithBody(ref).WithPropertyName(prop)
	resp, err := Client(t).Objects.ObjectsClassReferencesCreate(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

func AddReferenceReturn(t *testing.T, ref *models.SingleRef, id strfmt.UUID, class, prop, tenant string, auth runtime.ClientAuthInfoWriter) (*objects.ObjectsClassReferencesCreateOK, error) {
	t.Helper()
	params := objects.NewObjectsClassReferencesCreateParams().
		WithClassName(class).WithID(id).WithBody(ref).WithPropertyName(prop)
	if tenant != "" {
		params.WithTenant(&tenant)
	}
	return Client(t).Objects.ObjectsClassReferencesCreate(params, auth)
}

func ReplaceReferencesReturn(t *testing.T, refs []*models.SingleRef, id strfmt.UUID, class, prop, tenant string, auth runtime.ClientAuthInfoWriter) (*objects.ObjectsClassReferencesPutOK, error) {
	t.Helper()
	params := objects.NewObjectsClassReferencesPutParams().
		WithClassName(class).WithID(id).WithBody(refs).WithPropertyName(prop)
	if tenant != "" {
		params.WithTenant(&tenant)
	}
	return Client(t).Objects.ObjectsClassReferencesPut(params, auth)
}

func DeleteReferenceReturn(t *testing.T, ref *models.SingleRef, id strfmt.UUID, class, prop, tenant string, auth runtime.ClientAuthInfoWriter) (*objects.ObjectsClassReferencesDeleteNoContent, error) {
	t.Helper()
	params := objects.NewObjectsClassReferencesDeleteParams().
		WithClassName(class).WithID(id).WithBody(ref).WithPropertyName(prop)
	if tenant != "" {
		params.WithTenant(&tenant)
	}
	return Client(t).Objects.ObjectsClassReferencesDelete(params, auth)
}

func AddReferenceTenant(t *testing.T, object *models.Object, ref *models.SingleRef, prop string, tenant string) {
	t.Helper()
	params := objects.NewObjectsClassReferencesCreateParams().
		WithClassName(object.Class).WithID(object.ID).WithBody(ref).WithPropertyName(prop).WithTenant(&tenant)
	resp, err := Client(t).Objects.ObjectsClassReferencesCreate(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

func DeleteReference(t *testing.T, object *models.Object, ref *models.SingleRef, prop string) {
	t.Helper()
	params := objects.NewObjectsClassReferencesDeleteParams().
		WithClassName(object.Class).WithID(object.ID).WithBody(ref).WithPropertyName(prop)
	resp, err := Client(t).Objects.ObjectsClassReferencesDelete(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

func DeleteReferenceTenant(t *testing.T, object *models.Object, ref *models.SingleRef, prop string, tenant string) {
	t.Helper()
	params := objects.NewObjectsClassReferencesDeleteParams().
		WithClassName(object.Class).WithID(object.ID).WithBody(ref).WithPropertyName(prop).WithTenant(&tenant)
	resp, err := Client(t).Objects.ObjectsClassReferencesDelete(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

func UpdateReferenceTenant(t *testing.T, object *models.Object, ref models.MultipleRef, prop string, tenant string) {
	t.Helper()
	params := objects.NewObjectsClassReferencesPutParams().
		WithClassName(object.Class).WithID(object.ID).WithBody(ref).WithPropertyName(prop).WithTenant(&tenant)
	resp, err := Client(t).Objects.ObjectsClassReferencesPut(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

func CreateTenants(t *testing.T, class string, tenants []*models.Tenant) {
	t.Helper()
	params := schema.NewTenantsCreateParams().WithClassName(class).WithBody(tenants)
	resp, err := Client(t).Schema.TenantsCreate(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

func CreateTenantsAuth(t *testing.T, class string, tenants []*models.Tenant, key string) {
	t.Helper()
	params := schema.NewTenantsCreateParams().WithClassName(class).WithBody(tenants)
	resp, err := Client(t).Schema.TenantsCreate(params, CreateAuth(key))
	AssertRequestOk(t, resp, err, nil)
}

func UpdateTenants(t *testing.T, class string, tenants []*models.Tenant) {
	t.Helper()
	params := schema.NewTenantsUpdateParams().WithClassName(class).WithBody(tenants)
	resp, err := Client(t).Schema.TenantsUpdate(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

// SetTenantsStatus sets each named tenant to status and waits until all report
// it. COLD and HOT also accept their INACTIVE and ACTIVE aliases.
func SetTenantsStatus(t *testing.T, class string, names []string, status string) {
	t.Helper()
	updates := make([]*models.Tenant, len(names))
	for i, name := range names {
		updates[i] = &models.Tenant{Name: name, ActivityStatus: status}
	}
	UpdateTenants(t, class, updates)

	wanted := map[string]bool{status: true}
	switch status {
	case models.TenantActivityStatusCOLD:
		wanted[models.TenantActivityStatusINACTIVE] = true
	case models.TenantActivityStatusHOT:
		wanted[models.TenantActivityStatusACTIVE] = true
	}
	require.Eventually(t, func() bool {
		got, err := GetTenants(t, class)
		if err != nil {
			return false
		}
		pending := len(names)
		for _, tenant := range got.Payload {
			for _, name := range names {
				if tenant.Name == name && wanted[tenant.ActivityStatus] {
					pending--
				}
			}
		}
		return pending == 0
	}, 2*time.Minute, 200*time.Millisecond, "tenants %v should report activity status %q", names, status)
}

func UpdateTenantsWithAuthz(t *testing.T, class string, tenants []*models.Tenant, authInfo runtime.ClientAuthInfoWriter) {
	t.Helper()
	params := schema.NewTenantsUpdateParams().WithClassName(class).WithBody(tenants)
	resp, err := Client(t).Schema.TenantsUpdate(params, authInfo)
	AssertRequestOk(t, resp, err, nil)
}

func ActivateTenants(t *testing.T, class string, tenants []string) {
	t.Helper()
	ts := make([]*models.Tenant, len(tenants))
	for i, tenant := range tenants {
		ts[i] = &models.Tenant{Name: tenant, ActivityStatus: models.TenantActivityStatusACTIVE}
	}
	params := schema.NewTenantsUpdateParams().WithClassName(class).WithBody(ts)
	resp, err := Client(t).Schema.TenantsUpdate(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

func DeactivateTenants(t *testing.T, class string, tenants []string) {
	t.Helper()
	ts := make([]*models.Tenant, len(tenants))
	for i, tenant := range tenants {
		ts[i] = &models.Tenant{Name: tenant, ActivityStatus: models.TenantActivityStatusINACTIVE}
	}
	params := schema.NewTenantsUpdateParams().WithClassName(class).WithBody(ts)
	resp, err := Client(t).Schema.TenantsUpdate(params, nil)
	AssertRequestOk(t, resp, err, nil)
}

func CreateTenantsReturnError(t *testing.T, class string, tenants []*models.Tenant) error {
	t.Helper()
	params := schema.NewTenantsCreateParams().WithClassName(class).WithBody(tenants)
	_, err := Client(t).Schema.TenantsCreate(params, nil)
	return err
}

func UpdateTenantsReturnError(t *testing.T, class string, tenants []*models.Tenant) error {
	t.Helper()
	params := schema.NewTenantsUpdateParams().WithClassName(class).WithBody(tenants)
	_, err := Client(t).Schema.TenantsUpdate(params, nil)
	return err
}

func GetTenants(t *testing.T, class string) (*schema.TenantsGetOK, error) {
	t.Helper()
	params := schema.NewTenantsGetParams().WithClassName(class)
	resp, err := Client(t).Schema.TenantsGet(params, nil)
	return resp, err
}

func GetTenantsWithAuthz(t *testing.T, class string, authInfo runtime.ClientAuthInfoWriter) (*schema.TenantsGetOK, error) {
	t.Helper()
	params := schema.NewTenantsGetParams().WithClassName(class)
	resp, err := Client(t).Schema.TenantsGet(params, authInfo)
	return resp, err
}

func GetTenantsWithNames(t *testing.T, class string, names []string) (*schema.TenantsGetOK, error) {
	t.Helper()
	params := schema.NewTenantsGetParams().WithClassName(class).WithNames(names)
	resp, err := Client(t).Schema.TenantsGet(params, nil)
	return resp, err
}

func GetOneTenant(t *testing.T, class, tenant string) (*schema.TenantsGetOneOK, error) {
	t.Helper()
	params := schema.NewTenantsGetOneParams().WithClassName(class).WithTenantName(tenant)
	resp, err := Client(t).Schema.TenantsGetOne(params, nil)
	return resp, err
}

func GetTenantsGRPC(t *testing.T, class string) (*pb.TenantsGetReply, error) {
	t.Helper()
	return ClientGRPC(t).TenantsGet(context.TODO(), &pb.TenantsGetRequest{Collection: class})
}

func TenantExists(t *testing.T, class string, tenant string) (*schema.TenantExistsOK, error) {
	params := schema.NewTenantExistsParams().WithClassName(class).WithTenantName(tenant)
	resp, err := Client(t).Schema.TenantExists(params, nil)
	return resp, err
}

func DeleteTenants(t *testing.T, class string, tenants []string) error {
	t.Helper()
	params := schema.NewTenantsDeleteParams().WithClassName(class).WithTenants(tenants)
	_, err := Client(t).Schema.TenantsDelete(params, nil)
	return err
}

func DeleteTenantsWithContext(t *testing.T, ctx context.Context, class string, tenants []string) error {
	t.Helper()
	params := schema.NewTenantsDeleteParams().WithContext(ctx).WithClassName(class).WithTenants(tenants)
	_, err := Client(t).Schema.TenantsDelete(params, nil)
	return err
}

func NewBeacon(className string, id strfmt.UUID) strfmt.URI {
	return crossref.New("localhost", className, id).SingleRef().Beacon
}

func GetMeta(t *testing.T) *models.Meta {
	t.Helper()
	params := meta.NewMetaGetParams()
	resp, err := Client(t).Meta.MetaGet(params, nil)
	AssertRequestOk(t, resp, err, nil)
	return resp.Payload
}

func ObjectContentsProp(contents string) map[string]interface{} {
	props := map[string]interface{}{}
	props["contents"] = contents
	return props
}

func CreateAlias(t *testing.T, alias *models.Alias) {
	CreateAliasWithAuthz(t, alias, nil)
}

func CreateAliasWithReturn(t *testing.T, alias *models.Alias) (*schema.AliasesCreateOK, error) {
	t.Helper()
	params := schema.NewAliasesCreateParams().WithBody(alias)
	resp, err := Client(t).Schema.AliasesCreate(params, nil)
	return resp, err
}

func CreateAliasWithAuthz(t *testing.T, alias *models.Alias, authInfo runtime.ClientAuthInfoWriter) {
	t.Helper()
	params := schema.NewAliasesCreateParams().WithBody(alias)
	// Retry while the target class replicates to the contacted node: the
	// alias-create's "target class exists" check reads local schema and can
	// briefly 422. Nothing is created on that failure, so retrying is safe.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := Client(t).Schema.AliasesCreate(params, authInfo)
		assert.NoError(c, err)
	}, 10*time.Second, 50*time.Millisecond, "alias %q create kept failing while target class replicated", alias.Alias)
}

func CreateAliasAuth(t *testing.T, alias *models.Alias, key string) {
	t.Helper()
	CreateAliasWithAuthz(t, alias, CreateAuth(key))
}

// CreateAliasAuthWithReturn issues an authenticated alias-create and
// returns the raw response/error so the caller can assert on rejection
// paths.
func CreateAliasAuthWithReturn(t *testing.T, alias *models.Alias, key string) (*schema.AliasesCreateOK, error) {
	t.Helper()
	params := schema.NewAliasesCreateParams().WithBody(alias)
	return Client(t).Schema.AliasesCreate(params, CreateAuth(key))
}

func GetAliases(t *testing.T, className *string) *models.AliasResponse {
	return GetAliasesWithAuthz(t, className, nil)
}

func GetAliasesWithAuthz(t *testing.T, className *string, authInfo runtime.ClientAuthInfoWriter) *models.AliasResponse {
	t.Helper()
	params := schema.NewAliasesGetParams().WithClass(className)
	resp, err := Client(t).Schema.AliasesGet(params, authInfo)
	AssertRequestOk(t, resp, err, nil)
	return resp.GetPayload()
}

func GetAlias(t *testing.T, aliasName string) *models.Alias {
	return GetAliasWithAuthz(t, aliasName, nil)
}

func GetAliasNotFound(t *testing.T, aliasName string) *models.Alias {
	return GetAliasWithAuthzNotFound(t, aliasName, nil)
}

func GetAliasWithAuthz(t *testing.T, aliasName string, authInfo runtime.ClientAuthInfoWriter) *models.Alias {
	t.Helper()
	params := schema.NewAliasesGetAliasParams().WithAliasName(aliasName)
	resp, err := Client(t).Schema.AliasesGetAlias(params, authInfo)
	AssertRequestOk(t, resp, err, nil)
	return resp.GetPayload()
}

func GetAliasWithAuthzNotFound(t *testing.T, aliasName string, authInfo runtime.ClientAuthInfoWriter) *models.Alias {
	t.Helper()
	params := schema.NewAliasesGetAliasParams().WithAliasName(aliasName)
	resp, err := Client(t).Schema.AliasesGetAlias(params, authInfo)
	AssertRequestFail(t, resp, err, nil)
	return nil
}

// GetAliasAuthWithReturn issues an authenticated alias-get and returns
// the raw response/error so the caller can assert on rejection paths
// (e.g. malformed namespace prefix).
func GetAliasAuthWithReturn(t *testing.T, aliasName, key string) (*schema.AliasesGetAliasOK, error) {
	t.Helper()
	params := schema.NewAliasesGetAliasParams().WithAliasName(aliasName)
	return Client(t).Schema.AliasesGetAlias(params, CreateAuth(key))
}

// GetAliasesAuthWithReturn issues an authenticated alias-list and returns
// the raw response/error so the caller can assert on rejection paths
// (e.g. malformed namespace prefix on the class filter).
func GetAliasesAuthWithReturn(t *testing.T, className *string, key string) (*schema.AliasesGetOK, error) {
	t.Helper()
	params := schema.NewAliasesGetParams().WithClass(className)
	return Client(t).Schema.AliasesGet(params, CreateAuth(key))
}

func UpdateAlias(t *testing.T, aliasName, targetClassName string) {
	UpdateAliasWithAuthz(t, aliasName, targetClassName, nil)
}

func UpdateAliasWithReturn(t *testing.T, aliasName, targetClassName string) (*schema.AliasesUpdateOK, error) {
	t.Helper()
	params := schema.NewAliasesUpdateParams().WithAliasName(aliasName).WithBody(schema.AliasesUpdateBody{Class: targetClassName})
	resp, err := Client(t).Schema.AliasesUpdate(params, nil)
	return resp, err
}

func UpdateAliasWithAuthz(t *testing.T, aliasName, targetClassName string, authInfo runtime.ClientAuthInfoWriter) {
	t.Helper()
	params := schema.NewAliasesUpdateParams().WithAliasName(aliasName).WithBody(schema.AliasesUpdateBody{Class: targetClassName})
	resp, err := Client(t).Schema.AliasesUpdate(params, authInfo)
	AssertRequestOk(t, resp, err, nil)
}

// UpdateAliasAuthWithReturn issues an authenticated alias-update and
// returns the raw response/error so the caller can assert on rejection
// paths (e.g. malformed namespace prefix).
func UpdateAliasAuthWithReturn(t *testing.T, aliasName, targetClassName, key string) (*schema.AliasesUpdateOK, error) {
	t.Helper()
	params := schema.NewAliasesUpdateParams().WithAliasName(aliasName).WithBody(schema.AliasesUpdateBody{Class: targetClassName})
	return Client(t).Schema.AliasesUpdate(params, CreateAuth(key))
}

func DeleteAlias(t *testing.T, aliasName string) {
	DeleteAliasWithAuthz(t, aliasName, nil)
}

func DeleteAliasWithReturn(t *testing.T, aliasName string) (*schema.AliasesDeleteNoContent, error) {
	t.Helper()
	params := schema.NewAliasesDeleteParams().WithAliasName(aliasName)
	resp, err := Client(t).Schema.AliasesDelete(params, nil)
	return resp, err
}

// DeleteAliasAuthWithReturn issues an authenticated alias-delete and
// returns the raw response/error so the caller can assert on rejection
// paths (e.g. malformed namespace prefix).
func DeleteAliasAuthWithReturn(t *testing.T, aliasName, key string) (*schema.AliasesDeleteNoContent, error) {
	t.Helper()
	params := schema.NewAliasesDeleteParams().WithAliasName(aliasName)
	return Client(t).Schema.AliasesDelete(params, CreateAuth(key))
}

func DeleteAliasWithAuthz(t *testing.T, aliasName string, authInfo runtime.ClientAuthInfoWriter) {
	t.Helper()
	params := schema.NewAliasesDeleteParams().WithAliasName(aliasName)
	resp, err := Client(t).Schema.AliasesDelete(params, authInfo)
	AssertRequestOk(t, resp, err, nil)
}
