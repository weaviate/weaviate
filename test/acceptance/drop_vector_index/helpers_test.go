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

package drop_vector_index

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiclient "github.com/weaviate/weaviate/client"
	"github.com/weaviate/weaviate/client/distributed_tasks"
	"github.com/weaviate/weaviate/client/nodes"
	clobjects "github.com/weaviate/weaviate/client/objects"
	clschema "github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	graphqlhelper "github.com/weaviate/weaviate/test/helper/graphql"
)

// finalizeTimeout bounds the wait for the VectorConfig entry to disappear;
// the drop task polls on a 30s ticker, so completion lands within a few ticks.
const finalizeTimeout = 3 * time.Minute

func noneVectorConfig() models.VectorConfig {
	return models.VectorConfig{
		Vectorizer:      map[string]any{"none": map[string]any{}},
		VectorIndexType: "hnsw",
	}
}

func randVec(dim int, seed float32) []float32 {
	v := make([]float32, dim)
	for i := range v {
		v[i] = seed + float32(i)*0.001
	}
	return v
}

func vecDim(t *testing.T, v models.Vector) int {
	t.Helper()
	switch vec := v.(type) {
	case []interface{}:
		return len(vec)
	case []float32:
		return len(vec)
	default:
		t.Fatalf("unexpected vector type %T", v)
		return 0
	}
}

func dropTargetVector(t *testing.T, className, targetVector string) {
	t.Helper()
	// With ASYNC_INDEXING a drop issued straight after a batch races the
	// indexing still creating the artifacts it must remove. Here rather than at
	// the insert sites, so every drop is covered.
	waitForVectorIndexing(t, className)
	_, err := helper.Client(t).Schema.SchemaObjectsVectorsDelete(
		clschema.NewSchemaObjectsVectorsDeleteParams().
			WithClassName(className).WithVectorIndexName(targetVector), nil)
	require.NoError(t, err)
}

// getClassErr fetches the class without touching the outer *testing.T, so it
// is safe inside EventuallyWithT conditions (a require on the outer t there
// runs Goexit in the condition goroutine: the parent test is marked failed
// but the poll reports success and the test keeps running on broken state).
// eventuallyTargetVectorRemoved waits for the full drop lifecycle: the entry
// must disappear from the schema entirely.
func eventuallyTargetVectorRemoved(t *testing.T, className, targetVector string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, err := helper.GetClassWithoutAssert(t, className, "")
		if !assert.NoError(collect, err) {
			return
		}
		_, present := got.VectorConfig[targetVector]
		assert.False(collect, present, "vector entry should be removed from the schema after cleanup")
	}, finalizeTimeout, time.Second)
}

func listAllObjectsWithVectors(t *testing.T, className string) []*models.Object {
	t.Helper()
	return listObjectsWithVectors(t, className, "", 100)
}

func listObjectsWithVectors(t *testing.T, className, tenant string, limit int64) []*models.Object {
	t.Helper()
	objs, err := listObjectsWithVectorsErr(className, tenant, limit)
	require.NoError(t, err)
	return objs
}

// listObjectsWithVectorsErr is the outer-t-free variant for EventuallyWithT
// conditions (see getClassErr).
func listObjectsWithVectorsErr(className, tenant string, limit int64) ([]*models.Object, error) {
	return listObjectsWithVectorsFrom(helper.Client(nil), className, tenant, limit)
}

// listObjectsWithVectorsFrom lists through the given client, so a test can read
// from one specific node.
func listObjectsWithVectorsFrom(
	client *apiclient.Weaviate, className, tenant string, limit int64,
) ([]*models.Object, error) {
	include := "vector"
	params := clobjects.NewObjectsListParams().WithClass(&className).WithLimit(&limit).WithInclude(&include)
	if tenant != "" {
		params.WithTenant(&tenant)
	}
	resp, err := client.Objects.ObjectsList(params, nil)
	if err != nil {
		return nil, err
	}
	return resp.Payload.Objects, nil
}

func nearVectorResults(t *testing.T, className, targetVector string, vector []float32, limit int) int {
	t.Helper()
	return nearVectorTenantResults(t, className, "", targetVector, vector, limit)
}

func nearVectorTenantResults(t *testing.T, className, tenant, targetVector string, vector []float32, limit int) int {
	t.Helper()
	// A vector search only finds what the index already holds. With
	// ASYNC_INDEXING the batch returns before that is true, so every count
	// asserted here would otherwise read 0. Same reason as in dropTargetVector.
	waitForVectorIndexing(t, className)
	resp := graphqlhelper.QueryGraphQLOrFatal(t, nil, "", nearVectorQuery(className, tenant, targetVector, vector, limit), nil)
	require.Empty(t, resp.Errors)
	get := resp.Data["Get"].(map[string]interface{})
	results := get[className].([]interface{})
	return len(results)
}

// nearVectorErrors runs the search expecting a resolver error.
func nearVectorErrors(t *testing.T, className, targetVector string, vector []float32) []*models.GraphQLError {
	t.Helper()
	return nearVectorTenantErrors(t, className, "", targetVector, vector)
}

func nearVectorTenantErrors(t *testing.T, className, tenant, targetVector string, vector []float32) []*models.GraphQLError {
	t.Helper()
	return graphqlhelper.ErrorGraphQL(t, nil, nearVectorQuery(className, tenant, targetVector, vector, 1))
}

func nearVectorQuery(className, tenant, targetVector string, vector []float32, limit int) string {
	vec, _ := json.Marshal(vector)
	tenantArg := ""
	if tenant != "" {
		tenantArg = fmt.Sprintf("tenant: %q, ", tenant)
	}
	return fmt.Sprintf(`{ Get { %s(%snearVector: {vector: %s, targetVectors: [%q]}, limit: %d) { _additional { id } } } }`,
		className, tenantArg, vec, targetVector, limit)
}

// weaviateNodeURIs returns the REST URIs of all weaviate nodes in the compose
// (single-node composes have just weaviate-0).
func weaviateNodeURIs(compose *docker.DockerCompose) []string {
	var uris []string
	for n := 1; n <= 3; n++ {
		if c := compose.GetWeaviateNode(n); c != nil {
			uris = append(uris, c.URI())
		}
	}
	return uris
}

// batchItemError flattens a batch item's errors ("" = success).
func batchItemError(item *models.ObjectsGetResponse) string {
	if item == nil || item.Result == nil || item.Result.Errors == nil {
		return ""
	}
	var text string
	for _, e := range item.Result.Errors.Error {
		if e != nil {
			text += e.Message + " "
		}
	}
	return text
}

// errorResponseText flattens a go-swagger error into searchable text (Error()
// prints payload pointers).
func errorResponseText(err error) string {
	text := err.Error()
	if p, ok := err.(interface{ GetPayload() *models.ErrorResponse }); ok && p.GetPayload() != nil {
		for _, item := range p.GetPayload().Error {
			if item != nil {
				text += " " + item.Message
			}
		}
	}
	if p, ok := err.(interface {
		GetPayload() *models.RestrictionViolationResponse
	}); ok && p.GetPayload() != nil {
		text += " " + p.GetPayload().Message
		for _, item := range p.GetPayload().Error {
			if item != nil {
				text += " " + item.Message
			}
		}
	}
	return text
}

func listTenantObjectsWithVectors(t *testing.T, className, tenant string) []*models.Object {
	t.Helper()
	return listObjectsWithVectors(t, className, tenant, 100)
}

// dropTask is the part of a recorded drop-vector cleanup task the tests read.
type dropTask struct {
	status string
	// verifyOnly marks a round that strips nothing.
	verifyOnly bool
}

// dropTasksErr returns every recorded drop-vector cleanup task of className
// keyed by ID, active or terminal. Records outlive their round (they are the
// resume and coverage-inheritance anchors), so a round that started and
// finished between two calls still shows up here.
func dropTasksErr(className string) (map[string]dropTask, error) {
	resp, err := helper.Client(nil).DistributedTasks.DistributedTasksGet(
		distributed_tasks.NewDistributedTasksGetParams(), nil)
	if err != nil {
		return nil, err
	}
	tasks := map[string]dropTask{}
	for _, task := range resp.Payload["drop-vector-index"] {
		payload, _ := task.Payload.(map[string]any)
		collection, ok := payload["collection"].(string)
		if !ok {
			return nil, fmt.Errorf("drop task %s names no collection in its payload: %v", task.ID, task.Payload)
		}
		if collection != className {
			continue
		}
		verifyOnly, _ := payload["verifyOnly"].(bool)
		tasks[task.ID] = dropTask{status: task.Status, verifyOnly: verifyOnly}
	}
	return tasks, nil
}

// waitForNoActiveDropTask waits until className has no active drop-vector
// cleanup task.
// A tenant's coverage is recorded only when its cleaning ROUND completes:
// deactivating it while the round still runs — possible even after its
// objects already read as stripped, since unit completion lags by up to a
// poll tick — aborts the round and loses the coverage until the tenant's
// next activation. Tests that re-cool a tenant and expect its coverage to
// survive must pass this barrier first.
func waitForNoActiveDropTask(t *testing.T, className string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		tasks, err := dropTasksErr(className)
		if !assert.NoError(collect, err) {
			return
		}
		for id, task := range tasks {
			switch task.status {
			case "FINISHED", "FAILED", "CANCELLED":
			default:
				assert.Failf(collect, "drop task still active", "task %s status %s", id, task.status)
			}
		}
	}, time.Minute, 500*time.Millisecond)
}

// setTenantStatusEventually retries a tenant status change through transient
// rejections (leadership changes, other guards). Drop-vector cleanups no
// longer block tenant mutations, so for them a plain update works too.
func setTenantStatusEventually(t *testing.T, className, tenant, status string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		err := helper.UpdateTenantsReturnError(t, className, []*models.Tenant{
			{Name: tenant, ActivityStatus: status},
		})
		assert.NoError(collect, err)
	}, 3*time.Minute, 500*time.Millisecond, "set %s to %s", tenant, status)
}

// requireTenantStripped waits until every one of the tenant's count objects no
// longer carries targetVector.
func requireTenantStripped(t *testing.T, className, tenant, targetVector string, count int) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		objs, err := listObjectsWithVectorsErr(className, tenant, 100)
		if !assert.NoError(collect, err) {
			return
		}
		if !assert.Len(collect, objs, count) {
			return
		}
		for _, obj := range objs {
			assert.NotContains(collect, obj.Vectors, targetVector)
		}
	}, finalizeTimeout, time.Second, "tenant %s stripped of %s", tenant, targetVector)
}

// createMTDropClass creates the standard two-named-vector multi-tenant class
// used by the tenant-lifecycle journeys, plus its tenants.
func createMTDropClass(t *testing.T, className, dropped, sibling string, tenantNames ...string) {
	t.Helper()
	cls := &models.Class{
		Class: className,
		Properties: []*models.Property{
			{Name: "name", DataType: []string{schema.DataTypeText.String()}},
		},
		MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
		VectorConfig: map[string]models.VectorConfig{
			dropped: noneVectorConfig(), sibling: noneVectorConfig(),
		},
	}
	_, err := helper.Client(t).Schema.SchemaObjectsCreate(
		clschema.NewSchemaObjectsCreateParams().WithObjectClass(cls), nil)
	require.NoError(t, err)
	tenants := make([]*models.Tenant, len(tenantNames))
	for i, name := range tenantNames {
		tenants[i] = &models.Tenant{Name: name}
	}
	helper.CreateTenants(t, className, tenants)
}

// asyncIndexingTimeout bounds the wait for the vector-index queues to drain.
const asyncIndexingTimeout = 2 * time.Minute

// waitForVectorIndexing blocks until every shard of className reports an empty
// vector queue and a READY index. Both are needed: the length reads zero before
// the first batch is enqueued as well as after the last one is written.
// Without ASYNC_INDEXING it returns on the first poll.
func waitForVectorIndexing(t *testing.T, className string) {
	t.Helper()
	verbose := "verbose"
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		params := nodes.NewNodesGetClassParams().WithClassName(className).WithOutput(&verbose)
		resp, err := helper.Client(t).Nodes.NodesGetClass(params, nil)
		if !assert.NoError(collect, err) {
			return
		}
		if !assert.NotEmpty(collect, resp.Payload.Nodes, "no nodes reported") {
			return
		}
		for _, node := range resp.Payload.Nodes {
			for _, shard := range node.Shards {
				assert.Zero(collect, shard.VectorQueueLength,
					"shard %s/%s still has %d queued vectors", node.Name, shard.Name, shard.VectorQueueLength)
				assert.Equal(collect, "READY", shard.VectorIndexingStatus,
					"shard %s/%s is %s", node.Name, shard.Name, shard.VectorIndexingStatus)
			}
		}
	}, asyncIndexingTimeout, time.Second, "vector indexing did not settle for %s", className)
}
