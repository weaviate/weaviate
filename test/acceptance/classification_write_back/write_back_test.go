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

package classification_write_back

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/classifications"
	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

const (
	nrUnclassified = 30
	nrNodes        = 3
)

var categoryVectors = [][]float32{{1, 0, 0}, {0, 1, 0}}

func TestClassificationWriteBackMultiNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	compose, err := docker.New().WithWeaviateCluster(nrNodes).Start(ctx)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, compose.Terminate(ctx))
	}()

	uris := []string{
		compose.GetWeaviate().URI(),
		compose.GetWeaviateNode2().URI(),
		compose.GetWeaviateNode3().URI(),
	}
	helper.SetupClient(uris[0])
	defer helper.ResetClient()

	tests := []struct {
		name         string
		prefix       string
		replicated   bool
		replication  int64
		shardsConfig map[string]interface{}
	}{
		{name: "replicated", prefix: "Repl", replicated: true, replication: nrNodes},
		{name: "sharded", prefix: "Shard", replication: 1, shardsConfig: map[string]interface{}{"desiredCount": nrNodes}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			categoryClass, articleClass := tt.prefix+"Category", tt.prefix+"Article"
			for _, c := range []*models.Class{
				{
					Class:             categoryClass,
					Vectorizer:        "none",
					Properties:        []*models.Property{{Name: "name", DataType: schema.DataTypeText.PropString()}},
					ReplicationConfig: &models.ReplicationConfig{Factor: tt.replication},
					ShardingConfig:    tt.shardsConfig,
				},
				{
					Class:      articleClass,
					Vectorizer: "none",
					Properties: []*models.Property{
						{Name: "title", DataType: schema.DataTypeText.PropString()},
						{Name: "body", DataType: schema.DataTypeText.PropString()},
						{Name: "author", DataType: schema.DataTypeText.PropString()},
						{Name: "ofCategory", DataType: []string{categoryClass}},
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: tt.replication},
					ShardingConfig:    tt.shardsConfig,
				},
			} {
				helper.CreateClass(t, c)
			}

			categoryIDs := make([]strfmt.UUID, len(categoryVectors))
			for i, vec := range categoryVectors {
				categoryIDs[i] = uuidFor(tt.prefix, "cat", i)
				putObject(t, &models.Object{
					Class:      categoryClass,
					ID:         categoryIDs[i],
					Properties: map[string]interface{}{"name": fmt.Sprintf("category-%d", i)},
					Vector:     vec,
				})
			}
			beacon := func(cat int) string {
				return fmt.Sprintf("weaviate://localhost/%s/%s", categoryClass, categoryIDs[cat])
			}

			for i := 0; i < 4; i++ {
				cat := i % 2
				putObject(t, &models.Object{
					Class: articleClass,
					ID:    uuidFor(tt.prefix, "train", i),
					Properties: map[string]interface{}{
						"title":      fmt.Sprintf("training %d", i),
						"ofCategory": []interface{}{map[string]interface{}{"beacon": beacon(cat)}},
					},
					Vector: nearCategory(cat, i),
				})
			}

			type expectation struct {
				id         strfmt.UUID
				props      map[string]interface{}
				vector     []float32
				category   int
				createTime int64
			}
			expected := make([]expectation, nrUnclassified)
			for i := range expected {
				cat := i % 2
				e := expectation{
					id: uuidFor(tt.prefix, "art", i),
					props: map[string]interface{}{
						"title":  fmt.Sprintf("title-%d", i),
						"body":   fmt.Sprintf("body text number %d", i),
						"author": fmt.Sprintf("author-%d", i),
					},
					vector:   nearCategory(cat, i+100),
					category: cat,
				}
				putObject(t, &models.Object{Class: articleClass, ID: e.id, Properties: e.props, Vector: e.vector})
				expected[i] = e
			}
			// Server-side timestamps, so a skewed host clock cannot make the lower bound unreachable.
			var started int64
			for i := range expected {
				obj := getFromNode(t, uris[0], articleClass, expected[i].id, "")
				require.NotNil(t, obj)
				require.NotZero(t, obj.CreationTimeUnix)
				expected[i].createTime = obj.CreationTimeUnix
				started = max(started, obj.CreationTimeUnix)
			}

			run := runClassification(t, uris[0], articleClass)
			require.Equal(t, "completed", run.Status, "classification error: %s", run.Error)

			assert.EventuallyWithT(t, func(c *assert.CollectT) {
				for _, e := range expected {
					for n, uri := range uris {
						node := ""
						if tt.replicated {
							node = fmt.Sprintf("weaviate-%d", n)
						}
						obj := getFromNode(t, uri, articleClass, e.id, node, "vector", "classification")
						if !assert.NotNil(c, obj) {
							return
						}
						where := fmt.Sprintf("%s node%d", e.id, n)

						props, ok := obj.Properties.(map[string]interface{})
						if !assert.True(c, ok, where) {
							return
						}
						for k, v := range e.props {
							assert.Equal(c, v, props[k], "%s property %s", where, k)
						}
						refs, _ := props["ofCategory"].([]interface{})
						if assert.Len(c, refs, 1, "%s ofCategory", where) {
							ref := refs[0].(map[string]interface{})
							assert.Equal(c, beacon(e.category), ref["beacon"], where)
							assert.NotNil(c, ref["classification"], "%s per-reference classification meta", where)
						}

						assert.Equal(c, e.vector, []float32(obj.Vector), "%s vector", where)
						assert.Equal(c, e.createTime, obj.CreationTimeUnix, "%s creationTimeUnix", where)
						assert.GreaterOrEqual(c, obj.LastUpdateTimeUnix, started, "%s lastUpdateTimeUnix", where)

						meta, _ := obj.Additional["classification"].(map[string]interface{})
						if assert.NotNil(c, meta, "%s object classification meta", where) {
							assert.Equal(c, run.ID.String(), fmt.Sprint(meta["id"]), where)
							assert.Equal(c, []interface{}{"ofCategory"}, meta["classifiedFields"], where)
						}
					}
				}
			}, 30*time.Second, 500*time.Millisecond)

			// Nothing is left to classify only if every shard's reference-count index saw the new refs.
			again := runClassification(t, uris[0], articleClass)
			assert.Equal(t, "failed", again.Status)
			assert.Contains(t, again.Error, "no classes to be classified")
		})
	}
}

func uuidFor(prefix, kind string, i int) strfmt.UUID {
	h := fmt.Sprintf("%x", prefix)
	for len(h) < 8 {
		h += "0"
	}
	return strfmt.UUID(fmt.Sprintf("%s-%04x-4000-8000-%s%06x", h[:8], len(kind), fmt.Sprintf("%x", kind)[:6], i))
}

func nearCategory(cat, i int) []float32 {
	v := make([]float32, 3)
	v[cat] = 1
	v[2] = float32(i%10) * 0.01
	return v
}

func putObject(t *testing.T, obj *models.Object) {
	t.Helper()
	require.NoError(t, helper.CreateObjectCL(t, obj, types.ConsistencyLevelAll))
}

func getFromNode(t *testing.T, uri, class string, id strfmt.UUID, node string, include ...string) *models.Object {
	t.Helper()
	helper.SetupClient(uri)
	params := objects.NewObjectsClassGetParams().WithClassName(class).WithID(id)
	if node != "" {
		params.WithNodeName(&node)
	}
	if len(include) > 0 {
		inc := ""
		for i, s := range include {
			if i > 0 {
				inc += ","
			}
			inc += s
		}
		params.WithInclude(&inc)
	}
	res, err := helper.Client(t).Objects.ObjectsClassGet(params, nil)
	if err != nil {
		return nil
	}
	return res.Payload
}

// runClassification schedules a knn run and returns its terminal state; a rejection at POST time is returned as a failed run.
func runClassification(t *testing.T, uri, class string) *models.Classification {
	t.Helper()
	helper.SetupClient(uri)
	res, err := helper.Client(t).Classifications.ClassificationsPost(
		classifications.NewClassificationsPostParams().WithParams(&models.Classification{
			Class:              class,
			ClassifyProperties: []string{"ofCategory"},
			BasedOnProperties:  []string{"title"},
			Type:               "knn",
			Settings:           map[string]interface{}{"k": 1},
		}), nil)
	if err != nil {
		return &models.Classification{Status: "failed", Error: err.Error()}
	}
	id := res.Payload.ID

	var last *models.Classification
	require.Eventually(t, func() bool {
		got, err := helper.Client(t).Classifications.ClassificationsGet(
			classifications.NewClassificationsGetParams().WithID(id.String()), nil)
		if err != nil {
			return false
		}
		last = got.Payload
		return last.Status == "completed" || last.Status == "failed"
	}, 2*time.Minute, 200*time.Millisecond)
	return last
}
