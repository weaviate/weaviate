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

package multi_node

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/client/nodes"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/verbosity"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/sample-schema/articles"
)

func TestNodesMultiNode(t *testing.T) {
	ctx := context.Background()

	compose, err := docker.New().
		With3NodeCluster().
		Start(ctx)
	require.NoError(t, err)
	defer func() {
		if err := compose.Terminate(ctx); err != nil {
			t.Fatalf("failed to terminate test containers: %s", err.Error())
		}
	}()
	helper.SetupClient(compose.GetWeaviate().URI())

	paragraphClass := articles.ParagraphsClass()
	helper.DeleteClass(t, paragraphClass.Class)
	helper.CreateClass(t, paragraphClass)
	articleClass := articles.ArticlesClass()
	helper.DeleteClass(t, articleClass.Class)
	helper.CreateClass(t, articleClass)

	for i := 0; i < 10; i++ {
		require.NoError(t, helper.CreateObject(t, articles.NewArticle().Object()))
		require.NoError(t, helper.CreateObject(t, articles.NewParagraph().Object()))
	}

	minimal, verbose := verbosity.OutputMinimal, verbosity.OutputVerbose

	t.Run("output without class minimal", func(t *testing.T) {
		payload := getNodesPayload(t, minimal, "")
		for _, node := range payload.Nodes {
			require.Nil(t, node.Shards)
		}
	})

	t.Run("output without class verbose", func(t *testing.T) {
		payload := getNodesPayload(t, verbose, "")
		for _, node := range payload.Nodes {
			require.NotNil(t, node.Shards)
			require.Len(t, node.Shards, 2)
		}
	})

	t.Run("output with class minimal", func(t *testing.T) {
		payload := getNodesPayload(t, minimal, articleClass.Class)
		for _, node := range payload.Nodes {
			require.Nil(t, node.Shards)
		}
	})

	t.Run("output with class verbose", func(t *testing.T) {
		payload := getNodesPayload(t, verbose, articleClass.Class)
		for _, node := range payload.Nodes {
			require.NotNil(t, node.Shards)
			require.Len(t, node.Shards, 1)
		}
	})
}

// A metadata-only voter holds no shards, but forwards requests to the nodes that do.
// Turning the setting on keeps the data written before readable.
func TestNodesMetadataOnlyVoter(t *testing.T) {
	ctx := context.Background()

	compose, err := docker.New().
		With3NodeCluster().
		WithWeaviateDataVolumes().
		WithWeaviateEnv("RAFT_JOIN", docker.Weaviate0).
		WithWeaviateEnv("RAFT_BOOTSTRAP_EXPECT", "1").
		Start(ctx)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, compose.Terminate(ctx))
	}()

	const existing = "WrittenBeforeTheSetting"
	helper.SetupClient(compose.GetWeaviateNode(1).URI())
	helper.CreateClass(t, &models.Class{
		Class:          existing,
		Vectorizer:     "none",
		ShardingConfig: map[string]any{"desiredCount": 3},
	})
	for _, node := range getNodesPayload(t, verbosity.OutputVerbose, existing).Nodes {
		require.Len(t, node.Shards, 1, node.Name)
	}
	ids := make([]strfmt.UUID, 30)
	for i := range ids {
		ids[i] = strfmt.UUID(uuid.NewString())
		require.NoError(t, helper.CreateObject(t, &models.Object{ID: ids[i], Class: existing}))
	}

	// Like a rolling update in Kubernetes, highest ordinal first. As there, every
	// node joins the others: with one voter, memberlist does not rejoin by itself.
	for n := 2; n >= 0; n-- {
		set := map[string]string{"RAFT_METADATA_ONLY_VOTERS": "true"}
		if n == 0 {
			set["CLUSTER_JOIN"] = docker.Weaviate1 + ":7102," + docker.Weaviate2 + ":7104"
		}
		require.NoError(t, compose.ReplaceNodeWithEnv(ctx, n, set))
	}
	for i := 1; i <= 3; i++ {
		helper.SetupClient(compose.GetWeaviateNode(i).URI())
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			for _, id := range ids {
				_, err := helper.GetObject(t, existing, id)
				assert.NoError(c, err, id)
			}
		}, time.Minute, time.Second, "objects written before the setting, read via %s", compose.GetWeaviateNode(i).Name())
	}

	for i := 1; i <= 3; i++ {
		helper.SetupClient(compose.GetWeaviateNode(i).URI())
		class := fmt.Sprintf("CreatedViaNode%d", i)
		helper.CreateClass(t, &models.Class{
			Class:          class,
			Vectorizer:     "none",
			ShardingConfig: map[string]any{"desiredCount": 2},
		})
		for range 10 {
			require.NoError(t, helper.CreateObject(t, &models.Object{Class: class}))
		}

		for _, node := range getNodesPayload(t, verbosity.OutputVerbose, class).Nodes {
			want := 1
			if node.Name == docker.Weaviate0 {
				want = 0
			}
			require.Len(t, node.Shards, want, node.Name)
		}
	}
}

func getNodesPayload(t *testing.T, verbosity string, class string) *models.NodesStatusResponse {
	params := nodes.NewNodesGetClassParams().WithOutput(&verbosity)
	if class != "" {
		params.WithClassName(class)
	}
	body, clientErr := helper.Client(t).Nodes.NodesGetClass(params, nil)
	require.NoError(t, clientErr)
	payload, err := body.Payload, clientErr
	require.NoError(t, err)
	require.NotNil(t, payload)
	require.Len(t, payload.Nodes, 3)
	return payload
}
