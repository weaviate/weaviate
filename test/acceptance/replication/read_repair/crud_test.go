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

package replication

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/test/acceptance/replication/common"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/sample-schema/articles"
)

var (
	paragraphIDs = []strfmt.UUID{
		strfmt.UUID("3bf331ac-8c86-4f95-b127-2f8f96bbc093"),
		strfmt.UUID("47b26ba1-6bc9-41f8-a655-8b9a5b60e1a3"),
		strfmt.UUID("5fef6289-28d2-4ea2-82a9-48eb501200cd"),
		strfmt.UUID("34a673b4-8859-4cb4-bb30-27f5622b47e9"),
		strfmt.UUID("9fa362f5-c2dc-4fb8-b5b2-11701adc5f75"),
		strfmt.UUID("63735238-6723-4caf-9eaa-113120968ff4"),
		strfmt.UUID("2236744d-b2d2-40e5-95d8-2574f20a7126"),
		strfmt.UUID("1a54e25d-aaf9-48d2-bc3c-bef00b556297"),
		strfmt.UUID("0b8a0e70-a240-44b2-ac6d-26dda97523b9"),
		strfmt.UUID("50566856-5d0a-4fb1-a390-e099bc236f66"),
	}

	articleIDs = []strfmt.UUID{
		strfmt.UUID("aeaf8743-5a8f-4149-b960-444181d3131a"),
		strfmt.UUID("2a1e9834-064e-4ca8-9efc-35707c6bae6d"),
		strfmt.UUID("8d101c0c-4deb-48d0-805c-d9c691042a1a"),
		strfmt.UUID("b9715fec-ef6c-4e8d-a89e-55e2eebee3f6"),
		strfmt.UUID("faf520f2-f6c3-4cdf-9c16-0348ffd0f8ac"),
		strfmt.UUID("d4c695dd-4dc7-4e49-bc73-089ef5f90fc8"),
		strfmt.UUID("c7949324-e07f-4ffc-8be0-194f0470d375"),
		strfmt.UUID("9c112e01-7759-43ed-a6e8-5defb267c8ee"),
		strfmt.UUID("9bf847f3-3a1a-45a5-b656-311163e536b5"),
		strfmt.UUID("c1975388-d67c-404a-ae77-5983fbaea4bb"),
	}
)

type ReplicationTestSuite struct {
	suite.Suite
	compose *docker.DockerCompose
	cancel  context.CancelFunc
}

// SetupSuite starts one shared 3-node cluster for every test in the suite.
// The methods run sequentially and each restarts the nodes it stops, so the
// cluster stays healthy between them.
func (suite *ReplicationTestSuite) SetupSuite() {
	t := suite.T()
	t.Setenv("TEST_WEAVIATE_IMAGE", "weaviate/test-server")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	suite.cancel = cancel

	compose, err := docker.New().
		With3NodeCluster().
		WithText2VecModel2Vec().
		// Only a read may repair a replica that missed writes. The server ignores
		// values other than on, enabled, 1 and true here.
		WithWeaviateEnv("ASYNC_REPLICATION_DISABLED", "true").
		Start(ctx)
	require.NoError(t, err)
	suite.compose = compose
}

func (suite *ReplicationTestSuite) TearDownSuite() {
	if suite.compose != nil {
		require.NoError(suite.T(), suite.compose.Terminate(context.Background()))
	}
	if suite.cancel != nil {
		suite.cancel()
	}
}

// TearDownTest drops the shared classes so the next test starts from a clean
// schema. Node 1 is never stopped, so it is always reachable here.
func (suite *ReplicationTestSuite) TearDownTest() {
	helper.SetupClient(suite.compose.GetWeaviate().URI())
	helper.DeleteClassWithoutAssert(suite.T(), "Article", "")
	helper.DeleteClassWithoutAssert(suite.T(), "Paragraph", "")
}

func TestReplicationTestSuite(t *testing.T) {
	suite.Run(t, new(ReplicationTestSuite))
}

// TestImmediateReplicaCRUD writes through node 3, stops it, and checks that nodes 1
// and 2 hold every write themselves.
func (suite *ReplicationTestSuite) TestImmediateReplicaCRUD() {
	t := suite.T()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	compose := suite.compose

	const (
		updatedID    = strfmt.UUID("0f6a3f0e-6a55-4b0e-8d0c-5d2f3c1b7a90")
		updatedTitle = "Article#9000"
		// the article titles match "Article#*", so BatchAllObjects deletes them too
		winterTitle      = "Article#The mountains are covered with snow during the cold winter months"
		programmingTitle = "Article#Programming languages help software developers build modern applications"
	)
	customVector := []float32{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8}

	patches := []*struct {
		name          string
		object        *models.Object
		patch         map[string]any
		patchVector   []float32
		vectorChanges bool
		wantVector    models.C11yVector // set by the patch step
	}{
		{
			name: "ReferenceKeepsVectorizerVector",
			object: articles.NewArticle().
				WithID("b1c2d3e4-f5a6-7890-bcde-f12345678901").
				WithTitle("Article#The quick brown fox jumps over the lazy dog").
				Object(),
			patch: map[string]any{"hasParagraphs": models.MultipleRef{{
				Beacon: strfmt.URI(crossref.NewLocalhost("Paragraph", paragraphIDs[0]).String()),
			}}},
		},
		{
			name: "TextKeepsCustomVector",
			object: articles.NewParagraph().
				WithID("a1b2c3d4-e5f6-7890-abcd-ef1234567890").
				WithContents("Custom vector paragraph").
				WithVector(customVector).
				Object(),
			patch: map[string]any{"contents": "Updated contents without vector"},
		},
		{
			name: "VectorizedTextChangesVectorizerVector",
			object: articles.NewArticle().
				WithID("e5f6a7b8-c9d0-1234-ef01-234567890abc").
				WithTitle(winterTitle).
				Object(),
			patch:         map[string]any{"title": programmingTitle},
			vectorChanges: true,
		},
		{
			name: "ExplicitVectorReplacesCustomVector",
			object: articles.NewParagraph().
				WithID("d3e4f5a6-b7c8-9012-def0-345678901234").
				WithContents("Explicit vector change test").
				WithVector(customVector).
				Object(),
			patch:         map[string]any{"contents": "Updated with new explicit vector"},
			patchVector:   []float32{0.9, 0.8, 0.7, 0.6, 0.5, 0.4, 0.3, 0.2},
			vectorChanges: true,
		},
	}

	helper.SetupClient(compose.ContainerURI(1))
	t.Run("CreateSchema", func(t *testing.T) {
		paragraphClass := articles.ParagraphsClass()
		paragraphClass.ReplicationConfig = &models.ReplicationConfig{Factor: 3}
		helper.CreateClass(t, paragraphClass)

		articleClass := articles.ArticlesClass()
		articleClass.ReplicationConfig = &models.ReplicationConfig{Factor: 3}
		// a patched title has to be vectorized by a module
		articleClass.Vectorizer = "text2vec-model2vec"
		helper.CreateClass(t, articleClass)
	})

	t.Run("WriteThroughNode-3", func(t *testing.T) {
		node3 := compose.ContainerURI(3)

		t.Run("InsertParagraphsBatch", func(t *testing.T) {
			batch := make([]*models.Object, len(paragraphIDs))
			for i, id := range paragraphIDs {
				batch[i] = articles.NewParagraph().
					WithID(id).
					WithContents(fmt.Sprintf("paragraph#%d", i)).
					Object()
			}
			common.CreateObjectsCL(t, node3, batch, types.ConsistencyLevelAll)
		})

		t.Run("InsertArticlesIndividually", func(t *testing.T) {
			for i, id := range articleIDs {
				obj := articles.NewArticle().
					WithID(id).
					WithTitle(fmt.Sprintf("Article#%d", i)).
					Object()
				require.NoError(t, common.CreateObjectCL(t, node3, obj, types.ConsistencyLevelAll))
			}
		})

		t.Run("AddReferences", func(t *testing.T) {
			common.AddReferencesCL(t, node3, articleToParagraphRefs(""), types.ConsistencyLevelAll)
		})

		t.Run("UpdateObject", func(t *testing.T) {
			obj := articles.NewArticle().WithID(updatedID).WithTitle("Article#to be updated").Object()
			require.NoError(t, common.CreateObjectCL(t, node3, obj, types.ConsistencyLevelAll))
			obj = articles.NewArticle().WithID(updatedID).WithTitle(updatedTitle).Object()
			require.NoError(t, common.UpdateObjectCL(t, node3, obj, types.ConsistencyLevelQuorum))
		})

		for _, p := range patches {
			t.Run("Patch/"+p.name, func(t *testing.T) {
				class, id := p.object.Class, p.object.ID
				require.NoError(t, common.CreateObjectCL(t, node3, p.object, types.ConsistencyLevelAll))
				before, err := common.GetObjectWithVector(t, node3, class, id)
				require.NoError(t, err)
				require.NotEmpty(t, before.Vector)
				if p.object.Vector != nil {
					require.Equal(t, p.object.Vector, before.Vector)
				}

				require.NoError(t, common.PatchObjectCL(t, node3, &models.Object{
					ID: id, Class: class, Properties: p.patch, Vector: p.patchVector,
				}, types.ConsistencyLevelQuorum))

				after, err := common.GetObjectWithVector(t, node3, class, id)
				require.NoError(t, err)
				require.NotEmpty(t, after.Vector)
				if p.vectorChanges {
					require.NotEqual(t, before.Vector, after.Vector)
				} else {
					require.Equal(t, before.Vector, after.Vector)
				}
				if p.patchVector != nil {
					require.Equal(t, p.patchVector, []float32(after.Vector))
				}
				p.wantVector = after.Vector
			})
		}
	})

	t.Run("StopNode-3", func(t *testing.T) {
		common.StopNodeAt(ctx, t, compose, 3)
	})

	for _, node := range []struct {
		name string
		uri  string
	}{
		{name: docker.Weaviate0, uri: compose.ContainerURI(1)},
		{name: docker.Weaviate1, uri: compose.ContainerURI(2)},
	} {
		t.Run("WritesAreOn/"+node.name, func(t *testing.T) {
			t.Run("Inserted", func(t *testing.T) {
				paragraphs := common.GQLGet(t, node.uri, "Paragraph", types.ConsistencyLevelOne)
				require.Subset(t, gqlIDs(t, paragraphs), paragraphIDs)
				inserted := common.GQLGet(t, node.uri, "Article", types.ConsistencyLevelOne)
				require.Subset(t, gqlIDs(t, inserted), articleIDs)
			})

			t.Run("References", func(t *testing.T) {
				resp := common.GQLGet(t, node.uri, "Article", types.ConsistencyLevelOne,
					"_additional{id}", "hasParagraphs {... on Paragraph {_additional{id}}}")
				requireArticlesReferenceParagraphs(t, resp)
			})

			t.Run("Updated", func(t *testing.T) {
				obj, err := common.GetObjectFromNode(t, node.uri, "Article", updatedID, node.name)
				require.NoError(t, err)
				require.Equal(t, updatedTitle, obj.Properties.(map[string]any)["title"])
			})

			for _, p := range patches {
				t.Run("Patched/"+p.name, func(t *testing.T) {
					obj, err := common.GetObjectFromNodeWithVector(t, node.uri, p.object.Class, p.object.ID, node.name)
					require.NoError(t, err)
					require.Equal(t, p.wantVector, obj.Vector)

					props := obj.Properties.(map[string]any)
					for name, want := range p.patch {
						if name == "hasParagraphs" {
							require.Len(t, props[name], 1)
							continue
						}
						require.Equal(t, want, props[name])
					}
				})
			}
		})
	}

	t.Run("RestartNode-3", func(t *testing.T) {
		common.StartNodeAt(ctx, t, compose, 3)
		for class, id := range map[string]strfmt.UUID{"Paragraph": paragraphIDs[0], "Article": articleIDs[0]} {
			common.WaitForNodeReadyForClass(t, compose.ContainerURI(3), class, id)
		}
	})

	t.Run("VectorsAreOnNode-3AfterRestart", func(t *testing.T) {
		for _, p := range patches {
			obj, err := common.GetObjectFromNodeWithVector(t, compose.ContainerURI(3), p.object.Class, p.object.ID, docker.Weaviate2)
			require.NoError(t, err)
			require.Equal(t, p.wantVector, obj.Vector, p.name)
		}
	})

	// Nodes 1 and 2 answer the reads below from their own replica, so node 3 can
	// stay up.
	t.Run("DeleteObject", func(t *testing.T) {
		common.DeleteObject(t, compose.ContainerURI(3), "Article", articleIDs[0], types.ConsistencyLevelAll)

		_, err := common.GetObjectFromNode(t, compose.ContainerURI(1), "Article", articleIDs[0], docker.Weaviate0)
		require.Equal(t, &objects.ObjectsClassGetNotFound{}, err)
		_, err = common.GetObjectFromNode(t, compose.ContainerURI(2), "Article", articleIDs[0], docker.Weaviate1)
		require.Equal(t, &objects.ObjectsClassGetNotFound{}, err)
	})

	t.Run("BatchAllObjects", func(t *testing.T) {
		common.DeleteObjects(t, compose.ContainerURI(3),
			"Article", []string{"title"}, "Article#*", types.ConsistencyLevelAll)

		require.Empty(t, common.GQLGet(t, compose.ContainerURI(1), "Article", types.ConsistencyLevelOne))
		require.Empty(t, common.GQLGet(t, compose.ContainerURI(2), "Article", types.ConsistencyLevelOne))
	})
}

// articleToParagraphRefs references paragraphIDs[i] from articleIDs[i].
func articleToParagraphRefs(tenant string) []*models.BatchReference {
	refs := make([]*models.BatchReference, len(articleIDs))
	for i := range articleIDs {
		refs[i] = &models.BatchReference{
			From:   strfmt.URI(crossref.NewSource("Article", "hasParagraphs", articleIDs[i]).String()),
			To:     strfmt.URI(crossref.NewLocalhost("Paragraph", paragraphIDs[i]).String()),
			Tenant: tenant,
		}
	}
	return refs
}

type gqlAdditional struct {
	Additional struct {
		ID strfmt.UUID `json:"id"`
	} `json:"_additional"`
}

func gqlIDs(t *testing.T, resp []any) []strfmt.UUID {
	t.Helper()
	var objs []gqlAdditional
	decodeGQL(t, resp, &objs)
	ids := make([]strfmt.UUID, len(objs))
	for i, obj := range objs {
		ids[i] = obj.Additional.ID
	}
	return ids
}

// requireArticlesReferenceParagraphs checks that resp holds what
// articleToParagraphRefs wrote.
func requireArticlesReferenceParagraphs(t *testing.T, resp []any) {
	t.Helper()
	var found []struct {
		gqlAdditional
		HasParagraphs []gqlAdditional `json:"hasParagraphs"`
	}
	decodeGQL(t, resp, &found)

	references := make(map[strfmt.UUID][]strfmt.UUID, len(found))
	for _, article := range found {
		for _, paragraph := range article.HasParagraphs {
			references[article.Additional.ID] = append(references[article.Additional.ID], paragraph.Additional.ID)
		}
	}
	for i, id := range articleIDs {
		require.Equal(t, []strfmt.UUID{paragraphIDs[i]}, references[id], "references of article %s", id)
	}
}

func decodeGQL(t *testing.T, resp []any, into any) {
	t.Helper()
	b, err := json.Marshal(resp)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(b, into))
}
