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

package replication

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/acceptance/replication/common"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/sample-schema/articles"
)

const (
	tenantID = strfmt.UUID("45e9e17e-8102-4011-95f0-3079ca188bbf")
)

func (suite *ReplicationTestSuite) TestMultiTenancyEnabled() {
	t := suite.T()
	mainCtx := context.Background()

	ctx, cancel := context.WithTimeout(mainCtx, 10*time.Minute)
	defer cancel()

	compose := suite.compose

	helper.SetupClient(compose.ContainerURI(1))
	paragraphClass := articles.ParagraphsClass()
	articleClass := articles.ArticlesClass()

	t.Run("CreateSchema", func(t *testing.T) {
		paragraphClass.ReplicationConfig = &models.ReplicationConfig{
			Factor: 3,
		}
		paragraphClass.MultiTenancyConfig = &models.MultiTenancyConfig{
			Enabled: true,
		}
		helper.CreateClass(t, paragraphClass)
		articleClass.ReplicationConfig = &models.ReplicationConfig{
			Factor: 3,
		}
		articleClass.MultiTenancyConfig = &models.MultiTenancyConfig{
			Enabled: true,
		}
		helper.CreateClass(t, articleClass)
	})

	time.Sleep(1 * time.Second) // remove once eventual consistency has been addressed

	t.Run("AddTenants", func(t *testing.T) {
		tenants := []*models.Tenant{{Name: tenantID.String()}}
		helper.CreateTenants(t, paragraphClass.Class, tenants)
		helper.CreateTenants(t, articleClass.Class, tenants)
	})

	const (
		updatedID    = strfmt.UUID("0f6a3f0e-6a55-4b0e-8d0c-5d2f3c1b7a90")
		updatedTitle = "Article#9000"
	)
	tenant := tenantID.String()

	t.Run("WriteThroughNode-3", func(t *testing.T) {
		node3 := compose.ContainerURI(3)

		t.Run("InsertParagraphsBatch", func(t *testing.T) {
			batch := make([]*models.Object, len(paragraphIDs))
			for i, id := range paragraphIDs {
				batch[i] = articles.NewParagraph().
					WithID(id).
					WithContents(fmt.Sprintf("paragraph#%d", i)).
					WithTenant(tenant).
					Object()
			}
			common.CreateTenantObjects(t, node3, batch)
		})

		t.Run("InsertArticlesIndividually", func(t *testing.T) {
			for i, id := range articleIDs {
				obj := articles.NewArticle().
					WithID(id).
					WithTitle(fmt.Sprintf("Article#%d", i)).
					WithTenant(tenant).
					Object()
				require.NoError(t, common.CreateObjectCL(t, node3, obj, types.ConsistencyLevelAll))
			}
		})

		t.Run("AddReferences", func(t *testing.T) {
			common.AddTenantReferences(t, node3, articleToParagraphRefs(tenant))
		})

		t.Run("UpdateObject", func(t *testing.T) {
			obj := articles.NewArticle().WithID(updatedID).WithTitle("Article#to be updated").WithTenant(tenant).Object()
			require.NoError(t, common.CreateObjectCL(t, node3, obj, types.ConsistencyLevelAll))
			obj = articles.NewArticle().WithID(updatedID).WithTitle(updatedTitle).WithTenant(tenant).Object()
			require.NoError(t, common.UpdateObjectCL(t, node3, obj, types.ConsistencyLevelQuorum))
		})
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
				assert.EqualValues(t, len(paragraphIDs), common.CountTenantObjects(t, node.uri, "Paragraph", tenant))
				// the updated article is not one of articleIDs
				assert.EqualValues(t, len(articleIDs)+1, common.CountTenantObjects(t, node.uri, "Article", tenant))
			})

			t.Run("References", func(t *testing.T) {
				resp := common.GQLTenantGet(t, node.uri, "Article", types.ConsistencyLevelOne,
					tenant, "_additional{id}", "hasParagraphs {... on Paragraph {_additional{id}}}")
				requireArticlesReferenceParagraphs(t, resp)
			})

			t.Run("Updated", func(t *testing.T) {
				obj, err := common.GetTenantObjectFromNode(t, node.uri, "Article", updatedID, node.name, tenant)
				require.NoError(t, err)
				require.Equal(t, updatedTitle, obj.Properties.(map[string]any)["title"])
			})
		})
	}

	t.Run("RestartNode-3", func(t *testing.T) {
		common.StartNodeAt(ctx, t, compose, 3)
		for class, id := range map[string]strfmt.UUID{"Paragraph": paragraphIDs[0], "Article": articleIDs[0]} {
			common.WaitForNodeReadyForTenant(t, compose.ContainerURI(3), class, id, tenant)
		}
	})

	// Apart from the count, which covers all replicas, every node answers the reads below
	// from its own replica, so none has to stop.
	t.Run("DeleteObject", func(t *testing.T) {
		common.DeleteTenantObject(t, compose.ContainerURI(1), "Article", articleIDs[0], tenant, types.ConsistencyLevelAll)

		_, err := common.GetTenantObjectFromNode(t, compose.ContainerURI(2),
			"Article", articleIDs[0], docker.Weaviate1, tenant)
		assert.Equal(t, &objects.ObjectsClassGetNotFound{}, err)
	})

	t.Run("BatchAllObjects", func(t *testing.T) {
		common.DeleteTenantObjects(t, compose.ContainerURI(2),
			"Article", []string{"title"}, "Article#*", tenant, types.ConsistencyLevelAll)

		for _, uri := range []string{compose.ContainerURI(1), compose.ContainerURI(3)} {
			assert.Empty(t, common.GQLTenantGet(t, uri, "Article", types.ConsistencyLevelOne, tenant))
		}
		assert.Zero(t, common.CountTenantObjects(t, compose.ContainerURI(1), "Article", tenant))
	})
}
