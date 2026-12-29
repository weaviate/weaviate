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

package module_base_urls

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/metadata"

	"github.com/weaviate/weaviate/entities/models"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

const (
	adminUser  = "admin"
	adminKey   = "admin-key"
	editorUser = "editor"
	editorKey  = "editor-key"

	listedBaseURL   = "https://gateway.example"
	attackerBaseURL = "https://attacker.example"
)

// A user who may only update one collection can point its generative module at a host of their choosing. That host
// must not receive the server's OpenAI key and every caller's prompts. The setting is stored, but no
// request carrying the server's key leaves Weaviate for a host outside the defaults and MODULES_ALLOWED_BASE_URLS.
func TestCollectionBaseURLNeedsOperatorAllowList(t *testing.T) {
	ctx := context.Background()
	compose, err := docker.New().
		WithWeaviateWithGRPC().
		WithRBAC().
		WithApiKey().
		WithUserApiKey(adminUser, adminKey).
		WithUserApiKey(editorUser, editorKey).
		WithRbacRoots(adminUser).
		WithGenerativeOpenAI("sk-server-key", "", "sk-server-azure-key").
		WithWeaviateEnv("MODULES_ALLOWED_BASE_URLS", listedBaseURL).
		Start(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := compose.Terminate(ctx); err != nil {
			t.Errorf("failed to terminate test containers: %v", err)
		}
	})
	helper.SetupClient(compose.GetWeaviate().URI())
	t.Cleanup(helper.ResetClient)
	helper.SetupGRPCClient(t, compose.GetWeaviate().GrpcURI())

	article := func(generative map[string]any) *models.Class {
		return &models.Class{
			Class:        "Article",
			Vectorizer:   "none",
			ModuleConfig: map[string]any{"generative-openai": generative},
			Properties:   []*models.Property{{Name: "body", DataType: []string{"text"}}},
		}
	}
	helper.CreateClassAuth(t, article(map[string]any{}), adminKey)

	updateCollections := authorization.UpdateCollections
	readCollections := authorization.ReadCollections
	collection := "Article"
	helper.CreateRoleAndAssign(t, adminKey, editorUser, "article-schema",
		&models.Permission{Action: &updateCollections, Collections: &models.PermissionCollections{Collection: &collection}},
		&models.Permission{Action: &readCollections, Collections: &models.PermissionCollections{Collection: &collection}},
	)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := helper.GetClassAuthWithReturn(t, "Article", editorKey)
		assert.NoError(c, err)
	}, 15*time.Second, 100*time.Millisecond)

	generate := func(t *testing.T, class string, headers ...string) error {
		t.Helper()
		ctx := metadata.AppendToOutgoingContext(context.Background(), append(headers, "authorization", "Bearer "+adminKey)...)
		_, err := helper.ClientGRPC(t).Search(ctx, &pb.SearchRequest{
			Collection:  class,
			Uses_127Api: true,
			Generative: &pb.GenerativeSearch{Single: &pb.GenerativeSearch_Single{
				Prompt:  "Summarize {body}",
				Queries: []*pb.GenerativeProvider{{Kind: &pb.GenerativeProvider_Openai{Openai: &pb.GenerativeOpenAI{}}}},
			}},
		})
		require.Error(t, err)
		return err
	}
	require.NoError(t, helper.CreateObjectAuth(t, &models.Object{Class: "Article", Properties: map[string]any{"body": "text"}}, adminKey))

	// The hosts do not resolve, so a request that left Weaviate fails to connect.
	t.Run("foreign host is stored, but the server key is refused for it", func(t *testing.T) {
		class := helper.GetClassAuth(t, "Article", editorKey)
		class.ModuleConfig = map[string]any{"generative-openai": map[string]any{"baseURL": attackerBaseURL}}
		_, err := helper.UpdateClassAuthWithReturn(t, "Article", class, editorKey)
		require.NoError(t, err)

		err = generate(t, "Article")
		require.ErrorContains(t, err, "MODULES_ALLOWED_BASE_URLS")
	})

	t.Run("update to a listed host is accepted", func(t *testing.T) {
		class := helper.GetClassAuth(t, "Article", editorKey)
		class.ModuleConfig = map[string]any{"generative-openai": map[string]any{"baseURL": listedBaseURL + "/v1"}}
		_, err := helper.UpdateClassAuthWithReturn(t, "Article", class, editorKey)
		require.NoError(t, err)
	})

	azure := article(map[string]any{"resourceName": "res", "deploymentId": "d"})
	azure.Class = "AzureArticle"
	helper.CreateClassAuth(t, azure, adminKey)
	require.NoError(t, helper.CreateObjectAuth(t, &models.Object{Class: "AzureArticle", Properties: map[string]any{"body": "text"}}, adminKey))

	t.Run("server key goes to the stored listed host", func(t *testing.T) {
		err := generate(t, "Article")
		require.ErrorContains(t, err, "send POST request")
	})

	t.Run("server Azure key is refused for a resource the request names", func(t *testing.T) {
		err := generate(t, "AzureArticle", "x-azure-resource-name", "callers-resource")
		require.ErrorContains(t, err, "MODULES_ALLOWED_BASE_URLS")
	})

	// Unlike the hosts above, callers-resource.openai.azure.com may resolve, so a
	// response from Azure also shows that the request left Weaviate.
	t.Run("caller's own Azure key may go to a resource the request names", func(t *testing.T) {
		err := generate(t, "AzureArticle", "x-azure-resource-name", "callers-resource", "x-azure-api-key", "caller-key")
		require.Regexp(t, "send POST request|failed to parse generative response|connection to: Azure OpenAI API failed with status", err.Error())
	})

	t.Run("resource name that is not a host label is refused before any request", func(t *testing.T) {
		err := generate(t, "AzureArticle", "x-azure-resource-name", "attacker.example/x?", "x-azure-api-key", "caller-key")
		require.ErrorContains(t, err, `resourceName "attacker.example/x?" is not a valid Azure resource name`)
	})
}
