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

package test

import (
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/test/helper"
	graphqlhelper "github.com/weaviate/weaviate/test/helper/graphql"
)

func Test_Text2Vec_GraphQLAdditionalProps(t *testing.T) {
	helper.SetupClient(os.Getenv(weaviateNode1Endpoint))

	skipPropertyName := map[string]interface{}{
		"text2vec-contextionary": map[string]interface{}{"vectorizePropertyName": false},
	}
	companyClass := &models.Class{
		Class:      "Company",
		Vectorizer: "text2vec-contextionary",
		ModuleConfig: map[string]interface{}{
			"text2vec-contextionary": map[string]interface{}{"vectorizeClassName": false},
		},
		Properties: []*models.Property{
			{
				Name:         "name",
				DataType:     schema.DataTypeText.PropString(),
				Tokenization: models.PropertyTokenizationWhitespace,
				ModuleConfig: skipPropertyName,
			},
		},
	}
	helper.CreateClass(t, companyClass)
	defer helper.DeleteClass(t, companyClass.Class)

	names := []string{
		"Microsoft Inc.", "Microsoft Incorporated", "Microsoft",
		"Apple Inc.", "Apple Incorporated", "Apple",
		"Google Inc.", "Google Incorporated", "Google",
	}
	for i, name := range names {
		obj := &models.Object{
			Class:      companyClass.Class,
			ID:         helper.IntToUUID(uint64(i + 1)),
			Properties: map[string]interface{}{"name": name},
		}
		helper.CreateObject(t, obj)
		helper.AssertGetObjectEventually(t, obj.Class, obj.ID)
	}

	for _, tc := range []struct {
		name      string
		selection string
	}{
		{name: "nearestNeighbors", selection: "nearestNeighbors { neighbors { concept } }"},
		{name: "semanticPath", selection: "semanticPath { path { concept } }"},
		{name: "interpretation", selection: "interpretation { source { concept } }"},
	} {
		t.Run(tc.name+" is not a GraphQL additional property", func(t *testing.T) {
			query := fmt.Sprintf("{ Get { Company { _additional { %s } } } }", tc.selection)
			errs := graphqlhelper.ErrorGraphQL(t, helper.RootAuth, query)
			require.Len(t, errs, 1)
			assert.Contains(t, errs[0].Message, tc.name)
		})
	}

	for _, include := range []string{"nearestNeighbors", "interpretation"} {
		t.Run(include+" is not a REST include", func(t *testing.T) {
			params := objects.NewObjectsClassGetParams().
				WithClassName(companyClass.Class).
				WithID(helper.IntToUUID(1)).
				WithInclude(&include)
			_, err := helper.Client(t).Objects.ObjectsClassGet(params, nil)
			var badRequest *objects.ObjectsClassGetBadRequest
			require.ErrorAs(t, err, &badRequest)
			require.NotEmpty(t, badRequest.Payload.Error)
			assert.Contains(t, badRequest.Payload.Error[0].Message, include)
		})
	}

	t.Run("featureProjection is still a GraphQL additional property", func(t *testing.T) {
		query := "{ Get { Company { _additional { featureProjection(dimensions: 2) { vector } } } } }"
		result := graphqlhelper.AssertGraphQL(t, helper.RootAuth, query)
		companies := result.Get("Get", "Company").AsSlice()
		require.Len(t, companies, len(names))
		for _, company := range companies {
			fp := company.(map[string]interface{})["_additional"].(map[string]interface{})["featureProjection"].(map[string]interface{})
			assert.Len(t, fp["vector"], 2)
		}
	})
}
