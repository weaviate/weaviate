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

package graphql

import (
	"strings"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tailor-platform/graphql"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/modules"
)

// A stored named vector whose name is not a valid GraphQL name must not take
// the GraphQL schema down for every class on the node.
func TestBuildGraphqlSchemaWithInvalidStoredTargetVectorName(t *testing.T) {
	tests := []struct {
		name          string
		targetVectors []string
		wantVectors   []string
	}{
		{name: "valid only", targetVectors: []string{"good"}, wantVectors: []string{"good"}},
		{name: "path traversal next to a valid one", targetVectors: []string{"good", "../../../../../../tmp/x"}, wantVectors: []string{"good"}},
		{name: "path traversal only", targetVectors: []string{"../../../../../../tmp/x"}},
		{name: "leading digit", targetVectors: []string{"good", "1vec"}, wantVectors: []string{"good"}},
		{name: "dash", targetVectors: []string{"good", "my-vec"}, wantVectors: []string{"good"}},
		{name: "too long", targetVectors: []string{"good", "a" + strings.Repeat("b", schema.TargetVectorNameMaxLength)}, wantVectors: []string{"good"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vectorConfig := map[string]models.VectorConfig{}
			for _, targetVector := range tt.targetVectors {
				vectorConfig[targetVector] = models.VectorConfig{
					Vectorizer:      map[string]interface{}{"none": map[string]interface{}{}},
					VectorIndexType: "hnsw",
				}
			}
			dbSchema := &schema.SchemaWithAliases{Schema: schema.Schema{Objects: &models.Schema{Classes: []*models.Class{
				{
					Class:        "Book",
					Properties:   []*models.Property{{Name: "title", DataType: schema.DataTypeText.PropString()}},
					VectorConfig: vectorConfig,
				},
				{
					Class:      "Ctrl",
					Properties: []*models.Property{{Name: "t", DataType: schema.DataTypeText.PropString()}},
				},
			}}}}
			logger, _ := test.NewNullLogger()

			built, err := buildGraphqlSchema(dbSchema, logger, config.Config{}, modules.NewProvider(logger, config.Config{}), nil)
			require.NoError(t, err)

			get := built.QueryType().Fields()["Get"]
			require.NotNil(t, get)
			getObject, ok := get.Type.(*graphql.Object)
			require.True(t, ok)
			assert.Contains(t, getObject.Fields(), "Ctrl")
			bookField := getObject.Fields()["Book"]
			require.NotNil(t, bookField)

			book := bookField.Type.(*graphql.List).OfType.(*graphql.Object)
			additional := book.Fields()["_additional"].Type.(*graphql.Object)
			vectorsField, hasVectors := additional.Fields()["vectors"]
			if len(tt.wantVectors) == 0 {
				assert.False(t, hasVectors)
				return
			}
			require.True(t, hasVectors)
			var got []string
			for name := range vectorsField.Type.(*graphql.Object).Fields() {
				got = append(got, name)
			}
			assert.ElementsMatch(t, tt.wantVectors, got)
		})
	}
}
