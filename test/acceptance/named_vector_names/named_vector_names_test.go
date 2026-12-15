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

package namedvectornames

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	tcexec "github.com/testcontainers/testcontainers-go/exec"

	clschema "github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	graphqlhelper "github.com/weaviate/weaviate/test/helper/graphql"
)

const pocDir = "sec686-poc"

func namedVector() models.VectorConfig {
	return models.VectorConfig{
		Vectorizer:      map[string]interface{}{"none": map[string]interface{}{}},
		VectorIndexType: "hnsw",
	}
}

// Adding a named vector through a class update must validate its name like
// collection create does: a path-traversal name must neither be stored nor
// create files outside the data directory, and GraphQL must keep working.
func TestUpdateClassRejectsInvalidNamedVectorName(t *testing.T) {
	ctx := context.Background()
	compose, err := docker.New().WithWeaviate().Start(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, compose.Terminate(ctx)) }()

	helper.SetupClient(compose.GetWeaviate().URI())
	defer helper.ResetClient()

	helper.CreateClass(t, &models.Class{
		Class:        "Book",
		Properties:   []*models.Property{{Name: "title", DataType: schema.DataTypeText.PropString()}},
		VectorConfig: map[string]models.VectorConfig{"good": namedVector()},
	})
	defer helper.DeleteClass(t, "Book")
	// a loaded shard is what builds a new vector index on update
	require.NoError(t, helper.CreateObject(t, &models.Object{
		Class:   "Book",
		Vectors: models.Vectors{"good": []float32{0.1, 0.2, 0.3}},
	}))
	helper.CreateClass(t, &models.Class{
		Class:      "Ctrl",
		Vectorizer: "none",
		Properties: []*models.Property{{Name: "t", DataType: schema.DataTypeText.PropString()}},
	})
	defer helper.DeleteClass(t, "Ctrl")
	require.NoError(t, helper.CreateObject(t, &models.Object{Class: "Ctrl", Properties: map[string]interface{}{"t": "ctrl"}}))

	tests := []struct {
		name         string
		targetVector string
	}{
		{name: "path traversal", targetVector: "../../../../../../tmp/" + pocDir},
		{name: "slash", targetVector: "a/b"},
		{name: "backslash", targetVector: `a\b`},
		{name: "dot dot", targetVector: ".."},
		{name: "leading digit", targetVector: "1vec"},
		{name: "dash", targetVector: "my-vec"},
		{name: "over max length", targetVector: "a" + strings.Repeat("b", schema.TargetVectorNameMaxLength)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			class := helper.GetClass(t, "Book")
			class.VectorConfig[tt.targetVector] = namedVector()

			_, err := helper.Client(t).Schema.SchemaObjectsUpdate(
				clschema.NewSchemaObjectsUpdateParams().WithClassName("Book").WithObjectClass(class), nil)
			var unprocessable *clschema.SchemaObjectsUpdateUnprocessableEntity
			require.True(t, errors.As(err, &unprocessable), "got %v", err)
			require.Contains(t, unprocessable.Payload.Error[0].Message, "target vector name")

			stored := helper.GetClass(t, "Book")
			require.NotContains(t, stored.VectorConfig, tt.targetVector)
			require.Contains(t, stored.VectorConfig, "good")
		})
	}

	t.Run("nothing created outside the data directory", func(t *testing.T) {
		code, reader, err := compose.GetWeaviate().Container().Exec(ctx, []string{"ls", "-1", "/tmp"}, tcexec.Multiplexed())
		require.NoError(t, err)
		require.Equal(t, 0, code)
		out, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.NotContains(t, string(out), pocDir)
	})

	t.Run("GraphQL works for another collection", func(t *testing.T) {
		res := graphqlhelper.AssertGraphQL(t, nil, "{ Get { Ctrl { t } } }")
		objs := res.Get("Get", "Ctrl").AsSlice()
		require.Len(t, objs, 1)
	})

	t.Run("a valid named vector can still be added", func(t *testing.T) {
		class := helper.GetClass(t, "Book")
		class.VectorConfig["added"] = namedVector()
		helper.UpdateClass(t, class)
		require.Contains(t, helper.GetClass(t, "Book").VectorConfig, "added")
		graphqlhelper.AssertGraphQL(t, nil, "{ Get { Book { _additional { vectors { good added } } } } }")
	})
}
