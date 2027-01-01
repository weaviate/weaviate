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

package test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/sample-schema/articles"
)

func TestDefaultVectorIndexEmpty(t *testing.T) {
	helper.SetupClient(helper.SharedServerURI)
	defer helper.ResetClient()

	t.Run("no env defaults to hnsw", func(t *testing.T) {
		cls := articles.ParagraphsClass()
		cls.ReplicationConfig = &models.ReplicationConfig{Factor: 1}

		helper.DeleteClass(t, cls.Class)
		helper.CreateClass(t, cls)
		defer helper.DeleteClass(t, cls.Class)

		got := helper.GetClass(t, cls.Class)
		require.Equal(t, "hnsw", got.VectorIndexType)
	})

	t.Run("no env defaults to hnsw for named vectors", func(t *testing.T) {
		cls := &models.Class{
			Class: "NamedVectorDefault",
			VectorConfig: map[string]models.VectorConfig{
				"my_vector": {
					Vectorizer: map[string]interface{}{
						"none": map[string]interface{}{},
					},
				},
			},
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		helper.DeleteClass(t, cls.Class)
		helper.CreateClass(t, cls)
		defer helper.DeleteClass(t, cls.Class)

		got := helper.GetClass(t, cls.Class)
		require.Equal(t, "hnsw", got.VectorConfig["my_vector"].VectorIndexType)
	})

	t.Run("empty string vectorIndexType defaults to hnsw", func(t *testing.T) {
		cls := &models.Class{
			Class:             "EmptyVectorIndexType",
			VectorIndexType:   "",
			Vectorizer:        "none",
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		helper.DeleteClass(t, cls.Class)
		helper.CreateClass(t, cls)
		defer helper.DeleteClass(t, cls.Class)

		got := helper.GetClass(t, cls.Class)
		require.Equal(t, "hnsw", got.VectorIndexType)
	})

	t.Run("empty string vectorIndexType defaults to hnsw for named vectors", func(t *testing.T) {
		cls := &models.Class{
			Class: "NamedVectorEmptyIndexType",
			VectorConfig: map[string]models.VectorConfig{
				"my_vector": {
					VectorIndexType: "",
					Vectorizer: map[string]interface{}{
						"none": map[string]interface{}{},
					},
				},
			},
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		helper.DeleteClass(t, cls.Class)
		helper.CreateClass(t, cls)
		defer helper.DeleteClass(t, cls.Class)

		got := helper.GetClass(t, cls.Class)
		require.Equal(t, "hnsw", got.VectorConfig["my_vector"].VectorIndexType)
	})
}

func TestDefaultVectorIndexHfresh(t *testing.T) {
	overrideConfig(t, configuredCluster.Use(t), "default_vector_index: hfresh")

	t.Run("default set to hfresh defaults to hfresh", func(t *testing.T) {
		cls := articles.ParagraphsClass()
		cls.ReplicationConfig = &models.ReplicationConfig{Factor: 1}

		helper.CreateClass(t, cls)

		got := helper.GetClass(t, cls.Class)
		require.Equal(t, "hfresh", got.VectorIndexType)
	})

	t.Run("default set to hfresh defaults to hfresh for named vectors", func(t *testing.T) {
		cls := &models.Class{
			Class: "NamedVectorHfresh",
			VectorConfig: map[string]models.VectorConfig{
				"my_vector": {
					Vectorizer: map[string]interface{}{
						"none": map[string]interface{}{},
					},
				},
			},
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}

		helper.CreateClass(t, cls)

		got := helper.GetClass(t, cls.Class)
		require.Equal(t, "hfresh", got.VectorConfig["my_vector"].VectorIndexType)
	})
}
