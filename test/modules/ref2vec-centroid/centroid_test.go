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
	"os"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/sample-schema/articles"
)

func TestCentroid(t *testing.T) {
	helper.SetupClient(os.Getenv(weaviateEndpoint))

	paragraphClass := articles.ParagraphsClass()
	articleClass := articles.ArticlesClass()
	articleClass.ModuleConfig = map[string]interface{}{
		"ref2vec-centroid": map[string]interface{}{
			"referenceProperties": []string{"hasParagraphs"},
		},
	}
	articleClass.Vectorizer = "ref2vec-centroid"

	helper.CreateClass(t, paragraphClass)
	helper.CreateClass(t, articleClass)

	defer func() {
		helper.DeleteClass(t, articleClass.Class)
		helper.DeleteClass(t, paragraphClass.Class)
	}()

	para1 := articles.NewParagraph().
		WithVector([]float32{2, 4, 6}).
		WithContents(
			"Anyone who cares about JDM engines knows about the RB26.")
	helper.CreateObject(t, para1.Object())

	para2 := articles.NewParagraph().
		WithVector([]float32{4, 6, 8}).
		WithContents(
			"It is best known for its use in the legendary Skyline GT-R.")
	helper.CreateObject(t, para2.Object())

	t.Run("create object with references", func(t *testing.T) {
		t.Run("with one reference", func(t *testing.T) {
			article := articles.NewArticle().
				WithTitle("Popularity of the Nissan RB26DETT").
				WithReferences(&models.SingleRef{
					Beacon: newBeacon(para1.Class, para1.ID),
				})
			helper.CreateObject(t, article.Object())
			defer helper.DeleteObject(t, article.Object())

			res := helper.AssertGetObject(t, article.Class, article.ID, "vector")
			assert.EqualValues(t, para1.Vector, res.Vector)
		})

		t.Run("with multiple references", func(t *testing.T) {
			article := articles.NewArticle().
				WithTitle("Popularity of the Nissan RB26DETT").
				WithReferences(
					&models.SingleRef{Beacon: newBeacon(para1.Class, para1.ID)},
					&models.SingleRef{Beacon: newBeacon(para2.Class, para2.ID)},
				)
			helper.CreateObject(t, article.Object())
			defer helper.DeleteObject(t, article.Object())

			res := helper.AssertGetObject(t, article.Class, article.ID, "vector")
			expectedVec := []float32{3, 5, 7}
			assert.EqualValues(t, expectedVec, res.Vector)
		})
	})

	t.Run("create object and PUT references", func(t *testing.T) {
		article := articles.NewArticle().
			WithTitle("Popularity of the Nissan RB26DETT")

		helper.CreateObject(t, article.Object())
		defer helper.DeleteObject(t, article.Object())

		res := helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.Nil(t, res.Vector)
		assert.Equal(t, article.ID, res.ID)

		article.WithReferences(
			&models.SingleRef{Beacon: newBeacon(para1.Class, para1.ID)},
			&models.SingleRef{Beacon: newBeacon(para2.Class, para2.ID)},
		)

		helper.UpdateObject(t, article.Object())

		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.Equal(t, article.ID, res.ID)
		expectedVec := []float32{3, 5, 7}
		assert.EqualValues(t, expectedVec, res.Vector)
	})

	t.Run("create object and PATCH references", func(t *testing.T) {
		article := articles.NewArticle().
			WithTitle("Popularity of the Nissan RB26DETT")
		helper.CreateObject(t, article.Object())
		defer helper.DeleteObject(t, article.Object())

		res := helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.Nil(t, res.Vector)

		article.WithReferences(
			&models.SingleRef{Beacon: newBeacon(para1.Class, para1.ID)},
			&models.SingleRef{Beacon: newBeacon(para2.Class, para2.ID)},
		)
		require.NoError(t, helper.PatchObjectCL(t, article.Object(), types.ConsistencyLevelOne))

		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.EqualValues(t, []float32{3, 5, 7}, res.Vector)
	})

	t.Run("create object with reference and PATCH another", func(t *testing.T) {
		article := articles.NewArticle().
			WithTitle("Popularity of the Nissan RB26DETT").
			WithReferences(&models.SingleRef{Beacon: newBeacon(para1.Class, para1.ID)})
		helper.CreateObject(t, article.Object())
		defer helper.DeleteObject(t, article.Object())

		res := helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.EqualValues(t, para1.Vector, res.Vector)

		patch := &models.Object{
			ID: article.ID, Class: article.Class,
			Properties: map[string]interface{}{
				"hasParagraphs": []interface{}{
					map[string]interface{}{"beacon": string(newBeacon(para2.Class, para2.ID))},
				},
			},
		}
		require.NoError(t, helper.PatchObjectCL(t, patch, types.ConsistencyLevelOne))

		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.EqualValues(t, []float32{3, 5, 7}, res.Vector)
	})

	t.Run("create object and replace references", func(t *testing.T) {
		ref1 := &models.SingleRef{Beacon: newBeacon(para1.Class, para1.ID)}
		ref2 := &models.SingleRef{Beacon: newBeacon(para2.Class, para2.ID)}

		article := articles.NewArticle().
			WithTitle("Popularity of the Nissan RB26DETT").
			WithReferences(ref1)
		helper.CreateObject(t, article.Object())
		defer helper.DeleteObject(t, article.Object())

		res := helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.EqualValues(t, para1.Vector, res.Vector)

		_, err := helper.ReplaceReferencesReturn(t, []*models.SingleRef{ref1, ref2},
			article.ID, article.Class, "hasParagraphs", "", nil)
		require.NoError(t, err)
		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.EqualValues(t, []float32{3, 5, 7}, res.Vector)

		_, err = helper.ReplaceReferencesReturn(t, []*models.SingleRef{ref2},
			article.ID, article.Class, "hasParagraphs", "", nil)
		require.NoError(t, err)
		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.EqualValues(t, para2.Vector, res.Vector)

		_, err = helper.ReplaceReferencesReturn(t, []*models.SingleRef{},
			article.ID, article.Class, "hasParagraphs", "", nil)
		require.NoError(t, err)
		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.Empty(t, res.Vector)
	})

	t.Run("create object with references, remove references", func(t *testing.T) {
		ref1 := &models.SingleRef{Beacon: newBeacon(para1.Class, para1.ID)}
		ref2 := &models.SingleRef{Beacon: newBeacon(para2.Class, para2.ID)}

		article := articles.NewArticle().
			WithTitle("Popularity of the Nissan RB26DETT").
			WithReferences(ref1, ref2)
		helper.CreateObject(t, article.Object())
		defer helper.DeleteObject(t, article.Object())

		res := helper.AssertGetObject(t, article.Class, article.ID, "vector")
		expectedVec := []float32{3, 5, 7}
		assert.EqualValues(t, expectedVec, res.Vector)

		helper.DeleteReference(t, article.Object(), ref2, "hasParagraphs")
		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.EqualValues(t, para1.Vector, res.Vector)

		helper.DeleteReference(t, article.Object(), ref1, "hasParagraphs")
		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.Nil(t, res.Vector)
	})

	t.Run("create object add references, remove references", func(t *testing.T) {
		ref1 := &models.SingleRef{Beacon: newBeacon(para1.Class, para1.ID)}
		ref2 := &models.SingleRef{Beacon: newBeacon(para2.Class, para2.ID)}

		article := articles.NewArticle().
			WithTitle("Popularity of the Nissan RB26DETT")
		helper.CreateObject(t, article.Object())
		defer helper.DeleteObject(t, article.Object())

		res := helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.Nil(t, res.Vector)

		helper.AddReference(t, article.Object(), ref1, "hasParagraphs")
		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.EqualValues(t, para1.Vector, res.Vector)

		helper.AddReference(t, article.Object(), ref2, "hasParagraphs")
		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.EqualValues(t, []float32{3, 5, 7}, res.Vector)

		helper.DeleteReference(t, article.Object(), ref1, "hasParagraphs")
		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.EqualValues(t, para2.Vector, res.Vector)

		helper.DeleteReference(t, article.Object(), ref2, "hasParagraphs")
		res = helper.AssertGetObject(t, article.Class, article.ID, "vector")
		assert.Nil(t, res.Vector)
	})

	t.Run("batch create objects", func(t *testing.T) {
		ref1 := &models.SingleRef{Beacon: newBeacon(para1.Class, para1.ID)}
		ref2 := &models.SingleRef{Beacon: newBeacon(para2.Class, para2.ID)}

		article1 := articles.NewArticle().
			WithTitle("Popularity of the Nissan RB26DETT").
			WithReferences(ref1, ref2)
		defer helper.DeleteObject(t, article1.Object())

		article2 := articles.NewArticle().
			WithTitle("A Nissan RB Origin Story").
			WithReferences(ref1, ref2)
		defer helper.DeleteObject(t, article2.Object())

		batch := []*models.Object{article1.Object(), article2.Object()}
		helper.CreateObjectsBatch(t, batch)

		res := helper.AssertGetObject(t, article1.Class, article1.ID, "vector")
		assert.EqualValues(t, []float32{3, 5, 7}, res.Vector)
		res = helper.AssertGetObject(t, article2.Class, article2.ID, "vector")
		assert.EqualValues(t, []float32{3, 5, 7}, res.Vector)
	})

	t.Run("batch create references", func(t *testing.T) {
		batchRef := func(article *articles.Article, para *articles.Paragraph) *models.BatchReference {
			return &models.BatchReference{
				From: strfmt.URI(crossref.NewSource("Article", "hasParagraphs", article.ID).String()),
				To:   strfmt.URI(crossref.NewLocalhost("Paragraph", para.ID).String()),
			}
		}
		addBatch := func(t *testing.T, refs ...*models.BatchReference) {
			resp, err := helper.AddReferences(t, refs)
			helper.CheckReferencesBatchResponse(t, resp, err)
		}
		vector := func(article *articles.Article) []float32 {
			return helper.AssertGetObject(t, article.Class, article.ID, "vector").Vector
		}

		t.Run("two references to one article", func(t *testing.T) {
			article := articles.NewArticle().WithTitle("Popularity of the Nissan RB26DETT")
			helper.CreateObject(t, article.Object())
			defer helper.DeleteObject(t, article.Object())

			addBatch(t, batchRef(article, para1), batchRef(article, para2))
			assert.EqualValues(t, []float32{3, 5, 7}, vector(article))
		})

		t.Run("references to two articles", func(t *testing.T) {
			articleA := articles.NewArticle().WithTitle("Popularity of the Nissan RB26DETT")
			articleB := articles.NewArticle().WithTitle("A Nissan RB Origin Story")
			helper.CreateObject(t, articleA.Object())
			defer helper.DeleteObject(t, articleA.Object())
			helper.CreateObject(t, articleB.Object())
			defer helper.DeleteObject(t, articleB.Object())

			addBatch(t, batchRef(articleA, para1), batchRef(articleB, para1), batchRef(articleB, para2))
			assert.EqualValues(t, []float32{2, 4, 6}, vector(articleA))
			assert.EqualValues(t, []float32{3, 5, 7}, vector(articleB))
		})

		t.Run("article with an inline reference", func(t *testing.T) {
			article := articles.NewArticle().
				WithTitle("Popularity of the Nissan RB26DETT").
				WithReferences(&models.SingleRef{Beacon: newBeacon(para1.Class, para1.ID)})
			helper.CreateObject(t, article.Object())
			defer helper.DeleteObject(t, article.Object())
			assert.EqualValues(t, []float32{2, 4, 6}, vector(article))

			addBatch(t, batchRef(article, para2))
			assert.EqualValues(t, []float32{3, 5, 7}, vector(article))
		})

		t.Run("consecutive batches", func(t *testing.T) {
			article := articles.NewArticle().WithTitle("Popularity of the Nissan RB26DETT")
			helper.CreateObject(t, article.Object())
			defer helper.DeleteObject(t, article.Object())

			addBatch(t, batchRef(article, para1))
			assert.EqualValues(t, []float32{2, 4, 6}, vector(article))

			addBatch(t, batchRef(article, para2))
			assert.EqualValues(t, []float32{3, 5, 7}, vector(article))
		})

		t.Run("vector cleared when no referenced object has a vector", func(t *testing.T) {
			paraX := articles.NewParagraph().WithVector([]float32{2, 4, 6})
			helper.CreateObject(t, paraX.Object())

			article := articles.NewArticle().
				WithTitle("Popularity of the Nissan RB26DETT").
				WithReferences(&models.SingleRef{Beacon: newBeacon(paraX.Class, paraX.ID)})
			helper.CreateObject(t, article.Object())
			defer helper.DeleteObject(t, article.Object())
			assert.EqualValues(t, []float32{2, 4, 6}, vector(article))

			helper.DeleteObject(t, paraX.Object())

			paraV := articles.NewParagraph()
			helper.CreateObject(t, paraV.Object())
			defer helper.DeleteObject(t, paraV.Object())

			addBatch(t, batchRef(article, paraV))
			assert.Empty(t, vector(article))
		})
	})
}

func TestCentroidNamedVector(t *testing.T) {
	helper.SetupClient(os.Getenv(weaviateEndpoint))

	paragraphClass := articles.ParagraphsClass()
	articleClass := articles.ArticlesClass()
	articleClass.VectorConfig = map[string]models.VectorConfig{
		"centroid": {
			Vectorizer: map[string]interface{}{
				"ref2vec-centroid": map[string]interface{}{
					"referenceProperties": []string{"hasParagraphs"},
				},
			},
			VectorIndexType: "hnsw",
		},
	}

	helper.CreateClass(t, paragraphClass)
	helper.CreateClass(t, articleClass)
	defer func() {
		helper.DeleteClass(t, articleClass.Class)
		helper.DeleteClass(t, paragraphClass.Class)
	}()

	para1 := articles.NewParagraph().WithVector([]float32{2, 4, 6})
	helper.CreateObject(t, para1.Object())
	para2 := articles.NewParagraph().WithVector([]float32{4, 6, 8})
	helper.CreateObject(t, para2.Object())

	ref1 := &models.SingleRef{Beacon: newBeacon(para1.Class, para1.ID)}
	ref2 := &models.SingleRef{Beacon: newBeacon(para2.Class, para2.ID)}

	article := articles.NewArticle().WithTitle("Popularity of the Nissan RB26DETT")
	helper.CreateObject(t, article.Object())
	defer helper.DeleteObject(t, article.Object())

	centroid := func() models.Vector {
		return helper.AssertGetObject(t, article.Class, article.ID, "vector").Vectors["centroid"]
	}
	assert.Nil(t, centroid())

	helper.AddReference(t, article.Object(), ref1, "hasParagraphs")
	assert.EqualValues(t, []float32{2, 4, 6}, centroid())

	helper.AddReference(t, article.Object(), ref2, "hasParagraphs")
	assert.EqualValues(t, []float32{3, 5, 7}, centroid())

	helper.DeleteReference(t, article.Object(), ref1, "hasParagraphs")
	assert.EqualValues(t, []float32{4, 6, 8}, centroid())

	helper.DeleteReference(t, article.Object(), ref2, "hasParagraphs")
	assert.Nil(t, centroid())
}

func TestCentroidNamedVectorBatchReferences(t *testing.T) {
	helper.SetupClient(os.Getenv(weaviateEndpoint))

	paragraphClass := articles.ParagraphsClass()
	articleClass := articles.ArticlesClass()
	articleClass.VectorConfig = map[string]models.VectorConfig{
		"centroid": {
			Vectorizer: map[string]interface{}{
				"ref2vec-centroid": map[string]interface{}{
					"referenceProperties": []string{"hasParagraphs"},
				},
			},
			VectorIndexType: "hnsw",
		},
	}

	helper.CreateClass(t, paragraphClass)
	helper.CreateClass(t, articleClass)
	defer func() {
		helper.DeleteClass(t, articleClass.Class)
		helper.DeleteClass(t, paragraphClass.Class)
	}()

	para1 := articles.NewParagraph().WithVector([]float32{2, 4, 6})
	helper.CreateObject(t, para1.Object())
	para2 := articles.NewParagraph().WithVector([]float32{4, 6, 8})
	helper.CreateObject(t, para2.Object())

	article := articles.NewArticle().WithTitle("Popularity of the Nissan RB26DETT")
	helper.CreateObject(t, article.Object())
	defer helper.DeleteObject(t, article.Object())

	centroid := func() models.Vector {
		return helper.AssertGetObject(t, article.Class, article.ID, "vector").Vectors["centroid"]
	}
	assert.Nil(t, centroid())

	resp, err := helper.AddReferences(t, []*models.BatchReference{
		{
			From: strfmt.URI(crossref.NewSource("Article", "hasParagraphs", article.ID).String()),
			To:   strfmt.URI(crossref.NewLocalhost("Paragraph", para1.ID).String()),
		},
		{
			From: strfmt.URI(crossref.NewSource("Article", "hasParagraphs", article.ID).String()),
			To:   strfmt.URI(crossref.NewLocalhost("Paragraph", para2.ID).String()),
		},
	})
	helper.CheckReferencesBatchResponse(t, resp, err)
	assert.EqualValues(t, []float32{3, 5, 7}, centroid())

	helper.DeleteObject(t, para1.Object())
	helper.DeleteObject(t, para2.Object())
	paraV := articles.NewParagraph()
	helper.CreateObject(t, paraV.Object())
	resp, err = helper.AddReferences(t, []*models.BatchReference{{
		From: strfmt.URI(crossref.NewSource("Article", "hasParagraphs", article.ID).String()),
		To:   strfmt.URI(crossref.NewLocalhost("Paragraph", paraV.ID).String()),
	}})
	helper.CheckReferencesBatchResponse(t, resp, err)
	assert.Nil(t, centroid())
}

func TestCentroidNamedVectorClearedByBatchReferences(t *testing.T) {
	helper.SetupClient(os.Getenv(weaviateEndpoint))

	paragraphClass := articles.ParagraphsClass()
	articleClass := articles.ArticlesClass()
	articleClass.VectorConfig = map[string]models.VectorConfig{
		"centroid": {
			Vectorizer: map[string]interface{}{
				"ref2vec-centroid": map[string]interface{}{
					"referenceProperties": []string{"hasParagraphs"},
				},
			},
			VectorIndexType: "hnsw",
		},
		"own": {
			Vectorizer:      map[string]interface{}{"none": map[string]interface{}{}},
			VectorIndexType: "hnsw",
		},
	}

	helper.CreateClass(t, paragraphClass)
	helper.CreateClass(t, articleClass)
	defer func() {
		helper.DeleteClass(t, articleClass.Class)
		helper.DeleteClass(t, paragraphClass.Class)
	}()

	paraX := articles.NewParagraph().WithVector([]float32{2, 4, 6})
	helper.CreateObject(t, paraX.Object())

	article := articles.NewArticle().
		WithTitle("Popularity of the Nissan RB26DETT").
		WithReferences(&models.SingleRef{Beacon: newBeacon(paraX.Class, paraX.ID)})
	article.Vectors = models.Vectors{"own": []float32{1, 1, 1}}
	helper.CreateObject(t, article.Object())
	defer helper.DeleteObject(t, article.Object())

	vectors := func() models.Vectors {
		return helper.AssertGetObject(t, article.Class, article.ID, "vector").Vectors
	}
	got := vectors()
	assert.EqualValues(t, []float32{2, 4, 6}, got["centroid"])
	assert.EqualValues(t, []float32{1, 1, 1}, got["own"])

	helper.DeleteObject(t, paraX.Object())
	paraV := articles.NewParagraph()
	helper.CreateObject(t, paraV.Object())
	defer helper.DeleteObject(t, paraV.Object())

	resp, err := helper.AddReferences(t, []*models.BatchReference{{
		From: strfmt.URI(crossref.NewSource("Article", "hasParagraphs", article.ID).String()),
		To:   strfmt.URI(crossref.NewLocalhost("Paragraph", paraV.ID).String()),
	}})
	helper.CheckReferencesBatchResponse(t, resp, err)

	got = vectors()
	assert.Nil(t, got["centroid"])
	assert.EqualValues(t, []float32{1, 1, 1}, got["own"])
}

func TestCentroidBatchReferencesMultiTenant(t *testing.T) {
	helper.SetupClient(os.Getenv(weaviateEndpoint))

	const tenant = "t1"
	mt := &models.MultiTenancyConfig{Enabled: true}

	paragraphClass := articles.ParagraphsClass()
	paragraphClass.MultiTenancyConfig = mt
	articleClass := articles.ArticlesClass()
	articleClass.MultiTenancyConfig = mt
	articleClass.ModuleConfig = map[string]interface{}{
		"ref2vec-centroid": map[string]interface{}{
			"referenceProperties": []string{"hasParagraphs"},
		},
	}
	articleClass.Vectorizer = "ref2vec-centroid"

	helper.CreateClass(t, paragraphClass)
	helper.CreateClass(t, articleClass)
	defer func() {
		helper.DeleteClass(t, articleClass.Class)
		helper.DeleteClass(t, paragraphClass.Class)
	}()
	helper.CreateTenants(t, paragraphClass.Class, []*models.Tenant{{Name: tenant}})
	helper.CreateTenants(t, articleClass.Class, []*models.Tenant{{Name: tenant}})

	para1 := articles.NewParagraph().WithTenant(tenant).WithVector([]float32{2, 4, 6})
	helper.CreateObject(t, para1.Object())
	para2 := articles.NewParagraph().WithTenant(tenant).WithVector([]float32{4, 6, 8})
	helper.CreateObject(t, para2.Object())

	article := articles.NewArticle().WithTenant(tenant).WithTitle("Popularity of the Nissan RB26DETT")
	helper.CreateObject(t, article.Object())

	resp, err := helper.AddReferences(t, []*models.BatchReference{
		{
			From:   strfmt.URI(crossref.NewSource("Article", "hasParagraphs", article.ID).String()),
			To:     strfmt.URI(crossref.NewLocalhost("Paragraph", para1.ID).String()),
			Tenant: tenant,
		},
		{
			From:   strfmt.URI(crossref.NewSource("Article", "hasParagraphs", article.ID).String()),
			To:     strfmt.URI(crossref.NewLocalhost("Paragraph", para2.ID).String()),
			Tenant: tenant,
		},
	})
	helper.CheckReferencesBatchResponse(t, resp, err)

	res, err := helper.TenantObjectWithInclude(t, article.Class, article.ID, tenant, "vector")
	require.NoError(t, err)
	assert.EqualValues(t, []float32{3, 5, 7}, res.Vector)
}

func newBeacon(className string, id strfmt.UUID) strfmt.URI {
	return crossref.New("localhost", className, id).SingleRef().Beacon
}
