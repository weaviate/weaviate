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

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	objectsclient "github.com/weaviate/weaviate/client/objects"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/sample-schema/articles"
)

// Reference adds and PATCHes running concurrently on one object must all land,
// and the centroid must end up matching the final references.
func TestCentroidConcurrentWrites(t *testing.T) {
	helper.SetupClient(os.Getenv(weaviateEndpoint))

	const (
		articleCount = 3
		refsPerArt   = 40
	)

	tests := []struct {
		name      string
		configure func(*models.Class)
		centroid  func(*models.Object) []float32
		patch     func(id strfmt.UUID) *models.Object
		verify    func(t *testing.T, obj *models.Object)
	}{
		{
			name: "named vector",
			configure: func(c *models.Class) {
				c.VectorConfig = map[string]models.VectorConfig{
					"centroid": {
						Vectorizer: map[string]any{"ref2vec-centroid": map[string]any{
							"referenceProperties": []string{"hasParagraphs"},
						}},
						VectorIndexType: "hnsw",
					},
					"other": {
						Vectorizer:      map[string]any{"none": map[string]any{}},
						VectorIndexType: "hnsw",
					},
				}
			},
			centroid: func(o *models.Object) []float32 {
				v, _ := o.Vectors["centroid"].([]float32)
				return v
			},
			patch: func(id strfmt.UUID) *models.Object {
				return &models.Object{
					Class: "Article", ID: id,
					Properties: map[string]any{"title": "patched"},
					Vectors:    models.Vectors{"other": []float32{9, 9, 9}},
				}
			},
			verify: func(t *testing.T, o *models.Object) {
				assert.Equal(t, []float32{9, 9, 9}, o.Vectors["other"])
			},
		},
		{
			name: "legacy vector",
			configure: func(c *models.Class) {
				c.Vectorizer = "ref2vec-centroid"
				c.ModuleConfig = map[string]any{"ref2vec-centroid": map[string]any{
					"referenceProperties": []string{"hasParagraphs"},
				}}
			},
			centroid: func(o *models.Object) []float32 { return o.Vector },
			patch: func(id strfmt.UUID) *models.Object {
				return &models.Object{
					Class: "Article", ID: id,
					Properties: map[string]any{"title": "patched"},
				}
			},
			verify: func(t *testing.T, o *models.Object) {},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			paragraphClass := articles.ParagraphsClass()
			articleClass := articles.ArticlesClass()
			tt.configure(articleClass)
			helper.CreateClass(t, paragraphClass)
			helper.CreateClass(t, articleClass)
			defer func() {
				helper.DeleteClass(t, articleClass.Class)
				helper.DeleteClass(t, paragraphClass.Class)
			}()

			paragraphs := make([]*articles.Paragraph, refsPerArt)
			want := make([]float32, 3)
			for i := range paragraphs {
				vec := []float32{float32(i), float32(2 * i), float32(3 * i)}
				paragraphs[i] = articles.NewParagraph().WithVector(vec)
				helper.CreateObject(t, paragraphs[i].Object())
				for d := range want {
					want[d] += vec[d] / refsPerArt
				}
			}

			arts := make([]*articles.Article, articleCount)
			for i := range arts {
				arts[i] = articles.NewArticle().WithTitle("initial")
				helper.CreateObject(t, arts[i].Object())
			}

			logger, _ := test.NewNullLogger()
			eg := enterrors.NewErrorGroupWrapper(logger)
			for _, art := range arts {
				for i, p := range paragraphs {
					ref := &models.SingleRef{Beacon: newBeacon(p.Class, p.ID)}
					eg.Go(func() error {
						_, err := helper.AddReferenceReturn(t, ref, art.ID, art.Class, "hasParagraphs", "", nil)
						return err
					})
					if i == refsPerArt/2 {
						eg.Go(func() error {
							params := objectsclient.NewObjectsClassPatchParams().
								WithClassName(art.Class).WithID(art.ID).WithBody(tt.patch(art.ID))
							_, err := helper.Client(t).Objects.ObjectsClassPatch(params, nil)
							return err
						})
					}
				}
			}
			require.NoError(t, eg.Wait())

			for _, art := range arts {
				obj := helper.AssertGetObject(t, art.Class, art.ID, "vector")
				props := obj.Properties.(map[string]any)
				refs, _ := props["hasParagraphs"].([]any)
				assert.Equal(t, refsPerArt, len(refs), "references lost on %s", art.ID)
				assert.Equal(t, "patched", props["title"], "PATCH lost on %s", art.ID)
				assert.InDeltaSlice(t, want, tt.centroid(obj), 1e-3, fmt.Sprintf("stale centroid on %s", art.ID))
				tt.verify(t, obj)
			}
		})
	}
}
