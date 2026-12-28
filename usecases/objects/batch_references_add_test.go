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

package objects

import (
	"context"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

func TestGetReferenceClassesNamesMissingTarget(t *testing.T) {
	article := &models.Class{
		Class:      "Article",
		Properties: []*models.Property{{Name: "hasParagraphs", DataType: []string{"Paragraph"}}},
	}
	sm := &fakeSchemaManager{GetSchemaResponse: schema.Schema{Objects: &models.Schema{Classes: []*models.Class{article}}}}

	tests := []struct {
		name    string
		toClass string
		wantErr string
	}{
		{name: "target class in the beacon", toClass: "Missing", wantErr: `target class "Missing" not found in schema`},
		{name: "target class from the reference property", wantErr: `target class "Paragraph" not found in schema`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fetched := map[string]versioned.Class{"Article": {Class: article}}
			_, _, _, err := getReferenceClasses(context.Background(), nil, sm, "Article", "hasParagraphs", tt.toClass, fetched)
			require.EqualError(t, err, tt.wantErr)
		})
	}
}

func TestBatchAddReferencesRefusesNonReferenceSourceProperty(t *testing.T) {
	const id = "d18c8e5e-0000-0000-0000-000000000001"
	classes := []*models.Class{
		{Class: "Article", Properties: []*models.Property{
			{Name: "title", DataType: schema.DataTypeText.PropString()},
			{Name: "author", DataType: []string{"Author"}},
		}},
		{Class: "Author"},
	}

	tests := []struct {
		name     string
		fromProp string
		to       string
		wantErr  string
	}{
		{name: "text property, no target class", fromProp: "title", to: id, wantErr: "property 'title' is not a reference property"},
		{name: "dotted name, target class", fromProp: "author.x", to: "Author/" + id, wantErr: "property author.x does not exist for class Article"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, b, repo, _, authz := newNSManagers(t, classes, false)
			repo.On("AddBatchReferences", mock.Anything).Return(nil).Once()
			// Without the refusal, a missing target class is detected as "text".
			authz.Deny(authorization.ShardsData("text", "")...)

			refs, err := b.AddReferences(context.Background(), &models.Principal{Username: "u"}, []*models.BatchReference{
				{From: strfmt.URI("weaviate://localhost/Article/" + id + "/" + tt.fromProp), To: strfmt.URI("weaviate://localhost/" + tt.to)},
				{From: strfmt.URI("weaviate://localhost/Article/" + id + "/author"), To: strfmt.URI("weaviate://localhost/Author/" + id)},
			}, nil)
			require.NoError(t, err)
			require.Len(t, refs, 2)
			assert.EqualError(t, refs[0].Err, tt.wantErr)
			assert.NoError(t, refs[1].Err)
			repo.AssertExpectations(t)
		})
	}
}
