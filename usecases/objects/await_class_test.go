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
	"errors"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/search"
)

// TestReadsAwaitTheClass checks each request that reads an object before it
// waits for anything waits for its class first, which this node may not have
// applied yet after a create through another node, and only once the caller is
// authorized.
func TestReadsAwaitTheClass(t *testing.T) {
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	ctx, principal := context.Background(), &models.Principal{}
	reads := map[string]func(m fakeGetManager, class string){
		"GetObject": func(m fakeGetManager, class string) {
			_, _ = m.GetObject(ctx, principal, class, id, additional.Properties{}, nil, "")
		},
		"HeadObject": func(m fakeGetManager, class string) {
			_, _ = m.HeadObject(ctx, principal, class, id, nil, "")
		},
		"Query": func(m fakeGetManager, class string) {
			_, _ = m.Query(ctx, principal, &QueryParams{Class: class, Limit: ptInt64(10)})
		},
		"AddObjectReference": func(m fakeGetManager, class string) {
			_ = m.AddObjectReference(ctx, principal, &AddReferenceInput{Class: class, ID: id, Property: "ref", Ref: models.SingleRef{Beacon: strfmt.URI("weaviate://localhost/Other/" + id)}}, nil, "")
		},
		"UpdateObjectReferences": func(m fakeGetManager, class string) {
			_ = m.UpdateObjectReferences(ctx, principal, &PutReferenceInput{Class: class, ID: id, Property: "ref"}, nil, "")
		},
		"DeleteObjectReference": func(m fakeGetManager, class string) {
			_ = m.DeleteObjectReference(ctx, principal, &DeleteReferenceInput{Class: class, ID: id, Property: "ref", Reference: models.SingleRef{Beacon: strfmt.URI("weaviate://localhost/Other/" + id)}}, nil, "")
		},
	}
	// the fake records every wait, and needs the class for the requests to go on
	local := schema.Schema{Objects: &models.Schema{Classes: []*models.Class{{
		Class: "MyClass", Properties: []*models.Property{{Name: "ref", DataType: []string{"Other"}}},
	}}}}
	newManager := func() fakeGetManager {
		m := newFakeGetManager(local)
		m.repo.On("Object", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, nil).Maybe()
		m.repo.On("Exists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		m.repo.On("Query", mock.Anything).Return([]search.Result{}, nil).Maybe()
		return m
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			read(m, "MyClass")
			assert.Equal(t, []string{"MyClass"}, m.schemaManager.(*fakeSchemaManager).AwaitedClasses)
		})
		t.Run(name+" denied", func(t *testing.T) {
			m := newManager()
			m.authorizer.SetErr(errors.New("denied"))
			read(m, "MyClass")
			assert.Empty(t, m.schemaManager.(*fakeSchemaManager).AwaitedClasses)
		})
	}

	t.Run("GetObjectClassFromName waits only for a class this node lacks", func(t *testing.T) {
		m := newFakeGetManager(local)
		_, _ = m.GetObjectClassFromName(ctx, principal, "MyClass")
		_, _ = m.GetObjectClassFromName(ctx, principal, "Created")
		assert.Equal(t, []string{"Created"}, m.schemaManager.(*fakeSchemaManager).AwaitedClasses)
	})
}
