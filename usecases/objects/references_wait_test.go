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
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
)

// TestReferenceWritesWaitBeforeReading checks reference writes wait for the
// class version they look up before reading any object, which this node may not
// have applied yet after a create through another node.
func TestReferenceWritesWaitBeforeReading(t *testing.T) {
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	ctx, principal := context.Background(), &models.Principal{}
	beacon := strfmt.URI("weaviate://localhost/Other/" + id)
	writes := map[string]func(m fakeGetManager){
		"AddObjectReference": func(m fakeGetManager) {
			_ = m.AddObjectReference(ctx, principal, &AddReferenceInput{Class: "MyClass", ID: id, Property: "ref", Ref: models.SingleRef{Beacon: beacon}}, nil, "")
		},
		"DeleteObjectReference": func(m fakeGetManager) {
			_ = m.DeleteObjectReference(ctx, principal, &DeleteReferenceInput{Class: "MyClass", ID: id, Property: "ref", Reference: models.SingleRef{Beacon: beacon}}, nil, "")
		},
		"UpdateObjectReferences": func(m fakeGetManager) {
			_ = m.UpdateObjectReferences(ctx, principal, &PutReferenceInput{Class: "MyClass", ID: id, Property: "ref", Refs: models.MultipleRef{{Beacon: beacon}}}, nil, "")
		},
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			var waitedAtReads []uint64
			m := newReadTestManager(func(fake *fakeSchemaManager) func(mock.Arguments) {
				fake.ClassVersion = 7
				return func(mock.Arguments) { waitedAtReads = append(waitedAtReads, fake.MaxWaitedSchemaVersion) }
			})
			write(m)
			require.NotEmpty(t, waitedAtReads)
			for _, waited := range waitedAtReads {
				assert.Equal(t, uint64(7), waited, "waited for the class version before the read")
			}
		})
		t.Run(name+" denied", func(t *testing.T) {
			m := newReadTestManager(nil)
			m.authorizer.SetErr(errors.New("denied"))
			write(m)
			assert.Empty(t, m.schemaManager.(*fakeSchemaManager).WaitedVersions)
		})
	}
}

// newReadTestManager returns a manager whose local schema holds MyClass with a
// reference property; the fake records every wait. onRead, if set, configures
// the fake and returns what runs on each object read.
func newReadTestManager(onRead func(*fakeSchemaManager) func(mock.Arguments)) fakeGetManager {
	m := newFakeGetManager(schema.Schema{Objects: &models.Schema{Classes: []*models.Class{{
		Class: "MyClass", Properties: []*models.Property{{Name: "ref", DataType: []string{"Other"}}},
	}}}})
	run := func(mock.Arguments) {}
	if onRead != nil {
		run = onRead(m.schemaManager.(*fakeSchemaManager))
	}
	m.repo.On("Object", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Run(run).Return(nil, nil).Maybe()
	m.repo.On("Exists", mock.Anything, mock.Anything).Run(run).Return(false, nil).Maybe()
	m.repo.On("Query", mock.Anything).Return([]search.Result{}, nil).Maybe()
	return m
}

// TestReferenceTenancyCheckWaitsForBothClasses checks the multi-tenancy check of
// a reference, which batch and single reference adds run, waits for the source
// and the target class version before reading either object.
func TestReferenceTenancyCheckWaitsForBothClasses(t *testing.T) {
	mt := &models.MultiTenancyConfig{Enabled: true}
	article := &models.Class{Class: "Article", MultiTenancyConfig: mt, Properties: []*models.Property{{Name: "hasParagraphs", DataType: []string{"Paragraph"}}}}
	paragraph := &models.Class{Class: "Paragraph", MultiTenancyConfig: mt}
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")

	tests := []struct {
		name    string
		fetched map[string]versioned.Class
	}{
		{
			name:    "both classes in the request",
			fetched: map[string]versioned.Class{"Article": {Class: article, Version: 7}, "Paragraph": {Class: paragraph, Version: 9}},
		},
		{
			// the fake answers the target lookup at ClassVersion
			name:    "the target class looked up during the check",
			fetched: map[string]versioned.Class{"Article": {Class: article, Version: 7}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sm := &fakeSchemaManager{
				GetSchemaResponse: schema.Schema{Objects: &models.Schema{Classes: []*models.Class{article, paragraph}}},
				ClassVersion:      9,
			}
			var waitedAtReads []uint64
			repo := new(fakeObjectFinder)
			repo.On("Exists", mock.Anything, mock.Anything).
				Run(func(mock.Arguments) { waitedAtReads = append(waitedAtReads, sm.MaxWaitedSchemaVersion) }).
				Return(true, nil)

			_, err := validateReferenceMultiTenancy(context.Background(), nil, sm, mocks.NewMockAuthorizer(), repo,
				&crossref.RefSource{Class: "Article", Property: "hasParagraphs", TargetID: id},
				&crossref.Ref{Class: "Paragraph", TargetID: id}, "tenant1", "tenant1", tt.fetched)

			require.NoError(t, err)
			assert.Equal(t, []uint64{9, 9}, waitedAtReads, "both objects read once both classes were applied")
		})
	}
}
