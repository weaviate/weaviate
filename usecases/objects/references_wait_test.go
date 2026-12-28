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
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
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
	}, {Class: "Other"}}}})
	run := func(mock.Arguments) {}
	if onRead != nil {
		run = onRead(m.schemaManager.(*fakeSchemaManager))
	}
	m.repo.On("Object", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Run(run).Return(nil, nil).Maybe()
	m.repo.On("Exists", mock.Anything, mock.Anything).Run(run).Return(false, nil).Maybe()
	m.repo.On("Query", mock.Anything).Return([]search.Result{}, nil).Maybe()
	return m
}

// TestReferenceWritesWhenTheWaitFails pins each reference write's answer when
// this node cannot apply the class version in time: checks that run before the
// wait keep their status, and the wait fails the request with 500, which a
// client can retry, instead of a "not found" for an object that exists.
func TestReferenceWritesWhenTheWaitFails(t *testing.T) {
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	beacon := strfmt.URI("weaviate://localhost/Other/" + id)
	ctx, principal := context.Background(), &models.Principal{}
	writes := map[string]func(m fakeGetManager, property string) *Error{
		"add": func(m fakeGetManager, property string) *Error {
			return m.AddObjectReference(ctx, principal, &AddReferenceInput{Class: "MyClass", ID: id, Property: property, Ref: models.SingleRef{Beacon: beacon}}, nil, "")
		},
		"update": func(m fakeGetManager, property string) *Error {
			return m.UpdateObjectReferences(ctx, principal, &PutReferenceInput{Class: "MyClass", ID: id, Property: property, Refs: models.MultipleRef{{Beacon: beacon}}}, nil, "")
		},
		"delete": func(m fakeGetManager, property string) *Error {
			return m.DeleteObjectReference(ctx, principal, &DeleteReferenceInput{Class: "MyClass", ID: id, Property: property, Reference: models.SingleRef{Beacon: beacon}}, nil, "")
		},
	}
	// Update reads the object before it checks the class, so it waits first.
	cases := []struct {
		name          string
		deny          []string
		property      string
		sourceMissing bool
		want          map[string]int
	}{
		{name: "the caller may not read the class", deny: authorization.CollectionsMetadata("MyClass"), property: "ref", want: map[string]int{"add": StatusForbidden, "update": StatusInternalServerError, "delete": StatusForbidden}},
		{name: "an invalid property name", property: "_id", want: map[string]int{"add": StatusBadRequest, "update": StatusInternalServerError, "delete": StatusBadRequest}},
		{name: "the source object is missing", property: "ref", sourceMissing: true, want: map[string]int{"add": StatusInternalServerError, "update": StatusInternalServerError, "delete": StatusInternalServerError}},
		{name: "every check passes", property: "ref", want: map[string]int{"add": StatusInternalServerError, "update": StatusInternalServerError, "delete": StatusInternalServerError}},
	}
	local := schema.Schema{Objects: &models.Schema{Classes: []*models.Class{
		{Class: "MyClass", Properties: []*models.Property{{Name: "ref", DataType: []string{"Other"}}}},
		{Class: "Other"},
	}}}
	for _, tc := range cases {
		for name, write := range writes {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				m := newFakeGetManager(local)
				sm := m.schemaManager.(*fakeSchemaManager)
				sm.ClassVersion = 7
				sm.WaitForUpdateErr = errors.New("deadline exceeded: version got=5 want=7")
				if len(tc.deny) > 0 {
					m.authorizer.Deny(tc.deny...)
				}
				source := &search.Result{ClassName: "MyClass", ID: id, Schema: map[string]interface{}{"ref": models.MultipleRef{{Beacon: beacon}}}}
				if tc.sourceMissing {
					source = nil
				}
				m.repo.On("Object", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(source, nil).Maybe()
				m.repo.On("Exists", mock.Anything, mock.Anything).Return(!tc.sourceMissing, nil).Maybe()

				err := write(m, tc.property)

				require.NotNil(t, err)
				assert.Equal(t, tc.want[name], err.Code, err.Msg)
				if name == "update" {
					assert.NotContains(t, err.Error(), "7", "the class version stays out of an answer before the class check")
				}
			})
		}
	}
}

// TestBatchReferencesWaitOnce checks a batch of multi-tenant references waits
// once, before any row reads an object, and fails the batch if that wait fails,
// as object batches do.
func TestBatchReferencesWaitOnce(t *testing.T) {
	mt := &models.MultiTenancyConfig{Enabled: true}
	classes := []*models.Class{
		{Class: "Article", MultiTenancyConfig: mt, Properties: []*models.Property{{Name: "hasParagraphs", DataType: []string{"Paragraph"}}}},
		{Class: "Paragraph", MultiTenancyConfig: mt},
	}
	var refs []*models.BatchReference
	for _, id := range []string{"5a1cd361-1e0d-42ae-bd52-ee09cb5f31c1", "5a1cd361-1e0d-42ae-bd52-ee09cb5f31c2", "5a1cd361-1e0d-42ae-bd52-ee09cb5f31c3"} {
		refs = append(refs, &models.BatchReference{
			From:   strfmt.URI("weaviate://localhost/Article/" + id + "/hasParagraphs"),
			To:     strfmt.URI("weaviate://localhost/Paragraph/" + id),
			Tenant: "tenant1",
		})
	}
	_, b, repo, _, _ := newNSManagers(t, classes, false)
	lagging := &laggingSchema{schemaManager: b.schemaManager, versions: map[string]uint64{"Article": 7, "Paragraph": 9}, applied: 5}
	b.schemaManager = lagging

	_, err := b.AddReferences(context.Background(), &models.Principal{}, refs, nil)

	require.ErrorContains(t, err, "schema wait timed out")
	assert.Equal(t, []uint64{7}, lagging.waited, "one wait for the whole batch")
	repo.AssertNotCalled(t, "Exists", mock.Anything, mock.Anything)
}

// TestReferenceWritesDoNotWaitForTheTargetClass checks a write whose target
// class is newer than the version this node applied answers as before: only
// the source class is waited for, and the batch writes at the source version.
func TestReferenceWritesDoNotWaitForTheTargetClass(t *testing.T) {
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	beacon := strfmt.URI("weaviate://localhost/Other/" + id)
	ctx, principal := context.Background(), &models.Principal{}
	writes := map[string]func(m fakeGetManager) *Error{
		"add": func(m fakeGetManager) *Error {
			return m.AddObjectReference(ctx, principal, &AddReferenceInput{Class: "MyClass", ID: id, Property: "ref", Ref: models.SingleRef{Beacon: beacon}}, nil, "")
		},
		"update": func(m fakeGetManager) *Error {
			return m.UpdateObjectReferences(ctx, principal, &PutReferenceInput{Class: "MyClass", ID: id, Property: "ref", Refs: models.MultipleRef{{Beacon: beacon}}}, nil, "")
		},
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			m := newFakeGetManager(schema.Schema{Objects: &models.Schema{Classes: []*models.Class{
				{Class: "MyClass", Properties: []*models.Property{{Name: "ref", DataType: []string{"Other"}}}},
				{Class: "Other"},
			}}})
			lagging := &laggingSchema{schemaManager: m.schemaManager, versions: map[string]uint64{"MyClass": 7, "Other": 9}, applied: 8}
			m.schemaManager = lagging
			m.repo.On("Object", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				Return(&search.Result{ClassName: "MyClass", ID: id, Schema: map[string]interface{}{}}, nil).Maybe()
			m.repo.On("Exists", mock.Anything, mock.Anything).Return(true, nil).Maybe()
			m.repo.On("PutObject", mock.Anything, mock.Anything).Return(nil).Maybe()
			m.repo.On("AddReference", mock.Anything, mock.Anything).Return(nil).Maybe()
			m.modulesProvider.On("UsingRef2Vec", mock.Anything).Return(false).Maybe()

			require.Nil(t, write(m))
			assert.NotContains(t, lagging.waited, uint64(9))
		})
	}

	t.Run("batch", func(t *testing.T) {
		mt := &models.MultiTenancyConfig{Enabled: true}
		classes := []*models.Class{
			{Class: "Article", MultiTenancyConfig: mt, Properties: []*models.Property{{Name: "hasParagraphs", DataType: []string{"Paragraph"}}}},
			{Class: "Paragraph", MultiTenancyConfig: mt},
		}
		_, b, repo, _, _ := newNSManagers(t, classes, false)
		repo.On("Exists", mock.Anything, mock.Anything).Return(true, nil)
		repo.On("AddBatchReferences", mock.Anything).Return(nil)
		lagging := &laggingSchema{schemaManager: b.schemaManager, versions: map[string]uint64{"Article": 7, "Paragraph": 9}, applied: 8}
		b.schemaManager = lagging

		_, err := b.AddReferences(ctx, principal, []*models.BatchReference{{
			From:   strfmt.URI("weaviate://localhost/Article/" + id + "/hasParagraphs"),
			To:     strfmt.URI("weaviate://localhost/Paragraph/" + id),
			Tenant: "tenant1",
		}}, nil)

		require.NoError(t, err)
		assert.NotContains(t, lagging.waited, uint64(9))
		assert.Equal(t, uint64(7), repo.CapturedSchemaVersion, "AddBatchReferences waits for the source version")
	})
}

// laggingSchema is a node behind the leader: class lookups answer at versions,
// and a wait for any version above applied fails.
type laggingSchema struct {
	schemaManager
	versions map[string]uint64
	applied  uint64
	waited   []uint64
}

func (s *laggingSchema) GetCachedClass(ctx context.Context, principal *models.Principal, names ...string) (map[string]versioned.Class, error) {
	res, err := s.schemaManager.GetCachedClass(ctx, principal, names...)
	for name, vc := range res {
		vc.Version = s.versions[name]
		res[name] = vc
	}
	return res, err
}

func (s *laggingSchema) GetCachedClassNoAuth(ctx context.Context, names ...string) (map[string]versioned.Class, error) {
	return s.GetCachedClass(ctx, nil, names...)
}

func (s *laggingSchema) WaitForUpdate(_ context.Context, version uint64) error {
	s.waited = append(s.waited, version)
	if version > s.applied {
		return errors.New("schema wait timed out")
	}
	return nil
}
