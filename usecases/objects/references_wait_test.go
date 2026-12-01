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
	"slices"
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
	"github.com/weaviate/weaviate/usecases/auth/authorization"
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
// class, and for a target class this node lacks, before reading either object.
// A target class it has at an older version is not waited for, as before.
func TestReferenceTenancyCheckWaitsForBothClasses(t *testing.T) {
	mt := &models.MultiTenancyConfig{Enabled: true}
	article := &models.Class{Class: "Article", MultiTenancyConfig: mt, Properties: []*models.Property{{Name: "hasParagraphs", DataType: []string{"Paragraph"}}}}
	paragraph := &models.Class{Class: "Paragraph", MultiTenancyConfig: mt}
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")

	tests := []struct {
		name          string
		fetched       map[string]versioned.Class
		targetMissing bool
		wantWaited    uint64
	}{
		{
			name:          "a target class in the request this node lacks",
			fetched:       map[string]versioned.Class{"Article": {Class: article, Version: 7}, "Paragraph": {Class: paragraph, Version: 9}},
			targetMissing: true,
			wantWaited:    9,
		},
		{
			name:          "a target class looked up during the check this node lacks",
			fetched:       map[string]versioned.Class{"Article": {Class: article, Version: 7}},
			targetMissing: true,
			wantWaited:    9,
		},
		{
			name:       "a target class this node has at an older version",
			fetched:    map[string]versioned.Class{"Article": {Class: article, Version: 7}},
			wantWaited: 7,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sm := &fakeSchemaManager{GetSchemaResponse: schema.Schema{Objects: &models.Schema{Classes: []*models.Class{article, paragraph}}}}
			lagging := &laggingSchema{schemaManager: sm, versions: map[string]uint64{"Article": 7, "Paragraph": 9}, applied: 100}
			if tt.targetMissing {
				lagging.missing = map[string]bool{"Paragraph": true}
			}
			var waitedAtReads []uint64
			repo := new(fakeObjectFinder)
			repo.On("Exists", mock.Anything, mock.Anything).
				Run(func(mock.Arguments) { waitedAtReads = append(waitedAtReads, lagging.maxWaited()) }).
				Return(true, nil)

			_, err := validateReferenceMultiTenancy(context.Background(), nil, lagging, mocks.NewMockAuthorizer(), repo,
				&crossref.RefSource{Class: "Article", Property: "hasParagraphs", TargetID: id},
				&crossref.Ref{Class: "Paragraph", TargetID: id}, "tenant1", "tenant1", tt.fetched, new(error), new(bool))

			require.NoError(t, err)
			assert.Equal(t, []uint64{tt.wantWaited, tt.wantWaited}, waitedAtReads)
		})
	}
}

// laggingSchema is a node behind the leader: class lookups answer at versions,
// the node lacks the classes in missing, and a wait for any version above
// applied fails.
type laggingSchema struct {
	schemaManager
	versions map[string]uint64
	missing  map[string]bool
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

func (s *laggingSchema) ReadOnlyClass(name string) *models.Class {
	if s.missing[name] {
		return nil
	}
	return s.schemaManager.ReadOnlyClass(name)
}

func (s *laggingSchema) WaitForUpdate(_ context.Context, version uint64) error {
	s.waited = append(s.waited, version)
	if version > s.applied {
		return errors.New("schema wait timed out")
	}
	return nil
}

func (s *laggingSchema) maxWaited() uint64 {
	return slices.Max(append([]uint64{0}, s.waited...))
}

// TestBatchReferencesWaitOnce checks a batch of multi-tenant references on a
// node behind the leader waits at most once per kind of class: the rows keep
// their checks with no further waits. A failed wait for a source class fails
// the batch where AddBatchReferences' own wait would; one for a target class
// this node lacks is not reported.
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
	tests := []struct {
		name       string
		applied    uint64
		missing    map[string]bool
		wantWaited []uint64
		wantErr    bool
	}{
		{name: "the source class is not applied", applied: 5, wantWaited: []uint64{7}, wantErr: true},
		{name: "a target class this node lacks is not applied", applied: 7, missing: map[string]bool{"Paragraph": true}, wantWaited: []uint64{7, 9}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, b, repo, _, _ := newNSManagers(t, classes, false)
			repo.On("Exists", mock.Anything, mock.Anything).Return(true, nil)
			repo.On("AddBatchReferences", mock.Anything).Return(nil).Maybe()
			lagging := &laggingSchema{schemaManager: b.schemaManager, versions: map[string]uint64{"Article": 7, "Paragraph": 9}, missing: tt.missing, applied: tt.applied}
			b.schemaManager = lagging

			_, err := b.AddReferences(context.Background(), &models.Principal{}, refs, nil)

			if tt.wantErr {
				var internal ErrInternal
				require.ErrorAs(t, err, &internal)
				require.ErrorContains(t, err, "schema wait timed out")
				repo.AssertNotCalled(t, "AddBatchReferences", mock.Anything)
			} else {
				require.NoError(t, err)
				repo.AssertCalled(t, "AddBatchReferences", mock.Anything)
			}
			assert.Equal(t, tt.wantWaited, lagging.waited, "no later row waits again")
			repo.AssertNumberOfCalls(t, "Exists", 2*len(refs))
		})
	}
}

// TestReferenceWritesKeepTheirStatusesWhenTheWaitFails pins each reference
// write's answer when this node cannot apply the class version in time: every
// check keeps its order and status, as before the waits moved, and only a
// request that passes them all fails, at its last wait, with 500.
func TestReferenceWritesKeepTheirStatusesWhenTheWaitFails(t *testing.T) {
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
	cases := []struct {
		name          string
		deny          []string
		property      string
		sourceMissing bool
		want          map[string]int // by write; a missing write skips the case
	}{
		{name: "the caller may not read the class", deny: authorization.CollectionsMetadata("MyClass"), property: "ref", want: map[string]int{"add": StatusForbidden, "update": StatusForbidden, "delete": StatusForbidden}},
		{name: "the caller may not read the target", deny: authorization.ShardsData("Other", ""), property: "ref", want: map[string]int{"add": StatusForbidden, "update": StatusForbidden}},
		{name: "an invalid property name", property: "_id", want: map[string]int{"add": StatusBadRequest, "update": StatusBadRequest, "delete": StatusBadRequest}},
		{name: "the source object is missing", property: "ref", sourceMissing: true, want: map[string]int{"add": StatusNotFound, "update": StatusNotFound, "delete": StatusNotFound}},
		{name: "every check passes", property: "ref", want: map[string]int{"add": StatusInternalServerError, "update": StatusInternalServerError, "delete": StatusInternalServerError}},
	}
	local := schema.Schema{Objects: &models.Schema{Classes: []*models.Class{
		{Class: "MyClass", Properties: []*models.Property{{Name: "ref", DataType: []string{"Other"}}}},
		{Class: "Other"},
	}}}
	for _, tc := range cases {
		for name, write := range writes {
			want, ok := tc.want[name]
			if !ok {
				continue
			}
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				m := newFakeGetManager(local)
				sm := m.schemaManager.(*fakeSchemaManager)
				sm.ClassVersion = 7
				sm.WaitForUpdateErr = errors.New("schema wait timed out")
				if len(tc.deny) > 0 {
					m.authorizer.Deny(tc.deny...)
				}
				source := &search.Result{ClassName: "MyClass", ID: id, Schema: map[string]interface{}{"ref": models.MultipleRef{{Beacon: beacon}}}}
				if tc.sourceMissing {
					source = nil
				}
				m.repo.On("Object", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(source, nil).Maybe()
				m.repo.On("Exists", "Other", mock.Anything).Return(true, nil).Maybe()
				m.repo.On("Exists", "MyClass", mock.Anything).Return(!tc.sourceMissing, nil).Maybe()

				err := write(m, tc.property)

				require.NotNil(t, err)
				assert.Equal(t, want, err.Code, err.Msg)
			})
		}
	}
}

// TestReferenceWritesWaitForANewerTarget checks adding and replacing a
// reference wait for a target class this node lacks before reading the target
// object. The target can be newer than the source: a reference property may
// name a class created later.
func TestReferenceWritesWaitForANewerTarget(t *testing.T) {
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	ctx, principal := context.Background(), &models.Principal{}
	beacon := strfmt.URI("weaviate://localhost/Other/" + id)
	writes := map[string]func(m fakeGetManager){
		"AddObjectReference": func(m fakeGetManager) {
			_ = m.AddObjectReference(ctx, principal, &AddReferenceInput{Class: "MyClass", ID: id, Property: "ref", Ref: models.SingleRef{Beacon: beacon}}, nil, "")
		},
		"UpdateObjectReferences": func(m fakeGetManager) {
			_ = m.UpdateObjectReferences(ctx, principal, &PutReferenceInput{Class: "MyClass", ID: id, Property: "ref", Refs: models.MultipleRef{{Beacon: beacon}}}, nil, "")
		},
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			m := newFakeGetManager(schema.Schema{Objects: &models.Schema{Classes: []*models.Class{
				{Class: "MyClass", Properties: []*models.Property{{Name: "ref", DataType: []string{"Other"}}}},
				{Class: "Other"},
			}}})
			lagging := &laggingSchema{schemaManager: m.schemaManager, versions: map[string]uint64{"MyClass": 7, "Other": 9}, missing: map[string]bool{"Other": true}, applied: 100}
			m.schemaManager = lagging
			var waitedAtTargetRead []uint64
			m.repo.On("Object", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				Return(&search.Result{ClassName: "MyClass", ID: id, Schema: map[string]interface{}{}}, nil).Maybe()
			m.repo.On("Exists", "MyClass", mock.Anything).Return(true, nil).Maybe()
			m.repo.On("PutObject", mock.Anything, mock.Anything).Return(nil).Maybe()
			m.repo.On("AddReference", mock.Anything, mock.Anything).Return(nil).Maybe()
			m.modulesProvider.On("UsingRef2Vec", mock.Anything).Return(false).Maybe()
			m.repo.On("Exists", "Other", mock.Anything).Run(func(mock.Arguments) {
				waitedAtTargetRead = append(waitedAtTargetRead, lagging.maxWaited())
			}).Return(true, nil)

			write(m)

			require.NotEmpty(t, waitedAtTargetRead)
			for _, waited := range waitedAtTargetRead {
				assert.Equal(t, uint64(9), waited, "waited for the target class before reading the target")
			}
		})
	}
}

// TestReferenceWritesDoNotWaitForATargetThisNodeHas checks a write whose target
// class this node has, at a version older than the leader's, answers as before:
// it does not wait for the target version, which it may be behind on, e.g.
// after a property add, and the batch's own wait stays at the source version.
func TestReferenceWritesDoNotWaitForATargetThisNodeHas(t *testing.T) {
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

// TestReferenceUpdateWaitsOnceForATargetThisNodeLacks replaces a property's
// references to a target class this node lacks: one failed wait or lookup for
// it is not reported and stops the later references from waiting again.
func TestReferenceUpdateWaitsOnceForATargetThisNodeLacks(t *testing.T) {
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	refs := models.MultipleRef{
		{Beacon: strfmt.URI("weaviate://localhost/Other/5a1cd361-1e0d-42ae-bd52-ee09cb5f31c1")},
		{Beacon: strfmt.URI("weaviate://localhost/Other/5a1cd361-1e0d-42ae-bd52-ee09cb5f31c2")},
		{Beacon: strfmt.URI("weaviate://localhost/Other/5a1cd361-1e0d-42ae-bd52-ee09cb5f31c3")},
	}
	tests := []struct {
		name       string
		lookupErr  bool
		wantWaited []uint64
	}{
		{name: "the target wait fails", wantWaited: []uint64{7, 9, 7}},
		{name: "the target lookup fails", lookupErr: true, wantWaited: []uint64{7, 7}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := newFakeGetManager(schema.Schema{Objects: &models.Schema{Classes: []*models.Class{
				{Class: "MyClass", Properties: []*models.Property{{Name: "ref", DataType: []string{"Other"}}}},
				{Class: "Other"},
			}}})
			lagging := &laggingSchema{schemaManager: m.schemaManager, versions: map[string]uint64{"MyClass": 7, "Other": 9}, missing: map[string]bool{"Other": true}, applied: 8}
			var schemaManager schemaManager = lagging
			if tt.lookupErr {
				schemaManager = &failingTargetLookup{laggingSchema: lagging}
			}
			m.schemaManager = schemaManager
			m.repo.On("Object", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				Return(&search.Result{ClassName: "MyClass", ID: id, Schema: map[string]interface{}{}}, nil)
			m.repo.On("Exists", mock.Anything, mock.Anything).Return(true, nil)
			m.repo.On("PutObject", mock.Anything, mock.Anything).Return(nil)

			err := m.UpdateObjectReferences(context.Background(), &models.Principal{}, &PutReferenceInput{Class: "MyClass", ID: id, Property: "ref", Refs: refs}, nil, "")

			require.Nil(t, err)
			assert.Equal(t, tt.wantWaited, lagging.waited)
		})
	}
}

// failingTargetLookup fails the lookup of the class Other, as with no leader.
type failingTargetLookup struct{ *laggingSchema }

func (s *failingTargetLookup) GetCachedClassNoAuth(ctx context.Context, names ...string) (map[string]versioned.Class, error) {
	if slices.Contains(names, "Other") {
		return nil, errors.New("no leader")
	}
	return s.laggingSchema.GetCachedClassNoAuth(ctx, names...)
}
