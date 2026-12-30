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
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/objects/validation"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
)

func Test_ReferencesAddDeprecated(t *testing.T) {
	cls := "Zoo"
	id := strfmt.UUID("my-id")
	t.Run("without prior refs", func(t *testing.T) {
		req := AddReferenceInput{
			ID:       id,
			Property: "hasAnimals",
			Ref: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/d18c8e5e-a339-4c15-8af6-56b0cfe33ce7"),
			},
		}
		m := newFakeGetManager(zooAnimalSchemaForTest())
		m.repo.On("Exists", "Animal", mock.Anything).Return(true, nil)
		m.repo.On("ObjectByID", mock.Anything, mock.Anything, mock.Anything).Return(&search.Result{
			ClassName: cls,
			Schema: map[string]interface{}{
				"name": "MyZoo",
			},
		}, nil)
		expectedRefProperty := "hasAnimals"
		source := crossref.NewSource(schema.ClassName(cls), schema.PropertyName(expectedRefProperty), id)
		target := crossref.New("localhost", "Animal", "d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")
		m.repo.On("AddReference", source, target).Return(nil)
		m.modulesProvider.On("UsingRef2Vec", mock.Anything).Return(false)

		err := m.AddObjectReference(context.Background(), nil, &req, nil, "")
		require.Nil(t, err)
		m.repo.AssertExpectations(t)
	})
	t.Run("source object missing", func(t *testing.T) {
		req := AddReferenceInput{
			ID:       strfmt.UUID("my-id"),
			Property: "hasAnimals",
			Ref: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/d18c8e5e-a339-4c15-8af6-56b0cfe33ce7"),
			},
		}
		m := newFakeGetManager(zooAnimalSchemaForTest())
		m.repo.On("ObjectByID", mock.Anything, mock.Anything, mock.Anything).Return(nil, nil)
		err := m.AddObjectReference(context.Background(), nil, &req, nil, "")
		require.NotNil(t, err)
		if !err.BadRequest() {
			t.Errorf("error expected: not found error got: %v", err)
		}
	})
	t.Run("source object missing", func(t *testing.T) {
		req := AddReferenceInput{
			ID:       strfmt.UUID("my-id"),
			Property: "hasAnimals",
			Ref: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/d18c8e5e-a339-4c15-8af6-56b0cfe33ce7"),
			},
		}
		m := newFakeGetManager(zooAnimalSchemaForTest())
		m.repo.On("ObjectByID", mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.New("any"))
		err := m.AddObjectReference(context.Background(), nil, &req, nil, "")
		require.NotNil(t, err)
		if err.Code != StatusInternalServerError {
			t.Errorf("error expected: internal error, got: %v", err)
		}
	})
}

// Test_ReferencesClasslessOnNSReturnsGone pins the NS-gate added to the three
// reference use cases: on namespace-enabled clusters a classless call
// (input.Class == "") returns 410 Gone instead of running the legacy
// scan-all-collections fallback. The REST layer rejects the deprecated route
// with 410 before reaching the use case, so this gate is defensive for
// direct/internal callers — it MUST NOT fire on non-NS clusters (covered by
// Test_ReferencesAddDeprecated above, which still drives the scan path).
func Test_ReferencesClasslessOnNSReturnsGone(t *testing.T) {
	id := strfmt.UUID("d18c8e5e-0000-0000-0000-56b0cfe33ce7")
	beacon := strfmt.URI("weaviate://localhost/d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")

	t.Run("AddObjectReference", func(t *testing.T) {
		m := newFakeGetManager(zooAnimalSchemaForTest())
		m.config.Config.Namespaces.Enabled = true
		err := m.AddObjectReference(context.Background(), nil, &AddReferenceInput{
			ID: id, Property: "hasAnimals", Ref: models.SingleRef{Beacon: beacon},
		}, nil, "")
		require.NotNil(t, err)
		require.Equal(t, StatusGone, err.Code)
		require.True(t, err.Gone())
		// The legacy path's ObjectByID lookup must NOT be reached on NS clusters.
		m.repo.AssertNotCalled(t, "ObjectByID", mock.Anything, mock.Anything, mock.Anything)
	})
	t.Run("UpdateObjectReferences", func(t *testing.T) {
		m := newFakeGetManager(zooAnimalSchemaForTest())
		m.config.Config.Namespaces.Enabled = true
		err := m.UpdateObjectReferences(context.Background(), nil, &PutReferenceInput{
			ID: id, Property: "hasAnimals",
			Refs: models.MultipleRef{&models.SingleRef{Beacon: beacon}},
		}, nil, "")
		require.NotNil(t, err)
		require.Equal(t, StatusGone, err.Code)
		require.True(t, err.Gone())
		m.repo.AssertNotCalled(t, "Object", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	})
	t.Run("DeleteObjectReference", func(t *testing.T) {
		m := newFakeGetManager(zooAnimalSchemaForTest())
		m.config.Config.Namespaces.Enabled = true
		err := m.DeleteObjectReference(context.Background(), nil, &DeleteReferenceInput{
			ID: id, Property: "hasAnimals", Reference: models.SingleRef{Beacon: beacon},
		}, nil, "")
		require.NotNil(t, err)
		require.Equal(t, StatusGone, err.Code)
		require.True(t, err.Gone())
		m.repo.AssertNotCalled(t, "Object", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	})
}

func Test_ReferenceAdd(t *testing.T) {
	t.Parallel()
	var (
		cls    = "Zoo"
		prop   = "hasAnimals"
		id     = strfmt.UUID("d18c8e5e-000-0000-0000-56b0cfe33ce7")
		refID  = strfmt.UUID("d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")
		uri    = strfmt.URI("weaviate://localhost/d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")
		anyErr = errors.New("any")
		ref    = models.SingleRef{Beacon: uri}
		req    = AddReferenceInput{
			Class:    cls,
			ID:       id,
			Property: prop,
			Ref:      ref,
		}
		source = crossref.NewSource(schema.ClassName(cls), schema.PropertyName(prop), id)
		target = crossref.New("localhost", "Animal", refID)
	)

	tests := []struct {
		Name string
		// inputs
		Req AddReferenceInput

		// outputs
		ExpectedRef models.SingleRef
		WantCode    int
		WantErr     error
		SrcNotFound bool
		// control errors
		ErrAddRef       error
		ErrTargetExists error
		ErrSrcExists    error
		ErrAuth         error
		ErrLock         error
		ErrSchema       error
		// Stage: 1 -> validation(), 2 -> target exists(), 3 -> source exists(), 4 -> AddReference()
		Stage int
	}{
		{
			Name: "authorization", Req: req, Stage: 0,
			WantCode: StatusForbidden, WantErr: anyErr, ErrAuth: anyErr,
		},
		{
			Name: "get schema",
			Req:  req, Stage: 1,
			ErrSchema: anyErr,
			WantCode:  StatusBadRequest,
		},
		{
			Name: "empty data type",
			Req:  AddReferenceInput{Class: cls, ID: id, Property: "emptyType", Ref: ref}, Stage: 1,
			WantCode: StatusBadRequest,
		},
		{
			Name: "primitive data type",
			Req:  AddReferenceInput{Class: cls, ID: id, Property: "name", Ref: ref}, Stage: 1,
			WantCode: StatusBadRequest,
		},
		{
			Name: "unknown property",
			Req:  AddReferenceInput{Class: cls, ID: id, Property: "unknown", Ref: ref}, Stage: 1,
			WantCode: StatusBadRequest,
		},
		{
			Name: "valid class name",
			Req:  AddReferenceInput{Class: "-", ID: id, Property: prop}, Stage: 1,
			WantCode: StatusBadRequest,
		},
		{
			Name: "reserved property name",
			Req:  AddReferenceInput{Class: cls, ID: id, Property: "_id"}, Stage: 1,
			WantCode: StatusBadRequest,
		},
		{
			Name: "valid property name",
			Req:  AddReferenceInput{Class: cls, ID: id, Property: "-"}, Stage: 1,
			WantCode: StatusBadRequest,
		},

		{Name: "add valid reference", Req: req, Stage: 4},
		{
			Name: "referenced class not found", Req: req, Stage: 2,
			WantCode:        StatusBadRequest,
			ErrTargetExists: anyErr,
			WantErr:         anyErr,
		},
		{
			Name: "source object internal error", Req: req, Stage: 3,
			WantCode:     StatusInternalServerError,
			ErrSrcExists: anyErr,
			WantErr:      anyErr,
		},
		{
			Name: "source object missing", Req: req, Stage: 3,
			WantCode:    StatusNotFound,
			SrcNotFound: true,
		},
		{
			Name: "internal error", Req: req, Stage: 4,
			WantCode:  StatusInternalServerError,
			ErrAddRef: anyErr,
			WantErr:   anyErr,
		},
	}

	for _, tc := range tests {
		t.Run(tc.Name, func(t *testing.T) {
			m := newFakeGetManager(zooAnimalSchemaForTest())
			m.authorizer.SetErr(tc.ErrAuth)
			m.schemaManager.(*fakeSchemaManager).GetschemaErr = tc.ErrSchema
			m.modulesProvider.On("UsingRef2Vec", mock.Anything).Return(false)
			if tc.Stage >= 2 {
				m.repo.On("Exists", "Animal", refID).Return(true, tc.ErrTargetExists).Once()
			}
			if tc.Stage >= 3 {
				m.repo.On("Exists", tc.Req.Class, tc.Req.ID).Return(!tc.SrcNotFound, tc.ErrSrcExists).Once()
			}
			if tc.Stage >= 4 {
				m.repo.On("AddReference", source, target).Return(tc.ErrAddRef).Once()
			}

			err := m.AddObjectReference(context.Background(), nil, &tc.Req, nil, "")
			if tc.WantCode != 0 {
				code := 0
				if err != nil {
					code = err.Code
				}
				if code != tc.WantCode {
					t.Fatalf("code expected: %v, got %v", tc.WantCode, code)
				}

				if tc.WantErr != nil && !errors.Is(err, tc.WantErr) {
					t.Errorf("wrapped error expected: %v, got %v", tc.WantErr, err.Err)
				}

			}
			m.repo.AssertExpectations(t)
		})
	}
}

func Test_ReferenceUpdate(t *testing.T) {
	t.Parallel()
	var (
		cls    = "Zoo"
		prop   = "hasAnimals"
		id     = strfmt.UUID("d18c8e5e-000-0000-0000-56b0cfe33ce7")
		refID  = strfmt.UUID("d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")
		uri    = strfmt.URI("weaviate://localhost/Animals/d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")
		anyErr = errors.New("any")
		refs   = models.MultipleRef{&models.SingleRef{Beacon: uri, Class: "Animals"}}
		req    = PutReferenceInput{
			Class:    cls,
			ID:       id,
			Property: prop,
			Refs:     refs,
		}
	)

	tests := []struct {
		Name string
		// inputs
		Req PutReferenceInput

		// outputs
		ExpectedRef models.SingleRef
		WantCode    int
		WantErr     error
		SrcNotFound bool
		// control errors
		ErrPutRefs      error
		ErrTargetExists error
		ErrSrcExists    error
		ErrAuth         error
		ErrLock         error
		ErrSchema       error
		// Stage: 1 -> validation(), 2 -> target exists(), 3 -> PutObject()
		Stage int
	}{
		{
			Name: "source object internal error", Req: req,
			WantCode:     StatusInternalServerError,
			ErrSrcExists: anyErr,
			WantErr:      anyErr,
			Stage:        1,
		},
		{
			Name: "source object missing", Req: req,
			WantCode:    StatusNotFound,
			SrcNotFound: true,
			Stage:       1,
		},
		{
			Name: "authorization", Req: req,
			WantCode: StatusForbidden, WantErr: anyErr, ErrAuth: anyErr,
			Stage: 0,
		},
		{
			Name: "get schema",
			Req:  req, Stage: 1,
			ErrSchema: anyErr,
			WantCode:  StatusBadRequest,
		},
		{
			Name: "empty data type",
			Req:  PutReferenceInput{Class: cls, ID: id, Property: "emptyType", Refs: refs}, Stage: 1,
			WantCode: StatusBadRequest,
		},
		{
			Name: "primitive data type",
			Req:  PutReferenceInput{Class: cls, ID: id, Property: "name", Refs: refs}, Stage: 1,
			WantCode: StatusBadRequest,
		},
		{
			Name: "unknown property",
			Req:  PutReferenceInput{Class: cls, ID: id, Property: "unknown", Refs: refs}, Stage: 1,
			WantCode: StatusBadRequest,
		},
		{
			Name: "reserved property name",
			Req:  PutReferenceInput{Class: cls, ID: id, Property: "_id", Refs: refs}, Stage: 1,
			WantCode: StatusBadRequest,
		},
		{
			Name: "valid property name",
			Req:  PutReferenceInput{Class: cls, ID: id, Property: "-", Refs: refs}, Stage: 1,
			WantCode: StatusBadRequest,
		},

		{Name: "update valid reference", Req: req, Stage: 3},
		{
			Name: "referenced class not found", Req: req, Stage: 2,
			WantCode:        StatusBadRequest,
			ErrTargetExists: anyErr,
			WantErr:         anyErr,
		},
		{
			Name: "internal error", Req: req, Stage: 3,
			WantCode:   StatusInternalServerError,
			ErrPutRefs: anyErr,
			WantErr:    anyErr,
		},
	}

	for _, tc := range tests {
		t.Run(tc.Name, func(t *testing.T) {
			m := newFakeGetManager(zooAnimalSchemaForTest())
			m.authorizer.SetErr(tc.ErrAuth)
			m.schemaManager.(*fakeSchemaManager).GetschemaErr = tc.ErrSchema
			srcObj := &search.Result{
				ClassName: cls,
				Schema: map[string]interface{}{
					"name": "MyZoo",
				},
			}
			if tc.SrcNotFound {
				srcObj = nil
			}
			if tc.Stage >= 1 {
				m.repo.On("Object", cls, id, mock.Anything, mock.Anything, "").Return(srcObj, tc.ErrSrcExists)
			}

			if tc.Stage >= 2 {
				m.repo.On("Exists", "Animals", refID).Return(true, tc.ErrTargetExists).Once()
			}

			if tc.Stage >= 3 {
				m.repo.On("PutObject", mock.Anything, mock.Anything).Return(tc.ErrPutRefs).Once()
			}

			err := m.UpdateObjectReferences(context.Background(), nil, &tc.Req, nil, "")
			if tc.WantCode != 0 {
				code := 0
				if err != nil {
					code = err.Code
				}
				if code != tc.WantCode {
					t.Fatalf("code expected: %v, got %v", tc.WantCode, code)
				}

				if tc.WantErr != nil && !errors.Is(err, tc.WantErr) {
					t.Errorf("wrapped error expected: %v, got %v", tc.WantErr, err.Err)
				}

			}
			m.repo.AssertExpectations(t)
		})
	}
}

func Test_ReferenceDelete(t *testing.T) {
	t.Parallel()
	var (
		cls    = "Zoo"
		prop   = "hasAnimals"
		id     = strfmt.UUID("d18c8e5e-000-0000-0000-56b0cfe33ce7")
		uri    = strfmt.URI("weaviate://localhost/Animal/d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")
		anyErr = errors.New("any")
		ref    = models.SingleRef{Beacon: uri}
		ref2   = &models.SingleRef{Beacon: strfmt.URI("weaviate://localhost/d18c8e5e-a339-4c15-8af6-56b0cfe33ce5")}
		ref3   = &models.SingleRef{Beacon: strfmt.URI("weaviate://localhost/d18c8e5e-a339-4c15-8af6-56b0cfe33ce6")}
		req    = DeleteReferenceInput{
			Class:     cls,
			ID:        id,
			Property:  prop,
			Reference: ref,
		}
	)

	fakeProperties := func(refs ...*models.SingleRef) map[string]interface{} {
		mrefs := make(models.MultipleRef, len(refs))
		copy(mrefs, refs)
		return map[string]interface{}{
			"name": "MyZoo",
			prop:   mrefs,
		}
	}

	tests := []struct {
		Name string
		// inputs
		Req           DeleteReferenceInput
		properties    interface{}
		NewSrcRefsLen int
		// outputs
		ExpectedRef models.SingleRef
		WantCode    int
		WantErr     error
		SrcNotFound bool
		// control errors
		ErrPutRefs      error
		ErrTargetExists error
		ErrSrcExists    error
		ErrAuth         error
		ErrSchema       error
		// Stage: 1 -> validation(), 2 -> target exists(), 3 -> PutObject()
		Stage int
	}{
		{
			Name: "source object internal error", Req: req,
			WantCode:     StatusInternalServerError,
			ErrSrcExists: anyErr,
			WantErr:      anyErr, Stage: 2,
		},
		{
			Name: "source object missing", Req: req,
			WantCode:    StatusNotFound,
			SrcNotFound: true, Stage: 2,
		},
		{
			Name: "authorization", Req: req,
			WantCode: StatusForbidden, WantErr: anyErr, ErrAuth: anyErr, Stage: 1,
		},
		{
			Name: "get schema",
			Req:  req, Stage: 1,
			ErrSchema: anyErr,
			WantCode:  StatusBadRequest,
		},
		{
			Name: "empty data type",
			Req:  DeleteReferenceInput{Class: cls, ID: id, Property: "emptyType", Reference: ref}, Stage: 2,
			WantCode: StatusBadRequest,
		},
		{
			Name: "primitive data type",
			Req:  DeleteReferenceInput{Class: cls, ID: id, Property: "name", Reference: ref}, Stage: 2,
			WantCode: StatusBadRequest,
		},
		{
			Name: "unknown property",
			Req:  DeleteReferenceInput{Class: cls, ID: id, Property: "unknown", Reference: ref}, Stage: 2,
			WantCode: StatusBadRequest,
		},
		{
			Name: "reserved property name",
			Req:  DeleteReferenceInput{Class: cls, ID: id, Property: "_id"}, Stage: 1,
			WantCode: StatusBadRequest,
		},
		{
			Name: "valid property name",
			Req:  DeleteReferenceInput{Class: cls, ID: id, Property: "-"}, Stage: 1,
			WantCode: StatusBadRequest,
		},
		{
			Name:       "delete one reference",
			Req:        req,
			properties: fakeProperties(ref2, &ref, ref3), NewSrcRefsLen: 2,
			Stage: 3,
		},
		{
			Name:       "delete two references",
			Req:        req,
			properties: fakeProperties(&ref, ref2, &ref), NewSrcRefsLen: 1,
			Stage: 3,
		},
		{
			Name:       "delete all references",
			Req:        req,
			properties: fakeProperties(&ref, &ref), NewSrcRefsLen: 0,
			Stage: 3,
		},
		{
			Name:       "reference not found",
			Req:        req,
			properties: fakeProperties(ref2, ref3), NewSrcRefsLen: 2,
			Stage: 2,
		},
		{
			Name:       "wrong reference type",
			Req:        req,
			properties: map[string]interface{}{prop: "wrong reference type"}, NewSrcRefsLen: 0,
			Stage: 2,
		},
		{
			Name:       "empty properties list",
			Req:        req,
			properties: nil, NewSrcRefsLen: 0,
			Stage: 2,
		},
		{
			Name:       "internal error",
			Req:        req,
			properties: fakeProperties(ref2, &ref, ref3), NewSrcRefsLen: 3,
			Stage:      3,
			WantCode:   StatusInternalServerError,
			ErrPutRefs: anyErr,
			WantErr:    anyErr,
		},
	}

	for _, tc := range tests {
		t.Run(tc.Name, func(t *testing.T) {
			m := newFakeGetManager(zooAnimalSchemaForTest())
			m.authorizer.SetErr(tc.ErrAuth)
			m.schemaManager.(*fakeSchemaManager).GetschemaErr = tc.ErrSchema
			srcObj := &search.Result{
				ClassName: cls,
				Schema:    tc.properties,
			}
			if tc.SrcNotFound {
				srcObj = nil
			}
			if tc.Stage >= 2 {
				m.repo.On("Object", cls, id, mock.Anything, mock.Anything, "").Return(srcObj, tc.ErrSrcExists)
				m.modulesProvider.On("UsingRef2Vec", mock.Anything).Return(false)
			}

			if tc.Stage >= 3 {
				m.repo.On("PutObject", mock.Anything, mock.Anything).Return(tc.ErrPutRefs).Once()
			}

			err := m.DeleteObjectReference(context.Background(), nil, &tc.Req, nil, "")
			if tc.WantCode != 0 {
				code := 0
				if err != nil {
					code = err.Code
				}
				if code != tc.WantCode {
					t.Fatalf("code expected: %v, got %v", tc.WantCode, code)
				}

				if tc.WantErr != nil && !errors.Is(err, tc.WantErr) {
					t.Errorf("wrapped error expected: %v, got %v", tc.WantErr, err.Err)
				}

			} else if tc.properties != nil {
				refs, ok := srcObj.Schema.(map[string]interface{})[prop].(models.MultipleRef)
				if g, w := len(refs), tc.NewSrcRefsLen; ok && g != w {
					t.Errorf("length of source reference after deletion got:%v, want:%v", g, w)
				}

			}

			m.repo.AssertExpectations(t)
		})
	}
}

func Test_ReferenceAdd_Ref2Vec(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	m := newFakeGetManager(articleSchemaForTest())

	req := AddReferenceInput{
		Class:    "Article",
		ID:       strfmt.UUID("e1a60252-c38c-496d-8e54-306e1cedc5c4"),
		Property: "hasParagraphs",
		Ref: models.SingleRef{
			Beacon: strfmt.URI("weaviate://localhost/Paragraph/494a2fe5-3e4c-4e9a-a47e-afcd9814f5ea"),
		},
	}

	source := crossref.NewSource(schema.ClassName(req.Class), schema.PropertyName(req.Property), req.ID)
	target := crossref.New("localhost", "Paragraph", "494a2fe5-3e4c-4e9a-a47e-afcd9814f5ea")
	tenant := "randomTenant"

	parent := &search.Result{
		ID:        strfmt.UUID("e1a60252-c38c-496d-8e54-306e1cedc5c4"),
		ClassName: "Article",
		Schema:    map[string]interface{}{},
		Updated:   1,
	}

	ref1 := &search.Result{
		ID:        strfmt.UUID("494a2fe5-3e4c-4e9a-a47e-afcd9814f5ea"),
		ClassName: "Paragraph",
		Vector:    []float32{2, 4, 6},
	}

	m.repo.On("Exists", "Article", parent.ID).Return(true, nil)
	m.repo.On("Exists", "Paragraph", ref1.ID).Return(true, nil)
	m.repo.On("Object", "Article", parent.ID, search.SelectProperties{}, additional.Properties{}, tenant).Return(parent, nil)
	m.repo.On("Object", "Paragraph", ref1.ID, search.SelectProperties{}, additional.Properties{}, tenant).Return(ref1, nil)
	m.repo.On("AddReference", source, target).Return(nil)
	m.modulesProvider.On("UsingRef2Vec", mock.Anything).Return(true)
	m.modulesProvider.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).
		Return(ref1.Vector, nil)
	m.repo.On("PutObject", mock.Anything, ref1.Vector).Return(nil)
	err := m.Manager.AddObjectReference(ctx, nil, &req, nil, tenant)
	assert.Nil(t, err)
	require.Len(t, m.repo.CapturedPuts, 1)
	assert.Equal(t, int64(2), m.repo.CapturedPuts[0].object.LastUpdateTimeUnix, "one past the time read")
}

func Test_ReferenceAdd_Ref2Vec_DroppedNamedVector(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	sch := articleSchemaForTest()
	article := sch.Objects.Classes[1]
	article.Vectorizer = ""
	article.ModuleConfig = nil
	article.VectorIndexConfig = nil
	article.VectorConfig = map[string]models.VectorConfig{
		"centroid": {
			Vectorizer: map[string]interface{}{"ref2vec-centroid": map[string]interface{}{
				"referenceProperties": []string{"hasParagraphs"},
			}},
			VectorIndexType:   "hnsw",
			VectorIndexConfig: hnsw.UserConfig{},
		},
		"dropped": {
			Vectorizer:      map[string]interface{}{"none": map[string]interface{}{}},
			VectorIndexType: "none",
		},
	}
	m := newFakeGetManager(sch)

	parentID := strfmt.UUID("e1a60252-c38c-496d-8e54-306e1cedc5c4")
	refID := strfmt.UUID("494a2fe5-3e4c-4e9a-a47e-afcd9814f5ea")
	req := AddReferenceInput{
		Class:    "Article",
		ID:       parentID,
		Property: "hasParagraphs",
		Ref:      models.SingleRef{Beacon: strfmt.URI("weaviate://localhost/Paragraph/" + refID)},
	}
	parent := &search.Result{
		ID:        parentID,
		ClassName: "Article",
		Schema:    map[string]interface{}{},
		Vectors: models.Vectors{
			"centroid": []float32{1, 2, 3},
			"dropped":  []float32{4, 5, 6},
		},
	}

	var stored *models.Object
	m.repo.On("Exists", "Article", parentID).Return(true, nil)
	m.repo.On("Exists", "Paragraph", refID).Return(true, nil)
	m.repo.On("Object", "Article", parentID, search.SelectProperties{}, additional.Properties{}, "").Return(parent, nil)
	m.repo.On("AddReference", mock.Anything, mock.Anything).Return(nil)
	m.modulesProvider.On("UsingRef2Vec", mock.Anything).Return(true)
	m.modulesProvider.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).Return(nil, nil)
	m.repo.On("PutObject", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		stored = args.Get(0).(*models.Object)
	}).Return(nil)

	require.Nil(t, m.Manager.AddObjectReference(ctx, nil, &req, nil, ""))
	require.NotNil(t, stored)
	assert.Contains(t, stored.Vectors, "centroid")
	assert.NotContains(t, stored.Vectors, "dropped")
}

// A mid-drop named vector is still returned by the read, but the shard rejects
// any write carrying it, so the read-modify-write paths must leave it out.
func Test_ReferenceWriteBack_DroppedNamedVector(t *testing.T) {
	t.Parallel()

	parentID := strfmt.UUID("e1a60252-c38c-496d-8e54-306e1cedc5c4")
	refID := strfmt.UUID("494a2fe5-3e4c-4e9a-a47e-afcd9814f5ea")
	beacon := strfmt.URI("weaviate://localhost/Paragraph/" + refID)

	tests := []struct {
		name          string
		replace       bool
		ref2vec       bool
		droppedVector models.Vector
		wantPuts      int
	}{
		{name: "delete, dropped vector", droppedVector: []float32{4, 5, 6}, wantPuts: 1},
		{name: "delete, dropped multi-vector", droppedVector: [][]float32{{4, 5}, {6, 7}}, wantPuts: 1},
		{name: "delete with ref2vec, dropped vector", ref2vec: true, droppedVector: []float32{4, 5, 6}, wantPuts: 2},
		{name: "delete with ref2vec, dropped multi-vector", ref2vec: true, droppedVector: [][]float32{{4, 5}, {6, 7}}, wantPuts: 2},
		{name: "replace, dropped vector", replace: true, droppedVector: []float32{4, 5, 6}, wantPuts: 1},
		{name: "replace, dropped multi-vector", replace: true, droppedVector: [][]float32{{4, 5}, {6, 7}}, wantPuts: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			keptVectorizer := map[string]interface{}{"none": map[string]interface{}{}}
			if tc.ref2vec {
				keptVectorizer = map[string]interface{}{"ref2vec-centroid": map[string]interface{}{
					"referenceProperties": []string{"hasParagraphs"},
				}}
			}
			sch := articleSchemaForTest()
			article := sch.Objects.Classes[1]
			article.Vectorizer = ""
			article.ModuleConfig = nil
			article.VectorIndexConfig = nil
			article.VectorConfig = map[string]models.VectorConfig{
				"kept":      {Vectorizer: keptVectorizer, VectorIndexType: "hnsw", VectorIndexConfig: hnsw.UserConfig{}},
				"keptMulti": {Vectorizer: map[string]interface{}{"none": map[string]interface{}{}}, VectorIndexType: "hnsw", VectorIndexConfig: hnsw.UserConfig{}},
				"dropped":   {Vectorizer: map[string]interface{}{"none": map[string]interface{}{}}, VectorIndexType: "none"},
			}
			m := newFakeGetManager(sch)

			storedVectors := models.Vectors{
				"kept":      []float32{1, 2, 3},
				"keptMulti": [][]float32{{1, 2}, {3, 4}},
				"dropped":   tc.droppedVector,
			}
			parent := &search.Result{
				ID:        parentID,
				ClassName: "Article",
				Schema: map[string]interface{}{
					"hasParagraphs": models.MultipleRef{{Beacon: beacon}},
				},
				Vectors: storedVectors,
			}

			m.repo.On("Exists", "Paragraph", refID).Return(true, nil)
			m.repo.On("Object", "Article", parentID, mock.Anything, mock.Anything, "").Return(parent, nil)
			m.repo.On("PutObject", mock.Anything, mock.Anything).Return(nil)
			m.modulesProvider.On("UsingRef2Vec", mock.Anything).Return(tc.ref2vec)
			m.modulesProvider.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).Return(nil, nil)

			var err *Error
			if tc.replace {
				err = m.UpdateObjectReferences(ctx, nil, &PutReferenceInput{
					Class:    "Article",
					ID:       parentID,
					Property: "hasParagraphs",
					Refs:     models.MultipleRef{{Beacon: beacon}},
				}, nil, "")
			} else {
				err = m.DeleteObjectReference(ctx, nil, &DeleteReferenceInput{
					Class:     "Article",
					ID:        parentID,
					Property:  "hasParagraphs",
					Reference: models.SingleRef{Beacon: beacon},
				}, nil, "")
			}
			require.Nil(t, err)

			require.Len(t, m.repo.CapturedPuts, tc.wantPuts)
			for _, put := range m.repo.CapturedPuts {
				assert.NotContains(t, put.vectors, "dropped")
				assert.NotContains(t, put.multiVectors, "dropped")
				assert.NotContains(t, put.object.Vectors, "dropped")
				assert.Equal(t, []float32{1, 2, 3}, put.vectors["kept"])
				assert.Equal(t, [][]float32{{1, 2}, {3, 4}}, put.multiVectors["keptMulti"])
			}
			assert.Equal(t, tc.droppedVector, storedVectors["dropped"], "the read result must not be mutated")
		})
	}
}

func Test_ReferenceDelete_Ref2Vec(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	m := newFakeGetManager(articleSchemaForTest())

	req := DeleteReferenceInput{
		Class:    "Article",
		ID:       strfmt.UUID("e1a60252-c38c-496d-8e54-306e1cedc5c4"),
		Property: "hasParagraphs",
		Reference: models.SingleRef{
			Beacon: strfmt.URI("weaviate://localhost/Paragraph/494a2fe5-3e4c-4e9a-a47e-afcd9814f5ea"),
		},
	}

	tenant := "randomTenant"

	parent := &search.Result{
		ID:        strfmt.UUID("e1a60252-c38c-496d-8e54-306e1cedc5c4"),
		ClassName: "Article",
		Schema:    map[string]interface{}{},
	}

	ref1 := &search.Result{
		ID:        strfmt.UUID("494a2fe5-3e4c-4e9a-a47e-afcd9814f5ea"),
		ClassName: "Paragraph",
		Vector:    []float32{2, 4, 6},
	}

	m.repo.On("Exists", "Article", parent.ID).Return(true, nil)
	m.repo.On("Exists", "Paragraph", ref1.ID).Return(true, nil)
	m.repo.On("Object", req.Class, req.ID, search.SelectProperties{}, additional.Properties{}, tenant).Return(parent, nil)
	m.repo.On("PutObject", parent.Object(), []float32(nil)).Return(nil)
	m.modulesProvider.On("UsingRef2Vec", mock.Anything).Return(true)

	err := m.Manager.DeleteObjectReference(ctx, nil, &req, nil, tenant)
	assert.Nil(t, err)
}

func articleSchemaForTest() schema.Schema {
	return schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{
				{
					Class:             "Paragraph",
					VectorIndexConfig: hnsw.UserConfig{},
					Properties: []*models.Property{
						{
							Name:     "contents",
							DataType: []string{"text"},
						},
					},
				},
				{
					Class:             "Article",
					VectorIndexConfig: hnsw.UserConfig{},
					Properties: []*models.Property{
						{
							Name:         "title",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
						{
							Name:     "hasParagraphs",
							DataType: []string{"Paragraph"},
						},
					},
					Vectorizer: "ref2vec-centroid",
					ModuleConfig: map[string]interface{}{
						"ref2vec-centroid": map[string]interface{}{
							"referenceProperties": []string{"hasParagraphs"},
							"method":              "mean",
						},
					},
				},
			},
		},
	}
}

func zooAnimalSchemaForTest() schema.Schema {
	return schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{
				{
					Class:             "ZooAction",
					VectorIndexConfig: hnsw.UserConfig{},
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
						{
							Name:     "area",
							DataType: []string{"number"},
						},
						{
							Name:     "employees",
							DataType: []string{"int"},
						},
						{
							Name:     "located",
							DataType: []string{"geoCoordinates"},
						},
						{
							Name:     "foundedIn",
							DataType: []string{"date"},
						},
						{
							Name:     "hasAnimals",
							DataType: []string{"AnimalAction"},
						},
					},
				},
				{
					Class:             "AnimalAction",
					VectorIndexConfig: hnsw.UserConfig{},
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
					},
				},
				{
					Class:             "Zoo",
					VectorIndexConfig: hnsw.UserConfig{},
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
						{
							Name:     "area",
							DataType: []string{"number"},
						},
						{
							Name:     "employees",
							DataType: []string{"int"},
						},
						{
							Name:     "located",
							DataType: []string{"geoCoordinates"},
						},
						{
							Name:     "foundedIn",
							DataType: []string{"date"},
						},
						{
							Name:     "hasAnimals",
							DataType: []string{"Animal"},
						},
						{
							Name:     "emptyType",
							DataType: []string{""},
						},
					},
				},
				{
					Class:             "Animal",
					VectorIndexConfig: hnsw.UserConfig{},
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
					},
				},
				{
					Class:             "NotVectorized",
					VectorIndexConfig: hnsw.UserConfig{},
					Properties: []*models.Property{
						{
							Name:     "description",
							DataType: []string{"text"},
						},
					},
					Vectorizer: "none",
				},
			},
		},
	}
}

func TestValidateRefTargetExistenceProbesEveryTarget(t *testing.T) {
	refID := strfmt.UUID("a0b1c2d3-1e0d-42ae-bd52-ee09cb5f31cc")
	replicasErr := replicaerrors.NewNotEnoughReplicasError(errors.New("2 of 3 replicas down"))

	tests := []struct {
		name     string
		classes  []string
		answers  map[string]error // a nil answer means the class holds the target
		wantErr  error
		notFound bool
	}{
		{
			name:    "replica shortage before the holding class",
			classes: []string{"Alpha", "Beta"},
			answers: map[string]error{"Alpha": replicasErr, "Beta": nil},
		},
		{
			name:    "replica shortage after the holding class",
			classes: []string{"Beta", "Alpha"},
			answers: map[string]error{"Alpha": replicasErr, "Beta": nil},
		},
		{
			name:    "replica shortage and no holding class",
			classes: []string{"Alpha", "Beta"},
			answers: map[string]error{"Alpha": replicasErr},
			wantErr: replicaerrors.ErrReplicas,
		},
		{
			name:     "no holding class",
			classes:  []string{"Alpha", "Beta"},
			answers:  map[string]error{},
			notFound: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			exists := func(_ context.Context, class string, _ strfmt.UUID, _ *additional.ReplicationProperties, _ string) (bool, error) {
				err, ok := tt.answers[class]
				return ok && err == nil, err
			}
			v := validation.New(exists, &config.WeaviateConfig{}, nil, nil, false)

			err := validateRefTargetExistence(context.Background(), v, &crossref.Ref{TargetID: refID}, tt.classes, "")
			switch {
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
			case tt.notFound:
				require.Error(t, err)
				require.NotErrorIs(t, err, replicaerrors.ErrReplicas)
			default:
				require.NoError(t, err)
			}
		})
	}
}

func TestFindObjectForLooksUpClasslessBeaconsInPropertyTargets(t *testing.T) {
	id := strfmt.UUID("a0b1c2d3-1e0d-42ae-bd52-ee09cb5f31cc")
	source := &models.Class{Class: "Article", Properties: []*models.Property{
		{Name: "hasRef", DataType: []string{"Alpha", "Beta"}},
		{Name: "hasSecret", DataType: []string{"Secret"}},
	}}

	tests := []struct {
		name     string
		property string
		held     []string // collections holding id, in the order an id lookup returns them
		expected string
	}{
		{name: "held by a property target", property: "hasRef", held: []string{"Secret", "Beta"}, expected: "Beta"},
		{name: "held only outside the property targets", property: "hasRef", held: []string{"Secret"}},
		{name: "held by the other property's target", property: "hasSecret", held: []string{"Beta", "Secret"}, expected: "Secret"},
		{name: "unknown property", property: "missing", held: []string{"Beta"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := &fakeObjectFinder{}
			var results search.Results
			for _, class := range tt.held {
				results = append(results, search.Result{ClassName: class, ID: id})
			}
			repo.On("ObjectsByID", id, mock.Anything, mock.Anything, "", "").Return(results, nil).Once()

			res, err := findObjectFor(repo, source)(context.Background(), "", tt.property, id,
				search.SelectProperties{}, additional.Properties{}, "")
			require.NoError(t, err)
			if tt.expected == "" {
				require.Nil(t, res)
			} else {
				require.NotNil(t, res)
				require.Equal(t, tt.expected, res.ClassName)
			}
			repo.AssertExpectations(t)
		})
	}
}

func TestRefTargetScope(t *testing.T) {
	source := &models.Class{Class: "Source", Properties: []*models.Property{
		{Name: "hasTarget", DataType: []string{"Plain", "Tenanted"}},
	}}
	classes := map[string]*models.Class{
		"Plain":    {Class: "Plain", MultiTenancyConfig: &models.MultiTenancyConfig{}},
		"Tenanted": {Class: "Tenanted", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}},
	}
	readClass := func(name string) *models.Class { return classes[name] }

	tests := []struct {
		name        string
		targetClass string
		tenant      string
		wantClasses []string
		wantTenant  string
	}{
		{name: "single-tenant target drops the tenant", targetClass: "Plain", tenant: "t1", wantClasses: []string{"Plain"}, wantTenant: ""},
		{name: "multi-tenant target keeps the tenant", targetClass: "Tenanted", tenant: "t1", wantClasses: []string{"Tenanted"}, wantTenant: "t1"},
		{name: "unknown target keeps the tenant", targetClass: "Missing", tenant: "t1", wantClasses: []string{"Missing"}, wantTenant: "t1"},
		{name: "no tenant", targetClass: "Tenanted", wantClasses: []string{"Tenanted"}, wantTenant: ""},
		{name: "classless beacon covers every property target across tenants", tenant: "t1", wantClasses: []string{"Plain", "Tenanted"}, wantTenant: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			classes, tenant, err := refTargetScope(source, "hasTarget", tt.targetClass, tt.tenant, readClass)
			require.NoError(t, err)
			assert.Equal(t, tt.wantClasses, classes)
			assert.Equal(t, tt.wantTenant, tenant)
		})
	}
}

// A multi-tenant object may reference an object in a single-tenant collection,
// which is read, and so authorized, without the tenant.
func TestReferenceTargetAuthorizationTenantScope(t *testing.T) {
	const tenant = "t1"
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	refID := strfmt.UUID("a0b1c2d3-1e0d-42ae-bd52-ee09cb5f31cc")
	principal := &models.Principal{Username: "writer"}
	denied := errors.New("denied")
	classes := []*models.Class{
		{
			Class: "Source", VectorIndexConfig: hnsw.UserConfig{}, Vectorizer: config.VectorizerModuleNone,
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
			Properties:         []*models.Property{{Name: "hasTarget", DataType: []string{"Plain", "Tenanted", "Missing"}}},
		},
		{
			Class: "Plain", VectorIndexConfig: hnsw.UserConfig{}, Vectorizer: config.VectorizerModuleNone,
			MultiTenancyConfig: &models.MultiTenancyConfig{},
		},
		{
			Class: "Tenanted", VectorIndexConfig: hnsw.UserConfig{}, Vectorizer: config.VectorizerModuleNone,
			MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
		},
	}
	beacon := func(class string) strfmt.URI {
		return strfmt.URI("weaviate://localhost/" + class + "/" + string(refID))
	}

	ops := []struct {
		name    string
		arrange func(*fakeObjectFinder)
		call    func(m *Manager, target string) *Error
	}{
		{
			name: "add reference",
			call: func(m *Manager, target string) *Error {
				return m.AddObjectReference(context.Background(), principal, &AddReferenceInput{
					Class: "Source", ID: id, Property: "hasTarget", Ref: models.SingleRef{Beacon: beacon(target)},
				}, nil, tenant)
			},
		},
		{
			name: "replace references",
			arrange: func(repo *fakeObjectFinder) {
				repo.On("Object", "Source", id, mock.Anything, mock.Anything, tenant).
					Return(&search.Result{ID: id, ClassName: "Source", Tenant: tenant}, nil).Once()
			},
			call: func(m *Manager, target string) *Error {
				return m.UpdateObjectReferences(context.Background(), principal, &PutReferenceInput{
					Class: "Source", ID: id, Property: "hasTarget", Refs: models.MultipleRef{{Beacon: beacon(target)}},
				}, nil, tenant)
			},
		},
	}
	targets := []struct {
		name          string
		class         string
		wantResources []string
	}{
		{name: "single-tenant target", class: "Plain", wantResources: authorization.ShardsData("Plain", "")},
		{name: "multi-tenant target", class: "Tenanted", wantResources: authorization.ShardsData("Tenanted", tenant)},
		{name: "unknown target", class: "Missing", wantResources: authorization.ShardsData("Missing", tenant)},
	}
	for _, op := range ops {
		for _, target := range targets {
			t.Run(op.name+"/"+target.name, func(t *testing.T) {
				m, _, repo, _, authz := newNSManagers(t, classes, false)
				if op.arrange != nil {
					op.arrange(repo)
				}
				// the source UPDATE passes; the target READ is the check under test
				authz.SetErrAfter(1, denied)

				err := op.call(m, target.class)
				require.NotNil(t, err)
				require.ErrorIs(t, err, denied)

				calls := authz.Calls()
				require.Len(t, calls, 2)
				assert.Equal(t, authorization.UPDATE, calls[0].Verb)
				assert.Equal(t, authorization.ShardsData("Source", tenant), calls[0].Resources)
				assert.Equal(t, authorization.READ, calls[1].Verb)
				assert.Equal(t, target.wantResources, calls[1].Resources)
				repo.AssertExpectations(t)
			})
		}
	}
}

func TestFindObjectForReadsExplicitClassInSourceNamespace(t *testing.T) {
	id := strfmt.UUID("a0b1c2d3-1e0d-42ae-bd52-ee09cb5f31cc")

	tests := []struct {
		name        string
		source      string
		beaconClass string
		wantClass   string // "" means no repo call and a nil result
	}{
		{name: "short beacon class under a namespace", source: "customer1:Article", beaconClass: "Animal", wantClass: "customer1:Animal"},
		{name: "same-namespace qualified beacon class", source: "customer1:Article", beaconClass: "customer1:Animal", wantClass: "customer1:Animal"},
		{name: "other-namespace beacon class", source: "customer1:Article", beaconClass: "customer2:Animal"},
		{name: "short beacon class from a global source", source: "Article", beaconClass: "Animal", wantClass: "Animal"},
		{name: "namespaced beacon class from a global source", source: "Article", beaconClass: "customer1:Animal"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := &fakeObjectFinder{}
			want := &search.Result{ClassName: tt.wantClass, ID: id}
			if tt.wantClass != "" {
				repo.On("Object", tt.wantClass, id, mock.Anything, mock.Anything, "").Return(want, nil).Once()
			}

			res, err := findObjectFor(repo, &models.Class{Class: tt.source})(context.Background(), tt.beaconClass, "hasRef", id,
				search.SelectProperties{}, additional.Properties{}, "")
			require.NoError(t, err)
			if tt.wantClass == "" {
				require.Nil(t, res)
				repo.AssertNotCalled(t, "Object", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			} else {
				require.Same(t, want, res)
			}
			repo.AssertExpectations(t)
		})
	}
}

func TestFindObjectForLooksUpClasslessBeaconsInSourceNamespace(t *testing.T) {
	id := strfmt.UUID("a0b1c2d3-1e0d-42ae-bd52-ee09cb5f31cc")
	source := &models.Class{Class: "customer1:Article", Properties: []*models.Property{
		{Name: "hasRef", DataType: []string{"customer1:Alpha", "customer1:Beta"}},
	}}

	tests := []struct {
		name     string
		held     []string
		expected string
	}{
		{name: "held by a property target", held: []string{"customer1:Secret", "customer1:Beta"}, expected: "customer1:Beta"},
		{name: "held only outside the property targets", held: []string{"customer1:Secret"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := &fakeObjectFinder{}
			var results search.Results
			for _, class := range tt.held {
				results = append(results, search.Result{ClassName: class, ID: id})
			}
			repo.On("ObjectsByID", id, mock.Anything, mock.Anything, "", "customer1").Return(results, nil).Once()

			res, err := findObjectFor(repo, source)(context.Background(), "", "hasRef", id,
				search.SelectProperties{}, additional.Properties{}, "")
			require.NoError(t, err)
			if tt.expected == "" {
				require.Nil(t, res)
			} else {
				require.NotNil(t, res)
				require.Equal(t, tt.expected, res.ClassName)
			}
			repo.AssertExpectations(t)
		})
	}
}
