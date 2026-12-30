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

package rest

import (
	"context"
	stderrors "errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-openapi/runtime"
	"github.com/go-openapi/runtime/middleware"
	"github.com/go-openapi/strfmt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/objects"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/config"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/namespaces"
	uco "github.com/weaviate/weaviate/usecases/objects"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEnrichObjectsWithLinks(t *testing.T) {
	t.Run("add object", func(t *testing.T) {
		type test struct {
			name           string
			object         *models.Object
			expectedResult *models.Object
		}

		tests := []test{
			{
				name:           "without props - nothing changes",
				object:         &models.Object{Class: "Foo", Properties: nil},
				expectedResult: &models.Object{Class: "Foo", Properties: nil},
			},
			{
				name: "without ref props - nothing changes",
				object: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
				expectedResult: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
			},
			{
				name: "with a ref prop - no origin configured",
				object: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
				expectedResult: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
							Href:   "/v1/objects/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				fakeManager := &fakeManager{
					addObjectReturn: test.object,
				}
				h := &objectHandlers{manager: fakeManager, metricRequestsTotal: &fakeMetricRequestsTotal{}}
				res := h.addObject(objects.ObjectsCreateParams{
					HTTPRequest: httptest.NewRequest("POST", "/v1/objects", nil),
					Body:        test.object,
				}, nil)
				parsed, ok := res.(*objects.ObjectsCreateOK)
				require.True(t, ok)
				assert.Equal(t, test.expectedResult, parsed.Payload)
			})
		}
	})

	// This test "with an origin configured" is not repeated for every handler,
	// as testing this feature once was deemed sufficient
	t.Run("add object - with an origin configured", func(t *testing.T) {
		type test struct {
			name           string
			object         *models.Object
			expectedResult *models.Object
		}

		tests := []test{
			{
				name:           "without props - nothing changes",
				object:         &models.Object{Class: "Foo", Properties: nil},
				expectedResult: &models.Object{Class: "Foo", Properties: nil},
			},
			{
				name: "without ref props - nothing changes",
				object: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
				expectedResult: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
			},
			{
				name: "with a ref prop - no origin configured",
				object: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
				expectedResult: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
							Href:   "https://awesomehost.com/v1/objects/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				fakeManager := &fakeManager{
					addObjectReturn: test.object,
				}
				config := config.Config{Origin: "https://awesomehost.com"}
				h := &objectHandlers{manager: fakeManager, config: config, metricRequestsTotal: &fakeMetricRequestsTotal{}}
				res := h.addObject(objects.ObjectsCreateParams{
					HTTPRequest: httptest.NewRequest("POST", "/v1/objects", nil),
					Body:        test.object,
				}, nil)
				parsed, ok := res.(*objects.ObjectsCreateOK)
				require.True(t, ok)
				assert.Equal(t, test.expectedResult, parsed.Payload)
			})
		}
	})

	t.Run("get object deprecated", func(t *testing.T) {
		type test struct {
			name           string
			object         *models.Object
			expectedResult *models.Object
		}

		tests := []test{
			{
				name:           "without props - nothing changes",
				object:         &models.Object{Class: "Foo", Properties: nil},
				expectedResult: &models.Object{Class: "Foo", Properties: nil},
			},
			{
				name: "without ref props - nothing changes",
				object: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
				expectedResult: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
			},
			{
				name: "with a ref prop - no origin configured",
				object: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
				expectedResult: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
							Href:   "/v1/objects/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				fakeManager := &fakeManager{
					getObjectReturn: test.object,
				}
				h := &objectHandlers{manager: fakeManager, logger: &logrus.Logger{}, metricRequestsTotal: &fakeMetricRequestsTotal{}}
				res := h.getObjectDeprecated(objects.ObjectsGetParams{HTTPRequest: httptest.NewRequest("GET", "/v1/objects", nil)}, nil)
				parsed, ok := res.(*objects.ObjectsClassGetOK)
				require.True(t, ok)
				assert.Equal(t, test.expectedResult, parsed.Payload)
			})
		}
	})

	t.Run("get objects", func(t *testing.T) {
		type test struct {
			name           string
			object         []*models.Object
			expectedResult []*models.Object
		}

		tests := []test{
			{
				name:           "without props - nothing changes",
				object:         []*models.Object{{Class: "Foo", Properties: nil}},
				expectedResult: []*models.Object{{Class: "Foo", Properties: nil}},
			},
			{
				name: "without ref props - nothing changes",
				object: []*models.Object{
					{Class: "Foo", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 134,
					}},
					{Class: "Bar", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 234,
					}},
				},
				expectedResult: []*models.Object{
					{Class: "Foo", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 134,
					}},
					{Class: "Bar", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 234,
					}},
				},
			},
			{
				name: "with a ref prop - no origin configured",
				object: []*models.Object{
					{Class: "Foo", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 134,
					}},
					{Class: "Bar", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 234,
						"someRef": models.MultipleRef{
							&models.SingleRef{
								Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
							},
						},
					}},
				},
				expectedResult: []*models.Object{
					{Class: "Foo", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 134,
					}},
					{Class: "Bar", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 234,
						"someRef": models.MultipleRef{
							&models.SingleRef{
								Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
								Href:   "/v1/objects/85f78e29-5937-4390-a121-5379f262b4e5",
							},
						},
					}},
				},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				fakeManager := &fakeManager{
					queryResult: test.object,
				}
				h := &objectHandlers{manager: fakeManager, metricRequestsTotal: &fakeMetricRequestsTotal{}}
				res := h.getObjects(objects.ObjectsListParams{HTTPRequest: httptest.NewRequest("GET", "/v1/objects", nil)}, nil)
				parsed, ok := res.(*objects.ObjectsListOK)
				require.True(t, ok)
				assert.Equal(t, test.expectedResult, parsed.Payload.Objects)
			})
		}
	})

	t.Run("update object deprecated", func(t *testing.T) {
		type test struct {
			name           string
			object         *models.Object
			expectedResult *models.Object
		}

		tests := []test{
			{
				name:           "without props - nothing changes",
				object:         &models.Object{Class: "Foo", Properties: nil},
				expectedResult: &models.Object{Class: "Foo", Properties: nil},
			},
			{
				name: "without ref props - nothing changes",
				object: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
				expectedResult: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
			},
			{
				name: "with a ref prop - no origin configured",
				object: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
				expectedResult: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
							Href:   "/v1/objects/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				fakeManager := &fakeManager{
					updateObjectReturn: test.object,
				}
				h := &objectHandlers{manager: fakeManager, logger: &logrus.Logger{}, metricRequestsTotal: &fakeMetricRequestsTotal{}}
				res := h.updateObjectDeprecated(objects.ObjectsUpdateParams{
					HTTPRequest: httptest.NewRequest("POST", "/v1/objects", nil),
					Body:        test.object,
				}, nil)
				parsed, ok := res.(*objects.ObjectsClassPutOK)
				require.True(t, ok)
				assert.Equal(t, test.expectedResult, parsed.Payload)
			})
		}
	})

	t.Run("add object", func(t *testing.T) {
		type test struct {
			name           string
			object         *models.Object
			expectedResult *models.Object
		}

		tests := []test{
			{
				name:           "without props - noaction changes",
				object:         &models.Object{Class: "Foo", Properties: nil},
				expectedResult: &models.Object{Class: "Foo", Properties: nil},
			},
			{
				name: "without ref props - noaction changes",
				object: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
				expectedResult: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
			},
			{
				name: "with a ref prop - no origin configured",
				object: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
				expectedResult: &models.Object{Class: "Foo", Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
							Href:   "/v1/objects/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				fakeManager := &fakeManager{
					addObjectReturn: test.object,
				}
				h := &objectHandlers{manager: fakeManager, metricRequestsTotal: &fakeMetricRequestsTotal{}}
				res := h.addObject(objects.ObjectsCreateParams{
					HTTPRequest: httptest.NewRequest("POST", "/v1/objects", nil),
					Body:        test.object,
				}, nil)
				parsed, ok := res.(*objects.ObjectsCreateOK)
				require.True(t, ok)
				assert.Equal(t, test.expectedResult, parsed.Payload)
			})
		}
	})

	t.Run("add object with too few reachable replicas", func(t *testing.T) {
		fakeManager := &fakeManager{
			addObjectErr: fmt.Errorf("put object: %w",
				replicaerrors.NewNotEnoughReplicasError(stderrors.New("2 of 3 nodes down"))),
		}
		h := &objectHandlers{manager: fakeManager, metricRequestsTotal: &fakeMetricRequestsTotal{}}
		res := h.addObject(objects.ObjectsCreateParams{
			HTTPRequest: httptest.NewRequest("POST", "/v1/objects", nil),
			Body:        &models.Object{Class: "Foo"},
		}, nil)
		parsed, ok := res.(*objects.ObjectsCreateInternalServerError)
		require.True(t, ok, "unexpected result %T", res)
		require.Len(t, parsed.Payload.Error, 1)
		assert.Contains(t, parsed.Payload.Error[0].Message, "cannot reach enough replicas")
	})

	t.Run("get objects", func(t *testing.T) {
		type test struct {
			name           string
			object         []*models.Object
			expectedResult []*models.Object
		}

		tests := []test{
			{
				name:           "without props - noaction changes",
				object:         []*models.Object{{Class: "Foo", Properties: nil}},
				expectedResult: []*models.Object{{Class: "Foo", Properties: nil}},
			},
			{
				name: "without ref props - noaction changes",
				object: []*models.Object{
					{Class: "Foo", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 134,
					}},
					{Class: "Bar", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 234,
					}},
				},
				expectedResult: []*models.Object{
					{Class: "Foo", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 134,
					}},
					{Class: "Bar", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 234,
					}},
				},
			},
			{
				name: "with a ref prop - no origin configured",
				object: []*models.Object{
					{Class: "Foo", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 134,
					}},
					{Class: "Bar", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 234,
						"someRef": models.MultipleRef{
							&models.SingleRef{
								Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
							},
						},
					}},
				},
				expectedResult: []*models.Object{
					{Class: "Foo", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 134,
					}},
					{Class: "Bar", Properties: map[string]interface{}{
						"name":           "hello world",
						"numericalField": 234,
						"someRef": models.MultipleRef{
							&models.SingleRef{
								Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
								Href:   "/v1/objects/85f78e29-5937-4390-a121-5379f262b4e5",
							},
						},
					}},
				},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				fakeManager := &fakeManager{
					queryResult: test.object,
				}
				h := &objectHandlers{manager: fakeManager, metricRequestsTotal: &fakeMetricRequestsTotal{}}
				res := h.getObjects(objects.ObjectsListParams{HTTPRequest: httptest.NewRequest("GET", "/v1/objects", nil)}, nil)
				parsed, ok := res.(*objects.ObjectsListOK)
				require.True(t, ok)
				assert.Equal(t, test.expectedResult, parsed.Payload.Objects)
			})
		}
	})

	// New endpoints which uniquely identify objects of a class
	t.Run("UpdateObject", func(t *testing.T) {
		cls := "MyClass"
		type test struct {
			name           string
			object         *models.Object
			expectedResult *models.Object
			err            error
		}

		tests := []test{
			{
				name:           "without props - noaction changes",
				object:         &models.Object{Class: cls, Properties: nil},
				expectedResult: &models.Object{Class: cls, Properties: nil},
			},
			{
				name: "without ref props - noaction changes",
				object: &models.Object{Class: cls, Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
				expectedResult: &models.Object{Class: cls, Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
			},
			{
				name: "with a ref prop - no origin configured",
				object: &models.Object{Class: cls, Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
				expectedResult: &models.Object{Class: cls, Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
							Href:   "/v1/objects/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
			},
			{
				name: "forbidden",
				err:  errors.NewForbidden(&models.Principal{}, "get", "Myclass/123"),
			},
			{
				name: "validation",
				err:  uco.ErrInvalidUserInput{},
			},
			{
				name: "not found",
				err:  uco.ErrNotFound{},
			},
			{
				name: "unknown error",
				err:  stderrors.New("any error"),
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				fakeManager := &fakeManager{
					updateObjectReturn: test.object,
					updateObjectErr:    test.err,
				}
				h := &objectHandlers{manager: fakeManager, metricRequestsTotal: &fakeMetricRequestsTotal{}}
				res := h.updateObject(objects.ObjectsClassPutParams{
					HTTPRequest: httptest.NewRequest("POST", "/v1/objects/123", nil),
					Body:        test.object,
					ID:          "123",
					ClassName:   cls,
				}, nil)
				parsed, ok := res.(*objects.ObjectsClassPutOK)
				if test.err != nil {
					require.False(t, ok)
					return
				}
				require.True(t, ok)
				assert.Equal(t, test.expectedResult, parsed.Payload)
			})
		}
	})

	t.Run("PatchObject", func(t *testing.T) {
		var (
			fakeManager             = &fakeManager{}
			fakeMetricRequestsTotal = &fakeMetricRequestsTotal{}
			h                       = &objectHandlers{
				manager:             fakeManager,
				logger:              &logrus.Logger{},
				metricRequestsTotal: fakeMetricRequestsTotal,
			}
			req = objects.ObjectsClassPatchParams{
				HTTPRequest: httptest.NewRequest("PATCH", "/v1/objects/MyClass/123", nil),
				ClassName:   "MyClass",
				ID:          "123",
				Body:        &models.Object{Properties: map[string]interface{}{"name": "hello world"}},
			}
		)
		res := h.patchObject(req, nil)
		if _, ok := res.(*objects.ObjectsClassPatchNoContent); !ok {
			t.Errorf("unexpected result %v", res)
		}
		fakeManager.patchObjectReturn = &uco.Error{Code: uco.StatusBadRequest}
		res = h.patchObject(req, nil)
		if _, ok := res.(*objects.ObjectsClassPatchUnprocessableEntity); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassPatchUnprocessableEntity{}, res)
		}
		fakeManager.patchObjectReturn = &uco.Error{Code: uco.StatusNotFound}
		res = h.patchObject(req, nil)
		if _, ok := res.(*objects.ObjectsClassPatchNotFound); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassPatchNotFound{}, res)
		}
		fakeManager.patchObjectReturn = &uco.Error{Code: uco.StatusForbidden}
		res = h.patchObject(req, nil)
		if _, ok := res.(*objects.ObjectsClassPatchForbidden); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassPatchForbidden{}, res)
		}
		fakeManager.patchObjectReturn = &uco.Error{Code: uco.StatusInternalServerError}
		res = h.patchObject(req, nil)
		if _, ok := res.(*objects.ObjectsClassPatchInternalServerError); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassPatchInternalServerError{}, res)
		}

		// test deprecated function
		fakeManager.patchObjectReturn = nil
		res = h.patchObjectDeprecated(objects.ObjectsPatchParams{
			HTTPRequest: httptest.NewRequest("PATCH", "/v1/objects/123", nil),
			ID:          "123",
			Body: &models.Object{
				Class:      "MyClass",
				Properties: map[string]interface{}{"name": "hello world"},
			},
		}, nil)
		if _, ok := res.(*objects.ObjectsClassPatchNoContent); !ok {
			t.Errorf("unexpected result %v", res)
		}

		// test deprecated function
		fakeManager.patchObjectReturn = nil
		res = h.patchObjectDeprecated(objects.ObjectsPatchParams{
			HTTPRequest: httptest.NewRequest("PATCH", "/v1/objects/123", nil),
			ID:          "123",
			Body:        nil,
		}, nil)
		if _, ok := res.(*objects.ObjectsClassPatchBadRequest); !ok {
			t.Errorf("unexpected result %v", res)
		}
	})

	t.Run("GetObject", func(t *testing.T) {
		cls := "MyClass"
		type test struct {
			name           string
			object         *models.Object
			err            error
			expectedResult *models.Object
			// nil skips the responder type check
			expectedErrResponse any
		}

		tests := []test{
			{
				name:           "without props - noaction changes",
				object:         &models.Object{Class: cls, Properties: nil},
				expectedResult: &models.Object{Class: cls, Properties: nil},
			},
			{
				name: "without ref props - noaction changes",
				object: &models.Object{Class: cls, Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
				expectedResult: &models.Object{Class: cls, Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
				}},
			},
			{
				name: "with a ref prop - no origin configured",
				object: &models.Object{Class: cls, Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
				expectedResult: &models.Object{Class: cls, Properties: map[string]interface{}{
					"name":           "hello world",
					"numericalField": 134,
					"someRef": models.MultipleRef{
						&models.SingleRef{
							Beacon: "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
							Href:   "/v1/objects/85f78e29-5937-4390-a121-5379f262b4e5",
						},
					},
				}},
			},
			{
				name: "error forbidden",
				err:  errors.NewForbidden(&models.Principal{}, "get", "Myclass/123"),
			},
			{
				name: "use case err not found",
				err:  uco.ErrNotFound{},
			},
			{
				name:                "any other error",
				err:                 stderrors.New("unknown error"),
				expectedErrResponse: &objects.ObjectsClassGetInternalServerError{},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				fakeManager := &fakeManager{
					getObjectReturn: test.object,
					getObjectErr:    test.err,
				}
				h := &objectHandlers{manager: fakeManager, metricRequestsTotal: &fakeMetricRequestsTotal{}}
				req := objects.ObjectsClassGetParams{
					HTTPRequest: httptest.NewRequest("GET", "/v1/objects/MyClass/123", nil),
					ClassName:   cls,
					ID:          "123",
				}
				res := h.getObject(req, nil)
				parsed, ok := res.(*objects.ObjectsClassGetOK)
				if test.err != nil {
					require.False(t, ok)
					if test.expectedErrResponse != nil {
						require.IsType(t, test.expectedErrResponse, res)
					}
					return
				}
				require.True(t, ok)
				assert.Equal(t, test.expectedResult, parsed.Payload)
			})
		}
	})

	t.Run("DeleteObject", func(t *testing.T) {
		cls := "MyClass"
		type test struct {
			name string
			err  error
			want middleware.Responder
		}

		tests := []test{
			{
				name: "without props - noaction changes",
				want: objects.NewObjectsClassDeleteNoContent(),
			},
			{
				name: "error forbidden",
				err:  errors.NewForbidden(&models.Principal{}, "get", "Myclass/123"),
				want: objects.NewObjectsClassDeleteForbidden(),
			},
			{
				name: "use case err not found",
				err:  uco.ErrNotFound{},
				want: objects.NewObjectsClassDeleteNotFound(),
			},
			{
				name: "multi-tenancy error",
				err:  uco.NewErrMultiTenancy(stderrors.New("has multi-tenancy disabled")),
				want: objects.NewObjectsClassDeleteUnprocessableEntity(),
			},
			{
				name: "invalid class name",
				err:  uco.NewErrInvalidUserInput("%v", stderrors.New("'a:Foo' is not a valid class name")),
				want: objects.NewObjectsClassDeleteUnprocessableEntity(),
			},
			{
				name: "unknown error",
				err:  stderrors.New("any error"),
				want: objects.NewObjectsClassDeleteInternalServerError(),
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				fakeManager := &fakeManager{
					deleteObjectReturn: test.err,
				}
				h := &objectHandlers{manager: fakeManager, metricRequestsTotal: &fakeMetricRequestsTotal{}}
				req := objects.ObjectsClassDeleteParams{
					HTTPRequest: httptest.NewRequest("GET", "/v1/objects/MyClass/123", nil),
					ClassName:   cls,
					ID:          "123",
				}
				require.IsType(t, test.want, h.deleteObject(req, nil))
			})
		}
	})

	t.Run("HeadObject", func(t *testing.T) {
		m := &fakeManager{
			headObjectReturn: true,
		}
		h := &objectHandlers{manager: m, logger: &logrus.Logger{}, metricRequestsTotal: &fakeMetricRequestsTotal{}}
		req := objects.ObjectsClassHeadParams{
			HTTPRequest: httptest.NewRequest("HEAD", "/v1/objects/MyClass/123", nil),
			ClassName:   "MyClass",
			ID:          "123",
		}
		res := h.headObject(req, nil)
		if _, ok := res.(*objects.ObjectsClassHeadNoContent); !ok {
			t.Errorf("unexpected result %v", res)
		}

		m.headObjectErr = &uco.Error{Code: uco.StatusForbidden}
		res = h.headObject(req, nil)
		if _, ok := res.(*objects.ObjectsClassHeadForbidden); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassHeadForbidden{}, res)
		}
		m.headObjectErr = &uco.Error{Code: uco.StatusInternalServerError}
		res = h.headObject(req, nil)
		if _, ok := res.(*objects.ObjectsClassHeadInternalServerError); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassHeadInternalServerError{}, res)
		}
		m.headObjectErr = nil
		m.headObjectReturn = false
		res = h.headObject(req, nil)
		if _, ok := res.(*objects.ObjectsClassHeadNotFound); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassHeadNotFound{}, res)
		}
		// same test as before but using old request
		oldRequest := objects.ObjectsHeadParams{HTTPRequest: req.HTTPRequest}
		res = h.headObjectDeprecated(oldRequest, nil)
		if _, ok := res.(*objects.ObjectsClassHeadNotFound); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassHeadNotFound{}, res)
		}
	})

	t.Run("PostReference", func(t *testing.T) {
		m := &fakeManager{}
		h := &objectHandlers{manager: m, logger: &logrus.Logger{}, metricRequestsTotal: &fakeMetricRequestsTotal{}}
		req := objects.ObjectsClassReferencesCreateParams{
			HTTPRequest:  httptest.NewRequest("HEAD", "/v1/objects/MyClass/123/references/prop", nil),
			ClassName:    "MyClass",
			ID:           "123",
			Body:         new(models.SingleRef),
			PropertyName: "prop",
		}
		res := h.addObjectReference(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesCreateOK); !ok {
			t.Errorf("unexpected result %v", res)
		}

		m.addRefErr = &uco.Error{Code: uco.StatusForbidden}
		res = h.addObjectReference(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesCreateForbidden); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesCreateForbidden{}, res)
		}
		// source object not found
		m.addRefErr = &uco.Error{Code: uco.StatusNotFound}
		res = h.addObjectReference(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesCreateNotFound); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesCreateNotFound{}, res)
		}

		m.addRefErr = &uco.Error{Code: uco.StatusInternalServerError}
		res = h.addObjectReference(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesCreateInternalServerError); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesCreateInternalServerError{}, res)
		}
		m.addRefErr = &uco.Error{Code: uco.StatusBadRequest}
		res = h.addObjectReference(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesCreateUnprocessableEntity); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesCreateUnprocessableEntity{}, res)
		}
		// same test as before but using old request
		oldRequest := objects.ObjectsReferencesCreateParams{
			HTTPRequest:  req.HTTPRequest,
			Body:         req.Body,
			ID:           req.ID,
			PropertyName: req.ClassName,
		}
		res = h.addObjectReferenceDeprecated(oldRequest, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesCreateUnprocessableEntity); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesCreateUnprocessableEntity{}, res)
		}
	})

	t.Run("PutReferences", func(t *testing.T) {
		m := &fakeManager{}
		h := &objectHandlers{manager: m, logger: &logrus.Logger{}, metricRequestsTotal: &fakeMetricRequestsTotal{}}
		req := objects.ObjectsClassReferencesPutParams{
			HTTPRequest:  httptest.NewRequest("HEAD", "/v1/objects/MyClass/123/references/prop", nil),
			ClassName:    "MyClass",
			ID:           "123",
			Body:         models.MultipleRef{},
			PropertyName: "prop",
		}
		res := h.putObjectReferences(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesPutOK); !ok {
			t.Errorf("unexpected result %v", res)
		}

		m.putRefErr = &uco.Error{Code: uco.StatusForbidden}
		res = h.putObjectReferences(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesPutForbidden); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesPutForbidden{}, res)
		}
		m.putRefErr = &uco.Error{Code: uco.StatusInternalServerError}
		res = h.putObjectReferences(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesPutInternalServerError); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesPutInternalServerError{}, res)
		}
		m.putRefErr = &uco.Error{Code: uco.StatusBadRequest}
		res = h.putObjectReferences(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesPutUnprocessableEntity); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesPutUnprocessableEntity{}, res)
		}
		// same test as before but using old request
		oldRequest := objects.ObjectsReferencesUpdateParams{
			HTTPRequest:  req.HTTPRequest,
			Body:         req.Body,
			ID:           req.ID,
			PropertyName: req.ClassName,
		}
		res = h.updateObjectReferencesDeprecated(oldRequest, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesPutUnprocessableEntity); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesPutUnprocessableEntity{}, res)
		}
	})

	t.Run("DeleteReference", func(t *testing.T) {
		m := &fakeManager{}
		h := &objectHandlers{manager: m, logger: &logrus.Logger{}, metricRequestsTotal: &fakeMetricRequestsTotal{}}
		req := objects.ObjectsClassReferencesDeleteParams{
			HTTPRequest:  httptest.NewRequest("HEAD", "/v1/objects/MyClass/123/references/prop", nil),
			ClassName:    "MyClass",
			ID:           "123",
			Body:         new(models.SingleRef),
			PropertyName: "prop",
		}
		res := h.deleteObjectReference(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesDeleteNoContent); !ok {
			t.Errorf("unexpected result %v", res)
		}

		m.deleteRefErr = &uco.Error{Code: uco.StatusForbidden}
		res = h.deleteObjectReference(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesDeleteForbidden); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesDeleteForbidden{}, res)
		}
		// source object not found
		m.deleteRefErr = &uco.Error{Code: uco.StatusNotFound}
		res = h.deleteObjectReference(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesDeleteNotFound); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesDeleteNotFound{}, res)
		}

		m.deleteRefErr = &uco.Error{Code: uco.StatusInternalServerError}
		res = h.deleteObjectReference(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesDeleteInternalServerError); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesDeleteInternalServerError{}, res)
		}
		m.deleteRefErr = &uco.Error{Code: uco.StatusBadRequest}
		res = h.deleteObjectReference(req, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesDeleteUnprocessableEntity); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesDeleteUnprocessableEntity{}, res)
		}
		// same test as before but using old request
		oldRequest := objects.ObjectsReferencesDeleteParams{
			HTTPRequest:  req.HTTPRequest,
			Body:         req.Body,
			ID:           req.ID,
			PropertyName: req.ClassName,
		}
		res = h.deleteObjectReferenceDeprecated(oldRequest, nil)
		if _, ok := res.(*objects.ObjectsClassReferencesDeleteUnprocessableEntity); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsClassReferencesDeleteUnprocessableEntity{}, res)
		}
	})

	t.Run("Query", func(t *testing.T) {
		var (
			cls = "MyClass"
			m   = &fakeManager{
				queryErr: nil,
				queryResult: []*models.Object{{
					Properties: map[string]interface{}{"name": "John"},
				}},
			}
			fakeMetricRequestsTotal = &fakeMetricRequestsTotal{}
			h                       = &objectHandlers{
				manager:             m,
				logger:              &logrus.Logger{},
				metricRequestsTotal: fakeMetricRequestsTotal,
			}
			req = objects.ObjectsListParams{
				HTTPRequest: httptest.NewRequest("HEAD", "/v1/objects/", nil),
				Class:       &cls,
			}
		)

		res := h.query(req, nil)
		if _, ok := res.(*objects.ObjectsListOK); !ok {
			t.Errorf("unexpected result %v", res)
		}

		m.queryErr = &uco.Error{Code: uco.StatusForbidden}
		res = h.query(req, nil)
		if _, ok := res.(*objects.ObjectsListForbidden); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsListForbidden{}, res)
		}
		m.queryErr = &uco.Error{Code: uco.StatusNotFound}
		res = h.query(req, nil)
		if _, ok := res.(*objects.ObjectsListNotFound); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsListNotFound{}, res)
		}
		m.queryErr = &uco.Error{Code: uco.StatusBadRequest}
		res = h.query(req, nil)
		if _, ok := res.(*objects.ObjectsListUnprocessableEntity); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsListUnprocessableEntity{}, res)
		}
		m.queryErr = &uco.Error{Code: uco.StatusInternalServerError}
		res = h.query(req, nil)
		if _, ok := res.(*objects.ObjectsListInternalServerError); !ok {
			t.Errorf("expected: %T got: %T", objects.ObjectsListInternalServerError{}, res)
		}
	})
}

// A namespace refusal answers 422 and the metric counts it as a user error, so
// it logs nothing. POST /v1/objects is covered end to end by
// TestNamespaces_SuspendedNamespaceLoadsNoShardsAfterRestart.
func TestObjectHandlers_NamespaceRefusal(t *testing.T) {
	err := fmt.Errorf("repo: object by id: %w", namespaces.ErrNamespaceSuspended)
	// The use cases code a refusal that lands after their own check as a 500.
	repoErr := &uco.Error{Msg: "repo", Code: uco.StatusInternalServerError, Err: err}
	logger, hook := logrustest.NewNullLogger()
	h := &objectHandlers{
		manager: &fakeManager{
			getObjectErr: err, updateObjectErr: err, deleteObjectReturn: err,
			queryErr: repoErr, headObjectErr: repoErr, patchObjectReturn: repoErr,
			addRefErr: repoErr, putRefErr: repoErr, deleteRefErr: repoErr,
		},
		metricRequestsTotal: newObjectsRequestsTotal(nil, logger),
	}
	r := httptest.NewRequest(http.MethodGet, "/v1/objects/alpha:Movies/123", nil)

	assert.IsType(t, &objects.ObjectsClassGetUnprocessableEntity{},
		h.getObject(objects.ObjectsClassGetParams{HTTPRequest: r, ClassName: "alpha:Movies", ID: "123"}, nil))
	assert.IsType(t, &objects.ObjectsClassPutUnprocessableEntity{},
		h.updateObject(objects.ObjectsClassPutParams{
			HTTPRequest: r, ClassName: "alpha:Movies", ID: "123", Body: &models.Object{Class: "alpha:Movies"},
		}, nil))
	assert.IsType(t, &objects.ObjectsClassDeleteUnprocessableEntity{},
		h.deleteObject(objects.ObjectsClassDeleteParams{HTTPRequest: r, ClassName: "alpha:Movies", ID: "123"}, nil))
	class := "alpha:Movies"
	assert.IsType(t, &objects.ObjectsListUnprocessableEntity{},
		h.getObjects(objects.ObjectsListParams{HTTPRequest: r, Class: &class}, nil))
	assert.IsType(t, &objects.ObjectsClassHeadUnprocessableEntity{},
		h.headObject(objects.ObjectsClassHeadParams{HTTPRequest: r, ClassName: class, ID: "123"}, nil))
	assert.IsType(t, &objects.ObjectsClassPatchUnprocessableEntity{},
		h.patchObject(objects.ObjectsClassPatchParams{HTTPRequest: r, ClassName: class, ID: "123", Body: &models.Object{}}, nil))
	assert.IsType(t, &objects.ObjectsClassReferencesCreateUnprocessableEntity{},
		h.addObjectReference(objects.ObjectsClassReferencesCreateParams{HTTPRequest: r, ClassName: class, ID: "123", Body: &models.SingleRef{}}, nil))
	assert.IsType(t, &objects.ObjectsClassReferencesPutUnprocessableEntity{},
		h.putObjectReferences(objects.ObjectsClassReferencesPutParams{HTTPRequest: r, ClassName: class, ID: "123"}, nil))
	assert.IsType(t, &objects.ObjectsClassReferencesDeleteUnprocessableEntity{},
		h.deleteObjectReference(objects.ObjectsClassReferencesDeleteParams{HTTPRequest: r, ClassName: class, ID: "123", Body: &models.SingleRef{}}, nil))
	assert.Empty(t, hook.AllEntries())
}

// The deprecated handlers read the flag on every request, so a runtime override
// takes effect without a restart. With namespaces enabled they answer 410
// whatever the flag says.
func TestObjectIDEndpointsWithoutClassGone(t *testing.T) {
	id := strfmt.UUID("85f78e29-5937-4390-a121-5379f262b4e5")
	body := &models.Object{Class: "Foo"}
	endpoints := []struct {
		name string
		call func(h *objectHandlers, r *http.Request) middleware.Responder
	}{
		{"GET", func(h *objectHandlers, r *http.Request) middleware.Responder {
			return h.getObjectDeprecated(objects.ObjectsGetParams{HTTPRequest: r, ID: id}, nil)
		}},
		{"HEAD", func(h *objectHandlers, r *http.Request) middleware.Responder {
			return h.headObjectDeprecated(objects.ObjectsHeadParams{HTTPRequest: r, ID: id}, nil)
		}},
		{"PUT", func(h *objectHandlers, r *http.Request) middleware.Responder {
			return h.updateObjectDeprecated(objects.ObjectsUpdateParams{HTTPRequest: r, ID: id, Body: body}, nil)
		}},
		{"PATCH", func(h *objectHandlers, r *http.Request) middleware.Responder {
			return h.patchObjectDeprecated(objects.ObjectsPatchParams{HTTPRequest: r, ID: id, Body: body}, nil)
		}},
		{"DELETE", func(h *objectHandlers, r *http.Request) middleware.Responder {
			return h.deleteObjectDeprecated(objects.ObjectsDeleteParams{HTTPRequest: r, ID: id}, nil)
		}},
		{"POST reference", func(h *objectHandlers, r *http.Request) middleware.Responder {
			return h.addObjectReferenceDeprecated(objects.ObjectsReferencesCreateParams{
				HTTPRequest: r, ID: id, PropertyName: "ref", Body: new(models.SingleRef),
			}, nil)
		}},
		{"PUT references", func(h *objectHandlers, r *http.Request) middleware.Responder {
			return h.updateObjectReferencesDeprecated(objects.ObjectsReferencesUpdateParams{
				HTTPRequest: r, ID: id, PropertyName: "ref", Body: models.MultipleRef{},
			}, nil)
		}},
		{"DELETE reference", func(h *objectHandlers, r *http.Request) middleware.Responder {
			return h.deleteObjectReferenceDeprecated(objects.ObjectsReferencesDeleteParams{
				HTTPRequest: r, ID: id, PropertyName: "ref", Body: new(models.SingleRef),
			}, nil)
		}},
	}
	status := func(res middleware.Responder) int {
		rec := httptest.NewRecorder()
		res.WriteResponse(rec, runtime.JSONProducer())
		return rec.Code
	}
	newHandler := func(cfg config.Config) *objectHandlers {
		return &objectHandlers{
			manager:             &fakeManager{getObjectReturn: &models.Object{Class: "Foo"}},
			logger:              &logrus.Logger{},
			config:              cfg,
			metricRequestsTotal: &fakeMetricRequestsTotal{},
		}
	}

	for _, e := range endpoints {
		t.Run(e.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/objects/"+id.String(), nil)

			disabled := configRuntime.NewDynamicValue(false)
			h := newHandler(config.Config{DisableObjectIDEndpointsWithoutClass: disabled})
			assert.NotEqual(t, http.StatusGone, status(e.call(h, req)))

			require.NoError(t, disabled.SetValue(true))
			assert.Equal(t, http.StatusGone, status(e.call(h, req)))

			h = newHandler(config.Config{Namespaces: config.Namespaces{Enabled: true}})
			assert.Equal(t, http.StatusGone, status(e.call(h, req)))
		})
	}
}

func TestObjectsListWithoutClassCounter(t *testing.T) {
	empty, set, badInclude := "", "MyClass", "unknown"
	tests := []struct {
		name      string
		class     *string
		include   *string
		listErr   error
		wantResp  middleware.Responder
		wantCount float64
	}{
		{name: "class omitted", wantResp: &objects.ObjectsListOK{}, wantCount: 1},
		{name: "class empty", class: &empty, wantResp: &objects.ObjectsListOK{}, wantCount: 1},
		{name: "class set", class: &set, wantResp: &objects.ObjectsListOK{}, wantCount: 0},
		{
			name: "rejected for a bad include", include: &badInclude,
			wantResp: &objects.ObjectsListBadRequest{}, wantCount: 1,
		},
		{
			name: "rejected while namespaces are enabled", listErr: uco.NewErrEndpointGone("gone"),
			wantResp: &objects.ObjectsListGone{}, wantCount: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			counter, err := newObjectsListWithoutClassCounter(
				&monitoring.PrometheusMetrics{Registerer: prometheus.NewPedanticRegistry()})
			require.NoError(t, err)
			h := &objectHandlers{
				manager:                &fakeManager{getObjectsErr: tt.listErr},
				logger:                 &logrus.Logger{},
				metricRequestsTotal:    &fakeMetricRequestsTotal{},
				metricListWithoutClass: counter,
			}

			res := h.getObjects(objects.ObjectsListParams{
				HTTPRequest: httptest.NewRequest("GET", "/v1/objects", nil),
				Class:       tt.class,
				Include:     tt.include,
			}, nil)

			require.IsType(t, tt.wantResp, res)
			require.Equal(t, tt.wantCount, testutil.ToFloat64(counter))
		})
	}

	t.Run("monitoring disabled", func(t *testing.T) {
		counter, err := newObjectsListWithoutClassCounter(nil)
		require.NoError(t, err)
		require.Nil(t, counter)
		h := &objectHandlers{manager: &fakeManager{}, metricRequestsTotal: &fakeMetricRequestsTotal{}}
		res := h.getObjects(objects.ObjectsListParams{HTTPRequest: httptest.NewRequest("GET", "/v1/objects", nil)}, nil)
		require.IsType(t, &objects.ObjectsListOK{}, res)
	})
}

// A stray qualified class on a beacon never leaks into the Href URL.
func TestExtendReferenceWithAPILink_StripsQualifiedClass(t *testing.T) {
	cases := []struct {
		name     string
		beacon   string
		wantHref string
	}{
		{
			name:     "short class passes through",
			beacon:   "weaviate://localhost/Movies/85f78e29-5937-4390-a121-5379f262b4e5",
			wantHref: "https://awesomehost.com/v1/objects/Movies/85f78e29-5937-4390-a121-5379f262b4e5",
		},
		{
			name:     "qualified class is stripped to short",
			beacon:   "weaviate://localhost/customer1:Movies/85f78e29-5937-4390-a121-5379f262b4e5",
			wantHref: "https://awesomehost.com/v1/objects/Movies/85f78e29-5937-4390-a121-5379f262b4e5",
		},
		{
			name:     "beacon without class stays classless",
			beacon:   "weaviate://localhost/85f78e29-5937-4390-a121-5379f262b4e5",
			wantHref: "https://awesomehost.com/v1/objects/85f78e29-5937-4390-a121-5379f262b4e5",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := &objectHandlers{config: config.Config{Origin: "https://awesomehost.com"}}
			ref := &models.SingleRef{Beacon: strfmt.URI(tc.beacon)}
			got := h.extendReferenceWithAPILink(ref)
			assert.Equal(t, strfmt.URI(tc.wantHref), got.Href)
		})
	}
}

// TestParseIncludeParam_VectorIncludesTargetVectors pins that ?include=vector
// requests named (target) vectors too: without IncludeAllTargetVectors the
// remote-shard result marshaling strips them, so a cluster LIST silently
// returns nil Vectors for remote objects while single-node returns them.
func TestParseIncludeParam_VectorIncludesTargetVectors(t *testing.T) {
	include := "vector"
	out, err := parseIncludeParam(&include, nil, false, nil)
	require.NoError(t, err)
	require.True(t, out.Vector)
	require.True(t, out.IncludeAllTargetVectors)

	out, err = parseIncludeParam(nil, nil, false, nil)
	require.NoError(t, err)
	require.False(t, out.IncludeAllTargetVectors)
}

func TestExtendProperties(t *testing.T) {
	t.Run("API links don't mutate input", func(t *testing.T) {
		h := &objectHandlers{config: config.Config{Origin: "http://host"}}

		origRef := &models.SingleRef{
			Beacon: strfmt.URI("weaviate://localhost/SomeClass/85f78e29-5937-4390-a121-5379f262b4e5"),
		}
		origRefs := models.MultipleRef{origRef}

		input := map[string]interface{}{
			"ref":  origRefs,
			"name": "x",
		}

		out := h.extendPropertiesWithAPILinks(input)

		assert.Empty(t, origRef.Href, "input SingleRef.Href must not be mutated")

		inputRefs, ok := input["ref"].(models.MultipleRef)
		require.True(t, ok)
		assert.Len(t, inputRefs, 1)
		assert.Same(t, origRef, inputRefs[0], "input slice element must point to original SingleRef")

		outRefs, ok := out["ref"].(models.MultipleRef)
		require.True(t, ok)
		require.Len(t, outRefs, 1)
		assert.NotEmpty(t, outRefs[0].Href, "output SingleRef.Href must be set")
		assert.Contains(t, string(outRefs[0].Href), "85f78e29-5937-4390-a121-5379f262b4e5")
	})
}

type fakeManager struct {
	getObjectReturn           *models.Object
	getObjectErr              error
	getObjectClassFromNameErr error
	getObjectsClassErr        error

	addObjectReturn    *models.Object
	addObjectErr       error
	queryResult        []*models.Object
	getObjectsErr      error
	queryErr           *uco.Error
	updateObjectReturn *models.Object
	updateObjectErr    error
	deleteObjectReturn error
	patchObjectReturn  *uco.Error
	headObjectReturn   bool
	headObjectErr      *uco.Error
	addRefErr          *uco.Error
	putRefErr          *uco.Error
	deleteRefErr       *uco.Error
}

func (f *fakeManager) HeadObject(context.Context, *models.Principal,
	string, strfmt.UUID, *additional.ReplicationProperties, string,
) (bool, *uco.Error) {
	return f.headObjectReturn, f.headObjectErr
}

func (f *fakeManager) AddObject(_ context.Context, _ *models.Principal,
	object *models.Object, _ *additional.ReplicationProperties,
) (*models.Object, error) {
	if f.addObjectErr != nil {
		return nil, f.addObjectErr
	}
	return object, nil
}

func (f *fakeManager) ValidateObject(_ context.Context, _ *models.Principal,
	_ *models.Object, _ *additional.ReplicationProperties,
) error {
	panic("not implemented") // TODO: Implement
}

func (f *fakeManager) GetObject(_ context.Context, _ *models.Principal, class string,
	_ strfmt.UUID, _ additional.Properties, _ *additional.ReplicationProperties, _ string,
) (*models.Object, error) {
	return f.getObjectReturn, f.getObjectErr
}

func (f *fakeManager) GetObjectsClass(ctx context.Context,
	principal *models.Principal, id strfmt.UUID,
) (*models.Class, error) {
	if f.getObjectsClassErr != nil {
		return nil, f.getObjectsClassErr
	}
	class := &models.Class{
		Class:      f.getObjectReturn.Class,
		Vectorizer: "text2vec-contextionary",
	}
	return class, nil
}

func (f *fakeManager) GetObjectClassFromName(ctx context.Context, principal *models.Principal,
	className string,
) (*models.Class, error) {
	if f.getObjectClassFromNameErr != nil {
		return nil, f.getObjectClassFromNameErr
	}
	class := &models.Class{
		Class:      f.getObjectReturn.Class,
		Vectorizer: "text2vec-contextionary",
	}
	return class, nil
}

func (f *fakeManager) GetObjects(ctx context.Context, principal *models.Principal, offset *int64, limit *int64, sort *string, order *string, after *string, addl additional.Properties, tenant string) ([]*models.Object, error) {
	return f.queryResult, f.getObjectsErr
}

func (f *fakeManager) Query(_ context.Context,
	_ *models.Principal, _ *uco.QueryParams,
) ([]*models.Object, *uco.Error) {
	return f.queryResult, f.queryErr
}

func (f *fakeManager) UpdateObject(_ context.Context, _ *models.Principal, _ string,
	_ strfmt.UUID, updates *models.Object, _ *additional.ReplicationProperties,
) (*models.Object, error) {
	return updates, f.updateObjectErr
}

func (f *fakeManager) MergeObject(_ context.Context, _ *models.Principal,
	_ *models.Object, _ *additional.ReplicationProperties,
) *uco.Error {
	return f.patchObjectReturn
}

func (f *fakeManager) DeleteObject(_ context.Context, _ *models.Principal,
	class string, _ strfmt.UUID, _ *additional.ReplicationProperties, _ string,
) error {
	return f.deleteObjectReturn
}

func (f *fakeManager) AddObjectReference(context.Context, *models.Principal,
	*uco.AddReferenceInput, *additional.ReplicationProperties, string,
) *uco.Error {
	return f.addRefErr
}

func (f *fakeManager) UpdateObjectReferences(context.Context, *models.Principal,
	*uco.PutReferenceInput, *additional.ReplicationProperties, string,
) *uco.Error {
	return f.putRefErr
}

func (f *fakeManager) DeleteObjectReference(context.Context, *models.Principal,
	*uco.DeleteReferenceInput, *additional.ReplicationProperties, string,
) *uco.Error {
	return f.deleteRefErr
}

type fakeMetricRequestsTotal struct{}

func (f *fakeMetricRequestsTotal) logError(className string, err error)       {}
func (f *fakeMetricRequestsTotal) logOk(className string)                     {}
func (f *fakeMetricRequestsTotal) logUserError(className string)              {}
func (f *fakeMetricRequestsTotal) logServerError(className string, err error) {}

func TestObjectHandlers_ReadOnlyStoreAnswersUnprocessable(t *testing.T) {
	fakeManager := &fakeManager{
		addObjectErr: &uco.Error{
			Msg:  "put object",
			Code: uco.StatusUnprocessableEntity,
			Err:  stderrors.New("store is read-only"),
		},
	}
	h := &objectHandlers{manager: fakeManager, metricRequestsTotal: &fakeMetricRequestsTotal{}}
	res := h.addObject(objects.ObjectsCreateParams{
		HTTPRequest: httptest.NewRequest("POST", "/v1/objects", nil),
		Body:        &models.Object{Class: "Foo"},
	}, nil)
	_, ok := res.(*objects.ObjectsCreateUnprocessableEntity)
	require.True(t, ok, "expected 422 for a coded unprocessable error, got %T", res)
}

// The coded-422 branch sits after the sentinel branches on purpose. A coded
// unprocessable error that wraps a denial or a missing object keeps that status,
// so the mapping cannot turn a 403 or a 404 into a 422.
func TestObjectHandlers_CodedUnprocessableKeepsSentinelPrecedence(t *testing.T) {
	t.Run("add keeps forbidden", func(t *testing.T) {
		fakeManager := &fakeManager{
			addObjectErr: &uco.Error{
				Msg:  "put object",
				Code: uco.StatusUnprocessableEntity,
				Err:  errors.NewForbidden(nil, "read", "collections/Foo"),
			},
		}
		h := &objectHandlers{manager: fakeManager, metricRequestsTotal: &fakeMetricRequestsTotal{}}
		res := h.addObject(objects.ObjectsCreateParams{
			HTTPRequest: httptest.NewRequest("POST", "/v1/objects", nil),
			Body:        &models.Object{Class: "Foo"},
		}, nil)
		_, ok := res.(*objects.ObjectsCreateForbidden)
		require.True(t, ok, "expected 403 to win over the coded 422, got %T", res)
	})

	t.Run("update keeps not found", func(t *testing.T) {
		fakeManager := &fakeManager{
			updateObjectErr: &uco.Error{
				Msg:  "put object",
				Code: uco.StatusUnprocessableEntity,
				Err:  uco.ErrNotFound{},
			},
		}
		h := &objectHandlers{manager: fakeManager, metricRequestsTotal: &fakeMetricRequestsTotal{}}
		res := h.updateObject(objects.ObjectsClassPutParams{
			HTTPRequest: httptest.NewRequest("PUT", "/v1/objects/Foo/123", nil),
			ClassName:   "Foo",
			ID:          "123",
			Body:        &models.Object{Class: "Foo"},
		}, nil)
		_, ok := res.(*objects.ObjectsClassPutNotFound)
		require.True(t, ok, "expected 404 to win over the coded 422, got %T", res)
	})
}
