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

package auto_schema_case_variants

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/batch"
	clschema "github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	graphqlhelper "github.com/weaviate/weaviate/test/helper/graphql"
)

// TestAutoSchemaCaseVariants pins that auto-schema and the schema API refuse property and tenant names that collide
// only by letter case, and property names that collide by reserved suffix.
func TestAutoSchemaCaseVariants(t *testing.T) {
	ctx := context.Background()

	compose, err := docker.New().WithWeaviate().Start(ctx)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, compose.Terminate(ctx))
	}()

	helper.SetupClient(compose.GetWeaviate().URI())

	t.Run("a class property ending in a reserved suffix is refused case-insensitively", func(t *testing.T) {
		resp, err := helper.Client(t).Schema.SchemaObjectsCreate(
			clschema.NewSchemaObjectsCreateParams().WithObjectClass(&models.Class{
				Class:      "CaseSuffix",
				Vectorizer: "none",
				Properties: []*models.Property{
					{Name: "foo_Searchable", DataType: schema.DataTypeInt.PropString()},
				},
			}), nil)
		require.Error(t, err)
		require.Nil(t, resp)
		requireClientError(t, err)
	})

	t.Run("a text value for a case variant of an int property is refused on single create", func(t *testing.T) {
		className := "CaseVariantSingle"
		createIntClass(t, className)
		defer helper.DeleteClass(t, className)
		before := helper.GetClass(t, className)

		_, err := helper.CreateObjectWithResponse(t, &models.Object{
			Class:      className,
			ID:         strfmt.UUID("00000000-0000-0000-0000-000000000101"),
			Properties: map[string]any{"foobar": "hello world"},
		})
		require.Error(t, err)
		requireClientError(t, err)

		requireSchemaUnchanged(t, before, helper.GetClass(t, className))
	})

	t.Run("a text value for a case variant of an int property is refused in a batch", func(t *testing.T) {
		className := "CaseVariantBatch"
		createIntClass(t, className)
		defer helper.DeleteClass(t, className)
		before := helper.GetClass(t, className)

		params := batchParams([]*models.Object{{
			Class:      className,
			ID:         strfmt.UUID("00000000-0000-0000-0000-000000000201"),
			Properties: map[string]any{"foobar": "hello world"},
		}})
		resp, err := helper.Client(t).Batch.BatchObjectsCreate(params, nil)
		require.NoError(t, err)
		require.Len(t, resp.Payload, 1)
		require.NotNil(t, resp.Payload[0].Result.Errors)
		require.NotEmpty(t, resp.Payload[0].Result.Errors.Error)

		requireSchemaUnchanged(t, before, helper.GetClass(t, className))
	})

	t.Run("two new keys differing only in case are refused and neither is added", func(t *testing.T) {
		className := "CaseVariantPair"
		createIntClass(t, className)
		defer helper.DeleteClass(t, className)
		before := helper.GetClass(t, className)

		_, err := helper.CreateObjectWithResponse(t, &models.Object{
			Class: className,
			ID:    strfmt.UUID("00000000-0000-0000-0000-000000000301"),
			Properties: map[string]any{
				"bazQux": "one",
				"bazqux": "two",
			},
		})
		require.Error(t, err)
		requireClientError(t, err)

		after := helper.GetClass(t, className)
		requireSchemaUnchanged(t, before, after)
		assert.Nil(t, findProp(after, "bazQux"))
		assert.Nil(t, findProp(after, "bazqux"))
	})

	t.Run("a key differing from an existing property only in the first letter's case is the same property", func(t *testing.T) {
		className := "CaseVariantFirstLetter"
		createIntClass(t, className)
		defer helper.DeleteClass(t, className)
		before := helper.GetClass(t, className)
		id := strfmt.UUID("00000000-0000-0000-0000-000000000401")

		_, err := helper.CreateObjectWithResponse(t, &models.Object{
			Class:      className,
			ID:         id,
			Properties: map[string]any{"FooBar": 7},
		})
		require.NoError(t, err)

		obj, err := helper.GetObject(t, className, id)
		require.NoError(t, err)
		props := obj.Properties.(map[string]any)
		assert.Equal(t, json.Number("7"), props["fooBar"])
		requireSchemaUnchanged(t, before, helper.GetClass(t, className))
	})

	t.Run("adding a property that ends in a reserved suffix is refused", func(t *testing.T) {
		className := "CaseReservedSuffix"
		createIntClass(t, className)
		defer helper.DeleteClass(t, className)
		before := helper.GetClass(t, className)

		_, err := helper.Client(t).Schema.SchemaObjectsPropertiesAdd(
			clschema.NewSchemaObjectsPropertiesAddParams().
				WithClassName(className).
				WithBody(&models.Property{Name: "foo_NullState", DataType: schema.DataTypeInt.PropString()}),
			nil)
		require.Error(t, err)
		requireClientError(t, err)

		requireSchemaUnchanged(t, before, helper.GetClass(t, className))
	})

	t.Run("BM25 on a later property works after a refused case variant", func(t *testing.T) {
		className := "Journey"
		createIntClass(t, className)
		defer helper.DeleteClass(t, className)

		_, err := helper.CreateObjectWithResponse(t, &models.Object{
			Class:      className,
			ID:         strfmt.UUID("00000000-0000-0000-0000-000000000501"),
			Properties: map[string]any{"foobar": "hello world"},
		})
		require.Error(t, err)
		requireClientError(t, err)

		_, err = helper.Client(t).Schema.SchemaObjectsPropertiesAdd(
			clschema.NewSchemaObjectsPropertiesAddParams().
				WithClassName(className).
				WithBody(&models.Property{
					Name:     "foo",
					DataType: schema.DataTypeText.PropString(),
				}),
			nil)
		require.NoError(t, err)

		for i := 0; i < 3; i++ {
			require.NoError(t, helper.CreateObject(t, &models.Object{
				Class:      className,
				ID:         strfmt.UUID(fmt.Sprintf("00000000-0000-0000-0000-0000000005a%d", i)),
				Properties: map[string]any{"foo": "hello world"},
			}))
		}
		batch := make([]*models.Object, 3)
		for i := range batch {
			batch[i] = &models.Object{
				Class:      className,
				ID:         strfmt.UUID(fmt.Sprintf("00000000-0000-0000-0000-0000000005b%d", i)),
				Properties: map[string]any{"foo": "hello world"},
			}
		}
		helper.CreateObjectsBatch(t, batch)

		query := fmt.Sprintf(`{
			Get {
				%s(bm25: {query: "hello", properties: ["foo"]}, limit: 100) {
					foo
				}
			}
		}`, className)
		res := graphqlhelper.AssertGraphQL(t, helper.RootAuth, query)
		assert.Len(t, res.Get("Get", className).AsSlice(), 6)
	})

	t.Run("a tenant differing from an existing one only in case is refused", func(t *testing.T) {
		className := "CaseVariantTenant"
		createAutoTenantClass(t, className)
		defer helper.DeleteClass(t, className)
		helper.CreateTenants(t, className, []*models.Tenant{{Name: "Alice"}})

		err := helper.CreateTenantsReturnError(t, className, []*models.Tenant{{Name: "alice"}})
		require.Error(t, err)
		requireClientError(t, err)
	})

	t.Run("a batch fails only the objects naming a case-variant tenant", func(t *testing.T) {
		className := "CaseVariantTenantBatch"
		createAutoTenantClass(t, className)
		defer helper.DeleteClass(t, className)
		helper.CreateTenants(t, className, []*models.Tenant{{Name: "Alice"}})

		resp, err := helper.Client(t).Batch.BatchObjectsCreate(batchParams([]*models.Object{
			{Class: className, Tenant: "alice", ID: strfmt.UUID("00000000-0000-0000-0000-000000000601")},
			{Class: className, Tenant: "Bob", ID: strfmt.UUID("00000000-0000-0000-0000-000000000602")},
		}), nil)
		require.NoError(t, err)
		require.Len(t, resp.Payload, 2)
		require.NotNil(t, resp.Payload[0].Result.Errors, "the case-variant tenant's object was written")
		require.Nil(t, resp.Payload[1].Result.Errors, "an object of another tenant failed")

		_, err = helper.TenantObject(t, className, "00000000-0000-0000-0000-000000000602", "Bob")
		require.NoError(t, err)
	})
}

func createAutoTenantClass(t *testing.T, className string) {
	t.Helper()
	helper.CreateClass(t, &models.Class{
		Class:              className,
		Vectorizer:         "none",
		MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true, AutoTenantCreation: true},
	})
}

func createIntClass(t *testing.T, className string) {
	t.Helper()
	filterable := true
	helper.CreateClass(t, &models.Class{
		Class:      className,
		Vectorizer: "none",
		Properties: []*models.Property{
			{
				Name:            "fooBar",
				DataType:        schema.DataTypeInt.PropString(),
				IndexFilterable: &filterable,
			},
		},
	})
}

func batchParams(objs []*models.Object) *batch.BatchObjectsCreateParams {
	return batch.NewBatchObjectsCreateParams().
		WithBody(batch.BatchObjectsCreateBody{Objects: objs})
}

func findProp(class *models.Class, name string) *models.Property {
	for _, p := range class.Properties {
		if p.Name == name {
			return p
		}
	}
	return nil
}

func requireSchemaUnchanged(t *testing.T, before, after *models.Class) {
	t.Helper()
	require.Equal(t, before.Properties, after.Properties)
}

func requireClientError(t *testing.T, err error) {
	t.Helper()
	var clientErr interface{ IsClientError() bool }
	require.True(t, errors.As(err, &clientErr), "expected a typed client response error, got %T: %v", err, err)
	require.True(t, clientErr.IsClientError(), "expected a 4xx response, got %T: %v", err, err)
}
