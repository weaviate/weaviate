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

package schema_test

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	command "github.com/weaviate/weaviate/cluster/proto/api"
	clusterSchema "github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/fakes"
)

func TestSchemaManager_PreApplyFilter_AddPropertyCaseVariants(t *testing.T) {
	text := func(name string) *models.Property {
		return &models.Property{Name: name, DataType: []string{"text"}}
	}
	object := func(name string, nested ...string) *models.Property {
		p := &models.Property{Name: name, DataType: []string{"object"}}
		for _, n := range nested {
			p.NestedProperties = append(p.NestedProperties, &models.NestedProperty{Name: n, DataType: []string{"text"}})
		}
		return p
	}

	tests := []struct {
		name    string
		class   string
		props   []*models.Property
		wantErr error
	}{
		{name: "case variant of existing", props: []*models.Property{text("foobar")}, wantErr: clusterSchema.ErrBadRequest},
		{name: "case variant of existing among valid", props: []*models.Property{text("other"), text("FOOBAR")}, wantErr: clusterSchema.ErrBadRequest},
		{name: "two variants in one request", props: []*models.Property{text("abc"), text("aBc")}, wantErr: clusterSchema.ErrBadRequest},
		{name: "exact name of existing", props: []*models.Property{text("fooBar")}},
		{name: "nested merge on exact name", props: []*models.Property{object("obj", "a", "b")}},
		{name: "distinct names", props: []*models.Property{text("abc"), text("abd")}},
		{name: "repeated exact name", props: []*models.Property{text("abc"), text("abc")}},
		// Passed on, the add could follow a create of the class holding a variant.
		{name: "unknown class", class: "Missing", props: []*models.Property{text("foobar")}, wantErr: clusterSchema.ErrClassNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sm := newSchemaManagerWithModules(t, fakes.NewMockSchemaExecutor())
			base := maskedTestClass(1.2, 100)
			base.Properties = []*models.Property{
				{Name: "fooBar", DataType: []string{"int"}},
				object("obj", "a"),
			}
			require.NoError(t, sm.AddClass(addClassRequest(t, base), "node1", true, false))

			class := tt.class
			if class == "" {
				class = className
			}
			req := applyRequest(t, command.ApplyRequest_TYPE_ADD_PROPERTY, class, 2,
				command.AddPropertyRequest{Properties: tt.props})
			err := sm.PreApplyFilter(req)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

// A class that already holds two spellings resolves a name to the last-listed
// one, so only that spelling can be added to.
func TestSchemaManager_PreApplyFilter_AddPropertyDualNameClass(t *testing.T) {
	tests := []struct {
		name    string
		prop    string
		wantErr bool
	}{
		{name: "first-listed spelling", prop: "bazQux", wantErr: true},
		{name: "last-listed spelling", prop: "bazqux"},
		{name: "third spelling", prop: "BAZQUX", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sm := newSchemaManagerWithModules(t, fakes.NewMockSchemaExecutor())
			base := maskedTestClass(1.2, 100)
			base.Properties = []*models.Property{
				{Name: "bazQux", DataType: []string{"int"}},
				{Name: "bazqux", DataType: []string{"int"}},
			}
			require.NoError(t, sm.AddClass(addClassRequest(t, base), "node1", true, false))

			req := applyRequest(t, command.ApplyRequest_TYPE_ADD_PROPERTY, className, 2,
				command.AddPropertyRequest{Properties: []*models.Property{{Name: tt.prop, DataType: []string{"int"}}}})
			err := sm.PreApplyFilter(req)
			if tt.wantErr {
				require.ErrorIs(t, err, clusterSchema.ErrBadRequest)
				return
			}
			require.NoError(t, err)
		})
	}
}

// Apply keeps merging a case variant into the existing property: committed
// entries replay identically on every version.
func TestSchemaManager_AddProperty_ApplyMergesCaseVariant(t *testing.T) {
	indexer := fakes.NewMockSchemaExecutor()
	indexer.On("AddProperty", className, mock.Anything).Return(nil)
	sm := newSchemaManagerWithModules(t, indexer)
	base := maskedTestClass(1.2, 100)
	base.Properties = []*models.Property{{Name: "fooBar", DataType: []string{"int"}}}
	require.NoError(t, sm.AddClass(addClassRequest(t, base), "node1", true, false))

	req := applyRequest(t, command.ApplyRequest_TYPE_ADD_PROPERTY, className, 2,
		command.AddPropertyRequest{Properties: []*models.Property{{Name: "foobar", DataType: []string{"int"}}}})
	require.NoError(t, sm.AddProperty(req, false, false))

	var names []string
	for _, p := range sm.NewSchemaReader().ReadOnlyClass(className).Properties {
		names = append(names, p.Name)
	}
	require.Equal(t, []string{"fooBar"}, names)
}
