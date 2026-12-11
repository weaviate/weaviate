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

func TestSchemaManager_AddProperty_CaseVariants(t *testing.T) {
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
		name       string
		reject     bool
		props      []*models.Property
		wantErr    bool
		wantNames  []string
		wantStored bool
	}{
		{name: "guard: case variant of existing", reject: true, props: []*models.Property{text("foobar")}, wantErr: true, wantNames: []string{"fooBar", "obj"}},
		{name: "guard: case variant of existing among valid", reject: true, props: []*models.Property{text("other"), text("FOOBAR")}, wantErr: true, wantNames: []string{"fooBar", "obj"}},
		{name: "guard: two variants in one request", reject: true, props: []*models.Property{text("abc"), text("aBc")}, wantErr: true, wantNames: []string{"fooBar", "obj"}},
		{name: "guard: exact name of existing merges", reject: true, props: []*models.Property{text("fooBar")}, wantNames: []string{"fooBar", "obj"}, wantStored: true},
		{name: "guard: nested merge on exact name", reject: true, props: []*models.Property{object("obj", "a", "b")}, wantNames: []string{"fooBar", "obj"}, wantStored: true},
		{name: "guard: new distinct names", reject: true, props: []*models.Property{text("abc"), text("abd")}, wantNames: []string{"fooBar", "obj", "abc", "abd"}, wantStored: true},
		{name: "guard: repeated exact new name", reject: true, props: []*models.Property{text("abc"), text("abc")}, wantNames: []string{"fooBar", "obj", "abc", "abc"}, wantStored: true},
		{name: "no guard: case variant of existing still merges", props: []*models.Property{text("foobar")}, wantNames: []string{"fooBar", "obj"}, wantStored: true},
		{name: "no guard: two variants in one request both append", props: []*models.Property{text("abc"), text("aBc")}, wantNames: []string{"fooBar", "obj", "abc", "aBc"}, wantStored: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			indexer := fakes.NewMockSchemaExecutor()
			indexer.On("AddProperty", className, mock.Anything).Return(nil)
			sm := newSchemaManagerWithModules(t, indexer)

			base := maskedTestClass(1.2, 100)
			base.Properties = []*models.Property{
				{Name: "fooBar", DataType: []string{"int"}},
				object("obj", "a"),
			}
			require.NoError(t, sm.AddClass(addClassRequest(t, base), "node1", true, false))

			req := applyRequest(t, command.ApplyRequest_TYPE_ADD_PROPERTY, className, 2,
				command.AddPropertyRequest{Properties: tt.props, RejectCaseVariants: tt.reject})
			err := sm.AddProperty(req, false, false)

			stored := sm.NewSchemaReader().ReadOnlyClass(className)
			var names []string
			for _, p := range stored.Properties {
				names = append(names, p.Name)
			}
			require.Equal(t, tt.wantNames, names)

			if tt.wantErr {
				require.ErrorIs(t, err, clusterSchema.ErrBadRequest)
				indexer.AssertNotCalled(t, "AddProperty", mock.Anything, mock.Anything)
				return
			}
			require.NoError(t, err)
			if tt.wantStored {
				indexer.AssertCalled(t, "AddProperty", className, mock.Anything)
			}
		})
	}

	t.Run("guard: existing int property keeps its flags", func(t *testing.T) {
		indexer := fakes.NewMockSchemaExecutor()
		indexer.On("AddProperty", className, mock.Anything).Return(nil)
		sm := newSchemaManagerWithModules(t, indexer)
		base := maskedTestClass(1.2, 100)
		base.Properties = []*models.Property{{Name: "fooBar", DataType: []string{"int"}}}
		require.NoError(t, sm.AddClass(addClassRequest(t, base), "node1", true, false))

		searchable := true
		bad := &models.Property{Name: "foobar", DataType: []string{"text"}, IndexSearchable: &searchable, Tokenization: "word"}
		err := sm.AddProperty(applyRequest(t, command.ApplyRequest_TYPE_ADD_PROPERTY, className, 2,
			command.AddPropertyRequest{Properties: []*models.Property{bad}, RejectCaseVariants: true}), false, false)
		require.ErrorIs(t, err, clusterSchema.ErrBadRequest)

		got := sm.NewSchemaReader().ReadOnlyClass(className).Properties[0]
		require.Nil(t, got.IndexSearchable)
		require.Empty(t, got.Tokenization)
		require.Equal(t, []string{"int"}, got.DataType)
	})
}
