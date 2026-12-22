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

package schema

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/versioned"
)

// Exported for schema_test, which may import usecases/modules (it imports this package).

var (
	NamedVectorsClass = namedVectorsClass
	TestProperties    = testProperties
)

type testModulesProvider interface {
	modulesProvider
	ModuleConfig
	VectorizerValidator
}

// SchemaFixture is a handler on a real module provider, with a fake schema manager and store behind it.
type SchemaFixture struct {
	Handler       *Handler
	SchemaManager *fakeSchemaManager
	schema        *schemaWithModules
}

func NewSchemaFixture(t *testing.T, provider testModulesProvider) *SchemaFixture {
	handler, schemaManager := newTestHandlerWithModules(t, &fakeDB{}, provider, provider, provider)
	schemaManager.On("QueryCollectionsCount").Return(0, nil)
	schemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
	schemaManager.On("UpdateClass", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	schemaManager.On("ReplaceClass", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	store := NewFakeStore()
	store.parser = handler.parser
	return &SchemaFixture{
		Handler:       handler,
		SchemaManager: schemaManager,
		schema:        &schemaWithModules{handler: handler, schemaManager: schemaManager, store: store},
	}
}

// StoreWithoutValidation puts a class into the schema as backup restore or Raft replay would, bypassing AddClass.
func (s *SchemaFixture) StoreWithoutValidation(t *testing.T, class *models.Class) *models.Class {
	t.Helper()
	require.NoError(t, s.Handler.setClassDefaults(class, s.Handler.config.Replication))
	require.NoError(t, s.Handler.parser.ParseClass(class))
	s.schema.store.AddClass(class)
	s.SchemaManager.On("ReadOnlyClass", class.Class).Return(class)
	s.SchemaManager.On("ReadOnlyClassesFromLeader", []string{class.Class}).
		Return(map[string]versioned.Class{class.Class: {Class: class}}, nil)
	return class
}

func (s *SchemaFixture) Update(class *models.Class) error {
	return s.schema.update(class)
}
