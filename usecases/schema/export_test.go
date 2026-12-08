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
)

// Exported for schema_test, which may import usecases/modules (it imports this package).

var NamedVectorsClass = namedVectorsClass

type testModulesProvider interface {
	modulesProvider
	ModuleConfig
	VectorizerValidator
}

func NewTestHandlerWithModuleProvider(t *testing.T, provider testModulesProvider) *Handler {
	handler, schemaManager := newTestHandlerWithModules(t, &fakeDB{}, provider, provider, provider)
	schemaManager.On("QueryCollectionsCount").Return(0, nil)
	schemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil)
	schemaManager.On("ReplaceClass", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	return handler
}
