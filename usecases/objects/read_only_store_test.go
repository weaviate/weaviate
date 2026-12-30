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
	stderrors "errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// A write to a shard that is read-only for any reason has to reach the REST
// layer already classified, because the handler can only map what it is handed.
// This drives the real funnel: a repo returning the storage error, the manager
// wrapping it, and the code the handler keys on.
func TestReadOnlyStoreErrorBecomesUnprocessable(t *testing.T) {
	sch := schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{
				{
					Class:             "Foo",
					Vectorizer:        config.VectorizerModuleNone,
					VectorIndexConfig: hnsw.UserConfig{Skip: true},
				},
			},
		},
	}

	newManager := func(t *testing.T, repoErr error) *Manager {
		t.Helper()
		vectorRepo := &fakeObjectFinder{}
		vectorRepo.On("PutObject", mock.Anything, mock.Anything).Return(repoErr)
		schemaManager := &fakeSchemaManager{GetSchemaResponse: sch}
		cfg := &config.WeaviateConfig{
			Config: config.Config{
				AutoSchema: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(false),
					DefaultString: schema.DataTypeText.String(),
				},
			},
		}
		logger, _ := test.NewNullLogger()
		modulesProvider := getFakeModulesProvider()
		modulesProvider.On("UpdateVector", mock.Anything, mock.Anything).
			Return(nil, nil)
		return NewManager(schemaManager, cfg, logger, mocks.NewMockAuthorizer(),
			vectorRepo, modulesProvider, &fakeMetrics{}, nil,
			NewAutoSchemaManager(schemaManager, vectorRepo, cfg, logger, prometheus.NewPedanticRegistry()),
			namespacing.Disabled)
	}

	t.Run("read-only store", func(t *testing.T) {
		manager := newManager(t, storagestate.ErrStatusReadOnlyWithReason("disk full"))

		_, err := manager.AddObject(context.Background(), nil, &models.Object{
			Class:  "Foo",
			Vector: []float32{0.1, 0.2, 0.3},
		}, nil)

		require.Error(t, err)
		var objErr *Error
		require.ErrorAs(t, err, &objErr)
		require.True(t, objErr.UnprocessableEntity(),
			"a read-only store should reach the handler as 422, got code %v", objErr.Code)
		require.ErrorIs(t, err, storagestate.ErrStatusReadOnly,
			"the storage sentinel has to stay reachable through the wrap")
	})

	t.Run("any other store failure", func(t *testing.T) {
		manager := newManager(t, stderrors.New("disk on fire"))

		_, err := manager.AddObject(context.Background(), nil, &models.Object{
			Class:  "Foo",
			Vector: []float32{0.1, 0.2, 0.3},
		}, nil)

		require.Error(t, err)
		var objErr *Error
		if stderrors.As(err, &objErr) {
			require.False(t, objErr.UnprocessableEntity(),
				"a real failure must not be classified as unprocessable, got code %v", objErr.Code)
		}
	})
}
