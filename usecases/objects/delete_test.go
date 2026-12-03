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
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

func Test_DeleteObjectsWithSameId(t *testing.T) {
	var (
		cls = "MyClass"
		id  = strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	)

	manager, vectorRepo, _, _ := newDeleteDependency()
	vectorRepo.On("ObjectByID", mock.Anything, mock.Anything, mock.Anything).Return(&search.Result{
		ClassName: cls,
	}, nil).Once()
	vectorRepo.On("ObjectByID", mock.Anything, mock.Anything, mock.Anything).Return(nil, nil).Once()
	vectorRepo.On("DeleteObject", cls, id, mock.Anything).Return(nil).Once()

	err := manager.DeleteObject(context.Background(), nil, "", id, nil, "")
	assert.Nil(t, err)
	vectorRepo.AssertExpectations(t)
}

func Test_DeleteObject(t *testing.T) {
	const classVersion uint64 = 7

	var (
		cls         = "MyClass"
		id          = strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
		errNotFound = errors.New("object not found")
	)

	tests := []struct {
		name      string
		repoErr   error
		wantErrAs any
	}{
		{
			name: "deleted",
		},
		{
			name:      "repo failure is internal",
			repoErr:   errNotFound,
			wantErrAs: &ErrInternal{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			manager, repo, _, smanager := newDeleteDependency()
			smanager.ClassVersion = classVersion
			smanager.GetSchemaResponse = schemaWithClasses(cls)
			repo.On("Exists", cls, id).Return(true, nil).Once()
			repo.On("DeleteObject", cls, id, mock.Anything).Return(tt.repoErr).Once()

			err := manager.DeleteObject(context.Background(), nil, cls, id, nil, "")

			if tt.wantErrAs != nil {
				require.ErrorAs(t, err, tt.wantErrAs)
			} else {
				require.NoError(t, err)
			}
			repo.AssertExpectations(t)
			assert.Equal(t, classVersion, repo.CapturedSchemaVersion,
				"the delete must be made with the collection's schema version")
		})
	}
}

func TestDeleteObject_MissingObjectOnUnreplicatedClass(t *testing.T) {
	manager, repo, _, smanager := newDeleteDependency()
	cls := "MyClass"
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	smanager.GetSchemaResponse = schemaWithClasses(cls)
	repo.On("Exists", cls, id).Return(false, nil).Once()
	repo.On("DeleteObject", cls, id, mock.Anything).Return(nil).Maybe()

	err := manager.DeleteObject(context.Background(), nil, cls, id, nil, "")

	require.ErrorAs(t, err, &ErrNotFound{})
	repo.AssertNotCalled(t, "DeleteObject", cls, id, mock.Anything)
	repo.AssertExpectations(t)
}

func TestDeleteObject_UnreplicatedExistenceCheckError(t *testing.T) {
	cls := "MyClass"
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")

	tests := []struct {
		name      string
		repoErr   error
		wantErrAs any
	}{
		{
			name:      "multi tenancy",
			repoErr:   NewErrMultiTenancy(errors.New("tenant is cold")),
			wantErrAs: &ErrMultiTenancy{},
		},
		{
			name:      "invalid user input",
			repoErr:   NewErrInvalidUserInput("determine shard"),
			wantErrAs: &ErrInvalidUserInput{},
		},
		{
			name:      "repo failure",
			repoErr:   errors.New("exists failed"),
			wantErrAs: &ErrInternal{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			manager, repo, _, smanager := newDeleteDependency()
			smanager.GetSchemaResponse = schemaWithClasses(cls)
			repo.On("Exists", cls, id).Return(false, tt.repoErr).Once()
			repo.On("DeleteObject", cls, id, mock.Anything).Return(nil).Maybe()

			err := manager.DeleteObject(context.Background(), nil, cls, id, nil, "")

			require.ErrorAs(t, err, tt.wantErrAs)
			repo.AssertNotCalled(t, "DeleteObject", cls, id, mock.Anything)
			repo.AssertExpectations(t)
		})
	}
}

func TestDeleteObject_RepoNotFoundIsPropagated(t *testing.T) {
	manager, repo, _, smanager := newDeleteDependency()
	cls := "MyClass"
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	smanager.GetSchemaResponse = schemaWithClasses(cls)
	repo.On("Exists", cls, id).Return(true, nil).Once()
	repo.On("DeleteObject", cls, id, mock.Anything).Return(NewErrNotFound("object not found")).Once()

	err := manager.DeleteObject(context.Background(), nil, cls, id, nil, "")

	require.ErrorAs(t, err, &ErrNotFound{})
	require.IsType(t, ErrNotFound{}, err)
	repo.AssertExpectations(t)
}

func TestDeleteObject_ReplicatedClassDoesNotCheckExistence(t *testing.T) {
	manager, repo, _, smanager := newDeleteDependency()
	cls := "MyClass"
	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	smanager.GetSchemaResponse = schemaWithClasses(cls)
	smanager.GetSchemaResponse.Objects.Classes[0].ReplicationConfig = &models.ReplicationConfig{Factor: 2}
	repo.On("DeleteObject", cls, id, mock.Anything).Return(nil).Once()

	err := manager.DeleteObject(context.Background(), nil, cls, id, nil, "")

	require.NoError(t, err)
	repo.AssertNotCalled(t, "Exists", cls, id)
	repo.AssertExpectations(t)
}

// TestDeleteObject_RbacResolveAlias is to make sure alias is resolved to correct
// collection before doing RBAC check on original class.
func TestDeleteObject_RbacResolveAlias(t *testing.T) {
	manager, repo, auth, schema := newDeleteDependency()

	var (
		class = "SomeClass"
		alias = "SomeAlias"
		id    = strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
		ctx   = context.Background()
	)

	repo.On("Exists", class, id).Return(true, nil).Once()
	repo.On("DeleteObject", class, id, mock.Anything).Return(nil).Once()

	// we mock `resolveAlias`.
	// And we make sure the "resource" name we got in rbac's Authorize is
	// what returned from `resolveAlias`, so that we can confirm, resolveAlias
	// always happens before rbac authorize.
	schema.resolveAliasTo = class
	schema.GetSchemaResponse = schemaWithClasses(class)

	err := manager.DeleteObject(ctx, nil, alias, id, nil, "")
	require.NoError(t, err)
	assert.Len(t, auth.Calls(), 1)
	assert.Contains(t, auth.Calls()[0].Resources[0], class) // make sure rbac is called with "resolved class" name
}

func TestDeleteObject_InvalidClassNameIsInvalidUserInput(t *testing.T) {
	manager, repo, auth, _ := newDeleteDependency()
	err := manager.DeleteObject(context.Background(), nil, "a:Foo",
		strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc"), nil, "")
	require.ErrorAs(t, err, &ErrInvalidUserInput{})
	assert.Contains(t, err.Error(), "is not a valid class name")
	assert.Empty(t, auth.Calls())
	repo.AssertExpectations(t)
}

func newDeleteDependency() (*Manager, *fakeObjectFinder, *mocks.FakeAuthorizer, *fakeSchemaManager) {
	vectorRepo := new(fakeObjectFinder)
	logger, _ := test.NewNullLogger()
	authorizer := mocks.NewMockAuthorizer()
	smanager := new(fakeSchemaManager)
	manager := NewManager(
		smanager,
		new(config.WeaviateConfig),
		logger,
		authorizer,
		vectorRepo,
		getFakeModulesProvider(),
		new(fakeMetrics), nil,
		NewAutoSchemaManager(new(fakeSchemaManager), vectorRepo, new(config.WeaviateConfig), logger, prometheus.NewPedanticRegistry()), namespacing.Disabled)
	return manager, vectorRepo, authorizer, smanager
}
