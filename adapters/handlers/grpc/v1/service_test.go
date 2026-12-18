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

package v1

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	batchMocks "github.com/weaviate/weaviate/adapters/handlers/grpc/v1/batch/mocks"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authMocks "github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/schema"
)

func TestClassGetterWithAuthzFuncMemoization(t *testing.T) {
	principal := &models.Principal{}

	multiTenant := &models.MultiTenancyConfig{Enabled: true}
	tests := []struct {
		name              string
		tenant            string
		mtConfig          *models.MultiTenancyConfig
		expectedResources [][]string
	}{
		{
			name:              "without tenant authorizes collection data",
			tenant:            "",
			expectedResources: [][]string{authorization.CollectionsData("Foo")},
		},
		{
			name:              "with tenant authorizes shard data",
			tenant:            "tenant1",
			mtConfig:          multiTenant,
			expectedResources: [][]string{authorization.ShardsData("Foo", "tenant1")},
		},
		{
			name:   "with tenant on a collection without multi-tenancy also authorizes collection data",
			tenant: "tenant1",
			expectedResources: [][]string{
				authorization.ShardsData("Foo", "tenant1"),
				authorization.CollectionsData("Foo"),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := schema.NewMockSchemaReader(t)
			reader.On("ReadOnlyClass", "Foo").Return(&models.Class{Class: "Foo", MultiTenancyConfig: tt.mtConfig})
			authorizer := authMocks.NewMockAuthorizer()
			s := &Service{
				schemaManager: &schema.Manager{SchemaReader: reader},
				authorizer:    authorizer,
			}

			getter := s.classGetterWithAuthzFunc(context.Background(), principal, tt.tenant)

			for range 2 {
				class, err := getter("Foo")
				require.NoError(t, err)
				require.Equal(t, "Foo", class.Class)
			}

			// second call hits the memo, so the class is authorized exactly once
			var expected []authMocks.AuthZReq
			for _, resources := range tt.expectedResources {
				expected = append(expected, authMocks.AuthZReq{Principal: principal, Verb: authorization.READ, Resources: resources})
			}
			require.Equal(t, expected, authorizer.Calls())
		})
	}
}

func TestClassGetterWithAuthzFuncDoesNotMemoizeDenied(t *testing.T) {
	principal := &models.Principal{}
	reader := schema.NewMockSchemaReader(t)
	authorizer := authMocks.NewMockAuthorizer()
	authorizer.SetErr(errors.New("denied"))
	s := &Service{
		schemaManager: &schema.Manager{SchemaReader: reader},
		authorizer:    authorizer,
	}

	getter := s.classGetterWithAuthzFunc(context.Background(), principal, "")

	// a denied class is not cached, so every call re-checks authorization
	for range 2 {
		_, err := getter("Foo")
		require.Error(t, err)
	}
	require.Len(t, authorizer.Calls(), 2)
}

// A request tenant is always authorized first; a single-tenant class read
// with one also needs read on all its data.
func TestClassGetterWithAuthzFuncTenantScope(t *testing.T) {
	principal := &models.Principal{}
	denied := errors.New("denied")
	singleTenant := &models.Class{Class: "Foo", MultiTenancyConfig: &models.MultiTenancyConfig{}}
	multiTenant := &models.Class{Class: "Foo", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}

	tests := []struct {
		name          string
		tenant        string
		class         *models.Class
		authzErr      error
		wantResources [][]string
		wantErr       string
	}{
		{
			name: "single-tenant class with a tenant authorizes all its data", tenant: "t1",
			class: singleTenant, wantResources: [][]string{authorization.ShardsData("Foo", "t1"), authorization.CollectionsData("Foo")},
		},
		{
			name: "multi-tenant class with a tenant authorizes the tenant's data", tenant: "t1",
			class: multiTenant, wantResources: [][]string{authorization.ShardsData("Foo", "t1")},
		},
		{
			name: "unknown class with a tenant authorizes the tenant's data", tenant: "t1",
			wantResources: [][]string{authorization.ShardsData("Foo", "t1")}, wantErr: "could not find class Foo",
		},
		{
			name:  "single-tenant class without a tenant authorizes all its data",
			class: singleTenant, wantResources: [][]string{authorization.CollectionsData("Foo")},
		},
		{
			name:  "multi-tenant class without a tenant authorizes all its data",
			class: multiTenant, wantResources: [][]string{authorization.CollectionsData("Foo")},
		},
		{
			name: "denied single-tenant class", tenant: "t1", class: singleTenant, authzErr: denied,
			wantResources: [][]string{authorization.ShardsData("Foo", "t1")}, wantErr: "denied",
		},
		{
			name: "denied multi-tenant class", tenant: "t1", class: multiTenant, authzErr: denied,
			wantResources: [][]string{authorization.ShardsData("Foo", "t1")}, wantErr: "denied",
		},
		{
			name: "denied unknown class", tenant: "t1", authzErr: denied,
			wantResources: [][]string{authorization.ShardsData("Foo", "t1")}, wantErr: "denied",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := schema.NewMockSchemaReader(t)
			authorizer := authMocks.NewMockAuthorizer()
			if tt.authzErr != nil {
				// a denied caller never reaches the schema lookup
				authorizer.SetErr(tt.authzErr)
			} else {
				reader.On("ReadOnlyClass", "Foo").Return(tt.class)
			}
			s := &Service{
				schemaManager: &schema.Manager{SchemaReader: reader},
				authorizer:    authorizer,
			}

			class, err := s.classGetterWithAuthzFunc(context.Background(), principal, tt.tenant)("Foo")
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.Nil(t, class)
			} else {
				require.NoError(t, err)
				require.Same(t, tt.class, class)
			}
			var want []authMocks.AuthZReq
			for _, resources := range tt.wantResources {
				want = append(want, authMocks.AuthZReq{Principal: principal, Verb: authorization.READ, Resources: resources})
			}
			require.Equal(t, want, authorizer.Calls())
		})
	}
}

func TestClassGetterWithAuthzFuncMemoizesMissingClass(t *testing.T) {
	principal := &models.Principal{}
	reader := schema.NewMockSchemaReader(t)
	reader.On("ReadOnlyClass", "Foo").Return((*models.Class)(nil))
	authorizer := authMocks.NewMockAuthorizer()
	s := &Service{
		schemaManager: &schema.Manager{SchemaReader: reader},
		authorizer:    authorizer,
	}

	getter := s.classGetterWithAuthzFunc(context.Background(), principal, "")

	// an authorized-but-absent class memoizes nil: the not-found error keeps
	// surfacing while authorization runs exactly once.
	for range 2 {
		class, err := getter("Foo")
		require.Error(t, err)
		require.Nil(t, class)
		require.Contains(t, err.Error(), "could not find class Foo")
	}
	require.Equal(t, []authMocks.AuthZReq{
		{Principal: principal, Verb: authorization.READ, Resources: authorization.CollectionsData("Foo")},
	}, authorizer.Calls())
}

func TestClassGetterWithAuthzFuncMemoizesPerClass(t *testing.T) {
	principal := &models.Principal{}
	reader := schema.NewMockSchemaReader(t)
	reader.On("ReadOnlyClass", mock.Anything).Return(func(name string) *models.Class {
		return &models.Class{Class: name}
	})
	authorizer := authMocks.NewMockAuthorizer()
	s := &Service{
		schemaManager: &schema.Manager{SchemaReader: reader},
		authorizer:    authorizer,
	}

	getter := s.classGetterWithAuthzFunc(context.Background(), principal, "")

	for _, name := range []string{"Foo", "Bar", "Foo", "Bar"} {
		_, err := getter(name)
		require.NoError(t, err)
	}

	// each distinct class is authorized once; repeats hit the memo
	require.Equal(t, []authMocks.AuthZReq{
		{Principal: principal, Verb: authorization.READ, Resources: authorization.CollectionsData("Foo")},
		{Principal: principal, Verb: authorization.READ, Resources: authorization.CollectionsData("Bar")},
	}, authorizer.Calls())
}

func TestBatchObjectsSemaphore(t *testing.T) {
	mockBatcher := batchMocks.NewMockBatcher(t)
	logger := logrus.New()

	entered := make(chan struct{}, 3)
	done := make(chan struct{})
	release := sync.OnceFunc(func() { close(done) })
	t.Cleanup(release)
	mockBatcher.EXPECT().BatchObjects(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *pb.BatchObjectsRequest) (*pb.BatchObjectsReply, error) {
		entered <- struct{}{}
		select {
		case <-done:
			return &pb.BatchObjectsReply{}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})

	s := &Service{
		batchObjectsSem: semaphore.NewWeighted(2),
		batchHandler:    mockBatcher,
		logger:          logger,
	}

	waitFor := func(ch <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for %s", what)
		}
	}

	wg := &sync.WaitGroup{}
	errs := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			_, err := s.BatchObjects(context.Background(), &pb.BatchObjectsRequest{})
			errs <- err
		}, logger)
	}
	waitFor(entered, "the first call to enter the handler")
	waitFor(entered, "the second call to enter the handler")
	require.False(t, s.batchObjectsSem.TryAcquire(1), "both slots must be held while two calls are in the handler")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	var err error
	returned := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(returned)
		_, err = s.BatchObjects(ctx, &pb.BatchObjectsRequest{})
	}, logger)
	waitFor(returned, "the third call to give up on its deadline")

	release()
	wg.Wait()

	mockBatcher.AssertNumberOfCalls(t, "BatchObjects", 2)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err), "third call must time out waiting for a slot: %v", err)
	require.NoError(t, <-errs)
	require.NoError(t, <-errs)
	require.True(t, s.batchObjectsSem.TryAcquire(2), "both slots must be free once the calls return")
}
