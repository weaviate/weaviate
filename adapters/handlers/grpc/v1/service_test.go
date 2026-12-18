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

	"github.com/weaviate/weaviate/adapters/handlers/grpc/v1/auth"
	batchMocks "github.com/weaviate/weaviate/adapters/handlers/grpc/v1/batch/mocks"
	"github.com/weaviate/weaviate/cluster/schema/local"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authMocks "github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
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
			reader := local.NewMockSchemaReader(t)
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
			expected := []authMocks.AuthZReq{{
				Principal: principal, Verb: authorization.READ, Resources: tt.expectedResources[0],
				Method: authMocks.MethodAuthorizeAndRequireActiveNamespace, Class: "Foo",
			}}
			for _, resources := range tt.expectedResources[1:] {
				expected = append(expected, authMocks.AuthZReq{
					Principal: principal, Verb: authorization.READ, Resources: resources,
					Method: authMocks.MethodAuthorize,
				})
			}
			require.Equal(t, expected, authorizer.Calls())
		})
	}
}

func TestClassGetterWithAuthzFuncDoesNotMemoizeDenied(t *testing.T) {
	principal := &models.Principal{}
	reader := local.NewMockSchemaReader(t)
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

func TestClassGetterWithAuthzFuncMemoizesMissingClass(t *testing.T) {
	principal := &models.Principal{}
	reader := local.NewMockSchemaReader(t)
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
		{
			Principal: principal, Verb: authorization.READ, Resources: authorization.CollectionsData("Foo"),
			Method: authMocks.MethodAuthorizeAndRequireActiveNamespace, Class: "Foo",
		},
	}, authorizer.Calls())
}

func TestClassGetterWithAuthzFuncMemoizesPerClass(t *testing.T) {
	principal := &models.Principal{}
	reader := local.NewMockSchemaReader(t)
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
		{
			Principal: principal, Verb: authorization.READ, Resources: authorization.CollectionsData("Foo"),
			Method: authMocks.MethodAuthorizeAndRequireActiveNamespace, Class: "Foo",
		},
		{
			Principal: principal, Verb: authorization.READ, Resources: authorization.CollectionsData("Bar"),
			Method: authMocks.MethodAuthorizeAndRequireActiveNamespace, Class: "Bar",
		},
	}, authorizer.Calls())
}

// fakeObjectCounter returns count and records each collection it is asked for.
type fakeObjectCounter struct {
	count int64
	calls []string
}

func (f *fakeObjectCounter) CollectionObjectCount(_ context.Context, className string) (int64, error) {
	f.calls = append(f.calls, className)
	return f.count, nil
}

func TestCollectionObjectCount(t *testing.T) {
	principal := &models.Principal{Username: "alice"}
	newService := func(t *testing.T, authorizer authorization.Authorizer, counter collectionObjectCounter) *Service {
		reader := local.NewMockSchemaReader(t)
		reader.On("ResolveAlias", "Foo").Return("Bar")
		return &Service{
			authenticator: auth.NewHandler(false, func(string, []string) (*models.Principal, error) { return principal, nil }),
			schemaManager: &schema.Manager{SchemaReader: reader},
			qualifier:     namespacing.Disabled,
			authorizer:    authorizer,
			objectCounter: counter,
			logger:        logrus.New(),
		}
	}

	t.Run("READ on the resolved collection's data is authorized", func(t *testing.T) {
		authorizer := authMocks.NewMockAuthorizer()
		counter := &fakeObjectCounter{count: 42}

		reply, err := newService(t, authorizer, counter).CollectionObjectCount(context.Background(),
			&pb.CollectionObjectCountRequest{Collection: "foo"})

		require.NoError(t, err)
		require.EqualValues(t, 42, reply.Count)
		require.Equal(t, []authMocks.AuthZReq{
			{
				Principal: principal, Verb: authorization.READ, Resources: authorization.CollectionsData("Bar"),
				Method: authMocks.MethodAuthorizeAndRequireActiveNamespace, Class: "Bar",
			},
		}, authorizer.Calls())
		require.Equal(t, []string{"Bar"}, counter.calls, "the count is taken for the resolved alias target")
	})

	t.Run("an authorizer error is returned without counting", func(t *testing.T) {
		authorizer := authMocks.NewMockAuthorizer()
		denied := errors.New("denied")
		authorizer.SetErr(denied)
		counter := &fakeObjectCounter{count: 42}

		_, err := newService(t, authorizer, counter).CollectionObjectCount(context.Background(),
			&pb.CollectionObjectCountRequest{Collection: "foo"})

		require.ErrorIs(t, err, denied)
		require.Empty(t, counter.calls)
	})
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
