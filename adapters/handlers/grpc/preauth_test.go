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

package grpc

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	openapierrors "github.com/go-openapi/errors"
	"github.com/golang-jwt/jwt/v4"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"github.com/weaviate/weaviate/adapters/handlers/grpc/v1/auth"
	"github.com/weaviate/weaviate/entities/models"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/auth/authentication/composer"
	"github.com/weaviate/weaviate/usecases/auth/authentication/oidc"
	"github.com/weaviate/weaviate/usecases/config"
	configruntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

type rawCodec struct{}

func (rawCodec) Marshal(v any) ([]byte, error)   { return *v.(*[]byte), nil }
func (rawCodec) Unmarshal(d []byte, v any) error { return nil }
func (rawCodec) Name() string                    { return "proto" }

type authProbeSvc struct {
	pb.UnimplementedWeaviateServer
	authHandler *auth.Handler
	ran         atomic.Int32
	principal   atomic.Pointer[models.Principal]
}

func (s *authProbeSvc) BatchObjects(ctx context.Context, _ *pb.BatchObjectsRequest) (*pb.BatchObjectsReply, error) {
	s.ran.Add(1)
	p, err := s.authHandler.PrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	s.principal.Store(p)
	return &pb.BatchObjectsReply{}, nil
}

// Each 0x0a 0x00 pair is one empty BatchObject, which decodes into a heap
// struct 100+ bytes large.
func emptyObjectsPayload(wire int) []byte {
	payload := make([]byte, wire)
	for i := 0; i < wire; i += 2 {
		payload[i] = 0x0a
	}
	return payload
}

func TestPreAuthRejectsBeforeDecoding(t *testing.T) {
	const wire = 20 << 20
	alice := &models.Principal{Username: "alice"}

	tests := []struct {
		name          string
		allowAnon     bool
		authorization string
		wantCode      codes.Code
		wantRan       bool
		wantPrincipal *models.Principal
		wantCalls     int32
	}{
		{name: "no credentials, anonymous disabled", wantCode: codes.Unauthenticated, wantCalls: 1},
		{name: "bogus token, anonymous enabled", allowAnon: true, authorization: "Bearer bogus", wantCode: codes.Unauthenticated, wantCalls: 1},
		{name: "no credentials, anonymous enabled", allowAnon: true, wantCode: codes.OK, wantRan: true},
		{name: "valid key", authorization: "Bearer valid", wantCode: codes.OK, wantRan: true, wantPrincipal: alice, wantCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload := emptyObjectsPayload(wire)
			if tt.wantRan {
				payload = emptyObjectsPayload(1 << 10)
			}
			var calls atomic.Int32
			authHandler := auth.NewHandler(tt.allowAnon, func(_ context.Context, token string, _ []string) (*models.Principal, error) {
				calls.Add(1)
				if token == "valid" {
					return alice, nil
				}
				return nil, fmt.Errorf("invalid token %q", token)
			})
			svc := &authProbeSvc{authHandler: authHandler}

			s := grpc.NewServer(baseServerOptions(config.DefaultGRPCMaxMsgSize, authHandler)...)
			pb.RegisterWeaviateServer(s, svc)
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			go s.Serve(lis)
			t.Cleanup(s.Stop)

			conn, err := grpc.NewClient(lis.Addr().String(),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(config.DefaultGRPCMaxMsgSize)))
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if tt.authorization != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, "authorization", tt.authorization)
			}

			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			var out pb.BatchObjectsReply
			err = conn.Invoke(ctx, pb.Weaviate_BatchObjects_FullMethodName, &payload, &out, grpc.ForceCodec(rawCodec{}))
			runtime.ReadMemStats(&after)

			if !tt.wantRan {
				alloc := after.TotalAlloc - before.TotalAlloc
				t.Logf("wire=%d MiB, allocs=%d MiB, ratio=%.2fx", wire>>20, alloc>>20, float64(alloc)/wire)
				require.Less(t, alloc, uint64(4*wire), "an unauthenticated request must not cost more than 4x its wire size")
			}
			require.Equal(t, tt.wantCode, status.Code(err), "%v", err)
			require.Equal(t, tt.wantRan, svc.ran.Load() == 1)
			require.Equal(t, tt.wantCalls, calls.Load())
			require.Equal(t, tt.wantPrincipal, svc.principal.Load())
		})
	}
}

func TestPreAuthSkipsHealthChecks(t *testing.T) {
	authHandler := auth.NewHandler(false, func(context.Context, string, []string) (*models.Principal, error) {
		return nil, fmt.Errorf("unauthenticated")
	})
	s := grpc.NewServer(baseServerOptions(config.DefaultGRPCMaxMsgSize, authHandler)...)
	grpc_health_v1.RegisterHealthServer(s, health.NewServer())
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go s.Serve(lis)
	t.Cleanup(s.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)
	require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, res.Status)
}

// The test calls the tap handle and the stream interceptor directly because a
// gRPC client enforces its deadline itself, which hides the code the server
// answers with.
func TestAuthReportsEndedDeadline(t *testing.T) {
	authHandler := auth.NewHandler(false, func(ctx context.Context, _ string, _ []string) (*models.Principal, error) {
		<-ctx.Done()
		return nil, openapierrors.New(http.StatusServiceUnavailable, "timed out waiting for keys")
	})
	md := metadata.Pairs("authorization", "Bearer token")

	tests := []struct {
		name  string
		check func(ctx context.Context) error
	}{
		{name: "tap handle", check: func(ctx context.Context) error {
			_, err := makeAuthTapHandle(authHandler)(ctx, &tap.Info{FullMethodName: pb.Weaviate_BatchObjects_FullMethodName, Header: md})
			return err
		}},
		{name: "stream interceptor", check: func(ctx context.Context) error {
			ss := ctxStream{ctx: metadata.NewIncomingContext(ctx, md)}
			return makeAuthStreamInterceptor(authHandler)(nil, ss, &grpc.StreamServerInfo{}, func(any, grpc.ServerStream) error { return nil })
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			err := tt.check(ctx)
			require.Equal(t, codes.DeadlineExceeded, status.Code(err), "%v", err)
		})
	}
}

type ctxStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s ctxStream) Context() context.Context { return s.ctx }

type slowAuthSvc struct {
	pb.UnimplementedWeaviateServer
	delay time.Duration
}

func (s *slowAuthSvc) BatchObjects(context.Context, *pb.BatchObjectsRequest) (*pb.BatchObjectsReply, error) {
	time.Sleep(s.delay)
	return &pb.BatchObjectsReply{}, nil
}

// A key fetch that never answers must not stall the other calls on the
// connection for longer than one bounded wait.
func TestPreAuthBoundsOIDCKeyFetch(t *testing.T) {
	const (
		issuer   = "https://issuer.test"
		clientID = "client"
	)
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	release := make(chan struct{})
	jwks := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		close(release)
		jwks.Close()
	})

	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.RegisteredClaims{
		Subject: "alice", Issuer: issuer, Audience: jwt.ClaimStrings{clientID},
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	})
	token, err := tok.SignedString(priv)
	require.NoError(t, err)

	cfg := config.Config{Authentication: config.Authentication{OIDC: config.OIDC{
		Enabled:           true,
		Issuer:            configruntime.NewDynamicValue(issuer),
		ClientID:          configruntime.NewDynamicValue(clientID),
		SkipClientIDCheck: configruntime.NewDynamicValue(false),
		UsernameClaim:     configruntime.NewDynamicValue("sub"),
		JWKSUrl:           configruntime.NewDynamicValue(jwks.URL),
	}}}
	logger := logrus.New()
	oidcClient, err := oidc.New(cfg, nil, false, logger)
	require.NoError(t, err)
	// Anonymous calls need no keys, so they show whether the connection moves.
	authHandler := auth.NewHandler(true, composer.New(cfg.Authentication, false, logger, nil, oidcClient))

	s := grpc.NewServer(baseServerOptions(config.DefaultGRPCMaxMsgSize, authHandler)...)
	pb.RegisterWeaviateServer(s, &slowAuthSvc{delay: 200 * time.Millisecond})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go s.Serve(lis)
	t.Cleanup(s.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	client := pb.NewWeaviateClient(conn)

	call := func(authorization string) (time.Duration, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if authorization != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", authorization)
		}
		start := time.Now()
		_, err := client.BatchObjects(ctx, &pb.BatchObjectsRequest{})
		return time.Since(start), err
	}

	elapsed, err := call("Bearer " + token)
	require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
	require.Less(t, elapsed, 5*time.Second)

	const tokenCalls = 5
	var wg sync.WaitGroup
	var anonDur time.Duration
	var anonErr error
	tokenDur := make([]time.Duration, tokenCalls)
	tokenErr := make([]error, tokenCalls)
	wg.Add(1)
	go func() {
		defer wg.Done()
		anonDur, anonErr = call("")
	}()
	for i := range tokenCalls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tokenDur[i], tokenErr[i] = call("Bearer " + token)
		}()
	}
	wg.Wait()

	require.NoError(t, anonErr)
	require.Less(t, anonDur, 1500*time.Millisecond, "a hung key fetch must not stall other calls on the connection")
	for i := range tokenCalls {
		require.Equal(t, codes.Unavailable, status.Code(tokenErr[i]), "%v", tokenErr[i])
		require.Less(t, tokenDur[i], time.Second)
	}
}
