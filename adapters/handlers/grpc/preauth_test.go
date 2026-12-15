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
	"fmt"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/weaviate/weaviate/adapters/handlers/grpc/v1/auth"
	"github.com/weaviate/weaviate/entities/models"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/config"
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
			authHandler := auth.NewHandler(tt.allowAnon, func(token string, _ []string) (*models.Principal, error) {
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
	authHandler := auth.NewHandler(false, func(string, []string) (*models.Principal, error) {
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
