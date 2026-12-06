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
	"encoding/base64"
	"fmt"
	"math"
	"net"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/encoding/gzip" // Install the gzip compressor
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/grpc/generated/protocol"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/cluster/schema/local"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/replica"
	"github.com/weaviate/weaviate/usecases/replica/types"
	"github.com/weaviate/weaviate/usecases/sharding/remote"
)

type Server struct {
	*grpc.Server
	state *state.State
}

type Config struct {
	State                              *state.State
	Replicator                         types.Replicator
	FileReplicationRepo                remote.IncomingRepo
	FileReplicationSchema              local.VersionedReader
	MaintenanceModeEnabledForLocalhost func() bool
	// AsyncReplicationInMaintenanceEnabled lets async replication RPCs through while in maintenance mode.
	AsyncReplicationInMaintenanceEnabled func() bool
	NodeReady                            func() bool
	GRPCServerOptions                    []grpc.ServerOption
}

const (
	READ_BUFFER_SIZE  = 1 * 1024 * 1024 // 1 MB
	WRITE_BUFFER_SIZE = 1 * 1024 * 1024 // 1 MB
)

// NewServer creates *grpc.Server with optional grpc.Serveroption passed.
func NewServer(
	config Config,
	options ...grpc.ServerOption,
) *Server {
	fileCopyChunkSize := config.State.ServerConfig.Config.ReplicationEngineFileCopyChunkSize

	maxSize := GetMaxMessageSize(config.State)
	windowSize := GetInitialConnWindowSize(config.State)

	o := append(options,
		grpc.MaxRecvMsgSize(maxSize),
		grpc.MaxSendMsgSize(maxSize),
		grpc.InitialWindowSize(int32(windowSize)),
		grpc.InitialConnWindowSize(int32(windowSize)),
		grpc.ReadBufferSize(READ_BUFFER_SIZE),
		grpc.WriteBufferSize(WRITE_BUFFER_SIZE),
	)

	// FileReplicationService and ReplicationService are internal cluster services.
	// They check basic auth when credentials are set and the runtime send-only
	// setting is off. The setting is read on every call.
	servicePrefixes := []string{"/clusterapi.FileReplicationService", "/clusterapi.ReplicationService"}
	basicAuth := config.State.ServerConfig.Config.Cluster.AuthConfig.BasicAuth
	if basicAuth.Enabled() {
		o = append(o, grpc.ChainUnaryInterceptor(
			basicAuthUnaryInterceptor(basicAuth.VerifyEnabled, servicePrefixes, basicAuth.Username, basicAuth.Password),
		))
		o = append(o, grpc.ChainStreamInterceptor(
			basicAuthStreamInterceptor(basicAuth.VerifyEnabled, servicePrefixes, basicAuth.Username, basicAuth.Password),
		))
	}
	o = append(o, grpc.ChainUnaryInterceptor(makeMaintenanceModeUnaryInterceptor(
		config.MaintenanceModeEnabledForLocalhost, config.AsyncReplicationInMaintenanceEnabled)))
	o = append(o, grpc.ChainStreamInterceptor(makeMaintenanceModeStreamInterceptor(config.MaintenanceModeEnabledForLocalhost)))

	replicationPrefixes := []string{"/clusterapi.ReplicationService"}
	o = append(o, grpc.ChainUnaryInterceptor(
		makeNodeReadyUnaryInterceptor(config.NodeReady, replicationPrefixes),
	))

	s := grpc.NewServer(o...)

	// Donor-side aggregate transfer cap; concurrent ops share the headroom instead of saturating the disk.
	transferConcurrency := 2 * config.State.ServerConfig.Config.ReplicationEngineFileCopyWorkers
	weaviateV1FileReplicationService := NewFileReplicationService(config.FileReplicationRepo, config.FileReplicationSchema, fileCopyChunkSize, transferConcurrency)
	pb.RegisterFileReplicationServiceServer(s, weaviateV1FileReplicationService)

	replicationService := NewReplicationService(config.Replicator)
	pb.RegisterReplicationServiceServer(s, replicationService)

	return &Server{Server: s, state: config.State}
}

func (s *Server) Serve() error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d",
		s.state.ServerConfig.Config.Cluster.DataBindPort))
	if err != nil {
		return err
	}
	s.state.Logger.WithField("action", "internal_grpc_startup").
		Infof("internal grpc server listening at %v", lis.Addr())
	return s.Server.Serve(lis)
}

func (s *Server) Close(ctx context.Context) error {
	stopped := make(chan struct{})
	enterrors.GoWrapper(func() {
		s.GracefulStop()
		close(stopped)
	}, s.state.Logger)

	select {
	case <-ctx.Done():
		s.Stop()
		return ctx.Err()
	case <-stopped:
		return nil
	}
}

func basicAuthUnaryInterceptor(verify func() bool, servicePrefixes []string, expectedUsername, expectedPassword string) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
	) (any, error) {
		if !matchesAnyPrefix(info.FullMethod, servicePrefixes) || !verify() {
			return handler(ctx, req)
		}

		md, ok := metadata.FromIncomingContext(ctx)
		if err := validateBasicAuth(md, ok, expectedUsername, expectedPassword); err != nil {
			return nil, err
		}

		return handler(ctx, req)
	}
}

func basicAuthStreamInterceptor(verify func() bool, servicePrefixes []string, expectedUsername, expectedPassword string) grpc.StreamServerInterceptor {
	return func(
		srv interface{},
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		if !matchesAnyPrefix(info.FullMethod, servicePrefixes) || !verify() {
			return handler(srv, ss)
		}

		md, ok := metadata.FromIncomingContext(ss.Context())
		if err := validateBasicAuth(md, ok, expectedUsername, expectedPassword); err != nil {
			return err
		}

		return handler(srv, ss)
	}
}

func matchesAnyPrefix(method string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(method, p) {
			return true
		}
	}
	return false
}

func validateBasicAuth(md metadata.MD, ok bool, expectedUsername, expectedPassword string) error {
	if !ok {
		return status.Error(codes.Unauthenticated, "missing metadata")
	}

	authHeader := md["authorization"]
	if len(authHeader) == 0 || !strings.HasPrefix(authHeader[0], "Basic ") {
		return status.Error(codes.Unauthenticated, "missing or invalid auth header")
	}

	payload, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(authHeader[0], "Basic "))
	if err != nil {
		return status.Error(codes.Unauthenticated, "invalid base64 encoding")
	}

	parts := strings.SplitN(string(payload), ":", 2)
	if len(parts) != 2 || parts[0] != expectedUsername || parts[1] != expectedPassword {
		return status.Error(codes.Unauthenticated, "invalid username or password")
	}

	return nil
}

func GetMaxMessageSize(state *state.State) int {
	return state.ServerConfig.Config.GRPC.MaxMsgSize
}

func GetInitialConnWindowSize(state *state.State) int {
	// ratio of 8:1 between max message size and initial connection window size is a balance between
	// throughput backpressure and memory usage. It allows for efficient streaming of large messages without overwhelming the server's memory.
	return min(state.ServerConfig.Config.GRPC.MaxMsgSize/8, math.MaxInt32)
}

// asyncReplicationMethods are the unary RPCs async replication needs; none of them stream.
var asyncReplicationMethods = map[string]struct{}{
	pb.ReplicationService_CompareHashTreeRoots_FullMethodName:      {},
	pb.ReplicationService_CompareHashTreeRootsMulti_FullMethodName: {},
	pb.ReplicationService_HashTreeLevel_FullMethodName:             {},
	pb.ReplicationService_CompareDigests_FullMethodName:            {},
	pb.ReplicationService_DigestObjectsInRange_FullMethodName:      {},
	pb.ReplicationService_OverwriteObjects_FullMethodName:          {},
	pb.ReplicationService_CreateAsyncCheckpoint_FullMethodName:     {},
	pb.ReplicationService_DeleteAsyncCheckpoint_FullMethodName:     {},
	pb.ReplicationService_GetAsyncCheckpointStatus_FullMethodName:  {},
}

func makeMaintenanceModeUnaryInterceptor(maintenanceModeEnabledForLocalhost, asyncReplicationInMaintenanceEnabled func() bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if maintenanceModeEnabledForLocalhost() && !asyncReplicationAllowedInMaintenance(asyncReplicationInMaintenanceEnabled, info.FullMethod) {
			return nil, status.Error(codes.FailedPrecondition, "server is in maintenance mode")
		}
		return handler(ctx, req)
	}
}

func asyncReplicationAllowedInMaintenance(enabled func() bool, fullMethod string) bool {
	if enabled == nil || !enabled() {
		return false
	}
	_, ok := asyncReplicationMethods[fullMethod]
	return ok
}

func makeMaintenanceModeStreamInterceptor(maintenanceModeEnabledForLocalhost func() bool) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if maintenanceModeEnabledForLocalhost() {
			return status.Error(codes.FailedPrecondition, "server is in maintenance mode")
		}
		return handler(srv, ss)
	}
}

func makeNodeReadyUnaryInterceptor(nodeReady func() bool, servicePrefixes []string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if matchesAnyPrefix(info.FullMethod, servicePrefixes) && !nodeReady() {
			return nil, status.Error(codes.Unavailable, replica.NodeNotReadyMsg)
		}
		return handler(ctx, req)
	}
}
