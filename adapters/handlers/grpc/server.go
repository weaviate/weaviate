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
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/peer"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	restCtx "github.com/weaviate/weaviate/adapters/handlers/rest/context"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	pbv0 "github.com/weaviate/weaviate/grpc/generated/protocol/v0"
	pbv1 "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	authErrs "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/restrictions"
	"github.com/weaviate/weaviate/usecases/telemetry"
	"github.com/weaviate/weaviate/usecases/usagelimits"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	_ "google.golang.org/grpc/encoding/gzip" // Install the gzip compressor
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
	"google.golang.org/protobuf/proto"

	v0 "github.com/weaviate/weaviate/adapters/handlers/grpc/v0"
	v1 "github.com/weaviate/weaviate/adapters/handlers/grpc/v1"
	"github.com/weaviate/weaviate/adapters/handlers/grpc/v1/auth"
	"github.com/weaviate/weaviate/adapters/handlers/grpc/v1/batch"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

type Config struct {
	// If set, server tracks client SDK usage.
	ClientTracker *telemetry.ClientTracker
	// If set, server tracks integrations usage.
	IntegrationTracker *telemetry.IntegrationTracker
	// Collects batch metrics.
	Registerer prometheus.Registerer
}

// CreateGRPCServer creates *grpc.Server with optional grpc.ServerOption passed first.
func CreateGRPCServer(state *state.State, conf Config, options ...grpc.ServerOption) (*grpc.Server, batch.Drain) {
	grpcConf := state.ServerConfig.Config.GRPC
	allowAnonymous := state.ServerConfig.Config.Authentication.AnonymousAccess.Enabled
	authComposer := auth.ComposerFromState(state)
	authHandler := auth.NewHandler(allowAnonymous, authComposer)

	o := baseServerOptions(grpcConf.MaxMsgSize, authHandler)

	// Presently these are used to inject monitoring interceptors, which need to
	// run first (outermost). This means options cannot be used to override any
	// of the subsequent configurations, but that's not a requirement at the moment.
	o = append(o, options...)

	// Add TLS creds for the GRPC connection, if defined.
	if len(grpcConf.CertFile) > 0 || len(grpcConf.KeyFile) > 0 {
		c, err := credentials.NewServerTLSFromFile(grpcConf.CertFile, grpcConf.KeyFile)
		if err != nil {
			state.Logger.
				WithField("action", "grpc_startup").
				Fatalf("grpc server TLS credential error: %s", err)
		}
		o = append(o, grpc.Creds(c))
	}

	o = append(o, grpc.ChainUnaryInterceptor(
		// Authentication itself happens in the tap handle, see makeAuthTapHandle.
		// This interceptor only maps the handler's errors to status codes.
		makeAuthInterceptor(),
		// TODO(dyma): Move all tracing / metrics collection to a StatsHandler,
		// and unify that with monitoring.GRPCTracingInterceptor below.
		// We already have an implementation lying around in usecases/monitoring/grpc.go.
		makeMetricsInterceptor(state.Logger, state.Metrics),
		clientTrackingUnaryInterceptor(conf.ClientTracker, conf.IntegrationTracker),
		serverStateUnaryInterceptor((*serverState)(state)),
		monitoring.GRPCTracingInterceptor(),
		makeDocsLinkUnaryInterceptor(),
	))

	o = append(o, grpc.ChainStreamInterceptor(
		makeAuthStreamInterceptor(authHandler),
		clientTrackingStreamInterceptor(conf.ClientTracker, conf.IntegrationTracker),
		serverStateStreamInterceptor((*serverState)(state)),
		makeDocsLinkStreamInterceptor(),
	))

	s := grpc.NewServer(o...)
	weaviateV0 := v0.NewService()
	weaviateV1, drainBatch := v1.NewService(state, v1.ServiceConfig{
		AllowAnonymous: allowAnonymous,
		AuthComposer:   authComposer,
		Registerer:     conf.Registerer,
	})
	pbv0.RegisterWeaviateServer(s, weaviateV0)
	pbv1.RegisterWeaviateServer(s, weaviateV1)
	grpc_health_v1.RegisterHealthServer(s, weaviateV1)

	return s, drainBatch
}

// ----------------------------------------------------------------------------
// Authentication
// ----------------------------------------------------------------------------

func baseServerOptions(maxMsgSize int, authHandler *auth.Handler) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxMsgSize),
		grpc.MaxSendMsgSize(maxMsgSize),
		grpc.InTapHandle(makeAuthTapHandle(authHandler)),
	}
}

// makeAuthTapHandle authenticates a call before grpc-go reads its message;
// an interceptor only runs after the whole request has been decoded.
func makeAuthTapHandle(authHandler *auth.Handler) tap.ServerInHandle {
	return func(ctx context.Context, info *tap.Info) (context.Context, error) {
		if config.IsGPRCHealthCheck(info.FullMethodName) {
			return ctx, nil
		}
		authCtx, err := authHandler.Authenticate(ctx, info.Header.Get("authorization"))
		if err != nil {
			// grpc-go stores the returned ctx on the stream even when rejecting it.
			return ctx, status.Error(auth.Code(ctx, err), err.Error())
		}
		return authCtx, nil
	}
}

// withStatusCode assigns a gRPC status code to a known Weaviate error,
// e.g. auth, usage limits, or returns original err otherwise.
//
// TODO(dyma): if we implement GRPCStatus() *grpc.Status for all the known
// errors (or wrap them in types that do) then grpc-go will map them automatically.
func withStatusCode(err error) error {
	if err == nil {
		return nil
	}
	if errors.As(err, &authErrs.Unauthenticated{}) {
		return status.Error(codes.Unauthenticated, err.Error())
	}
	if errors.As(err, &authErrs.Forbidden{}) {
		return status.Error(codes.PermissionDenied, err.Error())
	}
	if le, ok := usagelimits.AsLimitExceeded(err); ok {
		return limitExceededToGRPCError(le)
	}
	if v, ok := restrictions.AsViolation(err); ok {
		return restrictionViolationToGRPCError(v)
	}
	return err
}

// restrictionViolationToGRPCError maps a ViolationError to
// FailedPrecondition + ErrorInfo metadata mirroring the REST 422 body.
func restrictionViolationToGRPCError(v *restrictions.ViolationError) error {
	st := status.New(codes.FailedPrecondition, v.Error())
	details := &errdetails.ErrorInfo{
		Reason: restrictions.ErrorCode,
		Domain: "weaviate.restrictions",
		Metadata: map[string]string{
			"restriction": string(v.Restriction),
			"value":       v.Value,
			"allowed":     strings.Join(v.Allowed, ","),
			"message":     v.RenderedMessage,
		},
	}
	if detailed, err := st.WithDetails(details); err == nil {
		st = detailed
	}
	return st.Err()
}

// limitExceededToGRPCError converts a *usagelimits.LimitExceededError into
// a gRPC status with codes.ResourceExhausted and an attached
// errdetails.ErrorInfo proto carrying the structured fields that mirror the
// REST 429 body. SDKs may match on the gRPC code alone, or read the details
// payload for the same `errorCode`/`limit`/`value`/`message` fields they'd
// see over REST.
func limitExceededToGRPCError(le *usagelimits.LimitExceededError) error {
	st := status.New(codes.ResourceExhausted, le.Error())
	withDetails, derr := st.WithDetails(&errdetails.ErrorInfo{
		Reason: usagelimits.ErrorCode,
		Domain: "weaviate.usagelimits",
		Metadata: map[string]string{
			"limit":   string(le.Limit),
			"value":   strconv.FormatInt(le.Value, 10),
			"message": le.RenderedMessage,
		},
	})
	if derr != nil {
		// Fall back to the bare status if attaching details fails for any
		// reason (e.g. proto marshaling). The status code + message is
		// still a valid contract; we just lose the structured payload.
		return st.Err()
	}
	return withDetails.Err()
}

// makeAuthInterceptor maps typed handler errors to gRPC status codes. The call
// is already authenticated by makeAuthTapHandle.
func makeAuthInterceptor() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
	) (any, error) {
		resp, err := handler(ctx, req)
		return resp, withStatusCode(err)
	}
}

func makeAuthStreamInterceptor(authHandler *auth.Handler) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if _, err := authHandler.PrincipalFromContext(ss.Context()); err != nil {
			return status.Error(auth.Code(ss.Context(), err), err.Error())
		}
		err := handler(srv, ss)
		return withStatusCode(err)
	}
}

// ----------------------------------------------------------------------------
// Operational + maintenance mode
// ----------------------------------------------------------------------------

type serverState state.State

// admit returns a non-nil error if the server cannot process the request.
func (s *serverState) admit(method string) error {
	if s.Cluster.MaintenanceModeEnabledForLocalhost() {
		return status.Error(codes.Unavailable, "server is in maintenance mode")
	}

	var err error
	switch method {

	case // Healthcheck request.
		grpc_health_v1.Health_Check_FullMethodName,
		grpc_health_v1.Health_Watch_FullMethodName,
		grpc_health_v1.Health_List_FullMethodName:

	case // Read request.
		pbv0.Weaviate_Search_FullMethodName,
		pbv1.Weaviate_Search_FullMethodName,
		pbv1.Weaviate_Aggregate_FullMethodName,
		pbv1.Weaviate_TenantsGet_FullMethodName:

		if s.ServerConfig.Config.OperationalMode.Get() == config.WRITE_ONLY {
			err = config.ErrWriteOnlyModeEnabled
		}

	case // Write request.
		pbv0.Weaviate_BatchObjects_FullMethodName,
		pbv1.Weaviate_BatchObjects_FullMethodName,
		pbv1.Weaviate_BatchStream_FullMethodName,
		pbv1.Weaviate_BatchReferences_FullMethodName,
		pbv1.Weaviate_BatchDelete_FullMethodName:

		switch s.ServerConfig.Config.OperationalMode.Get() {
		case config.READ_ONLY:
			err = config.ErrReadOnlyModeEnabled
		case config.SCALE_OUT:
			err = config.ErrScaleOutModeEnabled
		}
	default:
		return status.Error(codes.Unimplemented, "unknown method")
	}
	if err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	return nil
}

// serverStateUnaryInterceptor rejects requests that cannot be serviced in the current state.
func serverStateUnaryInterceptor(s *serverState) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		if err := s.admit(info.FullMethod); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// serverStateStreamInterceptor rejects requests that cannot be serviced in the current state.
// It intercepts the initial connection as well as any incoming messages in the stream.
func serverStateStreamInterceptor(s *serverState) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := s.admit(info.FullMethod); err != nil {
			return err
		}
		return handler(srv, &serverStateStream{ServerStream: ss, info: *info, state: s})
	}
}

// serverStateStream checks [serverState.admit] for each incoming message.
type serverStateStream struct {
	grpc.ServerStream                       // Delegate stream handler.
	info              grpc.StreamServerInfo // Stream info.
	state             *serverState          // Server state.
}

func (ss *serverStateStream) RecvMsg(m any) error {
	if err := ss.state.admit(ss.info.FullMethod); err != nil {
		return err
	}
	if err := ss.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	// The server's state might've change while the handler was blocked on RecvMsg,
	// in which case we must return an error to ensure the request doesn't get processed.
	return ss.state.admit(ss.info.FullMethod)
}

// ----------------------------------------------------------------------------
// Context enrichment + client/integration tracking
// ----------------------------------------------------------------------------

// contextWithMetadataValues adds client information (SDK version and IP)
// to the context and records SDK / integration usage with ct and it respectively.
// Either of the trackers may be nil.
func contextWithMetadataValues(ctx context.Context, ct *telemetry.ClientTracker, it *telemetry.IntegrationTracker) context.Context {
	sourceIP := "unknown"

	if md, ok := metadata.FromIncomingContext(ctx); ok {

		if values := md.Get("x-weaviate-client"); len(values) > 0 {
			sanitized := telemetry.SanitizeClientHeader(values[0])
			ctx = context.WithValue(ctx, "clientIdentifier", sanitized)
			if ct != nil {
				ct.TrackHeader(values[0])
			}
		}

		if it != nil {
			if values := md.Get("x-weaviate-client-integration"); len(values) > 0 {
				it.TrackHeader(values[0])
			}
		}

		// A proxied request should pass the client IP in either X-Real-IP or X-Forwarded-For headers.
		// The latter may contain multiple values but the client IP is always first.
		if values := md.Get("x-real-ip"); len(values) > 0 {
			sourceIP = values[0]
		} else if values := md.Get("x-forwarded-for"); len(values) > 0 {
			if ips := strings.Split(values[0], ","); len(ips) > 0 {
				sourceIP = strings.TrimSpace(ips[0])
			}
		}
	}

	// Fallback to the peer connection address.
	if sourceIP == "unknown" {
		if p, ok := peer.FromContext(ctx); ok {
			addr := p.Addr.String()
			if host, _, err := net.SplitHostPort(addr); err == nil {
				sourceIP = host
			} else {
				sourceIP = addr
			}

			// Convert IPv6 loopback to IPv4.
			if sourceIP == "::1" {
				sourceIP = "127.0.0.1"
			}
		}
	}

	ctx = context.WithValue(ctx, "sourceIp", sourceIP)
	return ctx
}

func clientTrackingUnaryInterceptor(ct *telemetry.ClientTracker, it *telemetry.IntegrationTracker) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx = contextWithMetadataValues(ctx, ct, it)
		return handler(ctx, req)
	}
}

func clientTrackingStreamInterceptor(ct *telemetry.ClientTracker, it *telemetry.IntegrationTracker) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := contextWithMetadataValues(ss.Context(), ct, it)
		return handler(srv, &contextServerStream{ServerStream: ss, ctx: ctx})
	}
}

// contextServerStream provides custom stream context.
type contextServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (ss *contextServerStream) Context() context.Context { return ss.ctx }

// ----------------------------------------------------------------------------
// Documentation links for errors
// ----------------------------------------------------------------------------

// makeDocsLinkUnaryInterceptor appends the documenting page to the message of
// a documented error, keeping the status code the handler chose.
func makeDocsLinkUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		return resp, withDocsLink(err)
	}
}

func makeDocsLinkStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return withDocsLink(handler(srv, ss))
	}
}

func withDocsLink(err error) error {
	// NOTE(dyma): MessageWithDocsLink will check Documented too, maybe there isn't a need to do it twice.
	// Moreover, ErrNotEnoughMappings is the only documented error right now.
	if _, ok := enterrors.Documented(err); !ok {
		return err
	}
	if st, isStatus := status.FromError(err); isStatus {
		// Clone and replace only the message, so the status keeps its code
		// and its protobuf details.
		p := proto.Clone(st.Proto()).(*spb.Status)
		p.Message = enterrors.MessageWithDocsLink(err)
		return status.ErrorProto(p)
	}
	// A plain error becomes codes.Unknown, which is what grpc does with it anyway.
	return status.Error(codes.Unknown, enterrors.MessageWithDocsLink(err))
}

func StartAndListen(s *grpc.Server, state *state.State) error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d",
		state.ServerConfig.Config.GRPC.Port))
	if err != nil {
		return err
	}
	state.Logger.WithField("action", "grpc_startup").
		Infof("grpc server listening at %v", lis.Addr())
	if err := s.Serve(lis); err != nil {
		return fmt.Errorf("failed to serve: %w", err)
	}

	return nil
}

// TODO(dyma): [monitoring.GrpcStatsHandler] is better positioned to collect this data, migrate to StatsHandler API.
func makeMetricsInterceptor(logger logrus.FieldLogger, metrics *monitoring.PrometheusMetrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if info.FullMethod != pbv1.Weaviate_BatchObjects_FullMethodName {
			return handler(ctx, req)
		}

		// For now only Batch has specific metrics (in line with http API)
		startTime := time.Now()
		reqSizeBytes := float64(proto.Size(req.(proto.Message)))
		reqSizeMB := float64(reqSizeBytes) / (1024 * 1024)
		ctx, batchNamespace := restCtx.WithBatchNamespaceSlot(ctx)
		// Invoke the handler to process the request
		resp, err := handler(ctx, req)

		// Measure duration
		duration := time.Since(startTime)

		if logger != nil {
			logger.WithFields(logrus.Fields{
				"action":             "grpc_batch_objects",
				"method":             info.FullMethod,
				"request_size_bytes": reqSizeBytes,
				"duration":           duration,
			}).Debugf("grpc BatchObjects request (%fMB) took %s", reqSizeMB, duration)
		}

		if metrics != nil {
			// Metric uses non-standard base unit ms, use ms for backwards compatibility
			metrics.BatchTime.WithLabelValues("total_api_level_grpc", "n/a", "n/a").
				Observe(float64(duration.Milliseconds()))
			metrics.BatchSizeBytes.WithLabelValues("grpc", batchNamespace.Namespace).Observe(reqSizeBytes)
		}

		return resp, err
	}
}
