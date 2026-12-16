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

package rpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/sirupsen/logrus"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/raftauth"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/types"
	entcfg "github.com/weaviate/weaviate/entities/config"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

const NotLeaderRPCCode = codes.ResourceExhausted

// LimitExceededRPCCode is the gRPC code the leader returns for a usage-limit
// rejection. It is deliberately distinct from NotLeaderRPCCode so a forwarding
// follower maps it straight back to the typed 429 by code alone, and it is kept
// out of the Apply retry policy (serviceConfig) — the rejection is deterministic,
// so retrying only wastes round-trips.
const LimitExceededRPCCode = codes.OutOfRange

type raftPeers interface {
	Join(id string, addr string, voter bool) error
	Notify(id string, addr string) error
	Remove(id string) error
	Leader() string
	// local committed RAFT index, served to a joiner as its catch-up barrier.
	CommitIndex() uint64
}

type raftFSM interface {
	Execute(ctx context.Context, cmd *cmd.ApplyRequest) (uint64, error)
	Query(ctx context.Context, req *cmd.QueryRequest) (*cmd.QueryResponse, error)
}

type Server struct {
	raftPeers          raftPeers
	raftFSM            raftFSM
	listenAddress      string
	grpcMessageMaxSize int
	log                *logrus.Logger

	grpcServer *grpc.Server
	metrics    *monitoring.GRPCServerMetrics
	// authGuard enforces raft auth on the server's connections when it holds
	// a secret. A nil guard is disabled.
	authGuard *raftauth.Guard
}

// NewServer returns the Server implementing the RPC interface for RAFT peers management and execute/query commands.
// The server must subsequently be started with Open().
// The server will be configure the gRPC service with grpcMessageMaxSize.
func NewServer(
	raftPeers raftPeers,
	raftFSM raftFSM,
	listenAddress string,
	grpcMessageMaxSize int,
	metrics *monitoring.GRPCServerMetrics,
	authGuard *raftauth.Guard,
	log *logrus.Logger,
) *Server {
	return &Server{
		raftPeers:          raftPeers,
		raftFSM:            raftFSM,
		listenAddress:      listenAddress,
		log:                log,
		grpcMessageMaxSize: grpcMessageMaxSize,
		metrics:            metrics,
		authGuard:          authGuard,
	}
}

// maxJoinerTextLen caps the bytes of a joiner's node id and of its address in
// JoinPeer's refusal log line. The requester chooses both, at any length.
const maxJoinerTextLen = 512

// raftAuthEnabled reports whether guard holds a raft auth secret. A nil guard
// is disabled.
func raftAuthEnabled(guard *raftauth.Guard) bool {
	return guard != nil && guard.Enabled()
}

// handshakeDone reports whether the connection that carried ctx's request
// completed the raft auth handshake.
func handshakeDone(ctx context.Context) bool {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return false
	}
	info, ok := p.AuthInfo.(raftauth.AuthInfo)
	return ok && info.Handshake
}

// JoinPeer will notify the RAFT cluster that a new peer is joining the cluster.
// Returns an error and the current raft leader if joining fails.
// While this node enforces raft auth, it serves only a connection that
// completed the raft auth handshake, and refuses any other with
// PermissionDenied.
func (s *Server) JoinPeer(ctx context.Context, req *cmd.JoinPeerRequest) (*cmd.JoinPeerResponse, error) {
	if s.authGuard != nil && s.authGuard.Enforcing() && !handshakeDone(ctx) {
		remote := "unknown"
		if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
			remote = p.Addr.String()
		}
		id, addr := req.Id[:min(len(req.Id), maxJoinerTextLen)], req.Address[:min(len(req.Address), maxJoinerTextLen)]
		s.log.WithFields(logrus.Fields{
			"action":       "raft_auth_join_refused",
			"node_id":      id,
			"node_address": addr,
			"remote":       remote,
		}).Warnf("refusing join request from %s for node %s: the connection did not complete the raft auth handshake", remote, id)
		return &cmd.JoinPeerResponse{}, status.Error(codes.PermissionDenied, "join request needs a raft auth handshake connection")
	}

	err := s.raftPeers.Join(req.Id, req.Address, req.Voter)
	if err != nil {
		return &cmd.JoinPeerResponse{Leader: s.raftPeers.Leader()}, toRPCError(err)
	}

	// Only the leader reaches here; hand the joiner the committed index as its catch-up barrier.
	return &cmd.JoinPeerResponse{LeaderCommitIndex: s.raftPeers.CommitIndex()}, nil
}

// RemovePeer will notify the RAFT cluster that a peer is removed from the cluster.
// Returns an error and the current raft leader if removal fails.
func (s *Server) RemovePeer(_ context.Context, req *cmd.RemovePeerRequest) (*cmd.RemovePeerResponse, error) {
	err := s.raftPeers.Remove(req.Id)
	if err != nil {
		return &cmd.RemovePeerResponse{Leader: s.raftPeers.Leader()}, toRPCError(err)
	}
	return &cmd.RemovePeerResponse{}, nil
}

// NotifyPeer will notify the RAFT cluster that a peer has notified that it is ready to be joined.
// Returns an error if notifying fails.
func (s *Server) NotifyPeer(_ context.Context, req *cmd.NotifyPeerRequest) (*cmd.NotifyPeerResponse, error) {
	return &cmd.NotifyPeerResponse{}, toRPCError(s.raftPeers.Notify(req.Id, req.Address))
}

// Apply will update the RAFT FSM representation to apply req.
// Returns the FSM version of that change.
// Returns an error and the current raft leader if applying fails.
func (s *Server) Apply(ctx context.Context, req *cmd.ApplyRequest) (*cmd.ApplyResponse, error) {
	v, err := s.raftFSM.Execute(ctx, req)
	if err != nil {
		return &cmd.ApplyResponse{Leader: s.raftPeers.Leader()}, toRPCError(err)
	}
	return &cmd.ApplyResponse{Version: v}, nil
}

// Query will read the RAFT FSM schema representation using req.
// Returns the result of the query.
// Returns an error if querying fails.
func (s *Server) Query(ctx context.Context, req *cmd.QueryRequest) (*cmd.QueryResponse, error) {
	resp, err := s.raftFSM.Query(ctx, req)
	if err != nil {
		return &cmd.QueryResponse{}, toRPCError(err)
	}

	return resp, nil
}

// Leader returns the current leader of the RAFT cluster.
func (s *Server) Leader() string {
	return s.raftPeers.Leader()
}

// Open starts the server and registers it as the cluster service server.
// Returns asynchronously once the server has started.
// Returns an error if the configured listenAddress is invalid.
// Returns an error if the configured listenAddress is un-usable to listen on.
func (s *Server) Open() error {
	s.log.WithField("address", s.listenAddress).Info("starting cloud rpc server ...")
	if s.listenAddress == "" {
		return fmt.Errorf("address of rpc server cannot be empty")
	}

	listener, err := net.Listen("tcp", s.listenAddress)
	if err != nil {
		return fmt.Errorf("server tcp net.listen: %w", err)
	}

	var options []grpc.ServerOption
	options = append(options, grpc.MaxRecvMsgSize(s.grpcMessageMaxSize))
	if raftAuthEnabled(s.authGuard) {
		options = append(options, grpc.Creds(raftauth.ServerCredentials(s.authGuard)))
	}

	if s.metrics != nil {
		options = append(options, monitoring.InstrumentGrpc(s.metrics)...)
	}

	// Add OpenTelemetry tracing interceptors
	options = monitoring.AddTracingToGRPCOptions(options, s.log)

	// Appended last so it is the innermost interceptor and metrics see the error.
	if !entcfg.Enabled(os.Getenv("DISABLE_RECOVERY_ON_PANIC")) {
		options = append(options, grpc.ChainUnaryInterceptor(recoverUnary(s.log)))
	}

	s.grpcServer = grpc.NewServer(options...)
	cmd.RegisterClusterServiceServer(s.grpcServer, s)
	enterrors.GoWrapper(func() {
		if err := s.grpcServer.Serve(listener); err != nil {
			s.log.WithError(err).Error("serving incoming requests")
			panic("error accepting incoming requests")
		}
	}, s.log)
	return nil
}

// recoverUnary turns a handler panic into codes.Internal instead of crashing the node.
func recoverUnary(log logrus.FieldLogger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				log.WithField("method", info.FullMethod).Errorf("recovered from panic in raft rpc handler: %v", r)
				enterrors.PrintStack(log)
				err = status.Errorf(codes.Internal, "panic in %s: %v", info.FullMethod, r)
			}
		}()
		return handler(ctx, req)
	}
}

// Close closes the server and free any used ressources.
func (s *Server) Close() {
	if s.grpcServer != nil {
		s.grpcServer.GracefulStop()
	}
}

// toRPCError returns a gRPC error with the right error code based on the
// error. Sentinel mapping is the leader→follower contract: every
// namespace sentinel that callers errors.Is against must appear here so
// fromRPCError can re-chain it after the gRPC hop strips type info.
func toRPCError(err error) error {
	if err == nil {
		return nil
	}

	// Permanent FSM rejections from the distributed-task Manager must
	// preserve their sentinel identity across the wire so a follower's
	// classifier can errors.Is them. The helper sets
	// codes.FailedPrecondition + the on-wire marker prefix that
	// distributedtask.RehydratePermanentRejection knows how to parse.
	if perm := distributedtask.ToRPCError(err); perm != nil {
		return perm
	}

	le, isLimit := usagelimits.AsLimitExceeded(err)

	var ec codes.Code
	switch {
	case isLimit:
		// Dedicated non-retriable code for by-code dispatch on the follower; the
		// ErrorInfo carries the structured limit/value the REST 429 payload needs
		// (the message alone can't — it's operator-customizable).
		st := status.New(LimitExceededRPCCode, le.Error())
		if d, derr := st.WithDetails(&errdetails.ErrorInfo{
			Reason:   usagelimits.ErrorCode,
			Metadata: map[string]string{"limit": string(le.Limit), "value": strconv.FormatInt(le.Value, 10)},
		}); derr == nil {
			return d.Err()
		}
		return st.Err()
	case types.IsNoLeader(err):
		// Also covers hashicorp's raw sentinels: raft.ErrLeadershipLost from a
		// leader-local apply would otherwise reach the follower as
		// codes.Internal and render 500.
		ec = NotLeaderRPCCode
	case errors.Is(err, types.ErrNotOpen),
		errors.Is(err, types.ErrFSMNotCaughtUp):
		ec = codes.Unavailable
	case errors.Is(err, types.ErrUnknownCommand):
		// This node, or a node the request was forwarded to, has no handler for this command type.
		ec = codes.Unimplemented
	case errors.Is(err, namespaces.ErrNamespaceGone),
		errors.Is(err, namespaces.ErrNotFound):
		ec = codes.NotFound
	case errors.Is(err, namespaces.ErrNamespaceDeleting),
		errors.Is(err, namespaces.ErrNamespaceNotEmpty),
		errors.Is(err, namespaces.ErrInvalidState),
		errors.Is(err, namespaces.ErrInvalidStateTransition),
		errors.Is(err, namespaces.ErrNamespaceSuspended),
		errors.Is(err, namespaces.ErrCollectionSuspended),
		errors.Is(err, namespaces.ErrNamespaceResuming),
		errors.Is(err, namespaces.ErrStateChangedConcurrently),
		errors.Is(err, replicationTypes.ErrMovementBlockedByTask),
		errors.Is(err, schema.ErrMTDisabled):
		ec = codes.FailedPrecondition
	case errors.Is(err, namespaces.ErrAlreadyExists),
		errors.Is(err, apikey.ErrUserIdentifierExists),
		errors.Is(err, apikey.ErrUserExists):
		ec = codes.AlreadyExists
	case errors.Is(err, schema.ErrClassVersionConflict):
		// Optimistic-lock rejection: the proposer retries from a fresh read.
		ec = codes.Aborted
	case errors.Is(err, namespaces.ErrBadRequest),
		// Schema-FSM client-fault rejections (drop-vector marker refusal,
		// removal gate, …) must not reach the forwarding node as
		// codes.Internal → HTTP 500.
		errors.Is(err, schema.ErrBadRequest):
		ec = codes.InvalidArgument
	case strings.Contains(err.Error(), types.ErrNotFound.Error()):
		ec = codes.NotFound
	default:
		ec = codes.Internal
	}
	return status.Error(ec, err.Error())
}
