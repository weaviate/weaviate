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
	"strconv"
	"strings"
	"sync"

	"github.com/hashicorp/raft"
	grpc_sentry "github.com/johnbellone/grpc-middleware-sentry"
	"github.com/sirupsen/logrus"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/raftauth"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	clusterSchema "github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/namespaces"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/usagelimits"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// serviceConfig defines different retry policies for different RPC operation types:
//
// Apply/Query operations:
//   - Higher retry count (5) and longer backoff (15s max)
//   - Critical data operations that must succeed for cluster consistency
//
// Join/Remove/Notify operations:
//   - Lower retry count (3) and shorter backoff (3s max)
//   - Cluster management operations that should fail fast if nodes are unreachable
//   - Join uses RESOURCE_EXHAUSTED to tell nodes what the leader is, so we don't retry this code
//
// INTERNAL errors are never retried because they indicate programming errors or
// unexpected conditions that won't be resolved by retrying the same request
const serviceConfig = `
{
	"methodConfig": [
		{
			"name": [
				{
					"service": "weaviate.internal.cluster.ClusterService", "method": "Apply"
				},
				{
					"service": "weaviate.internal.cluster.ClusterService", "method": "Query"
				}
			],
			"waitForReady": true,
			"retryPolicy": {
				"MaxAttempts": 5,
				"BackoffMultiplier": 2,
				"InitialBackoff": "0.5s",
				"MaxBackoff": "15s",
				"RetryableStatusCodes": [
					"ABORTED",
					"RESOURCE_EXHAUSTED",
					"UNAVAILABLE"
				]
			}
		},
		{
			"name": [
				{
					"service": "weaviate.internal.cluster.ClusterService", "method": "JoinPeer"
				},
				{
					"service": "weaviate.internal.cluster.ClusterService", "method": "NotifyPeer"
				},
				{
					"service": "weaviate.internal.cluster.ClusterService", "method": "RemovePeer"
				}
			],
			"waitForReady": true,
			"retryPolicy": {
				"MaxAttempts": 3,
				"BackoffMultiplier": 2,
				"InitialBackoff": "0.5s",
				"MaxBackoff": "3s",
				"RetryableStatusCodes": [
					"ABORTED",
					"UNAVAILABLE"
				]
			}
		}
	]
}`

type rpcAddressResolver interface {
	// Address returns the RPC address corresponding to the given Raft address.
	Address(raftAddress string) (string, error)
}

// Client is used for communication with remote nodes in a RAFT cluster
// It wraps the gRPC client to our gRPC server that is running on the raft port on each node
type Client struct {
	addrResolver rpcAddressResolver
	// connLock guards leader.
	connLock sync.Mutex
	// leader is the cached connection to the current leader, nil until the first call or after a failed dial.
	leader *leaderConn
	// rpcMessageMaxSize is the maximum size allows for gRPC call. As we re-instantiate the client when the leader
	// change we store that setting to re-use it. We set a custom limit to ensure that big queries that would exceed the
	// default maximum can still get through
	rpcMessageMaxSize int

	// sentryEnabled will configure the RPC client to set spans and captures traces using sentry SDK
	sentryEnabled bool

	// logger is the logger to log client warns etc.
	logger *logrus.Logger

	// authGuard runs the raft auth handshake on every dial when it holds a
	// secret. A nil guard is disabled.
	authGuard *raftauth.Guard
}

// leaderConn is a connection to one leader, identified by its node id and address. On a leader change it is closed
// only after its in-flight RPCs return, so a leader change never aborts them.
type leaderConn struct {
	conn     *grpc.ClientConn
	nodeID   string
	raftAddr string
	inFlight sync.WaitGroup
}

// NewClient returns a Client using the rpcAddressResolver to resolve raft nodes and configured with rpcMessageMaxSize
func NewClient(r rpcAddressResolver, rpcMessageMaxSize int, sentryEnabled bool, authGuard *raftauth.Guard, logger *logrus.Logger) *Client {
	return &Client{
		addrResolver:      r,
		rpcMessageMaxSize: rpcMessageMaxSize,
		sentryEnabled:     sentryEnabled,
		logger:            logger,
		authGuard:         authGuard,
	}
}

// transportCredentials returns raft auth credentials that accept only the
// node nodeID when the guard holds a secret, and insecure credentials
// otherwise.
func (cl *Client) transportCredentials(nodeID string) credentials.TransportCredentials {
	if raftAuthEnabled(cl.authGuard) {
		return raftauth.ClientCredentials(cl.authGuard, nodeID)
	}
	return insecure.NewCredentials()
}

// Join will contact the node leaderID at leaderRaftAddr and try to join this node to the cluster leaded by leaderRaftAddress using req
// Returns the server response to the join request
// Returns an error if an RPC connection to leaderRaftAddr can't be established
// Returns an error if joining the node fails
func (cl *Client) Join(ctx context.Context, leaderID, leaderRaftAddr string, req *cmd.JoinPeerRequest) (*cmd.JoinPeerResponse, error) {
	conn, release, err := cl.getConn(ctx, leaderID, leaderRaftAddr)
	if err != nil {
		return nil, err
	}
	defer release()

	return cmd.NewClusterServiceClient(conn).JoinPeer(ctx, req)
}

// Notify will contact the node remoteID at remoteAddr using the configured resolver and notify it of it's readiness to
// join a cluster using req
// Returns the server response to the notify request
// Returns an error if remoteAddr is not resolvable
// Returns an error if remoteAddr after resolve is not dial-able
// Returns an error if notifying the node fails. Note that Notify will not return an error if the node has notified
// itself already or if the remote node is already bootstrapped
// If the remote node is already bootstrapped/running a cluster, nodes should call Join instead
// Once a remote node has reached the sufficient amount of ready nodes (bootstrap_expect) it will initiate a cluster
// bootstrap process
func (cl *Client) Notify(ctx context.Context, remoteID, remoteAddr string, req *cmd.NotifyPeerRequest) (*cmd.NotifyPeerResponse, error) {
	// Explicitly instantiate a connection here and avoid using cl.leaderRpcConn because notify will be called for each
	// remote node we have available to build a RAFT cluster. This connection is short lived to this function only
	addr, err := cl.addrResolver.Address(remoteAddr)
	if err != nil {
		return nil, fmt.Errorf("resolve address: %w", err)
	}

	options := []grpc.DialOption{
		grpc.WithTransportCredentials(cl.transportCredentials(remoteID)),
		grpc.WithDefaultServiceConfig(serviceConfig),
	}
	if cl.sentryEnabled {
		options = append(options, grpc.WithUnaryInterceptor(grpc_sentry.UnaryClientInterceptor()))
	}

	conn, err := grpc.NewClient(addr, options...)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	return cmd.NewClusterServiceClient(conn).NotifyPeer(ctx, req)
}

// Remove will contact the node leaderID at leaderRaftAddr and remove the client node from the RAFT cluster using req
// Returns the server response to the remove request
// Returns an error if an RPC connection to leaderRaftAddr can't be established
func (cl *Client) Remove(ctx context.Context, leaderID, leaderRaftAddr string, req *cmd.RemovePeerRequest) (*cmd.RemovePeerResponse, error) {
	conn, release, err := cl.getConn(ctx, leaderID, leaderRaftAddr)
	if err != nil {
		return nil, err
	}
	defer release()

	return cmd.NewClusterServiceClient(conn).RemovePeer(ctx, req)
}

// Apply will contact the node leaderID at leaderRaftAddr and send req to be applied in the RAFT store
// Returns the server response to the apply request
// Returns an error if an RPC connection to leaderRaftAddr can't be established
// Returns an error if the apply command fails
func (cl *Client) Apply(ctx context.Context, leaderID, leaderRaftAddr string, req *cmd.ApplyRequest) (*cmd.ApplyResponse, error) {
	conn, release, err := cl.getConn(ctx, leaderID, leaderRaftAddr)
	if err != nil {
		return nil, err
	}
	defer release()

	resp, err := cmd.NewClusterServiceClient(conn).Apply(ctx, req)
	return resp, fromRPCError(err)
}

// Query will contact the node leaderID at leaderRaftAddr and send req to read data in the RAFT store
// Returns the server response to the query request
// Returns an error if an RPC connection to leaderRaftAddr can't be established
// Returns an error if the query command fails
func (cl *Client) Query(ctx context.Context, leaderID, leaderRaftAddr string, req *cmd.QueryRequest) (*cmd.QueryResponse, error) {
	conn, release, err := cl.getConn(ctx, leaderID, leaderRaftAddr)
	if err != nil {
		return nil, err
	}
	defer release()

	resp, err := cmd.NewClusterServiceClient(conn).Query(ctx, req)
	return resp, fromRPCError(err)
}

// Close the client and allocated resources. Unlike a leader change, it closes the current leader connection
// immediately, aborting RPCs still running on it.
func (cl *Client) Close() {
	cl.connLock.Lock()
	lc := cl.leader
	cl.leader = nil
	cl.connLock.Unlock()
	if lc != nil {
		cl.closeConn(lc)
	}
}

// getConn returns a connection to the node leaderID at leaderRaftAddr, reusing the cached one when neither has
// changed. The caller must call release once its RPC has returned.
// Returns an error if an RPC connection to leaderRaftAddr can't be established
func (cl *Client) getConn(ctx context.Context, leaderID, leaderRaftAddr string) (conn *grpc.ClientConn, release func(), err error) {
	cl.connLock.Lock()
	defer cl.connLock.Unlock()

	if cl.leader == nil || cl.leader.raftAddr != leaderRaftAddr || cl.leader.nodeID != leaderID {
		if old := cl.leader; old != nil {
			cl.leader = nil
			enterrors.GoWrapper(func() {
				old.inFlight.Wait()
				cl.closeConn(old)
			}, cl.logger)
		}
		conn, err := cl.dial(leaderID, leaderRaftAddr)
		if err != nil {
			return nil, nil, err
		}
		cl.leader = &leaderConn{conn: conn, nodeID: leaderID, raftAddr: leaderRaftAddr}
	}

	lc := cl.leader
	lc.inFlight.Add(1)
	return lc.conn, lc.inFlight.Done, nil
}

func (cl *Client) dial(leaderID, leaderRaftAddr string) (*grpc.ClientConn, error) {
	addr, err := cl.addrResolver.Address(leaderRaftAddr)
	if err != nil {
		return nil, fmt.Errorf("resolve address: %w", err)
	}

	options := []grpc.DialOption{
		grpc.WithTransportCredentials(cl.transportCredentials(leaderID)),
		grpc.WithDefaultServiceConfig(serviceConfig),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(cl.rpcMessageMaxSize)),
	}

	if cl.sentryEnabled {
		options = append(options, grpc.WithUnaryInterceptor(grpc_sentry.UnaryClientInterceptor()))
	}

	conn, err := grpc.NewClient(addr, options...)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	return conn, nil
}

func (cl *Client) closeConn(lc *leaderConn) {
	if err := lc.conn.Close(); err != nil {
		cl.logger.WithField("leader_addr", lc.raftAddr).Warnf("error closing the leader gRPC connection: %v", err)
	}
}

// fromRPCError parses the error sent by rpc server to identify status and chain
// type-full errors accordingly, so the client can make decisions on typed errors
// rather than raw gRPC status. It re-types by code: a usage-limit rejection
// (LimitExceededRPCCode) becomes a *LimitExceededError — message from the status,
// structured limit/value from the ErrorInfo detail — so a follower that forwarded
// the request surfaces the full canonical 429; NotFound chains the sentinel.
// NotLeaderRPCCode chains ErrLeaderNotFound/ErrNotLeader so a node that
// forwarded the request can still recognise a leadership change and retry.
func fromRPCError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	msg := err.Error()
	switch st.Code() {
	case LimitExceededRPCCode:
		le := &usagelimits.LimitExceededError{RenderedMessage: st.Message()}
		for _, d := range st.Details() {
			if info, ok := d.(*errdetails.ErrorInfo); ok {
				le.Limit = usagelimits.LimitName(info.Metadata["limit"])
				le.Value, _ = strconv.ParseInt(info.Metadata["value"], 10, 64)
				break
			}
		}
		return le
	case NotLeaderRPCCode:
		switch {
		case strings.Contains(msg, types.ErrLeaderNotFound.Error()):
			return errors.Join(err, types.ErrLeaderNotFound)
		case strings.Contains(msg, types.ErrNotLeader.Error()),
			strings.Contains(msg, raft.ErrLeadershipLost.Error()):
			// raft.ErrNotLeader shares types.ErrNotLeader's message and matches
			// the first arm; ErrLeadershipLost has its own wording.
			return errors.Join(err, types.ErrNotLeader)
		}
	case codes.Unimplemented:
		return errors.Join(err, types.ErrUnknownCommand)
	case codes.NotFound:
		switch {
		case strings.Contains(msg, namespaces.ErrNamespaceGone.Error()):
			return errors.Join(err, namespaces.ErrNamespaceGone)
		case strings.Contains(msg, namespaces.ErrNotFound.Error()):
			return errors.Join(err, namespaces.ErrNotFound)
		}
		return errors.Join(err, schemaUC.ErrNotFound)
	case codes.FailedPrecondition:
		switch {
		case strings.Contains(msg, namespaces.ErrNamespaceNotEmpty.Error()):
			return errors.Join(err, namespaces.ErrNamespaceNotEmpty)
		case strings.Contains(msg, namespaces.ErrNamespaceDeleting.Error()):
			return errors.Join(err, namespaces.ErrNamespaceDeleting)
		case strings.Contains(msg, namespaces.ErrInvalidStateTransition.Error()):
			return errors.Join(err, namespaces.ErrInvalidStateTransition)
		case strings.Contains(msg, namespaces.ErrInvalidState.Error()):
			return errors.Join(err, namespaces.ErrInvalidState)
		case strings.Contains(msg, namespaces.ErrNamespaceSuspended.Error()):
			return errors.Join(err, namespaces.ErrNamespaceSuspended)
		case strings.Contains(msg, namespaces.ErrCollectionSuspended.Error()):
			return errors.Join(err, namespaces.ErrCollectionSuspended)
		case strings.Contains(msg, namespaces.ErrNamespaceResuming.Error()):
			return errors.Join(err, namespaces.ErrNamespaceResuming)
		case strings.Contains(msg, namespaces.ErrStateChangedConcurrently.Error()):
			return errors.Join(err, namespaces.ErrStateChangedConcurrently)
		case strings.Contains(msg, clusterSchema.ErrMTDisabled.Error()):
			return errors.Join(err, clusterSchema.ErrMTDisabled)
		case strings.Contains(msg, replicationTypes.ErrMovementBlockedByTask.Error()):
			return errors.Join(err, replicationTypes.ErrMovementBlockedByTask)
		}
	case codes.AlreadyExists:
		switch {
		case strings.Contains(msg, namespaces.ErrAlreadyExists.Error()):
			return errors.Join(err, namespaces.ErrAlreadyExists)
		case strings.Contains(msg, apikey.ErrUserIdentifierExists.Error()):
			return errors.Join(err, apikey.ErrUserIdentifierExists)
		case strings.Contains(msg, apikey.ErrUserExists.Error()):
			return errors.Join(err, apikey.ErrUserExists)
		}
	case codes.Aborted:
		if strings.Contains(msg, clusterSchema.ErrClassVersionConflict.Error()) {
			return errors.Join(err, clusterSchema.ErrClassVersionConflict)
		}
	case codes.InvalidArgument:
		if strings.Contains(msg, namespaces.ErrBadRequest.Error()) {
			// namespaces.ErrBadRequest and clusterSchema.ErrBadRequest share the
			// exact "bad request" message, so the wire cannot discriminate —
			// rebuild both; every downstream errors.Is check classifies its own
			// sentinel to a 4xx either way. Any NEW bad-request-style sentinel
			// mapped to InvalidArgument in toRPCError must be added to this
			// join AND to TestFromRPCError_SentinelRoundTrip, or its errors.Is
			// classification silently breaks across the hop.
			return errors.Join(err, namespaces.ErrBadRequest, clusterSchema.ErrBadRequest)
		}
	default:
		// All other codes pass through unchanged.
	}
	return err
}
