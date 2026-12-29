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
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/raftauth"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/cluster/utils"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/fakes"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/namespaces"
)

const raftGrpcMessageMaxSize = 1024 * 1024 * 1024

func TestServerNewError(t *testing.T) {
	sm := monitoring.NewGRPCServerMetrics("rpc_test", prometheus.NewPedanticRegistry())

	var (
		addr      = fmt.Sprintf("localhost:%v", utils.MustGetFreeTCPPort())
		members   = &MockMembers{leader: addr}
		executor  = &MockExecutor{}
		logger, _ = logrustest.NewNullLogger()
	)

	t.Run("Empty server address", func(t *testing.T) {
		srv := NewServer(members, executor, "", raftGrpcMessageMaxSize, sm, nil, logger)
		assert.NotNil(t, srv.Open())
	})

	t.Run("Invalid IP", func(t *testing.T) {
		srv := NewServer(members, executor, "abc", raftGrpcMessageMaxSize, sm, nil, logger)
		netErr := &net.OpError{}
		assert.ErrorAs(t, srv.Open(), &netErr)
	})
}

func TestRaftRelatedRPC(t *testing.T) {
	sm := monitoring.NewGRPCServerMetrics("rpc_test", prometheus.NewPedanticRegistry())

	tests := []struct {
		name     string
		members  *MockMembers
		executor *MockExecutor
		testFunc func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor)
	}{
		{
			name:     "Join leader not found",
			members:  &MockMembers{errJoin: types.ErrLeaderNotFound},
			executor: &MockExecutor{},
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				logger, _ := logrustest.NewNullLogger()
				ctx := context.Background()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				_, err := client.Join(ctx, leaderAddr, &cmd.JoinPeerRequest{Id: "Node1", Address: leaderAddr, Voter: false})
				assert.NotNil(t, err)
				st, ok := status.FromError(err)
				assert.True(t, ok)
				assert.Equal(t, st.Code(), codes.ResourceExhausted)
				assert.ErrorContains(t, st.Err(), types.ErrLeaderNotFound.Error())
			},
		},
		{
			name:     "Join success",
			members:  &MockMembers{},
			executor: &MockExecutor{},
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				logger, _ := logrustest.NewNullLogger()
				ctx := context.Background()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				_, err := client.Join(ctx, leaderAddr, &cmd.JoinPeerRequest{Id: "Node1", Address: leaderAddr, Voter: false})
				assert.Nil(t, err)
			},
		},
		{
			name:     "Notify members error",
			members:  &MockMembers{errNotify: types.ErrNotOpen},
			executor: &MockExecutor{},
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				logger, _ := logrustest.NewNullLogger()
				ctx := context.Background()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				_, err := client.Notify(ctx, leaderAddr, &cmd.NotifyPeerRequest{Id: "Node1", Address: leaderAddr})
				assert.NotNil(t, err)
				st, ok := status.FromError(err)
				assert.True(t, ok)
				assert.Equal(t, st.Code(), codes.Unavailable)
				assert.ErrorContains(t, st.Err(), types.ErrNotOpen.Error())
			},
		},
		{
			name:     "Notify success",
			members:  &MockMembers{},
			executor: &MockExecutor{},
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				ctx := context.Background()
				logger, _ := logrustest.NewNullLogger()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				_, err := client.Notify(ctx, leaderAddr, &cmd.NotifyPeerRequest{Id: "Node1", Address: leaderAddr})
				assert.Nil(t, err)
			},
		},
		{
			name:     "Remove members error",
			members:  &MockMembers{errRemove: types.ErrNotLeader},
			executor: &MockExecutor{},
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				ctx := context.Background()
				logger, _ := logrustest.NewNullLogger()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				_, err := client.Remove(ctx, leaderAddr, &cmd.RemovePeerRequest{Id: "node1"})
				assert.NotNil(t, err)
				st, ok := status.FromError(err)
				assert.True(t, ok)
				assert.Equal(t, st.Code(), codes.ResourceExhausted)
				assert.ErrorContains(t, st.Err(), types.ErrNotLeader.Error())
			},
		},
		{
			name:     "Remove success",
			members:  &MockMembers{},
			executor: &MockExecutor{},
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				ctx := context.Background()
				logger, _ := logrustest.NewNullLogger()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				_, err := client.Remove(ctx, leaderAddr, &cmd.RemovePeerRequest{Id: "node1"})
				assert.Nil(t, err)
			},
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			leaderAddr := fmt.Sprintf("localhost:%v", utils.MustGetFreeTCPPort())
			test.members.leader = leaderAddr
			test.testFunc(t, leaderAddr, test.members, test.executor)
		})
	}
}

func TestQueryEndpoint(t *testing.T) {
	sm := monitoring.NewGRPCServerMetrics("rpc_test", prometheus.NewPedanticRegistry())

	tests := []struct {
		name     string
		testFunc func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor)
	}{
		{
			name: "Query success",
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				ctx := context.Background()
				logger, _ := logrustest.NewNullLogger()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				_, err := client.Query(ctx, leaderAddr, &cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_GET_CLASSES})
				assert.Nil(t, err)
			},
		},
		{
			name: "Query verify retry mechanism on leader not found",
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				ctx := context.Background()
				logger, _ := logrustest.NewNullLogger()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				n := 0
				executor.qf = func(*cmd.QueryRequest) (*cmd.QueryResponse, error) {
					n++
					if n < 2 {
						return &cmd.QueryResponse{}, types.ErrLeaderNotFound
					}
					return &cmd.QueryResponse{}, nil
				}

				_, err := client.Query(ctx, leaderAddr, &cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_GET_CLASSES})
				assert.Nil(t, err)
				assert.Greater(t, n, 1)
			},
		},
		{
			name: "Query leader not found",
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				ctx := context.Background()
				logger, _ := logrustest.NewNullLogger()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				executor.qf = func(*cmd.QueryRequest) (*cmd.QueryResponse, error) {
					return &cmd.QueryResponse{}, types.ErrLeaderNotFound
				}
				_, err := client.Query(ctx, leaderAddr, &cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_GET_CLASSES})
				assert.NotNil(t, err)
				st, ok := status.FromError(err)
				assert.True(t, ok)
				assert.Equal(t, st.Code(), codes.ResourceExhausted)
				assert.ErrorContains(t, st.Err(), types.ErrLeaderNotFound.Error())
			},
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			leaderAddr := fmt.Sprintf("localhost:%v", utils.MustGetFreeTCPPort())
			members := &MockMembers{
				leader: leaderAddr,
			}
			executor := &MockExecutor{
				qf: func(qr *cmd.QueryRequest) (*cmd.QueryResponse, error) { return nil, nil },
				ef: func() error { return nil },
			}
			test.testFunc(t, leaderAddr, members, executor)
		})
	}
}

func TestApply(t *testing.T) {
	sm := monitoring.NewGRPCServerMetrics("rpc_test", prometheus.NewPedanticRegistry())

	tests := []struct {
		name     string
		members  *MockMembers
		executor *MockExecutor
		testFunc func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor)
	}{
		{
			name:    "Apply error on leader not found",
			members: &MockMembers{},
			executor: &MockExecutor{
				ef: func() error {
					return types.ErrLeaderNotFound
				},
			},
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				logger, _ := logrustest.NewNullLogger()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				_, err := client.Apply(context.TODO(), leaderAddr, &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: "C"})
				assert.NotNil(t, err)
				st, ok := status.FromError(err)
				assert.True(t, ok)
				assert.Equal(t, st.Code(), codes.ResourceExhausted)
				assert.ErrorContains(t, st.Err(), types.ErrLeaderNotFound.Error())
			},
		},
		{
			name:     "Apply verify retry",
			members:  &MockMembers{},
			executor: &MockExecutor{},
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				logger, _ := logrustest.NewNullLogger()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				n := 0
				executor.ef = func() error {
					n++
					if n < 2 {
						return types.ErrLeaderNotFound
					}
					return nil
				}

				_, err := client.Apply(context.TODO(), leaderAddr, &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: "C"})
				assert.Nil(t, err)
				assert.Greater(t, n, 1)
			},
		},
		{
			name:     "Apply unknown command reaches the caller as Unimplemented",
			members:  &MockMembers{},
			executor: &MockExecutor{},
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				logger, _ := logrustest.NewNullLogger()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				n := 0
				executor.ef = func() error {
					n++
					return types.ErrUnknownCommand
				}

				_, err := client.Apply(context.TODO(), leaderAddr, &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: "C"})
				assert.Equal(t, codes.Unimplemented, status.Code(err))
				assert.ErrorIs(t, err, types.ErrUnknownCommand)
				assert.Equal(t, 1, n, "Unimplemented must not be retried")
			},
		},
		{
			name:     "Apply success",
			members:  &MockMembers{},
			executor: &MockExecutor{},
			testFunc: func(t *testing.T, leaderAddr string, members *MockMembers, executor *MockExecutor) {
				// Setup var, client and server
				logger, _ := logrustest.NewNullLogger()
				server := NewServer(members, executor, leaderAddr, raftGrpcMessageMaxSize, sm, nil, logger)
				assert.Nil(t, server.Open())
				defer server.Close()
				client := NewClient(fakes.NewFakeRPCAddressResolver(leaderAddr, nil), raftGrpcMessageMaxSize, nil, logrus.StandardLogger())
				defer client.Close()

				_, err := client.Apply(context.TODO(), leaderAddr, &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: "C"})
				assert.Nil(t, err)
			},
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			leaderAddr := fmt.Sprintf("localhost:%v", utils.MustGetFreeTCPPort())
			test.members.leader = leaderAddr
			test.testFunc(t, leaderAddr, test.members, test.executor)
		})
	}
}

func TestRaftAuth(t *testing.T) {
	const secret = "rpc-test-raft-auth-secret-0123456789"
	logger, _ := logrustest.NewNullLogger()
	newGuard := func() *raftauth.Guard {
		return raftauth.NewGuard(secret, configRuntime.NewDynamicValue(true), "leader", prometheus.NewPedanticRegistry(), logger)
	}
	addr := fmt.Sprintf("127.0.0.1:%v", utils.MustGetFreeTCPPort())
	server := NewServer(&MockMembers{leader: addr}, &MockExecutor{}, addr, raftGrpcMessageMaxSize, nil, newGuard(), logger)
	require.NoError(t, server.Open())
	t.Cleanup(server.Close)
	req := &cmd.NotifyPeerRequest{Id: "Node1", Address: addr}

	t.Run("an enforcing server refuses an insecure client and serves a raft auth client", func(t *testing.T) {
		notify := func(opts ...grpc.DialOption) error {
			conn, err := grpc.NewClient(addr, append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))...)
			require.NoError(t, err)
			defer conn.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err = cmd.NewClusterServiceClient(conn).NotifyPeer(ctx, req)
			return err
		}

		require.Error(t, notify())
		require.NoError(t, notify(grpc.WithContextDialer(newGuard().DialRPC)))
	})

	t.Run("a client with a guard reaches an enforcing server", func(t *testing.T) {
		client := NewClient(fakes.NewFakeRPCAddressResolver(addr, nil), raftGrpcMessageMaxSize, newGuard(), logrus.StandardLogger())
		defer client.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Notify dials its own connection; Apply dials the cached leader
		// connection.
		_, err := client.Notify(ctx, addr, req)
		require.NoError(t, err)
		_, err = client.Apply(ctx, addr, &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: "C"})
		require.NoError(t, err)
	})

	t.Run("the server closes, within the handshake timeout, a connection that passed the acceptor and then sent nothing", func(t *testing.T) {
		addr, _ := startRaftAuthServer(t, newRaftAuthGuard(secret, "leader", configRuntime.NewDynamicValue(false)))
		for name, open := range map[string]func() (net.Conn, error){
			"TLS": func() (net.Conn, error) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				return newRaftAuthGuard(secret, "joiner", configRuntime.NewDynamicValue(false)).DialRPC(ctx, addr)
			},
			"plaintext": func() (net.Conn, error) {
				conn, err := net.Dial("tcp", addr)
				if err != nil {
					return nil, err
				}
				// A first byte that is not TLS passes the acceptor of a server
				// that does not enforce.
				_, err = conn.Write([]byte("P"))
				return conn, err
			},
		} {
			t.Run(name, func(t *testing.T) {
				conn, err := open()
				require.NoError(t, err)
				defer conn.Close()
				// The 2 s margin covers a loaded machine under -race. Without
				// a connection timeout grpc waits 120 s.
				require.NoError(t, conn.SetReadDeadline(time.Now().Add(raftauth.HandshakeTimeout+2*time.Second)))
				_, err = io.Copy(io.Discard, conn)
				require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the server closed the connection")
			})
		}
	})

	t.Run("a server with no secret keeps a connection open past the handshake timeout while its HTTP/2 setup is unfinished", func(t *testing.T) {
		for name, guard := range map[string]*raftauth.Guard{
			"no secret": newRaftAuthGuard("", "leader", configRuntime.NewDynamicValue(false)),
			"nil guard": nil,
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				addr, _ := startRaftAuthServer(t, guard)
				conn, err := net.Dial("tcp", addr)
				require.NoError(t, err)
				defer conn.Close()
				// A grpc client sends the preface and then a SETTINGS frame;
				// this one stops after the preface.
				_, err = conn.Write([]byte(http2.ClientPreface))
				require.NoError(t, err)
				// grpc's default connection timeout is 120 s, so the server
				// keeps the connection past this deadline. A server that
				// applies the handshake timeout closes the connection 3 s after
				// it accepts it. That accept comes after this dial returns, and
				// can be slow on a loaded machine under -race. The extra 2 s
				// covers that delay.
				require.NoError(t, conn.SetReadDeadline(time.Now().Add(raftauth.HandshakeTimeout+2*time.Second)))
				_, err = io.Copy(io.Discard, conn)
				require.ErrorIs(t, err, os.ErrDeadlineExceeded, "the server closed the connection")
			})
		}
	})
}

const raftAuthTestSecret = "rpc-test-raft-auth-secret-0123456789"

// newRaftAuthGuard returns a guard for node nodeID that reads enforce as its
// RAFT_AUTH_ENFORCE setting. An empty secret gives a guard with no secret.
func newRaftAuthGuard(secret, nodeID string, enforce *configRuntime.DynamicValue[bool]) *raftauth.Guard {
	logger, _ := logrustest.NewNullLogger()
	return raftauth.NewGuard(secret, enforce, nodeID, prometheus.NewPedanticRegistry(), logger)
}

// recordingMembers counts the Join calls that reach raftPeers.
type recordingMembers struct {
	MockMembers
	joins atomic.Int32
}

func (m *recordingMembers) Join(string, string, bool) error {
	m.joins.Add(1)
	return nil
}

// startRaftAuthServer opens a Server with guard on a free local port and
// returns its address and its raftPeers.
func startRaftAuthServer(t *testing.T, guard *raftauth.Guard) (string, *recordingMembers) {
	t.Helper()
	logger, _ := logrustest.NewNullLogger()
	addr := fmt.Sprintf("127.0.0.1:%v", utils.MustGetFreeTCPPort())
	members := &recordingMembers{MockMembers: MockMembers{leader: addr}}
	server := NewServer(members, &MockExecutor{}, addr, raftGrpcMessageMaxSize, nil, guard, logger)
	require.NoError(t, server.Open())
	t.Cleanup(server.Close)
	return addr, members
}

func TestServerJoinPeerRaftAuth(t *testing.T) {
	joinPeerOn := func(conn *grpc.ClientConn) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := cmd.NewClusterServiceClient(conn).JoinPeer(ctx, &cmd.JoinPeerRequest{Id: "joiner", Address: "127.0.0.1:1"})
		return err
	}
	// joinPeer sends JoinPeer on a new insecure client of addr with opts.
	joinPeer := func(t *testing.T, addr string, opts ...grpc.DialOption) error {
		conn, err := grpc.NewClient(addr, append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))...)
		require.NoError(t, err)
		defer conn.Close()
		return joinPeerOn(conn)
	}

	t.Run("on an enforcing leader an insecure client is refused and Join is not called", func(t *testing.T) {
		// The acceptor refuses the connection before any request arrives.
		addr, members := startRaftAuthServer(t, newRaftAuthGuard(raftAuthTestSecret, "leader", configRuntime.NewDynamicValue(true)))
		err := joinPeer(t, addr)
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.Zero(t, members.joins.Load())
	})

	t.Run("JoinPeer on a plaintext connection opened before the leader enforces fails with Unavailable once the setting is applied", func(t *testing.T) {
		enforce := configRuntime.NewDynamicValue(false)
		guard := newRaftAuthGuard(raftAuthTestSecret, "leader", enforce)
		addr, members := startRaftAuthServer(t, guard)
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer conn.Close()
		require.NoError(t, joinPeerOn(conn))
		require.Equal(t, int32(1), members.joins.Load())

		require.NoError(t, enforce.SetValue(true))
		guard.ApplyEnforcementSetting()
		err = joinPeerOn(conn)
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.Equal(t, int32(1), members.joins.Load(), "Join was not called again")
	})

	for _, tc := range []struct {
		name  string
		guard *raftauth.Guard
		opts  []grpc.DialOption
	}{
		{
			name:  "on an enforcing leader a raft auth client reaches Join",
			guard: newRaftAuthGuard(raftAuthTestSecret, "leader", configRuntime.NewDynamicValue(true)),
			opts:  []grpc.DialOption{grpc.WithContextDialer(newRaftAuthGuard(raftAuthTestSecret, "joiner", configRuntime.NewDynamicValue(true)).DialRPC)},
		},
		{
			name:  "on a leader that does not enforce an insecure client reaches Join",
			guard: newRaftAuthGuard(raftAuthTestSecret, "leader", configRuntime.NewDynamicValue(false)),
		},
		{
			name:  "on a leader with no secret and the setting true an insecure client reaches Join",
			guard: newRaftAuthGuard("", "leader", configRuntime.NewDynamicValue(true)),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr, members := startRaftAuthServer(t, tc.guard)
			require.NoError(t, joinPeer(t, addr, tc.opts...))
			require.Equal(t, int32(1), members.joins.Load())
		})
	}
}

func TestToRPCError(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected codes.Code
	}{
		{
			name:     "ErrNotLeader maps to NotLeaderRPCCode",
			err:      types.ErrNotLeader,
			expected: NotLeaderRPCCode,
		},
		{
			name:     "ErrLeaderNotFound maps to NotLeaderRPCCode",
			err:      types.ErrLeaderNotFound,
			expected: NotLeaderRPCCode,
		},
		{
			name:     "ErrRaftShutdown maps to NotLeaderRPCCode",
			err:      raft.ErrRaftShutdown,
			expected: NotLeaderRPCCode,
		},
		{
			name:     "ErrRaftShutdown in ErrFSMNotCaughtUp maps to NotLeaderRPCCode",
			err:      fmt.Errorf("%w: %w", types.ErrFSMNotCaughtUp, raft.ErrRaftShutdown),
			expected: NotLeaderRPCCode,
		},
		{
			name:     "ErrNotOpen maps to Unavailable",
			err:      types.ErrNotOpen,
			expected: codes.Unavailable,
		},
		{
			name:     "ErrMTDisabled maps to FailedPrecondition",
			err:      schema.ErrMTDisabled,
			expected: codes.FailedPrecondition,
		},
		{
			name:     "ErrNotFound maps to NotFound",
			err:      types.ErrNotFound,
			expected: codes.NotFound,
		},
		{
			name:     "ErrNamespaceDeleting maps to FailedPrecondition",
			err:      namespaces.ErrNamespaceDeleting,
			expected: codes.FailedPrecondition,
		},
		{
			name:     "ErrNamespaceGone maps to NotFound",
			err:      namespaces.ErrNamespaceGone,
			expected: codes.NotFound,
		},
		{
			name:     "ErrNamespaceNotEmpty maps to FailedPrecondition",
			err:      namespaces.ErrNamespaceNotEmpty,
			expected: codes.FailedPrecondition,
		},
		{
			name:     "ErrNamespaceSuspended maps to FailedPrecondition",
			err:      namespaces.ErrNamespaceSuspended,
			expected: codes.FailedPrecondition,
		},
		{
			name:     "ErrCollectionSuspended maps to FailedPrecondition",
			err:      namespaces.ErrCollectionSuspended,
			expected: codes.FailedPrecondition,
		},
		{
			name:     "ErrNamespaceResuming maps to FailedPrecondition",
			err:      namespaces.ErrNamespaceResuming,
			expected: codes.FailedPrecondition,
		},
		{
			name:     "Unknown error maps to Internal",
			err:      errors.New("unknown error"),
			expected: codes.Internal,
		},
		{
			name:     "Nil error returns nil",
			err:      nil,
			expected: codes.OK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := toRPCError(tt.err)

			if tt.err == nil {
				assert.Nil(t, result)
				return
			}

			assert.NotNil(t, result)
			st, ok := status.FromError(result)
			assert.True(t, ok)
			assert.Equal(t, tt.expected, st.Code())
			assert.Contains(t, st.Message(), tt.err.Error())
		})
	}
}

type MockMembers struct {
	leader      string
	commitIndex uint64
	errJoin     error
	errNotify   error
	errRemove   error
}

func (m *MockMembers) Join(id string, addr string, voter bool) error {
	return m.errJoin
}

func (m *MockMembers) Notify(id string, addr string) error {
	return m.errNotify
}

func (m *MockMembers) Remove(id string) error {
	return m.errRemove
}

func (m *MockMembers) Leader() string {
	return m.leader
}

func (m *MockMembers) CommitIndex() uint64 {
	return m.commitIndex
}

type MockExecutor struct {
	ef func() error
	qf func(*cmd.QueryRequest) (*cmd.QueryResponse, error)
}

func (m *MockExecutor) Execute(_ context.Context, cmd *cmd.ApplyRequest) (uint64, error) {
	if m.ef != nil {
		return 0, m.ef()
	}
	return 0, nil
}

func (m *MockExecutor) Query(ctx context.Context, req *cmd.QueryRequest) (*cmd.QueryResponse, error) {
	if m.qf != nil {
		return m.qf(req)
	}
	return &cmd.QueryResponse{}, nil
}

func TestServerRecoversHandlerPanic(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	sm := monitoring.NewGRPCServerMetrics("rpc_test", prometheus.NewPedanticRegistry())

	tests := []struct {
		name     string
		executor func(panicked *atomic.Bool) *MockExecutor
		call     func(ctx context.Context, c *Client, addr string) error
	}{
		{
			name: "Query",
			executor: func(panicked *atomic.Bool) *MockExecutor {
				return &MockExecutor{qf: func(*cmd.QueryRequest) (*cmd.QueryResponse, error) {
					if panicked.CompareAndSwap(false, true) {
						panic("boom")
					}
					return &cmd.QueryResponse{}, nil
				}}
			},
			call: func(ctx context.Context, c *Client, addr string) error {
				_, err := c.Query(ctx, addr, &cmd.QueryRequest{})
				return err
			},
		},
		{
			name: "Apply",
			executor: func(panicked *atomic.Bool) *MockExecutor {
				return &MockExecutor{ef: func() error {
					if panicked.CompareAndSwap(false, true) {
						panic("boom")
					}
					return nil
				}}
			},
			call: func(ctx context.Context, c *Client, addr string) error {
				_, err := c.Apply(ctx, addr, &cmd.ApplyRequest{})
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr := fmt.Sprintf("localhost:%v", utils.MustGetFreeTCPPort())
			logger, _ := logrustest.NewNullLogger()
			var panicked atomic.Bool
			server := NewServer(&MockMembers{leader: addr}, tt.executor(&panicked), addr, raftGrpcMessageMaxSize, sm, nil, logger)
			require.NoError(t, server.Open())
			defer server.Close()
			client := NewClient(fakes.NewFakeRPCAddressResolver(addr, nil), raftGrpcMessageMaxSize, nil, logger)
			defer client.Close()

			err := tt.call(context.Background(), client, addr)
			require.True(t, panicked.Load())
			st, ok := status.FromError(err)
			require.True(t, ok, "got %v", err)
			assert.Equal(t, codes.Internal, st.Code())

			assert.NoError(t, tt.call(context.Background(), client, addr), "server keeps serving after a panic")
		})
	}
}

// A leader whose FSM has not caught up is transient.
var applyRetryableCodes = []codes.Code{codes.Aborted, codes.ResourceExhausted, codes.Unavailable}

func TestToRPCError_FSMNotCaughtUpIsRetryable(t *testing.T) {
	wrapped := fmt.Errorf("waiting for leader FSM: %w", types.ErrFSMNotCaughtUp)

	st, ok := status.FromError(toRPCError(wrapped))
	assert.True(t, ok)
	assert.NotEqual(t, codes.Internal, st.Code(),
		"Internal is not retried by the Apply retry policy")
	assert.Contains(t, applyRetryableCodes, st.Code(),
		"must map to a code Apply's retryPolicy retries")
}
